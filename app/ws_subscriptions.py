"""WebSocket subscriptions: one monitor per PV, delivered to every subscriber."""

import asyncio
import json
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from capva import (
    PV,
    PVPool,
    RawMonitorEvent,
    parse_raw_monitor_to_pvdata,
    parse_raw_monitor_to_metadata_dict,
    parse_raw_monitor_to_update_dict,
    raw_monitor_is_array,
)
from capva.monitor_handle import MonitorHandle
from fastapi import WebSocket

from app.config import settings
from app.helpers import format_local_time, prefixed_pv_name
from app import ws_metadata_fetch
from app.ws_send_queue import (
    attach_ws_send_queue,
    detach_ws_send_queue,
    get_ws_send_queue_size,
    put_ws_send_queue,
)

logger = logging.getLogger(__name__)


@dataclass
class _Connection:
    socket_id: int
    client: str | None
    connected_at: float
    last_active_at: float | None = None
    pvs: set[str] = field(default_factory=set)


@dataclass
class _Channel:
    pv: PV
    websockets: set[WebSocket] = field(default_factory=set)
    monitor: MonitorHandle | None = None
    pending: RawMonitorEvent | None = None
    last_sent_monotonic: float | None = None
    last_delivered_event: RawMonitorEvent | None = None
    access_callback: Callable[[bool | None], None] | None = None
    access_dirty: bool = False


# Runtime
_lock = asyncio.Lock()
_pending_lock = threading.Lock()
_dispatch_task: asyncio.Task[None] | None = None
_shutting_down: bool = False

# Subscription state
_channels: dict[str, _Channel] = {}
_connections: dict[WebSocket, _Connection] = {}

# WebSocket update metadata
_metadata: dict[str, dict[str, Any]] = {}
_metadata_sent: set[tuple[WebSocket, str]] = set()


# Give each WebSocket a simple number (0, 1, 2, …) so /api/server/sockets can list or close it by id.
class _SocketIdAllocator:
    def __init__(self) -> None:
        self._next: int = 0

    def allocate(self) -> int:
        socket_id = self._next
        self._next += 1
        return socket_id

    def reset(self) -> None:
        self._next = 0


_socket_ids = _SocketIdAllocator()


def _client_address(websocket: WebSocket) -> str | None:
    client = websocket.client
    if client is None:
        return None
    return f"{client[0]}:{client[1]}"


async def register_websocket(websocket: WebSocket) -> int:
    async with _lock:
        conn = _connections.get(websocket)
        if conn is not None:
            return conn.socket_id
        socket_id = _socket_ids.allocate()
        now = time.time()
        conn = _Connection(
            socket_id=socket_id,
            client=_client_address(websocket),
            connected_at=now,
        )
        _connections[websocket] = conn
    await attach_ws_send_queue(websocket)
    return socket_id


async def unregister_websocket(websocket: WebSocket) -> None:
    async with _lock:
        conn = _connections.pop(websocket, None)
        if conn is None:
            return
        pv_names = list(conn.pvs)
        conn.pvs.clear()

    await detach_ws_send_queue(websocket, drain=False)

    for pvname in pv_names:
        await unsubscribe(websocket, pvname)


def mark_connection_active(websocket: WebSocket) -> None:
    conn = _connections.get(websocket)
    if conn is not None:
        conn.last_active_at = time.time()


def _ws_on_sent(
    websocket: WebSocket,
    metadata_sent_key: tuple[WebSocket, str] | None,
) -> Callable[[], None]:
    def _cb() -> None:
        if metadata_sent_key is not None:
            _metadata_sent.add(metadata_sent_key)
        mark_connection_active(websocket)

    return _cb


def throttle_interval(event: RawMonitorEvent) -> float:
    if raw_monitor_is_array(event):
        return settings.array_throttle_interval
    return settings.scalar_throttle_interval


def get_subscribed_pv(websocket: WebSocket, pvname: str) -> PV | None:
    if not pvname.strip():
        return None
    prefixed = prefixed_pv_name(pvname)
    conn = _connections.get(websocket)
    if conn is None or prefixed not in conn.pvs:
        return None
    channel = _channels.get(prefixed)
    return channel.pv if channel is not None else None


async def start_ws_workers() -> None:
    await start_metadata_fetcher()
    await start_dispatch_loop()


async def stop_ws_workers() -> None:
    await stop_dispatch_loop()
    await stop_metadata_fetcher()


async def start_dispatch_loop() -> None:
    global _dispatch_task
    if _dispatch_task is not None:
        return
    _dispatch_task = asyncio.create_task(
        _dispatch_pending_loop(), name="ws-dispatch-loop"
    )


async def start_metadata_fetcher() -> None:
    await ws_metadata_fetch.start(
        ws_metadata_fetch.MetadataFetcherHooks(
            has_metadata=lambda prefixed: prefixed in _metadata,
            get_pv=_get_channel_pv,
            on_metadata_ready=_store_metadata_and_redeliver,
        )
    )


def _get_channel_pv(prefixed: str) -> PV | None:
    channel = _channels.get(prefixed)
    return channel.pv if channel is not None else None


async def _store_metadata_and_redeliver(
    prefixed: str, meta: dict[str, Any]
) -> None:
    _metadata[prefixed] = meta
    channel = _channels.get(prefixed)
    if channel is None or channel.last_delivered_event is None:
        return
    await _deliver_update(prefixed, channel.last_delivered_event)


async def stop_metadata_fetcher() -> None:
    await ws_metadata_fetch.shutdown()


async def stop_dispatch_loop() -> None:
    global _dispatch_task
    task = _dispatch_task
    _dispatch_task = None
    if task is not None:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


def _unlink_pv_from_websocket(websocket: WebSocket, prefixed: str) -> None:
    _metadata_sent.discard((websocket, prefixed))
    conn = _connections.get(websocket)
    if conn is not None:
        conn.pvs.discard(prefixed)


async def subscribe(websocket: WebSocket, pvname: str) -> str:
    prefixed = prefixed_pv_name(pvname)
    replay_event: RawMonitorEvent | None = None

    async with _lock:
        conn = _connections.get(websocket)
        if conn is None:
            raise RuntimeError("websocket not registered")
        if prefixed in conn.pvs:
            return prefixed

        was_existing = prefixed in _channels

        if was_existing:
            channel = _channels.get(prefixed)
            replay_event = channel.pending or channel.last_delivered_event
        else:
            pv = PVPool.getPV(prefixed)
            channel = _Channel(pv=pv)
            _channels[prefixed] = channel
            channel.access_callback = (
                lambda _write_access, prefixed=prefixed: _on_access_change(prefixed)
            )
            pv.add_access_callback(channel.access_callback)
            channel.monitor = pv.monitor_raw(
                lambda event, prefixed=prefixed: _on_monitor_update(
                    prefixed, event
                ),
            )

        channel.websockets.add(websocket)
        conn.pvs.add(prefixed)

    if replay_event is not None:
        _cache_metadata_from_event(prefixed, replay_event)
        _deliver_update_to_websocket(websocket, prefixed, replay_event)

    return prefixed


async def unsubscribe(websocket: WebSocket, pvname: str) -> None:
    if not pvname.strip():
        return
    prefixed = prefixed_pv_name(pvname)
    async with _lock:
        channel = _channels.get(prefixed)
        _unlink_pv_from_websocket(websocket, prefixed)
        if channel is not None:
            channel.websockets.discard(websocket)
            if not channel.websockets:
                _stop_channel(prefixed)


async def shutdown() -> None:
    global _shutting_down
    _shutting_down = True

    await stop_ws_workers()
    async with _lock:
        for prefixed in list(_channels):
            _stop_channel(prefixed)
    for ws in list(_connections.keys()):
        await detach_ws_send_queue(ws, drain=False)
    async with _lock:
        _connections.clear()
        _socket_ids.reset()
        _metadata.clear()
        _metadata_sent.clear()


async def _dispatch_pending_loop() -> None:
    try:
        while True:
            await asyncio.sleep(settings.ws_throttle_tick)
            await _dispatch_pending_tick()
    except asyncio.CancelledError:
        raise


async def _dispatch_pending_tick() -> None:
    now = time.monotonic()
    to_deliver: list[tuple[str, RawMonitorEvent]] = []
    access_redeliver: list[tuple[str, RawMonitorEvent]] = []
    with _pending_lock:
        for prefixed, channel in list(_channels.items()):
            if channel.access_dirty:
                channel.access_dirty = False
                delivered = channel.last_delivered_event
                if delivered is not None:
                    access_redeliver.append((prefixed, delivered))
            event = channel.pending
            if event is None:
                continue
            interval = throttle_interval(event)
            if channel.last_sent_monotonic is None:
                due = True
            elif interval <= 0:
                due = True
            elif now - channel.last_sent_monotonic >= interval:
                due = True
            else:
                due = False
            if not due:
                continue
            channel.pending = None
            channel.last_sent_monotonic = now
            to_deliver.append((prefixed, event))
    for prefixed, event in access_redeliver:
        await _deliver_update(prefixed, event)
    for prefixed, event in to_deliver:
        await _deliver_update(prefixed, event)


def _on_monitor_update(prefixed_pv_name: str, event: RawMonitorEvent) -> None:
    if _shutting_down:
        return
    with _pending_lock:
        channel = _channels.get(prefixed_pv_name)
        if channel is None:
            return
        channel.pending = event


def _on_access_change(prefixed_pv_name: str) -> None:
    if _shutting_down:
        return
    with _pending_lock:
        channel = _channels.get(prefixed_pv_name)
        if channel is None:
            return
        channel.access_dirty = True


def _cache_metadata_from_event(
    prefixed_pv_name: str, event: RawMonitorEvent
) -> None:
    """Cache metadata from a monitor event, or queue pv.info() when absent."""
    if event.disconnected:
        _metadata.pop(prefixed_pv_name, None)
        ws_metadata_fetch.clear(prefixed_pv_name)
        return
    if prefixed_pv_name in _metadata:
        return
    meta = parse_raw_monitor_to_metadata_dict(event)
    probe: dict[str, Any] = {}
    _merge_metadata_fields(probe, meta)
    if _message_has_metadata(probe):
        _metadata[prefixed_pv_name] = meta
    else:
        ws_metadata_fetch.request(prefixed_pv_name)


def _deliver_update_to_websocket(
    websocket: WebSocket, prefixed_pv_name: str, event: RawMonitorEvent
) -> None:
    meta_key = (websocket, prefixed_pv_name)
    attach_metadata = meta_key not in _metadata_sent
    message = _build_update(
        prefixed_pv_name, event, attach_metadata=attach_metadata
    )
    metadata_sent_key: tuple[WebSocket, str] | None = None
    if attach_metadata and not event.disconnected and _message_has_metadata(message):
        metadata_sent_key = meta_key
    message_without_nulls = {
        k: v for k, v in message.items() if v is not None
    }
    text = json.dumps(message_without_nulls, default=str)
    put_ws_send_queue(websocket, text, _ws_on_sent(websocket, metadata_sent_key))


async def _deliver_update(prefixed_pv_name: str, event: RawMonitorEvent) -> None:
    channel = _channels.get(prefixed_pv_name)
    if channel is None:
        return
    channel.last_delivered_event = event
    _cache_metadata_from_event(prefixed_pv_name, event)
    for websocket in list(channel.websockets):
        _deliver_update_to_websocket(websocket, prefixed_pv_name, event)


_WS_METADATA_FIELDS = ("display", "control", "valueAlarm")

_WS_UPDATE_FIELDS = (
    "value",
    "alarm",
    "timeStamp",
    "b64arr",
    "b64dtype",
    "enumChoices",
)


def _merge_metadata_fields(message: dict[str, Any], fields: dict[str, Any]) -> None:
    for key in _WS_METADATA_FIELDS:
        if key in fields and fields[key] is not None:
            message[key] = fields[key]


def _message_has_metadata(message: dict[str, Any]) -> bool:
    for key in _WS_METADATA_FIELDS:
        section = message.get(key)
        if not isinstance(section, dict):
            continue
        if any(value is not None for value in section.values()):
            return True
    return False


def _build_update(
    prefixed_pv_name: str, event: RawMonitorEvent, *, attach_metadata: bool
) -> dict[str, Any]:
    update = parse_raw_monitor_to_update_dict(
        event, base64_encode=settings.ws_base64_encode
    )
    message: dict[str, Any] = {"type": "update", "pv": prefixed_pv_name}
    for key in _WS_UPDATE_FIELDS:
        if key in update and update[key] is not None:
            message[key] = update[key]
    pv_metadata = _metadata.get(prefixed_pv_name)
    if pv_metadata:
        # Monitor payloads may lack enum_strs until CTRL metadata is fetched.
        if message.get("enumChoices") is None and pv_metadata.get("enumChoices"):
            message["enumChoices"] = pv_metadata["enumChoices"]
        if attach_metadata:
            _merge_metadata_fields(message, pv_metadata)
    channel = _channels.get(prefixed_pv_name)
    if channel is not None:
        write_access = getattr(channel.pv, "write_access", None)
        if write_access is True or write_access is False:
            message["writeAccess"] = write_access
    return message


def _stop_channel(prefixed_pv_name: str) -> None:
    with _pending_lock:
        channel = _channels.pop(prefixed_pv_name, None)
    if channel is None:
        return
    _metadata.pop(prefixed_pv_name, None)
    ws_metadata_fetch.clear(prefixed_pv_name)

    monitor = channel.monitor
    access_callback = channel.access_callback
    channel.monitor = None
    channel.access_callback = None
    channel.pending = None
    channel.last_delivered_event = None
    channel.access_dirty = False

    try:
        if access_callback is not None:
            channel.pv.remove_access_callback(access_callback)
        if monitor is not None:
            channel.pv.clear_monitor(monitor)
        PVPool.releasePV(channel.pv)
    except Exception:
        logger.exception("failed to stop monitor for %s", prefixed_pv_name)


# -----------------------------------------------------------------------------
# server_rest helpers; not on the subscribe/deliver path.
# -----------------------------------------------------------------------------


async def get_summary() -> dict[str, int]:
    async with _lock:
        subscription_count = sum(len(conn.pvs) for conn in _connections.values())
        return {
            "websocket_count": len(_connections),
            "channel_count": len(_channels),
            "subscription_count": subscription_count,
            "pool_entry_count": len(PVPool.getPVReferences()),
        }


def _socket_entry(websocket: WebSocket, conn: _Connection) -> dict[str, Any]:
    return {
        "id": conn.socket_id,
        "client": conn.client,
        "connected_at": conn.connected_at,
        "connected_at_local": format_local_time(conn.connected_at),
        "last_active_at": conn.last_active_at,
        "last_active_at_local": (
            format_local_time(conn.last_active_at)
            if conn.last_active_at is not None
            else None
        ),
        "subscription_count": len(conn.pvs),
        "pvs": sorted(conn.pvs),
        "send_queue_size": get_ws_send_queue_size(websocket),
    }


def _channel_entry(prefixed: str, channel: _Channel) -> dict[str, Any]:
    subscribers: list[dict[str, Any]] = []
    for ws in channel.websockets:
        conn = _connections.get(ws)
        if conn is not None:
            subscribers.append(
                {"id": conn.socket_id, "client": conn.client}
            )
    subscribers.sort(key=lambda entry: entry["id"])
    delivered = channel.last_delivered_event
    if delivered is not None and not delivered.disconnected:
        last_delivered_value: Any = parse_raw_monitor_to_pvdata(delivered).value
    else:
        last_delivered_value = None
    return {
        "pv": prefixed,
        "subscriber_count": len(channel.websockets),
        "subscribers": subscribers,
        "last_delivered_value": last_delivered_value,
    }


async def get_socket(socket_id: int) -> dict[str, Any] | None:
    async with _lock:
        for ws, conn in _connections.items():
            if conn.socket_id == socket_id:
                return _socket_entry(ws, conn)
        return None


async def get_channel(pvname: str) -> dict[str, Any] | None:
    prefixed = prefixed_pv_name(pvname)
    async with _lock:
        channel = _channels.get(prefixed)
        if channel is None:
            return None
        return _channel_entry(prefixed, channel)


async def get_channels() -> list[dict[str, Any]]:
    async with _lock:
        return [
            _channel_entry(prefixed, channel)
            for prefixed, channel in _channels.items()
        ]


async def get_sockets() -> list[dict[str, Any]]:
    async with _lock:
        return [
            _socket_entry(ws, conn) for ws, conn in _connections.items()
        ]


async def get_pool() -> list[dict[str, Any]]:
    return [
        {"pv": key, "refs": refs}
        for key, _pv, refs in PVPool.getPVReferences()
    ]


async def close_websocket_by_id(socket_id: int) -> bool:
    async with _lock:
        websocket = None
        for ws, conn in _connections.items():
            if conn.socket_id == socket_id:
                websocket = ws
                break
    if websocket is None:
        return False
    await unregister_websocket(websocket)
    try:
        await websocket.close(code=1000, reason="closed by server API")
    except Exception:
        logger.exception("failed to close websocket %s", socket_id)
    return True


async def close_channel_by_pv(pvname: str) -> bool:
    prefixed = prefixed_pv_name(pvname)
    async with _lock:
        channel = _channels.get(prefixed)
        if channel is None:
            return False
        for ws in list(channel.websockets):
            _unlink_pv_from_websocket(ws, prefixed)
        channel.websockets.clear()
        _stop_channel(prefixed)
    return True
