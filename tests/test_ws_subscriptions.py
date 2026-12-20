"""ws_subscriptions module tests."""

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import WebSocket

from app.config import settings
from app import ws_metadata_fetch
from app import ws_subscriptions
from app.ws_subscriptions import (
    _Channel,
    _build_update,
    _cache_metadata_from_event,
    _channels,
    _connections,
    _deliver_update,
    _dispatch_pending_tick,
    _message_has_metadata,
    _metadata_sent,
    _on_monitor_update,
    _on_access_change,
    register_websocket,
    subscribe,
    start_metadata_fetcher,
    stop_metadata_fetcher,
    unregister_websocket,
    get_subscribed_pv,
    _metadata,
)
from app.helpers import prefixed_pv_name
from app.ws_send_queue import attach_ws_send_queue, detach_ws_send_queue
from tests.conftest import (
    ca_disconnected_event,
    ca_raw_event,
    ca_raw_event_with_metadata,
    clear_ws_send_queues,
    flush_ws_send_queue,
    mock_connected_websocket,
)


@pytest.fixture(autouse=True)
def _reset_subscription_state() -> None:
    _channels.clear()
    _connections.clear()
    ws_subscriptions._socket_ids.reset()
    ws_subscriptions._shutting_down = False
    _metadata_sent.clear()
    _metadata.clear()
    clear_ws_send_queues()


@pytest.fixture(autouse=True)
async def _isolated_ws_metadata_fetch() -> None:
    await ws_metadata_fetch.shutdown()
    yield
    await ws_metadata_fetch.shutdown()


async def _websocket_with_queue() -> AsyncMock:
    websocket = mock_connected_websocket()
    await attach_ws_send_queue(websocket)
    return websocket


def test_message_has_metadata() -> None:
    assert not _message_has_metadata({"type": "update", "pv": "TEST:PV"})
    assert not _message_has_metadata(
        {"type": "update", "pv": "TEST:PV", "display": {"units": None}}
    )
    assert _message_has_metadata(
        {"type": "update", "pv": "TEST:PV", "display": {"units": "mm"}}
    )


def test_get_subscribed_pv() -> None:
    from fastapi import WebSocket

    websocket = MagicMock(spec=WebSocket)
    other = MagicMock(spec=WebSocket)
    mock_pv = MagicMock()
    prefixed = "ca://TEST:PV"
    channel = _Channel(pv=mock_pv)
    channel.websockets.add(websocket)
    _channels[prefixed] = channel
    _connections[websocket] = ws_subscriptions._Connection(
        0, None, 0.0, pvs={prefixed}
    )

    assert get_subscribed_pv(websocket, "TEST:PV") is mock_pv
    assert get_subscribed_pv(other, "TEST:PV") is None
    assert get_subscribed_pv(websocket, "OTHER:PV") is None
    assert get_subscribed_pv(websocket, "") is None
    assert get_subscribed_pv(websocket, "   ") is None


@pytest.mark.asyncio
async def test_on_monitor_update_merged_by_dispatch_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 0.0)
    monkeypatch.setattr(settings, "array_throttle_interval", 0.0)
    websocket = await _websocket_with_queue()
    channel = _Channel(pv=MagicMock())
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel
    _metadata["TEST:PV"] = {"display": {"units": "mm"}}

    _on_monitor_update("TEST:PV", ca_raw_event("TEST:PV", value=1.0))
    _on_monitor_update("TEST:PV", ca_raw_event("TEST:PV", value=2.0))
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)

    assert websocket.send_text.await_count == 1
    message = json.loads(websocket.send_text.await_args.args[0])
    assert message["value"] == 2.0
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_on_monitor_update_from_thread_only_sets_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 0.0)
    monkeypatch.setattr(settings, "array_throttle_interval", 0.0)
    websocket = await _websocket_with_queue()
    channel = _Channel(pv=MagicMock())
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel

    import threading

    done = threading.Event()

    def callback() -> None:
        _on_monitor_update("TEST:PV", ca_raw_event("TEST:PV", value=3.0))
        done.set()

    threading.Thread(target=callback).start()
    done.wait(timeout=1.0)
    assert channel.pending is not None
    assert channel.pending.payload["value"] == 3.0
    assert websocket.send_text.await_count == 0
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_dispatch_respects_throttle_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 10.0)
    monkeypatch.setattr(settings, "array_throttle_interval", 10.0)
    websocket = await _websocket_with_queue()
    channel = _Channel(pv=MagicMock())
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel

    channel.pending = ca_raw_event("TEST:PV", value=1.0)
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    assert websocket.send_text.await_count == 1

    channel.pending = ca_raw_event("TEST:PV", value=2.0)
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    assert websocket.send_text.await_count == 1

    channel.last_sent_monotonic = 0.0
    channel.pending = ca_raw_event("TEST:PV", value=3.0)
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    assert websocket.send_text.await_count == 2
    message = json.loads(websocket.send_text.await_args.args[0])
    assert message["value"] == 3.0
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_dispatch_redelivers_when_write_access_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 10.0)
    monkeypatch.setattr(settings, "array_throttle_interval", 10.0)
    websocket = await _websocket_with_queue()
    mock_pv = MagicMock()
    mock_pv.write_access = True
    channel = _Channel(pv=mock_pv)
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel

    channel.pending = ca_raw_event("TEST:PV", value=1.0)
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    first = json.loads(websocket.send_text.await_args.args[0])
    assert first["writeAccess"] is True

    mock_pv.write_access = False
    _on_access_change("TEST:PV")
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)

    assert websocket.send_text.await_count == 2
    second = json.loads(websocket.send_text.await_args.args[0])
    assert second["value"] == 1.0
    assert second["writeAccess"] is False
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_deliver_update_marks_metadata_sent() -> None:
    websocket = await _websocket_with_queue()
    channel = _Channel(pv=MagicMock())
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel
    _metadata["TEST:PV"] = {"display": {"units": "mm"}}
    event = ca_raw_event("TEST:PV", value=1.0)

    await _deliver_update("TEST:PV", event)
    await flush_ws_send_queue(websocket)
    await _deliver_update("TEST:PV", event)
    await flush_ws_send_queue(websocket)

    assert websocket.send_text.await_count == 2
    assert (websocket, "TEST:PV") in _metadata_sent
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_dispatch_pending_then_deliver_marks_metadata_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 0.0)
    monkeypatch.setattr(settings, "array_throttle_interval", 0.0)
    websocket = await _websocket_with_queue()
    channel = _Channel(pv=MagicMock())
    _channels["TEST:PV"] = channel
    channel.websockets.add(websocket)
    _metadata["TEST:PV"] = {"display": {"units": "mm"}}
    event = ca_raw_event("TEST:PV", value=1.0)

    channel.pending = event
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    channel.pending = event
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)

    assert websocket.send_text.await_count == 2
    assert (websocket, "TEST:PV") in _metadata_sent
    await detach_ws_send_queue(websocket)


def test_cache_metadata_from_event() -> None:
    event = ca_raw_event_with_metadata("TEST:PV", value=1.0, units="mm")
    _cache_metadata_from_event("TEST:PV", event)
    assert _metadata["TEST:PV"]["display"]["units"] == "mm"

    _cache_metadata_from_event("TEST:PV", event)
    assert len(_metadata) == 1

    _cache_metadata_from_event("TEST:PV", ca_disconnected_event("TEST:PV"))
    assert "TEST:PV" not in _metadata


def test_cache_metadata_from_event_requests_fetch_when_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request_mock = MagicMock()
    monkeypatch.setattr(ws_metadata_fetch, "request", request_mock)
    _cache_metadata_from_event("ca://TEST:PV", ca_raw_event("TEST:PV", value=1.0))
    request_mock.assert_called_once_with("ca://TEST:PV")


def test_build_update_fills_enum_choices_from_metadata_cache() -> None:
    choices = ["Single", "25Hz", "1Hz"]
    _metadata["ca://ENUM"] = {"enumChoices": choices}
    message = _build_update(
        "ca://ENUM",
        ca_raw_event("ENUM", value=1),
        attach_metadata=False,
    )
    assert message["value"] == 1
    assert message["enumChoices"] == choices
    assert "display" not in message


def test_build_update_includes_write_access() -> None:
    mock_pv = MagicMock()
    mock_pv.write_access = False
    _channels["ca://TEST:PV"] = _Channel(pv=mock_pv)
    message = _build_update(
        "ca://TEST:PV",
        ca_raw_event("TEST:PV", value=1.0),
        attach_metadata=False,
    )
    assert message["writeAccess"] is False


def test_build_update_omits_unknown_write_access() -> None:
    mock_pv = MagicMock()
    mock_pv.write_access = None
    _channels["ca://TEST:PV"] = _Channel(pv=mock_pv)
    message = _build_update(
        "ca://TEST:PV",
        ca_raw_event("TEST:PV", value=1.0),
        attach_metadata=False,
    )
    assert "writeAccess" not in message


def test_build_update_prefers_event_enum_choices_over_cache() -> None:
    _metadata["ca://ENUM"] = {"enumChoices": ["cached"]}
    message = _build_update(
        "ca://ENUM",
        ca_raw_event("ENUM", value=0, enum_strs=("from-event", "x")),
        attach_metadata=False,
    )
    assert message["enumChoices"] == ("from-event", "x")


@pytest.mark.asyncio
async def test_subscribe_fetches_metadata_async(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "metadata_fetch_retry_interval", 0.01)
    monkeypatch.setattr(settings, "scalar_throttle_interval", 0.0)

    websocket = await _websocket_with_queue()
    await register_websocket(websocket)

    mock_pv = MagicMock()
    get_data = MagicMock()
    get_data.to_dict.return_value = {
        "display": {
            "units": "Counts",
            "precision": 0,
            "limitLow": 0.0,
            "limitHigh": 10.0,
        },
        "control": {"limitLow": 0.0, "limitHigh": 10.0},
        "valueAlarm": {"lowAlarmLimit": 1.0, "highAlarmLimit": 9.0},
    }
    mock_pv.get.return_value = get_data
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_pv.write_access = None

    prefixed = prefixed_pv_name("TEST:PV")

    with patch("app.ws_subscriptions.PVPool.getPV", return_value=mock_pv):
        await start_metadata_fetcher()
        try:
            await subscribe(websocket, "TEST:PV")
            _on_monitor_update(prefixed, ca_raw_event("TEST:PV", value=1.0))
            await _dispatch_pending_tick()

            for _ in range(50):
                if prefixed in _metadata:
                    break
                await asyncio.sleep(0.02)

            assert _metadata[prefixed]["display"]["units"] == "Counts"
            mock_pv.get.assert_called()
            mock_pv.add_access_callback.assert_called_once()
        finally:
            await stop_metadata_fetcher()
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_subscribe_captures_sync_disconnected_from_monitor_raw(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from capva.monitor_raw import raw_monitor_disconnected
    from capva.protocol import CA

    def monitor_raw(callback):
        callback(raw_monitor_disconnected(CA, "TEST:PV"))
        return MagicMock()

    mock_pv = MagicMock()
    mock_pv.monitor_raw.side_effect = monitor_raw

    websocket = await _websocket_with_queue()
    await register_websocket(websocket)

    with patch("app.ws_subscriptions.PVPool.getPV", return_value=mock_pv):
        prefixed = await subscribe(websocket, "TEST:PV")

    channel = _channels[prefixed]
    assert channel.pending is not None
    assert channel.pending.disconnected is True
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_deliver_update_caches_metadata_from_event() -> None:
    websocket = await _websocket_with_queue()
    channel = _Channel(pv=MagicMock())
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel
    event = ca_raw_event_with_metadata("TEST:PV", value=1.0, units="mm")

    await _deliver_update("TEST:PV", event)
    await flush_ws_send_queue(websocket)

    channel.pv.info.assert_not_called()
    assert _metadata["TEST:PV"]["display"]["units"] == "mm"
    message = json.loads(websocket.send_text.await_args.args[0])
    assert message["display"]["units"] == "mm"
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_deliver_update_skips_metadata_cache_when_disconnected() -> None:
    websocket = await _websocket_with_queue()
    mock_pv = MagicMock()
    channel = _Channel(pv=mock_pv)
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel
    event = ca_disconnected_event("TEST:PV")

    await _deliver_update("TEST:PV", event)
    await flush_ws_send_queue(websocket)

    mock_pv.info.assert_not_called()
    assert (websocket, "TEST:PV") not in _metadata_sent
    message = json.loads(websocket.send_text.await_args.args[0])
    assert "display" not in message
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_deliver_update_disconnected_then_connected_sends_metadata() -> None:
    websocket = await _websocket_with_queue()
    mock_pv = MagicMock()
    channel = _Channel(pv=mock_pv)
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel

    await _deliver_update("TEST:PV", ca_disconnected_event("TEST:PV"))
    await flush_ws_send_queue(websocket)
    mock_pv.info.assert_not_called()

    await _deliver_update(
        "TEST:PV",
        ca_raw_event_with_metadata("TEST:PV", value=1.0, units="mm"),
    )
    await flush_ws_send_queue(websocket)

    mock_pv.info.assert_not_called()
    assert (websocket, "TEST:PV") in _metadata_sent
    second = json.loads(websocket.send_text.await_args_list[1].args[0])
    assert second["display"]["units"] == "mm"
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_deliver_update_without_metadata_does_not_mark_sent() -> None:
    websocket = await _websocket_with_queue()
    mock_pv = MagicMock()
    channel = _Channel(pv=mock_pv)
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel
    event = ca_raw_event("TEST:PV", value=1.0)

    await _deliver_update("TEST:PV", event)
    await flush_ws_send_queue(websocket)

    mock_pv.info.assert_not_called()
    assert (websocket, "TEST:PV") not in _metadata_sent
    first = json.loads(websocket.send_text.await_args.args[0])
    assert "display" not in first

    event_with_meta = ca_raw_event_with_metadata("TEST:PV", value=1.0, units="mm")
    await _deliver_update("TEST:PV", event_with_meta)
    await flush_ws_send_queue(websocket)

    mock_pv.info.assert_not_called()
    assert (websocket, "TEST:PV") in _metadata_sent
    second = json.loads(websocket.send_text.await_args.args[0])
    assert second["display"]["units"] == "mm"
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_deliver_update_disconnected_clears_cached_metadata() -> None:
    websocket = await _websocket_with_queue()
    channel = _Channel(pv=MagicMock())
    channel.websockets.add(websocket)
    _channels["TEST:PV"] = channel
    _metadata["TEST:PV"] = {"display": {"units": "mm"}}

    await _deliver_update("TEST:PV", ca_disconnected_event("TEST:PV"))
    await flush_ws_send_queue(websocket)

    assert "TEST:PV" not in _metadata
    assert (websocket, "TEST:PV") not in _metadata_sent
    first = json.loads(websocket.send_text.await_args.args[0])
    assert "display" not in first

    await _deliver_update(
        "TEST:PV",
        ca_raw_event_with_metadata("TEST:PV", value=1.0, units="mm"),
    )
    await flush_ws_send_queue(websocket)

    assert (websocket, "TEST:PV") in _metadata_sent
    assert websocket.send_text.await_count == 2
    second = json.loads(websocket.send_text.await_args.args[0])
    assert second["display"]["units"] == "mm"
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_ws_on_sent_marks_metadata_and_connection_active() -> None:
    from app.ws_subscriptions import _ws_on_sent

    websocket = AsyncMock()
    metadata_sent_key = (websocket, "TEST:PV")
    conn = ws_subscriptions._Connection(0, "127.0.0.1:1", 0.0)
    ws_subscriptions._connections[websocket] = conn

    assert metadata_sent_key not in _metadata_sent
    _ws_on_sent(websocket, metadata_sent_key)()
    assert metadata_sent_key in _metadata_sent
    assert conn.last_active_at is not None

    _ws_on_sent(websocket, None)()
    assert conn.last_active_at is not None


@pytest.mark.asyncio
async def test_unregister_websocket_removes_websocket() -> None:
    websocket = mock_connected_websocket()
    prefixed = "ca://TEST:PV"
    channel = _Channel(pv=MagicMock())
    _channels[prefixed] = channel
    channel.websockets.add(websocket)
    conn = ws_subscriptions._Connection(0, "127.0.0.1:1", 0.0)
    conn.pvs.add(prefixed)
    _connections[websocket] = conn
    await attach_ws_send_queue(websocket)

    with patch("app.ws_subscriptions._stop_channel") as stop:
        await unregister_websocket(websocket)
        stop.assert_called_once_with(prefixed)


@pytest.mark.asyncio
async def test_unregister_detaches_before_unsubscribe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    websocket = mock_connected_websocket()
    prefixed = "ca://TEST:PV"
    channel = _Channel(pv=MagicMock())
    _channels[prefixed] = channel
    channel.websockets.add(websocket)
    conn = ws_subscriptions._Connection(0, "127.0.0.1:1", 0.0)
    conn.pvs.add(prefixed)
    _connections[websocket] = conn
    await attach_ws_send_queue(websocket)

    order: list[str] = []
    real_unsubscribe = ws_subscriptions.unsubscribe

    async def track_unsubscribe(ws: WebSocket, pvname: str) -> None:
        order.append("unsubscribe")
        await real_unsubscribe(ws, pvname)

    async def track_detach(ws: WebSocket, *, drain: bool = True) -> None:
        order.append(f"detach:{drain}")
        await detach_ws_send_queue(ws, drain=drain)

    monkeypatch.setattr(ws_subscriptions, "unsubscribe", track_unsubscribe)
    monkeypatch.setattr(ws_subscriptions, "detach_ws_send_queue", track_detach)

    await unregister_websocket(websocket)

    assert order == ["detach:False", "unsubscribe"]


@pytest.mark.asyncio
async def test_put_fails_during_unregister_after_detach(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.ws_send_queue import put_ws_send_queue

    websocket = mock_connected_websocket()
    prefixed = "ca://TEST:PV"
    channel = _Channel(pv=MagicMock())
    _channels[prefixed] = channel
    channel.websockets.add(websocket)
    conn = ws_subscriptions._Connection(0, "127.0.0.1:1", 0.0)
    conn.pvs.add(prefixed)
    _connections[websocket] = conn
    await attach_ws_send_queue(websocket)

    detach_done = asyncio.Event()
    unsubscribe_started = asyncio.Event()
    real_unsubscribe = ws_subscriptions.unsubscribe

    async def slow_unsubscribe(ws: WebSocket, pvname: str) -> None:
        unsubscribe_started.set()
        await detach_done.wait()
        await real_unsubscribe(ws, pvname)

    monkeypatch.setattr(ws_subscriptions, "unsubscribe", slow_unsubscribe)

    unregister_task = asyncio.create_task(unregister_websocket(websocket))
    await unsubscribe_started.wait()
    assert put_ws_send_queue(websocket, "{}") is False
    detach_done.set()
    await unregister_task


@pytest.mark.asyncio
async def test_shutdown_stops_channels_before_fast_detach(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    websocket = AsyncMock()
    prefixed = "ca://TEST:PV"
    channel = _Channel(pv=MagicMock())
    _channels[prefixed] = channel
    channel.websockets.add(websocket)
    _connections[websocket] = ws_subscriptions._Connection(0, "127.0.0.1:1", 0.0)

    order: list[str] = []

    def track_stop(name: str) -> None:
        order.append("stop_channel")

    async def track_detach(ws: WebSocket, *, drain: bool = True) -> None:
        order.append(f"detach:{drain}")

    monkeypatch.setattr(ws_subscriptions, "_stop_channel", track_stop)
    monkeypatch.setattr(ws_subscriptions, "detach_ws_send_queue", track_detach)

    await ws_subscriptions.shutdown()

    assert order == ["stop_channel", "detach:False"]
    assert ws_subscriptions._shutting_down is True
