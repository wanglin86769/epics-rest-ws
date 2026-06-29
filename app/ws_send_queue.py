"""Per-connection outbound send queue for WebSocket.

Problem: many coroutines (PV monitor callbacks, protocol replies, etc.) may
call send_text on the same WebSocket at once. The stack does not allow
concurrent writes on one connection; under load this can raise AssertionError
(e.g. in websockets _drain_helper, assert waiter is None or waiter.cancelled()).

Approach: one bounded asyncio.Queue and a single sender task per connection.
All producers use put_ws_send_queue(); only _ws_send_queue_loop calls
send_text. When the queue is full, the oldest queued message is dropped.
detach(drain=True) drains via a None sentinel; detach(drain=False) cancels
the sender and discards pending messages (used on shutdown and disconnect).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass

from fastapi import WebSocket
from starlette.websockets import WebSocketState

from app.config import settings

logger = logging.getLogger(__name__)

WsOnSent = Callable[[], None]
WsSendQueueItem = tuple[str, WsOnSent | None]


@dataclass
class _WsSendQueue:
    queue: asyncio.Queue[WsSendQueueItem | None]
    sender_task: asyncio.Task[None] | None = None
    stuffed: bool = False


_queues: dict[WebSocket, _WsSendQueue] = {}


def _ws_label(websocket: WebSocket) -> str:
    client = websocket.client
    if client is None:
        return "websocket"
    return f"{client[0]}:{client[1]}"


def _websocket_connected(websocket: WebSocket) -> bool:
    return websocket.application_state == WebSocketState.CONNECTED


def _log_send_queue_stopped(websocket: WebSocket) -> None:
    logger.warning(
        "ws send queue stopped for %s (connection closed)",
        _ws_label(websocket),
    )


async def attach_ws_send_queue(websocket: WebSocket) -> None:
    if websocket in _queues:
        return
    queue: asyncio.Queue[WsSendQueueItem | None] = asyncio.Queue(
        maxsize=settings.ws_send_queue_size
    )
    send_queue = _WsSendQueue(queue=queue)
    send_queue.sender_task = asyncio.create_task(
        _ws_send_queue_loop(websocket, send_queue),
        name=f"ws-send-queue:{_ws_label(websocket)}",
    )
    _queues[websocket] = send_queue


async def detach_ws_send_queue(websocket: WebSocket, *, drain: bool = True) -> None:
    send_queue = _queues.pop(websocket, None)
    if send_queue is None:
        return
    task = send_queue.sender_task
    if task is None:
        return
    if task.done():
        return
    if drain:
        try:
            send_queue.queue.put_nowait(None)
        except asyncio.QueueFull:
            await send_queue.queue.put(None)
        await task
        return
    task.cancel()
    while True:
        try:
            send_queue.queue.get_nowait()
        except asyncio.QueueEmpty:
            break
    try:
        await task
    except asyncio.CancelledError:
        pass


def put_ws_send_queue(
    websocket: WebSocket,
    text: str,
    on_sent: WsOnSent | None = None,
) -> bool:
    send_queue = _queues.get(websocket)
    if send_queue is None:
        return False
    item: WsSendQueueItem = (text, on_sent)
    try:
        send_queue.queue.put_nowait(item)
    except asyncio.QueueFull:
        if not send_queue.stuffed:
            send_queue.stuffed = True
            logger.warning(
                "ws send queue full for %s, dropping oldest message",
                _ws_label(websocket),
            )
        try:
            send_queue.queue.get_nowait()
        except asyncio.QueueEmpty:
            pass
        try:
            send_queue.queue.put_nowait(item)
            return True
        except asyncio.QueueFull:
            logger.warning(
                "ws send queue full for %s, dropping new message",
                _ws_label(websocket),
            )
            return False
    if send_queue.stuffed:
        send_queue.stuffed = False
        logger.warning("ws send queue recovered for %s", _ws_label(websocket))
    return True


def get_ws_send_queue_size(websocket: WebSocket) -> int:
    send_queue = _queues.get(websocket)
    if send_queue is None:
        return 0
    return send_queue.queue.qsize()


async def _ws_send_queue_loop(websocket: WebSocket, send_queue: _WsSendQueue) -> None:
    while True:
        try:
            item = await send_queue.queue.get()
        except asyncio.CancelledError:
            break
        if item is None:
            break
        if not _websocket_connected(websocket):
            _log_send_queue_stopped(websocket)
            break
        text, on_sent = item
        try:
            await websocket.send_text(text)
            if on_sent is not None:
                try:
                    on_sent()
                except Exception:
                    logger.exception(
                        "ws send queue on_sent failed for %s",
                        _ws_label(websocket),
                    )
        except Exception:
            if not _websocket_connected(websocket):
                _log_send_queue_stopped(websocket)
                break
            logger.exception(
                "ws send queue failed to send for %s",
                _ws_label(websocket),
            )
