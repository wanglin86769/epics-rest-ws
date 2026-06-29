"""WebSocket per-connection send queue tests."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest
from starlette.websockets import WebSocketState

from app.config import settings
from app.ws_send_queue import (
    attach_ws_send_queue,
    detach_ws_send_queue,
    get_ws_send_queue_size,
    put_ws_send_queue,
)
from tests.conftest import (
    clear_ws_send_queues,
    flush_ws_send_queue,
    mock_connected_websocket,
)


@pytest.fixture(autouse=True)
def _reset_send_queues() -> None:
    clear_ws_send_queues()


@pytest.mark.asyncio
async def test_sender_delivers_enqueued_messages() -> None:
    websocket = mock_connected_websocket()
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, '{"type":"error"}') is True
    await flush_ws_send_queue(websocket)

    websocket.send_text.assert_awaited_once_with('{"type":"error"}')
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_put_ws_send_queue_drops_oldest_when_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "ws_send_queue_size", 1)
    websocket = mock_connected_websocket()
    send_started = asyncio.Event()
    release_send = asyncio.Event()
    sent: list[str] = []
    third_sent: list[bool] = []

    async def block_send(text: str) -> None:
        sent.append(text)
        send_started.set()
        await release_send.wait()

    websocket.send_text = block_send
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, "first") is True
    await send_started.wait()
    assert put_ws_send_queue(websocket, "second") is True
    assert get_ws_send_queue_size(websocket) == 1
    assert (
        put_ws_send_queue(
            websocket,
            "third",
            on_sent=lambda: third_sent.append(True),
        )
        is True
    )
    assert third_sent == []

    release_send.set()
    await detach_ws_send_queue(websocket)

    assert sent == ["first", "third"]
    assert third_sent == [True]


@pytest.mark.asyncio
async def test_on_sent_called_only_after_successful_send() -> None:
    websocket = mock_connected_websocket()
    called: list[bool] = []
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, "{}", on_sent=lambda: called.append(True)) is True
    assert called == []

    await flush_ws_send_queue(websocket)

    assert called == [True]
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_on_sent_not_called_when_send_fails() -> None:
    websocket = mock_connected_websocket()
    called: list[bool] = []

    async def fail_send(_text: str) -> None:
        raise OSError("send failed")

    websocket.send_text = fail_send
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, "{}", on_sent=lambda: called.append(True)) is True
    await flush_ws_send_queue(websocket)

    assert called == []
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_put_without_attached_queue_returns_false() -> None:
    websocket = mock_connected_websocket()
    assert put_ws_send_queue(websocket, "{}") is False


@pytest.mark.asyncio
async def test_on_sent_exception_is_logged_not_fatal(
    caplog: pytest.LogCaptureFixture,
) -> None:
    websocket = mock_connected_websocket()
    await attach_ws_send_queue(websocket)

    def bad_on_sent() -> None:
        raise RuntimeError("callback failed")

    assert put_ws_send_queue(websocket, "{}", on_sent=bad_on_sent) is True
    await flush_ws_send_queue(websocket)

    assert "on_sent failed" in caplog.text
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_detach_drains_pending_messages_before_shutdown() -> None:
    websocket = mock_connected_websocket()
    sent: list[str] = []

    async def record_send(text: str) -> None:
        sent.append(text)

    websocket.send_text = record_send
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, "first") is True
    assert put_ws_send_queue(websocket, "second") is True
    assert get_ws_send_queue_size(websocket) == 2

    await detach_ws_send_queue(websocket)

    assert sent == ["first", "second"]


@pytest.mark.asyncio
async def test_detach_discards_pending_when_drain_false() -> None:
    websocket = mock_connected_websocket()
    send_started = asyncio.Event()
    release_send = asyncio.Event()
    sent: list[str] = []

    async def block_send(text: str) -> None:
        sent.append(text)
        send_started.set()
        await release_send.wait()

    websocket.send_text = block_send
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, "first") is True
    await send_started.wait()
    assert put_ws_send_queue(websocket, "second") is True
    assert get_ws_send_queue_size(websocket) == 1

    await detach_ws_send_queue(websocket, drain=False)
    release_send.set()

    assert sent == ["first"]
    assert "second" not in sent


@pytest.mark.asyncio
async def test_sender_stops_when_disconnected_before_send(
    caplog: pytest.LogCaptureFixture,
) -> None:
    websocket = mock_connected_websocket()
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, "only") is True
    websocket.application_state = WebSocketState.DISCONNECTED

    await flush_ws_send_queue(websocket)
    await detach_ws_send_queue(websocket)

    websocket.send_text.assert_not_awaited()
    assert "connection closed" in caplog.text
    assert caplog.text.count("connection closed") == 1


@pytest.mark.asyncio
async def test_sender_stops_when_disconnected_after_send_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    websocket = mock_connected_websocket()
    sent: list[str] = []

    async def close_on_send(text: str) -> None:
        sent.append(text)
        websocket.application_state = WebSocketState.DISCONNECTED
        raise RuntimeError('Cannot call "send" once a close message has been sent.')

    websocket.send_text = close_on_send
    await attach_ws_send_queue(websocket)

    assert put_ws_send_queue(websocket, "first") is True
    assert put_ws_send_queue(websocket, "second") is True
    await asyncio.sleep(0.05)
    await detach_ws_send_queue(websocket)

    assert len(sent) == 1
    assert "connection closed" in caplog.text
    assert caplog.text.count("connection closed") == 1
    assert "failed to send" not in caplog.text
