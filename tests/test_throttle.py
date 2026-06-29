"""WebSocket pending dispatch and throttle interval tests."""

import asyncio
import time
from unittest.mock import MagicMock

import pytest

from app.config import settings
from app.ws_subscriptions import (
    _Channel,
    _channels,
    _dispatch_pending_tick,
    _on_monitor_update,
    start_dispatch_loop,
    start_ws_workers,
    stop_dispatch_loop,
    stop_ws_workers,
    throttle_interval,
)
from app.ws_send_queue import attach_ws_send_queue, detach_ws_send_queue
from capva.monitor_raw import parse_raw_monitor_to_pvdata
from tests.conftest import ca_raw_event, clear_ws_send_queues, flush_ws_send_queue, mock_connected_websocket


@pytest.fixture(autouse=True)
def _reset_state() -> None:
    from app import ws_subscriptions

    _channels.clear()
    clear_ws_send_queues()
    ws_subscriptions._shutting_down = False


@pytest.fixture(autouse=True)
async def _stop_dispatch_loop_after_test() -> None:
    yield
    from app import ws_subscriptions

    await ws_subscriptions.stop_ws_workers()


@pytest.mark.asyncio
async def test_start_dispatch_loop_always_starts() -> None:
    from app import ws_subscriptions

    await start_dispatch_loop()
    assert ws_subscriptions._dispatch_task is not None
    await stop_dispatch_loop()


@pytest.mark.asyncio
async def test_start_ws_workers_starts_both() -> None:
    from app import ws_metadata_fetch, ws_subscriptions

    await start_ws_workers()
    assert ws_subscriptions._dispatch_task is not None
    assert ws_metadata_fetch._task is not None
    await stop_ws_workers()


def test_throttle_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 1.0)
    monkeypatch.setattr(settings, "array_throttle_interval", 5.0)
    assert throttle_interval(ca_raw_event("X", value=1.0)) == 1.0
    assert throttle_interval(ca_raw_event("X", value=[1.0])) == 5.0
    assert throttle_interval(ca_raw_event("X", value=["a", "b"])) == 5.0


@pytest.mark.asyncio
async def test_on_monitor_update_defers_until_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 0.2)
    monkeypatch.setattr(settings, "array_throttle_interval", 0.0)
    websocket = mock_connected_websocket()
    await attach_ws_send_queue(websocket)
    channel = _Channel(pv=MagicMock())
    _channels["TEST:PV"] = channel
    channel.websockets.add(websocket)

    _on_monitor_update("TEST:PV", ca_raw_event("TEST:PV", value=1.0))
    assert channel.pending is not None
    assert websocket.send_text.await_count == 0

    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    assert websocket.send_text.await_count == 1

    _on_monitor_update("TEST:PV", ca_raw_event("TEST:PV", value=2.0))
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    assert websocket.send_text.await_count == 1

    channel.last_sent_monotonic = time.monotonic() - 1.0
    await _dispatch_pending_tick()
    await flush_ws_send_queue(websocket)
    assert websocket.send_text.await_count == 2
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_dispatch_loop_flushes_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 0.05)
    monkeypatch.setattr(settings, "array_throttle_interval", 0.0)
    monkeypatch.setattr(settings, "ws_throttle_tick", 0.01)
    websocket = mock_connected_websocket()
    await attach_ws_send_queue(websocket)
    channel = _Channel(
        pv=MagicMock(),
        last_sent_monotonic=time.monotonic() - 1.0,
    )
    channel.pending = ca_raw_event("TEST:PV", value=42.0)
    _channels["TEST:PV"] = channel
    channel.websockets.add(websocket)

    await start_dispatch_loop()
    await asyncio.sleep(0.05)
    await flush_ws_send_queue(websocket)
    await stop_dispatch_loop()

    assert websocket.send_text.await_count == 1
    await detach_ws_send_queue(websocket)


@pytest.mark.asyncio
async def test_array_value_uses_array_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "scalar_throttle_interval", 0.1)
    monkeypatch.setattr(settings, "array_throttle_interval", 0.5)
    event = ca_raw_event("TEST:ARR", value=[1.0, 2.0, 3.0])
    assert throttle_interval(event) == 0.5

    channel = _Channel(pv=MagicMock())
    _channels["TEST:ARR"] = channel

    _on_monitor_update("TEST:ARR", event)
    assert channel.pending is event
    assert channel.last_sent_monotonic is None

    await _dispatch_pending_tick()
    assert channel.last_sent_monotonic is not None
    assert channel.pending is None

    _on_monitor_update("TEST:ARR", ca_raw_event("TEST:ARR", value=[4.0, 5.0]))
    assert channel.pending is not None
    assert parse_raw_monitor_to_pvdata(channel.pending).value == [4.0, 5.0]
