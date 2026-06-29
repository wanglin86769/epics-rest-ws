"""Shared pytest helpers for WebSocket send-queue tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock

import pytest
from capva import RawMonitorEvent
from capva.protocol import CA
from fastapi import WebSocket
from starlette.websockets import WebSocketState

from app.ws_send_queue import (
    _queues,
    attach_ws_send_queue,
    detach_ws_send_queue,
    get_ws_send_queue_size,
)


@pytest.fixture(autouse=True)
async def _cleanup_service_background_tasks() -> AsyncIterator[None]:
    """Stop dispatch/metadata tasks and WebSocket send queues between tests."""
    from app import ws_subscriptions

    await ws_subscriptions.stop_ws_workers()
    ws_subscriptions._shutting_down = False
    yield
    for websocket in list(_queues.keys()):
        await detach_ws_send_queue(websocket, drain=False)
    await ws_subscriptions.stop_ws_workers()
    ws_subscriptions._shutting_down = False


def ca_raw_event(
    pvname: str,
    value: Any = 1.0,
    *,
    timestamp: float = 1.0,
    **extra: Any,
) -> RawMonitorEvent:
    payload = {
        "value": value,
        "severity": 0,
        "status": 0,
        "timestamp": timestamp,
        **extra,
    }
    return RawMonitorEvent(protocol=CA, pvname=pvname, payload=payload)


def ca_raw_event_with_metadata(
    pvname: str,
    value: Any = 1.0,
    *,
    units: str = "mm",
    **extra: Any,
) -> RawMonitorEvent:
    return ca_raw_event(
        pvname,
        value,
        units=units,
        precision=2,
        lower_disp_limit=0.0,
        upper_disp_limit=100.0,
        lower_ctrl_limit=0.0,
        upper_ctrl_limit=100.0,
        lower_alarm_limit=0.0,
        upper_alarm_limit=100.0,
        lower_warning_limit=10.0,
        upper_warning_limit=90.0,
        **extra,
    )


def ca_disconnected_event(pvname: str) -> RawMonitorEvent:
    return RawMonitorEvent(protocol=CA, pvname=pvname, disconnected=True)


def mock_connected_websocket() -> AsyncMock:
    websocket = AsyncMock(spec=WebSocket)
    websocket.application_state = WebSocketState.CONNECTED
    return websocket


async def make_websocket_with_send_queue() -> AsyncMock:
    websocket = mock_connected_websocket()
    await attach_ws_send_queue(websocket)
    return websocket


async def flush_ws_send_queue(
    websocket: WebSocket,
    *,
    max_wait: float = 1.0,
) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max_wait
    while loop.time() < deadline:
        if get_ws_send_queue_size(websocket) == 0:
            await asyncio.sleep(0.02)
            return
        await asyncio.sleep(0.01)
    raise TimeoutError("WebSocket send queue did not drain")


async def teardown_ws_send_queue(websocket: WebSocket) -> None:
    await detach_ws_send_queue(websocket)


def clear_ws_send_queues() -> None:
    _queues.clear()
