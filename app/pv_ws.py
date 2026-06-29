"""WebSocket endpoint for PV subscribe / unsubscribe / write."""

import asyncio
import json
import logging
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.config import settings
from app import ws_subscriptions
from app.ws_send_queue import detach_ws_send_queue, put_ws_send_queue

logger = logging.getLogger(__name__)

router = APIRouter(tags=["websocket"])


def _ws_error(message: str) -> dict[str, str]:
    return {"type": "error", "message": message}


def _send_json(websocket: WebSocket, payload: dict[str, Any]) -> None:
    text = json.dumps(payload, default=str)
    put_ws_send_queue(
        websocket,
        text,
        lambda: ws_subscriptions.mark_connection_active(websocket),
    )


def _parse_pvs(message: dict[str, Any]) -> list[str] | None:
    pvs = message.get("pvs")
    if pvs is None:
        single = message.get("pv")
        if single is not None and str(single).strip():
            return [str(single)]
        return None
    if not isinstance(pvs, list):
        return None
    return [str(p) for p in pvs]


@router.websocket("/api/ws")
async def pv_websocket(websocket: WebSocket) -> None:
    await websocket.accept()
    await ws_subscriptions.register_websocket(websocket)

    try:
        while True:
            raw = await websocket.receive_text()
            ws_subscriptions.mark_connection_active(websocket)
            try:
                message = json.loads(raw)
            except json.JSONDecodeError:
                _send_json(websocket, _ws_error("invalid JSON"))
                continue

            if not isinstance(message, dict):
                _send_json(
                    websocket,
                    _ws_error("message must be a JSON object"),
                )
                continue

            msg_type = message.get("type")

            if msg_type == "subscribe":
                pvs = _parse_pvs(message)
                if pvs is None:
                    _send_json(
                        websocket, _ws_error("pvs is required")
                    )
                    continue
                for pv_name in pvs:
                    if not pv_name.strip():
                        _send_json(
                            websocket,
                            _ws_error("pv name is required"),
                        )
                        continue
                    try:
                        await ws_subscriptions.subscribe(websocket, pv_name)
                    except Exception as exc:
                        logger.warning(
                            "ws subscribe failed for %s: %s", pv_name, exc
                        )
                        _send_json(
                            websocket, _ws_error(str(exc))
                        )

            elif msg_type == "unsubscribe":
                pvs = _parse_pvs(message)
                if pvs is None:
                    _send_json(
                        websocket, _ws_error("pvs is required")
                    )
                    continue
                for pv_name in pvs:
                    if not pv_name.strip():
                        continue
                    try:
                        await ws_subscriptions.unsubscribe(websocket, pv_name)
                    except Exception as exc:
                        logger.warning(
                            "ws unsubscribe failed for %s: %s", pv_name, exc
                        )
                        _send_json(
                            websocket, _ws_error(str(exc))
                        )

            elif msg_type == "write":
                if not settings.ws_write_enabled:
                    _send_json(websocket, _ws_error("write disabled"))
                    continue
                pv = message.get("pv")
                if pv is None or not str(pv).strip():
                    _send_json(
                        websocket, _ws_error("pv is required")
                    )
                    continue
                value = message.get("value")
                if value is None:
                    _send_json(
                        websocket, _ws_error("value is required")
                    )
                    continue
                subscribed_pv = ws_subscriptions.get_subscribed_pv(websocket, str(pv))
                if subscribed_pv is None:
                    _send_json(
                        websocket, _ws_error("pv not subscribed")
                    )
                    continue
                try:
                    await asyncio.to_thread(
                        subscribed_pv.put,
                        value,
                        timeout=settings.pv_io_timeout,
                        wait=False,
                    )
                except Exception as exc:
                    logger.warning("ws write failed for %s: %s", pv, exc)
                    _send_json(
                        websocket, _ws_error(str(exc))
                    )

            else:
                _send_json(
                    websocket,
                    _ws_error(f"Unknown message type: {msg_type!r}"),
                )

    except WebSocketDisconnect:
        await detach_ws_send_queue(websocket, drain=False)
    finally:
        await ws_subscriptions.unregister_websocket(websocket)
