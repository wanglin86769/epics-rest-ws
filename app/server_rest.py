"""Server status REST endpoints."""

import sys
from dataclasses import asdict
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Response

from app import ws_subscriptions
from app.config import settings
from app.helpers import epics_env_snapshot
from app.runtime import get_start_time, get_start_time_local

router = APIRouter(prefix="/api/server", tags=["server"])


@router.get("/info")
async def server_info() -> dict[str, Any]:
    return {
        "app": "epics-rest-ws",
        "start_time": get_start_time(),
        "start_time_local": get_start_time_local(),
        "python_version": sys.version,
        "env": epics_env_snapshot(),
        "settings": asdict(settings),
    }


@router.get("/summary")
async def server_summary() -> dict[str, Any]:
    return await ws_subscriptions.get_summary()


@router.get("/channels")
async def server_channels(
    pv: Annotated[str | None, Query()] = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    if pv is not None:
        if not pv.strip():
            raise HTTPException(status_code=400, detail="pv is required")
        try:
            entry = await ws_subscriptions.get_channel(pv)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        if entry is None:
            raise HTTPException(status_code=404, detail="channel not found")
        return entry
    return await ws_subscriptions.get_channels()


@router.delete("/channels", status_code=204)
async def server_close_channel(
    pv: Annotated[str, Query()],
) -> Response:
    if not settings.server_channel_close_enabled:
        raise HTTPException(status_code=403, detail="channel close disabled")
    if not pv.strip():
        raise HTTPException(status_code=400, detail="pv is required")
    try:
        closed = await ws_subscriptions.close_channel_by_pv(pv)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if not closed:
        raise HTTPException(status_code=404, detail="channel not found")
    return Response(status_code=204)


@router.get("/sockets")
async def server_sockets(
    socket_id: Annotated[int | None, Query(alias="id")] = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    if socket_id is not None:
        entry = await ws_subscriptions.get_socket(socket_id)
        if entry is None:
            raise HTTPException(status_code=404, detail="socket not found")
        return entry
    return await ws_subscriptions.get_sockets()


@router.delete("/sockets", status_code=204)
async def server_close_socket(
    socket_id: Annotated[int, Query(alias="id")],
) -> Response:
    if not settings.server_socket_close_enabled:
        raise HTTPException(status_code=403, detail="socket close disabled")
    closed = await ws_subscriptions.close_websocket_by_id(socket_id)
    if not closed:
        raise HTTPException(status_code=404, detail="socket not found")
    return Response(status_code=204)


@router.get("/pool")
async def server_pool() -> dict[str, Any]:
    return {"pool": await ws_subscriptions.get_pool()}
