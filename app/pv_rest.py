"""REST endpoints for PV read, write, and info."""

import asyncio
import logging
from typing import Annotated, Any

from capva import PVPool
from fastapi import APIRouter, Body, Query
from fastapi.responses import JSONResponse

from app.config import settings
from app.helpers import prefixed_pv_name

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/pv", tags=["pv"])


def _validation_error(message: str) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={"success": False, "message": message},
    )


def _pv_result(
    name: str,
    *,
    success: bool,
    message: str,
    data: Any = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "name": name,
        "success": success,
        "message": message,
    }
    if data is not None:
        result["data"] = data
    return result


async def _fetch_pv_value(name: str, *, base64_encode: bool) -> dict[str, Any]:
    try:
        prefixed = prefixed_pv_name(name)
    except ValueError as exc:
        return _pv_result(name, success=False, message=str(exc))

    timeout = settings.pv_io_timeout
    pv = PVPool.getPV(prefixed)
    try:
        pv_data = await asyncio.to_thread(pv.get, timeout=timeout)
        return _pv_result(
            prefixed,
            success=True,
            message="ok",
            data=pv_data.to_dict(base64_encode=base64_encode),
        )
    except Exception as exc:
        logger.warning("REST read failed for %s: %s", prefixed, exc)
        return _pv_result(prefixed, success=False, message=str(exc))
    finally:
        PVPool.releasePV(pv)


async def _fetch_pv_info(name: str) -> dict[str, Any]:
    try:
        prefixed = prefixed_pv_name(name)
    except ValueError as exc:
        return _pv_result(name, success=False, message=str(exc))

    timeout = settings.pv_io_timeout
    pv = PVPool.getPV(prefixed)
    try:
        data = await asyncio.to_thread(pv.info, timeout=timeout)
        return _pv_result(prefixed, success=True, message="ok", data=data)
    except Exception as exc:
        logger.warning("REST info failed for %s: %s", prefixed, exc)
        return _pv_result(prefixed, success=False, message=str(exc))
    finally:
        PVPool.releasePV(pv)


@router.get("")
async def pvget(
    pv: Annotated[list[str] | None, Query()] = None,
    base64_encode: Annotated[bool | None, Query()] = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    names = [name.strip() for name in (pv or []) if name and name.strip()]
    if not names:
        return _validation_error("at least one pv query parameter is required")

    encode = (
        settings.rest_base64_encode
        if base64_encode is None
        else base64_encode
    )
    if len(names) == 1:
        return await _fetch_pv_value(names[0], base64_encode=encode)

    return list(
        await asyncio.gather(
            *[_fetch_pv_value(name, base64_encode=encode) for name in names]
        )
    )


@router.put("")
async def pvput(body: Annotated[dict[str, Any], Body()]) -> dict[str, Any]:
    if not settings.rest_write_enabled:
        return JSONResponse(
            status_code=403,
            content={"success": False, "message": "write disabled"},
        )

    pv_name = body.get("pv")
    if pv_name is None or not str(pv_name).strip():
        return _validation_error("pv is required")

    pv_name = str(pv_name).strip()
    value = body.get("value")
    if value is None:
        return _validation_error("value is required")

    try:
        prefixed = prefixed_pv_name(pv_name)
    except ValueError as exc:
        return _pv_result(pv_name, success=False, message=str(exc))

    wait = bool(body.get("wait", False))
    timeout = settings.pv_io_timeout
    pv = PVPool.getPV(prefixed)
    try:
        await asyncio.to_thread(
            pv.put, value, timeout=timeout, wait=wait
        )
        return _pv_result(prefixed, success=True, message="written")
    except Exception as exc:
        logger.warning("REST write failed for %s: %s", prefixed, exc)
        return _pv_result(prefixed, success=False, message=str(exc))
    finally:
        PVPool.releasePV(pv)


@router.get("/info")
async def pvinfo(
    pv: Annotated[list[str] | None, Query()] = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    names = [name.strip() for name in (pv or []) if name and name.strip()]
    if not names:
        return _validation_error("at least one pv query parameter is required")

    if len(names) == 1:
        return await _fetch_pv_info(names[0])

    return list(
        await asyncio.gather(*[_fetch_pv_info(name) for name in names])
    )
