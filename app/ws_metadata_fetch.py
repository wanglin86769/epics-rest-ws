"""Rate-limited async metadata fetch for WebSocket PV channels."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from capva import PV

from app.config import settings

logger = logging.getLogger(__name__)

_METADATA_FIELDS = ("display", "control", "valueAlarm")


@dataclass(frozen=True, slots=True)
class MetadataFetcherHooks:
    get_pv: Callable[[str], PV | None]
    has_metadata: Callable[[str], bool]
    on_metadata_ready: Callable[[str, dict[str, Any]], Awaitable[None]]


_queue: asyncio.Queue[str] | None = None
_pending: set[str] = set()
_task: asyncio.Task[None] | None = None
_hooks: MetadataFetcherHooks | None = None


def metadata_has_values(meta: dict[str, Any]) -> bool:
    for key in _METADATA_FIELDS:
        section = meta.get(key)
        if isinstance(section, dict) and any(value is not None for value in section.values()):
            return True
    return False


def _extract_metadata(data: dict[str, Any]) -> dict[str, Any]:
    meta = {
        key: data[key]
        for key in _METADATA_FIELDS
        if key in data and data[key] is not None
    }
    choices = data.get("enumChoices")
    if choices:
        meta["enumChoices"] = [str(c) for c in choices]
    return meta


def request(prefixed: str) -> None:
    """Queue a metadata fetch unless one is already pending."""
    if not settings.metadata_fetch_enabled or _queue is None:
        return
    if prefixed in _pending:
        return
    _pending.add(prefixed)
    _queue.put_nowait(prefixed)


def clear(prefixed: str) -> None:
    _pending.discard(prefixed)


async def start(hooks: MetadataFetcherHooks) -> None:
    global _queue, _task, _hooks
    if _task is not None:
        return
    if not settings.metadata_fetch_enabled:
        return
    _hooks = hooks
    _queue = asyncio.Queue()
    _pending.clear()
    _task = asyncio.create_task(_worker_loop(), name="ws-metadata-fetch")


async def shutdown() -> None:
    global _task, _queue, _hooks
    task = _task
    _task = None
    _hooks = None
    _queue = None
    _pending.clear()
    if task is not None:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


async def _worker_loop() -> None:
    sem = asyncio.Semaphore(settings.metadata_fetch_concurrency)
    queue = _queue
    assert queue is not None
    try:
        while True:
            prefixed = await queue.get()
            asyncio.create_task(_run_one(prefixed, sem))
    except asyncio.CancelledError:
        raise


async def _run_one(prefixed: str, sem: asyncio.Semaphore) -> None:
    needs_retry = False
    try:
        async with sem:
            needs_retry = await _fetch_one(prefixed)
    finally:
        _pending.discard(prefixed)
    if needs_retry:
        request(prefixed)


async def _fetch_one(prefixed: str) -> bool:
    """Return True if this PV should be re-queued after the attempt."""
    hooks = _hooks
    if hooks is None or not settings.metadata_fetch_enabled:
        return False
    if hooks.has_metadata(prefixed):
        return False

    pv = hooks.get_pv(prefixed)
    if pv is None:
        return False

    try:
        # get() includes enumChoices; runs off the CA callback thread.
        pv_data = await asyncio.to_thread(
            pv.get,
            timeout=settings.pv_io_timeout,
        )
    except Exception as exc:
        logger.debug("metadata fetch failed for %s: %s", prefixed, exc)
        return await _needs_retry_after_wait(prefixed, hooks)

    data = pv_data.to_dict() if hasattr(pv_data, "to_dict") else pv_data
    meta = _extract_metadata(data) if isinstance(data, dict) else {}
    if not (metadata_has_values(meta) or meta.get("enumChoices")):
        logger.debug("metadata fetch returned no display/control/enum for %s", prefixed)
        return await _needs_retry_after_wait(prefixed, hooks)

    await hooks.on_metadata_ready(prefixed, meta)
    return False


async def _needs_retry_after_wait(prefixed: str, hooks: MetadataFetcherHooks) -> bool:
    await asyncio.sleep(settings.metadata_fetch_retry_interval)
    return hooks.get_pv(prefixed) is not None and not hooks.has_metadata(prefixed)
