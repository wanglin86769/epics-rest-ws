"""Tests for ws_metadata_fetch."""

import asyncio
import threading
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.config import settings
from app import ws_metadata_fetch


@pytest.fixture(autouse=True)
async def _isolated_ws_metadata_fetch() -> None:
    await ws_metadata_fetch.shutdown()
    yield
    await ws_metadata_fetch.shutdown()


def _make_hooks(
    *,
    stored: dict[str, dict[str, Any]],
    pvs: dict[str, MagicMock],
    on_ready: AsyncMock | None = None,
) -> ws_metadata_fetch.MetadataFetcherHooks:
    ready = on_ready or AsyncMock(
        side_effect=lambda prefixed, meta: stored.__setitem__(prefixed, meta)
    )
    return ws_metadata_fetch.MetadataFetcherHooks(
        has_metadata=lambda prefixed: prefixed in stored,
        get_pv=lambda prefixed: pvs.get(prefixed),
        on_metadata_ready=ready,
    )


@pytest.mark.asyncio
async def test_fetch_stores_metadata_and_redelivers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "metadata_fetch_concurrency", 1)
    monkeypatch.setattr(settings, "metadata_fetch_retry_interval", 0.01)

    stored: dict[str, dict[str, Any]] = {}
    mock_pv = MagicMock()
    mock_pv.info.return_value = {
        "display": {"units": "mm", "precision": 2, "limitLow": 0.0, "limitHigh": 10.0},
        "control": {"limitLow": 0.0, "limitHigh": 10.0},
        "valueAlarm": {"lowAlarmLimit": 1.0, "highAlarmLimit": 9.0},
    }
    on_ready = AsyncMock(
        side_effect=lambda prefixed, meta: stored.__setitem__(prefixed, meta)
    )
    hooks = _make_hooks(stored=stored, pvs={"ca://TEST:PV": mock_pv}, on_ready=on_ready)

    await ws_metadata_fetch.start(hooks)
    ws_metadata_fetch.request("ca://TEST:PV")

    for _ in range(50):
        if "ca://TEST:PV" in stored:
            break
        await asyncio.sleep(0.02)

    await ws_metadata_fetch.shutdown()

    assert stored["ca://TEST:PV"]["display"]["units"] == "mm"
    mock_pv.info.assert_called_once()
    on_ready.assert_awaited_once_with(
        "ca://TEST:PV",
        {
            "display": mock_pv.info.return_value["display"],
            "control": mock_pv.info.return_value["control"],
            "valueAlarm": mock_pv.info.return_value["valueAlarm"],
        },
    )


@pytest.mark.asyncio
async def test_request_deduplicates_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "metadata_fetch_concurrency", 1)
    blocked = threading.Event()

    mock_pv = MagicMock()

    def slow_info(**kwargs):
        blocked.wait(timeout=1.0)
        return {"display": {"units": "mm"}}

    mock_pv.info.side_effect = slow_info
    hooks = _make_hooks(stored={}, pvs={"ca://A": mock_pv})

    await ws_metadata_fetch.start(hooks)
    ws_metadata_fetch.request("ca://A")
    ws_metadata_fetch.request("ca://A")

    await asyncio.sleep(0.05)
    assert "ca://A" in ws_metadata_fetch._pending

    blocked.set()
    await asyncio.sleep(0.1)
    await ws_metadata_fetch.shutdown()


@pytest.mark.asyncio
async def test_fetch_retries_on_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "metadata_fetch_concurrency", 1)
    monkeypatch.setattr(settings, "metadata_fetch_retry_interval", 0.01)

    stored: dict[str, dict[str, Any]] = {}
    mock_pv = MagicMock()
    mock_pv.info.side_effect = [
        RuntimeError("busy"),
        {"display": {"units": "mm"}},
    ]
    hooks = _make_hooks(stored=stored, pvs={"ca://A": mock_pv})

    await ws_metadata_fetch.start(hooks)
    ws_metadata_fetch.request("ca://A")

    for _ in range(50):
        if "ca://A" in stored:
            break
        await asyncio.sleep(0.02)

    await ws_metadata_fetch.shutdown()

    assert mock_pv.info.call_count == 2
    assert stored["ca://A"]["display"]["units"] == "mm"


@pytest.mark.asyncio
async def test_request_skips_when_caller_marks_cached(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "metadata_fetch_concurrency", 1)

    stored = {
        "ca://A": {"display": {"units": "mm"}},
    }
    mock_pv = MagicMock()
    hooks = _make_hooks(stored=stored, pvs={"ca://A": mock_pv})

    await ws_metadata_fetch.start(hooks)
    if not hooks.has_metadata("ca://A"):
        ws_metadata_fetch.request("ca://A")
    await asyncio.sleep(0.05)
    await ws_metadata_fetch.shutdown()

    mock_pv.info.assert_not_called()


def test_metadata_has_values() -> None:
    assert ws_metadata_fetch.metadata_has_values(
        {"display": {"units": "mm", "precision": None}}
    )
    assert not ws_metadata_fetch.metadata_has_values(
        {"display": {"units": None, "precision": None}}
    )
