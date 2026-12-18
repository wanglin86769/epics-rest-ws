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


def _pv_get_result(**fields: Any) -> MagicMock:
    """Mock PVData-like object returned by pv.get()."""
    pv_data = MagicMock()
    pv_data.to_dict.return_value = dict(fields)
    return pv_data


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
    payload = {
        "display": {"units": "mm", "precision": 2, "limitLow": 0.0, "limitHigh": 10.0},
        "control": {"limitLow": 0.0, "limitHigh": 10.0},
        "valueAlarm": {"lowAlarmLimit": 1.0, "highAlarmLimit": 9.0},
    }
    mock_pv.get.return_value = _pv_get_result(**payload)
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
    mock_pv.get.assert_called_once()
    on_ready.assert_awaited_once_with(
        "ca://TEST:PV",
        {
            "display": payload["display"],
            "control": payload["control"],
            "valueAlarm": payload["valueAlarm"],
        },
    )


@pytest.mark.asyncio
async def test_fetch_stores_enum_choices_without_display(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CA enum PVs may have null display limits but still have enumChoices."""
    monkeypatch.setattr(settings, "metadata_fetch_concurrency", 1)
    monkeypatch.setattr(settings, "metadata_fetch_retry_interval", 0.01)

    stored: dict[str, dict[str, Any]] = {}
    choices = ["Single", "25Hz", "1Hz"]
    mock_pv = MagicMock()
    mock_pv.get.return_value = _pv_get_result(
        value=1,
        enumChoices=choices,
        display={
            "limitLow": None,
            "limitHigh": None,
            "units": None,
            "precision": None,
            "choices": None,
        },
    )
    hooks = _make_hooks(stored=stored, pvs={"ca://ENUM": mock_pv})

    await ws_metadata_fetch.start(hooks)
    ws_metadata_fetch.request("ca://ENUM")

    for _ in range(50):
        if "ca://ENUM" in stored:
            break
        await asyncio.sleep(0.02)

    await ws_metadata_fetch.shutdown()

    assert stored["ca://ENUM"]["enumChoices"] == choices
    mock_pv.get.assert_called_once()


@pytest.mark.asyncio
async def test_request_deduplicates_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "metadata_fetch_concurrency", 1)
    blocked = threading.Event()

    mock_pv = MagicMock()

    def slow_get(**kwargs):
        blocked.wait(timeout=1.0)
        return _pv_get_result(display={"units": "mm"})

    mock_pv.get.side_effect = slow_get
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
    mock_pv.get.side_effect = [
        RuntimeError("busy"),
        _pv_get_result(display={"units": "mm"}),
    ]
    hooks = _make_hooks(stored=stored, pvs={"ca://A": mock_pv})

    await ws_metadata_fetch.start(hooks)
    ws_metadata_fetch.request("ca://A")

    for _ in range(50):
        if "ca://A" in stored:
            break
        await asyncio.sleep(0.02)

    await ws_metadata_fetch.shutdown()

    assert mock_pv.get.call_count == 2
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

    mock_pv.get.assert_not_called()


def test_metadata_has_values() -> None:
    assert ws_metadata_fetch.metadata_has_values(
        {"display": {"units": "mm", "precision": None}}
    )
    assert not ws_metadata_fetch.metadata_has_values(
        {"display": {"units": None, "precision": None}}
    )


def test_extract_metadata_keeps_enum_choices() -> None:
    meta = ws_metadata_fetch._extract_metadata(
        {
            "display": {"units": None, "choices": None},
            "enumChoices": ["Single", "25Hz"],
        }
    )
    assert meta["enumChoices"] == ["Single", "25Hz"]
    assert not ws_metadata_fetch.metadata_has_values(meta)
