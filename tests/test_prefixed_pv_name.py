"""Prefixed PV name normalization tests."""

from unittest.mock import MagicMock

import pytest

from app import ws_subscriptions
from app.helpers import prefixed_pv_name
from app.ws_subscriptions import (
    _channels,
    _connections,
    register_websocket,
    get_subscribed_pv,
    subscribe,
)


@pytest.fixture(autouse=True)
def _reset_channels() -> None:
    _channels.clear()
    _connections.clear()
    ws_subscriptions._socket_ids.reset()


def test_prefixed_pv_name_ca_default() -> None:
    assert prefixed_pv_name("motor:x") == "ca://motor:x"
    assert prefixed_pv_name("  motor:x  ") == "ca://motor:x"
    assert prefixed_pv_name("ca://motor:x") == "ca://motor:x"


def test_prefixed_pv_name_pva() -> None:
    assert prefixed_pv_name("pva://wfExample") == "pva://wfExample"
    assert prefixed_pv_name("wfExample") == "ca://wfExample"


def test_prefixed_pv_name_empty_raises() -> None:
    with pytest.raises(ValueError, match="PV name is required"):
        prefixed_pv_name("")
    with pytest.raises(ValueError, match="PV name is required"):
        prefixed_pv_name("   ")


def test_get_subscribed_pv_empty_name() -> None:
    assert get_subscribed_pv(MagicMock(), "") is None
    assert get_subscribed_pv(MagicMock(), "   ") is None


@pytest.mark.asyncio
async def test_subscribe_aliases_share_channel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "app.ws_subscriptions.PVPool.getPV",
        MagicMock(return_value=MagicMock(monitor=MagicMock(return_value=MagicMock()))),
    )
    ws1 = MagicMock()
    ws2 = MagicMock()
    await register_websocket(ws1)
    await register_websocket(ws2)

    prefixed1 = await subscribe(ws1, "motor:x")
    prefixed2 = await subscribe(ws2, "ca://motor:x")

    assert prefixed1 == "ca://motor:x"
    assert prefixed2 == "ca://motor:x"
    assert len(_channels) == 1
    assert get_subscribed_pv(ws1, "ca://motor:x") is not None
    assert get_subscribed_pv(ws2, "motor:x") is not None


@pytest.mark.asyncio
async def test_subscribe_duplicate_is_noop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "app.ws_subscriptions.PVPool.getPV",
        MagicMock(return_value=MagicMock(monitor=MagicMock(return_value=MagicMock()))),
    )
    ws = MagicMock()
    await register_websocket(ws)

    prefixed = await subscribe(ws, "TEST:PV")
    await subscribe(ws, "TEST:PV")

    assert prefixed == "ca://TEST:PV"
    assert len(_channels) == 1
    assert len(_channels[prefixed].websockets) == 1
