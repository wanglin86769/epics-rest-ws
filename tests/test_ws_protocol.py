"""WebSocket update message tests."""

from app.ws_subscriptions import _build_update, _metadata
from tests.conftest import ca_raw_event


def test_build_update_weiss_shape() -> None:
    event = ca_raw_event("TEST:PV", value=1.5, timestamp=100.0)
    msg = _build_update("ca://TEST:PV", event, attach_metadata=False)
    assert msg["type"] == "update"
    assert msg["pv"] == "ca://TEST:PV"
    assert msg["value"] == 1.5
    assert msg["alarm"]["message"] == "NO_ALARM"
    assert "op" not in msg
    assert "data" not in msg
    assert "metadata" not in msg


def test_build_update_merges_cached_metadata() -> None:
    _metadata["ca://TEST:PV"] = {
        "display": {"units": "mm"},
        "control": {"limitLow": 0, "limitHigh": 10},
    }
    event = ca_raw_event("TEST:PV", value=1.0)
    msg = _build_update("ca://TEST:PV", event, attach_metadata=True)
    assert msg["display"]["units"] == "mm"
    assert msg["control"]["limitHigh"] == 10
