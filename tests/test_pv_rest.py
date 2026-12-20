"""REST API tests."""

from unittest.mock import MagicMock, patch

import pytest
from capva import PVData
from fastapi.testclient import TestClient

from app.main import app
from app.config import settings
from app.helpers import prefixed_pv_name
from tests.conftest import ca_raw_event


@pytest.fixture
def rest_write_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "rest_write_enabled", True)


@pytest.fixture
def server_socket_close_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "server_socket_close_enabled", True)


@pytest.fixture
def server_channel_close_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "server_channel_close_enabled", True)


@pytest.fixture
def client() -> TestClient:
    with TestClient(app) as test_client:
        yield test_client


def test_health(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["app"] == "epics-rest-ws"
    assert "start_time" in body
    assert "start_time_local" in body


def test_read_pv_requires_query(client: TestClient) -> None:
    response = client.get("/api/pv")
    assert response.status_code == 400
    assert response.json() == {
        "success": False,
        "message": "at least one pv query parameter is required",
    }


@patch("app.pv_rest.PVPool.releasePV")
@patch("app.pv_rest.PVPool.getPV")
def test_read_pv_batch_returns_array(
    mock_get_pv: MagicMock, mock_release_pv: MagicMock, client: TestClient
) -> None:
    mock_pv = MagicMock()
    mock_pv.get.return_value = PVData(pvName="TEST:PV", value=1.0)
    mock_get_pv.return_value = mock_pv

    response = client.get("/api/pv", params={"pv": ["TEST:PV", "OTHER:PV"]})

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 2
    assert body[0]["success"] is True
    assert body[0]["name"] == prefixed_pv_name("TEST:PV")
    assert body[0]["data"]["value"] == 1.0
    assert mock_get_pv.call_count == 2
    assert mock_release_pv.call_count == 2
    mock_release_pv.assert_called_with(mock_pv)


@patch("app.pv_rest.PVPool.releasePV")
@patch("app.pv_rest.PVPool.getPV")
def test_read_pv_single_returns_object(
    mock_get_pv: MagicMock, mock_release_pv: MagicMock, client: TestClient
) -> None:
    mock_pv = MagicMock()
    mock_pv.get.return_value = PVData(pvName="TEST:PV", value=2.5)
    mock_get_pv.return_value = mock_pv

    response = client.get("/api/pv", params={"pv": "TEST:PV"})

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, dict)
    assert body["success"] is True
    assert body["data"]["value"] == 2.5
    mock_get_pv.assert_called_once_with(prefixed_pv_name("TEST:PV"))
    mock_release_pv.assert_called_once_with(mock_pv)


@patch("app.pv_rest.PVPool.releasePV")
@patch("app.pv_rest.PVPool.getPV")
def test_read_pv_failure_still_200(
    mock_get_pv: MagicMock, mock_release_pv: MagicMock, client: TestClient
) -> None:
    from capva import EPICSConnectionError

    mock_pv = MagicMock()
    mock_pv.get.side_effect = EPICSConnectionError("not connected")
    mock_get_pv.return_value = mock_pv

    response = client.get("/api/pv", params={"pv": "TEST:PV"})

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is False
    assert body["name"] == prefixed_pv_name("TEST:PV")
    assert "not connected" in body["message"]
    assert "data" not in body
    mock_release_pv.assert_called_once_with(mock_pv)


def test_read_pv_info_requires_query(client: TestClient) -> None:
    response = client.get("/api/pv/info")
    assert response.status_code == 400
    assert response.json() == {
        "success": False,
        "message": "at least one pv query parameter is required",
    }


@patch("app.pv_rest.PVPool.releasePV")
@patch("app.pv_rest.PVPool.getPV")
def test_read_pv_info_batch_returns_array(
    mock_get_pv: MagicMock, mock_release_pv: MagicMock, client: TestClient
) -> None:
    mock_pv = MagicMock()
    mock_pv.info.return_value = {
        "display": {"units": "mm"},
        "ip": "192.168.1.10",
    }
    mock_get_pv.return_value = mock_pv

    response = client.get("/api/pv/info", params={"pv": ["TEST:PV", "OTHER:PV"]})

    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 2
    assert body[0]["success"] is True
    assert body[0]["name"] == prefixed_pv_name("TEST:PV")
    assert body[0]["data"]["ip"] == "192.168.1.10"
    assert mock_get_pv.call_count == 2
    assert mock_release_pv.call_count == 2
    mock_release_pv.assert_called_with(mock_pv)


@patch("app.pv_rest.PVPool.releasePV")
@patch("app.pv_rest.PVPool.getPV")
def test_read_pv_info_single(
    mock_get_pv: MagicMock, mock_release_pv: MagicMock, client: TestClient
) -> None:
    mock_pv = MagicMock()
    mock_pv.info.return_value = {
        "display": {"units": "mm"},
        "ip": "192.168.1.10",
        "writeAccess": False,
    }
    mock_get_pv.return_value = mock_pv

    response = client.get("/api/pv/info", params={"pv": "TEST:PV"})

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is True
    assert body["data"]["ip"] == "192.168.1.10"
    assert body["data"]["writeAccess"] is False
    mock_get_pv.assert_called_once_with(prefixed_pv_name("TEST:PV"))
    mock_release_pv.assert_called_once_with(mock_pv)


def test_write_pv_requires_pv(
    client: TestClient, rest_write_enabled: None
) -> None:
    response = client.put("/api/pv", json={"value": 3})
    assert response.status_code == 400
    assert response.json() == {"success": False, "message": "pv is required"}


def test_write_pv_requires_value(
    client: TestClient, rest_write_enabled: None
) -> None:
    response = client.put("/api/pv", json={"pv": "TEST:PV"})
    assert response.status_code == 400
    assert response.json() == {"success": False, "message": "value is required"}


@patch("app.pv_rest.PVPool.releasePV")
@patch("app.pv_rest.PVPool.getPV")
def test_write_pv_ok(
    mock_get_pv: MagicMock,
    mock_release_pv: MagicMock,
    client: TestClient,
    rest_write_enabled: None,
) -> None:
    mock_pv = MagicMock()
    mock_get_pv.return_value = mock_pv

    response = client.put(
        "/api/pv",
        json={"pv": "TEST:PV", "value": 3},
    )

    assert response.status_code == 200
    body = response.json()
    assert body == {
        "name": prefixed_pv_name("TEST:PV"),
        "success": True,
        "message": "written",
    }
    mock_get_pv.assert_called_once_with(prefixed_pv_name("TEST:PV"))
    mock_pv.put.assert_called_once()
    mock_release_pv.assert_called_once_with(mock_pv)


@patch("app.pv_rest.PVPool.releasePV")
@patch("app.pv_rest.PVPool.getPV")
def test_write_pv_failure(
    mock_get_pv: MagicMock,
    mock_release_pv: MagicMock,
    client: TestClient,
    rest_write_enabled: None,
) -> None:
    from capva import EPICSPutError

    mock_pv = MagicMock()
    mock_pv.put.side_effect = EPICSPutError("write failed")
    mock_get_pv.return_value = mock_pv

    response = client.put(
        "/api/pv",
        json={"pv": "TEST:PV", "value": 3},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is False
    assert body["name"] == prefixed_pv_name("TEST:PV")
    assert "write failed" in body["message"]
    mock_release_pv.assert_called_once_with(mock_pv)


def test_rest_write_disabled(client: TestClient) -> None:
    response = client.put(
        "/api/pv",
        json={"pv": "TEST:PV", "value": 3},
    )
    assert response.status_code == 403
    assert response.json() == {"success": False, "message": "write disabled"}


@patch("app.ws_subscriptions.PVPool.getPV")
def test_server_channels_after_subscribe(mock_get_pv: MagicMock, client: TestClient) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    with client.websocket_connect("/api/ws") as ws:
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        summary = client.get("/api/server/summary").json()
        assert summary["websocket_count"] == 1
        assert summary["subscription_count"] == 1
        channels = client.get("/api/server/channels").json()
        assert len(channels) == 1
        assert channels[0]["subscriber_count"] == 1


@patch("app.ws_subscriptions.PVPool.getPV")
def test_socket_last_active_at_null_until_data(
    mock_get_pv: MagicMock, client: TestClient
) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    with client.websocket_connect("/api/ws") as ws:
        idle = client.get("/api/server/sockets").json()[0]
        assert idle["last_active_at"] is None
        assert idle["last_active_at_local"] is None

        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        active = client.get("/api/server/sockets").json()[0]
        assert isinstance(active["last_active_at"], float)
        assert isinstance(active["last_active_at_local"], str)


@patch("app.ws_subscriptions.PVPool.getPV")
def test_server_close_socket(
    mock_get_pv: MagicMock,
    client: TestClient,
    server_socket_close_enabled: None,
) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    with client.websocket_connect("/api/ws") as ws:
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        socket_row = client.get("/api/server/sockets").json()[0]
        socket_id = socket_row["id"]
        assert isinstance(socket_id, int)
        assert "client" in socket_row
        assert isinstance(socket_row["connected_at"], float)
        assert isinstance(socket_row["connected_at_local"], str)
        assert isinstance(socket_row["last_active_at"], float)
        assert isinstance(socket_row["last_active_at_local"], str)
        response = client.delete("/api/server/sockets", params={"id": socket_id})
        assert response.status_code == 204

    assert client.get("/api/server/summary").json()["websocket_count"] == 0


@patch("app.ws_subscriptions.PVPool.getPV")
def test_server_socket_close_disabled(
    mock_get_pv: MagicMock, client: TestClient
) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    with client.websocket_connect("/api/ws") as ws:
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        socket_id = client.get("/api/server/sockets").json()[0]["id"]
        response = client.delete("/api/server/sockets", params={"id": socket_id})
        assert response.status_code == 403
        assert response.json() == {"detail": "socket close disabled"}


@patch("app.ws_subscriptions.PVPool.getPV")
def test_late_subscriber_receives_last_delivered_value(
    mock_get_pv: MagicMock, client: TestClient
) -> None:
    from app import ws_subscriptions

    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    prefixed = prefixed_pv_name("TEST:PV")
    snapshot = ca_raw_event("TEST:PV", value=42.0)

    with client.websocket_connect("/api/ws") as ws1:
        ws1.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        channel = ws_subscriptions._channels[prefixed]
        channel.last_delivered_event = snapshot

        with client.websocket_connect("/api/ws") as ws2:
            ws2.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
            message = ws2.receive_json()
            assert message["type"] == "update"
            assert message["pv"] == prefixed
            assert message["value"] == 42.0


@patch("app.ws_subscriptions.PVPool.getPV")
def test_late_subscriber_prefers_pending_over_last_delivered_value(
    mock_get_pv: MagicMock, client: TestClient
) -> None:
    from app import ws_subscriptions

    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    prefixed = prefixed_pv_name("TEST:PV")

    with client.websocket_connect("/api/ws") as ws1:
        ws1.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        channel = ws_subscriptions._channels[prefixed]
        channel.last_delivered_event = ca_raw_event("TEST:PV", value=1.0)
        channel.pending = ca_raw_event("TEST:PV", value=99.0)

        with client.websocket_connect("/api/ws") as ws2:
            ws2.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
            message = ws2.receive_json()
            assert message["value"] == 99.0


def test_server_info(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("EPICS_CA_ADDR_LIST", "127.0.0.1")
    monkeypatch.setenv("EPICS_PVA_ADDR_LIST", "127.0.0.1")
    monkeypatch.setenv("PATH", "/usr/bin")

    response = client.get("/api/server/info")
    assert response.status_code == 200
    body = response.json()
    assert body["app"] == "epics-rest-ws"
    assert "start_time" in body
    assert "start_time_local" in body
    assert "python_version" in body
    assert isinstance(body["env"], dict)
    assert body["env"]["EPICS_CA_ADDR_LIST"] == "127.0.0.1"
    assert body["env"]["EPICS_PVA_ADDR_LIST"] == "127.0.0.1"
    assert "PATH" not in body["env"]
    assert body["settings"]["host"] == "0.0.0.0"
    assert "ws_throttle_tick" in body["settings"]
    assert body["settings"]["rest_write_enabled"] is False
    assert body["settings"]["ws_write_enabled"] is False
    assert body["settings"]["server_socket_close_enabled"] is False
    assert body["settings"]["server_channel_close_enabled"] is False


def test_server_channels_list(client: TestClient) -> None:
    response = client.get("/api/server/channels")
    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)


def test_server_channel_not_found(client: TestClient) -> None:
    response = client.get("/api/server/channels", params={"pv": "NO:Such"})
    assert response.status_code == 404


def test_channel_close_disabled(client: TestClient) -> None:
    response = client.delete("/api/server/channels", params={"pv": "TEST:PV"})
    assert response.status_code == 403
    assert response.json() == {"detail": "channel close disabled"}


@patch("app.ws_subscriptions.PVPool.getPV")
def test_channel_close_not_found(
    mock_get_pv: MagicMock, client: TestClient, server_channel_close_enabled: None
) -> None:
    response = client.delete("/api/server/channels", params={"pv": "NO:Such"})
    assert response.status_code == 404


def test_channel_close_empty_pv(
    client: TestClient, server_channel_close_enabled: None
) -> None:
    response = client.delete("/api/server/channels", params={"pv": "   "})
    assert response.status_code == 400


@patch("app.ws_subscriptions.PVPool.getPV")
def test_channel_close_with_subscribers(
    mock_get_pv: MagicMock, client: TestClient, server_channel_close_enabled: None
) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv
    prefixed = prefixed_pv_name("TEST:PV")

    with client.websocket_connect("/api/ws") as ws:
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        response = client.delete("/api/server/channels", params={"pv": "TEST:PV"})
        assert response.status_code == 204
        assert client.get(
            "/api/server/channels", params={"pv": "TEST:PV"}
        ).status_code == 404
        assert client.get("/api/server/summary").json()["channel_count"] == 0
        socket_row = client.get("/api/server/sockets").json()[0]
        assert prefixed not in socket_row["pvs"]


@patch("app.ws_subscriptions.PVPool.getPV")
def test_channel_close_resubscribe(
    mock_get_pv: MagicMock, client: TestClient, server_channel_close_enabled: None
) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv
    prefixed = prefixed_pv_name("TEST:PV")

    with client.websocket_connect("/api/ws") as ws:
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        assert client.delete(
            "/api/server/channels", params={"pv": "TEST:PV"}
        ).status_code == 204
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        channel = client.get("/api/server/channels", params={"pv": "TEST:PV"}).json()
        assert channel["pv"] == prefixed
        assert channel["subscriber_count"] == 1


def test_server_channel_empty_pv(client: TestClient) -> None:
    response = client.get("/api/server/channels", params={"pv": "   "})
    assert response.status_code == 400


@patch("app.ws_subscriptions.PVPool.getPV")
def test_server_channel_by_pv(mock_get_pv: MagicMock, client: TestClient) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    prefixed = prefixed_pv_name("TEST:PV")
    with client.websocket_connect("/api/ws") as ws:
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        response = client.get("/api/server/channels", params={"pv": "TEST:PV"})
        assert response.status_code == 200
        body = response.json()
        assert isinstance(body, dict)
        assert body["pv"] == prefixed
        assert body["subscriber_count"] == 1


def test_server_sockets_list(client: TestClient) -> None:
    response = client.get("/api/server/sockets")
    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)


def test_server_socket_not_found(client: TestClient) -> None:
    response = client.get("/api/server/sockets", params={"id": 99999})
    assert response.status_code == 404


@patch("app.ws_subscriptions.PVPool.getPV")
def test_server_socket_by_id(mock_get_pv: MagicMock, client: TestClient) -> None:
    mock_pv = MagicMock()
    mock_pv.monitor_raw.return_value = MagicMock()
    mock_get_pv.return_value = mock_pv

    with client.websocket_connect("/api/ws") as ws:
        ws.send_json({"type": "subscribe", "pvs": ["TEST:PV"]})
        socket_id = client.get("/api/server/sockets").json()[0]["id"]
        response = client.get("/api/server/sockets", params={"id": socket_id})
        assert response.status_code == 200
        body = response.json()
        assert isinstance(body, dict)
        assert body["id"] == socket_id
        assert prefixed_pv_name("TEST:PV") in body["pvs"]

