# epics-rest-ws

REST and WebSocket service for EPICS process variables over **Channel Access (CA)** and **PV Access (PVA)**, built on [capva](https://pypi.org/project/capva/).

Inspired by [pvws](https://github.com/ornl-epics/pvws) and [WEISS epicsWS](https://github.com/weiss-controls/weiss). This project provides similar WebSocket monitor style in Python for a simpler, readable codebase, and adds REST pvget, pvput, and pvinfo alongside live WebSocket subscriptions.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 40, "rankSpacing": 60}}}%%
flowchart LR
    classDef box fill:#fff,stroke:#3b6ea5,stroke-width:2px,color:#333
    classDef outer fill:none,stroke:#999,stroke-width:1px,stroke-dasharray:5 5,color:#555
    classDef hidden fill:none,stroke:none

    Clients["Clients<br/>(HTTP / WebSocket)"]
    Capva["capva / EPICS IOC"]

    subgraph Service ["epics-rest-ws"]
        direction TB
        subgraph Row1[" "]
            direction LR
            SendQ["ws_send_queue"]
            REST["REST<br/>/api/pv, /api/server"]
        end
        subgraph Row2[" "]
            direction LR
            MetaQ["metadata_fetch_queue"]
            WS["WebSocket<br/>/api/ws"]
        end
    end

    Clients <==> Service
    Service <==> Capva

    class SendQ,REST,MetaQ,WS box
    class Clients,Capva outer
    class Row1,Row2 hidden
    style Service fill:#e0f7fa,stroke:#80deea,stroke-width:2px
```

## Requirements

- Python 3.10+

## Quick start

```bash
cd epics-rest-ws
python -m venv .venv
.venv\Scripts\activate          # Windows
# source .venv/bin/activate     # Linux/macOS

pip install -r requirements.txt

export EPICS_CA_ADDR_LIST=127.0.0.1   # Linux/macOS
export EPICS_PVA_ADDR_LIST=127.0.0.1   # Linux/macOS

python app.py
```

Subscribe from Postman, curl/wscat or other HTTP/WebSocket clients.

## Configuration

All defaults live in `app/config.py`.

| Setting | Default | Notes |
|---------|---------|-------|
| `scalar_throttle_interval` | `1.0` s | Min interval between scalar WS pushes; `0` = off |
| `array_throttle_interval` | `10.0` s | Min interval for array PVs; `0` = off |
| `ws_base64_encode` | `true` | Numeric arrays use `b64arr` / `b64dtype` on WebSocket |
| `metadata_fetch_enabled` | `true` | Async `pv.info()` for display/control metadata |
| `metadata_fetch_concurrency` | `2` | Limit parallel metadata GETs |
| `ws_send_queue_size` | `10000` | Per connection queue; when full, **oldest** message is dropped |
| `rest_write_enabled` | `false` | `PUT /api/pv` returns 403 when false |

## API overview

| Endpoint | Purpose |
|----------|------|
| `WS /api/ws` | WebSocket interface for subscribe, unsubscribe and write  |
| `GET/PUT /api/pv` | REST interface for pvget, pvput and pvinfo |
| `GET /api/server` | REST interface for server status |

**WebSocket**

```bash
wscat -c ws://localhost:8000/api/ws
```

Subscribe:

```json
{"type": "subscribe", "pvs": ["calcExample1"]}
```

Response:

```json
{"type": "update", "pv": "ca://calcExample1", "value": 45.0, "alarm": {"severity": 0, "status": 0, "message": "NO_ALARM"}, "timeStamp": {"secondsPastEpoch": 1782715414, "nanoseconds": 969679117, "userTag": 0}}
```

```json
{"type": "update", "pv": "ca://calcExample1", "value": 45.0, "alarm": {"severity": 0, "status": 0, "message": "NO_ALARM"}, "timeStamp": {"secondsPastEpoch": 1782715414, "nanoseconds": 969679117, "userTag": 0}, "display": {"limitLow": 0.0, "limitHigh": 0.0, "description": null, "units": "", "precision": 0, "form": null, "choices": null}, "control": {"limitLow": 0.0, "limitHigh": 0.0, "minStep": null}, "valueAlarm": {"active": null, "lowAlarmLimit": null, "lowWarningLimit": null, "highWarningLimit": null, "highAlarmLimit": null, "lowAlarmSeverity": null, "lowWarningSeverity": null, "highWarningSeverity": null, "highAlarmSeverity": null, "hysteresis": null}}
```

```json
{"type": "update", "pv": "ca://calcExample1", "value": 46.0, "alarm": {"severity": 0, "status": 0, "message": "NO_ALARM"}, "timeStamp": {"secondsPastEpoch": 1782715415, "nanoseconds": 969655036, "userTag": 0}}
```

When CA write rights are known, every `update` also includes `"writeAccess": true` or `"writeAccess": false`. The field is omitted while rights are unknown (disconnected CA, or PVA). Access-rights changes redeliver the last update with the new `writeAccess`. `GET /api/pv/info` includes `writeAccess` when capva can report it. Writes are not rejected by this field; the IOC still enforces access security.


Unsubscribe:

```json
{"type": "unsubscribe", "pvs": ["calcExample1"]}
```

No response

**PV REST**

GET:

```bash
curl -s "http://localhost:8000/api/pv?pv=ca://calcExample1" | jq .
```

```json
{
  "name": "ca://calcExample1",
  "success": true,
  "message": "ok",
  "data": {
    "pvName": "calcExample1",
    "value": 28,
    "alarm": {
      "severity": 0,
      "status": 0,
      "message": "NO_ALARM"
    },
    "timeStamp": {
      "secondsPastEpoch": 1782710498,
      "nanoseconds": 886714935,
      "userTag": 0
    },
    "display": {
      "limitLow": 0,
      "limitHigh": 0,
      "description": null,
      "units": "",
      "precision": 0,
      "form": null,
      "choices": null
    },
    "control": {
      "limitLow": 0,
      "limitHigh": 0,
      "minStep": null
    },
    "valueAlarm": {
      "active": null,
      "lowAlarmLimit": null,
      "lowWarningLimit": null,
      "highWarningLimit": null,
      "highAlarmLimit": null,
      "lowAlarmSeverity": null,
      "lowWarningSeverity": null,
      "highWarningSeverity": null,
      "highAlarmSeverity": null,
      "hysteresis": null
    }
  }
}
```

PUT:

```bash
curl -s -X PUT "http://localhost:8000/api/pv" \
  -H "Content-Type: application/json" \
  -d '{"pv": "calcExample1", "value": 10}' | jq .
```

```json
{
  "name": "ca://calcExample1",
  "success": true,
  "message": "written"
}
```

**Server REST**

```bash
curl -s "http://localhost:8000/api/server/info" | jq .
```

```json
{
  "app": "epics-rest-ws",
  "start_time": 1782711139.7423642,
  "start_time_local": "2026-06-29T13:32:19+08:00",
  "python_version": "3.11.2 (main, Sep 14 2024, 03:00:30) [GCC 12.2.0]",
  "env": {
    "EPICS_CA_ADDR_LIST": "127.0.0.1 10.1.236.131 10.1.62.203",
    "EPICS_CA_AUTO_ADDR_LIST": "NO",
    "EPICS_CA_MAX_ARRAY_BYTES": "16777216"
  },
  "settings": {
    "host": "0.0.0.0",
    "port": 8000,
    "pv_io_timeout": 5,
    "rest_base64_encode": false,
    "ws_base64_encode": true,
    "ws_send_queue_size": 10000,
    "cors_origins": "*",
    "scalar_throttle_interval": 1,
    "array_throttle_interval": 10,
    "ws_throttle_tick": 0.2,
    "metadata_fetch_enabled": true,
    "metadata_fetch_concurrency": 2,
    "metadata_fetch_retry_interval": 5,
    "log_level": "INFO",
    "rest_write_enabled": true,
    "ws_write_enabled": false,
    "server_socket_close_enabled": false,
    "server_channel_close_enabled": false
  }
}
```

## Tools

Optional helpers under `tools/`:

| Script | Purpose |
|--------|---------|
| `gen_calc_db.py` | Generate softIoc `.db` with many scalar calc PVs |
| `gen_wf_db.py` | Generate waveform PVs (calc -> compress -> wf) |
| `ws_subscribe.py` | Bulk WebSocket subscribe client for load tests |

Example:

```bash
python tools/gen_calc_db.py --count 1000 --scan 0.1 -o calc_1k.db
python tools/ws_subscribe.py --count 1000 --url ws://127.0.0.1:8000/api/ws
```

Load IOC with `softIocPVA -d calc_1k.db` on the EPICS side.

## Capacity

Suited to **small-scale** use. With default throttle (1 s scalar / 10 s array), tests on one WebSocket connection showed about **1000 scalar PVs at 10 Hz** or **5000 at 1 Hz** before the asyncio event loop falls behind.

## License

MIT -- see [LICENSE](LICENSE).
