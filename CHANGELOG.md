# Changelog

## [0.1.0]

Initial release.

- REST: `GET/PUT /api/pv`, `GET /api/pv/info` (PvResult)
- WebSocket `/api/ws` ([WEISS epicsWS](https://github.com/weiss-controls/weiss))
- Shared PV monitors (capva PVPool)
- Per-connection send queue (drop oldest when full)
- Scalar/array throttle; async metadata fetch
- Server API: info, summary, channels, sockets, pool; DELETE channels/sockets
- `GET /health`
- Settings in `app/config.py`
- Tools: `gen_calc_db.py`, `gen_wf_db.py`, `ws_subscribe.py`
