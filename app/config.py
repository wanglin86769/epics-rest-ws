"""Application settings"""

from dataclasses import dataclass


@dataclass
class Settings:
    # Bind address for uvicorn.
    host: str = "0.0.0.0"

    # HTTP port.
    port: int = 8000

    # Timeout (seconds) for PV get, put, and info.
    pv_io_timeout: float = 5.0

    # Base64-encode array values in REST GET when base64_encode query is omitted.
    rest_base64_encode: bool = False

    # Base64-encode array values in WebSocket updates.
    ws_base64_encode: bool = True

    # Max outbound messages per WebSocket; when full, oldest message is dropped.
    ws_send_queue_size: int = 10000

    # CORS allowed origins: comma-separated, or "*".
    cors_origins: str = "*"

    # Min push interval (seconds) for scalar PVs; 0 disables throttling.
    scalar_throttle_interval: float = 1.0

    # Min push interval (seconds) for array PVs; 0 disables throttling.
    array_throttle_interval: float = 10.0

    # Dispatch loop sleep (seconds) when checking pending updates.
    ws_throttle_tick: float = 0.2

    # Fetch display/control metadata via async pv.info on WebSocket subscribe.
    metadata_fetch_enabled: bool = True

    # Max concurrent metadata GET workers.
    metadata_fetch_concurrency: int = 2

    # Retry delay (seconds) after a failed metadata GET.
    metadata_fetch_retry_interval: float = 5.0

    # Root log level: DEBUG, INFO, WARNING, or ERROR.
    log_level: str = "INFO"

    # Allow PUT /api/pv (default false returns 403).
    rest_write_enabled: bool = False

    # Allow WebSocket type: write (default false sends error).
    ws_write_enabled: bool = False

    # Allow DELETE /api/server/sockets?id=
    server_socket_close_enabled: bool = False

    # Allow DELETE /api/server/channels?pv=
    server_channel_close_enabled: bool = False


settings = Settings()
