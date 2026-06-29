"""Shared helpers used across REST, WebSocket, and subscription code."""

import os
from collections.abc import Mapping
from datetime import datetime

from capva.protocol import pvname_key

_EPICS_ENV_PREFIXES = ("EPICS_CA_", "EPICS_PVA_")


def epics_env_snapshot(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return EPICS Channel Access and PV Access environment variables only."""
    source = os.environ if environ is None else environ
    return {
        key: value
        for key, value in source.items()
        if key.startswith(_EPICS_ENV_PREFIXES)
    }


def prefixed_pv_name(pvname: str) -> str:
    name = pvname.strip()
    if not name:
        raise ValueError("PV name is required")
    return pvname_key(name)


def format_local_time(epoch_seconds: float) -> str:
    return datetime.fromtimestamp(epoch_seconds).astimezone().isoformat(
        timespec="seconds"
    )
