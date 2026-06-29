"""Application runtime state."""

import time

from app.helpers import format_local_time

_start_time: float | None = None


def mark_started() -> None:
    global _start_time
    _start_time = time.time()


def get_start_time() -> float:
    if _start_time is None:
        raise RuntimeError("application not started")
    return _start_time


def get_start_time_local() -> str:
    return format_local_time(get_start_time())
