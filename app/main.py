"""FastAPI application entry point."""

import logging
from contextlib import asynccontextmanager
from dataclasses import asdict
from typing import Any, AsyncIterator

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app import ws_subscriptions
from app.config import settings
from app.logging_config import configure_logging
from app.runtime import get_start_time, get_start_time_local, mark_started
from app.server_rest import router as server_rest_router
from app.pv_rest import router as pv_rest_router
from app.pv_ws import router as pv_ws_router

logger = logging.getLogger(__name__)


def _parse_cors_origins(value: str) -> list[str]:
    value = value.strip()
    if value == "*":
        return ["*"]
    return [origin.strip() for origin in value.split(",") if origin.strip()]


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    configure_logging()
    mark_started()
    await ws_subscriptions.start_ws_workers()
    logger.info("epics-rest-ws started settings=%s", asdict(settings))
    try:
        yield
    finally:
        await ws_subscriptions.shutdown()
        logger.info("epics-rest-ws stopped")


app = FastAPI(title="epics-rest-ws", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=_parse_cors_origins(settings.cors_origins),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(pv_rest_router)
app.include_router(pv_ws_router)
app.include_router(server_rest_router)


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "app": app.title,
        "start_time": get_start_time(),
        "start_time_local": get_start_time_local(),
    }


def main() -> None:
    uvicorn.run(
        "app.main:app",
        host=settings.host,
        port=settings.port,
        reload=False,
        use_colors=False,
    )


if __name__ == "__main__":
    main()
