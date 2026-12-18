"""App factory. Start with: uv run uvicorn chat_service.main:app --reload --port 8002"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from chat_service.api import echo, health
from chat_service.config import get_settings
from chat_service.core.logging import setup_logging

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Runs once per process: code before `yield` at startup, after `yield` at shutdown.
    Connections (Redis, Cassandra) will be opened and closed here."""
    log.info("started", extra={"environment": get_settings().environment})
    yield
    log.info("stopped")


def create_app() -> FastAPI:
    settings = get_settings()
    setup_logging(settings.log_level, settings.service_name, settings.pod_name)
    dev = settings.environment == "dev"
    app = FastAPI(
        title="chat-service",
        version="0.1.0",
        lifespan=lifespan,
        # Interactive API docs only in development.
        docs_url="/docs" if dev else None,
        redoc_url=None,
        openapi_url="/openapi.json" if dev else None,
    )
    app.include_router(health.router)
    app.include_router(echo.router)
    return app


app = create_app()
