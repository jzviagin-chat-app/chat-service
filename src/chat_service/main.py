"""App factory and lifecycle. Start with: uv run uvicorn chat_service.main:app --reload --port 8002

main.py is the only place that knows both halves: it builds the chat module and hands its
`handle` function to the gateway (docs/GATEWAY.md §3). gateway/ and chat/ never import each other.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from chat_service.api import health
from chat_service.chat.stub import ChatStub
from chat_service.config import Settings, get_settings
from chat_service.core import tracing
from chat_service.core.logging import setup_logging
from chat_service.core.metrics import MetricsServer
from chat_service.core.redis_manager import RedisManager
from chat_service.gateway import routes
from chat_service.gateway.hub import Gateway
from chat_service.gateway.tokens import Jwks, TokenVerifier

log = logging.getLogger(__name__)


def make_jwks_transport() -> httpx.AsyncBaseTransport | None:
    """How the JWKS is fetched: None = real HTTP. The tests swap in a fake auth-service."""
    return None


def make_redis_manager(settings: Settings) -> RedisManager:
    """The one RedisManager of the process (SHARED_REDIS_URL), with the gateway's timers."""
    return RedisManager(
        settings.shared_redis_url,
        call_timeout_seconds=settings.redis_timeout_seconds,
        failure_threshold=settings.breaker_failure_threshold,
        startup_timeout_seconds=settings.redis_startup_timeout_seconds,
        probe_interval_seconds=settings.heartbeat_interval_seconds,
        outage_probe_interval_seconds=settings.outage_heartbeat_interval_seconds,
        recovery_fast_probe_seconds=settings.recovery_fast_heartbeat_seconds,
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Runs once per process: code before `yield` at startup, after `yield` at shutdown."""
    settings = get_settings()
    provider = tracing.make_tracer_provider(settings)
    if provider is not None:
        tracing.instrument_redis(provider)  # before the Redis client is created
    redis = make_redis_manager(settings)
    http = httpx.AsyncClient(timeout=settings.jwks_timeout_seconds, transport=make_jwks_transport())
    jwks = Jwks(
        http,
        settings.jwks_url,
        cache_seconds=settings.jwks_cache_seconds,
        refetch_min_seconds=settings.jwks_refetch_min_seconds,
    )
    verifier = TokenVerifier(
        jwks, issuer=settings.jwt_issuer, leeway_seconds=settings.token_leeway_seconds
    )
    gateway = Gateway(
        settings, redis, verifier, app.state.chat.handle, tracing.get_tracer(provider)
    )
    app.state.gateway = gateway
    metrics_server = MetricsServer.start(settings.metrics_port)
    app.state.metrics_port = metrics_server.port  # the real one when METRICS_PORT=0
    try:
        await redis.start()  # waits for Redis (up to 60 s), else raises: the pod restarts
        await gateway.start()  # the first revoked scan, before any socket is accepted
        log.info("started", extra={"environment": settings.environment})
        yield
        await gateway.stop()
    finally:
        await metrics_server.stop()
        await http.aclose()
        await redis.stop()  # unsubscribes, closes the client
        if provider is not None:
            await tracing.shutdown(provider)  # send the spans still waiting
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
    app.state.chat = ChatStub()
    app.state.chat_healthy = app.state.chat.healthy
    app.include_router(health.router)
    app.include_router(routes.router)
    return app


app = create_app()
