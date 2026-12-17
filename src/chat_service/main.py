"""App factory and lifecycle. Start with: uv run uvicorn chat_service.main:app --reload --port 8002

main.py is the only place that knows both halves: it builds the chat module and hands its
`handle` function to the gateway (docs/GATEWAY.md §3). gateway/ and chat/ never import each other.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from chat_service.api import health
from chat_service.chat.stub import ChatStub
from chat_service.config import get_settings
from chat_service.core import tracing
from chat_service.core.logging import setup_logging
from chat_service.core.metrics import MetricsServer
from chat_service.gateway import routes
from chat_service.gateway.hub import Gateway
from chat_service.gateway.tokens import Jwks, TokenVerifier

log = logging.getLogger(__name__)


def make_jwks_transport() -> httpx.AsyncBaseTransport | None:
    """How the JWKS is fetched: None = real HTTP. The tests swap in a fake auth-service."""
    return None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Runs once per process: code before `yield` at startup, after `yield` at shutdown."""
    settings = get_settings()
    provider = tracing.make_tracer_provider(settings)
    if provider is not None:
        tracing.instrument_redis(provider)  # before the Redis client is created
    # Connects lazily (on the first command). The socket timeouts are the per-call timeout
    # (500 ms): a dead or hung Redis fails fast. `retry=Retry(NoBackoff(), 0)` turns off
    # redis-py's own retries (by default 3, with backoff): the gateway decides what to retry
    # (docs/GATEWAY.md R8), and every attempt must reach the circuit breaker.
    redis = Redis.from_url(
        settings.shared_redis_url,
        decode_responses=True,
        socket_timeout=settings.redis_timeout_seconds,
        socket_connect_timeout=settings.redis_timeout_seconds,
        retry=Retry(NoBackoff(), 0),
    )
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
        await gateway.start()  # waits for Redis (up to 60 s), else raises: the pod restarts
        log.info("started", extra={"environment": settings.environment})
        yield
        await gateway.stop()
    finally:
        await metrics_server.stop()
        await http.aclose()
        await redis.aclose()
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
