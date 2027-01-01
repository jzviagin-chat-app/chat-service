"""App factory and lifecycle. Start with: uv run uvicorn chat_service.main:app --reload --port 8002

main.py is the only place that knows both halves: it builds the chat module and hands its
`handle` function to the gateway (docs/GATEWAY.md §3). gateway/ and chat/ never import each other.
"""

import functools
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from opentelemetry.trace import Tracer

from chat_service.api import health
from chat_service.chat.conversations import ConversationStore
from chat_service.chat.devices import DeviceLists
from chat_service.chat.inbox import Inboxes
from chat_service.chat.module import ChatModule
from chat_service.chat.users import AuthUsers
from chat_service.config import Settings, get_settings
from chat_service.core import tracing
from chat_service.core.cassandra_manager import CassandraManager, connect_driver
from chat_service.core.logging import setup_logging
from chat_service.core.metrics import CHAT_CASSANDRA_UNAVAILABLE, MetricsServer
from chat_service.core.redis_manager import RedisManager
from chat_service.gateway import routes
from chat_service.gateway.hub import Gateway
from chat_service.gateway.tokens import Jwks, TokenVerifier

log = logging.getLogger(__name__)


def make_jwks_transport() -> httpx.AsyncBaseTransport | None:
    """How the JWKS is fetched: None = real HTTP. The tests swap in a fake auth-service."""
    return None


def make_auth_internal_transport() -> httpx.AsyncBaseTransport | None:
    """How auth-service's internal API is called: None = real HTTP. The tests swap in a fake."""
    return None


def make_cassandra_manager(settings: Settings, tracer: Tracer) -> CassandraManager:
    """The one CassandraManager of the process (docs/CHAT.md C1). The tests swap it."""
    password = settings.cassandra_password
    connect = functools.partial(
        connect_driver,
        settings.cassandra_host_list,
        settings.cassandra_port,
        settings.cassandra_keyspace,
        settings.cassandra_username,
        password.get_secret_value() if password is not None else None,
        settings.cassandra_timeout_seconds,
    )
    return CassandraManager(
        connect,
        call_timeout_seconds=settings.cassandra_timeout_seconds,
        failure_threshold=settings.cassandra_failure_threshold,
        connect_retry_seconds=settings.cassandra_connect_retry_seconds,
        probe_interval_seconds=settings.cassandra_probe_interval_seconds,
        outage_probe_interval_seconds=settings.cassandra_outage_probe_interval_seconds,
        tracer=tracer,
    )


def make_redis_manager(settings: Settings, name: str) -> RedisManager:
    """A RedisManager on SHARED_REDIS_URL, with the gateway's timers. Two per process: the
    gateway's and the chat module's (device lists), so one's failures never open the other's.
    `name` labels its log lines."""
    return RedisManager(
        settings.shared_redis_url,
        name=name,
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
    tracer = tracing.get_tracer(provider)
    redis = make_redis_manager(settings, "gateway")
    chat_redis = make_redis_manager(settings, "chat")  # the chat module's own (device lists)
    # The chat module: Cassandra connects in the background (the pod never waits for it).
    cassandra = make_cassandra_manager(settings, tracer)
    auth_http = httpx.AsyncClient(
        timeout=settings.auth_internal_timeout_seconds, transport=make_auth_internal_transport()
    )
    auth_users = AuthUsers(
        auth_http,
        settings.auth_internal_url,
        settings.internal_api_token.get_secret_value(),
        tracer,
    )
    chat = ChatModule(
        ConversationStore(cassandra),
        auth_users,
        devices=DeviceLists(chat_redis, auth_users),  # chat only reads devices:<user_id>
        inboxes=Inboxes(cassandra),
        available=lambda: cassandra.available,
        debug=settings.environment == "dev",  # error messages say the exact cause
    )
    CHAT_CASSANDRA_UNAVAILABLE.set_function(lambda: 0.0 if cassandra.available else 1.0)
    app.state.chat = chat
    app.state.chat_redis = chat_redis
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
    gateway = Gateway(settings, redis, verifier, chat, tracer)  # chat = the chat backend
    app.state.gateway = gateway
    app.state.ready = gateway.ready
    metrics_server = MetricsServer.start(settings.metrics_port)
    app.state.metrics_port = metrics_server.port  # the real one when METRICS_PORT=0
    try:
        cassandra.start()  # returns at once; /healthz is 503 while it isn't available
        chat_redis.start_without_waiting()  # without Redis, device lists come from auth
        await redis.start()  # waits for Redis (up to 60 s), else raises: the pod restarts
        await gateway.start()  # the first revoked scan, before any socket is accepted
        log.info("started", extra={"environment": settings.environment})
        yield
        await gateway.stop()
    finally:
        await metrics_server.stop()
        await http.aclose()
        await auth_http.aclose()
        await cassandra.stop()
        await redis.stop()  # unsubscribes, closes the client
        await chat_redis.stop()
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
    # Replaced by the gateway's ready() at startup (lifespan): not ready before that.
    app.state.ready = lambda: False
    app.include_router(health.router)
    app.include_router(routes.router)
    return app


app = create_app()
