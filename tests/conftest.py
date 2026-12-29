"""Shared test fixtures (like jest's setup files).

Most gateway tests run the real thing: the app inside a real uvicorn server (in this test's event
loop, on a free port), a real WebSocket client, and a real Redis (db 15, wiped by the tests). Only
auth-service is faked: a JWKS and the internal user check served by an httpx MockTransport, with
tokens signed by a key made for the test run.

Cassandra: the running servers get a CassandraManager that never connects, unless a test passes
CASSANDRA_HOSTS. The Cassandra tests use a real Cassandra (TEST_CASSANDRA_HOSTS) and their own
keyspace (`chat_test`, tables from tests/cql/schema.cql); they are skipped without it.
"""

import asyncio
import base64
import contextlib
import functools
import hashlib
import json
import os
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import jwt
import pytest
import uvicorn
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from dotenv import load_dotenv
from fastapi import FastAPI
from httpx2 import ASGITransport, AsyncClient
from redis.asyncio import Redis
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from chat_service.config import Settings, get_settings
from chat_service.core.cassandra_manager import CassandraManager, connect_driver
from chat_service.core.redis_manager import RedisManagerError
from chat_service.gateway.hub import Gateway
from chat_service.gateway.protocol import MESSAGES
from chat_service.server import websocket_limits

load_dotenv()  # a local .env may set TEST_REDIS_URL (real environment variables win)

# A Redis db the tests may wipe (15 locally and in CI): NEVER the one you develop against.
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL")
needs_redis = pytest.mark.skipif(
    not TEST_REDIS_URL, reason="TEST_REDIS_URL not set (see README, 'Everyday commands')"
)
_TEST_REDIS = TEST_REDIS_URL or "redis://localhost:6379/15"
# Required by Settings. Set before chat_service.main is imported anywhere (it builds the app at
# import), which is why this file imports it only inside fixtures.
os.environ.setdefault("SHARED_REDIS_URL", _TEST_REDIS)
INTERNAL_TOKEN = "test-internal-token"
os.environ.setdefault("INTERNAL_API_TOKEN", INTERNAL_TOKEN)

# A Cassandra for the tests (e.g. 127.0.0.1 with compose.yaml): they create and use their own
# keyspace, never `chat`.
TEST_CASSANDRA_HOSTS = os.environ.get("TEST_CASSANDRA_HOSTS")
TEST_CASSANDRA_PORT = int(os.environ.get("TEST_CASSANDRA_PORT", "9042"))
TEST_KEYSPACE = "chat_test"
needs_cassandra = pytest.mark.skipif(
    not TEST_CASSANDRA_HOSTS,
    reason="TEST_CASSANDRA_HOSTS not set (see README, 'Everyday commands')",
)

JWKS_URL = "http://auth.test/auth/.well-known/jwks.json"
ISSUER = "auth-service"


# ---- settings ----


@pytest.fixture
def settings_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[pytest.MonkeyPatch]:
    """Settings read only from the environment (run where there is no .env file), re-read for each
    test. Tests set env vars on the returned monkeypatch; every change is undone afterwards."""
    monkeypatch.chdir(tmp_path)
    for name in (
        "ENVIRONMENT",
        "LOG_LEVEL",
        "POD_NAME",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "CASSANDRA_HOSTS",
        "CASSANDRA_PORT",
        "CASSANDRA_KEYSPACE",
        "CASSANDRA_USERNAME",
        "CASSANDRA_PASSWORD",
        "AUTH_INTERNAL_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SHARED_REDIS_URL", _TEST_REDIS)
    monkeypatch.setenv("INTERNAL_API_TOKEN", INTERNAL_TOKEN)
    get_settings.cache_clear()
    yield monkeypatch
    get_settings.cache_clear()


@pytest.fixture
def app(settings_env: pytest.MonkeyPatch) -> FastAPI:
    """A fresh app with known settings (pod "test-pod"), without its lifespan (no Redis)."""
    from chat_service import main  # the first import builds an app too, with other settings

    settings_env.setenv("POD_NAME", "test-pod")
    get_settings.cache_clear()
    return main.create_app()


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    """An HTTP client that calls the app in-process (no server, no network, no lifespan)."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


# ---- a fake auth-service: signing key, tokens, JWKS ----


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class SigningKey:
    """An Ed25519 key like auth-service's, with its RFC 7638 kid."""

    def __init__(self) -> None:
        self.private = Ed25519PrivateKey.generate()
        raw = self.private.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw
        )
        self.jwk = {"kty": "OKP", "crv": "Ed25519", "x": _b64url(raw)}
        canonical = json.dumps(self.jwk, separators=(",", ":"), sort_keys=True)
        self.kid = _b64url(hashlib.sha256(canonical.encode()).digest())


@dataclass
class FakeAuth:
    """auth-service's JWKS endpoint. `up = False` makes it unreachable; `fetches` counts calls.
    Also its internal user check: `users` maps user ids to "active" / "blocked" (others: 404);
    `user_checks` counts the calls. And its device lists: `devices` maps user ids to their device
    ids (others: 404 unknown_user); `device_list_calls` counts the calls."""

    keys: list[SigningKey] = field(default_factory=lambda: [SigningKey()])
    up: bool = True
    fetches: int = 0
    users: dict[str, str] = field(default_factory=dict)
    user_checks: int = 0
    devices: dict[str, list[str]] = field(default_factory=dict)
    device_list_calls: int = 0

    @property
    def key(self) -> SigningKey:
        return self.keys[0]

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/internal/users/") and request.url.path.endswith(
            "/devices"
        ):
            return self.device_list(request)
        if request.url.path.startswith("/internal/users/"):
            return self.user_check(request)
        self.fetches += 1
        if not self.up:
            raise httpx.ConnectError("auth-service is down", request=request)
        document = {
            "keys": [{**k.jwk, "kid": k.kid, "alg": "EdDSA", "use": "sig"} for k in self.keys]
        }
        return httpx.Response(200, json=document)

    def user_check(self, request: httpx.Request) -> httpx.Response:
        self.user_checks += 1
        if request.headers.get("X-Internal-Token") != INTERNAL_TOKEN:
            return httpx.Response(401, json={"error": "unauthorized"})
        user_id = request.url.path.removeprefix("/internal/users/")
        status = self.users.get(user_id)
        if status is None:
            return httpx.Response(404, json={"error": "unknown_user", "message": "no such user"})
        return httpx.Response(200, json={"user_id": user_id, "status": status})

    def device_list(self, request: httpx.Request) -> httpx.Response:
        self.device_list_calls += 1
        if request.headers.get("X-Internal-Token") != INTERNAL_TOKEN:
            return httpx.Response(401, json={"error": "unauthorized"})
        user_id = request.url.path.removeprefix("/internal/users/").removesuffix("/devices")
        devices = self.devices.get(user_id)
        if devices is None:
            return httpx.Response(404, json={"error": "unknown_user", "message": "no such user"})
        return httpx.Response(200, json={"device_ids": devices})

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def token(
        self,
        *,
        device_id: str | None = None,
        user_id: str | None = None,
        key: SigningKey | None = None,
        ttl: int = 900,
        issued_ago: int = 0,
        drop: tuple[str, ...] = (),
        **overrides: Any,
    ) -> str:
        """An access token like auth-service issues; `overrides` / `drop` change its claims."""
        signer = key or self.key
        now = int(time.time()) - issued_ago
        claims: dict[str, Any] = {
            "iss": ISSUER,
            "sub": user_id or str(uuid.uuid7()),
            "did": device_id or str(uuid.uuid7()),
            "iat": now,
            "exp": now + ttl,
            "jti": str(uuid.uuid7()),
            **overrides,
        }
        for name in drop:
            claims.pop(name)
        return jwt.encode(claims, signer.private, algorithm="EdDSA", headers={"kid": signer.kid})


@pytest.fixture
def fake_auth(monkeypatch: pytest.MonkeyPatch) -> FakeAuth:
    from chat_service import main

    auth = FakeAuth()
    monkeypatch.setattr(main, "make_jwks_transport", auth.transport)
    monkeypatch.setattr(main, "make_auth_internal_transport", auth.transport)
    return auth


# ---- Redis ----


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
    """A client on the test db, wiped before the test."""
    r = Redis.from_url(_TEST_REDIS, decode_responses=True)
    await r.flushdb()
    yield r
    await r.aclose()


# ---- the running server ----


# Gateway settings for the tests: the sweeps run only when a test calls them (heartbeat_round,
# revoked_round), so nothing happens behind a test's back.
_TEST_ENV = {
    "JWKS_URL": JWKS_URL,
    "HEARTBEAT_INTERVAL_SECONDS": "3600",
    "REVOKED_CHECK_INTERVAL_SECONDS": "3600",
    "REDIS_STARTUP_TIMEOUT_SECONDS": "5",
    "CHAT_CHECK_INTERVAL_SECONDS": "3600",  # chat_round only when a test calls it
    "METRICS_PORT": "0",  # any free port (several servers may run at once)
}


@dataclass
class Server:
    app: FastAPI
    url: str  # ws://127.0.0.1:<port>/ws
    http_url: str
    uvicorn: uvicorn.Server
    task: asyncio.Task[None]

    @property
    def gateway(self) -> Gateway:
        gateway: Gateway = self.app.state.gateway
        return gateway

    async def stop(self) -> None:
        self.uvicorn.should_exit = True
        await asyncio.wait_for(self.task, timeout=10)


StartServer = Callable[..., Awaitable[Server]]


@pytest.fixture
async def start_server(
    settings_env: pytest.MonkeyPatch, fake_auth: FakeAuth, redis: Redis
) -> AsyncIterator[StartServer]:
    """`await start_server(SETTING="value", ...)`: the app in a real uvicorn server."""
    from chat_service import main

    servers: list[Server] = []

    async def start(**env: str) -> Server:
        settings_env.setenv("POD_NAME", f"test-{uuid.uuid4().hex[:8]}")  # own channel per test
        if "CASSANDRA_HOSTS" not in env:  # no Cassandra: the chat module answers unavailable
            settings_env.setattr(main, "make_cassandra_manager", never_connecting_cassandra)
        for name, value in {**_TEST_ENV, **env}.items():
            settings_env.setenv(name, value)
        get_settings.cache_clear()
        app = main.create_app()
        # The same WebSocket limits as production (chat_service/server.py).
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=0,
            log_config=None,
            lifespan="on",
            **websocket_limits(get_settings()),
        )
        server = uvicorn.Server(config)
        task = asyncio.create_task(server.serve())
        while not server.started:
            if task.done():
                task.result()  # startup failed: raise its error
                raise RuntimeError("uvicorn stopped during startup")
            await asyncio.sleep(0.01)
        port = server.servers[0].sockets[0].getsockname()[1]
        running = Server(app, f"ws://127.0.0.1:{port}/ws", f"http://127.0.0.1:{port}", server, task)
        servers.append(running)
        await eventually(lambda: _subscribed(running), wait=5)
        return running

    yield start
    for running in servers:
        if not running.task.done():
            await running.stop()


async def _subscribed(server: Server) -> bool:
    return server.gateway.redis.is_subscribed


@pytest.fixture
async def server(start_server: StartServer) -> Server:
    return await start_server()


# ---- WebSocket client helpers ----


async def recv(ws: ClientConnection, wait: float = 3.0) -> dict[str, Any]:
    """The next frame as a dict (fails the test after `wait` seconds)."""
    data = await asyncio.wait_for(ws.recv(), wait)
    frame: dict[str, Any] = json.loads(data)
    return frame


async def send(ws: ClientConnection, frame: dict[str, Any]) -> None:
    await ws.send(json.dumps(frame))


async def frames_until_closed(
    ws: ClientConnection, wait: float = 3.0
) -> tuple[list[dict[str, Any]], int | None]:
    """Every frame until the server closes the socket, and the close code."""
    frames: list[dict[str, Any]] = []
    try:
        while True:
            frames.append(await recv(ws, wait))
    except ConnectionClosed:
        return frames, ws.close_code


async def assert_open(ws: ClientConnection) -> None:
    """The socket still works: a ping gets its pong."""
    await send(ws, {"type": "ping"})
    assert await recv(ws) == {"type": "pong"}


def gateway_error(code: str, **extra: Any) -> dict[str, Any]:
    """An error frame as the gateway sends it: every one has its code's message (§1)."""
    return {"type": "error", "error": code, "message": MESSAGES[code], **extra}


def auth_frame(token: str, **extra: Any) -> dict[str, Any]:
    return {"type": "auth", "token": token, "protocol": 1, **extra}


@dataclass
class Device:
    ws: ClientConnection
    device_id: str
    user_id: str
    exp: int


Connect = Callable[..., Awaitable[Device]]


@pytest.fixture
async def connect_device(fake_auth: FakeAuth) -> AsyncIterator[Connect]:
    """`await connect_device(server)`: a socket that is authenticated (auth_ok received)."""
    sockets: list[ClientConnection] = []

    async def open_device(
        server: Server, *, device_id: str | None = None, token: str | None = None
    ) -> Device:
        device_id = device_id or str(uuid.uuid7())
        user_id = str(uuid.uuid7())
        ws = await connect(server.url)
        sockets.append(ws)
        await send(ws, auth_frame(token or fake_auth.token(device_id=device_id, user_id=user_id)))
        ok = await recv(ws)
        assert ok["type"] == "auth_ok", ok
        return Device(ws, device_id, user_id, ok["exp"])

    yield open_device
    for ws in sockets:
        await ws.close()


async def eventually(check: Callable[[], Awaitable[bool]], wait: float = 3.0) -> None:
    """Wait until `check()` is true (for things that happen in another task)."""
    deadline = time.monotonic() + wait
    while not await check():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.02)


# ---- the chat backend ----


class FakeBackend:
    """A chat backend (gateway/backend.py) answering with `handle`; `up` is its available()."""

    def __init__(
        self, handle: Callable[[dict[str, Any]], Awaitable[list[dict[str, Any]]]], up: bool = True
    ) -> None:
        self._handle = handle
        self.up = up

    async def handle(self, envelope: dict[str, Any]) -> list[dict[str, Any]]:
        return await self._handle(envelope)

    def available(self) -> bool:
        return self.up


# ---- Cassandra ----


def _refuse_connection() -> Any:
    raise ConnectionRefusedError("no Cassandra in this test")


def never_connecting_cassandra(settings: Settings, tracer: Any = None) -> CassandraManager:
    """A CassandraManager whose first connection never succeeds (one attempt, then it waits)."""
    return CassandraManager(
        _refuse_connection,
        call_timeout_seconds=1,
        failure_threshold=3,
        connect_retry_seconds=3600,
        probe_interval_seconds=3600,
        outage_probe_interval_seconds=3600,
    )


def _cql_statements(path: Path) -> list[str]:
    """The statements of a .cql file (comments dropped, split on `;`)."""
    lines = [line.split("--", 1)[0] for line in path.read_text().splitlines()]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


@pytest.fixture(scope="session")
def cassandra_keyspace() -> str:
    """The test keyspace with the tables of tests/cql/schema.cql (created once per run)."""
    assert TEST_CASSANDRA_HOSTS
    from cassandra.cluster import Cluster

    cluster = Cluster(TEST_CASSANDRA_HOSTS.split(","), port=TEST_CASSANDRA_PORT)
    try:
        session = cluster.connect()
        session.execute(
            f"CREATE KEYSPACE IF NOT EXISTS {TEST_KEYSPACE} WITH replication = "
            "{'class': 'SimpleStrategy', 'replication_factor': 1}"
        )
        session.set_keyspace(TEST_KEYSPACE)
        for statement in _cql_statements(Path(__file__).parent / "cql" / "schema.cql"):
            session.execute(statement)
    finally:
        cluster.shutdown()
    return TEST_KEYSPACE


def connect_test_cassandra(keyspace: str) -> Any:
    assert TEST_CASSANDRA_HOSTS
    return connect_driver(
        TEST_CASSANDRA_HOSTS.split(","), TEST_CASSANDRA_PORT, keyspace, None, None, 5.0
    )


@pytest.fixture
async def cassandra(cassandra_keyspace: str) -> AsyncIterator[CassandraManager]:
    """A real CassandraManager on the test keyspace, connected."""
    manager = CassandraManager(
        functools.partial(connect_test_cassandra, cassandra_keyspace),
        call_timeout_seconds=5,
        failure_threshold=3,
        connect_retry_seconds=0.5,
        probe_interval_seconds=3600,
        outage_probe_interval_seconds=3600,
    )
    manager.start()

    async def connected() -> bool:
        return manager.has_session

    await eventually(connected, wait=30)
    yield manager
    await manager.stop()


# Nothing listens on port 1: every command fails at once ("connection refused").
DEAD_REDIS_URL = "redis://127.0.0.1:1/15"


def dead_redis() -> Redis:
    return Redis.from_url(DEAD_REDIS_URL, socket_connect_timeout=0.2, socket_timeout=0.2)


async def enter_outage(gateway: Gateway) -> None:
    """Put the gateway in outage mode: failed calls open its RedisManager (R8). Redis itself
    stays up, so the manager's probe can close it again (`recover`, or its own loop after
    OUTAGE_HEARTBEAT_INTERVAL_SECONDS)."""
    manager = gateway.redis
    good = manager.client
    dead = dead_redis()
    manager.client = dead
    try:
        while not manager.is_open:
            with contextlib.suppress(RedisManagerError):
                await manager.get("any")
    finally:
        manager.client = good
        await dead.aclose()
    assert gateway.outage


async def recover(gateway: Gateway) -> None:
    """Redis is back: the manager's probe round closes it, then a heartbeat round (which the
    gateway also starts on its own) ends outage mode if every conn: key was written."""
    await gateway.redis.probe_round()
    assert not gateway.redis.is_open
    await gateway.heartbeat_round()
