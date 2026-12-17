"""Registry, holder channel and sweeps (R2, R4.3), startup and shutdown (R9). The Redis circuit
breaker (R8) is in test_breaker.py."""

import asyncio
import json
import uuid
from typing import Any

import pytest
from opentelemetry.trace import NoOpTracer
from redis.asyncio import Redis
from websockets.asyncio.client import connect

from chat_service.config import get_settings
from chat_service.gateway.hub import Gateway, RedisUnavailableAtStartup
from chat_service.gateway.tokens import Jwks, TokenVerifier
from tests.conftest import (
    JWKS_URL,
    Connect,
    FakeAuth,
    Server,
    StartServer,
    assert_open,
    eventually,
    frames_until_closed,
    needs_redis,
)

pytestmark = needs_redis

# Nothing listens on port 1: every command fails at once ("connection refused").
DEAD_REDIS_URL = "redis://127.0.0.1:1/15"


def dead_redis() -> Redis:
    return Redis.from_url(DEAD_REDIS_URL, socket_connect_timeout=0.2, socket_timeout=0.2)


async def publish(redis: Redis, server: Server, message: dict[str, Any] | str) -> int:
    data = message if isinstance(message, str) else json.dumps(message)
    receivers: int = await redis.publish(f"gateway:{server.gateway.gateway_id}", data)
    return receivers


# ---- heartbeat (R2.2) ----


async def test_heartbeat_rewrites_a_missing_key_and_refreshes_ours(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    lost = await connect_device(server)
    kept = await connect_device(server)
    await redis.delete(f"conn:{lost.device_id}")
    await redis.expire(f"conn:{kept.device_id}", 10)
    await server.gateway.heartbeat_round()
    assert await redis.get(f"conn:{lost.device_id}") == server.gateway.gateway_id
    assert await redis.ttl(f"conn:{lost.device_id}") > 80
    assert await redis.ttl(f"conn:{kept.device_id}") > 80


async def test_heartbeat_closes_a_socket_taken_by_another_gateway(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    await redis.set(f"conn:{device.device_id}", "another-gateway", ex=90)
    await server.gateway.heartbeat_round()
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([{"type": "error", "error": "replaced"}], 4006)
    await asyncio.sleep(0.1)
    assert await redis.get(f"conn:{device.device_id}") == "another-gateway"  # not deleted


async def test_the_heartbeat_loop_runs_on_its_own(
    start_server: StartServer, connect_device: Connect, redis: Redis
) -> None:
    server = await start_server(HEARTBEAT_INTERVAL_SECONDS="0.1")
    device = await connect_device(server)
    await redis.delete(f"conn:{device.device_id}")

    async def rewritten() -> bool:
        return await redis.exists(f"conn:{device.device_id}") == 1

    await eventually(rewritten)


# ---- holder channel (R2.4) ----


async def test_close_device_signs_the_device_out(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    # Exactly what auth-service publishes (services/gateway_channel.py).
    message = json.dumps(
        {"type": "close_device", "device_id": device.device_id}, separators=(",", ":")
    )
    assert await publish(redis, server, message) == 1
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([{"type": "signed_out"}], 4004)

    async def released() -> bool:
        return await redis.get(f"conn:{device.device_id}") is None

    await eventually(released)


async def test_other_channel_messages_are_ignored(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    for message in (
        {"type": "close_device", "device_id": str(uuid.uuid7())},  # not ours
        {"type": "deliver", "device_id": device.device_id, "frame": {}},  # later (step 5)
        {"type": "close_device"},  # no device id
        "not json",
        "[1]",
    ):
        await publish(redis, server, message)
    await asyncio.sleep(0.3)
    await assert_open(device.ws)
    # The listener survived them all.
    await publish(redis, server, {"type": "close_device", "device_id": device.device_id})
    assert (await frames_until_closed(device.ws))[1] == 4004


# ---- the minute sweep (R4.3) ----


async def test_the_revoked_sweep_uses_one_mget(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    revoked = await connect_device(server)
    fine = await connect_device(server)
    await redis.set(f"revoked:device:{revoked.device_id}", "1")
    registry = server.gateway.registry
    calls: list[list[str]] = []
    original_mget = registry.redis.mget

    async def counting_mget(keys: list[str]) -> list[Any]:
        calls.append(keys)
        return await original_mget(keys)

    monkeypatch.setattr(registry.redis, "mget", counting_mget)
    await server.gateway.revoked_round()
    assert len(calls) == 1
    assert sorted(calls[0]) == sorted(
        [
            f"revoked:device:{revoked.device_id}",
            f"revoked:device:{fine.device_id}",
            "revoked:synced",  # the marker, in the same MGET (R8)
        ]
    )
    assert await frames_until_closed(revoked.ws) == ([{"type": "signed_out"}], 4004)
    await assert_open(fine.ws)


# ---- startup and shutdown (R9) ----


def _gateway(redis: Redis, fake_auth: FakeAuth) -> Gateway:
    import httpx

    settings = get_settings()
    jwks = Jwks(
        httpx.AsyncClient(transport=fake_auth.transport()),
        JWKS_URL,
        cache_seconds=300,
        refetch_min_seconds=30,
    )
    verifier = TokenVerifier(jwks, issuer="auth-service", leeway_seconds=30)

    async def no_chat(envelope: dict[str, Any]) -> list[dict[str, Any]]:
        return []

    return Gateway(settings, redis, verifier, no_chat, NoOpTracer())


async def test_startup_gives_up_when_redis_never_answers(
    settings_env: pytest.MonkeyPatch, fake_auth: FakeAuth
) -> None:
    settings_env.setenv("REDIS_STARTUP_TIMEOUT_SECONDS", "0.5")
    gateway = _gateway(dead_redis(), fake_auth)
    with pytest.raises(RedisUnavailableAtStartup):
        await gateway.start()


async def test_startup_retries_until_redis_answers(
    settings_env: pytest.MonkeyPatch,
    fake_auth: FakeAuth,
    redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings_env.setenv("REDIS_STARTUP_TIMEOUT_SECONDS", "10")
    settings_env.setenv("POD_NAME", f"test-{uuid.uuid4().hex[:8]}")
    gateway = _gateway(redis, fake_auth)
    attempts = 0
    real_ping = gateway.registry.ping

    async def flaky_ping() -> None:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            await dead_redis().ping()  # raises, like a pod blocked by the NetworkPolicy
        await real_ping()

    monkeypatch.setattr(gateway.registry, "ping", flaky_ping)
    await gateway.start()
    assert attempts == 3
    await gateway.stop()


async def test_stop_closes_every_socket_with_1012(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    async with connect(server.url) as unauthenticated:
        await asyncio.sleep(0.1)
        await server.gateway.stop()
        assert await frames_until_closed(device.ws) == ([], 1012)
        assert await frames_until_closed(unauthenticated) == ([], 1012)
    assert await redis.get(f"conn:{device.device_id}") is None
    assert not server.gateway.channel.subscribed.is_set()


async def test_server_shutdown_closes_sockets_with_1012(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    await server.stop()
    assert (await frames_until_closed(device.ws))[1] == 1012
    assert await redis.get(f"conn:{device.device_id}") is None
