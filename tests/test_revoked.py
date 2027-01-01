"""The pod's local revoked list (docs/GATEWAY.md R4): filled from revoked checks, close_device
pushes and SCANs; checked before Redis; entries expire 17 min after the pod first saw them."""

import json
import uuid
from typing import Any

import pytest
from opentelemetry.trace import NoOpTracer
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from websockets.asyncio.client import connect

from chat_service.config import get_settings
from chat_service.core.redis_manager import (
    RedisCallFailed,
    RedisManager,
    RedisUnavailableAtStartup,
)
from chat_service.gateway.hub import Gateway
from chat_service.gateway.revoked_list import RevokedList
from tests.conftest import (
    Connect,
    FakeAuth,
    Server,
    StartServer,
    auth_frame,
    enter_outage,
    eventually,
    frames_until_closed,
    needs_redis,
    send,
)


def hits(source: str) -> float:
    value = REGISTRY.get_sample_value("gateway_revoked_hits_total", {"source": source})
    return value or 0.0


def cached() -> float | None:
    return REGISTRY.get_sample_value("gateway_revoked_cached")


async def connect_signed_out(server: Server, fake_auth: FakeAuth, device_id: str) -> None:
    """A connect for `device_id` is refused: signed_out, 4004."""
    async with connect(server.url) as ws:
        await send(ws, auth_frame(fake_auth.token(device_id=device_id)))
        assert await frames_until_closed(ws) == ([{"type": "signed_out"}], 4004)


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


# ---- the list itself (no Redis) ----


def test_an_entry_expires_17_min_after_it_was_first_seen() -> None:
    clock = Clock()
    revoked = RevokedList(clock=clock)
    assert revoked.add("d1") is True  # new
    clock.now += 600
    assert revoked.add("d1") is False  # seen again: NOT extended
    clock.now += 419
    assert revoked.has("d1")  # 1019 s after the first sighting
    clock.now += 1
    assert not revoked.has("d1")  # 1020 s: gone, even before a purge
    assert revoked.add("d1") is True  # seen again after expiry: a new entry
    assert revoked.has("d1")


def test_purge_drops_expired_entries_and_the_gauge_follows() -> None:
    clock = Clock()
    revoked = RevokedList(clock=clock)
    revoked.add("old")
    clock.now += 1000
    revoked.add("new")
    assert (len(revoked), cached()) == (2, 2)
    clock.now += 30  # "old" expired, "new" not
    revoked.purge()
    assert (len(revoked), cached()) == (1, 1)
    assert revoked.has("new") and not revoked.has("old")


# ---- filled from every source ----


@needs_redis
async def test_a_redis_hit_fills_the_list_and_survives_redis_losing_its_data(
    server: Server, fake_auth: FakeAuth, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    device_id = str(uuid.uuid7())
    await redis.set(f"revoked:device:{device_id}", "1")
    before = (hits("connect"), hits("cache"))
    await connect_signed_out(server, fake_auth, device_id)  # found in Redis
    assert server.gateway.revoked.has(device_id)
    await redis.delete(f"revoked:device:{device_id}")  # Redis lost its data
    gets: list[str] = []
    real_get = server.gateway.redis.client.get

    async def counting_get(key: str) -> Any:
        gets.append(key)
        return await real_get(key)

    monkeypatch.setattr(server.gateway.redis.client, "get", counting_get)
    await connect_signed_out(server, fake_auth, device_id)  # still refused, from the list
    assert f"revoked:device:{device_id}" not in gets  # no Redis call for it
    assert (hits("connect"), hits("cache")) == (before[0] + 1, before[1] + 1)


@needs_redis
async def test_a_frame_hit_fills_the_list(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    before = hits("frame")
    await send(device.ws, {"type": "ping"})
    assert (await frames_until_closed(device.ws))[1] == 4004
    assert server.gateway.revoked.has(device.device_id)
    assert hits("frame") == before + 1


@needs_redis
async def test_the_minute_sweep_fills_the_list_and_asks_redis_only_for_the_others(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = server.gateway
    in_redis = await connect_device(server)
    known = await connect_device(server)
    await redis.set(f"revoked:device:{in_redis.device_id}", "1")
    gateway.revoked.add(known.device_id)  # e.g. from a push that reached us while it reconnected
    calls: list[list[str]] = []
    real_mget = gateway.redis.client.mget

    async def counting_mget(keys: list[str]) -> Any:
        calls.append(keys)
        return await real_mget(keys)

    monkeypatch.setattr(gateway.redis.client, "mget", counting_mget)
    before = (hits("minute"), hits("cache"))
    await gateway.revoked_round()
    assert calls == [[f"revoked:device:{in_redis.device_id}"]]
    assert gateway.revoked.has(in_redis.device_id)
    assert (await frames_until_closed(in_redis.ws))[1] == 4004
    assert (await frames_until_closed(known.ws))[1] == 4004
    assert (hits("minute"), hits("cache")) == (before[0] + 1, before[1] + 1)


@needs_redis
async def test_a_close_device_push_fills_the_list_even_for_a_device_not_here(
    server: Server, fake_auth: FakeAuth, redis: Redis
) -> None:
    device_id = str(uuid.uuid7())  # never connected to this pod
    await redis.publish(
        f"gateway:{server.gateway.gateway_id}",
        json.dumps({"type": "close_device", "device_id": device_id}),
    )

    async def known() -> bool:
        return server.gateway.revoked.has(device_id)

    await eventually(known)
    await connect_signed_out(server, fake_auth, device_id)  # no Redis key: refused from the list


@needs_redis
async def test_the_startup_scan_fills_the_list_before_sockets_are_accepted(
    start_server: StartServer, fake_auth: FakeAuth, redis: Redis
) -> None:
    revoked_ids = [str(uuid.uuid7()) for _ in range(3)]
    for device_id in revoked_ids:
        await redis.set(f"revoked:device:{device_id}", "1")
    scans_before = REGISTRY.get_sample_value("gateway_revoked_scan_seconds_count") or 0.0
    server = await start_server()  # returns once uvicorn accepts connections
    assert all(server.gateway.revoked.has(d) for d in revoked_ids)
    assert REGISTRY.get_sample_value("gateway_revoked_scan_seconds_count") == scans_before + 1
    before = hits("cache")
    await connect_signed_out(server, fake_auth, revoked_ids[0])
    assert hits("cache") == before + 1


@needs_redis
async def test_the_periodic_scan_runs_on_its_own(start_server: StartServer, redis: Redis) -> None:
    server = await start_server(REVOKED_SCAN_INTERVAL_SECONDS="0.1")
    device_id = str(uuid.uuid7())
    await redis.set(f"revoked:device:{device_id}", "1")

    async def scanned() -> bool:
        return server.gateway.revoked.has(device_id)

    await eventually(scanned)


@needs_redis
async def test_a_device_the_scan_finds_connected_here_is_signed_out_at_once(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    before = (hits("scan"), hits("minute"))
    await server.gateway.revoked_scan_round()  # not the minute sweep
    assert await frames_until_closed(device.ws) == ([{"type": "signed_out"}], 4004)
    assert (hits("scan"), hits("minute")) == (before[0] + 1, before[1])


@needs_redis
async def test_a_device_a_check_signed_out_is_not_signed_out_or_counted_again(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    before = (hits("frame"), hits("scan"), hits("push"))
    await send(device.ws, {"type": "ping"})  # the frame check finds it and signs it out

    async def found_by_the_check() -> bool:
        return server.gateway.revoked.has(device.device_id)

    await eventually(found_by_the_check)
    await server.gateway.revoked_scan_round()  # finds it again (the socket may still be open)
    await redis.publish(
        f"gateway:{server.gateway.gateway_id}",
        json.dumps({"type": "close_device", "device_id": device.device_id}),
    )
    assert await frames_until_closed(device.ws) == ([{"type": "signed_out"}], 4004)
    assert (hits("frame"), hits("scan"), hits("push")) == (before[0] + 1, before[1], before[2])


@needs_redis
async def test_a_push_then_the_scan_sign_out_and_count_once(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    before = (hits("push"), hits("scan"))
    server.gateway._on_channel_message(
        f"gateway:{server.gateway.gateway_id}",
        json.dumps({"type": "close_device", "device_id": device.device_id}),
    )
    await server.gateway.revoked_scan_round()  # same moment: the sign-out task hasn't run yet
    assert await frames_until_closed(device.ws) == ([{"type": "signed_out"}], 4004)
    assert (hits("push"), hits("scan")) == (before[0] + 1, before[1])


# ---- while Redis is unavailable ----


@needs_redis
async def test_a_known_device_is_refused_while_redis_is_unavailable(
    start_server: StartServer, fake_auth: FakeAuth, redis: Redis
) -> None:
    server = await start_server(OUTAGE_HEARTBEAT_INTERVAL_SECONDS="60")  # stays open
    device_id = str(uuid.uuid7())
    server.gateway.revoked.add(device_id)
    await enter_outage(server.gateway)
    await connect_signed_out(server, fake_auth, device_id)


@needs_redis
async def test_the_scan_round_purges_and_is_skipped_while_open(
    start_server: StartServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = await start_server(OUTAGE_HEARTBEAT_INTERVAL_SECONDS="60")
    gateway = server.gateway
    clock = Clock()
    gateway.revoked._clock = clock  # the same list, on a fake clock
    gateway.revoked.add("expired")
    clock.now += 2000
    await enter_outage(gateway)
    scans: list[bool] = []
    monkeypatch.setattr(gateway.redis.client, "scan", lambda *a, **k: scans.append(True))
    await gateway.revoked_scan_round()  # no error: just skipped
    assert scans == []
    assert len(gateway.revoked) == 0  # purged anyway


@needs_redis
async def test_a_scan_failing_midway_keeps_what_it_found(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = server.gateway
    calls = 0

    async def scan_fails_on_the_second_batch(cursor: int, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RedisConnectionError("gone")
        return 7, ["revoked:device:found-first"]

    monkeypatch.setattr(gateway.redis.client, "scan", scan_fails_on_the_second_batch)
    await gateway.revoked_scan_round()
    assert gateway.revoked.has("found-first")
    assert gateway.redis._failures_in_a_row == 1  # one failure for the whole scan


# ---- startup ----


def _gateway(manager: RedisManager) -> Gateway:
    async def no_chat(envelope: dict[str, Any]) -> list[dict[str, Any]]:
        return []

    verifier: Any = None  # not used before a socket connects
    return Gateway(get_settings(), manager, verifier, no_chat, NoOpTracer())


@needs_redis
async def test_the_first_scan_is_retried_then_gives_up(
    settings_env: pytest.MonkeyPatch, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    from chat_service.main import make_redis_manager

    settings_env.setenv("POD_NAME", f"test-{uuid.uuid4().hex[:8]}")
    settings_env.setenv("REDIS_STARTUP_TIMEOUT_SECONDS", "10")
    manager = make_redis_manager(get_settings(), "gateway")
    await manager.start()
    attempts = 0
    real_scan = RedisManager.scan

    async def flaky_scan(self: RedisManager, *args: Any) -> None:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RedisCallFailed("scan")  # like a pod still blocked by the NetworkPolicy
        await real_scan(self, *args)

    monkeypatch.setattr(RedisManager, "scan", flaky_scan)
    gateway = _gateway(manager)
    await gateway.start()
    assert attempts == 3
    await gateway.stop()

    get_settings.cache_clear()
    settings_env.setenv("REDIS_STARTUP_TIMEOUT_SECONDS", "0.3")

    async def failing_scan(self: RedisManager, *args: Any) -> None:
        raise RedisCallFailed("scan")

    monkeypatch.setattr(RedisManager, "scan", failing_scan)
    with pytest.raises(RedisUnavailableAtStartup):
        await _gateway(manager).start()
    await manager.stop()
