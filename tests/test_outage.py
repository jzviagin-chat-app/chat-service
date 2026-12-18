"""Gateway outage mode (docs/GATEWAY.md R8): on when the RedisManager opens; off when the manager
is closed and a heartbeat round sees revoked:synced and rewrote every key. A missing marker on its
own is only reported. The RedisManager's own rules are in test_redis_manager.py."""

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from tests.conftest import (
    SYNCED_MARKER,
    Connect,
    FakeAuth,
    Server,
    StartServer,
    assert_open,
    auth_frame,
    dead_redis,
    enter_outage,
    eventually,
    frames_until_closed,
    needs_redis,
    recover,
    recv,
    send,
)

pytestmark = needs_redis


def openings(trigger: str) -> float:
    return REGISTRY.get_sample_value("gateway_breaker_openings_total", {"trigger": trigger}) or 0.0


def marker_missing_gauge() -> float | None:
    return REGISTRY.get_sample_value("gateway_revoked_marker_missing")


class FlakyMget:
    """Wraps the Redis client's mget: the first `failures` calls raise, the rest go to Redis."""

    def __init__(self, real: Callable[..., Awaitable[Any]], failures: int) -> None:
        self._real = real
        self.failures_left = failures
        self.calls = 0

    async def __call__(self, keys: list[str]) -> list[Any]:
        self.calls += 1
        if self.failures_left > 0:
            self.failures_left -= 1
            raise RedisConnectionError("blip")
        result: list[Any] = await self._real(keys)
        return result


def flaky_mget(server: Server, monkeypatch: pytest.MonkeyPatch, failures: int) -> FlakyMget:
    client = server.gateway.redis.client
    flaky = FlakyMget(client.mget, failures)
    monkeypatch.setattr(client, "mget", flaky)
    return flaky


async def no_outage(server: Server) -> None:
    async def off() -> bool:
        return not server.gateway.outage

    await eventually(off)


# ---- the RedisManager opening ----


async def test_three_failed_calls_turn_it_on(server: Server) -> None:
    gateway = server.gateway
    good = gateway.redis.client
    gateway.redis.client = dead_redis()
    before = openings("failures")
    await gateway.revoked_round()
    await gateway.revoked_round()
    assert not gateway.outage  # 2 failures: still off
    await gateway.revoked_round()
    assert gateway.outage
    assert openings("failures") == before + 1
    gateway.redis.client = good


async def test_a_broken_channel_connection_turns_it_on_until_redis_recovers(
    start_server: StartServer, connect_device: Connect, redis: Redis
) -> None:
    server = await start_server(OUTAGE_HEARTBEAT_INTERVAL_SECONDS="0.1")
    gateway = server.gateway
    device = await connect_device(server)
    before = openings("connection")
    await redis.client_kill_filter(_type="pubsub")  # Redis drops the listener's connection

    async def on() -> bool:
        return gateway.outage

    await eventually(on)
    assert openings("connection") == before + 1
    # The manager subscribes again and closes on its own; the gateway rewrites conn: and ends it.
    await no_outage(server)
    assert await recv(device.ws) == {"type": "resync"}


# ---- retries ----


async def test_a_device_check_retries_once_after_a_blip(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    flaky = flaky_mget(server, monkeypatch, failures=1)
    await send(device.ws, {"type": "ping"})
    assert await frames_until_closed(device.ws) == ([{"type": "signed_out"}], 4004)  # still checked
    assert flaky.calls == 2
    assert server.gateway.redis._failures_in_a_row == 0  # the success reset the count


async def test_two_failed_attempts_accept_and_count_twice(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    flaky = flaky_mget(server, monkeypatch, failures=2)
    await assert_open(device.ws)  # accepted (ARCHITECTURE §5.1)
    assert flaky.calls == 2
    assert server.gateway.redis._failures_in_a_row == 2
    assert not server.gateway.outage


async def test_background_loops_dont_retry(
    server: Server, connect_device: Connect, monkeypatch: pytest.MonkeyPatch
) -> None:
    await connect_device(server)
    flaky = flaky_mget(server, monkeypatch, failures=5)
    await server.gateway.revoked_round()
    assert flaky.calls == 1
    assert server.gateway.redis._failures_in_a_row == 1


# ---- the marker alone: only reported ----


async def test_a_missing_marker_alone_is_only_reported(
    start_server: StartServer,
    connect_device: Connect,
    fake_auth: FakeAuth,
    redis: Redis,
) -> None:
    server = await start_server(OUTAGE_TOKEN_MAX_AGE="60")
    gateway = server.gateway
    device_id = str(uuid.uuid7())
    old = await connect_device(  # a token too old for the outage rule
        server, device_id=device_id, token=fake_auth.token(device_id=device_id, issued_ago=300)
    )
    revoked = await connect_device(server)
    await redis.delete(SYNCED_MARKER)
    before = openings("marker")
    lines: list[str] = []

    class Catch(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(record.getMessage())

    hub_logger = logging.getLogger("chat_service.gateway.hub")  # the app owns the root handlers
    catch = Catch()
    hub_logger.addHandler(catch)
    try:
        await send(old.ws, {"type": "send", "ref": 1})  # its revoked check reads the marker
        # Forwarded as usual (no outage rule): the stub's answer.
        assert await recv(old.ws) == {"type": "error", "error": "unavailable", "ref": 1}
        await assert_open(old.ws)  # a second read: no second log line
        assert not gateway.outage
        assert marker_missing_gauge() == 1
        # A present revoked key still signs the device out.
        await redis.set(f"revoked:device:{revoked.device_id}", "1")
        await send(revoked.ws, {"type": "ping"})
        assert await frames_until_closed(revoked.ws) == ([{"type": "signed_out"}], 4004)
        await redis.set(SYNCED_MARKER, "1")
        await assert_open(old.ws)
        assert marker_missing_gauge() == 0
    finally:
        hub_logger.removeHandler(catch)
    assert lines.count("revoked marker missing") == 1
    assert lines.count("revoked marker back") == 1
    assert openings("marker") == before == 0  # never a trigger
    await assert_open(old.ws)  # no resync either: there was no outage


async def test_every_marker_read_sets_the_gauge(
    server: Server, connect_device: Connect, fake_auth: FakeAuth, redis: Redis
) -> None:
    from websockets.asyncio.client import connect

    gateway = server.gateway
    await redis.delete(SYNCED_MARKER)
    await gateway.revoked_round()  # the minute sweep (no sockets: one MGET of the marker)
    assert marker_missing_gauge() == 1
    await redis.set(SYNCED_MARKER, "1")
    await gateway.heartbeat_round()  # the heartbeat batch
    assert marker_missing_gauge() == 0
    await redis.delete(SYNCED_MARKER)
    async with connect(server.url) as ws:  # the connect check
        await send(ws, auth_frame(fake_auth.token()))
        assert (await recv(ws))["type"] == "auth_ok"
    assert marker_missing_gauge() == 1
    assert not gateway.outage


# ---- while on ----


async def test_calls_are_skipped_while_redis_is_unavailable(
    start_server: StartServer, connect_device: Connect, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = await start_server(OUTAGE_HEARTBEAT_INTERVAL_SECONDS="60")  # no probe meanwhile
    device = await connect_device(server)
    flaky = flaky_mget(server, monkeypatch, failures=3)
    for _ in range(3):
        await server.gateway.revoked_round()
    assert server.gateway.redis.is_open and server.gateway.outage
    sets: list[Any] = []
    monkeypatch.setattr(server.gateway.redis.client, "set", lambda *a, **k: sets.append(a))
    await assert_open(device.ws)  # no revoked check made
    newcomer = await connect_device(server)  # new sockets are accepted, without a conn: write
    await assert_open(newcomer.ws)
    await server.gateway.revoked_round()
    assert flaky.calls == 3
    assert sets == []


async def test_the_outage_rule_while_on(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(OUTAGE_TOKEN_MAX_AGE="60", RENEWAL_GRACE_SECONDS="0.3")
    old_id = str(uuid.uuid7())
    old = await connect_device(
        server, device_id=old_id, token=fake_auth.token(device_id=old_id, issued_ago=300)
    )
    fresh = await connect_device(server)
    await enter_outage(server.gateway)
    await send(fresh.ws, {"type": "send", "ref": 1})  # iat under 120 s: forwarded (stub answers)
    assert await recv(fresh.ws) == {"type": "error", "error": "unavailable", "ref": 1}
    await send(old.ws, {"type": "send", "ref": 2})  # iat too old: renew first
    frames, code = await frames_until_closed(old.ws)
    assert frames == [{"type": "auth_required"}, {"type": "error", "error": "token_expired"}]
    assert code == 4003


async def test_a_renewal_with_a_token_too_old_for_the_outage_is_not_accepted(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(OUTAGE_TOKEN_MAX_AGE="60", RENEWAL_GRACE_SECONDS="0.5")
    device_id = str(uuid.uuid7())
    old_token = fake_auth.token(device_id=device_id, issued_ago=300)
    device = await connect_device(server, device_id=device_id, token=old_token)
    await enter_outage(server.gateway)
    await send(device.ws, {"type": "send", "ref": 1})
    assert await recv(device.ws) == {"type": "auth_required"}  # the grace timer starts
    await send(device.ws, auth_frame(old_token))  # the same old token again
    assert await recv(device.ws) == {"type": "auth_required"}  # not auth_ok
    frames, code = await frames_until_closed(device.ws)  # the grace timer still runs
    assert frames == [{"type": "error", "error": "token_expired"}]
    assert code == 4003


async def test_a_renewal_lets_frames_through_again_while_on(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(OUTAGE_TOKEN_MAX_AGE="60")
    device_id = str(uuid.uuid7())
    device = await connect_device(
        server, device_id=device_id, token=fake_auth.token(device_id=device_id, issued_ago=300)
    )
    await enter_outage(server.gateway)
    await send(device.ws, {"type": "send", "ref": 1})
    assert await recv(device.ws) == {"type": "auth_required"}
    await send(device.ws, auth_frame(fake_auth.token(device_id=device_id)))
    assert (await recv(device.ws))["type"] == "auth_ok"
    await send(device.ws, {"type": "send", "ref": 2})
    assert await recv(device.ws) == {"type": "error", "error": "unavailable", "ref": 2}


async def test_heartbeat_every_3_s_while_on_10_s_otherwise(
    start_server: StartServer, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Scaled down: 0.6 s normally, 0.05 s while on, a recovery window of 0.01 s.
    server = await start_server(
        HEARTBEAT_INTERVAL_SECONDS="0.6",
        OUTAGE_HEARTBEAT_INTERVAL_SECONDS="0.05",
        RECOVERY_FAST_HEARTBEAT_SECONDS="0.01",
    )
    gateway = server.gateway
    real_round = gateway.heartbeat_round
    rounds = 0

    async def counting_round() -> None:
        nonlocal rounds
        rounds += 1
        await real_round()

    monkeypatch.setattr(gateway, "heartbeat_round", counting_round)
    await asyncio.sleep(0.4)
    assert rounds == 0  # the 0.6 s interval hasn't passed yet
    # A Redis restart that lost its data: the manager opens (and soon closes again by itself),
    # the marker stays missing, so outage mode stays on.
    await redis.delete(SYNCED_MARKER)
    await enter_outage(gateway)
    await asyncio.sleep(0.4)
    assert gateway.outage
    assert rounds >= 4  # every 0.05 s, starting right after it turned on
    await redis.set(SYNCED_MARKER, "1")
    await no_outage(server)
    before = rounds
    await asyncio.sleep(0.3)
    assert rounds - before <= 1  # back to 0.6 s


# ---- turning off ----


async def test_redis_down_then_back(server: Server, connect_device: Connect, redis: Redis) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    good = gateway.redis.client
    gateway.redis.client = dead_redis()
    for _ in range(3):
        await gateway.heartbeat_round()
    assert gateway.outage and gateway.redis.is_open
    await gateway.heartbeat_round()  # skipped: stays on
    assert gateway.outage
    await redis.delete(f"conn:{device.device_id}")
    gateway.redis.client = good
    await gateway.redis.probe_round()  # the manager closes; the gateway runs a round at once
    assert not gateway.redis.is_open
    await no_outage(server)
    assert await redis.get(f"conn:{device.device_id}") == gateway.gateway_id  # rewritten
    assert await recv(device.ws) == {"type": "resync"}


async def test_after_a_redis_restart_that_lost_data_it_stays_on_until_the_marker_is_back(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    await enter_outage(gateway)
    await redis.delete(SYNCED_MARKER)  # Redis came back empty
    await recover(gateway)  # the manager is closed, but the marker is missing
    assert gateway.outage
    await gateway.heartbeat_round()
    assert gateway.outage
    await redis.set(SYNCED_MARKER, "1")  # auth-service's per-minute rewrite
    await gateway.heartbeat_round()
    assert not gateway.outage
    assert await recv(device.ws) == {"type": "resync"}
    await assert_open(device.ws)  # one resync only


async def test_it_stays_on_when_a_conn_write_fails(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    gateway = server.gateway
    broken = await connect_device(server)
    await enter_outage(gateway)
    await redis.delete(f"conn:{broken.device_id}")
    await redis.lpush(f"conn:{broken.device_id}", "x")  # a list: the heartbeat script fails on it
    await recover(gateway)
    assert gateway.outage
    await redis.delete(f"conn:{broken.device_id}")
    await gateway.heartbeat_round()
    assert not gateway.outage


async def test_resync_is_sent_once_per_outage(server: Server, connect_device: Connect) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    await enter_outage(gateway)
    await recover(gateway)
    await gateway.heartbeat_round()  # off already: no second resync
    assert await recv(device.ws) == {"type": "resync"}
    await assert_open(device.ws)  # the next frame is the pong, not another resync


# ---- after recovery: 3 s heartbeats for another 30 s ----


async def test_heartbeat_stays_fast_for_a_while_after_it_ended(
    start_server: StartServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Scaled down: normal 5 s, fast 0.05 s, recovery window 0.5 s.
    server = await start_server(
        HEARTBEAT_INTERVAL_SECONDS="5",
        OUTAGE_HEARTBEAT_INTERVAL_SECONDS="0.05",
        RECOVERY_FAST_HEARTBEAT_SECONDS="0.5",
    )
    gateway = server.gateway
    real_round = gateway.heartbeat_round
    rounds = 0

    async def counting_round() -> None:
        nonlocal rounds
        rounds += 1
        await real_round()

    monkeypatch.setattr(gateway, "heartbeat_round", counting_round)
    await enter_outage(gateway)  # the manager's own 0.05 s probe closes it, a round ends it
    await asyncio.sleep(0.3)
    assert not gateway.outage
    assert rounds >= 3, rounds  # still every 0.05 s after it ended
    await asyncio.sleep(0.7)  # the window has ended
    after_window = rounds
    await asyncio.sleep(0.4)
    assert rounds == after_window, (rounds, after_window)  # back to every 5 s


async def test_turning_on_again_cancels_the_recovery_window(start_server: StartServer) -> None:
    server = await start_server(
        HEARTBEAT_INTERVAL_SECONDS="5",
        OUTAGE_HEARTBEAT_INTERVAL_SECONDS="60",
        RECOVERY_FAST_HEARTBEAT_SECONDS="10",
    )
    gateway = server.gateway
    await enter_outage(gateway)
    await recover(gateway)  # ends it: a 10 s window of fast rounds starts
    assert not gateway.outage and gateway.fast_heartbeat_until > 0
    await enter_outage(gateway)
    assert gateway.fast_heartbeat_until == 0.0


async def test_a_socket_that_joins_during_the_closing_round_gets_conn_soon(
    start_server: StartServer,
    connect_device: Connect,
    redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = await start_server(
        HEARTBEAT_INTERVAL_SECONDS="3600",
        OUTAGE_HEARTBEAT_INTERVAL_SECONDS="0.3",
        RECOVERY_FAST_HEARTBEAT_SECONDS="5",
    )
    gateway = server.gateway
    registry = gateway.registry
    real_heartbeat = registry.heartbeat
    real_register = registry.register
    joined: list[str] = []

    async def skipped_register(device_id: str) -> None:
        """Its own conn: write skipped, as while the RedisManager was open."""

    async def heartbeat_with_a_newcomer(device_ids: Any) -> Any:
        # In the round that ends outage mode, after it took its snapshot:
        if not joined and not gateway.redis.is_open:
            monkeypatch.setattr(registry, "register", skipped_register)
            device = await connect_device(server)
            joined.append(device.device_id)
            monkeypatch.setattr(registry, "register", real_register)
        return await real_heartbeat(device_ids)

    monkeypatch.setattr(registry, "heartbeat", heartbeat_with_a_newcomer)
    await enter_outage(gateway)
    await recover(gateway)
    assert not gateway.outage
    assert await redis.get(f"conn:{joined[0]}") is None  # missed by the closing round

    async def written() -> bool:
        return await redis.get(f"conn:{joined[0]}") == gateway.gateway_id

    await eventually(written, wait=2)  # the next fast round writes it
