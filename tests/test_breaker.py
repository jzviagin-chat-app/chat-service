"""The Redis circuit breaker = outage mode (docs/GATEWAY.md R8)."""

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from chat_service.gateway.breaker import RedisBreaker
from tests.conftest import (
    SYNCED_MARKER,
    Connect,
    FakeAuth,
    Server,
    StartServer,
    assert_open,
    auth_frame,
    eventually,
    frames_until_closed,
    needs_redis,
    recv,
    send,
)
from tests.test_registry import dead_redis

pytestmark = needs_redis


def openings(trigger: str) -> float:
    return REGISTRY.get_sample_value("gateway_breaker_openings_total", {"trigger": trigger}) or 0.0


class FlakyMget:
    """Wraps registry.redis.mget: the first `failures` calls raise, the rest go to Redis."""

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
    redis = server.gateway.registry.redis
    flaky = FlakyMget(redis.mget, failures)
    monkeypatch.setattr(redis, "mget", flaky)
    return flaky


# ---- counting failures ----


def test_two_failures_dont_open_three_do_and_a_success_resets() -> None:
    breaker = RedisBreaker(failure_threshold=3)
    breaker.record_failure("x")
    breaker.record_failure("x")
    breaker.record_success()  # resets the count
    breaker.record_failure("x")
    breaker.record_failure("x")
    assert not breaker.open
    before = openings("failures")
    breaker.record_failure("x")
    assert breaker.open
    assert openings("failures") == before + 1


def test_only_the_first_trigger_of_an_outage_is_counted() -> None:
    breaker = RedisBreaker(failure_threshold=3)
    before = (openings("marker"), openings("connection"))
    breaker.trip("marker")
    breaker.trip("connection")
    assert (openings("marker"), openings("connection")) == (before[0] + 1, before[1])
    breaker.close()
    assert not breaker.open and breaker.failures_in_a_row == 0


async def test_three_failed_calls_open_it(server: Server) -> None:
    gateway = server.gateway
    gateway.registry.redis = dead_redis()
    await gateway.revoked_round()
    await gateway.revoked_round()
    assert not gateway.breaker.open  # 2 failures: still closed
    await gateway.revoked_round()
    assert gateway.breaker.open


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
    assert server.gateway.breaker.failures_in_a_row == 0  # the success reset the count


async def test_two_failed_attempts_accept_and_count_twice(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    flaky = flaky_mget(server, monkeypatch, failures=2)
    await assert_open(device.ws)  # accepted (ARCHITECTURE §5.1)
    assert flaky.calls == 2
    assert server.gateway.breaker.failures_in_a_row == 2
    assert not server.gateway.breaker.open


async def test_background_loops_dont_retry(
    server: Server, connect_device: Connect, monkeypatch: pytest.MonkeyPatch
) -> None:
    await connect_device(server)
    flaky = flaky_mget(server, monkeypatch, failures=5)
    await server.gateway.revoked_round()
    assert flaky.calls == 1
    assert server.gateway.breaker.failures_in_a_row == 1


# ---- the three triggers ----


async def test_a_broken_channel_connection_opens_it_and_a_heartbeat_closes_it(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    before = openings("connection")
    await redis.client_kill_filter(_type="pubsub")  # Redis drops the listener's connection

    async def is_open() -> bool:
        return gateway.breaker.open

    await eventually(is_open)
    assert openings("connection") == before + 1
    await gateway.heartbeat_round()  # subscribes again, rewrites conn:, sees the marker
    assert not gateway.breaker.open
    assert gateway.channel.subscribed.is_set()
    assert await recv(device.ws) == {"type": "resync"}


async def test_a_missing_marker_opens_it_with_redis_up(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    await redis.delete(SYNCED_MARKER)
    before = openings("marker")
    await assert_open(device.ws)  # the frame's revoked check read the marker: missing
    assert gateway.breaker.open
    assert openings("marker") == before + 1
    await gateway.heartbeat_round()
    assert gateway.breaker.open  # still missing: stays open
    await redis.set(SYNCED_MARKER, "1")
    await gateway.heartbeat_round()
    assert not gateway.breaker.open
    assert await recv(device.ws) == {"type": "resync"}


async def test_the_minute_sweep_reads_the_marker_too(server: Server, redis: Redis) -> None:
    await redis.delete(SYNCED_MARKER)
    await server.gateway.revoked_round()  # no sockets: still one MGET, of the marker
    assert server.gateway.breaker.open


async def test_a_missing_marker_at_connect_opens_it(
    server: Server, fake_auth: FakeAuth, redis: Redis
) -> None:
    from websockets.asyncio.client import connect

    await redis.delete(SYNCED_MARKER)
    async with connect(server.url) as ws:
        await send(ws, auth_frame(fake_auth.token()))
        assert (await recv(ws))["type"] == "auth_ok"
    assert server.gateway.breaker.open


# ---- while open ----


async def test_calls_are_skipped_while_open(
    server: Server, connect_device: Connect, fake_auth: FakeAuth, monkeypatch: pytest.MonkeyPatch
) -> None:
    device = await connect_device(server)
    server.gateway.breaker.trip("marker")
    flaky = flaky_mget(server, monkeypatch, failures=0)
    sets: list[Any] = []
    monkeypatch.setattr(server.gateway.registry.redis, "set", lambda *a, **k: sets.append(a))
    await assert_open(device.ws)  # no revoked check made
    newcomer = await connect_device(server)  # new sockets are accepted, without a conn: write
    await assert_open(newcomer.ws)
    await server.gateway.revoked_round()
    assert flaky.calls == 0
    assert sets == []


async def test_the_outage_rule_while_open(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(OUTAGE_TOKEN_MAX_AGE="60", RENEWAL_GRACE_SECONDS="0.3")
    old_id = str(uuid.uuid7())
    old = await connect_device(
        server, device_id=old_id, token=fake_auth.token(device_id=old_id, issued_ago=300)
    )
    fresh = await connect_device(server)
    server.gateway.breaker.trip("marker")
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
    server.gateway.breaker.trip("marker")
    await send(device.ws, {"type": "send", "ref": 1})
    assert await recv(device.ws) == {"type": "auth_required"}  # the grace timer starts
    await send(device.ws, auth_frame(old_token))  # the same old token again
    assert await recv(device.ws) == {"type": "auth_required"}  # not auth_ok
    frames, code = await frames_until_closed(device.ws)  # the grace timer still runs
    assert frames == [{"type": "error", "error": "token_expired"}]
    assert code == 4003


async def test_a_renewal_lets_frames_through_again_while_open(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(OUTAGE_TOKEN_MAX_AGE="60")
    device_id = str(uuid.uuid7())
    device = await connect_device(
        server, device_id=device_id, token=fake_auth.token(device_id=device_id, issued_ago=300)
    )
    server.gateway.breaker.trip("marker")
    await send(device.ws, {"type": "send", "ref": 1})
    assert await recv(device.ws) == {"type": "auth_required"}
    await send(device.ws, auth_frame(fake_auth.token(device_id=device_id)))
    assert (await recv(device.ws))["type"] == "auth_ok"
    await send(device.ws, {"type": "send", "ref": 2})
    assert await recv(device.ws) == {"type": "error", "error": "unavailable", "ref": 2}


async def test_heartbeat_every_3_s_while_open_30_s_otherwise(
    start_server: StartServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Scaled down: 0.6 s normally, 0.05 s while open.
    server = await start_server(
        HEARTBEAT_INTERVAL_SECONDS="0.6", OUTAGE_HEARTBEAT_INTERVAL_SECONDS="0.05"
    )
    gateway = server.gateway
    rounds = 0

    async def counting_round() -> None:
        nonlocal rounds
        rounds += 1

    monkeypatch.setattr(gateway, "heartbeat_round", counting_round)
    await asyncio.sleep(0.4)
    assert rounds == 0  # the 0.6 s interval hasn't passed yet
    gateway.breaker.trip("marker")
    await asyncio.sleep(0.4)
    assert rounds >= 4  # every 0.05 s, starting right after the opening
    gateway.breaker.close()
    before = rounds
    await asyncio.sleep(0.3)
    assert rounds - before <= 1  # back to 0.6 s


# ---- closing ----


async def test_redis_down_then_back(server: Server, connect_device: Connect, redis: Redis) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    good = gateway.registry.redis
    gateway.registry.redis = dead_redis()
    for _ in range(3):
        await gateway.heartbeat_round()
    assert gateway.breaker.open
    await gateway.heartbeat_round()  # Redis still down: stays open
    assert gateway.breaker.open
    await redis.delete(f"conn:{device.device_id}")
    gateway.registry.redis = good
    await gateway.heartbeat_round()
    assert not gateway.breaker.open
    assert await redis.get(f"conn:{device.device_id}") == gateway.gateway_id  # rewritten
    assert await recv(device.ws) == {"type": "resync"}


async def test_it_stays_open_without_a_subscription(
    server: Server, connect_device: Connect
) -> None:
    gateway = server.gateway
    await connect_device(server)
    channel = gateway.channel
    good = channel.redis
    channel.redis = dead_redis()
    channel._restart.set()  # make the listener reconnect: it fails against the dead Redis

    async def is_open() -> bool:
        return gateway.breaker.open

    await eventually(is_open)
    await gateway.heartbeat_round()  # conn: and marker fine, but no subscription
    assert gateway.breaker.open
    channel.redis = good
    await gateway.heartbeat_round()
    assert not gateway.breaker.open


async def test_it_stays_open_when_a_conn_write_fails(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    gateway = server.gateway
    broken = await connect_device(server)
    gateway.breaker.trip("marker")
    await redis.delete(f"conn:{broken.device_id}")
    await redis.lpush(f"conn:{broken.device_id}", "x")  # a list: the heartbeat script fails on it
    await gateway.heartbeat_round()
    assert gateway.breaker.open
    await redis.delete(f"conn:{broken.device_id}")
    await gateway.heartbeat_round()
    assert not gateway.breaker.open


async def test_resync_is_sent_once_per_outage(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    gateway.breaker.trip("marker")
    await gateway.heartbeat_round()
    await gateway.heartbeat_round()  # closed already: no second resync
    assert await recv(device.ws) == {"type": "resync"}
    await assert_open(device.ws)  # the next frame is the pong, not another resync


# ---- after recovery: 3 s heartbeats for another 30 s ----


async def test_heartbeat_stays_fast_for_a_while_after_closing(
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
    gateway.breaker.trip("marker")  # the marker is there: the first fast round closes it
    await asyncio.sleep(0.3)
    assert not gateway.breaker.open
    assert rounds >= 3, rounds  # still every 0.05 s after closing
    await asyncio.sleep(0.7)  # the window has ended
    after_window = rounds
    await asyncio.sleep(0.4)
    assert rounds == after_window, (rounds, after_window)  # back to every 5 s


async def test_reopening_cancels_the_recovery_window(
    start_server: StartServer, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = await start_server(
        HEARTBEAT_INTERVAL_SECONDS="5",
        OUTAGE_HEARTBEAT_INTERVAL_SECONDS="0.05",
        RECOVERY_FAST_HEARTBEAT_SECONDS="10",
    )
    gateway = server.gateway
    gateway.breaker.trip("marker")
    await gateway.heartbeat_round()  # closes: a 10 s window of fast rounds starts
    assert not gateway.breaker.open and gateway.fast_heartbeat_until > 0
    await redis.delete(SYNCED_MARKER)  # so the rounds keep it open
    gateway.breaker.trip("marker")

    async def window_cancelled() -> bool:
        return gateway.fast_heartbeat_until == 0.0

    await eventually(window_cancelled)


async def test_a_socket_that_joins_during_the_closing_round_gets_conn_soon(
    start_server: StartServer,
    connect_device: Connect,
    redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = await start_server(
        HEARTBEAT_INTERVAL_SECONDS="3600",
        OUTAGE_HEARTBEAT_INTERVAL_SECONDS="0.1",
        RECOVERY_FAST_HEARTBEAT_SECONDS="5",
    )
    gateway = server.gateway
    registry = gateway.registry
    gateway.breaker.trip("marker")
    real_heartbeat = registry.heartbeat
    joined: list[str] = []

    async def heartbeat_with_a_newcomer(device_ids: Any, probe: str) -> Any:
        if not joined:  # after the round took its snapshot, while the breaker is still open
            device = await connect_device(server)
            joined.append(device.device_id)
        return await real_heartbeat(device_ids, probe)

    monkeypatch.setattr(registry, "heartbeat", heartbeat_with_a_newcomer)
    await gateway.heartbeat_round()
    assert not gateway.breaker.open
    assert await redis.get(f"conn:{joined[0]}") is None  # skipped: the breaker was open

    async def written() -> bool:
        return await redis.get(f"conn:{joined[0]}") == gateway.gateway_id

    await eventually(written, wait=2)  # the next fast round writes it


# ---- the probe: a heartbeat message to ourselves ----


async def test_a_received_probe_changes_nothing(
    server: Server, connect_device: Connect, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = server.gateway
    device = await connect_device(server)
    reconnects: list[bool] = []
    monkeypatch.setattr(gateway.channel, "reconnect", lambda: reconnects.append(True))
    await gateway.heartbeat_round()  # publishes a probe
    probe = gateway.sent_probe
    assert probe is not None
    await gateway.heartbeat_round()  # finds it received, publishes the next one
    assert gateway.channel.last_probe_id is not None
    assert not gateway.breaker.open
    assert reconnects == []
    await assert_open(device.ws)  # no resync, nothing else sent to the device


async def test_a_lost_probe_reconnects_the_listener_and_opens_the_breaker(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = server.gateway
    channel = gateway.channel
    device = await connect_device(server)
    # A listener that silently stops receiving: the probes reach it but are swallowed.
    monkeypatch.setattr(channel, "_record_probe", lambda probe_id: None)
    subscription = channel.subscriptions
    await gateway.heartbeat_round()  # probe 1, swallowed
    before = openings("probe_lost")
    await gateway.heartbeat_round()  # probe 1 lost
    assert gateway.breaker.open
    assert openings("probe_lost") == before + 1
    monkeypatch.undo()  # the new connection receives again

    async def resubscribed() -> bool:
        return channel.subscribed.is_set() and channel.subscriptions > subscription

    await eventually(resubscribed)
    await gateway.heartbeat_round()  # subscribed, probe received, conn: and marker fine
    assert not gateway.breaker.open
    assert await recv(device.ws) == {"type": "resync"}


async def test_a_failed_probe_publish_counts_and_expects_no_probe(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    from redis.asyncio.client import Pipeline

    gateway = server.gateway
    real_publish = Pipeline.publish

    def failing_publish(self: Pipeline, channel: str, message: str) -> Any:
        # A command Redis rejects (wrong number of arguments): its slot holds an exception.
        return self.execute_command("PUBLISH", channel)

    monkeypatch.setattr(Pipeline, "publish", failing_publish)
    await gateway.heartbeat_round()
    assert gateway.breaker.failures_in_a_row == 1
    assert gateway.sent_probe is None  # nothing to wait for
    monkeypatch.setattr(Pipeline, "publish", real_publish)
    before = openings("probe_lost")
    await gateway.heartbeat_round()
    assert openings("probe_lost") == before
    assert not gateway.breaker.open


async def test_a_failed_heartbeat_counts_but_leaves_the_listener_alone(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    gateway = server.gateway
    reconnects: list[bool] = []
    monkeypatch.setattr(gateway.channel, "reconnect", lambda: reconnects.append(True))
    await gateway.heartbeat_round()  # a probe is expected back
    gateway.registry.redis = dead_redis()
    await gateway.heartbeat_round()  # fails (the previous probe arrived)
    await gateway.heartbeat_round()  # fails again, with no probe pending
    assert gateway.breaker.failures_in_a_row == 2
    assert reconnects == []
    assert gateway.channel.subscribed.is_set()


async def test_probes_are_never_forwarded(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    gateway = server.gateway
    device = await connect_device(server)
    forwarded: list[str] = []
    real = gateway.channel._on_message

    async def spy(data: str) -> None:
        forwarded.append(data)
        await real(data)

    monkeypatch.setattr(gateway.channel, "_on_message", spy)
    name = f"gateway:{gateway.gateway_id}"
    # Even one carrying a device_id is not a close_device.
    await redis.publish(
        name, json.dumps({"type": "probe", "id": "p1", "device_id": device.device_id})
    )
    await redis.publish(name, json.dumps({"type": "other"}))

    async def other_seen() -> bool:
        return len(forwarded) == 1

    await eventually(other_seen)
    assert gateway.channel.last_probe_id == "p1"
    assert json.loads(forwarded[0]) == {"type": "other"}
    await assert_open(device.ws)


async def test_subscribed_only_once_redis_confirms_it(
    server: Server, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    from redis.asyncio.client import PubSub

    gateway = server.gateway
    channel = gateway.channel
    name = f"gateway:{gateway.gateway_id}"
    real_get_message = PubSub.get_message
    holding = True

    async def held_back(self: PubSub, *args: Any, **kwargs: Any) -> Any:
        if holding:  # the subscribe confirmation stays unread on the connection
            await asyncio.sleep(0.05)
            return None
        return await real_get_message(self, *args, **kwargs)

    monkeypatch.setattr(PubSub, "get_message", held_back)
    subscription = channel.subscriptions
    channel.reconnect()

    async def redis_has_the_new_subscription() -> bool:
        # The old connection is closed and the new one subscribed, as far as Redis knows.
        return await redis.pubsub_numsub(name) == [(name, 1)] and not channel.subscribed.is_set()

    await eventually(redis_has_the_new_subscription)
    await asyncio.sleep(0.2)
    assert not channel.subscribed.is_set()  # SUBSCRIBE sent, but not confirmed yet
    assert channel.subscriptions == subscription
    await gateway.heartbeat_round()
    assert gateway.sent_probe is None  # published before the confirmation: not expected back
    holding = False

    async def confirmed() -> bool:
        return channel.subscribed.is_set()

    await eventually(confirmed)
    assert channel.subscriptions == subscription + 1
    before = openings("probe_lost")
    await gateway.heartbeat_round()  # nothing to check yet; publishes a probe on the new one
    await gateway.heartbeat_round()  # that probe arrived
    assert openings("probe_lost") == before
    assert not gateway.breaker.open


# ---- the listener survives bugs ----


async def test_a_bug_in_message_handling_is_logged_and_the_listener_goes_on(
    server: Server, connect_device: Connect, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import logging

    gateway = server.gateway
    channel = gateway.channel
    channel.error_pause_seconds = 0.05
    device = await connect_device(server)
    real = channel._on_message
    calls = 0

    async def buggy_once(data: str) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("a bug")
        await real(data)

    monkeypatch.setattr(channel, "_on_message", buggy_once)
    errors: list[logging.LogRecord] = []

    class Catch(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if record.levelno >= logging.ERROR:
                errors.append(record)

    catch = Catch()
    logging.getLogger("chat_service.gateway.channel").addHandler(catch)
    try:
        name = f"gateway:{gateway.gateway_id}"
        message = json.dumps({"type": "close_device", "device_id": device.device_id})
        await redis.publish(name, message)  # hits the bug
        await redis.publish(name, message)  # handled
        assert (await frames_until_closed(device.ws))[1] == 4004
    finally:
        logging.getLogger("chat_service.gateway.channel").removeHandler(catch)
    assert [r.getMessage() for r in errors] == ["channel message failed"]
    assert errors[0].exc_info is not None  # with the traceback
    assert device.device_id not in errors[0].getMessage()  # never the message
    assert not gateway.breaker.open


async def test_an_error_while_closing_the_connection_is_logged_and_the_listener_goes_on(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    import logging

    from redis.asyncio.client import PubSub

    gateway = server.gateway
    channel = gateway.channel
    real_aclose = PubSub.aclose
    failed: list[bool] = []

    async def aclose_fails_once(self: PubSub) -> None:
        if not failed:
            failed.append(True)
            raise RuntimeError("close failed")
        await real_aclose(self)

    monkeypatch.setattr(PubSub, "aclose", aclose_fails_once)
    errors: list[logging.LogRecord] = []

    class Catch(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if record.levelno >= logging.ERROR:
                errors.append(record)

    catch = Catch()
    logging.getLogger("chat_service.gateway.channel").addHandler(catch)
    try:
        subscription = channel.subscriptions
        channel.reconnect()

        async def resubscribed() -> bool:
            return channel.subscribed.is_set() and channel.subscriptions > subscription

        await eventually(resubscribed)
    finally:
        logging.getLogger("chat_service.gateway.channel").removeHandler(catch)
    assert [r.getMessage() for r in errors] == ["channel connection close failed"]
    assert errors[0].exc_info is not None
    await gateway.heartbeat_round()
    await gateway.heartbeat_round()  # the probe arrives on the new subscription
    assert not gateway.breaker.open
