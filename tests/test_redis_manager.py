"""RedisManager (core/redis_manager.py): calls, open/closed, pub/sub, the probe, startup, stop.
Against the real test Redis; no gateway involved."""

import asyncio
import json
import logging
import uuid
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.asyncio.client import Pipeline, PubSub
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from chat_service.core.redis_manager import (
    RedisCallFailed,
    RedisManager,
    RedisUnavailable,
    RedisUnavailableAtStartup,
)
from tests.conftest import _TEST_REDIS, DEAD_REDIS_URL, dead_redis, eventually, needs_redis

pytestmark = needs_redis

CHANNEL = "test:manager"
LOGGER = "chat_service.core.redis_manager"


def make_manager(url: str = _TEST_REDIS, **overrides: Any) -> RedisManager:
    """Production defaults, except that nothing runs on its own unless a test asks for it."""
    options: dict[str, Any] = {
        "name": "test",
        "call_timeout_seconds": 0.5,
        "failure_threshold": 3,
        "startup_timeout_seconds": 5,
        "probe_interval_seconds": 3600,
        "outage_probe_interval_seconds": 3600,
        "recovery_fast_probe_seconds": 0.01,
        **overrides,
    }
    return RedisManager(url, **options)


class States:
    """A state listener that records (open, reason)."""

    def __init__(self) -> None:
        self.seen: list[tuple[bool, str]] = []

    def __call__(self, is_open: bool, reason: str) -> None:
        self.seen.append((is_open, reason))


StartManager = Callable[..., Awaitable[RedisManager]]


@pytest.fixture
async def start_manager(redis: Redis) -> AsyncIterator[StartManager]:
    """`await start_manager(channel=..., SETTING=...)`: a started manager, subscribed to
    `channel` (CHANNEL by default; None = no channel). Stopped after the test."""
    managers: list[tuple[RedisManager, Redis]] = []

    async def start(channel: str | None = CHANNEL, **overrides: Any) -> RedisManager:
        manager = make_manager(**overrides)
        managers.append((manager, manager.client))
        await manager.start()
        if channel is not None:
            manager.subscribe(channel)

            async def subscribed() -> bool:
                return manager.is_subscribed

            await eventually(subscribed)
        return manager

    yield start
    for manager, client in managers:
        manager.client = client  # a test may have swapped in a dead one
        await manager.stop()


async def fail(manager: RedisManager, times: int) -> None:
    """`times` failed calls (the client is pointed at a port where nothing listens)."""
    good = manager.client
    manager.client = dead_redis()
    for _ in range(times):
        with pytest.raises(RedisCallFailed) as raised:
            await manager.get("k")
        assert raised.value.__cause__ is not None  # the original error is chained
    manager.client = good


# ---- calls ----


async def test_the_generic_calls(start_manager: StartManager, redis: Redis) -> None:
    manager = await start_manager(channel=None)
    await manager.set("a", "1", ex=60)
    assert await manager.get("a") == "1"
    assert await redis.ttl("a") > 50
    assert await manager.getex("a", ex=500) == "1"
    assert await redis.ttl("a") > 450  # the expiry was renewed
    assert await manager.getex("missing", ex=500) is None
    assert await manager.mget(["a", "missing"]) == ["1", None]
    script = manager.register_script("return redis.call('GET', KEYS[1]) .. ARGV[1]")
    assert await manager.run_script(script, ["a"], ["x"]) == "1x"
    assert await manager.publish("nobody:listens", "m") == 0

    async def queue(pipe: Pipeline) -> None:
        pipe.exists("a")
        pipe.lpush("a", "x")  # wrong type: refused, in its place
        await script(keys=["a"], args=["y"], client=pipe)

    exists, refused, scripted = await manager.batch(queue)
    assert (exists, scripted) == (1, "1y")
    assert isinstance(refused, ResponseError)
    assert await manager.delete("a") == 1


async def test_scan_hands_over_every_batch(start_manager: StartManager, redis: Redis) -> None:
    manager = await start_manager(channel=None)
    for n in range(25):
        await redis.set(f"scan:test:{n}", "1")
    await redis.set("other", "1")
    batches: list[list[str]] = []
    await manager.scan("scan:test:*", 5, batches.append)
    found = {key for batch in batches for key in batch}
    assert found == {f"scan:test:{n}" for n in range(25)}
    assert len(batches) > 1  # one round trip per batch


async def test_a_scan_failing_midway_keeps_its_batches_and_counts_once(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(channel=None)
    calls = 0

    async def scan_fails_on_the_third_batch(cursor: int, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 3:
            raise RedisConnectionError("gone")
        return calls, [f"k{calls}"]  # a non-zero cursor: more to come

    monkeypatch.setattr(manager.client, "scan", scan_fails_on_the_third_batch)
    batches: list[list[str]] = []
    with pytest.raises(RedisCallFailed):
        await manager.scan("*", 1000, batches.append)
    assert batches == [["k1"], ["k2"]]
    assert manager._failures_in_a_row == 1


async def test_scan_is_skipped_while_open(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(channel=None)
    await fail(manager, 3)
    touched: list[bool] = []
    monkeypatch.setattr(manager.client, "scan", lambda *a, **k: touched.append(True))
    with pytest.raises(RedisUnavailable):
        await manager.scan("*", 1000, lambda keys: None)
    assert touched == []


# ---- open / closed ----


async def test_three_failures_in_a_row_open_it_and_a_success_resets_the_count(
    start_manager: StartManager,
) -> None:
    manager = await start_manager(channel=None)
    states = States()
    manager.on_state_changed(states)
    await fail(manager, 2)
    await manager.get("k")  # a success: the count starts over
    await fail(manager, 2)
    assert not manager.is_open
    await fail(manager, 1)
    assert manager.is_open
    # The listener was called synchronously, before the failing call even returned.
    assert states.seen == [(True, "failures")]


async def test_calls_raise_unavailable_at_once_while_open(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(channel=None)
    await fail(manager, 3)
    touched: list[str] = []
    monkeypatch.setattr(manager.client, "get", lambda *a: touched.append("get"))
    with pytest.raises(RedisUnavailable):
        await manager.get("k")
    with pytest.raises(RedisUnavailable):
        await manager.batch(lambda pipe: asyncio.sleep(0))
    assert touched == []


async def test_without_channels_a_ping_closes_it(start_manager: StartManager) -> None:
    manager = await start_manager(channel=None)
    states = States()
    manager.on_state_changed(states)
    await fail(manager, 3)
    await manager.probe_round()
    assert not manager.is_open
    assert states.seen == [(True, "failures"), (False, "recovered")]


async def test_every_log_line_names_the_manager(
    start_manager: StartManager, caplog: pytest.LogCaptureFixture
) -> None:
    """Two instances run in one process (gateway, chat): each line says which one wrote it."""
    manager = await start_manager(channel=None)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await fail(manager, 3)  # "redis call failed" x3, then "redis: open"
        await manager.probe_round()  # "redis: closed"
    messages = [r.getMessage() for r in caplog.records]
    assert "redis: open" in messages and "redis: closed" in messages
    assert {getattr(r, "manager", None) for r in caplog.records} == {"test"}


async def test_start_without_waiting_returns_at_once_and_works_without_channels() -> None:
    manager = make_manager()
    manager.start_without_waiting()  # a plain call: no await, no PING first
    try:
        await manager.set("k", "v", ex=60)
        assert await manager.getex("k", ex=60) == "v"
    finally:
        await manager.stop()


async def test_started_without_waiting_while_redis_is_away_it_opens_then_recovers() -> None:
    manager = make_manager(DEAD_REDIS_URL)  # nothing listens: every call fails at once
    manager.start_without_waiting()
    good = Redis.from_url(_TEST_REDIS, decode_responses=True)
    try:
        for _ in range(3):
            with pytest.raises(RedisCallFailed):
                await manager.getex("k", ex=60)
        assert manager.is_open
        with pytest.raises(RedisUnavailable):
            await manager.getex("k", ex=60)  # skipped at once while open
        dead, manager.client = manager.client, good  # Redis is back
        await dead.aclose()
        await manager.probe_round()  # nothing subscribed: a PING closes it
        assert not manager.is_open
    finally:
        await manager.stop()


async def test_a_raising_state_listener_is_logged_and_the_others_still_run(
    start_manager: StartManager, caplog: pytest.LogCaptureFixture
) -> None:
    manager = await start_manager(channel=None)

    def broken(is_open: bool, reason: str) -> None:
        raise RuntimeError("secret detail")

    states = States()
    manager.on_state_changed(broken)
    manager.on_state_changed(states)
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        await fail(manager, 3)
    assert states.seen == [(True, "failures")]
    [record] = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert record.getMessage() == "redis state listener failed"
    assert record.__dict__["error"] == "RuntimeError"
    assert "secret detail" not in json.dumps(record.__dict__, default=str)
    await manager.probe_round()  # the manager goes on
    assert not manager.is_open


async def test_it_stays_open_while_the_probe_publish_fails(start_manager: StartManager) -> None:
    manager = await start_manager()
    await fail(manager, 3)
    good = manager.client
    manager.client = dead_redis()
    await manager.probe_round()  # no successful call: stays open
    assert manager.is_open
    manager.client = good
    await manager.probe_round()
    assert not manager.is_open


async def test_it_stays_open_while_the_probe_doesnt_arrive(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager()
    await fail(manager, 3)
    monkeypatch.setattr(manager, "_record_probe", lambda probe_id: None)
    await manager.probe_round()  # published, never received
    assert manager.is_open
    monkeypatch.undo()

    async def closed() -> bool:  # a later round (after a new connection) closes it
        await manager.probe_round()
        return not manager.is_open

    await eventually(closed)


# ---- pub/sub ----


async def test_messages_reach_the_listeners_but_probes_never_do(
    start_manager: StartManager, redis: Redis
) -> None:
    manager = await start_manager()
    received: list[tuple[str, str]] = []
    manager.on_message(lambda channel, data: received.append((channel, data)))
    await redis.publish(CHANNEL, json.dumps({"type": "probe", "id": "p1", "device_id": "d"}))
    await redis.publish(CHANNEL, "hello")

    async def delivered() -> bool:
        return len(received) == 1

    await eventually(delivered)
    assert received == [(CHANNEL, "hello")]
    assert manager._last_probe_id == "p1"


async def test_a_raising_message_listener_is_logged_and_listening_goes_on(
    start_manager: StartManager, redis: Redis, caplog: pytest.LogCaptureFixture
) -> None:
    manager = await start_manager()
    received: list[str] = []
    calls = 0

    def buggy_once(channel: str, data: str) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError(data)  # an error message quoting the message
        received.append(data)

    manager.on_message(buggy_once)
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        await redis.publish(CHANNEL, "first-secret")
        await redis.publish(CHANNEL, "second")

        async def second_handled() -> bool:
            return received == ["second"]

        await eventually(second_handled)
    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert [r.getMessage() for r in errors] == ["redis message listener failed"]
    assert "first-secret" not in json.dumps(errors[0].__dict__, default=str)
    assert not manager.is_open


async def test_a_broken_connection_opens_it_and_it_reconnects_and_closes_on_its_own(
    start_manager: StartManager, redis: Redis
) -> None:
    manager = await start_manager(outage_probe_interval_seconds=0.1)
    states = States()
    manager.on_state_changed(states)
    subscription = manager._subscription
    await redis.client_kill_filter(_type="pubsub")  # Redis drops the pub/sub connection

    async def recovered() -> bool:
        return not manager.is_open and states.seen != []

    await eventually(recovered)
    assert states.seen == [(True, "connection"), (False, "recovered")]
    assert manager.is_subscribed and manager._subscription > subscription


async def test_no_subscriber_goes_unread_after_the_connection_breaks(
    start_manager: StartManager, redis: Redis
) -> None:
    """redis-py reconnects and re-subscribes a broken PubSub on its own before it raises. That
    connection must never count as a subscriber while nobody reads it: every message Redis
    delivered to a subscriber reaches the listener. The first new attempt is immediate (the
    3 s retry interval is 3600 s here)."""
    manager = await start_manager()
    received: list[str] = []
    manager.on_message(lambda channel, data: received.append(data))
    subscription = manager._subscription
    await redis.client_kill_filter(_type="pubsub")
    delivered: list[str] = []  # messages Redis handed to at least one subscriber
    deadline = asyncio.get_running_loop().time() + 1.0
    n = 0
    while asyncio.get_running_loop().time() < deadline:
        n += 1
        if await redis.publish(CHANNEL, f"m{n}") > 0:
            delivered.append(f"m{n}")
        await asyncio.sleep(0.01)
    assert manager.is_subscribed and manager._subscription > subscription  # back at once
    assert delivered  # the test saw the new subscription

    async def all_read() -> bool:
        return set(delivered) <= set(received)

    await eventually(all_read)


async def test_redis_py_never_resubscribes_on_its_own(start_manager: StartManager) -> None:
    """The cause of the lost messages above: once subscribed, redis-py's own re-subscribe
    (PubSub.on_connect, run when it reconnects a broken connection) is switched off."""
    manager = await start_manager(channel=None)
    created: list[PubSub] = []
    make_pubsub = manager.client.pubsub

    def recording_pubsub(**kwargs: Any) -> PubSub:
        pubsub = make_pubsub(**kwargs)
        created.append(pubsub)
        return pubsub

    manager.client.pubsub = recording_pubsub  # type: ignore[method-assign]
    manager.subscribe(CHANNEL)

    async def subscribed() -> bool:
        return manager.is_subscribed

    await eventually(subscribed)
    pubsub = created[-1]
    assert pubsub.connection is not None
    assert weakref.WeakMethod(pubsub.on_connect) not in pubsub.connection._connect_callbacks


async def test_it_stays_open_without_a_subscription(
    start_manager: StartManager, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(outage_probe_interval_seconds=0.05)

    async def subscribe_fails(self: PubSub, *channels: str) -> None:
        raise RedisConnectionError("no")

    monkeypatch.setattr(PubSub, "subscribe", subscribe_fails)
    await redis.client_kill_filter(_type="pubsub")

    async def is_open() -> bool:
        return manager.is_open

    await eventually(is_open)
    await asyncio.sleep(0.3)  # probe rounds run (Redis answers them), but no subscription
    assert manager.is_open and not manager.is_subscribed
    monkeypatch.undo()

    async def closed() -> bool:
        return not manager.is_open

    await eventually(closed)


async def test_subscribed_only_once_redis_confirms_it(
    start_manager: StartManager, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager()
    real_get_message = PubSub.get_message
    holding = True

    async def held_back(self: PubSub, *args: Any, **kwargs: Any) -> Any:
        if holding:  # the subscribe confirmation stays unread on the connection
            await asyncio.sleep(0.05)
            return None
        return await real_get_message(self, *args, **kwargs)

    monkeypatch.setattr(PubSub, "get_message", held_back)
    subscription = manager._subscription
    manager._reconnect()

    async def redis_has_the_new_subscription() -> bool:
        # The old connection is closed and the new one subscribed, as far as Redis knows.
        return await redis.pubsub_numsub(CHANNEL) == [(CHANNEL, 1)] and not manager.is_subscribed

    await eventually(redis_has_the_new_subscription)
    await asyncio.sleep(0.2)
    assert not manager.is_subscribed  # SUBSCRIBE sent, but not confirmed yet
    assert manager._subscription == subscription
    await manager.probe_round()
    assert manager._sent_probe is None  # published before the confirmation: not expected back
    holding = False

    async def confirmed() -> bool:
        return manager.is_subscribed

    await eventually(confirmed)
    assert manager._subscription == subscription + 1
    await manager.probe_round()  # nothing to check yet; publishes a probe on the new one
    await manager.probe_round()  # that probe arrived
    assert not manager.is_open


async def test_a_bug_in_the_pubsub_loop_is_logged_and_it_goes_on(
    start_manager: StartManager, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager()
    manager.error_pause_seconds = 0.05
    real_pubsub = manager.client.pubsub
    failed: list[bool] = []

    def pubsub_fails_once(**kwargs: Any) -> PubSub:
        if not failed:
            failed.append(True)
            raise RuntimeError("a bug")
        return real_pubsub(**kwargs)

    monkeypatch.setattr(manager.client, "pubsub", pubsub_fails_once)
    subscription = manager._subscription
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        manager._reconnect()

        async def resubscribed() -> bool:
            return manager.is_subscribed and manager._subscription > subscription

        await eventually(resubscribed)
    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert [r.getMessage() for r in errors] == ["redis pubsub loop failed"]
    assert errors[0].__dict__["error"] == "RuntimeError"
    assert not manager.is_open  # not a Redis error


async def test_an_error_while_closing_the_connection_is_logged_and_it_goes_on(
    start_manager: StartManager, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager()
    real_aclose = PubSub.aclose
    failed: list[bool] = []

    async def aclose_fails_once(self: PubSub) -> None:
        if not failed:
            failed.append(True)
            raise RuntimeError("close failed")
        await real_aclose(self)

    monkeypatch.setattr(PubSub, "aclose", aclose_fails_once)
    subscription = manager._subscription
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        manager._reconnect()

        async def resubscribed() -> bool:
            return manager.is_subscribed and manager._subscription > subscription

        await eventually(resubscribed)
    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert [r.getMessage() for r in errors] == ["redis pubsub close failed"]
    await manager.probe_round()
    await manager.probe_round()  # the probe arrives on the new subscription
    assert not manager.is_open


# ---- the probe ----


async def test_a_received_probe_changes_nothing(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager()
    reconnects: list[bool] = []
    monkeypatch.setattr(manager, "_reconnect", lambda: reconnects.append(True))
    await manager.probe_round()  # publishes a probe
    assert manager._sent_probe is not None
    await manager.probe_round()  # finds it received, publishes the next one
    assert manager._last_probe_id is not None
    assert not manager.is_open
    assert reconnects == []


async def test_a_lost_probe_reconnects_and_opens_it(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager()
    states = States()
    manager.on_state_changed(states)
    # A connection that silently stops receiving: the probes reach it but are swallowed.
    monkeypatch.setattr(manager, "_record_probe", lambda probe_id: None)
    subscription = manager._subscription
    await manager.probe_round()  # probe 1, swallowed
    await manager.probe_round()  # probe 1 lost
    assert manager.is_open
    assert states.seen == [(True, "probe_lost")]  # that round doesn't close it
    monkeypatch.undo()  # the new connection receives again

    async def resubscribed() -> bool:
        return manager.is_subscribed and manager._subscription > subscription

    await eventually(resubscribed)
    await manager.probe_round()  # subscribed, probe received, publish succeeded
    assert not manager.is_open


async def test_a_failed_probe_publish_counts_and_expects_no_probe(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager()

    async def refused(*args: Any) -> int:
        raise ResponseError("refused")

    monkeypatch.setattr(manager.client, "publish", refused)
    await manager.probe_round()
    assert manager._failures_in_a_row == 1
    assert manager._sent_probe is None  # nothing to wait for
    monkeypatch.undo()
    states = States()
    manager.on_state_changed(states)
    await manager.probe_round()
    assert states.seen == []  # not counted as lost


async def test_probes_every_3_s_while_open_10_s_otherwise_and_30_s_more_after_closing(
    start_manager: StartManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Scaled down: 0.6 s normally, 0.05 s while open, a 0.5 s window after closing.
    manager = await start_manager(
        probe_interval_seconds=0.6,
        outage_probe_interval_seconds=0.05,
        recovery_fast_probe_seconds=0.5,
    )
    real_round = manager.probe_round
    rounds = 0

    async def counting_round() -> None:
        nonlocal rounds
        rounds += 1
        await real_round()

    monkeypatch.setattr(manager, "probe_round", counting_round)
    await asyncio.sleep(0.4)
    assert rounds == 0  # the 0.6 s interval hasn't passed yet
    await fail(manager, 3)  # opens during the wait: 0.05 s rounds start at once
    await asyncio.sleep(0.3)
    assert not manager.is_open  # the first fast round closed it
    assert rounds >= 3, rounds  # still every 0.05 s after closing
    await asyncio.sleep(0.5)  # the window has ended
    after_window = rounds
    await asyncio.sleep(0.3)
    assert rounds - after_window <= 1, (rounds, after_window)  # back to every 0.6 s


async def test_opening_again_cancels_the_window(start_manager: StartManager) -> None:
    manager = await start_manager(recovery_fast_probe_seconds=10)
    await fail(manager, 3)
    await manager.probe_round()
    assert not manager.is_open and manager._fast_probes_until > 0
    await fail(manager, 3)
    assert manager._fast_probes_until == 0.0


# ---- startup and stop ----


async def test_startup_gives_up_when_redis_never_answers() -> None:
    manager = make_manager(DEAD_REDIS_URL, startup_timeout_seconds=0.5, call_timeout_seconds=0.2)
    with pytest.raises(RedisUnavailableAtStartup):
        await manager.start()
    await manager.stop()


async def test_startup_retries_until_redis_answers(
    redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = make_manager(startup_timeout_seconds=10)
    attempts = 0
    real_ping = manager.client.ping

    async def flaky_ping() -> bool:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RedisConnectionError("blocked")  # like a pod blocked by the NetworkPolicy
        result: bool = await real_ping()
        return result

    monkeypatch.setattr(manager.client, "ping", flaky_ping)
    await manager.start()
    assert attempts == 3
    await manager.stop()


async def test_stop_unsubscribes(redis: Redis) -> None:
    channel = f"test:stop:{uuid.uuid4().hex}"  # no other test's connection on it
    manager = make_manager()
    await manager.start()
    manager.subscribe(channel)

    async def subscribed() -> bool:
        return manager.is_subscribed

    await eventually(subscribed)
    assert await redis.pubsub_numsub(channel) == [(channel, 1)]
    await manager.stop()

    async def gone() -> bool:  # UNSUBSCRIBE and the close are sent; Redis handles them just after
        return await redis.pubsub_numsub(channel) == [(channel, 0)]

    await eventually(gone)
