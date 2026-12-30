"""The inbox write (chat/inbox.py, docs/CHAT.md F3) against a real Cassandra: numbering, the stored
row, lost races, timeouts with an unknown result, the attempt cap, and heavy load (many writers on
one device, on many devices, and a restart after expiry), checked like chat-infra's
manual/cassandra-inbox-atomic-test.yaml and cassandra-inbox-expiry-test.yaml."""

import asyncio
import functools
import random
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any

import pytest
from cassandra import OperationTimedOut
from cassandra.cluster import NoHostAvailable
from prometheus_client import REGISTRY

from chat_service.chat import inbox as inbox_module
from chat_service.chat.conversations import NewMessage
from chat_service.chat.inbox import (
    INBOX_TTL_SECONDS,
    MAX_LOST_RACES,
    MAX_TIMEOUTS,
    InboxAttemptsExhausted,
    InboxBusy,
    Inboxes,
    InboxPosition,
    InboxTimedOut,
)
from chat_service.core.cassandra_manager import (
    CassandraCallFailed,
    CassandraManager,
    CassandraUnavailable,
)
from tests.conftest import connect_test_cassandra, eventually, needs_cassandra

pytestmark = needs_cassandra

CREATED_AT = datetime(2026, 12, 30, 9, 15, 30, 123000, tzinfo=UTC)


def message(msg_id: uuid.UUID | None = None, payload: bytes = b"opaque") -> NewMessage:
    return NewMessage(
        conv_id=uuid.uuid4(),
        order_id=uuid.uuid7(),
        msg_id=msg_id or uuid.uuid7(),
        sender_user_id=uuid.uuid7(),
        sender_device_id=uuid.uuid7(),
        payload_ver=3,
        payload=payload,
        created_at=CREATED_AT,
    )


async def stored(cassandra: CassandraManager, device: uuid.UUID) -> list[dict[str, Any]]:
    return await cassandra.execute(
        "SELECT inbox_seq, inbox_id, last_seq, msg_id FROM inbox_by_device WHERE device_id = ?",
        [device],
    )


def counter(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


# ---- a Cassandra wrapper that interferes with the batches ----


BatchHook = Callable[[Sequence[tuple[str, Sequence[Any]]]], Awaitable[list[dict[str, Any]]]]


class Wrapped:
    """The real manager, except that the next batches go through `hooks` (one per batch, in
    order); `reads` / `batches` count the calls."""

    def __init__(self, real: CassandraManager) -> None:
        self.real = real
        self.hooks: list[BatchHook] = []
        self.reads = 0
        self.batches = 0

    async def execute(self, cql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        self.reads += 1
        return await self.real.execute(cql, params)

    async def execute_batch(
        self, statements: Sequence[tuple[str, Sequence[Any]]]
    ) -> list[dict[str, Any]]:
        self.batches += 1
        if self.hooks:
            return await self.hooks.pop(0)(statements)
        return await self.real.execute_batch(statements)


def failed(cause: BaseException) -> CassandraCallFailed:
    error = CassandraCallFailed("batch")
    error.__cause__ = cause
    return error


# ---- numbering and the stored row ----


async def test_a_new_inbox_then_the_next_number(cassandra: CassandraManager) -> None:
    inboxes = Inboxes(cassandra)
    device = uuid.uuid7()
    first = await inboxes.add(device, message())
    assert first.inbox_seq == 1 and first.inbox_id.version == 4
    second = await inboxes.add(device, message())
    assert second == InboxPosition(first.inbox_id, 2)
    rows = await stored(cassandra, device)
    assert [r["inbox_seq"] for r in rows] == [1, 2]
    assert {(r["last_seq"], r["inbox_id"]) for r in rows} == {(2, first.inbox_id)}


async def test_every_field_is_stored_with_the_30_day_ttl(cassandra: CassandraManager) -> None:
    device = uuid.uuid7()
    sent = message(payload=bytes(range(256)))
    await Inboxes(cassandra).add(device, sent)
    [row] = await cassandra.execute(
        "SELECT device_id, inbox_seq, msg_id, conv_id, sender_user_id, sender_device_id, "
        "payload_ver, payload, created_at, order_id, TTL(msg_id) AS row_ttl, "
        "TTL(last_seq) AS last_seq_ttl, TTL(inbox_id) AS inbox_id_ttl "
        "FROM inbox_by_device WHERE device_id = ?",
        [device],
    )
    ttls = {row.pop("row_ttl"), row.pop("last_seq_ttl"), row.pop("inbox_id_ttl")}
    assert all(INBOX_TTL_SECONDS - 60 < ttl <= INBOX_TTL_SECONDS for ttl in ttls)
    assert row == {
        "device_id": device,
        "inbox_seq": 1,
        "msg_id": sent.msg_id,
        "conv_id": sent.conv_id,
        "sender_user_id": sent.sender_user_id,
        "sender_device_id": sent.sender_device_id,
        "payload_ver": 3,
        "payload": sent.payload,
        "created_at": CREATED_AT.replace(tzinfo=None),  # the driver returns naive UTC
        "order_id": sent.order_id,
    }


async def test_devices_have_their_own_numbers(cassandra: CassandraManager) -> None:
    inboxes = Inboxes(cassandra)
    a, b = uuid.uuid7(), uuid.uuid7()
    shared = message()
    assert (await inboxes.add(a, shared)).inbox_seq == 1
    assert (await inboxes.add(b, shared)).inbox_seq == 1
    assert (await inboxes.add(a, message())).inbox_seq == 2


# ---- lost races ----


@pytest.mark.parametrize("inbox_exists", [True, False])
async def test_a_lost_race_continues_at_the_next_number(
    cassandra: CassandraManager, inbox_exists: bool
) -> None:
    device = uuid.uuid7()
    if inbox_exists:
        await Inboxes(cassandra).add(device, message())
    wrapped = Wrapped(cassandra)
    other = message()
    winner: list[InboxPosition] = []

    async def another_writer_first(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
        # Between our read and our batch, another writer takes the number.
        winner.append(await Inboxes(cassandra).add(device, other))
        return await cassandra.execute_batch(statements)

    wrapped.hooks = [another_writer_first]
    mine = message()
    lost_before = counter("chat_inbox_lost_races_total")
    position = await Inboxes(wrapped).add(device, mine)
    start = 2 if inbox_exists else 1
    assert winner[0].inbox_seq == start
    assert position == InboxPosition(winner[0].inbox_id, start + 1)
    assert counter("chat_inbox_lost_races_total") == lost_before + 1
    assert wrapped.batches == 2
    if inbox_exists:
        assert wrapped.reads == 1  # the reply carried the current values: no second read
    rows = {r["inbox_seq"]: r["msg_id"] for r in await stored(cassandra, device)}
    assert rows[start] == other.msg_id and rows[start + 1] == mine.msg_id


# ---- timeouts: unknown result, the same batch again ----


@pytest.mark.parametrize("inbox_exists", [True, False])
async def test_a_timeout_that_was_not_applied_is_resent(
    cassandra: CassandraManager, inbox_exists: bool
) -> None:
    device = uuid.uuid7()
    if inbox_exists:
        await Inboxes(cassandra).add(device, message())
    wrapped = Wrapped(cassandra)
    sent_batches: list[Any] = []

    async def time_out(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
        sent_batches.append(statements)
        raise failed(OperationTimedOut("lost on the way"))

    async def record(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
        sent_batches.append(statements)
        return await cassandra.execute_batch(statements)

    wrapped.hooks = [time_out, record]
    timeouts_before = counter("chat_inbox_timeouts_total")
    mine = message()
    position = await Inboxes(wrapped).add(device, mine)
    expected = 2 if inbox_exists else 1
    assert position.inbox_seq == expected
    assert sent_batches[0] == sent_batches[1]  # the very same batch (number, inbox id)
    assert counter("chat_inbox_timeouts_total") == timeouts_before + 1
    rows = await stored(cassandra, device)
    assert [r["inbox_seq"] for r in rows] == list(range(1, expected + 1))  # no hole
    assert rows[-1]["msg_id"] == mine.msg_id


@pytest.mark.parametrize("inbox_exists", [True, False])
async def test_a_timeout_that_was_applied_gives_a_duplicate_at_the_next_number(
    cassandra: CassandraManager, inbox_exists: bool
) -> None:
    device = uuid.uuid7()
    if inbox_exists:
        await Inboxes(cassandra).add(device, message())
    wrapped = Wrapped(cassandra)

    async def applied_then_time_out(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
        await cassandra.execute_batch(statements)
        raise failed(OperationTimedOut("the answer was lost"))

    wrapped.hooks = [applied_then_time_out]
    mine = message()
    position = await Inboxes(wrapped).add(device, mine)
    first = 2 if inbox_exists else 1
    assert position.inbox_seq == first + 1
    rows = await stored(cassandra, device)
    assert [r["inbox_seq"] for r in rows] == list(range(1, first + 2))  # no hole
    assert [r["msg_id"] for r in rows[-2:]] == [mine.msg_id, mine.msg_id]  # dropped by msg_id
    assert {r["inbox_id"] for r in rows} == {position.inbox_id}  # still one inbox
    assert wrapped.batches == 3  # timed out, not applied (lost race), applied


@pytest.mark.parametrize(
    "error",
    [failed(NoHostAvailable("down", {})), CassandraUnavailable("open")],
    ids=["call_failed", "unavailable"],
)
async def test_other_failures_stop_at_once(cassandra: CassandraManager, error: Exception) -> None:
    wrapped = Wrapped(cassandra)

    async def fail(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
        raise error

    wrapped.hooks = [fail]
    device = uuid.uuid7()
    failed_before = counter("chat_inbox_writes_total", outcome="failed")
    with pytest.raises(type(error)):
        await Inboxes(wrapped).add(device, message())
    assert wrapped.batches == 1
    assert counter("chat_inbox_writes_total", outcome="failed") == failed_before + 1
    assert await stored(cassandra, device) == []


async def test_a_failed_state_read_is_raised(cassandra: CassandraManager) -> None:
    class Unavailable(Wrapped):
        async def execute(self, cql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
            raise CassandraUnavailable("open")

    with pytest.raises(CassandraUnavailable):
        await Inboxes(Unavailable(cassandra)).add(uuid.uuid7(), message())


# ---- the limits: 50 lost races (with a random pause after each), 10 timeouts ----


class RecordingRandom:
    """Stands in for the `random` module inside chat/inbox.py: records the pause ranges asked
    for and returns no pause."""

    def __init__(self) -> None:
        self.pauses: list[tuple[float, float]] = []

    def uniform(self, low: float, high: float) -> float:
        self.pauses.append((low, high))
        return 0.0


@pytest.fixture
def pauses(monkeypatch: pytest.MonkeyPatch) -> RecordingRandom:
    recording = RecordingRandom()
    monkeypatch.setattr(inbox_module, "random", recording)
    return recording


async def time_out(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
    raise failed(OperationTimedOut("slow"))


def others_win(cassandra: CassandraManager, device: uuid.UUID) -> BatchHook:
    """A hook: another writer takes the number just before our batch (a lost race)."""

    async def hook(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
        await Inboxes(cassandra).add(device, message())
        return await cassandra.execute_batch(statements)

    return hook


async def test_at_most_10_timeouts_without_pauses(
    cassandra: CassandraManager, pauses: RecordingRandom
) -> None:
    wrapped = Wrapped(cassandra)
    wrapped.hooks = [time_out] * 20
    device = uuid.uuid7()
    with pytest.raises(InboxTimedOut, match="10 timeouts"):
        await Inboxes(wrapped).add(device, message())
    assert wrapped.batches == MAX_TIMEOUTS == 10
    assert pauses.pauses == []  # only lost races pause
    assert await stored(cassandra, device) == []


async def test_at_most_50_lost_races_with_a_pause_after_each(
    cassandra: CassandraManager, pauses: RecordingRandom
) -> None:
    device = uuid.uuid7()
    wrapped = Wrapped(cassandra)
    wrapped.hooks = [others_win(cassandra, device)] * 60
    with pytest.raises(InboxBusy, match="50 lost races"):
        await Inboxes(wrapped).add(device, message())
    assert wrapped.batches == MAX_LOST_RACES == 50
    # a uniformly random 0-20 ms pause before every next attempt (none after the last one)
    assert pauses.pauses == [(0.0, 0.020)] * 49
    rows = await stored(cassandra, device)
    assert [r["inbox_seq"] for r in rows] == list(range(1, 51))  # only the others' 50


async def test_lost_races_and_timeouts_are_counted_separately(
    cassandra: CassandraManager, pauses: RecordingRandom
) -> None:
    device = uuid.uuid7()
    wrapped = Wrapped(cassandra)
    # 9 timeouts and 49 lost races, interleaved: neither limit is reached, then it is applied.
    wrapped.hooks = [time_out, others_win(cassandra, device)] * 9 + [
        others_win(cassandra, device)
    ] * 40
    mine = message()
    position = await Inboxes(wrapped).add(device, mine)
    assert wrapped.batches == 9 + 49 + 1
    assert len(pauses.pauses) == 49
    assert position.inbox_seq == 50
    rows = await stored(cassandra, device)
    assert [r["inbox_seq"] for r in rows] == list(range(1, 51))
    assert rows[-1]["msg_id"] == mine.msg_id


async def test_the_limits_and_the_pause_are_parameters(cassandra: CassandraManager) -> None:
    wrapped = Wrapped(cassandra)
    wrapped.hooks = [time_out] * 5
    with pytest.raises(InboxAttemptsExhausted):
        await Inboxes(wrapped, max_timeouts=3).add(uuid.uuid7(), message())
    assert wrapped.batches == 3

    device = uuid.uuid7()
    wrapped = Wrapped(cassandra)
    wrapped.hooks = [others_win(cassandra, device)] * 5
    started = time.monotonic()
    with pytest.raises(InboxAttemptsExhausted):
        inboxes = Inboxes(wrapped, max_lost_races=3, race_pause_seconds=(0.05, 0.05))
        await inboxes.add(device, message())
    assert wrapped.batches == 3
    assert time.monotonic() - started >= 0.1  # two pauses of 50 ms


async def test_a_write_cancelled_by_the_deadline_is_counted_and_not_swallowed(
    cassandra: CassandraManager,
) -> None:
    wrapped = Wrapped(cassandra)

    async def hang(statements: Sequence[tuple[str, Sequence[Any]]]) -> Any:
        await asyncio.Event().wait()

    wrapped.hooks = [hang]
    before = counter("chat_inbox_writes_total", outcome="cancelled")
    failed_before = counter("chat_inbox_writes_total", outcome="failed")
    write = asyncio.create_task(Inboxes(wrapped).add(uuid.uuid7(), message()))
    await eventually(lambda: _true(wrapped.batches == 1))
    write.cancel()
    with pytest.raises(asyncio.CancelledError):
        await write  # the cancellation goes on up
    assert counter("chat_inbox_writes_total", outcome="cancelled") == before + 1
    assert counter("chat_inbox_writes_total", outcome="failed") == failed_before


async def _true(value: bool) -> bool:
    return value


async def test_writes_are_counted(cassandra: CassandraManager) -> None:
    before = counter("chat_inbox_writes_total", outcome="ok")
    await Inboxes(cassandra).add(uuid.uuid7(), message())
    assert counter("chat_inbox_writes_total", outcome="ok") == before + 1


# ---- heavy load ----
#
# The writers use a high lost-race limit (UNCAPPED): these tests check the numbering, not the
# limits (they have their own tests above). A timed-out batch that was in fact applied writes the
# message a second time at the next number: allowed, and counted against the timeouts.

UNCAPPED = 100_000
WRITERS = 50


@pytest.fixture
async def load_cassandra(cassandra_keyspace: str) -> AsyncIterator[CassandraManager]:
    """A manager that never opens under load (a few timeouts in a row are expected here)."""
    manager = CassandraManager(
        functools.partial(connect_test_cassandra, cassandra_keyspace),
        call_timeout_seconds=10,
        failure_threshold=1_000_000,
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


Told = list[tuple[uuid.UUID, InboxPosition, uuid.UUID]]  # (device, position, msg_id)


async def check_inbox(
    cassandra: CassandraManager, device: uuid.UUID, told: Told, sent: set[uuid.UUID]
) -> int:
    """The checks of chat-infra's atomic test for one device; returns the duplicates found."""
    rows = await stored(cassandra, device)
    told_here = [(position, msg_id) for d, position, msg_id in told if d == device]
    numbers = [r["inbox_seq"] for r in rows]
    assert numbers == list(range(1, len(rows) + 1)), "numbers exactly 1..N: no holes, no repeats"
    at = {r["inbox_seq"]: r["msg_id"] for r in rows}
    told_numbers = [position.inbox_seq for position, _ in told_here]
    assert len(told_numbers) == len(set(told_numbers)), "no number told to two writers"
    for position, msg_id in told_here:
        assert at[position.inbox_seq] == msg_id, "every message at the number its writer was told"
    stored_ids = [r["msg_id"] for r in rows]
    sent_here = {msg_id for _, msg_id in told_here}
    assert set(stored_ids) == sent_here, "every stored row is a message sent to this device"
    assert sent_here <= sent
    inbox_ids = {r["inbox_id"] for r in rows} | {p.inbox_id for p, _ in told_here}
    assert len(inbox_ids) == 1, "one inbox"
    assert {r["last_seq"] for r in rows} == {len(rows)}, "last_seq = the newest number"
    return len(stored_ids) - len(sent_here)


async def run_writers(
    inboxes: Inboxes, pick_device: Callable[[], uuid.UUID], messages_each: int
) -> tuple[Told, set[uuid.UUID]]:
    """WRITERS tasks at the same time, each writing `messages_each` messages one after the
    other (like a chat pod handling one message per sender at a time)."""
    told: Told = []
    sent: set[uuid.UUID] = set()

    async def writer() -> None:
        for _ in range(messages_each):
            device, new = pick_device(), message()
            sent.add(new.msg_id)
            told.append((device, await inboxes.add(device, new), new.msg_id))

    await asyncio.gather(*(writer() for _ in range(WRITERS)))
    return told, sent


async def test_heavy_load_on_one_device(load_cassandra: CassandraManager) -> None:
    device = uuid.uuid7()
    timeouts_before = counter("chat_inbox_timeouts_total")
    started = time.monotonic()
    told, sent = await run_writers(
        Inboxes(load_cassandra, max_lost_races=UNCAPPED), lambda: device, messages_each=20
    )
    seconds = time.monotonic() - started
    duplicates = await check_inbox(load_cassandra, device, told, sent)
    timeouts = counter("chat_inbox_timeouts_total") - timeouts_before
    assert duplicates <= timeouts
    rows = await stored(load_cassandra, device)
    assert len(rows) == 1000 + duplicates
    print(f"one device: 1000 messages in {seconds:.1f} s, {timeouts:.0f} timeouts")


async def test_heavy_load_on_many_devices(load_cassandra: CassandraManager) -> None:
    devices = [uuid.uuid7() for _ in range(50)]
    timeouts_before = counter("chat_inbox_timeouts_total")
    told, sent = await run_writers(
        Inboxes(load_cassandra, max_lost_races=UNCAPPED),
        lambda: random.choice(devices),  # noqa: S311 (test data)
        messages_each=40,
    )
    duplicates = 0
    for device in devices:
        duplicates += await check_inbox(load_cassandra, device, told, sent)
    assert duplicates <= counter("chat_inbox_timeouts_total") - timeouts_before
    assert len(told) == 2000


async def test_a_restart_after_expiry_starts_exactly_one_new_inbox(
    load_cassandra: CassandraManager,
) -> None:
    device = uuid.uuid7()
    short = Inboxes(load_cassandra, ttl_seconds=2)
    old = [await short.add(device, message()) for _ in range(3)]
    old_inbox = old[0].inbox_id

    async def expired() -> bool:
        return await stored(load_cassandra, device) == []

    await eventually(expired, wait=15)  # last_seq, inbox_id and the rows: all gone together
    told, sent = await run_writers(
        Inboxes(load_cassandra, max_lost_races=UNCAPPED), lambda: device, messages_each=1
    )
    duplicates = await check_inbox(load_cassandra, device, told, sent)
    new_inboxes = {position.inbox_id for _, position, _ in told}
    assert len(new_inboxes) == 1 and old_inbox not in new_inboxes  # one winner, a new id
    # numbers 1..50 in the new inbox (check_inbox: contiguous from 1, each at its writer's number)
    assert len(await stored(load_cassandra, device)) == 50 + duplicates
