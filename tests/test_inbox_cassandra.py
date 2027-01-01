"""The inbox write (chat/inbox.py, docs/CHAT.md F3) against a real Cassandra: the stored row, a
repeated write, timeouts with an unknown result, other failures, the metrics, and heavy load (many
writers on one device)."""

import asyncio
import functools
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any

import pytest
from cassandra import OperationTimedOut
from cassandra.cluster import NoHostAvailable
from prometheus_client import REGISTRY

from chat_service.chat.conversations import NewMessage
from chat_service.chat.inbox import MAX_TIMEOUTS, Inboxes, InboxTimedOut
from chat_service.core.cassandra_manager import (
    CassandraCallFailed,
    CassandraManager,
    CassandraUnavailable,
)
from tests.conftest import connect_test_cassandra, eventually, needs_cassandra

pytestmark = needs_cassandra

CREATED_AT = datetime(2026, 12, 30, 9, 15, 30, 123000, tzinfo=UTC)
INBOX_TTL_SECONDS = 30 * 24 * 3600  # the table's default_time_to_live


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
        "SELECT conv_id, sender_user_id, msg_id, kind FROM device_inbox WHERE device_id = ?",
        [device],
    )


def counter(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


# ---- a Cassandra wrapper that interferes with the calls ----


CallHook = Callable[[str, Sequence[Any]], Awaitable[list[dict[str, Any]]]]


class Wrapped(CassandraManager):
    """The real manager, except that the next calls go through `hooks` (one per call, in order);
    `calls` counts them. A CassandraManager (Inboxes takes that type) that forwards to `real`
    instead of holding its own connection."""

    def __init__(self, real: CassandraManager) -> None:  # no super().__init__(): uses `real`
        self.real = real
        self.hooks: list[CallHook] = []
        self.calls = 0

    async def execute(self, cql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        self.calls += 1
        if self.hooks:
            return await self.hooks.pop(0)(cql, params)
        return await self.real.execute(cql, params)


def failed(cause: BaseException) -> CassandraCallFailed:
    error = CassandraCallFailed("execute")
    error.__cause__ = cause
    return error


async def time_out(cql: str, params: Sequence[Any]) -> Any:
    raise failed(OperationTimedOut("slow"))


# ---- the stored row ----


async def test_the_row_holds_every_field_with_the_table_ttl(cassandra: CassandraManager) -> None:
    device, new = uuid.uuid7(), message(payload=b"\x00\xffbytes")
    await Inboxes(cassandra).add(device, new)
    [row] = await cassandra.execute(
        "SELECT device_id, conv_id, sender_user_id, msg_id, kind, order_id, sender_device_id, "
        "payload_ver, payload, created_at, TTL(order_id) AS row_ttl "
        "FROM device_inbox WHERE device_id = ?",
        [device],
    )
    ttl = row.pop("row_ttl")
    assert INBOX_TTL_SECONDS - 60 < ttl <= INBOX_TTL_SECONDS
    assert row == {
        "device_id": device,
        "conv_id": new.conv_id,
        "sender_user_id": new.sender_user_id,
        "msg_id": new.msg_id,
        "kind": "message",
        "order_id": new.order_id,
        "sender_device_id": new.sender_device_id,
        "payload_ver": 3,
        "payload": b"\x00\xffbytes",
        "created_at": CREATED_AT.replace(tzinfo=None),  # the driver returns naive UTC
    }


async def test_writing_the_same_message_again_is_the_same_row(cassandra: CassandraManager) -> None:
    device, new = uuid.uuid7(), message()
    inboxes = Inboxes(cassandra)
    await inboxes.add(device, new)
    await inboxes.add(device, new)
    assert len(await stored(cassandra, device)) == 1


async def test_each_device_has_its_own_rows(cassandra: CassandraManager) -> None:
    a, b, shared = uuid.uuid7(), uuid.uuid7(), message()
    inboxes = Inboxes(cassandra)
    await inboxes.add(a, shared)
    await inboxes.add(b, shared)
    await inboxes.add(a, message())
    assert len(await stored(cassandra, a)) == 2
    assert len(await stored(cassandra, b)) == 1


# ---- timeouts and other failures ----


async def test_a_timeout_sends_the_same_insert_again(cassandra: CassandraManager) -> None:
    wrapped = Wrapped(cassandra)
    sent: list[tuple[str, list[Any]]] = []

    async def applied_then_timed_out(cql: str, params: Sequence[Any]) -> Any:
        sent.append((cql, list(params)))
        await cassandra.execute(cql, params)  # it reached Cassandra, but the answer was lost
        raise failed(OperationTimedOut("slow"))

    async def record(cql: str, params: Sequence[Any]) -> Any:
        sent.append((cql, list(params)))
        return await cassandra.execute(cql, params)

    wrapped.hooks = [applied_then_timed_out, record]
    device = uuid.uuid7()
    timeouts_before = counter("chat_inbox_timeouts_total")
    await Inboxes(wrapped).add(device, message())
    assert wrapped.calls == 2
    assert sent[0] == sent[1]  # the very same statement and values
    assert len(await stored(cassandra, device)) == 1  # applied twice, one row
    assert counter("chat_inbox_timeouts_total") == timeouts_before + 1


async def test_at_most_10_timeouts(cassandra: CassandraManager) -> None:
    wrapped = Wrapped(cassandra)
    wrapped.hooks = [time_out] * 20
    device = uuid.uuid7()
    timeouts_before = counter("chat_inbox_timeouts_total")
    failed_before = counter("chat_inbox_writes_total", outcome="failed")
    with pytest.raises(InboxTimedOut, match="10 timeouts"):
        await Inboxes(wrapped).add(device, message())
    assert wrapped.calls == MAX_TIMEOUTS == 10
    assert counter("chat_inbox_timeouts_total") == timeouts_before + 10
    assert counter("chat_inbox_writes_total", outcome="failed") == failed_before + 1
    assert await stored(cassandra, device) == []


async def test_nine_timeouts_then_a_success_is_written(cassandra: CassandraManager) -> None:
    wrapped = Wrapped(cassandra)
    wrapped.hooks = [time_out] * 9
    device = uuid.uuid7()
    await Inboxes(wrapped).add(device, message())
    assert wrapped.calls == 10
    assert len(await stored(cassandra, device)) == 1


async def test_the_timeout_limit_is_a_parameter(cassandra: CassandraManager) -> None:
    wrapped = Wrapped(cassandra)
    wrapped.hooks = [time_out] * 5
    with pytest.raises(InboxTimedOut, match="3 timeouts"):
        await Inboxes(wrapped, max_timeouts=3).add(uuid.uuid7(), message())
    assert wrapped.calls == 3


@pytest.mark.parametrize(
    "error",
    [failed(NoHostAvailable("down", {})), CassandraUnavailable("open")],
    ids=["call_failed", "unavailable"],
)
async def test_other_failures_stop_at_once(cassandra: CassandraManager, error: Exception) -> None:
    wrapped = Wrapped(cassandra)

    async def fail(cql: str, params: Sequence[Any]) -> Any:
        raise error

    wrapped.hooks = [fail]
    device = uuid.uuid7()
    failed_before = counter("chat_inbox_writes_total", outcome="failed")
    with pytest.raises(type(error)):
        await Inboxes(wrapped).add(device, message())
    assert wrapped.calls == 1
    assert counter("chat_inbox_writes_total", outcome="failed") == failed_before + 1
    assert await stored(cassandra, device) == []


async def test_a_write_cancelled_by_the_time_budget_is_counted_and_not_swallowed(
    cassandra: CassandraManager,
) -> None:
    wrapped = Wrapped(cassandra)

    async def hang(cql: str, params: Sequence[Any]) -> Any:
        await asyncio.Event().wait()

    wrapped.hooks = [hang]
    before = counter("chat_inbox_writes_total", outcome="cancelled")
    failed_before = counter("chat_inbox_writes_total", outcome="failed")
    write = asyncio.create_task(Inboxes(wrapped).add(uuid.uuid7(), message()))

    async def started() -> bool:
        return wrapped.calls == 1

    await eventually(started)
    write.cancel()
    with pytest.raises(asyncio.CancelledError):
        await write  # the cancellation goes on up
    assert counter("chat_inbox_writes_total", outcome="cancelled") == before + 1
    assert counter("chat_inbox_writes_total", outcome="failed") == failed_before


async def test_writes_are_counted(cassandra: CassandraManager) -> None:
    before = counter("chat_inbox_writes_total", outcome="ok")
    await Inboxes(cassandra).add(uuid.uuid7(), message())
    assert counter("chat_inbox_writes_total", outcome="ok") == before + 1


# ---- heavy load ----

WRITERS = 50


@pytest.fixture
async def load_cassandra(cassandra_keyspace: str) -> AsyncIterator[CassandraManager]:
    """A manager that never opens under load (a few timeouts in a row would not be a bug here)."""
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


async def test_50_writers_on_one_device_all_succeed(load_cassandra: CassandraManager) -> None:
    """50 senders write 20 messages each, one after the other, into one phone at the same time:
    every write succeeds (no writer waits for another) and every message has exactly one row."""
    device = uuid.uuid7()
    inboxes = Inboxes(load_cassandra)
    sent: set[uuid.UUID] = set()

    async def writer() -> None:
        for _ in range(20):
            new = message()
            sent.add(new.msg_id)
            await inboxes.add(device, new)

    started = time.monotonic()
    await asyncio.gather(*(writer() for _ in range(WRITERS)))
    seconds = time.monotonic() - started
    rows = await stored(load_cassandra, device)
    assert len(sent) == 1000
    assert len(rows) == 1000
    assert {row["msg_id"] for row in rows} == sent
    print(f"one device: 1000 messages from {WRITERS} writers in {seconds:.1f} s")
