"""Device inboxes: the one place that writes `inbox_by_device` (PLAN.md §5.1, docs/CHAT.md F3).

Every device has an inbox: its messages numbered 1, 2, 3, ... with no holes (`inbox_seq`). The
number and the message are written in ONE conditional batch on the device's partition, so a number
never exists without its message:

  UPDATE ... SET last_seq = N+1, inbox_id = I  IF last_seq = N AND inbox_id = I   (static columns)
  INSERT row N+1 with the message

Both statements carry the same TTL (30 days), so `last_seq` / `inbox_id` expire in the same second
as the newest message. After that the next writer starts a new inbox:
`IF last_seq = null` -> last_seq = 1, a new random inbox_id, message 1.

A batch that is not applied (another writer took the number first, a "lost race") returns the
current `last_seq` and `inbox_id`: the next attempt uses them, without another read. A batch that
timed out has an unknown result; it is sent again unchanged (the same N and I): if the first one
was applied, the repeat is not, it returns the current values and the message is written again at
the next number: a harmless duplicate (apps drop known msg_ids). Counted separately per device and
message: at most MAX_LOST_RACES lost races (each followed by a random pause of 0-20 ms, so racing
writers spread out) and at most MAX_TIMEOUTS timeouts; either limit reached = the write fails.

The serial consistency (the Paxos round of the IF) is LOCAL_SERIAL, set for every call by the
CassandraManager (docs/CHAT.md C1.2): one datacenter, so it is the same as SERIAL.
"""

import asyncio
import random
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from chat_service.chat.conversations import NewMessage
from chat_service.core.cassandra_manager import CassandraCallFailed
from chat_service.core.metrics import CHAT_INBOX_LOST_RACES, CHAT_INBOX_TIMEOUTS, CHAT_INBOX_WRITES

INBOX_TTL_SECONDS = 30 * 24 * 3600  # 30 days, the table's default_time_to_live
MAX_LOST_RACES = 50  # lost races per device and message, then it fails
MAX_TIMEOUTS = 10  # timed-out batches per device and message, then it fails
RACE_PAUSE_SECONDS = (0.0, 0.020)  # after a lost race: a uniformly random pause in this range

_STATE = "SELECT last_seq, inbox_id FROM inbox_by_device WHERE device_id = ? LIMIT 1"
_NEXT_NUMBER = (
    "UPDATE inbox_by_device USING TTL ? SET last_seq = ?, inbox_id = ? "
    "WHERE device_id = ? IF last_seq = ? AND inbox_id = ?"
)
_NEW_INBOX = (
    "UPDATE inbox_by_device USING TTL ? SET last_seq = 1, inbox_id = ? "
    "WHERE device_id = ? IF last_seq = null"
)
_ADD_ROW = (
    "INSERT INTO inbox_by_device (device_id, inbox_seq, msg_id, conv_id, sender_user_id, "
    "sender_device_id, payload_ver, payload, created_at, order_id) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?"
)


class Cassandra(Protocol):
    """core/cassandra_manager.py's CassandraManager (the tests may wrap it)."""

    async def execute(self, cql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]: ...

    async def execute_batch(
        self, statements: Sequence[tuple[str, Sequence[Any]]]
    ) -> list[dict[str, Any]]: ...


class InboxAttemptsExhausted(Exception):
    """No batch was applied: MAX_LOST_RACES lost races or MAX_TIMEOUTS timeouts were reached."""


class InboxBusy(InboxAttemptsExhausted):
    """MAX_LOST_RACES lost races: other writers kept taking the number (Cassandra is fine)."""


class InboxTimedOut(InboxAttemptsExhausted):
    """MAX_TIMEOUTS timed-out batches."""


@dataclass(frozen=True)
class InboxPosition:
    """Where a message was written: the device's inbox and its number there."""

    inbox_id: uuid.UUID
    inbox_seq: int


@dataclass(frozen=True)
class _State:
    """The inbox as last seen: last_seq None = no inbox (never written, or expired)."""

    last_seq: int | None
    inbox_id: uuid.UUID | None


class Inboxes:
    def __init__(
        self,
        cassandra: Cassandra,
        *,
        ttl_seconds: int = INBOX_TTL_SECONDS,
        max_lost_races: int = MAX_LOST_RACES,
        max_timeouts: int = MAX_TIMEOUTS,
        race_pause_seconds: tuple[float, float] = RACE_PAUSE_SECONDS,
    ) -> None:
        self._cassandra = cassandra
        self._ttl = ttl_seconds  # shorter only in tests (expiry)
        self._max_lost_races = max_lost_races
        self._max_timeouts = max_timeouts
        self._race_pause = race_pause_seconds

    async def add(self, device_id: uuid.UUID, message: NewMessage) -> InboxPosition:
        """Write `message` into the device's inbox at the next number.
        Raises InboxBusy (lost races) / InboxTimedOut (timeouts), or CassandraManagerError for a
        failure that isn't a timeout (Cassandra not available, or a call certainly not applied)."""
        try:
            position = await self._add(device_id, message)
        except asyncio.CancelledError:  # the request's deadline (docs/CHAT.md §6)
            CHAT_INBOX_WRITES.labels("cancelled").inc()
            raise  # never swallow a cancellation
        except Exception:
            CHAT_INBOX_WRITES.labels("failed").inc()
            raise
        CHAT_INBOX_WRITES.labels("ok").inc()
        return position

    async def _add(self, device_id: uuid.UUID, message: NewMessage) -> InboxPosition:
        state = await self._read_state(device_id)
        batch, position = self._batch(device_id, state, message)
        lost_races = timeouts = 0
        while True:
            try:
                rows = await self._cassandra.execute_batch(batch)
            except CassandraCallFailed as e:
                if not e.timed_out:
                    raise  # certainly not applied, and Cassandra is failing: stop
                CHAT_INBOX_TIMEOUTS.inc()
                timeouts += 1
                if timeouts >= self._max_timeouts:
                    raise InboxTimedOut(f"{timeouts} timeouts") from e
                continue  # unknown result: the very same batch again (same number and inbox)
            if _applied(rows):
                return position
            CHAT_INBOX_LOST_RACES.inc()
            lost_races += 1
            if lost_races >= self._max_lost_races:
                raise InboxBusy(f"{lost_races} lost races")
            # A random pause, so the writers racing for this inbox don't all retry at once.
            await asyncio.sleep(random.uniform(*self._race_pause))  # noqa: S311 (timing only)
            # The reply carries the current values; without them (e.g. the inbox expired
            # meanwhile) read them again.
            state = _current_values(rows) or await self._read_state(device_id)
            batch, position = self._batch(device_id, state, message)

    def _batch(
        self, device_id: uuid.UUID, state: _State, message: NewMessage
    ) -> tuple[list[tuple[str, list[object]]], InboxPosition]:
        """The conditional batch that writes `message` at the number after `state`, and where it
        lands if applied."""
        if state.last_seq is None or state.inbox_id is None:
            # No inbox: propose a new one. Only the winner's id ever exists; a fresh id per
            # proposal, so an old (expired) inbox's id is never reused.
            position = InboxPosition(uuid.uuid4(), 1)
            claim = (_NEW_INBOX, [self._ttl, position.inbox_id, device_id])
        else:
            position = InboxPosition(state.inbox_id, state.last_seq + 1)
            ttl_set_where = [self._ttl, position.inbox_seq, position.inbox_id, device_id]
            condition = [state.last_seq, state.inbox_id]  # IF it is still N and I
            claim = (_NEXT_NUMBER, [*ttl_set_where, *condition])
        return [claim, (_ADD_ROW, self._row(device_id, position.inbox_seq, message))], position

    async def _read_state(self, device_id: uuid.UUID) -> _State:
        rows = await self._cassandra.execute(_STATE, [device_id])
        if not rows:
            return _State(None, None)
        return _State(rows[0]["last_seq"], rows[0]["inbox_id"])

    def _row(self, device_id: uuid.UUID, number: int, message: NewMessage) -> list[object]:
        return [
            device_id,
            number,
            message.msg_id,
            message.conv_id,
            message.sender_user_id,
            message.sender_device_id,
            message.payload_ver,
            message.payload,
            message.created_at,
            message.order_id,
            self._ttl,
        ]


def _applied(rows: list[dict[str, Any]]) -> bool:
    return bool(rows) and bool(rows[0].get("[applied]"))


def _current_values(rows: list[dict[str, Any]]) -> _State | None:
    """The current last_seq and inbox_id from a not-applied batch's reply, if it has both."""
    for row in rows:
        last_seq, inbox_id = row.get("last_seq"), row.get("inbox_id")
        if last_seq is not None and inbox_id is not None:
            return _State(last_seq, inbox_id)
    return None
