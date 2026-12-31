"""Device inboxes: the one place that writes `device_inbox` (docs/CHAT.md F3).

A device's inbox holds the entries it hasn't acked yet (acks, receipts and sync come in step 7).
Each entry is ONE plain INSERT on the device's partition, keyed by
(device_id, conv_id, sender_user_id, msg_id, kind): writing the same message again writes the same
row, so a repeat is harmless. That is why a timed-out insert (unknown result) is simply sent
again: at most MAX_TIMEOUTS times per device and message, then the write fails.

No numbers and no conditional writes: writers never wait for each other, also when many senders
write to one device at the same time. The rows expire with the table's TTL (30 days).
"""

import asyncio
import uuid
from collections.abc import Sequence
from typing import Any, Protocol

from chat_service.chat.conversations import NewMessage
from chat_service.core.cassandra_manager import CassandraCallFailed
from chat_service.core.metrics import CHAT_INBOX_TIMEOUTS, CHAT_INBOX_WRITES

MAX_TIMEOUTS = 10  # timed-out inserts per device and message, then it fails

_ADD_ENTRY = (
    "INSERT INTO device_inbox (device_id, conv_id, sender_user_id, msg_id, kind, order_id, "
    "sender_device_id, payload_ver, payload, created_at) "
    "VALUES (?, ?, ?, ?, 'message', ?, ?, ?, ?, ?)"
)


class Cassandra(Protocol):
    """core/cassandra_manager.py's CassandraManager (the tests may wrap it)."""

    async def execute(self, cql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]: ...


class InboxTimedOut(Exception):
    """MAX_TIMEOUTS timed-out inserts in a row for one device and message."""


class Inboxes:
    def __init__(self, cassandra: Cassandra, *, max_timeouts: int = MAX_TIMEOUTS) -> None:
        self._cassandra = cassandra
        self._max_timeouts = max_timeouts

    async def add(self, device_id: uuid.UUID, message: NewMessage) -> None:
        """Write `message` into the device's inbox.
        Raises InboxTimedOut, or CassandraManagerError for a failure that isn't a timeout
        (Cassandra not available, or the call certainly failed)."""
        try:
            await self._insert(device_id, message)
        except asyncio.CancelledError:  # the request's time budget ran out (docs/CHAT.md §6)
            CHAT_INBOX_WRITES.labels("cancelled").inc()
            raise  # never swallow a cancellation
        except Exception:
            CHAT_INBOX_WRITES.labels("failed").inc()
            raise
        CHAT_INBOX_WRITES.labels("ok").inc()

    async def _insert(self, device_id: uuid.UUID, message: NewMessage) -> None:
        row = [
            device_id,
            message.conv_id,
            message.sender_user_id,
            message.msg_id,
            message.order_id,
            message.sender_device_id,
            message.payload_ver,
            message.payload,
            message.created_at,
        ]
        timeouts = 0
        while True:
            try:
                await self._cassandra.execute(_ADD_ENTRY, row)
                return
            except CassandraCallFailed as e:
                if not e.timed_out:
                    raise  # Cassandra is failing: stop
                CHAT_INBOX_TIMEOUTS.inc()
                timeouts += 1
                if timeouts >= self._max_timeouts:
                    raise InboxTimedOut(f"{timeouts} timeouts") from e
                # Unknown result: the same insert again (the same key = the same row).
