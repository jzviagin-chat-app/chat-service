"""Conversation rows in Cassandra (keyspace `chat`, chat-infra manual/cassandra-schema.yaml):
`conversations`, `conversation_members`, `user_conversations` and the history, `message_history`.
Every call goes through the generic CassandraManager, which raises CassandraManagerError when
Cassandra can't be used."""

import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from chat_service.core.cassandra_manager import CassandraManager

_MEMBERS = "SELECT user_id FROM conversation_members WHERE conv_id = ?"
# IF NOT EXISTS: an existing row keeps its first_bucket (where its history starts).
_ADD_CONVERSATION = "INSERT INTO conversations (conv_id, first_bucket) VALUES (?, ?) IF NOT EXISTS"
_ADD_MEMBER = (
    "INSERT INTO conversation_members (conv_id, user_id, role, joined_at) "
    "VALUES (?, ?, 'member', ?)"
)
# `title` is left out: it reads as null, and writing an explicit null would store a tombstone.
_ADD_TO_CHAT_LIST = (
    "INSERT INTO user_conversations (user_id, conv_id, kind, joined_at) VALUES (?, ?, 'direct', ?)"
)
# A plain INSERT: no dedup (a resend is stored again, ARCHITECTURE.md §5.6).
_ADD_MESSAGE = (
    "INSERT INTO message_history (conv_id, month_bucket, order_id, msg_id, sender_user_id, "
    "sender_device_id, payload_ver, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
)

UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def month_bucket(now: datetime) -> int:
    """YYYYMM, e.g. 202612 (history partitions are per month)."""
    return now.year * 100 + now.month


def uuid7_time(id_: uuid.UUID) -> datetime:
    """When a UUIDv7 was made (UTC, ms precision): its first 48 bits are Unix milliseconds."""
    return UNIX_EPOCH + timedelta(milliseconds=id_.int >> 80)


def uuid7_month_bucket(order_id: uuid.UUID) -> int:
    """The history month of a message: the month (UTC) of its order_id."""
    return month_bucket(uuid7_time(order_id))


@dataclass(frozen=True)
class NewMessage:
    """One row of `message_history` (docs/CHAT.md §4)."""

    conv_id: uuid.UUID
    order_id: uuid.UUID  # UUIDv7 made by chat-service: the order and the month bucket
    msg_id: uuid.UUID  # UUIDv7 made by the app
    sender_user_id: uuid.UUID
    sender_device_id: uuid.UUID
    payload_ver: int
    payload: bytes  # opaque: never read, never logged
    created_at: datetime  # the app's clock (UTC), for display only


class ConversationStore:
    def __init__(self, cassandra: CassandraManager) -> None:
        self._cassandra = cassandra

    @property
    def available(self) -> bool:
        return self._cassandra.available

    async def members(self, conv_id: uuid.UUID) -> set[uuid.UUID]:
        rows = await self._cassandra.execute(_MEMBERS, [conv_id])
        return {row["user_id"] for row in rows}

    async def create_direct(
        self, conv_id: uuid.UUID, users: Collection[uuid.UUID], now: datetime
    ) -> None:
        """The conversation's row (only if missing), then members + chat lists in one LOGGED batch.
        `now` is UTC."""
        await self._cassandra.execute(_ADD_CONVERSATION, [conv_id, month_bucket(now)])
        statements: list[tuple[str, list[object]]] = []
        for user_id in users:
            statements.append((_ADD_MEMBER, [conv_id, user_id, now]))
            statements.append((_ADD_TO_CHAT_LIST, [user_id, conv_id, now]))
        await self._cassandra.execute_batch(statements)

    async def add_message(self, message: NewMessage) -> None:
        """Insert the message into the history, in the month bucket of its order_id."""
        await self._cassandra.execute(
            _ADD_MESSAGE,
            [
                message.conv_id,
                uuid7_month_bucket(message.order_id),
                message.order_id,
                message.msg_id,
                message.sender_user_id,
                message.sender_device_id,
                message.payload_ver,
                message.payload,
                message.created_at,
            ],
        )
