"""Conversation rows in Cassandra (keyspace `chat`, chat-infra manual/cassandra-schema.yaml):
`conversations`, `conversation_members`, `user_conversations` and the history, `message_history`.
Every call goes through the generic CassandraManager, which raises CassandraManagerError when
Cassandra can't be used."""

import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime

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
# A resend in the same month: the SAI index on msg_id, read inside one partition. sender_user_id
# can't be in the WHERE (it would need ALLOW FILTERING), so it is checked in code.
_FIND_MESSAGE = (
    "SELECT order_id, sender_user_id FROM message_history "
    "WHERE conv_id = ? AND month_bucket = ? AND msg_id = ?"
)
_ADD_MESSAGE = (
    "INSERT INTO message_history (conv_id, month_bucket, order_id, msg_id, sender_user_id, "
    "sender_device_id, payload_ver, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def month_bucket(now: datetime) -> int:
    """YYYYMM, e.g. 202612 (history partitions are per month)."""
    return now.year * 100 + now.month


def uuid7_time(id_: uuid.UUID) -> datetime:
    """When a UUIDv7 was made (UTC, ms precision): its first 48 bits are Unix milliseconds."""
    return datetime.fromtimestamp(id_.time / 1000, tz=UTC)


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


@dataclass(frozen=True)
class StoredMessage:
    """Where a message is in the history: its order_id, and whether it was already there."""

    order_id: uuid.UUID
    duplicate: bool  # True: a resend found in the same month; its first order_id is reused


class MsgIdTaken(Exception):
    """This month's history of the conversation already has the msg_id from another sender."""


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

    async def add_message(self, message: NewMessage) -> StoredMessage:
        """Store the message in the history, in the month bucket of its order_id (docs/CHAT.md S5),
        after looking its msg_id up in that bucket:
        - found from another sender -> MsgIdTaken, nothing written;
        - found only from this sender (a resend) -> nothing written, the stored order_id returned
          (the oldest one, if two racing resends both got in);
        - not found -> inserted.
        Only that month is looked at: a msg_id from another month is not found."""
        bucket = uuid7_month_bucket(message.order_id)
        rows = await self._cassandra.execute(
            _FIND_MESSAGE, [message.conv_id, bucket, message.msg_id]
        )
        if any(row["sender_user_id"] != message.sender_user_id for row in rows):
            raise MsgIdTaken
        stored = [row["order_id"] for row in rows]
        if stored:
            return StoredMessage(min(stored), duplicate=True)
        await self._cassandra.execute(
            _ADD_MESSAGE,
            [
                message.conv_id,
                bucket,
                message.order_id,
                message.msg_id,
                message.sender_user_id,
                message.sender_device_id,
                message.payload_ver,
                message.payload,
                message.created_at,
            ],
        )
        return StoredMessage(message.order_id, duplicate=False)
