"""Conversation rows in Cassandra (keyspace `chat`, chat-infra manual/cassandra-schema.yaml):
`conversation_seq`, `conversation_members`, `user_conversations`. Every call goes through the
generic CassandraManager, which raises CassandraManagerError when Cassandra can't be used."""

import uuid
from collections.abc import Collection
from datetime import datetime

from chat_service.core.cassandra_manager import CassandraManager

_MEMBERS = "SELECT user_id FROM conversation_members WHERE conv_id = ?"
# IF NOT EXISTS: an existing row keeps its last_seq and first_bucket (the numbering is never reset).
_START_NUMBERING = (
    "INSERT INTO conversation_seq (conv_id, last_seq, first_bucket) VALUES (?, 0, ?) IF NOT EXISTS"
)
_ADD_MEMBER = (
    "INSERT INTO conversation_members (conv_id, user_id, role, joined_at) "
    "VALUES (?, ?, 'member', ?)"
)
# `title` is left out: it reads as null, and writing an explicit null would store a tombstone.
_ADD_TO_CHAT_LIST = (
    "INSERT INTO user_conversations (user_id, conv_id, kind, joined_at) VALUES (?, ?, 'direct', ?)"
)


def month_bucket(now: datetime) -> int:
    """YYYYMM, e.g. 202612 (history partitions are per month)."""
    return now.year * 100 + now.month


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
        """The numbering row (only if missing), then members + chat lists in one LOGGED batch.
        `now` is UTC."""
        await self._cassandra.execute(_START_NUMBERING, [conv_id, month_bucket(now)])
        statements: list[tuple[str, list[object]]] = []
        for user_id in users:
            statements.append((_ADD_MEMBER, [conv_id, user_id, now]))
            statements.append((_ADD_TO_CHAT_LIST, [user_id, conv_id, now]))
        await self._cassandra.execute_batch(statements)
