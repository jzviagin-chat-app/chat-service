"""The chat module's entry point: the handler main.py gives the gateway (docs/CHAT.md).

As the gateway's chat backend (docs/GATEWAY.md §3) it has `handle` and `available`.
`handle(envelope)` gets one forwarded frame (docs/GATEWAY.md §3: the verified `user_id` and
`device_id`, and the app's `frame`) and returns the frames to send back: a `result` or an `error`
with the request's `ref` (ARCHITECTURE.md §5.6).
"""

import logging
import re
import uuid
from collections.abc import Callable, Collection
from datetime import UTC, datetime
from typing import Any, Protocol

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.users import UserStatus, UsersUnavailable
from chat_service.core.cassandra_manager import CassandraManagerError
from chat_service.core.metrics import CHAT_REQUESTS

log = logging.getLogger(__name__)

CREATE_CONVERSATION = "create_conversation"
SEND = "send"

# The only accepted spelling of an id (docs/CHAT.md R2.2): lowercase, 8-4-4-4-12, with hyphens.
_CANONICAL_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
NOT_A_UUID = (
    "user_id must be a UUID in lowercase 8-4-4-4-12 form, e.g. 0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f"
)


class Store(Protocol):
    """chat/conversations.py's ConversationStore (the tests pass a fake)."""

    @property
    def available(self) -> bool: ...

    async def members(self, conv_id: uuid.UUID) -> set[uuid.UUID]: ...

    async def create_direct(
        self, conv_id: uuid.UUID, users: Collection[uuid.UUID], now: datetime
    ) -> None: ...


class Users(Protocol):
    """chat/users.py's AuthUsers (the tests pass a fake)."""

    async def status(self, user_id: uuid.UUID) -> UserStatus: ...


def utc_now() -> datetime:
    return datetime.now(UTC)


class ChatModule:
    def __init__(
        self,
        store: Store,
        users: Users,
        *,
        available: Callable[[], bool],
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        self._store = store
        self._users = users
        self._available = available
        self._now = now

    def available(self) -> bool:
        """Can requests be served right now: Cassandra has a session and is not open
        (docs/CHAT.md §3).
        Part of the chat backend interface the gateway uses (docs/GATEWAY.md §3)."""
        return self._available()

    async def handle(self, envelope: dict[str, Any]) -> list[dict[str, Any]]:
        frame: dict[str, Any] = envelope["frame"]
        kind = frame.get("type")
        if kind == CREATE_CONVERSATION:
            reply = await self._create_conversation(envelope["user_id"], frame)
        elif kind == SEND:  # messages come in step 5
            reply = _error(frame, "unavailable", "messages are not available yet")
        else:
            return []  # the gateway forwards only the types above
        outcome = "ok" if reply["type"] == "result" else reply["error"]
        CHAT_REQUESTS.labels(kind, outcome).inc()
        return [reply]

    # ---- create_conversation (docs/CHAT.md §2) ----

    async def _create_conversation(self, caller_id: str, frame: dict[str, Any]) -> dict[str, Any]:
        other_text = frame.get("user_id")
        if not isinstance(other_text, str):
            return _invalid(frame, "user_id", "user_id is missing")
        if not _CANONICAL_UUID.fullmatch(other_text):
            return _invalid(frame, "user_id", NOT_A_UUID)
        other = uuid.UUID(other_text)
        caller = uuid.UUID(caller_id)  # verified by the gateway (a token claim)
        conv_id = direct_conversation_id(caller, other)
        users = {caller, other}  # one user in a chat with yourself

        if not self._store.available:
            return _unavailable(frame)
        try:
            if users <= await self._store.members(conv_id):
                return _result(frame, conv_id=str(conv_id))  # exists already
        except CassandraManagerError:
            return _unavailable(frame)

        if other != caller:
            try:
                status = await self._users.status(other)
            except UsersUnavailable:
                return _unavailable(frame)
            if status is not UserStatus.ACTIVE:  # unknown, blocked, any other status: alike
                return _error(frame, "unknown_user", "no such user")

        try:
            await self._store.create_direct(conv_id, users, self._now())
        except CassandraManagerError:
            return _unavailable(frame)
        log.info("conversation created", extra={"conv_id": str(conv_id)})
        return _result(frame, conv_id=str(conv_id))


# ---- replies ----


def _with_ref(frame: dict[str, Any], reply: dict[str, Any]) -> dict[str, Any]:
    if "ref" in frame:
        reply["ref"] = frame["ref"]
    return reply


def _result(frame: dict[str, Any], **fields: Any) -> dict[str, Any]:
    return _with_ref(frame, {"type": "result", **fields})


def _error(frame: dict[str, Any], code: str, message: str, **fields: Any) -> dict[str, Any]:
    return _with_ref(frame, {"type": "error", "error": code, "message": message, **fields})


def _invalid(frame: dict[str, Any], field: str, message: str) -> dict[str, Any]:
    return _error(frame, "invalid_request", message, field=field)


def _unavailable(frame: dict[str, Any]) -> dict[str, Any]:
    return _error(frame, "unavailable", "try again later")
