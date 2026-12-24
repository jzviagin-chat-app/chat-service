"""The chat module's entry point: the handler main.py gives the gateway (docs/CHAT.md).

As the gateway's chat backend (docs/GATEWAY.md §3) it has `handle` and `available`.
`handle(envelope)` gets one forwarded frame (docs/GATEWAY.md §3: the verified `user_id` and
`device_id`, the app's `frame` and the `traceparent`) and returns the frames to send back: a
`result` or an `error` with the request's `ref` (ARCHITECTURE.md §5.6). Every error carries the
request's `trace_id`; with `debug` (ENVIRONMENT=dev) its message also says the exact cause
(docs/CHAT.md §1).
"""

import logging
import re
import uuid
from collections.abc import Awaitable, Callable, Collection
from datetime import UTC, datetime
from typing import Any, Protocol

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.users import UserCheck, UserStatus
from chat_service.core.cassandra_manager import CassandraCallFailed, CassandraManagerError
from chat_service.core.metrics import CHAT_REQUESTS

log = logging.getLogger(__name__)

CREATE_CONVERSATION = "create_conversation"
SEND = "send"

# The only accepted spelling of an id (docs/CHAT.md R2.2): lowercase, 8-4-4-4-12, with hyphens.
_CANONICAL_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# A W3C traceparent: version-traceid-spanid-flags (docs/GATEWAY.md §3).
_TRACEPARENT = re.compile(r"[0-9a-f]{2}-([0-9a-f]{32})-[0-9a-f]{16}-[0-9a-f]{2}")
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

    async def status(self, user_id: uuid.UUID) -> UserCheck: ...


def utc_now() -> datetime:
    return datetime.now(UTC)


Reply = dict[str, Any]
Handler = Callable[[dict[str, Any]], Awaitable[Reply]]


class ChatModule:
    def __init__(
        self,
        store: Store,
        users: Users,
        *,
        available: Callable[[], bool],
        debug: bool = False,
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        self._store = store
        self._users = users
        self._available = available
        self._debug = debug  # ENVIRONMENT=dev: error messages say the exact cause
        self._now = now
        # The supported request types (docs/CHAT.md §1). The gateway forwards only these.
        self._handlers: dict[str, Handler] = {
            CREATE_CONVERSATION: self._create_conversation,
            SEND: self._send,
        }

    def available(self) -> bool:
        """Can requests be served right now: Cassandra has a session and is not open
        (docs/CHAT.md §3).
        Part of the chat backend interface the gateway uses (docs/GATEWAY.md §3)."""
        return self._available()

    async def handle(self, envelope: dict[str, Any]) -> list[Reply]:
        frame: dict[str, Any] = envelope["frame"]
        kind = frame.get("type")
        handler = self._handlers.get(kind) if isinstance(kind, str) else None
        if handler is None:
            return []  # the gateway forwards only the supported types
        reply = await handler(envelope)
        if reply["type"] == "error":
            trace_id = _trace_id(envelope)
            if trace_id:
                reply["trace_id"] = trace_id
        outcome = "ok" if reply["type"] == "result" else reply["error"]
        CHAT_REQUESTS.labels(kind, outcome).inc()
        return [reply]

    # ---- create_conversation (docs/CHAT.md §2) ----

    async def _create_conversation(self, envelope: dict[str, Any]) -> Reply:
        frame: dict[str, Any] = envelope["frame"]
        other_text = frame.get("user_id")
        if not isinstance(other_text, str):
            return _invalid(frame, "user_id", "user_id is missing")
        if not _CANONICAL_UUID.fullmatch(other_text):
            return _invalid(frame, "user_id", NOT_A_UUID)
        other = uuid.UUID(other_text)
        caller = uuid.UUID(envelope["user_id"])  # verified by the gateway (a token claim)
        conv_id = direct_conversation_id(caller, other)
        users = {caller, other}  # one user in a chat with yourself

        if not self._store.available:
            return self._unavailable(frame, STORAGE_UNAVAILABLE, "cassandra is not available")
        try:
            if users <= await self._store.members(conv_id):
                return _result(frame, conv_id=str(conv_id))  # exists already
        except CassandraManagerError as e:
            return self._unavailable(frame, STORAGE_UNAVAILABLE, _storage_cause(e))

        if other != caller:
            check = await self._users.status(other)
            if check.status is UserStatus.CHECK_FAILED:
                return self._unavailable(frame, USER_CHECK_FAILED, check.failure)
            if check.status is not UserStatus.ACTIVE:  # unknown, blocked, any other: alike
                return _error(frame, "unknown_user", "no such user")

        try:
            await self._store.create_direct(conv_id, users, self._now())
        except CassandraManagerError as e:
            return self._unavailable(frame, STORAGE_UNAVAILABLE, _storage_cause(e))
        log.info("conversation created", extra={"conv_id": str(conv_id)})
        return _result(frame, conv_id=str(conv_id))

    def _unavailable(self, frame: dict[str, Any], message: str, cause: str) -> Reply:
        """`error unavailable` with a fixed message; in dev the exact cause is appended."""
        return _error(frame, "unavailable", f"{message}: {cause}" if self._debug else message)

    # ---- send (step 5) ----

    async def _send(self, envelope: dict[str, Any]) -> Reply:
        return _error(envelope["frame"], "unavailable", "messages are not available yet")


# ---- failures ----

STORAGE_UNAVAILABLE = "storage unavailable"
USER_CHECK_FAILED = "user check failed"


def _storage_cause(error: CassandraManagerError) -> str:
    """For dev messages: the driver's error type (e.g. NoHostAvailable, TimeoutError), or why
    the call was skipped ("cassandra: no session" / "cassandra: open")."""
    if isinstance(error, CassandraCallFailed) and error.__cause__ is not None:
        return type(error.__cause__).__name__
    return f"cassandra: {error}"


def _trace_id(envelope: dict[str, Any]) -> str | None:
    """The trace id of the envelope's traceparent, or None (no traceparent, or an invalid one)."""
    traceparent = envelope.get("traceparent")
    if not isinstance(traceparent, str):
        return None
    match = _TRACEPARENT.fullmatch(traceparent)
    if match is None or match.group(1) == "0" * 32:
        return None
    return match.group(1)


# ---- replies ----


def _with_ref(frame: dict[str, Any], reply: Reply) -> Reply:
    if "ref" in frame:
        reply["ref"] = frame["ref"]
    return reply


def _result(frame: dict[str, Any], **fields: Any) -> Reply:
    return _with_ref(frame, {"type": "result", **fields})


def _error(frame: dict[str, Any], code: str, message: str, **fields: Any) -> Reply:
    return _with_ref(frame, {"type": "error", "error": code, "message": message, **fields})


def _invalid(frame: dict[str, Any], field: str, message: str) -> Reply:
    return _error(frame, "invalid_request", message, field=field)
