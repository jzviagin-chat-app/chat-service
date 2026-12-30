"""The chat module's entry point: the handler main.py gives the gateway (docs/CHAT.md).

As the gateway's chat backend (docs/GATEWAY.md §3) it has `handle` and `available`.
`handle(envelope)` gets one forwarded frame (docs/GATEWAY.md §3: the verified `user_id` and
`device_id`, the app's `frame` and the `traceparent`) and returns the frames to send back: a
`result` or an `error` with the request's `ref` (ARCHITECTURE.md §5.6). Every error carries the
request's `trace_id`; with `debug` (ENVIRONMENT=dev) its message also says the exact cause
(docs/CHAT.md §1).
"""

import asyncio
import base64
import logging
import re
import uuid
from collections.abc import Awaitable, Callable, Collection
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, TypeGuard

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.conversations import NewMessage
from chat_service.chat.devices import DeviceList
from chat_service.chat.inbox import InboxBusy, InboxPosition, InboxTimedOut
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
UUID_EXAMPLE = "0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f"
NOT_A_UUID = f"user_id must be a UUID in lowercase 8-4-4-4-12 form, e.g. {UUID_EXAMPLE}"

# send's limits (docs/CHAT.md §4).
# The base64 text (ASCII: characters = bytes), ~384 KiB decoded. The largest text message (65,536
# characters x 4 bytes in UTF-8 = 256 KiB, plus encryption overhead) is ~341 KiB in base64.
MAX_PAYLOAD_BASE64_CHARS = 512 * 1024
MAX_CLOCK_DIFFERENCE = timedelta(hours=24)  # created_at vs. the server's time
MAX_PAYLOAD_VER = 2**31 - 1  # a Cassandra int

# The time budget (docs/CHAT.md §6). The gateway sends how long it will wait (`timeout_ms`); chat
# starts its own timer when the envelope arrives (no clocks compared between the two) and stops
# DEADLINE_MARGIN before the end, so its own answer reaches the gateway before the gateway gives up.
DEADLINE_MARGIN = timedelta(milliseconds=500)
# Chat's own cap, whatever the gateway sends; also the budget when `timeout_ms` is missing or
# invalid.
MAX_BUDGET = timedelta(seconds=10)


class Store(Protocol):
    """chat/conversations.py's ConversationStore (the tests pass a fake)."""

    @property
    def available(self) -> bool: ...

    async def members(self, conv_id: uuid.UUID) -> set[uuid.UUID]: ...

    async def create_direct(
        self, conv_id: uuid.UUID, users: Collection[uuid.UUID], now: datetime
    ) -> None: ...

    async def add_message(self, message: NewMessage) -> None: ...


class Users(Protocol):
    """chat/users.py's AuthUsers (the tests pass a fake)."""

    async def status(self, user_id: uuid.UUID) -> UserCheck: ...


class Devices(Protocol):
    """chat/devices.py's DeviceLists (the tests pass a fake)."""

    async def of_user(self, user_id: uuid.UUID) -> DeviceList: ...


class InboxWriter(Protocol):
    """chat/inbox.py's Inboxes (the tests pass a fake)."""

    async def add(self, device_id: uuid.UUID, message: NewMessage) -> InboxPosition: ...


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
        devices: Devices,
        inboxes: InboxWriter,
        available: Callable[[], bool],
        debug: bool = False,
        now: Callable[[], datetime] = utc_now,
        new_order_id: Callable[[], uuid.UUID] = uuid.uuid7,
    ) -> None:
        self._store = store
        self._users = users
        self._devices = devices
        self._inboxes = inboxes
        self._available = available
        self._debug = debug  # ENVIRONMENT=dev: error messages say the exact cause
        self._now = now
        self._new_order_id = new_order_id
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
        reply = await self._within_deadline(handler, envelope)
        if reply["type"] == "error":
            trace_id = _trace_id(envelope)
            if trace_id:
                reply["trace_id"] = trace_id
        outcome = "ok" if reply["type"] == "result" else reply["error"]
        CHAT_REQUESTS.labels(kind, outcome).inc()
        return [reply]

    async def _within_deadline(self, handler: Handler, envelope: dict[str, Any]) -> Reply:
        """Run the handler for at most its budget (docs/CHAT.md §6): min(timeout_ms, MAX_BUDGET)
        minus DEADLINE_MARGIN, counted from now. When it runs out, the handler is cancelled (with
        everything it awaits, e.g. inbox retries) and the answer is `unavailable` / `deadline
        exceeded`; no budget left at all: that answer at once, without any work."""
        frame: dict[str, Any] = envelope["frame"]
        seconds_left = (_budget(envelope) - DEADLINE_MARGIN).total_seconds()
        if seconds_left <= 0:
            log.warning("chat request deadline exceeded", extra={"type": frame.get("type")})
            return self._unavailable(frame, DEADLINE_EXCEEDED, "no time left at arrival")
        try:
            # asyncio.timeout ~ an AbortSignal.timeout() that also cancels the awaited work.
            async with asyncio.timeout(seconds_left) as budget:
                return await handler(envelope)
        except TimeoutError:
            if not budget.expired():
                raise  # a TimeoutError from inside the handler, not our budget
            log.warning("chat request deadline exceeded", extra={"type": frame.get("type")})
            return self._unavailable(frame, DEADLINE_EXCEEDED, "ran past the deadline")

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

    # ---- send (docs/CHAT.md §4) ----

    async def _send(self, envelope: dict[str, Any]) -> Reply:
        order_id = self._new_order_id()  # the message's place in the conversation: received now
        frame: dict[str, Any] = envelope["frame"]
        parsed = _parse_send(frame)
        if isinstance(parsed, dict):
            return parsed  # an error reply
        conv_id, msg_id, created_at_ms, payload_ver, payload = parsed

        created_at = _from_epoch_ms(created_at_ms, self._now())
        if created_at is None:
            return _error(frame, "bad_created_at", "created_at is more than 24 h from server time")

        if not self._store.available:
            return self._unavailable(frame, STORAGE_UNAVAILABLE, "cassandra is not available")
        caller = uuid.UUID(envelope["user_id"])  # verified by the gateway (token claims)
        sender_device = uuid.UUID(envelope["device_id"])
        message = NewMessage(
            conv_id=conv_id,
            order_id=order_id,
            msg_id=msg_id,
            sender_user_id=caller,
            sender_device_id=sender_device,
            payload_ver=payload_ver,
            payload=payload,
            created_at=created_at,
        )
        try:
            members = await self._store.members(conv_id)
            if caller not in members:
                return _error(frame, "not_member", "not a member of this conversation")
            await self._store.add_message(message)
        except CassandraManagerError as e:
            return self._unavailable(frame, STORAGE_UNAVAILABLE, _storage_cause(e))

        # Fan-out (docs/CHAT.md F1): an inbox row for every device of every member.
        devices = await self._devices_of(members)
        if isinstance(devices, str):
            return self._unavailable(frame, DEVICE_LIST_FAILED, devices)
        devices.add(sender_device)  # the list may not have caught up with a fresh sign-in
        failure = await self._write_inboxes(devices, message)
        if failure is not None:
            return self._unavailable(frame, *failure)

        ids = {"conv_id": str(conv_id), "msg_id": str(msg_id), "order_id": str(order_id)}
        # Never the payload or created_at.
        log.info("message stored", extra={**ids, "devices": len(devices)})
        return _result(frame, msg_id=str(msg_id), order_id=str(order_id))

    async def _devices_of(self, members: Collection[uuid.UUID]) -> set[uuid.UUID] | str:
        """Every device of every member (one set: no device twice), or why a list couldn't be
        read. The lists are read at the same time (asyncio.gather ~ Promise.all)."""
        lists = await asyncio.gather(*(self._devices.of_user(user) for user in members))
        devices: set[uuid.UUID] = set()
        for found in lists:
            if found.failed:
                return found.failure
            devices.update(found.device_ids)
        return devices

    async def _write_inboxes(
        self, devices: Collection[uuid.UUID], message: NewMessage
    ) -> tuple[str, str] | None:
        """Write the message into every device's inbox, all at the same time, and wait for all of
        them (also when one fails: none is left running after the answer). None when every one
        was written, else (the fixed message, the cause for dev messages): `inbox busy` when the
        only failures are lost-race limits, else `storage unavailable` (the more serious one wins:
        Cassandra failing or timing out)."""
        outcomes = await asyncio.gather(
            *(self._inboxes.add(device, message) for device in devices),
            return_exceptions=True,  # each failure comes back as a value instead of raising
        )
        storage: str | None = None  # the first Cassandra failure's cause
        busy: str | None = None  # the first lost-race limit's cause
        for outcome in outcomes:
            if isinstance(outcome, CassandraManagerError):
                storage = storage or _storage_cause(outcome)
            elif isinstance(outcome, InboxTimedOut):
                storage = storage or f"inbox: {outcome}"
            elif isinstance(outcome, InboxBusy):
                busy = busy or f"inbox: {outcome}"
            elif isinstance(outcome, BaseException):
                raise outcome  # a bug, not Cassandra: the gateway logs it and answers unavailable
        if storage is not None:
            return STORAGE_UNAVAILABLE, storage
        if busy is not None:
            return INBOX_BUSY, busy
        return None


# ---- send's validation (docs/CHAT.md S2) ----

SendFields = tuple[uuid.UUID, uuid.UUID, int, int, bytes]
BAD_PAYLOAD = "payload must be a base64 string (standard, padded)"


def _parse_send(frame: dict[str, Any]) -> SendFields | Reply:
    """The send frame's fields (conv_id, msg_id, created_at in ms, payload_ver, decoded payload),
    or the reply for the first bad one: `invalid_request`, or `too_large` for a payload over the
    limit (checked before decoding it, which is the expensive part)."""
    conv_text = frame.get("conv_id")
    if not isinstance(conv_text, str):
        return _invalid(frame, "conv_id", "conv_id is missing")
    if not _CANONICAL_UUID.fullmatch(conv_text):
        return _invalid(
            frame,
            "conv_id",
            f"conv_id must be a UUID in lowercase 8-4-4-4-12 form, e.g. {UUID_EXAMPLE}",
        )
    msg_text = frame.get("msg_id")
    if not isinstance(msg_text, str):
        return _invalid(frame, "msg_id", "msg_id is missing")
    if not _CANONICAL_UUID.fullmatch(msg_text) or uuid.UUID(msg_text).version != 7:
        return _invalid(
            frame,
            "msg_id",
            f"msg_id must be a UUIDv7 in lowercase 8-4-4-4-12 form, e.g. {UUID_EXAMPLE}",
        )
    created_at = frame.get("created_at")
    if not _is_int(created_at):
        return _invalid(
            frame, "created_at", "created_at must be an integer: milliseconds since 1970-01-01 UTC"
        )
    payload_ver = frame.get("payload_ver")
    if not _is_int(payload_ver) or not 1 <= payload_ver <= MAX_PAYLOAD_VER:
        return _invalid(
            frame, "payload_ver", f"payload_ver must be an integer from 1 to {MAX_PAYLOAD_VER}"
        )
    payload_text = frame.get("payload")
    if not isinstance(payload_text, str):
        return _invalid(frame, "payload", BAD_PAYLOAD)
    if len(payload_text) > MAX_PAYLOAD_BASE64_CHARS:
        return _error(frame, "too_large", "payload is over 512 KiB of base64 text")
    payload = _decode_base64(payload_text)
    if payload is None:
        return _invalid(frame, "payload", BAD_PAYLOAD)
    return uuid.UUID(conv_text), uuid.UUID(msg_text), created_at, payload_ver, payload


def _is_int(value: object) -> TypeGuard[int]:
    """A JSON integer: `True` / `False` are ints in Python, but not here."""
    return isinstance(value, int) and not isinstance(value, bool)


def _decode_base64(text: str) -> bytes | None:
    """Strict standard base64: only the alphabet, correct padding, nothing after it; else None."""
    try:
        return base64.b64decode(text, validate=True)
    except ValueError:  # binascii.Error (bad base64) or a non-ASCII character
        return None


def _from_epoch_ms(ms: int, now: datetime) -> datetime | None:
    """`ms` as a UTC datetime, or None when it is more than 24 h from `now`."""
    try:
        created = datetime.fromtimestamp(ms / 1000, tz=UTC)
    except OverflowError, ValueError, OSError:  # far outside any clock (e.g. 10**20)
        return None
    if abs(created - now) > MAX_CLOCK_DIFFERENCE:
        return None
    return created


# ---- failures ----

STORAGE_UNAVAILABLE = "storage unavailable"
USER_CHECK_FAILED = "user check failed"
DEVICE_LIST_FAILED = "device list failed"
DEADLINE_EXCEEDED = "deadline exceeded"
INBOX_BUSY = "inbox busy"


def _budget(envelope: dict[str, Any]) -> timedelta:
    """How long the request may run: the envelope's `timeout_ms`, at most MAX_BUDGET; MAX_BUDGET
    when it is missing, not a JSON integer, or not positive."""
    timeout_ms = envelope.get("timeout_ms")
    if not _is_int(timeout_ms) or timeout_ms <= 0:
        return MAX_BUDGET
    return min(timedelta(milliseconds=timeout_ms), MAX_BUDGET)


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
