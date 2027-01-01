"""The chat module (chat/module.py, docs/CHAT.md): requests, create_conversation's validation and
flow (R2, R3), send's (§4) and its fan-out (§5), with a fake store, fake device lists, fake inboxes
and a fake auth-service."""

import asyncio
import base64
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from prometheus_client import REGISTRY

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.conversations import (
    ConversationStore,
    MsgIdTaken,
    NewMessage,
    StoredMessage,
    uuid7_month_bucket,
    uuid7_time,
)
from chat_service.chat.devices import DeviceList, DeviceLists, DeviceSource
from chat_service.chat.inbox import Inboxes, InboxTimedOut
from chat_service.chat.module import ChatModule
from chat_service.chat.users import AuthUsers, UserCheck, UserStatus
from chat_service.core.cassandra_manager import CassandraCallFailed, CassandraUnavailable
from tests.conftest import eventually

CALLER = uuid.UUID("0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f")
OTHER = uuid.UUID("0193f0a2-1111-7222-9333-444455556666")
CONV = direct_conversation_id(CALLER, OTHER)
NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)


# The fakes below are subclasses of the real classes (the module takes those types). They don't
# call the real __init__: every method the module uses is replaced, so no Cassandra, Redis or
# auth-service is needed.


class FakeStore(ConversationStore):
    def __init__(self) -> None:  # no super().__init__(): no Cassandra underneath
        self._available = True
        self.rows: dict[uuid.UUID, set[uuid.UUID]] = {}
        self.calls: list[str] = []
        self.created: list[tuple[uuid.UUID, set[uuid.UUID], datetime]] = []
        self.messages: list[NewMessage] = []
        self.fail_on: str | None = None  # "members", "create" or "add_message"

    @property
    def available(self) -> bool:
        return self._available

    @available.setter
    def available(self, value: bool) -> None:
        self._available = value

    async def members(self, conv_id: uuid.UUID) -> set[uuid.UUID]:
        self.calls.append("members")
        if self.fail_on == "members":
            raise CassandraCallFailed("execute") from TimeoutError()
        return set(self.rows.get(conv_id, set()))

    async def create_direct(
        self, conv_id: uuid.UUID, users: Collection[uuid.UUID], now: datetime
    ) -> None:
        self.calls.append("create")
        if self.fail_on == "create":
            raise CassandraCallFailed("batch") from TimeoutError()
        self.created.append((conv_id, set(users), now))
        self.rows.setdefault(conv_id, set()).update(users)

    async def add_message(self, message: NewMessage) -> StoredMessage:
        """Like ConversationStore's: the same msg_id in this conversation and month from another
        sender -> MsgIdTaken; from this sender -> not stored again, its order_id comes back."""
        self.calls.append("add_message")
        if self.fail_on == "add_message":
            raise CassandraCallFailed("execute") from TimeoutError()
        month = uuid7_month_bucket(message.order_id)
        found = [
            old
            for old in self.messages
            if (old.conv_id, old.msg_id) == (message.conv_id, message.msg_id)
            and uuid7_month_bucket(old.order_id) == month
        ]
        if any(old.sender_user_id != message.sender_user_id for old in found):
            raise MsgIdTaken
        if found:
            return StoredMessage(found[0].order_id, duplicate=True)
        self.messages.append(message)
        return StoredMessage(message.order_id, duplicate=False)


class FakeUsers(AuthUsers):
    def __init__(self) -> None:  # no super().__init__(): no auth-service underneath
        self.statuses = {OTHER: UserStatus.ACTIVE, CALLER: UserStatus.ACTIVE}
        self.failure: str | None = None  # set: the check fails with this reason
        self.asked: list[uuid.UUID] = []

    async def status(self, user_id: uuid.UUID) -> UserCheck:
        self.asked.append(user_id)
        if self.failure is not None:
            return UserCheck(UserStatus.CHECK_FAILED, self.failure)
        return UserCheck(self.statuses.get(user_id, UserStatus.UNKNOWN))


DEVICE = uuid.UUID("0193f0a2-2222-7333-8444-555566667777")  # the sending device
CALLER_TABLET = uuid.UUID("0193f0a2-2222-7333-8444-000000000001")
OTHER_PHONE = uuid.UUID("0193f0a2-2222-7333-8444-000000000002")
OTHER_TABLET = uuid.UUID("0193f0a2-2222-7333-8444-000000000003")


class FakeDevices(DeviceLists):
    """DeviceLists: `lists` per user (default: from Redis, CALLER's two devices and OTHER's two);
    `asked` = the users asked for."""

    def __init__(self) -> None:  # no super().__init__(): no Redis / auth-service underneath
        self.lists: dict[uuid.UUID, DeviceList] = {
            CALLER: DeviceList(DeviceSource.REDIS, (DEVICE, CALLER_TABLET)),
            OTHER: DeviceList(DeviceSource.REDIS, (OTHER_PHONE, OTHER_TABLET)),
        }
        self.asked: list[uuid.UUID] = []

    async def of_user(self, user_id: uuid.UUID) -> DeviceList:
        self.asked.append(user_id)
        return self.lists.get(user_id, DeviceList(DeviceSource.AUTH_UNKNOWN_USER))


class FakeInboxes(Inboxes):
    """Inboxes: `written` = (device, message) per inbox row; `fail_for` makes a device's write
    raise; while `gate` is set and not released, every write waits for it."""

    def __init__(self, calls: list[str]) -> None:  # no super().__init__(): no Cassandra
        self.calls = calls  # the store's: shows the order of history and inbox writes
        self.written: list[tuple[uuid.UUID, NewMessage]] = []
        self.fail_for: dict[uuid.UUID, Exception] = {}
        self.gate: asyncio.Event | None = None
        self.started = 0
        self.cancelled = 0  # writes cancelled while waiting (the request's budget ran out)

    async def add(self, device_id: uuid.UUID, message: NewMessage) -> None:
        self.calls.append("inbox")
        self.started += 1
        if self.gate is not None:
            try:
                await self.gate.wait()
            except asyncio.CancelledError:
                self.cancelled += 1
                raise
        if device_id in self.fail_for:
            raise self.fail_for[device_id]
        self.written.append((device_id, message))

    @property
    def devices(self) -> list[uuid.UUID]:
        return sorted(device for device, _ in self.written)


@pytest.fixture
def store() -> FakeStore:
    return FakeStore()


@pytest.fixture
def users() -> FakeUsers:
    return FakeUsers()


@pytest.fixture
def devices() -> FakeDevices:
    return FakeDevices()


@pytest.fixture
def inboxes(store: FakeStore) -> FakeInboxes:
    return FakeInboxes(store.calls)


def make_chat(
    store: FakeStore,
    users: FakeUsers,
    devices: FakeDevices | None = None,
    inboxes: FakeInboxes | None = None,
    **options: Any,
) -> ChatModule:
    """A ChatModule on the fakes (new device lists / inboxes unless given); `options` as
    ChatModule's (available defaults to True)."""
    options.setdefault("available", lambda: True)
    return ChatModule(
        store,
        users,
        devices=devices or FakeDevices(),
        inboxes=inboxes or FakeInboxes(store.calls),
        **options,
    )


@pytest.fixture
def chat(
    store: FakeStore, users: FakeUsers, devices: FakeDevices, inboxes: FakeInboxes
) -> ChatModule:
    return make_chat(store, users, devices, inboxes, now=lambda: NOW)


async def ask(
    chat: ChatModule,
    frame: dict[str, Any],
    caller: uuid.UUID = CALLER,
    traceparent: str | None = None,
    timeout_ms: Any = None,
) -> Any:
    """The module's one answer to `frame`; `timeout_ms` is left out of the envelope when None."""
    envelope: dict[str, Any] = {
        "user_id": str(caller),
        "device_id": str(DEVICE),
        "frame": frame,
    }
    if traceparent is not None:
        envelope["traceparent"] = traceparent
    if timeout_ms is not None:
        envelope["timeout_ms"] = timeout_ms
    replies = await chat.handle(envelope)
    assert len(replies) == 1, replies
    return replies[0]


def create(user_id: Any = str(OTHER), **extra: Any) -> dict[str, Any]:
    frame: dict[str, Any] = {"type": "create_conversation", "ref": "r1", **extra}
    if user_id is not None:
        frame["user_id"] = user_id
    return frame


STORAGE_UNAVAILABLE = {
    "type": "error",
    "ref": "r1",
    "error": "unavailable",
    "message": "storage unavailable",
}
USER_CHECK_FAILED = {
    "type": "error",
    "ref": "r1",
    "error": "unavailable",
    "message": "user check failed",
}
UNKNOWN_USER = {"type": "error", "ref": "r1", "error": "unknown_user", "message": "no such user"}


# ---- a new conversation ----


async def test_a_new_conversation(chat: ChatModule, store: FakeStore, users: FakeUsers) -> None:
    assert await ask(chat, create()) == {"type": "result", "ref": "r1", "conv_id": str(CONV)}
    assert store.calls == ["members", "create"]
    assert users.asked == [OTHER]
    assert store.created == [(CONV, {CALLER, OTHER}, NOW)]


async def test_the_other_user_creating_it_gets_the_same_id(chat: ChatModule) -> None:
    reply = await ask(chat, create(str(CALLER)), caller=OTHER)
    assert reply["conv_id"] == str(CONV)


async def test_a_repeat_changes_nothing_and_asks_nobody(
    chat: ChatModule, store: FakeStore, users: FakeUsers
) -> None:
    await ask(chat, create())
    store.calls.clear()
    users.asked.clear()
    assert await ask(chat, create()) == {"type": "result", "ref": "r1", "conv_id": str(CONV)}
    assert store.calls == ["members"]  # no write
    assert users.asked == []  # no auth call


async def test_a_partial_create_is_finished_by_a_repeat(chat: ChatModule, store: FakeStore) -> None:
    store.rows[CONV] = {CALLER}  # e.g. an older failure (members incomplete)
    await ask(chat, create())
    assert store.calls == ["members", "create"]


async def test_a_chat_with_yourself(chat: ChatModule, store: FakeStore, users: FakeUsers) -> None:
    reply = await ask(chat, create(str(CALLER)))
    assert reply == {
        "type": "result",
        "ref": "r1",
        "conv_id": str(direct_conversation_id(CALLER, CALLER)),
    }
    assert users.asked == []  # no auth check for yourself
    assert store.created == [(direct_conversation_id(CALLER, CALLER), {CALLER}, NOW)]
    store.calls.clear()
    await ask(chat, create(str(CALLER)))  # the one user present: exists
    assert store.calls == ["members"]


async def test_no_ref_no_ref_in_the_answer(chat: ChatModule) -> None:
    frame = create()
    del frame["ref"]
    assert await ask(chat, frame) == {"type": "result", "conv_id": str(CONV)}


# ---- validation (R2) ----


@pytest.mark.parametrize("missing", [None, 5, ["a"], {"id": 1}])
async def test_user_id_missing(chat: ChatModule, store: FakeStore, missing: Any) -> None:
    frame = create(None) if missing is None else create(missing)
    assert await ask(chat, frame) == {
        "type": "error",
        "ref": "r1",
        "error": "invalid_request",
        "field": "user_id",
        "message": "user_id is missing",
    }
    assert store.calls == []


NOT_CANONICAL = [
    "",
    "nope",
    "0193f0a2-1111-7222-9333",
    str(OTHER) + "0",
    str(OTHER).upper(),  # upper case
    str(OTHER).replace("-", ""),  # no hyphens
    "{" + str(OTHER) + "}",  # braces
    "urn:uuid:" + str(OTHER),
    " " + str(OTHER),
    str(OTHER) + "\n",
]


@pytest.mark.parametrize("bad", NOT_CANONICAL)
async def test_user_id_not_a_uuid(
    chat: ChatModule, store: FakeStore, users: FakeUsers, bad: str
) -> None:
    assert await ask(chat, create(bad)) == {
        "type": "error",
        "ref": "r1",
        "error": "invalid_request",
        "field": "user_id",
        "message": "user_id must be a UUID in lowercase 8-4-4-4-12 form, "
        "e.g. 0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f",
    }
    assert store.calls == [] and users.asked == []


# ---- the other user (R3.3) ----


async def test_an_unknown_user(chat: ChatModule, store: FakeStore, users: FakeUsers) -> None:
    del users.statuses[OTHER]
    assert await ask(chat, create()) == UNKNOWN_USER
    assert store.calls == ["members"]  # nothing written


async def test_a_blocked_user_is_answered_like_an_unknown_one(
    chat: ChatModule, store: FakeStore, users: FakeUsers
) -> None:
    users.statuses[OTHER] = UserStatus.BLOCKED
    assert await ask(chat, create()) == UNKNOWN_USER
    assert store.created == []


async def test_any_other_status_is_answered_like_an_unknown_user(
    chat: ChatModule, store: FakeStore, users: FakeUsers
) -> None:
    users.statuses[OTHER] = UserStatus.OTHER  # e.g. a future "deleted"
    assert await ask(chat, create()) == UNKNOWN_USER
    assert store.created == []


async def test_auth_failing_is_unavailable(
    chat: ChatModule, store: FakeStore, users: FakeUsers
) -> None:
    users.failure = "auth-service answered 401"
    assert await ask(chat, create()) == USER_CHECK_FAILED  # prod: the fixed text only
    assert store.created == []


# ---- Cassandra (R3.1, R3.8) ----


async def test_cassandra_unavailable_answers_at_once(
    chat: ChatModule, store: FakeStore, users: FakeUsers
) -> None:
    store.available = False
    assert await ask(chat, create()) == STORAGE_UNAVAILABLE
    assert store.calls == [] and users.asked == []  # no query, no auth call


@pytest.mark.parametrize("where", ["members", "create"])
async def test_a_cassandra_failure_is_unavailable(
    chat: ChatModule, store: FakeStore, where: str
) -> None:
    store.fail_on = where
    assert await ask(chat, create()) == STORAGE_UNAVAILABLE


async def test_cassandra_skipping_a_call_is_unavailable(chat: ChatModule, store: FakeStore) -> None:
    async def skipped(conv_id: uuid.UUID) -> set[uuid.UUID]:
        raise CassandraUnavailable("open")

    store.members = skipped  # type: ignore[method-assign]
    assert await ask(chat, create()) == STORAGE_UNAVAILABLE


# ---- send (§4) ----

# A UUIDv7 made on 2026-12-31 23:59:59.999 UTC: its month is 202612, a millisecond later 202701.
ORDER_ID = uuid.UUID("01a2ce8b-d3ff-7000-8000-000000000001")
MSG_ID = uuid.UUID("0193f0a2-3333-7444-8555-666677778888")
NOW_MS = int(NOW.timestamp() * 1000)
DAY_MS = 24 * 3600 * 1000
MAX_PAYLOAD = 512 * 1024  # base64 characters
MAX_PAYLOAD_DECODED = MAX_PAYLOAD // 4 * 3  # 393216 bytes = 384 KiB


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def send_frame(**fields: Any) -> dict[str, Any]:
    """A valid send; a field set to None is left out."""
    frame: dict[str, Any] = {
        "type": "send",
        "ref": "r1",
        "conv_id": str(CONV),
        "msg_id": str(MSG_ID),
        "created_at": NOW_MS - 1500,
        "payload_ver": 1,
        "payload": b64(b"opaque bytes"),
    }
    frame.update(fields)
    return {k: v for k, v in frame.items() if v is not None}


@pytest.fixture
def order_ids() -> list[uuid.UUID]:
    """Every order id the module asked for."""
    return []


@pytest.fixture
def send_chat(
    store: FakeStore,
    users: FakeUsers,
    devices: FakeDevices,
    inboxes: FakeInboxes,
    order_ids: list[uuid.UUID],
) -> ChatModule:
    def new_order_id() -> uuid.UUID:
        order_ids.append(ORDER_ID)
        return ORDER_ID

    store.rows[CONV] = {CALLER, OTHER}
    return make_chat(store, users, devices, inboxes, now=lambda: NOW, new_order_id=new_order_id)


def invalid(field: str, message: str) -> dict[str, Any]:
    return {
        "type": "error",
        "ref": "r1",
        "error": "invalid_request",
        "field": field,
        "message": message,
    }


async def test_a_send_is_stored_and_answered(
    send_chat: ChatModule, store: FakeStore, users: FakeUsers, order_ids: list[uuid.UUID]
) -> None:
    reply = await ask(send_chat, send_frame())
    assert reply == {
        "type": "result",
        "ref": "r1",
        "msg_id": str(MSG_ID),
        "order_id": str(ORDER_ID),
    }
    assert order_ids == [ORDER_ID]  # made once
    assert store.calls == ["members", "add_message"] + ["inbox"] * 3  # history first
    assert users.asked == []  # no auth call: no blocked / deleted check
    assert store.messages == [
        NewMessage(
            conv_id=CONV,
            order_id=ORDER_ID,
            msg_id=MSG_ID,
            sender_user_id=CALLER,
            sender_device_id=DEVICE,
            payload_ver=1,
            payload=b"opaque bytes",
            created_at=NOW - timedelta(milliseconds=1500),
        )
    ]


def test_the_month_bucket_is_order_ids_month() -> None:
    assert uuid7_time(ORDER_ID) == datetime(2026, 12, 31, 23, 59, 59, 999000, tzinfo=UTC)
    assert uuid7_month_bucket(ORDER_ID) == 202612
    next_ms = uuid.UUID(int=ORDER_ID.int + (1 << 80))  # one millisecond later
    assert uuid7_month_bucket(next_ms) == 202701


SECOND_ORDER_ID = uuid.UUID(int=ORDER_ID.int - (1 << 80))  # one millisecond earlier, same month


async def test_a_resend_in_the_same_month_keeps_its_order_id(
    store: FakeStore,
    users: FakeUsers,
    devices: FakeDevices,
    inboxes: FakeInboxes,
    caplog: pytest.LogCaptureFixture,
) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    new_ids = iter([ORDER_ID, SECOND_ORDER_ID])
    chat = make_chat(store, users, devices, inboxes, now=lambda: NOW, new_order_id=new_ids.__next__)
    caplog.set_level("INFO", logger="chat_service.chat.module")
    first = await ask(chat, send_frame())
    second = await ask(chat, send_frame())
    assert first == second  # the same result: msg_id and the first order_id
    assert second["order_id"] == str(ORDER_ID)
    assert len(store.messages) == 1  # no second history row
    # The inboxes are written again with the first order_id: the same rows (in case the first
    # try's fan-out didn't finish).
    assert len(inboxes.written) == 6
    assert {message.order_id for _, message in inboxes.written} == {ORDER_ID}
    logged = [r for r in caplog.records if r.getMessage() == "message stored"]
    assert [(r.order_id, r.duplicate) for r in logged] == [  # type: ignore[attr-defined]
        (str(ORDER_ID), False),
        (str(ORDER_ID), True),
    ]


async def test_a_resend_in_another_month_is_stored_again(
    store: FakeStore, users: FakeUsers
) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    next_month = uuid.UUID(int=ORDER_ID.int + (1 << 80))  # one millisecond later: January
    new_ids = iter([ORDER_ID, next_month])
    chat = make_chat(store, users, now=lambda: NOW, new_order_id=new_ids.__next__)
    await ask(chat, send_frame())
    second = await ask(chat, send_frame())
    assert second["order_id"] == str(next_month)
    assert len(store.messages) == 2  # accepted: apps drop it by msg_id


MSG_ID_TAKEN = invalid("msg_id", "msg_id already used in this conversation by another sender")


async def test_a_msg_id_used_by_another_member_is_refused_and_nothing_is_written(
    send_chat: ChatModule, store: FakeStore, devices: FakeDevices, inboxes: FakeInboxes
) -> None:
    await ask(send_chat, send_frame())
    store.calls.clear()
    devices.asked.clear()
    written = len(inboxes.written)
    assert await ask(send_chat, send_frame(), caller=OTHER) == MSG_ID_TAKEN
    assert store.calls == ["members", "add_message"]  # no inbox write
    assert [m.sender_user_id for m in store.messages] == [CALLER]  # no history row
    assert devices.asked == []  # no device lists
    assert len(inboxes.written) == written


async def test_a_taken_msg_id_error_carries_the_trace_id(
    send_chat: ChatModule, store: FakeStore
) -> None:
    await ask(send_chat, send_frame())
    reply = await ask(send_chat, send_frame(), caller=OTHER, traceparent=TRACEPARENT)
    assert reply == {**MSG_ID_TAKEN, "trace_id": TRACE_ID}


async def test_the_other_member_can_send(send_chat: ChatModule, store: FakeStore) -> None:
    reply = await ask(send_chat, send_frame(), caller=OTHER)
    assert reply["type"] == "result"
    assert store.messages[0].sender_user_id == OTHER


async def test_an_order_id_is_made_even_for_a_refused_send(
    send_chat: ChatModule, order_ids: list[uuid.UUID]
) -> None:
    await ask(send_chat, send_frame(conv_id="nope"))
    assert order_ids == [ORDER_ID]  # once, when the handler starts


async def test_the_default_order_id_is_a_new_uuid7(store: FakeStore, users: FakeUsers) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    chat = make_chat(store, users)
    before = datetime.now(UTC)
    reply = await ask(chat, send_frame(created_at=int(before.timestamp() * 1000)))
    order_id = uuid.UUID(reply["order_id"])
    assert order_id.version == 7
    assert store.messages[0].order_id == order_id


async def test_not_a_member(send_chat: ChatModule, store: FakeStore) -> None:
    stranger = uuid.UUID("0193f0a2-4444-7555-8666-777788889999")
    assert await ask(send_chat, send_frame(), caller=stranger) == {
        "type": "error",
        "ref": "r1",
        "error": "not_member",
        "message": "not a member of this conversation",
    }
    assert store.messages == []


async def test_no_such_conversation_is_not_member(send_chat: ChatModule, store: FakeStore) -> None:
    other_conv = str(uuid.uuid4())
    reply = await ask(send_chat, send_frame(conv_id=other_conv))
    assert reply["error"] == "not_member"
    assert store.messages == []


# validation (S2)

CONV_ID_FORMAT = (
    "conv_id must be a UUID in lowercase 8-4-4-4-12 form, e.g. 0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f"
)
MSG_ID_FORMAT = (
    "msg_id must be a UUIDv7 in lowercase 8-4-4-4-12 form, "
    "e.g. 0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f"
)
CREATED_AT_FORMAT = "created_at must be an integer: milliseconds since 1970-01-01 UTC"
PAYLOAD_VER_FORMAT = "payload_ver must be an integer from 1 to 2147483647"
PAYLOAD_FORMAT = "payload must be a base64 string (standard, padded)"


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"conv_id": None}, invalid("conv_id", "conv_id is missing")),
        ({"conv_id": 5}, invalid("conv_id", "conv_id is missing")),
        ({"conv_id": str(CONV).upper()}, invalid("conv_id", CONV_ID_FORMAT)),
        ({"conv_id": str(CONV).replace("-", "")}, invalid("conv_id", CONV_ID_FORMAT)),
        ({"conv_id": "nope"}, invalid("conv_id", CONV_ID_FORMAT)),
        ({"msg_id": None}, invalid("msg_id", "msg_id is missing")),
        ({"msg_id": ["x"]}, invalid("msg_id", "msg_id is missing")),
        ({"msg_id": str(MSG_ID).upper()}, invalid("msg_id", MSG_ID_FORMAT)),
        ({"msg_id": "{" + str(MSG_ID) + "}"}, invalid("msg_id", MSG_ID_FORMAT)),
        ({"msg_id": str(uuid.uuid4())}, invalid("msg_id", MSG_ID_FORMAT)),  # not version 7
        ({"msg_id": str(CONV)}, invalid("msg_id", MSG_ID_FORMAT)),  # version 8
        ({"created_at": None}, invalid("created_at", CREATED_AT_FORMAT)),
        ({"created_at": True}, invalid("created_at", CREATED_AT_FORMAT)),
        ({"created_at": float(NOW_MS)}, invalid("created_at", CREATED_AT_FORMAT)),
        ({"created_at": str(NOW_MS)}, invalid("created_at", CREATED_AT_FORMAT)),
        ({"created_at": "2026-12-23T10:00:00Z"}, invalid("created_at", CREATED_AT_FORMAT)),
        ({"payload_ver": None}, invalid("payload_ver", PAYLOAD_VER_FORMAT)),
        ({"payload_ver": 0}, invalid("payload_ver", PAYLOAD_VER_FORMAT)),
        ({"payload_ver": -1}, invalid("payload_ver", PAYLOAD_VER_FORMAT)),
        ({"payload_ver": 2**31}, invalid("payload_ver", PAYLOAD_VER_FORMAT)),
        ({"payload_ver": True}, invalid("payload_ver", PAYLOAD_VER_FORMAT)),
        ({"payload_ver": 1.0}, invalid("payload_ver", PAYLOAD_VER_FORMAT)),
        ({"payload_ver": "1"}, invalid("payload_ver", PAYLOAD_VER_FORMAT)),
        ({"payload": None}, invalid("payload", PAYLOAD_FORMAT)),
        ({"payload": 12}, invalid("payload", PAYLOAD_FORMAT)),
        ({"payload": "YQ"}, invalid("payload", PAYLOAD_FORMAT)),  # no padding
        ({"payload": "YQ==="}, invalid("payload", PAYLOAD_FORMAT)),  # excess padding
        ({"payload": "YQ==YQ=="}, invalid("payload", PAYLOAD_FORMAT)),  # data after padding
        ({"payload": "Y Q=="}, invalid("payload", PAYLOAD_FORMAT)),
        ({"payload": "YQ==\n"}, invalid("payload", PAYLOAD_FORMAT)),
        ({"payload": "-_8="}, invalid("payload", PAYLOAD_FORMAT)),  # URL-safe alphabet
        ({"payload": "é"}, invalid("payload", PAYLOAD_FORMAT)),
        # several bad fields: the first one is named
        ({"conv_id": "nope", "payload": 1}, invalid("conv_id", CONV_ID_FORMAT)),
        ({"created_at": None, "payload_ver": 0}, invalid("created_at", CREATED_AT_FORMAT)),
    ],
)
async def test_send_validation(
    send_chat: ChatModule, store: FakeStore, fields: dict[str, Any], expected: dict[str, Any]
) -> None:
    frame = send_frame()
    frame.update(fields)
    frame = {k: v for k, v in frame.items() if v is not None}
    assert await ask(send_chat, frame) == expected
    assert store.calls == []  # nothing read or written


@pytest.mark.parametrize("payload_ver", [1, 2**31 - 1])
async def test_payload_ver_edges_are_accepted(send_chat: ChatModule, payload_ver: int) -> None:
    assert (await ask(send_chat, send_frame(payload_ver=payload_ver)))["type"] == "result"


async def test_an_empty_payload_is_accepted(send_chat: ChatModule, store: FakeStore) -> None:
    assert (await ask(send_chat, send_frame(payload="")))["type"] == "result"
    assert store.messages[0].payload == b""


async def test_a_payload_of_512_kib_of_base64_is_accepted(
    send_chat: ChatModule, store: FakeStore
) -> None:
    data = bytes(range(256)) * (MAX_PAYLOAD_DECODED // 256)
    assert len(b64(data)) == MAX_PAYLOAD  # exactly 524288 characters
    assert (await ask(send_chat, send_frame(payload=b64(data))))["type"] == "result"
    assert store.messages[0].payload == data


TOO_LARGE = {
    "type": "error",
    "ref": "r1",
    "error": "too_large",
    "message": "payload is over 512 KiB of base64 text",
}


async def test_a_payload_over_512_kib_of_base64_is_too_large(
    send_chat: ChatModule, store: FakeStore
) -> None:
    payload = b64(b"x" * (MAX_PAYLOAD_DECODED + 1))
    assert len(payload) == MAX_PAYLOAD + 4  # the next valid base64 length
    assert await ask(send_chat, send_frame(payload=payload)) == TOO_LARGE
    assert store.calls == []


async def test_a_too_long_payload_is_too_large_before_it_is_decoded(send_chat: ChatModule) -> None:
    assert await ask(send_chat, send_frame(payload="!" * (MAX_PAYLOAD + 1))) == TOO_LARGE


async def test_validation_comes_before_too_large(send_chat: ChatModule) -> None:
    frame = send_frame(payload="A" * (MAX_PAYLOAD + 4), payload_ver=0)
    assert (await ask(send_chat, frame))["error"] == "invalid_request"


@pytest.mark.parametrize("offset", [DAY_MS, -DAY_MS, 0])
async def test_created_at_within_24_h_is_accepted(
    send_chat: ChatModule, store: FakeStore, offset: int
) -> None:
    assert (await ask(send_chat, send_frame(created_at=NOW_MS + offset)))["type"] == "result"
    assert store.messages[0].created_at == NOW + timedelta(milliseconds=offset)


async def test_created_at_keeps_its_exact_millisecond(store: FakeStore, users: FakeUsers) -> None:
    ms = 1798406629123  # 2026-12-27 21:23:49.123 UTC
    store.rows[CONV] = {CALLER, OTHER}
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    chat = make_chat(store, users, now=lambda: now)
    assert (await ask(chat, send_frame(created_at=ms)))["type"] == "result"
    stored = store.messages[0].created_at
    assert stored == datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)
    assert stored.microsecond == 123000


@pytest.mark.parametrize(
    "created_at",
    [NOW_MS + DAY_MS + 1, NOW_MS - DAY_MS - 1, 0, -1, 10**20, -(10**20), 10**30, 10**400],
)
async def test_created_at_further_than_24_h_is_refused(
    send_chat: ChatModule, store: FakeStore, created_at: int
) -> None:
    assert await ask(send_chat, send_frame(created_at=created_at)) == {
        "type": "error",
        "ref": "r1",
        "error": "bad_created_at",
        "message": "created_at is more than 24 h from server time",
    }
    assert store.calls == []


async def test_too_large_comes_before_bad_created_at(send_chat: ChatModule) -> None:
    frame = send_frame(payload="A" * (MAX_PAYLOAD + 4), created_at=0)
    assert (await ask(send_chat, frame))["error"] == "too_large"


# Cassandra (S3.1, S3.5)


async def test_send_with_cassandra_unavailable_answers_at_once(
    send_chat: ChatModule, store: FakeStore
) -> None:
    store.available = False
    assert await ask(send_chat, send_frame()) == STORAGE_UNAVAILABLE
    assert store.calls == []


async def test_validation_comes_before_cassandra_unavailable(
    send_chat: ChatModule, store: FakeStore
) -> None:
    store.available = False
    assert (await ask(send_chat, send_frame(msg_id="x")))["error"] == "invalid_request"


@pytest.mark.parametrize("where", ["members", "add_message"])
async def test_a_cassandra_failure_in_send_is_unavailable(
    send_chat: ChatModule, store: FakeStore, where: str
) -> None:
    store.fail_on = where
    assert await ask(send_chat, send_frame()) == STORAGE_UNAVAILABLE
    assert store.calls.count(where) == 1  # one attempt, no retry


async def test_send_dev_names_the_storage_error(store: FakeStore, users: FakeUsers) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    store.fail_on = "add_message"
    chat = make_chat(store, users, debug=True, now=lambda: NOW)
    reply = await ask(chat, send_frame())
    assert reply["message"] == "storage unavailable: TimeoutError"


async def test_send_without_ref_has_no_ref(send_chat: ChatModule) -> None:
    frame = send_frame()
    del frame["ref"]
    assert await ask(send_chat, frame) == {
        "type": "result",
        "msg_id": str(MSG_ID),
        "order_id": str(ORDER_ID),
    }


# ---- fan-out (docs/CHAT.md §5) ----


async def test_every_device_of_both_members_gets_an_inbox_row(
    send_chat: ChatModule, devices: FakeDevices, inboxes: FakeInboxes, store: FakeStore
) -> None:
    reply = await ask(send_chat, send_frame())
    assert reply == {
        "type": "result",
        "ref": "r1",
        "msg_id": str(MSG_ID),
        "order_id": str(ORDER_ID),
    }
    assert sorted(devices.asked) == sorted([CALLER, OTHER])
    # not the sending device (the result proves it has the message); its other devices do
    assert inboxes.devices == sorted([CALLER_TABLET, OTHER_PHONE, OTHER_TABLET])
    assert all(message == store.messages[0] for _, message in inboxes.written)  # the same message


async def test_a_sending_device_missing_from_its_list_changes_nothing(
    send_chat: ChatModule, devices: FakeDevices, inboxes: FakeInboxes
) -> None:
    devices.lists[CALLER] = DeviceList(DeviceSource.REDIS, (CALLER_TABLET,))  # cache lagging
    assert (await ask(send_chat, send_frame()))["type"] == "result"
    assert inboxes.devices == sorted([CALLER_TABLET, OTHER_PHONE, OTHER_TABLET])


async def test_a_device_in_two_lists_gets_one_row(
    send_chat: ChatModule, devices: FakeDevices, inboxes: FakeInboxes
) -> None:
    devices.lists[OTHER] = DeviceList(DeviceSource.AUTH, (OTHER_PHONE, CALLER_TABLET, OTHER_PHONE))
    assert (await ask(send_chat, send_frame()))["type"] == "result"
    assert inboxes.devices == sorted([CALLER_TABLET, OTHER_PHONE])


async def test_a_chat_with_yourself_fans_out_to_your_other_devices(
    store: FakeStore, users: FakeUsers, devices: FakeDevices, inboxes: FakeInboxes
) -> None:
    self_conv = direct_conversation_id(CALLER, CALLER)
    store.rows[self_conv] = {CALLER}
    chat = make_chat(store, users, devices, inboxes, now=lambda: NOW)
    assert (await ask(chat, send_frame(conv_id=str(self_conv))))["type"] == "result"
    assert devices.asked == [CALLER]  # one member: one list
    assert inboxes.devices == [CALLER_TABLET]


async def test_an_unknown_recipient_has_no_devices_and_the_send_succeeds(
    send_chat: ChatModule, devices: FakeDevices, inboxes: FakeInboxes
) -> None:
    devices.lists[OTHER] = DeviceList(DeviceSource.AUTH_UNKNOWN_USER)  # auth's 404
    assert (await ask(send_chat, send_frame()))["type"] == "result"
    assert inboxes.devices == [CALLER_TABLET]


@pytest.mark.parametrize("caller_devices", [(), (DEVICE,)], ids=["none", "only_the_sender"])
async def test_no_other_device_writes_no_inbox_and_still_answers(
    send_chat: ChatModule,
    devices: FakeDevices,
    inboxes: FakeInboxes,
    caller_devices: tuple[uuid.UUID, ...],
) -> None:
    devices.lists[CALLER] = DeviceList(DeviceSource.REDIS, caller_devices)
    devices.lists[OTHER] = DeviceList(DeviceSource.REDIS, ())
    assert (await ask(send_chat, send_frame()))["type"] == "result"
    assert inboxes.started == 0


DEVICE_LIST_FAILED = {
    "type": "error",
    "ref": "r1",
    "error": "unavailable",
    "message": "device list failed",
}


async def test_a_failed_device_list_is_unavailable(
    send_chat: ChatModule, devices: FakeDevices, inboxes: FakeInboxes, store: FakeStore
) -> None:
    devices.lists[OTHER] = DeviceList(DeviceSource.FAILED, failure="auth-service answered 429")
    assert await ask(send_chat, send_frame()) == DEVICE_LIST_FAILED
    assert len(store.messages) == 1  # the history row stays (a resend this month finds it)
    assert inboxes.written == []  # no inbox is written without every list


async def test_dev_names_the_device_list_failure(
    dev_chat: ChatModule, devices: FakeDevices, store: FakeStore
) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    devices.lists[OTHER] = DeviceList(DeviceSource.FAILED, failure="ConnectTimeout")
    reply = await ask(dev_chat, send_frame())
    assert reply["message"] == "device list failed: ConnectTimeout"


def timed_out_batch() -> CassandraCallFailed:
    error = CassandraCallFailed("batch")
    error.__cause__ = TimeoutError()
    return error


@pytest.mark.parametrize(
    ("error", "cause"),
    [
        (timed_out_batch(), "TimeoutError"),
        (CassandraUnavailable("open"), "cassandra: open"),
        (InboxTimedOut("10 timeouts"), "inbox: 10 timeouts"),
    ],
)
async def test_a_failed_inbox_write_is_unavailable(
    store: FakeStore,
    users: FakeUsers,
    devices: FakeDevices,
    inboxes: FakeInboxes,
    error: Exception,
    cause: str,
) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    inboxes.fail_for[OTHER_TABLET] = error
    chat = make_chat(store, users, devices, inboxes, now=lambda: NOW)
    assert await ask(chat, send_frame()) == STORAGE_UNAVAILABLE
    # the other devices' writes still ran to the end (none is left running after the answer)
    assert inboxes.devices == sorted([CALLER_TABLET, OTHER_PHONE])
    dev = make_chat(store, users, devices, inboxes, debug=True, now=lambda: NOW)
    assert (await ask(dev, send_frame()))["message"] == f"storage unavailable: {cause}"


async def test_a_bug_in_an_inbox_write_is_raised(
    send_chat: ChatModule, inboxes: FakeInboxes
) -> None:
    inboxes.fail_for[OTHER_PHONE] = KeyError("bug")
    with pytest.raises(KeyError):  # the gateway logs it and answers unavailable
        await ask(send_chat, send_frame())


async def test_the_result_comes_only_after_every_inbox_is_written(
    send_chat: ChatModule, inboxes: FakeInboxes
) -> None:
    inboxes.gate = asyncio.Event()
    answer = asyncio.create_task(ask(send_chat, send_frame()))

    async def all_started() -> bool:
        return inboxes.started == 3

    await eventually(all_started)  # the three writes run at the same time
    await asyncio.sleep(0.05)
    assert not answer.done()  # no ✓ while they are waiting
    inboxes.gate.set()
    assert (await answer)["type"] == "result"
    assert len(inboxes.written) == 3


async def test_no_fan_out_for_a_refused_send(
    send_chat: ChatModule, devices: FakeDevices, inboxes: FakeInboxes, store: FakeStore
) -> None:
    await ask(send_chat, send_frame(), caller=uuid.UUID("0193f0a2-4444-7555-8666-777788889999"))
    store.fail_on = "add_message"
    assert await ask(send_chat, send_frame()) == STORAGE_UNAVAILABLE
    assert devices.asked == [] and inboxes.written == []


async def test_the_log_line_has_ids_the_device_count_and_duplicate_only(
    send_chat: ChatModule, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="chat_service.chat.module")
    await ask(send_chat, send_frame())
    [record] = [r for r in caplog.records if r.getMessage() == "message stored"]
    assert record.devices == 3  # type: ignore[attr-defined]
    assert record.duplicate is False  # type: ignore[attr-defined]
    assert record.msg_id == str(MSG_ID)  # type: ignore[attr-defined]
    assert b64(b"opaque bytes") not in str(record.__dict__)
    assert "created_at" not in record.__dict__


# ---- the time budget (docs/CHAT.md §6) ----

DEADLINE_EXCEEDED = {
    "type": "error",
    "ref": "r1",
    "error": "unavailable",
    "message": "deadline exceeded",
}


class SlowStore(FakeStore):
    """A store whose membership read never ends (until cancelled)."""

    def __init__(self) -> None:
        super().__init__()
        self.cancelled = False

    async def members(self, conv_id: uuid.UUID) -> set[uuid.UUID]:
        self.calls.append("members")
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        return set()


def elapsed_since(started: float) -> float:
    return asyncio.get_running_loop().time() - started


@pytest.mark.parametrize("timeout_ms", [1, 499, 500])
async def test_no_budget_left_answers_at_once(
    send_chat: ChatModule, store: FakeStore, timeout_ms: int
) -> None:
    # timeout_ms - 500 ms margin <= 0: no work at all
    assert await ask(send_chat, send_frame(), timeout_ms=timeout_ms) == DEADLINE_EXCEEDED
    assert store.calls == []


async def test_a_handler_running_past_its_budget_is_stopped(users: FakeUsers) -> None:
    store = SlowStore()
    store.rows[CONV] = {CALLER, OTHER}
    chat = make_chat(store, users, now=lambda: NOW)
    started = asyncio.get_running_loop().time()
    # 600 ms - the 500 ms margin = 100 ms of work, timed from arrival
    reply = await ask(chat, send_frame(), timeout_ms=600, traceparent=TRACEPARENT)
    assert reply == {**DEADLINE_EXCEEDED, "trace_id": TRACE_ID}
    assert store.cancelled  # the read was cancelled, not left running
    assert 0.09 <= elapsed_since(started) < 1


async def test_the_budget_applies_to_every_request_type(users: FakeUsers) -> None:
    chat = make_chat(SlowStore(), users, now=lambda: NOW)
    assert await ask(chat, create(), timeout_ms=550) == DEADLINE_EXCEEDED


async def test_the_budget_cancels_the_inbox_writes(
    send_chat: ChatModule, inboxes: FakeInboxes, store: FakeStore
) -> None:
    inboxes.gate = asyncio.Event()  # every write waits (like retrying) until cancelled
    reply = await ask(send_chat, send_frame(), timeout_ms=600)
    assert reply == DEADLINE_EXCEEDED
    assert inboxes.started == 3 and inboxes.cancelled == 3  # nothing left running
    assert inboxes.written == []
    assert len(store.messages) == 1  # a partial write: a resend this month finds it
    current = asyncio.current_task()
    assert [t for t in asyncio.all_tasks() if t is not current] == []


async def test_a_budget_in_time_changes_nothing(send_chat: ChatModule) -> None:
    assert (await ask(send_chat, send_frame(), timeout_ms=10_000))["type"] == "result"


@pytest.mark.parametrize("timeout_ms", [None, True, "10000", 600.0, [600], 0, -5])
async def test_a_missing_or_invalid_timeout_gets_the_max_budget(
    users: FakeUsers, monkeypatch: pytest.MonkeyPatch, timeout_ms: Any
) -> None:
    from chat_service.chat import module

    monkeypatch.setattr(module, "MAX_BUDGET", timedelta(milliseconds=600))
    store = SlowStore()
    store.rows[CONV] = {CALLER, OTHER}
    chat = make_chat(store, users, now=lambda: NOW)
    started = asyncio.get_running_loop().time()
    assert await ask(chat, send_frame(), timeout_ms=timeout_ms) == DEADLINE_EXCEEDED
    assert 0.09 <= elapsed_since(started) < 1  # 600 ms - 500 ms margin


async def test_chat_caps_the_budget_whatever_the_gateway_sends(
    users: FakeUsers, monkeypatch: pytest.MonkeyPatch
) -> None:
    from chat_service.chat import module

    monkeypatch.setattr(module, "MAX_BUDGET", timedelta(milliseconds=600))
    store = SlowStore()
    store.rows[CONV] = {CALLER, OTHER}
    chat = make_chat(store, users, now=lambda: NOW)
    started = asyncio.get_running_loop().time()
    assert await ask(chat, send_frame(), timeout_ms=3_600_000) == DEADLINE_EXCEEDED
    assert elapsed_since(started) < 1


def test_the_max_budget_and_margin() -> None:
    from chat_service.chat import module

    budget_and_margin = (module.MAX_BUDGET, module.DEADLINE_MARGIN)
    assert budget_and_margin == (timedelta(seconds=10), timedelta(milliseconds=500))


async def test_dev_says_which_budget_case(
    store: FakeStore, users: FakeUsers, inboxes: FakeInboxes
) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    dev = make_chat(store, users, inboxes=inboxes, debug=True, now=lambda: NOW)
    reply = await ask(dev, send_frame(), timeout_ms=500)
    assert reply["message"] == "deadline exceeded: no time left at arrival"
    inboxes.gate = asyncio.Event()
    reply = await ask(dev, send_frame(), timeout_ms=600)
    assert reply["message"] == "deadline exceeded: ran past the deadline"


async def test_a_deadline_answer_is_counted(send_chat: ChatModule) -> None:
    def count() -> float:
        labels = {"type": "send", "outcome": "unavailable"}
        return REGISTRY.get_sample_value("chat_requests_total", labels) or 0.0

    before = count()
    await ask(send_chat, send_frame(), timeout_ms=100)
    assert count() == before + 1


# ---- the errors stay distinct ----


async def test_a_timeout_error_from_inside_a_handler_is_not_deadline_exceeded(
    users: FakeUsers,
) -> None:
    class RaisingStore(FakeStore):
        async def members(self, conv_id: uuid.UUID) -> set[uuid.UUID]:
            raise TimeoutError("something inside timed out")

    chat = make_chat(RaisingStore(), users, now=lambda: NOW)
    # not our budget: raised on (the gateway logs it and answers its own unavailable)
    with pytest.raises(TimeoutError):
        await ask(chat, send_frame(), timeout_ms=10_000)


@pytest.mark.parametrize(
    ("cause", "message"),
    [
        ("deadline", "deadline exceeded"),
        ("inbox_timeouts", "storage unavailable"),
        ("cassandra", "storage unavailable"),
        ("device_list", "device list failed"),
    ],
)
async def test_each_cause_has_its_own_message(
    store: FakeStore,
    users: FakeUsers,
    devices: FakeDevices,
    inboxes: FakeInboxes,
    cause: str,
    message: str,
) -> None:
    store.rows[CONV] = {CALLER, OTHER}
    timeout_ms = 10_000
    if cause == "deadline":
        inboxes.gate = asyncio.Event()
        timeout_ms = 600
    elif cause == "inbox_timeouts":
        inboxes.fail_for[OTHER_PHONE] = InboxTimedOut("10 timeouts")
    elif cause == "cassandra":
        store.fail_on = "add_message"
    elif cause == "device_list":
        devices.lists[OTHER] = DeviceList(DeviceSource.FAILED, failure="ConnectTimeout")
    chat = make_chat(store, users, devices, inboxes, now=lambda: NOW)
    reply = await ask(chat, send_frame(), timeout_ms=timeout_ms)
    assert reply == {"type": "error", "ref": "r1", "error": "unavailable", "message": message}


# ---- other frames, health ----


async def test_other_types_get_no_answer(chat: ChatModule) -> None:
    envelope = {"user_id": str(CALLER), "device_id": "d", "frame": {"type": "typing", "ref": 1}}
    assert await chat.handle(envelope) == []


# ---- error details: dev causes, trace_id (docs/CHAT.md §1) ----

TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"


@pytest.fixture
def dev_chat(
    store: FakeStore, users: FakeUsers, devices: FakeDevices, inboxes: FakeInboxes
) -> ChatModule:
    return make_chat(store, users, devices, inboxes, debug=True, now=lambda: NOW)


async def test_dev_names_the_auth_failure(dev_chat: ChatModule, users: FakeUsers) -> None:
    users.failure = "auth-service answered 401"
    reply = await ask(dev_chat, create())
    assert reply["message"] == "user check failed: auth-service answered 401"


async def test_dev_names_the_storage_error_type(dev_chat: ChatModule, store: FakeStore) -> None:
    store.fail_on = "create"
    reply = await ask(dev_chat, create())
    assert reply["message"] == "storage unavailable: TimeoutError"


async def test_dev_says_why_cassandra_was_skipped(dev_chat: ChatModule, store: FakeStore) -> None:
    async def skipped(conv_id: uuid.UUID) -> set[uuid.UUID]:
        raise CassandraUnavailable("open")

    store.members = skipped  # type: ignore[method-assign]
    reply = await ask(dev_chat, create())
    assert reply["message"] == "storage unavailable: cassandra: open"


async def test_dev_cassandra_not_available(dev_chat: ChatModule, store: FakeStore) -> None:
    store.available = False
    reply = await ask(dev_chat, create())
    assert reply["message"] == "storage unavailable: cassandra is not available"


async def test_dev_leaves_other_errors_alone(dev_chat: ChatModule, users: FakeUsers) -> None:
    del users.statuses[OTHER]
    assert await ask(dev_chat, create()) == UNKNOWN_USER


@pytest.mark.parametrize(
    ("frame", "prepare"),
    [
        (create(), "check_failed"),
        (create(), "storage"),
        (create(), "unknown"),
        (create("nope"), None),
        (send_frame(conv_id=None), None),
        (send_frame(), "storage"),
        (send_frame(), "not_member"),
    ],
)
async def test_every_error_carries_the_trace_id(
    chat: ChatModule,
    store: FakeStore,
    users: FakeUsers,
    frame: dict[str, Any],
    prepare: str | None,
) -> None:
    if prepare == "check_failed":
        users.failure = "ConnectTimeout"
    elif prepare == "storage":
        store.fail_on = "members"
    elif prepare == "unknown":
        del users.statuses[OTHER]
    if frame["type"] == "send" and prepare != "not_member":
        store.rows[CONV] = {CALLER, OTHER}
    reply = await ask(chat, frame, traceparent=TRACEPARENT)
    assert reply["type"] == "error"
    assert reply["trace_id"] == TRACE_ID


async def test_a_result_has_no_trace_id(chat: ChatModule) -> None:
    reply = await ask(chat, create(), traceparent=TRACEPARENT)
    assert reply["type"] == "result" and "trace_id" not in reply


@pytest.mark.parametrize(
    "traceparent",
    [None, "garbage", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"],
)
async def test_no_valid_traceparent_no_trace_id(
    chat: ChatModule, users: FakeUsers, traceparent: str | None
) -> None:
    del users.statuses[OTHER]
    reply = await ask(chat, create(), traceparent=traceparent)
    assert reply == UNKNOWN_USER


def test_available_follows_cassandra(store: FakeStore, users: FakeUsers) -> None:
    up = False
    chat = make_chat(store, users, available=lambda: up)
    assert not chat.available()
    up = True
    assert chat.available()
