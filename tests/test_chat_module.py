"""The chat module (chat/module.py, docs/CHAT.md): requests, create_conversation's validation and
flow (R2, R3), with a fake store and a fake auth-service."""

import uuid
from collections.abc import Collection
from datetime import UTC, datetime
from typing import Any

import pytest

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.module import ChatModule
from chat_service.chat.users import UserCheck, UserStatus
from chat_service.core.cassandra_manager import CassandraCallFailed, CassandraUnavailable

CALLER = uuid.UUID("0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f")
OTHER = uuid.UUID("0193f0a2-1111-7222-9333-444455556666")
CONV = direct_conversation_id(CALLER, OTHER)
NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)


class FakeStore:
    def __init__(self) -> None:
        self.available = True
        self.rows: dict[uuid.UUID, set[uuid.UUID]] = {}
        self.calls: list[str] = []
        self.created: list[tuple[uuid.UUID, set[uuid.UUID], datetime]] = []
        self.fail_on: str | None = None  # "members" or "create"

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


class FakeUsers:
    def __init__(self) -> None:
        self.statuses = {OTHER: UserStatus.ACTIVE, CALLER: UserStatus.ACTIVE}
        self.failure: str | None = None  # set: the check fails with this reason
        self.asked: list[uuid.UUID] = []

    async def status(self, user_id: uuid.UUID) -> UserCheck:
        self.asked.append(user_id)
        if self.failure is not None:
            return UserCheck(UserStatus.CHECK_FAILED, self.failure)
        return UserCheck(self.statuses.get(user_id, UserStatus.UNKNOWN))


@pytest.fixture
def store() -> FakeStore:
    return FakeStore()


@pytest.fixture
def users() -> FakeUsers:
    return FakeUsers()


@pytest.fixture
def chat(store: FakeStore, users: FakeUsers) -> ChatModule:
    return ChatModule(store, users, available=lambda: True, now=lambda: NOW)


async def ask(
    chat: ChatModule,
    frame: dict[str, Any],
    caller: uuid.UUID = CALLER,
    traceparent: str | None = None,
) -> Any:
    envelope: dict[str, Any] = {
        "user_id": str(caller),
        "device_id": str(uuid.uuid7()),
        "frame": frame,
    }
    if traceparent is not None:
        envelope["traceparent"] = traceparent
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


# ---- other frames, health ----


async def test_send_is_unavailable_until_step_5(chat: ChatModule) -> None:
    assert await ask(chat, {"type": "send", "ref": 3}) == {
        "type": "error",
        "ref": 3,
        "error": "unavailable",
        "message": "messages are not available yet",
    }


async def test_other_types_get_no_answer(chat: ChatModule) -> None:
    envelope = {"user_id": str(CALLER), "device_id": "d", "frame": {"type": "typing", "ref": 1}}
    assert await chat.handle(envelope) == []


# ---- error details: dev causes, trace_id (docs/CHAT.md §1) ----

TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"


@pytest.fixture
def dev_chat(store: FakeStore, users: FakeUsers) -> ChatModule:
    return ChatModule(store, users, available=lambda: True, debug=True, now=lambda: NOW)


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
        ({"type": "send", "ref": "r1"}, None),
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
    chat = ChatModule(store, users, available=lambda: up)
    assert not chat.available()
    up = True
    assert chat.available()
