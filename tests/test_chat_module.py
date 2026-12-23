"""The chat module (chat/module.py, docs/CHAT.md): requests, create_conversation's validation and
flow (R2, R3), with a fake store and a fake auth-service."""

import uuid
from collections.abc import Collection
from datetime import UTC, datetime
from typing import Any

import pytest

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.module import ChatModule
from chat_service.chat.users import UserStatus, UsersUnavailable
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
            raise CassandraCallFailed("execute")
        return set(self.rows.get(conv_id, set()))

    async def create_direct(
        self, conv_id: uuid.UUID, users: Collection[uuid.UUID], now: datetime
    ) -> None:
        self.calls.append("create")
        if self.fail_on == "create":
            raise CassandraCallFailed("batch")
        self.created.append((conv_id, set(users), now))
        self.rows.setdefault(conv_id, set()).update(users)


class FakeUsers:
    def __init__(self) -> None:
        self.statuses = {OTHER: UserStatus.ACTIVE, CALLER: UserStatus.ACTIVE}
        self.down = False
        self.asked: list[uuid.UUID] = []

    async def status(self, user_id: uuid.UUID) -> UserStatus:
        self.asked.append(user_id)
        if self.down:
            raise UsersUnavailable
        return self.statuses.get(user_id, UserStatus.UNKNOWN)


@pytest.fixture
def store() -> FakeStore:
    return FakeStore()


@pytest.fixture
def users() -> FakeUsers:
    return FakeUsers()


@pytest.fixture
def chat(store: FakeStore, users: FakeUsers) -> ChatModule:
    return ChatModule(store, users, available=lambda: True, now=lambda: NOW)


async def ask(chat: ChatModule, frame: dict[str, Any], caller: uuid.UUID = CALLER) -> Any:
    replies = await chat.handle(
        {"user_id": str(caller), "device_id": str(uuid.uuid7()), "frame": frame}
    )
    assert len(replies) == 1, replies
    return replies[0]


def create(user_id: Any = str(OTHER), **extra: Any) -> dict[str, Any]:
    frame: dict[str, Any] = {"type": "create_conversation", "ref": "r1", **extra}
    if user_id is not None:
        frame["user_id"] = user_id
    return frame


UNAVAILABLE = {"type": "error", "ref": "r1", "error": "unavailable", "message": "try again later"}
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
    users.down = True
    assert await ask(chat, create()) == UNAVAILABLE
    assert store.created == []


# ---- Cassandra (R3.1, R3.8) ----


async def test_cassandra_unavailable_answers_at_once(
    chat: ChatModule, store: FakeStore, users: FakeUsers
) -> None:
    store.available = False
    assert await ask(chat, create()) == UNAVAILABLE
    assert store.calls == [] and users.asked == []  # no query, no auth call


@pytest.mark.parametrize("where", ["members", "create"])
async def test_a_cassandra_failure_is_unavailable(
    chat: ChatModule, store: FakeStore, where: str
) -> None:
    store.fail_on = where
    assert await ask(chat, create()) == UNAVAILABLE


async def test_cassandra_skipping_a_call_is_unavailable(chat: ChatModule, store: FakeStore) -> None:
    async def skipped(conv_id: uuid.UUID) -> set[uuid.UUID]:
        raise CassandraUnavailable("open")

    store.members = skipped  # type: ignore[method-assign]
    assert await ask(chat, create()) == UNAVAILABLE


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


def test_available_follows_cassandra(store: FakeStore, users: FakeUsers) -> None:
    up = False
    chat = ChatModule(store, users, available=lambda: up)
    assert not chat.available()
    up = True
    assert chat.available()
