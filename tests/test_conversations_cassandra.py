"""create_conversation against a real Cassandra (docs/CHAT.md R3.4-R3.7): the rows it writes, and
that a repeat keeps the stored first_bucket. The last tests go through the whole service: a socket,
the gateway, the chat module, Cassandra and a fake auth-service."""

import uuid
from datetime import UTC, datetime

import pytest
from httpx2 import AsyncClient

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.conversations import ConversationStore, month_bucket
from chat_service.chat.module import ChatModule
from chat_service.chat.users import UserCheck, UserStatus
from chat_service.core.cassandra_manager import CassandraManager
from tests.conftest import (
    TEST_CASSANDRA_HOSTS,
    TEST_CASSANDRA_PORT,
    Connect,
    FakeAuth,
    StartServer,
    eventually,
    needs_cassandra,
    needs_redis,
    recv,
    send,
)

pytestmark = needs_cassandra

NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)


class ActiveUsers:
    async def status(self, user_id: uuid.UUID) -> UserCheck:
        return UserCheck(UserStatus.ACTIVE)


def make_chat(cassandra: CassandraManager, now: datetime = NOW) -> ChatModule:
    return ChatModule(
        ConversationStore(cassandra), ActiveUsers(), available=lambda: True, now=lambda: now
    )


async def create(chat: ChatModule, caller: uuid.UUID, other: uuid.UUID) -> str:
    [reply] = await chat.handle(
        {
            "user_id": str(caller),
            "device_id": str(uuid.uuid7()),
            "frame": {"type": "create_conversation", "ref": 1, "user_id": str(other)},
        }
    )
    assert reply["type"] == "result", reply
    conv_id: str = reply["conv_id"]
    return conv_id


async def rows(cassandra: CassandraManager, conv_id: uuid.UUID, *users: uuid.UUID) -> dict:
    members = await cassandra.execute(
        "SELECT user_id, role, joined_at FROM conversation_members WHERE conv_id = ?", [conv_id]
    )
    [conversation] = await cassandra.execute(
        "SELECT first_bucket FROM conversations WHERE conv_id = ?", [conv_id]
    )
    chat_lists = [
        await cassandra.execute(
            "SELECT kind, title, joined_at FROM user_conversations "
            "WHERE user_id = ? AND conv_id = ?",
            [user, conv_id],
        )
        for user in users
    ]
    return {"members": members, "conversation": conversation, "chat_lists": chat_lists}


def test_month_bucket() -> None:
    assert month_bucket(datetime(2026, 1, 31, 23, 59, tzinfo=UTC)) == 202601
    assert month_bucket(NOW) == 202612


async def test_the_rows_written(cassandra: CassandraManager) -> None:
    a, b = uuid.uuid7(), uuid.uuid7()
    conv_id = uuid.UUID(await create(make_chat(cassandra), a, b))
    assert conv_id == direct_conversation_id(a, b)
    found = await rows(cassandra, conv_id, a, b)
    joined = NOW.replace(tzinfo=None)  # the driver returns naive UTC datetimes
    assert sorted(found["members"], key=lambda r: r["user_id"]) == sorted(
        [
            {"user_id": a, "role": "member", "joined_at": joined},
            {"user_id": b, "role": "member", "joined_at": joined},
        ],
        key=lambda r: r["user_id"],
    )
    assert found["conversation"] == {"first_bucket": 202612}
    for chat_list in found["chat_lists"]:
        assert chat_list == [{"kind": "direct", "title": None, "joined_at": joined}]


async def test_a_repeat_keeps_the_stored_first_bucket(cassandra: CassandraManager) -> None:
    a, b = uuid.uuid7(), uuid.uuid7()
    conv_id = uuid.UUID(await create(make_chat(cassandra), a, b))
    # A stored value the create itself would never write (it writes the current month).
    await cassandra.execute(
        "UPDATE conversations SET first_bucket = 202511 WHERE conv_id = ? IF EXISTS", [conv_id]
    )
    # Next month, and with the members' rows lost (a partial failure): the writes run again.
    await cassandra.execute("DELETE FROM conversation_members WHERE conv_id = ?", [conv_id])
    later = datetime(2027, 2, 1, tzinfo=UTC)
    assert await create(make_chat(cassandra, now=later), b, a) == str(conv_id)
    found = await rows(cassandra, conv_id, a, b)
    assert found["conversation"] == {"first_bucket": 202511}  # untouched
    assert {r["user_id"] for r in found["members"]} == {a, b}  # written again


async def test_a_chat_with_yourself(cassandra: CassandraManager) -> None:
    a = uuid.uuid7()
    conv_id = uuid.UUID(await create(make_chat(cassandra), a, a))
    found = await rows(cassandra, conv_id, a)
    assert [r["user_id"] for r in found["members"]] == [a]
    assert len(found["chat_lists"][0]) == 1


# ---- the whole service ----


@pytest.fixture
async def cassandra_server_env(cassandra_keyspace: str) -> dict[str, str]:
    assert TEST_CASSANDRA_HOSTS
    return {
        "CASSANDRA_HOSTS": TEST_CASSANDRA_HOSTS,
        "CASSANDRA_PORT": str(TEST_CASSANDRA_PORT),
        "CASSANDRA_KEYSPACE": cassandra_keyspace,
        "CASSANDRA_CONNECT_RETRY_SECONDS": "0.5",
    }


@needs_redis
async def test_create_conversation_over_the_socket(
    start_server: StartServer,
    connect_device: Connect,
    fake_auth: FakeAuth,
    cassandra_server_env: dict[str, str],
) -> None:
    server = await start_server(**cassandra_server_env)
    async with AsyncClient(base_url=server.http_url) as http:

        async def ready() -> bool:
            return (await http.get("/healthz")).status_code == 200

        await eventually(ready, wait=30)  # 503 until the first Cassandra connection
    device = await connect_device(server)
    other = str(uuid.uuid7())
    fake_auth.users[other] = "active"
    frame = {"type": "create_conversation", "ref": "c1", "user_id": other}
    await send(device.ws, frame)
    expected = str(direct_conversation_id(uuid.UUID(device.user_id), uuid.UUID(other)))
    assert await recv(device.ws, wait=10) == {"type": "result", "ref": "c1", "conv_id": expected}
    assert fake_auth.user_checks == 1
    await send(device.ws, frame)  # again: the same answer, no auth call
    assert await recv(device.ws, wait=10) == {"type": "result", "ref": "c1", "conv_id": expected}
    assert fake_auth.user_checks == 1

    unknown = {"type": "create_conversation", "ref": "c2", "user_id": str(uuid.uuid7())}
    await send(device.ws, unknown)
    assert await recv(device.ws, wait=10) == {
        "type": "error",
        "ref": "c2",
        "error": "unknown_user",
        "message": "no such user",
    }
