"""create_conversation and send against a real Cassandra (docs/CHAT.md R3.4-R3.7, S3.3): the rows
they write, and that a repeated create keeps the stored first_bucket. The last tests go through the
whole service: a socket, the gateway, the chat module, Cassandra and a fake auth-service."""

import base64
import json
import uuid
from datetime import UTC, datetime

import pytest
from httpx2 import AsyncClient
from redis.asyncio import Redis

from chat_service.chat.conversation_id import direct_conversation_id
from chat_service.chat.conversations import ConversationStore, month_bucket, uuid7_month_bucket
from chat_service.chat.devices import DeviceList, DeviceSource
from chat_service.chat.inbox import Inboxes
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


class KnownDevices:
    """Device lists: `lists` per user (others: none)."""

    def __init__(self) -> None:
        self.lists: dict[uuid.UUID, tuple[uuid.UUID, ...]] = {}

    async def of_user(self, user_id: uuid.UUID) -> DeviceList:
        return DeviceList(DeviceSource.REDIS, self.lists.get(user_id, ()))


def make_chat(
    cassandra: CassandraManager, now: datetime = NOW, devices: KnownDevices | None = None
) -> ChatModule:
    return ChatModule(
        ConversationStore(cassandra),
        ActiveUsers(),
        devices=devices or KnownDevices(),
        inboxes=Inboxes(cassandra),
        available=lambda: True,
        now=lambda: now,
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


# ---- send ----


async def test_a_message_is_stored_in_the_history(cassandra: CassandraManager) -> None:
    a, b = uuid.uuid7(), uuid.uuid7()
    device = uuid.uuid7()
    devices = KnownDevices()
    a_tablet, b_phone = uuid.uuid7(), uuid.uuid7()
    devices.lists = {a: (a_tablet,), b: (b_phone,)}  # the sending device isn't listed yet
    # created_at is checked against `now`
    chat = make_chat(cassandra, now=datetime.now(UTC), devices=devices)
    conv_id = uuid.UUID(await create(chat, a, b))
    msg_id = uuid.uuid7()
    created_at_ms = int(datetime.now(UTC).timestamp() * 1000) - 1234
    payload = bytes(range(256)) * 4
    [reply] = await chat.handle(
        {
            "user_id": str(a),
            "device_id": str(device),
            "frame": {
                "type": "send",
                "ref": "s1",
                "conv_id": str(conv_id),
                "msg_id": str(msg_id),
                "created_at": created_at_ms,
                "payload_ver": 3,
                "payload": base64.b64encode(payload).decode(),
            },
        }
    )
    assert reply["type"] == "result", reply
    order_id = uuid.UUID(reply["order_id"])
    assert order_id.version == 7 and reply["msg_id"] == str(msg_id)
    bucket = uuid7_month_bucket(order_id)
    found = await cassandra.execute(
        "SELECT * FROM message_history WHERE conv_id = ? AND month_bucket = ?", [conv_id, bucket]
    )
    created_at = datetime.fromtimestamp(created_at_ms / 1000, UTC).replace(tzinfo=None)
    assert found == [
        {
            "conv_id": conv_id,
            "month_bucket": bucket,
            "order_id": order_id,
            "msg_id": msg_id,
            "sender_user_id": a,
            "sender_device_id": device,
            "payload_ver": 3,
            "payload": payload,
            "created_at": created_at,
        }
    ]
    # Fan-out: an inbox row for every device, the sending one included, with the same message.
    for inbox_device in (device, a_tablet, b_phone):
        [row] = await cassandra.execute(
            "SELECT inbox_seq, msg_id, conv_id, order_id, sender_user_id, sender_device_id, "
            "payload_ver, payload, created_at FROM inbox_by_device WHERE device_id = ?",
            [inbox_device],
        )
        assert row == {
            "inbox_seq": 1,
            "msg_id": msg_id,
            "conv_id": conv_id,
            "order_id": order_id,
            "sender_user_id": a,
            "sender_device_id": device,
            "payload_ver": 3,
            "payload": payload,
            "created_at": created_at,
        }


async def test_a_stranger_cannot_send(cassandra: CassandraManager) -> None:
    a, b = uuid.uuid7(), uuid.uuid7()
    chat = make_chat(cassandra, now=datetime.now(UTC))
    conv_id = uuid.UUID(await create(chat, a, b))
    [reply] = await chat.handle(
        {
            "user_id": str(uuid.uuid7()),
            "device_id": str(uuid.uuid7()),
            "frame": {
                "type": "send",
                "conv_id": str(conv_id),
                "msg_id": str(uuid.uuid7()),
                "created_at": int(datetime.now(UTC).timestamp() * 1000),
                "payload_ver": 1,
                "payload": "",
            },
        }
    )
    assert reply["error"] == "not_member"
    assert (
        await cassandra.execute(
            "SELECT order_id FROM message_history WHERE conv_id = ? AND month_bucket = ?",
            [conv_id, month_bucket(datetime.now(UTC))],
        )
        == []
    )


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
async def test_create_conversation_and_send_over_the_socket(
    start_server: StartServer,
    connect_device: Connect,
    fake_auth: FakeAuth,
    redis: Redis,
    cassandra: CassandraManager,  # the test's own connection, to read the rows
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

    send_frame = {
        "type": "send",
        "ref": "s1",
        "conv_id": expected,
        "msg_id": str(uuid.uuid7()),
        "created_at": int(datetime.now(UTC).timestamp() * 1000),
        "payload_ver": 1,
        "payload": base64.b64encode(b"hi").decode(),
    }
    other_device = str(uuid.uuid7())
    fake_auth.devices[other] = [other_device]  # the other user's list comes from auth (no key)
    await redis.set(f"devices:{device.user_id}", json.dumps([device.device_id]), ex=100)
    await send(device.ws, send_frame)
    reply = await recv(device.ws, wait=10)
    assert reply["type"] == "result" and reply["msg_id"] == send_frame["msg_id"], reply
    assert fake_auth.device_list_calls == 1  # the sender's list came from Redis
    assert await redis.ttl(f"devices:{device.user_id}") > 86000  # GETEX renewed it
    for inbox_device in (device.device_id, other_device):
        rows = await cassandra.execute(
            "SELECT inbox_seq, msg_id, order_id FROM inbox_by_device WHERE device_id = ?",
            [uuid.UUID(inbox_device)],
        )
        assert rows == [
            {
                "inbox_seq": 1,
                "msg_id": uuid.UUID(send_frame["msg_id"]),
                "order_id": uuid.UUID(reply["order_id"]),
            }
        ]
