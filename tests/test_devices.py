"""Device lists for fan-out (chat/devices.py, docs/CHAT.md F2): `devices:<user_id>` from Redis,
else auth-service's internal endpoint. With a fake Redis manager and a fake auth-service; the last
test uses the real RedisManager and test Redis."""

import json
import uuid

import pytest
from prometheus_client import REGISTRY
from redis.asyncio import Redis

from chat_service.chat.devices import DeviceList, DeviceLists, DeviceSource
from chat_service.chat.users import AuthUsers, DevicesStatus, UserDevices
from chat_service.core.redis_manager import RedisCallFailed, RedisManager, RedisUnavailable
from tests.conftest import _TEST_REDIS, needs_redis

USER = uuid.UUID("0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f")
PHONE = uuid.UUID("0193f0a2-2222-7333-8444-000000000001")
TABLET = uuid.UUID("0193f0a2-2222-7333-8444-000000000002")
KEY = f"devices:{USER}"


# The fakes are subclasses of the real classes (DeviceLists takes those types); they don't call
# the real __init__: the methods DeviceLists uses are replaced.


class FakeRedis(RedisManager):
    def __init__(self) -> None:  # no super().__init__(): no Redis client underneath
        self.open = False
        self.values: dict[str, str] = {}
        self.error: Exception | None = None
        self.calls: list[tuple[str, int]] = []

    async def getex(self, key: str, *, ex: int) -> str | None:
        self.calls.append((key, ex))
        if self.error is not None:
            raise self.error
        return self.values.get(key)

    @property
    def is_open(self) -> bool:
        return self.open


class FakeAuth(AuthUsers):
    def __init__(self) -> None:  # no super().__init__(): no auth-service underneath
        self.answer = UserDevices(DevicesStatus.FOUND, (TABLET,))
        self.asked: list[uuid.UUID] = []

    async def devices(self, user_id: uuid.UUID) -> UserDevices:
        self.asked.append(user_id)
        return self.answer


@pytest.fixture
def redis() -> FakeRedis:  # shadows conftest's real-Redis fixture in this file
    return FakeRedis()


@pytest.fixture
def auth() -> FakeAuth:
    return FakeAuth()


@pytest.fixture
def lists(redis: FakeRedis, auth: FakeAuth) -> DeviceLists:
    return DeviceLists(redis, auth)


async def test_from_redis_with_getex(lists: DeviceLists, redis: FakeRedis, auth: FakeAuth) -> None:
    redis.values[KEY] = json.dumps([str(PHONE), str(TABLET)])
    assert await lists.of_user(USER) == DeviceList(DeviceSource.REDIS, (PHONE, TABLET))
    assert redis.calls == [(KEY, 86400)]  # the read renews the 24 h expiry
    assert auth.asked == []


async def test_an_empty_list_in_redis_is_no_devices(
    lists: DeviceLists, redis: FakeRedis, auth: FakeAuth
) -> None:
    redis.values[KEY] = "[]"
    assert await lists.of_user(USER) == DeviceList(DeviceSource.REDIS, ())
    assert auth.asked == []


async def test_a_miss_asks_auth(lists: DeviceLists, auth: FakeAuth) -> None:
    assert await lists.of_user(USER) == DeviceList(DeviceSource.AUTH, (TABLET,))
    assert auth.asked == [USER]


async def test_redis_open_asks_auth_without_touching_redis(
    lists: DeviceLists, redis: FakeRedis, auth: FakeAuth
) -> None:
    redis.open = True
    redis.values[KEY] = json.dumps([str(PHONE)])
    assert await lists.of_user(USER) == DeviceList(DeviceSource.AUTH, (TABLET,))
    assert redis.calls == []


@pytest.mark.parametrize("error", [RedisCallFailed("getex"), RedisUnavailable("getex")])
async def test_a_failed_redis_call_asks_auth(
    lists: DeviceLists, redis: FakeRedis, auth: FakeAuth, error: Exception
) -> None:
    redis.error = error
    assert await lists.of_user(USER) == DeviceList(DeviceSource.AUTH, (TABLET,))


@pytest.mark.parametrize(
    "value",
    [
        "not json",
        "{}",
        '{"device_ids": []}',
        "5",
        "null",
        json.dumps([1, 2]),
        json.dumps(["nope"]),
        json.dumps([str(PHONE).upper()]),  # not canonical
        json.dumps([str(PHONE).replace("-", "")]),
        json.dumps([str(PHONE), None]),
    ],
)
async def test_a_malformed_value_asks_auth(
    lists: DeviceLists, redis: FakeRedis, auth: FakeAuth, value: str
) -> None:
    redis.values[KEY] = value
    assert await lists.of_user(USER) == DeviceList(DeviceSource.AUTH, (TABLET,))
    assert auth.asked == [USER]


async def test_an_unknown_user_has_no_devices(lists: DeviceLists, auth: FakeAuth) -> None:
    auth.answer = UserDevices(DevicesStatus.UNKNOWN_USER)
    found = await lists.of_user(USER)
    assert found == DeviceList(DeviceSource.AUTH_UNKNOWN_USER)
    assert not found.failed and found.device_ids == ()


async def test_auth_failing_is_a_failed_list(lists: DeviceLists, auth: FakeAuth) -> None:
    auth.answer = UserDevices(DevicesStatus.FAILED, failure="auth-service answered 429")
    found = await lists.of_user(USER)
    assert found.failed
    assert found.failure == "auth-service answered 429"


async def test_the_sources_are_counted(
    lists: DeviceLists, redis: FakeRedis, auth: FakeAuth
) -> None:
    def count(source: str) -> float:
        return REGISTRY.get_sample_value("chat_device_lists_total", {"source": source}) or 0.0

    before = {s.value: count(s.value) for s in DeviceSource}
    redis.values[KEY] = "[]"
    await lists.of_user(USER)  # redis
    del redis.values[KEY]
    await lists.of_user(USER)  # auth
    auth.answer = UserDevices(DevicesStatus.UNKNOWN_USER)
    await lists.of_user(USER)
    auth.answer = UserDevices(DevicesStatus.FAILED, failure="x")
    await lists.of_user(USER)
    assert {s: count(s) - before[s] for s in before} == {
        "redis": 1,
        "auth": 1,
        "auth_unknown_user": 1,
        "failed": 1,
    }


@needs_redis
async def test_with_the_real_redis_manager(auth: FakeAuth) -> None:
    client = Redis.from_url(_TEST_REDIS, decode_responses=True)
    await client.flushdb()
    manager = RedisManager(
        _TEST_REDIS,
        name="chat",
        call_timeout_seconds=0.5,
        failure_threshold=3,
        startup_timeout_seconds=5,
        probe_interval_seconds=3600,
        outage_probe_interval_seconds=3600,
        recovery_fast_probe_seconds=1,
    )
    try:
        await client.set(KEY, json.dumps([str(PHONE)]), ex=100)
        found = await DeviceLists(manager, auth).of_user(USER)
        assert found == DeviceList(DeviceSource.REDIS, (PHONE,))
        assert await client.ttl(KEY) > 86000  # GETEX renewed the expiry
        assert await client.get(KEY) == json.dumps([str(PHONE)])  # chat never writes it
    finally:
        await manager.client.aclose()
        await client.aclose()
