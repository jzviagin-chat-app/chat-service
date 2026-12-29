"""Which devices a user has, for fan-out (ARCHITECTURE.md §5.4, docs/CHAT.md F2).

auth-service owns the list and publishes it in Redis db 2 as `devices:<user_id>` (a JSON array of
device ids). chat only reads it, with GETEX (the read renews the key's 24 h expiry), and never
writes it. When the key can't be used (missing, not a valid list, Redis failing or the Redis
manager open) chat asks auth-service's internal endpoint, which reads Postgres and writes the key
itself.
"""

import enum
import json
import uuid
from dataclasses import dataclass
from typing import Protocol

from chat_service.chat.users import DevicesStatus, UserDevices, parse_device_ids
from chat_service.core.metrics import CHAT_DEVICE_LISTS
from chat_service.core.redis_manager import RedisManagerError

DEVICES_KEY = "devices:{user_id}"
DEVICES_KEY_TTL_SECONDS = 86400  # renewed on every read, like auth's write (ARCHITECTURE.md §5.4)


class Redis(Protocol):
    """core/redis_manager.py's RedisManager (the tests pass a fake)."""

    @property
    def is_open(self) -> bool: ...

    async def getex(self, key: str, *, ex: int) -> str | None: ...


class AuthDevices(Protocol):
    """chat/users.py's AuthUsers (the tests pass a fake)."""

    async def devices(self, user_id: uuid.UUID) -> UserDevices: ...


class DeviceSource(enum.Enum):
    REDIS = "redis"
    AUTH = "auth"
    AUTH_UNKNOWN_USER = "auth_unknown_user"  # auth doesn't know the user: no devices
    FAILED = "failed"  # neither Redis nor auth-service gave a list


@dataclass(frozen=True)
class DeviceList:
    source: DeviceSource
    device_ids: tuple[uuid.UUID, ...] = ()
    failure: str = ""  # FAILED only: why (from auth-service, e.g. "auth-service answered 429")

    @property
    def failed(self) -> bool:
        return self.source is DeviceSource.FAILED


class DeviceLists:
    def __init__(self, redis: Redis, auth: AuthDevices) -> None:
        self._redis = redis
        self._auth = auth

    async def of_user(self, user_id: uuid.UUID) -> DeviceList:
        """The user's devices. Never raises: a failure is a DeviceList with source FAILED."""
        result = await self._lookup(user_id)
        CHAT_DEVICE_LISTS.labels(result.source.value).inc()
        return result

    async def _lookup(self, user_id: uuid.UUID) -> DeviceList:
        cached = await self._from_redis(user_id)
        if cached is not None:
            return DeviceList(DeviceSource.REDIS, cached)
        answer = await self._auth.devices(user_id)
        if answer.status is DevicesStatus.FOUND:
            return DeviceList(DeviceSource.AUTH, answer.device_ids)
        if answer.status is DevicesStatus.UNKNOWN_USER:
            return DeviceList(DeviceSource.AUTH_UNKNOWN_USER)
        return DeviceList(DeviceSource.FAILED, failure=answer.failure)

    async def _from_redis(self, user_id: uuid.UUID) -> tuple[uuid.UUID, ...] | None:
        """The list from `devices:<user_id>`, or None = ask auth-service (no key, a value that
        isn't a JSON array of canonical UUID strings, the Redis call failed, or the manager is
        open: then Redis isn't touched at all)."""
        if self._redis.is_open:
            return None
        try:
            value = await self._redis.getex(
                DEVICES_KEY.format(user_id=user_id), ex=DEVICES_KEY_TTL_SECONDS
            )
        except RedisManagerError:  # failed or skipped; the manager counts it
            return None
        if value is None:
            return None
        try:
            parsed = json.loads(value)
        except ValueError:
            return None
        return parse_device_ids(parsed)
