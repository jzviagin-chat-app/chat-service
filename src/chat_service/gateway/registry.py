"""The gateway's Redis side (db 2, shared with auth-service; ARCHITECTURE.md §5.1, §5.3).

  conn:<device_id>            this gateway's id while it holds the device's socket (EX 90,
                              refreshed by the heartbeat). auth-service reads it to find the holder.
  revoked:device:<device_id>  written by auth-service when a device is signed out (17 min); read
                              here, and every one seen is kept in the pod's RevokedList.
  gateway:<gateway_id>        this gateway's pub/sub channel (subscribed through the RedisManager).

The names match auth-service's services/gateway_channel.py exactly.

Every call goes through the RedisManager (core/redis_manager.py): while it is open, calls are
skipped at once (RedisUnavailable); a failed call raises RedisCallFailed. A revoked check asks the
local RevokedList first (no Redis call on a hit), then Redis. The checks made for a device
(connect, renewal, frames) retry once; when both attempts fail, or Redis is unavailable, they answer
"not revoked" (the owner accepted that risk, ARCHITECTURE.md §5.1) unless the local list knows it.
"""

import contextlib
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import Enum, IntEnum

from redis.asyncio.client import Pipeline

from chat_service.core.redis_manager import (
    RedisCallFailed,
    RedisManager,
    RedisManagerError,
    RedisUnavailable,
)
from chat_service.gateway.revoked_list import RevokedList

log = logging.getLogger(__name__)

CONN_KEY_PREFIX = "conn:"
REVOKED_KEY_PREFIX = "revoked:device:"
CHANNEL_PREFIX = "gateway:"
SCAN_BATCH = 1000  # SCAN ... COUNT 1000


def conn_key(device_id: str) -> str:
    return f"{CONN_KEY_PREFIX}{device_id}"


def revoked_key(device_id: str) -> str:
    return f"{REVOKED_KEY_PREFIX}{device_id}"


def channel(gateway_id: str) -> str:
    return f"{CHANNEL_PREFIX}{gateway_id}"


# Lua scripts run atomically inside Redis: nothing else can change the key between the GET and the
# write (two separate commands from Python could interleave with another gateway's).
_HEARTBEAT_LUA = """
local holder = redis.call('GET', KEYS[1])
if not holder then
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
  return 0
end
if holder == ARGV[1] then
  redis.call('EXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 2
"""

_COMPARE_AND_DELETE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class Heartbeat(IntEnum):
    """What the heartbeat script found for one device's conn: key."""

    WRITTEN = 0  # it was missing (expired, or Redis lost it): written again
    REFRESHED = 1  # ours: expiry extended
    TAKEN = 2  # another gateway's: the device connected there, this socket is stale


class Revoked(Enum):
    """The answer of a revoked check."""

    NO = "no"  # not revoked, or unknown (Redis unavailable: accepted)
    LOCAL = "local"  # in the pod's RevokedList: no Redis call made
    REDIS = "redis"  # revoked:device:<id> found in Redis (now in the RevokedList too)


@dataclass(frozen=True)
class HeartbeatResult:
    statuses: dict[str, Heartbeat]  # what the script did, per device whose key it could handle
    all_written: bool  # False if the script failed for any key


class Registry:
    def __init__(
        self,
        redis: RedisManager,
        gateway_id: str,
        conn_ttl_seconds: int,
        revoked: RevokedList,
    ) -> None:
        self._redis = redis
        self.gateway_id = gateway_id
        self._ttl = conn_ttl_seconds
        self.revoked = revoked
        self._heartbeat = redis.register_script(_HEARTBEAT_LUA)
        self._compare_and_delete = redis.register_script(_COMPARE_AND_DELETE_LUA)

    async def register(self, device_id: str) -> None:
        """conn:<device_id> = our id (overwrites another gateway's: the newest socket wins).
        A failure is fine: the heartbeat writes it again."""
        with contextlib.suppress(RedisManagerError):
            await self._redis.set(conn_key(device_id), self.gateway_id, ex=self._ttl)

    async def release(self, device_id: str) -> None:
        """Delete conn:<device_id> only if it still names us (compare-and-delete). If that fails,
        the key expires on its own within 90 s."""
        with contextlib.suppress(RedisManagerError):
            await self._redis.run_script(
                self._compare_and_delete, [conn_key(device_id)], [self.gateway_id]
            )

    async def check_revoked(self, device_id: str) -> Revoked:
        """Did auth-service sign the device out? The local list first, then one GET, retried
        once; both attempts failing, or Redis unavailable: NO (accept, §5.1)."""
        if self.revoked.has(device_id):
            return Revoked.LOCAL
        for _ in range(2):
            try:
                value = await self._redis.get(revoked_key(device_id))
            except RedisUnavailable:
                return Revoked.NO
            except RedisCallFailed:
                continue
            if value is None:
                return Revoked.NO
            self.revoked.add(device_id)
            return Revoked.REDIS
        return Revoked.NO

    async def revoked_among(self, device_ids: list[str]) -> dict[str, Revoked]:
        """Which of these devices are signed out: the local list, then ONE MGET for the others.
        A background sweep: no retry; Redis failing or unavailable: only the local hits."""
        hits = {d: Revoked.LOCAL for d in device_ids if self.revoked.has(d)}
        others = [d for d in device_ids if d not in hits]
        if not others:
            return hits
        try:
            values = await self._redis.mget([revoked_key(d) for d in others])
        except RedisManagerError:
            return hits
        for device_id, value in zip(others, values, strict=True):
            if value is not None:
                self.revoked.add(device_id)
                hits[device_id] = Revoked.REDIS
        return hits

    async def scan_revoked(self, found: Callable[[str], None]) -> None:
        """Hand every revoked:device:* key in Redis to `found` as a device id (SCAN, 1000 per
        batch); the hub adds it to the local list and signs the device out if it is here.
        Raises RedisManagerError when skipped or failed; what was handed over until then is kept."""

        def add_batch(keys: list[str]) -> None:
            for key in keys:
                found(key.removeprefix(REVOKED_KEY_PREFIX))

        await self._redis.scan(f"{REVOKED_KEY_PREFIX}*", SCAN_BATCH, add_batch)

    async def heartbeat(self, device_ids: Iterable[str]) -> HeartbeatResult | None:
        """The heartbeat script for every device, in one batch (one round trip). None = the call
        failed or was skipped (background loops don't retry)."""
        ids = list(device_ids)
        if not ids:
            # Nothing to send. (An empty pipeline never reaches Redis, so it must not count as a
            # successful call for the RedisManager either.)
            return HeartbeatResult({}, all_written=True)

        async def queue(pipe: Pipeline) -> None:
            for device_id in ids:
                await self._heartbeat(
                    keys=[conn_key(device_id)], args=[self.gateway_id, self._ttl], client=pipe
                )

        try:
            # A script that fails for one key (e.g. a key of the wrong type) comes back as an
            # exception object in its place instead of failing all.
            results = await self._redis.batch(queue)
        except RedisManagerError:
            return None
        statuses: dict[str, Heartbeat] = {}
        for device_id, result in zip(ids, results, strict=True):
            if isinstance(result, Exception):
                log.warning("conn: write failed", extra={"device_id": device_id})
            else:
                statuses[device_id] = Heartbeat(int(result))
        return HeartbeatResult(statuses, len(statuses) == len(ids))
