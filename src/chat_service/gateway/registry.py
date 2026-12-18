"""The gateway's Redis side (db 2, shared with auth-service; ARCHITECTURE.md §5.1, §5.3).

  conn:<device_id>            this gateway's id while it holds the device's socket (EX 90,
                              refreshed by the heartbeat). auth-service reads it to find the holder.
  revoked:device:<device_id>  written by auth-service when a device is signed out; read here.
  revoked:synced              rewritten by auth-service every minute; missing = the list may be
                              incomplete (Redis lost its data).
  gateway:<gateway_id>        this gateway's pub/sub channel (subscribed through the RedisManager).

The names match auth-service's services/gateway_channel.py exactly.

Every call goes through the RedisManager (core/redis_manager.py): while it is open, calls are
skipped at once (RedisUnavailable); a failed call raises RedisCallFailed. The revoked checks made
for a device (connect, renewal, frames) retry once; when both attempts fail they answer "not
revoked" (the owner accepted that risk, ARCHITECTURE.md §5.1). Every revoked read also reads
revoked:synced in the same MGET; every marker read is reported to the hub (`on_marker`), which
decides what it means.
"""

import contextlib
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import IntEnum

from redis.asyncio.client import Pipeline

from chat_service.core.redis_manager import (
    RedisCallFailed,
    RedisManager,
    RedisManagerError,
    RedisUnavailable,
)

log = logging.getLogger(__name__)

CONN_KEY_PREFIX = "conn:"
REVOKED_KEY_PREFIX = "revoked:device:"
SYNCED_MARKER_KEY = "revoked:synced"
CHANNEL_PREFIX = "gateway:"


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


@dataclass(frozen=True)
class HeartbeatResult:
    statuses: dict[str, Heartbeat]  # what the script did, per device whose key it could handle
    all_written: bool  # False if the script failed for any key
    marker: bool  # revoked:synced exists


class Registry:
    def __init__(
        self,
        redis: RedisManager,
        gateway_id: str,
        conn_ttl_seconds: int,
        on_marker: Callable[[bool], None],
    ) -> None:
        self._redis = redis
        self.gateway_id = gateway_id
        self._ttl = conn_ttl_seconds
        self._on_marker = on_marker  # called with True (present) / False (missing) on every read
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

    async def is_revoked(self, device_id: str) -> bool:
        """True when auth-service signed the device out. One MGET with the marker; retried once;
        both attempts failing, or Redis unavailable: False (accept, §5.1)."""
        keys = [revoked_key(device_id), SYNCED_MARKER_KEY]
        for _ in range(2):
            try:
                revoked, marker = await self._redis.mget(keys)
            except RedisUnavailable:
                return False
            except RedisCallFailed:
                continue
            self._on_marker(marker is not None)
            return revoked is not None
        return False

    async def revoked_among(self, device_ids: list[str]) -> set[str]:
        """Which of these devices are signed out: ONE MGET for all of them plus the marker. A
        background sweep: no retry."""
        keys = [revoked_key(d) for d in device_ids] + [SYNCED_MARKER_KEY]
        try:
            values = await self._redis.mget(keys)
        except RedisManagerError:
            return set()
        self._on_marker(values[-1] is not None)
        return {d for d, value in zip(device_ids, values, strict=False) if value is not None}

    async def heartbeat(self, device_ids: Iterable[str]) -> HeartbeatResult | None:
        """The marker check and the heartbeat script for every device, in one batch (one round
        trip). None = the call failed or was skipped (background loops don't retry). The marker
        read is reported to `on_marker` too."""
        ids = list(device_ids)

        async def queue(pipe: Pipeline) -> None:
            pipe.exists(SYNCED_MARKER_KEY)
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
        if isinstance(results[0], Exception):
            return None
        marker = bool(results[0])
        self._on_marker(marker)
        statuses: dict[str, Heartbeat] = {}
        for device_id, result in zip(ids, results[1:], strict=True):
            if isinstance(result, Exception):
                log.warning("conn: write failed", extra={"device_id": device_id})
            else:
                statuses[device_id] = Heartbeat(int(result))
        return HeartbeatResult(statuses, len(statuses) == len(ids), marker)
