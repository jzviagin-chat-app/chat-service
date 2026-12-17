"""The gateway's Redis side (db 2, shared with auth-service; ARCHITECTURE.md §5.1, §5.3).

  conn:<device_id>            this gateway's id while it holds the device's socket (EX 90,
                              refreshed by the heartbeat). auth-service reads it to find the holder.
  revoked:device:<device_id>  written by auth-service when a device is signed out; read here.
  revoked:synced              rewritten by auth-service every minute; missing = the list may be
                              incomplete (Redis lost its data).
  gateway:<gateway_id>        this gateway's pub/sub channel (gateway/channel.py).

The names match auth-service's services/gateway_channel.py exactly.

Every call goes through the circuit breaker (breaker.py, docs/GATEWAY.md R8): while it is open,
calls are skipped at once. Each call has a 500 ms timeout (the client's socket timeouts, main.py).
The revoked checks made for a device (connect, renewal, frames) retry once; when both attempts fail
they answer "not revoked" (the owner accepted that risk, ARCHITECTURE.md §5.1). Every revoked read
also reads revoked:synced in the same MGET: missing = Redis lost its data, which opens the breaker.
"""

import contextlib
import logging
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from enum import IntEnum
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

from chat_service.gateway.breaker import RedisBreaker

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
    probe_published: bool  # the probe went out on gateway:<id> (False: that PUBLISH failed)


class BreakerOpen(Exception):
    """The call was skipped: the breaker is open."""


class Registry:
    def __init__(self, redis: Redis, gateway_id: str, conn_ttl_seconds: int, breaker: RedisBreaker):
        self.redis = redis  # replaced by the outage tests
        self.gateway_id = gateway_id
        self.breaker = breaker
        self._ttl = conn_ttl_seconds
        self._heartbeat = redis.register_script(_HEARTBEAT_LUA)
        self._compare_and_delete = redis.register_script(_COMPARE_AND_DELETE_LUA)

    @property
    def outage(self) -> bool:
        return self.breaker.open

    async def _call[T](self, during: str, call: Callable[[], Awaitable[T]]) -> T:
        """One Redis call through the breaker: skipped (BreakerOpen) while it is open; a failure
        (RedisError, re-raised) counts toward opening it; a success resets the count."""
        if self.breaker.open:
            raise BreakerOpen
        try:
            result = await call()
        except RedisError:
            self.breaker.record_failure(during)
            raise
        self.breaker.record_success()
        return result

    async def ping(self) -> None:
        """Raises RedisError when Redis can't be reached (startup only, not through the breaker)."""
        await self.redis.ping()

    async def register(self, device_id: str) -> None:
        """conn:<device_id> = our id (overwrites another gateway's: the newest socket wins).
        A failure is fine: the heartbeat writes it again."""
        with contextlib.suppress(RedisError, BreakerOpen):
            await self._call(
                "register",
                lambda: self.redis.set(conn_key(device_id), self.gateway_id, ex=self._ttl),
            )

    async def release(self, device_id: str) -> None:
        """Delete conn:<device_id> only if it still names us (compare-and-delete). If that fails,
        the key expires on its own within 90 s."""
        with contextlib.suppress(RedisError, BreakerOpen):
            await self._call(
                "release",
                lambda: self._compare_and_delete(
                    keys=[conn_key(device_id)], args=[self.gateway_id], client=self.redis
                ),
            )

    async def is_revoked(self, device_id: str) -> bool:
        """True when auth-service signed the device out. One MGET with the marker; retried once;
        both attempts failing, or the breaker open: False (accept, §5.1)."""
        keys = [revoked_key(device_id), SYNCED_MARKER_KEY]
        for _ in range(2):
            try:
                revoked, marker = await self._call("revoked check", lambda: self.redis.mget(keys))
            except BreakerOpen:
                return False
            except RedisError:
                continue
            if marker is None:
                self.breaker.trip("marker")
            return revoked is not None
        return False

    async def revoked_among(self, device_ids: list[str]) -> set[str]:
        """Which of these devices are signed out: ONE MGET for all of them plus the marker. A
        background sweep: no retry."""
        keys = [revoked_key(d) for d in device_ids] + [SYNCED_MARKER_KEY]
        try:
            values: list[Any] = await self._call("revoked sweep", lambda: self.redis.mget(keys))
        except RedisError, BreakerOpen:
            return set()
        if values[-1] is None:
            self.breaker.trip("marker")
        return {d for d, value in zip(device_ids, values, strict=False) if value is not None}

    async def heartbeat(self, device_ids: Iterable[str], probe: str) -> HeartbeatResult | None:
        """The marker check, the probe PUBLISHed on our channel (`probe` is the message) and the
        heartbeat script for every device, in one pipeline (one round trip). It is the breaker's
        probe, so it runs even while the breaker is open. None = the call failed (counted once:
        background loops don't retry)."""
        ids = list(device_ids)
        try:
            async with self.redis.pipeline(transaction=False) as pipe:
                pipe.exists(SYNCED_MARKER_KEY)
                pipe.publish(channel(self.gateway_id), probe)
                for device_id in ids:
                    await self._heartbeat(
                        keys=[conn_key(device_id)], args=[self.gateway_id, self._ttl], client=pipe
                    )
                # raise_on_error=False: a script that fails for one key (e.g. a key of the wrong
                # type) comes back as an exception object in its place instead of failing all.
                results = await pipe.execute(raise_on_error=False)
        except RedisError:
            self.breaker.record_failure("heartbeat")
            return None
        if isinstance(results[0], Exception):
            self.breaker.record_failure("heartbeat")
            return None
        self.breaker.record_success()
        probe_published = not isinstance(results[1], Exception)
        if not probe_published:
            self.breaker.record_failure("probe publish")
        statuses: dict[str, Heartbeat] = {}
        for device_id, result in zip(ids, results[2:], strict=True):
            if isinstance(result, Exception):
                log.warning("conn: write failed", extra={"device_id": device_id})
            else:
                statuses[device_id] = Heartbeat(int(result))
        return HeartbeatResult(
            statuses, len(statuses) == len(ids), bool(results[0]), probe_published
        )
