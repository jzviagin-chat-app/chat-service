"""RedisManager: the one way to Redis for the whole service (docs/GATEWAY.md R8).

Infrastructure only: it knows Redis, not devices, sockets or keys. Others call its generic API and
decide for themselves what a result means (gateway/registry.py, gateway/hub.py, chat/devices.py).

It owns:
  the client         one redis-py client: per-call timeout (the socket timeouts), redis-py's own
                     retries off, so every attempt is counted here
  open / closed      "is Redis reachable". While open, every call raises RedisUnavailable at once,
                     without touching Redis, so a dead Redis never makes callers wait for timeouts.
                     It opens on the first of (the `reason` given to listeners):
                       failures    BREAKER_FAILURE_THRESHOLD (3) calls in a row failed
                       connection  the pub/sub connection broke
                       probe_lost  a probe it published on its own channel never arrived: the
                                   pub/sub connection is dead although it looks open
                     It closes only by itself, in a probe round (no half-open state, no public
                     close): subscribed (confirmed by Redis), the round's probe arrived, and the
                     probe's PUBLISH succeeded.
  pub/sub            one connection for the subscribed channels; a broken one is closed at once
                     and replaced (first attempt immediately, then every
                     OUTAGE_HEARTBEAT_INTERVAL_SECONDS while it keeps failing). redis-py's own
                     re-subscribe is off, so no connection Redis counts as a subscriber goes
                     unread. Messages go to the on_message listeners; probes never do.
  the probe          every HEARTBEAT_INTERVAL_SECONDS (10 s) it publishes {"type":"probe","id":...}
                     on the first subscribed channel; the next round checks that it arrived. Every
                     3 s while open, and for RECOVERY_FAST_HEARTBEAT_SECONDS (30 s) after closing.

Listeners are plain `def` functions (called, never awaited): they must return at once and hand any
waiting work to a task. One that raises is logged (type and location only) and skipped.
Its loops never die: Redis errors open it and it retries; any other error is logged, then a 1 s
pause, then it goes on.
"""

import asyncio
import contextlib
import json
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, cast

from redis.asyncio import Redis
from redis.asyncio.client import Pipeline
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.commands.core import AsyncScript
from redis.exceptions import RedisError

from chat_service.core.logging import exception_summary

log = logging.getLogger(__name__)

# Errors that mean "this Redis call failed" (redis-py's timeouts are RedisErrors too).
_CALL_ERRORS = (RedisError, TimeoutError)

StateListener = Callable[[bool, str], None]  # (open, reason)
MessageListener = Callable[[str, str], None]  # (channel, data)


class RedisManagerError(Exception):
    """Base of the two errors every call can raise."""


class RedisUnavailable(RedisManagerError):
    """The call was skipped: the manager is open (Redis is considered unreachable)."""


class RedisCallFailed(RedisManagerError):
    """The call reached Redis and failed (an error or a timeout); the cause is chained."""


class RedisUnavailableAtStartup(RuntimeError):
    """Redis didn't answer within the startup timeout: the pod stops (and restarts)."""


@dataclass(frozen=True)
class _SentProbe:
    """A probe published while subscribed (subscription number `subscription`)."""

    id: str
    subscription: int


class RedisManager:
    def __init__(
        self,
        url: str,
        *,
        name: str,
        call_timeout_seconds: float,
        failure_threshold: int,
        startup_timeout_seconds: float,
        probe_interval_seconds: float,
        outage_probe_interval_seconds: float,
        recovery_fast_probe_seconds: float,
        poll_seconds: float = 0.5,
    ) -> None:
        # Connects lazily (on the first command). The socket timeouts are the per-call timeout: a
        # dead or hung Redis fails fast. `Retry(NoBackoff(), 0)` turns off redis-py's own retries
        # (by default 3, with backoff): callers decide what to retry, and every attempt is counted.
        self.client = Redis.from_url(  # replaced by some tests
            url,
            decode_responses=True,
            socket_timeout=call_timeout_seconds,
            socket_connect_timeout=call_timeout_seconds,
            retry=Retry(NoBackoff(), 0),
        )
        # A label in every log line ("manager"), so two instances in one process can be told
        # apart (main.py: "gateway" and "chat"). Only a label: nothing depends on it.
        self.name = name
        self._call_timeout = call_timeout_seconds
        self._threshold = failure_threshold
        self._startup_timeout = startup_timeout_seconds
        self._probe_interval = probe_interval_seconds
        self._outage_interval = outage_probe_interval_seconds
        self._recovery_fast = recovery_fast_probe_seconds
        self._poll_seconds = poll_seconds
        self.error_pause_seconds = 1.0  # shortened by the tests

        self._open = False
        self._failures_in_a_row = 0
        self._opened = asyncio.Event()  # wakes the probe loop up to switch to 3 s
        self._fast_probes_until = 0.0  # monotonic time: the 3 s rounds after closing

        self._state_listeners: list[StateListener] = []
        self._message_listeners: list[MessageListener] = []

        self._channels: list[str] = []
        self._confirmed: set[str] = set()  # channels Redis confirmed on the current connection
        self._subscribed = False  # every channel confirmed on the current connection
        self._failed_attempts = 0  # failed connections in a row (since the last subscription)
        # Counts confirmed subscriptions: a probe sent during an older one says nothing now.
        self._subscription = 0
        self._restart = asyncio.Event()  # asks the pub/sub loop for a new connection
        self._stopping = asyncio.Event()

        self._sent_probe: _SentProbe | None = None  # checked by the next probe round
        self._last_probe_id: str | None = None
        self._probe_arrived = asyncio.Event()

        self._tasks: list[asyncio.Task[None]] = []

    # ---- state (plain reads) ----

    @property
    def is_open(self) -> bool:
        return self._open

    @property
    def is_subscribed(self) -> bool:
        return self._subscribed

    # ---- registering (plain def: they return at once) ----

    def on_state_changed(self, listener: StateListener) -> None:
        """`listener(open, reason)` on every change: reason is failures, connection or
        probe_lost when it opens, recovered when it closes."""
        self._state_listeners.append(listener)

    def on_message(self, listener: MessageListener) -> None:
        """`listener(channel, data)` for every message on a subscribed channel (never probes)."""
        self._message_listeners.append(listener)

    def subscribe(self, channel: str) -> None:
        """Add a channel; the pub/sub loop subscribes on a new connection."""
        if channel not in self._channels:
            self._channels.append(channel)
            self._reconnect()

    def register_script(self, lua: str) -> AsyncScript:
        """A Lua script handle for run_script (Redis runs a script atomically)."""
        return self.client.register_script(lua)

    # ---- lifecycle ----

    async def start(self) -> None:
        """Wait for Redis (new pods are blocked by the NetworkPolicy for a few seconds), then
        start the pub/sub and probe loops."""
        deadline = time.monotonic() + self._startup_timeout
        while True:
            try:
                await self.client.ping()
                break
            except _CALL_ERRORS as e:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RedisUnavailableAtStartup("Redis unreachable") from e
                log.warning(
                    "waiting for redis", extra={"manager": self.name, "error": type(e).__name__}
                )
                await asyncio.sleep(min(1.0, remaining))
        self.start_without_waiting()

    def start_without_waiting(self) -> None:
        """Start the pub/sub and probe loops at once, without waiting for Redis (for a user that
        can work without it). Redis away: calls fail and open the manager as usual; the probe
        closes it once Redis answers (a PING when nothing is subscribed)."""
        self._tasks = [
            asyncio.create_task(self._pubsub_loop()),
            asyncio.create_task(self._probe_loop()),
        ]

    async def stop(self) -> None:
        """Unsubscribe, stop the loops, close the client."""
        self._stopping.set()
        if self._tasks:
            pubsub_loop, probe_loop = self._tasks
            probe_loop.cancel()
            # Normally it ends within one poll; after the timeout wait_for cancels it.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(pubsub_loop, timeout=self._poll_seconds + 2)
            await asyncio.gather(probe_loop, return_exceptions=True)
        await self.client.aclose()

    # ---- calls ----

    # The client decodes replies to str (decode_responses=True).

    async def get(self, key: str) -> str | None:
        return cast("str | None", await self._call("get", lambda: self.client.get(key)))

    async def getex(self, key: str, *, ex: int) -> str | None:
        """GET that also sets the key's expiry to `ex` seconds (GETEX ... EX): None = no key."""
        return cast("str | None", await self._call("getex", lambda: self.client.getex(key, ex=ex)))

    async def mget(self, keys: list[str]) -> list[str | None]:
        return cast("list[str | None]", await self._call("mget", lambda: self.client.mget(keys)))

    async def set(self, key: str, value: str, *, ex: int | None = None) -> None:
        await self._call("set", lambda: self.client.set(key, value, ex=ex))

    async def delete(self, *keys: str) -> int:
        deleted: int = await self._call("delete", lambda: self.client.delete(*keys))
        return deleted

    async def publish(self, channel: str, message: str) -> int:
        receivers: int = await self._call("publish", lambda: self.client.publish(channel, message))
        return receivers

    async def run_script(self, script: AsyncScript, keys: list[str], args: list[Any]) -> Any:
        return await self._call("script", lambda: script(keys=keys, args=args, client=self.client))

    async def batch(self, queue: Callable[[Pipeline], Awaitable[None]]) -> list[Any]:
        """Several commands in one round trip (a pipeline, no transaction). `queue(pipe)` adds the
        commands. A command Redis refused comes back as an exception object in its place (the
        others still run); the call as a whole failing raises RedisCallFailed."""

        async def run() -> list[Any]:
            async with self.client.pipeline(transaction=False) as pipe:
                await queue(pipe)
                results: list[Any] = await pipe.execute(raise_on_error=False)
                return results

        return await self._call("batch", run)

    async def scan(self, match: str, count: int, on_batch: Callable[[list[str]], None]) -> None:
        """SCAN the keyspace for keys matching `match`, `count` per batch (a hint to Redis), and
        hand each batch to `on_batch` (plain def) as it arrives: one round trip per batch, so
        the event loop runs other work in between. Keys may come twice (SCAN's rule).
        The whole scan is ONE call for the state: skipped while open (RedisUnavailable); a
        failing batch stops it and counts one failure (RedisCallFailed), the batches already
        handed over stay handed over."""
        if self._open:
            raise RedisUnavailable("scan")
        cursor: int = 0
        try:
            while True:
                cursor, keys = await self.client.scan(cursor, match=match, count=count)
                on_batch([str(key) for key in keys])  # str already (decode_responses)
                if cursor == 0:
                    break
                if self._open:  # opened meanwhile (other calls failed): stop like any skip
                    raise RedisUnavailable("scan")
        except _CALL_ERRORS as e:
            self._record_failure("scan")
            raise RedisCallFailed("scan") from e
        self._failures_in_a_row = 0

    async def _call[T](self, name: str, call: Callable[[], Awaitable[T]]) -> T:
        """One call through the state: skipped while open; a failure counts toward opening; a
        success resets the count."""
        if self._open:
            raise RedisUnavailable(name)
        try:
            result = await call()
        except _CALL_ERRORS as e:
            self._record_failure(name)
            raise RedisCallFailed(name) from e
        self._failures_in_a_row = 0
        return result

    def _record_failure(self, name: str) -> None:
        self._failures_in_a_row += 1
        log.warning(
            "redis call failed",
            extra={
                "manager": self.name,
                "during": name,
                "failures_in_a_row": self._failures_in_a_row,
            },
        )
        if self._failures_in_a_row >= self._threshold:
            self._set_open("failures")

    # ---- open / closed ----

    def _set_open(self, reason: str) -> None:
        if self._open:
            return
        self._open = True
        self._opened.set()
        self._fast_probes_until = 0.0  # opened again: the recovery window is cancelled
        log.warning("redis: open", extra={"manager": self.name, "reason": reason})
        self._notify_state(True, reason)

    def _set_closed(self) -> None:
        if not self._open:
            return
        self._open = False
        self._failures_in_a_row = 0
        self._opened.clear()
        self._fast_probes_until = time.monotonic() + self._recovery_fast
        log.info("redis: closed", extra={"manager": self.name})
        self._notify_state(False, "recovered")

    def _notify_state(self, is_open: bool, reason: str) -> None:
        for listener in self._state_listeners:
            try:
                listener(is_open, reason)
            except Exception as e:
                log.error(
                    "redis state listener failed",
                    extra={"manager": self.name, **exception_summary(e)},
                )

    # ---- pub/sub ----

    def _reconnect(self) -> None:
        """Drop the pub/sub connection and subscribe again on a new one."""
        self._subscribed = False
        self._restart.set()

    async def _pubsub_loop(self) -> None:
        while not self._stopping.is_set():
            try:
                if not self._channels:  # nothing to subscribe to yet: wait for subscribe()
                    await self._wait_for_restart(seconds=None)
                elif await self._listen() and self._failed_attempts > 1:
                    # The first new attempt after a failure is immediate; while it keeps
                    # failing, every 3 s (sooner when asked for, or when stopping).
                    await self._wait_for_restart(seconds=self._outage_interval)
            except Exception as e:
                # Not Redis: a bug. Log it, start over on a new connection after a pause.
                log.error(
                    "redis pubsub loop failed", extra={"manager": self.name, **exception_summary(e)}
                )
                await self._pause()

    async def _listen(self) -> bool:
        """One connection, until a restart, a stop or a Redis error. True = it failed."""
        self._restart.clear()
        self._confirmed = set()
        # Subscribe confirmations are kept: subscribed only once Redis confirms it.
        pubsub = self.client.pubsub(ignore_subscribe_messages=False)
        try:
            await pubsub.subscribe(*self._channels)  # only sends the command
            # redis-py re-subscribes a broken connection on its own, inside the failing call,
            # before it raises (even with retries off). Nobody would read that connection while
            # Redis counts it as a subscriber, so messages to it would be lost: turn that off.
            # A broken connection is always replaced by a new one here instead.
            if pubsub.connection is not None:
                pubsub.connection.deregister_connect_callback(pubsub.on_connect)
            while not (self._stopping.is_set() or self._restart.is_set()):
                message = await pubsub.get_message(timeout=self._poll_seconds)
                if message is not None:
                    self._handle(message)
            if self._stopping.is_set():
                await pubsub.unsubscribe()
            # On restart: no UNSUBSCRIBE over a connection that may be dead; aclose() drops it.
        except _CALL_ERRORS as e:
            self._subscribed = False
            self._failed_attempts += 1
            log.warning(
                "redis pubsub connection failed",
                extra={"manager": self.name, "error": type(e).__name__},
            )
            self._set_open("connection")
            return True  # the connection is closed below, before any wait
        finally:
            self._subscribed = False
            try:
                await pubsub.aclose()
            except Exception as e:
                # The connection is dropped either way; the next attempt uses a new one.
                log.error(
                    "redis pubsub close failed",
                    extra={"manager": self.name, **exception_summary(e)},
                )
        return False

    def _handle(self, message: dict[str, Any]) -> None:
        kind = message["type"]
        if kind == "subscribe":
            self._confirm(message["channel"])
        elif kind == "message":
            data = message["data"]
            text = data if isinstance(data, str) else str(data)
            probe_id = _probe_id(text)
            if probe_id is not None:
                self._record_probe(probe_id)
                return
            for listener in self._message_listeners:
                try:
                    listener(message["channel"], text)
                except Exception as e:
                    # Skip it for this listener; the message itself is never logged.
                    log.error(
                        "redis message listener failed",
                        extra={"manager": self.name, **exception_summary(e)},
                    )

    def _confirm(self, channel: str) -> None:
        """Redis confirmed one SUBSCRIBE. Once every channel is confirmed, everything published on
        them reaches us (a probe published earlier could never have)."""
        if self._restart.is_set():  # a new connection was asked for: this one is stale
            return
        self._confirmed.add(channel)
        if not self._subscribed and self._confirmed.issuperset(self._channels):
            self._subscription += 1
            self._subscribed = True
            self._failed_attempts = 0
            log.info("redis pubsub subscribed", extra={"manager": self.name})

    def _record_probe(self, probe_id: str) -> None:
        self._last_probe_id = probe_id
        self._probe_arrived.set()

    async def _pause(self) -> None:
        """Wait error_pause_seconds (wakes up early when stopping)."""
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), timeout=self.error_pause_seconds)

    async def _wait_for_restart(self, seconds: float | None) -> None:
        """Until a new connection is asked for, the manager stops, or `seconds` pass."""
        restart = asyncio.ensure_future(self._restart.wait())
        stopping = asyncio.ensure_future(self._stopping.wait())
        await asyncio.wait(
            {restart, stopping}, timeout=seconds, return_when=asyncio.FIRST_COMPLETED
        )
        restart.cancel()
        stopping.cancel()

    # ---- the probe ----

    async def _probe_loop(self) -> None:
        """Every 10 s; every 3 s while open and for 30 s after closing. When it opens during a
        10 s wait, the loop switches to 3 s at once (the first probe 3 s after the opening)."""
        while True:
            if self._open or time.monotonic() < self._fast_probes_until:
                await asyncio.sleep(self._outage_interval)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._opened.wait(), self._probe_interval)
                    continue  # it opened: wait 3 s instead
            try:
                await self.probe_round()
            except Exception as e:
                log.error(
                    "redis probe round failed", extra={"manager": self.name, **exception_summary(e)}
                )
                await asyncio.sleep(self.error_pause_seconds)

    async def probe_round(self) -> None:
        """One round of the probe loop (the tests call it directly). Checks that the previous
        round's probe arrived (else: new pub/sub connection, open), then publishes a new one.
        While open, it closes when the publish succeeded, this probe arrived and the pub/sub
        connection is still on the subscription it was sent on. A round that opened doesn't
        close: a later one does."""
        was_open = self._open
        await self._check_last_probe()
        if not self._channels:  # nothing subscribed: a PING is the whole check
            if await self._internal_call("ping", self.client.ping) and was_open:
                self._set_closed()
            return
        probe_id = uuid.uuid4().hex
        # Only a probe sent on a confirmed subscription is expected back.
        subscription = self._subscription if self._subscribed else None
        message = json.dumps({"type": "probe", "id": probe_id})
        if not await self._internal_call(
            "probe", lambda: self.client.publish(self._channels[0], message)
        ):
            return  # counted as a failure; nothing to check next round
        if subscription is None:
            return
        self._sent_probe = _SentProbe(probe_id, subscription)
        if (
            was_open
            and await self._wait_for_probe(probe_id, self._call_timeout)
            and self._subscribed
            and self._subscription == subscription
        ):
            self._set_closed()

    async def _internal_call(self, name: str, call: Callable[[], Awaitable[Any]]) -> bool:
        """A call made also while open (the probe): True if it succeeded. Counted like any."""
        try:
            await call()
        except _CALL_ERRORS:
            self._record_failure(name)
            return False
        self._failures_in_a_row = 0
        return True

    async def _check_last_probe(self) -> None:
        """Did the previous round's probe arrive? Normally within milliseconds; it gets up to
        the call timeout more here. Lost while still on that same subscription: the connection
        is dead (messages may have been missed): a new one, and open."""
        probe, self._sent_probe = self._sent_probe, None
        if probe is None:
            return
        if await self._wait_for_probe(probe.id, self._call_timeout):
            return
        if not self._subscribed or self._subscription != probe.subscription:
            return  # the pub/sub loop already knew: it reconnected, or is reconnecting
        log.warning("redis probe lost", extra={"manager": self.name})
        self._reconnect()
        self._set_open("probe_lost")

    async def _wait_for_probe(self, probe_id: str, wait_seconds: float) -> bool:
        """True once the probe `probe_id` has arrived (waiting up to `wait_seconds` for it)."""
        deadline = asyncio.get_running_loop().time() + wait_seconds
        while self._last_probe_id != probe_id:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return False
            self._probe_arrived.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._probe_arrived.wait(), timeout=remaining)
        return True


def _probe_id(text: str) -> str | None:
    """The id if `text` is one of our probes, else None."""
    try:
        message = json.loads(text)
    except ValueError:
        return None
    if isinstance(message, dict) and message.get("type") == "probe":
        probe_id = message.get("id")
        if isinstance(probe_id, str):
            return probe_id
    return None
