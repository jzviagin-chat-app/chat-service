"""The gateway's own pub/sub channel, gateway:<gateway_id> (ARCHITECTURE.md §5.3).

auth-service publishes {"type":"close_device","device_id":...} there (and chat-service, later,
"deliver" messages). A background task stays subscribed. When its connection breaks it reports the
failure (which opens the circuit breaker, docs/GATEWAY.md R8) and waits: while the breaker is open
the heartbeat is the only probe, so the heartbeat asks it to subscribe again (`ensure_subscribed`).

Probes: every heartbeat publishes {"type":"probe","id":...} on this channel; the listener only
records the id of the last one it received (`last_probe_id`), they never reach the hub. A probe that
doesn't arrive means the listener's connection is dead even though it looks open (a firewall or NAT
dropped it silently): the heartbeat then calls `reconnect()`, which drops the connection and
subscribes on a new one (subscribing again over the dead one wouldn't help).
`subscribed` is set only when Redis confirms the SUBSCRIBE, not when the command is sent.

The loop never ends except on stop(): Redis errors open the breaker and wait for the heartbeat;
any other error (also while closing a connection) is logged with its traceback, never the message,
and the loop goes on after a 1 s pause, so a repeating error can't spin.
"""

import asyncio
import contextlib
import json
import logging
from collections.abc import Awaitable, Callable

from redis.asyncio import Redis
from redis.exceptions import RedisError

log = logging.getLogger(__name__)


class HolderChannel:
    def __init__(
        self,
        redis: Redis,
        name: str,
        on_message: Callable[[str], Awaitable[None]],
        on_failure: Callable[[RedisError], None],
        *,
        poll_seconds: float = 0.5,
        error_pause_seconds: float = 1.0,
    ) -> None:
        self.redis = redis  # replaced by the outage tests
        self._name = name
        self._on_message = on_message
        self._on_failure = on_failure
        self._poll_seconds = poll_seconds
        self.error_pause_seconds = error_pause_seconds  # shortened by the tests
        self._restart = asyncio.Event()
        self._stopping = asyncio.Event()
        self.subscribed = asyncio.Event()  # set while subscribed (the tests wait for it)
        # Counts subscriptions: a probe sent during an older one says nothing about the current one.
        self.subscriptions = 0
        self.last_probe_id: str | None = None
        self._probe_arrived = asyncio.Event()  # set on every probe (wait_for_probe)
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    def reconnect(self) -> None:
        """Drop the connection and subscribe again on a new one (also wakes a waiting listener).
        `subscribed` is cleared at once: it is set again by the new subscription."""
        self.subscribed.clear()
        self._restart.set()

    async def ensure_subscribed(self, wait_seconds: float) -> bool:
        """Subscribe again if not subscribed, waiting up to `wait_seconds`. True = subscribed."""
        if not self.subscribed.is_set():
            self._restart.set()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.subscribed.wait(), timeout=wait_seconds)
        return self.subscribed.is_set()

    async def wait_for_probe(self, probe_id: str, wait_seconds: float) -> bool:
        """True once the probe `probe_id` has arrived (waiting up to `wait_seconds` for it)."""
        deadline = asyncio.get_running_loop().time() + wait_seconds
        while self.last_probe_id != probe_id:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return False
            self._probe_arrived.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._probe_arrived.wait(), timeout=remaining)
        return True

    async def stop(self) -> None:
        """Unsubscribe and stop the task."""
        self._stopping.set()
        if self._task is not None:
            # Normally it ends within one poll; after the timeout wait_for cancels it.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._task, timeout=self._poll_seconds + 2)

    async def _run(self) -> None:
        while not self._stopping.is_set():
            try:
                await self._listen()
            except Exception:
                # Not Redis: a bug. Log it, start over on a new connection after a pause.
                log.exception("channel listener failed")
                await self._pause()
        log.info("channel listener stopped", extra={"channel": self._name})

    async def _listen(self) -> None:
        """One subscription, on a new connection, until a restart, a stop or a Redis error."""
        self._restart.clear()
        # Subscribe confirmations are kept: we are subscribed only once Redis confirms it.
        pubsub = self.redis.pubsub(ignore_subscribe_messages=False)
        try:
            await pubsub.subscribe(self._name)  # only sends the command
            while not (self._stopping.is_set() or self._restart.is_set()):
                message = await pubsub.get_message(timeout=self._poll_seconds)
                if message is None:
                    continue
                if message["type"] == "subscribe" and message["channel"] == self._name:
                    self._confirm_subscription()
                elif message["type"] == "message":
                    await self._handle(message["data"])
                # Anything else (other subscribe/unsubscribe replies) is not for the hub.
            if self._stopping.is_set():
                await pubsub.unsubscribe(self._name)
            # On restart: no UNSUBSCRIBE over a connection that may be dead; aclose() drops it.
        except RedisError as e:
            self.subscribed.clear()
            log.warning("channel connection failed", extra={"error": type(e).__name__})
            self._on_failure(e)
            await self._wait_for_restart()
        finally:
            self.subscribed.clear()
            try:
                await pubsub.aclose()
            except Exception:
                # The connection is dropped either way; the next subscription uses a new one.
                log.exception("channel connection close failed")

    async def _handle(self, data: object) -> None:
        text = data if isinstance(data, str) else str(data)
        probe_id = _probe_id(text)
        if probe_id is not None:
            self._record_probe(probe_id)
            return
        try:
            await self._on_message(text)
        except Exception:
            # Skip this message, keep listening. The traceback is logged, the message never is.
            log.exception("channel message failed")
            await self._pause()

    def _confirm_subscription(self) -> None:
        """Redis confirmed our SUBSCRIBE: from now on everything published on the channel reaches us
        (a probe published earlier could never have, so none of those is expected back)."""
        if self._restart.is_set():  # a reconnect was asked meanwhile: this subscription is stale
            return
        self.subscriptions += 1
        self.subscribed.set()
        log.info("subscribed", extra={"channel": self._name})

    def _record_probe(self, probe_id: str) -> None:
        self.last_probe_id = probe_id
        self._probe_arrived.set()

    async def _pause(self) -> None:
        """Wait error_pause_seconds (wakes up early when stopping)."""
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), timeout=self.error_pause_seconds)

    async def _wait_for_restart(self) -> None:
        """Until the heartbeat asks for a new subscription, or the gateway stops. A request that
        came in while this attempt was failing counts: it is not cleared here (the loop clears it
        when it starts the next attempt)."""
        restart = asyncio.ensure_future(self._restart.wait())
        stopping = asyncio.ensure_future(self._stopping.wait())
        await asyncio.wait({restart, stopping}, return_when=asyncio.FIRST_COMPLETED)
        restart.cancel()
        stopping.cancel()


def _probe_id(text: str) -> str | None:
    """The id if `text` is one of our heartbeat probes, else None."""
    try:
        message = json.loads(text)
    except ValueError:
        return None
    if isinstance(message, dict) and message.get("type") == "probe":
        probe_id = message.get("id")
        if isinstance(probe_id, str):
            return probe_id
    return None
