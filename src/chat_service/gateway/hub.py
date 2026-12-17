"""The gateway as a whole: every socket of this pod, the registry loops and the holder channel.

  serve(websocket)   the /ws route hands each new socket here (gateway/connection.py serves it)
  heartbeat loop     every 10 s (3 s while the Redis breaker is open, and for 30 s after it closed):
                     conn:<did> refreshed for every socket (R2.2); publishes a probe on our own
                     channel and checks that the previous one reached our listener; the breaker's
                     only probe, and what closes it (R8)
  revoked loop       every 60 s: ONE MGET of all sockets' revoked:device:<did> keys (R4.3)
  holder channel     gateway:<id>: close_device from auth-service (R2.4)

The loops never wait on a phone: what they send to a socket (resync, signed_out, replaced) runs in
a task of its own (`spawn`), dropped after BACKGROUND_SEND_TIMEOUT_SECONDS (R2.5).

The chat module is reached only through `handler`, a function main.py passes in: envelope dict in,
list of frame dicts out (docs/GATEWAY.md §3).
"""

import asyncio
import json
import logging
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any

from opentelemetry.trace import SpanKind, Tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from redis.asyncio import Redis
from redis.exceptions import RedisError
from starlette.websockets import WebSocket

from chat_service.config import Settings
from chat_service.core.logging import exception_summary
from chat_service.core.metrics import OPEN_SOCKETS, REVOKED_HITS
from chat_service.gateway import protocol
from chat_service.gateway.breaker import RedisBreaker
from chat_service.gateway.channel import HolderChannel
from chat_service.gateway.connection import DeviceSocket
from chat_service.gateway.protocol import Close, Error
from chat_service.gateway.registry import Heartbeat, Registry, channel
from chat_service.gateway.tokens import TokenVerifier

log = logging.getLogger(__name__)

_SPAN_NAME = re.compile(r"[a-z_]{1,32}")

# The chat side: envelope in, frames to send back out (docs/GATEWAY.md §3).
Handler = Callable[[dict[str, Any]], Awaitable[list[dict[str, Any]]]]


@dataclass(frozen=True)
class SentProbe:
    """A probe the heartbeat published while the listener was subscribed (subscription number
    `subscription`): the next round checks that it arrived."""

    id: str
    subscription: int


class RedisUnavailableAtStartup(RuntimeError):
    """Redis didn't answer within REDIS_STARTUP_TIMEOUT_SECONDS: the pod stops (and restarts)."""


class Gateway:
    def __init__(
        self,
        settings: Settings,
        redis: Redis,
        verifier: TokenVerifier,
        handler: Handler,
        tracer: Tracer,
    ) -> None:
        self.settings = settings
        self.verifier = verifier
        self.handler = handler
        self.tracer = tracer
        self.gateway_id = settings.pod_name
        self.breaker = RedisBreaker(settings.breaker_failure_threshold)
        self.registry = Registry(redis, self.gateway_id, settings.conn_ttl_seconds, self.breaker)
        self.channel = HolderChannel(
            redis, channel(self.gateway_id), self._on_channel_message, self._on_channel_failure
        )
        self.sockets: dict[str, DeviceSocket] = {}  # authenticated, by device id
        self._all: set[DeviceSocket] = set()  # every open socket, authenticated or not
        self.unauthenticated = 0
        self._loops: list[asyncio.Task[None]] = []
        # The loops' sends still running (spawn). Referenced here: asyncio keeps only a weak
        # reference to a task, so an unreferenced one could be garbage-collected midway.
        self._socket_tasks: set[asyncio.Task[None]] = set()
        self.fast_heartbeat_until = 0.0  # monotonic time; the 30 s of 3 s rounds after recovery
        self.sent_probe: SentProbe | None = None  # the last round's probe, checked by the next one

    # ---- lifecycle ----

    async def start(self) -> None:
        await self._wait_for_redis()
        self.channel.start()
        self._loops = [
            asyncio.create_task(self._heartbeat_loop()),
            asyncio.create_task(
                self._every(self.settings.revoked_check_interval_seconds, self.revoked_round)
            ),
        ]

    async def _wait_for_redis(self) -> None:
        """New pods are blocked by the NetworkPolicy for a few seconds: retry the first contact."""
        deadline = time.monotonic() + self.settings.redis_startup_timeout_seconds
        while True:
            try:
                await self.registry.ping()
                return
            except RedisError as e:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RedisUnavailableAtStartup("Redis (SHARED_REDIS_URL) unreachable") from e
                log.warning("waiting for redis", extra={"error": type(e).__name__})
                await asyncio.sleep(min(1.0, remaining))

    async def stop(self) -> None:
        """Close every socket with 1012, remove their conn: keys, unsubscribe (R9.2)."""
        for loop in self._loops:
            loop.cancel()
        await asyncio.gather(*self._loops, return_exceptions=True)
        tasks = list(self._socket_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for sock in list(self._all):
            await sock.close(Close.SHUTTING_DOWN, reason="shutting_down")
        for device_id, sock in list(self.sockets.items()):
            if self.forget(sock):
                await self.registry.release(device_id)
        await self.channel.stop()

    async def serve(self, websocket: WebSocket) -> None:
        await DeviceSocket(websocket, self).run()

    # ---- the socket table ----

    def track(self, sock: DeviceSocket) -> None:
        self._all.add(sock)

    def untrack(self, sock: DeviceSocket) -> None:
        self._all.discard(sock)

    def adopt(self, sock: DeviceSocket) -> DeviceSocket | None:
        """Make `sock` the pod's socket for its device; returns the one it replaces, if any."""
        assert sock.device_id is not None  # noqa: S101
        previous = self.sockets.get(sock.device_id)
        self.sockets[sock.device_id] = sock
        if previous is None:
            OPEN_SOCKETS.inc()
        return previous

    def forget(self, sock: DeviceSocket) -> bool:
        """Remove `sock` from the table if it is still the current one for its device."""
        if sock.device_id is None or self.sockets.get(sock.device_id) is not sock:
            return False
        del self.sockets[sock.device_id]
        OPEN_SOCKETS.dec()
        return True

    # ---- sends from the loops ----

    def spawn(self, sock: DeviceSocket, steps: Coroutine[Any, Any, None]) -> None:
        """Run `steps` (sends / a close for `sock`, in order) in a task of its own, so the calling
        loop goes on at once. Not finished within BACKGROUND_SEND_TIMEOUT_SECONDS: the phone
        stopped reading, and the socket is dropped."""
        task = asyncio.create_task(self._send_with_timeout(sock, steps))
        self._socket_tasks.add(task)
        task.add_done_callback(self._socket_task_done)

    async def _send_with_timeout(
        self, sock: DeviceSocket, steps: Coroutine[Any, Any, None]
    ) -> None:
        try:
            async with asyncio.timeout(self.settings.background_send_timeout_seconds):
                await steps
        except TimeoutError:
            log.warning("socket send timed out", extra={"device_id": sock.device_id})
            sock.abandon()

    def _socket_task_done(self, task: asyncio.Task[None]) -> None:
        self._socket_tasks.discard(task)
        if task.cancelled():
            return  # the gateway is stopping
        error = task.exception()
        if error is not None:
            log.error("socket send failed", extra=exception_summary(error))

    # ---- loops ----

    async def _every(self, seconds: float, round_: Callable[[], Awaitable[None]]) -> None:
        while True:
            await asyncio.sleep(seconds)
            await self._run_round(round_)

    async def _run_round(self, round_: Callable[[], Awaitable[None]]) -> None:
        try:
            await round_()
        except Exception:
            log.exception("gateway loop round failed")  # the loop goes on

    async def _heartbeat_loop(self) -> None:
        """Every 10 s; every 3 s while the breaker is open and for 30 s after it closed. When it
        opens during a 10 s wait, the loop switches to 3 s at once (the first probe comes 3 s
        after the opening)."""
        while True:
            if self.breaker.open:
                self.fast_heartbeat_until = 0.0  # opened again: the recovery window is cancelled
                await asyncio.sleep(self.settings.outage_heartbeat_interval_seconds)
            elif time.monotonic() < self.fast_heartbeat_until:
                await asyncio.sleep(self.settings.outage_heartbeat_interval_seconds)
            else:
                try:
                    await asyncio.wait_for(
                        self.breaker.opened.wait(), self.settings.heartbeat_interval_seconds
                    )
                    continue  # it opened: wait 3 s instead
                except TimeoutError:
                    pass
            await self._run_round(self.heartbeat_round)

    async def heartbeat_round(self) -> None:
        """R2.2, and the breaker's probe (R8). It first checks that the previous round's probe
        reached our listener (else: new connection for the listener, breaker open), then publishes
        a new probe together with the conn: refreshes and the marker check. While the breaker is
        open, the round closes it only when all of these hold: the listener subscribed, this
        round's probe received, every socket's conn: rewritten, the marker present. Then every
        device gets one `resync`, and the heartbeat stays at 3 s for
        RECOVERY_FAST_HEARTBEAT_SECONDS."""
        was_open = self.breaker.open  # a probe lost now opens it; it closes in a later round
        await self._check_last_probe()
        if was_open:
            await self.channel.ensure_subscribed(self.settings.redis_timeout_seconds * 2)
        probe_id = uuid.uuid4().hex
        # Only a probe sent while the listener is subscribed is expected back.
        subscription = self.channel.subscriptions if self.channel.subscribed.is_set() else None
        snapshot = dict(self.sockets)
        result = await self.registry.heartbeat(
            snapshot, json.dumps({"type": "probe", "id": probe_id})
        )
        if result is None:
            return  # counted as a failure; the listener reconnects only on its own errors
        if result.probe_published and subscription is not None:
            self.sent_probe = SentProbe(probe_id, subscription)  # expected back
        for device_id, status in result.statuses.items():
            sock = snapshot[device_id]
            if status is Heartbeat.TAKEN and self.sockets.get(device_id) is sock:
                # The device connected to another gateway; that one owns conn: now.
                self.spawn(
                    sock,
                    sock.close(Close.REPLACED, protocol.error(Error.REPLACED), reason="replaced"),
                )
        if not result.marker:
            self.breaker.trip("marker")
            return
        if (
            was_open
            # this round's probe went out on the listener's current subscription, and arrived:
            and self.sent_probe == SentProbe(probe_id, self.channel.subscriptions)
            and result.all_written
            and await self.channel.wait_for_probe(probe_id, self.settings.redis_timeout_seconds)
            and self.channel.subscribed.is_set()
        ):
            self.breaker.close()
            self.fast_heartbeat_until = (
                time.monotonic() + self.settings.recovery_fast_heartbeat_seconds
            )
            for sock in list(self.sockets.values()):
                self.spawn(sock, sock.send(protocol.RESYNC_FRAME))

    async def _check_last_probe(self) -> None:
        """Did the previous round's probe reach our listener? Normally it arrived within
        milliseconds; it gets up to REDIS_TIMEOUT_SECONDS more here. Lost while the listener still
        believes it is subscribed on that same subscription: its connection is dead (sign-out
        pushes may have been missed), so it gets a new one and the breaker opens."""
        probe, self.sent_probe = self.sent_probe, None
        if probe is None:
            return
        if await self.channel.wait_for_probe(probe.id, self.settings.redis_timeout_seconds):
            return
        if not self.channel.subscribed.is_set() or self.channel.subscriptions != probe.subscription:
            return  # the listener already knew: it reconnected, or is reconnecting
        log.warning("channel probe lost")
        self.channel.reconnect()
        self.breaker.trip("probe_lost")

    async def revoked_round(self) -> None:
        """R4.3: one MGET for every socket of the pod."""
        snapshot = dict(self.sockets)
        for device_id in await self.registry.revoked_among(list(snapshot)):
            REVOKED_HITS.labels("minute").inc()
            sock = snapshot[device_id]
            self.spawn(sock, sock.sign_out())

    # ---- the holder channel ----

    async def _on_channel_message(self, data: str) -> None:
        try:
            message = json.loads(data)
        except ValueError:
            log.debug("ignored channel message: not JSON")
            return
        if not isinstance(message, dict):
            log.debug("ignored channel message: not an object")
            return
        traceparent = message.get("traceparent")
        parent = (
            TraceContextTextMapPropagator().extract({"traceparent": traceparent})
            if isinstance(traceparent, str)
            else None
        )
        kind = message.get("type")
        span_name = kind if isinstance(kind, str) and _SPAN_NAME.fullmatch(kind) else "channel"
        with self.tracer.start_as_current_span(span_name, context=parent, kind=SpanKind.CONSUMER):
            if kind != "close_device" or not isinstance(message.get("device_id"), str):
                log.debug("ignored channel message", extra={"message_type": str(kind)[:32]})
                return
            sock = self.sockets.get(message["device_id"])
            if sock is None:
                return  # not ours (any more): nothing to close
            REVOKED_HITS.labels("push").inc()
            self.spawn(sock, sock.sign_out())

    def _on_channel_failure(self, e: RedisError) -> None:
        log.warning("channel connection lost", extra={"error": type(e).__name__})
        self.breaker.trip("connection")
