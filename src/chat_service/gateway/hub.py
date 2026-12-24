"""The gateway as a whole: every socket of this pod, the registry loops, the holder channel and
outage mode.

  serve(websocket)   the /ws route hands each new socket here (gateway/connection.py serves it)
  heartbeat loop     every 10 s (3 s in outage mode, and for 30 s after it ended): conn:<did>
                     refreshed for every socket, in one round trip (R2.2)
  revoked loop       every 60 s: the local revoked list, then ONE MGET of the other sockets'
                     revoked:device:<did> keys (R4.3)
  revoked scan       at startup (before sockets are accepted) and every 300 s: every
                     revoked:device:* key into the local revoked list; a device found that is
                     connected here is signed out at once (R4.5)
  holder channel     gateway:<id>, through the RedisManager: close_device from auth-service (R2.4)
  outage mode        R8: on when the RedisManager opens; off when the manager is closed and a
                     heartbeat round rewrote every conn: key. Then every socket gets one `resync`.
  chat watch         R7.6: every 1 s asks the chat backend available(); unavailable for 10 s in a
                     row = chat down: every socket closed with 1013, new ones refused, until it is
                     available again.

Redis itself (open/closed, the pub/sub connection, the probe) is the RedisManager's
(core/redis_manager.py); the hub only listens to it and calls it.

The loops never wait on a phone: what they send to a socket (resync, signed_out, replaced) runs in
a task of its own (`spawn`), dropped after BACKGROUND_SEND_TIMEOUT_SECONDS (R2.5).

Chat is reached only through `backend` (gateway/backend.py, docs/GATEWAY.md §3), which main.py
passes in: `handle(envelope)` and `available()`.
"""

import asyncio
import contextlib
import json
import logging
import re
import time
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

from opentelemetry.trace import SpanKind, Tracer
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from starlette.websockets import WebSocket

from chat_service.config import Settings
from chat_service.core.logging import exception_summary
from chat_service.core.metrics import (
    BREAKER_OPENINGS,
    CHAT_DOWN,
    CHAT_DOWNS,
    OPEN_SOCKETS,
    REDIS_OUTAGE,
    REVOKED_HITS,
    REVOKED_SCAN_SECONDS,
)
from chat_service.core.redis_manager import (
    RedisManager,
    RedisManagerError,
    RedisUnavailableAtStartup,
)
from chat_service.gateway import protocol
from chat_service.gateway.backend import ChatBackend
from chat_service.gateway.connection import DeviceSocket
from chat_service.gateway.protocol import Close, Error
from chat_service.gateway.registry import Heartbeat, Registry, Revoked, channel
from chat_service.gateway.revoked_list import RevokedList
from chat_service.gateway.tokens import TokenVerifier

log = logging.getLogger(__name__)

_SPAN_NAME = re.compile(r"[a-z_]{1,32}")


class Gateway:
    def __init__(
        self,
        settings: Settings,
        redis: RedisManager,
        verifier: TokenVerifier,
        backend: ChatBackend,
        tracer: Tracer,
    ) -> None:
        self.settings = settings
        self.redis = redis
        self.verifier = verifier
        self.backend = backend
        self.tracer = tracer
        self.gateway_id = settings.pod_name
        self.revoked = RevokedList()
        self.registry = Registry(redis, self.gateway_id, settings.conn_ttl_seconds, self.revoked)
        self.sockets: dict[str, DeviceSocket] = {}  # authenticated, by device id
        self._all: set[DeviceSocket] = set()  # every open socket, authenticated or not
        self.unauthenticated = 0
        self._loops: list[asyncio.Task[None]] = []
        # Tasks started from plain-def callbacks or loops (spawn, a heartbeat round right after
        # Redis recovered). Referenced here: asyncio keeps only a weak reference to a task, so an
        # unreferenced one could be garbage-collected midway.
        self._socket_tasks: set[asyncio.Task[None]] = set()
        self._round_tasks: set[asyncio.Task[None]] = set()
        self._outage = False
        self._outage_started = asyncio.Event()  # wakes the heartbeat loop up to switch to 3 s
        self.fast_heartbeat_until = 0.0  # monotonic time; the 30 s of 3 s rounds after recovery
        REDIS_OUTAGE.set(0)
        self.started = False  # start() finished: sockets can be served
        self._chat_down = False
        self._chat_unavailable_since: float | None = None  # monotonic time
        CHAT_DOWN.set(0)

    @property
    def chat_down(self) -> bool:
        """R7.6: chat has been unavailable for CHAT_UNAVAILABLE_GRACE_SECONDS: sockets are closed
        and refused."""
        return self._chat_down

    def ready(self) -> bool:
        """Readiness (/healthz, R7.4): started and chat available right now."""
        return self.started and self.backend.available()

    @property
    def outage(self) -> bool:
        """Outage mode (R8): Redis is unavailable (only the local revoked list answers), the
        outage rules apply."""
        return self._outage

    # ---- lifecycle ----

    async def start(self) -> None:
        """Listen to the RedisManager (already started by main.py), subscribe to our channel, fill
        the local revoked list with a first scan, and start the loops. main.py awaits this
        before uvicorn accepts sockets, so no socket is served before the first scan."""
        self.redis.on_state_changed(self._on_redis_state)
        self.redis.on_message(self._on_channel_message)
        self.redis.subscribe(channel(self.gateway_id))
        await self._first_scan()
        self._loops = [
            asyncio.create_task(self._heartbeat_loop()),
            asyncio.create_task(
                self._every(self.settings.revoked_check_interval_seconds, self.revoked_round)
            ),
            asyncio.create_task(
                self._every(self.settings.revoked_scan_interval_seconds, self.revoked_scan_round)
            ),
            asyncio.create_task(self._chat_watch_loop()),
        ]
        self.started = True

    async def _first_scan(self) -> None:
        """Retried like the first Redis contact (new pods are blocked by the NetworkPolicy for a
        few seconds), for up to REDIS_STARTUP_TIMEOUT_SECONDS; then the pod stops."""
        deadline = time.monotonic() + self.settings.redis_startup_timeout_seconds
        while True:
            try:
                await self._scan()
                return
            except RedisManagerError as e:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RedisUnavailableAtStartup("first revoked scan failed") from e
                log.warning("waiting for the first revoked scan", extra={"error": type(e).__name__})
                await asyncio.sleep(min(1.0, remaining))

    async def stop(self) -> None:
        """Close every socket with 1012 and remove their conn: keys (R9.2). The channel is
        unsubscribed by the RedisManager's stop, after this."""
        for loop in self._loops:
            loop.cancel()
        await asyncio.gather(*self._loops, return_exceptions=True)
        tasks = list(self._socket_tasks | self._round_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for sock in list(self._all):
            await sock.close(Close.SHUTTING_DOWN, reason="shutting_down")
        for device_id, sock in list(self.sockets.items()):
            if self.forget(sock):
                await self.registry.release(device_id)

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
        """Every 10 s; every 3 s in outage mode and for 30 s after it ended. When outage mode
        starts during a 10 s wait, the loop switches to 3 s at once."""
        while True:
            if self._outage or time.monotonic() < self.fast_heartbeat_until:
                await asyncio.sleep(self.settings.outage_heartbeat_interval_seconds)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._outage_started.wait(), self.settings.heartbeat_interval_seconds
                    )
                    continue  # outage mode started: wait 3 s instead
            await self._run_round(self.heartbeat_round)

    async def heartbeat_round(self) -> None:
        """R2.2: conn: rewritten or refreshed for every socket, in one round trip. A socket whose
        key another gateway holds is closed (replaced). Leaves outage mode when the RedisManager
        is closed and every key was written: then every device gets one `resync`, and the
        heartbeat stays at 3 s for
        RECOVERY_FAST_HEARTBEAT_SECONDS (a socket that connected while Redis was unavailable, after
        this round's snapshot, had its own conn: write skipped; the next round writes it)."""
        snapshot = dict(self.sockets)
        result = await self.registry.heartbeat(snapshot)
        if result is None:
            return  # failed or skipped (Redis unavailable): the RedisManager counts it
        for device_id, status in result.statuses.items():
            sock = snapshot[device_id]
            if status is Heartbeat.TAKEN and self.sockets.get(device_id) is sock:
                # The device connected to another gateway; that one owns conn: now.
                self.spawn(
                    sock,
                    sock.close(Close.REPLACED, protocol.error(Error.REPLACED), reason="replaced"),
                )
        if self._outage and result.all_written and not self.redis.is_open:
            self._leave_outage()

    async def revoked_round(self) -> None:
        """R4.3: the local list, then one MGET for the pod's other sockets."""
        snapshot = dict(self.sockets)
        for device_id, found in (await self.registry.revoked_among(list(snapshot))).items():
            REVOKED_HITS.labels("cache" if found is Revoked.LOCAL else "minute").inc()
            sock = snapshot[device_id]
            self.spawn(sock, sock.sign_out())

    async def revoked_scan_round(self) -> None:
        """R4.5: drop the expired entries, then scan Redis again. Skipped while the RedisManager
        is open; a scan that fails midway keeps what it found (the next round tries again)."""
        self.revoked.purge()
        with contextlib.suppress(RedisManagerError):
            await self._scan()

    async def _scan(self) -> None:
        began = time.monotonic()
        await self.registry.scan_revoked(lambda device_id: self._learned_revoked(device_id, "scan"))
        REVOKED_SCAN_SECONDS.observe(time.monotonic() - began)  # completed scans only

    # ---- chat down (R7.6) ----

    async def _chat_watch_loop(self) -> None:
        while True:
            await asyncio.sleep(self.settings.chat_check_interval_seconds)
            try:
                self.chat_round()
            except Exception as e:
                log.error("chat watch round failed", extra=exception_summary(e))

    def chat_round(self) -> None:
        """One check of the chat backend (the tests call it directly). Plain def: the closes run
        in tasks of their own (spawn)."""
        now = time.monotonic()
        if self.backend.available():
            self._chat_unavailable_since = None
            if self._chat_down:
                self._chat_down = False
                CHAT_DOWN.set(0)
                log.info("chat up: accepting sockets again")
            return
        if self._chat_unavailable_since is None:
            self._chat_unavailable_since = now
        grace = self.settings.chat_unavailable_grace_seconds
        if self._chat_down or now - self._chat_unavailable_since < grace:
            return
        self._chat_down = True
        CHAT_DOWN.set(1)
        CHAT_DOWNS.inc()
        sockets = [sock for sock in self._all if not sock.closing]
        log.warning("chat down: closing sockets", extra={"closed_sockets": len(sockets)})
        for sock in sockets:
            self.spawn(
                sock,
                sock.close(
                    Close.TRY_AGAIN_LATER,
                    protocol.error(Error.UNAVAILABLE),
                    reason="chat_unavailable",
                ),
            )

    # ---- outage mode (R8) ----

    def _on_redis_state(self, is_open: bool, reason: str) -> None:
        """RedisManager listener (plain def: hands work off, never waits)."""
        if is_open:
            self._enter_outage(reason)
        else:
            # Redis is back: rewrite every key now, not in up to 3 s.
            task = asyncio.create_task(self._run_round(self.heartbeat_round))
            self._round_tasks.add(task)
            task.add_done_callback(self._round_tasks.discard)

    def _enter_outage(self, trigger: str) -> None:
        """Only the first trigger of an outage is counted. `trigger`: the RedisManager's reason
        (connection, failures, probe_lost)."""
        if self._outage:
            return
        self._outage = True
        self._outage_started.set()
        self.fast_heartbeat_until = 0.0  # started again: the recovery window is cancelled
        BREAKER_OPENINGS.labels(trigger).inc()
        REDIS_OUTAGE.set(1)
        log.warning("redis outage: on", extra={"trigger": trigger})

    def _leave_outage(self) -> None:
        self._outage = False
        self._outage_started.clear()
        self.fast_heartbeat_until = time.monotonic() + self.settings.recovery_fast_heartbeat_seconds
        REDIS_OUTAGE.set(0)
        log.info("redis outage: off")
        for sock in list(self.sockets.values()):
            self.spawn(sock, sock.send(protocol.RESYNC_FRAME))

    # ---- the holder channel ----

    def _on_channel_message(self, channel_name: str, data: str) -> None:
        """RedisManager listener (plain def): parse, hand the sign-out to a task, return."""
        if channel_name != channel(self.gateway_id):
            return  # another module's channel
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
            self._learned_revoked(message["device_id"], "push")

    # ---- devices learned to be signed out without a check of our own ----

    def _learned_revoked(self, device_id: str, source: str) -> None:
        """A close_device push or the scan named this device (R4.5): remember it, even if it isn't
        here (it may connect to us next), and sign it out at once if it is connected here.
        Only for a device new to the list: one already there was refused, or signed out, by
        whoever added it (a check or the sweep close the socket themselves). A socket already
        closing is left alone, so nothing is signed out or counted twice. Plain def: the
        sign-out runs in a task of its own."""
        if not self.revoked.add(device_id):
            return
        sock = self.sockets.get(device_id)
        if sock is None or sock.closing:
            return
        REVOKED_HITS.labels(source).inc()
        self.spawn(sock, sock.sign_out())
