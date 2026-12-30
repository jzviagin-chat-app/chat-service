"""One device's socket: authentication, the frame loop, renewal, expiry (docs/GATEWAY.md R1, R3-R7).

Each socket is served by one coroutine (`run`), the FastAPI WebSocket route's task. It reads one
frame, handles it completely (including waiting for the chat backend's answer), and only then reads
the next: that is the "one frame at a time per device" rule. A few things happen outside that
reading task, and may close the socket at any moment: the token-expiry and renewal timers (small
tasks of their own), the heartbeat / revoked sweeps and the holder channel (gateway/hub.py, which
send through tasks of their own: `Gateway.spawn`). `close()` can be called from any of them; the
reading task notices and stops. Sends need no lock: uvicorn writes each frame whole in one
`transport.write`, so two tasks' frames can't interleave.
"""

import asyncio
import json
import logging
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from opentelemetry import trace
from opentelemetry.trace import SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from starlette.types import Message
from starlette.websockets import WebSocket, WebSocketDisconnect

from chat_service.core.logging import exception_summary
from chat_service.core.metrics import CLOSES, REFUSED_FRAMES, REVOKED_HITS, UNAUTHENTICATED_SOCKETS
from chat_service.gateway import protocol
from chat_service.gateway.protocol import Close, Error
from chat_service.gateway.rate_limit import TokenBucket
from chat_service.gateway.registry import Revoked
from chat_service.gateway.tokens import Claims, TokenRejected

if TYPE_CHECKING:  # only for type hints: hub.py imports this module at runtime
    from chat_service.gateway.hub import Gateway

log = logging.getLogger(__name__)

_PROPAGATOR = TraceContextTextMapPropagator()
_SPAN_NAME = re.compile(r"[a-z_]{1,32}")  # frame types become span names only if they look sane
_TIMED_OUT = object()  # what _receive returns when its timeout passed
# Errors a send/close can raise when the other side is already gone.
_SOCKET_GONE = (RuntimeError, OSError, WebSocketDisconnect)

_TOKEN_FAILURES = {
    "invalid": (Close.INVALID_TOKEN, Error.INVALID_TOKEN),
    "expired": (Close.TOKEN_EXPIRED, Error.TOKEN_EXPIRED),
    "unavailable": (Close.TRY_AGAIN_LATER, Error.UNAVAILABLE),
}


def _current_trace_id() -> str | None:
    """The current span's trace id as 32 lowercase hex, or None outside a valid span."""
    context = trace.get_current_span().get_span_context()
    return trace.format_trace_id(context.trace_id) if context.is_valid else None


class DeviceSocket:
    def __init__(self, websocket: WebSocket, gateway: Gateway) -> None:
        self._ws = websocket
        self._gw = gateway
        self._settings = gateway.settings
        self.claims: Claims | None = None  # set once authenticated
        self._bucket = TokenBucket(
            self._settings.rate_limit_per_second, self._settings.rate_limit_burst
        )
        self._refusals_in_a_row = 0
        self.awaiting_renewal = False  # auth_required was sent: nothing is forwarded
        self._closing = False  # set at the start of close() or when the app went away
        self._closed = asyncio.Event()  # wakes the reading task up
        self.close_code: int | None = None  # the code we closed with (None = the app closed)
        self._close_reason = ""
        self._expiry_timer: asyncio.Task[None] | None = None
        self._grace_timer: asyncio.Task[None] | None = None

    @property
    def device_id(self) -> str | None:
        return self.claims.device_id if self.claims else None

    @property
    def closing(self) -> bool:
        """close() has started, or the app went away: nothing more will be sent."""
        return self._closing

    # ---- lifecycle ----

    async def run(self) -> None:
        """Serve the socket until it closes. Never raises for things the app did."""
        await self._ws.accept()
        if self._gw.chat_down:  # R7.6: refused before auth, nothing verified or registered
            await self.close(
                Close.TRY_AGAIN_LATER,
                protocol.error(Error.UNAVAILABLE),
                reason="chat_unavailable",
            )
            self._count_close()
            return
        if self._gw.unauthenticated >= self._settings.max_unauthenticated:
            await self.close(Close.TRY_AGAIN_LATER, reason="too_many_unauthenticated")
            self._count_close()
            return
        self._gw.track(self)
        try:
            self._gw.unauthenticated += 1
            UNAUTHENTICATED_SOCKETS.inc()
            try:
                authenticated = await self._authenticate()
            finally:
                self._gw.unauthenticated -= 1
                UNAUTHENTICATED_SOCKETS.dec()
            if authenticated:
                await self._frame_loop()
        finally:
            await self._cleanup()

    async def _cleanup(self) -> None:
        for timer in (self._expiry_timer, self._grace_timer):
            if timer is not None:
                timer.cancel()
        self._gw.untrack(self)
        if self.claims is not None and self._gw.forget(self):
            # Still the pod's socket for this device: remove conn:<did> if it still names us.
            await self._gw.registry.release(self.claims.device_id)
        self._count_close()
        log.info(
            "closed",
            extra={
                "device_id": self.device_id,
                "code": self.close_code if self.close_code is not None else "client",
                "reason": self._close_reason or "client_closed",
            },
        )

    def _count_close(self) -> None:
        CLOSES.labels(str(self.close_code) if self.close_code is not None else "client").inc()

    # ---- sending and closing (any task) ----

    async def send(self, frame: dict[str, Any]) -> None:
        if self._closing:
            return
        await self._send_now(frame)

    async def _send_now(self, frame: dict[str, Any]) -> None:
        try:
            await self._ws.send_text(protocol.encode(frame))
        except _SOCKET_GONE as e:
            # The app went away (the reading task sees the disconnect), or the socket is closed.
            log.debug(
                "send to a closed socket",
                extra={"device_id": self.device_id, "error": type(e).__name__},
            )

    async def close(self, code: int, frame: dict[str, Any] | None = None, reason: str = "") -> None:
        """Send `frame` (if any), then close with `code`. Only the first call does anything."""
        if self._closing:
            return
        self._closing = True
        self.close_code = code
        self._close_reason = reason
        if frame is not None:
            await self._send_now(frame)
        try:
            await self._ws.close(code)
        except _SOCKET_GONE as e:
            log.debug(
                "close of a closed socket",
                extra={"device_id": self.device_id, "error": type(e).__name__},
            )
        self._closed.set()

    def abandon(self) -> None:
        """Give up on a socket whose sends don't complete (the phone stopped reading, R2.5):
        stop serving it without waiting on it again. The reading task stops, and uvicorn drops
        the connection when the route returns. A close already under way keeps its code."""
        if not self._closing:
            self._closing = True
            self.close_code = Close.TRY_AGAIN_LATER
        self._close_reason = "send_timeout"
        self._closed.set()

    # ---- reading ----

    async def _receive(self, wait_seconds: float | None) -> Message | object | None:
        """The next message from the app; None when the socket is closed (by either side);
        _TIMED_OUT when `wait_seconds` passed first."""
        if self._closing:
            return None
        receiving = asyncio.ensure_future(self._ws.receive())
        closed = asyncio.ensure_future(self._closed.wait())
        try:
            done, _ = await asyncio.wait(
                {receiving, closed}, timeout=wait_seconds, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            closed.cancel()
            if not receiving.done():
                receiving.cancel()
        if receiving not in done:
            return None if closed in done else _TIMED_OUT
        try:
            message = receiving.result()
        except _SOCKET_GONE:
            message = {"type": "websocket.disconnect"}
        if message["type"] == "websocket.disconnect":
            self._closing = True  # the app closed: nothing more to send
            return None
        return message

    async def _check(self, message: Message, max_bytes: int) -> dict[str, Any] | None:
        """Rate limit, size, JSON (R6). The frame as a dict, or None when it was refused."""
        if not self._bucket.take():
            REFUSED_FRAMES.labels("rate_limited").inc()
            self._refusals_in_a_row += 1
            if self._refusals_in_a_row >= self._settings.rate_limit_max_refusals:
                await self.close(
                    Close.RATE_LIMITED, protocol.error(Error.RATE_LIMITED), reason="rate_limited"
                )
            else:
                await self.send(protocol.error(Error.RATE_LIMITED))
            return None
        self._refusals_in_a_row = 0
        text = message.get("text")
        if not isinstance(text, str):  # a binary frame
            await self._refuse("bad_frame", Error.BAD_FRAME)
            return None
        if len(text.encode()) > max_bytes:
            await self._refuse("frame_too_large", Error.FRAME_TOO_LARGE)
            return None
        try:
            frame = json.loads(text)
        except ValueError:
            await self._refuse("bad_frame", Error.BAD_FRAME)
            return None
        if not isinstance(frame, dict) or not isinstance(frame.get("type"), str):
            await self._refuse("bad_frame", Error.BAD_FRAME)
            return None
        return frame

    async def _refuse(self, reason: str, error: str) -> None:
        REFUSED_FRAMES.labels(reason).inc()
        await self.send(protocol.error(error))

    def _frame_error(
        self, code: str, answering: dict[str, Any] | None = None, detail: str = ""
    ) -> dict[str, Any]:
        """An error about the frame being handled (inside its span): with the frame's trace id,
        and in dev the cause appended to the message (docs/GATEWAY.md §1, error details). Errors
        from background loops and refusals before parsing use protocol.error directly."""
        return protocol.error(
            code,
            answering,
            trace_id=_current_trace_id(),
            detail=detail if self._settings.environment == "dev" else None,
        )

    @contextmanager
    def _span(self, name: str, traceparent: object) -> Iterator[None]:
        """One span per frame (R10.2): a child of the app's trace when it sent a valid
        traceparent, else a new trace. Everything awaited inside belongs to it."""
        parent = (
            _PROPAGATOR.extract({"traceparent": traceparent})
            if isinstance(traceparent, str)
            else None
        )
        span_name = name if _SPAN_NAME.fullmatch(name) else "frame"
        with self._gw.tracer.start_as_current_span(span_name, context=parent, kind=SpanKind.SERVER):
            yield

    # ---- authentication (R1) ----

    async def _authenticate(self) -> bool:
        deadline = time.monotonic() + self._settings.auth_timeout_seconds
        while True:
            message = await self._receive(wait_seconds=max(0.0, deadline - time.monotonic()))
            if message is _TIMED_OUT:
                await self.close(
                    Close.AUTH_TIMEOUT, protocol.error(Error.AUTH_TIMEOUT), reason="auth_timeout"
                )
                return False
            if not isinstance(message, dict):
                return False  # closed
            frame = await self._check(message, self._settings.max_frame_bytes_unauthenticated)
            if self._closing:
                return False
            if frame is None or frame["type"] != protocol.AUTH:
                continue  # other frames are ignored before auth; the timer keeps running
            with self._span(frame["type"], frame.get("traceparent")):
                return await self._first_auth(frame)

    async def _verify(self, frame: dict[str, Any]) -> Claims | None:
        """The frame's token claims; or None after closing the socket with the right code."""
        version = frame.get("protocol")
        # `type(...) is int`: in Python True == 1, so `True in {1}` would pass.
        if type(version) is not int or version not in protocol.SUPPORTED_PROTOCOLS:
            await self.close(
                Close.UPGRADE_REQUIRED, protocol.UPGRADE_REQUIRED_FRAME, reason="upgrade_required"
            )
            return None
        try:
            return await self._gw.verifier.verify(frame.get("token"))
        except TokenRejected as e:
            code, error = _TOKEN_FAILURES[e.kind]
            await self.close(code, self._frame_error(error, detail=e.detail), reason=error)
            return None

    async def _first_auth(self, frame: dict[str, Any]) -> bool:
        claims = await self._verify(frame)
        if claims is None:
            return False
        self.claims = claims
        # Write first, read second (ARCHITECTURE.md §5.1): auth-service writes the revoked key
        # first and reads conn: second, so a sign-out racing this connect is caught by one side.
        await self._gw.registry.register(claims.device_id)
        previous = self._gw.adopt(self)
        if previous is not None:
            await previous.close(Close.REPLACED, protocol.error(Error.REPLACED), reason="replaced")
        if await self._revoked(claims.device_id, "connect"):
            await self.sign_out()
            return False
        log.info("connected", extra={"device_id": claims.device_id})
        await self.send(protocol.auth_ok(claims.expires_at))
        self._start_expiry_timer()
        return True

    async def _revoked(self, device_id: str, source: str) -> bool:
        """The revoked check (R4); a hit is counted by `source`, or as `cache` when the local
        revoked list answered without asking Redis."""
        found = await self._gw.registry.check_revoked(device_id)
        if found is Revoked.NO:
            return False
        REVOKED_HITS.labels("cache" if found is Revoked.LOCAL else source).inc()
        return True

    async def sign_out(self) -> None:
        await self.close(Close.SIGNED_OUT, protocol.SIGNED_OUT_FRAME, reason="signed_out")

    # ---- the frame loop (R3-R7) ----

    async def _frame_loop(self) -> None:
        while not self._closing:
            message = await self._receive(wait_seconds=None)
            if not isinstance(message, dict):
                return
            frame = await self._check(message, self._settings.max_frame_bytes)
            if frame is None:
                continue
            with self._span(frame["type"], frame.get("traceparent")):
                await self._handle(frame)

    async def _handle(self, frame: dict[str, Any]) -> None:
        assert self.claims is not None  # noqa: S101 (only called once authenticated)
        just_required = False
        if self._token_expired():  # a timer can fire late: check on every frame too
            just_required = await self._require_renewal()
        kind = frame["type"]
        if kind == protocol.AUTH:
            await self._renew(frame)
            return
        if await self._revoked(self.claims.device_id, "frame"):
            await self.sign_out()
            return
        if kind == protocol.PING:
            await self.send(protocol.PONG_FRAME)
            return
        if kind not in protocol.CHAT_TYPES:  # R7.5: before the token rules (no token needed)
            REFUSED_FRAMES.labels("unknown_type").inc()
            if "ref" in frame:
                await self.send(self._frame_error(Error.UNKNOWN_TYPE, frame))
            return
        if self.awaiting_renewal:
            REFUSED_FRAMES.labels("auth_required").inc()
            if not just_required:
                await self.send(protocol.AUTH_REQUIRED_FRAME)
            return
        if self._gw.outage and self._too_old_for_outage(self.claims):
            REFUSED_FRAMES.labels("auth_required").inc()
            await self._require_renewal()
            return
        await self._forward(frame)

    async def _forward(self, frame: dict[str, Any]) -> None:
        assert self.claims is not None  # noqa: S101
        timeout = self._settings.handler_timeout_seconds
        envelope: dict[str, Any] = {
            "user_id": self.claims.user_id,
            "device_id": self.claims.device_id,
            # When the gateway stops waiting (epoch ms, UTC): chat stops by itself before it, so
            # this works also once chat is a separate service (docs/GATEWAY.md §3).
            "deadline": int((time.time() + timeout) * 1000),
            "frame": frame,
        }
        carrier: dict[str, str] = {}
        _PROPAGATOR.inject(carrier)  # the current (frame) span, as a W3C traceparent
        if "traceparent" in carrier:
            envelope["traceparent"] = carrier["traceparent"]
        try:
            async with asyncio.timeout(timeout):  # the safety net if chat doesn't answer
                replies = await self._gw.backend.handle(envelope)
        except TimeoutError:
            log.warning("chat handler timed out", extra={"device_id": self.claims.device_id})
            replies = [self._frame_error(Error.UNAVAILABLE, frame, "chat backend timed out")]
        except Exception as e:
            # Not log.exception: the exception's message could quote the frame.
            log.error(
                "chat handler failed",
                extra={"device_id": self.claims.device_id, **exception_summary(e)},
            )
            replies = [self._frame_error(Error.UNAVAILABLE, frame, type(e).__name__)]
        for reply in replies:
            await self.send(reply)

    # ---- renewal and expiry (R3, R8) ----

    def _token_expired(self) -> bool:
        assert self.claims is not None  # noqa: S101
        return time.time() >= self.claims.expires_at + self._settings.token_leeway_seconds

    def _too_old_for_outage(self, claims: Claims) -> bool:
        return time.time() - claims.issued_at > self._settings.outage_token_max_age

    async def _renew(self, frame: dict[str, Any]) -> None:
        assert self.claims is not None  # noqa: S101
        claims = await self._verify(frame)
        if claims is None:
            return
        if claims.device_id != self.claims.device_id:
            await self.close(
                Close.INVALID_TOKEN,
                self._frame_error(Error.INVALID_TOKEN, detail="a token of another device"),
                reason="other_device",
            )
            return
        if await self._revoked(claims.device_id, "renewal"):
            await self.sign_out()
            return
        if self._gw.outage and self._too_old_for_outage(claims):
            # Renewed with a token that is already too old to be forwarded for (R8.3), e.g. the
            # same one again: auth_ok would only lead to the next auth_required. Not accepted;
            # the grace timer keeps running (started now if it wasn't).
            REFUSED_FRAMES.labels("auth_required").inc()
            if not await self._require_renewal():
                await self.send(protocol.AUTH_REQUIRED_FRAME)
            return
        self.claims = claims
        self.awaiting_renewal = False
        if self._grace_timer is not None:
            self._grace_timer.cancel()
            self._grace_timer = None
        self._start_expiry_timer()
        await self.send(protocol.auth_ok(claims.expires_at))

    async def _require_renewal(self) -> bool:
        """Send auth_required and start the grace timer. False if that was already done."""
        if self.awaiting_renewal or self._closing:
            return False
        self.awaiting_renewal = True
        self._grace_timer = asyncio.create_task(self._close_after_grace())
        await self.send(protocol.AUTH_REQUIRED_FRAME)
        return True

    def _start_expiry_timer(self) -> None:
        if self._expiry_timer is not None:
            self._expiry_timer.cancel()
        self._expiry_timer = asyncio.create_task(self._require_renewal_at_expiry())

    async def _require_renewal_at_expiry(self) -> None:
        assert self.claims is not None  # noqa: S101
        expires = self.claims.expires_at + self._settings.token_leeway_seconds
        await asyncio.sleep(max(0.0, expires - time.time()))
        await self._require_renewal()

    async def _close_after_grace(self) -> None:
        await asyncio.sleep(self._settings.renewal_grace_seconds)
        if self.awaiting_renewal:
            await self.close(
                Close.TOKEN_EXPIRED, protocol.error(Error.TOKEN_EXPIRED), reason="token_expired"
            )
