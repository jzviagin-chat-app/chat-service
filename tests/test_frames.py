"""The frame loop: renewal and expiry (R3), revoked checks on frames (R4), ping (R5), limits (R6),
forwarding to chat (R7)."""

import asyncio
import base64
import json
import time
import uuid
from typing import Any

from redis.asyncio import Redis
from websockets.asyncio.client import connect

from tests.conftest import (
    Connect,
    FakeAuth,
    FakeBackend,
    Server,
    StartServer,
    assert_open,
    auth_frame,
    frames_until_closed,
    gateway_error,
    needs_redis,
    recv,
    send,
)

pytestmark = needs_redis


# ---- renewal and expiry (R3) ----


async def test_renewal_with_a_new_token(
    server: Server, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    device = await connect_device(server)
    token = fake_auth.token(device_id=device.device_id, ttl=1800)
    await send(device.ws, auth_frame(token))
    ok = await recv(device.ws)
    assert ok["type"] == "auth_ok"
    assert ok["exp"] > device.exp
    await assert_open(device.ws)


async def test_renewal_for_another_device_closes_4002(
    server: Server, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    device = await connect_device(server)
    await send(device.ws, auth_frame(fake_auth.token(device_id=str(uuid.uuid7()))))
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([gateway_error("invalid_token")], 4002)


async def test_a_bad_renewal_token_closes_at_once(server: Server, connect_device: Connect) -> None:
    device = await connect_device(server)
    await send(device.ws, auth_frame("not-a-token"))
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([gateway_error("invalid_token")], 4002)


async def test_renewal_of_a_revoked_device_signs_it_out(
    server: Server, connect_device: Connect, fake_auth: FakeAuth, redis: Redis
) -> None:
    device = await connect_device(server)
    # Set between the renewal's own checks: the frame-level check is skipped for auth frames,
    # so this is caught by the renewal (source "renewal").
    await redis.set(f"revoked:device:{device.device_id}", "1")
    await send(device.ws, auth_frame(fake_auth.token(device_id=device.device_id)))
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([{"type": "signed_out"}], 4004)


async def test_expiry_asks_for_a_new_token_then_closes_after_the_grace(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(TOKEN_LEEWAY_SECONDS="0", RENEWAL_GRACE_SECONDS="0.5")
    device_id = str(uuid.uuid7())
    device = await connect_device(
        server, device_id=device_id, token=fake_auth.token(device_id=device_id, ttl=2)
    )
    assert await recv(device.ws, wait=4) == {"type": "auth_required"}
    # Nothing is forwarded now, but ping still works.
    await send(device.ws, {"type": "send", "ref": 1})
    assert await recv(device.ws) == {"type": "auth_required"}
    await assert_open(device.ws)
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([gateway_error("token_expired")], 4003)


async def test_a_renewal_within_the_grace_keeps_the_socket(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(TOKEN_LEEWAY_SECONDS="0", RENEWAL_GRACE_SECONDS="0.5")
    device_id = str(uuid.uuid7())
    device = await connect_device(
        server, device_id=device_id, token=fake_auth.token(device_id=device_id, ttl=2)
    )
    assert await recv(device.ws, wait=4) == {"type": "auth_required"}
    await send(device.ws, auth_frame(fake_auth.token(device_id=device_id)))
    assert (await recv(device.ws))["type"] == "auth_ok"
    await asyncio.sleep(0.7)  # past the grace: not closed
    await send(device.ws, {"type": "send", "ref": 2})  # forwarded again (chat answers)
    assert (await recv(device.ws))["ref"] == 2


async def test_every_frame_checks_expiry_too(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    """A timer may fire late: a frame after exp is not forwarded even before it."""
    server = await start_server(TOKEN_LEEWAY_SECONDS="0", RENEWAL_GRACE_SECONDS="5")
    device_id = str(uuid.uuid7())
    device = await connect_device(
        server, device_id=device_id, token=fake_auth.token(device_id=device_id, ttl=2)
    )
    sock = server.gateway.sockets[device_id]
    assert sock._expiry_timer is not None
    sock._expiry_timer.cancel()  # the timer "fires late"
    await asyncio.sleep(2.1)
    await send(device.ws, {"type": "send", "ref": 3})
    assert await recv(device.ws) == {"type": "auth_required"}  # exactly one
    await assert_open(device.ws)


# ---- revoked checks on frames (R4.2) ----


async def test_a_frame_from_a_revoked_device_signs_it_out(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    device = await connect_device(server)
    await redis.set(f"revoked:device:{device.device_id}", "1")
    await send(device.ws, {"type": "ping"})
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([{"type": "signed_out"}], 4004)


async def test_the_rate_limit_runs_before_the_revoked_check(
    start_server: StartServer, connect_device: Connect, redis: Redis
) -> None:
    server = await start_server(RATE_LIMIT_PER_SECOND="0.01", RATE_LIMIT_BURST="2")
    device = await connect_device(server)  # the auth frame took one token
    await assert_open(device.ws)  # the ping took the other
    await redis.set(f"revoked:device:{device.device_id}", "1")
    await send(device.ws, {"type": "ping"})
    assert await recv(device.ws) == gateway_error("rate_limited")  # not signed_out


# ---- limits (R6) ----


async def test_rate_limit_refuses_then_closes_after_10_in_a_row(
    start_server: StartServer, connect_device: Connect
) -> None:
    server = await start_server(RATE_LIMIT_PER_SECOND="0.01", RATE_LIMIT_BURST="2")
    device = await connect_device(server)
    await assert_open(device.ws)
    for _ in range(10):
        await send(device.ws, {"type": "ping"})
    frames, code = await frames_until_closed(device.ws)
    assert frames == [gateway_error("rate_limited")] * 10
    assert code == 4007


async def test_rate_limit_counts_frames_before_auth(
    start_server: StartServer, fake_auth: FakeAuth
) -> None:
    server = await start_server(RATE_LIMIT_PER_SECOND="0.01", RATE_LIMIT_BURST="1")
    async with connect(server.url) as ws:
        await send(ws, {"type": "ping"})  # ignored, but counted
        await send(ws, auth_frame(fake_auth.token()))
        assert await recv(ws) == gateway_error("rate_limited")


async def test_frames_too_large_are_dropped(start_server: StartServer, fake_auth: FakeAuth) -> None:
    server = await start_server(MAX_FRAME_BYTES_UNAUTHENTICATED="2000", MAX_FRAME_BYTES="4000")
    async with connect(server.url) as ws:
        await send(ws, {"type": "auth", "padding": "x" * 2100})
        assert await recv(ws) == gateway_error("frame_too_large")
        await send(ws, auth_frame(fake_auth.token()))  # still open; a normal auth works
        assert (await recv(ws))["type"] == "auth_ok"
        await send(ws, {"type": "ping", "padding": "x" * 3000})  # fine after auth
        assert await recv(ws) == {"type": "pong"}
        # 2100 characters but 4200 bytes in UTF-8 (sent unescaped): the limit counts bytes.
        await ws.send(json.dumps({"type": "ping", "padding": "é" * 2100}, ensure_ascii=False))
        assert await recv(ws) == gateway_error("frame_too_large")
        await assert_open(ws)


async def test_a_frame_above_uvicorns_cap_closes_1009(
    start_server: StartServer, connect_device: Connect
) -> None:
    """uvicorn refuses it before buffering it (ws_max_size = MAX_FRAME_BYTES + 1 KiB)."""
    server = await start_server(MAX_FRAME_BYTES="4000")
    device = await connect_device(server)
    await send(device.ws, {"type": "ping", "padding": "x" * (4000 + 1024)})
    frames, code = await frames_until_closed(device.ws)
    assert (frames, code) == ([], 1009)


async def test_a_frame_above_the_cap_closes_1009_before_auth_too(
    start_server: StartServer,
) -> None:
    server = await start_server(MAX_FRAME_BYTES="4000")
    async with connect(server.url) as ws:
        await send(ws, {"type": "auth", "padding": "x" * 6000})
        assert await frames_until_closed(ws) == ([], 1009)


async def test_bad_frames_are_refused_and_the_socket_stays(
    server: Server, connect_device: Connect
) -> None:
    device = await connect_device(server)
    for bad in (b"\x00binary", "not json", "[1, 2]", '"text"', '{"no": "type"}', '{"type": 5}'):
        await device.ws.send(bad)
        assert await recv(device.ws) == gateway_error("bad_frame")
    await send(device.ws, {"type": "ping", "unknown": "ignored"})
    assert await recv(device.ws) == {"type": "pong"}


# ---- forwarding to chat (R7) ----


class FakeChat:
    """Records envelopes; answers each with `replies`, after `release` is set if one is given."""

    def __init__(self) -> None:
        self.envelopes: list[dict[str, Any]] = []
        self.release: asyncio.Event | None = None
        self.fail = False

    async def handle(self, envelope: dict[str, Any]) -> list[dict[str, Any]]:
        self.envelopes.append(envelope)
        if self.release is not None:
            await self.release.wait()
        if self.fail:
            raise RuntimeError("chat broke")
        return [{"type": "ack", "ref": envelope["frame"].get("ref")}]


async def test_frames_are_forwarded_in_an_envelope(server: Server, connect_device: Connect) -> None:
    chat = FakeChat()
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    frame = {"type": "send", "ref": 1, "to": "someone", "extra": [1, 2]}
    before_ms = int(time.time() * 1000)
    await send(device.ws, frame)
    assert await recv(device.ws) == {"type": "ack", "ref": 1}
    after_ms = int(time.time() * 1000)
    [envelope] = chat.envelopes
    assert envelope["user_id"] == device.user_id
    assert envelope["device_id"] == device.device_id
    assert envelope["frame"] == frame  # as received, unknown fields included
    # when the gateway stops waiting: now + HANDLER_TIMEOUT_SECONDS (10), epoch ms
    assert type(envelope["deadline"]) is int
    assert before_ms + 10_000 <= envelope["deadline"] <= after_ms + 10_000


async def test_ping_and_auth_are_not_forwarded(
    server: Server, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    chat = FakeChat()
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    await assert_open(device.ws)
    await send(device.ws, auth_frame(fake_auth.token(device_id=device.device_id)))
    await recv(device.ws)
    assert chat.envelopes == []


async def test_one_frame_at_a_time(server: Server, connect_device: Connect) -> None:
    chat = FakeChat()
    chat.release = asyncio.Event()
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    await send(device.ws, {"type": "send", "ref": 1})
    await send(device.ws, {"type": "send", "ref": 2})
    await asyncio.sleep(0.2)
    assert [e["frame"]["ref"] for e in chat.envelopes] == [1]  # the second isn't read yet
    chat.release.set()
    assert await recv(device.ws) == {"type": "ack", "ref": 1}
    assert await recv(device.ws) == {"type": "ack", "ref": 2}


async def test_a_slow_handler_answers_unavailable(
    start_server: StartServer, connect_device: Connect
) -> None:
    server = await start_server(HANDLER_TIMEOUT_SECONDS="0.2")
    chat = FakeChat()
    chat.release = asyncio.Event()  # never set
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    await send(device.ws, {"type": "send", "ref": "r-1"})
    assert await recv(device.ws) == gateway_error("unavailable", ref="r-1")
    await assert_open(device.ws)


async def test_a_failing_handler_answers_unavailable(
    server: Server, connect_device: Connect
) -> None:
    chat = FakeChat()
    chat.fail = True
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    await send(device.ws, {"type": "send"})  # no ref: none in the answer
    assert await recv(device.ws) == gateway_error("unavailable")
    await assert_open(device.ws)


def a_send(payload: bytes) -> dict[str, Any]:
    return {
        "type": "send",
        "ref": 9,
        "conv_id": str(uuid.uuid4()),
        "msg_id": str(uuid.uuid7()),
        "created_at": int(time.time() * 1000),
        "payload_ver": 1,
        "payload": base64.b64encode(payload).decode(),
    }


async def test_a_send_without_cassandra_is_unavailable(
    server: Server, connect_device: Connect
) -> None:
    device = await connect_device(server)  # the test server's Cassandra never connects
    await send(device.ws, a_send(b"hi"))
    assert await recv(device.ws) == {
        "type": "error",
        "error": "unavailable",
        "ref": 9,
        "message": "storage unavailable",
    }


async def test_a_send_with_the_largest_payload_fits_the_default_frame_limit(
    server: Server, connect_device: Connect
) -> None:
    """A payload of 512 KiB of base64 (384 KiB decoded) fits MAX_FRAME_BYTES (520 KiB). It reaches
    the chat module, passes its checks and gets the storage answer (no Cassandra here)."""
    device = await connect_device(server)
    frame = a_send(b"x" * 384 * 1024)
    assert 512 * 1024 < len(json.dumps(frame)) < 513 * 1024
    await send(device.ws, frame)
    assert (await recv(device.ws, wait=10))["message"] == "storage unavailable"
    await send(device.ws, {"type": "ping", "padding": "x" * (515 * 1024)})
    assert await recv(device.ws, wait=10) == {"type": "pong"}


async def test_the_default_frame_limit_is_520_kib(server: Server, connect_device: Connect) -> None:
    device = await connect_device(server)
    await send(device.ws, {"type": "ping", "padding": "x" * (520 * 1024)})
    assert await recv(device.ws, wait=10) == gateway_error("frame_too_large")
    await send(device.ws, {"type": "ping", "padding": "x" * (521 * 1024)})  # above 520 + 1 KiB
    assert await frames_until_closed(device.ws) == ([], 1009)


async def test_create_conversation_is_forwarded(server: Server, connect_device: Connect) -> None:
    chat = FakeChat()
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    frame = {"type": "create_conversation", "ref": "c", "user_id": "u"}
    await send(device.ws, frame)
    assert await recv(device.ws) == {"type": "ack", "ref": "c"}
    assert chat.envelopes[0]["frame"] == frame


async def test_create_conversation_without_cassandra_is_unavailable(
    server: Server, connect_device: Connect
) -> None:
    device = await connect_device(server)  # the test server's Cassandra never connects
    await send(device.ws, {"type": "create_conversation", "ref": 1, "user_id": str(uuid.uuid7())})
    assert await recv(device.ws) == {
        "type": "error",
        "ref": 1,
        "error": "unavailable",
        "message": "storage unavailable",
    }


# ---- requests of unknown types (R7.5) ----


async def test_an_unknown_type_with_a_ref_gets_unknown_type(
    server: Server, connect_device: Connect
) -> None:
    chat = FakeChat()
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    await send(device.ws, {"type": "rename_chat", "ref": [1, "x"]})
    assert await recv(device.ws) == {
        "type": "error",
        "ref": [1, "x"],
        "error": "unknown_type",
        "message": "unknown frame type",
    }
    assert chat.envelopes == []  # not forwarded
    await assert_open(device.ws)


async def test_an_unknown_type_without_a_ref_is_ignored(
    server: Server, connect_device: Connect
) -> None:
    chat = FakeChat()
    server.gateway.backend = FakeBackend(chat.handle)
    device = await connect_device(server)
    await send(device.ws, {"type": "typing"})
    await assert_open(device.ws)  # the pong is the next frame: nothing was answered
    assert chat.envelopes == []


async def test_an_unknown_type_needs_no_valid_token(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth
) -> None:
    server = await start_server(TOKEN_LEEWAY_SECONDS="0", RENEWAL_GRACE_SECONDS="5")
    device_id = str(uuid.uuid7())
    device = await connect_device(
        server, device_id=device_id, token=fake_auth.token(device_id=device_id, ttl=1)
    )
    assert await recv(device.ws, wait=3) == {"type": "auth_required"}
    await send(device.ws, {"type": "nope", "ref": 1})
    assert (await recv(device.ws))["error"] == "unknown_type"  # not auth_required


async def test_a_handler_error_log_has_the_type_but_not_the_message(
    server: Server, connect_device: Connect
) -> None:
    import logging

    secret = "words-from-the-frame"

    async def leaky(envelope: dict[str, Any]) -> list[dict[str, Any]]:
        raise ValueError(f"cannot handle {secret}")

    server.gateway.backend = FakeBackend(leaky)
    records: list[logging.LogRecord] = []

    class Catch(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    catch = Catch()
    logger = logging.getLogger("chat_service.gateway.connection")
    logger.addHandler(catch)
    try:
        device = await connect_device(server)
        await send(device.ws, {"type": "send", "text": secret})
        assert await recv(device.ws) == gateway_error("unavailable")
    finally:
        logger.removeHandler(catch)
    [failed] = [r for r in records if r.getMessage() == "chat handler failed"]
    assert failed.__dict__["error"] == "ValueError"
    assert "in leaky" in failed.__dict__["where"]  # where it was raised
    assert failed.exc_info is None  # no traceback text (it would repeat the message)
    from chat_service.core.logging import JsonFormatter

    line = JsonFormatter("chat-service", "test").format(failed)
    assert secret not in line
