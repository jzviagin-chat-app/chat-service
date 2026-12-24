"""Error details (docs/GATEWAY.md §1 and docs/CHAT.md §1): every error about a parsed frame carries
the frame's `trace_id`; with ENVIRONMENT=dev its message also says the exact cause."""

import asyncio
import uuid
from typing import Any

from websockets.asyncio.client import connect

from tests.conftest import (
    Connect,
    FakeAuth,
    FakeBackend,
    Server,
    StartServer,
    auth_frame,
    frames_until_closed,
    gateway_error,
    needs_redis,
    recv,
    send,
)

pytestmark = needs_redis

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
TRACEPARENT = f"00-{TRACE_ID}-00f067aa0ba902b7-01"


async def never_answers(envelope: dict[str, Any]) -> list[dict[str, Any]]:
    await asyncio.Event().wait()
    return []


async def fails(envelope: dict[str, Any]) -> list[dict[str, Any]]:
    raise LookupError("a message that could quote the frame")


# ---- trace_id (tracing is off in the tests: the app's own traceparent gives it) ----


async def test_unknown_type_carries_the_trace_id(server: Server, connect_device: Connect) -> None:
    device = await connect_device(server)
    await send(device.ws, {"type": "rename_chat", "ref": 1, "traceparent": TRACEPARENT})
    assert await recv(device.ws) == gateway_error("unknown_type", ref=1, trace_id=TRACE_ID)


async def test_a_refused_token_carries_the_trace_id(server: Server) -> None:
    async with connect(server.url) as ws:
        await send(ws, auth_frame("not a jwt", traceparent=TRACEPARENT))
        frames, code = await frames_until_closed(ws)
    assert frames == [gateway_error("invalid_token", trace_id=TRACE_ID)]
    assert code == 4002


async def test_a_backend_failure_carries_the_trace_id(
    server: Server, connect_device: Connect
) -> None:
    server.gateway.backend = FakeBackend(fails)
    device = await connect_device(server)
    await send(device.ws, {"type": "send", "ref": 2, "traceparent": TRACEPARENT})
    assert await recv(device.ws) == gateway_error("unavailable", ref=2, trace_id=TRACE_ID)


async def test_a_chat_module_error_carries_the_trace_id(
    server: Server, connect_device: Connect
) -> None:
    device = await connect_device(server)  # the test server's Cassandra never connects
    request = {"type": "create_conversation", "ref": 3, "user_id": str(uuid.uuid7())}
    await send(device.ws, {**request, "traceparent": TRACEPARENT})
    assert await recv(device.ws) == {
        "type": "error",
        "ref": 3,
        "error": "unavailable",
        "message": "storage unavailable",
        "trace_id": TRACE_ID,
    }


async def test_no_traceparent_no_trace_id_when_tracing_is_off(
    server: Server, connect_device: Connect
) -> None:
    device = await connect_device(server)
    await send(device.ws, {"type": "rename_chat", "ref": 1})
    assert await recv(device.ws) == gateway_error("unknown_type", ref=1)


async def test_a_refusal_before_parsing_has_no_trace_id(
    server: Server, connect_device: Connect
) -> None:
    device = await connect_device(server)
    await device.ws.send("not json")
    assert await recv(device.ws) == gateway_error("bad_frame")


# ---- dev causes ----


async def test_prod_messages_have_no_cause(server: Server, connect_device: Connect) -> None:
    server.gateway.backend = FakeBackend(fails)
    device = await connect_device(server)
    await send(device.ws, {"type": "send", "ref": 1})
    assert (await recv(device.ws))["message"] == "try again later"


async def test_dev_names_the_token_error(start_server: StartServer, fake_auth: FakeAuth) -> None:
    server = await start_server(ENVIRONMENT="dev")
    async with connect(server.url) as ws:
        await send(ws, auth_frame("not a jwt"))
        frames, _ = await frames_until_closed(ws)
    assert frames[0]["message"] == "the token is not valid: DecodeError"
    expired = fake_auth.token(issued_ago=1000, ttl=900)
    async with connect(server.url) as ws:
        await send(ws, auth_frame(expired))
        frames, _ = await frames_until_closed(ws)
    assert frames[0]["message"] == "the token expired: ExpiredSignatureError"


async def test_dev_names_a_backend_timeout(
    start_server: StartServer, connect_device: Connect
) -> None:
    server = await start_server(ENVIRONMENT="dev", HANDLER_TIMEOUT_SECONDS="0.2")
    server.gateway.backend = FakeBackend(never_answers)
    device = await connect_device(server)
    await send(device.ws, {"type": "send", "ref": 1})
    assert (await recv(device.ws))["message"] == "try again later: chat backend timed out"


async def test_dev_names_the_backend_error_type_only(
    start_server: StartServer, connect_device: Connect
) -> None:
    server = await start_server(ENVIRONMENT="dev")
    server.gateway.backend = FakeBackend(fails)
    device = await connect_device(server)
    await send(device.ws, {"type": "send", "ref": 1})
    assert (await recv(device.ws))["message"] == "try again later: LookupError"


async def test_dev_names_the_storage_cause(
    start_server: StartServer, connect_device: Connect
) -> None:
    server = await start_server(ENVIRONMENT="dev")
    device = await connect_device(server)
    await send(device.ws, {"type": "create_conversation", "ref": 1, "user_id": str(uuid.uuid7())})
    reply = await recv(device.ws)
    assert reply["message"] == "storage unavailable: cassandra is not available"
