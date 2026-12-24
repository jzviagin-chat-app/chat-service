"""Chat down (docs/GATEWAY.md R7.6): unavailable for CHAT_UNAVAILABLE_GRACE_SECONDS in a row closes
every socket with 1013 and refuses new ones; a shorter blip closes nothing; recovery accepts again
"""

import asyncio
from typing import Any

from prometheus_client import REGISTRY
from websockets.asyncio.client import connect

from tests.conftest import (
    Connect,
    FakeBackend,
    Server,
    StartServer,
    assert_open,
    eventually,
    frames_until_closed,
    gateway_error,
    needs_redis,
    recv,
    send,
)

pytestmark = needs_redis

GRACE = 0.3


async def _answer(envelope: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"type": "result", "ref": envelope["frame"].get("ref")}]


async def server_with_backend(start_server: StartServer) -> tuple[Server, FakeBackend]:
    server = await start_server(CHAT_UNAVAILABLE_GRACE_SECONDS=str(GRACE))
    backend = FakeBackend(_answer)
    server.gateway.backend = backend
    server.gateway.chat_round()
    return server, backend


def sample(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


async def test_a_short_blip_closes_nothing(
    start_server: StartServer, connect_device: Connect
) -> None:
    server, backend = await server_with_backend(start_server)
    device = await connect_device(server)
    backend.up = False
    server.gateway.chat_round()  # unavailable since now
    await asyncio.sleep(GRACE / 3)
    server.gateway.chat_round()  # still within the grace
    backend.up = True
    server.gateway.chat_round()  # back: the clock starts again
    backend.up = False
    server.gateway.chat_round()
    await asyncio.sleep(GRACE * 2 / 3)
    server.gateway.chat_round()  # 2/3 of the grace since the last start: not yet
    assert not server.gateway.chat_down
    await assert_open(device.ws)


async def test_down_after_the_grace_closes_every_socket_and_refuses_new_ones(
    start_server: StartServer, connect_device: Connect
) -> None:
    server, backend = await server_with_backend(start_server)
    first = await connect_device(server)
    second = await connect_device(server)
    waiting = await connect(server.url)  # not authenticated yet: closed too
    closes = sample("gateway_closes_total", code="1013")
    downs = sample("gateway_chat_downs_total")
    backend.up = False
    server.gateway.chat_round()
    await asyncio.sleep(GRACE + 0.05)
    server.gateway.chat_round()
    assert server.gateway.chat_down
    for ws in (first.ws, second.ws, waiting):
        assert await frames_until_closed(ws) == ([gateway_error("unavailable")], 1013)
    assert sample("gateway_chat_down") == 1
    assert sample("gateway_chat_downs_total") == downs + 1
    async with connect(server.url) as refused:  # refused at accept, before auth
        assert await frames_until_closed(refused) == ([gateway_error("unavailable")], 1013)

    async def counted() -> bool:
        return sample("gateway_closes_total", code="1013") >= closes + 4

    await eventually(counted)
    server.gateway.chat_round()  # still down: nothing more happens
    assert sample("gateway_chat_downs_total") == downs + 1


async def test_recovery_accepts_sockets_again(
    start_server: StartServer, connect_device: Connect
) -> None:
    server, backend = await server_with_backend(start_server)
    backend.up = False
    server.gateway.chat_round()
    await asyncio.sleep(GRACE + 0.05)
    server.gateway.chat_round()
    assert server.gateway.chat_down
    backend.up = True
    server.gateway.chat_round()  # one available check ends it
    assert not server.gateway.chat_down
    assert sample("gateway_chat_down") == 0
    device = await connect_device(server)
    await send(device.ws, {"type": "send", "ref": 5})
    assert await recv(device.ws) == {"type": "result", "ref": 5}


async def test_the_watch_runs_on_its_own(
    start_server: StartServer, connect_device: Connect
) -> None:
    server = await start_server(
        CHAT_UNAVAILABLE_GRACE_SECONDS="0.2", CHAT_CHECK_INTERVAL_SECONDS="0.05"
    )
    backend = FakeBackend(_answer)
    server.gateway.backend = backend
    device = await connect_device(server)
    backend.up = False

    async def down() -> bool:
        return server.gateway.chat_down

    await eventually(down)
    assert (await frames_until_closed(device.ws))[1] == 1013
    backend.up = True

    async def up() -> bool:
        return not server.gateway.chat_down

    await eventually(up)
