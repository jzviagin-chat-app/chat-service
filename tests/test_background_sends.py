"""The loops never wait on a phone (docs/GATEWAY.md R2.5): their sends run in tasks of their own,
dropped after BACKGROUND_SEND_TIMEOUT_SECONDS; sends to a closed socket never raise."""

import asyncio
import json
import logging
import time

import pytest
from redis.asyncio import Redis
from websockets.exceptions import ConnectionClosed

from chat_service.gateway.connection import DeviceSocket
from tests.conftest import (
    Connect,
    Device,
    Server,
    StartServer,
    enter_outage,
    eventually,
    needs_redis,
    recv,
)

pytestmark = needs_redis


def stick(server: Server, device: Device) -> tuple[DeviceSocket, asyncio.Event]:
    """Make the gateway's sends to this device hang, like a phone that stopped reading (its TCP
    buffer is full). Returns the socket and an event that tells when a send started hanging."""
    sock = server.gateway.sockets[device.device_id]
    started = asyncio.Event()

    async def send_text(data: str) -> None:
        started.set()
        await asyncio.Event().wait()  # never completes

    sock._ws.send_text = send_text  # type: ignore[method-assign]
    return sock, started


async def closed_by_server(device: Device, wait: float = 3.0) -> bool:
    try:
        while True:
            await recv(device.ws, wait)
    except ConnectionClosed:
        return True


async def test_a_stuck_socket_doesnt_hold_up_the_loops_and_is_dropped(
    start_server: StartServer, connect_device: Connect, redis: Redis
) -> None:
    server = await start_server(BACKGROUND_SEND_TIMEOUT_SECONDS="0.5")
    gateway = server.gateway
    stuck = await connect_device(server)
    other = await connect_device(server)
    sock, started = stick(server, stuck)

    # The listener: a close_device for the stuck device, then one for the other device.
    name = f"gateway:{gateway.gateway_id}"
    await redis.publish(name, json.dumps({"type": "close_device", "device_id": stuck.device_id}))
    await redis.publish(name, json.dumps({"type": "close_device", "device_id": other.device_id}))
    await asyncio.wait_for(started.wait(), 2)
    assert await closed_by_server(other, wait=1)  # handled while the stuck send still hangs

    # The heartbeat (ending outage mode sends resync) and the sweep return at once.
    await enter_outage(gateway, redis)
    began = time.monotonic()
    await gateway.heartbeat_round()
    await redis.set(f"revoked:device:{stuck.device_id}", "1")
    await gateway.revoked_round()
    assert time.monotonic() - began < 1.0
    assert not gateway.outage

    # After the timeout the stuck socket is dropped: the gateway forgets it.
    async def dropped() -> bool:
        return stuck.device_id not in gateway.sockets

    await eventually(dropped)
    assert sock.close_code == 4004  # the sign-out that was under way keeps its code
    assert await closed_by_server(stuck)


async def test_a_stuck_resync_drops_the_socket_after_the_timeout(
    start_server: StartServer, connect_device: Connect, redis: Redis
) -> None:
    server = await start_server(BACKGROUND_SEND_TIMEOUT_SECONDS="0.3")
    gateway = server.gateway
    device = await connect_device(server)
    sock, started = stick(server, device)
    await enter_outage(gateway, redis)
    await gateway.heartbeat_round()  # ends outage mode; the resync hangs
    await asyncio.wait_for(started.wait(), 2)
    assert await closed_by_server(device)
    assert sock.close_code == 1013


async def test_sends_still_running_are_cancelled_on_stop(
    start_server: StartServer, connect_device: Connect, redis: Redis
) -> None:
    server = await start_server(BACKGROUND_SEND_TIMEOUT_SECONDS="60")
    gateway = server.gateway
    device = await connect_device(server)
    _, started = stick(server, device)
    await enter_outage(gateway, redis)
    await gateway.heartbeat_round()
    await asyncio.wait_for(started.wait(), 2)
    [task] = gateway._socket_tasks
    began = time.monotonic()
    await server.stop()
    assert time.monotonic() - began < 5  # not the 60 s timeout
    assert task.cancelled()
    assert gateway._socket_tasks == set()


async def test_a_send_to_a_closed_socket_is_logged_not_raised(
    server: Server, connect_device: Connect, caplog: pytest.LogCaptureFixture
) -> None:
    device = await connect_device(server)
    sock = server.gateway.sockets[device.device_id]
    await device.ws.close()

    async def gone() -> bool:
        return device.device_id not in server.gateway.sockets

    await eventually(gone)
    with caplog.at_level(logging.DEBUG, logger="chat_service.gateway.connection"):
        await sock._send_now({"type": "resync"})  # past the closing check: a real send
        sock._closing = False
        await sock.close(4004)
    messages = [r.getMessage() for r in caplog.records]
    assert "send to a closed socket" in messages
    assert "close of a closed socket" in messages
