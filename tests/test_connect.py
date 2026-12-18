"""Connect and auth (docs/GATEWAY.md R1)."""

import asyncio
import uuid
from typing import Any

import pytest
from redis.asyncio import Redis
from websockets.asyncio.client import connect

from tests.conftest import (
    Connect,
    FakeAuth,
    Server,
    SigningKey,
    StartServer,
    assert_open,
    auth_frame,
    eventually,
    frames_until_closed,
    needs_redis,
    recv,
    send,
)

pytestmark = needs_redis


async def test_auth_ok_and_conn_key(server: Server, connect_device: Connect, redis: Redis) -> None:
    device = await connect_device(server)
    assert device.exp > 0
    assert await redis.get(f"conn:{device.device_id}") == server.gateway.gateway_id
    assert 0 < await redis.ttl(f"conn:{device.device_id}") <= 90
    await assert_open(device.ws)


async def test_auth_ok_carries_the_token_exp(server: Server, fake_auth: FakeAuth) -> None:
    token = fake_auth.token(ttl=600)
    async with connect(server.url) as ws:
        await send(ws, auth_frame(token, extra_field="ignored"))  # unknown fields are ignored
        ok = await recv(ws)
    assert ok["type"] == "auth_ok"
    import jwt

    assert ok["exp"] == jwt.decode(token, options={"verify_signature": False})["exp"]


async def test_no_auth_in_time_closes_4001(start_server: StartServer) -> None:
    server = await start_server(AUTH_TIMEOUT_SECONDS="0.3")
    async with connect(server.url) as ws:
        frames, code = await frames_until_closed(ws)
    assert frames == [{"type": "error", "error": "auth_timeout"}]
    assert code == 4001


async def test_other_frames_before_auth_are_ignored(
    start_server: StartServer, fake_auth: FakeAuth
) -> None:
    server = await start_server(AUTH_TIMEOUT_SECONDS="0.5")
    async with connect(server.url) as ws:
        await send(ws, {"type": "ping"})
        await send(ws, {"type": "send", "ref": 1})
        await send(ws, auth_frame(fake_auth.token()))
        assert (await recv(ws))["type"] == "auth_ok"  # the first answer: nothing came before
        await asyncio.sleep(0.6)  # past the auth timeout: the timer stopped at auth
        await assert_open(ws)


async def test_the_auth_timer_keeps_running_while_other_frames_arrive(
    start_server: StartServer,
) -> None:
    server = await start_server(AUTH_TIMEOUT_SECONDS="0.4")
    async with connect(server.url) as ws:
        for _ in range(5):
            await send(ws, {"type": "ping"})
            await asyncio.sleep(0.05)
        frames, code = await frames_until_closed(ws)
    assert frames == [{"type": "error", "error": "auth_timeout"}]
    assert code == 4001


@pytest.mark.parametrize("version", [2, 0, "1", True, None])
async def test_unsupported_protocol_closes_4005(
    server: Server, fake_auth: FakeAuth, version: object
) -> None:
    frame = auth_frame(fake_auth.token())
    if version is None:
        del frame["protocol"]
    else:
        frame["protocol"] = version
    async with connect(server.url) as ws:
        await send(ws, frame)
        frames, code = await frames_until_closed(ws)
    assert frames == [{"type": "upgrade_required", "min_protocol": 1}]
    assert code == 4005


def _bad_tokens(auth: FakeAuth) -> dict[str, object]:
    import jwt

    stranger = SigningKey()
    return {
        "not a jwt": "abc.def",
        "no token": None,
        "a number": 42,
        "wrong issuer": auth.token(iss="someone-else"),
        "unknown key": auth.token(key=stranger),
        "no jti": auth.token(drop=("jti",)),
        "no did": auth.token(drop=("did",)),
        "no iat": auth.token(drop=("iat",)),
        "did not a uuid": auth.token(did="device-1"),
        "HS256": jwt.encode(
            {"iss": "auth-service", "sub": str(uuid.uuid7()), "did": str(uuid.uuid7())},
            "secret-key-long-enough-for-hmac-sha256!",
            algorithm="HS256",
            headers={"kid": auth.key.kid},
        ),
    }


@pytest.mark.parametrize(
    "case",
    [
        "not a jwt",
        "no token",
        "a number",
        "wrong issuer",
        "unknown key",
        "no jti",
        "no did",
        "no iat",
        "did not a uuid",
        "HS256",
    ],
)
async def test_bad_tokens_close_4002(server: Server, fake_auth: FakeAuth, case: str) -> None:
    token = _bad_tokens(fake_auth)[case]
    async with connect(server.url) as ws:
        await send(ws, {"type": "auth", "token": token, "protocol": 1})
        frames, code = await frames_until_closed(ws)
    assert frames == [{"type": "error", "error": "invalid_token"}]
    assert code == 4002


async def test_expired_token_closes_4003(start_server: StartServer, fake_auth: FakeAuth) -> None:
    server = await start_server(TOKEN_LEEWAY_SECONDS="30")
    token = fake_auth.token(issued_ago=1000, ttl=900)  # expired 100 s ago: beyond the leeway
    async with connect(server.url) as ws:
        await send(ws, auth_frame(token))
        frames, code = await frames_until_closed(ws)
    assert frames == [{"type": "error", "error": "token_expired"}]
    assert code == 4003


async def test_a_token_within_the_leeway_is_accepted(
    start_server: StartServer, fake_auth: FakeAuth
) -> None:
    server = await start_server(TOKEN_LEEWAY_SECONDS="30")
    token = fake_auth.token(issued_ago=910, ttl=900)  # expired 10 s ago
    async with connect(server.url) as ws:
        await send(ws, auth_frame(token))
        assert (await recv(ws))["type"] == "auth_ok"


async def test_jwks_unreachable_closes_1013(server: Server, fake_auth: FakeAuth) -> None:
    fake_auth.up = False
    async with connect(server.url) as ws:
        await send(ws, auth_frame(fake_auth.token()))
        frames, code = await frames_until_closed(ws)
    assert frames == [{"type": "error", "error": "unavailable"}]
    assert code == 1013


async def test_revoked_device_is_signed_out_at_connect(
    server: Server, fake_auth: FakeAuth, redis: Redis
) -> None:
    device_id = str(uuid.uuid7())
    await redis.set(f"revoked:device:{device_id}", "1")
    async with connect(server.url) as ws:
        await send(ws, auth_frame(fake_auth.token(device_id=device_id)))
        frames, code = await frames_until_closed(ws)
    assert frames == [{"type": "signed_out"}]
    assert code == 4004

    async def released() -> bool:  # compare-and-delete in the cleanup, after the close is sent
        return await redis.get(f"conn:{device_id}") is None

    await eventually(released)


async def test_conn_is_written_before_the_revoked_check(
    server: Server, fake_auth: FakeAuth, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ARCHITECTURE §5.1: write conn: first, read revoked second."""
    seen: list[str | None] = []
    registry = server.gateway.registry
    original = registry.check_revoked
    device_id = str(uuid.uuid7())

    async def spy(did: str) -> Any:
        seen.append(await redis.get(f"conn:{did}"))
        return await original(did)

    monkeypatch.setattr(registry, "check_revoked", spy)
    async with connect(server.url) as ws:
        await send(ws, auth_frame(fake_auth.token(device_id=device_id)))
        assert (await recv(ws))["type"] == "auth_ok"
    assert seen == [server.gateway.gateway_id]


async def test_same_device_again_replaces_the_old_socket(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    first = await connect_device(server)
    second = await connect_device(server, device_id=first.device_id)
    frames, code = await frames_until_closed(first.ws)
    assert frames == [{"type": "error", "error": "replaced"}]
    assert code == 4006
    await asyncio.sleep(0.1)  # the old socket's cleanup has run
    # The old socket's cleanup must not delete the key the new socket owns.
    assert await redis.get(f"conn:{first.device_id}") == server.gateway.gateway_id
    await assert_open(second.ws)


async def test_too_many_unauthenticated_sockets_are_refused_with_1013(
    start_server: StartServer, fake_auth: FakeAuth
) -> None:
    server = await start_server(MAX_UNAUTHENTICATED="2")
    async with connect(server.url) as a, connect(server.url) as b:
        await asyncio.sleep(0.1)
        async with connect(server.url) as c:
            frames, code = await frames_until_closed(c)
        assert (frames, code) == ([], 1013)
        # Once one of them authenticates, there is room again.
        await send(a, auth_frame(fake_auth.token()))
        assert (await recv(a))["type"] == "auth_ok"
        async with connect(server.url) as d:
            await send(d, auth_frame(fake_auth.token()))
            assert (await recv(d))["type"] == "auth_ok"
        del b


async def test_a_dropped_socket_runs_the_cleanup(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    """No close frame (a dead network, or uvicorn's ping timeout): the normal disconnect cleanup
    still removes conn: (docs/GATEWAY.md §6)."""
    from tests.conftest import eventually

    device = await connect_device(server)
    device.ws.transport.abort()  # drop the TCP connection without a WebSocket close frame

    async def released() -> bool:
        return await redis.get(f"conn:{device.device_id}") is None

    await eventually(released)
    assert device.device_id not in server.gateway.sockets


async def test_closing_removes_conn_with_compare_and_delete(
    server: Server, connect_device: Connect, redis: Redis
) -> None:
    mine = await connect_device(server)
    other = await connect_device(server)
    # Another gateway took `other` meanwhile: its key must survive our socket closing.
    await redis.set(f"conn:{other.device_id}", "another-gateway")
    await mine.ws.close()
    await other.ws.close()

    async def both_cleaned() -> bool:
        return not server.gateway.sockets

    from tests.conftest import eventually

    await eventually(both_cleaned)
    assert await redis.get(f"conn:{mine.device_id}") is None
    assert await redis.get(f"conn:{other.device_id}") == "another-gateway"
