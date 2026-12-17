"""Token checks and the JWKS cache (gateway/tokens.py), without sockets or Redis."""

import time

import httpx
import pytest

from chat_service.gateway.tokens import Jwks, TokenRejected, TokenVerifier
from tests.conftest import JWKS_URL, FakeAuth, SigningKey


def make_verifier(
    auth: FakeAuth, *, cache: float = 300, refetch: float = 30, leeway: int = 30
) -> TokenVerifier:
    http = httpx.AsyncClient(transport=auth.transport())
    jwks = Jwks(http, JWKS_URL, cache_seconds=cache, refetch_min_seconds=refetch)
    return TokenVerifier(jwks, issuer="auth-service", leeway_seconds=leeway)


async def test_a_valid_token_gives_its_claims() -> None:
    auth = FakeAuth()
    token = auth.token(device_id="0190a4b2-0000-7000-8000-000000000001", ttl=900)
    claims = await make_verifier(auth).verify(token)
    assert claims.device_id == "0190a4b2-0000-7000-8000-000000000001"
    assert claims.expires_at - claims.issued_at == 900


async def test_keys_are_cached() -> None:
    auth = FakeAuth()
    verifier = make_verifier(auth)
    for _ in range(3):
        await verifier.verify(auth.token())
    assert auth.fetches == 1


async def test_an_unknown_kid_refetches_once_then_waits() -> None:
    auth = FakeAuth()
    verifier = make_verifier(auth, refetch=30)
    await verifier.verify(auth.token())
    rotated = SigningKey()
    auth.keys.append(rotated)  # a key rotation: auth publishes a new key
    # Within 30 s of the last fetch the kid can't be looked up yet...
    with pytest.raises(TokenRejected) as e:
        await verifier.verify(auth.token(key=rotated))
    assert e.value.kind == "invalid"
    assert auth.fetches == 1
    # ...a made-up kid neither.
    with pytest.raises(TokenRejected):
        await verifier.verify(auth.token(key=SigningKey()))
    assert auth.fetches == 1


async def test_an_unknown_kid_refetches_after_the_min_interval() -> None:
    auth = FakeAuth()
    verifier = make_verifier(auth, refetch=0.1)
    await verifier.verify(auth.token())
    rotated = SigningKey()
    auth.keys.append(rotated)
    time.sleep(0.15)  # noqa: ASYNC251 (a test: nothing else runs)
    await verifier.verify(auth.token(key=rotated))
    assert auth.fetches == 2


async def test_a_stale_cache_is_refreshed() -> None:
    auth = FakeAuth()
    verifier = make_verifier(auth, cache=0.1, refetch=0.1)
    await verifier.verify(auth.token())
    time.sleep(0.15)  # noqa: ASYNC251
    await verifier.verify(auth.token())
    assert auth.fetches == 2


async def test_a_cached_key_still_works_when_auth_is_down() -> None:
    auth = FakeAuth()
    verifier = make_verifier(auth, cache=0.1, refetch=0.1)
    await verifier.verify(auth.token())
    auth.up = False
    time.sleep(0.15)  # noqa: ASYNC251 (stale now)
    await verifier.verify(auth.token())  # usable cached key: accepted
    assert auth.fetches == 2


async def test_auth_down_and_no_key_is_unavailable() -> None:
    auth = FakeAuth(up=False)
    with pytest.raises(TokenRejected) as e:
        await make_verifier(auth).verify(auth.token())
    assert e.value.kind == "unavailable"


async def test_auth_down_and_an_uncached_kid_is_unavailable() -> None:
    auth = FakeAuth()
    verifier = make_verifier(auth, refetch=0.1)
    await verifier.verify(auth.token())
    auth.up = False
    time.sleep(0.15)  # noqa: ASYNC251
    with pytest.raises(TokenRejected) as e:
        await verifier.verify(auth.token(key=SigningKey()))  # maybe a new key we can't see
    assert e.value.kind == "unavailable"


async def test_expired_is_its_own_kind() -> None:
    auth = FakeAuth()
    with pytest.raises(TokenRejected) as e:
        await make_verifier(auth, leeway=0).verify(auth.token(issued_ago=1000, ttl=900))
    assert e.value.kind == "expired"


async def test_a_bad_jwks_document_counts_as_unreachable() -> None:
    def broken(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="not json")

    http = httpx.AsyncClient(transport=httpx.MockTransport(broken))
    verifier = TokenVerifier(
        Jwks(http, JWKS_URL, cache_seconds=300, refetch_min_seconds=30),
        issuer="auth-service",
        leeway_seconds=30,
    )
    with pytest.raises(TokenRejected) as e:
        await verifier.verify(FakeAuth().token())
    assert e.value.kind == "unavailable"
