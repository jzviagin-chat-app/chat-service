"""Checking access tokens from auth-service (ARCHITECTURE.md §5.1).

A token is a JWT signed with Ed25519 ("EdDSA"). auth-service publishes its public keys at
/auth/.well-known/jwks.json; we fetch them, cache them, and verify every token locally (no call to
auth-service per token). Each token's header names its key (`kid`).

Rules (the same as auth-service's own check):
- the algorithm is fixed to EdDSA and the key comes from *our* cached JWKS, so a token can't pick
  its own algorithm (the classic `alg: none` / HS256 tricks) or bring its own key;
- iss = "auth-service"; sub, did, iat, exp, jti required; sub and did are UUIDs; 30 s leeway.

JWKS cache: 300 s (auth sends max-age=300). An unknown kid (a key rotation) refetches at once, but
fetches are rate-limited to one per 30 s per pod, so a flood of tokens with made-up kids can't turn
into a flood of requests to auth-service. If a fetch fails, keys already cached keep working.
"""

import asyncio
import base64
import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any, Literal

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from chat_service.core.metrics import JWKS_FETCHES

log = logging.getLogger(__name__)

ALGORITHM = "EdDSA"
_REQUIRED_CLAIMS = ["iss", "sub", "did", "iat", "exp", "jti"]


@dataclass(frozen=True)
class Claims:
    user_id: str  # sub
    device_id: str  # did
    issued_at: int  # iat, unix seconds
    expires_at: int  # exp, unix seconds


class TokenRejected(Exception):
    """The token can't be used. `kind` picks the answer to the app:
    invalid -> 4002, expired -> 4003, unavailable (JWKS unreachable, key unknown) -> 1013.
    `detail` says why (an error type or a short fixed text, never the token): dev messages only
    (docs/GATEWAY.md §1, error details)."""

    def __init__(self, kind: Literal["invalid", "expired", "unavailable"], detail: str) -> None:
        super().__init__(kind)
        self.kind = kind
        self.detail = detail


class JwksUnavailable(Exception):
    """The JWKS couldn't be fetched and the key isn't cached."""


def _jwk_to_key(jwk: dict[str, Any]) -> Ed25519PublicKey | None:
    """An Ed25519 JWK (RFC 8037: kty OKP, crv Ed25519, x = the 32 raw bytes, base64url)."""
    if jwk.get("kty") != "OKP" or jwk.get("crv") != "Ed25519" or not isinstance(jwk.get("x"), str):
        return None
    x: str = jwk["x"]
    try:
        raw = base64.urlsafe_b64decode(x + "=" * (-len(x) % 4))
        return Ed25519PublicKey.from_public_bytes(raw)
    except ValueError:
        return None


class Jwks:
    """auth-service's public keys by kid, fetched over HTTP and cached."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        url: str,
        *,
        cache_seconds: float,
        refetch_min_seconds: float,
    ) -> None:
        self._http = http
        self._url = url
        self._cache_seconds = cache_seconds
        self._refetch_min_seconds = refetch_min_seconds
        self._keys: dict[str, Ed25519PublicKey] = {}
        self._fetched_at: float | None = None  # last successful fetch (monotonic clock)
        self._attempted_at: float | None = None  # last fetch attempt, successful or not
        self._last_fetch_ok = False
        self._lock = asyncio.Lock()  # one fetch at a time, the others wait for its result

    async def key(self, kid: str) -> Ed25519PublicKey | None:
        """The key for `kid`; None = unknown kid. Raises JwksUnavailable when the JWKS can't be
        fetched and the kid isn't cached."""
        if self._is_fresh() and kid in self._keys:
            return self._keys[kid]
        async with self._lock:
            # Another task may have fetched while we waited for the lock.
            if not (self._is_fresh() and kid in self._keys) and self._may_fetch():
                await self._fetch()
            if kid in self._keys:
                return self._keys[kid]  # possibly from a stale cache: better than refusing
            if not self._last_fetch_ok:
                raise JwksUnavailable  # auth unreachable: the kid may be a new key we can't see
            return None  # the latest JWKS doesn't have it

    def _is_fresh(self) -> bool:
        return (
            self._fetched_at is not None
            and time.monotonic() - self._fetched_at < self._cache_seconds
        )

    def _may_fetch(self) -> bool:
        return (
            self._attempted_at is None
            or time.monotonic() - self._attempted_at >= self._refetch_min_seconds
        )

    async def _fetch(self) -> None:
        self._attempted_at = time.monotonic()
        try:
            response = await self._http.get(self._url)
            response.raise_for_status()
            document = response.json()
            keys = {
                jwk["kid"]: key
                for jwk in document["keys"]
                if isinstance(jwk, dict)
                and isinstance(jwk.get("kid"), str)
                and (key := _jwk_to_key(jwk)) is not None
            }
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as e:
            JWKS_FETCHES.labels("error").inc()
            log.warning("jwks fetch failed", extra={"error": type(e).__name__})
            self._last_fetch_ok = False
            return
        JWKS_FETCHES.labels("ok").inc()
        self._keys = keys
        self._fetched_at = time.monotonic()
        self._last_fetch_ok = True


class TokenVerifier:
    def __init__(self, jwks: Jwks, *, issuer: str, leeway_seconds: int) -> None:
        self._jwks = jwks
        self._issuer = issuer
        self._leeway = leeway_seconds

    async def verify(self, token: object) -> Claims:
        """The token's claims, or TokenRejected. Never logs the token."""
        if not isinstance(token, str) or not token:
            raise TokenRejected("invalid", "no token")
        try:
            header = jwt.get_unverified_header(token)
        except jwt.InvalidTokenError as e:
            raise TokenRejected("invalid", type(e).__name__) from None
        kid = header.get("kid")
        if header.get("alg") != ALGORITHM or not isinstance(kid, str):
            raise TokenRejected("invalid", "wrong alg or no kid")
        try:
            key = await self._jwks.key(kid)
        except JwksUnavailable:
            raise TokenRejected("unavailable", "JWKS unreachable") from None
        if key is None:
            raise TokenRejected("invalid", "unknown kid")
        try:
            claims = jwt.decode(
                token,
                key,
                algorithms=[ALGORITHM],
                issuer=self._issuer,
                leeway=self._leeway,
                options={"require": _REQUIRED_CLAIMS},
            )
            return Claims(
                user_id=str(uuid.UUID(claims["sub"])),
                device_id=str(uuid.UUID(claims["did"])),
                issued_at=int(claims["iat"]),
                expires_at=int(claims["exp"]),
            )
        except jwt.ExpiredSignatureError as e:
            raise TokenRejected("expired", type(e).__name__) from None
        except (jwt.InvalidTokenError, ValueError, TypeError, AttributeError) as e:
            raise TokenRejected("invalid", type(e).__name__) from None
