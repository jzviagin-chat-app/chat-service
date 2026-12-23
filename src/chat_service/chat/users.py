"""Other users, as auth-service knows them: its internal user check (ARCHITECTURE.md §5.4).

GET {AUTH_INTERNAL_URL}/internal/users/{user_id}, header X-Internal-Token:
  200 {"user_id": ..., "status": "active" | "blocked"}   (more statuses later, e.g. "deleted")
  404 {"error": "unknown_user", ...}
  401 / 422 / 429 / 5xx: our problem or auth's, never the user's
"""

import enum
import logging
import uuid

import httpx
from opentelemetry import trace

from chat_service.core.metrics import CHAT_USER_CHECKS

log = logging.getLogger(__name__)


class UserStatus(enum.Enum):
    ACTIVE = "active"
    BLOCKED = "blocked"
    OTHER = "other"  # another status auth reports (e.g. a future "deleted")
    UNKNOWN = "unknown"  # no such user


class UsersUnavailable(Exception):
    """The check failed (auth-service unreachable, slow, refusing us, or an unexpected answer):
    nothing is known about the user."""


class AuthUsers:
    def __init__(
        self,
        http: httpx.AsyncClient,
        base_url: str,
        token: str,
        tracer: trace.Tracer | None = None,
    ) -> None:
        self._http = http  # its timeout is AUTH_INTERNAL_TIMEOUT_SECONDS (main.py)
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._tracer = tracer or trace.NoOpTracer()

    async def status(self, user_id: uuid.UUID) -> UserStatus:
        """ACTIVE, BLOCKED or UNKNOWN; raises UsersUnavailable for anything else. No retry."""
        with self._tracer.start_as_current_span("auth.user_check", kind=trace.SpanKind.CLIENT):
            try:
                status = await self._ask(user_id)
            except UsersUnavailable:
                CHAT_USER_CHECKS.labels("error").inc()
                raise
            CHAT_USER_CHECKS.labels(status.value).inc()
            return status

    async def _ask(self, user_id: uuid.UUID) -> UserStatus:
        try:
            response = await self._http.get(
                f"{self._base_url}/internal/users/{user_id}",
                headers={"X-Internal-Token": self._token},
            )
        except httpx.HTTPError as e:  # timeouts and network errors
            log.warning("user check failed", extra={"error": type(e).__name__})
            raise UsersUnavailable from e
        body = _json_object(response)
        if response.status_code == 404 and body.get("error") == "unknown_user":
            return UserStatus.UNKNOWN
        status = body.get("status")
        if response.status_code == 200 and isinstance(status, str):
            if status == UserStatus.ACTIVE.value:
                return UserStatus.ACTIVE
            if status == UserStatus.BLOCKED.value:
                return UserStatus.BLOCKED
            return UserStatus.OTHER
        # 401 (wrong password), 429, 5xx, a 404 from a wrong URL, a 200 without a status.
        log.warning("user check failed", extra={"status_code": response.status_code})
        raise UsersUnavailable(f"auth-service answered {response.status_code}")


def _json_object(response: httpx.Response) -> dict[str, object]:
    """The body as a JSON object, or {} when it isn't one."""
    try:
        body = response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}
