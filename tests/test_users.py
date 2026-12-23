"""auth-service's internal user check (chat/users.py, docs/CHAT.md R3.3)."""

import uuid

import httpx
import pytest

from chat_service.chat.users import AuthUsers, UserStatus, UsersUnavailable

USER = uuid.UUID("0193f0a2-7b3c-7d4e-8f50-6a7b8c9d0e1f")


def users_answering(answer: httpx.Response | Exception) -> tuple[AuthUsers, list[httpx.Request]]:
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if isinstance(answer, Exception):
            raise answer
        return answer

    http = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    return AuthUsers(http, "http://auth.test:8000/", "the-password"), requests


async def test_the_request() -> None:
    users, requests = users_answering(
        httpx.Response(200, json={"user_id": str(USER), "status": "active"})
    )
    assert await users.status(USER) == UserStatus.ACTIVE
    [request] = requests
    assert request.method == "GET"
    assert str(request.url) == f"http://auth.test:8000/internal/users/{USER}"
    assert request.headers["X-Internal-Token"] == "the-password"


async def test_blocked() -> None:
    users, _ = users_answering(
        httpx.Response(200, json={"user_id": str(USER), "status": "blocked"})
    )
    assert await users.status(USER) == UserStatus.BLOCKED


@pytest.mark.parametrize("status", ["deleted", "suspended", ""])
async def test_any_other_status(status: str) -> None:
    users, _ = users_answering(httpx.Response(200, json={"user_id": str(USER), "status": status}))
    assert await users.status(USER) == UserStatus.OTHER


async def test_unknown() -> None:
    users, _ = users_answering(
        httpx.Response(404, json={"error": "unknown_user", "message": "no such user"})
    )
    assert await users.status(USER) == UserStatus.UNKNOWN


@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(401, json={"error": "unauthorized"}),
        httpx.Response(429, json={"error": "rate_limited", "retry_after_seconds": 1}),
        httpx.Response(500, text="oops"),
        httpx.Response(503, json={"error": "unavailable"}),
        httpx.Response(404, json={"detail": "Not Found"}),  # a wrong URL, not an unknown user
        httpx.Response(200, json={"user_id": str(USER)}),  # no status
        httpx.Response(200, json={"user_id": str(USER), "status": 3}),
        httpx.Response(200, text="not json"),
        httpx.Response(200, json=["a", "list"]),
        httpx.ReadTimeout("slow"),
        httpx.ConnectError("refused"),
    ],
)
async def test_anything_else_is_unavailable(answer: httpx.Response | Exception) -> None:
    users, _ = users_answering(answer)
    with pytest.raises(UsersUnavailable):
        await users.status(USER)
