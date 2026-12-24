"""auth-service's internal user check (chat/users.py, docs/CHAT.md R3.3)."""

import uuid

import httpx
import pytest

from chat_service.chat.users import AuthUsers, UserCheck, UserStatus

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
    assert await users.status(USER) == UserCheck(UserStatus.ACTIVE)
    [request] = requests
    assert request.method == "GET"
    assert str(request.url) == f"http://auth.test:8000/internal/users/{USER}"
    assert request.headers["X-Internal-Token"] == "the-password"


async def test_blocked() -> None:
    users, _ = users_answering(
        httpx.Response(200, json={"user_id": str(USER), "status": "blocked"})
    )
    assert await users.status(USER) == UserCheck(UserStatus.BLOCKED)


@pytest.mark.parametrize("status", ["deleted", "suspended", ""])
async def test_any_other_status(status: str) -> None:
    users, _ = users_answering(httpx.Response(200, json={"user_id": str(USER), "status": status}))
    assert await users.status(USER) == UserCheck(UserStatus.OTHER)


async def test_unknown() -> None:
    users, _ = users_answering(
        httpx.Response(404, json={"error": "unknown_user", "message": "no such user"})
    )
    assert await users.status(USER) == UserCheck(UserStatus.UNKNOWN)


@pytest.mark.parametrize(
    ("answer", "failure"),
    [
        (httpx.Response(401, json={"error": "unauthorized"}), "auth-service answered 401"),
        (
            httpx.Response(429, json={"error": "rate_limited", "retry_after_seconds": 1}),
            "auth-service answered 429",
        ),
        (httpx.Response(500, text="oops"), "auth-service answered 500"),
        (httpx.Response(503, json={"error": "unavailable"}), "auth-service answered 503"),
        # a wrong URL, not an unknown user
        (httpx.Response(404, json={"detail": "Not Found"}), "auth-service answered 404"),
        (
            httpx.Response(200, json={"user_id": str(USER)}),
            "auth-service answered 200 without a status",
        ),
        (
            httpx.Response(200, json={"user_id": str(USER), "status": 3}),
            "auth-service answered 200 without a status",
        ),
        (httpx.Response(200, text="not json"), "auth-service answered 200 without a status"),
        (httpx.Response(200, json=["a", "list"]), "auth-service answered 200 without a status"),
        (httpx.ReadTimeout("slow"), "ReadTimeout"),
        (httpx.ConnectError("refused"), "ConnectError"),
    ],
)
async def test_anything_else_is_a_failed_check(
    answer: httpx.Response | Exception, failure: str
) -> None:
    users, _ = users_answering(answer)
    assert await users.status(USER) == UserCheck(UserStatus.CHECK_FAILED, failure)


async def test_the_outcomes_are_counted() -> None:
    from prometheus_client import REGISTRY

    def count(outcome: str) -> float:
        return REGISTRY.get_sample_value("chat_user_checks_total", {"outcome": outcome}) or 0.0

    failed, active = count("check_failed"), count("active")
    users, _ = users_answering(httpx.Response(401, json={"error": "unauthorized"}))
    await users.status(USER)
    users, _ = users_answering(httpx.Response(200, json={"status": "active"}))
    await users.status(USER)
    assert (count("check_failed"), count("active")) == (failed + 1, active + 1)
