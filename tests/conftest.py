"""Shared test fixtures (like jest's setup files)."""

from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
from fastapi import FastAPI
from httpx2 import ASGITransport, AsyncClient

from chat_service.config import get_settings


@pytest.fixture
def settings_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[pytest.MonkeyPatch]:
    """Settings read only from the environment (run where there is no .env file), re-read for each
    test. Tests set env vars on the returned monkeypatch; every change is undone afterwards."""
    monkeypatch.chdir(tmp_path)
    for name in ("ENVIRONMENT", "LOG_LEVEL", "POD_NAME", "INSTANCE"):
        monkeypatch.delenv(name, raising=False)
    get_settings.cache_clear()
    yield monkeypatch
    get_settings.cache_clear()


@pytest.fixture
def app(settings_env: pytest.MonkeyPatch) -> FastAPI:
    """A fresh app with known settings: pod "test-pod", no INSTANCE."""
    from chat_service.main import create_app

    settings_env.setenv("POD_NAME", "test-pod")
    return create_app()


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    """An HTTP client that calls the app in-process (no server, no network)."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c
