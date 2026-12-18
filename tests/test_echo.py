"""The placeholder echo socket at /ws (replaced by the gateway in PR 2)."""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from chat_service.main import create_app


def test_greets_then_echoes_every_message(app: FastAPI) -> None:
    # TestClient (sync) speaks WebSocket; httpx's AsyncClient doesn't.
    with TestClient(app) as client, client.websocket_connect("/ws") as ws:
        assert ws.receive_text() == "connected to test-pod"
        ws.send_text("hello")
        assert ws.receive_text() == "[test-pod] echo: hello"
        ws.send_text("again")
        assert ws.receive_text() == "[test-pod] echo: again"


def test_greeting_uses_instance_when_set(settings_env: pytest.MonkeyPatch) -> None:
    settings_env.setenv("POD_NAME", "chat-abc")
    settings_env.setenv("INSTANCE", "chat-abc on worker-1")
    with TestClient(create_app()) as client, client.websocket_connect("/ws") as ws:
        assert ws.receive_text() == "connected to chat-abc on worker-1"
        ws.send_text("hi")
        assert ws.receive_text() == "[chat-abc on worker-1] echo: hi"
