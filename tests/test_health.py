"""GET /healthz (the Kubernetes probes)."""

from fastapi import FastAPI
from httpx2 import AsyncClient


async def test_healthz(client: AsyncClient) -> None:
    r = await client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"ok": True, "service": "chat-service", "instance": "test-pod"}


async def test_healthz_is_503_while_chat_is_unhealthy(app: FastAPI, client: AsyncClient) -> None:
    app.state.chat_healthy = lambda: False
    r = await client.get("/healthz")
    assert r.status_code == 503
    assert r.json()["ok"] is False


async def test_docs_hidden_by_default(client: AsyncClient) -> None:
    # ENVIRONMENT defaults to "prod": no interactive docs exposed
    assert (await client.get("/docs")).status_code == 404
    assert (await client.get("/openapi.json")).status_code == 404


async def test_no_metrics_on_the_public_port(client: AsyncClient) -> None:
    # 8000 is public through the ingress: metrics live on METRICS_PORT instead.
    assert (await client.get("/metrics")).status_code == 404
