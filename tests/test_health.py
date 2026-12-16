"""GET /healthz: what the Kubernetes probes call."""

from httpx2 import AsyncClient


async def test_healthz(client: AsyncClient) -> None:
    r = await client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"ok": True, "service": "chat-service", "instance": "test-pod"}


async def test_docs_hidden_by_default(client: AsyncClient) -> None:
    # ENVIRONMENT defaults to "prod": no interactive docs exposed
    assert (await client.get("/docs")).status_code == 404
    assert (await client.get("/openapi.json")).status_code == 404
