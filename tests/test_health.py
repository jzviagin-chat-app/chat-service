"""GET /livez and /healthz (the Kubernetes probes; docs/GATEWAY.md R7.4)."""

from fastapi import FastAPI
from httpx2 import AsyncClient

from tests.conftest import FakeBackend, StartServer, needs_redis


async def _nothing(envelope: dict[str, object]) -> list[dict[str, object]]:
    return []


async def test_livez_is_always_200(app: FastAPI, client: AsyncClient) -> None:
    app.state.ready = lambda: False  # even while not ready
    r = await client.get("/livez")
    assert (r.status_code, r.json()) == (200, {"ok": True})


async def test_healthz_is_503_before_startup(client: AsyncClient) -> None:
    # No lifespan ran (no gateway yet): not ready.
    assert (await client.get("/healthz")).status_code == 503


async def test_healthz(app: FastAPI, client: AsyncClient) -> None:
    app.state.ready = lambda: True
    r = await client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"ok": True, "service": "chat-service", "instance": "test-pod"}


async def test_healthz_is_503_while_not_ready(app: FastAPI, client: AsyncClient) -> None:
    app.state.ready = lambda: False
    r = await client.get("/healthz")
    assert r.status_code == 503
    assert r.json()["ok"] is False


@needs_redis
async def test_healthz_follows_chat_available(start_server: StartServer) -> None:
    server = await start_server()  # its Cassandra never connects: chat unavailable
    async with AsyncClient(base_url=server.http_url) as http:
        assert (await http.get("/healthz")).status_code == 503
        assert (await http.get("/livez")).status_code == 200
        backend = FakeBackend(_nothing)
        server.gateway.backend = backend
        assert (await http.get("/healthz")).status_code == 200  # at once, no grace
        backend.up = False
        assert (await http.get("/healthz")).status_code == 503
        assert (await http.get("/livez")).status_code == 200


async def test_docs_hidden_by_default(client: AsyncClient) -> None:
    # ENVIRONMENT defaults to "prod": no interactive docs exposed
    assert (await client.get("/docs")).status_code == 404
    assert (await client.get("/openapi.json")).status_code == 404


async def test_no_metrics_on_the_public_port(client: AsyncClient) -> None:
    # 8000 is public through the ingress: metrics live on METRICS_PORT instead.
    assert (await client.get("/metrics")).status_code == 404
