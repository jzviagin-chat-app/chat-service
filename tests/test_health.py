"""GET /livez and /healthz (the Kubernetes probes; docs/CHAT.md §3)."""

from fastapi import FastAPI
from httpx2 import AsyncClient

from tests.conftest import StartServer, needs_redis


async def test_livez_is_always_200(app: FastAPI, client: AsyncClient) -> None:
    app.state.chat_healthy = lambda: False  # even while not ready
    r = await client.get("/livez")
    assert (r.status_code, r.json()) == (200, {"ok": True})


async def test_healthz_is_503_before_startup(client: AsyncClient) -> None:
    # No lifespan ran (the chat module isn't built): not ready.
    assert (await client.get("/healthz")).status_code == 503


async def test_healthz(app: FastAPI, client: AsyncClient) -> None:
    app.state.chat_healthy = lambda: True
    r = await client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"ok": True, "service": "chat-service", "instance": "test-pod"}


async def test_healthz_is_503_while_chat_is_unhealthy(app: FastAPI, client: AsyncClient) -> None:
    app.state.chat_healthy = lambda: False
    r = await client.get("/healthz")
    assert r.status_code == 503
    assert r.json()["ok"] is False


@needs_redis
async def test_healthz_waits_for_the_first_cassandra_connection(
    start_server: StartServer,
) -> None:
    server = await start_server()  # its Cassandra never connects
    async with AsyncClient(base_url=server.http_url) as http:
        assert (await http.get("/healthz")).status_code == 503
        assert (await http.get("/livez")).status_code == 200


async def test_docs_hidden_by_default(client: AsyncClient) -> None:
    # ENVIRONMENT defaults to "prod": no interactive docs exposed
    assert (await client.get("/docs")).status_code == 404
    assert (await client.get("/openapi.json")).status_code == 404


async def test_no_metrics_on_the_public_port(client: AsyncClient) -> None:
    # 8000 is public through the ingress: metrics live on METRICS_PORT instead.
    assert (await client.get("/metrics")).status_code == 404
