"""Metrics and spans of the chat module (docs/CHAT.md R4)."""

import uuid

import httpx
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from prometheus_client import REGISTRY

from chat_service.chat.users import AuthUsers
from chat_service.core.cassandra_manager import CassandraManager
from tests.test_cassandra_manager import FakeSession, started
from tests.test_chat_module import CALLER, OTHER, FakeStore, FakeUsers, make_chat


def tracer_into(exporter: InMemorySpanExporter) -> trace.Tracer:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider.get_tracer("test")


async def test_the_user_check_and_cassandra_calls_are_spans() -> None:
    exporter = InMemorySpanExporter()
    tracer = tracer_into(exporter)
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, json={"user_id": "x", "status": "active"})
        )
    )
    users = AuthUsers(http, "http://auth.test", "pw", tracer)
    await users.status(OTHER)
    await users.devices(OTHER)  # a failed answer (no device_ids) is still one span
    manager: CassandraManager = await started(FakeSession(), tracer=tracer)
    await manager.execute("SELECT a FROM t WHERE k = ?", [1])
    await manager.execute_batch([("INSERT A ?", [1])])
    await manager.stop()
    spans = {s.name: s for s in exporter.get_finished_spans()}
    assert set(spans) == {
        "auth.user_check",
        "auth.user_devices",
        "cassandra.execute",
        "cassandra.batch",
    }
    assert spans["cassandra.execute"].attributes == {"db.statement": "SELECT a FROM t WHERE k = ?"}
    for span in spans.values():  # never the password or values
        assert "pw" not in str(span.attributes)


def counter(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


async def test_requests_are_counted_by_type_and_outcome() -> None:
    store, users = FakeStore(), FakeUsers()
    chat = make_chat(store, users)

    async def ask(frame: dict[str, object]) -> None:
        await chat.handle({"user_id": str(CALLER), "device_id": "d", "frame": frame})

    before = {
        outcome: counter("chat_requests_total", type="create_conversation", outcome=outcome)
        for outcome in ("ok", "invalid_request", "unknown_user", "unavailable")
    }
    await ask({"type": "create_conversation", "user_id": str(OTHER)})
    await ask({"type": "create_conversation", "user_id": "x"})
    await ask({"type": "create_conversation", "user_id": str(uuid.uuid7())})  # unknown
    store.available = False
    await ask({"type": "create_conversation", "user_id": str(OTHER)})
    for outcome in before:
        after = counter("chat_requests_total", type="create_conversation", outcome=outcome)
        assert after == before[outcome] + 1, outcome
