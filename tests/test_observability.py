"""Metrics, traces and logs of the gateway (R10)."""

import json
import logging
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import format_span_id, format_trace_id
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from websockets.asyncio.client import connect

from chat_service.config import Settings
from chat_service.core import tracing
from chat_service.core.logging import JsonFormatter
from tests.conftest import (
    Connect,
    FakeAuth,
    StartServer,
    assert_open,
    auth_frame,
    eventually,
    frames_until_closed,
    needs_redis,
    recv,
    send,
)

pytestmark = needs_redis


async def test_metrics_are_served_on_their_own_port(start_server: StartServer) -> None:
    import httpx

    server = await start_server()
    port = server.app.state.metrics_port
    assert port != 0
    async with httpx.AsyncClient() as http:
        r = await http.get(f"http://127.0.0.1:{port}/metrics")
        assert r.status_code == 200
        for name in (
            "gateway_open_sockets",
            "gateway_unauthenticated_sockets",
            "gateway_closes_total",
            "gateway_revoked_hits_total",
            "gateway_refused_frames_total",
            "gateway_redis_outage",
            "gateway_jwks_fetches_total",
        ):
            assert name in r.text
        assert (await http.get(f"{server.http_url}/metrics")).status_code == 404  # not on 8000
    await server.stop()
    with pytest.raises(httpx.ConnectError):  # stopped with the app
        async with httpx.AsyncClient() as http:
            await http.get(f"http://127.0.0.1:{port}/metrics")


def sample(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


# ---- metrics ----


async def test_metrics_count_sockets_closes_hits_refusals_and_fetches(
    start_server: StartServer, connect_device: Connect, fake_auth: FakeAuth, redis: Redis
) -> None:
    server = await start_server()
    before = {
        "open": sample("gateway_open_sockets"),
        "closes_4002": sample("gateway_closes_total", code="4002"),
        "closes_client": sample("gateway_closes_total", code="client"),
        "hits_frame": sample("gateway_revoked_hits_total", source="frame"),
        "bad_frame": sample("gateway_refused_frames_total", reason="bad_frame"),
        "jwks_ok": sample("gateway_jwks_fetches_total", outcome="ok"),
    }
    device = await connect_device(server)
    assert sample("gateway_open_sockets") == before["open"] + 1
    assert sample("gateway_jwks_fetches_total", outcome="ok") == before["jwks_ok"] + 1
    await device.ws.send("not json")
    await recv(device.ws)
    assert sample("gateway_refused_frames_total", reason="bad_frame") == before["bad_frame"] + 1
    await redis.set(f"revoked:device:{device.device_id}", "1")
    await send(device.ws, {"type": "ping"})
    await frames_until_closed(device.ws)
    assert sample("gateway_revoked_hits_total", source="frame") == before["hits_frame"] + 1

    async with connect(server.url) as ws:
        await send(ws, auth_frame("bad"))
        await frames_until_closed(ws)

    async def counted() -> bool:
        return sample("gateway_closes_total", code="4002") == before["closes_4002"] + 1

    await eventually(counted)
    assert sample("gateway_open_sockets") == before["open"]
    assert sample("gateway_unauthenticated_sockets") == 0


async def test_metrics_show_outage_mode(start_server: StartServer) -> None:
    from tests.test_registry import dead_redis

    server = await start_server()
    gateway = server.gateway
    good = gateway.redis.client
    gateway.redis.client = dead_redis()
    for _ in range(3):  # 3 failed calls in a row open the RedisManager: outage mode
        await gateway.heartbeat_round()
    assert sample("gateway_redis_outage") == 1
    gateway.redis.client = good
    await gateway.redis.probe_round()  # it closes; the gateway's round right after ends the mode

    async def off() -> bool:
        return sample("gateway_redis_outage") == 0

    await eventually(off)


def test_metric_labels_hold_no_ids() -> None:
    for metric in REGISTRY.collect():
        if not metric.name.startswith("gateway_"):
            continue
        for s in metric.samples:
            for value in s.labels.values():
                with pytest.raises(ValueError):
                    uuid.UUID(value)


# ---- traces ----


@pytest.fixture
def spans(monkeypatch: pytest.MonkeyPatch) -> InMemorySpanExporter:
    """Makes the app trace into memory (as if OTEL_EXPORTER_OTLP_ENDPOINT were set)."""
    exporter = InMemorySpanExporter()

    def make_provider(settings: Settings) -> TracerProvider:
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))  # exports at once
        return provider

    monkeypatch.setattr(tracing, "make_tracer_provider", make_provider)
    return exporter


TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN_ID = "00f067aa0ba902b7"
TRACEPARENT = f"00-{TRACE_ID}-{PARENT_SPAN_ID}-01"


async def test_a_frame_is_one_span_continuing_the_apps_trace(
    start_server: StartServer, connect_device: Connect, spans: InMemorySpanExporter
) -> None:
    server = await start_server()
    envelopes: list[dict[str, Any]] = []

    async def chat(envelope: dict[str, Any]) -> list[dict[str, Any]]:
        envelopes.append(envelope)
        return []

    server.gateway.handler = chat
    device = await connect_device(server)
    spans.clear()
    await send(device.ws, {"type": "send", "ref": 1, "traceparent": TRACEPARENT})
    await assert_open(device.ws)  # the send has been handled once the pong arrives

    [span] = [s for s in spans.get_finished_spans() if s.name == "send"]
    assert format_trace_id(span.context.trace_id) == TRACE_ID
    assert span.parent is not None and format_span_id(span.parent.span_id) == PARENT_SPAN_ID
    # The Redis call made for this frame (the revoked check) is a child span.
    children = [s for s in spans.get_finished_spans() if s.parent == span.context]
    assert any(c.name == "MGET" for c in children), [c.name for c in children]
    # The envelope carries the frame span as its traceparent.
    expected = f"00-{TRACE_ID}-{format_span_id(span.context.span_id)}-01"
    assert envelopes[0]["traceparent"] == expected


async def test_a_frame_without_traceparent_starts_a_new_trace(
    start_server: StartServer, connect_device: Connect, spans: InMemorySpanExporter
) -> None:
    server = await start_server()
    device = await connect_device(server)
    spans.clear()
    await send(device.ws, {"type": "ping", "traceparent": "garbage"})
    assert await recv(device.ws) == {"type": "pong"}
    [span] = [s for s in spans.get_finished_spans() if s.name == "ping"]
    assert span.parent is None


async def test_a_channel_message_is_a_span_continuing_its_trace(
    start_server: StartServer,
    connect_device: Connect,
    spans: InMemorySpanExporter,
    redis: Redis,
) -> None:
    server = await start_server()
    device = await connect_device(server)
    message = {"type": "close_device", "device_id": device.device_id, "traceparent": TRACEPARENT}
    await redis.publish(f"gateway:{server.gateway.gateway_id}", json.dumps(message))
    await frames_until_closed(device.ws)
    [span] = [s for s in spans.get_finished_spans() if s.name == "close_device"]
    assert format_trace_id(span.context.trace_id) == TRACE_ID


def test_log_lines_inside_a_span_carry_its_ids() -> None:
    provider = TracerProvider()
    formatter = JsonFormatter("chat-service", "p")
    record = logging.makeLogRecord({"name": "x", "levelname": "INFO", "msg": "inside"})
    with provider.get_tracer("t").start_as_current_span("frame") as span:
        entry = json.loads(formatter.format(record))
    assert entry["trace_id"] == format_trace_id(span.get_span_context().trace_id)
    assert entry["span_id"] == format_span_id(span.get_span_context().span_id)
    outside = json.loads(formatter.format(record))
    assert "trace_id" not in outside


# ---- logs ----


class Lines(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.setFormatter(JsonFormatter("chat-service", "test"))
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


@pytest.fixture
def log_lines() -> Iterator[Lines]:
    """Attach with logging.getLogger().addHandler(...) after the app started (create_app sets
    up the root logger's handlers from scratch)."""
    handler = Lines()
    yield handler
    logging.getLogger().removeHandler(handler)


async def test_connects_and_closes_are_logged_without_tokens_or_contents(
    start_server: StartServer, fake_auth: FakeAuth, log_lines: Lines
) -> None:
    server = await start_server()
    logging.getLogger().addHandler(log_lines)
    device_id = str(uuid.uuid7())
    token = fake_auth.token(device_id=device_id)
    async with connect(server.url) as ws:
        await send(ws, auth_frame(token))
        await recv(ws)
        await send(ws, {"type": "send", "ref": 1, "text": "a secret message"})
        await recv(ws)
        await send(ws, auth_frame("not-a-real-token-value"))
        await frames_until_closed(ws)

    async def logged_close() -> bool:
        return any('"closed"' in line for line in log_lines.lines)

    await eventually(logged_close)
    entries = [json.loads(line) for line in log_lines.lines]
    connected = [e for e in entries if e["msg"] == "connected"]
    closed = [e for e in entries if e["msg"] == "closed"]
    assert connected[0]["device_id"] == device_id
    assert closed[0]["device_id"] == device_id
    assert closed[0]["code"] == 4002
    assert closed[0]["reason"] == "invalid_token"
    everything = "\n".join(log_lines.lines)
    for secret in (token, "not-a-real-token-value", "a secret message"):
        assert secret not in everything
