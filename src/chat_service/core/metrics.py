"""Metrics: counters and gauges kept in memory, read by Prometheus from its own port (9100).

Traces show what happened to one frame; metrics are totals over time (open sockets, closes by code,
signed-out devices caught), for dashboards and later alerts. Prometheus (on the ops node) reads
every pod's metrics every 60 s (pull model, like prom-client + an Express route in Node).

They are served on a separate port, METRICS_PORT (9100), not by the app on 8000: the ingress routes
`/` to port 8000, so anything there is public; 9100 isn't routed. prometheus_client's own small HTTP
server does it, in a background thread of this process (MetricsServer below), so it never touches
the event loop.

Each pod counts on its own; Prometheus adds the pods up. Counters only go up and restart from 0
with the pod: queries use rate()/increase(), which handle that.

Labels only ever hold fixed values (a close code we chose, a reason, a source): never an id, a
token or anything the app sent. That keeps them private and the number of series small.
"""

import asyncio
import threading
from wsgiref.simple_server import WSGIServer

from prometheus_client import Counter, Gauge, Histogram, start_http_server

OPEN_SOCKETS = Gauge("gateway_open_sockets", "Authenticated sockets held by this pod")
UNAUTHENTICATED_SOCKETS = Gauge(
    "gateway_unauthenticated_sockets", "Sockets accepted but not authenticated yet"
)
CLOSES = Counter(
    "gateway_closes_total",
    "Sockets closed, by close code (the gateway's codes; 'client' when the app closed)",
    ["code"],
)
REVOKED_HITS = Counter(
    "gateway_revoked_hits_total",
    "Signed-out devices found, by source (connect, renewal, frame, minute, push, scan; cache "
    "when the local revoked list answered)",
    ["source"],
)
REFUSED_FRAMES = Counter(
    "gateway_refused_frames_total",
    "Frames dropped, by reason (rate_limited, frame_too_large, bad_frame, auth_required, "
    "unknown_type)",
    ["reason"],
)
REDIS_OUTAGE = Gauge("gateway_redis_outage", "1 while the gateway is in Redis outage mode")
BREAKER_OPENINGS = Counter(
    "gateway_breaker_openings_total",
    "Redis outage mode starts, by trigger (connection, failures, probe_lost)",
    ["trigger"],
)
REVOKED_CACHED = Gauge(
    "gateway_revoked_cached", "Signed-out devices in this pod's local revoked list"
)
REVOKED_SCAN_SECONDS = Histogram(
    "gateway_revoked_scan_seconds",
    "Duration of the completed SCANs of revoked:device:* keys",
    buckets=(0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30),
)
CHAT_DOWN = Gauge(
    "gateway_chat_down", "1 while chat is down: sockets closed and refused (docs/GATEWAY.md R7.6)"
)
CHAT_DOWNS = Counter(
    "gateway_chat_downs_total",
    "Times chat went down (unavailable for CHAT_UNAVAILABLE_GRACE_SECONDS); the sockets closed "
    'then are counted in gateway_closes_total{code="1013"}',
)
JWKS_FETCHES = Counter(
    "gateway_jwks_fetches_total",
    "Fetches of auth-service's JWKS, by outcome (ok, error)",
    ["outcome"],
)


class MetricsServer:
    """prometheus_client's HTTP server (any path answers with the metrics), in a daemon thread."""

    def __init__(self, server: WSGIServer, thread: threading.Thread) -> None:
        self._server = server
        self._thread = thread

    @classmethod
    def start(cls, port: int) -> MetricsServer:
        """Bind the port (0 = any free one, for tests) and serve from a background thread.
        Binding is a quick non-blocking system call, so this is fine at startup."""
        server, thread = start_http_server(port)
        return cls(server, thread)

    @property
    def port(self) -> int:
        return self._server.server_port

    async def stop(self) -> None:
        """The documented shutdown: shutdown(), server_close(), join(). shutdown() waits for the
        serving loop to notice (up to 0.5 s), so it runs on a worker thread, not the event loop."""

        def shut_down() -> None:
            self._server.shutdown()
            self._server.server_close()
            self._thread.join()

        await asyncio.to_thread(shut_down)


# ---- the chat module (docs/CHAT.md R4) ----
CHAT_REQUESTS = Counter(
    "chat_requests_total",
    "Chat requests answered, by type (create_conversation, send) and outcome (ok, "
    "invalid_request, unknown_user, not_member, too_large, bad_created_at, unavailable)",
    ["type", "outcome"],
)
CHAT_USER_CHECKS = Counter(
    "chat_user_checks_total",
    "auth-service user checks, by outcome (active, blocked, other, unknown, check_failed)",
    ["outcome"],
)
CHAT_CASSANDRA_UNAVAILABLE = Gauge(
    "chat_cassandra_unavailable", "1 while Cassandra can't be used (no session yet, or open)"
)
CHAT_DEVICE_LISTS = Counter(
    "chat_device_lists_total",
    "Device lists read for fan-out, by source (redis, auth, auth_unknown_user, failed)",
    ["source"],
)
CHAT_INBOX_WRITES = Counter(
    "chat_inbox_writes_total",
    "Inbox rows written for fan-out (one per device and message), by outcome (ok, failed, "
    "cancelled: stopped by the request's deadline)",
    ["outcome"],
)
CHAT_INBOX_LOST_RACES = Counter(
    "chat_inbox_lost_races_total",
    "Inbox batches not applied because another writer took the number first (then retried)",
)
CHAT_INBOX_TIMEOUTS = Counter(
    "chat_inbox_timeouts_total",
    "Inbox batches that timed out (result unknown; retried with the same number while attempts "
    "remain)",
)
