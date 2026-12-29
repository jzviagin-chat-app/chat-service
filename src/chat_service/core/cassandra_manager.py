"""CassandraManager: the one way to Cassandra for the whole service (docs/CHAT.md C1).

Infrastructure only, like the RedisManager: it knows Cassandra, not tables, conversations or users.
Others (chat/) call its generic API and decide for themselves what a failure means.

It owns:
  the session        the driver's Cluster + Session, made in the background at startup and
                     retried every CASSANDRA_CONNECT_RETRY_SECONDS until it works (a new pod is
                     blocked by the NetworkPolicy for a few seconds). The pod never fails because
                     Cassandra is away.
  open / closed      "is Cassandra reachable". While open (and before the first connection) every
                     call raises CassandraUnavailable at once, without touching Cassandra. It opens
                     after CASSANDRA_FAILURE_THRESHOLD (3) failed calls in a row, or a failed probe;
                     only a successful probe closes it again.
  the probe          SELECT release_version FROM system.local every 10 s (1 s while open).
  prepared statements  prepared once per process, on first use.
  the driver's logs  kept, but de-duplicated (core/log_dedup.py): the first of a message passes,
                     repeats are dropped for 5 min, then one passes with the count. Reset when it
                     closes, so the next outage starts fresh.

How the driver meets asyncio (≈ wrapping a callback API in a Promise in Node): the driver does its
network I/O on its own thread (the libev reactor; the driver's wheels include libev). A query
returns a ResponseFuture at once; we attach callbacks, and the callback, running on the driver's
thread, hands the result to our event loop with `loop.call_soon_threadsafe`, which resolves an
asyncio Future we await. Connecting, preparing and shutting down block, so they run in a worker
thread (`asyncio.to_thread`). The driver's asyncio reactor is still experimental (its docs), so it
isn't used.
"""

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import Callable, Iterator, Sequence
from typing import Any, Protocol

from cassandra import ConsistencyLevel, OperationTimedOut, ProtocolVersion, Timeout
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.io.libevreactor import LibevConnection
from cassandra.policies import (
    DCAwareRoundRobinPolicy,
    ReconnectionPolicy,
    TokenAwarePolicy,
)
from cassandra.query import BatchStatement, BatchType, dict_factory
from opentelemetry import trace

from chat_service.core.log_dedup import RepeatFilter
from chat_service.core.logging import exception_summary

log = logging.getLogger(__name__)

DRIVER_LOGGER = "cassandra"  # cassandra-driver logs on "cassandra" and "cassandra.<module>"
# A node the driver saw go down is retried after a random 1-2 s, forever (docs/CHAT.md C1.4).
RECONNECT_MIN_SECONDS = 1.0
RECONNECT_MAX_SECONDS = 2.0

StateListener = Callable[[bool, str], None]  # (open, reason)

PROBE_CQL = "SELECT release_version FROM system.local"


class CassandraManagerError(Exception):
    """Base of the two errors every call can raise."""


class CassandraUnavailable(CassandraManagerError):
    """The call was skipped: no session yet, or the manager is open."""


class CassandraCallFailed(CassandraManagerError):
    """The call reached the driver and failed (an error or a timeout); the cause is chained."""

    @property
    def timed_out(self) -> bool:
        """The call timed out, so its result is unknown: a write may or may not have been applied.
        Cassandra's own timeouts (WriteTimeout, ReadTimeout), the driver's client-side
        OperationTimedOut, and our safety-net TimeoutError. Every other failure (NoHostAvailable,
        Unavailable, an invalid query, ...) means the statement was not applied."""
        return isinstance(self.__cause__, _TIMEOUT_ERRORS)


# What a timed-out call raises (see CassandraCallFailed.timed_out).
_TIMEOUT_ERRORS = (Timeout, OperationTimedOut, TimeoutError)


# ---- what the manager needs from the driver (the tests pass fakes) ----


class ResponseFutureLike(Protocol):
    def add_callbacks(
        self, callback: Callable[[Any], None], errback: Callable[[BaseException], None]
    ) -> None: ...


class Session(Protocol):
    """A connected session (the driver's Cluster + Session). Only `execute_async` and `batch` are
    called on the event loop (they
    return at once); `prepare` and `shutdown` block and are called in a worker thread."""

    def execute_async(
        self, statement: Any, parameters: Sequence[Any] | None, timeout: float
    ) -> ResponseFutureLike: ...

    def prepare(self, cql: str) -> Any: ...

    def batch(self, statements: Sequence[tuple[Any, Sequence[Any]]]) -> Any: ...

    def shutdown(self) -> None: ...


Connect = Callable[[], Session]  # connects; blocking: called in a worker thread


class CassandraManager:
    def __init__(
        self,
        connect: Connect,
        *,
        call_timeout_seconds: float,
        failure_threshold: int,
        connect_retry_seconds: float,
        probe_interval_seconds: float,
        outage_probe_interval_seconds: float,
        tracer: trace.Tracer | None = None,
    ) -> None:
        self._connect = connect
        self._call_timeout = call_timeout_seconds
        self._threshold = failure_threshold
        self._connect_retry = connect_retry_seconds
        self._probe_interval = probe_interval_seconds
        self._outage_interval = outage_probe_interval_seconds
        self._tracer = tracer or trace.NoOpTracer()
        self.error_pause_seconds = 1.0  # shortened by the tests

        self._session: Session | None = None
        self._open = False
        self._failures_in_a_row = 0
        self._probe_failure_logged = False  # one "probe failed" line per outage
        self._prepared: dict[str, Any] = {}
        self._state_listeners: list[StateListener] = []
        self._stopping = asyncio.Event()
        self._opened = asyncio.Event()  # wakes the probe loop up to switch to the outage interval
        self._tasks: list[asyncio.Task[None]] = []
        self.driver_log_filter = RepeatFilter()

    # ---- state (plain reads) ----

    @property
    def has_session(self) -> bool:
        """The first connection succeeded: the manager has a session (it stays, also while
        Cassandra is away: the driver reconnects it)."""
        return self._session is not None

    @property
    def is_open(self) -> bool:
        return self._open

    @property
    def available(self) -> bool:
        """Calls are attempted: has a session and not open."""
        return self._session is not None and not self._open

    # ---- registering (plain def) ----

    def on_state_changed(self, listener: StateListener) -> None:
        """`listener(open, reason)` on every change: reason is failures or probe_failed when it
        opens, recovered when it closes."""
        self._state_listeners.append(listener)

    # ---- lifecycle ----

    def start(self) -> None:
        """Start connecting in the background; returns at once."""
        self.driver_log_filter.install(DRIVER_LOGGER)
        self._tasks.append(asyncio.create_task(self._connect_loop()))

    async def stop(self) -> None:
        """Stop the loops, then shut the driver down."""
        self._stopping.set()
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        session, self._session = self._session, None
        if session is not None:
            await asyncio.to_thread(session.shutdown)
        self.driver_log_filter.uninstall()

    async def _connect_loop(self) -> None:
        """Until the first connection works. One log line at the first failure, one at the
        success (no line per attempt)."""
        started = time.monotonic()
        attempts = 0
        while not self._stopping.is_set():
            attempts += 1
            try:
                session = await asyncio.to_thread(self._connect)
            except Exception as e:
                if attempts == 1:
                    log.warning("waiting for cassandra", extra={"error": type(e).__name__})
                await self._sleep(self._connect_retry)
                continue
            self._session = session
            log.info(
                "cassandra: connected",
                extra={"seconds": round(time.monotonic() - started, 1), "attempts": attempts},
            )
            self._tasks.append(asyncio.create_task(self._probe_loop()))
            return

    async def _sleep(self, seconds: float) -> None:
        """Wait `seconds` (wakes up early when stopping)."""
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), timeout=seconds)

    # ---- calls ----

    async def execute(self, cql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """One statement (prepared once, then reused); its rows as dicts. An LWT's row has
        `[applied]`."""
        with self._tracer.start_as_current_span(
            "cassandra.execute", kind=trace.SpanKind.CLIENT, attributes={"db.statement": cql}
        ):
            session = self._usable()
            try:
                statement = await self._prepare(session, cql)
                rows = await self._wait(
                    session.execute_async(statement, list(params), self._call_timeout)
                )
            except Exception as e:
                self._record_failure("execute")
                raise CassandraCallFailed("execute") from e
            self._failures_in_a_row = 0
            return rows

    async def execute_batch(
        self, statements: Sequence[tuple[str, Sequence[Any]]]
    ) -> list[dict[str, Any]]:
        """Several statements in one LOGGED batch (all of them are applied, eventually, or none).
        Its rows as dicts: none for a plain batch; a conditional batch (statements with IF, on one
        partition) has one with `[applied]` and, when not applied, the current values of the
        columns in its conditions."""
        with self._tracer.start_as_current_span(
            "cassandra.batch",
            kind=trace.SpanKind.CLIENT,
            attributes={"db.statement": "; ".join(cql for cql, _ in statements)},
        ):
            session = self._usable()
            try:
                prepared = [
                    (await self._prepare(session, cql), list(params)) for cql, params in statements
                ]
                rows = await self._wait(
                    session.execute_async(session.batch(prepared), None, self._call_timeout)
                )
            except Exception as e:
                self._record_failure("batch")
                raise CassandraCallFailed("batch") from e
            self._failures_in_a_row = 0
            return rows

    def _usable(self) -> Session:
        if self._session is None or self._open:
            raise CassandraUnavailable("no session" if self._session is None else "open")
        return self._session

    async def _prepare(self, session: Session, cql: str) -> Any:
        """The prepared statement for `cql`: prepared on first use (one round trip, blocking, so
        in a worker thread), then reused. Two callers racing may both prepare: harmless."""
        statement = self._prepared.get(cql)
        if statement is None:
            # The driver's prepare() waits up to 10 s (its own default); we wait the call timeout.
            async with asyncio.timeout(self._call_timeout):
                statement = await asyncio.to_thread(session.prepare, cql)
            self._prepared[cql] = statement
        return statement

    async def _wait(self, future: ResponseFutureLike) -> list[dict[str, Any]]:
        """Await a driver ResponseFuture. Its callbacks run on the driver's thread, so they only
        hand the outcome over to the event loop. The extra second is a safety net in case the
        driver never calls back (its own timeout fires first)."""
        loop = asyncio.get_running_loop()
        result: asyncio.Future[list[dict[str, Any]]] = loop.create_future()

        def settle(rows: Any, error: BaseException | None) -> None:  # on the event loop
            if result.done():  # cancelled meanwhile (our timeout)
                return
            if error is not None:
                result.set_exception(error)
            else:
                result.set_result(list(rows or []))

        def on_rows(rows: Any) -> None:  # on the driver's thread
            with contextlib.suppress(RuntimeError):  # the loop is closed: nobody waits
                loop.call_soon_threadsafe(settle, rows, None)

        def on_error(error: BaseException) -> None:  # on the driver's thread
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(settle, None, error)

        future.add_callbacks(on_rows, on_error)
        async with asyncio.timeout(self._call_timeout + 1):
            return await result

    def _record_failure(self, name: str) -> None:
        self._failures_in_a_row += 1
        log.warning(
            "cassandra call failed",
            extra={"during": name, "failures_in_a_row": self._failures_in_a_row},
        )
        if self._failures_in_a_row >= self._threshold:
            self._set_open("failures")

    # ---- open / closed ----

    def _set_open(self, reason: str) -> None:
        if self._open:
            return
        self._open = True
        self._opened.set()
        log.warning("cassandra: open", extra={"reason": reason})
        self._notify_state(True, reason)

    def _set_closed(self) -> None:
        if not self._open:
            return
        self._open = False
        self._failures_in_a_row = 0
        self._opened.clear()
        self.driver_log_filter.reset()  # the next outage's driver logs start fresh
        self._probe_failure_logged = False
        log.info("cassandra: closed")
        self._notify_state(False, "recovered")

    def _notify_state(self, is_open: bool, reason: str) -> None:
        for listener in self._state_listeners:
            try:
                listener(is_open, reason)
            except Exception as e:
                log.error("cassandra state listener failed", extra=exception_summary(e))

    # ---- the probe ----

    async def _probe_loop(self) -> None:
        """Every 10 s; every 1 s while open (switching at once when it opens)."""
        while not self._stopping.is_set():
            if self._open:
                await self._sleep(self._outage_interval)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._opened.wait(), self._probe_interval)
                    continue  # it opened: wait 3 s instead
            if self._stopping.is_set():
                return
            try:
                await self.probe_round()
            except Exception as e:
                log.error("cassandra probe round failed", extra=exception_summary(e))
                await self._sleep(self.error_pause_seconds)

    async def probe_round(self) -> None:
        """One probe (the tests call it directly): a failure opens the manager, a success while
        open closes it. Made also while open."""
        session = self._session
        if session is None:
            return
        started = time.monotonic()
        try:
            await self._wait(session.execute_async(PROBE_CQL, None, self._call_timeout))
        except Exception as e:
            if not self._probe_failure_logged:  # once per outage, not every second
                self._probe_failure_logged = True
                log.warning(
                    "cassandra probe failed",
                    extra={
                        "error": type(e).__name__,
                        "seconds": round(time.monotonic() - started, 3),
                    },
                )
            self._set_open("probe_failed")
            return
        self._failures_in_a_row = 0
        self._set_closed()


# ---- the real driver ----


def connect_driver(
    hosts: list[str],
    port: int,
    keyspace: str,
    username: str | None,
    password: str | None,
    timeout_seconds: float,
) -> Session:
    """Connect with cassandra-driver (blocking: call it in a worker thread). Consistency
    LOCAL_QUORUM, serial LOCAL_SERIAL (LWTs), rows as dicts, the libev reactor."""
    profile = ExecutionProfile(
        # The driver's default, spelled out (it warns otherwise): the local datacenter's nodes,
        # the replicas of the row's partition first.
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy()),
        consistency_level=ConsistencyLevel.LOCAL_QUORUM,
        serial_consistency_level=ConsistencyLevel.LOCAL_SERIAL,
        request_timeout=timeout_seconds,
        row_factory=dict_factory,
    )
    auth = (
        PlainTextAuthProvider(username=username, password=password)
        if username is not None
        else None
    )
    cluster = Cluster(
        contact_points=hosts,
        port=port,
        auth_provider=auth,
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        connection_class=LibevConnection,
        protocol_version=ProtocolVersion.V5,  # Cassandra 5.0's; saves two downgrade round trips
        # A node that went down is retried every 1-2 s, forever (the driver's default waits up to
        # 10 min between tries, and its built-in policies give up after 64 tries).
        reconnection_policy=JitteredReconnectionPolicy(
            RECONNECT_MIN_SECONDS, RECONNECT_MAX_SECONDS
        ),
    )
    try:
        session = cluster.connect(keyspace)
    except BaseException:
        cluster.shutdown()  # a failed attempt must not leave the driver's threads behind
        raise
    return _DriverSession(cluster, session)


class JitteredReconnectionPolicy(ReconnectionPolicy):  # type: ignore[misc]
    """The driver asks this for the delays between its tries to reach a node that went down: a
    random delay between `low` and `high` seconds each time, so pods don't all retry in step;
    never gives up. (The driver's ExponentialReconnectionPolicy has no jitter once at its
    maximum.)"""

    def __init__(self, low: float, high: float) -> None:
        self.low = low
        self.high = high

    def new_schedule(self) -> Iterator[float]:
        while True:
            yield random.uniform(self.low, self.high)  # noqa: S311 (timing, not security)


class _DriverSession:
    def __init__(self, cluster: Any, session: Any) -> None:
        self._cluster = cluster
        self._session = session

    def execute_async(
        self, statement: Any, parameters: Sequence[Any] | None, timeout: float
    ) -> ResponseFutureLike:
        future: ResponseFutureLike = self._session.execute_async(
            statement, parameters, timeout=timeout
        )
        return future

    def prepare(self, cql: str) -> Any:
        return self._session.prepare(cql)

    def batch(self, statements: Sequence[tuple[Any, Sequence[Any]]]) -> Any:
        batch = BatchStatement(batch_type=BatchType.LOGGED)
        for statement, params in statements:
            batch.add(statement, params)
        return batch

    def shutdown(self) -> None:
        self._cluster.shutdown()
