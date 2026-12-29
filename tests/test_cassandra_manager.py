"""CassandraManager (core/cassandra_manager.py, docs/CHAT.md C1): the first connection in the
background, calls, open/closed, the probe. With a fake driver session whose results arrive from
another thread, like the real driver's; the last tests use a real Cassandra (TEST_CASSANDRA_HOSTS)
"""

import asyncio
import logging
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from typing import Any

import pytest
from cassandra import (
    InvalidRequest,
    OperationTimedOut,
    ReadTimeout,
    Unavailable,
    WriteTimeout,
    WriteType,
)
from cassandra.cluster import NoHostAvailable

from chat_service.core.cassandra_manager import (
    PROBE_CQL,
    CassandraCallFailed,
    CassandraManager,
    CassandraUnavailable,
)
from tests.conftest import eventually, needs_cassandra


class FakeFuture:
    """A driver ResponseFuture: the outcome is delivered from another thread (or never)."""

    def __init__(self, outcome: Any) -> None:
        self._outcome = outcome

    def add_callbacks(
        self, callback: Callable[[Any], None], errback: Callable[[BaseException], None]
    ) -> None:
        if self._outcome is HANG:
            return
        if isinstance(self._outcome, BaseException):
            error = self._outcome
            threading.Thread(target=errback, args=(error,)).start()
        else:
            threading.Thread(target=callback, args=(self._outcome,)).start()


HANG = object()  # the driver never calls back


class FakeSession:
    def __init__(self) -> None:
        self.executed: list[tuple[Any, Sequence[Any] | None]] = []
        self.prepared: list[str] = []
        self.rows: Any = [{"x": 1}]
        self.error: BaseException | None = None
        self.probe_error: BaseException | None = None
        self.hang = False
        self.shut_down = False

    def execute_async(
        self, statement: Any, parameters: Sequence[Any] | None, timeout: float
    ) -> FakeFuture:
        self.executed.append((statement, parameters))
        if self.hang:
            return FakeFuture(HANG)
        if statement == PROBE_CQL:
            return FakeFuture(self.probe_error or [{"release_version": "5.0.9"}])
        return FakeFuture(self.error or self.rows)

    def prepare(self, cql: str) -> Any:
        self.prepared.append(cql)
        return ("prepared", cql)

    def batch(self, statements: Sequence[tuple[Any, Sequence[Any]]]) -> Any:
        return ("batch", list(statements))

    def shutdown(self) -> None:
        self.shut_down = True


def make_manager(connect: Callable[[], Any], **overrides: Any) -> CassandraManager:
    options: dict[str, Any] = {
        "call_timeout_seconds": 0.2,
        "failure_threshold": 3,
        "connect_retry_seconds": 0.01,
        "probe_interval_seconds": 3600,
        "outage_probe_interval_seconds": 3600,
        **overrides,
    }
    return CassandraManager(connect, **options)


async def started(session: FakeSession, **overrides: Any) -> CassandraManager:
    manager = make_manager(lambda: session, **overrides)
    manager.start()
    await eventually(lambda: _true(manager.has_session))
    return manager


async def _true(value: bool) -> bool:
    return value


@pytest.fixture
def session() -> FakeSession:
    return FakeSession()


# ---- the first connection (C1.1) ----


async def test_calls_are_skipped_before_the_first_connection() -> None:
    manager = make_manager(lambda: FakeSession(), connect_retry_seconds=3600)
    assert not manager.has_session and not manager.available
    with pytest.raises(CassandraUnavailable):
        await manager.execute("SELECT 1")


async def test_start_returns_at_once_and_connects_in_the_background() -> None:
    attempts = 0
    session = FakeSession()

    def connect() -> FakeSession:
        nonlocal attempts
        attempts += 1
        if attempts < 3:  # the NetworkPolicy delay: refused at first
            raise ConnectionRefusedError("not yet")
        return session

    manager = make_manager(connect)
    manager.start()
    assert not manager.has_session
    await eventually(lambda: _true(manager.has_session))
    assert attempts == 3
    assert manager.available
    await manager.stop()
    assert session.shut_down


async def test_a_missing_cassandra_never_crashes_anything() -> None:
    def connect() -> FakeSession:
        raise ConnectionRefusedError("no Cassandra")

    manager = make_manager(connect)
    manager.start()
    await asyncio.sleep(0.1)  # many attempts, all failed
    assert not manager.has_session
    await manager.stop()  # stops cleanly


# ---- calls (C1.2) ----


async def test_execute_returns_the_rows(session: FakeSession) -> None:
    manager = await started(session)
    session.rows = [{"user_id": uuid.UUID(int=1)}]
    assert await manager.execute("SELECT user_id FROM t WHERE k = ?", [7]) == [
        {"user_id": uuid.UUID(int=1)}
    ]
    assert session.executed == [(("prepared", "SELECT user_id FROM t WHERE k = ?"), [7])]
    await manager.stop()


async def test_a_statement_is_prepared_once(session: FakeSession) -> None:
    manager = await started(session)
    for _ in range(3):
        await manager.execute("SELECT a FROM t WHERE k = ?", [1])
    assert session.prepared == ["SELECT a FROM t WHERE k = ?"]
    await manager.stop()


async def test_no_rows(session: FakeSession) -> None:
    manager = await started(session)
    session.rows = None  # what the driver gives for a write
    assert await manager.execute("INSERT INTO t (k) VALUES (?)", [1]) == []
    await manager.stop()


async def test_a_batch(session: FakeSession) -> None:
    manager = await started(session)
    await manager.execute_batch([("INSERT A ?", [1]), ("INSERT B ?", [2])])
    [(statement, params)] = session.executed
    assert statement == (
        "batch",
        [(("prepared", "INSERT A ?"), [1]), (("prepared", "INSERT B ?"), [2])],
    )
    assert params is None
    await manager.stop()


async def test_a_batch_returns_its_rows(session: FakeSession) -> None:
    manager = await started(session)
    session.rows = [{"[applied]": False, "last_seq": 4}]  # a conditional batch not applied
    assert await manager.execute_batch([("UPDATE A ? IF b = ?", [1, 2])]) == session.rows
    session.rows = None  # a plain batch
    assert await manager.execute_batch([("INSERT A ?", [1])]) == []
    await manager.stop()


@pytest.mark.parametrize(
    ("error", "timed_out"),
    [
        (WriteTimeout("cas", write_type=WriteType.CAS), True),
        (ReadTimeout("read"), True),
        (OperationTimedOut("client side"), True),
        (TimeoutError(), True),
        (NoHostAvailable("none", {}), False),
        (Unavailable("not enough replicas"), False),
        (InvalidRequest("bad cql"), False),
        (RuntimeError("other"), False),
    ],
)
async def test_timed_out_says_whether_the_result_is_unknown(
    session: FakeSession, error: BaseException, timed_out: bool
) -> None:
    manager = await started(session)
    session.error = error
    with pytest.raises(CassandraCallFailed) as raised:
        await manager.execute_batch([("INSERT A ?", [1])])
    assert raised.value.timed_out is timed_out
    await manager.stop()


async def test_our_own_timeout_counts_as_timed_out(session: FakeSession) -> None:
    manager = await started(session, call_timeout_seconds=0.05)
    session.hang = True  # the driver never calls back: our safety net fires
    with pytest.raises(CassandraCallFailed) as raised:
        await manager.execute_batch([("INSERT A ?", [1])])
    assert raised.value.timed_out
    await manager.stop()


async def test_a_failed_call_raises_call_failed(session: FakeSession) -> None:
    manager = await started(session)
    session.error = RuntimeError("write timeout")
    with pytest.raises(CassandraCallFailed):
        await manager.execute("SELECT 1")
    with pytest.raises(CassandraCallFailed):
        await manager.execute_batch([("INSERT A ?", [1])])
    assert not manager.is_open  # 2 failures: not yet
    await manager.stop()


async def test_a_driver_that_never_answers_times_out(session: FakeSession) -> None:
    manager = await started(session, call_timeout_seconds=0.05)
    session.hang = True
    with pytest.raises(CassandraCallFailed):
        await manager.execute("SELECT 1")
    await manager.stop()


# ---- open / closed (C1.3, C1.4) ----


async def test_three_failures_in_a_row_open_it(session: FakeSession) -> None:
    manager = await started(session)
    changes: list[tuple[bool, str]] = []
    manager.on_state_changed(lambda is_open, reason: changes.append((is_open, reason)))
    session.error = RuntimeError("down")
    for _ in range(3):
        with pytest.raises(CassandraCallFailed):
            await manager.execute("SELECT 1")
    assert manager.is_open and not manager.available
    assert manager.has_session  # still: health stays ok (docs/CHAT.md §3)
    assert changes == [(True, "failures")]
    calls = len(session.executed)
    with pytest.raises(CassandraUnavailable):  # skipped at once, Cassandra not touched
        await manager.execute("SELECT 1")
    assert len(session.executed) == calls
    await manager.stop()


async def test_a_success_resets_the_count(session: FakeSession) -> None:
    manager = await started(session)
    for _ in range(2):
        session.error = RuntimeError("down")
        for _ in range(2):
            with pytest.raises(CassandraCallFailed):
                await manager.execute("SELECT 1")
        session.error = None
        await manager.execute("SELECT 1")
    assert not manager.is_open
    await manager.stop()


async def test_a_failed_probe_opens_it_and_a_good_one_closes_it(session: FakeSession) -> None:
    manager = await started(session)
    changes: list[tuple[bool, str]] = []
    manager.on_state_changed(lambda is_open, reason: changes.append((is_open, reason)))
    session.probe_error = RuntimeError("no host available")
    await manager.probe_round()
    assert manager.is_open
    await manager.probe_round()  # still failing: stays open
    session.probe_error = None
    await manager.probe_round()
    assert not manager.is_open and manager.available
    assert changes == [(True, "probe_failed"), (False, "recovered")]
    await manager.stop()


async def test_a_failed_probe_is_logged_once_per_outage(
    session: FakeSession, caplog: pytest.LogCaptureFixture
) -> None:
    manager = await started(session)
    caplog.set_level(logging.WARNING, logger="chat_service.core.cassandra_manager")

    def probe_lines() -> int:
        return len([r for r in caplog.records if r.getMessage() == "cassandra probe failed"])

    session.probe_error = RuntimeError("no host available")
    for _ in range(5):
        await manager.probe_round()
    assert probe_lines() == 1  # not once a second for the whole outage
    session.probe_error = None
    await manager.probe_round()  # recovered: the next outage logs again
    session.probe_error = RuntimeError("no host available")
    await manager.probe_round()
    await manager.probe_round()
    assert probe_lines() == 2
    await manager.stop()


async def test_only_the_probe_closes_it(session: FakeSession) -> None:
    manager = await started(session)
    session.error = RuntimeError("down")
    for _ in range(3):
        with pytest.raises(CassandraCallFailed):
            await manager.execute("SELECT 1")
    session.error = None
    await asyncio.sleep(0.05)
    assert manager.is_open  # calls are skipped, nothing else closes it
    await manager.probe_round()
    assert not manager.is_open
    assert await manager.execute("SELECT 1") == [{"x": 1}]
    await manager.stop()


async def test_the_probe_loop_runs_on_its_own(session: FakeSession) -> None:
    manager = await started(
        session, probe_interval_seconds=0.02, outage_probe_interval_seconds=0.02
    )
    session.probe_error = RuntimeError("down")
    await eventually(lambda: _true(manager.is_open))
    session.probe_error = None
    await eventually(lambda: _true(not manager.is_open))
    await manager.stop()


async def test_a_listener_that_raises_is_skipped(session: FakeSession) -> None:
    manager = await started(session)
    seen: list[bool] = []

    def broken(is_open: bool, reason: str) -> None:
        raise ValueError("bug")

    manager.on_state_changed(broken)
    manager.on_state_changed(lambda is_open, reason: seen.append(is_open))
    session.probe_error = RuntimeError("down")
    await manager.probe_round()
    assert seen == [True]
    await manager.stop()


# ---- a real Cassandra ----


@needs_cassandra
async def test_the_real_driver(cassandra: CassandraManager) -> None:
    conv_id = uuid.uuid4()
    rows = await cassandra.execute(
        "INSERT INTO conversations (conv_id, first_bucket) VALUES (?, ?) IF NOT EXISTS",
        [conv_id, 202612],
    )
    assert rows[0]["[applied]"] is True
    again = await cassandra.execute(
        "INSERT INTO conversations (conv_id, first_bucket) VALUES (?, ?) IF NOT EXISTS",
        [conv_id, 202701],
    )
    assert again[0]["[applied]"] is False  # the existing row is returned, not overwritten
    [row] = await cassandra.execute(
        "SELECT first_bucket FROM conversations WHERE conv_id = ?", [conv_id]
    )
    assert row == {"first_bucket": 202612}
    await cassandra.probe_round()
    assert cassandra.available


def test_the_libev_reactor_loads() -> None:
    from cassandra.cluster import DefaultConnection
    from cassandra.io.libevreactor import LibevConnection

    assert DefaultConnection is LibevConnection  # the driver's wheel includes libev


async def test_a_slow_prepare_times_out(session: FakeSession) -> None:
    manager = await started(session, call_timeout_seconds=0.05)

    def slow_prepare(cql: str) -> Any:
        time.sleep(0.3)  # in the worker thread, as the driver's blocking prepare()
        return ("prepared", cql)

    session.prepare = slow_prepare  # type: ignore[method-assign]
    with pytest.raises(CassandraCallFailed):
        await manager.execute("SELECT 1")
    await manager.stop()


# ---- logs (C1.1, C1.8) ----


async def test_startup_logs_once_on_failure_and_once_on_success(
    caplog: pytest.LogCaptureFixture,
) -> None:
    attempts = 0
    session = FakeSession()

    def connect() -> FakeSession:
        nonlocal attempts
        attempts += 1
        if attempts < 4:
            raise ConnectionRefusedError("not yet")
        return session

    caplog.set_level(logging.INFO, logger="chat_service.core.cassandra_manager")
    manager = make_manager(connect)
    manager.start()
    await eventually(lambda: _true(manager.has_session))
    await manager.stop()
    lines = [r for r in caplog.records if r.name == "chat_service.core.cassandra_manager"]
    assert [r.getMessage() for r in lines] == ["waiting for cassandra", "cassandra: connected"]
    assert lines[0].__dict__["error"] == "ConnectionRefusedError"
    assert lines[1].__dict__["attempts"] == 4
    assert isinstance(lines[1].__dict__["seconds"], float)


async def test_the_driver_logs_are_de_duplicated_and_reset_on_recovery(
    session: FakeSession, caplog: pytest.LogCaptureFixture
) -> None:
    driver = logging.getLogger("cassandra.cluster")
    manager = await started(session)
    caplog.set_level(logging.WARNING, logger="cassandra")
    for _ in range(5):
        driver.warning("Error attempting to reconnect to %s", "10.0.0.1")
    assert len([r for r in caplog.records if r.name == "cassandra.cluster"]) == 1
    session.probe_error = RuntimeError("down")
    await manager.probe_round()  # open
    session.probe_error = None
    await manager.probe_round()  # closed: the filter starts fresh
    driver.warning("Error attempting to reconnect to %s", "10.0.0.1")
    assert len([r for r in caplog.records if r.name == "cassandra.cluster"]) == 2
    await manager.stop()
    assert manager.driver_log_filter not in driver.filters  # uninstalled


def test_the_reconnection_policy_retries_every_1_to_2_s_forever() -> None:
    from chat_service.core.cassandra_manager import JitteredReconnectionPolicy

    schedule = JitteredReconnectionPolicy(1.0, 2.0).new_schedule()
    delays = [next(schedule) for _ in range(1000)]  # never runs out
    assert all(1.0 <= d <= 2.0 for d in delays)
    assert len(set(delays)) > 1  # random, so pods don't retry in step
