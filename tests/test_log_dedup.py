"""RepeatFilter (core/log_dedup.py, docs/CHAT.md C1.8): repeated log lines, deduplicated."""

import logging
import sys

import pytest

from chat_service.core.log_dedup import RepeatFilter


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


def record(
    msg: str, *args: object, name: str = "lib.cluster", exc: bool = False
) -> logging.LogRecord:
    exc_info = None
    if exc:
        try:
            raise ConnectionRefusedError("no host")
        except ConnectionRefusedError:
            exc_info = sys.exc_info()
    return logging.LogRecord(name, logging.WARNING, "f.py", 1, msg, args or None, exc_info)


def test_the_first_passes_with_its_traceback(clock: Clock) -> None:
    f = RepeatFilter(clock=clock)
    first = record("cannot reach %s", "10.0.0.1", exc=True)
    assert f.filter(first)
    assert first.exc_info is not None
    assert first.getMessage() == "cannot reach 10.0.0.1"


def test_repeats_within_5_min_are_dropped(clock: Clock) -> None:
    f = RepeatFilter(clock=clock)
    assert f.filter(record("cannot reach %s", "10.0.0.1"))
    for _ in range(10):
        clock.now += 29  # 290 s in all
        assert not f.filter(record("cannot reach %s", "10.0.0.2"))  # same template


def test_after_5_min_one_passes_with_the_count(clock: Clock) -> None:
    f = RepeatFilter(clock=clock)
    f.filter(record("cannot reach %s", "h"))
    for _ in range(7):
        clock.now += 10
        f.filter(record("cannot reach %s", "h"))
    clock.now = 1000.0 + 300
    later = record("cannot reach %s", "h")
    assert f.filter(later)
    assert later.getMessage() == "cannot reach h (repeated 7 times)"
    clock.now += 1
    assert not f.filter(record("cannot reach %s", "h"))  # a new window started


def test_after_5_min_without_repeats_nothing_is_added(clock: Clock) -> None:
    f = RepeatFilter(clock=clock)
    f.filter(record("once"))
    clock.now += 301
    again = record("once")
    assert f.filter(again)
    assert again.getMessage() == "once"


def test_a_percent_sign_in_the_message_survives(clock: Clock) -> None:
    f = RepeatFilter(clock=clock)
    f.filter(record("load %s", "100%"))
    f.filter(record("load %s", "100%"))
    clock.now += 300
    later = record("load %s", "100%")
    assert f.filter(later)
    assert later.getMessage() == "load 100% (repeated 1 times)"


def test_a_different_message_passes(clock: Clock) -> None:
    f = RepeatFilter(clock=clock)
    assert f.filter(record("cannot reach %s", "h"))
    assert f.filter(record("pool for %s is down", "h"))  # another template
    assert f.filter(record("cannot reach %s", "h", name="lib.pool"))  # another logger
    assert not f.filter(record("cannot reach %s", "h"))


def test_reset_starts_fresh(clock: Clock) -> None:
    f = RepeatFilter(clock=clock)
    f.filter(record("cannot reach %s", "h"))
    f.filter(record("cannot reach %s", "h"))
    f.reset()  # e.g. the outage is over
    fresh = record("cannot reach %s", "h")
    assert f.filter(fresh)
    assert fresh.getMessage() == "cannot reach h"  # no count from the old outage


def test_install_covers_the_child_loggers() -> None:
    child = logging.getLogger("dedup_test_lib.cluster")
    f = RepeatFilter()
    f.install("dedup_test_lib")
    try:
        assert f in logging.getLogger("dedup_test_lib").filters
        assert f in child.filters
        assert f not in logging.getLogger("dedup_test_libx").filters
    finally:
        f.uninstall()
    assert f not in child.filters


def test_the_table_is_capped_dropping_passed_windows_first(clock: Clock) -> None:
    f = RepeatFilter(clock=clock, max_messages=3)
    f.filter(record("old"))
    clock.now += 301  # "old"'s window has passed
    f.filter(record("a"))
    f.filter(record("b"))
    assert f.filter(record("c"))  # full: "old" is forgotten, "a" and "b" stay
    assert not f.filter(record("a"))
    assert not f.filter(record("b"))


def test_the_table_is_capped_dropping_the_oldest(clock: Clock) -> None:
    f = RepeatFilter(clock=clock, max_messages=2)
    f.filter(record("a"))
    clock.now += 1
    f.filter(record("b"))
    clock.now += 1
    assert f.filter(record("c"))  # full, no window passed: the oldest ("a") goes
    assert not f.filter(record("b"))
    assert not f.filter(record("c"))
    assert f.filter(record("a"))  # forgotten: passes again


def test_many_threads_at_once() -> None:
    import threading

    f = RepeatFilter(max_messages=50)
    passed: list[bool] = []
    lock = threading.Lock()

    def log_many(thread: int) -> None:
        for i in range(500):
            result = f.filter(record(f"message {i % 100}"))
            if result:
                with lock:
                    passed.append(result)
        if thread == 0:
            f.reset()

    threads = [threading.Thread(target=log_many, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert passed  # no crash (e.g. "dictionary changed size during iteration")
    assert len(f._seen) <= 50
