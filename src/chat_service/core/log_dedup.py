"""RepeatFilter: keeps a library's logs, without floods (docs/CHAT.md C1.8).

Generic infrastructure: it knows nothing about Cassandra. During an outage a driver may log the same
failure every second; this filter lets the first one through (with its traceback), drops the
repeats for a while, then lets one through again with how many were dropped:

    first record of a message      passes as is
    repeats within WINDOW          dropped (counted)
    the next one after WINDOW      passes, with " (repeated N times)" added; a new window starts

A "message" is the logger's name plus the message template (`record.msg`, before its %-arguments
are filled in), so "cannot reach %s" with different hosts counts as one message. Different
messages never suppress each other. `reset()` forgets everything (e.g. when the outage is over).

The driver logs from its own threads, so `filter` and `reset` take a lock. The table holds at most
MAX_MESSAGES messages: when it is full, the ones whose window has passed are forgotten first (their
next record would pass anyway), then the oldest.

Install it on the loggers whose records it should see (`install`): a filter on a logger only sees
records logged on that very logger, not on its children.
"""

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import override

DEFAULT_WINDOW_SECONDS = 300.0  # 5 min
MAX_MESSAGES = 1000


@dataclass
class _Seen:
    passed_at: float  # when the last record of this message passed
    dropped: int = 0  # repeats dropped since then


class RepeatFilter(logging.Filter):
    def __init__(
        self,
        window_seconds: float = DEFAULT_WINDOW_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        max_messages: int = MAX_MESSAGES,
    ) -> None:
        super().__init__()
        self._window = window_seconds
        self._clock = clock
        self._max_messages = max_messages
        self._lock = threading.Lock()
        self._seen: dict[tuple[str, str], _Seen] = {}
        self._installed_on: list[logging.Logger] = []

    @override
    def filter(self, record: logging.LogRecord) -> bool:
        with self._lock:
            return self._filter(record)

    def _filter(self, record: logging.LogRecord) -> bool:
        key = (record.name, str(record.msg))
        now = self._clock()
        seen = self._seen.get(key)
        if seen is None:
            if len(self._seen) >= self._max_messages:
                self._make_room(now)
            self._seen[key] = _Seen(passed_at=now)
            return True
        if now - seen.passed_at < self._window:
            seen.dropped += 1
            return False
        if seen.dropped:
            # Fill in the arguments now, so the added text can't upset %-formatting.
            record.msg = f"{record.getMessage()} (repeated {seen.dropped} times)"
            record.args = None
        self._seen[key] = _Seen(passed_at=now)
        return True

    def _make_room(self, now: float) -> None:
        """The table is full: forget the messages whose window has passed; if none has, the one
        that passed longest ago."""
        passed = [key for key, seen in self._seen.items() if now - seen.passed_at >= self._window]
        for key in passed:
            del self._seen[key]
        if not passed:
            oldest = min(self._seen, key=lambda key: self._seen[key].passed_at)
            del self._seen[oldest]

    def reset(self) -> None:
        """Forget every message: the next record of each passes again."""
        with self._lock:
            self._seen.clear()

    def install(self, prefix: str) -> None:
        """Add this filter to the logger `prefix` and every existing logger below it (e.g.
        "cassandra" and "cassandra.cluster"). Loggers created later aren't covered: call it after
        the library's modules are imported."""
        names = [prefix] + [
            name for name in logging.Logger.manager.loggerDict if name.startswith(prefix + ".")
        ]
        for name in names:
            logger = logging.getLogger(name)
            logger.addFilter(self)
            self._installed_on.append(logger)

    def uninstall(self) -> None:
        for logger in self._installed_on:
            logger.removeFilter(self)
        self._installed_on = []
