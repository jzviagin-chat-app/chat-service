"""The Redis circuit breaker (docs/GATEWAY.md R8). Outage mode = the breaker is open.

It opens on the first of:
  connection  the pub/sub connection for gateway:<id> broke
  failures    3 Redis calls in a row failed (a success resets the count)
  marker      revoked:synced is missing: Redis lost its data, so the revoked list can't be trusted
  probe_lost  the probe the last heartbeat published on gateway:<id> never reached our listener:
              its connection is dead (sign-out pushes may have been missed)

While it is open, Redis calls are skipped at once (registry.py), so a dead Redis never makes every
frame wait for a timeout. There is no half-open state: only the heartbeat probes Redis, and only
the hub closes the breaker, when the heartbeat fully succeeds (hub.py).
"""

import asyncio
import logging
from typing import Literal

from chat_service.core.metrics import BREAKER_OPENINGS, REDIS_OUTAGE

log = logging.getLogger(__name__)

Trigger = Literal["connection", "failures", "marker", "probe_lost"]


class RedisBreaker:
    def __init__(self, failure_threshold: int) -> None:
        self._threshold = failure_threshold
        self.failures_in_a_row = 0
        self.open = False
        self.opened = asyncio.Event()  # wakes the heartbeat loop up to switch to 3 s
        REDIS_OUTAGE.set(0)

    def record_success(self) -> None:
        self.failures_in_a_row = 0

    def record_failure(self, during: str) -> None:
        self.failures_in_a_row += 1
        log.warning(
            "redis call failed",
            extra={"during": during, "failures_in_a_row": self.failures_in_a_row},
        )
        if self.failures_in_a_row >= self._threshold:
            self.trip("failures")

    def trip(self, trigger: Trigger) -> None:
        """Open the breaker (only the first trigger of an outage is counted)."""
        if self.open:
            return
        self.open = True
        self.opened.set()
        BREAKER_OPENINGS.labels(trigger).inc()
        REDIS_OUTAGE.set(1)
        log.warning("redis outage: on", extra={"trigger": trigger})

    def close(self) -> None:
        self.open = False
        self.failures_in_a_row = 0
        self.opened.clear()
        REDIS_OUTAGE.set(0)
        log.info("redis outage: off")
