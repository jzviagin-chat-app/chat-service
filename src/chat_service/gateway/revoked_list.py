"""The pod's own list of signed-out devices (docs/GATEWAY.md R4), in memory.

auth-service writes `revoked:device:<id>` into Redis for REVOKED_TTL_SECONDS (17 min: the 15 min
token lifetime + 30 s leeway + margin). The gateway keeps every one it has seen, so a device it
knows is refused without a Redis call, also while Redis is unavailable or after it lost its data.

Filled from the revoked checks that found a key, the close_device pushes and the periodic SCAN
(gateway/hub.py). An entry expires REVOKED_TTL_SECONDS after the pod FIRST saw it and is not
extended by later sightings: it was first seen at or after the revocation, so it never expires
before auth's key does. Expired entries count as absent at once and are dropped by `purge()`.
All methods are plain `def`: nothing here waits.
"""

import time
from collections.abc import Callable

from chat_service.config import REVOKED_TTL_SECONDS
from chat_service.core.metrics import REVOKED_CACHED


class RevokedList:
    def __init__(
        self,
        ttl_seconds: float = REVOKED_TTL_SECONDS,
        clock: Callable[[], float] = time.monotonic,  # replaced by the tests
    ) -> None:
        self._ttl = ttl_seconds
        self._clock = clock
        self._expiry: dict[str, float] = {}  # device id -> monotonic expiry time
        REVOKED_CACHED.set(0)

    def __len__(self) -> int:
        return len(self._expiry)

    def add(self, device_id: str) -> bool:
        """The device was seen signed out. A known, unexpired entry keeps its expiry.
        Returns True when the device was new to the list."""
        if self.has(device_id):
            return False
        self._expiry[device_id] = self._clock() + self._ttl
        REVOKED_CACHED.set(len(self._expiry))
        return True

    def has(self, device_id: str) -> bool:
        expiry = self._expiry.get(device_id)
        return expiry is not None and self._clock() < expiry

    def purge(self) -> None:
        """Drop the expired entries."""
        now = self._clock()
        self._expiry = {device: expiry for device, expiry in self._expiry.items() if now < expiry}
        REVOKED_CACHED.set(len(self._expiry))
