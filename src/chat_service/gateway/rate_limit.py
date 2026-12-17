"""A token bucket per socket (in memory): `rate` frames per second on average, bursts up to
`burst`. Each frame takes one token; tokens refill continuously. No token -> frame refused."""

import time


class TokenBucket:
    def __init__(self, rate: float, burst: int) -> None:
        self._rate = rate
        self._burst = float(burst)
        self._tokens = float(burst)  # a new socket may send a full burst at once
        self._updated = time.monotonic()

    def take(self) -> bool:
        """Take one token if there is one. True = the frame may pass."""
        now = time.monotonic()
        self._tokens = min(self._burst, self._tokens + (now - self._updated) * self._rate)
        self._updated = now
        if self._tokens >= 1:
            self._tokens -= 1
            return True
        return False
