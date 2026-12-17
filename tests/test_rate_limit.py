"""The token bucket (gateway/rate_limit.py)."""

import time

from chat_service.gateway.rate_limit import TokenBucket


def test_a_burst_then_refusals() -> None:
    bucket = TokenBucket(rate=1, burst=3)
    assert [bucket.take() for _ in range(4)] == [True, True, True, False]


def test_tokens_refill_over_time() -> None:
    bucket = TokenBucket(rate=20, burst=1)
    assert bucket.take()
    assert not bucket.take()
    time.sleep(0.06)  # 20/s: one token per 50 ms
    assert bucket.take()
