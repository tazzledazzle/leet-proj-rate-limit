import math

import pytest

from ratelimiter import SlidingWindowConfig, TokenBucketConfig


class TestSlidingWindow:
    def test_exhaustion_and_rejection(self):
        state = SlidingWindowConfig(limit=3, window_seconds=10).create(0)
        assert [state.try_acquire(1, t).remaining for t in (0, 1, 2)] == [2, 1, 0]
        rejected = state.try_acquire(1, 3)
        assert not rejected.allowed
        assert rejected.remaining == 0
        assert rejected.retry_after == pytest.approx(7)
        assert rejected.reset_after == pytest.approx(9)

    def test_partial_recovery(self):
        state = SlidingWindowConfig(limit=3, window_seconds=10).create(0)
        for t in (0, 1, 2):
            state.try_acquire(1, t)
        assert state.remaining(9.9) == 0
        assert state.remaining(10) == 1
        assert state.remaining(11) == 2
        assert state.remaining(12) == 3
        assert state.reset_after(12) == 0

    def test_weighted_retry_waits_for_enough_entries(self):
        state = SlidingWindowConfig(limit=10, window_seconds=10).create(0)
        state.try_acquire(4, 0)
        state.try_acquire(4, 5)
        # 7 units need both entries to expire.
        assert state.try_acquire(7, 6).retry_after == pytest.approx(9)

    def test_rejections_consume_nothing(self):
        state = SlidingWindowConfig(limit=5, window_seconds=10).create(0)
        state.try_acquire(4, 0)
        assert not state.try_acquire(2, 1).allowed
        assert state.try_acquire(1, 1).allowed

    def test_waiting_retry_after_is_enough(self):
        state = SlidingWindowConfig(limit=1, window_seconds=0.3).create(0.1)
        state.try_acquire(1, 0.1)
        wait = state.try_acquire(1, 0.2).retry_after
        assert state.try_acquire(1, 0.2 + wait).allowed


class TestTokenBucket:
    def test_burst_then_continuous_refill(self):
        state = TokenBucketConfig(capacity=5, refill_rate=2).create(0)
        assert state.try_acquire(5, 0).remaining == 0
        rejected = state.try_acquire(2, 0.25)
        assert not rejected.allowed
        assert rejected.remaining == 0
        assert rejected.retry_after == pytest.approx(0.75)
        assert state.try_acquire(2, 1.0).allowed

    def test_fractions_accumulate_across_calls(self):
        state = TokenBucketConfig(capacity=1, refill_rate=1).create(0)
        state.try_acquire(1, 0)
        for step in range(1, 10):
            assert not state.try_acquire(1, step / 10).allowed
        assert state.try_acquire(1, 1.0).allowed

    def test_refill_is_capped(self):
        state = TokenBucketConfig(capacity=5, refill_rate=2).create(0)
        state.try_acquire(1, 0)
        assert state.remaining(1000) == 5
        assert state.reset_after(1000) == 0

    def test_reset_after(self):
        state = TokenBucketConfig(capacity=10, refill_rate=2).create(0)
        assert state.try_acquire(4, 0).reset_after == pytest.approx(2)


@pytest.mark.parametrize(
    "config",
    [SlidingWindowConfig(limit=3, window_seconds=1), TokenBucketConfig(capacity=3, refill_rate=1)],
)
def test_cost_above_capacity_can_never_succeed(config):
    decision = config.create(0).try_acquire(4, 0)
    assert not decision.allowed
    assert decision.retry_after is None
    assert decision.remaining == 3


@pytest.mark.parametrize("bad", [0, -1, 1.5, True])
def test_capacity_must_be_positive_int(bad):
    with pytest.raises(ValueError):
        SlidingWindowConfig(limit=bad, window_seconds=1)
    with pytest.raises(ValueError):
        TokenBucketConfig(capacity=bad, refill_rate=1)


@pytest.mark.parametrize("bad", [0, -1, math.inf, math.nan])
def test_durations_and_rates_must_be_positive_and_finite(bad):
    with pytest.raises(ValueError):
        SlidingWindowConfig(limit=1, window_seconds=bad)
    with pytest.raises(ValueError):
        TokenBucketConfig(capacity=1, refill_rate=bad)
