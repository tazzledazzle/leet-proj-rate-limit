import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from ratelimiter import (
    RateLimiter,
    SlidingWindowConfig,
    Stats,
    TokenBucketConfig,
    UnknownResourceError,
)

CONFIGS = [
    SlidingWindowConfig(limit=100, window_seconds=60),
    TokenBucketConfig(capacity=100, refill_rate=1),
]


@pytest.fixture
def limiter(clock):
    return RateLimiter(
        {
            "chat": TokenBucketConfig(capacity=2, refill_rate=1),
            "embed": SlidingWindowConfig(limit=3, window_seconds=10),
        },
        clock=clock,
    )


def test_clients_and_resources_are_isolated(limiter):
    assert limiter.acquire("a", "chat", 2).allowed
    assert not limiter.acquire("a", "chat").allowed
    assert limiter.acquire("b", "chat").allowed
    assert limiter.acquire("a", "embed").remaining == 2


def test_recovery_follows_the_clock(limiter, clock):
    limiter.acquire("a", "chat", 2)
    clock.advance(1)
    assert limiter.acquire("a", "chat").allowed


def test_unknown_resource(limiter):
    with pytest.raises(UnknownResourceError):
        limiter.acquire("a", "nope")
    assert limiter.stats().total == 0


def test_default_config_covers_other_resources(clock):
    limiter = RateLimiter(default=SlidingWindowConfig(limit=1, window_seconds=1), clock=clock)
    assert limiter.acquire("a", "anything").allowed
    assert not limiter.acquire("a", "anything").allowed


@pytest.mark.parametrize("bad", [0, -1, 1.5, True])
def test_invalid_cost(limiter, bad):
    with pytest.raises(ValueError):
        limiter.acquire("a", "chat", bad)
    assert limiter.stats().total == 0


def test_statistics_and_filters(limiter):
    limiter.acquire("a", "chat", 2)
    limiter.acquire("a", "chat", 1)
    limiter.acquire("b", "embed", 3)
    assert limiter.stats("a") == Stats(1, 1, 2, 1)
    assert limiter.stats(resource="embed") == Stats(1, 0, 3, 0)
    assert limiter.stats() == Stats(2, 1, 5, 1)
    assert limiter.stats("nobody") == Stats()


def test_snapshot(limiter, clock):
    limiter.acquire("a", "chat", 2)
    clock.advance(1)
    (row,) = limiter.snapshot()
    assert (row.client_id, row.resource, row.capacity, row.remaining) == ("a", "chat", 2, 1)
    assert row.reset_after == pytest.approx(1)


def test_eviction_keeps_statistics(limiter, clock, monkeypatch):
    limiter.acquire("a", "chat")
    limiter.acquire("b", "embed")
    clock.advance(5)  # chat has refilled; embed is still inside its window
    seen = []

    def evict_if_full(*, is_idle, idle_seconds):
        seen.append(idle_seconds)
        return is_idle

    monkeypatch.setattr(limiter, "should_evict", evict_if_full)
    assert limiter.evict_idle() == 1
    assert seen == [5, 5]
    assert limiter.stats().allowed == 2
    assert [row.remaining for row in limiter.snapshot()] == [2, 2]


@pytest.fixture
def aggressive_switching():
    """Make the interpreter switch threads often, to provoke races."""
    previous = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(previous)


@pytest.mark.parametrize("config", CONFIGS)
def test_concurrent_requests_never_exceed_the_limit(config, clock, aggressive_switching):
    limiter = RateLimiter(default=config, clock=clock)  # frozen clock: no recovery
    threads, per_thread = 16, 50
    start = threading.Barrier(threads)

    def worker(_):
        start.wait()
        return sum(limiter.acquire("shared", "chat").allowed for _ in range(per_thread))

    with ThreadPoolExecutor(max_workers=threads) as pool:
        admitted = sum(pool.map(worker, range(threads)))

    assert admitted == 100
    assert limiter.stats() == Stats(100, threads * per_thread - 100, 100, 700)
