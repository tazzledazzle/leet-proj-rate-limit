"""Sliding Window and Token Bucket algorithms.

State objects are not thread-safe on their own: RateLimiter serialises access.
"""

import math
from collections import deque
from dataclasses import dataclass
from typing import Protocol

from ratelimiter.models import Decision

# Tolerance for float drift, so waiting exactly retry_after is always enough.
EPSILON = 1e-9


class LimiterState(Protocol):
    capacity: int

    def try_acquire(self, cost: int, now: float) -> Decision: ...

    def remaining(self, now: float) -> int: ...

    def reset_after(self, now: float) -> float: ...


class StrategyConfig(Protocol):
    def create(self, now: float) -> LimiterState: ...


def _require_positive_int(name: str, value: object) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {value!r}")


def _require_positive_number(name: str, value: float) -> None:
    if not (math.isfinite(value) and value > 0):
        raise ValueError(f"{name} must be a positive finite number, got {value!r}")


@dataclass(frozen=True)
class SlidingWindowConfig:
    """Admit at most `limit` units in any span of `window_seconds`."""

    limit: int
    window_seconds: float

    def __post_init__(self) -> None:
        _require_positive_int("limit", self.limit)
        _require_positive_number("window_seconds", self.window_seconds)

    def create(self, now: float) -> "SlidingWindowState":
        return SlidingWindowState(self)


@dataclass(frozen=True)
class TokenBucketConfig:
    """Bursts of up to `capacity` units, refilled at `refill_rate` units per second."""

    capacity: int
    refill_rate: float

    def __post_init__(self) -> None:
        _require_positive_int("capacity", self.capacity)
        _require_positive_number("refill_rate", self.refill_rate)

    def create(self, now: float) -> "TokenBucketState":
        return TokenBucketState(self, now)


class SlidingWindowState:
    """Sliding window log: exact, at the price of one entry per admitted request."""

    def __init__(self, config: SlidingWindowConfig) -> None:
        self.capacity = config.limit
        self._window = config.window_seconds
        self._log: deque[tuple[float, int]] = deque()
        self._used = 0

    def _expire(self, now: float) -> None:
        while self._log and self._log[0][0] + self._window - now <= EPSILON:
            _, cost = self._log.popleft()
            self._used -= cost

    def _wait_for(self, cost: int, now: float) -> float | None:
        if cost > self.capacity:
            return None
        excess = self._used + cost - self.capacity
        for timestamp, entry_cost in self._log:
            excess -= entry_cost
            if excess <= 0:
                return timestamp + self._window - now
        raise AssertionError("unreachable: expiring the whole log frees enough room")

    def try_acquire(self, cost: int, now: float) -> Decision:
        self._expire(now)
        allowed = self._used + cost <= self.capacity
        if allowed:
            self._log.append((now, cost))
            self._used += cost
        return Decision(
            allowed=allowed,
            remaining=self.capacity - self._used,
            retry_after=0.0 if allowed else self._wait_for(cost, now),
            reset_after=self.reset_after(now),
        )

    def remaining(self, now: float) -> int:
        self._expire(now)
        return self.capacity - self._used

    def reset_after(self, now: float) -> float:
        self._expire(now)
        return self._log[-1][0] + self._window - now if self._log else 0.0


class TokenBucketState:
    """Token bucket with lazy, continuous refill. Starts full."""

    def __init__(self, config: TokenBucketConfig, now: float) -> None:
        self.capacity = config.capacity
        self._rate = config.refill_rate
        self._tokens = float(config.capacity)
        self._updated = now

    def _refill(self, now: float) -> None:
        elapsed = now - self._updated
        self._tokens = min(float(self.capacity), self._tokens + elapsed * self._rate)
        self._updated = now

    def try_acquire(self, cost: int, now: float) -> Decision:
        self._refill(now)
        allowed = self._tokens + EPSILON >= cost
        if allowed:
            self._tokens = max(0.0, self._tokens - cost)
            retry_after = 0.0
        elif cost > self.capacity:
            retry_after = None
        else:
            retry_after = (cost - self._tokens) / self._rate
        return Decision(
            allowed=allowed,
            remaining=self.remaining(now),
            retry_after=retry_after,
            reset_after=self.reset_after(now),
        )

    def remaining(self, now: float) -> int:
        self._refill(now)
        return math.floor(self._tokens + EPSILON)

    def reset_after(self, now: float) -> float:
        self._refill(now)
        deficit = self.capacity - self._tokens
        return deficit / self._rate if deficit > EPSILON else 0.0
