"""Thread-safe rate limiter keyed by (client, resource)."""

import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from ratelimiter.models import Decision, KeyStatus, Stats
from ratelimiter.strategies import LimiterState, StrategyConfig

Key = tuple[str, str]


class UnknownResourceError(LookupError):
    """Raised for a resource with no configured strategy and no default."""


@dataclass
class _Entry:
    state: LimiterState
    last_seen: float


class RateLimiter:
    """Independent limits for every (client, resource) pair.

    One lock guards all shared state, so a decision and its statistics are
    updated atomically and aggregate reads see a consistent snapshot.
    """

    def __init__(
        self,
        resources: Mapping[str, StrategyConfig] | None = None,
        *,
        default: StrategyConfig | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._resources = dict(resources or {})
        self._default = default
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: dict[Key, _Entry] = {}
        self._stats: dict[Key, Stats] = {}

    @property
    def resources(self) -> list[str]:
        return sorted(self._resources)

    def _config_for(self, resource: str) -> StrategyConfig:
        config = self._resources.get(resource, self._default)
        if config is None:
            raise UnknownResourceError(resource)
        return config

    def acquire(self, client_id: str, resource: str, cost: int = 1) -> Decision:
        """Try to consume `cost` units. Rejected requests consume nothing."""
        if not isinstance(cost, int) or isinstance(cost, bool) or cost <= 0:
            raise ValueError(f"cost must be a positive integer, got {cost!r}")
        config = self._config_for(resource)
        key = (client_id, resource)
        with self._lock:
            # Read the clock under the lock so timestamps never go backwards.
            now = self._clock()
            entry = self._entries.get(key)
            if entry is None:
                entry = self._entries[key] = _Entry(config.create(now), now)
            entry.last_seen = now
            decision = entry.state.try_acquire(cost, now)
            self._stats[key] = self._stats.get(key, Stats()).record(decision.allowed, cost)
            return decision

    def stats(self, client_id: str | None = None, resource: str | None = None) -> Stats:
        """Sum the counters for every key matching the filters."""
        with self._lock:
            return sum(
                (
                    stats
                    for (client, res), stats in self._stats.items()
                    if client_id in (None, client) and resource in (None, res)
                ),
                Stats(),
            )

    def snapshot(self) -> list[KeyStatus]:
        """Current capacity and counters for every key ever seen."""
        with self._lock:
            now = self._clock()
            result = []
            for key in sorted(self._stats):
                entry = self._entries.get(key)
                # An evicted key behaves like a new one: full capacity.
                state = entry.state if entry else self._config_for(key[1]).create(now)
                result.append(
                    KeyStatus(
                        client_id=key[0],
                        resource=key[1],
                        capacity=state.capacity,
                        remaining=state.remaining(now),
                        reset_after=state.reset_after(now),
                        stats=self._stats[key],
                    )
                )
            return result

    def should_evict(self, *, is_idle: bool, idle_seconds: float) -> bool:
        """Decide whether to discard the limiter state for one key.

        `is_idle` is True when the key is back to full capacity, so dropping it
        cannot change any future decision. `idle_seconds` is the time since the
        key's last request. Statistics are kept either way.
        """
        # TODO(rl-7tg.12): choose the eviction policy. Until then, keep everything.
        return False

    def evict_idle(self) -> int:
        """Drop state for keys chosen by should_evict; return how many."""
        with self._lock:
            now = self._clock()
            doomed = [
                key
                for key, entry in self._entries.items()
                if self.should_evict(
                    is_idle=entry.state.reset_after(now) == 0.0,
                    idle_seconds=now - entry.last_seen,
                )
            ]
            for key in doomed:
                del self._entries[key]
            return len(doomed)
