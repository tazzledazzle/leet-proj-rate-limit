"""Value objects returned by the limiter."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Decision:
    """Outcome of a single acquire call."""

    allowed: bool
    remaining: int
    """Whole units that could still be admitted right now."""
    retry_after: float | None
    """Seconds until this cost would fit: 0 if admitted, None if it never can."""
    reset_after: float
    """Seconds until the key is back to full capacity."""


@dataclass(frozen=True)
class Stats:
    """Counters for one key, or the sum over several keys."""

    allowed: int = 0
    rejected: int = 0
    units_allowed: int = 0
    units_rejected: int = 0

    @property
    def total(self) -> int:
        return self.allowed + self.rejected

    def record(self, allowed: bool, cost: int) -> "Stats":
        """Return a copy that includes one more request."""
        if allowed:
            return Stats(
                self.allowed + 1,
                self.rejected,
                self.units_allowed + cost,
                self.units_rejected,
            )
        return Stats(
            self.allowed,
            self.rejected + 1,
            self.units_allowed,
            self.units_rejected + cost,
        )

    def __add__(self, other: "Stats") -> "Stats":
        return Stats(
            self.allowed + other.allowed,
            self.rejected + other.rejected,
            self.units_allowed + other.units_allowed,
            self.units_rejected + other.units_rejected,
        )


@dataclass(frozen=True)
class KeyStatus:
    """Point-in-time view of one (client, resource) pair."""

    client_id: str
    resource: str
    capacity: int
    remaining: int
    reset_after: float
    stats: Stats
