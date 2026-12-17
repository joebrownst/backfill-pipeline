"""Retry policy for transient partition failures."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff with a hard cap on attempts and delay."""

    attempts: int = 3
    base_delay: float = 0.5
    max_delay: float = 10.0

    def __post_init__(self) -> None:
        if self.attempts < 1:
            raise ValueError("attempts must be at least 1")
        if self.base_delay < 0 or self.max_delay < 0:
            raise ValueError("delays must be non-negative")

    def delay_for(self, failed_attempt: int) -> float:
        """Delay before the next attempt after `failed_attempt` (1-based)."""
        if failed_attempt < 1:
            raise ValueError("failed_attempt must be at least 1")
        return min(self.base_delay * (2 ** (failed_attempt - 1)), self.max_delay)
