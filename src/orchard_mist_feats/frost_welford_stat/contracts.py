"""Contracts for Welford channel accumulators and stabilized z-score outputs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class ChannelAccumulator:
    """Mutable single-pass Welford state for one microclimate signal channel."""

    channel_name: str
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0
    min_val: float | None = None
    max_val: float | None = None

    def update(self, value: float) -> None:
        """Incorporate one observation using numerically stable Welford recurrence."""
        x = float(value)
        self.count += 1
        delta = x - self.mean
        self.mean += delta / self.count
        delta2 = x - self.mean
        self.m2 += delta * delta2
        if self.min_val is None or x < self.min_val:
            self.min_val = x
        if self.max_val is None or x > self.max_val:
            self.max_val = x

    def merge(self, other: "ChannelAccumulator") -> "ChannelAccumulator":
        """Combine two independent Welford accumulators using Chan's parallel formula."""
        if other.count == 0:
            return ChannelAccumulator(
                channel_name=self.channel_name,
                count=self.count,
                mean=self.mean,
                m2=self.m2,
                min_val=self.min_val,
                max_val=self.max_val,
            )
        if self.count == 0:
            return ChannelAccumulator(
                channel_name=other.channel_name,
                count=other.count,
                mean=other.mean,
                m2=other.m2,
                min_val=other.min_val,
                max_val=other.max_val,
            )
        total = self.count + other.count
        delta = other.mean - self.mean
        combined_mean = self.mean + delta * (other.count / total)
        combined_m2 = self.m2 + other.m2 + (delta * delta) * (self.count * other.count / total)
        min_v = self.min_val if other.min_val is None else (
            other.min_val if self.min_val is None else min(self.min_val, other.min_val)
        )
        max_v = self.max_val if other.max_val is None else (
            other.max_val if self.max_val is None else max(self.max_val, other.max_val)
        )
        return ChannelAccumulator(
            channel_name=self.channel_name,
            count=total,
            mean=combined_mean,
            m2=combined_m2,
            min_val=min_v,
            max_val=max_v,
        )


@dataclass(frozen=True)
class WelfordChannelStats:
    """Frozen statistical snapshot for one microclimate channel."""

    channel_name: str
    count: int
    mean: float
    variance: float
    std: float
    is_constant: bool
    min_val: float | None
    max_val: float | None

    def to_dict(self) -> dict[str, Any]:
        """Serialize channel statistics to dictionary."""
        return {
            "channel_name": self.channel_name,
            "count": self.count,
            "mean": self.mean,
            "variance": self.variance,
            "std": self.std,
            "is_constant": self.is_constant,
            "min_val": self.min_val,
            "max_val": self.max_val,
        }


@dataclass(frozen=True)
class WelfordNormalizationResult:
    """Normalized channel matrix alongside fitted statistics and zero-variance diagnostics."""

    channels: tuple[str, ...]
    stats: dict[str, WelfordChannelStats]
    z_rows: tuple[dict[str, float], ...]
    zero_variance_channels: tuple[str, ...] = field(default_factory=tuple)
    reason_codes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize normalization bundle to JSON-ready mapping."""
        return {
            "channels": list(self.channels),
            "stats": {k: v.to_dict() for k, v in self.stats.items()},
            "z_rows": [dict(r) for r in self.z_rows],
            "zero_variance_channels": list(self.zero_variance_channels),
            "reason_codes": list(self.reason_codes),
        }
