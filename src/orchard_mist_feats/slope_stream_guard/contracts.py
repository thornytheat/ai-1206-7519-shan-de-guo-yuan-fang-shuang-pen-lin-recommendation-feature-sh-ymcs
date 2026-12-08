"""Data contracts for causal slope stream filtering and leakage prevention."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class TimestampParseError(ValueError):
    """Raised when an orchard telemetry or label timestamp cannot be parsed."""


@dataclass(frozen=True)
class SlopeTickRecord:
    """Single orchard slope microclimate observation with optional settled frost label."""

    tick_id: str
    slope_id: str
    ts_utc: str
    schema_version: str
    raw_fields: dict[str, Any]
    dawn_frost_loss_pct: float | None = None
    label_settled_ts_utc: str | None = None
    sprinkler_activated_post: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize record back into a JSON-compatible mapping."""
        return {
            "tick_id": self.tick_id,
            "slope_id": self.slope_id,
            "ts_utc": self.ts_utc,
            "schema_version": self.schema_version,
            "raw_fields": dict(self.raw_fields),
            "dawn_frost_loss_pct": self.dawn_frost_loss_pct,
            "label_settled_ts_utc": self.label_settled_ts_utc,
            "sprinkler_activated_post": self.sprinkler_activated_post,
        }


@dataclass(frozen=True)
class CausalViolationEvent:
    """Diagnostic record describing a future observation or label blocked by causal cutoff."""

    tick_id: str
    reason_code: str
    observed_epoch: int
    decision_epoch: int
    detail: str

    def to_dict(self) -> dict[str, Any]:
        """Return JSON-serializable representation of the violation."""
        return {
            "tick_id": self.tick_id,
            "reason_code": self.reason_code,
            "observed_epoch": self.observed_epoch,
            "decision_epoch": self.decision_epoch,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class GuardedTick:
    """Sanitized slope tick guaranteed to precede or match the decision watermark."""

    tick_id: str
    slope_id: str
    epoch_sec: int
    schema_version: str
    raw_fields: dict[str, Any]
    settled_frost_loss_pct: float | None
    label_redacted: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize guarded tick for downstream schema alignment."""
        return {
            "tick_id": self.tick_id,
            "slope_id": self.slope_id,
            "epoch_sec": self.epoch_sec,
            "schema_version": self.schema_version,
            "raw_fields": dict(self.raw_fields),
            "settled_frost_loss_pct": self.settled_frost_loss_pct,
            "label_redacted": self.label_redacted,
        }


@dataclass(frozen=True)
class CausalPrefixSummary:
    """Causal prefix bundle emitted strictly from records <= decision_ts_utc."""

    slope_id: str
    decision_epoch_sec: int
    decision_ts_utc: str
    accepted_ticks: tuple[GuardedTick, ...]
    dropped_future_count: int
    redacted_label_count: int
    historical_frost_loss_rate: float | None
    settled_label_count: int
    latest_tick_epoch_sec: int | None
    prefix_digest: str
    violations: tuple[CausalViolationEvent, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize causal summary to JSON dictionary."""
        return {
            "slope_id": self.slope_id,
            "decision_epoch_sec": self.decision_epoch_sec,
            "decision_ts_utc": self.decision_ts_utc,
            "accepted_count": len(self.accepted_ticks),
            "accepted_ticks": [t.to_dict() for t in self.accepted_ticks],
            "dropped_future_count": self.dropped_future_count,
            "redacted_label_count": self.redacted_label_count,
            "historical_frost_loss_rate": self.historical_frost_loss_rate,
            "settled_label_count": self.settled_label_count,
            "latest_tick_epoch_sec": self.latest_tick_epoch_sec,
            "prefix_digest": self.prefix_digest,
            "violations": [v.to_dict() for v in self.violations],
        }
