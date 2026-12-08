"""Contracts for offline orchard drift detection and frost-alert calibration probing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class EvaluationSliceInput:
    """Single slope/elevation evaluation slice containing frost logits and binary labels."""

    slice_id: str
    records: tuple[dict[str, Any], ...]

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "EvaluationSliceInput":
        """Build EvaluationSliceInput from JSON mapping."""
        slice_id = str(payload.get("slice_id") or "default_slice")
        recs = tuple(dict(r) for r in payload.get("records", []))
        return cls(slice_id=slice_id, records=recs)


@dataclass(frozen=True)
class SliceCalibrationMetrics:
    """Calibration and classification probe output for one orchard evaluation slice."""

    slice_id: str
    bucket_status: str
    sample_count: int
    positive_count: int
    negative_count: int
    precision: float | None
    recall: float | None
    f1: float | None
    pr_auc: float | None
    ece: float | None
    brier_score: float | None
    false_positive_rate: float | None
    alert_rate: float | None

    def to_dict(self) -> dict[str, Any]:
        """Serialize slice calibration metrics."""
        return {
            "slice_id": self.slice_id,
            "bucket_status": self.bucket_status,
            "sample_count": self.sample_count,
            "positive_count": self.positive_count,
            "negative_count": self.negative_count,
            "precision": self.precision,
            "recall": self.recall,
            "f1": self.f1,
            "pr_auc": self.pr_auc,
            "ece": self.ece,
            "brier_score": self.brier_score,
            "false_positive_rate": self.false_positive_rate,
            "alert_rate": self.alert_rate,
        }


@dataclass(frozen=True)
class DriftProbeReport:
    """Aggregated drift (PSI) and calibration probe summary across all orchard slices."""

    psi: float
    psi_status: str
    calibration_temperature: float
    alert_threshold: float
    total_samples: int
    empty_slice_count: int
    all_negative_bucket_count: int
    overall_ece: float | None
    overall_pr_auc: float | None
    slice_reports: tuple[SliceCalibrationMetrics, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize full drift probe report."""
        return {
            "psi": self.psi,
            "psi_status": self.psi_status,
            "calibration_temperature": self.calibration_temperature,
            "alert_threshold": self.alert_threshold,
            "total_samples": self.total_samples,
            "empty_slice_count": self.empty_slice_count,
            "all_negative_bucket_count": self.all_negative_bucket_count,
            "overall_ece": self.overall_ece,
            "overall_pr_auc": self.overall_pr_auc,
            "slice_reports": [s.to_dict() for s in self.slice_reports],
        }
