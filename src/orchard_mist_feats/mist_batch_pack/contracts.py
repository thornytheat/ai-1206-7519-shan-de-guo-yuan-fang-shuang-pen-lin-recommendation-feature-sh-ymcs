"""Contracts for batch-invariant orchard microclimate feature frame packing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


CANONICAL_FEATURE_NAMES: tuple[str, ...] = (
    "canopy_temp_c",
    "dewpoint_temp_c",
    "wet_bulb_temp_c",
    "net_radiation_wm2",
    "wind_speed_mps",
    "leaf_wetness_ratio",
)


@dataclass(frozen=True)
class LockedFeatureScale:
    """Frozen inference-time feature scales preventing cross-sample batch drift."""

    means: dict[str, float]
    stds: dict[str, float]

    @classmethod
    def default_orchard_scale(cls) -> "LockedFeatureScale":
        """Return physically grounded orchard nighttime normalization scales."""
        return cls(
            means={
                "canopy_temp_c": 0.5,
                "dewpoint_temp_c": -1.5,
                "wet_bulb_temp_c": -0.4,
                "net_radiation_wm2": -65.0,
                "wind_speed_mps": 0.8,
                "leaf_wetness_ratio": 0.65,
            },
            stds={
                "canopy_temp_c": 3.5,
                "dewpoint_temp_c": 3.0,
                "wet_bulb_temp_c": 3.2,
                "net_radiation_wm2": 25.0,
                "wind_speed_mps": 0.9,
                "leaf_wetness_ratio": 0.25,
            },
        )


@dataclass(frozen=True)
class SlopeSequenceInput:
    """Variable-length sequence of microclimate observations for a single slope."""

    slope_id: str
    steps: tuple[dict[str, float], ...]
    valid_mask: tuple[int, ...] | None = None

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "SlopeSequenceInput":
        """Construct SlopeSequenceInput from JSON payload."""
        slope_id = str(payload.get("slope_id") or "default_slope")
        raw_steps = [dict(s) for s in payload.get("steps", [])]
        mask_raw = payload.get("valid_mask")
        mask = tuple(int(m) for m in mask_raw) if mask_raw is not None else None
        return cls(slope_id=slope_id, steps=tuple(raw_steps), valid_mask=mask)


@dataclass(frozen=True)
class PackedSlopeFrame:
    """Packed fixed-width feature frame for one slope with strict mask isolation."""

    slope_id: str
    seq_len: int
    valid_count: int
    valid_mask: tuple[int, ...]
    normalized_matrix: tuple[tuple[float, ...], ...]
    pooled_mean: tuple[float, ...]
    pooled_min: tuple[float, ...]
    sprinkler_logit: float
    frame_digest: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize packed slope frame to JSON-compatible dictionary."""
        return {
            "slope_id": self.slope_id,
            "seq_len": self.seq_len,
            "valid_count": self.valid_count,
            "valid_mask": list(self.valid_mask),
            "normalized_matrix": [list(row) for row in self.normalized_matrix],
            "pooled_mean": list(self.pooled_mean),
            "pooled_min": list(self.pooled_min),
            "sprinkler_logit": self.sprinkler_logit,
            "frame_digest": self.frame_digest,
        }


@dataclass(frozen=True)
class BatchPackResult:
    """Packed batch output containing one frame per slope."""

    batch_size: int
    max_seq_len: int
    feature_names: tuple[str, ...]
    frames: tuple[PackedSlopeFrame, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize entire packed batch."""
        return {
            "batch_size": self.batch_size,
            "max_seq_len": self.max_seq_len,
            "feature_names": list(self.feature_names),
            "frames": [f.to_dict() for f in self.frames],
        }
