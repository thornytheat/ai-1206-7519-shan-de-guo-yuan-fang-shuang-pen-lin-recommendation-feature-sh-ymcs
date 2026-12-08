"""Mask-isolated batch-invariant feature packer for orchard mist recommendation."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any, Sequence

from .contracts import (
    CANONICAL_FEATURE_NAMES,
    BatchPackResult,
    LockedFeatureScale,
    PackedSlopeFrame,
    SlopeSequenceInput,
)


class MistBatchPackService:
    """Packs variable-length slope streams into fixed-width frames with batch invariance."""

    def __init__(
        self,
        scale: LockedFeatureScale | None = None,
        feature_names: tuple[str, ...] = CANONICAL_FEATURE_NAMES,
        max_seq_len: int = 8,
    ) -> None:
        self.scale = scale or LockedFeatureScale.default_orchard_scale()
        self.feature_names = feature_names
        self.max_seq_len = max(1, int(max_seq_len))

    def _normalize_step(self, step: dict[str, float]) -> tuple[float, ...]:
        """Normalize one valid timestep strictly via locked inference scale."""
        vec: list[float] = []
        for name in self.feature_names:
            mean = self.scale.means.get(name, 0.0)
            std = max(1e-6, self.scale.stds.get(name, 1.0))
            raw = step.get(name, mean)
            val = float(raw) if raw is not None and math.isfinite(float(raw)) else mean
            vec.append(round((val - mean) / std, 10))
        return tuple(vec)

    def _pack_one(self, item: SlopeSequenceInput, target_len: int) -> PackedSlopeFrame:
        """Pack a single slope sequence independently so neighbors in a batch never interfere."""
        dim = len(self.feature_names)
        raw_steps = list(item.steps[:target_len])
        if item.valid_mask is not None:
            raw_mask = [1 if m else 0 for m in item.valid_mask[:target_len]]
            if len(raw_mask) < len(raw_steps):
                raw_mask.extend([1] * (len(raw_steps) - len(raw_mask)))
        else:
            raw_mask = [1] * len(raw_steps)

        matrix: list[tuple[float, ...]] = []
        valid_rows: list[tuple[float, ...]] = []
        final_mask: list[int] = []

        for idx in range(target_len):
            if idx < len(raw_steps) and raw_mask[idx] == 1:
                norm_vec = self._normalize_step(raw_steps[idx])
                matrix.append(norm_vec)
                valid_rows.append(norm_vec)
                final_mask.append(1)
            else:
                # Zero out masked/padded positions completely so poison values never enter arithmetic.
                matrix.append(tuple(0.0 for _ in range(dim)))
                final_mask.append(0)

        valid_count = len(valid_rows)
        if valid_count == 0:
            pooled_mean = tuple(0.0 for _ in range(dim))
            pooled_min = tuple(0.0 for _ in range(dim))
        else:
            pooled_mean = tuple(
                round(sum(row[col] for row in valid_rows) / valid_count, 10)
                for col in range(dim)
            )
            pooled_min = tuple(
                round(min(row[col] for row in valid_rows), 10)
                for col in range(dim)
            )

        # Deterministic frost sprinkler recommendation logit from masked pooled features:
        # colder canopy/wet-bulb + stronger radiative cooling + higher leaf wetness -> higher urgency.
        mean_map = dict(zip(self.feature_names, pooled_mean))
        min_map = dict(zip(self.feature_names, pooled_min))
        sprinkler_logit = round(
            -1.35 * mean_map.get("wet_bulb_temp_c", 0.0)
            - 0.85 * min_map.get("canopy_temp_c", 0.0)
            - 0.45 * mean_map.get("net_radiation_wm2", 0.0)
            - 0.25 * mean_map.get("wind_speed_mps", 0.0)
            + 0.40 * mean_map.get("leaf_wetness_ratio", 0.0),
            10,
        )

        digest_basis = json.dumps(
            {
                "slope_id": item.slope_id,
                "pooled_mean": list(pooled_mean),
                "pooled_min": list(pooled_min),
                "sprinkler_logit": sprinkler_logit,
                "valid_count": valid_count,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        frame_digest = hashlib.sha256(digest_basis.encode("utf-8")).hexdigest()

        return PackedSlopeFrame(
            slope_id=item.slope_id,
            seq_len=target_len,
            valid_count=valid_count,
            valid_mask=tuple(final_mask),
            normalized_matrix=tuple(matrix),
            pooled_mean=pooled_mean,
            pooled_min=pooled_min,
            sprinkler_logit=sprinkler_logit,
            frame_digest=frame_digest,
        )

    def pack_single(
        self,
        item: SlopeSequenceInput | dict[str, Any],
        seq_len: int | None = None,
    ) -> PackedSlopeFrame:
        """Pack a single slope sequence (batch=1)."""
        coerced = item if isinstance(item, SlopeSequenceInput) else SlopeSequenceInput.from_dict(item)
        target_len = max(1, min(self.max_seq_len, seq_len or max(1, len(coerced.steps))))
        return self._pack_one(coerced, target_len=target_len)

    def pack_batch(
        self,
        items: Sequence[SlopeSequenceInput | dict[str, Any]],
        pad_to_len: int | None = None,
    ) -> BatchPackResult:
        """Pack a mixed-length batch while preserving exact batch=1 invariance per item."""
        coerced = [
            item if isinstance(item, SlopeSequenceInput) else SlopeSequenceInput.from_dict(item)
            for item in items
        ]
        if not coerced:
            return BatchPackResult(
                batch_size=0,
                max_seq_len=pad_to_len or self.max_seq_len,
                feature_names=self.feature_names,
                frames=(),
            )
        target_len = max(
            1,
            min(
                self.max_seq_len,
                pad_to_len or max(len(item.steps) for item in coerced) or 1,
            ),
        )
        frames = tuple(self._pack_one(item, target_len=target_len) for item in coerced)
        return BatchPackResult(
            batch_size=len(frames),
            max_seq_len=target_len,
            feature_names=self.feature_names,
            frames=frames,
        )
