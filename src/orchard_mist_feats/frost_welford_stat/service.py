"""Single-pass Welford variance, high-offset stability, and zero-variance z-score service."""

from __future__ import annotations

import math
from decimal import Decimal, localcontext
from typing import Any, Iterable, Sequence

from .contracts import (
    ChannelAccumulator,
    WelfordChannelStats,
    WelfordNormalizationResult,
)


def decimal_oracle_variance(values: Sequence[float], ddof: int = 0) -> tuple[float, float]:
    """Compute high-precision Decimal(50) reference mean and variance for verification."""
    if not values:
        return 0.0, 0.0
    with localcontext() as ctx:
        ctx.prec = 50
        dec_vals = [Decimal(str(v)) for v in values]
        n = Decimal(len(dec_vals))
        mean_dec = sum(dec_vals) / n
        sq_sum = sum((x - mean_dec) * (x - mean_dec) for x in dec_vals)
        denom = Decimal(max(1, len(dec_vals) - ddof))
        var_dec = sq_sum / denom
        return float(mean_dec), float(var_dec)


class FrostWelfordStatService:
    """Computes stable online statistics across slope canopy temperature and net radiation."""

    CONSTANT_VAR_TOLERANCE = 1e-12

    def __init__(self, eps: float = 1e-8) -> None:
        if eps <= 0.0:
            raise ValueError("welford eps must be strictly positive")
        self.eps = float(eps)

    def fit_channels(
        self,
        rows: Iterable[dict[str, Any]],
        channels: Sequence[str],
        valid_mask: Sequence[int] | None = None,
        ddof: int = 0,
    ) -> dict[str, WelfordChannelStats]:
        """Fit single-pass Welford stats per channel, respecting optional validity mask."""
        row_list = list(rows)
        if valid_mask is not None and len(valid_mask) != len(row_list):
            raise ValueError("valid_mask length must match number of rows")

        accumulators = {ch: ChannelAccumulator(channel_name=ch) for ch in channels}
        for idx, row in enumerate(row_list):
            if valid_mask is not None and not valid_mask[idx]:
                continue
            for ch in channels:
                raw = row.get(ch)
                if raw is None:
                    continue
                val = float(raw)
                if math.isfinite(val):
                    accumulators[ch].update(val)

        frozen: dict[str, WelfordChannelStats] = {}
        for ch, acc in accumulators.items():
            if acc.count == 0:
                frozen[ch] = WelfordChannelStats(
                    channel_name=ch,
                    count=0,
                    mean=0.0,
                    variance=0.0,
                    std=math.sqrt(self.eps),
                    is_constant=True,
                    min_val=None,
                    max_val=None,
                )
                continue
            denom = max(1, acc.count - ddof) if acc.count > ddof else max(1, acc.count)
            raw_var = max(0.0, acc.m2 / denom)
            is_const = raw_var <= self.CONSTANT_VAR_TOLERANCE or acc.count < 2
            std_val = math.sqrt(raw_var + self.eps)
            frozen[ch] = WelfordChannelStats(
                channel_name=ch,
                count=acc.count,
                mean=acc.mean,
                variance=raw_var,
                std=std_val,
                is_constant=is_const,
                min_val=acc.min_val,
                max_val=acc.max_val,
            )
        return frozen

    def transform_rows(
        self,
        rows: Iterable[dict[str, Any]],
        stats: dict[str, WelfordChannelStats],
        valid_mask: Sequence[int] | None = None,
        clip_z: float = 12.0,
    ) -> WelfordNormalizationResult:
        """Transform rows using frozen stats without recomputing batch-dependent parameters."""
        row_list = list(rows)
        if valid_mask is not None and len(valid_mask) != len(row_list):
            raise ValueError("valid_mask length must match number of rows")

        channels = tuple(stats.keys())
        zero_var = tuple(ch for ch, st in stats.items() if st.is_constant)
        reason_codes: list[str] = []
        if zero_var:
            reason_codes.append("ZERO_VARIANCE_CHANNEL")

        z_rows: list[dict[str, float]] = []
        for idx, row in enumerate(row_list):
            is_valid = True if valid_mask is None else bool(valid_mask[idx])
            z_entry: dict[str, float] = {}
            for ch in channels:
                st = stats[ch]
                if not is_valid:
                    z_entry[ch] = 0.0
                    continue
                if st.is_constant or st.count == 0:
                    z_entry[ch] = 0.0
                    continue
                raw = row.get(ch)
                if raw is None or not math.isfinite(float(raw)):
                    z_entry[ch] = 0.0
                    continue
                z_val = (float(raw) - st.mean) / st.std
                z_val = max(-clip_z, min(clip_z, z_val))
                z_entry[ch] = round(z_val, 9)
            z_rows.append(z_entry)

        return WelfordNormalizationResult(
            channels=channels,
            stats=stats,
            z_rows=tuple(z_rows),
            zero_variance_channels=zero_var,
            reason_codes=tuple(reason_codes),
        )

    def fit_transform(
        self,
        rows: Iterable[dict[str, Any]],
        channels: Sequence[str],
        valid_mask: Sequence[int] | None = None,
        ddof: int = 0,
        clip_z: float = 12.0,
    ) -> WelfordNormalizationResult:
        """Fit Welford statistics on valid rows and return stabilized z-score matrix."""
        row_list = list(rows)
        stats = self.fit_channels(row_list, channels=channels, valid_mask=valid_mask, ddof=ddof)
        return self.transform_rows(row_list, stats=stats, valid_mask=valid_mask, clip_z=clip_z)

    def fit_parallel_shards(
        self,
        shards: Iterable[Iterable[dict[str, Any]]],
        channels: Sequence[str],
        ddof: int = 0,
    ) -> dict[str, WelfordChannelStats]:
        """Compute Welford statistics across disjoint shards and merge via Chan's formula."""
        merged = {ch: ChannelAccumulator(channel_name=ch) for ch in channels}
        for shard in shards:
            local = {ch: ChannelAccumulator(channel_name=ch) for ch in channels}
            for row in shard:
                for ch in channels:
                    raw = row.get(ch)
                    if raw is not None and math.isfinite(float(raw)):
                        local[ch].update(float(raw))
            for ch in channels:
                merged[ch] = merged[ch].merge(local[ch])

        out: dict[str, WelfordChannelStats] = {}
        for ch, acc in merged.items():
            denom = max(1, acc.count - ddof) if acc.count > ddof else max(1, acc.count)
            raw_var = max(0.0, acc.m2 / denom) if acc.count > 0 else 0.0
            is_const = raw_var <= self.CONSTANT_VAR_TOLERANCE or acc.count < 2
            out[ch] = WelfordChannelStats(
                channel_name=ch,
                count=acc.count,
                mean=acc.mean,
                variance=raw_var,
                std=math.sqrt(raw_var + self.eps),
                is_constant=is_const,
                min_val=acc.min_val,
                max_val=acc.max_val,
            )
        return out
