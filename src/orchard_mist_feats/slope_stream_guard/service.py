"""Strict causal watermark enforcement preventing post-dawn frost leakage."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any, Iterable

from .contracts import (
    CausalPrefixSummary,
    CausalViolationEvent,
    GuardedTick,
    SlopeTickRecord,
    TimestampParseError,
)


_KNOWN_FIELD_KEYS = {
    "temp_f",
    "rel_humidity_pct",
    "wind_kmh",
    "solar_langley_min",
    "leaf_wetness_pct",
    "canopy_c",
    "dewpoint_c",
    "rh_ratio",
    "wind_mps",
    "net_rad_wm2",
    "canopy_temp_c",
    "dewpoint_temp_c",
    "wet_bulb_temp_c",
    "net_radiation_wm2",
    "wind_speed_mps",
    "leaf_wetness_ratio",
    "elev_offset_baro",
    "frozen_pad_const",
}


def parse_iso_utc_seconds(raw_ts: str | int | float) -> int:
    """Parse an ISO-8601 timestamp (Z or offset) or numeric epoch into integer UTC seconds."""
    if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool):
        return int(raw_ts)
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        raise TimestampParseError(f"Empty or non-string timestamp: {raw_ts!r}")
    cleaned = raw_ts.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise TimestampParseError(f"Invalid ISO-8601 timestamp: {raw_ts!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp())


def coerce_tick_record(item: SlopeTickRecord | dict[str, Any], default_slope: str) -> SlopeTickRecord:
    """Convert raw dictionary telemetry payload into a typed SlopeTickRecord."""
    if isinstance(item, SlopeTickRecord):
        return item
    if not isinstance(item, dict):
        raise ValueError("Telemetry tick item must be a mapping or SlopeTickRecord")
    tick_id = str(item.get("tick_id") or "").strip()
    if not tick_id:
        raise ValueError("Telemetry tick missing non-empty 'tick_id'")
    slope_id = str(item.get("slope_id") or default_slope).strip()
    ts_utc = str(item.get("ts_utc") or "").strip()
    schema_version = str(item.get("schema_version") or "v3").strip().lower()
    raw_fields = dict(item.get("raw_fields") or {})
    for key in _KNOWN_FIELD_KEYS:
        if key in item and key not in raw_fields:
            raw_fields[key] = item[key]
    loss_val = item.get("dawn_frost_loss_pct")
    frost_loss = float(loss_val) if loss_val is not None else None
    settled_ts = item.get("label_settled_ts_utc")
    sprinkler_post = item.get("sprinkler_activated_post")
    return SlopeTickRecord(
        tick_id=tick_id,
        slope_id=slope_id,
        ts_utc=ts_utc,
        schema_version=schema_version,
        raw_fields=raw_fields,
        dawn_frost_loss_pct=frost_loss,
        label_settled_ts_utc=str(settled_ts) if settled_ts is not None else None,
        sprinkler_activated_post=bool(sprinkler_post) if sprinkler_post is not None else None,
    )


class SlopeStreamGuardService:
    """Enforces causal cutoffs and out-of-fold prefix label isolation on slope telemetry."""

    def enforce_causal_cutoff(
        self,
        records: Iterable[SlopeTickRecord | dict[str, Any]],
        decision_ts_utc: str | int | float,
        slope_id: str = "default_slope",
    ) -> CausalPrefixSummary:
        """Filter records strictly at decision_ts_utc and redact post-dawn unsettled labels."""
        decision_epoch = parse_iso_utc_seconds(decision_ts_utc)
        decision_iso = (
            datetime.fromtimestamp(decision_epoch, tz=timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
        )

        accepted: list[GuardedTick] = []
        violations: list[CausalViolationEvent] = []
        dropped_future = 0
        redacted_labels = 0

        for raw_item in records:
            rec = coerce_tick_record(raw_item, slope_id)
            if rec.slope_id != slope_id and slope_id != "*":
                continue
            obs_epoch = parse_iso_utc_seconds(rec.ts_utc)
            if obs_epoch > decision_epoch:
                dropped_future += 1
                violations.append(
                    CausalViolationEvent(
                        tick_id=rec.tick_id,
                        reason_code="FUTURE_OBSERVATION_DROPPED",
                        observed_epoch=obs_epoch,
                        decision_epoch=decision_epoch,
                        detail=f"Tick {rec.ts_utc} exceeds decision cutoff {decision_iso}",
                    )
                )
                continue

            settled_loss: float | None = None
            label_redacted = False
            if rec.dawn_frost_loss_pct is not None:
                if rec.label_settled_ts_utc is None:
                    label_redacted = True
                    redacted_labels += 1
                    violations.append(
                        CausalViolationEvent(
                            tick_id=rec.tick_id,
                            reason_code="FUTURE_LABEL_REDACTED",
                            observed_epoch=obs_epoch,
                            decision_epoch=decision_epoch,
                            detail="Frost damage label missing label_settled_ts_utc; redacted",
                        )
                    )
                else:
                    settled_epoch = parse_iso_utc_seconds(rec.label_settled_ts_utc)
                    if settled_epoch > decision_epoch:
                        label_redacted = True
                        redacted_labels += 1
                        violations.append(
                            CausalViolationEvent(
                                tick_id=rec.tick_id,
                                reason_code="FUTURE_LABEL_REDACTED",
                                observed_epoch=settled_epoch,
                                decision_epoch=decision_epoch,
                                detail=(
                                    f"Post-dawn label settled at {rec.label_settled_ts_utc} "
                                    f"after decision {decision_iso}"
                                ),
                            )
                        )
                    else:
                        settled_loss = max(0.0, min(100.0, float(rec.dawn_frost_loss_pct)))

            # Strip any post-decision label hints from raw_fields if a caller embedded them.
            clean_fields = {
                k: v
                for k, v in rec.raw_fields.items()
                if k not in {"dawn_frost_loss_pct", "label_settled_ts_utc", "sprinkler_activated_post"}
            }
            accepted.append(
                GuardedTick(
                    tick_id=rec.tick_id,
                    slope_id=rec.slope_id,
                    epoch_sec=obs_epoch,
                    schema_version=rec.schema_version,
                    raw_fields=clean_fields,
                    settled_frost_loss_pct=settled_loss,
                    label_redacted=label_redacted,
                )
            )

        # Deterministic chronological order so permutation of input stream produces identical prefixes.
        accepted.sort(key=lambda item: (item.epoch_sec, item.tick_id))
        violations.sort(key=lambda item: (item.observed_epoch, item.tick_id, item.reason_code))

        settled_values = [t.settled_frost_loss_pct for t in accepted if t.settled_frost_loss_pct is not None]
        hist_loss_rate = (
            round(sum(settled_values) / len(settled_values), 6) if settled_values else None
        )
        latest_epoch = accepted[-1].epoch_sec if accepted else None

        digest_basis = json.dumps(
            [
                {
                    "tick_id": t.tick_id,
                    "epoch_sec": t.epoch_sec,
                    "schema": t.schema_version,
                    "fields": t.raw_fields,
                    "loss": t.settled_frost_loss_pct,
                }
                for t in accepted
            ],
            sort_keys=True,
            separators=(",", ":"),
        )
        prefix_digest = hashlib.sha256(digest_basis.encode("utf-8")).hexdigest()

        return CausalPrefixSummary(
            slope_id=slope_id,
            decision_epoch_sec=decision_epoch,
            decision_ts_utc=decision_iso,
            accepted_ticks=tuple(accepted),
            dropped_future_count=dropped_future,
            redacted_label_count=redacted_labels,
            historical_frost_loss_rate=hist_loss_rate,
            settled_label_count=len(settled_values),
            latest_tick_epoch_sec=latest_epoch,
            prefix_digest=prefix_digest,
            violations=tuple(violations),
        )

    def build_prefix_oof_target_rate(
        self,
        records: Iterable[SlopeTickRecord | dict[str, Any]],
        slope_id: str,
        prior_loss_pct: float = 5.0,
        prior_weight: float = 2.0,
    ) -> list[dict[str, Any]]:
        """Compute strictly causal expanding-prefix smoothed frost-loss rate per tick."""
        coerced = [coerce_tick_record(item, slope_id) for item in records]
        indexed: list[tuple[int, str, SlopeTickRecord]] = []
        for rec in coerced:
            if rec.slope_id != slope_id:
                continue
            indexed.append((parse_iso_utc_seconds(rec.ts_utc), rec.tick_id, rec))
        indexed.sort(key=lambda entry: (entry[0], entry[1]))

        results: list[dict[str, Any]] = []
        for cur_epoch, cur_id, rec in indexed:
            prior_losses: list[float] = []
            for prev_epoch, prev_id, prev_rec in indexed:
                if (prev_epoch, prev_id) >= (cur_epoch, cur_id):
                    continue
                if prev_rec.dawn_frost_loss_pct is None or prev_rec.label_settled_ts_utc is None:
                    continue
                settled_epoch = parse_iso_utc_seconds(prev_rec.label_settled_ts_utc)
                if settled_epoch <= cur_epoch:
                    prior_losses.append(float(prev_rec.dawn_frost_loss_pct))
            denom = prior_weight + len(prior_losses)
            smoothed = (prior_weight * prior_loss_pct + sum(prior_losses)) / denom
            results.append(
                {
                    "tick_id": cur_id,
                    "epoch_sec": cur_epoch,
                    "prior_settled_count": len(prior_losses),
                    "oof_prefix_frost_loss_pct": round(smoothed, 6),
                }
            )
        return results
