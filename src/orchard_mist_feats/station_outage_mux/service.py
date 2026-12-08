"""3-tier weather-station outage fallback mux with free-energy OOD rejection and caching."""

from __future__ import annotations

import hashlib
import json
import math
import threading
from datetime import datetime, timezone
from typing import Any, Sequence

from .contracts import (
    NeighborStationSnapshot,
    OodAssessment,
    SlopeBaselineSnapshot,
    StationOutageResolution,
    TowerReadingSnapshot,
)


_STATION_CACHE_LOCK = threading.Lock()
_STATION_MUX_CACHE: dict[str, StationOutageResolution] = {}
_ACTIVE_CONFIG_HASH: str = "bootstrap"
_STATION_CACHE_INVALIDATIONS: int = 0


def invalidate_station_cache(new_config_hash: str | None = None) -> dict[str, Any]:
    """Invalidate station fallback resolution cache on contract version transitions."""
    global _ACTIVE_CONFIG_HASH, _STATION_CACHE_INVALIDATIONS
    with _STATION_CACHE_LOCK:
        cleared = len(_STATION_MUX_CACHE)
        _STATION_MUX_CACHE.clear()
        if new_config_hash is not None:
            _ACTIVE_CONFIG_HASH = new_config_hash
        _STATION_CACHE_INVALIDATIONS += 1
        return {
            "module": "station_outage_mux",
            "cleared_entries": cleared,
            "active_config_hash": _ACTIVE_CONFIG_HASH,
            "invalidations": _STATION_CACHE_INVALIDATIONS,
        }


def station_cache_stats() -> dict[str, Any]:
    """Return station outage mux cache occupancy and invalidation statistics."""
    with _STATION_CACHE_LOCK:
        return {
            "module": "station_outage_mux",
            "cached_entries": len(_STATION_MUX_CACHE),
            "active_config_hash": _ACTIVE_CONFIG_HASH,
            "invalidations": _STATION_CACHE_INVALIDATIONS,
        }


def _parse_utc_epoch(raw_ts: str) -> int | None:
    if not raw_ts or not raw_ts.strip():
        return None
    cleaned = raw_ts.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp())


def _shifted_logsumexp(values: Sequence[float]) -> float:
    if not values:
        return 0.0
    peak = max(values)
    total = sum(math.exp(max(-700.0, min(700.0, v - peak))) for v in values)
    return peak + math.log(max(1e-300, total))


def _sigmoid(x: float) -> float:
    if x >= 0:
        z = math.exp(-min(700.0, x))
        return 1.0 / (1.0 + z)
    z = math.exp(max(-700.0, x))
    return z / (1.0 + z)


def calibrate_frost_probability(
    canopy_temp_c: float,
    dewpoint_temp_c: float,
    net_radiation_wm2: float,
    temperature: float = 1.35,
    critical_bud_temp_c: float = -1.5,
) -> tuple[float, float]:
    """Compute raw and temperature-scaled calibrated frost activation probability."""
    temp_val = max(0.2, float(temperature))
    raw_logit = (
        1.9 * (critical_bud_temp_c - canopy_temp_c)
        + 0.7 * (0.0 - dewpoint_temp_c)
        + 0.025 * (-net_radiation_wm2 - 50.0)
    )
    raw_prob = _sigmoid(raw_logit)
    calibrated_prob = _sigmoid(raw_logit / temp_val)
    return round(raw_prob, 6), round(calibrated_prob, 6)


def compute_free_energy_ood(
    canopy_temp_c: float,
    dewpoint_temp_c: float,
    net_radiation_wm2: float,
    wind_speed_mps: float,
    leaf_wetness_ratio: float,
    baseline: SlopeBaselineSnapshot | None,
    threshold: float = 6.5,
    calibration_temp: float = 1.35,
    critical_bud_temp_c: float = -1.5,
) -> OodAssessment:
    """Evaluate sensor physical plausibility via Helmholtz free-energy deviation."""
    ref_temp = baseline.canopy_temp_c if baseline is not None else 0.0
    ref_dp = baseline.dewpoint_temp_c if baseline is not None else -1.5
    ref_rad = baseline.net_radiation_wm2 if baseline is not None else -70.0
    ref_wind = baseline.wind_speed_mps if baseline is not None else 0.6
    ref_wet = baseline.leaf_wetness_ratio if baseline is not None else 0.65

    scales = (4.5, 4.5, 45.0, 3.5, 0.35)
    diffs = (
        (canopy_temp_c - ref_temp) / scales[0],
        (dewpoint_temp_c - ref_dp) / scales[1],
        (net_radiation_wm2 - ref_rad) / scales[2],
        (wind_speed_mps - ref_wind) / scales[3],
        (leaf_wetness_ratio - ref_wet) / scales[4],
    )
    # Channel energies; extreme sensor spikes push quadratic deviations far above threshold.
    neg_sq = [-(d * d) for d in diffs]
    energy_temp = max(0.5, float(calibration_temp))
    # Helmholtz free energy magnitude grows monotonically with squared deviation.
    free_energy = -energy_temp * _shifted_logsumexp([v / energy_temp for v in neg_sq]) + (
        sum(d * d for d in diffs) * 0.55
    )

    out_of_physical_bounds = (
        canopy_temp_c < -35.0
        or canopy_temp_c > 42.0
        or dewpoint_temp_c > canopy_temp_c + 3.0
        or net_radiation_wm2 < -350.0
        or net_radiation_wm2 > 950.0
        or wind_speed_mps < 0.0
        or wind_speed_mps > 25.0
        or leaf_wetness_ratio < 0.0
        or leaf_wetness_ratio > 1.0
    )

    ood_rejected = free_energy > float(threshold) or out_of_physical_bounds
    raw_prob, cal_prob = calibrate_frost_probability(
        canopy_temp_c=canopy_temp_c,
        dewpoint_temp_c=dewpoint_temp_c,
        net_radiation_wm2=net_radiation_wm2,
        temperature=calibration_temp,
        critical_bud_temp_c=critical_bud_temp_c,
    )
    if ood_rejected:
        # Cap calibrated confidence when OOD rejected so downstream never trusts an anomaly blindly.
        cal_prob = min(cal_prob, 0.15)
        reason = "OOD_ENERGY_REJECTED"
    else:
        reason = "IN_DISTRIBUTION_OK"

    return OodAssessment(
        free_energy_score=round(free_energy, 6),
        threshold=float(threshold),
        ood_rejected=ood_rejected,
        calibrated_frost_prob=round(cal_prob, 6),
        raw_frost_prob=round(raw_prob, 6),
        reason_code=reason,
    )


class StationOutageMuxService:
    """Resolves orchard slope microclimate inputs across 3 reliability tiers."""

    def resolve_station(
        self,
        slope_id: str,
        slope_elevation_m: float,
        decision_ts_utc: str,
        live_tower: TowerReadingSnapshot | dict[str, Any] | None,
        contour_neighbors: Sequence[NeighborStationSnapshot | dict[str, Any]],
        baseline: SlopeBaselineSnapshot | dict[str, Any] | None,
        config_hash: str = "bootstrap",
        max_staleness_sec: int = 900,
        max_contour_elev_delta_m: float = 120.0,
        max_neighbor_dist_km: float = 4.5,
        lapse_rate_c_per_m: float = -0.0065,
        ood_energy_threshold: float = 6.5,
        calibration_temperature: float = 1.35,
        critical_bud_temp_c: float = -1.5,
        use_cache: bool = True,
    ) -> StationOutageResolution:
        """Select live tower, contour neighbor, or slope historical baseline with OOD gating."""
        decision_epoch = _parse_utc_epoch(decision_ts_utc) or 0
        tower_obj = (
            live_tower
            if isinstance(live_tower, TowerReadingSnapshot)
            else (TowerReadingSnapshot.from_dict(live_tower) if isinstance(live_tower, dict) else None)
        )
        neighbor_objs = [
            n if isinstance(n, NeighborStationSnapshot) else NeighborStationSnapshot.from_dict(n)
            for n in contour_neighbors
        ]
        base_obj = (
            baseline
            if isinstance(baseline, SlopeBaselineSnapshot)
            else (SlopeBaselineSnapshot.from_dict(baseline) if isinstance(baseline, dict) else None)
        )

        cache_payload = json.dumps(
            {
                "config_hash": config_hash,
                "slope_id": slope_id,
                "elev": slope_elevation_m,
                "decision_epoch": decision_epoch,
                "tower": tower_obj.__dict__ if tower_obj else None,
                "neighbors": [n.__dict__ for n in neighbor_objs],
                "baseline": base_obj.__dict__ if base_obj else None,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        cache_key = hashlib.sha256(cache_payload.encode("utf-8")).hexdigest()
        if use_cache:
            with _STATION_CACHE_LOCK:
                hit = _STATION_MUX_CACHE.get(cache_key)
                if hit is not None and hit.config_hash == config_hash:
                    return StationOutageResolution(
                        slope_id=hit.slope_id,
                        config_hash=hit.config_hash,
                        selected_tier=hit.selected_tier,
                        source_station_id=hit.source_station_id,
                        degraded=hit.degraded,
                        fallback_penalty=hit.fallback_penalty,
                        canopy_temp_c=hit.canopy_temp_c,
                        dewpoint_temp_c=hit.dewpoint_temp_c,
                        net_radiation_wm2=hit.net_radiation_wm2,
                        wind_speed_mps=hit.wind_speed_mps,
                        leaf_wetness_ratio=hit.leaf_wetness_ratio,
                        ood_assessment=hit.ood_assessment,
                        cache_hit=True,
                        reason_codes=hit.reason_codes,
                    )

        reason_codes: list[str] = []

        # Tier 1: live tower check (online + fresh + in-distribution)
        if tower_obj is not None:
            hb_epoch = _parse_utc_epoch(tower_obj.last_heartbeat_utc)
            is_fresh = hb_epoch is not None and 0 <= (decision_epoch - hb_epoch) <= max_staleness_sec
            if not tower_obj.online:
                reason_codes.append("LIVE_TOWER_OFFLINE")
            elif not is_fresh:
                reason_codes.append("LIVE_TOWER_STALE")
            else:
                ood = compute_free_energy_ood(
                    canopy_temp_c=tower_obj.canopy_temp_c,
                    dewpoint_temp_c=tower_obj.dewpoint_temp_c,
                    net_radiation_wm2=tower_obj.net_radiation_wm2,
                    wind_speed_mps=tower_obj.wind_speed_mps,
                    leaf_wetness_ratio=tower_obj.leaf_wetness_ratio,
                    baseline=base_obj,
                    threshold=ood_energy_threshold,
                    calibration_temp=calibration_temperature,
                    critical_bud_temp_c=critical_bud_temp_c,
                )
                if not ood.ood_rejected:
                    res = StationOutageResolution(
                        slope_id=slope_id,
                        config_hash=config_hash,
                        selected_tier="live_tower",
                        source_station_id=tower_obj.station_id,
                        degraded=False,
                        fallback_penalty=0.0,
                        canopy_temp_c=round(tower_obj.canopy_temp_c, 6),
                        dewpoint_temp_c=round(tower_obj.dewpoint_temp_c, 6),
                        net_radiation_wm2=round(tower_obj.net_radiation_wm2, 6),
                        wind_speed_mps=round(tower_obj.wind_speed_mps, 6),
                        leaf_wetness_ratio=round(tower_obj.leaf_wetness_ratio, 6),
                        ood_assessment=ood,
                        cache_hit=False,
                        reason_codes=("LIVE_TOWER_OK",),
                    )
                    if use_cache:
                        with _STATION_CACHE_LOCK:
                            _STATION_MUX_CACHE[cache_key] = res
                    return res
                reason_codes.append("OOD_ENERGY_REJECTED")

        # Tier 2: contour-band neighbor node with elevation lapse-rate adjustment
        eligible: list[tuple[float, NeighborStationSnapshot, float, OodAssessment]] = []
        for nb in neighbor_objs:
            hb_epoch = _parse_utc_epoch(nb.last_heartbeat_utc)
            is_fresh = hb_epoch is not None and 0 <= (decision_epoch - hb_epoch) <= max_staleness_sec
            elev_delta = abs(slope_elevation_m - nb.elevation_m)
            if not nb.online or not is_fresh:
                continue
            if elev_delta > max_contour_elev_delta_m or nb.distance_km > max_neighbor_dist_km:
                continue
            adj_temp = nb.canopy_temp_c + lapse_rate_c_per_m * (slope_elevation_m - nb.elevation_m)
            adj_dp = nb.dewpoint_temp_c + (0.8 * lapse_rate_c_per_m) * (slope_elevation_m - nb.elevation_m)
            ood_nb = compute_free_energy_ood(
                canopy_temp_c=adj_temp,
                dewpoint_temp_c=adj_dp,
                net_radiation_wm2=nb.net_radiation_wm2,
                wind_speed_mps=nb.wind_speed_mps,
                leaf_wetness_ratio=nb.leaf_wetness_ratio,
                baseline=base_obj,
                threshold=ood_energy_threshold,
                calibration_temp=calibration_temperature,
                critical_bud_temp_c=critical_bud_temp_c,
            )
            if not ood_nb.ood_rejected:
                rank_cost = nb.distance_km + 0.02 * elev_delta
                eligible.append((rank_cost, nb, adj_temp, ood_nb))

        if eligible:
            eligible.sort(key=lambda item: (item[0], item[1].station_id))
            _, chosen_nb, adj_temp, chosen_ood = eligible[0]
            adj_dp = chosen_nb.dewpoint_temp_c + (0.8 * lapse_rate_c_per_m) * (
                slope_elevation_m - chosen_nb.elevation_m
            )
            reason_codes.append("FALLBACK_CONTOUR_NEIGHBOR")
            res = StationOutageResolution(
                slope_id=slope_id,
                config_hash=config_hash,
                selected_tier="contour_neighbor",
                source_station_id=chosen_nb.station_id,
                degraded=True,
                fallback_penalty=round(min(0.45, 0.1 + 0.05 * chosen_nb.distance_km), 6),
                canopy_temp_c=round(adj_temp, 6),
                dewpoint_temp_c=round(adj_dp, 6),
                net_radiation_wm2=round(chosen_nb.net_radiation_wm2, 6),
                wind_speed_mps=round(chosen_nb.wind_speed_mps, 6),
                leaf_wetness_ratio=round(chosen_nb.leaf_wetness_ratio, 6),
                ood_assessment=chosen_ood,
                cache_hit=False,
                reason_codes=tuple(reason_codes),
            )
            if use_cache:
                with _STATION_CACHE_LOCK:
                    _STATION_MUX_CACHE[cache_key] = res
            return res

        # Tier 3: historical slope baseline fallback
        if base_obj is None:
            base_obj = SlopeBaselineSnapshot(
                slope_id=slope_id,
                hour_bucket="02",
                elevation_m=slope_elevation_m,
                canopy_temp_c=-0.5,
                dewpoint_temp_c=-1.8,
                net_radiation_wm2=-72.0,
                wind_speed_mps=0.5,
                leaf_wetness_ratio=0.72,
            )
            reason_codes.append("SYNTHETIC_CLIMATOLOGY_FLOOR")

        reason_codes.append("FALLBACK_SLOPE_BASELINE")
        base_ood = compute_free_energy_ood(
            canopy_temp_c=base_obj.canopy_temp_c,
            dewpoint_temp_c=base_obj.dewpoint_temp_c,
            net_radiation_wm2=base_obj.net_radiation_wm2,
            wind_speed_mps=base_obj.wind_speed_mps,
            leaf_wetness_ratio=base_obj.leaf_wetness_ratio,
            baseline=base_obj,
            threshold=ood_energy_threshold,
            calibration_temp=calibration_temperature,
            critical_bud_temp_c=critical_bud_temp_c,
        )
        res = StationOutageResolution(
            slope_id=slope_id,
            config_hash=config_hash,
            selected_tier="slope_baseline",
            source_station_id=f"baseline:{base_obj.slope_id}:{base_obj.hour_bucket}",
            degraded=True,
            fallback_penalty=0.55,
            canopy_temp_c=round(base_obj.canopy_temp_c, 6),
            dewpoint_temp_c=round(base_obj.dewpoint_temp_c, 6),
            net_radiation_wm2=round(base_obj.net_radiation_wm2, 6),
            wind_speed_mps=round(base_obj.wind_speed_mps, 6),
            leaf_wetness_ratio=round(base_obj.leaf_wetness_ratio, 6),
            ood_assessment=base_ood,
            cache_hit=False,
            reason_codes=tuple(reason_codes),
        )
        if use_cache:
            with _STATION_CACHE_LOCK:
                _STATION_MUX_CACHE[cache_key] = res
        return res
