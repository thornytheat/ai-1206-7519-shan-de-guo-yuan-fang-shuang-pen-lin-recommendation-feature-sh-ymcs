"""Data contracts for 3-tier weather-station outage fallback and OOD anomaly assessment."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class TowerReadingSnapshot:
    """Telemetry payload from the slope's primary radiation/weather tower."""

    station_id: str
    online: bool
    last_heartbeat_utc: str
    canopy_temp_c: float
    dewpoint_temp_c: float
    net_radiation_wm2: float
    wind_speed_mps: float
    leaf_wetness_ratio: float

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "TowerReadingSnapshot":
        """Construct TowerReadingSnapshot from JSON dictionary."""
        return cls(
            station_id=str(payload.get("station_id") or "unknown-tower"),
            online=bool(payload.get("online", False)),
            last_heartbeat_utc=str(payload.get("last_heartbeat_utc") or ""),
            canopy_temp_c=float(payload.get("canopy_temp_c", 0.0)),
            dewpoint_temp_c=float(payload.get("dewpoint_temp_c", -1.0)),
            net_radiation_wm2=float(payload.get("net_radiation_wm2", -60.0)),
            wind_speed_mps=float(payload.get("wind_speed_mps", 0.5)),
            leaf_wetness_ratio=float(payload.get("leaf_wetness_ratio", 0.5)),
        )


@dataclass(frozen=True)
class NeighborStationSnapshot:
    """Contour-band neighboring weather station candidate for Tier-2 fallback."""

    station_id: str
    online: bool
    last_heartbeat_utc: str
    elevation_m: float
    distance_km: float
    canopy_temp_c: float
    dewpoint_temp_c: float
    net_radiation_wm2: float
    wind_speed_mps: float
    leaf_wetness_ratio: float

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "NeighborStationSnapshot":
        """Construct NeighborStationSnapshot from JSON dictionary."""
        return cls(
            station_id=str(payload.get("station_id") or "unknown-neighbor"),
            online=bool(payload.get("online", False)),
            last_heartbeat_utc=str(payload.get("last_heartbeat_utc") or ""),
            elevation_m=float(payload.get("elevation_m", 1000.0)),
            distance_km=float(payload.get("distance_km", 99.0)),
            canopy_temp_c=float(payload.get("canopy_temp_c", 0.0)),
            dewpoint_temp_c=float(payload.get("dewpoint_temp_c", -1.0)),
            net_radiation_wm2=float(payload.get("net_radiation_wm2", -60.0)),
            wind_speed_mps=float(payload.get("wind_speed_mps", 0.5)),
            leaf_wetness_ratio=float(payload.get("leaf_wetness_ratio", 0.5)),
        )


@dataclass(frozen=True)
class SlopeBaselineSnapshot:
    """Historical slope microclimate baseline entry for Tier-3 fallback."""

    slope_id: str
    hour_bucket: str
    elevation_m: float
    canopy_temp_c: float
    dewpoint_temp_c: float
    net_radiation_wm2: float
    wind_speed_mps: float
    leaf_wetness_ratio: float

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "SlopeBaselineSnapshot":
        """Construct SlopeBaselineSnapshot from stored catalog record."""
        metrics = payload.get("metrics") or payload
        return cls(
            slope_id=str(payload.get("slope_id") or "default_slope"),
            hour_bucket=str(payload.get("hour_bucket") or "00").zfill(2),
            elevation_m=float(payload.get("elevation_m", 1000.0)),
            canopy_temp_c=float(metrics.get("canopy_temp_c", 0.0)),
            dewpoint_temp_c=float(metrics.get("dewpoint_temp_c", -1.5)),
            net_radiation_wm2=float(metrics.get("net_radiation_wm2", -70.0)),
            wind_speed_mps=float(metrics.get("wind_speed_mps", 0.6)),
            leaf_wetness_ratio=float(metrics.get("leaf_wetness_ratio", 0.7)),
        )


@dataclass(frozen=True)
class OodAssessment:
    """Free-energy anomaly evaluation and calibrated frost risk confidence."""

    free_energy_score: float
    threshold: float
    ood_rejected: bool
    calibrated_frost_prob: float
    raw_frost_prob: float
    reason_code: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize OOD assessment into dictionary."""
        return {
            "free_energy_score": self.free_energy_score,
            "threshold": self.threshold,
            "ood_rejected": self.ood_rejected,
            "calibrated_frost_prob": self.calibrated_frost_prob,
            "raw_frost_prob": self.raw_frost_prob,
            "reason_code": self.reason_code,
        }


@dataclass(frozen=True)
class StationOutageResolution:
    """Final 3-tier meteorological source resolution for an orchard slope."""

    slope_id: str
    config_hash: str
    selected_tier: str
    source_station_id: str
    degraded: bool
    fallback_penalty: float
    canopy_temp_c: float
    dewpoint_temp_c: float
    net_radiation_wm2: float
    wind_speed_mps: float
    leaf_wetness_ratio: float
    ood_assessment: OodAssessment
    cache_hit: bool = False
    reason_codes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize station resolution into JSON dictionary."""
        return {
            "slope_id": self.slope_id,
            "config_hash": self.config_hash,
            "selected_tier": self.selected_tier,
            "source_station_id": self.source_station_id,
            "degraded": self.degraded,
            "fallback_penalty": self.fallback_penalty,
            "canopy_temp_c": self.canopy_temp_c,
            "dewpoint_temp_c": self.dewpoint_temp_c,
            "net_radiation_wm2": self.net_radiation_wm2,
            "wind_speed_mps": self.wind_speed_mps,
            "leaf_wetness_ratio": self.leaf_wetness_ratio,
            "ood_assessment": self.ood_assessment.to_dict(),
            "cache_hit": self.cache_hit,
            "reason_codes": list(self.reason_codes),
        }
