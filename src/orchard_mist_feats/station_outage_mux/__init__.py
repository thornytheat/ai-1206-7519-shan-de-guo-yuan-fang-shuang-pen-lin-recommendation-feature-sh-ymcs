"""Three-tier meteorological outage fallback mux, OOD free-energy guard, and config_hash cache."""

from __future__ import annotations

from .contracts import (
    NeighborStationSnapshot,
    OodAssessment,
    SlopeBaselineSnapshot,
    StationOutageResolution,
    TowerReadingSnapshot,
)
from .service import (
    StationOutageMuxService,
    calibrate_frost_probability,
    compute_free_energy_ood,
    invalidate_station_cache,
    station_cache_stats,
)

__all__ = [
    "NeighborStationSnapshot",
    "OodAssessment",
    "SlopeBaselineSnapshot",
    "StationOutageMuxService",
    "StationOutageResolution",
    "TowerReadingSnapshot",
    "calibrate_frost_probability",
    "compute_free_energy_ood",
    "invalidate_station_cache",
    "station_cache_stats",
]
