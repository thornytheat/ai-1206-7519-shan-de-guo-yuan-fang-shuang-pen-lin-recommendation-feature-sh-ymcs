"""Data contracts and exceptions for multi-generation microclimate schema bridging."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class SchemaMigrationError(ValueError):
    """Base error raised when microclimate payload migration fails."""


class UnsupportedSchemaError(SchemaMigrationError):
    """Raised when an incoming telemetry tick declares an unknown schema version."""


class CyclicFeatureGraphError(SchemaMigrationError):
    """Raised when derived microclimate operator definitions contain a dependency cycle."""

    def __init__(self, cycle_path: list[str]) -> None:
        self.cycle_path = list(cycle_path)
        joined = " -> ".join(self.cycle_path)
        super().__init__(f"CYCLIC_FEATURE_GRAPH: detected cycle {joined}")


@dataclass(frozen=True)
class DerivedFeatureNode:
    """Single node in the derived microclimate feature computation DAG."""

    name: str
    depends_on: tuple[str, ...]
    formula: str

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "DerivedFeatureNode":
        """Build a DerivedFeatureNode from contract JSON definition."""
        name = str(payload.get("name") or "").strip()
        if not name:
            raise SchemaMigrationError("DerivedFeatureNode missing non-empty 'name'")
        deps = tuple(str(d).strip() for d in payload.get("depends_on", []) if str(d).strip())
        formula = str(payload.get("formula") or name).strip()
        return cls(name=name, depends_on=deps, formula=formula)

    def to_dict(self) -> dict[str, Any]:
        """Serialize node definition."""
        return {
            "name": self.name,
            "depends_on": list(self.depends_on),
            "formula": self.formula,
        }


@dataclass(frozen=True)
class CanonicalMicroclimateFrame:
    """Normalized v3 orchard microclimate vector with derived operators and lineage."""

    tick_id: str
    slope_id: str
    source_schema: str
    target_schema: str
    config_hash: str
    canopy_temp_c: float
    dewpoint_temp_c: float
    wet_bulb_temp_c: float
    relative_humidity_ratio: float
    vapor_pressure_deficit_kpa: float
    frost_margin_c: float
    net_radiation_wm2: float
    wind_speed_mps: float
    leaf_wetness_ratio: float
    derived_features: dict[str, float] = field(default_factory=dict)
    cache_hit: bool = False
    migration_notes: tuple[str, ...] = field(default_factory=tuple)

    def to_feature_vector(self) -> list[float]:
        """Return deterministic ordered numeric feature vector for packing and normalization."""
        base = [
            self.canopy_temp_c,
            self.dewpoint_temp_c,
            self.wet_bulb_temp_c,
            self.relative_humidity_ratio,
            self.vapor_pressure_deficit_kpa,
            self.frost_margin_c,
            self.net_radiation_wm2,
            self.wind_speed_mps,
            self.leaf_wetness_ratio,
        ]
        for key in sorted(self.derived_features):
            base.append(float(self.derived_features[key]))
        return base

    def to_dict(self) -> dict[str, Any]:
        """Serialize canonical microclimate frame into a JSON dictionary."""
        return {
            "tick_id": self.tick_id,
            "slope_id": self.slope_id,
            "source_schema": self.source_schema,
            "target_schema": self.target_schema,
            "config_hash": self.config_hash,
            "canopy_temp_c": self.canopy_temp_c,
            "dewpoint_temp_c": self.dewpoint_temp_c,
            "wet_bulb_temp_c": self.wet_bulb_temp_c,
            "relative_humidity_ratio": self.relative_humidity_ratio,
            "vapor_pressure_deficit_kpa": self.vapor_pressure_deficit_kpa,
            "frost_margin_c": self.frost_margin_c,
            "net_radiation_wm2": self.net_radiation_wm2,
            "wind_speed_mps": self.wind_speed_mps,
            "leaf_wetness_ratio": self.leaf_wetness_ratio,
            "derived_features": dict(self.derived_features),
            "cache_hit": self.cache_hit,
            "migration_notes": list(self.migration_notes),
        }
