"""Physical microclimate schema migration (v1/v2/v3), DAG cycle guard, and config_hash cache."""

from __future__ import annotations

import hashlib
import json
import math
import threading
from typing import Any, Iterable

from .contracts import (
    CanonicalMicroclimateFrame,
    CyclicFeatureGraphError,
    DerivedFeatureNode,
    SchemaMigrationError,
    UnsupportedSchemaError,
)


_SCHEMA_CACHE_LOCK = threading.Lock()
_SCHEMA_EVAL_CACHE: dict[str, CanonicalMicroclimateFrame] = {}
_ACTIVE_CONFIG_HASH: str = "bootstrap"
_CACHE_INVALIDATIONS: int = 0

BASE_SIGNALS = {
    "canopy_temp_c",
    "dewpoint_temp_c",
    "wet_bulb_temp_c",
    "relative_humidity_ratio",
    "vapor_pressure_deficit_kpa",
    "frost_margin_c",
    "net_radiation_wm2",
    "wind_speed_mps",
    "leaf_wetness_ratio",
}


def invalidate_schema_cache(new_config_hash: str | None = None) -> dict[str, Any]:
    """Invalidate schema migration cache when active orchard contract changes."""
    global _ACTIVE_CONFIG_HASH, _CACHE_INVALIDATIONS
    with _SCHEMA_CACHE_LOCK:
        cleared = len(_SCHEMA_EVAL_CACHE)
        _SCHEMA_EVAL_CACHE.clear()
        if new_config_hash is not None:
            _ACTIVE_CONFIG_HASH = new_config_hash
        _CACHE_INVALIDATIONS += 1
        return {
            "module": "dew_schema_bridge",
            "cleared_entries": cleared,
            "active_config_hash": _ACTIVE_CONFIG_HASH,
            "invalidations": _CACHE_INVALIDATIONS,
        }


def schema_cache_stats() -> dict[str, Any]:
    """Return current cache occupancy and invalidation counter."""
    with _SCHEMA_CACHE_LOCK:
        return {
            "module": "dew_schema_bridge",
            "cached_entries": len(_SCHEMA_EVAL_CACHE),
            "active_config_hash": _ACTIVE_CONFIG_HASH,
            "invalidations": _CACHE_INVALIDATIONS,
        }


def saturation_vapor_pressure_kpa(temp_c: float) -> float:
    """Magnus saturation vapor pressure in kPa."""
    denom = max(1.0, temp_c + 237.3)
    return 0.6108 * math.exp((17.27 * temp_c) / denom)


def dewpoint_from_temp_rh(temp_c: float, rh_ratio: float) -> float:
    """Compute dewpoint temperature (C) from air/canopy temp and RH ratio [0.01, 1.0]."""
    clamped_rh = max(0.01, min(1.0, float(rh_ratio)))
    a, b = 17.625, 243.04
    gamma = math.log(clamped_rh) + (a * temp_c) / (b + temp_c)
    return (b * gamma) / max(1e-6, a - gamma)


def rh_ratio_from_temp_dewpoint(temp_c: float, dewpoint_c: float) -> float:
    """Recover relative humidity ratio [0.01, 1.0] from canopy and dewpoint temperatures."""
    es_t = max(1e-6, saturation_vapor_pressure_kpa(temp_c))
    es_d = saturation_vapor_pressure_kpa(min(temp_c, dewpoint_c))
    return max(0.01, min(1.0, es_d / es_t))


def stull_wet_bulb_c(temp_c: float, rh_pct: float) -> float:
    """Stull (2011) empirical wet-bulb temperature equation for orchard mist decisions."""
    rh = max(1.0, min(100.0, float(rh_pct)))
    term1 = temp_c * math.atan(0.151977 * math.sqrt(rh + 8.313659))
    term2 = math.atan(temp_c + rh)
    term3 = -math.atan(rh - 1.676331)
    term4 = 0.00391838 * (rh ** 1.5) * math.atan(0.023101 * rh)
    return term1 + term2 + term3 + term4 - 4.686035


def validate_and_sort_feature_dag(nodes: Iterable[DerivedFeatureNode | dict[str, Any]]) -> list[DerivedFeatureNode]:
    """Validate derived microclimate graph for cycles via 3-color DFS and return topological order."""
    parsed: dict[str, DerivedFeatureNode] = {}
    for item in nodes:
        node = item if isinstance(item, DerivedFeatureNode) else DerivedFeatureNode.from_dict(item)
        parsed[node.name] = node

    color: dict[str, int] = {name: 0 for name in parsed}
    stack: list[str] = []
    order: list[DerivedFeatureNode] = []

    def dfs(node_name: str) -> None:
        color[node_name] = 1
        stack.append(node_name)
        for dep in parsed[node_name].depends_on:
            if dep in BASE_SIGNALS:
                continue
            if dep not in parsed:
                raise SchemaMigrationError(f"Derived feature '{node_name}' references unknown input '{dep}'")
            state = color[dep]
            if state == 1:
                idx = stack.index(dep)
                raise CyclicFeatureGraphError(stack[idx:] + [dep])
            if state == 0:
                dfs(dep)
        stack.pop()
        color[node_name] = 2
        order.append(parsed[node_name])

    for name in sorted(parsed):
        if color[name] == 0:
            dfs(name)

    return order


class DewSchemaBridgeService:
    """Migrates v1/v2/v3 microclimate payloads and evaluates cycle-checked derived feature DAG."""

    SUPPORTED_SCHEMAS = {"v1", "v2", "v3"}

    def _evaluate_derived_node(self, node: DerivedFeatureNode, env: dict[str, float]) -> float:
        """Compute deterministic derived operator output from canonical and upstream values."""
        formula = node.formula
        if formula == "radiative_cooling":
            rad = env.get("net_radiation_wm2", 0.0)
            wind = max(0.1, env.get("wind_speed_mps", 0.5))
            return round((-rad) / (1.0 + 0.65 * wind), 6)
        if formula == "evaporative_chill":
            wb = env.get("wet_bulb_temp_c", 0.0)
            dp = env.get("dewpoint_temp_c", 0.0)
            wetness = env.get("leaf_wetness_ratio", 0.5)
            return round((wb - dp) * (1.0 - 0.35 * wetness), 6)
        if formula == "urgency_prior":
            cool = env.get("radiative_cooling_index", 0.0)
            chill = env.get("evaporative_chill_margin", 0.0)
            return round(0.04 * cool - 0.5 * chill, 6)
        # Generic linear sum across declared dependencies for custom DAG operators.
        vals = [env.get(dep, 0.0) for dep in node.depends_on]
        return round(sum(vals) / max(1, len(vals)), 6)

    def migrate_record(
        self,
        raw_record: dict[str, Any],
        schema_version: str | None = None,
        config_hash: str = "bootstrap",
        critical_bud_temp_c: float = -1.5,
        derived_graph: Iterable[DerivedFeatureNode | dict[str, Any]] = (),
        target_schema: str = "v3",
        use_cache: bool = True,
    ) -> CanonicalMicroclimateFrame:
        """Normalize v1/v2/v3 telemetry into canonical v3 microclimate frame."""
        src_schema = str(schema_version or raw_record.get("schema_version") or "v3").strip().lower()
        if src_schema not in self.SUPPORTED_SCHEMAS:
            raise UnsupportedSchemaError(f"Unsupported microclimate schema version: {src_schema!r}")

        dag_nodes = validate_and_sort_feature_dag(derived_graph)
        tick_id = str(raw_record.get("tick_id") or "anon-tick")
        slope_id = str(raw_record.get("slope_id") or "default_slope")
        fields = dict(raw_record.get("raw_fields") or raw_record)

        cache_basis = json.dumps(
            {
                "config_hash": config_hash,
                "src_schema": src_schema,
                "target_schema": target_schema,
                "critical_bud_temp_c": critical_bud_temp_c,
                "fields": fields,
                "dag": [n.to_dict() for n in dag_nodes],
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        cache_key = hashlib.sha256(cache_basis.encode("utf-8")).hexdigest()

        if use_cache:
            with _SCHEMA_CACHE_LOCK:
                cached = _SCHEMA_EVAL_CACHE.get(cache_key)
                if cached is not None and cached.config_hash == config_hash:
                    return CanonicalMicroclimateFrame(
                        tick_id=tick_id,
                        slope_id=slope_id,
                        source_schema=cached.source_schema,
                        target_schema=cached.target_schema,
                        config_hash=cached.config_hash,
                        canopy_temp_c=cached.canopy_temp_c,
                        dewpoint_temp_c=cached.dewpoint_temp_c,
                        wet_bulb_temp_c=cached.wet_bulb_temp_c,
                        relative_humidity_ratio=cached.relative_humidity_ratio,
                        vapor_pressure_deficit_kpa=cached.vapor_pressure_deficit_kpa,
                        frost_margin_c=cached.frost_margin_c,
                        net_radiation_wm2=cached.net_radiation_wm2,
                        wind_speed_mps=cached.wind_speed_mps,
                        leaf_wetness_ratio=cached.leaf_wetness_ratio,
                        derived_features=dict(cached.derived_features),
                        cache_hit=True,
                        migration_notes=cached.migration_notes,
                    )

        notes: list[str] = []
        if src_schema == "v1":
            if "temp_f" not in fields:
                raise SchemaMigrationError("v1 payload missing 'temp_f'")
            canopy_c = (float(fields["temp_f"]) - 32.0) * (5.0 / 9.0)
            rh_pct = float(fields.get("rel_humidity_pct", 75.0))
            rh_ratio = max(0.01, min(1.0, rh_pct / 100.0))
            dewpoint_c = dewpoint_from_temp_rh(canopy_c, rh_ratio)
            wet_bulb_c = stull_wet_bulb_c(canopy_c, rh_ratio * 100.0)
            wind_mps = max(0.0, float(fields.get("wind_kmh", 2.0)) / 3.6)
            # 1 langley/min = 697.8 W/m^2
            if "solar_langley_min" in fields:
                net_rad = float(fields["solar_langley_min"]) * 697.8
            else:
                net_rad = float(fields.get("radiation_wm2", -60.0))
            leaf_wet = max(0.0, min(1.0, float(fields.get("leaf_wetness_pct", 50.0)) / 100.0))
            notes.append("migrated_v1_imperial_to_si")
        elif src_schema == "v2":
            if "canopy_c" not in fields:
                raise SchemaMigrationError("v2 payload missing 'canopy_c'")
            canopy_c = float(fields["canopy_c"])
            if "dewpoint_c" in fields:
                dewpoint_c = float(fields["dewpoint_c"])
                rh_ratio = rh_ratio_from_temp_dewpoint(canopy_c, dewpoint_c)
            else:
                rh_ratio = max(0.01, min(1.0, float(fields.get("rh_ratio", 0.78))))
                dewpoint_c = dewpoint_from_temp_rh(canopy_c, rh_ratio)
            wet_bulb_c = stull_wet_bulb_c(canopy_c, rh_ratio * 100.0)
            wind_mps = max(0.0, float(fields.get("wind_mps", 1.0)))
            net_rad = float(fields.get("net_rad_wm2", -65.0))
            leaf_wet = max(0.0, min(1.0, float(fields.get("leaf_wetness_ratio", 0.6))))
            notes.append("migrated_v2_derived_wet_bulb")
        else:
            if "canopy_temp_c" not in fields:
                raise SchemaMigrationError("v3 payload missing 'canopy_temp_c'")
            canopy_c = float(fields["canopy_temp_c"])
            if "dewpoint_temp_c" in fields:
                dewpoint_c = float(fields["dewpoint_temp_c"])
                rh_ratio = rh_ratio_from_temp_dewpoint(canopy_c, dewpoint_c)
            else:
                rh_ratio = max(0.01, min(1.0, float(fields.get("relative_humidity_ratio", 0.8))))
                dewpoint_c = dewpoint_from_temp_rh(canopy_c, rh_ratio)
            if "wet_bulb_temp_c" in fields and fields["wet_bulb_temp_c"] is not None:
                wet_bulb_c = float(fields["wet_bulb_temp_c"])
            else:
                wet_bulb_c = stull_wet_bulb_c(canopy_c, rh_ratio * 100.0)
            wind_mps = max(0.0, float(fields.get("wind_speed_mps", 0.8)))
            net_rad = float(fields.get("net_radiation_wm2", -70.0))
            leaf_wet = max(0.0, min(1.0, float(fields.get("leaf_wetness_ratio", 0.65))))
            notes.append("native_v3_validated")

        vpd_kpa = max(0.0, saturation_vapor_pressure_kpa(canopy_c) - saturation_vapor_pressure_kpa(dewpoint_c))
        frost_margin = wet_bulb_c - float(critical_bud_temp_c)

        env: dict[str, float] = {
            "canopy_temp_c": round(canopy_c, 6),
            "dewpoint_temp_c": round(dewpoint_c, 6),
            "wet_bulb_temp_c": round(wet_bulb_c, 6),
            "relative_humidity_ratio": round(rh_ratio, 6),
            "vapor_pressure_deficit_kpa": round(vpd_kpa, 6),
            "frost_margin_c": round(frost_margin, 6),
            "net_radiation_wm2": round(net_rad, 6),
            "wind_speed_mps": round(wind_mps, 6),
            "leaf_wetness_ratio": round(leaf_wet, 6),
        }
        derived_vals: dict[str, float] = {}
        for node in dag_nodes:
            val = self._evaluate_derived_node(node, env)
            env[node.name] = val
            derived_vals[node.name] = val

        frame = CanonicalMicroclimateFrame(
            tick_id=tick_id,
            slope_id=slope_id,
            source_schema=src_schema,
            target_schema=target_schema,
            config_hash=config_hash,
            canopy_temp_c=env["canopy_temp_c"],
            dewpoint_temp_c=env["dewpoint_temp_c"],
            wet_bulb_temp_c=env["wet_bulb_temp_c"],
            relative_humidity_ratio=env["relative_humidity_ratio"],
            vapor_pressure_deficit_kpa=env["vapor_pressure_deficit_kpa"],
            frost_margin_c=env["frost_margin_c"],
            net_radiation_wm2=env["net_radiation_wm2"],
            wind_speed_mps=env["wind_speed_mps"],
            leaf_wetness_ratio=env["leaf_wetness_ratio"],
            derived_features=derived_vals,
            cache_hit=False,
            migration_notes=tuple(notes),
        )
        if use_cache:
            with _SCHEMA_CACHE_LOCK:
                _SCHEMA_EVAL_CACHE[cache_key] = frame
        return frame
