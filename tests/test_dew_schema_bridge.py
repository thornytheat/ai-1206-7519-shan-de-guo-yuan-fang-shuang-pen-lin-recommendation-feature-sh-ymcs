"""Unit tests for microclimate v1/v2/v3 schema migration, DAG cycle detection, and cache."""

from __future__ import annotations

import unittest

from orchard_mist_feats.dew_schema_bridge import (
    CyclicFeatureGraphError,
    DewSchemaBridgeService,
    UnsupportedSchemaError,
    invalidate_schema_cache,
    schema_cache_stats,
)


class TestDewSchemaBridge(unittest.TestCase):
    """Validates cross-generation physical alignment, DAG cycle rejection, and config caching."""

    def setUp(self) -> None:
        self.bridge = DewSchemaBridgeService()
        invalidate_schema_cache("test-hash-init")

    def test_v1_v2_v3_physical_unit_alignment(self) -> None:
        v1 = self.bridge.migrate_record(
            {
                "tick_id": "t-v1",
                "slope_id": "east_ridge",
                "temp_f": 32.0,
                "rel_humidity_pct": 80.0,
                "wind_kmh": 3.6,
                "solar_langley_min": -0.1,
                "leaf_wetness_pct": 70.0,
            },
            schema_version="v1",
            config_hash="cfg-a",
        )
        v2 = self.bridge.migrate_record(
            {
                "tick_id": "t-v2",
                "slope_id": "east_ridge",
                "canopy_c": 0.0,
                "rh_ratio": 0.80,
                "wind_mps": 1.0,
                "net_rad_wm2": -69.78,
                "leaf_wetness_ratio": 0.70,
            },
            schema_version="v2",
            config_hash="cfg-a",
        )
        v3 = self.bridge.migrate_record(
            {
                "tick_id": "t-v3",
                "slope_id": "east_ridge",
                "canopy_temp_c": 0.0,
                "relative_humidity_ratio": 0.80,
                "wind_speed_mps": 1.0,
                "net_radiation_wm2": -69.78,
                "leaf_wetness_ratio": 0.70,
            },
            schema_version="v3",
            config_hash="cfg-a",
        )
        self.assertAlmostEqual(v1.canopy_temp_c, v2.canopy_temp_c, places=4)
        self.assertAlmostEqual(v2.dewpoint_temp_c, v3.dewpoint_temp_c, places=4)
        self.assertAlmostEqual(v1.wet_bulb_temp_c, v3.wet_bulb_temp_c, places=4)
        self.assertAlmostEqual(v1.wind_speed_mps, v3.wind_speed_mps, places=4)

    def test_feature_dag_cycle_detection_returns_path(self) -> None:
        cyclic_graph = [
            {"name": "alpha_idx", "depends_on": ["beta_idx"], "formula": "linear"},
            {"name": "beta_idx", "depends_on": ["gamma_idx"], "formula": "linear"},
            {"name": "gamma_idx", "depends_on": ["alpha_idx"], "formula": "linear"},
        ]
        with self.assertRaises(CyclicFeatureGraphError) as ctx:
            self.bridge.migrate_record(
                {"canopy_temp_c": 0.2, "dewpoint_temp_c": -1.4},
                schema_version="v3",
                derived_graph=cyclic_graph,
            )
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 3)
        self.assertEqual(ctx.exception.cycle_path[0], ctx.exception.cycle_path[-1])

    def test_self_dependency_cycle_rejected(self) -> None:
        self_loop = [{"name": "loop_node", "depends_on": ["loop_node"], "formula": "linear"}]
        with self.assertRaises(CyclicFeatureGraphError) as ctx:
            self.bridge.migrate_record(
                {"canopy_temp_c": 0.2, "dewpoint_temp_c": -1.4},
                schema_version="v3",
                derived_graph=self_loop,
            )
        self.assertEqual(ctx.exception.cycle_path, ["loop_node", "loop_node"])

    def test_config_hash_cache_hit_and_invalidation(self) -> None:
        rec = {"tick_id": "t-cache", "canopy_temp_c": -0.5, "dewpoint_temp_c": -2.0}
        first = self.bridge.migrate_record(rec, schema_version="v3", config_hash="hash-v1")
        second = self.bridge.migrate_record(rec, schema_version="v3", config_hash="hash-v1")
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)
        self.assertGreaterEqual(schema_cache_stats()["cached_entries"], 1)

        receipt = invalidate_schema_cache("hash-v2")
        self.assertGreaterEqual(receipt["cleared_entries"], 1)
        third = self.bridge.migrate_record(rec, schema_version="v3", config_hash="hash-v2")
        self.assertFalse(third.cache_hit)

    def test_derived_topological_order_computes_downstream_nodes(self) -> None:
        graph = [
            {
                "name": "sprinkler_urgency_prior",
                "depends_on": ["radiative_cooling_index", "evaporative_chill_margin"],
                "formula": "urgency_prior",
            },
            {
                "name": "radiative_cooling_index",
                "depends_on": ["net_radiation_wm2", "wind_speed_mps"],
                "formula": "radiative_cooling",
            },
            {
                "name": "evaporative_chill_margin",
                "depends_on": ["wet_bulb_temp_c", "dewpoint_temp_c", "leaf_wetness_ratio"],
                "formula": "evaporative_chill",
            },
        ]
        frame = self.bridge.migrate_record(
            {
                "canopy_temp_c": -1.0,
                "dewpoint_temp_c": -2.5,
                "net_radiation_wm2": -80.0,
                "wind_speed_mps": 0.5,
                "leaf_wetness_ratio": 0.8,
            },
            schema_version="v3",
            derived_graph=graph,
            config_hash="topo-hash",
        )
        self.assertIn("sprinkler_urgency_prior", frame.derived_features)
        self.assertGreater(frame.derived_features["radiative_cooling_index"], 0.0)

    def test_unsupported_schema_raises_error(self) -> None:
        with self.assertRaises(UnsupportedSchemaError):
            self.bridge.migrate_record({"canopy_temp_c": 0.0}, schema_version="v9")


if __name__ == "__main__":
    unittest.main()
