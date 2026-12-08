"""Unit tests for 3-tier meteorological outage fallback mux and OOD free-energy guard."""

from __future__ import annotations

import unittest

from orchard_mist_feats.station_outage_mux import (
    SlopeBaselineSnapshot,
    StationOutageMuxService,
    calibrate_frost_probability,
    compute_free_energy_ood,
    invalidate_station_cache,
    station_cache_stats,
)


class TestStationOutageMux(unittest.TestCase):
    """Validates 3-tier fallback routing, OOD spike rejection, calibration, and caching."""

    def setUp(self) -> None:
        self.mux = StationOutageMuxService()
        invalidate_station_cache("station-test-init")
        self.baseline = SlopeBaselineSnapshot(
            slope_id="south_terrace_cherry_02",
            hour_bucket="02",
            elevation_m=960.0,
            canopy_temp_c=0.5,
            dewpoint_temp_c=-1.4,
            net_radiation_wm2=-69.0,
            wind_speed_mps=0.7,
            leaf_wetness_ratio=0.64,
        )

    def test_ood_spike_rejected_and_falls_back_through_three_tiers(self) -> None:
        # Live tower reports extreme OOD spike (+58.5C, -940 W/m2) while marked online.
        ood_tower = {
            "station_id": "ST-SC-960",
            "online": True,
            "last_heartbeat_utc": "2026-04-03T02:28:00Z",
            "canopy_temp_c": 58.5,
            "dewpoint_temp_c": -18.0,
            "net_radiation_wm2": -940.0,
            "wind_speed_mps": 32.0,
            "leaf_wetness_ratio": 0.01,
        }
        neighbor = {
            "station_id": "ST-SC-910",
            "online": True,
            "last_heartbeat_utc": "2026-04-03T02:25:00Z",
            "elevation_m": 910.0,
            "distance_km": 2.1,
            "canopy_temp_c": 0.9,
            "dewpoint_temp_c": -1.1,
            "net_radiation_wm2": -67.0,
            "wind_speed_mps": 0.75,
            "leaf_wetness_ratio": 0.61,
        }
        res_tier2 = self.mux.resolve_station(
            slope_id="south_terrace_cherry_02",
            slope_elevation_m=960.0,
            decision_ts_utc="2026-04-03T02:30:00Z",
            live_tower=ood_tower,
            contour_neighbors=[neighbor],
            baseline=self.baseline,
            config_hash="mux-v1",
        )
        self.assertEqual(res_tier2.selected_tier, "contour_neighbor")
        self.assertIn("OOD_ENERGY_REJECTED", res_tier2.reason_codes)
        # Lapse rate: 0.9 + (-0.0065) * (960 - 910) = 0.575
        self.assertAlmostEqual(res_tier2.canopy_temp_c, 0.575, places=4)

        # Now neighbor is outside contour elevation band -> must fall back to Tier 3 baseline.
        far_neighbor = dict(neighbor, elevation_m=1200.0, distance_km=7.0)
        res_tier3 = self.mux.resolve_station(
            slope_id="south_terrace_cherry_02",
            slope_elevation_m=960.0,
            decision_ts_utc="2026-04-03T02:30:00Z",
            live_tower=ood_tower,
            contour_neighbors=[far_neighbor],
            baseline=self.baseline,
            config_hash="mux-v1",
        )
        self.assertEqual(res_tier3.selected_tier, "slope_baseline")
        self.assertTrue(res_tier3.degraded)
        self.assertIn("FALLBACK_SLOPE_BASELINE", res_tier3.reason_codes)

    def test_healthy_live_tower_selected_at_tier1(self) -> None:
        healthy_tower = {
            "station_id": "ST-OK",
            "online": True,
            "last_heartbeat_utc": "2026-04-03T02:27:00Z",
            "canopy_temp_c": 0.2,
            "dewpoint_temp_c": -1.5,
            "net_radiation_wm2": -71.0,
            "wind_speed_mps": 0.65,
            "leaf_wetness_ratio": 0.66,
        }
        res = self.mux.resolve_station(
            slope_id="south_terrace_cherry_02",
            slope_elevation_m=960.0,
            decision_ts_utc="2026-04-03T02:30:00Z",
            live_tower=healthy_tower,
            contour_neighbors=[],
            baseline=self.baseline,
            config_hash="mux-v1",
        )
        self.assertEqual(res.selected_tier, "live_tower")
        self.assertFalse(res.degraded)
        self.assertEqual(res.fallback_penalty, 0.0)

    def test_stale_tower_triggers_fallback(self) -> None:
        stale_tower = {
            "station_id": "ST-STALE",
            "online": True,
            "last_heartbeat_utc": "2026-04-03T01:00:00Z",
            "canopy_temp_c": 0.2,
            "dewpoint_temp_c": -1.5,
            "net_radiation_wm2": -71.0,
            "wind_speed_mps": 0.65,
            "leaf_wetness_ratio": 0.66,
        }
        res = self.mux.resolve_station(
            slope_id="south_terrace_cherry_02",
            slope_elevation_m=960.0,
            decision_ts_utc="2026-04-03T02:30:00Z",
            live_tower=stale_tower,
            contour_neighbors=[],
            baseline=self.baseline,
            config_hash="mux-v1",
        )
        self.assertEqual(res.selected_tier, "slope_baseline")
        self.assertIn("LIVE_TOWER_STALE", res.reason_codes)

    def test_temperature_calibration_moderates_extreme_probabilities(self) -> None:
        raw_p, cal_p = calibrate_frost_probability(
            canopy_temp_c=-4.0,
            dewpoint_temp_c=-5.0,
            net_radiation_wm2=-95.0,
            temperature=2.0,
        )
        self.assertGreater(raw_p, cal_p)
        self.assertGreater(cal_p, 0.5)

    def test_ood_energy_score_caps_calibrated_probability(self) -> None:
        ood = compute_free_energy_ood(
            canopy_temp_c=45.0,
            dewpoint_temp_c=-10.0,
            net_radiation_wm2=-500.0,
            wind_speed_mps=20.0,
            leaf_wetness_ratio=0.05,
            baseline=self.baseline,
        )
        self.assertTrue(ood.ood_rejected)
        self.assertLessEqual(ood.calibrated_frost_prob, 0.15)

    def test_station_cache_hit_and_invalidation(self) -> None:
        tower = {
            "station_id": "ST-CACHE",
            "online": True,
            "last_heartbeat_utc": "2026-04-03T02:27:00Z",
            "canopy_temp_c": 0.4,
            "dewpoint_temp_c": -1.3,
            "net_radiation_wm2": -68.0,
            "wind_speed_mps": 0.7,
            "leaf_wetness_ratio": 0.63,
        }
        r1 = self.mux.resolve_station(
            slope_id="south_terrace_cherry_02",
            slope_elevation_m=960.0,
            decision_ts_utc="2026-04-03T02:30:00Z",
            live_tower=tower,
            contour_neighbors=[],
            baseline=self.baseline,
            config_hash="mux-cache-1",
        )
        r2 = self.mux.resolve_station(
            slope_id="south_terrace_cherry_02",
            slope_elevation_m=960.0,
            decision_ts_utc="2026-04-03T02:30:00Z",
            live_tower=tower,
            contour_neighbors=[],
            baseline=self.baseline,
            config_hash="mux-cache-1",
        )
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r2.cache_hit)
        invalidate_station_cache("mux-cache-2")
        self.assertEqual(station_cache_stats()["cached_entries"], 0)


if __name__ == "__main__":
    unittest.main()
