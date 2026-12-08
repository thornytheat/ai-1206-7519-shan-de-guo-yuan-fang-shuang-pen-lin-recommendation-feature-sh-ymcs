"""Unit tests for single-pass Welford statistical stabilization."""

from __future__ import annotations

import math
import unittest

from orchard_mist_feats.frost_welford_stat import (
    ChannelAccumulator,
    FrostWelfordStatService,
    decimal_oracle_variance,
)


class TestFrostWelfordStat(unittest.TestCase):
    """Verifies large-offset stability, zero-variance protection, and masked Welford reductions."""

    def setUp(self) -> None:
        self.service = FrostWelfordStatService(eps=1e-8)

    def test_large_offset_and_constant_channel_no_nan(self) -> None:
        base = 100000.0
        perturbations = [0.12, -0.07, 0.05, -0.10, 0.04, -0.04]
        rows = [
            {"elev_offset_baro": base + p, "frozen_pad_const": 0.85}
            for p in perturbations
        ]
        res = self.service.fit_transform(rows, channels=["elev_offset_baro", "frozen_pad_const"])
        oracle_mean, oracle_var = decimal_oracle_variance([base + p for p in perturbations], ddof=0)

        baro_stat = res.stats["elev_offset_baro"]
        const_stat = res.stats["frozen_pad_const"]
        self.assertTrue(math.isfinite(baro_stat.variance))
        self.assertLess(abs(baro_stat.mean - oracle_mean), 1e-9)
        self.assertLess(abs(baro_stat.variance - oracle_var), 1e-9)
        self.assertFalse(baro_stat.is_constant)

        self.assertTrue(const_stat.is_constant)
        self.assertEqual(const_stat.variance, 0.0)
        self.assertIn("ZERO_VARIANCE_CHANNEL", res.reason_codes)
        for z_row in res.z_rows:
            self.assertEqual(z_row["frozen_pad_const"], 0.0)
            self.assertTrue(math.isfinite(z_row["elev_offset_baro"]))

    def test_masked_invalid_rows_do_not_contaminate_stats(self) -> None:
        rows = [
            {"canopy_temp_c": 1.0},
            {"canopy_temp_c": -1.0},
            {"canopy_temp_c": 99999.0},
        ]
        res = self.service.fit_transform(rows, channels=["canopy_temp_c"], valid_mask=[1, 1, 0])
        self.assertEqual(res.stats["canopy_temp_c"].count, 2)
        self.assertAlmostEqual(res.stats["canopy_temp_c"].mean, 0.0, places=9)
        self.assertEqual(res.z_rows[2]["canopy_temp_c"], 0.0)

    def test_parallel_shard_merge_matches_single_pass(self) -> None:
        all_rows = [{"net_radiation_wm2": -50.0 - i * 3.5} for i in range(12)]
        single = self.service.fit_channels(all_rows, channels=["net_radiation_wm2"])
        merged = self.service.fit_parallel_shards(
            [all_rows[:4], all_rows[4:9], all_rows[9:]],
            channels=["net_radiation_wm2"],
        )
        self.assertAlmostEqual(single["net_radiation_wm2"].mean, merged["net_radiation_wm2"].mean, places=10)
        self.assertAlmostEqual(single["net_radiation_wm2"].variance, merged["net_radiation_wm2"].variance, places=10)

    def test_empty_or_single_element_channel_safe(self) -> None:
        res_empty = self.service.fit_transform([], channels=["canopy_temp_c"])
        self.assertEqual(res_empty.stats["canopy_temp_c"].count, 0)
        self.assertTrue(res_empty.stats["canopy_temp_c"].is_constant)

        res_one = self.service.fit_transform([{"canopy_temp_c": -2.2}], channels=["canopy_temp_c"])
        self.assertEqual(res_one.z_rows[0]["canopy_temp_c"], 0.0)

    def test_non_finite_values_skipped_safely(self) -> None:
        rows = [
            {"canopy_temp_c": 0.0},
            {"canopy_temp_c": float("nan")},
            {"canopy_temp_c": 2.0},
        ]
        res = self.service.fit_transform(rows, channels=["canopy_temp_c"])
        self.assertEqual(res.stats["canopy_temp_c"].count, 2)
        self.assertAlmostEqual(res.stats["canopy_temp_c"].mean, 1.0, places=9)
        self.assertEqual(res.z_rows[1]["canopy_temp_c"], 0.0)

    def test_accumulator_merge_with_empty_partner(self) -> None:
        acc = ChannelAccumulator(channel_name="x")
        acc.update(3.0)
        acc.update(5.0)
        empty = ChannelAccumulator(channel_name="x")
        merged = acc.merge(empty)
        self.assertEqual(merged.count, 2)
        self.assertAlmostEqual(merged.mean, 4.0, places=9)


if __name__ == "__main__":
    unittest.main()
