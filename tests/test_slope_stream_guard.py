"""Unit tests for causal cutoff guard on mountain orchard telemetry streams."""

from __future__ import annotations

import unittest

from orchard_mist_feats.slope_stream_guard import (
    SlopeStreamGuardService,
    SlopeTickRecord,
    TimestampParseError,
    parse_iso_utc_seconds,
)


class TestSlopeStreamGuard(unittest.TestCase):
    """Verifies strict causal isolation and post-dawn label leakage prevention."""

    def setUp(self) -> None:
        self.guard = SlopeStreamGuardService()

    def test_future_records_never_mutate_past_features(self) -> None:
        base_records = [
            {
                "tick_id": "t1",
                "slope_id": "slope_a",
                "ts_utc": "2026-04-03T01:00:00Z",
                "schema_version": "v3",
                "canopy_temp_c": 1.1,
                "dawn_frost_loss_pct": 2.0,
                "label_settled_ts_utc": "2026-04-03T01:30:00Z",
            },
            {
                "tick_id": "t2",
                "slope_id": "slope_a",
                "ts_utc": "2026-04-03T02:00:00Z",
                "schema_version": "v3",
                "canopy_temp_c": -0.3,
                "dawn_frost_loss_pct": 45.0,
                "label_settled_ts_utc": "2026-04-03T06:40:00Z",
            },
        ]
        future_records = base_records + [
            {
                "tick_id": "t3-future",
                "slope_id": "slope_a",
                "ts_utc": "2026-04-03T03:45:00Z",
                "schema_version": "v3",
                "canopy_temp_c": -6.5,
                "dawn_frost_loss_pct": 98.0,
                "label_settled_ts_utc": "2026-04-03T07:00:00Z",
            }
        ]
        summary_base = self.guard.enforce_causal_cutoff(
            base_records, decision_ts_utc="2026-04-03T02:30:00Z", slope_id="slope_a"
        )
        summary_with_future = self.guard.enforce_causal_cutoff(
            future_records, decision_ts_utc="2026-04-03T02:30:00Z", slope_id="slope_a"
        )
        self.assertEqual(summary_base.prefix_digest, summary_with_future.prefix_digest)
        self.assertEqual(summary_base.historical_frost_loss_rate, summary_with_future.historical_frost_loss_rate)
        self.assertEqual(summary_with_future.dropped_future_count, 1)
        self.assertEqual(summary_with_future.redacted_label_count, 1)

    def test_mixed_timezone_timestamps_align_to_utc(self) -> None:
        epoch_z = parse_iso_utc_seconds("2026-04-03T02:00:00Z")
        epoch_plus8 = parse_iso_utc_seconds("2026-04-03T10:00:00+08:00")
        self.assertEqual(epoch_z, epoch_plus8)

    def test_post_dawn_label_without_settlement_time_redacted(self) -> None:
        records = [
            SlopeTickRecord(
                tick_id="t-unsettled",
                slope_id="slope_a",
                ts_utc="2026-04-03T02:00:00Z",
                schema_version="v3",
                raw_fields={"canopy_temp_c": -0.8},
                dawn_frost_loss_pct=60.0,
                label_settled_ts_utc=None,
            )
        ]
        summary = self.guard.enforce_causal_cutoff(records, "2026-04-03T02:30:00Z", "slope_a")
        self.assertEqual(summary.redacted_label_count, 1)
        self.assertIsNone(summary.accepted_ticks[0].settled_frost_loss_pct)
        self.assertTrue(summary.accepted_ticks[0].label_redacted)

    def test_input_permutation_produces_identical_prefix_digest(self) -> None:
        recs = [
            {"tick_id": "t2", "slope_id": "s1", "ts_utc": "2026-04-03T02:10:00Z", "canopy_temp_c": -0.5},
            {"tick_id": "t1", "slope_id": "s1", "ts_utc": "2026-04-03T01:10:00Z", "canopy_temp_c": 1.2},
        ]
        s_forward = self.guard.enforce_causal_cutoff(recs, "2026-04-03T02:30:00Z", "s1")
        s_reversed = self.guard.enforce_causal_cutoff(list(reversed(recs)), "2026-04-03T02:30:00Z", "s1")
        self.assertEqual(s_forward.prefix_digest, s_reversed.prefix_digest)

    def test_expanding_prefix_oof_target_rate_excludes_future_labels(self) -> None:
        recs = [
            {
                "tick_id": "t1",
                "slope_id": "s1",
                "ts_utc": "2026-04-03T01:00:00Z",
                "dawn_frost_loss_pct": 10.0,
                "label_settled_ts_utc": "2026-04-03T01:20:00Z",
            },
            {
                "tick_id": "t2",
                "slope_id": "s1",
                "ts_utc": "2026-04-03T02:00:00Z",
                "dawn_frost_loss_pct": 90.0,
                "label_settled_ts_utc": "2026-04-03T06:00:00Z",
            },
            {
                "tick_id": "t3",
                "slope_id": "s1",
                "ts_utc": "2026-04-03T03:00:00Z",
                "dawn_frost_loss_pct": 85.0,
                "label_settled_ts_utc": "2026-04-03T06:30:00Z",
            },
        ]
        oof = self.guard.build_prefix_oof_target_rate(recs, slope_id="s1", prior_loss_pct=5.0, prior_weight=2.0)
        self.assertEqual(oof[0]["prior_settled_count"], 0)
        self.assertEqual(oof[1]["prior_settled_count"], 1)
        self.assertEqual(oof[2]["prior_settled_count"], 1)
        self.assertAlmostEqual(oof[2]["oof_prefix_frost_loss_pct"], (10.0 + 10.0) / 3.0, places=5)

    def test_invalid_timestamp_raises_explicit_error(self) -> None:
        with self.assertRaises(TimestampParseError):
            self.guard.enforce_causal_cutoff(
                [{"tick_id": "bad", "slope_id": "s1", "ts_utc": "not-a-date"}],
                decision_ts_utc="2026-04-03T02:30:00Z",
                slope_id="s1",
            )


if __name__ == "__main__":
    unittest.main()
