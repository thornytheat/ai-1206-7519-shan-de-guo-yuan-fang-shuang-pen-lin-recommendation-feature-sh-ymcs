"""Unit tests for offline drift and frost-alert calibration probe."""

from __future__ import annotations

import unittest

from orchard_mist_feats.orchard_drift_eval import OrchardDriftEvalService, compute_psi


class TestOrchardDriftEval(unittest.TestCase):
    """Validates PSI stability, ECE/PR-AUC metrics, and empty/all-negative slice safety."""

    def setUp(self) -> None:
        self.evaluator = OrchardDriftEvalService()

    def test_empty_slice_and_all_negative_bucket_safe(self) -> None:
        report = self.evaluator.run_probe(
            baseline_scores=[0.1, 0.2, 0.4, 0.6, 0.8, 0.9],
            current_scores=[0.15, 0.25, 0.42, 0.62, 0.82, 0.91],
            slices=[
                {"slice_id": "empty_gully", "records": []},
                {
                    "slice_id": "all_neg_terrace",
                    "records": [
                        {"logit": -1.5, "label": 0},
                        {"logit": 0.9, "label": 0},
                        {"logit": -0.4, "label": 0},
                    ],
                },
                {
                    "slice_id": "mixed_ridge",
                    "records": [
                        {"logit": 2.0, "label": 1},
                        {"logit": 1.2, "label": 1},
                        {"logit": -1.8, "label": 0},
                        {"logit": -0.9, "label": 0},
                    ],
                },
            ],
            alert_threshold=0.55,
            calibration_temperature=1.35,
        )
        self.assertEqual(report.empty_slice_count, 1)
        self.assertEqual(report.all_negative_bucket_count, 1)

        empty_res = report.slice_reports[0]
        self.assertEqual(empty_res.bucket_status, "EMPTY_SLICE")
        self.assertIsNone(empty_res.pr_auc)
        self.assertIsNone(empty_res.f1)

        neg_res = report.slice_reports[1]
        self.assertEqual(neg_res.bucket_status, "ALL_NEGATIVE_BUCKET")
        self.assertIsNone(neg_res.recall)
        self.assertIsNone(neg_res.pr_auc)
        self.assertIsNotNone(neg_res.false_positive_rate)

        mixed_res = report.slice_reports[2]
        self.assertEqual(mixed_res.bucket_status, "OK")
        self.assertAlmostEqual(mixed_res.pr_auc or 0.0, 1.0, places=6)

    def test_identical_distributions_yield_zero_psi(self) -> None:
        scores = [0.1, 0.2, 0.35, 0.5, 0.65, 0.8, 0.92]
        psi, status = compute_psi(scores, scores)
        self.assertEqual(psi, 0.0)
        self.assertEqual(status, "STABLE")

    def test_large_shift_triggers_significant_drift(self) -> None:
        base = [0.05, 0.1, 0.15, 0.2, 0.25, 0.3]
        shifted = [0.85, 0.9, 0.92, 0.95, 0.97, 0.99]
        psi, status = compute_psi(base, shifted)
        self.assertGreater(psi, 0.25)
        self.assertEqual(status, "SIGNIFICANT_DRIFT")

    def test_empty_distributions_return_insufficient_status(self) -> None:
        psi, status = compute_psi([], [0.5])
        self.assertEqual(psi, 0.0)
        self.assertEqual(status, "INSUFFICIENT_DISTRIBUTION")

    def test_constant_baseline_detects_shift_without_zero_division(self) -> None:
        psi, status = compute_psi([0.5, 0.5, 0.5], [0.5, 0.9, 0.5])
        self.assertAlmostEqual(psi, 1.0 / 3.0, places=5)
        self.assertEqual(status, "CONSTANT_BASELINE_DRIFT")

    def test_all_positive_slice_reports_valid_recall(self) -> None:
        res = self.evaluator.evaluate_slice(
            {
                "slice_id": "frost_event_only",
                "records": [{"prob": 0.9, "label": 1}, {"prob": 0.7, "label": 1}],
            },
            alert_threshold=0.55,
        )
        self.assertEqual(res.bucket_status, "ALL_POSITIVE_BUCKET")
        self.assertEqual(res.recall, 1.0)
        self.assertIsNone(res.false_positive_rate)


if __name__ == "__main__":
    unittest.main()
