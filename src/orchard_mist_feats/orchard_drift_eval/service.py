"""Safe PSI drift and frost-alert calibration evaluator handling empty and all-negative slices."""

from __future__ import annotations

import math
from typing import Any, Sequence

from .contracts import (
    DriftProbeReport,
    EvaluationSliceInput,
    SliceCalibrationMetrics,
)


def _sigmoid(x: float) -> float:
    if x >= 0.0:
        z = math.exp(-min(700.0, x))
        return 1.0 / (1.0 + z)
    z = math.exp(max(-700.0, x))
    return z / (1.0 + z)


def compute_psi(
    baseline_scores: Sequence[float],
    current_scores: Sequence[float],
    num_bins: int = 5,
) -> tuple[float, str]:
    """Compute Population Stability Index across score quantiles with empty-array protection."""
    if not baseline_scores or not current_scores:
        return 0.0, "INSUFFICIENT_DISTRIBUTION"

    bins = max(2, int(num_bins))
    sorted_base = sorted(float(v) for v in baseline_scores)
    lo = sorted_base[0]
    hi = sorted_base[-1]
    if abs(hi - lo) <= 1e-12:
        # Degenerate constant baseline: measure fraction shifted away from baseline constant.
        shifted = sum(1 for v in current_scores if abs(float(v) - lo) > 1e-9)
        frac = shifted / max(1, len(current_scores))
        return round(frac, 6), "CONSTANT_BASELINE_DRIFT" if frac > 0.0 else "STABLE"

    edges = [lo + (hi - lo) * (i / bins) for i in range(bins + 1)]
    base_counts = [0] * bins
    curr_counts = [0] * bins

    def bin_index(val: float) -> int:
        if val <= edges[0]:
            return 0
        if val >= edges[-1]:
            return bins - 1
        span = (hi - lo) / bins
        idx = int((val - lo) / span)
        return max(0, min(bins - 1, idx))

    for val in baseline_scores:
        base_counts[bin_index(float(val))] += 1
    for val in current_scores:
        curr_counts[bin_index(float(val))] += 1

    eps = 1e-6
    psi_val = 0.0
    n_base = float(len(baseline_scores))
    n_curr = float(len(current_scores))
    for b_cnt, c_cnt in zip(base_counts, curr_counts):
        b_pct = max(eps, b_cnt / n_base)
        c_pct = max(eps, c_cnt / n_curr)
        psi_val += (c_pct - b_pct) * math.log(c_pct / b_pct)

    psi_rounded = round(max(0.0, psi_val), 6)
    if psi_rounded >= 0.25:
        status = "SIGNIFICANT_DRIFT"
    elif psi_rounded >= 0.10:
        status = "MODERATE_DRIFT"
    else:
        status = "STABLE"
    return psi_rounded, status


def _compute_ece(probs: Sequence[float], labels: Sequence[int], num_bins: int = 5) -> float:
    n = len(probs)
    if n == 0:
        return 0.0
    bins = max(2, int(num_bins))
    ece = 0.0
    for b in range(bins):
        low = b / bins
        high = (b + 1) / bins
        members = [
            (p, y)
            for p, y in zip(probs, labels)
            if (low <= p < high) or (b == bins - 1 and abs(p - 1.0) <= 1e-12)
        ]
        if not members:
            continue
        avg_conf = sum(p for p, _ in members) / len(members)
        avg_acc = sum(y for _, y in members) / len(members)
        ece += (len(members) / n) * abs(avg_acc - avg_conf)
    return round(ece, 6)


def _compute_pr_auc(probs: Sequence[float], labels: Sequence[int]) -> float | None:
    pos_total = sum(1 for y in labels if y == 1)
    if pos_total == 0:
        return None
    ranked = sorted(zip(probs, labels), key=lambda item: (-item[0], -item[1]))
    tp = 0
    fp = 0
    prev_recall = 0.0
    area = 0.0
    for _, y in ranked:
        if y == 1:
            tp += 1
        else:
            fp += 1
        recall = tp / pos_total
        precision = tp / (tp + fp)
        area += (recall - prev_recall) * precision
        prev_recall = recall
    return round(area, 6)


class OrchardDriftEvalService:
    """Evaluates offline feature drift and frost-alert probability calibration safely."""

    def evaluate_slice(
        self,
        slice_input: EvaluationSliceInput | dict[str, Any],
        alert_threshold: float = 0.55,
        calibration_temperature: float = 1.35,
    ) -> SliceCalibrationMetrics:
        """Compute slice calibration & classification metrics with empty/all-negative guards."""
        sl = (
            slice_input
            if isinstance(slice_input, EvaluationSliceInput)
            else EvaluationSliceInput.from_dict(slice_input)
        )
        n = len(sl.records)
        if n == 0:
            return SliceCalibrationMetrics(
                slice_id=sl.slice_id,
                bucket_status="EMPTY_SLICE",
                sample_count=0,
                positive_count=0,
                negative_count=0,
                precision=None,
                recall=None,
                f1=None,
                pr_auc=None,
                ece=None,
                brier_score=None,
                false_positive_rate=None,
                alert_rate=None,
            )

        temp = max(0.2, float(calibration_temperature))
        probs: list[float] = []
        labels: list[int] = []
        for rec in sl.records:
            if "prob" in rec and rec["prob"] is not None:
                p = max(0.0, min(1.0, float(rec["prob"])))
            else:
                logit = float(rec.get("logit", 0.0))
                p = _sigmoid(logit / temp)
            probs.append(p)
            labels.append(1 if int(rec.get("label", 0)) > 0 else 0)

        pos_count = sum(labels)
        neg_count = n - pos_count
        preds = [1 if p >= alert_threshold else 0 for p in probs]
        tp = sum(1 for pr, y in zip(preds, labels) if pr == 1 and y == 1)
        fp = sum(1 for pr, y in zip(preds, labels) if pr == 1 and y == 0)
        fn = sum(1 for pr, y in zip(preds, labels) if pr == 0 and y == 1)

        brier = round(sum((p - y) ** 2 for p, y in zip(probs, labels)) / n, 6)
        ece = _compute_ece(probs, labels)
        alert_rate = round(sum(preds) / n, 6)
        fpr = round(fp / neg_count, 6) if neg_count > 0 else None

        if pos_count == 0:
            return SliceCalibrationMetrics(
                slice_id=sl.slice_id,
                bucket_status="ALL_NEGATIVE_BUCKET",
                sample_count=n,
                positive_count=0,
                negative_count=neg_count,
                precision=0.0 if (tp + fp) > 0 else None,
                recall=None,
                f1=None,
                pr_auc=None,
                ece=ece,
                brier_score=brier,
                false_positive_rate=fpr,
                alert_rate=alert_rate,
            )

        precision = round(tp / (tp + fp), 6) if (tp + fp) > 0 else 0.0
        recall = round(tp / (tp + fn), 6) if (tp + fn) > 0 else 0.0
        f1 = (
            round(2.0 * precision * recall / (precision + recall), 6)
            if (precision + recall) > 0.0
            else 0.0
        )
        pr_auc = _compute_pr_auc(probs, labels)
        status = "ALL_POSITIVE_BUCKET" if neg_count == 0 else "OK"

        return SliceCalibrationMetrics(
            slice_id=sl.slice_id,
            bucket_status=status,
            sample_count=n,
            positive_count=pos_count,
            negative_count=neg_count,
            precision=precision,
            recall=recall,
            f1=f1,
            pr_auc=pr_auc,
            ece=ece,
            brier_score=brier,
            false_positive_rate=fpr,
            alert_rate=alert_rate,
        )

    def run_probe(
        self,
        baseline_scores: Sequence[float],
        current_scores: Sequence[float],
        slices: Sequence[EvaluationSliceInput | dict[str, Any]],
        alert_threshold: float = 0.55,
        calibration_temperature: float = 1.35,
    ) -> DriftProbeReport:
        """Execute full offline PSI drift and per-slice frost-alert calibration evaluation."""
        psi, psi_status = compute_psi(baseline_scores, current_scores)
        slice_reports = tuple(
            self.evaluate_slice(
                sl,
                alert_threshold=alert_threshold,
                calibration_temperature=calibration_temperature,
            )
            for sl in slices
        )

        empty_cnt = sum(1 for r in slice_reports if r.bucket_status == "EMPTY_SLICE")
        all_neg_cnt = sum(1 for r in slice_reports if r.bucket_status == "ALL_NEGATIVE_BUCKET")
        total_samples = sum(r.sample_count for r in slice_reports)

        all_probs: list[float] = []
        all_labels: list[int] = []
        temp = max(0.2, float(calibration_temperature))
        for raw_sl in slices:
            sl = raw_sl if isinstance(raw_sl, EvaluationSliceInput) else EvaluationSliceInput.from_dict(raw_sl)
            for rec in sl.records:
                if "prob" in rec and rec["prob"] is not None:
                    p = max(0.0, min(1.0, float(rec["prob"])))
                else:
                    p = _sigmoid(float(rec.get("logit", 0.0)) / temp)
                all_probs.append(p)
                all_labels.append(1 if int(rec.get("label", 0)) > 0 else 0)

        overall_ece = _compute_ece(all_probs, all_labels) if all_probs else None
        overall_pr_auc = _compute_pr_auc(all_probs, all_labels) if all_probs else None

        return DriftProbeReport(
            psi=psi,
            psi_status=psi_status,
            calibration_temperature=round(temp, 4),
            alert_threshold=float(alert_threshold),
            total_samples=total_samples,
            empty_slice_count=empty_cnt,
            all_negative_bucket_count=all_neg_cnt,
            overall_ece=overall_ece,
            overall_pr_auc=overall_pr_auc,
            slice_reports=slice_reports,
        )
