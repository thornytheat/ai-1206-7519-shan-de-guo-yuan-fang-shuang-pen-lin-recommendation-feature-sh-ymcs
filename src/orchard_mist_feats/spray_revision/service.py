"""Spray recommendation revision ledger: idempotent backfill reconciliation with slope-level diffs.

The ledger turns every frost-generation run into a monotonic *revision* of one episode's
spray recommendations.  The original frame is issued immediately (the scheduler cannot wait
for a late backfill); each accepted backfill creates exactly one new revision whose slope
deltas decide which slopes actually switch recommendation.  Concurrent retries with the same
backfill key replay the committed result instead of appending another audit link.  Every
revision freezes the contract version/config_hash/thresholds under which it was produced, so
issued frames remain retrievable under their original 口径 after contract rollback.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import replace
from typing import Any, Callable, Sequence

from ..dew_schema_bridge.service import rh_ratio_from_temp_dewpoint, stull_wet_bulb_c
from ..frost_feat_audit import FrostFeatAuditService, clear_audit_summary_cache
from ..orchard_wal_db import OrchardWalStore, utc_now_iso
from ..station_outage_mux.service import calibrate_frost_probability
from .contracts import (
    ACTION_NO_DISPATCH,
    ACTION_START_SPRAY,
    ACTION_STOP_SPRAY,
    CHANGE_CARRIED_FORWARD,
    CHANGE_NEW_SPRAY,
    CHANGE_ORIGINAL_ISSUED,
    CHANGE_SCOPE_ADDED,
    CHANGE_STABLE_CLEAR,
    CHANGE_STABLE_SPRAY,
    CHANGE_WITHDRAW_SPRAY,
    CODE_IDEMPOTENCY_CONFLICT,
    CODE_STALE_REVISION,
    DEFAULT_CALIBRATION_TEMPERATURE,
    DEFAULT_CRITICAL_BUD_TEMP_C,
    DEFAULT_FROST_PROBABILITY_THRESHOLD,
    DEFAULT_TRIGGER_WET_BULB_C,
    DISPATCH_STATUS_ISSUED,
    CONTRACT_THRESHOLD_KEYS,
    ContractRef,
    DispatchCommand,
    EpisodeAlreadyIssuedError,
    EpisodeNotFoundError,
    BackfillIdempotencyConflictError,
    RecommendationDecision,
    RevisionAgreementReport,
    RevisionConflictError,
    RevisionPayloadError,
    RevisionReconcileResult,
    RevisionSnapshot,
    SlopeRevisionDiff,
    SprayRecommendation,
    StationSetDiff,
    KIND_BACKFILL,
    KIND_ORIGINAL,
    REASON_BACKFILL_NOT_COVERED,
    REASON_BOTH_TRIGGERS,
    REASON_EVIDENCE_STABLE,
    REASON_LATE_COLDER_OVERTURN,
    REASON_LATE_WARMER_CLEAR,
    REASON_NO_TRIGGER,
    REASON_ORIGINAL_FRAME_ISSUED,
    REASON_SCOPE_NEW_SLOPE,
    REASON_SOURCE_CHANGED_STABLE,
    REASON_WET_BULB_TRIGGER,
    REASON_FROST_PROB_TRIGGER,
    normalize_coverage,
    normalize_station_ids,
)

DEFAULT_DECISION_TS_UTC = "2026-04-03T02:30:00Z"

_METRIC_KEYS: tuple[str, ...] = (
    "wet_bulb_temp_c",
    "canopy_temp_c",
    "dewpoint_temp_c",
    "net_radiation_wm2",
    "wind_speed_mps",
    "leaf_wetness_ratio",
    "calibrated_frost_prob",
)


def canonical_json(obj: Any) -> str:
    """Deterministic canonical JSON encoding for digests and fingerprints."""
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)


def sha256_hex(text: str) -> str:
    """SHA-256 hex digest of a UTF-8 string."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def evaluate_slope_recommendation(
    *,
    wet_bulb_temp_c: float | None = None,
    canopy_temp_c: float | None = None,
    dewpoint_temp_c: float | None = None,
    net_radiation_wm2: float | None = None,
    wind_speed_mps: float | None = None,  # noqa: ARG001 - kept for call-site symmetry
    leaf_wetness_ratio: float | None = None,  # noqa: ARG001
    calibrated_frost_prob: float | None = None,
    trigger_wet_bulb_c: float = DEFAULT_TRIGGER_WET_BULB_C,
    frost_prob_threshold: float = DEFAULT_FROST_PROBABILITY_THRESHOLD,
    critical_bud_temp_c: float = DEFAULT_CRITICAL_BUD_TEMP_C,
    calibration_temperature: float = DEFAULT_CALIBRATION_TEMPERATURE,
) -> RecommendationDecision:
    """Evaluate the authoritative spray rule shared with the feature pipeline.

    A slope is recommended for spraying when its wet-bulb temperature is at or below the
    contract trigger OR its calibrated frost probability reaches the alert threshold.  Missing
    wet-bulb/probability signals are derived from the available SI microclimate readings using
    the same Stull / temperature-scaled calibration operators as the rest of the engine.
    """
    wb = _as_float(wet_bulb_temp_c)
    prob = _as_float(calibrated_frost_prob)
    canopy = _as_float(canopy_temp_c)
    dew = _as_float(dewpoint_temp_c)
    rad = _as_float(net_radiation_wm2)

    if wb is None and canopy is not None:
        if dew is not None:
            rh_pct = rh_ratio_from_temp_dewpoint(canopy, dew) * 100.0
        else:
            rh_pct = 75.0
        wb = round(stull_wet_bulb_c(canopy, rh_pct), 6)

    if prob is None and canopy is not None and dew is not None and rad is not None:
        _, prob = calibrate_frost_probability(
            canopy,
            dew,
            rad,
            temperature=calibration_temperature,
            critical_bud_temp_c=critical_bud_temp_c,
        )
        prob = round(prob, 6)

    trigger_wb = float(trigger_wet_bulb_c)
    trigger_prob = float(frost_prob_threshold)
    wb_triggered = wb is not None and wb <= trigger_wb
    prob_triggered = prob is not None and prob >= trigger_prob

    if wb_triggered and prob_triggered:
        reason = REASON_BOTH_TRIGGERS
    elif wb_triggered:
        reason = REASON_WET_BULB_TRIGGER
    elif prob_triggered:
        reason = REASON_FROST_PROB_TRIGGER
    else:
        reason = REASON_NO_TRIGGER

    score = wb if wb is not None else prob
    return RecommendationDecision(
        recommended=bool(wb_triggered or prob_triggered),
        reason_code=reason,
        decision_score=round(score, 6) if score is not None else None,
        wet_bulb_temp_c=wb,
        calibrated_frost_prob=prob,
        trigger_wet_bulb_c=trigger_wb,
        frost_prob_threshold=trigger_prob,
        wet_bulb_triggered=bool(wb_triggered),
        probability_triggered=bool(prob_triggered),
    )


def _evidence_is_colder(before: SprayRecommendation, after: SprayRecommendation) -> bool:
    """Attribute a False->True flip to colder late evidence using comparable channels."""
    if before.wet_bulb_temp_c is not None and after.wet_bulb_temp_c is not None:
        return after.wet_bulb_temp_c < before.wet_bulb_temp_c
    if before.calibrated_frost_prob is not None and after.calibrated_frost_prob is not None:
        return after.calibrated_frost_prob > before.calibrated_frost_prob
    if before.decision_score is not None and after.decision_score is not None:
        return after.decision_score < before.decision_score
    return True


def _evidence_is_warmer(before: SprayRecommendation, after: SprayRecommendation) -> bool:
    """Attribute a True->False withdrawal to warmer late evidence."""
    if before.wet_bulb_temp_c is not None and after.wet_bulb_temp_c is not None:
        return after.wet_bulb_temp_c > before.wet_bulb_temp_c
    if before.calibrated_frost_prob is not None and after.calibrated_frost_prob is not None:
        return after.calibrated_frost_prob < before.calibrated_frost_prob
    if before.decision_score is not None and after.decision_score is not None:
        return after.decision_score > before.decision_score
    return True


class SprayRevisionLedgerService:
    """Monotonic revision ledger and slope-level reconciliation for spray recommendations."""

    def __init__(
        self,
        store: OrchardWalStore,
        audit: FrostFeatAuditService | None = None,
        contract_provider: Callable[[], Any] | None = None,
    ) -> None:
        self.store = store
        self.audit = audit or FrostFeatAuditService(store)
        self.contract_provider = contract_provider

    # ------------------------------------------------------------------ contract
    def _active_contract_ref(self) -> ContractRef:
        if self.contract_provider is not None:
            try:
                return ContractRef.from_mapping(self.contract_provider())
            except Exception:  # noqa: BLE001 - fall back to frozen defaults if vault unavailable
                pass
        return ContractRef.from_mapping(None)

    # ----------------------------------------------------------------- ingestion
    def register_original(
        self,
        episode_id: str,
        slopes: Sequence[dict[str, Any] | SprayRecommendation],
        *,
        decision_ts_utc: str = DEFAULT_DECISION_TS_UTC,
        contract: Any = None,
        idempotency_key: str | None = None,
        station_coverage: dict[str, Sequence[str]] | None = None,
        stations: Sequence[dict[str, Any] | str] | None = None,
        note: str = "original_frame_issued",  # noqa: ARG002 - accepted for API symmetry
    ) -> RevisionReconcileResult:
        """Register the immutable issued original frame for an episode (revision 1).

        Repeated entry calls for the same episode converge on the same revision and audit
        link instead of appending duplicate audit rows.
        """
        key = idempotency_key or f"__original__:{episode_id}"
        return self._ingest(
            kind=KIND_ORIGINAL,
            episode_id=episode_id,
            idempotency_key=str(key),
            slopes=slopes,
            decision_ts_utc=decision_ts_utc,
            contract=contract,
            station_coverage=station_coverage,
            stations=stations,
            expected_revision_no=None,
        )

    def submit_backfill(
        self,
        episode_id: str,
        backfill_id: str | None = None,
        slopes: Sequence[dict[str, Any] | SprayRecommendation] = (),
        *,
        idempotency_key: str | None = None,
        decision_ts_utc: str | None = None,
        contract: Any = None,
        expected_revision_no: int | None = None,
        base_revision_no: int | None = None,
        station_coverage: dict[str, Sequence[str]] | None = None,
        stations: Sequence[dict[str, Any] | str] | None = None,
        note: str = "backfill_revision",  # noqa: ARG002
    ) -> RevisionReconcileResult:
        """Apply a late backfill as one idempotent monotonic revision with slope deltas."""
        key = backfill_id or idempotency_key
        if key is None or not str(key).strip():
            raise RevisionPayloadError("backfill submission requires 'backfill_id' (or 'idempotency_key')")
        expected = expected_revision_no if expected_revision_no is not None else base_revision_no
        return self._ingest(
            kind=KIND_BACKFILL,
            episode_id=episode_id,
            idempotency_key=str(key),
            slopes=slopes,
            decision_ts_utc=str(decision_ts_utc or DEFAULT_DECISION_TS_UTC),
            contract=contract,
            station_coverage=station_coverage,
            stations=stations,
            expected_revision_no=expected,
        )

    # Human-friendly aliases for callers/tests with different naming preferences.
    issue_original_frame = register_original
    issue_frame = register_original
    record_original_frame = register_original
    create_original_revision = register_original
    apply_backfill = submit_backfill
    reconcile_backfill = submit_backfill
    reconcile = submit_backfill
    process_backfill = submit_backfill
    handle_backfill = submit_backfill
    ingest_backfill = submit_backfill
    submit_revision = submit_backfill

    def reconcile_request(self, request: dict[str, Any]) -> RevisionReconcileResult:
        """Apply a JSON-style request mapping, dispatching to original issuance or backfill.

        Accepts the same keys as the HTTP/CLI payloads (``episode_id``, ``slopes``,
        ``backfill_id``/``idempotency_key``, ``expected_revision_no``, coverage, stations...).
        """
        common = {
            key: request[key]
            for key in (
                "episode_id",
                "slopes",
                "decision_ts_utc",
                "contract",
                "station_coverage",
                "stations",
                "note",
            )
            if key in request
        }
        if request.get("backfill_id") or request.get("idempotency_key"):
            return self.submit_backfill(
                backfill_id=request.get("backfill_id") or request.get("idempotency_key"),
                idempotency_key=request.get("idempotency_key"),
                expected_revision_no=request.get(
                    "expected_revision_no", request.get("base_revision_no")
                ),
                **common,
            )
        return self.register_original(
            idempotency_key=request.get("idempotency_key"),
            **common,
        )

    def _request_fingerprint(
        self,
        *,
        episode_id: str,
        key: str,
        decision_ts_utc: str,
        expected_revision_no: int | None,
        slopes: Sequence[Any],
        station_coverage: dict[str, Sequence[str]] | None,
        stations: Sequence[Any] | None,
        contract: Any,
    ) -> str:
        body = {
            "episode_id": episode_id,
            "idempotency_key": key,
            "decision_ts_utc": decision_ts_utc,
            "expected_revision_no": expected_revision_no,
            "slopes": list(slopes),
            "station_coverage": dict(station_coverage or {}),
            "stations": list(stations or []),
            "explicit_contract": ContractRef.from_mapping(contract).to_dict() if contract is not None else None,
        }
        return sha256_hex(canonical_json(body))

    def _recommendation_from_spec(
        self,
        spec: dict[str, Any] | SprayRecommendation,
        ref: ContractRef,
        now_iso: str,
        default_tier: str,
    ) -> SprayRecommendation:
        """Normalize one slope evidence specification into a frozen recommendation."""
        if isinstance(spec, SprayRecommendation):
            return spec
        if not isinstance(spec, dict):
            raise RevisionPayloadError(f"Slope entry must be an object, got {type(spec)!r}")

        slope_id = str(spec.get("slope_id") or "").strip()
        if not slope_id:
            raise RevisionPayloadError("Slope entry is missing required 'slope_id'")

        evidence = spec.get("evidence")
        evidence = evidence if isinstance(evidence, dict) else {}
        metrics: dict[str, Any] = dict(evidence)
        for metric_key in _METRIC_KEYS:
            if metric_key in spec and spec[metric_key] is not None:
                metrics[metric_key] = spec[metric_key]

        source_values: list[Any] = list(spec.get("source_station_ids") or evidence.get("source_station_ids") or [])
        if not source_values:
            single = spec.get("source_station_id") or spec.get("station_id") or evidence.get("source_station_id")
            if single is not None:
                source_values = [single]
        source_station_ids = tuple(sorted({str(s) for s in source_values if s is not None and str(s)}))

        tier = str(
            spec.get("evidence_tier")
            or spec.get("tier")
            or evidence.get("evidence_tier")
            or default_tier
        )

        has_rule_signals = any(
            _as_float(metrics.get(k)) is not None
            for k in ("wet_bulb_temp_c", "canopy_temp_c", "calibrated_frost_prob")
        )
        decision = evaluate_slope_recommendation(
            wet_bulb_temp_c=_as_float(metrics.get("wet_bulb_temp_c")),
            canopy_temp_c=_as_float(metrics.get("canopy_temp_c")),
            dewpoint_temp_c=_as_float(metrics.get("dewpoint_temp_c")),
            net_radiation_wm2=_as_float(metrics.get("net_radiation_wm2")),
            wind_speed_mps=_as_float(metrics.get("wind_speed_mps")),
            leaf_wetness_ratio=_as_float(metrics.get("leaf_wetness_ratio")),
            calibrated_frost_prob=_as_float(metrics.get("calibrated_frost_prob")),
            trigger_wet_bulb_c=ref.threshold("frost_trigger_wet_bulb_c", DEFAULT_TRIGGER_WET_BULB_C),
            frost_prob_threshold=ref.threshold(
                "frost_probability_threshold", DEFAULT_FROST_PROBABILITY_THRESHOLD
            ),
            critical_bud_temp_c=ref.threshold("critical_bud_temp_c", DEFAULT_CRITICAL_BUD_TEMP_C),
            calibration_temperature=ref.threshold(
                "calibration_temperature", DEFAULT_CALIBRATION_TEMPERATURE
            ),
        )

        explicit_recommended = spec.get("recommended")
        if has_rule_signals:
            recommended = decision.recommended
            reason_code = decision.reason_code
            score = decision.decision_score
            wet_bulb = decision.wet_bulb_temp_c
            cal_prob = decision.calibrated_frost_prob
        elif explicit_recommended is not None:
            recommended = bool(explicit_recommended)
            reason_code = str(spec.get("reason_code") or "CALLER_PROVIDED_RECOMMENDATION")
            score = _as_float(spec.get("decision_score"))
            wet_bulb = decision.wet_bulb_temp_c
            cal_prob = decision.calibrated_frost_prob
        else:
            raise RevisionPayloadError(
                f"slope {slope_id!r}: provide microclimate evidence metrics or explicit 'recommended'"
            )

        evidence_view = {k: metrics.get(k) for k in _METRIC_KEYS}
        evidence_digest = sha256_hex(
            canonical_json({"slope_id": slope_id, "metrics": evidence_view, "sources": list(source_station_ids)})
        )

        return SprayRecommendation(
            slope_id=slope_id,
            recommended=recommended,
            reason_code=reason_code,
            decision_score=score,
            wet_bulb_temp_c=wet_bulb,
            calibrated_frost_prob=cal_prob,
            evidence_tier=tier,
            source_station_ids=source_station_ids,
            evidence_digest=evidence_digest,
            contract_version=ref.version,
            config_hash=ref.config_hash,
            evaluated_utc=now_iso,
        )

    def _ingest(
        self,
        *,
        kind: str,
        episode_id: str,
        idempotency_key: str,
        slopes: Sequence[dict[str, Any] | SprayRecommendation],
        decision_ts_utc: str,
        contract: Any,
        station_coverage: dict[str, Sequence[str]] | None,
        stations: Sequence[dict[str, Any] | str] | None,
        expected_revision_no: int | None,
    ) -> RevisionReconcileResult:
        if not episode_id or not str(episode_id).strip():
            raise RevisionPayloadError("'episode_id' is required")
        episode_id = str(episode_id)
        if not slopes:
            raise RevisionPayloadError(f"episode {episode_id!r}: 'slopes' must contain at least one slope")

        fingerprint = self._request_fingerprint(
            episode_id=episode_id,
            key=idempotency_key,
            decision_ts_utc=decision_ts_utc,
            expected_revision_no=expected_revision_no,
            slopes=slopes,
            station_coverage=station_coverage,
            stations=stations,
            contract=contract,
        )

        try:
            result = self._ingest_tx(
                kind=kind,
                episode_id=episode_id,
                idempotency_key=idempotency_key,
                fingerprint=fingerprint,
                slopes=slopes,
                decision_ts_utc=decision_ts_utc,
                contract=contract,
                station_coverage=station_coverage,
                stations=stations,
                expected_revision_no=expected_revision_no,
            )
        except sqlite3.IntegrityError:
            # Backstop for a concurrent first writer that won the unique idempotency race.
            existing = self._find_idempotent_revision(episode_id, idempotency_key)
            if existing is not None:
                clear_audit_summary_cache()
                return self.read_revision_result(episode_id, existing, idempotent_replay=True)
            raise
        # The inner WAL transaction has committed by now; drop the chain-summary cache so
        # subsequent audit reads observe the atomically appended revision link.
        clear_audit_summary_cache()
        return result

    def _ingest_tx(
        self,
        *,
        kind: str,
        episode_id: str,
        idempotency_key: str,
        fingerprint: str,
        slopes: Sequence[dict[str, Any] | SprayRecommendation],
        decision_ts_utc: str,
        contract: Any,
        station_coverage: dict[str, Sequence[str]] | None,
        stations: Sequence[dict[str, Any] | str] | None,
        expected_revision_no: int | None,
    ) -> RevisionReconcileResult:
        now_iso = utc_now_iso()
        ref = ContractRef.from_mapping(contract) if contract is not None else self._active_contract_ref()
        request_coverage = normalize_coverage(station_coverage)
        request_station_ids = normalize_station_ids(stations)

        with self.store.immediate_tx() as conn:
            idem_row = conn.execute(
                """
                SELECT fingerprint, revision_no FROM spray_revision_idempotency
                WHERE episode_id = ? AND idempotency_key = ?
                """,
                (episode_id, idempotency_key),
            ).fetchone()
            if idem_row is not None:
                if str(idem_row["fingerprint"]) != fingerprint:
                    raise BackfillIdempotencyConflictError(episode_id, idempotency_key)
                return self._load_result_conn(
                    conn, episode_id, int(idem_row["revision_no"]), idempotent_replay=True
                )

            ptr_row = conn.execute(
                "SELECT current_revision_no FROM spray_episode_pointer WHERE episode_id = ?",
                (episode_id,),
            ).fetchone()

            prev_snapshot: RevisionSnapshot | None = None
            if kind == KIND_ORIGINAL:
                if ptr_row is not None:
                    raise EpisodeAlreadyIssuedError(episode_id, int(ptr_row["current_revision_no"]))
                revision_no = 1
                parent_no: int | None = None
            else:
                if ptr_row is None:
                    raise EpisodeNotFoundError(episode_id)
                current_no = int(ptr_row["current_revision_no"])
                if expected_revision_no is not None and int(expected_revision_no) != current_no:
                    raise RevisionConflictError(
                        f"{CODE_STALE_REVISION}: request for episode {episode_id!r} is based on "
                        f"revision {expected_revision_no} but current revision is {current_no}; "
                        "the stale request must not overwrite the current revision",
                        episode_id=episode_id,
                        expected_revision_no=int(expected_revision_no),
                        actual_revision_no=current_no,
                    )
                prev_snapshot = self._load_snapshot_conn(conn, episode_id, current_no)
                revision_no = current_no + 1
                parent_no = current_no

            revision_id = f"{episode_id}:rev{revision_no}"

            # --- normalize the submitted slope evidence -------------------------
            new_recs: dict[str, SprayRecommendation] = {}
            for spec in slopes:
                rec = self._recommendation_from_spec(spec, ref, now_iso, default_tier=kind)
                if rec.slope_id in new_recs:
                    raise RevisionPayloadError(
                        f"duplicate slope {rec.slope_id!r} in revision {revision_id}"
                    )
                new_recs[rec.slope_id] = rec

            # --- merge into the authoritative recommendation set ----------------
            if prev_snapshot is None:
                merged_recs = dict(new_recs)
            else:
                merged_recs = dict(prev_snapshot.recommendations)
                merged_recs.update(new_recs)

            # --- station coverage index merge + station set diff ---------------
            coverage = dict(
                prev_snapshot.station_coverage if prev_snapshot is not None else {}
            )
            coverage.update(request_coverage)
            for sid, rec in new_recs.items():
                for station_id in rec.source_station_ids:
                    coverage.setdefault(station_id, ())
                    if sid not in coverage[station_id]:
                        coverage[station_id] = tuple(sorted(set(coverage[station_id]) | {sid}))
            coverage = {sid: tuple(sorted(v)) for sid, v in sorted(coverage.items())}

            new_station_ids = tuple(
                sorted(
                    set(request_station_ids)
                    | set(request_coverage.keys())
                    | {st for rec in new_recs.values() for st in rec.source_station_ids}
                )
            )
            old_station_ids = prev_snapshot.station_ids if prev_snapshot is not None else ()
            old_set = set(old_station_ids)
            new_set = set(new_station_ids)
            unmatched = tuple(
                sorted(
                    {
                        slope_id
                        for slope_list in request_coverage.values()
                        for slope_id in slope_list
                        if slope_id not in merged_recs
                    }
                )
            )
            station_diff = StationSetDiff(
                original_station_ids=tuple(sorted(old_set)),
                backfill_station_ids=tuple(sorted(new_set)),
                added_station_ids=tuple(sorted(new_set - old_set)),
                removed_station_ids=tuple(sorted(old_set - new_set)),
                retained_station_ids=tuple(sorted(old_set & new_set)),
                coverage_unmatched_slope_ids=unmatched,
            )

            # --- slope-level reconciliation verdicts ----------------------------
            diffs = self._build_diffs(
                kind=kind,
                prev=prev_snapshot,
                merged=merged_recs,
                submitted_ids=set(new_recs.keys()),
                decision_ts=decision_ts_utc,
            )

            commands: list[DispatchCommand] = []
            for diff in diffs:
                if diff.dispatch_action == ACTION_NO_DISPATCH:
                    continue
                current_rec = merged_recs[diff.slope_id]
                commands.append(
                    DispatchCommand(
                        command_id=f"cmd:{episode_id}:rev{revision_no}:{diff.slope_id}:{diff.dispatch_action}",
                        episode_id=episode_id,
                        revision_no=revision_no,
                        revision_id=revision_id,
                        slope_id=diff.slope_id,
                        action=diff.dispatch_action,
                        change_type=diff.change_type,
                        reason_code=diff.reason_code,
                        contract_version=current_rec.contract_version,
                        config_hash=current_rec.config_hash,
                        created_utc=now_iso,
                        status=DISPATCH_STATUS_ISSUED,
                    )
                )

            # --- digests (the single agreed result) -----------------------------
            snapshot0 = RevisionSnapshot(
                episode_id=episode_id,
                revision_no=revision_no,
                revision_id=revision_id,
                kind=kind,
                idempotency_key=idempotency_key,
                parent_revision_no=parent_no,
                decision_ts_utc=decision_ts_utc,
                created_utc=now_iso,
                contract_ref=ref,
                recommendations=merged_recs,
                station_coverage=coverage,
                station_ids=new_station_ids,
                content_digest="",
                result_digest="",
            )
            content_digest = sha256_hex(canonical_json(snapshot0.digest_view()))
            result_digest = sha256_hex(
                canonical_json(
                    {
                        "content_digest": content_digest,
                        "diffs": [d.digest_view() for d in diffs],
                        "dispatch_plan": [c.to_dict() for c in commands],
                        "station_diff": station_diff.digest_view(),
                    }
                )
            )
            snapshot = replace(snapshot0, content_digest=content_digest, result_digest=result_digest)

            audit_payload = {
                "event_type": "spray_revision",
                "episode_id": episode_id,
                "revision_no": revision_no,
                "revision_id": revision_id,
                "kind": kind,
                "idempotency_key": idempotency_key,
                "parent_revision_no": parent_no,
                "decision_ts_utc": decision_ts_utc,
                "contract_version": ref.version,
                "config_hash": ref.config_hash,
                "content_digest": content_digest,
                "result_digest": result_digest,
                "recommended": {sid: rec.recommended for sid, rec in sorted(merged_recs.items())},
                "changed_slope_ids": [
                    d.slope_id
                    for d in diffs
                    if d.change_type in (CHANGE_NEW_SPRAY, CHANGE_WITHDRAW_SPRAY)
                ],
                "dispatch_slope_ids": [c.slope_id for c in commands],
                "station_diff": station_diff.to_dict(),
            }

            # Atomic commit: revision row + pointer + idempotency + commands + audit link.
            audit_entry = self.audit.append_frame_record_in_conn(
                conn,
                frame_id=revision_id,
                slope_id=episode_id,
                config_hash=ref.config_hash,
                payload=audit_payload,
                now_iso=now_iso,
            )
            snapshot = replace(
                snapshot,
                audit_seq_no=audit_entry.seq_no,
                audit_entry_hash=audit_entry.entry_hash,
            )

            conn.execute(
                """
                INSERT INTO spray_episode_revisions
                    (episode_id, revision_no, revision_id, kind, idempotency_key,
                     parent_revision_no, decision_ts_utc, created_utc, contract_version,
                     config_hash, threshold_json, recommendations_json, station_coverage_json,
                     station_ids_json, diffs_json, dispatch_json, station_diff_json,
                     content_digest, result_digest, audit_seq_no, audit_entry_hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    episode_id,
                    revision_no,
                    revision_id,
                    kind,
                    idempotency_key,
                    parent_no,
                    decision_ts_utc,
                    now_iso,
                    ref.version,
                    ref.config_hash,
                    json.dumps(ref.thresholds, sort_keys=True, ensure_ascii=False),
                    json.dumps(
                        {sid: rec.to_dict() for sid, rec in sorted(merged_recs.items())},
                        sort_keys=True,
                        ensure_ascii=False,
                    ),
                    json.dumps(
                        {sid: list(slopes) for sid, slopes in sorted(coverage.items())},
                        sort_keys=True,
                        ensure_ascii=False,
                    ),
                    json.dumps(list(new_station_ids), sort_keys=True),
                    json.dumps([d.to_dict() for d in diffs], sort_keys=True, ensure_ascii=False),
                    json.dumps([c.to_dict() for c in commands], sort_keys=True, ensure_ascii=False),
                    json.dumps(station_diff.to_dict(), sort_keys=True, ensure_ascii=False),
                    content_digest,
                    result_digest,
                    audit_entry.seq_no,
                    audit_entry.entry_hash,
                ),
            )
            conn.execute(
                """
                INSERT INTO spray_episode_pointer
                    (episode_id, current_revision_no, current_revision_id, updated_utc)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(episode_id) DO UPDATE SET
                    current_revision_no = excluded.current_revision_no,
                    current_revision_id = excluded.current_revision_id,
                    updated_utc = excluded.updated_utc
                """,
                (episode_id, revision_no, revision_id, now_iso),
            )
            conn.execute(
                """
                INSERT INTO spray_revision_idempotency
                    (episode_id, idempotency_key, fingerprint, revision_no, created_utc)
                VALUES (?, ?, ?, ?, ?)
                """,
                (episode_id, idempotency_key, fingerprint, revision_no, now_iso),
            )
            for command in commands:
                conn.execute(
                    """
                    INSERT INTO spray_dispatch_commands
                        (command_id, episode_id, revision_no, revision_id, slope_id, action,
                         change_type, reason_code, contract_version, config_hash, status, created_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        command.command_id,
                        command.episode_id,
                        command.revision_no,
                        command.revision_id,
                        command.slope_id,
                        command.action,
                        command.change_type,
                        command.reason_code,
                        command.contract_version,
                        command.config_hash,
                        command.status,
                        command.created_utc,
                    ),
                )

            return RevisionReconcileResult(
                episode_id=episode_id,
                revision=snapshot,
                diffs=tuple(diffs),
                dispatch_plan=tuple(commands),
                station_diff=station_diff,
                changed_slope_ids=tuple(
                    d.slope_id
                    for d in diffs
                    if d.change_type in (CHANGE_NEW_SPRAY, CHANGE_WITHDRAW_SPRAY)
                ),
                added_slope_ids=tuple(d.slope_id for d in diffs if d.change_type == CHANGE_SCOPE_ADDED),
                withdrawn_slope_ids=tuple(
                    d.slope_id for d in diffs if d.change_type == CHANGE_WITHDRAW_SPRAY
                ),
                dispatch_slope_ids=tuple(c.slope_id for c in commands),
                no_dispatch_slope_ids=tuple(
                    d.slope_id for d in diffs if d.dispatch_action == ACTION_NO_DISPATCH
                ),
                coverage_unmatched_slope_ids=unmatched,
                idempotent_replay=False,
                audit_ref={
                    "seq_no": audit_entry.seq_no,
                    "entry_hash": audit_entry.entry_hash,
                    "frame_id": revision_id,
                },
            )

    # --------------------------------------------------------------------- diffs
    def _build_diffs(
        self,
        *,
        kind: str,
        prev: RevisionSnapshot | None,
        merged: dict[str, SprayRecommendation],
        submitted_ids: set[str],
        decision_ts: str,  # noqa: ARG002
    ) -> list[SlopeRevisionDiff]:
        diffs: list[SlopeRevisionDiff] = []
        all_slope_ids = sorted(
            set(prev.recommendations.keys() if prev is not None else ()) | set(merged.keys())
        )
        for slope_id in all_slope_ids:
            current = merged[slope_id]
            old = prev.recommendations.get(slope_id) if prev is not None else None

            if kind == KIND_ORIGINAL or old is None:
                if kind == KIND_ORIGINAL:
                    change_type = CHANGE_ORIGINAL_ISSUED
                    reason = REASON_ORIGINAL_FRAME_ISSUED
                    previous_recommended: bool | None = None
                    previous_reason: str | None = None
                    previous_sources: tuple[str, ...] = ()
                    score_before = None
                else:
                    change_type = CHANGE_SCOPE_ADDED
                    reason = REASON_SCOPE_NEW_SLOPE
                    previous_recommended = None
                    previous_reason = None
                    previous_sources = ()
                    score_before = None
                action = ACTION_START_SPRAY if current.recommended else ACTION_NO_DISPATCH
                diffs.append(
                    SlopeRevisionDiff(
                        slope_id=slope_id,
                        change_type=change_type,
                        dispatch_action=action,
                        reason_code=reason,
                        previous_recommended=previous_recommended,
                        current_recommended=current.recommended,
                        previous_reason_code=previous_reason,
                        current_reason_code=current.reason_code,
                        previous_source_station_ids=previous_sources,
                        current_source_station_ids=current.source_station_ids,
                        source_changed=bool(previous_sources != current.source_station_ids),
                        score_before=score_before,
                        score_after=current.decision_score,
                    )
                )
                continue

            source_changed = set(old.source_station_ids) != set(current.source_station_ids)
            if old.recommended != current.recommended:
                if current.recommended:
                    change_type = CHANGE_NEW_SPRAY
                    action = ACTION_START_SPRAY
                    reason = (
                        REASON_LATE_COLDER_OVERTURN
                        if _evidence_is_colder(old, current)
                        else REASON_BOTH_TRIGGERS
                    )
                else:
                    change_type = CHANGE_WITHDRAW_SPRAY
                    action = ACTION_STOP_SPRAY
                    reason = (
                        REASON_LATE_WARMER_CLEAR
                        if _evidence_is_warmer(old, current)
                        else REASON_NO_TRIGGER
                    )
            elif slope_id not in submitted_ids:
                change_type = CHANGE_CARRIED_FORWARD
                action = ACTION_NO_DISPATCH
                reason = REASON_BACKFILL_NOT_COVERED
            elif source_changed:
                change_type = (
                    CHANGE_STABLE_SPRAY if current.recommended else CHANGE_STABLE_CLEAR
                )
                action = ACTION_NO_DISPATCH
                reason = REASON_SOURCE_CHANGED_STABLE
            else:
                change_type = (
                    CHANGE_STABLE_SPRAY if current.recommended else CHANGE_STABLE_CLEAR
                )
                action = ACTION_NO_DISPATCH
                reason = REASON_EVIDENCE_STABLE

            diffs.append(
                SlopeRevisionDiff(
                    slope_id=slope_id,
                    change_type=change_type,
                    dispatch_action=action,
                    reason_code=reason,
                    previous_recommended=old.recommended,
                    current_recommended=current.recommended,
                    previous_reason_code=old.reason_code,
                    current_reason_code=current.reason_code,
                    previous_source_station_ids=old.source_station_ids,
                    current_source_station_ids=current.source_station_ids,
                    source_changed=source_changed,
                    score_before=old.decision_score,
                    score_after=current.decision_score,
                )
            )
        return diffs

    # ---------------------------------------------------------------------- reads
    def _revision_row_conn(self, conn: sqlite3.Connection, episode_id: str, revision_no: int) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM spray_episode_revisions WHERE episode_id = ? AND revision_no = ?",
            (episode_id, revision_no),
        ).fetchone()
        if row is None:
            raise EpisodeNotFoundError(episode_id)
        return row

    def _row_to_snapshot(self, row: sqlite3.Row) -> RevisionSnapshot:
        raw = dict(row)
        raw["recommendations_json"] = json.loads(raw["recommendations_json"])
        raw["station_coverage_json"] = json.loads(raw["station_coverage_json"])
        raw["threshold_json"] = json.loads(raw["threshold_json"])
        raw["station_ids_json"] = json.loads(raw["station_ids_json"])
        return RevisionSnapshot.from_row_dict(raw)

    def _load_snapshot_conn(
        self, conn: sqlite3.Connection, episode_id: str, revision_no: int
    ) -> RevisionSnapshot:
        return self._row_to_snapshot(self._revision_row_conn(conn, episode_id, revision_no))

    def _load_result_conn(
        self,
        conn: sqlite3.Connection,
        episode_id: str,
        revision_no: int,
        *,
        idempotent_replay: bool,
    ) -> RevisionReconcileResult:
        row = self._revision_row_conn(conn, episode_id, revision_no)
        raw = dict(row)
        snapshot = self._row_to_snapshot(row)
        diffs = json.loads(raw["diffs_json"])
        commands = json.loads(raw["dispatch_json"])
        station_diff = json.loads(raw["station_diff_json"])
        audit_ref = {
            "seq_no": snapshot.audit_seq_no,
            "entry_hash": snapshot.audit_entry_hash,
            "frame_id": snapshot.revision_id,
        }
        return RevisionReconcileResult.from_persisted(
            snapshot,
            diffs,
            commands,
            station_diff,
            idempotent_replay=idempotent_replay,
            audit_ref=audit_ref,
        )

    def _find_idempotent_revision(self, episode_id: str, key: str) -> int | None:
        with self.store.read_session() as conn:
            row = conn.execute(
                "SELECT revision_no FROM spray_revision_idempotency WHERE episode_id = ? AND idempotency_key = ?",
                (episode_id, key),
            ).fetchone()
        return int(row["revision_no"]) if row is not None else None

    def read_revision_result(
        self,
        episode_id: str,
        revision_no: int | None = None,
        *,
        idempotent_replay: bool = False,
    ) -> RevisionReconcileResult:
        """Read the agreed reconciliation result for the current (or a specific) revision."""
        with self.store.read_session() as conn:
            if revision_no is None:
                ptr = conn.execute(
                    "SELECT current_revision_no FROM spray_episode_pointer WHERE episode_id = ?",
                    (episode_id,),
                ).fetchone()
                if ptr is None:
                    raise EpisodeNotFoundError(episode_id)
                revision_no = int(ptr["current_revision_no"])
            return self._load_result_conn(
                conn, episode_id, int(revision_no), idempotent_replay=idempotent_replay
            )

    # Scheduler-facing aliases.
    read_current = read_revision_result
    read_current_result = read_revision_result
    get_current_result = read_revision_result

    def current_recommendations(self, episode_id: str) -> dict[str, SprayRecommendation]:
        """Return the authoritative ``slope_id -> recommendation`` map for the current revision."""
        return dict(self.read_current_result(episode_id).revision.recommendations)

    get_current_recommendations = current_recommendations

    def get_recommendation(self, episode_id: str, slope_id: str) -> SprayRecommendation:
        """Fetch one slope's current frozen recommendation."""
        recommendations = self.get_revision(episode_id).recommendations
        if slope_id not in recommendations:
            raise RevisionPayloadError(f"slope {slope_id!r} is not part of episode {episode_id!r}")
        return recommendations[slope_id]

    def get_revision(self, episode_id: str, revision_no: int | None = None) -> RevisionSnapshot:
        """Fetch a frozen revision snapshot under the contract 口径 recorded at issuance."""
        with self.store.read_session() as conn:
            if revision_no is None:
                ptr = conn.execute(
                    "SELECT current_revision_no FROM spray_episode_pointer WHERE episode_id = ?",
                    (episode_id,),
                ).fetchone()
                if ptr is None:
                    raise EpisodeNotFoundError(episode_id)
                revision_no = int(ptr["current_revision_no"])
            return self._load_snapshot_conn(conn, episode_id, int(revision_no))

    get_revision_snapshot = get_revision
    fetch_revision = get_revision

    def list_revisions(self, episode_id: str) -> tuple[RevisionSnapshot, ...]:
        """Return the monotonic revision trail for an episode in ascending order."""
        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT * FROM spray_episode_revisions
                WHERE episode_id = ?
                ORDER BY revision_no ASC
                """,
                (episode_id,),
            ).fetchall()
            return tuple(self._row_to_snapshot(row) for row in rows)

    def list_episodes(self) -> tuple[str, ...]:
        """List all episode ids that have at least one issued revision."""
        with self.store.read_session() as conn:
            rows = conn.execute(
                "SELECT episode_id FROM spray_episode_pointer ORDER BY episode_id ASC"
            ).fetchall()
            return tuple(str(r["episode_id"]) for r in rows)

    def get_issued_frame(self, frame_id: str) -> dict[str, Any]:
        """Retrieve an issued revision frame by its audit frame id (revision id) under original 口径."""
        with self.store.read_session() as conn:
            row = conn.execute(
                "SELECT * FROM spray_episode_revisions WHERE revision_id = ?",
                (frame_id,),
            ).fetchone()
        if row is None:
            audit_entry = self.audit.get_entry_by_frame_id(frame_id)
            if audit_entry is None:
                raise EpisodeNotFoundError(frame_id)
            return {"revision": None, "audit_entry": audit_entry.to_dict()}
        snapshot = self._row_to_snapshot(row)
        audit_entry = self.audit.get_entry_by_frame_id(snapshot.revision_id)
        return {
            "revision": snapshot.to_dict(),
            "audit_entry": audit_entry.to_dict() if audit_entry is not None else None,
        }

    def list_dispatch_commands(
        self, episode_id: str, revision_no: int | None = None
    ) -> tuple[DispatchCommand, ...]:
        """List immutable dispatch commands, optionally filtered to one revision."""
        sql = "SELECT * FROM spray_dispatch_commands WHERE episode_id = ?"
        params: list[Any] = [episode_id]
        if revision_no is not None:
            sql += " AND revision_no = ?"
            params.append(int(revision_no))
        sql += " ORDER BY revision_no ASC, rowid ASC"
        with self.store.read_session() as conn:
            rows = conn.execute(sql, params).fetchall()
        return tuple(DispatchCommand.from_dict(dict(r)) for r in rows)

    def read_dispatch_state(self, episode_id: str) -> list[dict[str, Any]]:
        """Derive the effective per-slope spray state from the latest command per slope."""
        commands = self.list_dispatch_commands(episode_id)
        latest: dict[str, DispatchCommand] = {}
        for command in commands:
            latest[command.slope_id] = command  # ascending revision order overwrites
        current = self.get_revision(episode_id)
        state: list[dict[str, Any]] = []
        for slope_id in sorted(set(latest) | set(current.recommendations)):
            command = latest.get(slope_id)
            rec = current.recommendations.get(slope_id)
            if command is not None:
                effective = "SPRAYING" if command.action == ACTION_START_SPRAY else "STOPPED"
                state.append(
                    {
                        "slope_id": slope_id,
                        "effective_state": effective,
                        "latest_action": command.action,
                        "latest_command_id": command.command_id,
                        "revision_no": command.revision_no,
                        "reason_code": command.reason_code,
                        "contract_version": command.contract_version,
                        "config_hash": command.config_hash,
                        "command_status": command.status,
                        "current_recommended": rec.recommended if rec is not None else None,
                    }
                )
            else:
                state.append(
                    {
                        "slope_id": slope_id,
                        "effective_state": "SPRAYING" if (rec and rec.recommended) else "CLEAR",
                        "latest_action": ACTION_START_SPRAY if (rec and rec.recommended) else ACTION_NO_DISPATCH,
                        "latest_command_id": None,
                        "revision_no": current.revision_no,
                        "reason_code": rec.reason_code if rec else None,
                        "contract_version": rec.contract_version if rec else current.contract_ref.version,
                        "config_hash": rec.config_hash if rec else current.contract_ref.config_hash,
                        "command_status": None,
                        "current_recommended": rec.recommended if rec is not None else None,
                    }
                )
        return state

    # ------------------------------------------------------------- audit agreement
    def verify_audit_agreement(self, episode_id: str | None = None) -> RevisionAgreementReport:
        """Verify scheduler read-back digests agree with the hash-chained audit payloads."""
        mismatches: list[dict[str, Any]] = []
        episodes = [episode_id] if episode_id is not None else list(self.list_episodes())
        revisions_checked = 0
        for ep in episodes:
            try:
                snapshots = self.list_revisions(ep)
            except EpisodeNotFoundError:
                continue
            for snapshot in snapshots:
                revisions_checked += 1
                recomputed_content = sha256_hex(canonical_json(snapshot.digest_view()))
                if recomputed_content != snapshot.content_digest:
                    mismatches.append(
                        {
                            "episode_id": ep,
                            "revision_no": snapshot.revision_no,
                            "kind": "content_digest",
                            "expected": snapshot.content_digest,
                            "recomputed": recomputed_content,
                        }
                    )
                audit_entry = self.audit.get_entry_by_frame_id(snapshot.revision_id)
                if audit_entry is None:
                    mismatches.append(
                        {
                            "episode_id": ep,
                            "revision_no": snapshot.revision_no,
                            "kind": "missing_audit_entry",
                            "frame_id": snapshot.revision_id,
                        }
                    )
                    continue
                payload = audit_entry.payload or {}
                if payload.get("content_digest") != snapshot.content_digest:
                    mismatches.append(
                        {
                            "episode_id": ep,
                            "revision_no": snapshot.revision_no,
                            "kind": "audit_content_digest",
                            "scheduler": snapshot.content_digest,
                            "audit": payload.get("content_digest"),
                        }
                    )
                if payload.get("result_digest") != snapshot.result_digest:
                    mismatches.append(
                        {
                            "episode_id": ep,
                            "revision_no": snapshot.revision_no,
                            "kind": "audit_result_digest",
                            "scheduler": snapshot.result_digest,
                            "audit": payload.get("result_digest"),
                        }
                    )
                if snapshot.audit_entry_hash and audit_entry.entry_hash != snapshot.audit_entry_hash:
                    mismatches.append(
                        {
                            "episode_id": ep,
                            "revision_no": snapshot.revision_no,
                            "kind": "audit_entry_hash",
                            "ledger": snapshot.audit_entry_hash,
                            "chain": audit_entry.entry_hash,
                        }
                    )

        chain_report = self.audit.verify_chain(use_cache=False)
        agreed = not mismatches and chain_report.chain_valid and revisions_checked > 0
        return RevisionAgreementReport(
            episodes_checked=len(episodes),
            revisions_checked=revisions_checked,
            agreed=agreed,
            chain_valid=chain_report.chain_valid,
            broken_seq_no=chain_report.broken_seq_no,
            mismatches=tuple(mismatches),
        )


# Class-name aliases for callers that import the service module directly under a
# vocabulary chosen by their own specification (reconciler / service / ledger).
SprayRevisionService = SprayRevisionLedgerService
SprayRevisionReconciler = SprayRevisionLedgerService
SprayRevisionLedger = SprayRevisionLedgerService
BackfillRevisionService = SprayRevisionLedgerService
BackfillReconciler = SprayRevisionLedgerService
RecommendationRevisionService = SprayRevisionLedgerService
MistRevisionReconciler = SprayRevisionLedgerService
RevisionReconciler = SprayRevisionLedgerService
