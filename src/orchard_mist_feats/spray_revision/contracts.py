"""Contracts for spray recommendation revision, backfill reconciliation, and frozen issuance."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence


# ---------------------------------------------------------------------------
# Event / revision kinds
# ---------------------------------------------------------------------------

KIND_ORIGINAL = "original"
KIND_BACKFILL = "backfill"

# Slope-level reconciliation change types.
CHANGE_ORIGINAL_ISSUED = "ORIGINAL_RECOMMENDATION_ISSUED"
CHANGE_NEW_SPRAY = "RECOMMENDATION_ADDED"          # False -> True, late evidence demands spray
CHANGE_WITHDRAW_SPRAY = "RECOMMENDATION_WITHDRAWN"  # True -> False, late evidence clears frost
CHANGE_STABLE_SPRAY = "RECOMMENDATION_STABLE_SPRAY"
CHANGE_STABLE_CLEAR = "RECOMMENDATION_STABLE_CLEAR"
CHANGE_SCOPE_ADDED = "SLOPE_SCOPE_ADDED"
CHANGE_CARRIED_FORWARD = "SLOPE_CARRIED_FORWARD"

# Dispatch actions emitted by a revision delta.
ACTION_START_SPRAY = "START_SPRAY"
ACTION_STOP_SPRAY = "STOP_SPRAY"
ACTION_NO_DISPATCH = "NO_DISPATCH"

DISPATCH_STATUS_ISSUED = "ISSUED"

# Attribution reason codes (stable across the ledger / audit / scheduler read-back).
REASON_ORIGINAL_FRAME_ISSUED = "ORIGINAL_FRAME_ISSUED"
REASON_WET_BULB_TRIGGER = "WET_BULB_BELOW_TRIGGER"
REASON_FROST_PROB_TRIGGER = "CALIBRATED_FROST_PROB_HIGH"
REASON_BOTH_TRIGGERS = "WET_BULB_AND_FROST_PROB_TRIGGER"
REASON_NO_TRIGGER = "NO_FROST_TRIGGER"
REASON_LATE_COLDER_OVERTURN = "LATE_NEIGHBOR_DATA_COLDER_OVERTURN"
REASON_LATE_WARMER_CLEAR = "LATE_NEIGHBOR_DATA_WARMER_CLEAR"
REASON_SOURCE_CHANGED_STABLE = "STATION_SOURCE_CHANGED_RECOMMENDATION_STABLE"
REASON_EVIDENCE_STABLE = "EVIDENCE_RECONFIRMS_RECOMMENDATION"
REASON_BACKFILL_NOT_COVERED = "BACKFILL_DID_NOT_COVER_SLOPE_CARRIED_FORWARD"
REASON_SCOPE_NEW_SLOPE = "NEW_SLOPE_COVERED_BY_BACKFILL"
REASON_CALLER_EVALUATED = "CALLER_PROVIDED_RECOMMENDATION"

# Error codes surfaced to API / audit consumers.
CODE_STALE_REVISION = "STALE_REVISION"
CODE_EPISODE_NOT_FOUND = "REVISION_EPISODE_NOT_FOUND"
CODE_EPISODE_ALREADY_ISSUED = "EPISODE_ALREADY_ISSUED"
CODE_IDEMPOTENCY_CONFLICT = "BACKFILL_IDEMPOTENCY_KEY_MISMATCH"
CODE_REVISION_PAYLOAD = "INVALID_REVISION_PAYLOAD"
CODE_AUDIT_AGREEMENT = "REVISION_AUDIT_DISAGREEMENT"

DEFAULT_TRIGGER_WET_BULB_C = 1.2
DEFAULT_FROST_PROBABILITY_THRESHOLD = 0.55
DEFAULT_CRITICAL_BUD_TEMP_C = -1.5
DEFAULT_CALIBRATION_TEMPERATURE = 1.35

CONTRACT_THRESHOLD_KEYS: tuple[str, ...] = (
    "frost_trigger_wet_bulb_c",
    "frost_probability_threshold",
    "frost_prob_threshold",
    "critical_bud_temp_c",
    "calibration_temperature",
)


class RevisionError(RuntimeError):
    """Base class for spray revision ledger failures."""

    code = "REVISION_ERROR"


class RevisionPayloadError(ValueError):
    """Raised when a revision/backfill request misses required fields or evidence."""

    code = CODE_REVISION_PAYLOAD


class EpisodeNotFoundError(RevisionError):
    """Raised when a revision is read or a backfill targets an unissued episode."""

    code = CODE_EPISODE_NOT_FOUND

    def __init__(self, episode_id: str) -> None:
        self.episode_id = episode_id
        super().__init__(f"{self.code}: episode {episode_id!r} has no issued original frame")


class RevisionConflictError(RevisionError):
    """Raised when a stale or conflicting revision request cannot overwrite current state."""

    code = CODE_STALE_REVISION

    def __init__(
        self,
        message: str,
        *,
        episode_id: str | None = None,
        expected_revision_no: int | None = None,
        actual_revision_no: int | None = None,
        code: str | None = None,
    ) -> None:
        self.episode_id = episode_id
        self.expected_revision_no = expected_revision_no
        self.actual_revision_no = actual_revision_no
        if code is not None:
            self.code = code
        super().__init__(message)


class EpisodeAlreadyIssuedError(RevisionConflictError):
    """A second original frame for the same episode is rejected; corrections must be backfills."""

    code = CODE_EPISODE_ALREADY_ISSUED

    def __init__(self, episode_id: str, actual_revision_no: int) -> None:
        super().__init__(
            f"{self.code}: episode {episode_id!r} already issued at revision {actual_revision_no}; "
            "submit a backfill revision instead of re-running the original entry",
            episode_id=episode_id,
            actual_revision_no=actual_revision_no,
        )


class BackfillIdempotencyConflictError(RevisionConflictError):
    """The same backfill idempotency key was reused with a different request fingerprint."""

    code = CODE_IDEMPOTENCY_CONFLICT

    def __init__(self, episode_id: str, idempotency_key: str) -> None:
        super().__init__(
            f"{self.code}: backfill key {idempotency_key!r} for episode {episode_id!r} was already "
            "applied with a different payload",
            episode_id=episode_id,
            code=CODE_IDEMPOTENCY_CONFLICT,
        )


@dataclass(frozen=True)
class ContractRef:
    """Immutable snapshot of the contract 口径 (version/hash/thresholds) used by a recommendation."""

    version: int
    config_hash: str
    thresholds: dict[str, float] = field(default_factory=dict)
    contract_id: str = "orchard-frost-microclimate"

    def threshold(self, key: str, default: float) -> float:
        """Read a frozen threshold with a safe default."""
        value = self.thresholds.get(key)
        return float(value) if value is not None else float(default)

    @classmethod
    def from_mapping(cls, contract: Any) -> "ContractRef":
        """Build a ContractRef from an OrchardContractSnapshot-like object or plain mapping."""
        if contract is None:
            return cls(
                version=1,
                config_hash="bootstrap",
                thresholds={
                    "frost_trigger_wet_bulb_c": DEFAULT_TRIGGER_WET_BULB_C,
                    "frost_probability_threshold": DEFAULT_FROST_PROBABILITY_THRESHOLD,
                    "critical_bud_temp_c": DEFAULT_CRITICAL_BUD_TEMP_C,
                    "calibration_temperature": DEFAULT_CALIBRATION_TEMPERATURE,
                },
            )
        # OrchardContractSnapshot exposes attributes.
        if hasattr(contract, "version") and hasattr(contract, "config_hash") and hasattr(contract, "payload"):
            payload = dict(getattr(contract, "payload") or {})
            return cls(
                version=int(getattr(contract, "version")),
                config_hash=str(getattr(contract, "config_hash")),
                thresholds=_extract_thresholds(payload),
                contract_id=str(getattr(contract, "contract_id", "orchard-frost-microclimate")),
            )
        if isinstance(contract, dict):
            payload = contract.get("payload")
            payload = dict(payload) if isinstance(payload, dict) else dict(contract)
            return cls(
                version=int(contract.get("version", payload.get("version", 1)) or 1),
                config_hash=str(contract.get("config_hash") or payload.get("config_hash") or "bootstrap"),
                thresholds=_extract_thresholds(payload),
                contract_id=str(contract.get("contract_id") or payload.get("contract_id") or "orchard-frost-microclimate"),
            )
        raise RevisionPayloadError(f"Unsupported contract reference: {type(contract)!r}")

    def to_dict(self) -> dict[str, Any]:
        """Serialize contract reference."""
        return {
            "contract_id": self.contract_id,
            "version": self.version,
            "config_hash": self.config_hash,
            "thresholds": dict(self.thresholds),
        }


def _extract_thresholds(payload: dict[str, Any]) -> dict[str, float]:
    thresholds: dict[str, float] = {
        "frost_trigger_wet_bulb_c": float(
            payload.get("frost_trigger_wet_bulb_c", DEFAULT_TRIGGER_WET_BULB_C)
        ),
        "frost_probability_threshold": float(
            payload.get(
                "frost_probability_threshold",
                payload.get("frost_prob_threshold", DEFAULT_FROST_PROBABILITY_THRESHOLD),
            )
        ),
        "critical_bud_temp_c": float(payload.get("critical_bud_temp_c", DEFAULT_CRITICAL_BUD_TEMP_C)),
        "calibration_temperature": float(
            payload.get("calibration_temperature", DEFAULT_CALIBRATION_TEMPERATURE)
        ),
    }
    return thresholds


@dataclass(frozen=True)
class RecommendationDecision:
    """Pure evaluator output for one slope at one evidence moment."""

    recommended: bool
    reason_code: str
    decision_score: float | None
    wet_bulb_temp_c: float | None
    calibrated_frost_prob: float | None
    trigger_wet_bulb_c: float
    frost_prob_threshold: float
    wet_bulb_triggered: bool
    probability_triggered: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize decision."""
        return {
            "recommended": self.recommended,
            "reason_code": self.reason_code,
            "decision_score": self.decision_score,
            "wet_bulb_temp_c": self.wet_bulb_temp_c,
            "calibrated_frost_prob": self.calibrated_frost_prob,
            "trigger_wet_bulb_c": self.trigger_wet_bulb_c,
            "frost_prob_threshold": self.frost_prob_threshold,
            "wet_bulb_triggered": self.wet_bulb_triggered,
            "probability_triggered": self.probability_triggered,
        }


@dataclass(frozen=True)
class SprayRecommendation:
    """Immutable per-slope spray recommendation frozen under a specific contract 口径."""

    slope_id: str
    recommended: bool
    reason_code: str
    decision_score: float | None
    wet_bulb_temp_c: float | None
    calibrated_frost_prob: float | None
    evidence_tier: str
    source_station_ids: tuple[str, ...]
    evidence_digest: str
    contract_version: int
    config_hash: str
    evaluated_utc: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SprayRecommendation":
        """Reconstruct a recommendation from persisted JSON."""
        return cls(
            slope_id=str(data["slope_id"]),
            recommended=bool(data["recommended"]),
            reason_code=str(data.get("reason_code") or REASON_NO_TRIGGER),
            decision_score=_optional_float(data.get("decision_score")),
            wet_bulb_temp_c=_optional_float(data.get("wet_bulb_temp_c")),
            calibrated_frost_prob=_optional_float(data.get("calibrated_frost_prob")),
            evidence_tier=str(data.get("evidence_tier") or "unknown"),
            source_station_ids=tuple(str(s) for s in data.get("source_station_ids", ())),
            evidence_digest=str(data.get("evidence_digest") or ""),
            contract_version=int(data.get("contract_version", 1)),
            config_hash=str(data.get("config_hash") or "bootstrap"),
            evaluated_utc=str(data.get("evaluated_utc") or ""),
        )

    def digest_view(self) -> dict[str, Any]:
        """Canonical view used for content hashing."""
        return {
            "slope_id": self.slope_id,
            "recommended": self.recommended,
            "reason_code": self.reason_code,
            "decision_score": self.decision_score,
            "wet_bulb_temp_c": self.wet_bulb_temp_c,
            "calibrated_frost_prob": self.calibrated_frost_prob,
            "evidence_tier": self.evidence_tier,
            "source_station_ids": list(self.source_station_ids),
            "evidence_digest": self.evidence_digest,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize recommendation into JSON-compatible mapping."""
        return {
            **self.digest_view(),
            "evaluated_utc": self.evaluated_utc,
        }


@dataclass(frozen=True)
class SlopeRevisionDiff:
    """Before/after reconciliation verdict for one slope within a revision."""

    slope_id: str
    change_type: str
    dispatch_action: str
    reason_code: str
    previous_recommended: bool | None
    current_recommended: bool
    previous_reason_code: str | None
    current_reason_code: str
    previous_source_station_ids: tuple[str, ...]
    current_source_station_ids: tuple[str, ...]
    source_changed: bool
    score_before: float | None
    score_after: float | None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "SlopeRevisionDiff":
        """Reconstruct a slope diff from persisted JSON."""
        return cls(
            slope_id=str(data["slope_id"]),
            change_type=str(data["change_type"]),
            dispatch_action=str(data["dispatch_action"]),
            reason_code=str(data["reason_code"]),
            previous_recommended=_optional_bool(data.get("previous_recommended")),
            current_recommended=bool(data["current_recommended"]),
            previous_reason_code=data.get("previous_reason_code"),
            current_reason_code=str(data.get("current_reason_code") or ""),
            previous_source_station_ids=tuple(str(s) for s in data.get("previous_source_station_ids", ())),
            current_source_station_ids=tuple(str(s) for s in data.get("current_source_station_ids", ())),
            source_changed=bool(data.get("source_changed", False)),
            score_before=_optional_float(data.get("score_before")),
            score_after=_optional_float(data.get("score_after")),
        )

    def digest_view(self) -> dict[str, Any]:
        """Canonical view used for result hashing."""
        return {
            "slope_id": self.slope_id,
            "change_type": self.change_type,
            "dispatch_action": self.dispatch_action,
            "reason_code": self.reason_code,
            "previous_recommended": self.previous_recommended,
            "current_recommended": self.current_recommended,
            "previous_reason_code": self.previous_reason_code,
            "current_reason_code": self.current_reason_code,
            "previous_source_station_ids": list(self.previous_source_station_ids),
            "current_source_station_ids": list(self.current_source_station_ids),
            "source_changed": self.source_changed,
            "score_before": self.score_before,
            "score_after": self.score_after,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize diff."""
        return dict(self.digest_view())


@dataclass(frozen=True)
class DispatchCommand:
    """Immutable scheduler command emitted by a revision delta (start or stop spray)."""

    command_id: str
    episode_id: str
    revision_no: int
    revision_id: str
    slope_id: str
    action: str
    change_type: str
    reason_code: str
    contract_version: int
    config_hash: str
    created_utc: str
    status: str = DISPATCH_STATUS_ISSUED

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DispatchCommand":
        """Reconstruct a dispatch command from persisted JSON."""
        return cls(
            command_id=str(data["command_id"]),
            episode_id=str(data["episode_id"]),
            revision_no=int(data["revision_no"]),
            revision_id=str(data["revision_id"]),
            slope_id=str(data["slope_id"]),
            action=str(data["action"]),
            change_type=str(data.get("change_type") or ""),
            reason_code=str(data.get("reason_code") or ""),
            contract_version=int(data.get("contract_version", 1)),
            config_hash=str(data.get("config_hash") or "bootstrap"),
            created_utc=str(data.get("created_utc") or ""),
            status=str(data.get("status") or DISPATCH_STATUS_ISSUED),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize dispatch command."""
        return {
            "command_id": self.command_id,
            "episode_id": self.episode_id,
            "revision_no": self.revision_no,
            "revision_id": self.revision_id,
            "slope_id": self.slope_id,
            "action": self.action,
            "change_type": self.change_type,
            "reason_code": self.reason_code,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "created_utc": self.created_utc,
            "status": self.status,
        }


@dataclass(frozen=True)
class StationSetDiff:
    """Difference between the station sets informing two consecutive revisions."""

    original_station_ids: tuple[str, ...]
    backfill_station_ids: tuple[str, ...]
    added_station_ids: tuple[str, ...]
    removed_station_ids: tuple[str, ...]
    retained_station_ids: tuple[str, ...]
    coverage_unmatched_slope_ids: tuple[str, ...] = field(default_factory=tuple)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "StationSetDiff":
        """Reconstruct station set diff from JSON."""
        return cls(
            original_station_ids=tuple(str(s) for s in data.get("original_station_ids", ())),
            backfill_station_ids=tuple(str(s) for s in data.get("backfill_station_ids", ())),
            added_station_ids=tuple(str(s) for s in data.get("added_station_ids", ())),
            removed_station_ids=tuple(str(s) for s in data.get("removed_station_ids", ())),
            retained_station_ids=tuple(str(s) for s in data.get("retained_station_ids", ())),
            coverage_unmatched_slope_ids=tuple(
                str(s) for s in data.get("coverage_unmatched_slope_ids", ())
            ),
        )

    def digest_view(self) -> dict[str, Any]:
        """Canonical view used for result hashing."""
        return {
            "original_station_ids": list(self.original_station_ids),
            "backfill_station_ids": list(self.backfill_station_ids),
            "added_station_ids": list(self.added_station_ids),
            "removed_station_ids": list(self.removed_station_ids),
            "retained_station_ids": list(self.retained_station_ids),
            "coverage_unmatched_slope_ids": list(self.coverage_unmatched_slope_ids),
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize station set diff."""
        return dict(self.digest_view())


@dataclass(frozen=True)
class RevisionSnapshot:
    """Immutable persisted revision: one authoritative recommendation set for an episode."""

    episode_id: str
    revision_no: int
    revision_id: str
    kind: str
    decision_ts_utc: str
    created_utc: str
    contract_ref: ContractRef
    recommendations: dict[str, SprayRecommendation]
    station_coverage: dict[str, tuple[str, ...]]
    station_ids: tuple[str, ...]
    content_digest: str
    result_digest: str
    idempotency_key: str | None = None
    parent_revision_no: int | None = None
    audit_seq_no: int | None = None
    audit_entry_hash: str | None = None

    @classmethod
    def from_row_dict(cls, row: dict[str, Any]) -> "RevisionSnapshot":
        """Reconstruct a revision snapshot from a persisted revision row mapping."""
        recommendations = {
            str(sid): SprayRecommendation.from_dict(rec)
            for sid, rec in (row.get("recommendations_json") or {}).items()
        }
        coverage = {
            str(station_id): tuple(str(sid) for sid in slopes)
            for station_id, slopes in (row.get("station_coverage_json") or {}).items()
        }
        return cls(
            episode_id=str(row["episode_id"]),
            revision_no=int(row["revision_no"]),
            revision_id=str(row["revision_id"]),
            kind=str(row["kind"]),
            decision_ts_utc=str(row["decision_ts_utc"]),
            created_utc=str(row["created_utc"]),
            contract_ref=ContractRef(
                version=int(row["contract_version"]),
                config_hash=str(row["config_hash"]),
                thresholds=dict(row.get("threshold_json") or {}),
            ),
            recommendations=recommendations,
            station_coverage=coverage,
            station_ids=tuple(str(s) for s in row.get("station_ids_json", ())),
            content_digest=str(row["content_digest"]),
            result_digest=str(row["result_digest"]),
            idempotency_key=row.get("idempotency_key"),
            parent_revision_no=row.get("parent_revision_no"),
            audit_seq_no=_optional_int(row.get("audit_seq_no")),
            audit_entry_hash=row.get("audit_entry_hash"),
        )

    def digest_view(self) -> dict[str, Any]:
        """Canonical content view recomputed for audit agreement checks."""
        return {
            "episode_id": self.episode_id,
            "revision_no": self.revision_no,
            "revision_id": self.revision_id,
            "kind": self.kind,
            "decision_ts_utc": self.decision_ts_utc,
            "contract": self.contract_ref.to_dict(),
            "recommendations": {
                sid: rec.digest_view() for sid, rec in sorted(self.recommendations.items())
            },
            "station_coverage": {
                sid: list(slopes) for sid, slopes in sorted(self.station_coverage.items())
            },
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize revision snapshot for scheduler read-back."""
        return {
            "episode_id": self.episode_id,
            "revision_no": self.revision_no,
            "revision_id": self.revision_id,
            "kind": self.kind,
            "idempotency_key": self.idempotency_key,
            "parent_revision_no": self.parent_revision_no,
            "decision_ts_utc": self.decision_ts_utc,
            "created_utc": self.created_utc,
            "contract": self.contract_ref.to_dict(),
            "config_hash": self.contract_ref.config_hash,
            "contract_version": self.contract_ref.version,
            "recommendations": {sid: rec.to_dict() for sid, rec in sorted(self.recommendations.items())},
            "station_coverage": {k: list(v) for k, v in sorted(self.station_coverage.items())},
            "station_ids": list(self.station_ids),
            "content_digest": self.content_digest,
            "result_digest": self.result_digest,
            "audit_ref": {
                "seq_no": self.audit_seq_no,
                "entry_hash": self.audit_entry_hash,
                "frame_id": self.revision_id,
            },
        }


@dataclass(frozen=True)
class RevisionReconcileResult:
    """The single agreed reconciliation outcome returned to scheduler and mirrored to audit."""

    episode_id: str
    revision: RevisionSnapshot
    diffs: tuple[SlopeRevisionDiff, ...]
    dispatch_plan: tuple[DispatchCommand, ...]
    station_diff: StationSetDiff
    changed_slope_ids: tuple[str, ...]
    added_slope_ids: tuple[str, ...]
    withdrawn_slope_ids: tuple[str, ...]
    dispatch_slope_ids: tuple[str, ...]
    no_dispatch_slope_ids: tuple[str, ...]
    coverage_unmatched_slope_ids: tuple[str, ...]
    idempotent_replay: bool = False
    audit_ref: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_persisted(
        cls,
        revision: RevisionSnapshot,
        diffs: Sequence[dict[str, Any] | SlopeRevisionDiff],
        commands: Sequence[dict[str, Any] | DispatchCommand],
        station_diff: dict[str, Any] | StationSetDiff,
        *,
        idempotent_replay: bool,
        audit_ref: dict[str, Any] | None = None,
    ) -> "RevisionReconcileResult":
        """Assemble a result from persisted JSON columns."""
        diff_tuple = tuple(
            d if isinstance(d, SlopeRevisionDiff) else SlopeRevisionDiff.from_dict(d) for d in diffs
        )
        cmd_tuple = tuple(
            c if isinstance(c, DispatchCommand) else DispatchCommand.from_dict(c) for c in commands
        )
        station = (
            station_diff
            if isinstance(station_diff, StationSetDiff)
            else StationSetDiff.from_dict(station_diff)
        )
        changed = tuple(
            d.slope_id
            for d in diff_tuple
            if d.change_type in (CHANGE_NEW_SPRAY, CHANGE_WITHDRAW_SPRAY)
        )
        added = tuple(d.slope_id for d in diff_tuple if d.change_type == CHANGE_SCOPE_ADDED)
        withdrawn = tuple(d.slope_id for d in diff_tuple if d.change_type == CHANGE_WITHDRAW_SPRAY)
        dispatch_slopes = tuple(c.slope_id for c in cmd_tuple)
        dispatch_set = set(dispatch_slopes)
        no_dispatch = tuple(
            d.slope_id for d in diff_tuple if d.dispatch_action == ACTION_NO_DISPATCH
        )
        return cls(
            episode_id=revision.episode_id,
            revision=revision,
            diffs=diff_tuple,
            dispatch_plan=cmd_tuple,
            station_diff=station,
            changed_slope_ids=changed,
            added_slope_ids=added,
            withdrawn_slope_ids=withdrawn,
            dispatch_slope_ids=dispatch_slopes,
            no_dispatch_slope_ids=no_dispatch,
            coverage_unmatched_slope_ids=station.coverage_unmatched_slope_ids,
            idempotent_replay=idempotent_replay,
            audit_ref=audit_ref or revision.to_dict()["audit_ref"],
        )

    def result_digest_view(self) -> dict[str, Any]:
        """Canonical result view stored/audited as the agreed outcome digest."""
        return {
            "episode_id": self.episode_id,
            "revision_id": self.revision.revision_id,
            "revision_no": self.revision.revision_no,
            "content_digest": self.revision.content_digest,
            "diffs": [d.digest_view() for d in self.diffs],
            "dispatch_plan": [c.to_dict() for c in self.dispatch_plan],
            "station_diff": self.station_diff.digest_view(),
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize the full reconciliation outcome for scheduler / API consumers."""
        return {
            "ok": True,
            "episode_id": self.episode_id,
            "revision_no": self.revision.revision_no,
            "revision_id": self.revision.revision_id,
            "kind": self.revision.kind,
            "idempotent_replay": self.idempotent_replay,
            "content_digest": self.revision.content_digest,
            "result_digest": self.revision.result_digest,
            "contract": self.revision.contract_ref.to_dict(),
            "recommendations": {
                sid: rec.to_dict() for sid, rec in sorted(self.revision.recommendations.items())
            },
            "diffs": [d.to_dict() for d in self.diffs],
            "dispatch_plan": [c.to_dict() for c in self.dispatch_plan],
            "station_diff": self.station_diff.to_dict(),
            "changed_slope_ids": list(self.changed_slope_ids),
            "added_slope_ids": list(self.added_slope_ids),
            "withdrawn_slope_ids": list(self.withdrawn_slope_ids),
            "dispatch_slope_ids": list(self.dispatch_slope_ids),
            "no_dispatch_slope_ids": list(self.no_dispatch_slope_ids),
            "coverage_unmatched_slope_ids": list(self.coverage_unmatched_slope_ids),
            "audit_ref": dict(self.audit_ref),
            "audit_agreement": {
                "frame_id": self.revision.revision_id,
                "content_digest": self.revision.content_digest,
                "result_digest": self.revision.result_digest,
                "audit_entry_hash": self.revision.audit_entry_hash,
            },
        }


@dataclass(frozen=True)
class RevisionAgreementReport:
    """Cross-check that scheduler read-back digests match the hash-chained audit entries."""

    episodes_checked: int
    revisions_checked: int
    agreed: bool
    chain_valid: bool
    broken_seq_no: int | None
    mismatches: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize agreement report."""
        return {
            "episodes_checked": self.episodes_checked,
            "revisions_checked": self.revisions_checked,
            "agreed": self.agreed,
            "chain_valid": self.chain_valid,
            "broken_seq_no": self.broken_seq_no,
            "mismatches": [dict(m) for m in self.mismatches],
        }


def _optional_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return round(float(value), 6)
    except (TypeError, ValueError):
        return None


def _optional_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _optional_bool(value: Any) -> bool | None:
    if value is None:
        return None
    return bool(value)


def normalize_station_ids(stations: Sequence[Any] | None) -> tuple[str, ...]:
    """Normalize a station list of strings or station mappings into sorted unique ids."""
    if not stations:
        return ()
    ids: set[str] = set()
    for item in stations:
        if isinstance(item, str):
            ids.add(item)
        elif isinstance(item, dict):
            sid = item.get("station_id") or item.get("id")
            if sid is not None:
                ids.add(str(sid))
    return tuple(sorted(ids))


def normalize_coverage(
    coverage: dict[str, Sequence[str]] | None,
) -> dict[str, tuple[str, ...]]:
    """Normalize station_id -> slope_ids coverage mapping to sorted tuples."""
    if not coverage:
        return {}
    normalized: dict[str, tuple[str, ...]] = {}
    for station_id, slopes in coverage.items():
        if station_id is None:
            continue
        normalized[str(station_id)] = tuple(sorted({str(s) for s in (slopes or [])}))
    return dict(sorted(normalized.items()))
