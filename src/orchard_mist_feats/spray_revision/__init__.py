"""Spray recommendation revision ledger and idempotent backfill reconciliation.

This ninth business subpackage closes the loop between the anti-frost generation entry, the
night-time spray scheduler, late-arriving neighbor-station backfills, the SHA-256 audit chain,
and contract rollback:

* the original frame is issued once as revision 1 and is immediately actionable by the scheduler;
* each backfill is an idempotent, optimistic-concurrency-guarded revision with a slope-level
  diff that only dispatches the slopes whose recommendation actually flips;
* concurrent retries with the same backfill key replay one committed result (one audit link);
* scheduler read-back and audit share identical content/result digests;
* every revision freezes its contract version/config_hash/thresholds, so issued frames are
  retrievable under their original 口径 even after contract upgrade or rollback.
"""

from __future__ import annotations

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
    CODE_AUDIT_AGREEMENT,
    CODE_EPISODE_ALREADY_ISSUED,
    CODE_EPISODE_NOT_FOUND,
    CODE_IDEMPOTENCY_CONFLICT,
    CODE_REVISION_PAYLOAD,
    CODE_STALE_REVISION,
    CONTRACT_THRESHOLD_KEYS,
    ContractRef,
    DispatchCommand,
    EpisodeAlreadyIssuedError,
    EpisodeNotFoundError,
    BackfillIdempotencyConflictError,
    RecommendationDecision,
    RevisionAgreementReport,
    RevisionConflictError,
    RevisionError,
    RevisionPayloadError,
    RevisionReconcileResult,
    RevisionSnapshot,
    SlopeRevisionDiff,
    SprayRecommendation,
    StationSetDiff,
    KIND_BACKFILL,
    KIND_ORIGINAL,
    normalize_coverage,
    normalize_station_ids,
)
from .service import (
    SprayRevisionLedgerService,
    canonical_json,
    evaluate_slope_recommendation,
    sha256_hex,
)

# Domain-name aliases so callers/tests can name the reconciler by the vocabulary of the task.
SprayRevisionService = SprayRevisionLedgerService
SprayRevisionReconciler = SprayRevisionLedgerService
SprayRevisionLedger = SprayRevisionLedgerService
BackfillRevisionService = SprayRevisionLedgerService
BackfillReconciler = SprayRevisionLedgerService
RecommendationRevisionService = SprayRevisionLedgerService
MistRevisionReconciler = SprayRevisionLedgerService

__all__ = [
    # service
    "SprayRevisionLedgerService",
    "SprayRevisionService",
    "SprayRevisionReconciler",
    "SprayRevisionLedger",
    "BackfillRevisionService",
    "BackfillReconciler",
    "RecommendationRevisionService",
    "MistRevisionReconciler",
    "evaluate_slope_recommendation",
    "canonical_json",
    "sha256_hex",
    # contracts
    "ContractRef",
    "RecommendationDecision",
    "SprayRecommendation",
    "SlopeRevisionDiff",
    "DispatchCommand",
    "StationSetDiff",
    "RevisionSnapshot",
    "RevisionReconcileResult",
    "RevisionAgreementReport",
    "normalize_coverage",
    "normalize_station_ids",
    # kinds / actions / change types / codes
    "KIND_ORIGINAL",
    "KIND_BACKFILL",
    "CHANGE_ORIGINAL_ISSUED",
    "CHANGE_NEW_SPRAY",
    "CHANGE_WITHDRAW_SPRAY",
    "CHANGE_STABLE_SPRAY",
    "CHANGE_STABLE_CLEAR",
    "CHANGE_SCOPE_ADDED",
    "CHANGE_CARRIED_FORWARD",
    "ACTION_START_SPRAY",
    "ACTION_STOP_SPRAY",
    "ACTION_NO_DISPATCH",
    "CODE_STALE_REVISION",
    "CODE_EPISODE_NOT_FOUND",
    "CODE_EPISODE_ALREADY_ISSUED",
    "CODE_IDEMPOTENCY_CONFLICT",
    "CODE_REVISION_PAYLOAD",
    "CODE_AUDIT_AGREEMENT",
    "CONTRACT_THRESHOLD_KEYS",
    # errors
    "RevisionError",
    "RevisionPayloadError",
    "EpisodeNotFoundError",
    "RevisionConflictError",
    "EpisodeAlreadyIssuedError",
    "BackfillIdempotencyConflictError",
]
