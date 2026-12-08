"""Compatibility facade for the spray recommendation revision ledger.

The canonical implementation lives in :mod:`orchard_mist_feats.spray_revision`; this module
re-exports the same public API under the ``spray_revision_ledger`` subsystem name.
"""

from __future__ import annotations

from .spray_revision import *  # noqa: F401,F403
from .spray_revision import (  # noqa: F401
    BackfillIdempotencyConflictError,
    BackfillReconciler,
    BackfillRevisionService,
    DispatchCommand,
    EpisodeAlreadyIssuedError,
    EpisodeNotFoundError,
    RecommendationDecision,
    RecommendationRevisionService,
    RevisionAgreementReport,
    RevisionConflictError,
    RevisionError,
    RevisionPayloadError,
    RevisionReconcileResult,
    RevisionSnapshot,
    SlopeRevisionDiff,
    SprayRecommendation,
    SprayRevisionLedger,
    SprayRevisionLedgerService,
    SprayRevisionReconciler,
    SprayRevisionService,
    StationSetDiff,
    evaluate_slope_recommendation,
)

__all__ = [
    "SprayRevisionLedgerService",
    "SprayRevisionLedger",
    "SprayRevisionService",
    "SprayRevisionReconciler",
    "BackfillRevisionService",
    "BackfillReconciler",
    "RecommendationRevisionService",
    "evaluate_slope_recommendation",
    "ContractRef",
    "RecommendationDecision",
    "SprayRecommendation",
    "SlopeRevisionDiff",
    "DispatchCommand",
    "StationSetDiff",
    "RevisionSnapshot",
    "RevisionReconcileResult",
    "RevisionAgreementReport",
    "RevisionError",
    "RevisionPayloadError",
    "EpisodeNotFoundError",
    "RevisionConflictError",
    "EpisodeAlreadyIssuedError",
    "BackfillIdempotencyConflictError",
]
