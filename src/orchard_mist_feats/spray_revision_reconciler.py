"""Compatibility facade: spray revision reconciler naming for the same ledger engine."""

from __future__ import annotations

from .spray_revision import *  # noqa: F401,F403
from .spray_revision import (  # noqa: F401
    SprayRevisionLedgerService as SprayRevisionReconciler,
    SprayRevisionService,
    SprayRevisionLedger,
    BackfillReconciler,
    RevisionReconcileResult,
    SlopeRevisionDiff,
    DispatchCommand,
    RevisionConflictError,
    EpisodeNotFoundError,
    EpisodeAlreadyIssuedError,
    BackfillIdempotencyConflictError,
    evaluate_slope_recommendation,
)

__all__ = [
    "SprayRevisionReconciler",
    "SprayRevisionService",
    "SprayRevisionLedger",
    "BackfillReconciler",
    "RevisionReconcileResult",
    "SlopeRevisionDiff",
    "DispatchCommand",
    "RevisionConflictError",
    "EpisodeNotFoundError",
    "EpisodeAlreadyIssuedError",
    "BackfillIdempotencyConflictError",
    "evaluate_slope_recommendation",
]
