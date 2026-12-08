"""Data contracts and optimistic-lock exceptions for orchard feature contract epochs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class StaleContractVersionError(RuntimeError):
    """Raised when a contract upgrade or rollback supplies an outdated expected_version."""

    def __init__(self, expected_version: int, actual_version: int) -> None:
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__(
            f"STALE_CONTRACT_VERSION: expected={expected_version}, active={actual_version}"
        )


class RollbackTargetMissingError(ValueError):
    """Raised when attempting to roll back to an unrecorded contract epoch version."""


@dataclass(frozen=True)
class OrchardContractSnapshot:
    """Immutable snapshot of a persisted orchard microclimate feature contract epoch."""

    version: int
    contract_id: str
    active_schema: str
    config_hash: str
    payload: dict[str, Any]
    change_note: str
    created_utc: str
    degraded_storage: bool = False
    storage_reason_code: str = "PRIMARY_WAL_OK"

    def to_dict(self) -> dict[str, Any]:
        """Serialize contract epoch snapshot into JSON-compatible mapping."""
        return {
            "version": self.version,
            "contract_id": self.contract_id,
            "active_schema": self.active_schema,
            "config_hash": self.config_hash,
            "payload": dict(self.payload),
            "change_note": self.change_note,
            "created_utc": self.created_utc,
            "degraded_storage": self.degraded_storage,
            "storage_reason_code": self.storage_reason_code,
        }


@dataclass(frozen=True)
class ContractTransitionResult:
    """Outcome of contract upgrade or rollback including downstream invalidation receipts."""

    action: str
    previous_version: int
    new_version: int
    previous_config_hash: str
    new_config_hash: str
    active_contract: OrchardContractSnapshot
    invalidated_modules: tuple[str, ...] = field(default_factory=tuple)
    invalidation_receipts: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize transition result."""
        return {
            "action": self.action,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "previous_config_hash": self.previous_config_hash,
            "new_config_hash": self.new_config_hash,
            "active_contract": self.active_contract.to_dict(),
            "invalidated_modules": list(self.invalidated_modules),
            "invalidation_receipts": list(self.invalidation_receipts),
        }
