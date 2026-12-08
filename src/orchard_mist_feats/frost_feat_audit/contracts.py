"""Contracts for SHA-256 hash-chained feature provenance and atomic JSON export."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class ProvenanceTamperError(RuntimeError):
    """Raised when hash-chain verification detects tampering or broken linkage."""


@dataclass(frozen=True)
class AuditChainEntry:
    """Single immutable provenance record in the orchard frost feature audit chain."""

    seq_no: int
    frame_id: str
    slope_id: str
    config_hash: str
    prev_hash: str
    entry_hash: str
    payload: dict[str, Any]
    recorded_utc: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize entry into dictionary."""
        return {
            "seq_no": self.seq_no,
            "frame_id": self.frame_id,
            "slope_id": self.slope_id,
            "config_hash": self.config_hash,
            "prev_hash": self.prev_hash,
            "entry_hash": self.entry_hash,
            "payload": dict(self.payload),
            "recorded_utc": self.recorded_utc,
        }


@dataclass(frozen=True)
class AuditChainReport:
    """Verification and summary digest over the provenance hash chain."""

    total_entries: int
    chain_valid: bool
    broken_seq_no: int | None
    head_hash: str
    active_config_hash: str
    cache_hit: bool
    entries: tuple[AuditChainEntry, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize chain verification report."""
        return {
            "total_entries": self.total_entries,
            "chain_valid": self.chain_valid,
            "broken_seq_no": self.broken_seq_no,
            "head_hash": self.head_hash,
            "active_config_hash": self.active_config_hash,
            "cache_hit": self.cache_hit,
            "entries": [e.to_dict() for e in self.entries],
        }


@dataclass(frozen=True)
class AuditExportResult:
    """Outcome metadata of an atomic fsync + os.replace provenance export."""

    output_path: str
    entry_count: int
    head_hash: str
    export_sha256: str
    bytes_written: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize export result."""
        return {
            "output_path": self.output_path,
            "entry_count": self.entry_count,
            "head_hash": self.head_hash,
            "export_sha256": self.export_sha256,
            "bytes_written": self.bytes_written,
        }
