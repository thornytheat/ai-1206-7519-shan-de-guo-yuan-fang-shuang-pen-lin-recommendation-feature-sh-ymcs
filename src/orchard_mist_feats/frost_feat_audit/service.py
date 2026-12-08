"""Hash-chained feature provenance recorder, config_hash cache, and atomic exporter."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Any

from ..orchard_wal_db import OrchardWalStore, utc_now_iso
from .contracts import (
    AuditChainEntry,
    AuditChainReport,
    AuditExportResult,
)


GENESIS_HASH = "0" * 64

_AUDIT_CACHE_LOCK = threading.Lock()
_AUDIT_SUMMARY_CACHE: dict[str, AuditChainReport] = {}
_ACTIVE_CONFIG_HASH: str = "bootstrap"
_AUDIT_CACHE_INVALIDATIONS: int = 0


def invalidate_audit_cache(new_config_hash: str | None = None) -> dict[str, Any]:
    """Invalidate provenance summary cache after contract upgrade or rollback."""
    global _ACTIVE_CONFIG_HASH, _AUDIT_CACHE_INVALIDATIONS
    with _AUDIT_CACHE_LOCK:
        cleared = len(_AUDIT_SUMMARY_CACHE)
        _AUDIT_SUMMARY_CACHE.clear()
        if new_config_hash is not None:
            _ACTIVE_CONFIG_HASH = new_config_hash
        _AUDIT_CACHE_INVALIDATIONS += 1
        return {
            "module": "frost_feat_audit",
            "cleared_entries": cleared,
            "active_config_hash": _ACTIVE_CONFIG_HASH,
            "invalidations": _AUDIT_CACHE_INVALIDATIONS,
        }


def audit_cache_stats() -> dict[str, Any]:
    """Return provenance cache occupancy and invalidation counter."""
    with _AUDIT_CACHE_LOCK:
        return {
            "module": "frost_feat_audit",
            "cached_entries": len(_AUDIT_SUMMARY_CACHE),
            "active_config_hash": _ACTIVE_CONFIG_HASH,
            "invalidations": _AUDIT_CACHE_INVALIDATIONS,
        }


def compute_entry_hash(
    prev_hash: str,
    frame_id: str,
    slope_id: str,
    config_hash: str,
    payload: dict[str, Any],
) -> str:
    """Compute canonical SHA-256 chain link digest for one provenance event."""
    canonical = json.dumps(
        {
            "prev_hash": prev_hash,
            "frame_id": frame_id,
            "slope_id": slope_id,
            "config_hash": config_hash,
            "payload": payload,
        },
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class FrostFeatAuditService:
    """Manages hash-chained provenance records and atomic JSON export over SQLite WAL."""

    def __init__(self, store: OrchardWalStore) -> None:
        self.store = store

    def append_frame_record(
        self,
        frame_id: str,
        slope_id: str,
        config_hash: str,
        payload: dict[str, Any],
    ) -> AuditChainEntry:
        """Append a feature frame provenance link inside an immediate WAL transaction."""
        now_iso = utc_now_iso()
        payload_copy = dict(payload)
        payload_json = json.dumps(payload_copy, sort_keys=True, ensure_ascii=False, separators=(",", ":"))

        with self.store.immediate_tx() as conn:
            last = conn.execute(
                "SELECT entry_hash FROM provenance_chain_records ORDER BY seq_no DESC LIMIT 1"
            ).fetchone()
            prev_hash = str(last["entry_hash"]) if last is not None else GENESIS_HASH
            entry_hash = compute_entry_hash(
                prev_hash=prev_hash,
                frame_id=frame_id,
                slope_id=slope_id,
                config_hash=config_hash,
                payload=payload_copy,
            )
            cur = conn.execute(
                """
                INSERT INTO provenance_chain_records
                    (frame_id, slope_id, config_hash, prev_hash, entry_hash, payload_json, recorded_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (frame_id, slope_id, config_hash, prev_hash, entry_hash, payload_json, now_iso),
            )
            seq_no = int(cur.lastrowid or 0)

        with _AUDIT_CACHE_LOCK:
            _AUDIT_SUMMARY_CACHE.clear()

        return AuditChainEntry(
            seq_no=seq_no,
            frame_id=frame_id,
            slope_id=slope_id,
            config_hash=config_hash,
            prev_hash=prev_hash,
            entry_hash=entry_hash,
            payload=payload_copy,
            recorded_utc=now_iso,
        )

    def verify_chain(
        self,
        active_config_hash: str = "bootstrap",
        limit: int | None = None,
        use_cache: bool = True,
    ) -> AuditChainReport:
        """Verify entire SHA-256 provenance chain continuity and return diagnostic summary."""
        cache_key = f"{active_config_hash}:{limit if limit is not None else 'all'}"
        if use_cache:
            with _AUDIT_CACHE_LOCK:
                cached = _AUDIT_SUMMARY_CACHE.get(cache_key)
                if cached is not None and cached.active_config_hash == active_config_hash:
                    return AuditChainReport(
                        total_entries=cached.total_entries,
                        chain_valid=cached.chain_valid,
                        broken_seq_no=cached.broken_seq_no,
                        head_hash=cached.head_hash,
                        active_config_hash=cached.active_config_hash,
                        cache_hit=True,
                        entries=cached.entries,
                    )

        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT seq_no, frame_id, slope_id, config_hash, prev_hash, entry_hash, payload_json, recorded_utc
                FROM provenance_chain_records
                ORDER BY seq_no ASC
                """
            ).fetchall()

        expected_prev = GENESIS_HASH
        chain_valid = True
        broken_seq: int | None = None
        parsed_entries: list[AuditChainEntry] = []

        for row in rows:
            seq_no = int(row["seq_no"])
            payload_obj = json.loads(row["payload_json"])
            recomputed = compute_entry_hash(
                prev_hash=str(row["prev_hash"]),
                frame_id=str(row["frame_id"]),
                slope_id=str(row["slope_id"]),
                config_hash=str(row["config_hash"]),
                payload=payload_obj,
            )
            if chain_valid and (str(row["prev_hash"]) != expected_prev or str(row["entry_hash"]) != recomputed):
                chain_valid = False
                broken_seq = seq_no
            expected_prev = str(row["entry_hash"])
            parsed_entries.append(
                AuditChainEntry(
                    seq_no=seq_no,
                    frame_id=str(row["frame_id"]),
                    slope_id=str(row["slope_id"]),
                    config_hash=str(row["config_hash"]),
                    prev_hash=str(row["prev_hash"]),
                    entry_hash=str(row["entry_hash"]),
                    payload=payload_obj,
                    recorded_utc=str(row["recorded_utc"]),
                )
            )

        head_hash = parsed_entries[-1].entry_hash if parsed_entries else GENESIS_HASH
        sliced = tuple(parsed_entries[-limit:]) if limit and limit > 0 else tuple(parsed_entries)
        report = AuditChainReport(
            total_entries=len(parsed_entries),
            chain_valid=chain_valid,
            broken_seq_no=broken_seq,
            head_hash=head_hash,
            active_config_hash=active_config_hash,
            cache_hit=False,
            entries=sliced,
        )
        if use_cache:
            with _AUDIT_CACHE_LOCK:
                _AUDIT_SUMMARY_CACHE[cache_key] = report
        return report

    def export_atomic_json(
        self,
        output_path: str | Path,
        active_config_hash: str = "bootstrap",
    ) -> AuditExportResult:
        """Atomically export verified provenance ledger using temp file fsync + os.replace."""
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        report = self.verify_chain(active_config_hash=active_config_hash, use_cache=False)
        body = json.dumps(report.to_dict(), indent=2, ensure_ascii=False).encode("utf-8")
        digest = hashlib.sha256(body).hexdigest()

        fd, tmp_name = tempfile.mkstemp(
            prefix=".orchard_audit_",
            suffix=".json.tmp",
            dir=str(target.parent),
        )
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(body)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, str(target))
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

        return AuditExportResult(
            output_path=str(target),
            entry_count=report.total_entries,
            head_hash=report.head_hash,
            export_sha256=digest,
            bytes_written=len(body),
        )
