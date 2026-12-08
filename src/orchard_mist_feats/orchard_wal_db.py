"""SQLite WAL storage engine with optimistic contract epochs and degraded fallback."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


def utc_now_iso() -> str:
    """Return current UTC timestamp formatted with Z suffix."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def compute_contract_digest(payload: dict[str, Any]) -> str:
    """Compute canonical SHA-256 hex digest for a feature contract dictionary."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class StorageHealth:
    """Snapshot describing active SQLite database location and fallback status."""

    requested_path: str
    active_path: str
    degraded_storage: bool
    reason_code: str
    wal_mode: str


class OrchardWalStore:
    """Dedicated WAL-backed persistence store for orchard feature contracts and audit logs."""

    SCHEMA_SQL = """
    CREATE TABLE IF NOT EXISTS orchard_contract_epochs (
        version INTEGER PRIMARY KEY,
        contract_id TEXT NOT NULL,
        active_schema TEXT NOT NULL,
        config_hash TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        change_note TEXT NOT NULL,
        created_utc TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS orchard_active_pointer (
        slot_key TEXT PRIMARY KEY,
        active_version INTEGER NOT NULL,
        config_hash TEXT NOT NULL,
        updated_utc TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS slope_baseline_catalog (
        slope_id TEXT NOT NULL,
        hour_bucket TEXT NOT NULL,
        elevation_m REAL NOT NULL,
        aspect_deg REAL NOT NULL,
        cultivar TEXT NOT NULL,
        baseline_json TEXT NOT NULL,
        PRIMARY KEY (slope_id, hour_bucket)
    );
    CREATE TABLE IF NOT EXISTS provenance_chain_records (
        seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
        frame_id TEXT NOT NULL,
        slope_id TEXT NOT NULL,
        config_hash TEXT NOT NULL,
        prev_hash TEXT NOT NULL,
        entry_hash TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        recorded_utc TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS spray_episode_pointer (
        episode_id TEXT PRIMARY KEY,
        current_revision_no INTEGER NOT NULL,
        current_revision_id TEXT NOT NULL,
        updated_utc TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS spray_episode_revisions (
        episode_id TEXT NOT NULL,
        revision_no INTEGER NOT NULL,
        revision_id TEXT NOT NULL UNIQUE,
        kind TEXT NOT NULL,
        idempotency_key TEXT,
        parent_revision_no INTEGER,
        decision_ts_utc TEXT NOT NULL,
        created_utc TEXT NOT NULL,
        contract_version INTEGER NOT NULL,
        config_hash TEXT NOT NULL,
        threshold_json TEXT NOT NULL,
        recommendations_json TEXT NOT NULL,
        station_coverage_json TEXT NOT NULL,
        station_ids_json TEXT NOT NULL,
        diffs_json TEXT NOT NULL,
        dispatch_json TEXT NOT NULL,
        station_diff_json TEXT NOT NULL,
        content_digest TEXT NOT NULL,
        result_digest TEXT NOT NULL,
        audit_seq_no INTEGER,
        audit_entry_hash TEXT,
        PRIMARY KEY (episode_id, revision_no)
    );
    CREATE TABLE IF NOT EXISTS spray_revision_idempotency (
        episode_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        fingerprint TEXT NOT NULL,
        revision_no INTEGER NOT NULL,
        created_utc TEXT NOT NULL,
        PRIMARY KEY (episode_id, idempotency_key)
    );
    CREATE TABLE IF NOT EXISTS spray_dispatch_commands (
        command_id TEXT PRIMARY KEY,
        episode_id TEXT NOT NULL,
        revision_no INTEGER NOT NULL,
        revision_id TEXT NOT NULL,
        slope_id TEXT NOT NULL,
        action TEXT NOT NULL,
        change_type TEXT NOT NULL,
        reason_code TEXT NOT NULL,
        contract_version INTEGER NOT NULL,
        config_hash TEXT NOT NULL,
        status TEXT NOT NULL,
        created_utc TEXT NOT NULL,
        UNIQUE (episode_id, revision_no, slope_id, action)
    );
    """

    def __init__(self, db_path: str | Path) -> None:
        self.requested_path = str(db_path)
        self.degraded_storage = False
        self.reason_code = "PRIMARY_WAL_OK"
        self.active_path = self._resolve_writable_path(Path(db_path))
        self._bootstrap_schema()

    def _can_prepare_target(self, target: Path) -> bool:
        """Check whether target parent directory can be created and opened as SQLite."""
        if str(target) == ":memory:":
            return True
        parent = target.parent
        # Walk ancestors to catch blocker regular files before mkdir/open fails ambiguously.
        probe = parent
        while probe != probe.parent:
            if probe.exists() and not probe.is_dir():
                return False
            probe = probe.parent
        try:
            parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(target), timeout=5.0)
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("PRAGMA synchronous=NORMAL;")
            finally:
                conn.close()
            return True
        except (OSError, sqlite3.Error):
            return False

    def _resolve_writable_path(self, target: Path) -> str:
        """Select primary path or transition cleanly to a writable fallback SQLite file."""
        if self._can_prepare_target(target):
            return str(target)
        self.degraded_storage = True
        self.reason_code = "DEGRADED_STORAGE_FALLBACK"
        fallback_dir = Path(tempfile.gettempdir()) / "orchard_mist_fallback"
        fallback_dir.mkdir(parents=True, exist_ok=True)
        tag = hashlib.sha1(str(target).encode("utf-8")).hexdigest()[:10]
        return str(fallback_dir / f"orchard_fallback_{os.getpid()}_{tag}.sqlite")

    def _connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured for WAL concurrency and row access."""
        conn = sqlite3.connect(self.active_path, timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _bootstrap_schema(self) -> None:
        """Create tables if missing without touching existing rows."""
        conn = self._connect()
        try:
            conn.executescript(self.SCHEMA_SQL)
        finally:
            conn.close()

    @contextmanager
    def immediate_tx(self) -> Iterator[sqlite3.Connection]:
        """Acquire a SQLite BEGIN IMMEDIATE write transaction and commit or roll back."""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    @contextmanager
    def read_session(self) -> Iterator[sqlite3.Connection]:
        """Provide a read-only connection session."""
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def health(self) -> StorageHealth:
        """Inspect storage mode and SQLite journal configuration."""
        wal_mode = "unknown"
        with self.read_session() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            if row is not None:
                wal_mode = str(row[0])
        return StorageHealth(
            requested_path=self.requested_path,
            active_path=self.active_path,
            degraded_storage=self.degraded_storage,
            reason_code=self.reason_code,
            wal_mode=wal_mode,
        )

    def seed_slope_baselines(self, seed_payload: dict[str, Any]) -> int:
        """Upsert historical slope microclimate hourly baselines into catalog table."""
        slopes = seed_payload.get("slopes", [])
        inserted = 0
        with self.immediate_tx() as conn:
            for slope in slopes:
                slope_id = str(slope["slope_id"])
                elev = float(slope["elevation_m"])
                aspect = float(slope["aspect_deg"])
                cultivar = str(slope.get("cultivar", "unknown"))
                hourly = slope.get("hourly_baselines", {})
                for hour_key, metrics in hourly.items():
                    conn.execute(
                        """
                        INSERT INTO slope_baseline_catalog
                            (slope_id, hour_bucket, elevation_m, aspect_deg, cultivar, baseline_json)
                        VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(slope_id, hour_bucket) DO UPDATE SET
                            elevation_m=excluded.elevation_m,
                            aspect_deg=excluded.aspect_deg,
                            cultivar=excluded.cultivar,
                            baseline_json=excluded.baseline_json
                        """,
                        (
                            slope_id,
                            str(hour_key).zfill(2),
                            elev,
                            aspect,
                            cultivar,
                            json.dumps(metrics, sort_keys=True),
                        ),
                    )
                    inserted += 1
        return inserted

    def lookup_slope_baseline(self, slope_id: str, hour_bucket: str) -> dict[str, Any] | None:
        """Fetch stored baseline metrics for a slope and UTC hour bucket."""
        bucket = str(hour_bucket).zfill(2)
        with self.read_session() as conn:
            row = conn.execute(
                """
                SELECT slope_id, hour_bucket, elevation_m, aspect_deg, cultivar, baseline_json
                FROM slope_baseline_catalog
                WHERE slope_id = ? AND hour_bucket = ?
                """,
                (slope_id, bucket),
            ).fetchone()
            if row is None:
                row = conn.execute(
                    """
                    SELECT slope_id, hour_bucket, elevation_m, aspect_deg, cultivar, baseline_json
                    FROM slope_baseline_catalog
                    WHERE slope_id = ?
                    ORDER BY hour_bucket ASC
                    LIMIT 1
                    """,
                    (slope_id,),
                ).fetchone()
            if row is None:
                return None
            metrics = json.loads(row["baseline_json"])
            return {
                "slope_id": row["slope_id"],
                "hour_bucket": row["hour_bucket"],
                "elevation_m": float(row["elevation_m"]),
                "aspect_deg": float(row["aspect_deg"]),
                "cultivar": row["cultivar"],
                "metrics": metrics,
            }
