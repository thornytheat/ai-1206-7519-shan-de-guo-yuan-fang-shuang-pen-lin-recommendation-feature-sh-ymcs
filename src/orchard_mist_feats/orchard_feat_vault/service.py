"""WAL BEGIN IMMEDIATE contract vault managing upgrades, rollbacks, and cache invalidation."""

from __future__ import annotations

import json
from typing import Any

from ..dew_schema_bridge.service import invalidate_schema_cache
from ..frost_feat_audit.service import invalidate_audit_cache
from ..orchard_wal_db import OrchardWalStore, compute_contract_digest, utc_now_iso
from ..station_outage_mux.service import invalidate_station_cache
from .contracts import (
    ContractTransitionResult,
    OrchardContractSnapshot,
    RollbackTargetMissingError,
    StaleContractVersionError,
)


DEFAULT_CONTRACT_PAYLOAD: dict[str, Any] = {
    "contract_id": "orchard-frost-microclimate",
    "version": 1,
    "active_schema": "v3",
    "frost_trigger_wet_bulb_c": 1.2,
    "frost_probability_threshold": 0.55,
    "critical_bud_temp_c": -1.5,
    "max_station_staleness_sec": 900,
    "max_contour_elev_delta_m": 120.0,
    "max_neighbor_dist_km": 4.5,
    "environmental_lapse_rate_c_per_m": -0.0065,
    "ood_energy_threshold": 6.5,
    "calibration_temperature": 1.35,
    "welford_eps": 1e-8,
    "max_batch_seq_len": 8,
    "derived_graph": [
        {
            "name": "radiative_cooling_index",
            "depends_on": ["net_radiation_wm2", "wind_speed_mps"],
            "formula": "radiative_cooling",
        },
        {
            "name": "evaporative_chill_margin",
            "depends_on": ["wet_bulb_temp_c", "dewpoint_temp_c", "leaf_wetness_ratio"],
            "formula": "evaporative_chill",
        },
        {
            "name": "sprinkler_urgency_prior",
            "depends_on": ["radiative_cooling_index", "evaporative_chill_margin"],
            "formula": "urgency_prior",
        },
    ],
}


class OrchardFeatVaultService:
    """Coordinates monotonic contract epochs in SQLite WAL and downstream cache invalidation."""

    POINTER_SLOT = "primary_active"

    def __init__(self, store: OrchardWalStore) -> None:
        self.store = store

    def _broadcast_cache_invalidation(self, new_config_hash: str) -> list[dict[str, Any]]:
        """Invalidate downstream caches across schema bridge, station mux, and audit ledger."""
        receipts = [
            invalidate_schema_cache(new_config_hash=new_config_hash),
            invalidate_station_cache(new_config_hash=new_config_hash),
            invalidate_audit_cache(new_config_hash=new_config_hash),
        ]
        return receipts

    def bootstrap_contract(self, seed_payload: dict[str, Any] | None = None) -> OrchardContractSnapshot:
        """Initialize epoch 1 in WAL if no active contract pointer exists yet."""
        base = dict(seed_payload or DEFAULT_CONTRACT_PAYLOAD)
        contract_id = str(base.get("contract_id") or "orchard-frost-microclimate")
        active_schema = str(base.get("active_schema") or "v3").lower()
        now_iso = utc_now_iso()

        with self.store.immediate_tx() as conn:
            ptr = conn.execute(
                "SELECT active_version FROM orchard_active_pointer WHERE slot_key = ?",
                (self.POINTER_SLOT,),
            ).fetchone()
            if ptr is None:
                version = int(base.get("version") or 1)
                base["version"] = version
                config_hash = compute_contract_digest(base)
                payload_json = json.dumps(base, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                conn.execute(
                    """
                    INSERT INTO orchard_contract_epochs
                        (version, contract_id, active_schema, config_hash, payload_json, change_note, created_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (version, contract_id, active_schema, config_hash, payload_json, "bootstrap_seed", now_iso),
                )
                conn.execute(
                    """
                    INSERT INTO orchard_active_pointer (slot_key, active_version, config_hash, updated_utc)
                    VALUES (?, ?, ?, ?)
                    """,
                    (self.POINTER_SLOT, version, config_hash, now_iso),
                )
                self._broadcast_cache_invalidation(config_hash)

        return self.get_active_contract()

    def get_active_contract(self) -> OrchardContractSnapshot:
        """Read current active orchard contract epoch from SQLite WAL."""
        health = self.store.health()
        with self.store.read_session() as conn:
            row = conn.execute(
                """
                SELECT e.version, e.contract_id, e.active_schema, e.config_hash,
                       e.payload_json, e.change_note, e.created_utc
                FROM orchard_active_pointer p
                JOIN orchard_contract_epochs e ON p.active_version = e.version
                WHERE p.slot_key = ?
                """,
                (self.POINTER_SLOT,),
            ).fetchone()
            if row is None:
                return self.bootstrap_contract()
            payload_obj = json.loads(row["payload_json"])
            return OrchardContractSnapshot(
                version=int(row["version"]),
                contract_id=str(row["contract_id"]),
                active_schema=str(row["active_schema"]),
                config_hash=str(row["config_hash"]),
                payload=payload_obj,
                change_note=str(row["change_note"]),
                created_utc=str(row["created_utc"]),
                degraded_storage=health.degraded_storage,
                storage_reason_code=health.reason_code,
            )

    def list_history(self) -> list[OrchardContractSnapshot]:
        """Return all persisted contract epochs in ascending version order."""
        health = self.store.health()
        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT version, contract_id, active_schema, config_hash, payload_json, change_note, created_utc
                FROM orchard_contract_epochs
                ORDER BY version ASC
                """
            ).fetchall()
        return [
            OrchardContractSnapshot(
                version=int(r["version"]),
                contract_id=str(r["contract_id"]),
                active_schema=str(r["active_schema"]),
                config_hash=str(r["config_hash"]),
                payload=json.loads(r["payload_json"]),
                change_note=str(r["change_note"]),
                created_utc=str(r["created_utc"]),
                degraded_storage=health.degraded_storage,
                storage_reason_code=health.reason_code,
            )
            for r in rows
        ]

    def upgrade_contract(
        self,
        expected_version: int,
        updates: dict[str, Any],
        change_note: str = "contract_upgrade",
    ) -> ContractTransitionResult:
        """Atomically upgrade contract if expected_version matches active pointer."""
        now_iso = utc_now_iso()
        with self.store.immediate_tx() as conn:
            ptr = conn.execute(
                "SELECT active_version, config_hash FROM orchard_active_pointer WHERE slot_key = ?",
                (self.POINTER_SLOT,),
            ).fetchone()
            if ptr is None:
                raise StaleContractVersionError(expected_version=expected_version, actual_version=0)
            actual_ver = int(ptr["active_version"])
            prev_hash = str(ptr["config_hash"])
            if actual_ver != int(expected_version):
                raise StaleContractVersionError(expected_version=int(expected_version), actual_version=actual_ver)

            cur_row = conn.execute(
                "SELECT payload_json, contract_id FROM orchard_contract_epochs WHERE version = ?",
                (actual_ver,),
            ).fetchone()
            max_row = conn.execute("SELECT COALESCE(MAX(version), 0) AS mx FROM orchard_contract_epochs").fetchone()
            new_ver = int(max_row["mx"]) + 1
            merged_payload = json.loads(cur_row["payload_json"])
            merged_payload.update(updates)
            merged_payload["version"] = new_ver
            active_schema = str(merged_payload.get("active_schema") or "v3").lower()
            contract_id = str(merged_payload.get("contract_id") or cur_row["contract_id"])
            new_hash = compute_contract_digest(merged_payload)
            payload_json = json.dumps(merged_payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))

            conn.execute(
                """
                INSERT INTO orchard_contract_epochs
                    (version, contract_id, active_schema, config_hash, payload_json, change_note, created_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (new_ver, contract_id, active_schema, new_hash, payload_json, change_note, now_iso),
            )
            conn.execute(
                """
                UPDATE orchard_active_pointer
                SET active_version = ?, config_hash = ?, updated_utc = ?
                WHERE slot_key = ?
                """,
                (new_ver, new_hash, now_iso, self.POINTER_SLOT),
            )

        receipts = self._broadcast_cache_invalidation(new_hash)
        active = self.get_active_contract()
        return ContractTransitionResult(
            action="upgrade",
            previous_version=actual_ver,
            new_version=new_ver,
            previous_config_hash=prev_hash,
            new_config_hash=new_hash,
            active_contract=active,
            invalidated_modules=tuple(r["module"] for r in receipts),
            invalidation_receipts=tuple(receipts),
        )

    def rollback_contract(
        self,
        expected_version: int,
        to_version: int,
        change_note: str = "contract_rollback",
    ) -> ContractTransitionResult:
        """Roll back active contract parameters to an earlier epoch as a new monotonic epoch."""
        now_iso = utc_now_iso()
        with self.store.immediate_tx() as conn:
            ptr = conn.execute(
                "SELECT active_version, config_hash FROM orchard_active_pointer WHERE slot_key = ?",
                (self.POINTER_SLOT,),
            ).fetchone()
            if ptr is None:
                raise StaleContractVersionError(expected_version=expected_version, actual_version=0)
            actual_ver = int(ptr["active_version"])
            prev_hash = str(ptr["config_hash"])
            if actual_ver != int(expected_version):
                raise StaleContractVersionError(expected_version=int(expected_version), actual_version=actual_ver)

            target_row = conn.execute(
                "SELECT contract_id, active_schema, payload_json FROM orchard_contract_epochs WHERE version = ?",
                (int(to_version),),
            ).fetchone()
            if target_row is None:
                raise RollbackTargetMissingError(f"Target rollback version {to_version} does not exist")

            max_row = conn.execute("SELECT COALESCE(MAX(version), 0) AS mx FROM orchard_contract_epochs").fetchone()
            new_ver = int(max_row["mx"]) + 1
            restored_payload = json.loads(target_row["payload_json"])
            restored_payload["version"] = new_ver
            restored_payload["rolled_back_from_version"] = actual_ver
            restored_payload["restored_epoch"] = int(to_version)
            new_hash = compute_contract_digest(restored_payload)
            payload_json = json.dumps(restored_payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))

            conn.execute(
                """
                INSERT INTO orchard_contract_epochs
                    (version, contract_id, active_schema, config_hash, payload_json, change_note, created_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    new_ver,
                    str(target_row["contract_id"]),
                    str(target_row["active_schema"]),
                    new_hash,
                    payload_json,
                    f"{change_note}:epoch_{to_version}",
                    now_iso,
                ),
            )
            conn.execute(
                """
                UPDATE orchard_active_pointer
                SET active_version = ?, config_hash = ?, updated_utc = ?
                WHERE slot_key = ?
                """,
                (new_ver, new_hash, now_iso, self.POINTER_SLOT),
            )

        receipts = self._broadcast_cache_invalidation(new_hash)
        active = self.get_active_contract()
        return ContractTransitionResult(
            action="rollback",
            previous_version=actual_ver,
            new_version=new_ver,
            previous_config_hash=prev_hash,
            new_config_hash=new_hash,
            active_contract=active,
            invalidated_modules=tuple(r["module"] for r in receipts),
            invalidation_receipts=tuple(receipts),
        )
