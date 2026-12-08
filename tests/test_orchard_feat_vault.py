"""Unit tests for WAL optimistic-lock contract vault and downstream cache invalidation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from orchard_mist_feats.dew_schema_bridge import DewSchemaBridgeService, schema_cache_stats
from orchard_mist_feats.frost_feat_audit import FrostFeatAuditService, audit_cache_stats
from orchard_mist_feats.orchard_feat_vault import (
    OrchardFeatVaultService,
    RollbackTargetMissingError,
    StaleContractVersionError,
)
from orchard_mist_feats.orchard_wal_db import OrchardWalStore
from orchard_mist_feats.station_outage_mux import StationOutageMuxService, station_cache_stats


class TestOrchardFeatVault(unittest.TestCase):
    """Validates BEGIN IMMEDIATE optimistic locking, unwritable path fallback, and cache invalidation."""

    def test_stale_version_rejected_and_unwritable_path_fallback(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_vault_") as tmp_dir:
            tmp_root = Path(tmp_dir)
            store = OrchardWalStore(tmp_root / "vault.sqlite")
            vault = OrchardFeatVaultService(store)
            snap1 = vault.bootstrap_contract()
            self.assertEqual(snap1.version, 1)

            up = vault.upgrade_contract(
                expected_version=1,
                updates={"frost_trigger_wet_bulb_c": 1.6},
                change_note="raise_frost_threshold",
            )
            self.assertEqual(up.new_version, 2)

            # Stale concurrent submission carrying expected_version=1 must fail without overwriting v2.
            with self.assertRaises(StaleContractVersionError) as ctx:
                vault.upgrade_contract(expected_version=1, updates={"frost_trigger_wet_bulb_c": 9.9})
            self.assertEqual(ctx.exception.actual_version, 2)
            self.assertEqual(vault.get_active_contract().payload["frost_trigger_wet_bulb_c"], 1.6)

            # Blocker regular file path forces clean degraded fallback storage without raising.
            blocker = tmp_root / "blocker_file"
            blocker.write_text("regular-file-blocks-mkdir", encoding="utf-8")
            fallback_store = OrchardWalStore(blocker / "nested.sqlite")
            fallback_vault = OrchardFeatVaultService(fallback_store)
            fb_snap = fallback_vault.bootstrap_contract()
            self.assertTrue(fb_snap.degraded_storage)
            self.assertEqual(fb_snap.storage_reason_code, "DEGRADED_STORAGE_FALLBACK")
            self.assertEqual(fb_snap.version, 1)

    def test_upgrade_and_rollback_invalidate_three_caches(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_inval_") as tmp_dir:
            store = OrchardWalStore(Path(tmp_dir) / "vault.sqlite")
            vault = OrchardFeatVaultService(store)
            snap = vault.bootstrap_contract()

            bridge = DewSchemaBridgeService()
            mux = StationOutageMuxService()
            audit = FrostFeatAuditService(store)

            # Populate all three downstream caches under epoch 1 config_hash.
            bridge.migrate_record(
                {"tick_id": "c1", "canopy_temp_c": 0.1, "dewpoint_temp_c": -1.5},
                schema_version="v3",
                config_hash=snap.config_hash,
            )
            mux.resolve_station(
                slope_id="east_ridge_apple_01",
                slope_elevation_m=1180.0,
                decision_ts_utc="2026-04-03T02:30:00Z",
                live_tower=None,
                contour_neighbors=[],
                baseline=None,
                config_hash=snap.config_hash,
            )
            audit.append_frame_record("f1", "east_ridge_apple_01", snap.config_hash, {"x": 1})
            audit.verify_chain(active_config_hash=snap.config_hash)

            self.assertGreaterEqual(schema_cache_stats()["cached_entries"], 1)
            self.assertGreaterEqual(station_cache_stats()["cached_entries"], 1)
            self.assertGreaterEqual(audit_cache_stats()["cached_entries"], 1)

            up = vault.upgrade_contract(
                expected_version=1,
                updates={"ood_energy_threshold": 5.0},
                change_note="tighten_ood",
            )
            self.assertEqual(
                set(up.invalidated_modules),
                {"dew_schema_bridge", "station_outage_mux", "frost_feat_audit"},
            )
            self.assertEqual(schema_cache_stats()["cached_entries"], 0)
            self.assertEqual(station_cache_stats()["cached_entries"], 0)
            self.assertEqual(audit_cache_stats()["cached_entries"], 0)
            self.assertEqual(schema_cache_stats()["active_config_hash"], up.new_config_hash)

            # Re-populate and test rollback invalidation.
            bridge.migrate_record(
                {"tick_id": "c2", "canopy_temp_c": 0.2, "dewpoint_temp_c": -1.4},
                schema_version="v3",
                config_hash=up.new_config_hash,
            )
            rb = vault.rollback_contract(expected_version=2, to_version=1, change_note="revert_ood")
            self.assertEqual(rb.new_version, 3)
            self.assertEqual(rb.active_contract.payload["ood_energy_threshold"], 6.5)
            self.assertEqual(schema_cache_stats()["cached_entries"], 0)

    def test_rollback_missing_version_raises_error(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_rb_") as tmp_dir:
            store = OrchardWalStore(Path(tmp_dir) / "vault.sqlite")
            vault = OrchardFeatVaultService(store)
            vault.bootstrap_contract()
            with self.assertRaises(RollbackTargetMissingError):
                vault.rollback_contract(expected_version=1, to_version=99)

    def test_bootstrap_is_idempotent_across_reopens(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_idem_") as tmp_dir:
            db_file = Path(tmp_dir) / "vault.sqlite"
            v1 = OrchardFeatVaultService(OrchardWalStore(db_file))
            s1 = v1.bootstrap_contract()
            v1.upgrade_contract(expected_version=1, updates={"calibration_temperature": 1.6})

            v2 = OrchardFeatVaultService(OrchardWalStore(db_file))
            s2 = v2.bootstrap_contract()
            self.assertEqual(s2.version, 2)
            self.assertNotEqual(s1.config_hash, s2.config_hash)

    def test_history_preserves_monotonic_epoch_trail(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_hist_") as tmp_dir:
            vault = OrchardFeatVaultService(OrchardWalStore(Path(tmp_dir) / "vault.sqlite"))
            vault.bootstrap_contract()
            vault.upgrade_contract(expected_version=1, updates={"active_schema": "v2"})
            vault.upgrade_contract(expected_version=2, updates={"active_schema": "v3"})
            history = vault.list_history()
            self.assertEqual([h.version for h in history], [1, 2, 3])

    def test_stale_rollback_rejected(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_stale_rb_") as tmp_dir:
            vault = OrchardFeatVaultService(OrchardWalStore(Path(tmp_dir) / "vault.sqlite"))
            vault.bootstrap_contract()
            vault.upgrade_contract(expected_version=1, updates={"frost_trigger_wet_bulb_c": 1.8})
            with self.assertRaises(StaleContractVersionError):
                vault.rollback_contract(expected_version=1, to_version=1)


if __name__ == "__main__":
    unittest.main()
