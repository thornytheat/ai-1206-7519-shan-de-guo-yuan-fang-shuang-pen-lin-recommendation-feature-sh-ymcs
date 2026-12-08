"""Unit tests for SHA-256 hash-chained feature provenance audit and atomic JSON export."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from orchard_mist_feats.frost_feat_audit import (
    FrostFeatAuditService,
    audit_cache_stats,
    invalidate_audit_cache,
)
from orchard_mist_feats.orchard_wal_db import OrchardWalStore


class TestFrostFeatAudit(unittest.TestCase):
    """Validates SHA-256 chain continuity, tamper detection, caching, and atomic export."""

    def test_hash_chain_links_sequentially_from_genesis(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_audit_") as tmp_dir:
            store = OrchardWalStore(Path(tmp_dir) / "audit.sqlite")
            audit = FrostFeatAuditService(store)
            e1 = audit.append_frame_record("f1", "slope_a", "hash1", {"temp": -0.5})
            e2 = audit.append_frame_record("f2", "slope_a", "hash1", {"temp": -1.1})
            self.assertEqual(e2.prev_hash, e1.entry_hash)

            rep = audit.verify_chain(active_config_hash="hash1")
            self.assertTrue(rep.chain_valid)
            self.assertEqual(rep.total_entries, 2)
            self.assertEqual(rep.head_hash, e2.entry_hash)

    def test_tampered_payload_breaks_hash_chain_verification(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_tamper_") as tmp_dir:
            store = OrchardWalStore(Path(tmp_dir) / "audit.sqlite")
            audit = FrostFeatAuditService(store)
            audit.append_frame_record("f1", "slope_a", "hash1", {"sprinkler": False})
            audit.append_frame_record("f2", "slope_a", "hash1", {"sprinkler": True})

            with store.immediate_tx() as conn:
                conn.execute(
                    "UPDATE provenance_chain_records SET payload_json = ? WHERE seq_no = 1",
                    (json.dumps({"sprinkler": True}),),
                )

            rep = audit.verify_chain(active_config_hash="hash1", use_cache=False)
            self.assertFalse(rep.chain_valid)
            self.assertEqual(rep.broken_seq_no, 1)

    def test_atomic_json_export_writes_verified_file_without_leftover_temps(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_export_") as tmp_dir:
            tmp_path = Path(tmp_dir)
            store = OrchardWalStore(tmp_path / "audit.sqlite")
            audit = FrostFeatAuditService(store)
            audit.append_frame_record("f1", "slope_b", "cfg-x", {"wet_bulb_c": -1.4})

            out_file = tmp_path / "exports" / "provenance.json"
            exp = audit.export_atomic_json(out_file, active_config_hash="cfg-x")
            self.assertTrue(out_file.is_file())
            self.assertEqual(exp.entry_count, 1)
            self.assertGreater(exp.bytes_written, 50)
            leftovers = [p for p in out_file.parent.iterdir() if p.name.endswith(".tmp")]
            self.assertEqual(leftovers, [])
            loaded = json.loads(out_file.read_text(encoding="utf-8"))
            self.assertTrue(loaded["chain_valid"])

    def test_config_hash_summary_cache_hit_and_invalidation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_acache_") as tmp_dir:
            invalidate_audit_cache("cfg-1")
            store = OrchardWalStore(Path(tmp_dir) / "audit.sqlite")
            audit = FrostFeatAuditService(store)
            audit.append_frame_record("f1", "slope_a", "cfg-1", {"ok": True})

            r1 = audit.verify_chain(active_config_hash="cfg-1")
            r2 = audit.verify_chain(active_config_hash="cfg-1")
            self.assertFalse(r1.cache_hit)
            self.assertTrue(r2.cache_hit)
            self.assertGreaterEqual(audit_cache_stats()["cached_entries"], 1)

            invalidate_audit_cache("cfg-2")
            r3 = audit.verify_chain(active_config_hash="cfg-2")
            self.assertFalse(r3.cache_hit)

    def test_empty_chain_reports_genesis_head(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_empty_audit_") as tmp_dir:
            store = OrchardWalStore(Path(tmp_dir) / "audit.sqlite")
            audit = FrostFeatAuditService(store)
            rep = audit.verify_chain(active_config_hash="cfg-0", use_cache=False)
            self.assertTrue(rep.chain_valid)
            self.assertEqual(rep.total_entries, 0)
            self.assertEqual(rep.head_hash, "0" * 64)

    def test_verify_chain_limit_returns_trailing_slice(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_limit_") as tmp_dir:
            store = OrchardWalStore(Path(tmp_dir) / "audit.sqlite")
            audit = FrostFeatAuditService(store)
            for idx in range(5):
                audit.append_frame_record(f"f{idx}", "slope_c", "cfg-lim", {"idx": idx})
            rep = audit.verify_chain(active_config_hash="cfg-lim", limit=2, use_cache=False)
            self.assertEqual(rep.total_entries, 5)
            self.assertEqual([e.frame_id for e in rep.entries], ["f3", "f4"])


if __name__ == "__main__":
    unittest.main()
