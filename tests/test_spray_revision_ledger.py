"""Tests for the spray recommendation revision ledger / backfill reconciliation subsystem.

Covers the task invariants:
* the generation entry no longer forks audit rows per re-run — one episode has one authoritative
  revision that scheduler read-back and the hash-chain audit agree on;
* different station sets between original frame and backfill produce precise slope-level deltas:
  cold overturns that demand a new spray are caught, source-only changes on stable slopes do not
  re-dispatch, uncovered slopes are carried forward, and coverage for unrelated slopes is ignored;
* concurrent/duplicate backfill retries with the same idempotency key take effect exactly once;
* stale requests carrying an old base revision are rejected and cannot overwrite the current revision;
* after contract upgrade/rollback, issued frames are still retrievable under their original contract
  version/config_hash/threshold 口径, and revision history is never rewritten.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from orchard_mist_feats.cli import run_cli
from orchard_mist_feats.orchard_feat_vault import OrchardFeatVaultService
from orchard_mist_feats.orchard_wal_db import OrchardWalStore
from orchard_mist_feats.pipeline import OrchardMistPipeline
from orchard_mist_feats.server import create_http_server
from orchard_mist_feats.spray_revision import (
    BackfillIdempotencyConflictError,
    EpisodeAlreadyIssuedError,
    EpisodeNotFoundError,
    RevisionConflictError,
    SprayRevisionLedgerService,
    evaluate_slope_recommendation,
)
from orchard_mist_feats.spray_revision_reconciler import (
    SprayRevisionReconciler as ReconcilerAlias,
)
from orchard_mist_feats.spray_revision_ledger import (
    SprayRevisionLedgerService as LedgerAlias,
)

EPISODE = "frost-night-2026-04-03"
DECISION_TS = "2026-04-03T02:30:00Z"

ORIGINAL_SLOPES = [
    {
        "slope_id": "ridge_a",
        "evidence_tier": "live_tower",
        "source_station_ids": ["ST-A-PRIMARY"],
        "wet_bulb_temp_c": 1.85,
        "canopy_temp_c": 3.2,
        "dewpoint_temp_c": 1.0,
        "calibrated_frost_prob": 0.08,
    },
    {
        "slope_id": "terrace_b",
        "evidence_tier": "live_tower",
        "source_station_ids": ["ST-B-PRIMARY"],
        "wet_bulb_temp_c": 0.75,
        "calibrated_frost_prob": 0.62,
    },
    {
        "slope_id": "pocket_c",
        "evidence_tier": "slope_baseline",
        "source_station_ids": ["baseline:pocket_c:02"],
        "wet_bulb_temp_c": -1.7,
        "calibrated_frost_prob": 0.88,
    },
]
ORIGINAL_COVERAGE = {
    "ST-A-PRIMARY": ["ridge_a"],
    "ST-B-PRIMARY": ["terrace_b"],
    "baseline:pocket_c:02": ["pocket_c"],
}

BACKFILL_SLOPES = [
    {
        "slope_id": "ridge_a",
        "evidence_tier": "contour_neighbor",
        "source_station_ids": ["ST-A-NEIGHBOR-COLD"],
        "wet_bulb_temp_c": -0.35,
        "canopy_temp_c": -0.6,
        "dewpoint_temp_c": -2.0,
        "calibrated_frost_prob": 0.71,
    },
    {
        "slope_id": "terrace_b",
        "evidence_tier": "contour_neighbor",
        "source_station_ids": ["ST-B-NEIGHBOR"],
        "wet_bulb_temp_c": 0.70,
        "calibrated_frost_prob": 0.60,
    },
    {
        "slope_id": "hollow_d",
        "evidence_tier": "contour_neighbor",
        "source_station_ids": ["ST-D-NEW"],
        "wet_bulb_temp_c": -0.9,
        "calibrated_frost_prob": 0.66,
    },
]
BACKFILL_COVERAGE = {
    "ST-A-NEIGHBOR-COLD": ["ridge_a"],
    "ST-B-NEIGHBOR": ["terrace_b"],
    "ST-D-NEW": ["hollow_d"],
    "ST-GATE-UNRELATED": ["outside_gate_slope_99"],
}


def build_ledger(tmp_dir: Path, name: str = "revision.sqlite") -> SprayRevisionLedgerService:
    """Create a store + ledger in a temp directory."""
    store = OrchardWalStore(tmp_dir / name)
    return SprayRevisionLedgerService(store)


class TestSprayRevisionReconciliation(unittest.TestCase):
    """Slope-level diff semantics, authoritative read-back, and audit agreement."""

    def test_original_issue_creates_one_revision_and_initial_dispatch(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_rev_") as tmp:
            ledger = build_ledger(Path(tmp))
            result = ledger.register_original(
                episode_id=EPISODE,
                decision_ts_utc=DECISION_TS,
                slopes=ORIGINAL_SLOPES,
                station_coverage=ORIGINAL_COVERAGE,
            )
            self.assertEqual(result.revision.revision_no, 1)
            self.assertEqual(result.revision.kind, "original")
            # ridge_a is warm/clear; terrace_b and pocket_c are already spraying.
            self.assertFalse(result.revision.recommendations["ridge_a"].recommended)
            self.assertTrue(result.revision.recommendations["terrace_b"].recommended)
            self.assertEqual(set(result.dispatch_slope_ids), {"terrace_b", "pocket_c"})
            self.assertTrue(result.audit_ref["seq_no"] >= 1)

            # Scheduler read-back is the same committed result.
            current = ledger.read_current_result(EPISODE)
            self.assertEqual(current.revision.revision_id, result.revision.revision_id)
            self.assertEqual(current.revision.result_digest, result.revision.result_digest)

            agreement = ledger.verify_audit_agreement(EPISODE)
            self.assertTrue(agreement.agreed, agreement.mismatches)
            self.assertTrue(agreement.chain_valid)

    def test_different_station_set_pinpoints_exactly_the_slopes_to_switch(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_diff_") as tmp:
            ledger = build_ledger(Path(tmp))
            ledger.register_original(
                episode_id=EPISODE,
                decision_ts_utc=DECISION_TS,
                slopes=ORIGINAL_SLOPES,
                station_coverage=ORIGINAL_COVERAGE,
            )

            backfill = ledger.submit_backfill(
                episode_id=EPISODE,
                backfill_id="BF-001",
                expected_revision_no=1,
                decision_ts_utc="2026-04-03T02:47:00Z",
                slopes=BACKFILL_SLOPES,
                station_coverage=BACKFILL_COVERAGE,
                stations=[
                    {"station_id": sid}
                    for sid in (
                        "ST-A-NEIGHBOR-COLD",
                        "ST-B-NEIGHBOR",
                        "ST-D-NEW",
                        "ST-GATE-UNRELATED",
                    )
                ],
            )

            self.assertEqual(backfill.revision.revision_no, 2)
            # Only ridge_a flips False->True (late cold neighbor overturns the warm judgment).
            self.assertEqual(backfill.changed_slope_ids, ("ridge_a",))
            self.assertEqual(backfill.added_slope_ids, ("hollow_d",))
            self.assertEqual(backfill.withdrawn_slope_ids, ())
            # Dispatch delta contains exactly the newly-cold ridge and the new hollow slope.
            self.assertEqual(set(backfill.dispatch_slope_ids), {"ridge_a", "hollow_d"})
            self.assertEqual(
                {c.action for c in backfill.dispatch_plan if c.slope_id == "ridge_a"},
                {"START_SPRAY"},
            )
            self.assertEqual(
                {c.action for c in backfill.dispatch_plan if c.slope_id == "hollow_d"},
                {"START_SPRAY"},
            )

            diffs = {d.slope_id: d for d in backfill.diffs}
            self.assertEqual(diffs["ridge_a"].change_type, "RECOMMENDATION_ADDED")
            self.assertEqual(diffs["ridge_a"].dispatch_action, "START_SPRAY")
            self.assertEqual(diffs["ridge_a"].reason_code, "LATE_NEIGHBOR_DATA_COLDER_OVERTURN")
            self.assertTrue(diffs["ridge_a"].source_changed)

            # terrace_b keeps spraying under the new neighbor station: stable => NO re-dispatch.
            self.assertEqual(diffs["terrace_b"].change_type, "RECOMMENDATION_STABLE_SPRAY")
            self.assertEqual(diffs["terrace_b"].dispatch_action, "NO_DISPATCH")
            self.assertEqual(diffs["terrace_b"].reason_code, "STATION_SOURCE_CHANGED_RECOMMENDATION_STABLE")
            self.assertTrue(diffs["terrace_b"].source_changed)
            self.assertNotIn("terrace_b", backfill.dispatch_slope_ids)

            # pocket_c was not covered by the backfill: carried forward, no duplicate command.
            self.assertEqual(diffs["pocket_c"].change_type, "SLOPE_CARRIED_FORWARD")
            self.assertEqual(diffs["pocket_c"].dispatch_action, "NO_DISPATCH")
            self.assertNotIn("pocket_c", backfill.dispatch_slope_ids)

            # Coverage pointing at a slope outside the episode never creates a recommendation.
            self.assertEqual(backfill.coverage_unmatched_slope_ids, ("outside_gate_slope_99",))
            self.assertNotIn("outside_gate_slope_99", backfill.revision.recommendations)

            # Station-set diff records the wholesale station replacement.
            sd = backfill.station_diff
            self.assertIn("ST-A-NEIGHBOR-COLD", sd.added_station_ids)
            self.assertIn("ST-GATE-UNRELATED", sd.added_station_ids)
            self.assertIn("ST-A-PRIMARY", sd.removed_station_ids)
            self.assertIn("baseline:pocket_c:02", sd.removed_station_ids)
            self.assertEqual(sd.retained_station_ids, ())

            # Scheduler read-back now serves revision 2 and agrees with the audit chain.
            current = ledger.read_current_result(EPISODE)
            self.assertEqual(current.revision.revision_no, 2)
            self.assertTrue(current.revision.recommendations["ridge_a"].recommended)
            self.assertTrue(current.revision.recommendations["hollow_d"].recommended)
            self.assertTrue(current.revision.recommendations["pocket_c"].recommended)
            agreement = ledger.verify_audit_agreement(EPISODE)
            self.assertTrue(agreement.agreed, agreement.mismatches)
            self.assertEqual(agreement.revisions_checked, 2)

            state = {s["slope_id"]: s for s in ledger.read_dispatch_state(EPISODE)}
            self.assertEqual(state["ridge_a"]["effective_state"], "SPRAYING")
            self.assertEqual(state["terrace_b"]["latest_action"], "START_SPRAY")  # original command
            self.assertEqual(state["hollow_d"]["latest_action"], "START_SPRAY")

    def test_warm_backfill_can_withdraw_an_existing_spray(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_withdraw_") as tmp:
            ledger = build_ledger(Path(tmp))
            ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES, station_coverage=ORIGINAL_COVERAGE)
            cold = ledger.submit_backfill(
                EPISODE, "BF-cold", [BACKFILL_SLOPES[0]],
                expected_revision_no=1, station_coverage=BACKFILL_COVERAGE,
            )
            self.assertEqual(cold.dispatch_slope_ids, ("ridge_a",))

            warm = ledger.submit_backfill(
                EPISODE,
                "BF-warm",
                [
                    {
                        "slope_id": "ridge_a",
                        "source_station_ids": ["ST-A-WARM"],
                        "wet_bulb_temp_c": 2.2,
                        "calibrated_frost_prob": 0.05,
                    }
                ],
                expected_revision_no=2,
            )
            self.assertEqual(warm.changed_slope_ids, ("ridge_a",))
            self.assertEqual(warm.withdrawn_slope_ids, ("ridge_a",))
            command = warm.dispatch_plan[0]
            self.assertEqual(command.action, "STOP_SPRAY")
            self.assertEqual(command.reason_code, "LATE_NEIGHBOR_DATA_WARMER_CLEAR")

            state = {s["slope_id"]: s for s in ledger.read_dispatch_state(EPISODE)}
            self.assertEqual(state["ridge_a"]["effective_state"], "STOPPED")
            self.assertEqual(state["ridge_a"]["latest_action"], "STOP_SPRAY")
            self.assertTrue(ledger.verify_audit_agreement(EPISODE).agreed)

    def test_pure_rule_matches_pipeline_threshold(self) -> None:
        cold = evaluate_slope_recommendation(wet_bulb_temp_c=1.2)
        self.assertTrue(cold.recommended)  # boundary inclusive (<= trigger)
        warm = evaluate_slope_recommendation(wet_bulb_temp_c=1.2001)
        self.assertFalse(warm.recommended)
        prob_only = evaluate_slope_recommendation(
            canopy_temp_c=0.5, dewpoint_temp_c=-1.0, net_radiation_wm2=-60.0
        )
        # Derived wet bulb for mild readings stays above trigger; probability path is available.
        self.assertIsNotNone(prob_only.wet_bulb_temp_c)


class TestBackfillIdempotencyAndConcurrency(unittest.TestCase):
    """Exactly-once effect for sequential retries and concurrent duplicate submissions."""

    def test_sequential_retry_replays_same_revision_and_audit_link(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_idem_") as tmp:
            ledger = build_ledger(Path(tmp))
            ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES, station_coverage=ORIGINAL_COVERAGE)

            first = ledger.submit_backfill(
                EPISODE, "BF-DUP", BACKFILL_SLOPES,
                expected_revision_no=1, station_coverage=BACKFILL_COVERAGE,
            )
            retry = ledger.submit_backfill(
                EPISODE, "BF-DUP", BACKFILL_SLOPES,
                expected_revision_no=1,  # same stale base is fine for a keyed retry
                station_coverage=BACKFILL_COVERAGE,
            )
            self.assertFalse(first.idempotent_replay)
            self.assertTrue(retry.idempotent_replay)
            self.assertEqual(retry.revision.revision_no, first.revision.revision_no)
            self.assertEqual(retry.audit_ref["seq_no"], first.audit_ref["seq_no"])
            self.assertEqual(retry.revision.result_digest, first.revision.result_digest)

            with ledger.store.read_session() as conn:
                rev_count = conn.execute(
                    "SELECT COUNT(*) AS c FROM spray_episode_revisions WHERE episode_id=?",
                    (EPISODE,),
                ).fetchone()["c"]
                audit_count = conn.execute(
                    "SELECT COUNT(*) AS c FROM provenance_chain_records"
                ).fetchone()["c"]
                idem_count = conn.execute(
                    "SELECT COUNT(*) AS c FROM spray_revision_idempotency WHERE idempotency_key='BF-DUP'"
                ).fetchone()["c"]
            self.assertEqual(rev_count, 2)  # original + one backfill
            self.assertEqual(audit_count, 2)
            self.assertEqual(idem_count, 1)

    def test_concurrent_identical_retries_take_effect_once(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_conc_") as tmp:
            db_path = Path(tmp) / "conc.sqlite"
            store = OrchardWalStore(db_path)
            ledger = SprayRevisionLedgerService(store)
            ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES, station_coverage=ORIGINAL_COVERAGE)

            barrier = threading.Barrier(8)
            results: list = []
            errors: list[BaseException] = []

            def worker() -> None:
                barrier.wait()
                try:
                    results.append(
                        ledger.submit_backfill(
                            EPISODE,
                            "BF-CONCURRENT",
                            BACKFILL_SLOPES,
                            expected_revision_no=1,
                            station_coverage=BACKFILL_COVERAGE,
                        )
                    )
                except BaseException as exc:  # noqa: BLE001 - collect any thread failure
                    errors.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)

            self.assertEqual(errors, [], errors)
            self.assertEqual(len(results), 8)
            self.assertEqual({r.revision.revision_no for r in results}, {2})
            self.assertEqual({r.audit_ref["seq_no"] for r in results}, {2})
            self.assertEqual(len({r.revision.result_digest for r in results}), 1)
            # Exactly one caller performed the real commit; the rest replayed.
            self.assertEqual(sum(1 for r in results if not r.idempotent_replay), 1)
            self.assertEqual(sum(1 for r in results if r.idempotent_replay), 7)

            with store.read_session() as conn:
                rev_rows = conn.execute(
                    "SELECT revision_no FROM spray_episode_revisions WHERE episode_id=? ORDER BY revision_no",
                    (EPISODE,),
                ).fetchall()
                idem_rows = conn.execute(
                    "SELECT revision_no FROM spray_revision_idempotency WHERE idempotency_key='BF-CONCURRENT'"
                ).fetchall()
                audit_rows = conn.execute(
                    "SELECT frame_id FROM provenance_chain_records ORDER BY seq_no"
                ).fetchall()
                cmd_count = conn.execute(
                    "SELECT COUNT(*) AS c FROM spray_dispatch_commands WHERE revision_no=2"
                ).fetchone()["c"]
            self.assertEqual([r["revision_no"] for r in rev_rows], [1, 2])
            self.assertEqual([r["revision_no"] for r in idem_rows], [2])
            self.assertEqual(
                [r["frame_id"] for r in audit_rows],
                [f"{EPISODE}:rev1", f"{EPISODE}:rev2"],
            )
            # ridge_a START + hollow_d START for rev2 (terrace_b/pocket_c emit nothing).
            self.assertEqual(cmd_count, 2)
            agreement = ledger.verify_audit_agreement(EPISODE)
            self.assertTrue(agreement.agreed, agreement.mismatches)

    def test_same_key_different_payload_is_conflict(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_keyconf_") as tmp:
            ledger = build_ledger(Path(tmp))
            ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES)
            ledger.submit_backfill(EPISODE, "BF-KEY", BACKFILL_SLOPES, expected_revision_no=1)
            with self.assertRaises(BackfillIdempotencyConflictError) as ctx:
                ledger.submit_backfill(
                    EPISODE,
                    "BF-KEY",
                    [{"slope_id": "ridge_a", "recommended": False}],
                    expected_revision_no=2,
                )
            self.assertEqual(ctx.exception.code, "BACKFILL_IDEMPOTENCY_KEY_MISMATCH")
            self.assertEqual(len(ledger.list_revisions(EPISODE)), 2)

    def test_duplicate_original_entry_replays_instead_of_adding_audit(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_origidem_") as tmp:
            ledger = build_ledger(Path(tmp))
            first = ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES, station_coverage=ORIGINAL_COVERAGE)
            second = ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES, station_coverage=ORIGINAL_COVERAGE)
            self.assertTrue(second.idempotent_replay)
            self.assertEqual(second.audit_ref["seq_no"], first.audit_ref["seq_no"])
            with ledger.store.read_session() as conn:
                total = conn.execute("SELECT COUNT(*) AS c FROM provenance_chain_records").fetchone()["c"]
            self.assertEqual(total, 1)

            # Reusing the deterministic original key with a different payload is an idempotency
            # conflict (the issued original is immutable; changes must arrive as backfills).
            with self.assertRaises(BackfillIdempotencyConflictError):
                ledger.register_original(
                    EPISODE,
                    [{"slope_id": "ridge_a", "recommended": True}],
                )

            # A fresh explicit key for a second original attempt hits the episode-issued guard.
            with self.assertRaises(EpisodeAlreadyIssuedError):
                ledger.register_original(
                    EPISODE,
                    [{"slope_id": "ridge_a", "recommended": True}],
                    idempotency_key="original-attempt-2",
                )
            self.assertEqual(len(ledger.list_revisions(EPISODE)), 1)


    def test_audit_summary_cache_is_invalidated_after_revision_append(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_auditcache_") as tmp:
            ledger = build_ledger(Path(tmp))
            ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES)
            # Populate the audit chain summary cache BEFORE the backfill appends in-tx.
            cached_report = ledger.audit.verify_chain(active_config_hash="bootstrap")
            self.assertEqual(cached_report.total_entries, 1)
            self.assertTrue(cached_report.cache_hit is False)
            ledger.audit.verify_chain(active_config_hash="bootstrap")  # warm cache

            ledger.submit_backfill(EPISODE, "BF-CACHE", BACKFILL_SLOPES, expected_revision_no=1)

            # The next cached read must observe the atomically appended revision link.
            fresh = ledger.audit.verify_chain(active_config_hash="bootstrap")
            self.assertEqual(fresh.total_entries, 2)
            self.assertTrue(fresh.chain_valid)


class TestStaleRevisionGuardAndPersistence(unittest.TestCase):
    """Optimistic revision locking and durable reopen read-back."""

    def test_stale_backfill_cannot_overwrite_current_revision(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_stalerev_") as tmp:
            ledger = build_ledger(Path(tmp))
            ledger.register_original(EPISODE, slopes=ORIGINAL_SLOPES)
            ledger.submit_backfill(EPISODE, "BF-1", BACKFILL_SLOPES, expected_revision_no=1)
            ledger.submit_backfill(
                EPISODE,
                "BF-2",
                [{"slope_id": "ridge_a", "wet_bulb_temp_c": -0.1, "source_station_ids": ["X"]}],
                expected_revision_no=2,
            )
            self.assertEqual(ledger.read_current_result(EPISODE).revision.revision_no, 3)

            with self.assertRaises(RevisionConflictError) as ctx:
                ledger.submit_backfill(
                    EPISODE,
                    "BF-OLD-REQUEST",
                    [{"slope_id": "ridge_a", "recommended": True}],
                    expected_revision_no=1,  # old request based on the original frame
                )
            self.assertEqual(ctx.exception.code, "STALE_REVISION")
            self.assertEqual(ctx.exception.expected_revision_no, 1)
            self.assertEqual(ctx.exception.actual_revision_no, 3)
            # Current pointer and trail untouched by the rejected request.
            self.assertEqual(ledger.read_current_result(EPISODE).revision.revision_no, 3)
            self.assertEqual(len(ledger.list_revisions(EPISODE)), 3)

    def test_backfill_for_unknown_episode_raises_not_found(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_noep_") as tmp:
            ledger = build_ledger(Path(tmp))
            with self.assertRaises(EpisodeNotFoundError):
                ledger.submit_backfill("ghost-episode", "BF-x", [{"slope_id": "s", "recommended": True}])
            with self.assertRaises(EpisodeNotFoundError):
                ledger.read_current_result("ghost-episode")

    def test_ledger_survives_service_reopen_and_agrees_with_audit(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_reopen_") as tmp:
            db_path = Path(tmp) / "persist.sqlite"
            ledger1 = SprayRevisionLedgerService(OrchardWalStore(db_path))
            ledger1.register_original(EPISODE, slopes=ORIGINAL_SLOPES, station_coverage=ORIGINAL_COVERAGE)
            ledger1.submit_backfill(EPISODE, "BF-1", BACKFILL_SLOPES, expected_revision_no=1,
                                   station_coverage=BACKFILL_COVERAGE)

            ledger2 = SprayRevisionLedgerService(OrchardWalStore(db_path))
            current = ledger2.read_current_result(EPISODE)
            self.assertEqual(current.revision.revision_no, 2)
            self.assertEqual(set(current.dispatch_slope_ids), {"ridge_a", "hollow_d"})
            agreement = ledger2.verify_audit_agreement(EPISODE)
            self.assertTrue(agreement.agreed, agreement.mismatches)
            frame = ledger2.get_issued_frame(f"{EPISODE}:rev1")
            self.assertEqual(frame["revision"]["revision_no"], 1)
            self.assertIsNotNone(frame["audit_entry"])


class TestContractRollbackHistoricalFidelity(unittest.TestCase):
    """Issued frames keep their original contract 口径 after upgrade/rollback."""

    def test_revisions_freeze_contract_and_rollback_does_not_rewrite_history(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_rollback_rev_") as tmp:
            store = OrchardWalStore(Path(tmp) / "contract-rev.sqlite")
            vault = OrchardFeatVaultService(store)
            snap_v1 = vault.bootstrap_contract()
            self.assertEqual(snap_v1.version, 1)
            hash_v1 = snap_v1.config_hash
            self.assertEqual(snap_v1.payload["frost_trigger_wet_bulb_c"], 1.2)

            ledger = SprayRevisionLedgerService(store, contract_provider=vault.get_active_contract)

            # Original frame under contract v1 (trigger 1.2): wb=1.5 is clear.
            ledger.register_original(
                EPISODE,
                slopes=[
                    {"slope_id": "ridge_a", "wet_bulb_temp_c": 1.5, "calibrated_frost_prob": 0.1,
                     "source_station_ids": ["ST-A"]}
                ],
            )

            # Upgrade raises the wet-bulb trigger to 1.8: the same evidence now triggers spray.
            upgraded = vault.upgrade_contract(
                expected_version=1,
                updates={"frost_trigger_wet_bulb_c": 1.8},
                change_note="early_budbreak",
            )
            hash_v2 = upgraded.new_config_hash
            self.assertEqual(upgraded.new_version, 2)

            bf_under_v2 = ledger.submit_backfill(
                EPISODE,
                "BF-UNDER-V2",
                expected_revision_no=1,
                slopes=[
                    {"slope_id": "ridge_a", "wet_bulb_temp_c": 1.5, "calibrated_frost_prob": 0.1,
                     "source_station_ids": ["ST-A-NEW"]}
                ],
            )
            self.assertEqual(bf_under_v2.revision.contract_ref.version, 2)
            self.assertEqual(bf_under_v2.revision.contract_ref.config_hash, hash_v2)
            self.assertTrue(bf_under_v2.revision.recommendations["ridge_a"].recommended)
            self.assertEqual(bf_under_v2.dispatch_slope_ids, ("ridge_a",))

            # Roll back the active contract to epoch 1's parameters (as a new monotonic epoch v3).
            rolled_back = vault.rollback_contract(
                expected_version=2, to_version=1, change_note="revert_trigger",
            )
            hash_v3 = rolled_back.new_config_hash
            self.assertEqual(rolled_back.new_version, 3)
            self.assertEqual(rolled_back.active_contract.payload["frost_trigger_wet_bulb_c"], 1.2)
            self.assertNotEqual(hash_v3, hash_v1)  # rollback mints a new epoch/hash

            # The issued original frame is still queryable under the ORIGINAL v1 口径.
            rev1 = ledger.get_revision(EPISODE, 1)
            self.assertEqual(rev1.contract_ref.version, 1)
            self.assertEqual(rev1.contract_ref.config_hash, hash_v1)
            self.assertEqual(rev1.contract_ref.thresholds["frost_trigger_wet_bulb_c"], 1.2)
            self.assertFalse(rev1.recommendations["ridge_a"].recommended)
            frame1 = ledger.get_issued_frame(f"{EPISODE}:rev1")
            self.assertEqual(frame1["audit_entry"]["config_hash"], hash_v1)
            self.assertEqual(frame1["audit_entry"]["payload"]["contract_version"], 1)

            # Revision 2 remains frozen under v2 / trigger 1.8 even though active is now v3.
            rev2 = ledger.get_revision(EPISODE, 2)
            self.assertEqual(rev2.contract_ref.version, 2)
            self.assertEqual(rev2.contract_ref.config_hash, hash_v2)
            self.assertEqual(rev2.contract_ref.thresholds["frost_trigger_wet_bulb_c"], 1.8)
            self.assertTrue(rev2.recommendations["ridge_a"].recommended)
            frame2 = ledger.get_issued_frame(f"{EPISODE}:rev2")
            self.assertEqual(frame2["audit_entry"]["config_hash"], hash_v2)

            # Contract rollback does not move the recommendation pointer: rev2 stays current.
            current = ledger.read_current_result(EPISODE)
            self.assertEqual(current.revision.revision_no, 2)
            self.assertEqual(current.revision.contract_ref.version, 2)

            # A fresh backfill after rollback is evaluated under the active v3 (restored 1.2) 口径:
            # the same wb=1.5 is clear again and withdraws the rev2 spray.
            bf_under_v3 = ledger.submit_backfill(
                EPISODE,
                "BF-UNDER-V3",
                expected_revision_no=2,
                slopes=[
                    {"slope_id": "ridge_a", "wet_bulb_temp_c": 1.5, "calibrated_frost_prob": 0.1,
                     "source_station_ids": ["ST-A-AFTER-RB"]}
                ],
            )
            self.assertEqual(bf_under_v3.revision.contract_ref.version, 3)
            self.assertEqual(bf_under_v3.revision.contract_ref.config_hash, hash_v3)
            self.assertFalse(bf_under_v3.revision.recommendations["ridge_a"].recommended)
            self.assertEqual(bf_under_v3.withdrawn_slope_ids, ("ridge_a",))
            self.assertEqual(bf_under_v3.dispatch_plan[0].action, "STOP_SPRAY")

            # Full history is intact and every revision still agrees with the audit chain.
            self.assertEqual([r.revision_no for r in ledger.list_revisions(EPISODE)], [1, 2, 3])
            agreement = ledger.verify_audit_agreement(EPISODE)
            self.assertTrue(agreement.agreed, agreement.mismatches)
            chain = ledger.audit.verify_chain(use_cache=False)
            self.assertTrue(chain.chain_valid)
            self.assertEqual(chain.total_entries, 3)


class TestRevisionHttpAndCli(unittest.TestCase):
    """HTTP API and CLI expose the same idempotent revision semantics."""

    def test_http_revision_endpoints_and_conflict_mapping(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_rev_http_") as tmp:
            pipe = OrchardMistPipeline(db_path=Path(tmp) / "rev-http.sqlite")
            srv = create_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                issue_body = json.dumps(
                    {"episode_id": EPISODE, "decision_ts_utc": DECISION_TS,
                     "slopes": ORIGINAL_SLOPES, "station_coverage": ORIGINAL_COVERAGE}
                ).encode("utf-8")
                req = urllib.request.Request(
                    f"{base}/api/v1/revision/issue", data=issue_body,
                    headers={"Content-Type": "application/json"}, method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    issued = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(issued["ok"])
                self.assertEqual(issued["result"]["revision_no"], 1)

                bf_body = json.dumps(
                    {"episode_id": EPISODE, "backfill_id": "BF-HTTP-1",
                     "expected_revision_no": 1, "slopes": BACKFILL_SLOPES,
                     "station_coverage": BACKFILL_COVERAGE}
                ).encode("utf-8")
                bf_req = urllib.request.Request(
                    f"{base}/api/v1/revision/backfill", data=bf_body,
                    headers={"Content-Type": "application/json"}, method="POST",
                )
                with urllib.request.urlopen(bf_req, timeout=5) as resp:
                    bf = json.loads(resp.read().decode("utf-8"))
                # Commands are emitted in slope-id sorted order.
                self.assertEqual(bf["result"]["dispatch_slope_ids"], ["hollow_d", "ridge_a"])

                # Retry over HTTP returns the same revision with replay flag.
                with urllib.request.urlopen(bf_req, timeout=5) as resp:
                    retry = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(retry["result"]["idempotent_replay"])
                self.assertEqual(retry["result"]["revision_no"], 2)

                with urllib.request.urlopen(
                    f"{base}/api/v1/revision/current?episode_id={EPISODE}", timeout=5
                ) as resp:
                    current = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(current["result"]["revision_no"], 2)
                self.assertEqual(
                    current["result"]["result_digest"], bf["result"]["result_digest"]
                )

                with urllib.request.urlopen(
                    f"{base}/api/v1/revision/history?episode_id={EPISODE}", timeout=5
                ) as resp:
                    history = json.loads(resp.read().decode("utf-8"))
                self.assertEqual([r["revision_no"] for r in history["revisions"]], [1, 2])

                with urllib.request.urlopen(
                    f"{base}/api/v1/revision/dispatch?episode_id={EPISODE}", timeout=5
                ) as resp:
                    dispatch = json.loads(resp.read().decode("utf-8"))
                slope_states = {s["slope_id"]: s["effective_state"] for s in dispatch["dispatch_state"]}
                self.assertEqual(slope_states["ridge_a"], "SPRAYING")

                agree_req = urllib.request.Request(
                    f"{base}/api/v1/revision/agreement",
                    data=json.dumps({"episode_id": EPISODE}).encode("utf-8"),
                    headers={"Content-Type": "application/json"}, method="POST",
                )
                with urllib.request.urlopen(agree_req, timeout=5) as resp:
                    agreement = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(agreement["agreement"]["agreed"])

                # Stale revision request maps to HTTP 409.
                stale_body = json.dumps(
                    {"episode_id": EPISODE, "backfill_id": "BF-STALE",
                     "expected_revision_no": 1,
                     "slopes": [{"slope_id": "ridge_a", "recommended": True}]}
                ).encode("utf-8")
                stale_req = urllib.request.Request(
                    f"{base}/api/v1/revision/backfill", data=stale_body,
                    headers={"Content-Type": "application/json"}, method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(stale_req, timeout=5)
                self.assertEqual(ctx.exception.code, 409)
                conflict_body = json.loads(ctx.exception.read().decode("utf-8"))
                self.assertEqual(conflict_body["error_code"], "STALE_REVISION")

                # Unknown episode read maps to 404.
                with self.assertRaises(urllib.error.HTTPError) as ctx404:
                    urllib.request.urlopen(
                        f"{base}/api/v1/revision/current?episode_id=missing", timeout=5
                    )
                self.assertEqual(ctx404.exception.code, 404)

                # Routes catalog advertises the new endpoints.
                with urllib.request.urlopen(f"{base}/routes", timeout=5) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/v1/revision/backfill", paths)
                self.assertIn("/api/v1/revision/current", paths)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_cli_revision_demo_and_scenario_replay(self) -> None:
        sample = Path(__file__).resolve().parents[1] / "sample_data" / "spray_revision_scenario.json"
        with tempfile.TemporaryDirectory(prefix="orchard_rev_cli_") as tmp:
            db = str(Path(tmp) / "cli-rev.sqlite")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = run_cli(["--db-path", db, "revision-demo"])
            self.assertEqual(rc, 0)
            demo = json.loads(buf.getvalue())
            self.assertEqual(demo["mode"], "revision_scenario")
            self.assertTrue(demo["agreement"]["agreed"])
            self.assertEqual(demo["current"]["dispatch_slope_ids"],
                             ["east_ridge_apple_01", "north_frost_hollow_04"])
            self.assertEqual(demo["current"]["changed_slope_ids"], ["east_ridge_apple_01"])

            # Running the bundled scenario through the explicit CLI action replays everything.
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = run_cli([
                    "--db-path", db, "revision", "--action", "scenario", "--input", str(sample),
                ])
            self.assertEqual(rc2, 0)
            replay = json.loads(buf2.getvalue())
            self.assertTrue(replay["original"]["idempotent_replay"])
            self.assertTrue(all(b["idempotent_replay"] for b in replay["backfills"]))
            self.assertEqual(replay["audit_entries_total"], 2)

            # Scheduler read action via CLI.
            buf3 = io.StringIO()
            with contextlib.redirect_stdout(buf3):
                rc3 = run_cli([
                    "--db-path", db, "revision", "--action", "current",
                    "--episode-id", "frost-night-2026-04-03",
                ])
            self.assertEqual(rc3, 0)
            current = json.loads(buf3.getvalue())
            self.assertEqual(current["result"]["revision_no"], 2)

    def test_http_backfill_alias_and_cli_backfill_shortcut(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_alias_") as tmp:
            pipe = OrchardMistPipeline(db_path=Path(tmp) / "alias.sqlite")
            srv = create_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                issue = urllib.request.Request(
                    f"{base}/api/v1/recommendations/issue",
                    data=json.dumps({"episode_id": "alias-ep", "slopes": [
                        {"slope_id": "s1", "wet_bulb_temp_c": 2.0, "source_station_ids": ["ST1"]}
                    ]}).encode("utf-8"),
                    headers={"Content-Type": "application/json"}, method="POST",
                )
                with urllib.request.urlopen(issue, timeout=5) as resp:
                    self.assertEqual(json.loads(resp.read())["result"]["revision_no"], 1)

                alias_bf = urllib.request.Request(
                    f"{base}/api/v1/backfill",
                    data=json.dumps({"episode_id": "alias-ep", "backfill_id": "BF-ALIAS",
                                     "expected_revision_no": 1,
                                     "slopes": [{"slope_id": "s1", "wet_bulb_temp_c": -0.6,
                                                 "calibrated_frost_prob": 0.7,
                                                 "source_station_ids": ["ST2"]}]}).encode("utf-8"),
                    headers={"Content-Type": "application/json"}, method="POST",
                )
                with urllib.request.urlopen(alias_bf, timeout=5) as resp:
                    body = json.loads(resp.read())
                self.assertEqual(body["result"]["revision_no"], 2)
                self.assertEqual(body["result"]["dispatch_slope_ids"], ["s1"])

                with urllib.request.urlopen(
                    f"{base}/api/v1/recommendations/current?episode_id=alias-ep", timeout=5
                ) as resp:
                    current = json.loads(resp.read())
                self.assertEqual(current["result"]["revision_no"], 2)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

            # Top-level `backfill` CLI shortcut against a fresh DB.
            db = str(Path(tmp) / "cli-alias.sqlite")
            issue_req = Path(tmp) / "issue.json"
            issue_req.write_text(json.dumps({"episode_id": "cli-alias", "slopes": [
                {"slope_id": "s1", "wet_bulb_temp_c": -1.0, "calibrated_frost_prob": 0.8}]}),
                encoding="utf-8")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = run_cli(["--db-path", db, "revision", "--action", "issue", "--input", str(issue_req)])
            self.assertEqual(rc, 0)
            bf_req = Path(tmp) / "bf.json"
            bf_req.write_text(json.dumps({"episode_id": "cli-alias", "backfill_id": "BF-CLI",
                                          "expected_revision_no": 1,
                                          "slopes": [{"slope_id": "s1", "wet_bulb_temp_c": 2.5}]}),
                              encoding="utf-8")
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = run_cli(["--db-path", db, "backfill", "--input", str(bf_req)])
            self.assertEqual(rc2, 0)
            out = json.loads(buf2.getvalue())
            self.assertEqual(out["result"]["withdrawn_slope_ids"], ["s1"])


class TestImportAliases(unittest.TestCase):
    """Alternative module/class names all resolve to the same ledger implementation."""

    def test_alias_modules_share_implementation(self) -> None:
        self.assertIs(ReconcilerAlias, SprayRevisionLedgerService)
        self.assertIs(LedgerAlias, SprayRevisionLedgerService)
        from orchard_mist_feats.backfill_revision import BackfillReconciler
        from orchard_mist_feats.spray_revision import SprayRevisionReconciler

        self.assertIs(BackfillReconciler, SprayRevisionLedgerService)
        self.assertIs(SprayRevisionReconciler, SprayRevisionLedgerService)


if __name__ == "__main__":
    unittest.main()
