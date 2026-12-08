"""Command-line interface for orchard_mist_feats returning structured JSON."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .orchard_feat_vault import RollbackTargetMissingError, StaleContractVersionError
from .pipeline import OrchardMistPipeline
from .spray_revision import (
    BackfillIdempotencyConflictError,
    EpisodeAlreadyIssuedError,
    EpisodeNotFoundError,
    RevisionConflictError,
)


def build_parser() -> argparse.ArgumentParser:
    """Construct argparse parser supporting demo, degraded, featurize, contract, and probe."""
    parser = argparse.ArgumentParser(
        prog="orchard_mist_feats.cli",
        description="Mountain orchard anti-frost feature versioning and outage fallback CLI",
    )
    parser.add_argument(
        "--db-path",
        default=None,
        help="Optional SQLite WAL database file path",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run nominal multi-generation orchard microclimate demo")
    sub.add_parser("degraded", help="Run outage, OOD spike, and unwritable storage fallback demo")

    feat_p = sub.add_parser("featurize", help="Featurize an orchard slope microclimate JSON payload")
    feat_p.add_argument("--input", required=False, help="Path to JSON input payload")

    contract_p = sub.add_parser("contract", help="Inspect, upgrade, or roll back active feature contract")
    contract_p.add_argument("--action", choices=["status", "upgrade", "rollback"], default="status")
    contract_p.add_argument("--expected-version", type=int, default=1)
    contract_p.add_argument("--target-schema", default="v3")
    contract_p.add_argument("--to-version", type=int, default=1)
    contract_p.add_argument("--frost-trigger-c", type=float, default=None)
    contract_p.add_argument("--note", default="cli_transition")

    probe_p = sub.add_parser("probe", help="Run offline drift and frost-alert calibration probe")
    probe_p.add_argument("--input", required=False, help="Path to drift/slice evaluation JSON")

    rev_p = sub.add_parser(
        "revision",
        help="Issue original spray frames, submit idempotent backfills, or read revision state",
    )
    rev_p.add_argument(
        "--action",
        choices=["scenario", "issue", "backfill", "current", "history", "detail", "dispatch", "agreement"],
        default="scenario",
    )
    rev_p.add_argument("--input", required=False, help="Path to revision request/scenario JSON")
    rev_p.add_argument("--episode-id", default=None, help="Episode id for read actions")
    rev_p.add_argument("--backfill-id", default=None, help="Backfill idempotency key for backfill action")
    rev_p.add_argument("--expected-revision", type=int, default=None, help="Optimistic base revision no")
    rev_p.add_argument("--revision-no", type=int, default=None, help="Specific revision to fetch")

    sub.add_parser("revision-demo", help="Run the bundled station-difference backfill reconciliation scenario")

    backfill_p = sub.add_parser("backfill", help="Submit one idempotent spray-recommendation backfill from JSON")
    backfill_p.add_argument("--input", required=True, help="Path to backfill request JSON")
    backfill_p.add_argument("--expected-revision", type=int, default=None)
    return parser


def _load_payload(input_path: str | None, default_rel: str) -> dict[str, Any]:
    root = Path(__file__).resolve().parents[2]
    target = Path(input_path) if input_path else (root / default_rel)
    return json.loads(target.read_text(encoding="utf-8"))


def run_cli(argv: Sequence[str] | None = None) -> int:
    """Execute CLI subcommand and emit JSON payload to stdout."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    pipe = OrchardMistPipeline(db_path=args.db_path)

    if args.command == "demo":
        out = pipe.run_demo()
    elif args.command == "degraded":
        out = pipe.run_degraded()
    elif args.command == "featurize":
        payload = _load_payload(args.input, "sample_data/mixed_microclimate_stream.json")
        out = pipe.featurize_slope_stream(payload)
    elif args.command == "contract":
        if args.action == "status":
            snap = pipe.feat_vault.get_active_contract()
            out = {
                "active_contract": snap.to_dict(),
                "history_count": len(pipe.feat_vault.list_history()),
            }
        elif args.action == "upgrade":
            updates: dict[str, Any] = {"active_schema": args.target_schema}
            if args.frost_trigger_c is not None:
                updates["frost_trigger_wet_bulb_c"] = args.frost_trigger_c
            try:
                res = pipe.feat_vault.upgrade_contract(
                    expected_version=args.expected_version,
                    updates=updates,
                    change_note=args.note,
                )
                out = {"ok": True, "transition": res.to_dict()}
            except StaleContractVersionError as exc:
                print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, indent=2))
                return 2
        else:
            try:
                res = pipe.feat_vault.rollback_contract(
                    expected_version=args.expected_version,
                    to_version=args.to_version,
                    change_note=args.note,
                )
                out = {"ok": True, "transition": res.to_dict()}
            except (StaleContractVersionError, RollbackTargetMissingError) as exc:
                print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, indent=2))
                return 2
    elif args.command == "probe":
        payload = _load_payload(args.input, "sample_data/frost_eval_slices.json")
        report = pipe.drift_eval.run_probe(
            baseline_scores=payload.get("baseline_scores", []),
            current_scores=payload.get("current_scores", []),
            slices=payload.get("slices", []),
            alert_threshold=float(payload.get("alert_threshold", 0.55)),
            calibration_temperature=float(payload.get("calibration_temperature", 1.35)),
        )
        out = report.to_dict()
    elif args.command == "revision-demo":
        out = pipe.run_revision_demo()
    elif args.command == "backfill":
        req = json.loads(Path(args.input).read_text(encoding="utf-8"))
        try:
            result = pipe.revision_ledger.submit_backfill(
                episode_id=str(req["episode_id"]),
                backfill_id=str(req.get("backfill_id") or req.get("idempotency_key")),
                slopes=req["slopes"],
                decision_ts_utc=str(req.get("decision_ts_utc") or "2026-04-03T02:30:00Z"),
                contract=req.get("contract"),
                expected_revision_no=args.expected_revision
                if args.expected_revision is not None
                else req.get("expected_revision_no"),
                station_coverage=req.get("station_coverage"),
                stations=req.get("stations"),
            )
            out = {"ok": True, "result": result.to_dict()}
        except (RevisionConflictError, EpisodeNotFoundError) as exc:
            print(json.dumps({"ok": False, "error_code": getattr(exc, "code", None), "error": str(exc)},
                             ensure_ascii=False, indent=2))
            return 2
    elif args.command == "revision":
        ledger = pipe.revision_ledger
        if args.action == "scenario":
            scenario = _load_payload(args.input, "sample_data/spray_revision_scenario.json")
            out = pipe.run_revision_scenario(scenario)
        elif args.action in ("issue", "backfill"):
            if not args.input:
                parser.error(f"revision --action {args.action} requires --input <request.json>")
            req = json.loads(Path(args.input).read_text(encoding="utf-8"))
            try:
                if args.action == "issue":
                    result = ledger.register_original(
                        episode_id=str(req["episode_id"]),
                        slopes=req["slopes"],
                        decision_ts_utc=str(req.get("decision_ts_utc") or "2026-04-03T02:30:00Z"),
                        contract=req.get("contract"),
                        idempotency_key=req.get("idempotency_key"),
                        station_coverage=req.get("station_coverage"),
                        stations=req.get("stations"),
                    )
                else:
                    backfill_id = args.backfill_id or req.get("backfill_id") or req.get("idempotency_key")
                    result = ledger.submit_backfill(
                        episode_id=str(req["episode_id"]),
                        backfill_id=str(backfill_id),
                        slopes=req["slopes"],
                        decision_ts_utc=str(req.get("decision_ts_utc") or "2026-04-03T02:30:00Z"),
                        contract=req.get("contract"),
                        expected_revision_no=(
                            args.expected_revision
                            if args.expected_revision is not None
                            else req.get("expected_revision_no")
                        ),
                        station_coverage=req.get("station_coverage"),
                        stations=req.get("stations"),
                    )
                out = {"ok": True, "result": result.to_dict()}
            except (RevisionConflictError, EpisodeNotFoundError) as exc:
                print(json.dumps({"ok": False, "error_code": getattr(exc, "code", None), "error": str(exc)},
                                 ensure_ascii=False, indent=2))
                return 2
        else:
            req = json.loads(Path(args.input).read_text(encoding="utf-8")) if args.input else {}
            episode_id = args.episode_id or req.get("episode_id")
            if not episode_id:
                parser.error("revision read actions require --episode-id (or episode_id in --input)")
            episode_id = str(episode_id)
            if args.action == "current":
                out = {"ok": True, "result": ledger.read_current_result(episode_id).to_dict()}
            elif args.action == "history":
                out = {
                    "ok": True,
                    "episode_id": episode_id,
                    "revisions": [snap.to_dict() for snap in ledger.list_revisions(episode_id)],
                }
            elif args.action == "detail":
                revision_no = args.revision_no if args.revision_no is not None else req.get("revision_no")
                snap = ledger.get_revision(episode_id, int(revision_no) if revision_no is not None else None)
                frame = ledger.get_issued_frame(snap.revision_id)
                out = {"ok": True, "revision": snap.to_dict(), "audit_entry": frame["audit_entry"]}
            elif args.action == "dispatch":
                commands = ledger.list_dispatch_commands(
                    episode_id, args.revision_no
                )
                out = {
                    "ok": True,
                    "episode_id": episode_id,
                    "commands": [c.to_dict() for c in commands],
                    "dispatch_state": ledger.read_dispatch_state(episode_id),
                }
            elif args.action == "agreement":
                report = ledger.verify_audit_agreement(episode_id)
                out = {"ok": True, "agreement": report.to_dict()}
            else:  # pragma: no cover - argparse choices guard
                parser.error(f"Unknown revision action: {args.action}")
    else:
        parser.error(f"Unknown command: {args.command}")
        return 1

    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def main() -> None:
    """CLI entrypoint."""
    sys.exit(run_cli())


if __name__ == "__main__":
    main()
