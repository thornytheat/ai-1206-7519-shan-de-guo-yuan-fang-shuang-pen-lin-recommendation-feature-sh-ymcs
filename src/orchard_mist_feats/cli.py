"""Command-line interface for orchard_mist_feats returning structured JSON."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .orchard_feat_vault import RollbackTargetMissingError, StaleContractVersionError
from .pipeline import OrchardMistPipeline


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
