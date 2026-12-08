"""Top-level orchestration pipeline wiring all eight independent orchard subpackages."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .dew_schema_bridge import DewSchemaBridgeService
from .frost_feat_audit import FrostFeatAuditService
from .frost_welford_stat import FrostWelfordStatService
from .mist_batch_pack import MistBatchPackService, SlopeSequenceInput
from .orchard_drift_eval import OrchardDriftEvalService
from .orchard_feat_vault import OrchardFeatVaultService
from .orchard_wal_db import OrchardWalStore
from .slope_stream_guard import SlopeStreamGuardService
from .spray_revision import SprayRevisionLedgerService
from .station_outage_mux import SlopeBaselineSnapshot, StationOutageMuxService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_json_if_exists(path: Path) -> dict[str, Any] | None:
    if path.is_file():
        return json.loads(path.read_text(encoding="utf-8"))
    return None


class OrchardMistPipeline:
    """Coordinates causal guarding, schema migration, fallback mux, packing, vault, audit, and eval."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        contract_path: str | Path | None = None,
        baselines_path: str | Path | None = None,
    ) -> None:
        root = _project_root()
        resolved_db = Path(db_path or os.environ.get("ORCHARD_DB_PATH") or "/tmp/orchard_mist_feats.sqlite")
        resolved_contract = Path(
            contract_path or os.environ.get("ORCHARD_CONTRACT_PATH") or (root / "configs" / "orchard_contract.json")
        )
        resolved_baselines = Path(
            baselines_path
            or os.environ.get("ORCHARD_BASELINES_PATH")
            or (root / "configs" / "slope_baselines_seed.json")
        )

        self.store = OrchardWalStore(resolved_db)
        self.stream_guard = SlopeStreamGuardService()
        self.schema_bridge = DewSchemaBridgeService()
        self.welford_stat = FrostWelfordStatService()
        self.station_mux = StationOutageMuxService()
        self.batch_packer = MistBatchPackService()
        self.feat_vault = OrchardFeatVaultService(self.store)
        self.feat_audit = FrostFeatAuditService(self.store)
        self.drift_eval = OrchardDriftEvalService()
        # Vocabulary aliases for scheduler-facing callers.
        self.revision_ledger = SprayRevisionLedgerService(
            self.store,
            audit=self.feat_audit,
            contract_provider=self.feat_vault.get_active_contract,
        )
        self.spray_revision_ledger = self.revision_ledger
        self.spray_revision = self.revision_ledger
        self.spray_revision_reconciler = self.revision_ledger
        self.revision_reconciler = self.revision_ledger
        self.recommendation_ledger = self.revision_ledger
        self.backfill_reconciler = self.revision_ledger

        contract_seed = _load_json_if_exists(resolved_contract)
        self.feat_vault.bootstrap_contract(contract_seed)

        baselines_seed = _load_json_if_exists(resolved_baselines)
        if baselines_seed is not None:
            self.store.seed_slope_baselines(baselines_seed)

    def featurize_slope_stream(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Execute end-to-end causal anti-frost feature frame generation and provenance recording."""
        active = self.feat_vault.get_active_contract()
        cfg = active.payload
        slope_id = str(payload.get("slope_id") or "east_ridge_apple_01")
        elevation_m = float(payload.get("elevation_m", 1180.0))
        decision_ts = str(payload.get("decision_ts_utc") or "2026-04-03T02:30:00Z")
        records = list(payload.get("records") or [])

        guarded = self.stream_guard.enforce_causal_cutoff(
            records=records,
            decision_ts_utc=decision_ts,
            slope_id=slope_id,
        )

        migrated_frames = []
        for tick in guarded.accepted_ticks:
            frame = self.schema_bridge.migrate_record(
                raw_record=tick.to_dict(),
                schema_version=tick.schema_version,
                config_hash=active.config_hash,
                critical_bud_temp_c=float(cfg.get("critical_bud_temp_c", -1.5)),
                derived_graph=cfg.get("derived_graph", ()),
                target_schema=active.active_schema,
            )
            migrated_frames.append(frame)

        stat_rows = []
        for tick, mframe in zip(guarded.accepted_ticks, migrated_frames):
            row = {
                "canopy_temp_c": mframe.canopy_temp_c,
                "net_radiation_wm2": mframe.net_radiation_wm2,
                "wet_bulb_temp_c": mframe.wet_bulb_temp_c,
            }
            if "elev_offset_baro" in tick.raw_fields:
                row["elev_offset_baro"] = float(tick.raw_fields["elev_offset_baro"])
            if "frozen_pad_const" in tick.raw_fields:
                row["frozen_pad_const"] = float(tick.raw_fields["frozen_pad_const"])
            stat_rows.append(row)

        stat_channels = ["canopy_temp_c", "net_radiation_wm2", "wet_bulb_temp_c"]
        if any("elev_offset_baro" in r for r in stat_rows):
            stat_channels.append("elev_offset_baro")
        if any("frozen_pad_const" in r for r in stat_rows):
            stat_channels.append("frozen_pad_const")

        welford_service = FrostWelfordStatService(eps=float(cfg.get("welford_eps", 1e-8)))
        welford_res = welford_service.fit_transform(stat_rows, channels=stat_channels)

        hour_bucket = decision_ts[11:13] if len(decision_ts) >= 13 else "02"
        baseline_dict = self.store.lookup_slope_baseline(slope_id, hour_bucket)
        baseline_snap = SlopeBaselineSnapshot.from_dict(baseline_dict) if baseline_dict else None

        station_res = self.station_mux.resolve_station(
            slope_id=slope_id,
            slope_elevation_m=elevation_m,
            decision_ts_utc=decision_ts,
            live_tower=payload.get("live_tower"),
            contour_neighbors=payload.get("contour_neighbors") or [],
            baseline=baseline_snap,
            config_hash=active.config_hash,
            max_staleness_sec=int(cfg.get("max_station_staleness_sec", 900)),
            max_contour_elev_delta_m=float(cfg.get("max_contour_elev_delta_m", 120.0)),
            max_neighbor_dist_km=float(cfg.get("max_neighbor_dist_km", 4.5)),
            lapse_rate_c_per_m=float(cfg.get("environmental_lapse_rate_c_per_m", -0.0065)),
            ood_energy_threshold=float(cfg.get("ood_energy_threshold", 6.5)),
            calibration_temperature=float(cfg.get("calibration_temperature", 1.35)),
            critical_bud_temp_c=float(cfg.get("critical_bud_temp_c", -1.5)),
        )

        seq_steps = [
            {
                "canopy_temp_c": f.canopy_temp_c,
                "dewpoint_temp_c": f.dewpoint_temp_c,
                "wet_bulb_temp_c": f.wet_bulb_temp_c,
                "net_radiation_wm2": f.net_radiation_wm2,
                "wind_speed_mps": f.wind_speed_mps,
                "leaf_wetness_ratio": f.leaf_wetness_ratio,
            }
            for f in migrated_frames
        ]
        if not seq_steps:
            seq_steps.append(
                {
                    "canopy_temp_c": station_res.canopy_temp_c,
                    "dewpoint_temp_c": station_res.dewpoint_temp_c,
                    "wet_bulb_temp_c": station_res.canopy_temp_c - 0.6,
                    "net_radiation_wm2": station_res.net_radiation_wm2,
                    "wind_speed_mps": station_res.wind_speed_mps,
                    "leaf_wetness_ratio": station_res.leaf_wetness_ratio,
                }
            )

        packer = MistBatchPackService(max_seq_len=int(cfg.get("max_batch_seq_len", 8)))
        packed_frame = packer.pack_single(
            SlopeSequenceInput(slope_id=slope_id, steps=tuple(seq_steps)),
            seq_len=int(cfg.get("max_batch_seq_len", 8)),
        )

        trigger_wb = float(cfg.get("frost_trigger_wet_bulb_c", 1.2))
        latest_wb = seq_steps[-1]["wet_bulb_temp_c"]
        sprinkler_recommended = (
            latest_wb <= trigger_wb or station_res.ood_assessment.calibrated_frost_prob >= 0.55
        )

        audit_payload = {
            "decision_ts_utc": decision_ts,
            "contract_version": active.version,
            "prefix_digest": guarded.prefix_digest,
            "station_tier": station_res.selected_tier,
            "packed_digest": packed_frame.frame_digest,
            "sprinkler_recommended": sprinkler_recommended,
        }
        audit_entry = self.feat_audit.append_frame_record(
            frame_id=f"{slope_id}:{guarded.decision_epoch_sec}",
            slope_id=slope_id,
            config_hash=active.config_hash,
            payload=audit_payload,
        )

        return {
            "slope_id": slope_id,
            "contract": {
                "version": active.version,
                "active_schema": active.active_schema,
                "config_hash": active.config_hash,
                "degraded_storage": active.degraded_storage,
            },
            "causal_guard": guarded.to_dict(),
            "migrated_frames": [m.to_dict() for m in migrated_frames],
            "welford_stats": welford_res.to_dict(),
            "station_resolution": station_res.to_dict(),
            "packed_frame": packed_frame.to_dict(),
            "sprinkler_recommended": sprinkler_recommended,
            "audit_entry": audit_entry.to_dict(),
        }

    def run_demo(self) -> dict[str, Any]:
        """Run nominal multi-generation orchard microclimate + station outage + drift demo."""
        root = _project_root()
        stream_data = _load_json_if_exists(root / "sample_data" / "mixed_microclimate_stream.json") or {}
        outage_data = _load_json_if_exists(root / "sample_data" / "outage_station_telemetry.json") or {}
        eval_data = _load_json_if_exists(root / "sample_data" / "frost_eval_slices.json") or {}

        reqs = outage_data.get("requests") or []
        primary_req = reqs[0] if reqs else {}
        featurize_payload = {
            **stream_data,
            "live_tower": primary_req.get("live_tower"),
            "contour_neighbors": primary_req.get("contour_neighbors", []),
        }
        frame_result = self.featurize_slope_stream(featurize_payload)

        outage_resolutions = []
        for req in reqs:
            sid = str(req["slope_id"])
            base = self.store.lookup_slope_baseline(sid, "02")
            res = self.station_mux.resolve_station(
                slope_id=sid,
                slope_elevation_m=float(req["elevation_m"]),
                decision_ts_utc=str(outage_data.get("decision_ts_utc", "2026-04-03T02:30:00Z")),
                live_tower=req.get("live_tower"),
                contour_neighbors=req.get("contour_neighbors", []),
                baseline=base,
                config_hash=frame_result["contract"]["config_hash"],
            )
            outage_resolutions.append(res.to_dict())

        drift_report = self.drift_eval.run_probe(
            baseline_scores=eval_data.get("baseline_scores", []),
            current_scores=eval_data.get("current_scores", []),
            slices=eval_data.get("slices", []),
            alert_threshold=float(eval_data.get("alert_threshold", 0.55)),
        )
        chain_report = self.feat_audit.verify_chain(
            active_config_hash=frame_result["contract"]["config_hash"],
        )
        return {
            "mode": "demo",
            "featurized_frame": frame_result,
            "outage_resolutions": outage_resolutions,
            "drift_probe": drift_report.to_dict(),
            "audit_chain_valid": chain_report.chain_valid,
            "audit_entries_total": chain_report.total_entries,
        }

    def run_degraded(self) -> dict[str, Any]:
        """Exercise OOD spike rejection, baseline fallback, empty slice, and blocker-file DB fallback."""
        root = _project_root()
        outage_data = _load_json_if_exists(root / "sample_data" / "outage_station_telemetry.json") or {}
        reqs = outage_data.get("requests") or []
        ood_req = reqs[1] if len(reqs) > 1 else {}
        offline_req = reqs[2] if len(reqs) > 2 else {}

        with tempfile.TemporaryDirectory(prefix="orchard_degraded_") as tmp_dir:
            blocker = Path(tmp_dir) / "blocker_file"
            blocker.write_text("regular-file-blocker", encoding="utf-8")
            degraded_pipeline = OrchardMistPipeline(db_path=blocker / "nested.sqlite")
            health = degraded_pipeline.store.health()

            ood_base = degraded_pipeline.store.lookup_slope_baseline(
                str(ood_req.get("slope_id", "south_terrace_cherry_02")), "02"
            )
            ood_res = degraded_pipeline.station_mux.resolve_station(
                slope_id=str(ood_req.get("slope_id", "south_terrace_cherry_02")),
                slope_elevation_m=float(ood_req.get("elevation_m", 960.0)),
                decision_ts_utc="2026-04-03T02:30:00Z",
                live_tower=ood_req.get("live_tower"),
                contour_neighbors=ood_req.get("contour_neighbors", []),
                baseline=ood_base,
            )

            off_base = degraded_pipeline.store.lookup_slope_baseline(
                str(offline_req.get("slope_id", "frost_pocket_valley_03")), "02"
            )
            off_res = degraded_pipeline.station_mux.resolve_station(
                slope_id=str(offline_req.get("slope_id", "frost_pocket_valley_03")),
                slope_elevation_m=float(offline_req.get("elevation_m", 820.0)),
                decision_ts_utc="2026-04-03T02:30:00Z",
                live_tower=offline_req.get("live_tower"),
                contour_neighbors=offline_req.get("contour_neighbors", []),
                baseline=off_base,
            )

            drift = degraded_pipeline.drift_eval.run_probe(
                baseline_scores=[],
                current_scores=[],
                slices=[{"slice_id": "empty_test_slice", "records": []}],
            )

            return {
                "mode": "degraded",
                "storage_health": {
                    "requested_path": health.requested_path,
                    "active_path": health.active_path,
                    "degraded_storage": health.degraded_storage,
                    "reason_code": health.reason_code,
                },
                "ood_spike_fallback": ood_res.to_dict(),
                "total_outage_baseline_fallback": off_res.to_dict(),
                "empty_slice_drift": drift.to_dict(),
            }

    # ------------------------------------------------- spray revision reconciliation
    def build_revision_slope_input(
        self,
        spec: dict[str, Any],
        decision_ts_utc: str,
        contract: OrchardContractSnapshot | None,
    ) -> dict[str, Any]:
        """Normalize one scenario slope spec into a ledger-ready evidence mapping.

        Pre-evaluated evidence (top-level microclimate metrics or an ``evidence`` object) is
        passed straight through to the ledger's deterministic rule.  Raw ``records`` / station
        telemetry is run through the causal guard, schema bridge and 3-tier station mux so the
        revision uses the same physical operators as the main featurize entry.
        """
        if not isinstance(spec, dict):
            return spec
        metric_keys = (
            "wet_bulb_temp_c",
            "canopy_temp_c",
            "dewpoint_temp_c",
            "net_radiation_wm2",
            "calibrated_frost_prob",
        )
        if isinstance(spec.get("evidence"), dict) or any(k in spec for k in metric_keys):
            return dict(spec)

        slope_id = str(spec.get("slope_id") or "default_slope")
        elevation_m = float(spec.get("elevation_m", 1000.0))
        cfg = contract.payload if contract is not None else {}
        config_hash = contract.config_hash if contract is not None else "bootstrap"
        active_schema = contract.active_schema if contract is not None else "v3"
        critical_bud = float(cfg.get("critical_bud_temp_c", -1.5))

        metrics: dict[str, Any] = {}
        source_ids: list[str] = []
        tier = str(spec.get("evidence_tier") or "feature_pipeline")

        records = spec.get("records")
        if isinstance(records, list) and records:
            guarded = self.stream_guard.enforce_causal_cutoff(
                records=records,
                decision_ts_utc=decision_ts_utc,
                slope_id=slope_id,
            )
            migrated_frames = [
                self.schema_bridge.migrate_record(
                    raw_record=tick.to_dict(),
                    schema_version=tick.schema_version,
                    config_hash=config_hash,
                    critical_bud_temp_c=critical_bud,
                    derived_graph=cfg.get("derived_graph", ()),
                    target_schema=active_schema,
                )
                for tick in guarded.accepted_ticks
            ]
            if migrated_frames:
                latest = migrated_frames[-1]
                metrics["wet_bulb_temp_c"] = latest.wet_bulb_temp_c
                metrics["canopy_temp_c"] = latest.canopy_temp_c
                metrics["dewpoint_temp_c"] = latest.dewpoint_temp_c
                metrics["net_radiation_wm2"] = latest.net_radiation_wm2

        hour_bucket = decision_ts_utc[11:13] if len(decision_ts_utc) >= 13 else "02"
        baseline_dict = self.store.lookup_slope_baseline(slope_id, hour_bucket)
        baseline_snap = SlopeBaselineSnapshot.from_dict(baseline_dict) if baseline_dict else None

        if spec.get("live_tower") is not None or spec.get("contour_neighbors"):
            station_res = self.station_mux.resolve_station(
                slope_id=slope_id,
                slope_elevation_m=elevation_m,
                decision_ts_utc=decision_ts_utc,
                live_tower=spec.get("live_tower"),
                contour_neighbors=spec.get("contour_neighbors") or [],
                baseline=baseline_snap,
                config_hash=config_hash,
                max_staleness_sec=int(cfg.get("max_station_staleness_sec", 900)),
                max_contour_elev_delta_m=float(cfg.get("max_contour_elev_delta_m", 120.0)),
                max_neighbor_dist_km=float(cfg.get("max_neighbor_dist_km", 4.5)),
                lapse_rate_c_per_m=float(cfg.get("environmental_lapse_rate_c_per_m", -0.0065)),
                ood_energy_threshold=float(cfg.get("ood_energy_threshold", 6.5)),
                calibration_temperature=float(cfg.get("calibration_temperature", 1.35)),
                critical_bud_temp_c=critical_bud,
            )
            metrics.setdefault("canopy_temp_c", station_res.canopy_temp_c)
            metrics.setdefault("dewpoint_temp_c", station_res.dewpoint_temp_c)
            metrics.setdefault("net_radiation_wm2", station_res.net_radiation_wm2)
            metrics["calibrated_frost_prob"] = station_res.ood_assessment.calibrated_frost_prob
            tier = station_res.selected_tier
            source_ids.append(station_res.source_station_id)

        output: dict[str, Any] = {
            "slope_id": slope_id,
            "evidence_tier": tier,
            "source_station_ids": source_ids,
        }
        output.update(metrics)
        for passthrough_key in ("recommended", "reason_code", "source_station_id", "station_id", "decision_score"):
            if passthrough_key in spec:
                output[passthrough_key] = spec[passthrough_key]
        if spec.get("source_station_ids"):
            output["source_station_ids"] = list(
                dict.fromkeys([str(s) for s in spec["source_station_ids"]] + source_ids)
            )
        return output

    def run_revision_scenario(self, scenario: dict[str, Any]) -> dict[str, Any]:
        """Execute an original frame followed by ordered backfill revisions.

        Returns the original issuance, every idempotent backfill outcome, the current scheduler
        read-back, and the audit-agreement verification for one episode scenario.
        """
        episode_id = str(scenario["episode_id"])
        decision_ts = str(scenario.get("decision_ts_utc") or "2026-04-03T02:30:00Z")
        contract = self.feat_vault.get_active_contract()

        original = scenario.get("original") or {}
        original_ts = str(original.get("decision_ts_utc") or decision_ts)
        original_slopes = [
            self.build_revision_slope_input(spec, original_ts, contract)
            for spec in original.get("slopes", [])
        ]
        original_result = self.revision_ledger.register_original(
            episode_id=episode_id,
            slopes=original_slopes,
            decision_ts_utc=original_ts,
            contract=contract,
            idempotency_key=original.get("idempotency_key"),
            station_coverage=original.get("station_coverage"),
            stations=original.get("stations"),
            note=str(original.get("note") or "scenario_original"),
        )

        backfill_outputs: list[dict[str, Any]] = []
        for backfill in scenario.get("backfills", []) or []:
            backfill_ts = str(backfill.get("decision_ts_utc") or decision_ts)
            backfill_slopes = [
                self.build_revision_slope_input(spec, backfill_ts, contract)
                for spec in backfill.get("slopes", [])
            ]
            backfill_result = self.revision_ledger.submit_backfill(
                episode_id=episode_id,
                backfill_id=str(backfill["backfill_id"]),
                slopes=backfill_slopes,
                decision_ts_utc=backfill_ts,
                expected_revision_no=backfill.get("expected_revision_no"),
                station_coverage=backfill.get("station_coverage"),
                stations=backfill.get("stations"),
                note=str(backfill.get("note") or "scenario_backfill"),
            )
            backfill_outputs.append(backfill_result.to_dict())

        current = self.revision_ledger.read_current_result(episode_id)
        agreement = self.revision_ledger.verify_audit_agreement(episode_id)
        chain_report = self.feat_audit.verify_chain(active_config_hash=contract.config_hash)
        return {
            "mode": "revision_scenario",
            "episode_id": episode_id,
            "decision_ts_utc": decision_ts,
            "contract": contract.to_dict(),
            "original": original_result.to_dict(),
            "backfills": backfill_outputs,
            "current": current.to_dict(),
            "agreement": agreement.to_dict(),
            "audit_chain_valid": chain_report.chain_valid,
            "audit_entries_total": chain_report.total_entries,
            "dispatch_state": self.revision_ledger.read_dispatch_state(episode_id),
        }

    def run_revision_demo(self) -> dict[str, Any]:
        """Load and run the bundled station-difference backfill reconciliation scenario."""
        root = _project_root()
        scenario = _load_json_if_exists(root / "sample_data" / "spray_revision_scenario.json") or {}
        return self.run_revision_scenario(scenario)
