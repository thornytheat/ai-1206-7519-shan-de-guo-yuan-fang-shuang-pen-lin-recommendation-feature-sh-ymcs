"""End-to-end integration tests for OrchardMistPipeline, CLI, and ThreadingHTTPServer."""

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
from orchard_mist_feats.pipeline import OrchardMistPipeline
from orchard_mist_feats.server import create_http_server


class TestEndToEnd(unittest.TestCase):
    """Covers full feature pipeline, CLI subcommands, and HTTP JSON API endpoints."""

    def test_pipeline_demo_and_degraded_modes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_e2e_") as tmp_dir:
            pipe = OrchardMistPipeline(db_path=Path(tmp_dir) / "e2e.sqlite")
            demo_out = pipe.run_demo()
            self.assertEqual(demo_out["mode"], "demo")
            self.assertTrue(demo_out["audit_chain_valid"])
            self.assertEqual(demo_out["featurized_frame"]["causal_guard"]["dropped_future_count"], 1)
            self.assertEqual(demo_out["featurized_frame"]["causal_guard"]["redacted_label_count"], 1)
            self.assertEqual(
                [r["selected_tier"] for r in demo_out["outage_resolutions"]],
                ["live_tower", "contour_neighbor", "slope_baseline"],
            )

            degraded_out = pipe.run_degraded()
            self.assertEqual(degraded_out["mode"], "degraded")
            self.assertTrue(degraded_out["storage_health"]["degraded_storage"])
            self.assertEqual(degraded_out["empty_slice_drift"]["empty_slice_count"], 1)

    def test_cli_subcommands_return_structured_json(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_cli_") as tmp_dir:
            db = str(Path(tmp_dir) / "cli.sqlite")
            for args in (
                ["--db-path", db, "demo"],
                ["--db-path", db, "degraded"],
                ["--db-path", db, "featurize"],
                ["--db-path", db, "probe"],
                ["--db-path", db, "contract", "--action", "status"],
                ["--db-path", db, "contract", "--action", "upgrade", "--expected-version", "1"],
                ["--db-path", db, "contract", "--action", "rollback", "--expected-version", "2", "--to-version", "1"],
            ):
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = run_cli(args)
                self.assertEqual(rc, 0)
                parsed = json.loads(buf.getvalue())
                self.assertIsInstance(parsed, dict)

    def test_http_server_healthz_routes_and_featurize(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_http_") as tmp_dir:
            pipe = OrchardMistPipeline(db_path=Path(tmp_dir) / "http.sqlite")
            srv = create_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertTrue(health["ok"])
                    self.assertEqual(health["contract_version"], 1)

                with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                    paths = {r["path"] for r in routes["routes"]}
                    self.assertIn("/api/v1/featurize", paths)
                    self.assertIn("/api/v1/contract/upgrade", paths)

                req_body = json.dumps(
                    {
                        "slope_id": "east_ridge_apple_01",
                        "elevation_m": 1180.0,
                        "decision_ts_utc": "2026-04-03T02:30:00Z",
                        "records": [
                            {
                                "tick_id": "t-1",
                                "schema_version": "v1",
                                "ts_utc": "2026-04-03T02:00:00Z",
                                "temp_f": 30.2,
                                "rel_humidity_pct": 84.0,
                                "wind_kmh": 1.8,
                            }
                        ],
                    }
                ).encode("utf-8")
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/featurize",
                    data=req_body,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    body = json.loads(resp.read().decode("utf-8"))
                    self.assertTrue(body["ok"])
                    self.assertTrue(body["result"]["sprinkler_recommended"])
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_http_server_returns_400_on_invalid_inputs(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_bad_") as tmp_dir:
            pipe = OrchardMistPipeline(db_path=Path(tmp_dir) / "http_bad.sqlite")
            srv = create_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                # 1. Malformed JSON
                bad_req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/featurize",
                    data=b"{not-valid-json",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx1:
                    urllib.request.urlopen(bad_req, timeout=3)
                self.assertEqual(ctx1.exception.code, 400)

                # 2. Cyclic derived feature graph
                cyc_req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/schema/migrate",
                    data=json.dumps(
                        {
                            "record": {"canopy_temp_c": 0.0, "dewpoint_temp_c": -1.5},
                            "derived_graph": [
                                {"name": "a", "depends_on": ["b"], "formula": "linear"},
                                {"name": "b", "depends_on": ["a"], "formula": "linear"},
                            ],
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx2:
                    urllib.request.urlopen(cyc_req, timeout=3)
                self.assertEqual(ctx2.exception.code, 400)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_http_contract_upgrade_and_audit_export(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_exp_http_") as tmp_dir:
            pipe = OrchardMistPipeline(db_path=Path(tmp_dir) / "http_exp.sqlite")
            srv = create_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                up_req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/contract/upgrade",
                    data=json.dumps({"expected_version": 1, "updates": {"frost_trigger_wet_bulb_c": 1.5}}).encode(
                        "utf-8"
                    ),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(up_req, timeout=3) as resp:
                    up_body = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(up_body["transition"]["new_version"], 2)

                exp_req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/v1/audit/export",
                    data=json.dumps({"filename": "e2e_audit.json"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(exp_req, timeout=3) as resp:
                    exp_body = json.loads(resp.read().decode("utf-8"))
                    self.assertTrue(Path(exp_body["export"]["output_path"]).is_file())
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_contract_upgrade_propagates_to_subsequent_featurization(self) -> None:
        with tempfile.TemporaryDirectory(prefix="orchard_prop_") as tmp_dir:
            pipe = OrchardMistPipeline(db_path=Path(tmp_dir) / "prop.sqlite")
            warm_tower = {
                "station_id": "ST-PROP",
                "online": True,
                "last_heartbeat_utc": "2026-04-03T02:25:00Z",
                "canopy_temp_c": 2.0,
                "dewpoint_temp_c": 0.4,
                "net_radiation_wm2": -45.0,
                "wind_speed_mps": 1.1,
                "leaf_wetness_ratio": 0.45,
            }
            payload = {
                "slope_id": "east_ridge_apple_01",
                "decision_ts_utc": "2026-04-03T02:30:00Z",
                "live_tower": warm_tower,
                "records": [
                    {
                        "tick_id": "p1",
                        "schema_version": "v3",
                        "ts_utc": "2026-04-03T02:15:00Z",
                        "canopy_temp_c": 1.4,
                        "dewpoint_temp_c": 0.6,
                        "wet_bulb_temp_c": 1.35,
                    }
                ],
            }
            r1 = pipe.featurize_slope_stream(payload)
            self.assertFalse(r1["sprinkler_recommended"])

            pipe.feat_vault.upgrade_contract(
                expected_version=1,
                updates={"frost_trigger_wet_bulb_c": 1.8},
                change_note="early_budbreak_protection",
            )
            r2 = pipe.featurize_slope_stream(payload)
            self.assertTrue(r2["sprinkler_recommended"])
            self.assertNotEqual(r1["contract"]["config_hash"], r2["contract"]["config_hash"])


if __name__ == "__main__":
    unittest.main()
