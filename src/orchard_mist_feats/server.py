"""Pure-stdlib ThreadingHTTPServer JSON API for orchard_mist_feats."""

from __future__ import annotations

import json
import os
import tempfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .dew_schema_bridge import CyclicFeatureGraphError, SchemaMigrationError
from .mist_batch_pack import MistBatchPackService
from .orchard_feat_vault import RollbackTargetMissingError, StaleContractVersionError
from .pipeline import OrchardMistPipeline
from .slope_stream_guard import TimestampParseError


ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service liveness and contract epoch status"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "POST", "path": "/api/v1/featurize", "summary": "End-to-end slope frost featurization"},
    {"method": "POST", "path": "/api/v1/stream/guard", "summary": "Causal stream cutoff filtering"},
    {"method": "POST", "path": "/api/v1/schema/migrate", "summary": "v1/v2/v3 schema alignment & DAG check"},
    {"method": "POST", "path": "/api/v1/stat/welford", "summary": "Single-pass Welford channel normalization"},
    {"method": "POST", "path": "/api/v1/station/resolve", "summary": "3-tier station outage mux & OOD check"},
    {"method": "POST", "path": "/api/v1/batch/pack", "summary": "Batch-invariant sequence packing"},
    {"method": "GET", "path": "/api/v1/contract/state", "summary": "Read active contract & history"},
    {"method": "POST", "path": "/api/v1/contract/upgrade", "summary": "Optimistic-lock contract upgrade"},
    {"method": "POST", "path": "/api/v1/contract/rollback", "summary": "Optimistic-lock contract rollback"},
    {"method": "GET", "path": "/api/v1/audit/entries", "summary": "Verify and list provenance hash chain"},
    {"method": "POST", "path": "/api/v1/audit/export", "summary": "Atomic fsync + os.replace JSON export"},
    {"method": "POST", "path": "/api/v1/eval/drift", "summary": "Offline PSI drift & calibration probe"},
)


class BadRequestPayloadError(ValueError):
    """Raised when an HTTP request supplies malformed JSON or missing required fields."""


def create_http_server(
    host: str | None = None,
    port: int | None = None,
    pipeline: OrchardMistPipeline | None = None,
) -> ThreadingHTTPServer:
    """Create configured ThreadingHTTPServer bound to a shared OrchardMistPipeline."""
    bind_host = host or os.environ.get("ORCHARD_HOST", "0.0.0.0")
    bind_port = int(port if port is not None else os.environ.get("ORCHARD_PORT", "8000"))
    engine = pipeline or OrchardMistPipeline()

    class OrchardRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_object(self) -> dict[str, Any]:
            length_hdr = self.headers.get("Content-Length")
            if length_hdr is None:
                raise BadRequestPayloadError("Missing Content-Length header")
            try:
                length = int(length_hdr)
            except ValueError as exc:
                raise BadRequestPayloadError("Invalid Content-Length header") from exc
            if length <= 0:
                raise BadRequestPayloadError("Empty JSON request body")
            raw_bytes = self.rfile.read(length)
            try:
                parsed = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise BadRequestPayloadError(f"Malformed JSON body: {exc}") from exc
            if not isinstance(parsed, dict):
                raise BadRequestPayloadError("Request body must be a JSON object")
            return parsed

        def do_GET(self) -> None:  # noqa: N802
            parsed_url = urlparse(self.path)
            path = parsed_url.path
            if path == "/healthz":
                active = engine.feat_vault.get_active_contract()
                health = engine.store.health()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "service": "orchard_mist_feats",
                        "contract_version": active.version,
                        "active_schema": active.active_schema,
                        "config_hash": active.config_hash,
                        "degraded_storage": health.degraded_storage,
                        "wal_mode": health.wal_mode,
                    },
                )
                return
            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"ok": True, "routes": list(ROUTE_CATALOG)})
                return
            if path == "/api/v1/contract/state":
                active = engine.feat_vault.get_active_contract()
                history = [snap.to_dict() for snap in engine.feat_vault.list_history()]
                self._send_json(
                    HTTPStatus.OK,
                    {"ok": True, "active_contract": active.to_dict(), "history": history},
                )
                return
            if path == "/api/v1/audit/entries":
                active = engine.feat_vault.get_active_contract()
                rep = engine.feat_audit.verify_chain(active_config_hash=active.config_hash)
                self._send_json(HTTPStatus.OK, {"ok": True, "audit": rep.to_dict()})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route: {path}"})

        def do_POST(self) -> None:  # noqa: N802
            parsed_url = urlparse(self.path)
            path = parsed_url.path
            try:
                payload = self._read_json_object()
                if path == "/api/v1/featurize":
                    if "records" not in payload or not isinstance(payload["records"], list):
                        raise BadRequestPayloadError("Missing required list field 'records'")
                    res = engine.featurize_slope_stream(payload)
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": res})
                    return
                if path == "/api/v1/stream/guard":
                    if "records" not in payload or "decision_ts_utc" not in payload:
                        raise BadRequestPayloadError("Requires 'records' and 'decision_ts_utc'")
                    summary = engine.stream_guard.enforce_causal_cutoff(
                        records=payload["records"],
                        decision_ts_utc=payload["decision_ts_utc"],
                        slope_id=str(payload.get("slope_id") or "default_slope"),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "guard": summary.to_dict()})
                    return
                if path == "/api/v1/schema/migrate":
                    if "record" not in payload or not isinstance(payload["record"], dict):
                        raise BadRequestPayloadError("Requires JSON object field 'record'")
                    active = engine.feat_vault.get_active_contract()
                    frame = engine.schema_bridge.migrate_record(
                        raw_record=payload["record"],
                        schema_version=payload.get("schema_version"),
                        config_hash=active.config_hash,
                        derived_graph=payload.get("derived_graph", active.payload.get("derived_graph", ())),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "frame": frame.to_dict()})
                    return
                if path == "/api/v1/stat/welford":
                    if "rows" not in payload or "channels" not in payload:
                        raise BadRequestPayloadError("Requires 'rows' and 'channels'")
                    res = engine.welford_stat.fit_transform(
                        rows=payload["rows"],
                        channels=payload["channels"],
                        valid_mask=payload.get("valid_mask"),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "welford": res.to_dict()})
                    return
                if path == "/api/v1/station/resolve":
                    if "slope_id" not in payload:
                        raise BadRequestPayloadError("Requires 'slope_id'")
                    active = engine.feat_vault.get_active_contract()
                    sid = str(payload["slope_id"])
                    decision_ts = str(payload.get("decision_ts_utc") or "2026-04-03T02:30:00Z")
                    base = engine.store.lookup_slope_baseline(sid, decision_ts[11:13] if len(decision_ts) >= 13 else "02")
                    res = engine.station_mux.resolve_station(
                        slope_id=sid,
                        slope_elevation_m=float(payload.get("elevation_m", 1000.0)),
                        decision_ts_utc=decision_ts,
                        live_tower=payload.get("live_tower"),
                        contour_neighbors=payload.get("contour_neighbors", []),
                        baseline=base,
                        config_hash=active.config_hash,
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "station": res.to_dict()})
                    return
                if path == "/api/v1/batch/pack":
                    if "items" not in payload or not isinstance(payload["items"], list):
                        raise BadRequestPayloadError("Requires list field 'items'")
                    packer = MistBatchPackService(max_seq_len=int(payload.get("pad_to_len", 8)))
                    packed = packer.pack_batch(payload["items"], pad_to_len=payload.get("pad_to_len"))
                    self._send_json(HTTPStatus.OK, {"ok": True, "batch": packed.to_dict()})
                    return
                if path == "/api/v1/contract/upgrade":
                    if "expected_version" not in payload or "updates" not in payload:
                        raise BadRequestPayloadError("Requires 'expected_version' and 'updates'")
                    res = engine.feat_vault.upgrade_contract(
                        expected_version=int(payload["expected_version"]),
                        updates=dict(payload["updates"]),
                        change_note=str(payload.get("change_note") or "api_upgrade"),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "transition": res.to_dict()})
                    return
                if path == "/api/v1/contract/rollback":
                    if "expected_version" not in payload or "to_version" not in payload:
                        raise BadRequestPayloadError("Requires 'expected_version' and 'to_version'")
                    res = engine.feat_vault.rollback_contract(
                        expected_version=int(payload["expected_version"]),
                        to_version=int(payload["to_version"]),
                        change_note=str(payload.get("change_note") or "api_rollback"),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "transition": res.to_dict()})
                    return
                if path == "/api/v1/audit/export":
                    active = engine.feat_vault.get_active_contract()
                    export_dir = Path(
                        os.environ.get("ORCHARD_AUDIT_EXPORT_DIR") or (Path(tempfile.gettempdir()) / "orchard_exports")
                    )
                    filename = Path(str(payload.get("filename") or "orchard_audit_export.json")).name
                    exp = engine.feat_audit.export_atomic_json(
                        output_path=export_dir / filename,
                        active_config_hash=active.config_hash,
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "export": exp.to_dict()})
                    return
                if path == "/api/v1/eval/drift":
                    if "slices" not in payload or not isinstance(payload["slices"], list):
                        raise BadRequestPayloadError("Requires list field 'slices'")
                    rep = engine.drift_eval.run_probe(
                        baseline_scores=payload.get("baseline_scores", []),
                        current_scores=payload.get("current_scores", []),
                        slices=payload["slices"],
                        alert_threshold=float(payload.get("alert_threshold", 0.55)),
                        calibration_temperature=float(payload.get("calibration_temperature", 1.35)),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "probe": rep.to_dict()})
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route: {path}"})
            except StaleContractVersionError as exc:
                self._send_json(HTTPStatus.CONFLICT, {"ok": False, "error": str(exc)})
            except (
                BadRequestPayloadError,
                TimestampParseError,
                SchemaMigrationError,
                CyclicFeatureGraphError,
                RollbackTargetMissingError,
                TypeError,
                ValueError,
            ) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})

    return ThreadingHTTPServer((bind_host, bind_port), OrchardRequestHandler)


def main() -> None:
    """Start blocking HTTP server."""
    srv = create_http_server()
    try:
        srv.serve_forever()
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
