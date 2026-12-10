"""Standard-library ThreadingHTTPServer JSON API for VLBI slot scheduling and ranking."""

from __future__ import annotations

import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from vlbi_slot_ranker.dish_ingest.contracts import AntennaSlotCandidate
from vlbi_slot_ranker.obs_vault.contracts import OptimisticLockConflictError, VaultNotFoundError
from vlbi_slot_ranker.obs_vault.service import ObsVaultStore
from vlbi_slot_ranker.slot_occupancy.contracts import (
    OccupancyConflictError,
    OccupancyPolicy,
)
from vlbi_slot_ranker.slot_occupancy.service import SlotOccupancyService
from vlbi_slot_ranker.slot_reconcile.service import SlotReconcileCoordinator

ROUTE_TABLE: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness probe and active version status"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "POST", "path": "/api/vlbi/slots", "summary": "Submit VLBI slot candidates for aligned update and Top-K ranking"},
    {"method": "GET", "path": "/api/vlbi/versions", "summary": "List schedule weight versions and active RFI quarantine"},
    {"method": "POST", "path": "/api/vlbi/rollback", "summary": "Atomically rollback active weights, RFI quarantine, and station occupancy"},
    {"method": "GET", "path": "/api/vlbi/reconcile", "summary": "Retrieve reconciliation summary for latest, named batch, or version"},
    {"method": "POST", "path": "/api/vlbi/occupancy", "summary": "Submit whole-window or station-sharded occupancy plan with baseline pairing"},
    {"method": "POST", "path": "/api/vlbi/occupancy/submit", "summary": "Alias for POST /api/vlbi/occupancy"},
    {"method": "POST", "path": "/api/vlbi/occupancy/schedule", "summary": "Alias for POST /api/vlbi/occupancy"},
    {"method": "POST", "path": "/api/vlbi/occupancy/allocate", "summary": "Alias for POST /api/vlbi/occupancy"},
    {"method": "GET", "path": "/api/vlbi/occupancy", "summary": "List current station-window occupancy bookings"},
    {"method": "POST", "path": "/api/vlbi/occupancy/book", "summary": "Atomically reserve one station-window (concurrency-safe uniqueness)"},
    {"method": "POST", "path": "/api/vlbi/occupancy/withdraw", "summary": "Adjudicate station withdrawal, orphan yield, and pair-capable reallocation"},
    {"method": "POST", "path": "/api/vlbi/occupancy/rollback", "summary": "Rollback version and return schedule/occupancy/reconcile alignment bundle"},
    {"method": "GET", "path": "/api/vlbi/occupancy/reconcile", "summary": "Verify occupancy, snapshot digest, and commit record alignment"},
    {"method": "GET", "path": "/api/vlbi/occupancy/events", "summary": "List append-only occupancy audit events"},
    {"method": "POST", "path": "/api/vlbi/station-withdraw", "summary": "Alias for POST /api/vlbi/occupancy/withdraw"},
    {"method": "POST", "path": "/api/vlbi/withdraw", "summary": "Alias for POST /api/vlbi/occupancy/withdraw"},
    {"method": "POST", "path": "/api/vlbi/stations/withdraw", "summary": "Alias for POST /api/vlbi/occupancy/withdraw"},
)


class VlbiApiApplication:
    """Transport-agnostic JSON request dispatcher backing the HTTP server and direct tests."""

    def __init__(self, vault: ObsVaultStore) -> None:
        self._vault = vault
        self._coordinator = SlotReconcileCoordinator(vault)
        self._occupancy = SlotOccupancyService(vault)

    @property
    def vault(self) -> ObsVaultStore:
        return self._vault

    @property
    def coordinator(self) -> SlotReconcileCoordinator:
        return self._coordinator

    @property
    def occupancy(self) -> SlotOccupancyService:
        return self._occupancy

    def dispatch(
        self, method: str, path: str, *, body: dict[str, Any] | None = None, query: dict[str, list[str]] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Dispatch an API call and return (http_status_code, json_payload)."""
        norm_method = method.upper()
        parsed = urlparse(path)
        route_path = parsed.path.rstrip("/") or "/"
        query_params = query if query is not None else parse_qs(parsed.query)

        if norm_method == "GET" and route_path == "/healthz":
            return self._handle_healthz()
        if norm_method == "GET" and route_path == "/routes":
            return HTTPStatus.OK.value, {"routes": list(ROUTE_TABLE)}
        if norm_method == "POST" and route_path == "/api/vlbi/slots":
            return self._handle_post_slots(body or {})
        if norm_method == "GET" and route_path == "/api/vlbi/versions":
            return self._handle_get_versions()
        if norm_method == "POST" and route_path == "/api/vlbi/rollback":
            return self._handle_post_rollback(body or {})
        if norm_method == "GET" and route_path == "/api/vlbi/reconcile":
            batch_vals = query_params.get("batch_id")
            version_vals = query_params.get("version")
            return self._handle_get_reconcile(
                batch_vals[0] if batch_vals else None,
                version_vals[0] if version_vals else None,
            )
        if norm_method == "POST" and route_path in (
            "/api/vlbi/occupancy", "/api/vlbi/occupancy/submit",
            "/api/vlbi/occupancy/schedule", "/api/vlbi/occupancy/allocate",
        ):
            return self._handle_post_occupancy_submit(body or {})
        if norm_method == "GET" and route_path == "/api/vlbi/occupancy":
            return self._handle_get_occupancy(query_params)
        if norm_method == "POST" and route_path == "/api/vlbi/occupancy/book":
            return self._handle_post_occupancy_book(body or {})
        if norm_method == "POST" and route_path in (
            "/api/vlbi/occupancy/withdraw", "/api/vlbi/station-withdraw",
            "/api/vlbi/withdraw", "/api/vlbi/stations/withdraw",
        ):
            return self._handle_post_occupancy_withdraw(body or {})
        if norm_method == "POST" and route_path == "/api/vlbi/occupancy/rollback":
            return self._handle_post_occupancy_rollback(body or {})
        if norm_method == "GET" and route_path == "/api/vlbi/occupancy/reconcile":
            version_vals = query_params.get("version")
            return self._handle_get_occupancy_reconcile(version_vals[0] if version_vals else None)
        if norm_method == "GET" and route_path == "/api/vlbi/occupancy/events":
            batch_vals = query_params.get("batch_id")
            return self._handle_get_occupancy_events(batch_vals[0] if batch_vals else None)
        return HTTPStatus.NOT_FOUND.value, {"error": "route_not_found", "method": norm_method, "path": route_path}

    def _handle_healthz(self) -> tuple[int, dict[str, Any]]:
        active = self._vault.get_active_version()
        return HTTPStatus.OK.value, {
            "status": "ok", "service": "vlbi_slot_ranker", "active_version": active.version_id,
            "step_index": active.step_index, "active_quarantine_count": len(self._vault.list_active_quarantine()),
            "active_occupancy_count": len(self._vault.list_occupancy()),
        }

    def _handle_post_slots(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        batch_id = str(payload.get("batch_id", "")).strip()
        raw_slots = payload.get("slots")
        if not batch_id:
            return HTTPStatus.BAD_REQUEST.value, {"error": "batch_id is required"}
        if not isinstance(raw_slots, list) or not raw_slots:
            return HTTPStatus.BAD_REQUEST.value, {"error": "slots must be a non-empty list"}
        try:
            candidates = [AntennaSlotCandidate.from_dict(item) for item in raw_slots]
        except (KeyError, TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST.value, {"error": f"invalid slot payload: {exc}"}

        try:
            result = self._coordinator.process_schedule_batch(
                batch_id=batch_id,
                candidates=candidates,
                cutoff_ts=int(payload["cutoff_ts"]) if payload.get("cutoff_ts") is not None else None,
                micro_batch_size=int(payload.get("micro_batch_size", 8)),
                execution_mode=str(payload.get("execution_mode", "micro_batch")),
                expected_version=str(payload["expected_version"]) if payload.get("expected_version") is not None else None,
                top_k=int(payload.get("top_k", 10)),
                commit=bool(payload.get("commit", True)),
            )
        except OptimisticLockConflictError as exc:
            return HTTPStatus.CONFLICT.value, {
                "error": "optimistic_lock_conflict", "expected_version": exc.expected_version,
                "actual_version": exc.actual_version, "message": str(exc),
            }
        except ValueError as exc:
            return HTTPStatus.BAD_REQUEST.value, {"error": str(exc)}
        return HTTPStatus.OK.value, result.to_dict()

    def _handle_get_versions(self) -> tuple[int, dict[str, Any]]:
        active = self._vault.get_active_version()
        return HTTPStatus.OK.value, {
            "active_version": active.version_id,
            "versions": [v.to_dict() for v in self._vault.list_versions()],
            "active_quarantine": [q.to_dict() for q in self._vault.list_active_quarantine()],
        }

    def _handle_post_rollback(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        target_version = str(payload.get("target_version", "")).strip()
        if not target_version:
            return HTTPStatus.BAD_REQUEST.value, {"error": "target_version is required"}
        try:
            receipt = self._vault.rollback_to_version(target_version)
        except VaultNotFoundError as exc:
            return HTTPStatus.NOT_FOUND.value, {"error": str(exc)}
        return HTTPStatus.OK.value, {"rollback": receipt.to_dict()}

    def _handle_get_reconcile(self, batch_id: str | None, version: str | None = None) -> tuple[int, dict[str, Any]]:
        if version is not None and not batch_id:
            receipt = self._vault.get_commit_for_result_version(version)
            if receipt is None:
                return HTTPStatus.NOT_FOUND.value, {"error": "reconcile_record_not_found", "version": version}
            return HTTPStatus.OK.value, {
                "batch_id": receipt.batch_id, "status": receipt.status, "base_version": receipt.base_version,
                "result_version": receipt.result_version, "reconcile": receipt.reconcile_summary,
            }
        if batch_id:
            receipt = self._vault.get_commit_log(batch_id)
            if receipt is None:
                return HTTPStatus.NOT_FOUND.value, {"error": "reconcile_record_not_found", "batch_id": batch_id}
        else:
            # Default reconciliation view follows the active version: after a rollback the
            # returned summary corresponds to the restored version rather than the newest
            # historical batch.
            active = self._vault.get_active_version()
            receipt = self._vault.get_commit_for_result_version(active.version_id)
            if receipt is None:
                receipt = self._vault.get_commit_log(None)
            if receipt is None:
                return HTTPStatus.NOT_FOUND.value, {"error": "reconcile_record_not_found"}
        return HTTPStatus.OK.value, {
            "batch_id": receipt.batch_id, "status": receipt.status, "base_version": receipt.base_version,
            "result_version": receipt.result_version, "reconcile": receipt.reconcile_summary,
        }

    # ------------------------------------------------- occupancy scheduling API
    @staticmethod
    def _occupancy_policy_from_payload(payload: dict[str, Any]) -> OccupancyPolicy:
        overrides: dict[str, Any] = {}
        if payload.get("min_baseline_stations") is not None:
            overrides["min_baseline_stations"] = int(payload["min_baseline_stations"])
        if payload.get("score_tie_precision") is not None:
            overrides["score_tie_precision"] = int(payload["score_tie_precision"])
        if payload.get("priority_mode") is not None:
            overrides["priority_mode"] = str(payload["priority_mode"])
        if payload.get("require_baseline") is not None:
            overrides["require_baseline"] = bool(payload["require_baseline"])
        return OccupancyPolicy(**overrides) if overrides else OccupancyPolicy()

    def _handle_post_occupancy_submit(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        batch_id = str(payload.get("batch_id", "")).strip()
        if not batch_id:
            return HTTPStatus.BAD_REQUEST.value, {"error": "batch_id is required"}
        mode = str(payload.get("submission_mode", payload.get("execution_mode", "whole_window")))
        if mode in ("full_window", "window"):
            mode = "whole_window"
        if mode in ("station_shard", "sharded", "by_station", "per_station"):
            mode = "station_sharded"
        policy = self._occupancy_policy_from_payload(payload)
        cutoff = int(payload["cutoff_ts"]) if payload.get("cutoff_ts") is not None else None
        commit = bool(payload.get("commit", True))
        expected = str(payload["expected_version"]) if payload.get("expected_version") is not None else None

        try:
            station_shards = payload.get("station_shards", payload.get("shards"))
            if isinstance(station_shards, dict) and station_shards:
                shards: dict[str, list[dict[str, Any]]] = {}
                for station, group in station_shards.items():
                    if not isinstance(group, list):
                        return HTTPStatus.BAD_REQUEST.value, {
                            "error": f"station_shards['{station}'] must be a list of slots"
                        }
                    shards[str(station)] = group
                result = self._occupancy.submit_station_shards(
                    batch_id=batch_id, shards=shards, cutoff_ts=cutoff,
                    expected_version=expected, commit=commit, policy=policy,
                )
            elif isinstance(station_shards, list) and station_shards:
                shards_list: list[tuple[str, list[dict[str, Any]]]] = []
                for item in station_shards:
                    if not isinstance(item, dict):
                        return HTTPStatus.BAD_REQUEST.value, {"error": "each station shard must be an object"}
                    station = str(item.get("station_code", item.get("station", ""))).strip()
                    group = item.get("slots", item.get("candidates", item.get("records")))
                    if not station or not isinstance(group, list):
                        return HTTPStatus.BAD_REQUEST.value, {
                            "error": "each station shard requires station_code and a slots list"
                        }
                    shards_list.append((station, group))
                result = self._occupancy.submit_station_shards(
                    batch_id=batch_id, shards=shards_list, cutoff_ts=cutoff,
                    expected_version=expected, commit=commit, policy=policy,
                )
            else:
                raw_slots = payload.get("slots")
                if not isinstance(raw_slots, list) or not raw_slots:
                    return HTTPStatus.BAD_REQUEST.value, {"error": "slots must be a non-empty list"}
                candidates = [AntennaSlotCandidate.from_dict(item) for item in raw_slots]
                if mode == "station_sharded":
                    shard_map: dict[str, list[AntennaSlotCandidate]] = {}
                    for candidate in candidates:
                        shard_map.setdefault(candidate.station_code.upper(), []).append(candidate)
                    result = self._occupancy.submit_station_shards(
                        batch_id=batch_id, shards=shard_map, cutoff_ts=cutoff,
                        expected_version=expected, commit=commit, policy=policy,
                    )
                else:
                    result = self._occupancy.submit_window(
                        batch_id=batch_id, candidates=candidates, cutoff_ts=cutoff,
                        submission_mode="whole_window", expected_version=expected,
                        commit=commit, policy=policy,
                    )
        except (KeyError, TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST.value, {"error": f"invalid occupancy payload: {exc}"}
        except OptimisticLockConflictError as exc:
            return HTTPStatus.CONFLICT.value, {
                "error": "optimistic_lock_conflict", "expected_version": exc.expected_version,
                "actual_version": exc.actual_version, "message": str(exc),
            }
        return HTTPStatus.OK.value, result.to_dict()

    def _handle_get_occupancy(self, query_params: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        def first(name: str) -> str | None:
            vals = query_params.get(name)
            return vals[0] if vals else None

        window_raw = first("window_ts")
        window_ts = int(window_raw) if window_raw is not None else None
        bookings = self._occupancy.list_bookings(
            station_code=first("station_code"), proposal_id=first("proposal_id"), window_ts=window_ts,
        )
        active = self._vault.get_active_version()
        return HTTPStatus.OK.value, {
            "active_version": active.version_id,
            "booking_count": len(bookings),
            "bookings": [b.to_dict() for b in bookings],
        }

    def _handle_post_occupancy_book(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            raw_bookings = payload.get("bookings")
            if isinstance(raw_bookings, list) and raw_bookings:
                succeeded, conflicts = self._occupancy.book_many(
                    raw_bookings, batch_id=str(payload.get("batch_id", "direct-book-many"))
                )
                status = HTTPStatus.OK.value if not conflicts else HTTPStatus.CONFLICT.value
                return status, {
                    "accepted": [b.to_dict() for b in succeeded],
                    "conflicts": [
                        {"station_code": c.station_code, "window_ts": c.window_ts,
                         "existing_proposal": c.existing_proposal, "incoming_proposal": c.incoming_proposal,
                         "error": "occupancy_conflict", "message": str(c)}
                        for c in conflicts
                    ],
                }
            booking = self._occupancy.book(
                proposal_id=str(payload["proposal_id"]), station_code=str(payload["station_code"]),
                window_ts=int(payload["window_ts"]),
                priority_score=float(payload.get("priority_score", 0.0)),
                science_merit_score=float(payload.get("science_merit_score", 0.0)),
                batch_id=str(payload.get("batch_id", "direct-book")),
                source=str(payload.get("source", "direct_book")),
            )
        except KeyError as exc:
            return HTTPStatus.BAD_REQUEST.value, {"error": f"missing required field: {exc.args[0]}"}
        except (TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST.value, {"error": f"invalid book payload: {exc}"}
        except OccupancyConflictError as exc:
            return HTTPStatus.CONFLICT.value, {
                "error": "occupancy_conflict", "station_code": exc.station_code,
                "window_ts": exc.window_ts, "existing_proposal": exc.existing_proposal,
                "incoming_proposal": exc.incoming_proposal, "message": str(exc),
            }
        return HTTPStatus.OK.value, {"booking": booking.to_dict()}

    def _handle_post_occupancy_withdraw(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        station = str(payload.get("station_code", "")).strip()
        if not station:
            return HTTPStatus.BAD_REQUEST.value, {"error": "station_code is required"}
        window_raw = payload.get("window_ts")
        window_ts = int(window_raw) if window_raw is not None else None
        cutoff = int(payload["cutoff_ts"]) if payload.get("cutoff_ts") is not None else None
        policy = self._occupancy_policy_from_payload(payload)
        candidates: list[AntennaSlotCandidate] = []
        raw_slots = payload.get("candidates", payload.get("slots"))
        if isinstance(raw_slots, list):
            try:
                candidates = [AntennaSlotCandidate.from_dict(item) for item in raw_slots]
            except (KeyError, TypeError, ValueError) as exc:
                return HTTPStatus.BAD_REQUEST.value, {"error": f"invalid withdrawal candidates: {exc}"}
        try:
            result = self._occupancy.withdraw_station(
                station, window_ts=window_ts, reason=str(payload.get("reason", "station_withdrawn")),
                batch_id=str(payload["batch_id"]) if payload.get("batch_id") else None,
                candidates=candidates, cutoff_ts=cutoff,
                expected_version=str(payload["expected_version"]) if payload.get("expected_version") is not None else None,
                commit=bool(payload.get("commit", True)), policy=policy,
            )
        except (TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST.value, {"error": str(exc)}
        except OptimisticLockConflictError as exc:
            return HTTPStatus.CONFLICT.value, {
                "error": "optimistic_lock_conflict", "expected_version": exc.expected_version,
                "actual_version": exc.actual_version, "message": str(exc),
            }
        except VaultNotFoundError as exc:
            return HTTPStatus.NOT_FOUND.value, {"error": str(exc)}
        return HTTPStatus.OK.value, result.to_dict()

    def _handle_post_occupancy_rollback(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        target_version = str(payload.get("target_version", "")).strip()
        if not target_version:
            return HTTPStatus.BAD_REQUEST.value, {"error": "target_version is required"}
        try:
            result = self._occupancy.rollback_to_version(target_version)
        except VaultNotFoundError as exc:
            return HTTPStatus.NOT_FOUND.value, {"error": str(exc)}
        return HTTPStatus.OK.value, result.to_dict()

    def _handle_get_occupancy_reconcile(self, version: str | None) -> tuple[int, dict[str, Any]]:
        try:
            report = self._occupancy.reconcile_occupancy(version)
        except VaultNotFoundError as exc:
            return HTTPStatus.NOT_FOUND.value, {"error": str(exc)}
        return HTTPStatus.OK.value, report.to_dict()

    def _handle_get_occupancy_events(self, batch_id: str | None) -> tuple[int, dict[str, Any]]:
        return HTTPStatus.OK.value, {"events": self._vault.list_occupancy_events(batch_id=batch_id)}


class VlbiThreadingHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying the VlbiApiApplication instance."""

    allow_reuse_address = True
    # Concurrent scheduling bursts (many station submissions landing at once) must not be
    # dropped at the accept queue before the serialized occupancy transaction runs.
    request_queue_size = 128
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], app: VlbiApiApplication) -> None:
        self.api_app = app
        super().__init__(server_address, _VlbiRequestHandler)


class _VlbiRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP request handler delegating directly to VlbiApiApplication."""

    server: VlbiThreadingHTTPServer

    def log_message(self, format: str, *args: object) -> None:
        return

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> tuple[dict[str, Any] | None, str | None]:
        try:
            length = int(self.headers.get("Content-Length", "0").strip())
        except ValueError:
            return None, "invalid Content-Length header"
        if length <= 0:
            return {}, None
        try:
            parsed = json.loads(self.rfile.read(length).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return None, f"malformed JSON body: {exc}"
        return (parsed, None) if isinstance(parsed, dict) else (None, "JSON request body must be an object")

    def do_GET(self) -> None:
        code, payload = self.server.api_app.dispatch("GET", self.path)
        self._send_json(code, payload)

    def do_POST(self) -> None:
        body, err = self._read_json_body()
        if err is not None:
            self._send_json(HTTPStatus.BAD_REQUEST.value, {"error": err})
            return
        code, payload = self.server.api_app.dispatch("POST", self.path, body=body)
        self._send_json(code, payload)


def create_http_server(
    host: str = "127.0.0.1", port: int = 18492, *, db_path: str | Path | None = None,
) -> tuple[VlbiThreadingHTTPServer, ObsVaultStore]:
    """Instantiate a ThreadingHTTPServer bound to host:port and backed by SQLite WAL."""
    resolved_db = db_path if db_path is not None else os.environ.get("VLBI_DB_PATH", ":memory:")
    vault = ObsVaultStore(resolved_db)
    return VlbiThreadingHTTPServer((host, int(port)), VlbiApiApplication(vault)), vault


def serve_forever(host: str = "0.0.0.0", port: int = 18492, db_path: str | Path | None = None) -> None:
    """Run the VLBI slot ranker HTTP API until interrupted."""
    server, vault = create_http_server(host, port, db_path=db_path)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        vault.close()
