"""Stdlib ThreadingHTTPServer API router for alpine snowgun nozzle optimization."""

from __future__ import annotations

import json
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

from snowgun_opt.config_reconcile import ConfigReconciler
from snowgun_opt.pipeline import SnowgunOptimizationEngine
from snowgun_opt.resort_store import DeliveryConflict, OptimisticVersionMismatch
from snowgun_opt.spray_accum import PolicyEpochError


class SnowgunRouter:
    """Method-based HTTP request router with direct in-process dispatch support."""

    ROUTE_SPEC: tuple[tuple[str, str, str], ...] = (
        ("GET", "/healthz", "handle_health"),
        ("GET", "/routes", "handle_routes"),
        ("GET", "/api/nozzle/state", "handle_state"),
        ("POST", "/api/nozzle/rank", "handle_rank"),
        ("POST", "/api/nozzle/rollback", "handle_rollback"),
        ("POST", "/api/nozzle/policy", "handle_policy"),
        ("POST", "/api/nozzle/parity", "handle_parity"),
        # Durable segmented delivery and restart-resume
        ("POST", "/api/nozzle/delivery/segment", "handle_delivery_segment"),
        ("POST", "/api/nozzle/delivery/submit", "handle_delivery_segment"),
        ("POST", "/api/nozzle/delivery/ingest", "handle_delivery_segment"),
        ("POST", "/api/nozzle/segment", "handle_delivery_segment"),
        ("POST", "/api/nozzle/batch/segment", "handle_delivery_segment"),
        ("POST", "/api/nozzle/delivery/finalize", "handle_delivery_finalize"),
        ("POST", "/api/nozzle/batch/finalize", "handle_delivery_finalize"),
        ("POST", "/api/nozzle/delivery/resume", "handle_delivery_resume"),
        ("POST", "/api/nozzle/batch/resume", "handle_delivery_resume"),
        ("GET", "/api/nozzle/delivery/batch", "handle_delivery_batch"),
        ("GET", "/api/nozzle/delivery/batches", "handle_delivery_batches"),
        ("GET", "/api/nozzle/batch/status", "handle_delivery_batch"),
        # Publish timing decisions, audit chain, and latest board
        ("POST", "/api/nozzle/publish", "handle_publish_decide"),
        ("GET", "/api/nozzle/publish", "handle_leaderboard"),
        ("POST", "/api/nozzle/publish/decide", "handle_publish_decide"),
        ("POST", "/api/nozzle/publish/leaderboard", "handle_publish_decide"),
        ("GET", "/api/nozzle/publish/decisions", "handle_publish_decisions"),
        ("GET", "/api/nozzle/publish/history", "handle_publish_decisions"),
        ("GET", "/api/nozzle/leaderboard", "handle_leaderboard"),
    )

    @staticmethod
    def _segment_index(body: dict[str, Any]) -> int:
        for key in (
            "segment_index", "segment_seq", "chunk_index", "chunk_seq",
            "part_index", "part_seq", "index", "seq",
        ):
            if body.get(key) is not None:
                return int(body[key] or 0)
        return 0

    @staticmethod
    def _segment_total(body: dict[str, Any]) -> int | None:
        for key in (
            "segment_total", "segments_total", "chunk_total", "part_total",
            "total_segments", "total_parts", "num_segments", "n_segments", "total",
        ):
            if body.get(key) is not None:
                return int(body[key])
        return None

    @staticmethod
    def _batch_id(body: dict[str, Any]) -> str | None:
        for key in ("batch_id", "delivery_id", "session_id", "stream_id", "batch_key"):
            value = body.get(key)
            if value is not None and str(value).strip():
                return str(value)
        return None

    @staticmethod
    def _board_key(body: dict[str, Any]) -> str | None:
        for key in ("board_key", "board_id", "leaderboard_key"):
            value = body.get(key)
            if value is not None and str(value).strip():
                return str(value)
        return None

    def __init__(self, engine: SnowgunOptimizationEngine) -> None:
        self._engine = engine
        self._lookup = {(verb, path): name for verb, path, name in self.ROUTE_SPEC}

    def dispatch(
        self,
        http_method: str,
        url_path: str,
        raw_body: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        """Invoke a route handler directly in memory and return (status_code, json_dict)."""
        parsed_url = urlsplit(url_path)
        clean_path = parsed_url.path
        verb = http_method.strip().upper()
        fn_name = self._lookup.get((verb, clean_path))
        if fn_name is None:
            return 404, {"code": "not_found", "verb": verb, "endpoint": clean_path}

        body_obj: dict[str, Any] = {}
        if raw_body:
            try:
                parsed = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return 400, {"code": "malformed_json", "message": str(exc)}
            if not isinstance(parsed, dict):
                return 400, {"code": "body_not_object"}
            body_obj = parsed

        # Query parameters are merged for GET-style diagnostic endpoints (body wins on conflict).
        query = parse_qs(parsed_url.query, keep_blank_values=True)
        if query:
            query_obj = {key: values[-1] for key, values in query.items()}
            merged = dict(query_obj)
            merged.update(body_obj)
            body_obj = merged

        handler = getattr(self, fn_name)
        try:
            return handler(body_obj)
        except OptimisticVersionMismatch as exc:
            return 409, {"code": "epoch_conflict", "message": str(exc)}
        except DeliveryConflict as exc:
            return 409, {"code": "segment_conflict", "message": str(exc)}
        except sqlite3.OperationalError as exc:
            return 503, {"code": "store_busy", "message": str(exc)}
        except (PolicyEpochError, KeyError, ValueError, TypeError) as exc:
            return 400, {"code": "invalid_request", "message": str(exc)}

    def handle_health(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 200, {
            "ok": True,
            "module": "snowgun_opt",
            "policy_gen": self._engine.active_generation.policy_gen,
        }

    def handle_routes(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 200, {
            "endpoints": [{"verb": v, "path": p} for v, p, _ in self.ROUTE_SPEC],
        }

    def handle_state(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 200, self._engine.state_overview()

    def handle_rank(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        # Backward-compatible segmented extension of the existing optimization interface:
        # presence of segment/chunk index or batch_id routes the request into durable delivery.
        segmented = (
            "segment_index" in body
            or "chunk_index" in body
            or "part_index" in body
            or bool(body.get("segments") or body.get("parts"))
            or (body.get("batch_id") and "segment" in str(body.get("mode", "")))
        )
        if segmented:
            return 200, self._dispatch_segment_body(body)

        telemetry = body.get("telemetry")
        if telemetry is None:
            telemetry = self._engine.load_fixture_telemetry()
        if not isinstance(telemetry, list):
            raise ValueError("telemetry field must be a list")
        span = int(body.get("batch_span", 3))
        idem_key = body.get("idem_key")
        exp_ep = body.get("expected_epoch")
        res = self._engine.optimize_stream(
            telemetry_items=telemetry,
            batch_span=span,
            idem_key=str(idem_key) if idem_key else None,
            expected_epoch=int(exp_ep) if exp_ep is not None else None,
            policy_gen=body.get("policy_gen"),
        )
        return 200, res

    def handle_rollback(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if "target_epoch" not in body:
            raise ValueError("target_epoch is required")
        target_ep = int(body["target_epoch"])
        note = str(body.get("reason_note") or "api_rewind")
        return 200, self._engine.rollback_epoch(target_ep, note)

    def handle_policy(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        gen = str(body.get("policy_gen") or "").strip()
        if not gen:
            raise ValueError("policy_gen is required")
        return 200, self._engine.activate_generation(gen)

    def handle_parity(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        telemetry = body.get("telemetry")
        if telemetry is None:
            telemetry = self._engine.load_fixture_telemetry()
        span = int(body.get("batch_span", 3))
        policy_gen = body.get("policy_gen")
        gen = self._engine.store.load_policy(policy_gen) if policy_gen else self._engine.active_generation
        if gen is None:
            raise KeyError(f"Policy generation not found: {policy_gen}")
        reconciler = ConfigReconciler(gen)
        summary = reconciler.verify_five_modes(telemetry, batch_span=span)
        return 200, {
            "policy_gen": summary.policy_gen,
            "exact_match": summary.exact_match,
            "ranking_match": summary.ranking_match,
            "max_tick_delta": summary.max_tick_delta,
            "max_coeff_tick_delta": summary.max_coeff_tick_delta,
            "modes_checked": [s.mode_tag for s in summary.signatures],
        }

    # ------------------------------------------------------------------
    # Segmented delivery endpoints
    # ------------------------------------------------------------------

    def _dispatch_segment_body(self, body: dict[str, Any]) -> dict[str, Any]:
        """Submit one segment (with field aliases) or a bulk ``segments``/``parts`` array."""
        bulk = body.get("segments") or body.get("parts")
        if isinstance(bulk, list) and bulk:
            batch_id = body.get("batch_id")
            last: dict[str, Any] = {}
            summaries: list[dict[str, Any]] = []
            for idx, part in enumerate(bulk):
                if not isinstance(part, dict):
                    raise ValueError("each segment must be an object")
                part_body = dict(body)
                part_body.update(part)
                part_body.setdefault("segment_index", part.get("segment_index", idx))
                part_body.setdefault("segment_total", body.get("segment_total") or len(bulk))
                last = self._submit_one_segment(part_body)
                summaries.append({
                    "segment_index": last.get("segment_index", idx),
                    "accepted": last.get("accepted", True),
                    "complete": last.get("complete", False),
                    "status": last.get("status"),
                })
            if "top_configs" in last:
                last["bulk_segments"] = summaries
                return last
            return {
                "mode": "bulk_segments",
                "batch_id": batch_id,
                "submissions": summaries,
                "complete": all(s.get("complete") for s in summaries),
                "last": last,
            }
        return self._submit_one_segment(body)

    def _submit_one_segment(self, body: dict[str, Any]) -> dict[str, Any]:
        return self._engine.submit_delivery_segment(
            batch_id=self._batch_id(body),
            segment_index=self._segment_index(body),
            telemetry=body.get("telemetry"),
            segment_total=self._segment_total(body),
            batch_span=int(body.get("batch_span", 3)),
            policy_gen=body.get("policy_gen"),
            idem_key=str(body["idem_key"]) if body.get("idem_key") else None,
            note=body.get("note"),
            expected_slopes=(
                int(body["expected_slopes"]) if body.get("expected_slopes") is not None else None
            ),
            deadline_ts=(
                int(body["deadline_ts"]) if body.get("deadline_ts") is not None else None
            ),
            auto_finalize=bool(body.get("auto_finalize", True)),
        )

    def handle_delivery_segment(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        # A completing segment that auto-finalized carries the full rank envelope.
        return 200, self._dispatch_segment_body(body)

    def handle_delivery_finalize(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        batch_id = self._batch_id(body)
        if not batch_id:
            raise ValueError("batch_id is required")
        force = bool(body.get("force", True))
        return 200, self._engine.finalize_delivery_batch(batch_id, force=force)

    def handle_delivery_resume(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        batch_id = self._batch_id(body)
        if not batch_id:
            raise ValueError("batch_id is required")
        return 200, self._engine.resume_delivery_batch(batch_id)

    def handle_delivery_batch(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        batch_id = self._batch_id(body)
        if not batch_id:
            raise ValueError("batch_id is required")
        include_items = str(body.get("include_items", "")).lower() in {"1", "true", "yes"}
        return 200, self._engine.get_delivery_batch(batch_id, include_items=include_items)

    def handle_delivery_batches(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 200, {"batches": self._engine.list_resumable_batches()}

    # ------------------------------------------------------------------
    # Publish decision endpoints
    # ------------------------------------------------------------------

    def handle_publish_decide(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        res = self._engine.decide_publish(
            batch_id=self._batch_id(body),
            board_key=self._board_key(body),
            telemetry=body.get("telemetry"),
            deadline_ts=int(body["deadline_ts"]) if body.get("deadline_ts") is not None else None,
            min_coverage=float(body["min_coverage"]) if body.get("min_coverage") is not None else None,
            expected_parts=int(body["expected_parts"]) if body.get("expected_parts") is not None else None,
            expected_slopes=int(body["expected_slopes"]) if body.get("expected_slopes") is not None else None,
            now_ts=int(body["now_ts"]) if body.get("now_ts") is not None else None,
            policy_gen=body.get("policy_gen"),
            persist=bool(body.get("persist", True)),
        )
        return 200, res

    def handle_publish_decisions(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 200, {
            "decisions": self._engine.list_publish_decisions(
                board_key=self._board_key(body), batch_id=self._batch_id(body)
            )
        }

    def handle_leaderboard(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 200, self._engine.latest_leaderboard(
            board_key=self._board_key(body), batch_id=self._batch_id(body)
        )


def make_snowgun_server(
    engine: SnowgunOptimizationEngine,
    bind_host: str = "127.0.0.1",
    bind_port: int = 8000,
) -> ThreadingHTTPServer:
    """Instantiate a ThreadingHTTPServer wired to SnowgunRouter."""
    router = SnowgunRouter(engine)

    class _SnowgunHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self._serve("GET")

        def do_POST(self) -> None:
            self._serve("POST")

        def _serve(self, verb: str) -> None:
            size = int(self.headers.get("Content-Length", "0") or "0")
            raw = self.rfile.read(size) if size > 0 else b""
            try:
                code, obj = router.dispatch(verb, self.path, raw)
            except Exception as exc:  # pragma: no cover - last-resort connection guard
                code, obj = 500, {"code": "internal_error", "message": f"{type(exc).__name__}: {exc}"}
            blob = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(blob)))
            self.end_headers()
            self.wfile.write(blob)

        def log_message(self, fmt: str, *args: Any) -> None:
            return

    httpd = ThreadingHTTPServer((bind_host, bind_port), _SnowgunHandler)
    httpd.router = router  # type: ignore[attr-defined]
    return httpd
