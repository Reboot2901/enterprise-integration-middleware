"""Runnable HTTP Server for the Enterprise Integration Middleware Prototype & Evaluation Harness."""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
from pathlib import Path
from typing import Any, Dict, Tuple
from urllib.parse import parse_qs, urlparse

from middleware.evaluator import MiddlewareEvaluator
from middleware.router import IntegrationMiddlewareHub, ROUTES_CATALOG


ROOT_DIR = Path(__file__).resolve().parent
WEB_DIR = ROOT_DIR / "web"

PATH_TO_ROUTE = {r["path"]: r["route_id"] for r in ROUTES_CATALOG}


class MiddlewareAppState:
    def __init__(self) -> None:
        self.hub = IntegrationMiddlewareHub()
        self.evaluator = MiddlewareEvaluator(self.hub)


def create_handler(state: MiddlewareAppState):
    class RequestHandler(BaseHTTPRequestHandler):
        server_version = "EnterpriseMiddlewareHub/1.0"

        def log_message(self, format: str, *args: Any) -> None:
            # Keep stdout clean unless debugging
            if os.environ.get("MIDDLEWARE_DEBUG") == "1":
                super().log_message(format, *args)

        def _send_json(self, status: int, data: Any) -> None:
            body = json.dumps(data, indent=2).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Idempotency-Key")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.end_headers()
            self.wfile.write(body)

        def _send_text(self, status: int, text: str, content_type: str = "text/markdown; charset=utf-8") -> None:
            body = text.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            if not raw:
                return {}
            return json.loads(raw.decode("utf-8"))

        def do_OPTIONS(self) -> None:
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Idempotency-Key")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.end_headers()

        def _serve_static(self, req_path: str) -> None:
            rel = "index.html" if req_path in ("/", "") else req_path.lstrip("/")
            target = (WEB_DIR / rel).resolve()
            if not str(target).startswith(str(WEB_DIR.resolve())) or not target.is_file():
                self._send_json(404, {"error": "Not found"})
                return
            ctype, _ = mimetypes.guess_type(str(target))
            data = target.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", ctype or "application/octet-stream")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            if path == "/api/health":
                self._send_json(200, {"status": "ok", "service": "enterprise-integration-middleware"})
                return

            if path == "/api/overview":
                self._send_json(200, {
                    "routes": state.hub.list_routes(),
                    "connectors": state.hub.list_connectors(),
                    "event_bus": state.hub.event_bus.snapshot(),
                    "telemetry": state.hub.telemetry.summary(),
                    "rate_limiter": state.hub.rate_limiter.status(),
                    "dlq_depth": state.hub.dlq.depth(),
                    "benchmark_history": state.evaluator.benchmark_history[:5],
                })
                return

            if path == "/api/routes":
                self._send_json(200, {"routes": state.hub.list_routes()})
                return

            if path == "/api/connectors":
                self._send_json(200, {"connectors": state.hub.list_connectors()})
                return

            if path == "/api/traces":
                limit = int(qs.get("limit", ["40"])[0])
                self._send_json(200, {"traces": state.hub.telemetry.list_traces(limit=limit)})
                return

            if path == "/api/dlq":
                limit = int(qs.get("limit", ["50"])[0])
                self._send_json(200, {"depth": state.hub.dlq.depth(), "items": state.hub.dlq.list_items(limit=limit)})
                return

            if path == "/api/benchmarks/history":
                self._send_json(200, {"history": state.evaluator.benchmark_history})
                return

            if path == "/api/evaluation/platforms":
                category = qs.get("category", ["All"])[0]
                self._send_json(200, state.evaluator.score_platforms(category_filter=category))
                return

            self._serve_static(path)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json_body()
            except json.JSONDecodeError as exc:
                self._send_json(400, {"error": f"Invalid JSON payload: {exc}"})
                return

            # Direct Gateway route invocation (/gateway/v1/...)
            if path in PATH_TO_ROUTE:
                route_id = PATH_TO_ROUTE[path]
                api_key = self.headers.get("X-API-Key") or body.get("_api_key") or "ent-key-partner-01"
                idem_key = self.headers.get("Idempotency-Key") or body.get("_idempotency_key")
                status, resp = state.hub.dispatch(
                    route_id=route_id,
                    payload=body,
                    api_key=api_key,
                    idempotency_key=idem_key,
                    source_app="gateway-http",
                )
                self._send_json(status, resp)
                return

            # Playground dispatch endpoint
            if path == "/api/dispatch":
                route_id = str(body.get("route_id", "order-to-erp-xml"))
                payload = body.get("payload", {})
                api_key = body.get("api_key", "ent-key-partner-01")
                idem_key = body.get("idempotency_key") or None
                status, resp = state.hub.dispatch(
                    route_id=route_id,
                    payload=payload,
                    api_key=api_key,
                    idempotency_key=idem_key,
                    source_app="dashboard-tester",
                )
                self._send_json(status, resp)
                return

            # Fault injection per connector
            if path.startswith("/api/connectors/") and path.endswith("/faults"):
                parts = path.strip("/").split("/")
                if len(parts) == 4:
                    cid = parts[2]
                    try:
                        updated = state.hub.update_connector_faults(cid, body)
                        self._send_json(200, {"connector_id": cid, "faults": updated})
                    except KeyError as ke:
                        self._send_json(404, {"error": str(ke)})
                    return

            if path == "/api/connectors/reset-all":
                state.hub.reset_all_faults()
                self._send_json(200, {"status": "reset", "connectors": state.hub.list_connectors()})
                return

            if path.startswith("/api/circuit-breakers/") and path.endswith("/reset"):
                parts = path.strip("/").split("/")
                if len(parts) == 4:
                    cid = parts[2]
                    try:
                        snap = state.hub.reset_circuit_breaker(cid)
                        self._send_json(200, {"circuit_breaker": snap})
                    except KeyError as ke:
                        self._send_json(404, {"error": str(ke)})
                    return

            if path.startswith("/api/dlq/") and path.endswith("/replay"):
                parts = path.strip("/").split("/")
                if len(parts) == 4:
                    dlq_id = parts[2]
                    status, resp = state.hub.replay_dlq_item(dlq_id)
                    self._send_json(status, resp)
                    return

            if path == "/api/dlq/clear":
                cleared = state.hub.dlq.clear()
                self._send_json(200, {"cleared": cleared})
                return

            if path == "/api/benchmarks/run":
                scenario = str(body.get("scenario", "full_suite"))
                reqs = int(body.get("requests_per_scenario", 40))
                conc = int(body.get("concurrency", 8))
                res = state.evaluator.run_live_benchmark(
                    scenario=scenario,
                    requests_per_scenario=reqs,
                    concurrency=conc,
                )
                self._send_json(200, res)
                return

            if path == "/api/evaluation/score":
                weights = body.get("weights")
                category = body.get("category", "All")
                self._send_json(200, state.evaluator.score_platforms(weights=weights, category_filter=category))
                return

            if path == "/api/evaluation/recommend":
                self._send_json(200, state.evaluator.recommend_architecture(body))
                return

            if path == "/api/evaluation/tco":
                self._send_json(200, state.evaluator.estimate_tco(body))
                return

            if path == "/api/evaluation/export":
                fmt = str(body.get("format", "markdown")).lower()
                weights = body.get("weights")
                profile = body.get("profile")
                if fmt == "json":
                    self._send_json(200, {
                        "scorecard": state.evaluator.score_platforms(weights=weights),
                        "recommendation": state.evaluator.recommend_architecture(profile or {}),
                        "tco": state.evaluator.estimate_tco(profile or {}),
                        "telemetry": state.hub.telemetry.summary(),
                        "latest_benchmark": state.evaluator.benchmark_history[0] if state.evaluator.benchmark_history else None,
                    })
                else:
                    md = state.evaluator.export_markdown_report(weights=weights, profile=profile)
                    self._send_text(200, md, "text/markdown; charset=utf-8")
                return

            self._send_json(404, {"error": f"Unknown endpoint: {path}"})

    return RequestHandler


def create_server(host: str = "127.0.0.1", port: int = 8765) -> Tuple[ThreadingHTTPServer, MiddlewareAppState]:
    state = MiddlewareAppState()
    server = ThreadingHTTPServer((host, port), create_handler(state))
    return server, state


def main() -> None:
    parser = argparse.ArgumentParser(description="Enterprise Integration Middleware Prototype & Evaluation Harness")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    server, _ = create_server(args.host, args.port)
    print(f"Enterprise Integration Middleware Hub & Evaluator listening at http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down middleware server...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
