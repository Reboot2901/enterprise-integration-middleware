"""CLI utility to run live middleware benchmarks and generate an Enterprise Evaluation Report."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import threading
from urllib.request import ProxyHandler, Request, build_opener

from server import create_server


def main() -> None:
    parser = argparse.ArgumentParser(description="Run live middleware benchmarks & export evaluation report.")
    parser.add_argument("--requests", type=int, default=40, help="Requests per benchmark scenario")
    parser.add_argument("--concurrency", type=int, default=8, help="Concurrent worker threads")
    parser.add_argument("--export-md", type=str, default="", help="Optional path to save Markdown report")
    args = parser.parse_args()

    server, _ = create_server("127.0.0.1", 0)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    opener = build_opener(ProxyHandler({}))

    try:
        bench_req = Request(
            f"http://127.0.0.1:{port}/api/benchmarks/run",
            data=json.dumps({
                "scenario": "full_suite",
                "requests_per_scenario": args.requests,
                "concurrency": args.concurrency,
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        bench = json.loads(opener.open(bench_req, timeout=20).read().decode("utf-8"))

        print(f"Benchmark Run: {bench['run_id']} (avg {bench['overall_avg_rps']} RPS, {bench['overall_success_rate_pct']}% OK)")
        print("-" * 96)
        for s in bench["scenarios"]:
            lat = s["latency_ms"]
            print(
                f"{s['title']:<46} | {s['throughput_rps']:>7.1f} RPS | {s['success_rate_pct']:>6.2f}% OK | "
                f"p50={lat['p50']:>5.1f}ms p95={lat['p95']:>5.1f}ms p99={lat['p99']:>5.1f}ms | "
                f"retries={s['retries_executed']} dlq={s['dlq_captured']}"
            )

        rec_req = Request(
            f"http://127.0.0.1:{port}/api/evaluation/recommend",
            data=json.dumps({
                "monthly_api_calls_millions": 40,
                "connector_count": 20,
                "deployment_model": "hybrid",
                "legacy_soap_xml": True,
                "event_streaming_required": True,
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        rec = json.loads(opener.open(rec_req, timeout=10).read().decode("utf-8"))
        print("\nRecommended Pattern:", rec["recommended_pattern"])
        for layer, pick in rec["composite_stack"].items():
            print(f"  - {layer}: {pick['name']} (Fit {pick['fit_score']})")

        if args.export_md:
            exp_req = Request(
                f"http://127.0.0.1:{port}/api/evaluation/export",
                data=json.dumps({"format": "markdown"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            md = opener.open(exp_req, timeout=10).read().decode("utf-8")
            Path(args.export_md).write_text(md, encoding="utf-8")
            print(f"\nSaved Markdown report to {args.export_md}")
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
