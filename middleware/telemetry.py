"""Thread-safe observability, distributed trace store, and latency percentile metrics."""
from __future__ import annotations

import math
import threading
import time
from collections import defaultdict, deque
from typing import Any, Deque, Dict, List

from .models import ExecutionTrace


def _percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    idx = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return round(sorted_vals[lo], 2)
    frac = idx - lo
    return round(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac, 2)


class TelemetryStore:
    """Tracks traces, per-route SLA metrics, retries, errors, and rolling latency percentiles."""

    def __init__(self, max_traces: int = 400):
        self._lock = threading.Lock()
        self._traces: Deque[ExecutionTrace] = deque(maxlen=max_traces)
        self._latencies: Deque[float] = deque(maxlen=5000)
        self._route_latencies: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=1000))
        self._route_counts: Dict[str, Dict[str, int]] = defaultdict(
            lambda: {"total": 0, "success": 0, "failed": 0, "retries": 0}
        )
        self.total_requests = 0
        self.success_requests = 0
        self.failed_requests = 0
        self.rate_limited_requests = 0
        self.deduplicated_requests = 0
        self.circuit_open_rejections = 0
        self.total_retries = 0
        self.started_at = time.time()

    def record(self, trace: ExecutionTrace) -> None:
        with self._lock:
            self._traces.appendleft(trace)
            self._latencies.append(trace.total_duration_ms)
            self._route_latencies[trace.route_id].append(trace.total_duration_ms)

            self.total_requests += 1
            self.total_retries += trace.retries_used
            rc = self._route_counts[trace.route_id]
            rc["total"] += 1
            rc["retries"] += trace.retries_used

            if trace.status == "SUCCESS":
                self.success_requests += 1
                rc["success"] += 1
            elif trace.status == "DEDUPLICATED":
                self.deduplicated_requests += 1
                self.success_requests += 1
                rc["success"] += 1
            elif trace.status == "RATE_LIMITED":
                self.rate_limited_requests += 1
                self.failed_requests += 1
                rc["failed"] += 1
            elif trace.status == "CIRCUIT_OPEN":
                self.circuit_open_rejections += 1
                self.failed_requests += 1
                rc["failed"] += 1
            else:
                self.failed_requests += 1
                rc["failed"] += 1

    def list_traces(self, limit: int = 40) -> List[Dict[str, Any]]:
        with self._lock:
            return [t.to_dict() for t in list(self._traces)[:limit]]

    def summary(self) -> Dict[str, Any]:
        with self._lock:
            lats = sorted(self._latencies)
            uptime = max(1.0, time.time() - self.started_at)
            success_rate = (self.success_requests / self.total_requests * 100.0) if self.total_requests else 100.0
            per_route = {}
            for route_id, counts in self._route_counts.items():
                r_lats = sorted(self._route_latencies[route_id])
                per_route[route_id] = {
                    **counts,
                    "p50_ms": _percentile(r_lats, 50),
                    "p95_ms": _percentile(r_lats, 95),
                    "p99_ms": _percentile(r_lats, 99),
                }
            return {
                "uptime_sec": round(uptime, 1),
                "total_requests": self.total_requests,
                "success_requests": self.success_requests,
                "failed_requests": self.failed_requests,
                "rate_limited_requests": self.rate_limited_requests,
                "deduplicated_requests": self.deduplicated_requests,
                "circuit_open_rejections": self.circuit_open_rejections,
                "total_retries": self.total_retries,
                "success_rate_pct": round(success_rate, 2),
                "latency_ms": {
                    "avg": round(sum(lats) / len(lats), 2) if lats else 0.0,
                    "p50": _percentile(lats, 50),
                    "p95": _percentile(lats, 95),
                    "p99": _percentile(lats, 99),
                },
                "per_route": per_route,
            }
