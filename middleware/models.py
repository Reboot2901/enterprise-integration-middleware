"""Core data models for the Enterprise Integration Middleware."""
from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional
import time
import uuid


@dataclass
class IntegrationMessage:
    """Canonical message envelope traversing the middleware pipeline."""
    source_app: str
    route_id: str
    payload: Any
    content_type: str = "application/json"
    headers: Dict[str, str] = field(default_factory=dict)
    correlation_id: str = field(default_factory=lambda: f"corr-{uuid.uuid4().hex[:12]}")
    idempotency_key: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class FaultConfig:
    """Live fault-injection configuration for testing middleware resilience."""
    base_latency_ms: float = 15.0
    jitter_ms: float = 10.0
    failure_rate: float = 0.0  # 0.0 to 1.0
    force_down: bool = False
    timeout_rate: float = 0.0  # 0.0 to 1.0
    status_code_on_error: int = 503

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class RetryPolicy:
    max_attempts: int = 3
    base_delay_ms: float = 25.0
    max_delay_ms: float = 250.0
    backoff_multiplier: float = 2.0
    jitter_ratio: float = 0.2

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class CircuitBreakerPolicy:
    failure_threshold: int = 4
    recovery_timeout_sec: float = 8.0
    half_open_max_calls: int = 2

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class TraceStage:
    name: str
    status: str
    duration_ms: float
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class ExecutionTrace:
    correlation_id: str
    route_id: str
    pattern: str
    source_app: str
    target_apps: List[str]
    status: str  # SUCCESS, FAILED, RATE_LIMITED, UNAUTHORIZED, CIRCUIT_OPEN, DEDUPLICATED
    http_status: int
    total_duration_ms: float
    retries_used: int = 0
    stages: List[TraceStage] = field(default_factory=list)
    request_preview: Any = None
    transformed_preview: Any = None
    response_preview: Any = None
    error: Optional[str] = None
    timestamp: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["stages"] = [s.to_dict() for s in self.stages]
        return data


@dataclass
class DeadLetterItem:
    dlq_id: str
    correlation_id: str
    route_id: str
    target_app: str
    reason: str
    attempts: int
    message: Dict[str, Any]
    created_at: float = field(default_factory=time.time)
    replayed: bool = False
    replayed_at: Optional[float] = None
    replay_status: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
