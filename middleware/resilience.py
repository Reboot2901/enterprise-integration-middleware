"""Enterprise resilience primitives: Rate Limiter, Circuit Breaker, Retry with Backoff, Idempotency, DLQ."""
from __future__ import annotations

import random
import threading
import time
import uuid
from collections import deque
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from .models import CircuitBreakerPolicy, DeadLetterItem, RetryPolicy


class CircuitOpenError(RuntimeError):
    """Raised when a target connector's circuit breaker is OPEN."""


class RateLimitExceededError(RuntimeError):
    """Raised when a client exceeds its token bucket rate limit."""


class TokenBucketRateLimiter:
    """Thread-safe per-key token bucket rate limiter."""

    def __init__(self, capacity: int = 120, refill_per_sec: float = 60.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._lock = threading.Lock()
        self._buckets: Dict[str, Tuple[float, float]] = {}  # key -> (tokens, last_ts)

    def allow(self, key: str, cost: float = 1.0) -> Tuple[bool, float]:
        now = time.monotonic()
        with self._lock:
            tokens, last_ts = self._buckets.get(key, (float(self.capacity), now))
            elapsed = max(0.0, now - last_ts)
            tokens = min(float(self.capacity), tokens + elapsed * self.refill_per_sec)
            if tokens >= cost:
                tokens -= cost
                self._buckets[key] = (tokens, now)
                return True, round(tokens, 2)
            self._buckets[key] = (tokens, now)
            return False, round(tokens, 2)

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "capacity": self.capacity,
                "refill_per_sec": self.refill_per_sec,
                "active_clients": len(self._buckets),
            }


class CircuitBreaker:
    """Thread-safe CLOSED -> OPEN -> HALF_OPEN circuit breaker."""

    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"

    def __init__(self, name: str, policy: Optional[CircuitBreakerPolicy] = None):
        self.name = name
        self.policy = policy or CircuitBreakerPolicy()
        self._lock = threading.Lock()
        self.state = self.CLOSED
        self.consecutive_failures = 0
        self.total_failures = 0
        self.total_successes = 0
        self.times_opened = 0
        self.opened_at: Optional[float] = None
        self.half_open_calls = 0

    def before_call(self) -> None:
        with self._lock:
            if self.state == self.OPEN:
                elapsed = time.monotonic() - (self.opened_at or 0.0)
                if elapsed >= self.policy.recovery_timeout_sec:
                    self.state = self.HALF_OPEN
                    self.half_open_calls = 0
                else:
                    remaining = round(self.policy.recovery_timeout_sec - elapsed, 2)
                    raise CircuitOpenError(
                        f"Circuit breaker '{self.name}' is OPEN (retry in {remaining}s)"
                    )
            if self.state == self.HALF_OPEN:
                if self.half_open_calls >= self.policy.half_open_max_calls:
                    raise CircuitOpenError(
                        f"Circuit breaker '{self.name}' HALF_OPEN probe limit reached"
                    )
                self.half_open_calls += 1

    def record_success(self) -> None:
        with self._lock:
            self.total_successes += 1
            self.consecutive_failures = 0
            if self.state == self.HALF_OPEN:
                self.state = self.CLOSED
                self.opened_at = None
                self.half_open_calls = 0

    def record_failure(self) -> None:
        with self._lock:
            self.total_failures += 1
            self.consecutive_failures += 1
            if self.state == self.HALF_OPEN or self.consecutive_failures >= self.policy.failure_threshold:
                if self.state != self.OPEN:
                    self.times_opened += 1
                self.state = self.OPEN
                self.opened_at = time.monotonic()
                self.half_open_calls = 0

    def reset(self) -> None:
        with self._lock:
            self.state = self.CLOSED
            self.consecutive_failures = 0
            self.opened_at = None
            self.half_open_calls = 0

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            cooldown_remaining = 0.0
            if self.state == self.OPEN and self.opened_at is not None:
                cooldown_remaining = max(0.0, self.policy.recovery_timeout_sec - (time.monotonic() - self.opened_at))
            return {
                "name": self.name,
                "state": self.state,
                "consecutive_failures": self.consecutive_failures,
                "failure_threshold": self.policy.failure_threshold,
                "recovery_timeout_sec": self.policy.recovery_timeout_sec,
                "cooldown_remaining_sec": round(cooldown_remaining, 2),
                "total_successes": self.total_successes,
                "total_failures": self.total_failures,
                "times_opened": self.times_opened,
            }


def execute_with_resilience(
    fn: Callable[[], Any],
    breaker: CircuitBreaker,
    retry_policy: RetryPolicy,
    skip_sleep: bool = False,
) -> Tuple[Any, int]:
    """Execute upstream call protected by circuit breaker and exponential backoff retries."""
    attempts = 0
    last_exc: Optional[Exception] = None

    for attempt in range(1, retry_policy.max_attempts + 1):
        attempts = attempt
        breaker.before_call()
        try:
            result = fn()
            breaker.record_success()
            return result, attempts - 1
        except CircuitOpenError:
            raise
        except Exception as exc:
            last_exc = exc
            breaker.record_failure()
            if attempt < retry_policy.max_attempts:
                if breaker.state == CircuitBreaker.OPEN:
                    raise CircuitOpenError(
                        f"Circuit breaker '{breaker.name}' tripped OPEN after attempt {attempt}: {exc}"
                    ) from exc
                if not skip_sleep:
                    delay_ms = min(
                        retry_policy.max_delay_ms,
                        retry_policy.base_delay_ms * (retry_policy.backoff_multiplier ** (attempt - 1)),
                    )
                    jitter = delay_ms * retry_policy.jitter_ratio * random.uniform(-1.0, 1.0)
                    time.sleep(max(0.001, (delay_ms + jitter) / 1000.0))

    assert last_exc is not None
    raise last_exc


class IdempotencyStore:
    """TTL-based idempotency cache preventing duplicate transaction processing."""

    def __init__(self, ttl_sec: float = 300.0, max_entries: int = 2000):
        self.ttl_sec = ttl_sec
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}

    def get(self, key: str) -> Optional[Dict[str, Any]]:
        now = time.time()
        with self._lock:
            entry = self._cache.get(key)
            if not entry:
                return None
            expires_at, response = entry
            if now > expires_at:
                del self._cache[key]
                return None
            return response

    def set(self, key: str, response: Dict[str, Any]) -> None:
        now = time.time()
        with self._lock:
            if len(self._cache) >= self.max_entries:
                oldest = min(self._cache.items(), key=lambda kv: kv[1][0])[0]
                del self._cache[oldest]
            self._cache[key] = (now + self.ttl_sec, response)


class DeadLetterQueue:
    """Thread-safe Dead Letter Queue with inspection, replay tracking, and purge."""

    def __init__(self, max_size: int = 500):
        self._lock = threading.Lock()
        self._items: Deque[DeadLetterItem] = deque(maxlen=max_size)

    def enqueue(
        self,
        correlation_id: str,
        route_id: str,
        target_app: str,
        reason: str,
        attempts: int,
        message: Dict[str, Any],
    ) -> DeadLetterItem:
        item = DeadLetterItem(
            dlq_id=f"dlq-{uuid.uuid4().hex[:10]}",
            correlation_id=correlation_id,
            route_id=route_id,
            target_app=target_app,
            reason=reason,
            attempts=attempts,
            message=message,
        )
        with self._lock:
            self._items.appendleft(item)
        return item

    def list_items(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            return [item.to_dict() for item in list(self._items)[:limit]]

    def get_item(self, dlq_id: str) -> Optional[DeadLetterItem]:
        with self._lock:
            for item in self._items:
                if item.dlq_id == dlq_id:
                    return item
        return None

    def mark_replayed(self, dlq_id: str, status: str) -> None:
        with self._lock:
            for item in self._items:
                if item.dlq_id == dlq_id:
                    item.replayed = True
                    item.replayed_at = time.time()
                    item.replay_status = status
                    return

    def clear(self) -> int:
        with self._lock:
            count = len(self._items)
            self._items.clear()
            return count

    def depth(self) -> int:
        with self._lock:
            return sum(1 for item in self._items if not item.replayed)
