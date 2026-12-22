"""Enterprise Integration Mediation Hub & EIP Router (Gateway, Transform, Scatter-Gather, Pub/Sub)."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from typing import Any, Dict, List, Optional, Tuple

from .connectors import (
    BaseConnector,
    BatchWarehouseEtlConnector,
    BillingPaymentConnector,
    CrmConnector,
    EventBusBroker,
    FraudRiskConnector,
    InventoryConnector,
    LegacyErpXmlConnector,
)
from .models import (
    CircuitBreakerPolicy,
    ExecutionTrace,
    IntegrationMessage,
    RetryPolicy,
    TraceStage,
)
from .resilience import (
    CircuitBreaker,
    CircuitOpenError,
    DeadLetterQueue,
    IdempotencyStore,
    TokenBucketRateLimiter,
    execute_with_resilience,
)
from .telemetry import TelemetryStore
from .transformers import (
    enrich_canonical_order,
    erp_xml_to_json,
    json_to_erp_xml,
    mask_pii,
    validate_order_payload,
)


VALID_API_KEYS = {
    "ent-key-partner-01": {"client": "B2B Partner Portal", "tier": "ENTERPRISE"},
    "ent-key-mobile-02": {"client": "Customer Mobile App", "tier": "STANDARD"},
    "ent-key-internal-99": {"client": "Internal Orchestrator", "tier": "SYSTEM"},
}


ROUTES_CATALOG = [
    {
        "route_id": "order-to-erp-xml",
        "path": "/gateway/v1/orders/erp-sync",
        "pattern": "Protocol Mediation (REST JSON -> SOAP/XML -> JSON)",
        "description": "Validates canonical order JSON, transforms to Legacy ERP SOAP/XML envelope, invokes on-prem ERP with retries & circuit breaker, and converts XML response back to JSON.",
        "targets": ["erp-legacy-xml"],
        "sample_payload": {
            "order_id": "ORD-2026-8841",
            "customer_id": "CUST-1001",
            "amount": 4250.00,
            "currency": "USD",
            "region": "US-EAST",
            "customer_email": "ops@acmeglobal.com",
            "credit_card": "4111-1111-1111-4242",
            "items": [{"sku": "SRV-RACK-01", "qty": 2, "price": 2125.00}],
        },
    },
    {
        "route_id": "order-content-router",
        "path": "/gateway/v1/orders/smart-route",
        "pattern": "Content-Based Router + Conditional Fraud Enrichment",
        "description": "Inspects order amount: high-value orders (>= $10,000) route through Fraud Risk Engine + Priority ERP + high_value Event Topic; standard orders go directly to Billing & ERP.",
        "targets": ["fraud-engine", "erp-legacy-xml", "billing-api", "event-bus"],
        "sample_payload": {
            "order_id": "ORD-2026-9901",
            "customer_id": "CUST-1003",
            "amount": 18500.00,
            "currency": "USD",
            "region": "APAC",
            "customer_email": "cfo@pacificretail.io",
            "items": [{"sku": "ENT-LIC-500", "qty": 1, "price": 18500.00}],
        },
    },
    {
        "route_id": "customer-360-scatter-gather",
        "path": "/gateway/v1/orchestrate/order-360",
        "pattern": "Scatter-Gather Multi-App Orchestration & Aggregation",
        "description": "Fans out a single API call concurrently across CRM, Inventory Microservice, Billing Gateway, and Legacy ERP XML, aggregating all responses into a unified composite payload.",
        "targets": ["crm-saas", "inventory-svc", "billing-api", "erp-legacy-xml"],
        "sample_payload": {
            "order_id": "ORD-2026-7712",
            "customer_id": "CUST-1002",
            "amount": 6400.00,
            "currency": "EUR",
            "region": "EU-NORTH",
            "items": [
                {"sku": "IOT-GW-20", "qty": 4, "price": 1200.00},
                {"sku": "SENS-PRO", "qty": 8, "price": 200.00},
            ],
        },
    },
    {
        "route_id": "event-fanout-pubsub",
        "path": "/gateway/v1/events/orders",
        "pattern": "Event-Driven Pub/Sub Fan-Out (Async Decoupling)",
        "description": "Masks PII, enriches event envelope, and publishes asynchronously to Event Bus topics with multi-consumer fan-out (analytics, notifications, audit ledger).",
        "targets": ["event-bus"],
        "sample_payload": {
            "order_id": "ORD-2026-5520",
            "customer_id": "CUST-1001",
            "amount": 1290.00,
            "currency": "USD",
            "customer_email": "buyer@acmeglobal.com",
            "ssn": "123-45-6789",
            "items": [{"sku": "CLD-ADDON", "qty": 3, "price": 430.00}],
        },
    },
    {
        "route_id": "api-gateway-passthrough",
        "path": "/gateway/v1/crm/accounts/lookup",
        "pattern": "API Gateway Fast Pass-Through (Auth + Rate Limit + Cache)",
        "description": "Low-latency API Gateway mediation with API key authentication, token-bucket throttling, circuit-breaker protection, and telemetry.",
        "targets": ["crm-saas"],
        "sample_payload": {
            "customer_id": "CUST-1001",
            "include_credit": True,
        },
    },
    {
        "route_id": "batch-etl-splitter-aggregator",
        "path": "/gateway/v1/batch/orders/import",
        "pattern": "Batch Integration (Camel-Style Splitter -> Chunked Bulk Load -> Aggregator)",
        "description": "Processes bulk order batches (JSON array or CSV lines): splits records, validates & transforms each row, isolates malformed records to DLQ without aborting the batch, loads valid chunks to Batch Warehouse ETL, and aggregates a job summary.",
        "targets": ["batch-warehouse-etl", "event-bus"],
        "sample_payload": {
            "batch_id": "NIGHTLY-ORDERS-2026-12-22",
            "chunk_size": 3,
            "source_format": "CSV_OR_JSON",
            "records": [
                {"order_id": "B-1001", "customer_id": "CUST-1001", "amount": 1250.0, "currency": "USD"},
                {"order_id": "B-1002", "customer_id": "CUST-1002", "amount": 4800.0, "currency": "EUR"},
                {"order_id": "B-1003", "customer_id": "CUST-1003", "amount": 15200.0, "currency": "USD"},
                {"order_id": "B-1004", "customer_id": "CUST-1001", "amount": 920.5, "currency": "USD"},
                {"order_id": "B-1005", "customer_id": "CUST-1002", "amount": -50.0, "currency": "BAD"},
                {"order_id": "B-1006", "customer_id": "CUST-1003", "amount": 3100.0, "currency": "USD"},
            ],
        },
    },
]


class IntegrationMiddlewareHub:
    """Runnable Enterprise Integration Middleware Hub."""

    def __init__(self) -> None:
        self.connectors: Dict[str, BaseConnector] = {
            "crm-saas": CrmConnector(),
            "erp-legacy-xml": LegacyErpXmlConnector(),
            "billing-api": BillingPaymentConnector(),
            "inventory-svc": InventoryConnector(),
            "fraud-engine": FraudRiskConnector(),
            "batch-warehouse-etl": BatchWarehouseEtlConnector(),
        }
        self.event_bus = EventBusBroker()
        self.breakers: Dict[str, CircuitBreaker] = {
            cid: CircuitBreaker(cid, CircuitBreakerPolicy(failure_threshold=4, recovery_timeout_sec=8.0))
            for cid in self.connectors
        }
        self.retry_policy = RetryPolicy(max_attempts=3, base_delay_ms=20.0, max_delay_ms=160.0)
        self.rate_limiter = TokenBucketRateLimiter(capacity=500, refill_per_sec=250.0)
        self.idempotency = IdempotencyStore(ttl_sec=300.0)
        self.dlq = DeadLetterQueue(max_size=500)
        self.telemetry = TelemetryStore(max_traces=400)
        self._executor = ThreadPoolExecutor(max_workers=16)

    def list_routes(self) -> List[Dict[str, Any]]:
        return ROUTES_CATALOG

    def list_connectors(self) -> List[Dict[str, Any]]:
        out = []
        for cid, conn in self.connectors.items():
            info = conn.info()
            info["circuit_breaker"] = self.breakers[cid].snapshot()
            out.append(info)
        return out

    def update_connector_faults(self, connector_id: str, patch: Dict[str, Any]) -> Dict[str, Any]:
        if connector_id not in self.connectors:
            raise KeyError(f"Unknown connector: {connector_id}")
        return self.connectors[connector_id].update_faults(patch)

    def reset_circuit_breaker(self, connector_id: str) -> Dict[str, Any]:
        if connector_id not in self.breakers:
            raise KeyError(f"Unknown circuit breaker: {connector_id}")
        self.breakers[connector_id].reset()
        return self.breakers[connector_id].snapshot()

    def reset_all_faults(self) -> None:
        for conn in self.connectors.values():
            conn.update_faults({"failure_rate": 0.0, "timeout_rate": 0.0, "force_down": False})
        for cb in self.breakers.values():
            cb.reset()

    def _call_connector(
        self,
        connector_id: str,
        payload: Any,
        correlation_id: str,
        fast_mode: bool = False,
    ) -> Tuple[Any, int]:
        conn = self.connectors[connector_id]
        breaker = self.breakers[connector_id]
        return execute_with_resilience(
            fn=lambda: conn.invoke(payload, correlation_id, fast_mode=fast_mode),
            breaker=breaker,
            retry_policy=self.retry_policy,
            skip_sleep=fast_mode,
        )

    def dispatch(
        self,
        route_id: str,
        payload: Dict[str, Any],
        api_key: Optional[str] = "ent-key-partner-01",
        idempotency_key: Optional[str] = None,
        source_app: str = "api-client",
        fast_mode: bool = False,
        bypass_rate_limit: bool = False,
    ) -> Tuple[int, Dict[str, Any]]:
        """Execute full Enterprise Integration Pipeline for a given route."""
        t0 = time.perf_counter()
        msg = IntegrationMessage(
            source_app=source_app,
            route_id=route_id,
            payload=payload,
            headers={"X-API-Key": api_key or ""},
            idempotency_key=idempotency_key,
        )
        stages: List[TraceStage] = []
        masked_request = mask_pii(payload)
        transformed_preview: Any = None
        retries_used = 0
        target_apps: List[str] = []

        route_meta = next((r for r in ROUTES_CATALOG if r["route_id"] == route_id), None)
        pattern_name = route_meta["pattern"] if route_meta else "Custom Route"

        # 1. Authentication Stage
        s0 = time.perf_counter()
        if not api_key or api_key not in VALID_API_KEYS:
            stages.append(TraceStage("auth_gateway", "FAILED", (time.perf_counter() - s0) * 1000.0, {"reason": "Invalid API Key"}))
            trace = ExecutionTrace(
                correlation_id=msg.correlation_id,
                route_id=route_id,
                pattern=pattern_name,
                source_app=source_app,
                target_apps=[],
                status="UNAUTHORIZED",
                http_status=401,
                total_duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                stages=stages,
                request_preview=masked_request,
                error="Unauthorized: missing or invalid X-API-Key",
            )
            self.telemetry.record(trace)
            return 401, {"error": trace.error, "correlation_id": msg.correlation_id, "trace": trace.to_dict()}
        client_info = VALID_API_KEYS[api_key]
        stages.append(TraceStage("auth_gateway", "OK", round((time.perf_counter() - s0) * 1000.0, 3), {"client": client_info["client"]}))

        # 2. Rate Limit Stage
        if not bypass_rate_limit:
            s0 = time.perf_counter()
            allowed, remaining = self.rate_limiter.allow(api_key)
            if not allowed:
                stages.append(TraceStage("rate_limiter", "REJECTED", round((time.perf_counter() - s0) * 1000.0, 3), {"remaining": remaining}))
                trace = ExecutionTrace(
                    correlation_id=msg.correlation_id,
                    route_id=route_id,
                    pattern=pattern_name,
                    source_app=source_app,
                    target_apps=[],
                    status="RATE_LIMITED",
                    http_status=429,
                    total_duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                    stages=stages,
                    request_preview=masked_request,
                    error="HTTP 429 Too Many Requests: token bucket depleted",
                )
                self.telemetry.record(trace)
                return 429, {"error": trace.error, "correlation_id": msg.correlation_id, "trace": trace.to_dict()}
            stages.append(TraceStage("rate_limiter", "OK", round((time.perf_counter() - s0) * 1000.0, 3), {"tokens_remaining": remaining}))

        # 3. Idempotency Check Stage
        if idempotency_key:
            s0 = time.perf_counter()
            cached = self.idempotency.get(f"{route_id}:{idempotency_key}")
            if cached is not None:
                stages.append(TraceStage("idempotency_cache", "HIT", round((time.perf_counter() - s0) * 1000.0, 3), {"key": idempotency_key}))
                trace = ExecutionTrace(
                    correlation_id=msg.correlation_id,
                    route_id=route_id,
                    pattern=pattern_name,
                    source_app=source_app,
                    target_apps=[],
                    status="DEDUPLICATED",
                    http_status=200,
                    total_duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                    stages=stages,
                    request_preview=masked_request,
                    response_preview=cached,
                )
                self.telemetry.record(trace)
                return 200, {
                    "correlation_id": msg.correlation_id,
                    "deduplicated": True,
                    "result": cached,
                    "trace": trace.to_dict(),
                }
            stages.append(TraceStage("idempotency_cache", "MISS", round((time.perf_counter() - s0) * 1000.0, 3), {"key": idempotency_key}))

        # 4. Route-Specific Mediation & Execution
        try:
            if route_id == "order-to-erp-xml":
                result_body, transformed_preview, target_apps, retries_used = self._exec_order_to_erp_xml(
                    payload, msg.correlation_id, stages, fast_mode
                )
            elif route_id == "order-content-router":
                result_body, transformed_preview, target_apps, retries_used = self._exec_content_router(
                    payload, msg.correlation_id, stages, fast_mode
                )
            elif route_id == "customer-360-scatter-gather":
                result_body, transformed_preview, target_apps, retries_used = self._exec_scatter_gather(
                    payload, msg.correlation_id, stages, fast_mode
                )
            elif route_id == "event-fanout-pubsub":
                result_body, transformed_preview, target_apps, retries_used = self._exec_event_pubsub(
                    payload, msg.correlation_id, stages
                )
            elif route_id == "api-gateway-passthrough":
                result_body, transformed_preview, target_apps, retries_used = self._exec_gateway_passthrough(
                    payload, msg.correlation_id, stages, fast_mode
                )
            elif route_id == "batch-etl-splitter-aggregator":
                result_body, transformed_preview, target_apps, retries_used = self._exec_batch_splitter_aggregator(
                    payload, msg.correlation_id, stages, fast_mode
                )
            else:
                return 404, {"error": f"Unknown route_id '{route_id}'", "correlation_id": msg.correlation_id}

            if idempotency_key:
                self.idempotency.set(f"{route_id}:{idempotency_key}", result_body)

            trace = ExecutionTrace(
                correlation_id=msg.correlation_id,
                route_id=route_id,
                pattern=pattern_name,
                source_app=client_info["client"],
                target_apps=target_apps,
                status="SUCCESS",
                http_status=200,
                total_duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                retries_used=retries_used,
                stages=stages,
                request_preview=masked_request,
                transformed_preview=transformed_preview,
                response_preview=result_body,
            )
            self.telemetry.record(trace)
            return 200, {
                "correlation_id": msg.correlation_id,
                "route_id": route_id,
                "pattern": pattern_name,
                "result": result_body,
                "transformed_preview": transformed_preview,
                "trace": trace.to_dict(),
            }

        except ValueError as ve:
            trace = ExecutionTrace(
                correlation_id=msg.correlation_id,
                route_id=route_id,
                pattern=pattern_name,
                source_app=client_info["client"],
                target_apps=target_apps,
                status="FAILED",
                http_status=400,
                total_duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                stages=stages,
                request_preview=masked_request,
                error=str(ve),
            )
            self.telemetry.record(trace)
            return 400, {"error": str(ve), "correlation_id": msg.correlation_id, "trace": trace.to_dict()}

        except CircuitOpenError as coe:
            dlq_item = self.dlq.enqueue(
                correlation_id=msg.correlation_id,
                route_id=route_id,
                target_app=",".join(target_apps) or "upstream",
                reason=str(coe),
                attempts=1,
                message={"route_id": route_id, "payload": payload, "api_key": api_key},
            )
            stages.append(TraceStage("dlq_capture", "ENQUEUED", 0.2, {"dlq_id": dlq_item.dlq_id}))
            trace = ExecutionTrace(
                correlation_id=msg.correlation_id,
                route_id=route_id,
                pattern=pattern_name,
                source_app=client_info["client"],
                target_apps=target_apps,
                status="CIRCUIT_OPEN",
                http_status=503,
                total_duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                retries_used=retries_used,
                stages=stages,
                request_preview=masked_request,
                transformed_preview=transformed_preview,
                error=str(coe),
            )
            self.telemetry.record(trace)
            return 503, {
                "error": str(coe),
                "dlq_id": dlq_item.dlq_id,
                "correlation_id": msg.correlation_id,
                "trace": trace.to_dict(),
            }

        except Exception as exc:
            dlq_item = self.dlq.enqueue(
                correlation_id=msg.correlation_id,
                route_id=route_id,
                target_app=",".join(target_apps) or "upstream",
                reason=str(exc),
                attempts=self.retry_policy.max_attempts,
                message={"route_id": route_id, "payload": payload, "api_key": api_key},
            )
            stages.append(TraceStage("dlq_capture", "ENQUEUED", 0.2, {"dlq_id": dlq_item.dlq_id}))
            trace = ExecutionTrace(
                correlation_id=msg.correlation_id,
                route_id=route_id,
                pattern=pattern_name,
                source_app=client_info["client"],
                target_apps=target_apps,
                status="FAILED",
                http_status=502,
                total_duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                retries_used=self.retry_policy.max_attempts - 1,
                stages=stages,
                request_preview=masked_request,
                transformed_preview=transformed_preview,
                error=str(exc),
            )
            self.telemetry.record(trace)
            return 502, {
                "error": str(exc),
                "dlq_id": dlq_item.dlq_id,
                "correlation_id": msg.correlation_id,
                "trace": trace.to_dict(),
            }

    def _exec_order_to_erp_xml(
        self, payload: Dict[str, Any], cid: str, stages: List[TraceStage], fast_mode: bool
    ) -> Tuple[Dict[str, Any], Any, List[str], int]:
        s0 = time.perf_counter()
        ok, errs = validate_order_payload(payload)
        if not ok:
            stages.append(TraceStage("schema_validation", "FAILED", round((time.perf_counter() - s0) * 1000.0, 3), {"errors": errs}))
            raise ValueError("; ".join(errs))
        stages.append(TraceStage("schema_validation", "OK", round((time.perf_counter() - s0) * 1000.0, 3)))

        s1 = time.perf_counter()
        xml_envelope = json_to_erp_xml(payload, cid)
        stages.append(TraceStage("transform_json_to_xml", "OK", round((time.perf_counter() - s1) * 1000.0, 3), {"bytes": len(xml_envelope)}))

        s2 = time.perf_counter()
        xml_response, retries = self._call_connector("erp-legacy-xml", xml_envelope, cid, fast_mode=fast_mode)
        stages.append(TraceStage("invoke_erp_legacy_xml", "OK", round((time.perf_counter() - s2) * 1000.0, 3), {"retries": retries}))

        s3 = time.perf_counter()
        json_response = erp_xml_to_json(xml_response)
        stages.append(TraceStage("transform_xml_to_json", "OK", round((time.perf_counter() - s3) * 1000.0, 3)))
        return json_response, xml_envelope, ["erp-legacy-xml"], retries

    def _exec_content_router(
        self, payload: Dict[str, Any], cid: str, stages: List[TraceStage], fast_mode: bool
    ) -> Tuple[Dict[str, Any], Any, List[str], int]:
        s0 = time.perf_counter()
        ok, errs = validate_order_payload(payload)
        if not ok:
            raise ValueError("; ".join(errs))
        enriched = enrich_canonical_order(payload, cid)
        is_high_value = enriched["requires_fraud_check"]
        branch = "HIGH_VALUE_PRIORITY" if is_high_value else "STANDARD_FAST_TRACK"
        stages.append(TraceStage("content_based_router", "OK", round((time.perf_counter() - s0) * 1000.0, 3), {"branch": branch, "tier": enriched["tier"]}))

        total_retries = 0
        targets: List[str] = []
        result: Dict[str, Any] = {"routing_branch": branch, "tier": enriched["tier"]}

        if is_high_value:
            targets.append("fraud-engine")
            sf = time.perf_counter()
            fraud_res, r1 = self._call_connector("fraud-engine", enriched, cid, fast_mode=fast_mode)
            total_retries += r1
            stages.append(TraceStage("invoke_fraud_engine", "OK", round((time.perf_counter() - sf) * 1000.0, 3), {"decision": fraud_res["risk_decision"]}))
            result["fraud_check"] = fraud_res

        targets.extend(["billing-api", "erp-legacy-xml", "event-bus"])
        sb = time.perf_counter()
        billing_res, r2 = self._call_connector("billing-api", enriched, cid, fast_mode=fast_mode)
        total_retries += r2
        stages.append(TraceStage("invoke_billing_api", "OK", round((time.perf_counter() - sb) * 1000.0, 3), {"retries": r2}))
        result["billing"] = billing_res

        xml_req = json_to_erp_xml(enriched, cid)
        se = time.perf_counter()
        erp_xml_resp, r3 = self._call_connector("erp-legacy-xml", xml_req, cid, fast_mode=fast_mode)
        total_retries += r3
        result["erp_fulfillment"] = erp_xml_to_json(erp_xml_resp)
        stages.append(TraceStage("invoke_erp_legacy_xml", "OK", round((time.perf_counter() - se) * 1000.0, 3), {"retries": r3}))

        topic = "orders.high_value" if is_high_value else "orders.created"
        sp = time.perf_counter()
        evt = self.event_bus.publish(topic, mask_pii(enriched), cid)
        stages.append(TraceStage("publish_event_bus", "OK", round((time.perf_counter() - sp) * 1000.0, 3), {"topic": topic, "consumers": evt["consumer_count"]}))
        result["event"] = evt
        return result, {"enriched": mask_pii(enriched), "erp_xml": xml_req}, targets, total_retries

    def _exec_scatter_gather(
        self, payload: Dict[str, Any], cid: str, stages: List[TraceStage], fast_mode: bool
    ) -> Tuple[Dict[str, Any], Any, List[str], int]:
        s0 = time.perf_counter()
        ok, errs = validate_order_payload(payload)
        if not ok:
            raise ValueError("; ".join(errs))
        enriched = enrich_canonical_order(payload, cid)
        xml_req = json_to_erp_xml(enriched, cid)
        stages.append(TraceStage("prepare_scatter_payloads", "OK", round((time.perf_counter() - s0) * 1000.0, 3)))

        targets = ["crm-saas", "inventory-svc", "billing-api", "erp-legacy-xml"]
        s1 = time.perf_counter()
        futures = {
            self._executor.submit(self._call_connector, "crm-saas", enriched, cid, fast_mode): "crm-saas",
            self._executor.submit(self._call_connector, "inventory-svc", enriched, cid, fast_mode): "inventory-svc",
            self._executor.submit(self._call_connector, "billing-api", enriched, cid, fast_mode): "billing-api",
            self._executor.submit(self._call_connector, "erp-legacy-xml", xml_req, cid, fast_mode): "erp-legacy-xml",
        }
        aggregated: Dict[str, Any] = {}
        total_retries = 0
        for fut in as_completed(futures):
            target = futures[fut]
            res, retries = fut.result()
            total_retries += retries
            aggregated[target] = erp_xml_to_json(res) if target == "erp-legacy-xml" else res

        stages.append(
            TraceStage(
                "scatter_gather_parallel_fanout",
                "OK",
                round((time.perf_counter() - s1) * 1000.0, 3),
                {"fanout_targets": len(targets), "total_retries": total_retries},
            )
        )
        return {
            "order_id": payload["order_id"],
            "orchestration": "COMPLETE_360",
            "crm": aggregated["crm-saas"],
            "inventory": aggregated["inventory-svc"],
            "billing": aggregated["billing-api"],
            "erp": aggregated["erp-legacy-xml"],
        }, {"canonical": mask_pii(enriched), "erp_xml": xml_req}, targets, total_retries

    def _exec_event_pubsub(
        self, payload: Dict[str, Any], cid: str, stages: List[TraceStage]
    ) -> Tuple[Dict[str, Any], Any, List[str], int]:
        s0 = time.perf_counter()
        redacted = mask_pii(payload)
        stages.append(TraceStage("pii_masking_and_enrichment", "OK", round((time.perf_counter() - s0) * 1000.0, 3)))

        amount = float(payload.get("amount", 0.0)) if isinstance(payload, dict) else 0.0
        topic = "orders.high_value" if amount >= 10000 else "orders.created"
        s1 = time.perf_counter()
        evt = self.event_bus.publish(topic, redacted, cid)
        stages.append(TraceStage("event_bus_fanout", "OK", round((time.perf_counter() - s1) * 1000.0, 3), {"topic": topic}))
        return {"published": True, "event": evt, "masked_payload": redacted}, redacted, ["event-bus"], 0

    def _exec_gateway_passthrough(
        self, payload: Dict[str, Any], cid: str, stages: List[TraceStage], fast_mode: bool
    ) -> Tuple[Dict[str, Any], Any, List[str], int]:
        s0 = time.perf_counter()
        res, retries = self._call_connector("crm-saas", payload, cid, fast_mode=fast_mode)
        stages.append(TraceStage("proxy_crm_saas", "OK", round((time.perf_counter() - s0) * 1000.0, 3), {"retries": retries}))
        return res, payload, ["crm-saas"], retries

    def _exec_batch_splitter_aggregator(
        self, payload: Dict[str, Any], cid: str, stages: List[TraceStage], fast_mode: bool
    ) -> Tuple[Dict[str, Any], Any, List[str], int]:
        s0 = time.perf_counter()
        batch_id = str(payload.get("batch_id", f"BATCH-{cid[-6:]}"))
        chunk_size = max(1, min(100, int(payload.get("chunk_size", 5))))

        # Support either JSON records array or raw CSV text (Camel Bindy / CSV style)
        raw_records: List[Dict[str, Any]] = []
        if isinstance(payload.get("records"), list):
            raw_records = payload["records"]
        elif isinstance(payload.get("csv"), str):
            lines = [ln.strip() for ln in payload["csv"].splitlines() if ln.strip()]
            if len(lines) > 1:
                headers = [h.strip() for h in lines[0].split(",")]
                for row in lines[1:]:
                    cols = [c.strip() for c in row.split(",")]
                    raw_records.append(dict(zip(headers, cols)))

        if not raw_records:
            raise ValueError("Batch payload requires a non-empty 'records' list or 'csv' string.")

        valid_records: List[Dict[str, Any]] = []
        invalid_records: List[Dict[str, Any]] = []
        for idx, rec in enumerate(raw_records, start=1):
            ok, errs = validate_order_payload(rec)
            if ok:
                valid_records.append(enrich_canonical_order(rec, cid))
            else:
                invalid_records.append({"row_index": idx, "errors": errs, "record": mask_pii(rec)})
                self.dlq.enqueue(
                    correlation_id=cid,
                    route_id="batch-etl-splitter-aggregator",
                    target_app="batch-warehouse-etl",
                    reason=f"Batch row {idx} validation failed: {'; '.join(errs)}",
                    attempts=1,
                    message={"route_id": "order-to-erp-xml", "payload": rec, "api_key": "ent-key-internal-99"},
                )

        stages.append(
            TraceStage(
                "splitter_and_row_validation",
                "OK",
                round((time.perf_counter() - s0) * 1000.0, 3),
                {"total_rows": len(raw_records), "valid": len(valid_records), "isolated_to_dlq": len(invalid_records)},
            )
        )

        # Chunk valid records and bulk-commit each chunk via Batch Warehouse ETL connector
        s1 = time.perf_counter()
        chunks = [valid_records[i : i + chunk_size] for i in range(0, len(valid_records), chunk_size)]
        chunk_acks: List[Dict[str, Any]] = []
        total_retries = 0
        for idx, chunk in enumerate(chunks, start=1):
            ack, retries = self._call_connector(
                "batch-warehouse-etl",
                {"batch_id": batch_id, "chunk_index": idx, "records": chunk},
                cid,
                fast_mode=fast_mode,
            )
            total_retries += retries
            chunk_acks.append(ack)

        stages.append(
            TraceStage(
                "chunked_bulk_load_commit",
                "OK",
                round((time.perf_counter() - s1) * 1000.0, 3),
                {"chunks_committed": len(chunk_acks), "chunk_size": chunk_size, "retries": total_retries},
            )
        )

        s2 = time.perf_counter()
        total_amount = round(sum(a["chunk_total_amount"] for a in chunk_acks), 2)
        summary_event = self.event_bus.publish(
            "orders.created",
            {
                "event_type": "BATCH_IMPORT_COMPLETED",
                "batch_id": batch_id,
                "committed_count": len(valid_records),
                "dlq_count": len(invalid_records),
                "total_amount": total_amount,
            },
            cid,
        )
        stages.append(TraceStage("aggregate_and_notify", "OK", round((time.perf_counter() - s2) * 1000.0, 3)))

        camel_dsl_equivalent = (
            f'from("sftp://batch-etl.corp.lan/inbound?move=.done")\n'
            f'  .split(body().tokenize("\\n")).streaming()\n'
            f'  .unmarshal().csv()\n'
            f'  .doTry().bean("orderValidator").to("direct:validRow")\n'
            f'  .doCatch(ValidationException.class).to("jms:queue:DLQ.BATCH")\n'
            f'  .end()\n'
            f'  .aggregate(constant(true), new GroupedBodyAggregationStrategy())\n'
            f'  .completionSize({chunk_size})\n'
            f'  .to("sql:INSERT INTO orders_batch ...?batch=true");'
        )

        result = {
            "batch_id": batch_id,
            "status": "COMPLETED_WITH_PARTIAL_DLQ" if invalid_records else "COMPLETED",
            "total_records": len(raw_records),
            "committed_records": len(valid_records),
            "rejected_to_dlq": len(invalid_records),
            "chunks_committed": len(chunk_acks),
            "total_committed_amount": total_amount,
            "chunk_acks": chunk_acks,
            "invalid_rows": invalid_records,
            "completion_event": summary_event,
        }
        return result, {"camel_route_dsl_equivalent": camel_dsl_equivalent, "chunks_preview": len(chunks)}, ["batch-warehouse-etl", "event-bus"], total_retries

    def replay_dlq_item(self, dlq_id: str) -> Tuple[int, Dict[str, Any]]:
        item = self.dlq.get_item(dlq_id)
        if not item:
            return 404, {"error": f"DLQ item '{dlq_id}' not found"}
        msg = item.message
        status_code, body = self.dispatch(
            route_id=msg["route_id"],
            payload=msg["payload"],
            api_key=msg.get("api_key", "ent-key-internal-99"),
            source_app="dlq-replay-worker",
        )
        self.dlq.mark_replayed(dlq_id, "REPLAY_SUCCEEDED" if status_code == 200 else f"REPLAY_FAILED_{status_code}")
        return status_code, {"dlq_id": dlq_id, "replay_http_status": status_code, "response": body}
