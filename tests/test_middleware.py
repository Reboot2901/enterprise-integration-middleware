"""Automated unit and integration tests for the Enterprise Integration Middleware & Evaluator."""
from __future__ import annotations

import json
import threading
import time
import unittest
from urllib.request import ProxyHandler, Request, build_opener

_LOCAL_OPENER = build_opener(ProxyHandler({}))

from middleware.evaluator import MiddlewareEvaluator
from middleware.models import CircuitBreakerPolicy, RetryPolicy
from middleware.resilience import CircuitBreaker, CircuitOpenError, TokenBucketRateLimiter
from middleware.router import IntegrationMiddlewareHub
from middleware.transformers import erp_xml_to_json, json_to_erp_xml, mask_pii, validate_order_payload
from server import create_server


class TestTransformersAndResilience(unittest.TestCase):
    def test_json_xml_roundtrip_and_pii_masking(self) -> None:
        order = {
            "order_id": "ORD-101",
            "customer_id": "CUST-1001",
            "amount": 15250.0,
            "currency": "usd",
            "region": "US-EAST",
            "email": "alice.smith@acme.com",
            "credit_card": "4111-2222-3333-4242",
            "items": [{"sku": "SKU-1", "qty": 2, "price": 7625.0}],
        }
        ok, errs = validate_order_payload(order)
        self.assertTrue(ok, errs)

        xml = json_to_erp_xml(order, "corr-abc")
        self.assertIn("CreateSalesOrderRequest", xml)
        self.assertIn("ENTERPRISE_PRIORITY", xml)

        masked = mask_pii(order)
        self.assertEqual(masked["credit_card"], "****-****-4242")
        self.assertEqual(masked["email"], "al***@acme.com")

    def test_circuit_breaker_lifecycle(self) -> None:
        cb = CircuitBreaker("test-svc", CircuitBreakerPolicy(failure_threshold=2, recovery_timeout_sec=0.08))
        cb.before_call()
        cb.record_failure()
        self.assertEqual(cb.state, CircuitBreaker.CLOSED)
        cb.record_failure()
        self.assertEqual(cb.state, CircuitBreaker.OPEN)

        with self.assertRaises(CircuitOpenError):
            cb.before_call()

        time.sleep(0.1)
        cb.before_call()
        self.assertEqual(cb.state, CircuitBreaker.HALF_OPEN)
        cb.record_success()
        self.assertEqual(cb.state, CircuitBreaker.CLOSED)

    def test_rate_limiter_token_bucket(self) -> None:
        rl = TokenBucketRateLimiter(capacity=2, refill_per_sec=0.1)
        ok1, _ = rl.allow("client-a")
        ok2, _ = rl.allow("client-a")
        ok3, _ = rl.allow("client-a")
        self.assertTrue(ok1 and ok2)
        self.assertFalse(ok3)


class TestMiddlewareHubAndEvaluator(unittest.TestCase):
    def setUp(self) -> None:
        self.hub = IntegrationMiddlewareHub()
        self.hub.retry_policy = RetryPolicy(max_attempts=3, base_delay_ms=1.0, max_delay_ms=5.0)
        self.evaluator = MiddlewareEvaluator(self.hub)

    def test_all_five_integration_patterns(self) -> None:
        sample = {
            "order_id": "ORD-TEST-01",
            "customer_id": "CUST-1001",
            "amount": 12500.0,
            "currency": "USD",
            "region": "US-EAST",
            "items": [{"sku": "S1", "qty": 1, "price": 12500.0}],
        }

        # 1. JSON -> SOAP/XML -> JSON
        code, body = self.hub.dispatch("order-to-erp-xml", sample, fast_mode=True)
        self.assertEqual(code, 200)
        self.assertEqual(body["result"]["fulfillment_status"], "BOOKED")
        self.assertIn("soap:Envelope", body["transformed_preview"])

        # 2. Content-Based Router (High Value triggers fraud check + high_value event topic)
        code, body = self.hub.dispatch("order-content-router", sample, fast_mode=True)
        self.assertEqual(code, 200)
        self.assertEqual(body["result"]["routing_branch"], "HIGH_VALUE_PRIORITY")
        self.assertIn("fraud_check", body["result"])
        self.assertEqual(body["result"]["event"]["topic"], "orders.high_value")

        # 3. Scatter-Gather 4-App Orchestration
        code, body = self.hub.dispatch("customer-360-scatter-gather", sample, fast_mode=True)
        self.assertEqual(code, 200)
        self.assertEqual(body["result"]["orchestration"], "COMPLETE_360")
        for key in ("crm", "inventory", "billing", "erp"):
            self.assertIn(key, body["result"])

        # 4. Event-Driven Pub/Sub
        code, body = self.hub.dispatch("event-fanout-pubsub", sample, fast_mode=True)
        self.assertEqual(code, 200)
        self.assertTrue(body["result"]["published"])

        # 5. API Gateway Pass-Through + Idempotency
        code1, b1 = self.hub.dispatch("api-gateway-passthrough", {"customer_id": "CUST-1001"}, idempotency_key="idem-1", fast_mode=True)
        code2, b2 = self.hub.dispatch("api-gateway-passthrough", {"customer_id": "CUST-1001"}, idempotency_key="idem-1", fast_mode=True)
        self.assertEqual(code1, 200)
        self.assertEqual(code2, 200)
        self.assertTrue(b2.get("deduplicated"))

        # 6. Batch Integration (Splitter -> Row Validation -> Partial DLQ -> Chunked Bulk Load)
        batch_payload = {
            "batch_id": "TEST-BATCH-01",
            "chunk_size": 2,
            "records": [
                {"order_id": "B-1", "customer_id": "CUST-1001", "amount": 100.0, "currency": "USD"},
                {"order_id": "B-2", "customer_id": "CUST-1002", "amount": 250.0, "currency": "EUR"},
                {"order_id": "B-3", "customer_id": "CUST-1003", "amount": -10.0, "currency": "BAD"},
                {"order_id": "B-4", "customer_id": "CUST-1001", "amount": 400.0, "currency": "USD"},
            ],
        }
        b_code, b_body = self.hub.dispatch("batch-etl-splitter-aggregator", batch_payload, fast_mode=True)
        self.assertEqual(b_code, 200)
        self.assertEqual(b_body["result"]["committed_records"], 3)
        self.assertEqual(b_body["result"]["rejected_to_dlq"], 1)
        self.assertEqual(b_body["result"]["chunks_committed"], 2)
        self.assertIn("split(body()", b_body["transformed_preview"]["camel_route_dsl_equivalent"])

    def test_auth_failure_and_dlq_capture_and_replay(self) -> None:
        code, _ = self.hub.dispatch("api-gateway-passthrough", {"customer_id": "CUST-1001"}, api_key="bad-key")
        self.assertEqual(code, 401)

        # Force ERP outage -> capture in DLQ -> restore -> replay
        self.hub.update_connector_faults("erp-legacy-xml", {"force_down": True})
        sample = {"order_id": "ORD-DLQ-1", "customer_id": "CUST-1001", "amount": 500.0, "currency": "USD"}
        code, body = self.hub.dispatch("order-to-erp-xml", sample, fast_mode=True)
        self.assertIn(code, (502, 503))
        dlq_id = body["dlq_id"]
        self.assertGreaterEqual(self.hub.dlq.depth(), 1)

        self.hub.reset_all_faults()
        r_code, r_body = self.hub.replay_dlq_item(dlq_id)
        self.assertEqual(r_code, 200)
        self.assertEqual(r_body["replay_http_status"], 200)
        self.assertEqual(self.hub.dlq.depth(), 0)

    def test_live_benchmark_and_14_platform_evaluation(self) -> None:
        bench = self.evaluator.run_live_benchmark(scenario="full_suite", requests_per_scenario=12, concurrency=4)
        self.assertEqual(len(bench["scenarios"]), 7)
        self.assertGreater(bench["overall_avg_rps"], 0)

        scored = self.evaluator.score_platforms()
        self.assertEqual(len(scored["platforms"]), 14)

        rec = self.evaluator.recommend_architecture({"deployment_model": "hybrid", "legacy_soap_xml": True, "event_streaming_required": True})
        self.assertIn("composite_stack", rec)
        self.assertEqual(len(rec["top_recommendations"]), 6)

        tco = self.evaluator.estimate_tco({"monthly_api_calls_millions": 30, "connector_count": 15})
        self.assertEqual(len(tco["estimates"]), 14)

        md = self.evaluator.export_markdown_report()
        self.assertIn("Enterprise Integration Middleware Evaluation Report", md)
        self.assertIn("MuleSoft Anypoint", md)
        self.assertIn("Apache Kafka", md)
        self.assertIn("Kong Gateway", md)


class TestHttpServerEndpoints(unittest.TestCase):
    def test_live_http_api(self) -> None:
        server, _ = create_server("127.0.0.1", 0)
        port = server.server_address[1]
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with _LOCAL_OPENER.open(f"http://127.0.0.1:{port}/api/health", timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["status"], "ok")

            req = Request(
                f"http://127.0.0.1:{port}/gateway/v1/orders/erp-sync",
                data=json.dumps({
                    "order_id": "HTTP-ORD-1",
                    "customer_id": "CUST-1002",
                    "amount": 3200.0,
                    "currency": "EUR",
                }).encode("utf-8"),
                headers={"Content-Type": "application/json", "X-API-Key": "ent-key-partner-01"},
                method="POST",
            )
            with _LOCAL_OPENER.open(req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                payload = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(payload["result"]["fulfillment_status"], "BOOKED")

            with _LOCAL_OPENER.open(f"http://127.0.0.1:{port}/", timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                html = resp.read().decode("utf-8")
                self.assertIn("Enterprise Integration Middleware Hub", html)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
