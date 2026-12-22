"""Enterprise application connectors and in-process Event Bus / Pub-Sub Broker."""
from __future__ import annotations

import random
import threading
import time
import uuid
import xml.etree.ElementTree as ET
from collections import deque
from typing import Any, Deque, Dict, List, Optional

from .models import FaultConfig


class UpstreamConnectorError(RuntimeError):
    def __init__(self, connector_id: str, message: str, status_code: int = 503):
        super().__init__(message)
        self.connector_id = connector_id
        self.status_code = status_code


class BaseConnector:
    """Base connector with live latency simulation and fault-injection hooks."""

    def __init__(
        self,
        connector_id: str,
        name: str,
        protocol: str,
        category: str,
        endpoint: str,
        faults: Optional[FaultConfig] = None,
    ):
        self.connector_id = connector_id
        self.name = name
        self.protocol = protocol
        self.category = category
        self.endpoint = endpoint
        self.faults = faults or FaultConfig()
        self._lock = threading.Lock()
        self.total_calls = 0
        self.failed_calls = 0
        self.total_latency_ms = 0.0

    def update_faults(self, patch: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            for field_name in ("base_latency_ms", "jitter_ms", "failure_rate", "force_down", "timeout_rate", "status_code_on_error"):
                if field_name in patch:
                    val = patch[field_name]
                    if field_name == "force_down":
                        setattr(self.faults, field_name, bool(val))
                    elif field_name == "status_code_on_error":
                        setattr(self.faults, field_name, int(val))
                    else:
                        setattr(self.faults, field_name, max(0.0, float(val)))
            return self.faults.to_dict()

    def _simulate_network_and_faults(self, fast_mode: bool = False) -> float:
        with self._lock:
            cfg = FaultConfig(**self.faults.to_dict())

        latency_ms = cfg.base_latency_ms + random.uniform(0.0, cfg.jitter_ms)
        if not fast_mode and latency_ms > 0:
            time.sleep(min(latency_ms, 2000.0) / 1000.0)
        elif fast_mode and latency_ms > 0:
            # Scaled micro-sleep during high-throughput stress benchmarks
            time.sleep(min(latency_ms * 0.05, 8.0) / 1000.0)

        if cfg.force_down:
            raise UpstreamConnectorError(
                self.connector_id,
                f"{self.name} is offline (forced outage injected)",
                status_code=503,
            )
        if cfg.timeout_rate > 0 and random.random() < cfg.timeout_rate:
            raise UpstreamConnectorError(
                self.connector_id,
                f"{self.name} timed out waiting for upstream response",
                status_code=504,
            )
        if cfg.failure_rate > 0 and random.random() < cfg.failure_rate:
            raise UpstreamConnectorError(
                self.connector_id,
                f"{self.name} returned transient HTTP {cfg.status_code_on_error}",
                status_code=cfg.status_code_on_error,
            )
        return latency_ms

    def invoke(self, payload: Any, correlation_id: str, fast_mode: bool = False) -> Any:
        start = time.perf_counter()
        try:
            self._simulate_network_and_faults(fast_mode=fast_mode)
            res = self._handle(payload, correlation_id)
            elapsed = (time.perf_counter() - start) * 1000.0
            with self._lock:
                self.total_calls += 1
                self.total_latency_ms += elapsed
            return res
        except Exception:
            elapsed = (time.perf_counter() - start) * 1000.0
            with self._lock:
                self.total_calls += 1
                self.failed_calls += 1
                self.total_latency_ms += elapsed
            raise

    def _handle(self, payload: Any, correlation_id: str) -> Any:
        raise NotImplementedError

    def info(self) -> Dict[str, Any]:
        with self._lock:
            avg_ms = (self.total_latency_ms / self.total_calls) if self.total_calls else 0.0
            err_rate = (self.failed_calls / self.total_calls) if self.total_calls else 0.0
            return {
                "connector_id": self.connector_id,
                "name": self.name,
                "protocol": self.protocol,
                "category": self.category,
                "endpoint": self.endpoint,
                "faults": self.faults.to_dict(),
                "stats": {
                    "total_calls": self.total_calls,
                    "failed_calls": self.failed_calls,
                    "error_rate_pct": round(err_rate * 100.0, 2),
                    "avg_latency_ms": round(avg_ms, 2),
                },
            }


class CrmConnector(BaseConnector):
    """Simulated SaaS CRM (Salesforce/Dynamics style REST JSON)."""

    def __init__(self) -> None:
        super().__init__(
            connector_id="crm-saas",
            name="Enterprise CRM (SaaS)",
            protocol="REST / JSON",
            category="SaaS Application",
            endpoint="https://crm.enterprise.internal/api/v2/accounts",
            faults=FaultConfig(base_latency_ms=14.0, jitter_ms=8.0, failure_rate=0.0),
        )
        self._customers: Dict[str, Dict[str, Any]] = {
            "CUST-1001": {"name": "Acme Global Corp", "segment": "ENTERPRISE", "credit_limit": 250000, "region": "US-EAST"},
            "CUST-1002": {"name": "Nordic Logistics AB", "segment": "MID_MARKET", "credit_limit": 75000, "region": "EU-NORTH"},
            "CUST-1003": {"name": "Pacific Retail Group", "segment": "ENTERPRISE", "credit_limit": 500000, "region": "APAC"},
        }

    def _handle(self, payload: Any, correlation_id: str) -> Dict[str, Any]:
        cid = str(payload.get("customer_id", "CUST-1001")) if isinstance(payload, dict) else "CUST-1001"
        profile = self._customers.get(
            cid,
            {"name": f"Account {cid}", "segment": "STANDARD", "credit_limit": 50000, "region": "US-WEST"},
        )
        return {
            "crm_status": "SYNCED",
            "customer_id": cid,
            "account": profile,
            "opportunity_ref": f"OPP-{uuid.uuid4().hex[:6].upper()}",
            "correlation_id": correlation_id,
        }


class LegacyErpXmlConnector(BaseConnector):
    """Simulated On-Prem Legacy ERP accepting SOAP/XML and returning XML."""

    def __init__(self) -> None:
        super().__init__(
            connector_id="erp-legacy-xml",
            name="Legacy ERP (SOAP/XML)",
            protocol="SOAP / XML",
            category="On-Premise ERP",
            endpoint="https://erp-core.corp.lan:8443/ws/SalesOrderService",
            faults=FaultConfig(base_latency_ms=26.0, jitter_ms=14.0, failure_rate=0.0),
        )

    def _handle(self, payload: Any, correlation_id: str) -> str:
        # Expects XML string from the transformer
        xml_in = payload if isinstance(payload, str) else str(payload)
        root = ET.fromstring(xml_in)
        tier = "STANDARD"
        region = "US-EAST"
        for elem in root.iter():
            tag = elem.tag.split("}")[-1]
            if tag == "PriorityTier" and elem.text:
                tier = elem.text
            elif tag == "Region" and elem.text:
                region = elem.text

        wh = "WH-PRIORITY-01" if tier == "ENTERPRISE_PRIORITY" else f"WH-{region}"
        ship_days = "1" if tier == "ENTERPRISE_PRIORITY" else "3"
        erp_num = f"SAP-{random.randint(100000, 999999)}"

        resp = ET.Element("soap:Envelope", {"xmlns:soap": "http://schemas.xmlsoap.org/soap/envelope/"})
        body = ET.SubElement(resp, "soap:Body")
        ack = ET.SubElement(body, "CreateSalesOrderResponse")
        ET.SubElement(ack, "CorrelationId").text = correlation_id
        ET.SubElement(ack, "ErpOrderNumber").text = erp_num
        ET.SubElement(ack, "Status").text = "BOOKED"
        ET.SubElement(ack, "WarehouseCode").text = wh
        ET.SubElement(ack, "EstimatedShipDays").text = ship_days
        ET.SubElement(ack, "PriorityTier").text = tier
        return ET.tostring(resp, encoding="unicode")


class BillingPaymentConnector(BaseConnector):
    """Simulated Billing & Payment Gateway REST API."""

    def __init__(self) -> None:
        super().__init__(
            connector_id="billing-api",
            name="Billing & Payment Gateway",
            protocol="REST / JSON",
            category="Financial API",
            endpoint="https://payments.enterprise.internal/v1/charges",
            faults=FaultConfig(base_latency_ms=18.0, jitter_ms=12.0, failure_rate=0.0),
        )

    def _handle(self, payload: Any, correlation_id: str) -> Dict[str, Any]:
        amount = float(payload.get("amount", 0.0)) if isinstance(payload, dict) else 0.0
        currency = str(payload.get("currency", "USD")).upper() if isinstance(payload, dict) else "USD"
        return {
            "payment_status": "AUTHORIZED",
            "auth_code": f"AUTH-{uuid.uuid4().hex[:8].upper()}",
            "amount_authorized": round(amount, 2),
            "currency": currency,
            "settlement_window": "T+1",
            "correlation_id": correlation_id,
        }


class InventoryConnector(BaseConnector):
    """Simulated Warehouse & Inventory Microservice."""

    def __init__(self) -> None:
        super().__init__(
            connector_id="inventory-svc",
            name="Inventory Microservice",
            protocol="REST / JSON",
            category="Microservice",
            endpoint="http://inventory.mesh.local:8080/api/reservations",
            faults=FaultConfig(base_latency_ms=10.0, jitter_ms=6.0, failure_rate=0.0),
        )

    def _handle(self, payload: Any, correlation_id: str) -> Dict[str, Any]:
        items = payload.get("items", []) if isinstance(payload, dict) else []
        return {
            "inventory_status": "RESERVED",
            "reservation_id": f"RES-{uuid.uuid4().hex[:8].upper()}",
            "reserved_sku_count": max(1, len(items)),
            "correlation_id": correlation_id,
        }


class FraudRiskConnector(BaseConnector):
    """Simulated Fraud & Risk Scoring Engine invoked for high-value orders."""

    def __init__(self) -> None:
        super().__init__(
            connector_id="fraud-engine",
            name="Fraud & Compliance Risk Engine",
            protocol="REST / JSON",
            category="Security & Risk",
            endpoint="https://risk.enterprise.internal/v2/score",
            faults=FaultConfig(base_latency_ms=12.0, jitter_ms=5.0, failure_rate=0.0),
        )

    def _handle(self, payload: Any, correlation_id: str) -> Dict[str, Any]:
        amount = float(payload.get("amount", 0.0)) if isinstance(payload, dict) else 0.0
        risk_score = min(95, int(12 + (amount / 2500.0)))
        return {
            "risk_decision": "APPROVED" if risk_score < 85 else "MANUAL_REVIEW",
            "risk_score": risk_score,
            "rules_evaluated": 14,
            "correlation_id": correlation_id,
        }


class BatchWarehouseEtlConnector(BaseConnector):
    """Simulated SFTP / Bulk Data Warehouse & ERP Batch Loader (Chunked ETL)."""

    def __init__(self) -> None:
        super().__init__(
            connector_id="batch-warehouse-etl",
            name="Batch ETL / Data Warehouse Loader",
            protocol="SFTP / CSV / Bulk SQL",
            category="Batch & Bulk ETL",
            endpoint="sftp://batch-etl.corp.lan:22/inbound/orders_batch/",
            faults=FaultConfig(base_latency_ms=16.0, jitter_ms=8.0, failure_rate=0.0),
        )

    def _handle(self, payload: Any, correlation_id: str) -> Dict[str, Any]:
        chunk = payload.get("records", []) if isinstance(payload, dict) else []
        chunk_idx = int(payload.get("chunk_index", 1)) if isinstance(payload, dict) else 1
        total_amount = sum(float(r.get("amount", 0.0)) for r in chunk if isinstance(r, dict))
        return {
            "batch_load_status": "COMMITTED",
            "chunk_index": chunk_idx,
            "records_committed": len(chunk),
            "chunk_total_amount": round(total_amount, 2),
            "job_ref": f"BATCH-{uuid.uuid4().hex[:8].upper()}",
            "correlation_id": correlation_id,
        }


class EventBusBroker:
    """In-process Kafka/EventBridge-style Pub/Sub Event Broker with consumer groups."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.topics: Dict[str, Deque[Dict[str, Any]]] = {
            "orders.created": deque(maxlen=250),
            "orders.high_value": deque(maxlen=250),
            "payments.authorized": deque(maxlen=250),
            "customers.synced": deque(maxlen=250),
        }
        self.subscriptions: Dict[str, List[str]] = {
            "orders.created": ["analytics-warehouse", "notification-service", "audit-ledger"],
            "orders.high_value": ["fraud-monitoring", "executive-alerts", "audit-ledger"],
            "payments.authorized": ["finance-gl-sync", "receipt-mailer"],
            "customers.synced": ["marketing-cdp", "support-portal"],
        }
        self.total_published = 0
        self.total_deliveries = 0

    def publish(self, topic: str, event_payload: Dict[str, Any], correlation_id: str) -> Dict[str, Any]:
        event = {
            "event_id": f"evt-{uuid.uuid4().hex[:10]}",
            "topic": topic,
            "correlation_id": correlation_id,
            "timestamp": time.time(),
            "payload": event_payload,
        }
        with self._lock:
            if topic not in self.topics:
                self.topics[topic] = deque(maxlen=250)
                self.subscriptions[topic] = ["default-consumer"]
            self.topics[topic].appendleft(event)
            consumers = list(self.subscriptions.get(topic, []))
            self.total_published += 1
            self.total_deliveries += len(consumers)
        return {
            "event_id": event["event_id"],
            "topic": topic,
            "delivered_to_consumers": consumers,
            "consumer_count": len(consumers),
        }

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "total_published": self.total_published,
                "total_deliveries": self.total_deliveries,
                "topics": {
                    name: {
                        "depth": len(queue),
                        "consumers": list(self.subscriptions.get(name, [])),
                        "latest_event": queue[0] if queue else None,
                    }
                    for name, queue in self.topics.items()
                },
            }
