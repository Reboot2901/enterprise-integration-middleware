"""Live Benchmark Harness & Enterprise Integration Middleware Evaluation Engine (14 Platforms)."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import math
import threading
import time
import uuid
from typing import Any, Dict, List, Optional

from .router import IntegrationMiddlewareHub


EVALUATION_CRITERIA: List[Dict[str, Any]] = [
    {"id": "api_management", "label": "API Management & Governance", "default_weight": 11, "description": "API lifecycle, developer portal, rate limiting, versioning, and OAuth/OIDC policies."},
    {"id": "connectors_ecosystem", "label": "App Connectors & Ecosystem", "default_weight": 11, "description": "Pre-built SaaS, ERP (SAP/Oracle/NetSuite), CRM, and database connectors."},
    {"id": "transformation_eip", "label": "Data Transform & EIP Mediation", "default_weight": 11, "description": "JSON/XML/EDI mapping, schema validation, content-based routing, and scatter-gather."},
    {"id": "batch_etl", "label": "Batch & Bulk File Integration", "default_weight": 10, "description": "SFTP/CSV/EDI file polling, streaming splitter/aggregator, chunked bulk DB loads, and partial-failure DLQ."},
    {"id": "event_streaming", "label": "Event-Driven & Streaming", "default_weight": 9, "description": "Pub/sub decoupling, high-volume event streaming, replayability, and consumer groups."},
    {"id": "throughput_latency", "label": "Throughput & Low Latency", "default_weight": 9, "description": "Sustained RPS/MPS capacity and minimal gateway/mediation p99 latency overhead."},
    {"id": "resilience_ha", "label": "Resilience & Fault Tolerance", "default_weight": 9, "description": "Retries with backoff, circuit breakers, DLQ, idempotency, and multi-region HA."},
    {"id": "security_compliance", "label": "Security & Compliance", "default_weight": 9, "description": "mTLS, RBAC, PII masking, audit logging, SOC2/HIPAA/PCI readiness."},
    {"id": "observability_ops", "label": "Observability & Operations", "default_weight": 7, "description": "Distributed tracing (OpenTelemetry), metrics, alerting, and CI/CD automation."},
    {"id": "dev_experience", "label": "Developer Experience & Velocity", "default_weight": 7, "description": "Time-to-first-integration, IDE/visual tooling, testing, and GitOps friendliness."},
    {"id": "tco_value", "label": "TCO & Licensing Value", "default_weight": 7, "description": "Predictable pricing, low vendor lock-in, and infrastructure efficiency."},
]


MIDDLEWARE_PLATFORMS: List[Dict[str, Any]] = [
    # --- Category 1: iPaaS & ESB ---
    {
        "id": "mulesoft",
        "name": "MuleSoft Anypoint",
        "vendor": "Salesforce",
        "category": "iPaaS & ESB",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Commercial (vCore / Usage Subscription)",
        "annual_base_license_usd": 95000,
        "cost_per_connector_usd": 2200,
        "cost_per_million_calls_usd": 180,
        "impl_effort_multiplier": 1.0,
        "supports_legacy_xml": True,
        "supports_event_streaming": True,
        "primary_role": "Full-Lifecycle API-Led iPaaS & ESB",
        "best_for": "Large enterprises needing unified API governance, SAP/Salesforce connectors, and complex DataWeave transformations.",
        "strengths": ["Industry-leading API-led connectivity & Exchange", "DataWeave excels at JSON/XML/EDI mapping", "Strong hybrid CloudHub + Runtime Fabric deployment"],
        "tradeoffs": ["High enterprise licensing & vCore cost", "Specialized Mule/DataWeave skills required", "Heavier footprint than lightweight gateways"],
        "scores": {
            "api_management": 9.5, "connectors_ecosystem": 9.6, "transformation_eip": 9.6, "batch_etl": 9.3,
            "event_streaming": 7.6, "throughput_latency": 7.5, "resilience_ha": 8.9,
            "security_compliance": 9.4, "observability_ops": 9.0, "dev_experience": 8.2, "tco_value": 5.2,
        },
    },
    {
        "id": "boomi",
        "name": "Boomi Enterprise",
        "vendor": "Boomi",
        "category": "iPaaS & ESB",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Commercial (Connection & Atom Subscription)",
        "annual_base_license_usd": 58000,
        "cost_per_connector_usd": 2600,
        "cost_per_million_calls_usd": 140,
        "impl_effort_multiplier": 0.78,
        "supports_legacy_xml": True,
        "supports_event_streaming": True,
        "primary_role": "Low-Code Hybrid iPaaS & B2B/EDI Hub",
        "best_for": "Mid-to-large enterprises prioritizing rapid SaaS-to-ERP integration, Master Data Hub, and low-code developer velocity.",
        "strengths": ["Very fast visual integration delivery", "Lightweight Atom runtime works on-prem & cloud", "Strong EDI/B2B and ERP connector library"],
        "tradeoffs": ["Per-connector pricing scales quickly", "Less suited for ultra-low-latency API proxying", "GitOps & pro-code CI/CD less native than code frameworks"],
        "scores": {
            "api_management": 8.1, "connectors_ecosystem": 9.4, "transformation_eip": 8.9, "batch_etl": 9.2,
            "event_streaming": 7.4, "throughput_latency": 7.2, "resilience_ha": 8.4,
            "security_compliance": 8.8, "observability_ops": 8.2, "dev_experience": 9.1, "tco_value": 6.8,
        },
    },
    {
        "id": "workato",
        "name": "Workato",
        "vendor": "Workato",
        "category": "iPaaS & ESB",
        "deployment": ["cloud", "hybrid"],
        "license_model": "Commercial (Workspace + Task Volume)",
        "annual_base_license_usd": 45000,
        "cost_per_connector_usd": 1100,
        "cost_per_million_calls_usd": 240,
        "impl_effort_multiplier": 0.65,
        "supports_legacy_xml": False,
        "supports_event_streaming": False,
        "primary_role": "Enterprise Automation & Cloud iPaaS",
        "best_for": "Business-IT teams orchestrating SaaS workflows, RevOps/HR/Finance automation, and rapid recipe-based APIs.",
        "strengths": ["Fastest time-to-value with 1,200+ SaaS connectors", "Accessible to both IT and business technologists", "Built-in workflow approvals & AI copilots"],
        "tradeoffs": ["Task-based pricing gets expensive at high volume", "Cloud-centric (limited air-gapped on-prem ESB)", "Not designed for high-frequency streaming or complex SOAP"],
        "scores": {
            "api_management": 7.4, "connectors_ecosystem": 9.5, "transformation_eip": 8.0, "batch_etl": 7.6,
            "event_streaming": 6.5, "throughput_latency": 6.6, "resilience_ha": 8.0,
            "security_compliance": 8.6, "observability_ops": 8.0, "dev_experience": 9.5, "tco_value": 6.5,
        },
    },
    {
        "id": "wso2",
        "name": "WSO2 Micro Integrator & APIM",
        "vendor": "WSO2",
        "category": "iPaaS & ESB",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Open-Source Core + Commercial Support / Choreo SaaS",
        "annual_base_license_usd": 24000,
        "cost_per_connector_usd": 350,
        "cost_per_million_calls_usd": 45,
        "impl_effort_multiplier": 1.15,
        "supports_legacy_xml": True,
        "supports_event_streaming": True,
        "primary_role": "Open-Source Enterprise ESB + Full API Management",
        "best_for": "Cost-conscious enterprises needing full API governance, SOAP/XML mediation, and Kubernetes-native open-source control.",
        "strengths": ["Strong combined API Manager + ESB capabilities", "No vendor lock-in with Apache 2.0 heritage", "Excellent TCO for high API volumes"],
        "tradeoffs": ["Steeper configuration & Synapse/Ballerina learning curve", "Smaller SaaS connector catalog than MuleSoft/Workato", "Requires stronger in-house DevOps for self-hosting"],
        "scores": {
            "api_management": 9.1, "connectors_ecosystem": 7.8, "transformation_eip": 8.8, "batch_etl": 8.2,
            "event_streaming": 7.6, "throughput_latency": 8.4, "resilience_ha": 8.5,
            "security_compliance": 9.0, "observability_ops": 8.1, "dev_experience": 7.3, "tco_value": 8.9,
        },
    },
    {
        "id": "ibm-app-connect",
        "name": "IBM App Connect Enterprise",
        "vendor": "IBM",
        "category": "iPaaS & ESB",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Commercial (VPC / Cloud Pak for Integration)",
        "annual_base_license_usd": 88000,
        "cost_per_connector_usd": 1800,
        "cost_per_million_calls_usd": 120,
        "impl_effort_multiplier": 1.2,
        "supports_legacy_xml": True,
        "supports_event_streaming": True,
        "primary_role": "Mission-Critical Mainframe, MQ & Hybrid ESB",
        "best_for": "Regulated banking, insurance, and manufacturing enterprises integrating mainframes, IBM MQ, SAP, and cloud APIs.",
        "strengths": ["Unmatched mainframe, CICS, EDI, and IBM MQ integration", "Battle-tested transactional integrity & HA", "Pairs tightly with IBM API Connect & Event Streams"],
        "tradeoffs": ["High licensing and platform complexity", "Slower developer onboarding for modern cloud-native teams", "Heavy operational footprint outside OpenShift/Cloud Pak"],
        "scores": {
            "api_management": 8.4, "connectors_ecosystem": 8.6, "transformation_eip": 9.4, "batch_etl": 9.2,
            "event_streaming": 8.2, "throughput_latency": 8.3, "resilience_ha": 9.4,
            "security_compliance": 9.5, "observability_ops": 8.3, "dev_experience": 6.9, "tco_value": 5.5,
        },
    },
    # --- Category 2: Open-Source & Event-Driven ---
    {
        "id": "apache-camel",
        "name": "Apache Camel (Quarkus / Karavan)",
        "vendor": "Apache Software Foundation",
        "category": "Open-Source & Event-Driven",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Apache 2.0 Open Source (Optional Red Hat Support)",
        "annual_base_license_usd": 8000,
        "cost_per_connector_usd": 150,
        "cost_per_million_calls_usd": 20,
        "impl_effort_multiplier": 1.25,
        "supports_legacy_xml": True,
        "supports_event_streaming": True,
        "primary_role": "Developer-First EIP Routing & Mediation Framework",
        "best_for": "Engineering-led teams wanting every Enterprise Integration Pattern in code, 300+ components, Kubernetes/Quarkus speed, and minimal licensing.",
        "strengths": [
            "Gold standard for all Enterprise Integration Patterns (REST DSL + SOAP + Batch)",
            "300+ components (SFTP, File2, Bindy CSV, JDBC Batch, Kafka, SAP, HTTP, OpenAPI)",
            "Streaming Splitter & Batch Aggregator handle multi-GB files with low memory on Quarkus",
        ],
        "tradeoffs": [
            "Requires Java/Kotlin/YAML engineering skills (Karavan adds visual design)",
            "No built-in API developer portal/monetization (pair with Kong/Apigee/APIM)",
            "Long-running batch checkpointing/restartability best paired with Spring Batch",
        ],
        "scores": {
            "api_management": 6.5, "connectors_ecosystem": 8.9, "transformation_eip": 9.7, "batch_etl": 9.6,
            "event_streaming": 8.8, "throughput_latency": 9.0, "resilience_ha": 8.9,
            "security_compliance": 8.2, "observability_ops": 8.4, "dev_experience": 8.3, "tco_value": 9.5,
        },
    },
    {
        "id": "apache-kafka",
        "name": "Apache Kafka (Confluent / Strimzi)",
        "vendor": "Apache / Confluent",
        "category": "Open-Source & Event-Driven",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Apache 2.0 / Managed SaaS Consumption",
        "annual_base_license_usd": 22000,
        "cost_per_connector_usd": 400,
        "cost_per_million_calls_usd": 25,
        "impl_effort_multiplier": 1.3,
        "supports_legacy_xml": False,
        "supports_event_streaming": True,
        "primary_role": "Distributed Event Streaming Backbone & CDC Hub",
        "best_for": "High-throughput asynchronous application decoupling, real-time analytics pipelines, event sourcing, and Debezium CDC.",
        "strengths": ["Massive horizontal throughput (millions of events/sec)", "Durable log replay, Schema Registry & Kafka Connect ecosystem", "Decouples producers and consumers with zero backpressure"],
        "tradeoffs": ["Not a synchronous API Gateway or request/reply ESB", "Operational complexity if self-managed without Confluent/MSK", "Event-driven mental model requires architectural discipline"],
        "scores": {
            "api_management": 5.0, "connectors_ecosystem": 8.3, "transformation_eip": 7.6, "batch_etl": 7.4,
            "event_streaming": 9.9, "throughput_latency": 9.7, "resilience_ha": 9.6,
            "security_compliance": 8.8, "observability_ops": 8.6, "dev_experience": 7.7, "tco_value": 8.4,
        },
    },
    {
        "id": "rabbitmq",
        "name": "RabbitMQ",
        "vendor": "Broadcom / Open Source",
        "category": "Open-Source & Event-Driven",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "MPL 2.0 Open Source (Optional Commercial Support)",
        "annual_base_license_usd": 6000,
        "cost_per_connector_usd": 120,
        "cost_per_million_calls_usd": 18,
        "impl_effort_multiplier": 1.15,
        "supports_legacy_xml": False,
        "supports_event_streaming": True,
        "primary_role": "Flexible Message Broker (AMQP/MQTT/Queues & DLX)",
        "best_for": "Reliable task queues, complex exchange routing, dead-letter exchanges, and microservice command/event messaging.",
        "strengths": ["Rich routing topologies (direct, topic, fanout, headers)", "Native dead-letter exchanges, TTL, and per-message acknowledgments", "Simple footprint for medium-to-high throughput workloads"],
        "tradeoffs": ["Lower raw streaming throughput & replayability than Kafka", "No built-in SaaS connectors or API management", "Requires external transformation/orchestration layer"],
        "scores": {
            "api_management": 4.5, "connectors_ecosystem": 6.4, "transformation_eip": 6.8, "batch_etl": 6.2,
            "event_streaming": 8.5, "throughput_latency": 8.6, "resilience_ha": 8.8,
            "security_compliance": 8.2, "observability_ops": 8.1, "dev_experience": 8.4, "tco_value": 9.4,
        },
    },
    {
        "id": "spring-integration",
        "name": "Spring Integration",
        "vendor": "Broadcom / Spring",
        "category": "Open-Source & Event-Driven",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Apache 2.0 Open Source",
        "annual_base_license_usd": 5000,
        "cost_per_connector_usd": 150,
        "cost_per_million_calls_usd": 15,
        "impl_effort_multiplier": 1.3,
        "supports_legacy_xml": True,
        "supports_event_streaming": True,
        "primary_role": "Embedded Java/Spring Boot EIP Messaging Framework",
        "best_for": "Java/Spring Boot organizations embedding EIP routing, SFTP/JMS/Kafka bridges, and transformations directly inside microservices.",
        "strengths": ["Seamless Spring Boot, Spring Security & Actuator integration", "Strong EIP abstractions (channels, aggregators, routers)", "Zero licensing cost and full testability"],
        "tradeoffs": ["Tightly coupled to JVM / Spring ecosystem", "Fewer out-of-the-box SaaS connectors than Camel or iPaaS", "No centralized visual governance or API portal"],
        "scores": {
            "api_management": 5.6, "connectors_ecosystem": 7.2, "transformation_eip": 8.9, "batch_etl": 9.4,
            "event_streaming": 8.2, "throughput_latency": 8.7, "resilience_ha": 8.5,
            "security_compliance": 8.6, "observability_ops": 8.5, "dev_experience": 8.1, "tco_value": 9.5,
        },
    },
    {
        "id": "redpanda",
        "name": "Redpanda",
        "vendor": "Redpanda Data",
        "category": "Open-Source & Event-Driven",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "BSL / Enterprise Managed BYOC",
        "annual_base_license_usd": 20000,
        "cost_per_connector_usd": 350,
        "cost_per_million_calls_usd": 22,
        "impl_effort_multiplier": 1.15,
        "supports_legacy_xml": False,
        "supports_event_streaming": True,
        "primary_role": "Ultra-Low-Latency Kafka-API Streaming Engine (C++)",
        "best_for": "Latency-sensitive event pipelines wanting Kafka API compatibility without JVM GC pauses or ZooKeeper/KRaft tuning overhead.",
        "strengths": ["Single C++ binary with ultra-low tail latency (p99)", "100% Kafka wire-protocol compatible + Redpanda Connect", "Lower compute/infrastructure footprint than vanilla Kafka"],
        "tradeoffs": ["Smaller enterprise ecosystem than Confluent/Kafka", "BSL source-available license for self-hosted core", "Still requires API gateway & iPaaS for sync/legacy integrations"],
        "scores": {
            "api_management": 5.0, "connectors_ecosystem": 7.7, "transformation_eip": 7.5, "batch_etl": 7.2,
            "event_streaming": 9.7, "throughput_latency": 9.9, "resilience_ha": 9.4,
            "security_compliance": 8.7, "observability_ops": 8.8, "dev_experience": 8.5, "tco_value": 8.6,
        },
    },
    # --- Category 3: API Gateways & Cloud-Native ---
    {
        "id": "kong",
        "name": "Kong Gateway / Konnect",
        "vendor": "Kong Inc.",
        "category": "API Gateways & Cloud-Native",
        "deployment": ["cloud", "hybrid", "on-prem"],
        "license_model": "Apache 2.0 Core + Enterprise Konnect SaaS",
        "annual_base_license_usd": 30000,
        "cost_per_connector_usd": 300,
        "cost_per_million_calls_usd": 35,
        "impl_effort_multiplier": 0.9,
        "supports_legacy_xml": False,
        "supports_event_streaming": False,
        "primary_role": "High-Performance Cloud-Native API Gateway & Mesh",
        "best_for": "Multi-cloud & Kubernetes API traffic management, rate limiting, OAuth/OIDC security, AI/LLM proxying, and sub-millisecond routing.",
        "strengths": ["Sub-millisecond proxy latency & massive RPS scalability", "Rich plugin ecosystem (auth, rate-limit, OpenTelemetry, GraphQL)", "Declarative decK GitOps & Kubernetes Ingress native"],
        "tradeoffs": ["Not a full ESB or heavy XML/EDI transformation engine", "Limited pre-built SaaS/ERP app connectors", "Pair with Camel/Kafka/iPaaS for complex orchestration"],
        "scores": {
            "api_management": 9.4, "connectors_ecosystem": 6.2, "transformation_eip": 6.8, "batch_etl": 3.5,
            "event_streaming": 6.6, "throughput_latency": 9.7, "resilience_ha": 9.2,
            "security_compliance": 9.3, "observability_ops": 9.1, "dev_experience": 9.0, "tco_value": 8.4,
        },
    },
    {
        "id": "apigee",
        "name": "Google Cloud Apigee",
        "vendor": "Google Cloud",
        "category": "API Gateways & Cloud-Native",
        "deployment": ["cloud", "hybrid"],
        "license_model": "Commercial (Subscription / Pay-As-You-Go)",
        "annual_base_license_usd": 65000,
        "cost_per_connector_usd": 900,
        "cost_per_million_calls_usd": 95,
        "impl_effort_multiplier": 0.95,
        "supports_legacy_xml": True,
        "supports_event_streaming": False,
        "primary_role": "Enterprise Full-Lifecycle API Management & Monetization",
        "best_for": "API-first enterprises requiring external partner portals, API monetization, advanced API security analytics, and hybrid deployment.",
        "strengths": ["Best-in-class API analytics, monetization & developer portal", "Advanced API threat protection & bot/abuse detection", "Pairs with Google Application Integration for connectors"],
        "tradeoffs": ["Enterprise tier pricing is substantial", "Deep complex EIP/ERP orchestration requires add-on services", "Best ergonomics when aligned with Google Cloud"],
        "scores": {
            "api_management": 9.8, "connectors_ecosystem": 7.5, "transformation_eip": 7.9, "batch_etl": 4.0,
            "event_streaming": 6.8, "throughput_latency": 9.0, "resilience_ha": 9.2,
            "security_compliance": 9.6, "observability_ops": 9.4, "dev_experience": 8.5, "tco_value": 6.4,
        },
    },
    {
        "id": "aws-integration",
        "name": "AWS API Gateway + EventBridge + Step Functions",
        "vendor": "Amazon Web Services",
        "category": "API Gateways & Cloud-Native",
        "deployment": ["cloud"],
        "license_model": "Serverless Pay-Per-Use",
        "annual_base_license_usd": 4000,
        "cost_per_connector_usd": 200,
        "cost_per_million_calls_usd": 38,
        "impl_effort_multiplier": 1.0,
        "supports_legacy_xml": False,
        "supports_event_streaming": True,
        "primary_role": "Serverless Cloud-Native API, Event & Workflow Suite",
        "best_for": "AWS-native architectures building elastic, pay-per-request APIs, event buses, SQS/SNS fan-out, and Step Functions orchestration.",
        "strengths": ["Zero idle server cost with elastic serverless scaling", "Tightly integrated IAM, CloudWatch, X-Ray & Lambda", "Step Functions + EventBridge Pipes cover orchestration cleanly"],
        "tradeoffs": ["High AWS cloud lock-in", "Limited legacy on-prem ERP/SOAP/EDI connectors out of the box", "Costs can spike under chatty high-frequency Step Functions"],
        "scores": {
            "api_management": 8.5, "connectors_ecosystem": 7.6, "transformation_eip": 7.8, "batch_etl": 8.3,
            "event_streaming": 9.2, "throughput_latency": 9.1, "resilience_ha": 9.5,
            "security_compliance": 9.4, "observability_ops": 8.9, "dev_experience": 8.6, "tco_value": 8.8,
        },
    },
    {
        "id": "azure-integration",
        "name": "Azure APIM + Service Bus + Logic Apps",
        "vendor": "Microsoft Azure",
        "category": "API Gateways & Cloud-Native",
        "deployment": ["cloud", "hybrid"],
        "license_model": "Consumption / Dedicated Cloud Tier",
        "annual_base_license_usd": 12000,
        "cost_per_connector_usd": 250,
        "cost_per_million_calls_usd": 42,
        "impl_effort_multiplier": 0.9,
        "supports_legacy_xml": True,
        "supports_event_streaming": True,
        "primary_role": "Enterprise Cloud & Hybrid Integration Suite (AIS)",
        "best_for": "Microsoft-centric enterprises uniting API Management, enterprise Service Bus queues, Event Grid, and 1,000+ Logic Apps connectors.",
        "strengths": ["Strong end-to-end suite (APIM + Service Bus + Logic Apps)", "1,000+ connectors including SAP, Dynamics 365 & M365", "Self-hosted APIM gateway supports hybrid/on-prem workloads"],
        "tradeoffs": ["Strong Azure ecosystem coupling", "Complex multi-service billing across APIM/Bus/Logic Apps", "Logic Apps visual workflows can become hard to version at scale"],
        "scores": {
            "api_management": 9.0, "connectors_ecosystem": 9.0, "transformation_eip": 8.6, "batch_etl": 8.1,
            "event_streaming": 8.9, "throughput_latency": 8.7, "resilience_ha": 9.3,
            "security_compliance": 9.5, "observability_ops": 9.0, "dev_experience": 8.7, "tco_value": 8.3,
        },
    },
]


def _percentile(vals: List[float], pct: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    if len(s) == 1:
        return round(s[0], 2)
    idx = (pct / 100.0) * (len(s) - 1)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return round(s[lo], 2)
    return round(s[lo] * (1.0 - (idx - lo)) + s[hi] * (idx - lo), 2)


class MiddlewareEvaluator:
    """Runs live benchmarks against the middleware hub and evaluates 14 enterprise platforms."""

    def __init__(self, hub: IntegrationMiddlewareHub) -> None:
        self.hub = hub
        self._lock = threading.Lock()
        self.benchmark_history: List[Dict[str, Any]] = []

    def run_live_benchmark(
        self,
        scenario: str = "full_suite",
        requests_per_scenario: int = 40,
        concurrency: int = 8,
    ) -> Dict[str, Any]:
        """Execute real concurrent load tests against the live middleware hub."""
        requests_per_scenario = max(5, min(250, int(requests_per_scenario)))
        concurrency = max(1, min(24, int(concurrency)))

        scenario_map = {
            "api_gateway_passthrough": ("API Gateway Pass-Through", "api-gateway-passthrough", False),
            "protocol_mediation_xml": ("Protocol Mediation (JSON <-> XML)", "order-to-erp-xml", False),
            "content_based_routing": ("Content-Based Router (VIP + Standard)", "order-content-router", False),
            "scatter_gather_360": ("Scatter-Gather 4-App Orchestration", "customer-360-scatter-gather", False),
            "batch_etl_splitter_bulk": ("Batch Integration (Camel Splitter + Chunked Load)", "batch-etl-splitter-aggregator", False),
            "event_pubsub_fanout": ("Event-Driven Pub/Sub Fan-Out", "event-fanout-pubsub", False),
            "chaos_resilience_stress": ("Chaos Resilience (30% ERP Faults + Retries/CB)", "order-to-erp-xml", True),
        }

        selected_keys = list(scenario_map.keys()) if scenario == "full_suite" else [scenario]
        results = []
        run_id = f"bench-{uuid.uuid4().hex[:8]}"
        started_at = time.time()

        for key in selected_keys:
            if key not in scenario_map:
                continue
            title, route_id, inject_chaos = scenario_map[key]
            results.append(
                self._run_single_scenario(
                    scenario_id=key,
                    title=title,
                    route_id=route_id,
                    total_requests=requests_per_scenario,
                    concurrency=concurrency,
                    inject_chaos=inject_chaos,
                )
            )

        summary = {
            "run_id": run_id,
            "timestamp": started_at,
            "scenario_mode": scenario,
            "requests_per_scenario": requests_per_scenario,
            "concurrency": concurrency,
            "scenarios": results,
            "overall_avg_rps": round(
                sum(r["throughput_rps"] for r in results) / max(1, len(results)), 1
            ),
            "overall_success_rate_pct": round(
                sum(r["success_rate_pct"] for r in results) / max(1, len(results)), 2
            ),
        }
        with self._lock:
            self.benchmark_history.insert(0, summary)
            self.benchmark_history = self.benchmark_history[:20]
        return summary

    def _run_single_scenario(
        self,
        scenario_id: str,
        title: str,
        route_id: str,
        total_requests: int,
        concurrency: int,
        inject_chaos: bool,
    ) -> Dict[str, Any]:
        # Snapshot fault config so chaos test restores cleanly
        erp_conn = self.hub.connectors["erp-legacy-xml"]
        prev_faults = erp_conn.faults.to_dict()
        prev_cb_opened = self.hub.breakers["erp-legacy-xml"].times_opened
        if inject_chaos:
            self.hub.breakers["erp-legacy-xml"].reset()
            erp_conn.update_faults({"failure_rate": 0.30, "force_down": False})

        latencies: List[float] = []
        success_count = 0
        failed_count = 0
        circuit_open_count = 0
        total_retries = 0
        dlq_captured = 0

        def make_payload(idx: int) -> Dict[str, Any]:
            if route_id == "api-gateway-passthrough":
                return {"customer_id": f"CUST-100{(idx % 3) + 1}"}
            if route_id == "batch-etl-splitter-aggregator":
                return {
                    "batch_id": f"BENCH-BATCH-{idx:04d}",
                    "chunk_size": 5,
                    "records": [
                        {
                            "order_id": f"B-{idx:03d}-{r:02d}",
                            "customer_id": f"CUST-100{(r % 3) + 1}",
                            "amount": 1200.0 + r * 350.0,
                            "currency": "USD",
                        }
                        for r in range(1, 11)
                    ],
                }
            amount = 14500.0 if (idx % 3 == 0) else 2450.0
            return {
                "order_id": f"BENCH-{scenario_id[:4].upper()}-{idx:04d}",
                "customer_id": f"CUST-100{(idx % 3) + 1}",
                "amount": amount,
                "currency": "USD",
                "region": "US-EAST" if idx % 2 == 0 else "EU-NORTH",
                "customer_email": f"buyer{idx}@enterprise.io",
                "credit_card": "4111-2222-3333-4242",
                "items": [{"sku": "SKU-ENT-01", "qty": 2, "price": amount / 2.0}],
            }

        def worker(idx: int) -> Dict[str, Any]:
            t0 = time.perf_counter()
            code, resp = self.hub.dispatch(
                route_id=route_id,
                payload=make_payload(idx),
                api_key="ent-key-internal-99",
                source_app="benchmark-harness",
                fast_mode=True,
                bypass_rate_limit=True,
            )
            dur = (time.perf_counter() - t0) * 1000.0
            trace = resp.get("trace", {})
            return {
                "http_status": code,
                "duration_ms": dur,
                "retries": int(trace.get("retries_used", 0)),
                "status": trace.get("status", "UNKNOWN"),
                "dlq": bool(resp.get("dlq_id")),
            }

        wall_start = time.perf_counter()
        try:
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                futs = [pool.submit(worker, i) for i in range(total_requests)]
                for f in as_completed(futs):
                    r = f.result()
                    latencies.append(r["duration_ms"])
                    total_retries += r["retries"]
                    if r["dlq"]:
                        dlq_captured += 1
                    if r["http_status"] == 200:
                        success_count += 1
                    else:
                        failed_count += 1
                        if r["status"] == "CIRCUIT_OPEN":
                            circuit_open_count += 1
        finally:
            if inject_chaos:
                erp_conn.update_faults(prev_faults)
                self.hub.breakers["erp-legacy-xml"].reset()

        wall_sec = max(0.001, time.perf_counter() - wall_start)
        cb_trips = max(0, self.hub.breakers["erp-legacy-xml"].times_opened - prev_cb_opened)

        return {
            "scenario_id": scenario_id,
            "title": title,
            "route_id": route_id,
            "total_requests": total_requests,
            "concurrency": concurrency,
            "wall_time_sec": round(wall_sec, 3),
            "throughput_rps": round(total_requests / wall_sec, 1),
            "success_count": success_count,
            "failed_count": failed_count,
            "success_rate_pct": round((success_count / total_requests) * 100.0, 2),
            "retries_executed": total_retries,
            "circuit_open_rejections": circuit_open_count,
            "circuit_breaker_trips": cb_trips,
            "dlq_captured": dlq_captured,
            "latency_ms": {
                "avg": round(sum(latencies) / max(1, len(latencies)), 2),
                "p50": _percentile(latencies, 50),
                "p95": _percentile(latencies, 95),
                "p99": _percentile(latencies, 99),
                "max": round(max(latencies) if latencies else 0.0, 2),
            },
        }

    def score_platforms(
        self,
        weights: Optional[Dict[str, float]] = None,
        category_filter: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Compute weighted scores and rankings across all 14 middleware platforms."""
        active_weights: Dict[str, float] = {}
        for c in EVALUATION_CRITERIA:
            cid = c["id"]
            raw = weights.get(cid, c["default_weight"]) if weights else c["default_weight"]
            active_weights[cid] = max(0.0, float(raw))

        total_weight = sum(active_weights.values())
        if total_weight <= 0:
            total_weight = 1.0
            active_weights = {c["id"]: 1.0 / len(EVALUATION_CRITERIA) for c in EVALUATION_CRITERIA}

        ranked = []
        for p in MIDDLEWARE_PLATFORMS:
            if category_filter and category_filter != "All" and p["category"] != category_filter:
                continue
            weighted_sum = sum(p["scores"][cid] * active_weights[cid] for cid in active_weights)
            weighted_score = round((weighted_sum / total_weight) * 10.0, 2)  # 0 to 100 scale
            ranked.append({
                **p,
                "weighted_score": weighted_score,
            })

        ranked.sort(key=lambda item: item["weighted_score"], reverse=True)
        for idx, item in enumerate(ranked, start=1):
            item["rank"] = idx

        return {
            "criteria": EVALUATION_CRITERIA,
            "weights": active_weights,
            "category_filter": category_filter or "All",
            "platforms": ranked,
        }

    def recommend_architecture(self, profile: Dict[str, Any]) -> Dict[str, Any]:
        """Recommend an optimal composite enterprise integration architecture & platform shortlist."""
        monthly_calls_m = max(0.1, float(profile.get("monthly_api_calls_millions", 25)))
        connector_count = max(1, int(profile.get("connector_count", 18)))
        deployment = str(profile.get("deployment_model", "hybrid")).lower()  # cloud, hybrid, on-prem
        legacy_xml = bool(profile.get("legacy_soap_xml", True))
        high_event_streaming = bool(profile.get("event_streaming_required", True))
        team_style = str(profile.get("team_skill", "balanced")).lower()  # low-code, pro-code, balanced
        budget_tier = str(profile.get("budget_tier", "mid")).lower()  # startup, mid, enterprise

        # Derive profile-tailored criterion weights
        weights = {c["id"]: float(c["default_weight"]) for c in EVALUATION_CRITERIA}
        if monthly_calls_m >= 50:
            weights["throughput_latency"] += 10
            weights["tco_value"] += 6
        if connector_count >= 15:
            weights["connectors_ecosystem"] += 10
        if legacy_xml:
            weights["transformation_eip"] += 10
        if high_event_streaming:
            weights["event_streaming"] += 12
        if team_style == "low-code":
            weights["dev_experience"] += 10
            weights["connectors_ecosystem"] += 6
        elif team_style == "pro-code":
            weights["tco_value"] += 8
            weights["throughput_latency"] += 6
        if budget_tier == "startup":
            weights["tco_value"] += 16
        elif budget_tier == "enterprise":
            weights["security_compliance"] += 8
            weights["api_management"] += 8

        scored = self.score_platforms(weights=weights)["platforms"]
        # Filter or boost by deployment support
        eligible = []
        for p in scored:
            bonus = 0.0
            if deployment in p["deployment"]:
                bonus += 4.0
            else:
                bonus -= 12.0
            if legacy_xml and p["supports_legacy_xml"]:
                bonus += 3.5
            if high_event_streaming and p["supports_event_streaming"]:
                bonus += 3.0
            fit_score = round(min(99.5, max(10.0, p["weighted_score"] + bonus)), 2)
            eligible.append({**p, "fit_score": fit_score})

        eligible.sort(key=lambda x: x["fit_score"], reverse=True)

        # Pick best-of-breed composite stack (API Gateway + Integration/Mediation + Event Backbone)
        best_gateway = next(
            (p for p in eligible if p["category"] == "API Gateways & Cloud-Native"), eligible[0]
        )
        best_mediation = next(
            (p for p in eligible if p["category"] == "iPaaS & ESB" or p["id"] in ("apache-camel", "spring-integration")),
            eligible[0],
        )
        best_streaming = next(
            (p for p in eligible if p["id"] in ("apache-kafka", "redpanda", "rabbitmq")),
            eligible[0],
        )

        if high_event_streaming and legacy_xml:
            pattern_name = "Hybrid Composable Mesh (API Gateway + ESB/iPaaS Mediation + Event Streaming)"
            rationale = (
                "Combining a low-latency API Gateway for external traffic, an EIP/ESB mediation layer for legacy SOAP/XML "
                "and ERP connectors, and a durable Event Broker for async fan-out avoids single-vendor bottlenecks and optimizes TCO."
            )
        elif high_event_streaming:
            pattern_name = "Event-Driven API Architecture (API Gateway + Streaming Backbone)"
            rationale = (
                "Decouple synchronous API ingress from high-throughput downstream app synchronization using an event backbone "
                "with schema governance, consumer groups, and dead-letter topics."
            )
        elif legacy_xml:
            pattern_name = "API-Led Legacy Modernization Hub (Gateway + Protocol Mediation)"
            rationale = (
                "Expose clean REST/JSON Experience APIs externally while translating to legacy SOAP/XML and on-prem ERP systems "
                "through a resilient mediation layer with circuit breakers and retries."
            )
        else:
            pattern_name = "Cloud-Native API & SaaS Integration Hub"
            rationale = (
                "Standardize API security and rate limiting at the gateway while orchestrating SaaS connectors and microservices "
                "with lightweight serverless or iPaaS flows."
            )

        return {
            "profile": {
                "monthly_api_calls_millions": monthly_calls_m,
                "connector_count": connector_count,
                "deployment_model": deployment,
                "legacy_soap_xml": legacy_xml,
                "event_streaming_required": high_event_streaming,
                "team_skill": team_style,
                "budget_tier": budget_tier,
            },
            "recommended_pattern": pattern_name,
            "rationale": rationale,
            "composite_stack": {
                "api_gateway_layer": {"id": best_gateway["id"], "name": best_gateway["name"], "fit_score": best_gateway["fit_score"]},
                "mediation_connector_layer": {"id": best_mediation["id"], "name": best_mediation["name"], "fit_score": best_mediation["fit_score"]},
                "event_backbone_layer": {"id": best_streaming["id"], "name": best_streaming["name"], "fit_score": best_streaming["fit_score"]},
            },
            "top_recommendations": eligible[:6],
        }

    def estimate_tco(self, inputs: Dict[str, Any]) -> Dict[str, Any]:
        """Calculate 3-year Total Cost of Ownership (USD) across all 14 platforms."""
        monthly_calls_m = max(0.5, float(inputs.get("monthly_api_calls_millions", 25)))
        connectors = max(1, int(inputs.get("connector_count", 15)))
        environments = max(1, int(inputs.get("environments", 3)))  # dev/stage/prod
        eng_rate_annual = max(50000.0, float(inputs.get("engineer_annual_cost_usd", 145000)))

        annual_calls_m = monthly_calls_m * 12.0
        rows = []
        for p in MIDDLEWARE_PLATFORMS:
            # Licensing / SaaS fee
            env_factor = 1.0 + 0.18 * max(0, environments - 1)
            annual_license = (
                p["annual_base_license_usd"] * env_factor
                + connectors * p["cost_per_connector_usd"]
                + annual_calls_m * p["cost_per_million_calls_usd"]
            )
            # Cloud/Infra compute
            infra_annual = 12000.0 * env_factor + (annual_calls_m * 18.0)
            if p["category"] == "Open-Source & Event-Driven":
                infra_annual *= 1.35
            # Year 1 implementation effort + ongoing ops
            impl_year1 = (0.45 + connectors * 0.03) * eng_rate_annual * p["impl_effort_multiplier"]
            ops_annual = (0.35 if p["category"] == "Open-Source & Event-Driven" else 0.22) * eng_rate_annual * p["impl_effort_multiplier"]

            year1 = annual_license + infra_annual + impl_year1
            year2 = annual_license * 1.05 + infra_annual * 1.05 + ops_annual
            year3 = annual_license * 1.10 + infra_annual * 1.10 + ops_annual
            total_3yr = year1 + year2 + year3

            rows.append({
                "id": p["id"],
                "name": p["name"],
                "category": p["category"],
                "license_model": p["license_model"],
                "year1_usd": round(year1),
                "year2_usd": round(year2),
                "year3_usd": round(year3),
                "total_3yr_usd": round(total_3yr),
                "breakdown_year1": {
                    "license_saas": round(annual_license),
                    "infrastructure": round(infra_annual),
                    "implementation_eng": round(impl_year1),
                },
            })

        rows.sort(key=lambda r: r["total_3yr_usd"])
        return {
            "assumptions": {
                "monthly_api_calls_millions": monthly_calls_m,
                "connector_count": connectors,
                "environments": environments,
                "engineer_annual_cost_usd": eng_rate_annual,
            },
            "estimates": rows,
        }

    def export_markdown_report(
        self,
        weights: Optional[Dict[str, float]] = None,
        profile: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Generate an executive Markdown report combining live benchmarks, scoring matrix, and TCO."""
        scored = self.score_platforms(weights=weights)
        rec = self.recommend_architecture(profile or {})
        tco = self.estimate_tco(profile or {})
        telemetry = self.hub.telemetry.summary()
        latest_bench = self.benchmark_history[0] if self.benchmark_history else None

        lines: List[str] = [
            "# Enterprise Integration Middleware Evaluation Report",
            "",
            f"Generated: `{time.strftime('%Y-%m-%d %H:%M:%S')}`",
            "",
            "## 1. Executive Recommendation",
            f"- **Recommended Pattern**: {rec['recommended_pattern']}",
            f"- **Rationale**: {rec['rationale']}",
            f"- **API Gateway Layer**: {rec['composite_stack']['api_gateway_layer']['name']} (Fit: {rec['composite_stack']['api_gateway_layer']['fit_score']})",
            f"- **Mediation & Connector Layer**: {rec['composite_stack']['mediation_connector_layer']['name']} (Fit: {rec['composite_stack']['mediation_connector_layer']['fit_score']})",
            f"- **Event Backbone Layer**: {rec['composite_stack']['event_backbone_layer']['name']} (Fit: {rec['composite_stack']['event_backbone_layer']['fit_score']})",
            "",
            "## 2. Weighted Middleware Platform Scorecard (14 Platforms)",
            "",
            "| Rank | Platform | Category | Weighted Score | Primary Role |",
            "|---:|---|---|---:|---|",
        ]
        for p in scored["platforms"]:
            lines.append(
                f"| {p['rank']} | {p['name']} | {p['category']} | **{p['weighted_score']}** | {p['primary_role']} |"
            )

        lines.extend([
            "",
            "## 3. 3-Year TCO Comparison (Top 8 Most Cost-Efficient)",
            "",
            "| Platform | Category | Year 1 (USD) | Year 2 (USD) | Year 3 (USD) | 3-Year Total (USD) |",
            "|---|---|---:|---:|---:|---:|",
        ])
        for row in tco["estimates"][:8]:
            lines.append(
                f"| {row['name']} | {row['category']} | ${row['year1_usd']:,} | ${row['year2_usd']:,} | ${row['year3_usd']:,} | **${row['total_3yr_usd']:,}** |"
            )

        lines.extend([
            "",
            "## 4. Live Middleware Prototype Telemetry",
            f"- **Total Requests Processed**: {telemetry['total_requests']}",
            f"- **Success Rate**: {telemetry['success_rate_pct']}%",
            f"- **Latency (p50 / p95 / p99)**: {telemetry['latency_ms']['p50']} ms / {telemetry['latency_ms']['p95']} ms / {telemetry['latency_ms']['p99']} ms",
            f"- **Total Retries Executed**: {telemetry['total_retries']}",
            f"- **Circuit Breaker Rejections**: {telemetry['circuit_open_rejections']}",
            f"- **Active DLQ Depth**: {self.hub.dlq.depth()}",
            "",
        ])

        if latest_bench:
            lines.extend([
                f"## 5. Latest Live Benchmark Run (`{latest_bench['run_id']}`)",
                "",
                "| Scenario | RPS | Success % | p50 (ms) | p95 (ms) | p99 (ms) | Retries | DLQ |",
                "|---|---:|---:|---:|---:|---:|---:|---:|",
            ])
            for s in latest_bench["scenarios"]:
                lines.append(
                    f"| {s['title']} | {s['throughput_rps']} | {s['success_rate_pct']}% | {s['latency_ms']['p50']} | {s['latency_ms']['p95']} | {s['latency_ms']['p99']} | {s['retries_executed']} | {s['dlq_captured']} |"
                )
        else:
            lines.append("## 5. Live Benchmark Run\nNo live benchmark executed yet. Run `/api/benchmarks/run` to populate empirical numbers.")

        return "\n".join(lines) + "\n"
