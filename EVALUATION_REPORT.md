# Enterprise Integration Middleware Evaluation Report

Generated: `2026-12-22 15:26:47`

## 1. Executive Recommendation
- **Recommended Pattern**: Hybrid Composable Mesh (API Gateway + ESB/iPaaS Mediation + Event Streaming)
- **Rationale**: Combining a low-latency API Gateway for external traffic, an EIP/ESB mediation layer for legacy SOAP/XML and ERP connectors, and a durable Event Broker for async fan-out avoids single-vendor bottlenecks and optimizes TCO.
- **API Gateway Layer**: Azure APIM + Service Bus + Logic Apps (Fit: 98.83)
- **Mediation & Connector Layer**: Apache Camel (Quarkus / Karavan) (Fit: 98.47)
- **Event Backbone Layer**: Apache Kafka (Confluent / Strimzi) (Fit: 90.08)

## 2. Weighted Middleware Platform Scorecard (14 Platforms)

| Rank | Platform | Category | Weighted Score | Primary Role |
|---:|---|---|---:|---|
| 1 | Azure APIM + Service Bus + Logic Apps | API Gateways & Cloud-Native | **88.32** | Enterprise Cloud & Hybrid Integration Suite (AIS) |
| 2 | Apache Camel (Quarkus / Karavan) | Open-Source & Event-Driven | **86.96** | Developer-First EIP Routing & Mediation Framework |
| 3 | MuleSoft Anypoint | iPaaS & ESB | **86.61** | Full-Lifecycle API-Led iPaaS & ESB |
| 4 | AWS API Gateway + EventBridge + Step Functions | API Gateways & Cloud-Native | **86.48** | Serverless Cloud-Native API, Event & Workflow Suite |
| 5 | IBM App Connect Enterprise | iPaaS & ESB | **84.59** | Mission-Critical Mainframe, MQ & Hybrid ESB |
| 6 | Boomi Enterprise | iPaaS & ESB | **83.73** | Low-Code Hybrid iPaaS & B2B/EDI Hub |
| 7 | WSO2 Micro Integrator & APIM | iPaaS & ESB | **83.63** | Open-Source Enterprise ESB + Full API Management |
| 8 | Spring Integration | Open-Source & Event-Driven | **82.14** | Embedded Java/Spring Boot EIP Messaging Framework |
| 9 | Apache Kafka (Confluent / Strimzi) | Open-Source & Event-Driven | **81.88** | Distributed Event Streaming Backbone & CDC Hub |
| 10 | Redpanda | Open-Source & Event-Driven | **81.48** | Ultra-Low-Latency Kafka-API Streaming Engine (C++) |
| 11 | Google Cloud Apigee | API Gateways & Cloud-Native | **79.87** | Enterprise Full-Lifecycle API Management & Monetization |
| 12 | Workato | iPaaS & ESB | **78.52** | Enterprise Automation & Cloud iPaaS |
| 13 | Kong Gateway / Konnect | API Gateways & Cloud-Native | **78.01** | High-Performance Cloud-Native API Gateway & Mesh |
| 14 | RabbitMQ | Open-Source & Event-Driven | **74.49** | Flexible Message Broker (AMQP/MQTT/Queues & DLX) |

## 3. 3-Year TCO Comparison (Top 8 Most Cost-Efficient)

| Platform | Category | Year 1 (USD) | Year 2 (USD) | Year 3 (USD) | 3-Year Total (USD) |
|---|---|---:|---:|---:|---:|
| AWS API Gateway + EventBridge + Step Functions | API Gateways & Cloud-Native | $172,060 | $75,538 | $77,616 | **$325,214** |
| Azure APIM + Service Bus + Logic Apps | API Gateways & Cloud-Native | $171,840 | $85,820 | $88,539 | **$346,198** |
| RabbitMQ | Open-Source & Event-Driven | $194,757 | $105,279 | $107,513 | **$407,548** |
| Kong Gateway / Konnect | API Gateways & Cloud-Native | $194,970 | $110,106 | $113,982 | **$419,058** |
| Spring Integration | Open-Source & Event-Driven | $212,522 | $110,991 | $113,134 | **$436,647** |
| Apache Camel (Quarkus / Karavan) | Open-Source & Event-Driven | $211,577 | $114,312 | $116,735 | **$442,624** |
| WSO2 Micro Integrator & APIM | iPaaS & ESB | $223,185 | $113,450 | $117,106 | **$453,742** |
| Redpanda | Open-Source & Event-Driven | $218,447 | $130,153 | $133,572 | **$482,172** |

## 4. Live Middleware Prototype Telemetry
- **Total Requests Processed**: 210
- **Success Rate**: 100.0%
- **Latency (p50 / p95 / p99)**: 2.91 ms / 6.78 ms / 10.96 ms
- **Total Retries Executed**: 9
- **Circuit Breaker Rejections**: 0
- **Active DLQ Depth**: 0

## 5. Latest Live Benchmark Run (`bench-70894a90`)

| Scenario | RPS | Success % | p50 (ms) | p95 (ms) | p99 (ms) | Retries | DLQ |
|---|---:|---:|---:|---:|---:|---:|---:|
| API Gateway Pass-Through | 3703.4 | 100.0% | 1.52 | 1.76 | 1.96 | 0 | 0 |
| Protocol Mediation (JSON <-> XML) | 2118.0 | 100.0% | 2.79 | 3.88 | 4.03 | 0 | 0 |
| Content-Based Router (VIP + Standard) | 1284.6 | 100.0% | 4.97 | 6.6 | 7.37 | 0 | 0 |
| Scatter-Gather 4-App Orchestration | 1128.9 | 100.0% | 5.51 | 11.33 | 12.4 | 0 | 0 |
| Batch Integration (Camel Splitter + Chunked Load) | 1826.9 | 100.0% | 3.44 | 4.02 | 4.21 | 0 | 0 |
| Event-Driven Pub/Sub Fan-Out | 6787.6 | 100.0% | 0.08 | 0.12 | 0.14 | 0 | 0 |
| Chaos Resilience (30% ERP Faults + Retries/CB) | 1759.0 | 100.0% | 2.62 | 4.85 | 6.4 | 9 | 0 |
