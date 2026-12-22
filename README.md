# Enterprise Integration Middleware Prototype & Evaluation Harness

A zero-dependency Python 3.12 runnable **Enterprise Integration Middleware Hub** combined with a **Live Benchmark Harness** and **14-Platform Evaluation Workbench** covering API Gateways, iPaaS/ESB, Open-Source EIP frameworks, Event Streaming Brokers, and Cloud-Native integration suites.

## Features

### 1. Runnable Middleware Prototype (`middleware/`)
- **API Gateway Pipeline**: API Key authentication (`X-API-Key`), per-client Token Bucket Rate Limiter, TTL Idempotency Cache (`Idempotency-Key`), and PII masking.
- **Enterprise Integration Patterns (EIP)**:
  - **Protocol Mediation** (`/gateway/v1/orders/erp-sync`): Validates canonical REST JSON, converts to Legacy ERP SOAP/XML envelope, invokes on-prem ERP connector, and transforms XML response back to JSON.
  - **Content-Based Router** (`/gateway/v1/orders/smart-route`): Routes high-value orders (`>= $10,000`) through the Fraud Risk Engine, Priority ERP, and `orders.high_value` topic.
  - **Scatter-Gather Orchestration** (`/gateway/v1/orchestrate/order-360`): Concurrent 4-app fan-out across CRM SaaS, Inventory Microservice, Billing Gateway, and Legacy ERP XML with response aggregation.
  - **Event-Driven Pub/Sub Fan-Out** (`/gateway/v1/events/orders`): PII redaction and asynchronous multi-consumer topic delivery.
  - **API Gateway Pass-Through** (`/gateway/v1/crm/accounts/lookup`): Low-latency proxying with auth, throttling, and caching.
- **Resilience & Chaos Controls**: Per-connector latency/failure/outage injection, Exponential Backoff Retries with Jitter, `CLOSED -> OPEN -> HALF_OPEN` Circuit Breakers, and a Dead Letter Queue (DLQ) with one-click Replay.

### 2. Live Benchmark & Chaos Stress Harness (`middleware/evaluator.py`)
- Multi-threaded concurrent workload runner across all 5 integration patterns plus a **30% Fault Chaos Resilience Stress Test**.
- Empirically measures sustained throughput (RPS), latency percentiles (`p50`, `p95`, `p99`), retry recovery, circuit breaker trips, and DLQ capture.

### 3. 14-Platform Enterprise Evaluation Matrix, Recommender & 3-Year TCO
Covers all three enterprise categories:
- **iPaaS & ESB**: MuleSoft Anypoint, Boomi Enterprise, Workato, WSO2 Micro Integrator & APIM, IBM App Connect Enterprise
- **Open-Source & Event-Driven**: Apache Camel, Apache Kafka, RabbitMQ, Spring Integration, Redpanda
- **API Gateways & Cloud-Native**: Kong Gateway / Konnect, Google Cloud Apigee, AWS API Gateway + EventBridge + Step Functions, Azure APIM + Service Bus + Logic Apps

Includes 10 weighted criteria with presets, a composable architecture recommender, a 3-year TCO calculator, and Markdown/JSON report export.

## Quick Start

### Option 1: Streamlit Workbench (Recommended — Ready for Streamlit Community Cloud)

```powershell
cd C:\Users\AryaBalaji\.gemini\antigravity\scratch\enterprise-integration-middleware
pip install -r requirements.txt
streamlit run streamlit_app.py
```

Or double-click `Run-Streamlit.bat` on Windows.  
For **Streamlit Community Cloud**, connect this GitHub repo and set Main file path to `streamlit_app.py`.

### Option 2: Zero-Dependency Built-in HTTP Server

```powershell
cd C:\Users\AryaBalaji\.gemini\antigravity\scratch\enterprise-integration-middleware
python server.py --port 8765
```

Open `http://127.0.0.1:8765` in your browser.

## Run Automated Tests

```powershell
cd C:\Users\AryaBalaji\.gemini\antigravity\scratch\enterprise-integration-middleware
python -m unittest discover -s tests -v
```
