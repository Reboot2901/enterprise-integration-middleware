"""Streamlit UI for the Enterprise Integration Middleware Prototype & 14-Platform Evaluation Harness."""
from __future__ import annotations

import json
import pandas as pd
import streamlit as st

from middleware.evaluator import EVALUATION_CRITERIA, MiddlewareEvaluator
from middleware.router import IntegrationMiddlewareHub


st.set_page_config(
    page_title="Enterprise Integration Middleware Hub & Evaluator",
    page_icon="🔌",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# --- Session State Initialization ---
if "hub" not in st.session_state:
    st.session_state.hub = IntegrationMiddlewareHub()
if "evaluator" not in st.session_state:
    st.session_state.evaluator = MiddlewareEvaluator(st.session_state.hub)
if "last_dispatch" not in st.session_state:
    st.session_state.last_dispatch = None
if "last_benchmark" not in st.session_state:
    st.session_state.last_benchmark = None
if "weights" not in st.session_state:
    st.session_state.weights = {c["id"]: c["default_weight"] for c in EVALUATION_CRITERIA}

hub: IntegrationMiddlewareHub = st.session_state.hub
evaluator: MiddlewareEvaluator = st.session_state.evaluator

WEIGHT_PRESETS = {
    "Balanced Enterprise": {
        "api_management": 11, "connectors_ecosystem": 11, "transformation_eip": 11, "batch_etl": 10,
        "event_streaming": 9, "throughput_latency": 9, "resilience_ha": 9, "security_compliance": 9,
        "observability_ops": 7, "dev_experience": 7, "tco_value": 7,
    },
    "API + Batch (Apache Camel Focus)": {
        "api_management": 12, "connectors_ecosystem": 14, "transformation_eip": 22, "batch_etl": 24,
        "event_streaming": 8, "throughput_latency": 12, "resilience_ha": 12, "security_compliance": 8,
        "observability_ops": 8, "dev_experience": 8, "tco_value": 14,
    },
    "API-First & Low Latency": {
        "api_management": 22, "connectors_ecosystem": 6, "transformation_eip": 8, "batch_etl": 2,
        "event_streaming": 6, "throughput_latency": 20, "resilience_ha": 12, "security_compliance": 14,
        "observability_ops": 8, "dev_experience": 8, "tco_value": 8,
    },
    "Legacy ERP & Hybrid": {
        "api_management": 10, "connectors_ecosystem": 18, "transformation_eip": 20, "batch_etl": 18,
        "event_streaming": 6, "throughput_latency": 8, "resilience_ha": 12, "security_compliance": 12,
        "observability_ops": 6, "dev_experience": 8, "tco_value": 6,
    },
    "Event-Driven Streaming Scale": {
        "api_management": 6, "connectors_ecosystem": 8, "transformation_eip": 8, "batch_etl": 4,
        "event_streaming": 26, "throughput_latency": 22, "resilience_ha": 14, "security_compliance": 8,
        "observability_ops": 10, "dev_experience": 6, "tco_value": 8,
    },
    "Cost-Optimized Open Source": {
        "api_management": 8, "connectors_ecosystem": 8, "transformation_eip": 12, "batch_etl": 12,
        "event_streaming": 12, "throughput_latency": 12, "resilience_ha": 10, "security_compliance": 8,
        "observability_ops": 8, "dev_experience": 8, "tco_value": 26,
    },
}

# --- Header ---
hdr_left, hdr_right = st.columns([3, 1])
with hdr_left:
    st.title("🔌 Enterprise Integration Middleware Hub & Evaluator")
    st.caption(
        "Runnable API, Event & Batch Integration Prototype (Routing, JSON↔SOAP/XML Transform, "
        "Camel-Style Splitter/Batch ETL, Retries, Circuit Breakers, DLQ) + 14-Platform Evaluation Workbench"
    )
with hdr_right:
    st.write("")
    if st.button("🔄 Reset All Faults & Circuit Breakers", width="stretch"):
        hub.reset_all_faults()
        st.toast("All connector faults cleared and circuit breakers reset to CLOSED.")

# --- Global KPI Strip ---
tel = hub.telemetry.summary()
eb = hub.event_bus.snapshot()
k1, k2, k3, k4, k5, k6 = st.columns(6)
k1.metric("Total Requests", tel["total_requests"])
k2.metric("Success Rate", f"{tel['success_rate_pct']}%")
k3.metric("Latency (p50 / p95)", f"{tel['latency_ms']['p50']} / {tel['latency_ms']['p95']} ms")
k4.metric("Retries Executed", tel["total_retries"])
k5.metric("Event Bus Deliveries", eb["total_deliveries"])
k6.metric("Active DLQ Depth", hub.dlq.depth())

st.divider()

tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "🔌 1. Live Middleware Hub (API & Batch)",
    "⚡ 2. Live Benchmark Harness",
    "📊 3. 14-Platform Evaluation Matrix",
    "🏗️ 4. Architecture & 3-Yr TCO",
    "🔍 5. Traces, DLQ & Export",
])

# ==============================================================================
# TAB 1: LIVE MIDDLEWARE HUB
# ==============================================================================
with tab1:
    col_play, col_conn = st.columns([1.15, 0.85], gap="large")

    with col_play:
        st.subheader("API & Batch Integration Flow Playground")
        routes = hub.list_routes()
        route_labels = {r["route_id"]: f"{r['pattern']}  ({r['path']})" for r in routes}
        selected_route_id = st.selectbox(
            "Select Integration Pattern / Route",
            options=list(route_labels.keys()),
            format_func=lambda rid: route_labels[rid],
        )
        selected_route = next(r for r in routes if r["route_id"] == selected_route_id)
        st.info(selected_route["description"])

        c_key, c_idem = st.columns(2)
        with c_key:
            api_key = st.selectbox(
                "API Key (Auth Gateway)",
                options=[
                    "ent-key-partner-01",
                    "ent-key-mobile-02",
                    "ent-key-internal-99",
                    "invalid-key-401",
                ],
                format_func=lambda k: f"{k} ({'Invalid - Test 401' if 'invalid' in k else 'Valid'})",
            )
        with c_idem:
            idem_key = st.text_input("Idempotency-Key (Optional)", placeholder="e.g. txn-order-8841")

        default_payload_str = json.dumps(selected_route["sample_payload"], indent=2)
        payload_text = st.text_area(
            "Request Payload (JSON)",
            value=default_payload_str,
            height=230,
            key=f"payload_{selected_route_id}",
        )

        b1, b2 = st.columns(2)
        send_one = b1.button("🚀 Send Live Request", type="primary", width="stretch")
        send_burst = b2.button("🔥 Burst 5x (Test Retries / CB)", width="stretch")

        if send_one or send_burst:
            try:
                parsed_payload = json.loads(payload_text)
            except json.JSONDecodeError as exc:
                st.error(f"Invalid JSON payload: {exc}")
            else:
                count = 5 if send_burst else 1
                last_res = None
                for _ in range(count):
                    http_status, resp = hub.dispatch(
                        route_id=selected_route_id,
                        payload=parsed_payload,
                        api_key=api_key,
                        idempotency_key=idem_key.strip() or None,
                        source_app="streamlit-playground",
                    )
                    last_res = (http_status, resp)
                st.session_state.last_dispatch = last_res
                st.rerun()

        if st.session_state.last_dispatch:
            http_status, resp = st.session_state.last_dispatch
            trace = resp.get("trace", {})
            status_label = trace.get("status", "DONE")
            dur = trace.get("total_duration_ms", 0)
            if http_status == 200:
                st.success(f"HTTP {http_status} • {status_label} • {dur} ms • Correlation: `{resp.get('correlation_id')}`")
            else:
                dlq_note = f" • Captured in DLQ: `{resp.get('dlq_id')}`" if resp.get("dlq_id") else ""
                st.error(f"HTTP {http_status} • {status_label} • {dur} ms{dlq_note} — {resp.get('error', '')}")

            stages = trace.get("stages", [])
            if stages:
                st.markdown("**Pipeline Stage Waterfall**")
                stage_df = pd.DataFrame([
                    {"Stage": s["name"], "Status": s["status"], "Duration (ms)": s["duration_ms"], "Details": json.dumps(s.get("details", {}))}
                    for s in stages
                ])
                st.dataframe(stage_df, width="stretch", hide_index=True)

            p_left, p_right = st.columns(2)
            with p_left:
                st.markdown("**Transformed Wire Payload / Camel DSL**")
                transformed = resp.get("transformed_preview")
                if isinstance(transformed, dict) and "camel_route_dsl_equivalent" in transformed:
                    st.code(transformed["camel_route_dsl_equivalent"], language="java")
                elif isinstance(transformed, str):
                    st.code(transformed, language="xml")
                else:
                    st.json(transformed if transformed is not None else {})
            with p_right:
                st.markdown("**Aggregated API Response**")
                st.json(resp.get("result") if "result" in resp else {"error": resp.get("error"), "dlq_id": resp.get("dlq_id")})

    with col_conn:
        st.subheader("Connected Apps & Chaos Fault Injection")
        st.caption("Inject latency, failure rates, or full outages into any downstream system and watch retries, circuit breakers, and DLQ respond.")

        for conn in hub.list_connectors():
            cid = conn["connector_id"]
            cb = conn["circuit_breaker"]
            cb_icon = "🟢" if cb["state"] == "CLOSED" else ("🟡" if cb["state"] == "HALF_OPEN" else "🔴")
            with st.expander(
                f"{cb_icon} {conn['name']}  •  {conn['protocol']}  •  CB: {cb['state']}  ({conn['stats']['total_calls']} calls)",
                expanded=(cid in ("erp-legacy-xml", "batch-warehouse-etl")),
            ):
                st.caption(f"`{conn['endpoint']}` | Err: **{conn['stats']['error_rate_pct']}%** | Avg: **{conn['stats']['avg_latency_ms']} ms**")
                f_c1, f_c2 = st.columns(2)
                new_lat = f_c1.slider(
                    "Base Latency (ms)", 2, 400, int(conn["faults"]["base_latency_ms"]), key=f"lat_{cid}"
                )
                new_fail = f_c2.slider(
                    "Fault Rate (%)", 0, 100, int(round(conn["faults"]["failure_rate"] * 100)), step=5, key=f"fail_{cid}"
                )
                f_c3, f_c4 = st.columns(2)
                new_down = f_c3.toggle("Simulate Full Outage", value=bool(conn["faults"]["force_down"]), key=f"down_{cid}")

                if (
                    new_lat != int(conn["faults"]["base_latency_ms"])
                    or new_fail != int(round(conn["faults"]["failure_rate"] * 100))
                    or new_down != bool(conn["faults"]["force_down"])
                ):
                    hub.update_connector_faults(cid, {
                        "base_latency_ms": float(new_lat),
                        "failure_rate": new_fail / 100.0,
                        "force_down": new_down,
                    })

                if cb["state"] != "CLOSED":
                    if f_c4.button("Reset Circuit Breaker", key=f"rcb_{cid}"):
                        hub.reset_circuit_breaker(cid)
                        st.rerun()

        st.markdown("**Event-Driven Pub/Sub Broker Topics**")
        topic_rows = [
            {"Topic": name, "Buffered Events": info["depth"], "Consumer Groups": ", ".join(info["consumers"])}
            for name, info in eb["topics"].items()
        ]
        st.dataframe(pd.DataFrame(topic_rows), width="stretch", hide_index=True)

# ==============================================================================
# TAB 2: LIVE BENCHMARK HARNESS
# ==============================================================================
with tab2:
    st.subheader("Live Multi-Threaded Middleware & Chaos Benchmark Harness")
    bc1, bc2, bc3, bc4 = st.columns([2.2, 1, 1, 1])
    scenario_choices = {
        "full_suite": "Full 7-Scenario Enterprise Suite (API + Batch + Events + Chaos)",
        "api_gateway_passthrough": "API Gateway Pass-Through (Auth + Rate Limit)",
        "protocol_mediation_xml": "Protocol Mediation (REST JSON <-> Legacy SOAP/XML)",
        "content_based_routing": "Content-Based Router (VIP Fraud + ERP + Events)",
        "scatter_gather_360": "Scatter-Gather 4-App Parallel Orchestration",
        "batch_etl_splitter_bulk": "Batch Integration (Camel Splitter + Chunked Load)",
        "event_pubsub_fanout": "Event-Driven Pub/Sub Fan-Out + PII Masking",
        "chaos_resilience_stress": "Chaos Resilience Stress (30% ERP Faults + Retries/CB)",
    }
    b_scenario = bc1.selectbox("Workload", list(scenario_choices.keys()), format_func=lambda k: scenario_choices[k])
    b_reqs = bc2.number_input("Requests / Scenario", min_value=10, max_value=200, value=40, step=10)
    b_conc = bc3.number_input("Concurrency Threads", min_value=1, max_value=24, value=8, step=1)
    bc4.write("")
    if bc4.button("▶️ Run Benchmark", type="primary", width="stretch"):
        with st.spinner("Executing concurrent workloads against the live middleware engine..."):
            st.session_state.last_benchmark = evaluator.run_live_benchmark(
                scenario=b_scenario,
                requests_per_scenario=int(b_reqs),
                concurrency=int(b_conc),
            )
        st.rerun()

    bench = st.session_state.last_benchmark
    if bench:
        bm1, bm2, bm3 = st.columns(3)
        bm1.metric("Benchmark Run ID", bench["run_id"])
        bm2.metric("Average Throughput", f"{bench['overall_avg_rps']} RPS")
        bm3.metric("Average Success Rate", f"{bench['overall_success_rate_pct']}%")

        rows = []
        for s in bench["scenarios"]:
            rows.append({
                "Scenario": s["title"],
                "Throughput (RPS)": s["throughput_rps"],
                "Success %": s["success_rate_pct"],
                "p50 (ms)": s["latency_ms"]["p50"],
                "p95 (ms)": s["latency_ms"]["p95"],
                "p99 (ms)": s["latency_ms"]["p99"],
                "Retries": s["retries_executed"],
                "CB Trips": s["circuit_breaker_trips"],
                "DLQ": s["dlq_captured"],
            })
        bdf = pd.DataFrame(rows)

        ch1, ch2 = st.columns(2)
        with ch1:
            st.markdown("**Measured Throughput (Requests / Sec)**")
            st.bar_chart(bdf.set_index("Scenario")["Throughput (RPS)"])
        with ch2:
            st.markdown("**Latency Percentiles (p50 vs p95 vs p99 ms)**")
            st.bar_chart(bdf.set_index("Scenario")[["p50 (ms)", "p95 (ms)", "p99 (ms)"]])

        st.dataframe(bdf, width="stretch", hide_index=True)
    else:
        st.info("Click **Run Benchmark** above to measure live throughput (RPS), latency percentiles, and chaos retry recovery.")

# ==============================================================================
# TAB 3: 14-PLATFORM EVALUATION MATRIX
# ==============================================================================
with tab3:
    st.subheader("Enterprise Integration Middleware Scorecard (14 Platforms • 11 Criteria)")

    mc1, mc2 = st.columns([1.2, 1.8])
    category_filter = mc1.radio(
        "Filter Category",
        ["All", "iPaaS & ESB", "Open-Source & Event-Driven", "API Gateways & Cloud-Native"],
        horizontal=True,
    )
    preset_choice = mc2.selectbox("Apply Weight Preset", ["(Custom)"] + list(WEIGHT_PRESETS.keys()))
    if preset_choice != "(Custom)":
        st.session_state.weights = dict(WEIGHT_PRESETS[preset_choice])

    with st.expander("⚖️ Adjust Evaluation Criterion Weights (11 Criteria incl. Batch & API)", expanded=False):
        w_cols = st.columns(3)
        for idx, crit in enumerate(EVALUATION_CRITERIA):
            cid = crit["id"]
            st.session_state.weights[cid] = w_cols[idx % 3].slider(
                crit["label"],
                min_value=0,
                max_value=30,
                value=int(st.session_state.weights.get(cid, crit["default_weight"])),
                help=crit["description"],
                key=f"w_{cid}_{preset_choice}",
            )

    scored = evaluator.score_platforms(weights=st.session_state.weights, category_filter=category_filter)
    platforms = scored["platforms"]

    score_df = pd.DataFrame([
        {
            "Rank": p["rank"],
            "Platform": p["name"],
            "Category": p["category"],
            "Weighted Score": p["weighted_score"],
            "API Mgmt": p["scores"]["api_management"],
            "Transform/EIP": p["scores"]["transformation_eip"],
            "Batch ETL": p["scores"]["batch_etl"],
            "Event Stream": p["scores"]["event_streaming"],
            "TCO Value": p["scores"]["tco_value"],
            "Deployment": ", ".join(p["deployment"]),
            "Primary Role": p["primary_role"],
        }
        for p in platforms
    ])

    st.bar_chart(score_df.set_index("Platform")["Weighted Score"])
    st.dataframe(score_df, width="stretch", hide_index=True)

    st.markdown("---")
    st.subheader("Platform Deep-Dive & Side-by-Side Comparison")
    all_platforms = evaluator.score_platforms(weights=st.session_state.weights)["platforms"]
    p_map = {p["id"]: p for p in all_platforms}
    default_a = "apache-camel" if "apache-camel" in p_map else all_platforms[0]["id"]
    default_b = "mulesoft" if "mulesoft" in p_map else all_platforms[1]["id"]

    cmp1, cmp2 = st.columns(2)
    ids = list(p_map.keys())
    pick_a = cmp1.selectbox("Platform A", ids, index=ids.index(default_a), format_func=lambda x: p_map[x]["name"])
    pick_b = cmp2.selectbox("Platform B", ids, index=ids.index(default_b), format_func=lambda x: p_map[x]["name"])

    for col, pid in ((cmp1, pick_a), (cmp2, pick_b)):
        p = p_map[pid]
        with col:
            st.markdown(f"### {p['name']} — **{p['weighted_score']} / 100**")
            st.caption(f"{p['category']} • {p['license_model']}")
            st.write(f"**Best For:** {p['best_for']}")
            st.markdown("**Key Strengths**")
            for s in p["strengths"]:
                st.markdown(f"- ✅ {s}")
            st.markdown("**Trade-offs & Risks**")
            for t in p["tradeoffs"]:
                st.markdown(f"- ⚠️ {t}")

    comp_rows = [
        {
            "Criterion": c["label"],
            p_map[pick_a]["name"]: p_map[pick_a]["scores"][c["id"]],
            p_map[pick_b]["name"]: p_map[pick_b]["scores"][c["id"]],
        }
        for c in EVALUATION_CRITERIA
    ]
    st.bar_chart(pd.DataFrame(comp_rows).set_index("Criterion"))

# ==============================================================================
# TAB 4: ARCHITECTURE RECOMMENDER & 3-YEAR TCO
# ==============================================================================
with tab4:
    col_prof, col_tco = st.columns([1.0, 1.1], gap="large")

    with col_prof:
        st.subheader("Enterprise Profile & Architecture Recommender")
        p1, p2 = st.columns(2)
        prof_calls = p1.number_input("Monthly API Calls (Millions)", min_value=1, max_value=1000, value=35)
        prof_conns = p2.number_input("Connected Apps / Systems", min_value=1, max_value=200, value=18)
        p3, p4 = st.columns(2)
        prof_envs = p3.number_input("Environments (Dev/Stage/Prod)", min_value=1, max_value=8, value=3)
        prof_deploy = p4.selectbox("Deployment Model", ["hybrid", "cloud", "on-prem"])
        p5, p6 = st.columns(2)
        prof_team = p5.selectbox("Engineering Team Style", ["balanced", "low-code", "pro-code"])
        prof_budget = p6.selectbox("Budget Tier", ["mid", "startup", "enterprise"])

        prof_xml = st.checkbox("Requires Legacy ERP / SOAP / XML Mediation", value=True)
        prof_stream = st.checkbox("Requires Real-Time Event Streaming / Pub-Sub", value=True)

        profile = {
            "monthly_api_calls_millions": prof_calls,
            "connector_count": prof_conns,
            "environments": prof_envs,
            "deployment_model": prof_deploy,
            "team_skill": prof_team,
            "budget_tier": prof_budget,
            "legacy_soap_xml": prof_xml,
            "event_streaming_required": prof_stream,
        }
        rec = evaluator.recommend_architecture(profile)
        st.success(f"**Recommended Pattern:** {rec['recommended_pattern']}")
        st.write(rec["rationale"])

        st.markdown("**Recommended 3-Layer Composable Stack**")
        stack = rec["composite_stack"]
        s1, s2, s3 = st.columns(3)
        s1.metric("1. API Gateway", stack["api_gateway_layer"]["name"], f"Fit {stack['api_gateway_layer']['fit_score']}")
        s2.metric("2. Mediation / Batch", stack["mediation_connector_layer"]["name"], f"Fit {stack['mediation_connector_layer']['fit_score']}")
        s3.metric("3. Event Backbone", stack["event_backbone_layer"]["name"], f"Fit {stack['event_backbone_layer']['fit_score']}")

        st.markdown("**Top 6 Tailored Shortlist**")
        shortlist_df = pd.DataFrame([
            {"Rank": i + 1, "Platform": p["name"], "Category": p["category"], "Fit Score": p["fit_score"]}
            for i, p in enumerate(rec["top_recommendations"])
        ])
        st.dataframe(shortlist_df, width="stretch", hide_index=True)

    with col_tco:
        st.subheader("3-Year Total Cost of Ownership (USD)")
        tco = evaluator.estimate_tco(profile)
        tco_df = pd.DataFrame([
            {
                "Platform": e["name"],
                "Category": e["category"],
                "Year 1 ($)": e["year1_usd"],
                "Year 2 ($)": e["year2_usd"],
                "Year 3 ($)": e["year3_usd"],
                "3-Year Total ($)": e["total_3yr_usd"],
            }
            for e in tco["estimates"]
        ])
        st.bar_chart(tco_df.head(10).set_index("Platform")["3-Year Total ($)"])
        st.dataframe(
            tco_df.style.format({
                "Year 1 ($)": "${:,.0f}",
                "Year 2 ($)": "${:,.0f}",
                "Year 3 ($)": "${:,.0f}",
                "3-Year Total ($)": "${:,.0f}",
            }),
            width="stretch",
            hide_index=True,
        )

# ==============================================================================
# TAB 5: TRACES, DLQ & EXPORT
# ==============================================================================
with tab5:
    t_col, d_col = st.columns(2, gap="large")

    with t_col:
        st.subheader("Live Distributed Request Traces")
        traces = hub.telemetry.list_traces(limit=30)
        if traces:
            tr_df = pd.DataFrame([
                {
                    "Correlation ID": t["correlation_id"],
                    "Route": t["route_id"],
                    "HTTP": t["http_status"],
                    "Status": t["status"],
                    "Duration (ms)": t["total_duration_ms"],
                    "Retries": t["retries_used"],
                    "Targets": ", ".join(t["target_apps"]),
                }
                for t in traces
            ])
            st.dataframe(tr_df, width="stretch", hide_index=True)
        else:
            st.info("No traces recorded yet. Send a live request in Tab 1 or run a benchmark in Tab 2.")

    with d_col:
        st.subheader("Dead Letter Queue (DLQ) & Replay")
        dlq_items = hub.dlq.list_items(limit=30)
        if dlq_items:
            if st.button("🗑️ Purge DLQ"):
                hub.dlq.clear()
                st.rerun()
            for item in dlq_items:
                with st.container(border=True):
                    c_info, c_btn = st.columns([3, 1])
                    c_info.markdown(f"**`{item['dlq_id']}`** • `{item['route_id']}` → `{item['target_app']}`")
                    c_info.caption(f"Reason: {item['reason']}")
                    if item["replayed"]:
                        c_btn.success(item["replay_status"])
                    else:
                        if c_btn.button("Replay", key=f"rep_{item['dlq_id']}", width="stretch"):
                            hub.replay_dlq_item(item["dlq_id"])
                            st.rerun()
        else:
            st.info("DLQ is empty. Send the sample Batch Integration request or inject an ERP outage in Tab 1 to test DLQ capture and replay.")

        st.markdown("---")
        st.subheader("Export Evaluation Report")
        md_report = evaluator.export_markdown_report(weights=st.session_state.weights, profile=profile)
        json_report = json.dumps({
            "scorecard": evaluator.score_platforms(weights=st.session_state.weights),
            "recommendation": rec,
            "tco": tco,
            "telemetry": tel,
            "latest_benchmark": evaluator.benchmark_history[0] if evaluator.benchmark_history else None,
        }, indent=2)
        ex1, ex2 = st.columns(2)
        ex1.download_button(
            "⬇️ Download Markdown Report (.md)",
            data=md_report,
            file_name="enterprise-middleware-evaluation.md",
            mime="text/markdown",
            width="stretch",
            type="primary",
        )
        ex2.download_button(
            "⬇️ Download JSON Snapshot (.json)",
            data=json_report,
            file_name="enterprise-middleware-evaluation.json",
            mime="application/json",
            width="stretch",
        )
