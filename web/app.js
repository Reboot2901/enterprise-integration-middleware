const state = {
  routes: [],
  criteria: [],
  weights: {},
  categoryFilter: "All",
  platforms: [],
  selectedPlatformId: null,
};

const WEIGHT_PRESETS = {
  balanced: { api_management: 11, connectors_ecosystem: 11, transformation_eip: 11, batch_etl: 10, event_streaming: 9, throughput_latency: 9, resilience_ha: 9, security_compliance: 9, observability_ops: 7, dev_experience: 7, tco_value: 7 },
  api_batch_camel: { api_management: 12, connectors_ecosystem: 14, transformation_eip: 22, batch_etl: 24, event_streaming: 8, throughput_latency: 12, resilience_ha: 12, security_compliance: 8, observability_ops: 8, dev_experience: 8, tco_value: 14 },
  api_first: { api_management: 22, connectors_ecosystem: 6, transformation_eip: 8, batch_etl: 2, event_streaming: 6, throughput_latency: 20, resilience_ha: 12, security_compliance: 14, observability_ops: 8, dev_experience: 8, tco_value: 8 },
  legacy_erp: { api_management: 10, connectors_ecosystem: 18, transformation_eip: 20, batch_etl: 18, event_streaming: 6, throughput_latency: 8, resilience_ha: 12, security_compliance: 12, observability_ops: 6, dev_experience: 8, tco_value: 6 },
  event_scale: { api_management: 6, connectors_ecosystem: 8, transformation_eip: 8, batch_etl: 4, event_streaming: 26, throughput_latency: 22, resilience_ha: 14, security_compliance: 8, observability_ops: 10, dev_experience: 6, tco_value: 8 },
  cost_oss: { api_management: 8, connectors_ecosystem: 8, transformation_eip: 12, batch_etl: 12, event_streaming: 12, throughput_latency: 12, resilience_ha: 10, security_compliance: 8, observability_ops: 8, dev_experience: 8, tco_value: 26 },
};

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    ...options,
  });
  const text = await res.text();
  try {
    return { status: res.status, data: JSON.parse(text) };
  } catch {
    return { status: res.status, data: text };
  }
}

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function fmtUsd(n) {
  return "$" + Math.round(Number(n || 0)).toLocaleString("en-US");
}

// --- Tabs ---
document.querySelectorAll(".tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
    document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
    btn.classList.add("active");
    document.getElementById("tab-" + btn.dataset.tab).classList.add("active");
    if (btn.dataset.tab === "observability") {
      refreshTracesAndDlq();
    }
  });
});

// --- Load Overview ---
async function refreshOverview() {
  const { data } = await api("/api/overview");
  if (!data || !data.telemetry) return;

  const t = data.telemetry;
  document.getElementById("kpiTotal").textContent = t.total_requests;
  document.getElementById("kpiSuccess").textContent = t.success_rate_pct + "%";
  document.getElementById("kpiLatency").textContent =
    `${t.latency_ms.p50} / ${t.latency_ms.p95} / ${t.latency_ms.p99} ms`;
  document.getElementById("kpiRetries").textContent = t.total_retries;
  document.getElementById("kpiEvents").textContent = data.event_bus.total_deliveries;
  document.getElementById("kpiDlq").textContent = data.dlq_depth;

  if (!state.routes.length && data.routes) {
    state.routes = data.routes;
    const sel = document.getElementById("routeSelect");
    sel.innerHTML = state.routes
      .map((r) => `<option value="${r.route_id}">${escapeHtml(r.pattern)} (${r.path})</option>`)
      .join("");
    onRouteChange();
  }

  renderConnectors(data.connectors || []);
  renderEventBus(data.event_bus || {});
}

function onRouteChange() {
  const sel = document.getElementById("routeSelect");
  const route = state.routes.find((r) => r.route_id === sel.value);
  if (!route) return;
  document.getElementById("routeDesc").textContent = route.description;
  document.getElementById("payloadEditor").value = JSON.stringify(route.sample_payload, null, 2);
}

document.getElementById("routeSelect").addEventListener("change", onRouteChange);

function renderConnectors(connectors) {
  const wrap = document.getElementById("connectorsList");
  wrap.innerHTML = connectors
    .map((c) => {
      const cb = c.circuit_breaker;
      const cbClass = cb.state === "CLOSED" ? "badge-ok" : cb.state === "HALF_OPEN" ? "badge-warn" : "badge-danger";
      const failPct = Math.round(c.faults.failure_rate * 100);
      const latMs = Math.round(c.faults.base_latency_ms);
      return `
        <div class="conn-card">
          <div class="conn-top">
            <div>
              <strong>${escapeHtml(c.name)}</strong>
              <span class="pill">${escapeHtml(c.protocol)}</span>
            </div>
            <div>
              <span class="badge ${cbClass}">CB: ${cb.state}</span>
              ${cb.state !== "CLOSED" ? `<button class="btn btn-xs btn-secondary" onclick="resetBreaker('${c.connector_id}')">Reset CB</button>` : ""}
            </div>
          </div>
          <div class="conn-meta">
            ${escapeHtml(c.endpoint)} • Calls: <b>${c.stats.total_calls}</b> • Err: <b>${c.stats.error_rate_pct}%</b> • Avg: <b>${c.stats.avg_latency_ms} ms</b>
          </div>
          <div class="conn-controls">
            <label>
              Latency: <b>${latMs} ms</b>
              <input type="range" min="2" max="400" value="${latMs}" onchange="updateFault('${c.connector_id}', {base_latency_ms: Number(this.value)})" />
            </label>
            <label>
              Fault Rate: <b>${failPct}%</b>
              <input type="range" min="0" max="100" step="5" value="${failPct}" onchange="updateFault('${c.connector_id}', {failure_rate: Number(this.value)/100})" />
            </label>
            <button class="btn btn-xs ${c.faults.force_down ? "btn-danger" : "btn-secondary"}"
              onclick="updateFault('${c.connector_id}', {force_down: ${!c.faults.force_down}})">
              ${c.faults.force_down ? "OUTAGE ON" : "Simulate Outage"}
            </button>
          </div>
        </div>
      `;
    })
    .join("");
}

function renderEventBus(eb) {
  const wrap = document.getElementById("eventBusTopics");
  const topics = eb.topics || {};
  wrap.innerHTML = Object.entries(topics)
    .map(
      ([name, info]) => `
        <div class="topic-item">
          <div style="display:flex;justify-content:space-between;">
            <strong class="mono">${escapeHtml(name)}</strong>
            <span class="pill">${info.depth} msgs</span>
          </div>
          <div class="muted small" style="margin-top:4px;">Consumers: ${escapeHtml((info.consumers || []).join(", "))}</div>
        </div>
      `
    )
    .join("");
}

window.updateFault = async (cid, patch) => {
  await api(`/api/connectors/${cid}/faults`, { method: "POST", body: JSON.stringify(patch) });
  await refreshOverview();
};

window.resetBreaker = async (cid) => {
  await api(`/api/circuit-breakers/${cid}/reset`, { method: "POST" });
  await refreshOverview();
};

document.getElementById("btnResetFaults").addEventListener("click", async () => {
  await api("/api/connectors/reset-all", { method: "POST" });
  await refreshOverview();
});

// --- Dispatch Live Request ---
async function dispatchOnce() {
  const routeId = document.getElementById("routeSelect").value;
  const apiKey = document.getElementById("apiKeySelect").value;
  const idemKey = document.getElementById("idemKeyInput").value.trim() || null;
  let payload;
  try {
    payload = JSON.parse(document.getElementById("payloadEditor").value);
  } catch (e) {
    alert("Invalid JSON in payload editor: " + e.message);
    return;
  }

  const { status, data } = await api("/api/dispatch", {
    method: "POST",
    body: JSON.stringify({ route_id: routeId, payload, api_key: apiKey, idempotency_key: idemKey }),
  });
  renderDispatchResult(status, data);
  await refreshOverview();
}

function renderDispatchResult(httpStatus, data) {
  const box = document.getElementById("dispatchResultBox");
  box.classList.remove("hidden");

  const badge = document.getElementById("dispatchStatusBadge");
  const trace = data.trace || {};
  badge.textContent = `HTTP ${httpStatus} • ${trace.status || "DONE"} (${trace.total_duration_ms ?? 0} ms)`;
  badge.className = "badge " + (httpStatus === 200 ? "badge-ok" : httpStatus === 429 || httpStatus === 503 ? "badge-warn" : "badge-danger");
  document.getElementById("dispatchCorrId").textContent =
    `Correlation: ${data.correlation_id || ""} ${data.dlq_id ? "• Captured in DLQ: " + data.dlq_id : ""}`;

  const stages = trace.stages || [];
  const maxMs = Math.max(1, ...stages.map((s) => Number(s.duration_ms || 0)));
  document.getElementById("stageWaterfall").innerHTML = stages
    .map((s) => {
      const pct = Math.max(4, Math.min(100, (Number(s.duration_ms || 0) / maxMs) * 100));
      const isErr = s.status === "FAILED" || s.status === "REJECTED";
      return `
        <div class="stage-row">
          <span class="mono">${escapeHtml(s.name)}</span>
          <div class="stage-bar-wrap"><div class="stage-bar ${isErr ? "err" : ""}" style="width:${pct}%"></div></div>
          <span class="mono small">${s.duration_ms} ms</span>
        </div>
      `;
    })
    .join("");

  const transformed = data.transformed_preview ?? trace.transformed_preview ?? "(none)";
  document.getElementById("transformedPreview").textContent =
    typeof transformed === "string" ? transformed : JSON.stringify(transformed, null, 2);
  document.getElementById("responsePreview").textContent = JSON.stringify(
    data.result ?? { error: data.error, dlq_id: data.dlq_id },
    null,
    2
  );
}

document.getElementById("btnSendRequest").addEventListener("click", dispatchOnce);
document.getElementById("btnBurst5").addEventListener("click", async () => {
  for (let i = 0; i < 5; i++) {
    await dispatchOnce();
  }
});

// --- TAB 2: Live Benchmark Harness ---
document.getElementById("btnRunBenchmark").addEventListener("click", async () => {
  const btn = document.getElementById("btnRunBenchmark");
  const statusEl = document.getElementById("benchStatus");
  btn.disabled = true;
  statusEl.textContent = "Running multi-threaded live benchmarks against middleware runtime...";

  const payload = {
    scenario: document.getElementById("benchScenario").value,
    requests_per_scenario: Number(document.getElementById("benchRequests").value || 40),
    concurrency: Number(document.getElementById("benchConcurrency").value || 8),
  };

  const { data } = await api("/api/benchmarks/run", { method: "POST", body: JSON.stringify(payload) });
  btn.disabled = false;
  statusEl.textContent = `Completed run ${data.run_id} — Avg Throughput: ${data.overall_avg_rps} RPS | Avg Success Rate: ${data.overall_success_rate_pct}%`;
  renderBenchmarkResults(data);
  await refreshOverview();
});

function renderBenchmarkResults(run) {
  const wrap = document.getElementById("benchResultsContainer");
  const maxRps = Math.max(10, ...run.scenarios.map((s) => s.throughput_rps));
  wrap.innerHTML = `
    <div class="bench-card-grid">
      ${run.scenarios
        .map((s) => {
          const pct = Math.min(100, (s.throughput_rps / maxRps) * 100);
          const isChaos = s.scenario_id.includes("chaos");
          return `
            <div class="bench-item">
              <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;">
                <strong>${escapeHtml(s.title)}</strong>
                <span class="badge ${s.success_rate_pct >= 95 ? "badge-ok" : "badge-warn"}">${s.success_rate_pct}% OK</span>
              </div>
              <div class="muted small" style="margin-top:4px;">${s.total_requests} reqs @ ${s.concurrency} threads (${s.wall_time_sec}s)</div>
              <div style="margin-top:8px;display:flex;justify-content:space-between;font-size:12px;">
                <span>Throughput</span><strong>${s.throughput_rps} req/s</strong>
              </div>
              <div class="bar-track"><div class="bar-fill ${isChaos ? "warn" : ""}" style="width:${pct}%"></div></div>
              <div class="small mono" style="margin-top:8px;color:var(--accent);">
                p50: ${s.latency_ms.p50}ms | p95: ${s.latency_ms.p95}ms | p99: ${s.latency_ms.p99}ms
              </div>
              <div class="small muted" style="margin-top:5px;">
                Retries: <b>${s.retries_executed}</b> • CB Trips: <b>${s.circuit_breaker_trips}</b> • DLQ: <b>${s.dlq_captured}</b>
              </div>
            </div>
          `;
        })
        .join("")}
    </div>
  `;
}

// --- TAB 3: 14-Platform Matrix ---
async function initMatrix() {
  const { data } = await api("/api/evaluation/platforms");
  state.criteria = data.criteria;
  state.weights = { ...data.weights };
  renderWeightSliders();
  renderPlatformTable(data.platforms);
}

function renderWeightSliders() {
  const wrap = document.getElementById("weightSliders");
  wrap.innerHTML = state.criteria
    .map(
      (c) => `
        <div class="weight-item" title="${escapeHtml(c.description)}">
          <div class="weight-item-top">
            <span>${escapeHtml(c.label)}</span>
            <strong id="wval-${c.id}">${state.weights[c.id]}</strong>
          </div>
          <input type="range" min="0" max="30" value="${state.weights[c.id]}" data-cid="${c.id}" />
        </div>
      `
    )
    .join("");

  wrap.querySelectorAll('input[type="range"]').forEach((slider) => {
    slider.addEventListener("input", async (e) => {
      const cid = e.target.dataset.cid;
      state.weights[cid] = Number(e.target.value);
      document.getElementById("wval-" + cid).textContent = e.target.value;
      await refreshPlatformScores();
    });
  });
}

async function refreshPlatformScores() {
  const { data } = await api("/api/evaluation/score", {
    method: "POST",
    body: JSON.stringify({ weights: state.weights, category: state.categoryFilter }),
  });
  state.platforms = data.platforms;
  renderPlatformTable(data.platforms);
}

function renderPlatformTable(platforms) {
  state.platforms = platforms;
  const tbody = document.getElementById("platformTableBody");
  tbody.innerHTML = platforms
    .map(
      (p) => `
        <tr>
          <td><strong>#${p.rank}</strong></td>
          <td><strong>${escapeHtml(p.name)}</strong><div class="small muted">${escapeHtml(p.vendor)}</div></td>
          <td><span class="pill">${escapeHtml(p.category)}</span></td>
          <td>
            <div class="score-bar-inline">
              <strong>${p.weighted_score}</strong>
              <div class="bar-track"><div class="bar-fill" style="width:${p.weighted_score}%"></div></div>
            </div>
          </td>
          <td class="small">${escapeHtml(p.deployment.join(", "))}</td>
          <td class="small muted">${escapeHtml(p.primary_role)}</td>
          <td><button class="btn btn-xs btn-secondary" onclick="inspectPlatform('${p.id}')">Details</button></td>
        </tr>
      `
    )
    .join("");
}

window.inspectPlatform = (pid) => {
  const p = state.platforms.find((x) => x.id === pid);
  if (!p) return;
  const drawer = document.getElementById("platformDetailDrawer");
  drawer.classList.remove("hidden");
  const scorePills = state.criteria
    .map((c) => `<span class="pill">${escapeHtml(c.label)}: <b>${p.scores[c.id]}/10</b></span>`)
    .join(" ");
  drawer.innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;">
      <div>
        <strong style="font-size:15px;">${escapeHtml(p.name)}</strong>
        <span class="badge badge-ok" style="margin-left:8px;">Weighted Score: ${p.weighted_score} / 100</span>
      </div>
      <button class="btn btn-xs btn-secondary" onclick="document.getElementById('platformDetailDrawer').classList.add('hidden')">Close</button>
    </div>
    <p class="small" style="margin:8px 0;"><b>Best For:</b> ${escapeHtml(p.best_for)} | <b>License:</b> ${escapeHtml(p.license_model)}</p>
    <div class="grid-2-tight">
      <div>
        <h3 style="margin-top:6px;">Key Strengths</h3>
        <ul class="small">${p.strengths.map((s) => `<li>${escapeHtml(s)}</li>`).join("")}</ul>
      </div>
      <div>
        <h3 style="margin-top:6px;color:var(--warn);">Trade-offs &amp; Risks</h3>
        <ul class="small">${p.tradeoffs.map((s) => `<li>${escapeHtml(s)}</li>`).join("")}</ul>
      </div>
    </div>
    <div style="display:flex;gap:6px;flex-wrap:wrap;margin-top:8px;">${scorePills}</div>
  `;
};

document.querySelectorAll("#categoryFilters .filter-pill").forEach((pill) => {
  pill.addEventListener("click", async () => {
    document.querySelectorAll("#categoryFilters .filter-pill").forEach((b) => b.classList.remove("active"));
    pill.classList.add("active");
    state.categoryFilter = pill.dataset.cat;
    await refreshPlatformScores();
  });
});

document.querySelectorAll("[data-preset]").forEach((btn) => {
  btn.addEventListener("click", async () => {
    const preset = WEIGHT_PRESETS[btn.dataset.preset];
    if (!preset) return;
    state.weights = { ...preset };
    renderWeightSliders();
    await refreshPlatformScores();
  });
});

// --- TAB 4: Recommender & TCO ---
function getProfileInputs() {
  return {
    monthly_api_calls_millions: Number(document.getElementById("profCalls").value || 35),
    connector_count: Number(document.getElementById("profConnectors").value || 18),
    environments: Number(document.getElementById("profEnvs").value || 3),
    deployment_model: document.getElementById("profDeploy").value,
    team_skill: document.getElementById("profTeam").value,
    budget_tier: document.getElementById("profBudget").value,
    legacy_soap_xml: document.getElementById("profLegacyXml").checked,
    event_streaming_required: document.getElementById("profEventStream").checked,
  };
}

async function runRecommendAndTco() {
  const profile = getProfileInputs();
  const [recRes, tcoRes] = await Promise.all([
    api("/api/evaluation/recommend", { method: "POST", body: JSON.stringify(profile) }),
    api("/api/evaluation/tco", { method: "POST", body: JSON.stringify(profile) }),
  ]);

  const rec = recRes.data;
  const st = rec.composite_stack;
  document.getElementById("recommendResult").innerHTML = `
    <h3>Recommended Pattern</h3>
    <div style="font-size:15px;font-weight:700;margin-bottom:6px;">${escapeHtml(rec.recommended_pattern)}</div>
    <p class="small muted">${escapeHtml(rec.rationale)}</p>
    <div class="stack-diagram">
      <div class="stack-box">
        <div class="small muted">1. API Gateway Layer</div>
        <strong>${escapeHtml(st.api_gateway_layer.name)}</strong>
        <div class="small ok" style="color:var(--ok);">Fit: ${st.api_gateway_layer.fit_score}</div>
      </div>
      <div class="stack-box">
        <div class="small muted">2. Mediation &amp; Connectors</div>
        <strong>${escapeHtml(st.mediation_connector_layer.name)}</strong>
        <div class="small ok" style="color:var(--ok);">Fit: ${st.mediation_connector_layer.fit_score}</div>
      </div>
      <div class="stack-box">
        <div class="small muted">3. Event Backbone Layer</div>
        <strong>${escapeHtml(st.event_backbone_layer.name)}</strong>
        <div class="small ok" style="color:var(--ok);">Fit: ${st.event_backbone_layer.fit_score}</div>
      </div>
    </div>
    <h3>Top 6 Tailored Platform Shortlist</h3>
    <div class="small">
      ${rec.top_recommendations
        .map((p, i) => `<div style="padding:4px 0;border-bottom:1px solid var(--border);display:flex;justify-content:space-between;"><span><b>#${i + 1} ${escapeHtml(p.name)}</b> <span class="muted">(${escapeHtml(p.category)})</span></span><span class="badge badge-ok">Fit ${p.fit_score}</span></div>`)
        .join("")}
    </div>
  `;

  const tco = tcoRes.data;
  const max3yr = Math.max(1, ...tco.estimates.map((e) => e.total_3yr_usd));
  document.getElementById("tcoChart").innerHTML = tco.estimates
    .slice(0, 8)
    .map((e) => {
      const pct = Math.min(100, (e.total_3yr_usd / max3yr) * 100);
      return `
        <div class="tco-bar-row">
          <span class="small" style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">${escapeHtml(e.name)}</span>
          <div class="bar-track"><div class="bar-fill" style="width:${pct}%"></div></div>
          <strong class="mono small">${fmtUsd(e.total_3yr_usd)}</strong>
        </div>
      `;
    })
    .join("");

  document.getElementById("tcoTableBody").innerHTML = tco.estimates
    .map(
      (e) => `
        <tr>
          <td><strong>${escapeHtml(e.name)}</strong><div class="small muted">${escapeHtml(e.category)}</div></td>
          <td class="mono">${fmtUsd(e.year1_usd)}</td>
          <td class="mono">${fmtUsd(e.year2_usd)}</td>
          <td class="mono">${fmtUsd(e.year3_usd)}</td>
          <td class="mono"><strong>${fmtUsd(e.total_3yr_usd)}</strong></td>
        </tr>
      `
    )
    .join("");
}

document.getElementById("btnRunRecommend").addEventListener("click", runRecommendAndTco);

// --- TAB 5: Traces, DLQ & Export ---
async function refreshTracesAndDlq() {
  const [trRes, dlqRes] = await Promise.all([api("/api/traces?limit=30"), api("/api/dlq?limit=40")]);
  const traces = trRes.data.traces || [];
  document.getElementById("tracesList").innerHTML = traces.length
    ? traces
        .map((t) => {
          const cls = t.http_status === 200 ? "badge-ok" : t.http_status === 503 || t.http_status === 429 ? "badge-warn" : "badge-danger";
          return `
            <div class="trace-item">
              <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;">
                <strong>${escapeHtml(t.route_id)}</strong>
                <span class="badge ${cls}">${t.http_status} ${t.status} • ${t.total_duration_ms}ms</span>
              </div>
              <div class="small muted mono" style="margin-top:4px;">
                ${escapeHtml(t.correlation_id)} | Targets: ${escapeHtml((t.target_apps || []).join(", ") || "none")} | Retries: ${t.retries_used}
              </div>
              ${t.error ? `<div class="small" style="color:#f87171;margin-top:4px;">${escapeHtml(t.error)}</div>` : ""}
            </div>
          `;
        })
        .join("")
    : `<p class="muted small">No traces yet. Send a test request in Tab 1 or run a benchmark in Tab 2.</p>`;

  const dlqItems = dlqRes.data.items || [];
  document.getElementById("dlqList").innerHTML = dlqItems.length
    ? dlqItems
        .map(
          (d) => `
            <div class="dlq-item">
              <div style="display:flex;justify-content:space-between;align-items:center;">
                <strong class="mono">${escapeHtml(d.dlq_id)} • ${escapeHtml(d.route_id)}</strong>
                ${
                  d.replayed
                    ? `<span class="badge badge-ok">${escapeHtml(d.replay_status)}</span>`
                    : `<button class="btn btn-xs btn-primary" onclick="replayDlq('${d.dlq_id}')">Replay</button>`
                }
              </div>
              <div class="small muted" style="margin-top:4px;">Target: ${escapeHtml(d.target_app)} | Attempts: ${d.attempts}</div>
              <div class="small" style="color:#fbbf24;margin-top:3px;">${escapeHtml(d.reason)}</div>
            </div>
          `
        )
        .join("")
    : `<p class="muted small">Dead Letter Queue is empty. Inject an outage in Tab 1 and send a request to test DLQ capture &amp; replay.</p>`;
}

window.replayDlq = async (dlqId) => {
  await api(`/api/dlq/${dlqId}/replay`, { method: "POST" });
  await refreshTracesAndDlq();
  await refreshOverview();
};

document.getElementById("btnRefreshTraces").addEventListener("click", refreshTracesAndDlq);
document.getElementById("btnClearDlq").addEventListener("click", async () => {
  await api("/api/dlq/clear", { method: "POST" });
  await refreshTracesAndDlq();
  await refreshOverview();
});

async function downloadReport(format) {
  const { data } = await api("/api/evaluation/export", {
    method: "POST",
    body: JSON.stringify({ format, weights: state.weights, profile: getProfileInputs() }),
  });
  const content = format === "json" ? JSON.stringify(data, null, 2) : String(data);
  const blob = new Blob([content], { type: format === "json" ? "application/json" : "text/markdown" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = format === "json" ? "middleware-evaluation-snapshot.json" : "enterprise-middleware-evaluation.md";
  a.click();
  URL.revokeObjectURL(a.href);
}

document.getElementById("btnExportMd").addEventListener("click", () => downloadReport("markdown"));
document.getElementById("btnQuickExport").addEventListener("click", () => downloadReport("markdown"));
document.getElementById("btnExportJson").addEventListener("click", () => downloadReport("json"));

// --- Boot ---
(async function boot() {
  await refreshOverview();
  await initMatrix();
  await runRecommendAndTco();
})();
