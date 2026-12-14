/* AquaPulse AI dashboard: REST for history and actions, WebSocket for live updates. */
(() => {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const LABEL = { NORMAL: "Normal", WARNING: "Warning", LEAK_SUSPECTED: "Leak suspected", CRITICAL: "Critical", OFFLINE: "Offline", NO_DATA: "No data", OPEN: "Open", ACKNOWLEDGED: "Acknowledged", RESOLVED: "Resolved" };
  const COLOR = { ok: "#2b8a57", warn: "#c98300", leak: "#d3501b", crit: "#b01e30", tide: "#0b6e8a", off: "#7f9199" };
  const num = (v, d = 1) => (v === null || v === undefined ? "-" : Number(v).toFixed(d));

  const state = { sensors: new Map(), pipelines: [], alertsVersion: null, focus: null, stats: null, sim: null, selectedPipe: "" };
  let ws, retry = 0;

  // ---------------------------------------------------------------- helpers
  async function api(path, opts = {}) {
    const res = await fetch(path, { headers: { "Content-Type": "application/json" }, ...opts });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail || body));
    return body;
  }
  function toast(msg, err = false) {
    const t = document.createElement("div");
    t.className = "toast" + (err ? " err" : "");
    t.textContent = msg;
    $("toasts").appendChild(t);
    setTimeout(() => t.remove(), 4500);
  }
  const ago = (iso) => {
    if (!iso) return "";
    const s = Math.max(0, (Date.now() - new Date(iso).getTime()) / 1000);
    return s < 60 ? `${Math.round(s)}s ago` : s < 3600 ? `${Math.round(s / 60)} min ago` : `${Math.round(s / 3600)} h ago`;
  };
  const setPill = (el, cls, text) => { el.className = el.className.replace(/\b(up|down|wait)\b/g, "").trim() + " " + cls; el.querySelector("span").textContent = text; };

  // ---------------------------------------------------------------- charts
  Chart.defaults.font.family = getComputedStyle(document.body).fontFamily;
  Chart.defaults.color = "#4b6571";
  const live = (id, color, band) => new Chart($(id), {
    type: "line",
    data: { labels: [], datasets: [{ data: [], borderColor: color, backgroundColor: color + "22", fill: true, tension: .3, pointRadius: 0, borderWidth: 2 }] },
    options: { animation: false, responsive: true, maintainAspectRatio: false, plugins: { legend: { display: false } },
      scales: { x: { ticks: { maxTicksLimit: 5 }, grid: { display: false } }, y: { suggestedMin: band[0], suggestedMax: band[1] } } },
  });
  const chartP = live("chartPressure", COLOR.tide, [30, 80]);
  const chartF = live("chartFlow", "#2a8f8f", [30, 100]);
  const chartPh = new Chart($("chartPh"), {
    type: "bar",
    data: { labels: ["< 5.5", "5.5-6.5", "6.5-7", "7-7.5", "7.5-8.5", "8.5-9.5", "> 9.5"], datasets: [{ data: [0, 0, 0, 0, 0, 0, 0], borderRadius: 3,
      backgroundColor: [COLOR.crit, COLOR.warn, COLOR.ok, COLOR.ok, COLOR.ok, COLOR.warn, COLOR.crit] }] },
    options: { animation: false, responsive: true, maintainAspectRatio: false, plugins: { legend: { display: false }, tooltip: { callbacks: { label: (c) => `${c.parsed.y} sensors` } } },
      scales: { y: { beginAtZero: true, ticks: { precision: 0 }, title: { display: true, text: "Sensors" } } } },
  });
  const chartHist = new Chart($("chartHist"), {
    type: "line",
    data: { labels: [], datasets: [
      { label: "Pressure (PSI)", data: [], borderColor: COLOR.tide, yAxisID: "y", tension: .25, pointRadius: 0, borderWidth: 2 },
      { label: "Flow (L/min)", data: [], borderColor: "#2a8f8f", yAxisID: "y1", tension: .25, pointRadius: 0, borderWidth: 2 }] },
    options: { animation: false, responsive: true, maintainAspectRatio: false, interaction: { mode: "index", intersect: false },
      scales: { x: { ticks: { maxTicksLimit: 8 }, grid: { display: false } }, y: { position: "left", title: { display: true, text: "PSI" } },
        y1: { position: "right", grid: { drawOnChartArea: false }, title: { display: true, text: "L/min" } } } },
  });
  const chartAlerts = new Chart($("chartAlerts"), {
    type: "bar",
    data: { labels: ["Warning", "Leak suspected", "Critical"], datasets: [{ data: [0, 0, 0], backgroundColor: [COLOR.warn, COLOR.leak, COLOR.crit], borderRadius: 3 }] },
    options: { animation: false, responsive: true, maintainAspectRatio: false, plugins: { legend: { display: false } },
      scales: { y: { beginAtZero: true, ticks: { precision: 0 } } } },
  });

  function pushPoint(chart, label, value) {
    if (value === null || value === undefined) return;
    const d = chart.data;
    d.labels.push(label); d.datasets[0].data.push(value);
    if (d.labels.length > 90) { d.labels.shift(); d.datasets[0].data.shift(); }
    chart.update("none");
  }
  function resetLive() { for (const c of [chartP, chartF]) { c.data.labels = []; c.data.datasets[0].data = []; c.update("none"); } }

  // ---------------------------------------------------------------- KPIs
  function renderKpis() {
    const s = state.stats; if (!s) return;
    const cells = [
      ["tide", s.total_sensors, "Registered sensors"],
      ["ok", s.active_sensors, `Active sensors (${s.offline_sensors} offline)`],
      ["ok", s.normal, "Normal"],
      ["warn", s.warning, "Warning"],
      ["leak", s.leak_suspected, "Suspected leaks"],
      ["crit", s.open_critical_alerts, "Critical alerts open", s.open_critical_alerts > 0],
      ["tide", num(s.avg_pressure), "Live pressure", false, "PSI"],
      ["tide", num(s.avg_flow), "Live flow", false, "L/min"],
    ];
    $("kpis").innerHTML = cells.map(([c, v, l, hot, u]) =>
      `<div class="kpi ${c} ${hot ? "hot" : ""}"><div class="v">${esc(v)}${u ? `<small>${u}</small>` : ""}</div><div class="l">${esc(l)}</div></div>`).join("");
  }

  // ---------------------------------------------------------------- pipelines
  function renderPipelines() {
    $("pipes").innerHTML = state.pipelines.map((p) => `
      <button class="pipe ${p.state}" data-p="${esc(p.pipeline_id)}" aria-label="${esc(p.name)} ${LABEL[p.state]}">
        <div class="n"><span>${esc(p.pipeline_id)}</span><span class="badge ${p.state}">${LABEL[p.state]}</span></div>
        <div class="z">${esc(p.name)}</div>
        <div class="tube" title="Health ${p.health_score}"><b style="width:${Math.max(4, p.health_score)}%"></b></div>
        <div class="m"><span>Health ${p.health_score}</span><span>${p.online}/${p.sensors} online</span></div>
        <div class="m"><span>${num(p.avg_pressure)} PSI</span><span>${num(p.avg_flow)} L/min</span></div>
      </button>`).join("");
  }
  $("pipes").addEventListener("click", (e) => {
    const b = e.target.closest(".pipe"); if (!b) return;
    $("fPipe").value = $("fPipe").value === b.dataset.p ? "" : b.dataset.p; renderSensors();
    $("sensors").scrollIntoView({ behavior: "smooth", block: "start" });
  });
  async function loadPipelines() {
    try {
      state.pipelines = await api("/api/pipelines"); renderPipelines();
      for (const sel of [$("fPipe"), $("hPipe")]) if (sel.options.length === 1) state.pipelines.forEach((p) => sel.add(new Option(`${p.pipeline_id} - ${p.name}`, p.pipeline_id)));
    } catch (e) { /* retried on next interval */ }
  }

  // ---------------------------------------------------------------- water quality
  function renderQuality() {
    const online = [...state.sensors.values()].filter((s) => s.online && s.ph != null);
    const bins = [0, 0, 0, 0, 0, 0, 0];
    for (const s of online) { const p = s.ph; bins[p < 5.5 ? 0 : p < 6.5 ? 1 : p < 7 ? 2 : p < 7.5 ? 3 : p < 8.5 ? 4 : p < 9.5 ? 5 : 6]++; }
    chartPh.data.datasets[0].data = bins; chartPh.update("none");
    const bad = online.filter((s) => s.ph < 6.5 || s.ph > 8.5).sort((a, b) => Math.abs(b.ph - 7.2) - Math.abs(a.ph - 7.2));
    $("phList").innerHTML = bad.length ? bad.map((s) => `<li><span>${esc(s.sensor_id)} <span class="muted">${esc(s.pipeline_id)}</span></span><b>${num(s.ph, 2)}</b></li>`).join("")
      : `<li class="empty">No sensor is outside the safe range.</li>`;
    const avg = online.length ? online.reduce((a, s) => a + s.ph, 0) / online.length : null;
    $("phAvg").textContent = avg === null ? "" : `Average pH ${avg.toFixed(2)} across ${online.length} active sensors`;
  }

  // ---------------------------------------------------------------- sensor table
  function renderSensors() {
    const q = $("fSearch").value.trim().toUpperCase(), pipe = $("fPipe").value, st = $("fStatus").value;
    const rank = { CRITICAL: 0, LEAK_SUSPECTED: 1, WARNING: 2, OFFLINE: 3, NORMAL: 4, NO_DATA: 5 };
    const rows = [...state.sensors.values()].filter((s) => (!q || s.sensor_id.includes(q)) && (!pipe || s.pipeline_id === pipe) && (!st || s.status === st))
      .sort((a, b) => rank[a.status] - rank[b.status] || a.sensor_id.localeCompare(b.sensor_id));
    $("sensorRows").innerHTML = rows.map((s) => `<tr data-s="${esc(s.sensor_id)}" class="${state.focus === s.sensor_id ? "sel" : ""}">
      <td><b>${esc(s.sensor_id)}</b></td><td>${esc(s.pipeline_id)}</td><td>${esc(s.zone)}</td>
      <td class="num">${num(s.pressure)}</td><td class="num">${num(s.flow_rate)}</td><td class="num">${num(s.temperature)}</td>
      <td class="num">${num(s.ph, 2)}</td><td class="num">${num(s.tank_level, 0)}</td><td class="num">${num(s.risk_score, 0)}</td>
      <td><span class="badge ${s.status}">${LABEL[s.status] || s.status}</span></td></tr>`).join("");
    $("sensorCount").textContent = `Showing ${rows.length} of ${state.sensors.size} sensors. Select a row to follow that sensor in the live charts.`;
  }
  $("sensorRows").addEventListener("click", (e) => {
    const tr = e.target.closest("tr"); if (!tr) return;
    state.focus = state.focus === tr.dataset.s ? null : tr.dataset.s; applyFocus();
  });
  $("focusClear").addEventListener("click", () => { state.focus = null; applyFocus(); });
  function applyFocus() {
    resetLive();
    $("focusLabel").textContent = state.focus ? `Sensor ${state.focus}` : "Network average";
    $("focusClear").hidden = !state.focus;
    if (state.focus) { $("hSensor").value = state.focus; }
    renderSensors();
  }
  ["fSearch", "fPipe", "fStatus"].forEach((id) => $(id).addEventListener("input", renderSensors));

  // ---------------------------------------------------------------- alerts
  async function loadAlerts() {
    const f = $("alertFilter").value;
    try {
      let list = await api("/api/alerts?limit=60" + (f && f !== "active" ? `&status=${f}` : ""));
      if (f === "active") list = list.filter((a) => a.status !== "RESOLVED");
      $("alerts").innerHTML = list.length ? list.map((a) => `
        <li class="alert ${a.severity} ${a.status}">
          <div class="a-top"><span class="badge ${a.severity}">${LABEL[a.severity]}</span><b>${esc(a.sensor_id)}</b><span class="muted">${esc(a.pipeline_id)}</span>
            <span class="t" title="${esc(a.created_at)}">${ago(a.created_at)}</span></div>
          <div class="a-msg">Risk ${num(a.risk_score, 0)}/100. ${esc((a.reasons || []).slice(0, 2).join("; ") || a.message)}</div>
          <div class="a-acts"><span class="badge ${a.status}">${LABEL[a.status]}</span>
            ${a.status === "OPEN" ? `<button class="btn tiny" data-act="acknowledge" data-id="${esc(a.alert_id)}">Acknowledge</button>` : ""}
            ${a.status !== "RESOLVED" ? `<button class="btn tiny" data-act="resolve" data-id="${esc(a.alert_id)}">Resolve</button>` : `<span>${esc(a.resolved_by || "")}</span>`}
          </div></li>`).join("") : `<li class="empty">No alerts here. Start the simulation or send a test anomaly.</li>`;
    } catch (e) { toast("Could not load alerts: " + e.message, true); }
  }
  $("alerts").addEventListener("click", async (e) => {
    const b = e.target.closest("button[data-act]"); if (!b) return;
    b.disabled = true;
    try {
      await api(`/api/alerts/${encodeURIComponent(b.dataset.id)}/${b.dataset.act}`, { method: "PUT", body: JSON.stringify({ user: "dashboard-operator" }) });
      toast(b.dataset.act === "resolve" ? "Alert resolved" : "Alert acknowledged"); loadAlerts();
    } catch (err) { toast(err.message, true); b.disabled = false; }
  });
  $("alertFilter").addEventListener("change", loadAlerts);

  // ---------------------------------------------------------------- simulation controls
  function renderSim() {
    const s = state.sim; if (!s) return;
    $("simStart").disabled = s.running; $("simStop").disabled = !s.running;
    $("simInfo").innerHTML = `<dt>Simulator</dt><dd>${s.running ? "Running" : "Stopped"}</dd><dt>Interval</dt><dd>${s.interval_seconds}s</dd>
      <dt>Readings sent</dt><dd>${s.events_sent}</dd><dt>Silent sensors</dt><dd>${(s.silent_sensors || []).length}</dd>
      <dt>Ingest rate</dt><dd>${state.stats ? state.stats.events_last_minute : 0} / min</dd>`;
  }
  $("simStart").addEventListener("click", async () => { try { state.sim = await api("/api/simulation/start", { method: "POST", body: "{}" }); renderSim(); toast("Simulation started: 120 sensors, one reading every 2 seconds"); } catch (e) { toast(e.message, true); } });
  $("simStop").addEventListener("click", async () => { try { state.sim = await api("/api/simulation/stop", { method: "POST" }); renderSim(); toast("Simulation stopped"); } catch (e) { toast(e.message, true); } });
  $("injGo").addEventListener("click", async () => {
    try {
      const r = await api("/api/simulation/inject-anomaly", { method: "POST", body: JSON.stringify({ sensor_id: $("injSensor").value || null, anomaly_type: $("injType").value }) });
      toast(`Sent ${$("injType").selectedOptions[0].text} on ${r.event.sensor_id} (Kafka partition ${r.delivery.partition}, offset ${r.delivery.offset})`);
    } catch (e) { toast(e.message, true); }
  });

  // ---------------------------------------------------------------- history
  const localIso = (d) => new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
  async function loadHistory(ev) {
    if (ev) ev.preventDefault();
    const p = new URLSearchParams();
    if ($("hSensor").value) p.set("sensor_id", $("hSensor").value);
    if ($("hPipe").value) p.set("pipeline_id", $("hPipe").value);
    if ($("hFrom").value) p.set("start", new Date($("hFrom").value).toISOString());
    if ($("hTo").value) p.set("end", new Date($("hTo").value).toISOString());
    try {
      const h = await api("/api/analytics/history?" + p);
      const fmt = (t) => new Date(t).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
      chartHist.data.labels = h.series.map((r) => fmt(r.t));
      chartHist.data.datasets[0].data = h.series.map((r) => r.pressure);
      chartHist.data.datasets[1].data = h.series.map((r) => r.flow_rate);
      chartHist.update();
      const a = h.alerts_by_severity || {};
      chartAlerts.data.datasets[0].data = [a.WARNING || 0, a.LEAK_SUSPECTED || 0, a.CRITICAL || 0]; chartAlerts.update();
      const sc = h.status_counts || {};
      $("histInfo").textContent = h.points ? `${h.points.toLocaleString()} readings, grouped in ${Math.round(h.bucket_seconds / 60) || 1}-minute averages. Statuses: ` +
        Object.entries(sc).map(([k, v]) => `${LABEL[k] || k} ${v}`).join(", ") + "." : "No readings in this range yet. Run the simulation or load demo history (scripts.generate_demo_data).";
    } catch (e) { toast("History: " + e.message, true); }
  }
  $("histForm").addEventListener("submit", loadHistory);

  // ---------------------------------------------------------------- websocket
  function fillSensorPickers() {
    const ids = [...state.sensors.keys()].sort();
    $("injSensor").innerHTML = `<option value="">Random sensor</option>` + ids.map((i) => `<option>${esc(i)}</option>`).join("");
    if ($("hSensor").options.length === 1) ids.forEach((i) => $("hSensor").add(new Option(i, i)));
  }
  function onSnapshot(m) {
    state.sensors = new Map(m.sensors.map((s) => [s.sensor_id, s]));
    state.stats = m.stats; state.sim = m.simulator; state.alertsVersion = m.alerts_version;
    fillSensorPickers(); renderKpis(); renderSensors(); renderQuality(); renderSim(); loadAlerts(); loadPipelines();
  }
  function onUpdate(m) {
    for (const r of m.readings) {
      const s = state.sensors.get(r.sensor_id) || { sensor_id: r.sensor_id, zone: "-" };
      Object.assign(s, r, { online: true });
      state.sensors.set(r.sensor_id, s);
    }
    // sensors that stopped reporting are re-evaluated by the server's stats; refresh their flag locally
    const cutoff = Date.now() - 20000;
    for (const s of state.sensors.values()) if (s.online && s.event_time && new Date(s.event_time).getTime() < cutoff && !m.readings.find((r) => r.sensor_id === s.sensor_id)) { s.online = false; s.status = "OFFLINE"; }
    state.stats = m.stats; state.sim = m.simulator;
    const label = new Date(m.server_time).toLocaleTimeString();
    if (state.focus) { const r = m.readings.find((x) => x.sensor_id === state.focus); if (r) { pushPoint(chartP, label, r.pressure); pushPoint(chartF, label, r.flow_rate); $("pNow").textContent = num(r.pressure); $("fNow").textContent = num(r.flow_rate); } }
    else { pushPoint(chartP, label, m.stats.avg_pressure); pushPoint(chartF, label, m.stats.avg_flow); $("pNow").textContent = num(m.stats.avg_pressure); $("fNow").textContent = num(m.stats.avg_flow); }
    renderKpis(); renderSensors(); renderQuality(); renderSim();
    if (m.alerts_version !== state.alertsVersion) { state.alertsVersion = m.alerts_version; loadAlerts(); }
  }
  function connect() {
    setPill($("conn"), "wait", "Connecting");
    ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws/live`);
    ws.onopen = () => { retry = 0; setPill($("conn"), "up", "Live"); };
    ws.onmessage = (e) => { const m = JSON.parse(e.data); m.type === "snapshot" ? onSnapshot(m) : onUpdate(m); };
    ws.onclose = () => { setPill($("conn"), "down", "Reconnecting"); setTimeout(connect, Math.min(1000 * 2 ** retry++, 10000)); };
    ws.onerror = () => ws.close();
    setInterval(() => ws.readyState === 1 && ws.send("ping"), 25000);
  }
  async function pollHealth() {
    try {
      const h = await api("/api/health");
      setPill($("healthDb"), h.database === "up" ? "up" : "down", "Database");
      setPill($("healthKafka"), h.kafka === "up" ? "up" : "down", h.kafka_backend === "memory" ? "Kafka (memory)" : "Kafka");
    } catch (e) { setPill($("healthDb"), "down", "Database"); setPill($("healthKafka"), "down", "Kafka"); }
  }

  // ---------------------------------------------------------------- start
  const now = new Date(); $("hTo").value = localIso(now); $("hFrom").value = localIso(new Date(now.getTime() - 24 * 3600 * 1000));
  connect(); pollHealth(); loadHistory();
  setInterval(pollHealth, 10000); setInterval(loadPipelines, 5000); setInterval(loadAlerts, 15000);
})();
