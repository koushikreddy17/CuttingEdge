"use strict";
/* AeroQuanta Control Center — Live operations (with the gRPC route service), Optimizer lab,
   Quantum hardware (IBM Quantum) and Evaluation. Plain JS, Leaflet, Chart.js. */

const $ = (id) => document.getElementById(id);
const STATUS_COLOR = { EN_ROUTE: "#2563eb", LANDED: "#64748b", LOW_BATTERY: "#d97706", EMERGENCY: "#dc2626",
                       HOLDING: "#0891b2", LANDING: "#0891b2", IDLE: "#64748b" };
const LAYER_COLOR = ["#0891b2", "#7c3aed", "#ea580c"];
const SOLVER_COLOR = { qaoa: "#9333ea", genetic: "#16a34a", greedy: "#475569", optimum: "#ca8a04" };
const SOLVER_NAME = { qaoa: "QAOA", genetic: "Genetic", greedy: "Greedy", optimum: "Exact optimum", hybrid: "Hybrid" };
const VP_COLOR = { OPEN: "#16a34a", DEGRADED: "#d97706", CLOSED: "#dc2626" };
const CENTER = [33.215, -97.125];
const SLOT = 30, BOARD_COLS = 20;

const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const clock = (epoch) => new Date(Math.round(epoch) * 1000).toLocaleTimeString([], { hour12: false });
const shortId = (id) => id.replace("drone-", "D");
const fixed = (v, n = 0) => (v === null || v === undefined || Number.isNaN(v) ? "–" : Number(v).toFixed(n));
const pctSmall = (f) => (f > 0 && f < 0.001 ? "<0.1%" : `${fixed(100 * f, 1)}%`);
const tag = (solver) => `<span class="tag" style="background:${SOLVER_COLOR[solver] || "#334155"}">${SOLVER_NAME[solver] || solver}</span>`;

// OpenStreetMap standard tiles: free, no API key (CARTO's style now needs one and watermarks
// tiles without it). Shown slightly greyed by CSS so the overlays stand out; "No map" works offline.
function baseMap(el) {
  const m = L.map(el, { zoomControl: true }).setView(CENTER, 13);
  const osm = L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 19, className: "basemap", attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
  }).addTo(m);
  L.control.layers({ "Street map": osm, "No map": L.layerGroup() }, null, { position: "topright" }).addTo(m);
  return m;
}
const SITE_BOUNDS = [[33.18, -97.17], [33.25, -97.08]];   // the 5 vertiports and the drone area

function lineChart(id, sets, yTitle) {
  return new Chart($(id), {
    type: "line",
    data: { labels: [], datasets: sets.map(([label, color]) => ({ label, data: [], borderColor: color, backgroundColor: color,
      pointRadius: 0, borderWidth: 2, tension: 0.25 })) },
    options: { animation: false, responsive: true, maintainAspectRatio: false, interaction: { mode: "index", intersect: false },
      scales: { x: { ticks: { maxTicksLimit: 6, font: { size: 10 } } },
                y: { beginAtZero: true, grace: "10%", title: { display: !!yTitle, text: yTitle } } },
      plugins: { legend: { labels: { boxWidth: 12, font: { size: 11 } } } } },
  });
}

/* ---------------- tabs ---------------- */
document.querySelectorAll(".tab-btn").forEach((b) => (b.onclick = () => {
  document.querySelectorAll(".tab-btn").forEach((x) => x.classList.toggle("active", x === b));
  document.querySelectorAll(".tab-panel").forEach((p) => p.classList.toggle("active", p.id === "tab-" + b.dataset.tab));
  setTimeout(() => { liveMap.invalidateSize(); labMap.invalidateSize(); if (lab) fitLab(); }, 60);
  if (b.dataset.tab === "quantum") { loadQuantumStatus(false); pollJobs(); }
  if (b.dataset.tab === "eval") loadEval();
}));

/* =====================================================================================
   LIVE OPERATIONS
   ===================================================================================== */
const liveMap = baseMap("liveMap");
const LV = { vp: L.layerGroup().addTo(liveMap), trail: L.layerGroup().addTo(liveMap), dispatch: L.layerGroup().addTo(liveMap),
             route: L.layerGroup().addTo(liveMap), ring: L.layerGroup().addTo(liveMap), drone: L.layerGroup().addTo(liveMap) };
const droneMk = new Map(), trailLn = new Map(), ringMk = new Map(), vpMk = new Map();
let lastState = null, slotData = null, plan = null, planShown = null;
const chRate = lineChart("chRate", [["telemetry", "#2563eb"], ["vertiport snapshots", "#16a34a"]]);
const chLat = lineChart("chLat", [["Kafka p50", "#0891b2"], ["Kafka p95", "#ea580c"], ["gRPC p50", "#16a34a"], ["gRPC p95", "#9333ea"]], "ms");
let rsState = null;                       // last /api/routing answer (route service over gRPC)

$("liveLegend").innerHTML =
  Object.entries({ "En route": "EN_ROUTE", Holding: "HOLDING", Landed: "LANDED", "Low battery": "LOW_BATTERY", Emergency: "EMERGENCY" })
    .map(([n, s]) => `<span><i style="background:${STATUS_COLOR[s]}"></i>${n}</span>`).join("") +
  ["60 m", "90 m", "120 m"].map((n, i) => `<span><i class="ln" style="background:${LAYER_COLOR[i]}"></i>route at ${n}</span>`).join("") +
  `<span><i class="ln" style="background:repeating-linear-gradient(90deg,#334155 0 8px,transparent 8px 12px)"></i>what-if plan (dashed outline)</span>` +
  `<span><i style="background:${VP_COLOR.OPEN};outline:2px solid #fff"></i>vertiport (open / degraded / closed) · label = free/total pads, q = drones queued or booked inbound</span>`;

["tTrails", "tRings", "tLabels"].forEach((id) => ($(id).onchange = () => lastState && renderDrones(lastState.drones)));
$("tDispatched").onchange = () => lastState && drawDispatched(lastState.routes || []);
$("tRoutes").onchange = () => drawPlanRoutes();

function setDbPill(cls, text) {
  const p = $("pillDb");
  p.className = "pill p-" + cls;
  p.querySelector("span").textContent = text;
}

function droneTip(d) {
  const r = (lastState?.routes || []).find((x) => x.drone_id === d.id);
  return `<b>${esc(d.id)}</b> · ${esc(d.status)}<br>battery ${fixed(d.battery_pct)}% · altitude ${fixed(d.alt_m)} m<br>` +
         `speed ${fixed(d.speed_mps, 1)} m/s · heading to ${esc(d.dest || "–")}` +
         (r ? `<br>route (gRPC): ${esc(r.vertiport_id)} ${esc(r.pad_id)} at ${fixed(r.altitude_m)} m, slot ${clock(r.window_start)}` : "");
}

/* routes the route service dispatched over gRPC: drone position -> assigned vertiport, at its layer */
function drawDispatched(routes) {
  LV.dispatch.clearLayers();
  if (!$("tDispatched").checked) return;
  for (const r of routes) {
    const a = [r.lat, r.lon], b = [r.target_lat, r.target_lon], c = LAYER_COLOR[r.layer] || "#334155";
    L.polyline([a, b], { color: c, weight: 3, opacity: 0.85 })
      .bindTooltip(`<b>${esc(r.drone_id)}</b> → ${esc(r.vertiport_id)} ${esc(r.pad_id)} · ${fixed(r.altitude_m)} m<br>` +
                   `slot ${clock(r.window_start)} · lands ${clock(r.arrive_at)}<br>${esc(r.kind.toLowerCase())} by ${esc(SOLVER_NAME[r.solver] || r.solver)}` +
                   ` · ${esc(r.status.toLowerCase())}${r.rtt_ms != null ? ` (${fixed(r.rtt_ms, 1)} ms)` : ""}` +
                   `<br>booking ${esc((r.booking_status || "").toLowerCase())}${r.reason ? `<br>${esc(r.reason)}` : ""}`, { sticky: true })
      .addTo(LV.dispatch);
    L.circleMarker(b, { radius: 3, color: c, weight: 2, fillColor: c, fillOpacity: 1 }).addTo(LV.dispatch);
  }
}

function renderDrones(drones) {
  const seen = new Set();
  const showLabels = $("tLabels").checked, showRings = $("tRings").checked, showTrails = $("tTrails").checked;
  for (const d of drones) {
    seen.add(d.id);
    const ll = [d.lat, d.lon], color = STATUS_COLOR[d.status] || "#334155";
    let m = droneMk.get(d.id);
    if (!m) {
      m = L.circleMarker(ll, { radius: 6, weight: 2, color: "#fff", fillOpacity: 1 }).bindPopup("").addTo(LV.drone);
      droneMk.set(d.id, m);
    }
    m.setLatLng(ll).setStyle({ fillColor: color, radius: d.status === "LANDED" ? 4 : 6 }).setPopupContent(droneTip(d));
    const wantLabel = showLabels && d.status !== "LANDED";       // landed drones sit on the vertiport label
    if (wantLabel && !m.getTooltip()) m.bindTooltip(shortId(d.id), { permanent: true, direction: "right", offset: [6, 0], className: "dr-label" });
    if (!wantLabel && m.getTooltip()) m.unbindTooltip();

    let tr = trailLn.get(d.id);
    if (!tr) { tr = L.polyline([], { weight: 2, opacity: 0.45 }); trailLn.set(d.id, tr); }
    const pts = tr.getLatLngs(), last = pts[pts.length - 1];
    if (!last || last.lat !== d.lat || last.lng !== d.lon) { pts.push(L.latLng(ll)); if (pts.length > 120) pts.shift(); tr.setLatLngs(pts); }
    tr.setStyle({ color });
    if (showTrails) LV.trail.addLayer(tr); else LV.trail.removeLayer(tr);

    let rg = ringMk.get(d.id);
    if (!rg) { rg = L.circle(ll, { radius: 150, weight: 1, dashArray: "4 4", fill: false }); ringMk.set(d.id, rg); }
    rg.setLatLng(ll).setStyle({ color });
    if (showRings && d.status !== "LANDED") LV.ring.addLayer(rg); else LV.ring.removeLayer(rg);
  }
  for (const [id, m] of droneMk) {
    if (seen.has(id)) continue;
    LV.drone.removeLayer(m); LV.trail.removeLayer(trailLn.get(id)); LV.ring.removeLayer(ringMk.get(id));
    droneMk.delete(id); trailLn.delete(id); ringMk.delete(id);
  }
}

function renderVertiports(state) {
  const live = new Map(state.vertiports.map((v) => [v.id, v]));
  for (const [id, site] of Object.entries(state.sites)) {
    const v = live.get(id);
    const color = v ? VP_COLOR[v.status] || "#334155" : "#94a3b8";
    let m = vpMk.get(id);
    if (!m) {
      m = L.circleMarker([site.lat, site.lon], { radius: 11, weight: 3, color: "#fff", fillOpacity: 0.95 }).bindPopup("").addTo(LV.vp);
      m.bindTooltip("", { permanent: true, direction: "top", offset: [0, -12], className: "vp-label" });
      vpMk.set(id, m);
    }
    m.setStyle({ fillColor: color });
    if (v) {
      m.setTooltipContent(`${id.replace("VP-", "")} ${v.pads_available}/${v.pads_total}${v.queue_length ? ` · q${v.queue_length}` : ""}`);
      const pads = (v.pads || []).map((p) => `${esc(p.pad_id)}: <b>${esc(p.state)}</b>${p.drone_id ? " (" + esc(p.drone_id) + ")" : ""}`).join("<br>");
      m.setPopupContent(`<b>${id}</b> · ${v.status}<br>${pads}${v.queue_length ? "<br>queue: " + v.queue.map(esc).join(", ") : ""}`);
    } else {
      m.setTooltipContent(`${id.replace("VP-", "")} · no data`);
      m.setPopupContent(`<b>${id}</b><br>${site.pads} pads · no status received yet`);
    }
  }
}

function eventText(e) {
  const d = e.details || {};
  switch (e.event_type) {
    case "OBSTACLE_DETECTED": return `${d.object_class} at ${d.distance_m} m (confidence ${d.confidence})`;
    case "PAD_STATUS_CHANGED": return `${d.pad_id}: ${d.old_state} → ${d.new_state}${d.reason ? " · " + d.reason : ""}`;
    case "LANDING_ZONE_BLOCKED": return `all ${d.pads_total} pads blocked · ${d.queue_length} waiting`;
    case "LOW_BATTERY": return `battery ${d.battery_pct}%${d.diverting_to ? " · diverting to " + d.diverting_to : ""}`;
    case "EMERGENCY": return d.reason || "";
    case "ROUTE_ASSIGNED": return `→ ${d.vertiport_id} ${d.pad_id} at ${d.altitude_m} m · lands in ${d.arrive_in_s} s · ${SOLVER_NAME[d.solver] || d.solver}`;
    case "REROUTED": return `${d.previous} → ${d.vertiport_id} ${d.pad_id} at ${d.altitude_m} m · ${d.reason} · ${SOLVER_NAME[d.solver] || d.solver}`;
    case "BOOKING_CANCELLED": return `${d.drone_id}'s booking on ${d.pad_id} ${d.status}: ${d.reason}`;
    case "SLOT_MISSED": return d.detail || "";
    default: return Object.entries(d).map(([k, v]) => `${k}=${v}`).join(", ");
  }
}

function renderEvents(events) {
  $("evCount").textContent = lastState?.metrics?.events_5min !== undefined ? `${lastState.metrics.events_5min} in last 5 min` : "";
  $("events").innerHTML = events.length ? events.map((e) =>
    `<li><span class="t">${clock(e.ts)}</span><div><span class="sev ${esc(e.severity)}"></span><b>${esc(e.source_id)}</b> ` +
    `${esc(e.event_type.toLowerCase().replaceAll("_", " "))}<div class="d">${esc(eventText(e))}</div></div></li>`).join("")
    : `<li><span></span><div class="d">No events yet.</div></li>`;
}

function pushMetrics(s) {
  const m = s.metrics || {}, label = clock(s.server_time);
  const push = (ch, vals) => {
    ch.data.labels.push(label);
    vals.forEach((v, i) => ch.data.datasets[i].data.push(v));
    if (ch.data.labels.length > 120) { ch.data.labels.shift(); ch.data.datasets.forEach((d) => d.data.shift()); }
    ch.update("none");
  };
  push(chRate, [m.telemetry_per_s ?? 0, m.snapshots_per_s ?? 0]);
  const g = rsState?.available ? rsState : null;
  push(chLat, [m.latency_p50_ms, m.latency_p95_ms, g && g.commands_acked ? g.rtt_p50_ms : null, g && g.commands_acked ? g.rtt_p95_ms : null]);
}

function renderState(s) {
  $("pillClock").textContent = clock(s.server_time);
  if (s.db === "ok") setDbPill("ok", "Database");
  else if (s.db === "waiting") setDbPill("warn", "Waiting for tables");
  else setDbPill("bad", "Database unavailable");
  $("pillDrones").textContent = s.drones.length;
  $("pillVps").textContent = s.vertiports.length;
  $("pillRate").textContent = fixed((s.metrics?.telemetry_per_s || 0) + (s.metrics?.snapshots_per_s || 0), 1);
  $("pillLat").textContent = s.metrics?.latency_p95_ms != null ? `${fixed(s.metrics.latency_p95_ms)} ms` : "–";
  const empty = $("liveEmpty");
  if (s.db !== "ok" || (!s.drones.length && !s.vertiports.length)) {
    empty.classList.add("show");
    empty.textContent = s.db === "unavailable"
      ? `Cannot reach PostgreSQL (${s.db_error || "check PG_DSN"}). Start the stack, then this page updates by itself.`
      : "Waiting for data… start the drone and vertiport simulators and the Fleet State Manager.";
  } else empty.classList.remove("show");
  renderDrones(s.drones);
  drawDispatched(s.routes || []);
  renderVertiports(s);
  renderEvents(s.events);
  pushMetrics(s);
}

async function pollState() {
  try { const r = await fetch("/api/state"); lastState = await r.json(); renderState(lastState); }
  catch (e) { setDbPill("bad", "UI server unreachable"); }
  finally { setTimeout(pollState, 1000); }
}

/* ---------------- slot board ---------------- */
async function pollSlots() {
  try { const r = await fetch("/api/slots"); slotData = await r.json(); renderSlots(); }
  catch (e) { /* keep last board */ }
  finally { setTimeout(pollSlots, 2000); }
}

function renderSlots() {
  if (!slotData || !lastState) return;
  const now = slotData.server_time, base = Math.floor(now / SLOT) * SLOT;
  const byKey = new Map(slotData.slots.map((s) => [`${s.vertiport_id}|${s.pad_id}|${Math.round(s.start)}`, s]));
  const shown = plan && planShown && plan.plans[planShown]?.routes ? plan.plans[planShown] : null;
  const planned = new Map((shown?.routes || []).map((r) => [r.slot_id, r]));
  const booked = new Map((lastState.routes || []).map((r) => [r.slot_id, r]));
  const pc = SOLVER_COLOR[shown?.solver] || SOLVER_COLOR.qaoa;
  const cols = Array.from({ length: BOARD_COLS }, (_, k) => base + k * SLOT);
  const padsOf = (id) => {
    const v = lastState.vertiports.find((x) => x.id === id);
    return v?.pads?.length ? v.pads.map((p) => p.pad_id) : Array.from({ length: lastState.sites[id].pads }, (_, i) => `PAD-${i + 1}`);
  };
  let html = `<table><tr><th></th><th></th>${cols.map((c, k) => `<th class="${k === 0 ? "now" : ""}">${clock(c).slice(0, 5)}<br>${clock(c).slice(6)}</th>`).join("")}</tr>`;
  for (const vp of Object.keys(lastState.sites)) {
    padsOf(vp).forEach((pad, i) => {
      html += `<tr>${i === 0 ? `<td class="vp" rowspan="${padsOf(vp).length}">${vp.replace("VP-", "")}</td>` : ""}<td class="pad">${pad.replace("PAD-", "P")}</td>`;
      for (const [k, start] of cols.entries()) {
        const s = byKey.get(`${vp}|${pad}|${start}`), id = `${vp}-${pad}-${start}`;
        let cls = s ? { AVAILABLE: "free", RESERVED: "res", BLOCKED: "blk" }[s.state] || "unk" : "unk";
        const g = booked.get(id);
        if (g && s && s.state === "RESERVED" && s.reserved_by === g.drone_id) cls += " grpc";
        let text = "", title = s ? `${s.state}${s.reserved_by ? " · " + s.reserved_by : ""}${s.purpose ? " · " + s.purpose : ""}` : "not yet published (assumed free by the optimizer)";
        const r = planned.get(id);
        if (r) { cls += " planned"; text = shortId(r.drone_id); title = `planned: ${r.drone_id} at ${r.altitude_m} m, lands ${r.arrive_at.slice(11, 19)} UTC`; }
        else if (g && cls.includes("grpc")) { text = shortId(g.drone_id); title = `booked via gRPC: ${g.drone_id} at ${g.altitude_m} m · ${g.kind.toLowerCase()} by ${SOLVER_NAME[g.solver] || g.solver}`; }
        else if (s && s.state === "RESERVED" && s.reserved_by) text = `<span style="opacity:.6">${shortId(s.reserved_by)}</span>`;
        html += `<td class="c ${cls}${k === 0 ? " nowcol" : ""}" title="${esc(title)}" style="${r ? `outline-color:${pc};color:${pc}` : ""}">${text}</td>`;
      }
      html += "</tr>";
    });
    html += `<tr class="vp-gap"><td colspan="${BOARD_COLS + 2}"></td></tr>`;
  }
  $("slotBoard").innerHTML = html + "</table>";
}

/* ---------------- planning ---------------- */
$("planBtn").onclick = async () => {
  const solver = $("planSolver").value, max = parseInt($("planMax").value, 10) || null;
  const label = $("planSolver").selectedOptions[0].textContent;
  $("planBtn").disabled = true;
  $("planStatus").innerHTML = `<span class="spin"></span>Running ${esc(label)} on the live fleet…`;
  try {
    const r = await fetch("/api/plan", { method: "POST", headers: { "Content-Type": "application/json" },
                                         body: JSON.stringify({ solver, max_drones: max }) });
    const j = await r.json();
    if (!r.ok) { $("planStatus").innerHTML = `<span class="bad">${esc(j.detail || "planning failed")}</span>`; return; }
    plan = j;
    const keys = Object.keys(plan.plans);
    planShown = keys.length > 1 ? (plan.plans.qaoa?.routes ? "qaoa" : "genetic") : keys[0];
    $("planStatus").textContent = `Planned ${plan.drones_considered.length} drones at ${clock(plan.created)}.`;
    renderPlan(); drawPlanRoutes(); renderSlots();
  } catch (e) {
    $("planStatus").innerHTML = `<span class="bad">Request failed: ${esc(e.message)}</span>`;
  } finally { $("planBtn").disabled = false; }
};

function planBanner(p, requested) {
  if (p.error) return `<div class="banner err"><b>${esc(SOLVER_NAME[p.solver])} could not plan:</b> ${esc(p.error)}</div>`;
  const d = p.details || {};
  if (d.fallback_reason) return `<div class="banner fb">Classical fallback used: <b>${esc(SOLVER_NAME[p.solver])}</b><br>${esc(d.fallback_reason)}</div>`;
  if (p.solver === "qaoa") return `<div class="banner q">Solved by <b>QAOA on Qiskit Aer</b> · ${d.qubits} qubits · p = ${d.reps} · ${d.evaluations} circuit evaluations${requested === "hybrid" ? " · no fallback needed" : ""}</div>`;
  return `<div class="banner">${tag(p.solver)} classical solver</div>`;
}

function statsGrid(p) {
  const n = (p.routes?.length || 0) + Object.keys(p.unassigned || {}).length;
  return `<div class="stats">
    <div class="stat"><div class="v">${p.assigned}/${n}</div><div class="l">drones assigned</div></div>
    <div class="stat"><div class="v">${fixed(p.total_cost)}</div><div class="l">total cost</div></div>
    <div class="stat"><div class="v">${p.closest_approach_m != null ? fixed(p.closest_approach_m) + " m" : "–"}</div><div class="l">closest approach</div></div>
    <div class="stat"><div class="v ${p.valid ? "ok" : "bad"}">${p.valid ? "✓ valid" : "✗ invalid"}</div><div class="l">${fixed(p.runtime_s, 2)} s</div></div></div>`;
}

function renderPlan() {
  const keys = Object.keys(plan.plans), cur = plan.plans[planShown];
  let html = "";
  if (keys.length > 1) {
    const ref = plan.plans.greedy?.total_cost;
    html += `<table class="tbl" style="margin-top:10px"><tr><th>Show</th><th>Solver</th><th class="num">Cost</th><th class="num">vs greedy</th>
             <th class="num">Time</th><th class="num">Closest</th><th>Valid</th></tr>` +
      keys.map((k) => {
        const p = plan.plans[k];
        if (p.error) return `<tr><td></td><td>${tag(k)}</td><td colspan="5" class="bad" style="white-space:normal">${esc(p.error)}</td></tr>`;
        const gap = ref ? (100 * (p.total_cost - ref)) / ref : 0;
        return `<tr class="${k === planShown ? "sel" : ""}"><td><input type="radio" name="showPlan" class="radio" value="${k}" ${k === planShown ? "checked" : ""}></td>
          <td>${tag(k)}</td><td class="num">${fixed(p.total_cost)}</td><td class="num">${k === "greedy" ? "–" : (gap > 0 ? "+" : "") + fixed(gap, 2) + "%"}</td>
          <td class="num">${fixed(p.runtime_s, 2)} s</td><td class="num">${p.closest_approach_m != null ? fixed(p.closest_approach_m) + " m" : "–"}</td>
          <td class="${p.valid ? "ok" : "bad"}">${p.valid ? "✓" : "✗"}</td></tr>`;
      }).join("") + "</table>";
  }
  if (cur) {
    html += planBanner(cur, plan.requested);
    if (cur.routes) {
      html += statsGrid(cur);
      html += `<div class="tbl-wrap"><table class="tbl"><tr><th>Drone</th><th>Vertiport · pad</th><th>Window</th><th class="num">Alt</th>
               <th class="num">Depart</th><th class="num">Land</th><th class="num">Batt</th></tr>` +
        cur.routes.map((r) => `<tr><td><b>${shortId(r.drone_id)}</b></td><td>${r.vertiport_id.replace("VP-", "")} · ${r.pad_id.replace("PAD-", "P")}</td>
          <td class="mono">${clock(plan.t0 + r.window_start_s)}</td>
          <td class="num"><span style="color:${LAYER_COLOR[r.layer]};font-weight:700">${r.altitude_m}</span></td>
          <td class="num">+${fixed(r.depart_s)}s</td><td class="num">+${fixed(r.arrive_s)}s</td><td class="num">${fixed(r.battery_at_arrival_pct)}%</td></tr>`).join("") +
        Object.entries(cur.unassigned || {}).map(([id, why]) => `<tr><td><b>${shortId(id)}</b></td><td colspan="6" class="bad" style="white-space:normal">no slot: ${esc(why)}</td></tr>`).join("") +
        "</table></div>";
    }
  }
  $("planResult").innerHTML = html;
  document.querySelectorAll("input[name=showPlan]").forEach((el) => (el.onchange = () => {
    planShown = el.value; renderPlan(); drawPlanRoutes(); renderSlots();
  }));
}

function drawPlanRoutes() {
  LV.route.clearLayers();
  const p = plan?.plans?.[planShown];
  if (!$("tRoutes").checked || !p?.routes) return;
  for (const r of p.routes) {
    const a = [r.waypoints[0].lat, r.waypoints[0].lon], b = [r.waypoints[1].lat, r.waypoints[1].lon];
    const c = LAYER_COLOR[r.layer];
    L.polyline([a, b], { color: "#334155", weight: 7, opacity: 0.55, dashArray: "8 6" }).addTo(LV.route);
    L.polyline([a, b], { color: c, weight: 4, opacity: 0.95, dashArray: r.wait_s > 1 ? "10 6" : null })
      .bindTooltip(`<b>${r.drone_id}</b> → ${r.vertiport_id} ${r.pad_id}<br>${r.altitude_m} m · depart +${fixed(r.depart_s)} s · land +${fixed(r.arrive_s)} s` +
                   `${r.wait_s > 1 ? `<br>holds ${fixed(r.wait_s)} s first` : ""}<br>what-if ${SOLVER_NAME[p.solver]} plan (not dispatched)`, { sticky: true })
      .addTo(LV.route);
    L.circleMarker(a, { radius: 4, color: c, weight: 2, fillColor: "#fff", fillOpacity: 1 }).addTo(LV.route);
  }
}

liveMap.fitBounds(SITE_BOUNDS, { padding: [20, 20] });
window.addEventListener("resize", () => liveMap.invalidateSize());
pollState();
pollSlots();

/* =====================================================================================
   OPTIMIZER LAB
   ===================================================================================== */
const labMap = baseMap("labMap");
const LB = { vp: L.layerGroup().addTo(labMap), route: L.layerGroup().addTo(labMap), start: L.layerGroup().addTo(labMap),
             anim: L.layerGroup().addTo(labMap) };
let lab = null, labSolver = null, tNow = 0, tMax = 300, playing = false, lastFrame = null;
const animMk = new Map();
let chConv = null, chHist = null;

$("labBtn").onclick = runLab;
$("playBtn").onclick = () => { playing = !playing; if (playing && tNow >= tMax) tNow = 0; $("playBtn").textContent = playing ? "❚❚ Pause" : "▶ Play"; lastFrame = null; if (playing) requestAnimationFrame(frame); };
$("tSlider").oninput = (e) => { tNow = +e.target.value; drawAnim(); drawGanttNow(); };

async function runLab() {
  const body = { drones: parseInt($("labN").value, 10) || 4, busy: (parseInt($("labBusy").value, 10) || 0) / 100,
                 seed: parseInt($("labSeed").value, 10) || 0, clustered: $("labCluster").checked };
  $("labBtn").disabled = true;
  $("labStatus").innerHTML = `<span class="spin"></span>Running greedy, genetic, QAOA (Qiskit Aer) and brute force…`;
  try {
    const r = await fetch("/api/lab", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    const j = await r.json();
    if (!r.ok) { $("labStatus").innerHTML = `<span class="bad">${esc(j.detail ? JSON.stringify(j.detail) : "failed")}</span>`; return; }
    lab = j;
    const order = ["qaoa", "genetic", "greedy", "optimum"];
    labSolver = order.find((k) => lab.plans[k]?.routes) || "greedy";
    tMax = Math.ceil(Math.max(30, ...Object.values(lab.plans).flatMap((p) => (p.routes || []).map((r) => Math.max(r.arrive_s, r.window_end_s)))) + 10);
    $("tSlider").max = tMax; tNow = 0; $("tSlider").value = 0;
    $("labStatus").textContent = `${lab.drones.length} drones · ${lab.free_slots} free slots · QUBO ${lab.qubo.qubits} qubits`;
    drawLabStatic(); fitLab(); renderLabSolverSeg(); renderLabSolver(); renderLabTable(); renderQaoa();
  } catch (e) {
    $("labStatus").innerHTML = `<span class="bad">Request failed: ${esc(e.message)}</span>`;
  } finally { $("labBtn").disabled = false; }
}

function fitLab() {
  // frame the drones and the vertiports the plans actually use (clustered scenarios stay readable)
  const used = new Set(Object.values(lab.plans).flatMap((p) => (p.routes || []).map((r) => r.vertiport_id)));
  const pts = [...lab.drones.map((d) => [d.lat, d.lon]),
               ...lab.vertiports.filter((v) => used.has(v.id) || !used.size).map((v) => [v.lat, v.lon])];
  labMap.fitBounds(pts, { padding: [30, 30] });
}

function drawLabStatic() {
  LB.vp.clearLayers(); LB.start.clearLayers();
  for (const v of lab.vertiports)
    L.circleMarker([v.lat, v.lon], { radius: 11, weight: 3, color: "#fff", fillColor: "#0f172a", fillOpacity: 0.9 })
      .bindTooltip(v.id.replace("VP-", ""), { permanent: true, direction: "top", offset: [0, -12], className: "vp-label" }).addTo(LB.vp);
  for (const d of lab.drones)
    L.circleMarker([d.lat, d.lon], { radius: 4, weight: 1.5, color: "#94a3b8", fillColor: "#fff", fillOpacity: 1 })
      .bindTooltip(`<b>${d.id}</b><br>priority ${d.priority} · battery ${d.battery_pct}% · prefers ${d.preferred}`).addTo(LB.start);
}

function renderLabSolverSeg() {
  $("labSolverSeg").innerHTML = ["greedy", "genetic", "qaoa", "optimum"].map((k) => {
    const ok = lab.plans[k]?.routes;
    return `<button data-k="${k}" class="${k === labSolver ? "on" : ""}" ${ok ? "" : "disabled"}><i style="background:${SOLVER_COLOR[k]}"></i>${SOLVER_NAME[k]}</button>`;
  }).join("");
  document.querySelectorAll("#labSolverSeg button").forEach((b) => (b.onclick = () => {
    labSolver = b.dataset.k; renderLabSolverSeg(); renderLabSolver(); renderLabTable();
  }));
}

function renderLabSolver() {
  LB.route.clearLayers();
  const p = lab.plans[labSolver];
  for (const r of p.routes || []) {
    const a = [r.waypoints[0].lat, r.waypoints[0].lon], b = [r.waypoints[1].lat, r.waypoints[1].lon];
    L.polyline([a, b], { color: LAYER_COLOR[r.layer], weight: 3, opacity: 0.55, dashArray: r.wait_s > 1 ? "8 6" : null })
      .bindTooltip(`<b>${r.drone_id}</b> → ${r.vertiport_id} ${r.pad_id} · ${r.altitude_m} m`, { sticky: true }).addTo(LB.route);
  }
  animMk.forEach((m) => { LB.anim.removeLayer(m.dot); LB.anim.removeLayer(m.ring); });
  animMk.clear();
  for (const r of p.routes || []) {
    const ring = L.circle([0, 0], { radius: lab.separation_m / 2, weight: 1.5, color: LAYER_COLOR[r.layer], fillColor: LAYER_COLOR[r.layer], fillOpacity: 0.1 });
    const dot = L.circleMarker([0, 0], { radius: 5, weight: 2, color: "#fff", fillColor: LAYER_COLOR[r.layer], fillOpacity: 1 })
      .bindTooltip(shortId(r.drone_id), { permanent: true, direction: "right", offset: [5, 0], className: "dr-label" });
    animMk.set(r.drone_id, { r, ring: ring.addTo(LB.anim), dot: dot.addTo(LB.anim) });
  }
  $("ganttTitle").textContent = `${SOLVER_NAME[labSolver]} plan · hatched = holding, bar = flight (colour = altitude), outline = landing window`;
  drawAnim(); renderGantt();
}

function posAt(r, t) {
  const a = r.waypoints[0], b = r.waypoints[1];
  if (t <= r.depart_s) return [a.lat, a.lon];
  if (t >= r.arrive_s || r.arrive_s <= r.depart_s) return [b.lat, b.lon];
  const f = (t - r.depart_s) / (r.arrive_s - r.depart_s);
  return [a.lat + f * (b.lat - a.lat), a.lon + f * (b.lon - a.lon)];
}
const metres = (p, q) => Math.hypot((p[0] - q[0]) * 111320, (p[1] - q[1]) * 111320 * Math.cos((p[0] * Math.PI) / 180));

function drawAnim() {
  if (!lab) return;
  const live = [];
  for (const m of animMk.values()) {
    const ll = posAt(m.r, tNow), landed = tNow >= m.r.arrive_s;
    m.dot.setLatLng(ll).setStyle({ radius: landed ? 3 : 5, fillColor: landed ? "#64748b" : LAYER_COLOR[m.r.layer] });
    m.ring.setLatLng(ll).setStyle({ color: LAYER_COLOR[m.r.layer], fillColor: LAYER_COLOR[m.r.layer], opacity: landed ? 0 : 1, fillOpacity: landed ? 0 : 0.1 });
    if (!landed) live.push({ m, ll });
  }
  let conflict = false;
  for (let i = 0; i < live.length; i++) for (let j = i + 1; j < live.length; j++) {
    const A = live[i], B = live[j];
    if (A.m.r.layer === B.m.r.layer && metres(A.ll, B.ll) < lab.separation_m) {
      conflict = true;
      [A, B].forEach((x) => x.m.ring.setStyle({ color: "#dc2626", fillColor: "#dc2626", fillOpacity: 0.25 }));
    }
  }
  const p = lab.plans[labSolver];
  $("tLabel").textContent = `t = ${fixed(tNow)} s`;
  $("sepLabel").className = conflict ? "sep-bad" : "sep-ok";
  $("sepLabel").textContent = conflict ? "Separation conflict!"
    : `No conflicts · closest approach ${p.closest_approach_m != null ? fixed(p.closest_approach_m) + " m" : "– (all on different layers)"}`;
  $("tSlider").value = tNow;
}

function frame(ts) {
  if (!playing) return;
  if (lastFrame !== null) tNow = Math.min(tMax, tNow + ((ts - lastFrame) / 1000) * +$("speed").value);
  lastFrame = ts;
  drawAnim(); drawGanttNow();
  if (tNow >= tMax) { playing = false; $("playBtn").textContent = "▶ Play"; return; }
  requestAnimationFrame(frame);
}

function renderGantt() {
  const p = lab.plans[labSolver], pct = (t) => `${(100 * t) / tMax}%`;
  const ticks = []; for (let t = 0; t <= tMax; t += tMax > 400 ? 60 : 30) ticks.push(t);
  let html = `<div class="g-axis"><div></div><div class="ticks">${ticks.map((t) => `<span style="left:${pct(t)}">+${t}s</span>`).join("")}</div><div></div></div>`;
  for (const d of lab.drones) {
    const r = (p.routes || []).find((x) => x.drone_id === d.id);
    html += `<div class="g-row"><div class="name">${d.id}</div><div class="g-track">`;
    if (r) html += `<div class="g-win" style="left:${pct(r.window_start_s)};width:${pct(r.window_end_s - r.window_start_s)}"></div>` +
      (r.depart_s > 0.5 ? `<div class="g-hold" style="left:0;width:${pct(r.depart_s)}"></div>` : "") +
      `<div class="g-fly" style="left:${pct(r.depart_s)};width:${pct(Math.max(1, r.arrive_s - r.depart_s))};background:${LAYER_COLOR[r.layer]}"></div>`;
    html += `</div><div class="lbl">${r ? `${r.vertiport_id.replace("VP-", "")} · ${r.pad_id.replace("PAD-", "P")} · ${r.altitude_m} m` : `<span class="bad">no slot</span>`}</div></div>`;
  }
  $("gantt").innerHTML = html + `<div class="g-now" id="gNow"></div>`;
  drawGanttNow();
}

function drawGanttNow() {
  const g = $("gNow"); if (!g || !lab) return;
  const track = document.querySelector("#gantt .g-track");
  if (!track) return;
  const box = $("gantt").getBoundingClientRect(), tb = track.getBoundingClientRect();
  g.style.left = `${tb.left - box.left + (tb.width * tNow) / tMax}px`;
}

function renderLabTable() {
  const ref = lab.plans.greedy?.total_cost;
  const notes = (k, p) => {
    const d = p.details || {};
    if (k === "qaoa") return `${d.qubits} qubits · ${p.hit_optimum ? "<span class='ok'>= optimum</span>" : "<span class='muted'>not optimum</span>"}`;
    if (k === "genetic") return `${d.generations} generations`;
    if (k === "optimum") return `brute force, 2<sup>${lab.qubo.qubits}</sup> states`;
    return "most urgent first";
  };
  $("labTable").innerHTML = `<div class="tbl-scroll"><table class="tbl"><tr><th>Solver</th><th>Valid</th><th class="num">Assigned</th><th class="num">Cost</th>
    <th class="num">vs greedy</th><th class="num">Time</th><th class="num">Closest</th><th>Notes</th></tr>` +
    ["greedy", "genetic", "qaoa", "optimum"].filter((k) => lab.plans[k]).map((k) => {
      const p = lab.plans[k];
      if (p.error) return `<tr><td>${tag(k)}</td><td colspan="7" class="muted" style="white-space:normal">${esc(p.error)}</td></tr>`;
      const gap = ref ? (100 * (p.total_cost - ref)) / ref : 0;
      return `<tr class="${k === labSolver ? "sel" : ""}"><td>${tag(k)}</td><td class="${p.valid ? "ok" : "bad"}">${p.valid ? "✓" : "✗"}</td>
        <td class="num">${p.assigned}/${lab.drones.length}</td><td class="num">${fixed(p.total_cost)}</td>
        <td class="num">${k === "greedy" ? "–" : (gap > 0 ? "+" : "") + fixed(gap, 2) + "%"}</td><td class="num">${fixed(p.runtime_s, 2)} s</td>
        <td class="num">${p.closest_approach_m != null ? fixed(p.closest_approach_m) + " m" : "–"}</td><td class="wrap">${notes(k, p)}</td></tr>`;
    }).join("") + "</table></div>";
}

function renderQaoa() {
  const q = lab.plans.qaoa;
  const nDr = lab.drones.length;
  $("qaoaTitle").textContent = `${lab.qubo.qubits} qubits = ${nDr} drones × 3 route options · ${lab.qubo.conflict_pairs} conflict couplings`;
  if (!q?.routes) {
    $("qaoaStats").innerHTML = `<div class="banner fb" style="margin:0">${esc(q?.error || "QAOA did not run")}. Try 2–6 drones to see QAOA.</div>`;
    if (chConv) { chConv.data.labels = []; chConv.data.datasets[0].data = []; chConv.update(); }
    if (chHist) { chHist.data.labels = []; chHist.data.datasets[0].data = []; chHist.update(); }
    return;
  }
  const d = q.details;
  const chip = (v, l) => `<div class="chip"><b>${v}</b>${l}</div>`;
  $("qaoaStats").innerHTML = [
    chip(d.qubits, "qubits"), chip(d.reps, "QAOA layers (p)"), chip(d.circuit_depth, "circuit depth"),
    chip(d.two_qubit_gates, "two-qubit gates"), chip(d.evaluations, "circuit evaluations"), chip(d.shots, "shots each"),
    chip(`${fixed(100 * d.valid_sample_fraction, 1)}%`, "samples that are valid plans"),
    chip(`${fixed(100 * d.final_best_energy_probability, 1)}%`, "probability of best answer"),
    chip(q.hit_optimum ? "yes" : "no", "matches exact optimum"), chip(`${fixed(q.runtime_s, 2)} s`, "on Qiskit Aer"),
  ].join("");

  const tr = d.cvar_trace || [];
  if (!chConv) chConv = lineChart("chConv", [["CVaR energy", "#9333ea"]], "energy");
  chConv.data.labels = tr.map((_, i) => i + 1);
  chConv.data.datasets[0].data = tr;
  chConv.options.scales.y.beginAtZero = false;
  chConv.options.scales.x.title = { display: true, text: "evaluation" };
  chConv.update();

  const samples = d.top_samples || [];
  const colors = samples.map((s) => (s.optimal ? "#ca8a04" : s.valid ? "#16a34a" : "#cbd5e1"));
  if (!chHist) {
    chHist = new Chart($("chHist"), {
      type: "bar",
      data: { labels: [], datasets: [{ label: "times measured", data: [], backgroundColor: [] }] },
      options: { animation: false, responsive: true, maintainAspectRatio: false,
        scales: { x: { ticks: { font: { family: "monospace", size: 9 }, maxRotation: 90, minRotation: 90, autoSkip: false } },
                  y: { beginAtZero: true, title: { display: true, text: "times measured" } } },
        plugins: { legend: { display: false },
          tooltip: { callbacks: { label: (ctx) => {
            const s = chHist.$samples[ctx.dataIndex];
            return [`measured ${s.count}×`, `energy ${s.energy}`, s.valid ? `valid plan, cost ${s.cost}${s.optimal ? " (optimum)" : ""}` : "breaks a constraint"];
          } } } } },
    });
  }
  chHist.$samples = samples;
  chHist.data.labels = samples.map((s) => s.bits);
  chHist.data.datasets[0].data = samples.map((s) => s.count);
  chHist.data.datasets[0].backgroundColor = colors;
  chHist.update();
}

/* =====================================================================================
   ROUTE SERVICE (gRPC)  [US7, US8]
   ===================================================================================== */
const st = (v) => (v ? `<span class="st ${esc(v)}">${esc(v.toLowerCase())}</span>` : "–");

async function pollRouting() {
  try { const r = await fetch("/api/routing"); rsState = await r.json(); renderRouting(); }
  catch (e) { rsState = { available: false, error: "Control Center unreachable" }; renderRouting(); }
  finally { setTimeout(pollRouting, 2000); }
}

function renderRouting() {
  const s = rsState, pill = $("pillGrpc");
  if (!s?.available) {
    pill.className = "pill g-off"; pill.querySelector("span").textContent = "gRPC offline";
    $("rsStatus").innerHTML = `<span class="bad">Route service unreachable</span> (${esc(s?.error || "")}). Drones fly on their own; start it with ` +
      `<span class="mono">kubectl -n aeroquanta get pods -l app=route-service</span>.`;
    $("rsChips").innerHTML = ""; $("rsLastPlan").innerHTML = "";
  } else {
    pill.className = "pill g-ok";
    pill.querySelector("span").innerHTML = `gRPC <b>${s.drones_reachable}</b> linked`;
    $("autoReplan").checked = s.auto_replan;
    $("rsStatus").innerHTML = `${s.auto_replan ? `Re-routing automatically every ${fixed(s.replan_interval_s)} s, ${s.plan_batch} drones per optimizer run` :
      `<b>Automatic re-routing is off</b> — use the buttons below`} · ${esc(s.address)}`;
    const chip = (v, l) => `<div class="chip"><b>${v}</b>${l}</div>`;
    $("rsChips").innerHTML = [
      chip(`${s.drone_nodes}/${s.vertiport_nodes}`, "drone / vertiport nodes"), chip(s.drones_reachable, "drones on gRPC"),
      chip(`${s.commands_acked}/${s.commands_sent}`, "commands acked"),
      chip(s.commands_acked ? `${fixed(s.rtt_p50_ms, 1)} ms` : "–", `round trip p50 (p95 ${s.commands_acked ? fixed(s.rtt_p95_ms, 1) : "–"})`),
    ].join("");
    const p = s.last_plan || {};
    if (p.plan_id) {
      const fb = p.fallback_reason;
      const what = fb ? `<b>${esc(SOLVER_NAME[p.solver] || p.solver)}</b> (classical fallback: ${esc(fb)})`
                      : `<b>${esc(SOLVER_NAME[p.solver] || p.solver)}</b>${p.qubits ? ` on ${p.qubits} qubits` : ""}`;
      $("rsLastPlan").innerHTML = `<div class="banner ${fb ? "fb" : p.solver === "qaoa" ? "q" : ""}" style="margin:8px 0">Last plan ${clock(p.created)} · ` +
        `${p.assigned}/${p.drones} drones by ${what} in ${fixed(p.runtime_s, 2)} s · ${esc(p.trigger)}` +
        `${p.committed_routes ? ` · kept clear of ${p.committed_routes} routes in flight` : ""}</div>`;
    } else $("rsLastPlan").innerHTML = `<div class="hint">No plan yet — waiting for drones to connect over gRPC.</div>`;
  }
  const rows = (s?.assignments || []).slice(0, 25);
  $("rsTable").innerHTML = rows.length ? `<table class="tbl rs-tbl"><tr><th>Drone</th><th title="↻ = re-route">Command</th>
      <th>Drone ack</th><th class="num">RTT</th><th>Booking</th></tr>` + rows.map((a) =>
      `<tr title="${clock(a.sent_at)} · ${esc(a.kind.toLowerCase())} · ${esc(a.reason || "")}${a.booking_reason ? " · " + esc(a.booking_reason) : ""}">
       <td><b>${shortId(a.drone_id)}</b></td>
       <td>${a.kind === "REROUTE" ? '<b class="rr">↻</b>' : "→"} ${esc(a.vertiport_id.replace("VP-", ""))} ${esc(a.pad_id.replace("PAD-", "P"))} · ${fixed(a.altitude_m)} m</td>
       <td>${st(a.status)}</td><td class="num">${a.rtt_ms != null ? fixed(a.rtt_ms, 1) + " ms" : "–"}</td><td>${st(a.booking_status)}</td></tr>`).join("") + "</table>"
    : `<div class="hint" style="margin:0">No commands yet.</div>`;
}

$("autoReplan").onchange = async (e) => {
  try {
    const r = await fetch("/api/routing/auto", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ enabled: e.target.checked }) });
    if (!r.ok) throw new Error((await r.json()).detail);
  } catch (err) { $("rsReplanStatus").innerHTML = `<span class="bad">${esc(err.message)}</span>`; }
};

async function replan(all) {
  const btns = [$("rsReplanAll"), $("rsReplan")];
  btns.forEach((b) => (b.disabled = true));
  $("rsReplanStatus").innerHTML = `<span class="spin"></span>${all ? "Re-planning every flying drone" : "Planning drones that need a route"} and sending the routes over gRPC…`;
  try {
    const r = await fetch("/api/routing/replan", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ all_active: all }) });
    const j = await r.json();
    if (!r.ok) throw new Error(j.detail || "failed");
    const solvers = [...new Set((j.plans || []).map((p) => (p.fallback_reason ? "genetic (fallback)" : SOLVER_NAME[p.solver] || p.solver)))].join(", ");
    $("rsReplanStatus").innerHTML = `${esc(j.message)}${solvers ? ` · ${esc(solvers)}` : ""}.`;
  } catch (e) { $("rsReplanStatus").innerHTML = `<span class="bad">${esc(e.message)}</span>`; }
  finally { btns.forEach((b) => (b.disabled = false)); }
}
$("rsReplanAll").onclick = () => replan(true);
$("rsReplan").onclick = () => replan(false);
pollRouting();

/* =====================================================================================
   QUANTUM HARDWARE (IBM Quantum)
   ===================================================================================== */
let qStatus = null, qJobs = [], qSelected = null, chQIdeal = null, chQMeasured = null, jobsTimer = null;

async function loadQuantumStatus(refresh) {
  $("qConn").innerHTML = `<span class="spin"></span>Checking IBM Quantum…`;
  try { qStatus = await (await fetch(`/api/quantum/status${refresh ? "?refresh=true" : ""}`)).json(); }
  catch (e) { qStatus = { token_configured: false, error: e.message, backends: [], fake_backends: [] }; }
  renderQuantumStatus();
}
$("qRefresh").onclick = () => loadQuantumStatus(true);

function renderQuantumStatus() {
  const s = qStatus;
  if (!s.token_configured) {
    $("qConn").innerHTML = `<b>No IBM Quantum API key configured.</b> Real QPUs are disabled; the ideal simulator and the noisy IBM device models work offline. ` +
      `To connect, create the <span class="mono">ibm-quantum</span> secret (README → IBM Quantum) and restart the Control Center.`;
  } else if (s.error) {
    $("qConn").innerHTML = `<span class="bad">Could not reach IBM Quantum:</span> ${esc(s.error)}`;
  } else {
    $("qConn").innerHTML = `<span class="ok">Connected to IBM Quantum Platform</span>${s.instance ? ` · instance ${esc(s.instance)}` : ""} · ${s.backends.length} QPUs available`;
  }
  $("qBackends").innerHTML = s.backends?.length ? `<table class="tbl"><tr><th>QPU</th><th class="num">Qubits</th><th class="num">Jobs waiting</th></tr>` +
    s.backends.map((b) => `<tr><td><b>${esc(b.name)}</b></td><td class="num">${b.qubits}</td><td class="num">${b.pending_jobs ?? "–"}</td></tr>`).join("") + "</table>" : "";
  const opts = [["aer", "Qiskit Aer · ideal simulator (no noise)"],
    ...(s.fake_backends || []).map((f) => [`fake:${f}`, `${f} · noisy model of a real IBM device (local)`])];
  if (s.token_configured && !s.error) {
    opts.push(["ibm", "IBM Quantum · least busy real QPU"]);
    (s.backends || []).forEach((b) => opts.push([`ibm:${b.name}`, `IBM Quantum · ${b.name} (${b.pending_jobs ?? "?"} jobs waiting)`]));
  }
  const cur = $("qTarget").value;
  $("qTarget").innerHTML = opts.map(([v, l]) => `<option value="${esc(v)}">${esc(l)}</option>`).join("");
  if (opts.some(([v]) => v === cur)) $("qTarget").value = cur; else $("qTarget").value = opts.find(([v]) => v.startsWith("fake:"))?.[0] || "aer";
}

$("qRun").onclick = async () => {
  const body = { drones: +$("qN").value || 3, busy: (+$("qBusy").value || 0) / 100, seed: +$("qSeed").value || 0,
                 clustered: $("qCluster").checked, target: $("qTarget").value, shots: +$("qShots").value || 4096 };
  $("qRun").disabled = true;
  try {
    const r = await fetch("/api/quantum/run", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    const j = await r.json();
    if (!r.ok) throw new Error(typeof j.detail === "string" ? j.detail : JSON.stringify(j.detail));
    qSelected = j.run_id;
    $("qRunStatus").innerHTML = `Run <b>${esc(j.run_id)}</b> started — it appears below and updates by itself.`;
    pollJobs();
  } catch (e) { $("qRunStatus").innerHTML = `<span class="bad">${esc(e.message)}</span>`; }
  finally { $("qRun").disabled = false; }
};

async function pollJobs() {
  clearTimeout(jobsTimer);
  try { qJobs = (await (await fetch("/api/quantum/jobs")).json()).jobs || []; renderJobs(); }
  catch (e) { /* keep last */ }
  const busy = qJobs.some((j) => !["DONE", "ERROR"].includes(j.status));
  if (document.querySelector("#tab-quantum.active") || busy) jobsTimer = setTimeout(pollJobs, busy ? 2000 : 10000);
}

const pc = (f) => (f == null ? "–" : pctSmall(f));
function renderJobs() {
  $("qJobs").innerHTML = qJobs.length ? `<table class="tbl"><tr><th>Run</th><th>Started</th><th>Target</th><th class="num">Qubits</th><th>Status</th>
      <th class="num">Valid shots</th><th class="num">P(optimum)</th><th>Found optimum</th><th class="num">Depth on device</th></tr>` +
    qJobs.map((j) => {
      const m = j.measured || {};
      return `<tr class="click ${j.run_id === qSelected ? "sel" : ""}" data-id="${esc(j.run_id)}"><td class="mono">${esc(j.run_id)}</td><td class="mono">${clock(j.created)}</td>
        <td>${esc(j.backend || j.target)}</td><td class="num">${j.qubits ?? "–"}</td>
        <td>${j.status === "DONE" ? `<span class="ok">done</span>` : j.status === "ERROR" ? `<span class="bad" title="${esc(j.error || "")}">error</span>` : `<span class="spin"></span>${esc(j.status.toLowerCase())}`}</td>
        <td class="num">${pc(m.valid_fraction)}</td><td class="num">${pc(m.optimum_probability)}</td>
        <td>${m.found_optimum == null ? "–" : m.found_optimum ? "<span class='ok'>yes</span>" : "no"}</td>
        <td class="num">${j.transpiled ? j.transpiled.depth : j.logical_depth ?? "–"}</td></tr>`;
    }).join("") + "</table>" : `<div class="hint" style="margin:0">No runs yet. Start with a noisy IBM model — it needs no account.</div>`;
  document.querySelectorAll("#qJobs tr.click").forEach((tr) => (tr.onclick = () => { qSelected = tr.dataset.id; renderJobs(); }));
  const sel = qJobs.find((j) => j.run_id === qSelected) || qJobs[0];
  if (sel) renderJobDetail(sel);
}

function sampleChart(existing, canvas, samples) {
  const colors = samples.map((s) => (s.optimal ? "#00A9E0" : s.valid ? "#00853E" : "#d9d9d6"));
  const ch = existing || new Chart($(canvas), {
    type: "bar", data: { labels: [], datasets: [{ label: "times measured", data: [], backgroundColor: [] }] },
    options: { animation: false, responsive: true, maintainAspectRatio: false,
      scales: { x: { ticks: { font: { family: "monospace", size: 9 }, maxRotation: 90, minRotation: 90, autoSkip: false } },
                y: { beginAtZero: true, title: { display: true, text: "times measured" } } },
      plugins: { legend: { display: false }, tooltip: { callbacks: { label: (ctx) => {
        const s = ctx.chart.$samples[ctx.dataIndex];
        return [`measured ${s.count}×`, `energy ${s.energy}`, s.valid ? `valid plan, cost ${s.cost}${s.optimal ? " (optimum)" : ""}` : "breaks a constraint"];
      } } } } } });
  ch.$samples = samples;
  ch.data.labels = samples.map((s) => s.bits);
  ch.data.datasets[0].data = samples.map((s) => s.count);
  ch.data.datasets[0].backgroundColor = colors;
  ch.update();
  return ch;
}

function renderJobDetail(j) {
  $("qDetailCard").style.display = "";
  $("qDetailTitle").textContent = `Run ${j.run_id} · ${j.backend || j.target}`;
  const sc = j.scenario || {};
  $("qDetailSub").textContent = `${sc.drones} drones · ${j.qubits ?? "?"} qubits · ${j.shots} shots · ${j.status.toLowerCase()}`;
  const I = j.ideal || {}, M = j.measured || {}, T = j.transpiled, U = j.usage || {};
  const chip = (v, l) => `<div class="chip cmp"><b>${v}</b>${l}</div>`;
  const vs = (a, b) => `${a} <small>vs ${b} ideal</small>`;
  $("qDetailChips").innerHTML = [
    chip(j.qubits ?? "–", "qubits"),
    chip(T ? vs(T.depth, j.logical_depth) : j.logical_depth ?? "–", "circuit depth on target"),
    chip(T ? vs(T.two_qubit_gates, j.logical_two_qubit_gates) : j.logical_two_qubit_gates ?? "–", "two-qubit gates"),
    chip(M.valid_fraction != null ? vs(pc(M.valid_fraction), pc(I.valid_fraction)) : "–", "shots that are valid plans"),
    chip(M.optimum_probability != null ? vs(pc(M.optimum_probability), pc(I.optimum_probability)) : "–", "probability of the optimum"),
    chip(M.best_valid_cost != null ? `${fixed(M.best_valid_cost, 1)} <small>/ ${fixed(j.optimum_cost, 1)}</small>` : "–", "best plan found / optimum"),
    chip(M.found_optimum == null ? "–" : M.found_optimum ? "yes" : "no", "found the optimum"),
    chip(j.real_hardware ? (U.quantum_seconds != null ? `${fixed(U.quantum_seconds, 1)} s` : "–") : "local", "QPU time used"),
  ].join("");
  if (j.error) $("qDetailChips").innerHTML += `<div class="banner err" style="grid-column:1/-1;margin:0"><b>Error:</b> ${esc(j.error)}</div>`;
  $("qMeasuredTitle").textContent = `Measured on ${j.backend || j.target}` + (j.real_hardware ? " (real QPU)" : "");
  chQIdeal = sampleChart(chQIdeal, "chQIdeal", I.top_samples || []);
  chQMeasured = sampleChart(chQMeasured, "chQMeasured", M.top_samples || []);
  $("qSteps").innerHTML = (j.steps || []).map((s) => `<li><span class="t">${clock(s.t)}</span><span>${esc(s.text)}</span></li>`).join("") +
    (j.status !== "DONE" && j.status !== "ERROR" ? `<li><span class="t"></span><span><span class="spin"></span>${esc(j.status.toLowerCase())}…</span></li>` : "");
}

/* =====================================================================================
   EVALUATION  [US9]
   ===================================================================================== */
let chOps = null, chBCost = null, chBTime = null, evalTimer = null;
$("evWindow").onchange = () => loadEval();

async function loadEval() {
  clearTimeout(evalTimer);
  const win = $("evWindow").value;
  $("evWin").textContent = win >= 60 ? `${win / 60} hour${win > 60 ? "s" : ""}` : `${win}`;
  try { renderEval(await (await fetch(`/api/evaluation?window_min=${win}`)).json()); }
  catch (e) { $("evTiles").innerHTML = `<div class="banner err" style="grid-column:1/-1;margin:0">${esc(e.message)}</div>`; }
  if (document.querySelector("#tab-eval.active")) evalTimer = setTimeout(loadEval, 5000);
}

function renderEval(e) {
  const k = e.kafka || {}, g = e.grpc || {}, o = e.operations || {};
  const tile = (v, l, cls = "") => `<div class="chip"><b class="${cls}">${v}</b>${l}</div>`;
  if (e.db !== "ok") { $("evTiles").innerHTML = `<div class="banner err" style="grid-column:1/-1;margin:0">Database ${esc(e.db)} ${esc(e.error || "")}</div>`; return; }
  $("evTiles").innerHTML = [
    tile(k.p95_ms != null ? `${fixed(k.p95_ms, 1)} ms` : "–", `Kafka edge→cloud p95 (p50 ${fixed(k.p50_ms, 1)})`),
    tile(g.p95_ms != null ? `${fixed(g.p95_ms, 1)} ms` : "–", `gRPC command round trip p95 (p50 ${fixed(g.p50_ms, 1)})`, "g"),
    tile(g.booking_p50_ms != null ? `${fixed(g.booking_p50_ms, 0)} ms` : "–", "booking accept round trip p50", "g"),
    tile(o.landings ?? "–", `landings on assigned slots (${o.landings_per_hour ?? "–"}/h)`),
    tile(o.landed_on_time_pct != null ? `${fixed(o.landed_on_time_pct, 1)}%` : "–", "landed inside the slot window"),
    tile(o.reroutes ?? "–", "re-routes (dynamic)"),
    tile(o.bookings_cancelled ?? "–", "bookings cancelled by blocked pads"),
    tile(o.missed ?? "–", "slots missed"),
  ].join("");
  const plans = e.plans || [];
  $("evPlans").innerHTML = plans.length ? `<table class="tbl"><tr><th>Solver</th><th class="num">Plans</th><th class="num">Drones routed</th>
      <th class="num">Avg time</th><th class="num">Avg qubits</th><th class="num">Fallbacks</th></tr>` +
    plans.map((p) => `<tr><td>${tag(p.solver)}</td><td class="num">${p.plans}</td><td class="num">${p.drones_routed}</td>
      <td class="num">${fixed(p.avg_runtime_s, 2)} s</td><td class="num">${p.avg_qubits ?? "–"}</td><td class="num">${p.fallbacks}</td></tr>`).join("") + "</table>"
    : `<div class="hint" style="margin:0">No plans in this window yet.</div>`;
  const totalPlans = plans.reduce((a, p) => a + p.plans, 0), q = plans.find((p) => p.solver === "qaoa");
  $("evFallbacks").innerHTML = totalPlans ? `Quantum (QAOA) produced ${q ? fixed((100 * q.plans) / totalPlans) : 0}% of the live plans.` +
    ((e.fallback_reasons || []).length ? ` Fallback reasons: ${(e.fallback_reasons).map((f) => `${esc(f.reason)} (${f.count})`).join("; ")}.` : "") : "";
  const pm = e.per_minute || [];
  if (!chOps) chOps = new Chart($("chOps"), { type: "bar", data: { labels: [], datasets: [
      { label: "routes", data: [], backgroundColor: "#0891b2" }, { label: "re-routes", data: [], backgroundColor: "#ea580c" },
      { label: "landings", data: [], backgroundColor: "#16a34a" }] },
    options: { animation: false, responsive: true, maintainAspectRatio: false, scales: { y: { beginAtZero: true, ticks: { precision: 0 } } },
      plugins: { legend: { labels: { boxWidth: 12, font: { size: 11 } } } } } });
  chOps.data.labels = pm.map((r) => clock(r.t).slice(0, 5));
  chOps.data.datasets[0].data = pm.map((r) => r.routes);
  chOps.data.datasets[1].data = pm.map((r) => r.reroutes);
  chOps.data.datasets[2].data = pm.map((r) => r.landings);
  chOps.update();
  renderBenchmark(e.benchmark || {});
}

$("bRun").onclick = async () => {
  $("bRun").disabled = true;
  try {
    const r = await fetch("/api/evaluation/benchmark", { method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ trials: +$("bTrials").value || 2, scenario: $("bScenario").value }) });
    renderBenchmark(await r.json());
    loadEval();
  } finally { $("bRun").disabled = false; }
};

function renderBenchmark(b) {
  if (b.status === "running") { $("bStatus").innerHTML = `<span class="spin"></span>Running… ${b.done}/${b.total} problems solved by every solver`; return; }
  if (b.status === "error") { $("bStatus").innerHTML = `<span class="bad">${esc(b.error)}</span>`; return; }
  if (b.status !== "done") { $("bStatus").textContent = "Not run yet."; return; }
  $("bStatus").textContent = `Finished ${clock(b.finished)} · ${b.trials} trial(s) per size · ${b.scenario} scenario`;
  const rows = b.summary || [], sizes = [...new Set(rows.map((r) => r.drones))];
  const solvers = ["genetic", "qaoa", "qubo_optimum"], names = { genetic: "Genetic", qaoa: "QAOA", qubo_optimum: "Exact optimum", greedy: "Greedy" };
  const colors = { genetic: "#16a34a", qaoa: "#9333ea", qubo_optimum: "#ca8a04", greedy: "#475569" };
  const val = (n, s, key) => rows.find((r) => r.drones === n && r.solver === s)?.[key] ?? null;
  const mk = (id, type, logY) => new Chart($(id), { type, data: { labels: [], datasets: [] },
    options: { animation: false, responsive: true, maintainAspectRatio: false, scales: { x: { title: { display: true, text: "drones" } },
      y: logY ? { type: "logarithmic" } : { beginAtZero: true } }, plugins: { legend: { labels: { boxWidth: 12, font: { size: 11 } } } } } });
  chBCost = chBCost || mk("chBCost", "bar", false);
  chBTime = chBTime || mk("chBTime", "line", true);
  chBCost.data.labels = sizes; chBTime.data.labels = sizes;
  chBCost.data.datasets = solvers.map((s) => ({ label: names[s], data: sizes.map((n) => val(n, s, "vs_greedy_pct")), backgroundColor: colors[s] }));
  chBTime.data.datasets = ["greedy", ...solvers].map((s) => ({ label: names[s], data: sizes.map((n) => val(n, s, "runtime_s")),
    borderColor: colors[s], backgroundColor: colors[s], spanGaps: false, pointRadius: 3 }));
  chBCost.update(); chBTime.update();
  $("bTable").innerHTML = `<table class="tbl"><tr><th class="num">Drones</th><th>Solver</th><th class="num">Valid</th><th class="num">vs greedy</th>
      <th class="num">Time</th><th class="num">Qubits</th><th>Hit optimum</th><th>Note</th></tr>` +
    rows.map((r) => `<tr><td class="num">${r.drones}</td><td>${esc(names[r.solver] || r.solver)}</td><td class="num">${r.valid}/${r.runs}</td>
      <td class="num">${r.vs_greedy_pct != null ? (r.vs_greedy_pct > 0 ? "+" : "") + fixed(r.vs_greedy_pct, 2) + "%" : "–"}</td>
      <td class="num">${r.runtime_s != null ? fixed(r.runtime_s, 3) + " s" : "–"}</td><td class="num">${r.qubits ?? "–"}</td>
      <td>${r.hit_optimum ?? "–"}</td><td class="wrap muted">${esc(r.note || "")}</td></tr>`).join("") + "</table>";
}
