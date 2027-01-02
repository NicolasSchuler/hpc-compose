// Single-run visualization widgets: service dependency DAG, lifecycle Gantt,
// diagnostics list, and per-device GPU utilization heatmap.

// Lifecycle state of one service: [glyph, glyph class, plain label]. A
// service without a recorded start "never started" once the job has ended,
// and is "not started yet" while it runs.
function serviceState(status, jobEnded) {
  switch (status) {
    case "exited": return ["✓", "glyph-ok", "completed"];
    case "failed": return ["✗", "glyph-err", "failed"];
    case "ready": return ["●", "glyph-ok", "ready"];
    case "running": return ["◐", "glyph-info", "running, not reported ready"];
    case "stopped": return ["○", "glyph-muted", "stopped"];
    case "not_started": return ["○", "glyph-muted", jobEnded === false ? "not started yet" : "never started"];
    default: return ["○", "glyph-muted", "no runtime state"];
  }
}

// The upstream services a service that never started was waiting on and
// that themselves failed, never reported ready or never started:
// "inference (failed)". Empty when nothing upstream explains the wait.
function blockingUpstreams(service, graph, lanesByName) {
  const out = [];
  for (const e of ((graph && graph.edges) || [])) {
    if (e.to !== service) continue;
    const up = lanesByName.get(e.from);
    if (!up) continue;
    const probed = up.readiness_probe === true && up.ready_rel_s == null;
    if (up.status === "failed") out.push(e.from + " (failed" + (up.exit_code != null ? ", exit " + up.exit_code : "") + ")");
    else if (up.status === "not_started") out.push(e.from + " (never started)");
    else if (e.condition === "healthy" && probed) out.push(e.from + " (never ready)");
  }
  return out;
}

function conditionLabel(condition) {
  if (condition === "healthy") return "waits until healthy";
  if (condition === "completed_successfully") return "waits until it completed successfully";
  return "waits until started";
}

// Layered left-to-right service dependency graph as inline SVG.
function renderServiceDag(graph, lanesByName, jobEnded) {
  const nodes = graph.nodes || [];
  const edges = graph.edges || [];
  const wrap = el("div", "dag-wrap");
  if (!nodes.length) {
    wrap.appendChild(el("p", "empty-note", "No service graph was recorded for this job."));
    return wrap;
  }
  const CW = 178, CH = 62, GX = 64, GY = 14, PAD = 10;
  const byLayer = new Map();
  for (const n of nodes) {
    const layer = n.layer || 0;
    if (!byLayer.has(layer)) byLayer.set(layer, []);
    byLayer.get(layer).push(n);
  }
  const cols = Array.from(byLayer.keys()).sort((a, b) => a - b).map(k => byLayer.get(k));
  // One barycenter pass keeps edges short: order each column by its upstream rows.
  const rowOf = new Map();
  cols.forEach((col, ci) => {
    if (ci > 0) {
      const bary = n => {
        const ups = edges.filter(e => e.to === n.name && rowOf.has(e.from)).map(e => rowOf.get(e.from));
        return ups.length ? ups.reduce((a, b) => a + b, 0) / ups.length : Number.MAX_SAFE_INTEGER;
      };
      col.sort((a, b) => (bary(a) - bary(b)) || (a.name < b.name ? -1 : (a.name > b.name ? 1 : 0)));
    }
    col.forEach((n, ri) => rowOf.set(n.name, ri));
  });
  const maxRows = Math.max.apply(null, cols.map(c => c.length));
  const width = PAD * 2 + cols.length * CW + (cols.length - 1) * GX;
  const height = PAD * 2 + maxRows * CH + (maxRows - 1) * GY;
  const svg = svgEl("svg", {
    viewBox: "0 0 " + width + " " + height,
    width: width,
    height: height,
    role: "img",
    "aria-label": "Service dependency graph with " + nodes.length + " services and " + edges.length + " dependencies"
  }, "dag-svg");
  const defs = svgEl("defs");
  const marker = svgEl("marker", { id: "hpc-dag-arrow", viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 7, markerHeight: 7, orient: "auto", markerUnits: "userSpaceOnUse" });
  marker.appendChild(svgEl("path", { d: "M0,0 L8,4 L0,8 z" }, "dag-arrow"));
  defs.appendChild(marker);
  svg.appendChild(defs);
  const pos = new Map();
  cols.forEach((col, ci) => {
    const colH = col.length * CH + (col.length - 1) * GY;
    const y0 = PAD + (height - 2 * PAD - colH) / 2;
    col.forEach((n, ri) => pos.set(n.name, { x: PAD + ci * (CW + GX), y: y0 + ri * (CH + GY) }));
  });
  for (const e of edges) {
    const a = pos.get(e.from), b = pos.get(e.to);
    if (!a || !b) continue;
    const x1 = a.x + CW, y1 = a.y + CH / 2, x2 = b.x - 1, y2 = b.y + CH / 2;
    const dx = Math.max(22, Math.abs(x2 - x1) / 2);
    const cls = e.condition === "healthy" ? "edge edge-healthy" : (e.condition === "completed_successfully" ? "edge edge-completed" : "edge edge-started");
    const path = svgEl("path", {
      d: "M" + x1 + "," + y1 + " C" + (x1 + dx) + "," + y1 + " " + (x2 - dx) + "," + y2 + " " + x2 + "," + y2,
      "marker-end": "url(#hpc-dag-arrow)"
    }, cls);
    addTooltip(path, e.to + " " + conditionLabel(e.condition) + ": " + e.from);
    svg.appendChild(path);
  }
  for (const n of nodes) {
    const p = pos.get(n.name);
    const lane = lanesByName.get(n.name);
    const st = serviceState(lane ? lane.status : null, jobEnded);
    const g = svgEl("g", { transform: "translate(" + p.x + "," + p.y + ")" });
    g.appendChild(svgEl("rect", { x: 0.5, y: 0.5, width: CW - 1, height: CH - 1, rx: 8 }, "dag-card" + (lane && lane.status === "failed" ? " failed" : "")));
    g.appendChild(svgText(10, 19, st[0], "dag-glyph " + st[1]));
    g.appendChild(svgText(24, 19, truncate(n.name, 20), "dag-name"));
    const readinessText = n.readiness_label
      ? ("ready: " + n.readiness_label)
      : (lane && lane.readiness_probe === true ? "readiness probe" : "no readiness probe");
    const line2 = [readinessText, n.node_placement].filter(Boolean).join(" · ");
    g.appendChild(svgText(10, 36, truncate(line2, 26), "dag-sub"));
    const line3 = [];
    if (n.gpus != null) line3.push(n.gpus + (n.gpus === 1 ? " GPU" : " GPUs"));
    if ((n.ports || []).length) line3.push("port " + n.ports.join(","));
    const pillW = 54;
    const line3Max = n.completes_job ? 13 : 26;
    g.appendChild(svgText(10, 52, truncate(line3.join(" · ") || n.image || "", line3Max), "dag-sub"));
    if (n.completes_job) {
      g.appendChild(svgEl("rect", { x: CW - pillW - 8, y: CH - 21, width: pillW, height: 15, rx: 7.5 }, "dag-pill"));
      g.appendChild(svgText(CW - 8 - pillW / 2, CH - 10.5, "ends job", "dag-pill-text", "middle"));
    }
    const facts = [n.name + " (" + st[2] + ")"];
    if (n.image) facts.push("image " + n.image);
    if (n.readiness_label) facts.push("readiness " + n.readiness_label);
    if (n.node_placement) facts.push("placement " + n.node_placement);
    if (n.gpus != null) facts.push(n.gpus + " GPU(s)");
    if (n.completes_job) facts.push("its exit ends the job");
    addTooltip(g, facts.join("\n"));
    svg.appendChild(g);
  }
  wrap.appendChild(svg);
  // A graph wider than its card scrolls: name the region and say so.
  wrap.setAttribute("role", "region");
  wrap.setAttribute("aria-label", "Service dependency graph, scrolls sideways when wider than the page");
  wrap.tabIndex = 0;
  return wrap;
}

// The dependencies as text: one line per service with what it waits for.
function dependencyList(graph, lanesByName, jobEnded) {
  const det = el("details", "dep-text");
  det.appendChild(el("summary", null, "Dependencies as a list"));
  const ul = el("ul");
  for (const n of (graph.nodes || [])) {
    const lane = lanesByName.get(n.name);
    const ups = (graph.edges || []).filter(e => e.to === n.name).map(e => e.from + " (" + conditionLabel(e.condition).replace("waits until ", "") + ")");
    const st = serviceState(lane ? lane.status : null, jobEnded);
    ul.appendChild(el("li", null, n.name + ": " + st[2] + (ups.length ? " · waits for " + ups.join(", ") : " · no dependencies")));
  }
  det.appendChild(ul);
  return det;
}

function dependencyKey() {
  const row = el("div", "key-row");
  for (const [cls, label] of [["", "after started"], ["healthy", "after healthy"], ["completed", "after completed successfully"]]) {
    const item = el("span", "key-item");
    item.appendChild(el("span", "key-line" + (cls ? " " + cls : "")));
    item.appendChild(document.createTextNode(label));
    row.appendChild(item);
  }
  return row;
}

// UTC calendar date (YYYY-MM-DD) of a Unix timestamp.
function fmtDate(unix) {
  const d = new Date(Math.round(unix) * 1000);
  return isNaN(d.getTime()) ? ND : d.toISOString().slice(0, 10);
}

function plural(n, one, many) {
  return n + " " + (n === 1 ? one : many);
}

// Everything in the report that is laid out along the run's time axis outside
// the charts. `layout` places all of it for one visible window, so a zoom
// moves the phase ribbon, the lifecycle lanes, the state track, the event
// markers and the heatmap together with the chart axis.
function makeTimeLayout(spanS, fmtAt) {
  const label = fmtAt || (v => fmtRel(v, spanS));
  const items = [];
  const axes = [];
  return {
    // A block from `start` to `end`; it is clipped to the visible window.
    span(node, start, end, opts) {
      items.push({ node, start, end, opts: opts || {} });
      return node;
    },
    // A marker at one instant.
    point(node, at) {
      items.push({ node, start: at, end: at, opts: {} });
      return node;
    },
    // A strip of equal cells over the whole run: stretched and shifted
    // inside the row that clips it.
    strip(node) {
      items.push({ node, start: 0, end: spanS, opts: { strip: true } });
      return node;
    },
    // A row of three labels: start, middle and end of the visible window.
    axis() {
      const node = el("div", "gantt-axis");
      for (let i = 0; i < 3; i++) node.appendChild(el("span"));
      axes.push(node);
      return node;
    },
    layout(lo, hi) {
      const width = hi - lo;
      if (!(width > 0)) return;
      for (const it of items) {
        if (it.opts.strip) {
          it.node.style.left = (((it.start - lo) / width) * 100).toFixed(4) + "%";
          it.node.style.width = (((it.end - it.start) / width) * 100).toFixed(4) + "%";
          continue;
        }
        const g = spanInWindow(it.start, it.end, lo, hi);
        it.node.classList.toggle("off-window", !g);
        if (!g) continue;
        it.node.style.left = g.left.toFixed(4) + "%";
        if (it.end > it.start) {
          const w = Math.max(it.opts.minWidth || 0, g.width + (it.opts.overlap || 0));
          it.node.style.width = Math.min(100 - g.left, w).toFixed(4) + "%";
          it.node.classList.toggle("cut-start", g.cutStart);
          it.node.classList.toggle("cut-end", g.cutEnd);
        }
      }
      for (const node of axes) {
        [0, 0.5, 1].forEach((f, i) => { node.children[i].textContent = label(lo + width * f); });
      }
    }
  };
}

// Service lifecycle swimlanes: starting (boot to ready), ready or running,
// failures, and services that never started (an empty lane). `ctx.fmtAt`
// states a time in the run's own clock; a readiness outside the visible
// window is said to be before or after it.
function renderGantt(lanes, spanS, time, ctx) {
  const c = ctx || {};
  const at = c.fmtAt || (v => fmtRel(v, spanS));
  const wrap = el("div", "gantt");
  const range = (a, b) => at(a) + "–" + at(b);
  const shown = { boot: false, ready: false, noProbe: false, failed: false, restarts: false, notStarted: false };
  const whereInWindow = v => v < 0 ? " (before window)" : (v > spanS ? " (after window)" : "");
  for (const ln of lanes) {
    const st = serviceState(ln.status, c.jobEnded);
    const failed = ln.status === "failed";
    const notStarted = ln.status === "not_started";
    const ready = ln.ready_rel_s;
    // A service without a readiness probe never reports ready: it runs from its start.
    const noProbe = ln.readiness_probe === false && ready == null;
    const name = el("div", "gantt-name");
    const glyph = el("span", st[1], st[0]);
    glyph.setAttribute("aria-hidden", "true");
    name.appendChild(glyph);
    name.appendChild(document.createTextNode(ln.service));
    name.title = ln.service + ": " + st[2];
    const track = el("div", "gantt-track");
    const addSeg = (a, b, cls, title) => {
      if (!(b > a)) return;
      const seg = el("div", "gs " + cls);
      seg.title = title;
      track.appendChild(time.span(seg, a, b, { minWidth: 0.5 }));
    };
    if (notStarted) {
      // Nothing ran: the lane stays empty instead of reading as work.
      shown.notStarted = true;
    } else if (ready != null && ready >= ln.start_rel_s) {
      addSeg(ln.start_rel_s, ready, "gs-boot", ln.service + " starting " + range(ln.start_rel_s, ready));
      addSeg(ready, ln.end_rel_s, failed ? "gs-run gs-failed" : "gs-run", ln.service + " ready " + range(ready, ln.end_rel_s));
      shown.boot = true;
      shown.ready = true;
    } else if (noProbe) {
      const segState = ln.status === "exited"
        ? "ran"
        : (ln.status === "failed" ? "ran before failing" : (ln.status === "stopped" ? "ran until stopped" : "running"));
      addSeg(ln.start_rel_s, ln.end_rel_s, failed ? "gs-run gs-failed" : "gs-run", ln.service + " " + segState + " " + range(ln.start_rel_s, ln.end_rel_s) + " · no readiness probe");
      shown.noProbe = true;
    } else {
      addSeg(ln.start_rel_s, ln.end_rel_s, failed ? "gs-boot gs-failed" : "gs-boot", ln.service + " never reported ready");
      shown.boot = true;
    }
    shown.failed = shown.failed || failed;
    shown.restarts = shown.restarts || ln.restart_count > 0;
    if (failed) {
      const mark = el("span", "gs-mark", "✗");
      mark.title = ln.service + " failed at " + at(ln.end_rel_s);
      track.appendChild(time.point(mark, ln.end_rel_s));
    }
    const notes = [];
    if (notStarted) {
      notes.push(st[2]);
      const blockers = blockingUpstreams(ln.service, c.graph, c.lanesByName || new Map());
      if (blockers.length) notes.push("waited on " + blockers.join(", "));
    } else if (ready != null) notes.push("ready " + at(ready) + whereInWindow(ready));
    else if (noProbe) {
      if (ln.status === "exited") notes.push("completed · no readiness probe");
      else if (ln.status === "failed") notes.push("failed · no readiness probe");
      else if (ln.status === "stopped") notes.push("stopped · no readiness probe");
      else notes.push("running · no readiness probe");
    }
    else if (ln.readiness_probe === true) notes.push("never reported ready");
    if (ln.exit_code != null) {
      if (ln.status === "stopped") notes.push("stopped (exit " + ln.exit_code + ")");
      else notes.push(ln.exit_code === 0 ? "exit 0" : ("✗ exit " + ln.exit_code));
    }
    if (ln.restart_count > 0) notes.push("↻" + ln.restart_count + (ln.restart_count === 1 ? " restart" : " restarts"));
    const note = el("div", "gantt-note" + (failed ? " failed" : ""), notes.join(" · ") || ND);
    if (noProbe) note.title = "No readiness probe is declared: the service counts as running from its start";
    const laneHead = el("div", "gantt-lane-head");
    laneHead.appendChild(name);
    laneHead.appendChild(note);
    const laneRow = el("div");
    laneRow.appendChild(laneHead);
    laneRow.appendChild(track);
    if (notStarted) track.classList.add("gantt-track-empty");
    wrap.appendChild(laneRow);
  }
  wrap.appendChild(time.axis());
  // The key names only the states these lanes show.
  const runLabel = shown.ready ? (shown.noProbe ? "ready, or running (no readiness probe)" : "ready") : "running (no readiness probe)";
  const keys = [];
  if (shown.boot) keys.push(["key-swatch swatch-boot", "starting (boot → ready)"]);
  if (shown.ready || shown.noProbe) keys.push(["key-swatch swatch-run", runLabel]);
  if (shown.failed) keys.push(["", "✗ failed (exit code)"]);
  if (shown.notStarted) keys.push(["key-swatch swatch-empty", c.jobEnded === false ? "not started yet" : "never started"]);
  if (shown.restarts) keys.push(["", "↻ restarts"]);
  const legend = el("div", "key-row");
  for (const [cls, label] of keys) {
    const item = el("span", "key-item");
    if (cls) item.appendChild(el("span", cls));
    item.appendChild(document.createTextNode(label));
    legend.appendChild(item);
  }
  const holder = el("div");
  holder.appendChild(wrap);
  holder.appendChild(legend);
  return holder;
}

// How the timeline marks one lifecycle event: failures and watchdog events
// and phase overruns always keep their own marker.
function eventKind(ev) {
  const k = String(ev.kind || "");
  if (k === "phase.overrun" || k === "phase.too_short" || k === "service.backoff") return "overrun";
  if (k.indexOf("fail") >= 0 || k.indexOf("watchdog") >= 0 || k.indexOf("error") >= 0) return "failure";
  if (k === "service.exited" && ev.exit_code != null && ev.exit_code !== 0 && !ev.stop_reason) return "failure";
  if (k === "job.finished" && ((ev.exit_code != null && ev.exit_code !== 0) || (ev.job_status && String(ev.job_status).toUpperCase() !== "COMPLETED"))) return "failure";
  return "ordinary";
}

// Findings shown before the rest is folded behind "Show N more".
const DIAGNOSTICS_SHOWN = 3;

// Telemetry findings, after the services that failed or never started: a
// clean telemetry check says nothing about them. `ctx.empty` says what an
// empty list means: green only where the whole run was observed.
function renderDiagnostics(findings, onHighlight, spanS, tools, ctx) {
  const c = ctx || {};
  const at = c.fmtAt || (v => fmtRel(v, spanS));
  const host = el("div", "diag-list");
  for (const issue of (c.serviceIssues || [])) {
    const card = el("article", "diag diag-critical");
    const head = el("div", "diag-head");
    const g = el("span", issue.failed ? "glyph-err" : "glyph-muted", issue.failed ? "✗" : "○");
    g.setAttribute("aria-hidden", "true");
    head.appendChild(g);
    head.appendChild(el("span", "diag-title", issue.title));
    if (issue.log && c.openLog) {
      const b = el("button", "btn btn-sm", "Log lines");
      b.type = "button";
      b.setAttribute("aria-label", "Log lines: warnings and errors of " + issue.service);
      b.addEventListener("click", e => c.openLog(issue.service, e));
      head.appendChild(b);
    }
    card.appendChild(head);
    card.appendChild(el("p", "diag-sum", issue.summary));
    host.appendChild(card);
  }
  if (!findings.length) {
    const empty = c.empty || { tone: "ok", text: "No telemetry anomalies detected" };
    const ok = el("div", "diag-empty diag-empty-" + empty.tone);
    const g = el("span", empty.tone === "ok" ? "glyph-ok" : "glyph-muted", empty.tone === "ok" ? "●" : "○");
    g.setAttribute("aria-hidden", "true");
    ok.appendChild(g);
    ok.appendChild(document.createTextNode(empty.text));
    host.appendChild(ok);
    return host;
  }
  const findingCard = f => {
    const sev = f.severity || "info";
    const card = el("article", "diag diag-" + sev);
    const head = el("div", "diag-head");
    const glyph = sev === "critical" ? ["✗", "glyph-err"] : (sev === "warn" ? ["▲", "glyph-warn"] : ["◐", "glyph-muted"]);
    const g = el("span", glyph[1], glyph[0]);
    g.setAttribute("aria-hidden", "true");
    head.appendChild(g);
    head.appendChild(el("span", "sr-only", sev + ": "));
    head.appendChild(el("span", "diag-title", f.title));
    const w = f.window_rel_s;
    const windowText = w ? (at(w[0]) + " – " + at(w[1])) : null;
    if (w) {
      const b = el("button", "btn btn-sm", "Highlight");
      b.type = "button";
      b.title = "Select " + windowText + " in the timeline";
      b.setAttribute("aria-label", "Highlight " + windowText + " in the timeline");
      b.addEventListener("click", () => onHighlight(w[0], w[1]));
      head.appendChild(b);
    }
    card.appendChild(head);
    card.appendChild(el("p", "diag-sum", f.summary));
    const evidence = (f.evidence || []).concat(w ? [["window", windowText]] : []);
    if (evidence.length) {
      const chips = el("div", "chips");
      for (const pair of evidence) {
        const chip = el("span", "chip");
        chip.appendChild(el("b", null, pair[0]));
        chip.appendChild(document.createTextNode(pair[1]));
        chips.appendChild(chip);
      }
      card.appendChild(chips);
    }
    return card;
  };
  // Most severe first (the model's order); the rest is one press away.
  for (const f of findings.slice(0, DIAGNOSTICS_SHOWN)) host.appendChild(findingCard(f));
  const rest = findings.slice(DIAGNOSTICS_SHOWN);
  if (rest.length) {
    const more = el("div", "diag-more hidden");
    more.id = "hpc-diag-more";
    for (const f of rest) more.appendChild(findingCard(f));
    const showLabel = "Show " + rest.length + " more";
    const btn = el("button", "btn btn-sm", showLabel);
    btn.type = "button";
    btn.setAttribute("aria-expanded", "false");
    btn.setAttribute("aria-controls", more.id);
    btn.addEventListener("click", () => {
      const hidden = more.classList.toggle("hidden");
      btn.setAttribute("aria-expanded", String(!hidden));
      btn.textContent = hidden ? showLabel : "Show fewer";
    });
    host.appendChild(more);
    tools.insertBefore(btn, tools.firstChild);
  }
  return host;
}

// Node x GPU utilization heatmap on the sequential ramp; hatched where unobserved.
function renderHeatmap(rows, spanS, time, fmtAt) {
  const at = fmtAt || (v => fmtRel(v, spanS));
  const wrap = el("div", "heat");
  const head = el("div", "heat-head");
  head.appendChild(el("h3", "section-title", "GPU Utilization by Device"));
  const key = el("span", "ramp-key");
  key.appendChild(document.createTextNode("0%"));
  for (let i = 0; i < 7; i++) key.appendChild(el("span", "heat-cell ramp-" + i));
  key.appendChild(document.createTextNode("100%"));
  key.appendChild(el("span", "heat-cell heat-null key-gap"));
  key.appendChild(document.createTextNode("not observed"));
  head.appendChild(key);
  wrap.appendChild(head);
  const grid = el("div", "heat-grid");
  grid.appendChild(el("div", "heat-colhead", "Node · GPU"));
  grid.appendChild(el("div", "heat-spacer"));
  const statHead = el("div", "heat-colhead heat-stathead");
  const meanHead = el("span", "has-tip", "mean (active)");
  meanHead.title = "from first sustained activity to last activity, planned-idle phases excluded";
  statHead.appendChild(meanHead);
  statHead.appendChild(document.createTextNode(" · p95"));
  grid.appendChild(statHead);
  const pct0 = v => v == null ? ND : (v.toFixed(0) + "%");
  for (const row of rows) {
    grid.appendChild(el("div", "heat-label", row.label));
    // A MIG-enabled board is sampled, but NVML reports no utilization for
    // it: its row stays hatched (not observed) and a badge says why.
    const migSilent = row.mig_board === true && row.buckets.every(v => v == null);
    const migNote = row.mig_board !== true ? null
      : ((migSilent ? "MIG-enabled board: NVML reports no utilization; memory and power are included" : "MIG-enabled board")
        + (row.mig_slices ? " · " + row.mig_slices : ""));
    const track = el("div", "heat-row");
    track.setAttribute("role", "img");
    const n = row.buckets.length || 1;
    // The stretches without a reading, in words: what the hatching shows,
    // for readers who cannot see it (and in forced colors).
    const missing = [];
    row.buckets.forEach((v, i) => {
      if (v != null) return;
      const a = (spanS * i) / n, b = (spanS * (i + 1)) / n;
      const last = missing[missing.length - 1];
      if (last && Math.abs(last[1] - a) < 1e-6) last[1] = b; else missing.push([a, b]);
    });
    const missingText = migSilent ? "not reported for a MIG-enabled board"
      : (missing.length ? "not observed " + missing.map(m => at(m[0]) + "–" + at(m[1])).join(", ") : "observed throughout");
    track.setAttribute("aria-label", row.label + " utilization over time: mean while active " + pct0(row.mean_pct) + ", " + missingText);
    track.title = row.label + " · " + missingText;
    const strip = el("div", "heat-strip");
    row.buckets.forEach((v, i) => {
      const step = v == null ? -1 : Math.min(6, Math.max(0, Math.floor((v / 100) * 7)));
      const cell = el("span", step < 0 ? "heat-cell heat-null" : ("heat-cell ramp-" + step));
      cell.title = row.label + " · " + at((spanS * i) / n) + "–" + at((spanS * (i + 1)) / n) + " · " + (v == null ? (migSilent ? "not observed (MIG-enabled board)" : "not observed") : v.toFixed(0) + "%");
      strip.appendChild(cell);
    });
    track.appendChild(time.strip(strip));
    grid.appendChild(track);
    const stat = el("div", "heat-stat", pct0(row.mean_pct) + " · " + pct0(row.p95_pct));
    if (row.lagging) stat.appendChild(el("span", "pill pill-warn", "▲ lagging"));
    if (migNote) {
      const mig = el("span", "pill pill-neutral pill-tip", "MIG");
      mig.title = migNote;
      stat.appendChild(mig);
    }
    grid.appendChild(stat);
  }
  grid.appendChild(el("div", "heat-spacer"));
  grid.appendChild(time.axis());
  grid.appendChild(el("div", "heat-spacer"));
  wrap.appendChild(grid);
  return wrap;
}
