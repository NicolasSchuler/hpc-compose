// Interactive DOM, uPlot chart, and offline presentation layer for HTML reports.
// Runs in the same strict-mode IIFE scope immediately after `assets/ports.js`.

const GE = "≥";
// Plot gutters. They equal `--gutter-l` and `--gutter-r` of the stylesheet, so the
// phase ribbon, the event markers and the state strip line up with the charts.
// The wide right padding keeps a centered HH:MM:SS label at the end of the axis
// from being clipped; on a narrow page the time axis has a single short line.
const NARROW_PAGE_PX = 600;
function isNarrowPage() {
  return typeof window !== "undefined" && window.innerWidth < NARROW_PAGE_PX;
}
const yGutter = () => isNarrowPage() ? 36 : 60;
const plotPadRight = () => isNarrowPage() ? 20 : 36;
const SVG_NS = "http://www.w3.org/2000/svg";
const SERIES_DASHES = [[], [6, 3], [2, 2], [8, 3, 2, 3], [4, 4], [10, 4]];
const NUMBER_WORDS = ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"];
const FILE_KIND_LABELS = { bundle: "Artifact bundles", artifact: "Artifacts", log: "Logs", telemetry: "Telemetry", script: "Batch script" };

function fmtNum(v, unit, digits) {
  if (v == null || !isFinite(v)) return ND;
  return v.toFixed(digits == null ? 1 : digits) + (unit ? " " + unit : "");
}

// The precise reading of a duration, to the second: 45s, 1m 05s, 2h 29m 35s.
function fmtHms(s) {
  if (s == null || !isFinite(s) || s < 0) return ND;
  const t = Math.round(s);
  if (t < 3600) return fmtDur(t);
  return Math.floor(t / 3600) + "h " + pad2(Math.floor((t % 3600) / 60)) + "m " + pad2(t % 60) + "s";
}

function fmtSecs(s) {
  if (s == null || !isFinite(s)) return ND;
  return (Math.abs(s - Math.round(s)) < 1e-9 ? String(Math.round(s)) : s.toFixed(1)) + "s";
}

function fmtBytes(n) {
  if (n == null || !isFinite(n)) return ND;
  if (n < 1024) return n + " B";
  const units = ["KiB", "MiB", "GiB", "TiB"];
  let v = n / 1024;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return (v >= 100 ? v.toFixed(0) : v.toFixed(1)) + " " + units[i];
}

function fmtSigned(v, digits, unit) {
  if (v == null || !isFinite(v)) return ND;
  const mag = Math.abs(v).toFixed(digits);
  const sign = Number(mag) === 0 ? "" : (v > 0 ? "+" : "−");
  return sign + mag + (unit || "");
}

function maxOf(values, floor) {
  let m = floor;
  for (const v of values) {
    if (v != null && isFinite(v) && v > m) m = v;
  }
  return m;
}

function truncate(s, n) {
  const text = String(s == null ? "" : s);
  return text.length > n ? text.slice(0, n - 1) + "…" : text;
}

function el(tag, cls, text) {
  const n = document.createElement(tag);
  if (cls) n.className = cls;
  if (text != null) n.textContent = String(text);
  return n;
}

// A table in its own horizontal scroll box, so a wide table never breaks its
// headers inside a name to fit.
function tableWrap(table) {
  const n = el("div", "table-wrap");
  n.appendChild(table);
  return n;
}

// A header row; a column whose cells are numbers is right-aligned like them.
function headRow(columns) {
  const tr = el("tr");
  for (const c of columns) {
    const [label, numeric] = Array.isArray(c) ? c : [c, false];
    tr.appendChild(el("th", numeric ? "num" : null, label));
  }
  return tr;
}

// A button that copies one command. Its accessible name is what it shows.
function copyCommandButton(label, command) {
  const b = el("button", "qcmd");
  b.type = "button";
  b.title = command;
  b.setAttribute("aria-label", label + " Copy " + command);
  const h = el("span", "qcmd-head");
  h.appendChild(el("span", null, label));
  const copyLbl = el("span", "qcmd-copy", "Copy");
  h.appendChild(copyLbl);
  b.appendChild(h);
  b.appendChild(el("code", null, command));
  b.addEventListener("click", () => copyText(command, copyLbl));
  return b;
}

// Heading of the metrics an application reported about itself; the same on
// the timeline and on a card of its own.
function appMetricsHeading() {
  const n = el("div", "app-heading");
  n.appendChild(el("h2", null, "Application metrics"));
  n.appendChild(makeProvenancePill("app_reported"));
  return n;
}

// A path that wraps after a slash where it can, and inside a name only when
// one name is wider than its cell. The break marks add nothing to copied text.
function pathEl(cls, path) {
  const n = el("span", cls);
  const parts = String(path).split("/");
  parts.forEach((part, i) => {
    const last = i === parts.length - 1;
    n.appendChild(document.createTextNode(last ? part : part + "/"));
    if (!last) n.appendChild(document.createElement("wbr"));
  });
  return n;
}

function svgEl(tag, attrs, cls) {
  const n = document.createElementNS(SVG_NS, tag);
  if (attrs) {
    for (const k of Object.keys(attrs)) n.setAttribute(k, String(attrs[k]));
  }
  if (cls) n.setAttribute("class", cls);
  return n;
}

function svgText(x, y, text, cls, anchor) {
  const t = svgEl("text", { x: x, y: y }, cls);
  if (anchor) t.setAttribute("text-anchor", anchor);
  t.textContent = text;
  return t;
}

function addTooltip(node, text) {
  const t = svgEl("title");
  t.textContent = text;
  node.appendChild(t);
  return node;
}

function fallbackCopy(text) {
  const ta = document.createElement("textarea");
  ta.value = text;
  ta.setAttribute("readonly", "");
  ta.className = "sr-only";
  document.body.appendChild(ta);
  ta.select();
  let ok = false;
  try { ok = document.execCommand("copy"); } catch (e) { ok = false; }
  ta.remove();
  return ok;
}

function copyText(text, labelEl) {
  const done = ok => {
    if (!labelEl) return;
    const original = labelEl.getAttribute("data-label") || labelEl.textContent;
    labelEl.setAttribute("data-label", original);
    labelEl.textContent = ok ? "Copied" : "Copy failed";
    setTimeout(() => { labelEl.textContent = original; }, 1600);
  };
  if (typeof navigator !== "undefined" && navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(text).then(() => done(true), () => done(fallbackCopy(text)));
  } else {
    done(fallbackCopy(text));
  }
}

// Where the time span [start, end] sits inside the visible window [lo, hi],
// in percent of the window width; null when none of it is visible. A span of
// no length (a marker) is visible on both edges of the window.
function spanInWindow(start, end, lo, hi) {
  const width = hi - lo;
  if (!(width > 0) || !(end >= start)) return null;
  const a = Math.max(start, lo), b = Math.min(end, hi);
  if (b < a || (b === a && end > start)) return null;
  return { left: ((a - lo) / width) * 100, width: ((b - a) / width) * 100, cutStart: start < lo, cutEnd: end > hi };
}

// ---- Multi-run comparison: what one selection of runs shows ----

// `cmd` with the job list of its `--jobs` option replaced by `ids`; null
// when it has none.
function withJobs(cmd, ids) {
  const at = cmd.indexOf(" --jobs ");
  if (at < 0) return null;
  const start = at + 8;
  let end;
  if (cmd[start] === "'") {
    let i = start + 1;
    while (i < cmd.length) {
      if (cmd.startsWith("'\\''", i)) {
        i += 4;
      } else if (cmd.startsWith("'\"'\"'", i)) {
        i += 5;
      } else if (cmd[i] === "'") {
        end = i + 1;
        break;
      } else {
        i += 1;
      }
    }
    if (end == null) return null;
  } else {
    end = cmd.indexOf(" ", start);
    if (end < 0) end = cmd.length;
  }
  const list = ids.join(",");
  return cmd.slice(0, start) + (/^[A-Za-z0-9\/._:,-]+$/.test(list) ? list : shellQuote(list)) + cmd.slice(end);
}

// An annotation written by a tool or a model rather than by a person.
function isGeneratedAnnotation(rec) {
  return rec.provenance === "inferred"
    || rec.kind === "triage"
    || rec.kind === "draft_spec"
    || !!rec.model_id
    || (rec.tool_calls || []).length > 0;
}

if (typeof globalThis !== "undefined") {
  globalThis.__hpcSpanInWindow = spanInWindow;
  globalThis.__hpcSummaryText = summaryText;
  globalThis.__hpcAxisScale = axisScale;
  globalThis.__hpcAnchorMissingReason = anchorMissingReason;
  globalThis.__hpcWithJobs = withJobs;
  globalThis.__hpcIsGeneratedAnnotation = isGeneratedAnnotation;
}

let payload = {};
const activeCharts = [];
// Where the payload's design tokens hold the colour of a CSS custom property.
const TOKEN_PATHS = {
  "--surface-base": p => p.neutrals.surface_base,
  "--surface-card": p => p.neutrals.surface_card,
  "--surface-inset": p => p.neutrals.surface_inset,
  "--border-hairline": p => p.neutrals.border_hairline,
  "--border-control": p => p.neutrals.border_control,
  "--text-primary": p => p.neutrals.text_primary,
  "--text-secondary": p => p.neutrals.text_secondary,
  "--text-muted": p => p.neutrals.text_muted,
  "--tel-useful": p => p.telemetry.useful_compute,
  "--tel-declared-idle": p => p.telemetry.declared_idle,
  "--tel-undeclared-idle": p => p.telemetry.undeclared_idle,
  "--tel-unobserved-bg": p => p.telemetry.not_observed_bg,
  "--tel-unobserved-hatch": p => p.telemetry.not_observed_hatch,
  "--tel-power": p => p.telemetry.power_energy
};
// The colour a design token has in the active theme, from the payload.
function tokenColor(name) {
  const tokens = payload.tokens;
  if (!tokens) return "";
  const theme = isDarkActive() ? "dark" : "light";
  const series = /^--series-(\d+)$/.exec(name);
  if (series) return ((tokens.comparison_series || [])[Number(series[1])] || {})[theme] || "";
  const read = TOKEN_PATHS[name];
  return read && tokens[theme] ? read(tokens[theme]) : "";
}
// The value of a CSS custom property; canvas drawing reads its colours here,
// so the charts and the stylesheet share one palette.
function css(name) {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim() || tokenColor(name);
}
function chartFont(px) {
  return px + "px " + (css("--font-mono") || "monospace");
}
function isDarkActive() {
  const t = document.documentElement.getAttribute("data-theme");
  if (t === "dark") return true;
  if (t === "light") return false;
  return typeof window !== "undefined" && window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches;
}
function withAlpha(hex, a) {
  const h = (hex || "").replace("#", "");
  if (h.length === 6) {
    const r = parseInt(h.slice(0, 2), 16);
    const g = parseInt(h.slice(2, 4), 16);
    const b = parseInt(h.slice(4, 6), 16);
    if (!isNaN(r) && !isNaN(g) && !isNaN(b)) return "rgba(" + r + "," + g + "," + b + "," + a + ")";
  }
  return hex || "transparent";
}
function topFade(colorVar, lightAlpha, darkAlpha) {
  return (u) => {
    const h = u.bbox && u.bbox.height;
    if (!isFinite(h) || h <= 0) return "transparent";
    const col = css(colorVar);
    const g = u.ctx.createLinearGradient(0, u.bbox.top, 0, u.bbox.top + h);
    g.addColorStop(0, withAlpha(col, isDarkActive() ? darkAlpha : lightAlpha));
    g.addColorStop(1, withAlpha(col, 0.0));
    return g;
  };
}
function fmtAxisVal(v, suffix) {
  if (v == null || !isFinite(v)) return "";
  const abs = Math.abs(v);
  let s;
  if (abs === 0) s = "0";
  else if (abs >= 100 || Math.abs(v - Math.round(v)) < 1e-6) s = String(Math.round(v));
  else s = v.toFixed(1);
  return suffix ? (s + suffix) : s;
}
function dprOf() {
  return (typeof window !== "undefined" && window.devicePixelRatio) || 1;
}
// Tick positions on whole clock steps (5 s, 30 s, 5 min, ...) instead of decimal steps.
function timeSplits(u, axisIdx, min, max) {
  const cssWidth = (u.bbox && u.bbox.width) ? u.bbox.width / dprOf() : 600;
  let step = niceTimeStep(max - min, Math.max(2, Math.floor(cssWidth / 110)));
  // A narrow plot still gets two labels: a smaller step when the nice one
  // leaves only one.
  const count = s => Math.floor(max / s + 1e-9) - Math.ceil(min / s - 1e-9) + 1;
  for (let i = TIME_STEPS.indexOf(step) - 1; i >= 0 && count(step) < 2; i--) step = TIME_STEPS[i];
  const out = [];
  for (let t = Math.ceil(min / step) * step; t <= max + 1e-6; t += step) out.push(t);
  return out;
}
function makeXAxis(showLabels, labelFor, lines) {
  const ax = {
    stroke: () => css("--text-secondary"),
    grid: { show: false },
    ticks: { show: false },
    splits: timeSplits
  };
  if (!showLabels) {
    ax.size = 6;
    ax.gap = 0;
    ax.values = (u, vals) => vals.map(() => "");
    return ax;
  }
  ax.size = lines === 2 ? 46 : 32;
  ax.gap = 10;
  ax.font = chartFont(11);
  ax.values = (u, vals) => vals.map(v => v == null ? "" : labelFor(v));
  return ax;
}
function makeYAxis(suffix, splits) {
  const ax = {
    size: yGutter,
    gap: isNarrowPage() ? 4 : 8,
    stroke: () => css("--text-secondary"),
    grid: { stroke: () => css("--border-hairline"), width: 1 },
    ticks: { show: false },
    font: chartFont(isNarrowPage() ? 10 : 11),
    values: (u, vals) => vals.map(v => fmtAxisVal(v, suffix))
  };
  if (splits) ax.splits = () => splits;
  return ax;
}
function rethemeCharts() {
  for (const item of activeCharts) {
    item.chart.redraw(true);
  }
}
function cardPlotWidth(card) {
  let inner = 860;
  if (card && card.clientWidth) {
    const cs = typeof getComputedStyle === "function" ? getComputedStyle(card) : null;
    const pad = cs ? ((parseFloat(cs.paddingLeft) || 0) + (parseFloat(cs.paddingRight) || 0)) : 40;
    inner = card.clientWidth - pad;
  }
  // Narrow enough for a 320 px screen, so no chart scrolls inside its card.
  return Math.max(200, Math.min(1160, Math.floor(inner)));
}
function resizeCharts() {
  for (const item of activeCharts) {
    const w = cardPlotWidth(item.host);
    if (item.syncEl) item.syncEl.style.width = w + "px";
    item.chart.setSize({ width: w, height: item.height });
  }
}

// Shows or hides a panel that sits below the fold. The revealed panel is
// brought into view and focused, and the button names what the next press
// does.
function bindPanelToggle(btn, panel, hiddenClass, showLabel, hideLabel) {
  if (!btn || !panel) return;
  panel.tabIndex = -1;
  btn.addEventListener("click", e => {
    const hidden = panel.classList.toggle(hiddenClass);
    btn.setAttribute("aria-pressed", String(!hidden));
    btn.textContent = hidden ? showLabel : hideLabel;
    if (!hidden) {
      panel.scrollIntoView({ behavior: "auto", block: "start" });
      focusFromAction(panel, e);
    }
  });
}
// Opens the paper figure in a modal dialog; Esc, its Close button and a click
// beside it close it. Printing needs it closed: an open one covers the page.
function bindFigureDialog() {
  const btn = document.getElementById("hpc-toggle-preview");
  const dialog = document.getElementById("hpc-print-figure");
  if (!btn || !dialog || !dialog.showModal) return;
  btn.addEventListener("click", () => dialog.showModal());
  const close = document.getElementById("hpc-figure-close");
  if (close) close.addEventListener("click", () => dialog.close());
  dialog.addEventListener("click", e => { if (e.target === dialog) dialog.close(); });
  if (typeof window !== "undefined") window.addEventListener("beforeprint", () => { if (dialog.open) dialog.close(); });
}
// Moves focus to `node` after the click `e` on a control: without a focus
// ring after a pointer click, with one after a click from the keyboard
// (which reports no click count).
function focusFromAction(node, e) {
  if (e.detail > 0) focusAfterPointer(node);
  else node.focus({ preventScroll: true });
}
// Moves focus to `node` after a pointer action without drawing the focus
// ring: the pointer already shows where the user is. The mark goes when the
// node loses focus, so focus that reaches it by keyboard draws the ring.
function focusAfterPointer(node) {
  node.classList.add("pointer-focus");
  node.addEventListener("blur", () => node.classList.remove("pointer-focus"), { once: true });
  node.focus({ preventScroll: true });
}

// Serializes an embedded `<svg>` from `#hpc-svg-host` without duplicating the
// figure inside the JSON payload (PERF-07).
function embeddedPaperSvg(selector) {
  if (typeof document === "undefined") return "";
  const host = document.getElementById("hpc-svg-host");
  if (!host) return "";
  const svgEl = host.querySelector(selector ? (selector + " svg") : "svg");
  if (!svgEl || typeof XMLSerializer === "undefined") return "";
  return new XMLSerializer().serializeToString(svgEl);
}

// The figure the export button saves and its file name; the comparison page
// names its scope and width.
let exportFigure = () => ({
  svg: payload.paper_svg || embeddedPaperSvg(null),
  name: payload.mode === "comparison" ? "hpc-compose-comparison.svg" : ("hpc-compose-job-" + payload.model.job_id + ".svg")
});

// 45-degree hatch for a stretch nobody observed; `sparse` is the wider,
// lighter hatch of a stretch only some nodes reported.
function makeHatchPattern(ctx, sparse) {
  const r = dprOf();
  const pitch = sparse ? 11 : 6;
  const p = Math.max(pitch, Math.round(pitch * r));
  const c = document.createElement("canvas");
  c.width = p; c.height = p;
  const g = c.getContext("2d");
  if (!sparse) {
    g.fillStyle = withAlpha(css("--tel-unobserved-bg"), isDarkActive() ? 0.45 : 0.65);
    g.fillRect(0, 0, p, p);
  }
  g.fillStyle = withAlpha(css("--tel-unobserved-hatch"), isDarkActive() ? 0.35 : 0.42);
  g.fillRect((p - r) / 2, 0, Math.max(1, sparse ? 1.5 * r : r), p);
  const pat = ctx.createPattern(c, "repeat");
  if (pat && typeof DOMMatrix !== "undefined" && pat.setTransform) {
    pat.setTransform(new DOMMatrix().rotate(45));
  }
  return pat;
}

function niceMax(val) {
  if (!isFinite(val) || val <= 0) return 10;
  const exp = Math.pow(10, Math.floor(Math.log10(val)));
  const n = val / exp;
  const f = n <= 1.2 ? 1.2 : (n <= 1.5 ? 1.5 : (n <= 2 ? 2 : (n <= 2.5 ? 2.5 : (n <= 3 ? 3 : (n <= 4 ? 4 : (n <= 5 ? 5 : (n <= 6 ? 6 : (n <= 8 ? 8 : 10))))))));
  return f * exp;
}

function niceTicks(lo, hi, count) {
  const raw = Math.max(hi - lo, 1e-9) / Math.max(1, count);
  const mag = Math.pow(10, Math.floor(Math.log10(raw)));
  const norm = raw / mag;
  const step = (norm <= 1 ? 1 : (norm <= 2 ? 2 : (norm <= 2.5 ? 2.5 : (norm <= 5 ? 5 : 10)))) * mag;
  const ticks = [];
  for (let t = Math.ceil(lo / step - 1e-9) * step; t <= hi + step * 1e-9; t += step) ticks.push(Math.round(t / step) * step);
  return { ticks, step };
}

function fillVerdict(host, tone, glyph, headline, detail, reasons) {
  host.classList.remove("hidden");
  host.classList.add("verdict-" + tone);
  const toneGlyph = { ok: "glyph-ok", warn: "glyph-warn", err: "glyph-err", neutral: "glyph-muted" };
  const g = el("span", "verdict-glyph " + (toneGlyph[tone] || "glyph-muted"), glyph);
  g.setAttribute("aria-hidden", "true");
  host.appendChild(g);
  const body = el("div", "verdict-body");
  body.appendChild(el("p", "verdict-text", headline));
  if (detail) body.appendChild(el("p", "verdict-detail", detail));
  if (reasons && reasons.length) {
    const ul = el("ul", "verdict-reasons");
    for (const r of reasons) ul.appendChild(el("li", null, r));
    body.appendChild(ul);
  }
  host.appendChild(body);
}

function appendSeparated(host, items) {
  items.forEach((item, i) => {
    if (i > 0) host.appendChild(el("span", "meta-sep", "·"));
    host.appendChild(item);
  });
}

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

// The files of the run in the inventory's order, one group per kind and per
// artifact bundle: [{ key, kind, name, rows, bytes, stated, expanded }].
function fileGroups(entries) {
  const groups = [];
  const byKey = new Map();
  const groupFor = (key, kind, name, expanded) => {
    let g = byKey.get(key);
    if (!g) {
      g = { key, kind, name, rows: [], bytes: 0, stated: null, expanded };
      byKey.set(key, g);
      groups.push(g);
    }
    return g;
  };
  for (const e of entries) {
    if (e.kind === "bundle") {
      // The bundle row states the size and the file count of the whole
      // bundle, listed or not ("<name> · 9 files" or "<name> · 5000+ files").
      const g = groupFor("bundle:" + e.bundle, "Artifacts", e.bundle || e.label, false);
      g.bytes = e.size_bytes || 0;
      const count = /· (\d+)(\+)? files?$/.exec(e.label || "");
      if (count) {
        g.stated = Number(count[1]);
        g.truncated = !!count[2];
      }
      g.path = e.relative_path;
    } else if (e.kind === "artifact") {
      const g = groupFor(e.bundle != null ? ("bundle:" + e.bundle) : "artifact", "Artifacts", e.bundle || "", false);
      g.rows.push(e);
      if (g.stated == null) g.bytes += e.size_bytes || 0;
    } else {
      const g = groupFor(e.kind, FILE_KIND_LABELS[e.kind] || e.kind, "", e.kind === "log");
      g.rows.push(e);
      g.bytes += e.size_bytes || 0;
    }
  }
  return groups;
}

// Neutral pill counting the error and warning lines of one log: the glyphs
// carry the severity, the text stays neutral.
function logFindingsPill(entry, onOpen) {
  const errors = entry.error_lines || 0, warnings = entry.warning_lines || 0;
  const pill = el(onOpen ? "button" : "span", "pill pill-neutral" + (onOpen ? " pill-btn" : ""));
  if (onOpen) {
    pill.type = "button";
    pill.title = "Show these lines";
    pill.addEventListener("click", onOpen);
  }
  const part = (glyph, cls, text) => {
    const g = el("span", cls, glyph);
    g.setAttribute("aria-hidden", "true");
    pill.appendChild(g);
    pill.appendChild(document.createTextNode(text));
  };
  if (errors > 0) part("✗", "glyph-err", plural(errors, "error", "errors"));
  if (errors > 0 && warnings > 0) pill.appendChild(el("span", "pill-sep", "·"));
  if (warnings > 0) part("▲", "glyph-warn", plural(warnings, "warning", "warnings"));
  return pill;
}

function makeFoldCard(titleText, ariaLabel, openByDefault) {
  const card = el("section", "card card-fold");
  card.setAttribute("aria-label", ariaLabel || titleText);
  const det = el("details", "card-details");
  if (openByDefault) det.open = true;
  const sum = el("summary");
  const titleEl = el("span", "fold-title");
  titleEl.setAttribute("role", "heading");
  titleEl.setAttribute("aria-level", "2");
  const caret = el("span", "fold-caret", "▶");
  caret.setAttribute("aria-hidden", "true");
  titleEl.appendChild(caret);
  titleEl.appendChild(document.createTextNode(titleText));
  sum.appendChild(titleEl);
  const tools = el("span", "card-tools");
  sum.appendChild(tools);
  det.appendChild(sum);
  const body = el("div", "card-details-body");
  det.appendChild(body);
  card.appendChild(det);
  return { card, details: det, summary: sum, tools, body };
}

function shortDigest(hex, n) {
  if (!hex) return ND;
  const s = String(hex);
  return s.length > (n || 12) ? s.slice(0, n || 12) : s;
}

function shortImageRef(ref) {
  if (!ref) return ND;
  const s = String(ref);
  const idx = s.indexOf("@sha256:");
  if (idx >= 0 && s.length > idx + 20) {
    return s.slice(0, idx + 20) + "…";
  }
  return s;
}

function makeCustodyReceiptBadge(receipt, roleLabel) {
  if (!receipt) {
    return el("span", "pill pill-neutral", (roleLabel ? roleLabel + ": " : "") + "Unverified");
  }
  const backend = String(receipt.backend || "verified").replace(/_/g, " ");
  const principal = receipt.principal || receipt.key_fingerprint || "";
  const txt = "Recorded at prepare: verified (" + backend + (principal ? ", " + principal : "") + ")";
  const p = el("span", "pill pill-auth", txt);
  p.title = "Prepare-time container verification receipt (fingerprint " + (receipt.key_fingerprint || ND) + ", namespace " + (receipt.namespace || ND) + ").";
  return p;
}

function appendCustodyBody(container, custody) {
  const anchors = [];
  if (custody.git_sha) {
    anchors.push({
      k: "Git commit",
      v: shortDigest(custody.git_sha, 12) + (custody.git_branch ? " (" + custody.git_branch + ")" : ""),
      title: custody.git_sha,
      pill: custody.git_dirty ? { cls: "pill pill-warn", text: "dirty" } : null
    });
  }
  if (custody.source_content_hash) {
    anchors.push({ k: "Source snapshot", v: "sha256:" + shortDigest(custody.source_content_hash, 12), title: custody.source_content_hash });
  }
  if (custody.script_sha256) {
    anchors.push({ k: "Rendered script", v: "sha256:" + shortDigest(custody.script_sha256, 12), title: custody.script_sha256 });
  }
  if (custody.effective_config_sha256) {
    anchors.push({ k: "Effective config", v: "sha256:" + shortDigest(custody.effective_config_sha256, 12), title: custody.effective_config_sha256 });
  }
  if (anchors.length > 0) {
    const grid = el("div", "custody-anchors");
    for (const a of anchors) {
      const box = el("div", "custody-anchor");
      box.appendChild(el("span", "custody-anchor-k", a.k));
      const val = el("div", "custody-anchor-v");
      const code = el("span", null, a.v);
      if (a.title) code.title = a.title;
      val.appendChild(code);
      if (a.pill) val.appendChild(el("span", a.pill.cls, a.pill.text));
      box.appendChild(val);
      grid.appendChild(box);
    }
    container.appendChild(grid);
  }

  const svcs = custody.services || [];
  if (svcs.length > 0) {
    const list = el("div", "custody-services");
    for (const svc of svcs) {
      const row = el("div", "custody-svc");
      const head = el("div", "custody-svc-head");
      head.appendChild(el("span", null, svc.service));
      if (svc.wrap_label) {
        const wp = el("span", "pill pill-warn mono", "wrap: " + svc.wrap_label + (svc.wrap_argv_sha256 ? " · " + shortDigest(svc.wrap_argv_sha256, 10) : ""));
        if (svc.wrap_argv_sha256) wp.title = "Profiler/command wrapper argv SHA-256: " + svc.wrap_argv_sha256;
        head.appendChild(wp);
      }
      row.appendChild(head);

      const chain = el("div", "custody-chain");
      const pushStep = (label, fullTitle) => {
        if (chain.childNodes.length > 0) {
          const arrow = el("span", "custody-arrow");
          arrow.setAttribute("aria-hidden", "true");
          chain.appendChild(arrow);
        }
        // An image reference may break before its digest, never inside a name.
        const st = el("span", "custody-step");
        const at = label.indexOf("@");
        st.appendChild(document.createTextNode(at > 0 ? label.slice(0, at) : label));
        if (at > 0) {
          st.appendChild(document.createElement("wbr"));
          st.appendChild(document.createTextNode(label.slice(at)));
        }
        if (fullTitle) st.title = fullTitle;
        chain.appendChild(st);
      };
      if (svc.image_ref) pushStep(shortImageRef(svc.image_ref), svc.image_ref);
      if (svc.registry_digest) pushStep("oci " + shortDigest(svc.registry_digest, 19), svc.registry_digest);
      if (svc.base_artifact_sha256) {
        pushStep("base sha256:" + shortDigest(svc.base_artifact_sha256, 12), svc.base_artifact_sha256);
      }
      if (svc.base_verification) {
        chain.appendChild(makeCustodyReceiptBadge(svc.base_verification, "base"));
      }
      if (svc.prepare_recipe_sha256) {
        pushStep("prepare recipe:" + shortDigest(svc.prepare_recipe_sha256, 12), svc.prepare_recipe_sha256);
      }
      if (svc.artifact_sha256) {
        pushStep("runtime sha256:" + shortDigest(svc.artifact_sha256, 12), svc.artifact_sha256);
      }
      if (svc.runtime_verification) {
        chain.appendChild(makeCustodyReceiptBadge(svc.runtime_verification, "runtime"));
      } else if (!svc.base_verification && (svc.image_ref || svc.artifact_sha256)) {
        chain.appendChild(makeCustodyReceiptBadge(null, null));
      }
      row.appendChild(chain);
      list.appendChild(row);
    }
    container.appendChild(list);
  }
}

function appendExternalVerifyCallout(container, archiveLabel, embeddedInBundle) {
  const hasConcreteArchive = Boolean(archiveLabel && archiveLabel !== ARCHIVE_ROOT_PLACEHOLDER);
  const bundleDisplay = hasConcreteArchive ? archiveLabel : "<bundle-dir-or-tarball>";
  const bundleArg = hasConcreteArchive ? shellQuote(archiveLabel) : "<bundle-dir-or-tarball>";
  const callout = el("div", "custody-callout");
  const head = el("div", "custody-callout-head");
  head.appendChild(el("span", "pill pill-neutral", embeddedInBundle ? "Sealed inside bundle" : "Generated from archive"));
  head.appendChild(el("strong", null, "Verify detached signatures externally via CLI"));
  callout.appendChild(head);
  callout.appendChild(el("p", "custody-callout-note",
    embeddedInBundle
      ? "This offline HTML file lives inside the sealed bundle and intentionally never claims self-verified signature status. Run either command outside the browser against your trusted public key or allowed_signers file:"
      : ("Generated from the sealed bundle " + bundleDisplay + "; verify the bundle with either command outside the browser against your trusted public key or allowed_signers file:")));
  const bar = el("div", "cmd-list");
  const cmds = [
    ["Verify bundle (hpc-compose)", "hpc-compose jobs export --verify " + bundleArg + " --verify-key <pubkey.pub>"],
    ["Verify SHA256SUMS (OpenSSH)", "ssh-keygen -Y verify -f allowed_signers -I <principal> -n hpc-compose:bundle:v1 -s SIGNATURES/<author>.sshsig < SHA256SUMS"]
  ];
  for (const [label, command] of cmds) bar.appendChild(copyCommandButton(label, command));
  callout.appendChild(bar);
  container.appendChild(callout);
}

function renderChainOfCustody(model) {
  const custody = model.chain_of_custody;
  if (!custody) return null;
  const embedded = model.embedded_in_bundle === true;
  const svcs = custody.services || [];
  const verifiedCount = svcs.filter(s => s.base_verification || s.runtime_verification).length;
  const wrappedCount = svcs.filter(s => s.wrap_label).length;
  const fold = makeFoldCard("Provenance & Chain of Custody", "Provenance and chain of custody", true);
  fold.tools.appendChild(el("span", "pill pill-neutral", embedded ? "Sealed inside bundle · verify externally" : "External verification via CLI"));
  if (verifiedCount > 0) {
    fold.tools.appendChild(el("span", "pill pill-auth", verifiedCount + "/" + svcs.length + " container receipt" + (verifiedCount === 1 ? "" : "s")));
  }
  if (wrappedCount > 0) {
    fold.tools.appendChild(el("span", "pill pill-warn", wrappedCount + " profiler wrap" + (wrappedCount === 1 ? "" : "s")));
  }
  appendCustodyBody(fold.body, custody);
  appendExternalVerifyCallout(fold.body, model.archive_label, embedded);
  return fold.card;
}

function renderComparisonChainOfCustody(model, embeddedInBundle) {
  const withCustody = (model.runs || []).filter(r => r && r.chain_of_custody);
  if (withCustody.length === 0) return null;
  const embedded = embeddedInBundle === true;
  const fold = makeFoldCard("Provenance & Chain of Custody", "Provenance and chain of custody", false);
  fold.tools.appendChild(el("span", "pill pill-neutral", embedded ? "Sealed inside bundle · verify externally" : "External verification via CLI"));
  fold.tools.appendChild(el("span", "pill pill-neutral", plural(withCustody.length, "run", "runs")));
  for (const r of withCustody) {
    const blk = el("div", "custody-run-block");
    blk.appendChild(el("h4", "custody-run-title", "Job " + r.job_id + (r.display_name && r.display_name !== ("Job " + r.job_id) ? " · " + r.display_name : "")));
    appendCustodyBody(blk, r.chain_of_custody);
    fold.body.appendChild(blk);
  }
  appendExternalVerifyCallout(fold.body, model.archive_label, embedded);
  return fold.card;
}

function renderFiles(model, openByDefault) {
  const inv = model.files_inventory || {};
  const entries = inv.entries || [];
  const quick = inv.quick_commands || [];
  const findings = model.log_findings || [];
  const fold = makeFoldCard("Files, Logs & Commands", "Files and commands", !!openByDefault);
  const card = fold.card;
  const outerDet = fold.details;
  const body = fold.body;
  const groups = fileGroups(entries);
  // A lone group has nothing to make room for.
  if (groups.length === 1) groups[0].expanded = true;
  // Artifact files the inventory left out and no bundle row accounts for.
  const unlistedInGroups = groups.reduce((a, g) => a + Math.max(0, (g.stated || 0) - g.rows.length), 0);
  const unlistedElsewhere = Math.max(0, (inv.omitted_artifact_files || 0) - unlistedInGroups);
  const fileCount = groups.reduce((a, g) => a + Math.max(g.rows.length, g.stated || 0), 0) + unlistedElsewhere;
  const total = groups.reduce((a, g) => a + g.bytes, 0);
  const totalLogFindings = findings.reduce((a, f) => a + (f.error_lines || 0) + (f.warning_lines || 0), 0);
  if (totalLogFindings > 0) {
    const hasErr = findings.some(f => (f.error_lines || 0) > 0);
    fold.tools.appendChild(el("span", hasErr ? "pill pill-err" : "pill pill-warn", plural(totalLogFindings, "log warning or error", "log warnings & errors")));
  }
  fold.tools.appendChild(el("span", "pill pill-neutral", plural(fileCount, "file", "files") + " · " + fmtBytes(total)));
  if (quick.length) {
    const bar = el("div", "quick-bar");
    for (const [label, command] of quick) bar.appendChild(copyCommandButton(label, command));
    body.appendChild(bar);
    // Where the commands work: they name the run through the project or the
    // archive directory they were made for, so say which.
    const note = el("p", "quick-note");
    if (model.live === true) {
      note.appendChild(document.createTextNode("Run these from the project directory the job was submitted from"));
      if (model.compose_file_name) {
        note.appendChild(document.createTextNode(" (compose file "));
        note.appendChild(el("code", null, model.compose_file_name));
        note.appendChild(document.createTextNode(")"));
      }
      note.appendChild(document.createTextNode(": they find the job through its project."));
    } else if (model.archive_label === ARCHIVE_ROOT_PLACEHOLDER) {
      // An archive reached by an absolute directory is named by a placeholder
      // in every command of the report.
      note.appendChild(el("code", null, ARCHIVE_ROOT_PLACEHOLDER));
      note.appendChild(document.createTextNode(" in these commands stands for the directory of this archive."));
    } else {
      note.appendChild(document.createTextNode("Run these from the directory that contains "));
      note.appendChild(el("code", null, model.archive_label));
      note.appendChild(document.createTextNode(" (the extracted bundle root)."));
    }
    body.appendChild(note);
  }
  // A sealed archive without logs never gains any: say so instead of
  // offering a command that would print nothing.
  if (model.live !== true && !entries.some(e => e.kind === "log")) {
    const note = el("p", "quick-note");
    note.appendChild(document.createTextNode("Logs were left out of this archive, so no log command is offered. Whoever exported it can include them after review with "));
    note.appendChild(el("code", null, "jobs export --include-logs"));
    note.appendChild(document.createTextNode("."));
    body.appendChild(note);
  }

  // Warning and error lines per log; opened from the pill of a log row.
  const findingsDet = el("details", "excerpts");
  const findingBlocks = new Map();
  // The lines of the log are brought into view and marked for a moment with
  // a bar at their left edge: a mark, not an outline that reads as focus.
  let jumpTimer = null;
  const openFindings = label => {
    outerDet.open = true;
    findingsDet.open = true;
    const block = findingBlocks.get(label);
    if (!block) return;
    findingBlocks.forEach(b => b.classList.remove("jump-hit"));
    block.classList.add("jump-hit");
    block.scrollIntoView({ behavior: "auto", block: "center" });
    if (jumpTimer != null) clearTimeout(jumpTimer);
    jumpTimer = setTimeout(() => block.classList.remove("jump-hit"), 2400);
  };

  if (entries.length) {
    const tbl = el("table", "files-table");
    tbl.setAttribute("aria-label", "Produced files");
    const thead = el("thead");
    const hr = el("tr");
    // Fixed column widths: collapsing a group must not move the columns.
    for (const [h, cls] of [["File", null], ["Size", "col-size num"], ["SHA-256", "col-sha"], ["Notes", "col-notes"], ["Command", "col-cmd"]]) hr.appendChild(el("th", cls, h));
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = el("tbody");
    const toggles = [];
    for (const g of groups) {
      const count = Math.max(g.rows.length, g.stated || 0);
      const unlisted = count - g.rows.length;
      const gr = el("tr", "group-row");
      const gtd = el("td");
      gtd.colSpan = 5;
      const toggle = el("button", "group-toggle");
      toggle.type = "button";
      const caret = el("span", "caret", "▶");
      caret.setAttribute("aria-hidden", "true");
      toggle.appendChild(caret);
      toggle.appendChild(el("span", null, g.kind));
      const meta = el("span", "group-meta");
      if (g.name) {
        meta.appendChild(el("b", null, g.name));
        meta.appendChild(document.createTextNode(" · "));
      }
      meta.appendChild(document.createTextNode((g.truncated ? (count + "+ files") : plural(count, "file", "files")) + " · " + fmtBytes(g.bytes)));
      toggle.appendChild(meta);
      gtd.appendChild(toggle);
      gr.appendChild(gtd);
      tbody.appendChild(gr);
      const rows = [];
      for (const e of g.rows) {
        const tr = el("tr");
        const tdFile = el("td");
        const fileCell = el("div", "file-cell");
        fileCell.appendChild(el("span", "file-label", e.label));
        fileCell.appendChild(pathEl("file-path", e.relative_path));
        tdFile.appendChild(fileCell);
        tr.appendChild(tdFile);
        tr.appendChild(el("td", "num", e.size_bytes == null ? ND : fmtBytes(e.size_bytes)));
        const tdSha = el("td", "mono", e.sha256 ? e.sha256.slice(0, 12) : ND);
        if (e.sha256) tdSha.title = e.sha256;
        tr.appendChild(tdSha);
        const tdNote = el("td");
        if ((e.error_lines || 0) > 0 || (e.warning_lines || 0) > 0) {
          const listed = e.kind === "log" && findings.some(f => f.label === e.label);
          tdNote.appendChild(logFindingsPill(e, listed ? () => openFindings(e.label) : null));
        } else if (e.error_lines === 0) {
          tdNote.appendChild(el("span", "muted", e.warning_lines === 0 ? "no warnings or errors" : "no error lines"));
        }
        tr.appendChild(tdNote);
        const tdCopy = el("td", "copy-cell");
        const what = e.cli_command || e.relative_path;
        const b = el("button", "btn btn-sm", e.cli_command ? "Copy command" : "Copy path");
        b.type = "button";
        b.title = what;
        b.addEventListener("click", () => copyText(what, b));
        tdCopy.appendChild(b);
        tr.appendChild(tdCopy);
        rows.push(tr);
      }
      if (unlisted > 0) {
        const tr = el("tr", "more-row");
        const td = el("td", null, "+" + unlisted + " more in " + (g.path || "the bundle") + " (not listed here)");
        td.colSpan = 5;
        tr.appendChild(td);
        rows.push(tr);
      }
      const setExpanded = on => {
        toggle.setAttribute("aria-expanded", String(on));
        for (const tr of rows) tr.classList.toggle("hidden", !on);
      };
      toggle.addEventListener("click", () => {
        setExpanded(toggle.getAttribute("aria-expanded") !== "true");
        syncExpandAll();
      });
      for (const tr of rows) tbody.appendChild(tr);
      setExpanded(g.expanded);
      toggles.push({ toggle, setExpanded });
    }
    if (unlistedElsewhere > 0) {
      const tr = el("tr", "more-row");
      const td = el("td", null, "+" + unlistedElsewhere + " more artifact " + (unlistedElsewhere === 1 ? "file" : "files") + " (not listed here)");
      td.colSpan = 5;
      tr.appendChild(td);
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    const expandAll = el("button", "btn btn-sm", "Expand all");
    expandAll.type = "button";
    const allExpanded = () => toggles.every(t => t.toggle.getAttribute("aria-expanded") === "true");
    function syncExpandAll() {
      const all = allExpanded();
      expandAll.textContent = all ? "Collapse all" : "Expand all";
      expandAll.setAttribute("aria-expanded", String(all));
    }
    expandAll.addEventListener("click", () => {
      const on = !allExpanded();
      for (const t of toggles) t.setExpanded(on);
      syncExpandAll();
    });
    syncExpandAll();
    const filesBar = el("div", "files-bar");
    filesBar.appendChild(expandAll);
    body.appendChild(filesBar);
    body.appendChild(tbl);
  } else {
    body.appendChild(el("p", "empty-note", "No produced files were found for this job."));
  }
  // A live report is rendered from a staged copy of the run without its
  // artifacts (they can be many gigabytes): say so instead of showing nothing.
  if (model.live === true && !entries.some(e => e.kind === "bundle" || e.kind === "artifact")) {
    const listed = quick.find(pair => pair[1].indexOf("hpc-compose artifacts ") === 0);
    const note = el("p", "files-note");
    note.appendChild(document.createTextNode("Artifacts are not listed in a live report · "));
    note.appendChild(el("code", null, listed ? listed[1] : ("hpc-compose artifacts --job-id " + shellQuote(model.job_id))));
    body.appendChild(note);
  }

  const excerpts = model.log_excerpts || [];
  const findingLines = findings.reduce((a, f) => a + (f.error_lines || 0) + (f.warning_lines || 0), 0);
  const logsExported = entries.some(e => e.kind === "log");
  const summaryParts = [];
  if (findings.length) summaryParts.push(plural(findingLines, "warning or error line", "warning and error lines") + " in " + plural(findings.length, "log", "logs"));
  if (excerpts.length) summaryParts.push(excerpts.length + " at lifecycle events");
  // "none" is a statement about logs that were read; without them the
  // report says that it has no logs.
  findingsDet.appendChild(el("summary", null, "Log excerpts" + (summaryParts.length ? " (" + summaryParts.join(" · ") + ")" : (logsExported ? " (none)" : " (logs not included)"))));
  findingsDet.appendChild(el("h4", "excerpt-group", "Warnings and errors"));
  if (findings.length) {
    for (const f of findings) {
      const block = el("div", "logf-block");
      const bHead = el("div", "logf-head");
      bHead.appendChild(el("div", "excerpt-head", f.label));
      const counts = [];
      if (f.error_lines > 0) counts.push(plural(f.error_lines, "error", "errors"));
      if (f.warning_lines > 0) counts.push(plural(f.warning_lines, "warning", "warnings"));
      const shown = (f.lines || []).length;
      const all = (f.error_lines || 0) + (f.warning_lines || 0);
      bHead.appendChild(el("span", "logf-count", counts.join(" · ") + (shown < all ? " · first " + shown + " shown" : "")));
      block.appendChild(bHead);
      const list = el("div", "logf");
      for (const line of (f.lines || [])) {
        const row = el("div", "logf-line");
        const no = el("span", "logf-no", line.line_number > 0 ? String(line.line_number) : "…");
        no.title = line.line_number > 0 ? ("line " + line.line_number) : "from log tail";
        row.appendChild(no);
        const g = el("span", line.severity === "error" ? "glyph-err" : "glyph-warn", line.severity === "error" ? "✗" : "▲");
        g.title = line.severity;
        row.appendChild(g);
        row.appendChild(el("span", "logf-text", line.text));
        list.appendChild(row);
      }
      block.appendChild(list);
      findingBlocks.set(f.label, block);
      findingsDet.appendChild(block);
    }
  } else {
    findingsDet.appendChild(el("p", "empty-note", logsExported
      ? "No warning or error lines were found in the exported logs."
      : "No log text is embedded in this report: warning and error lines are listed only for logs exported with the bundle (jobs export --include-logs)."));
  }
  findingsDet.appendChild(el("h4", "excerpt-group", "At lifecycle events"));
  const excerptBlocks = new Map();
  if (excerpts.length) {
    for (const ex of excerpts) {
      const block = el("div", "logf-block");
      block.appendChild(el("div", "excerpt-head", ex.service + " · byte offset " + ex.log_offset));
      block.appendChild(el("pre", "excerpt-pre", (ex.lines || []).join("\n")));
      block.tabIndex = -1;
      excerptBlocks.set(ex.service + "@" + ex.log_offset, block);
      findingsDet.appendChild(block);
    }
  } else {
    findingsDet.appendChild(el("p", "empty-note", logsExported
      ? "No lifecycle event of this run points into a log."
      : "No log text is embedded in this report. Export the bundle with jobs export --include-logs to include excerpts."));
  }
  body.appendChild(findingsDet);
  // Other cards open the lines of one log, or the excerpt at one event,
  // after the click `e` on their control; focus follows to the lines.
  card.openFindings = (label, e) => {
    const block = findingBlocks.get(label);
    if (!block) return false;
    openFindings(label);
    if (!block.hasAttribute("tabindex")) block.tabIndex = -1;
    focusFromAction(block, e);
    return true;
  };
  card.hasExcerpt = (service, offset) => excerptBlocks.has(service + "@" + offset);
  card.openExcerpt = (service, offset, e) => {
    const block = excerptBlocks.get(service + "@" + offset);
    if (!block) return;
    outerDet.open = true;
    findingsDet.open = true;
    block.scrollIntoView({ behavior: "auto", block: "center" });
    focusFromAction(block, e);
  };
  return card;
}

// How an allocation-wide total may be stated, by its evidence class: the
// prefix of the value, whether a value is stated at all, and the sub-line
// that says why (none for a complete total).
function totalByEvidence(evidenceClass, uptimeText) {
  if (evidenceClass === "partial_node_scope") return { prefix: "", stated: false, sub: "not stated · allocation only partly observed" };
  if (evidenceClass === "lower_bound") return { prefix: GE, stated: true, sub: "lower bound · " + (uptimeText ? "telemetry uptime " + uptimeText : "gaps excluded") };
  return { prefix: "", stated: true, sub: null };
}

function fmtAppVal(v, unit) {
  if (v == null || !isFinite(v)) return ND;
  const av = Math.abs(v);
  let s;
  if (av === 0) s = "0";
  else if (av >= 100) s = v.toFixed(1).replace(/\.0$/, "");
  else if (av >= 1) s = v.toFixed(2).replace(/\.?0+$/, "");
  else if (av >= 0.01) s = v.toFixed(3).replace(/\.?0+$/, "");
  else s = v.toPrecision(3);
  if (!unit) return s;
  return unit === "%" ? (s + "%") : (s + " " + unit);
}
function appMetricAxis(vals) {
  let lo = Infinity, hi = -Infinity;
  for (const v of vals) {
    if (v == null || !isFinite(v)) continue;
    if (v < lo) lo = v;
    if (v > hi) hi = v;
  }
  if (!isFinite(lo) || !isFinite(hi)) return { range: [0, 1], splits: [0, 0.5, 1] };
  if (hi === lo) {
    const pad = Math.abs(hi) > 0 ? Math.abs(hi) * 0.15 : 1;
    lo = lo >= 0 ? Math.max(0, lo - pad) : lo - pad;
    hi = hi + pad;
  } else {
    const pad = (hi - lo) * 0.1;
    lo = (lo >= 0 && lo - pad <= 0) ? 0 : (lo - pad);
    hi = hi + pad;
  }
  const tk = niceTicks(lo, hi, 2);
  const step = tk.step;
  const rLo = (lo >= 0) ? Math.max(0, Math.floor(lo / step) * step) : Math.floor(lo / step) * step;
  const rHi = Math.ceil(hi / step) * step;
  const splits = [];
  for (let v = rLo; v <= rHi + step * 1e-6 && splits.length < 6; v += step) splits.push(Math.round(v / step) * step);
  return { range: [rLo, rHi], splits: splits.length >= 2 ? splits : [rLo, (rLo + rHi) / 2, rHi] };
}

function renderSingleRun(model) {
  const stats = model.stats_output || {};
  const summary = stats.summary || {};
  const sched = stats.scheduler || {};
  const rawState = sched.state || "";
  const stateKnown = rawState && rawState.toLowerCase() !== "unknown";
  const failed = sched.failed === true;
  const sampling = model.sampling || {};
  const pcts = model.percentiles || {};
  const diagnostics = model.diagnostics || [];
  const covKnown = summary.coverage_ratio != null;
  const partial = (covKnown && summary.coverage_ratio < 1) || model.supports_allocation_conclusions === false;
  const spanS = Math.max(1, (model.t_end_unix || 0) - (model.t0_unix || 0));
  const isLive = model.live === true;
  // Under an analysis window every time stays in the run's own clock: the
  // window's first second is `+00:50` of the run, as without `--window`.
  const runSpan = model.run_span_unix || null;
  const relOffset = runSpan ? Math.max(0, (model.t0_unix || 0) - runSpan[0]) : 0;
  const clockSpan = runSpan ? Math.max(1, runSpan[1] - runSpan[0]) : spanS;
  const relLabel = v => fmtRel(v + relOffset, clockSpan);
  const relRange = (a, b) => relLabel(a) + " – " + relLabel(b);
  const utcStamp = unix => fmtDate(unix) + " " + fmtClock(unix) + " UTC";
  const dt = sampling.nominal_dt_s || model.interval_seconds;
  const nyquist = sampling.nyquist_period_s || (2 * dt);
  const time = makeTimeLayout(spanS, relLabel);
  const idleThresh = model.idle_threshold_pct == null ? 5.0 : model.idle_threshold_pct;
  const jobEnded = sched.terminal === true || failed;
  const lanesAll = model.service_lanes || [];
  const failedLanes = lanesAll.filter(l => l.status === "failed");
  const notStartedLanes = lanesAll.filter(l => l.status === "not_started");
  const ticksAll = model.ticks || [];
  // Which device families the run recorded at all.
  const hasGpuUtil = ticksAll.some(t => t.gpu_util_mean_pct != null);
  const hasGpuAny = hasGpuUtil || ticksAll.some(t => t.gpu_power_total_w != null || t.vram_used_mib != null)
    || (model.coverage_windows || []).some(cw => cw.collector === "gpu" && cw.observed_fraction > 0);
  const hasCpu = ticksAll.some(t => t.cpu_util_mean_pct != null);
  const sampled = (sampling.sample_count || 0) > 0;
  // Scope of the GPU numbers when the allocation was only partly observed:
  // they describe the GPUs that reported, not the allocation.
  const gpuNodesObserved = sampling.observed_nodes || 0;
  // A run with gaps but every node reporting is a lower bound, not a part.
  const partialScope = ((model.totals_evidence || {}).gpu_energy === "partial_node_scope")
    || (model.supports_allocation_conclusions === false && gpuNodesObserved > 0 && gpuNodesObserved < (model.expected_nodes || 0));
  const scopeText = partialScope
    ? ("observed GPUs only · " + gpuNodesObserved + " of " + (model.expected_nodes || ND) + " nodes")
    : null;
  // A phase total carries the bound of its own coverage: observed GPUs only
  // when the allocation never reported as a whole, at least this much where
  // the phase has gaps.
  const phaseRowsAll = (stats.phases && stats.phases.phases) || [];
  const phaseRowFor = (track, name) => phaseRowsAll.find(r => r.track === track && r.name === name) || null;
  const phaseBounded = row => !!row && ((row.uncovered_seconds || 0) > 0 || row.degraded_coverage === true);
  const phaseEnergyText = (wh, row) => {
    if (wh == null) return null;
    if (partialScope) return fmtEnergy(wh) + " observed GPUs";
    return (phaseBounded(row) ? GE : "") + fmtEnergy(wh);
  };
  const startupIncomplete = lanesAll.some(l => l.readiness_probe === true && l.ready_rel_s == null);

  const health = model.run_health || null;
  const adequacy = model.sampling_adequacy || null;
  const metricsEnabled = model.metrics_enabled !== false;
  const coarseSampling = adequacy && adequacy.tier === "coarse";

  // Header: unified RunHealth glyph, report mode, health verdict badge, and self-check.
  const glyphEl = document.getElementById("hpc-attn-glyph");
  if (glyphEl) {
    let g;
    if (health) {
      g = health.tone === "failed"
        ? [health.glyph || "✗", "glyph-err"]
        : (health.tone === "warning"
          ? [health.glyph || "▲", "glyph-warn"]
          : (health.tone === "progressing"
            ? [health.glyph || "◐", "glyph-info"]
            : [health.glyph || "✓", "glyph-ok"]));
    } else {
      g = failed ? ["✗", "glyph-err"] : (partial ? ["▲", "glyph-warn"] : (covKnown ? ["✓", "glyph-ok"] : ["○", "glyph-muted"]));
    }
    glyphEl.textContent = g[0];
    glyphEl.classList.add(g[1]);
  }
  const modeHost = document.getElementById("hpc-mode-pill");
  if (modeHost) {
    const mode = !isLive
      ? ["▶ ARCHIVE", "pill pill-neutral mode-pill", "Rendered offline from an archived run"]
      : (sched.terminal
        ? ["■ FINAL", "pill pill-neutral mode-pill", "Final report of a finished job"]
        : ["◐ SNAPSHOT", "pill pill-auth mode-pill", "Snapshot of a job that is still running; render again for newer data"]);
    const pill = el("span", mode[1], mode[0]);
    pill.title = mode[2];
    modeHost.appendChild(pill);
  }
  const stBadge = document.getElementById("hpc-status-badge");
  if (stBadge && (stateKnown || (health && health.short_reason))) {
    const label = (health && health.short_reason) ? health.short_reason : rawState;
    const badgeCls = (health ? health.tone === "failed" : failed)
      ? "pill pill-err"
      : ((health && health.tone === "warning") ? "pill pill-warn" : "pill pill-neutral");
    stBadge.appendChild(el("span", badgeCls, label));
  }
  const verBadge = document.getElementById("hpc-verify-badge");
  const ver = verifySingleRun(model);
  if (verBadge) {
    if (!ver.verified) {
      verBadge.appendChild(el("span", "pill pill-err", "✗ browser ≠ Rust integrator: " + ver.diffs.join("; ")));
    } else if (ver.skipped) {
      verBadge.appendChild(el("span", "pill pill-neutral", "○ self-check skipped: " + ver.reason));
    } else {
      const ok = el("span", "pill pill-ok", ver.uptimeChecked
        ? "✓ Same result recomputed in the browser"
        : "✓ Same result recomputed in the browser (uptime unchecked)");
      ok.title = "Checks the arithmetic, not the accuracy of the sensor or sampling. " + (ver.uptimeChecked
        ? "Recomputed GPU energy, idle GPU time, GPU utilization and telemetry uptime from the raw samples; every value equals hpc-compose stats."
        : "Recomputed GPU energy, idle GPU time and GPU utilization from the raw samples; telemetry uptime was not cross-checked because raw coverage events are absent.");
      verBadge.appendChild(ok);
    }
  }

  // Metadata bar: when the run happened and any skipped telemetry rows.
  // Technical provenance (digest, sampler interval, Nyquist) sits in the context strip below.
  const sub = document.getElementById("hpc-subtitle");
  if (sub) {
    const items = [];
    if (model.run_time_label) {
      const when = el("span", "mono", model.run_time_label);
      when.title = model.analysis_window_unix
        ? ("The whole job in UTC, then the analysis window (--window " + model.analysis_window_unix[0] + ".." + model.analysis_window_unix[1] + ") in the job's own clock. Every number below covers the window only.")
        : (model.run_time_basis === "job"
          ? "First service start to the end of the job, in UTC, as the supervisor recorded them: the stretch Wall Time measures."
          : "First to last recorded fact of the run, in UTC: the start or the end of the job itself was not recorded.");
      items.push(when);
    }
    const skipped = summary.skipped_jsonl_lines || 0;
    if (skipped > 0) {
      items.push(el("span", "pill pill-warn", "▲ " + plural(skipped, "row", "rows") + " skipped of " + ((summary.parsed_jsonl_lines || 0) + skipped)));
    }
    appendSeparated(sub, items);
  }

  // Verdict banner: one sentence on outcome, efficiency, and the top issue.
  // Driven by the unified RunHealth reducer (VIS-1 / ANA-01 / ANA-02): complete
  // runs with a short unobserved tail never get a full-width amber banner.
  const verdictHost = document.getElementById("hpc-verdict");
  if (verdictHost && model.verdict_sentence) {
    const critical = diagnostics.some(d => d.severity === "critical") || failedLanes.length > 0;
    const warn = diagnostics.some(d => d.severity === "warn") || notStartedLanes.length > 0;
    const healthWarn = health ? health.show_warning_banner === true : partial;
    const tone = (failed || critical || (health && health.tone === "failed"))
      ? "err"
      : ((healthWarn || warn || coarseSampling) ? "warn" : (sampled ? "ok" : "neutral"));
    const glyph = tone === "err" ? "✗" : (tone === "warn" ? "▲" : (tone === "ok" ? "✓" : "○"));
    const detail = (coarseSampling && adequacy && adequacy.warning) ? adequacy.warning : null;
    fillVerdict(verdictHost, tone, glyph, model.verdict_sentence, detail, []);
  }

  // Compute service issues, coverage, and totals once so the context strip,
  // headline metrics, and conditional diagnostics share one source of truth.
  const cpuOnlyRun = !hasGpuAny && hasCpu;
  const lanesByName = new Map((model.service_lanes || []).map(l => [l.service, l]));
  const graph = model.service_graph || { nodes: [], edges: [] };
  const logLabels = new Set((model.log_findings || []).map(f => f.label));
  const serviceIssues = failedLanes.map(l => ({
    service: l.service,
    failed: true,
    log: logLabels.has(l.service),
    title: l.service + " failed" + (l.exit_code != null ? " · exit " + l.exit_code : ""),
    summary: "Ended at " + relLabel(l.end_rel_s) + (l.readiness_probe === true && l.ready_rel_s == null ? " without reporting ready" : "")
      + (l.exit_code != null ? "; exit code " + l.exit_code + " as recorded, which alone does not establish a cause." : ".")
  })).concat(notStartedLanes.map(l => {
    const blockers = blockingUpstreams(l.service, graph, lanesByName);
    return {
      service: l.service,
      failed: false,
      log: false,
      title: l.service + " " + serviceState(l.status, jobEnded)[2],
      summary: (blockers.length ? "It waited on " + blockers.join(", ") + "." : "No start was recorded for it.") + " Its lane is empty: nothing of it ran."
    };
  }));
  const hasIssues = serviceIssues.length > 0 || diagnostics.length > 0;

  const uptime = sampling.telemetry_uptime_pct;
  const unobservedS = summary.uncovered_seconds || 0;
  // One decimal, never rounded up to a full 100%.
  const uptimeFloor = uptime == null ? null : formatUptimePctFloor(uptime, unobservedS);
  const uptimeText = uptimeFloor == null ? null : (uptimeFloor.toFixed(1) + "%");
  const evidence = model.totals_evidence || {};
  const energyEvidence = evidence.gpu_energy || (partial ? "lower_bound" : "complete");
  const idleEvidence = evidence.idle_gpu || (model.supports_allocation_conclusions === false ? "partial_node_scope" : (partial ? "lower_bound" : "complete"));
  const energyTotal = totalByEvidence(energyEvidence, uptimeText);
  const idleTotal = totalByEvidence(idleEvidence, uptimeText);

  const idleS = summary.idle_gpu_seconds;
  let undeclared = null;
  for (const ph of ((stats.phases && stats.phases.phases) || [])) {
    if (ph.track === "main" && ph.undeclared_idle_gpu_seconds != null) undeclared = (undeclared || 0) + ph.undeclared_idle_gpu_seconds;
  }
  const idleShown = idleS != null && idleTotal.stated;
  const idleRule = "busy ≤ " + model.idle_threshold_pct + "%";
  const idlePrecise = idleS == null ? "" : (fmtHms(idleS) + " of GPU-time" + (undeclared != null ? " · " + fmtHms(undeclared) + " unplanned" : "") + " · " + idleRule);

  const obsNodes = sampling.observed_nodes || 0;
  const expNodes = model.expected_nodes || 0;
  const nodesText = (!expNodes || obsNodes > expNodes) ? (obsNodes + (obsNodes === 1 ? " node" : " nodes")) : (obsNodes + "/" + expNodes + " nodes");
  // Align gap/unobserved description strictly with `allocation_evidence` (`ANA-02`, `ANA-12`).
  const uptimeGapText = partialScope
    ? ("partial node coverage" + (unobservedS >= 0.5 ? (" · " + fmtDur(unobservedS) + " not measured") : ""))
    : (energyEvidence === "lower_bound"
      ? (unobservedS >= 0.5
        ? (fmtDur(unobservedS) + " not measured")
        : (sampling.largest_gap_s > 0 ? (fmtDur(sampling.largest_gap_s) + " gap") : "telemetry had gaps"))
      : (unobservedS >= 0.5
        ? ("last " + fmtDur(unobservedS) + " after sampler stopped")
        : "complete (no gaps)"));
  const uptimeRatio = summary.coverage_ratio;
  const emptyState = !sampled
    ? { tone: "neutral", text: metricsEnabled ? "No telemetry samples to assess" : "Metrics were off for this run" }
    : (coarseSampling
      ? { tone: "warn", text: (adequacy && adequacy.warning) || "Coarse sampling: short bursts may be missed" }
      : ((energyEvidence === "complete" && !(health && health.show_warning_banner))
        ? { tone: "ok", text: "No telemetry anomalies detected" }
        : { tone: "neutral", text: "No telemetry anomaly in the measured time" + (uptimeRatio != null ? " (" + formatUptimePctFloor(uptimeRatio * 100, summary.uncovered_seconds || 0).toFixed(1) + "% of the run measured)" : " (coverage not recorded)") }));

  // Compact context strip: states telemetry coverage, idle GPU summary, clean
  // diagnostic status, and technical provenance once instead of repeating them on tiles.
  const trustStrip = document.getElementById("hpc-trust-strip");
  if (trustStrip) {
    const covPill = el("span", "pill");
    if (!cpuOnlyRun) covPill.setAttribute("data-fact-ptr", "/summary/coverage_ratio");
    if (!sampled && !metricsEnabled) {
      covPill.classList.add("pill-neutral");
      covPill.textContent = "○ Metrics were off for this run";
      covPill.title = "Metrics sampling was disabled for this run.";
    } else if (!sampled || uptime == null || uptimeFloor <= 0) {
      covPill.classList.add("pill-warn");
      covPill.textContent = "▲ Not measured · no telemetry recorded";
      covPill.title = "No telemetry samples were recorded for this run.";
    } else if (partialScope) {
      covPill.classList.add("pill-warn");
      covPill.textContent = "▲ Measured " + uptimeText + " · partial node coverage (" + scopeText + ")";
      covPill.title = "Measured " + uptimeText + " of node-time (" + uptimeGapText + ", " + nodesText + "). Totals are not stated because not all nodes were observed.";
    } else if (energyEvidence === "lower_bound") {
      covPill.classList.add("pill-warn");
      const shortGap = unobservedS >= 0.5
        ? (fmtDur(unobservedS) + " not measured")
        : (sampling.largest_gap_s > 0 ? (fmtDur(sampling.largest_gap_s) + " gap") : "gaps excluded");
      covPill.textContent = "▲ Measured " + uptimeText + " · " + shortGap + " · lower bounds";
      covPill.title = "Measured " + uptimeText + " of the run (" + uptimeGapText + ", " + nodesText + "). Unobserved stretches are excluded, so energy and idle totals are lower bounds.";
    } else {
      const healthyTail = !(health && health.show_warning_banner);
      covPill.classList.add(healthyTail ? "pill-ok" : "pill-warn");
      covPill.textContent = unobservedS >= 0.5
        ? ((healthyTail ? "✓ " : "▲ ") + "Measured " + uptimeText + " of the run (last " + fmtDur(unobservedS) + " after sampler stopped)")
        : ("✓ Measured " + uptimeText + " · complete (no gaps) · " + nodesText);
      covPill.title = "Measured " + uptimeText + " of the run (" + uptimeGapText + ", " + nodesText + ").";
    }
    trustStrip.appendChild(covPill);

    if (coarseSampling && adequacy) {
      const coarsePill = el("span", "pill pill-warn",
        "▲ Coarse sampling (every " + fmtSecs(adequacy.interval_seconds) + ", " + plural(adequacy.sample_count, "sample", "samples") + ")");
      if (adequacy.warning) coarsePill.title = adequacy.warning;
      trustStrip.appendChild(coarsePill);
    }

    if (!cpuOnlyRun && idleS != null) {
      const hasUndeclared = undeclared != null && undeclared > 0;
      const zeroOnPartial = idleEvidence === "lower_bound" && idleS < 0.5;
      const idlePill = el("span", "pill " + (hasUndeclared ? "pill-warn" : "pill-neutral"));
      idlePill.setAttribute("data-fact-ptr", "/summary/idle_gpu_seconds");
      if (zeroOnPartial) {
        idlePill.textContent = "Idle GPU unknown (only " + (uptimeText || "partial") + " measured)";
      } else if (idleShown) {
        const prefix = idleTotal.prefix ? (idleTotal.prefix + " ") : "";
        idlePill.textContent = "Idle GPU " + prefix + fmtGpuTime(idleS) + (hasUndeclared ? (" (" + fmtGpuTime(undeclared) + " unplanned)") : "");
      } else {
        idlePill.textContent = "Idle GPU not stated (partial node coverage)";
      }
      idlePill.title = zeroOnPartial
        ? "Only " + (uptimeText || "part") + " of the run was measured and 0s of idle time appeared in that stretch, so total idle GPU time is unknown."
        : (idleTotal.stated
          ? (idlePrecise + (idleTotal.sub ? " · Stretches without telemetry are left out, so the true total is at least this." : ""))
          : ("Telemetry never covered the whole allocation, so no total is stated. The GPUs that were observed were idle for " + fmtHms(idleS) + " of GPU-time."));
      trustStrip.appendChild(idlePill);
    }

    if (!hasIssues) {
      const diagCls = emptyState.tone === "ok" ? "pill-ok" : (emptyState.tone === "warn" ? "pill-warn" : "pill-neutral");
      const diagText = emptyState.tone === "ok"
        ? "✓ No anomalies"
        : (emptyState.tone === "warn"
          ? "▲ Coarse sampling · bursts may be missed"
          : (sampled ? "○ No anomalies in measured time" : (metricsEnabled ? "○ No telemetry to assess" : "○ Metrics off")));
      const diagPill = el("span", "pill " + diagCls, diagText);
      diagPill.title = emptyState.text;
      trustStrip.appendChild(diagPill);
    }

    const prov = el("span", "context-meta",
      "sha256 " + String(model.dataset_sha256 || "").slice(0, 12) + (sampled ? (" · sampled every " + fmtSecs(dt)) : ""));
    prov.title = "Dataset SHA-256: " + (model.dataset_sha256 || ND)
      + (sampled ? (" · Sampled every " + fmtSecs(dt) + " (changes shorter than " + fmtSecs(nyquist) + " can be missed)") : "")
      + " · " + (summary.parsed_jsonl_lines || 0) + " telemetry rows read";
    trustStrip.appendChild(prov);
  }

  // Headline KPI tiles: four scannable metrics for GPU runs, three for CPU-only runs.
  const kpiHost = document.getElementById("hpc-kpi-strip");
  kpiHost.classList.add("kpi-run");
  function addKpi(o) {
    const c = el("div", "kpi");
    if (o.ptr) c.setAttribute("data-fact-ptr", o.ptr);
    if (o.title) c.title = o.title;
    c.appendChild(el("div", "kpi-label", o.label));
    const v = el("div", "kpi-val");
    if (o.prefix) v.appendChild(el("span", "lb", o.prefix));
    v.appendChild(document.createTextNode(o.value));
    if (o.unit) v.appendChild(el("span", "unit", o.unit));
    if (o.second) v.appendChild(el("span", "kpi-second", o.second));
    c.appendChild(v);
    if (o.sub) {
      const s = el("div", "kpi-sub");
      if (o.warn) s.appendChild(el("span", "dot dot-warn"));
      s.appendChild(el("span", null, o.sub));
      c.appendChild(s);
    }
    kpiHost.appendChild(c);
  }
  const wallSub = [];
  if (summary.queue_wait_seconds != null) wallSub.push("queued " + fmtDur(summary.queue_wait_seconds));
  if (summary.time_to_ready_seconds != null) wallSub.push((runSpan ? "job ready after " : "ready after ") + fmtDur(summary.time_to_ready_seconds));
  else if (lanesAll.some(l => l.readiness_probe === true && l.ready_rel_s == null)) wallSub.push("never all ready");
  if (model.analysis_window_unix) {
    // The window is not the job: its length, where it sits, and the job's own wall time.
    addKpi({
      label: "Window (of the job)",
      value: fmtDur(model.wall_seconds),
      sub: [relLabel(0) + "–" + relLabel(spanS) + (model.job_wall_seconds != null ? " of " + fmtDur(model.job_wall_seconds) + " job" : "")].concat(wallSub).join(" · "),
      title: "Wall time of the job inside the analysis window. Every number on this page covers the window only.",
      ptr: "/summary/wall_seconds"
    });
  } else {
    addKpi({ label: "Wall time", value: fmtDur(model.wall_seconds), sub: wallSub.join(" · ") || "start to finish", ptr: "/summary/wall_seconds" });
  }

  // A run without GPU telemetry leads with what it measured: CPU.
  if (cpuOnlyRun) {
    kpiHost.classList.remove("kpi-run");
    const cu = summary.cpu_util_pct || {};
    addKpi({
      label: "CPU Utilization",
      value: cu.mean == null ? ND : cu.mean.toFixed(1),
      unit: cu.mean == null ? "" : "%",
      sub: [cu.max != null ? ("node peak " + cu.max.toFixed(0) + "%") : null, plural(sampling.observed_nodes || 0, "node", "nodes"), "every " + fmtSecs(dt)].filter(Boolean).join(" · "),
      title: "Time-weighted mean across nodes; node peak is the busiest single node.",
      ptr: "/summary/cpu_util_pct/mean"
    });
    addKpi({
      label: "Telemetry Uptime",
      value: uptimeFloor == null ? ND : uptimeFloor.toFixed(1),
      unit: uptime == null ? "" : "%",
      sub: uptime == null ? "no telemetry uptime records" : (uptimeGapText + " · " + nodesText),
      warn: uptime != null && (uptimeFloor < 100 || unobservedS > 0),
      ptr: "/summary/coverage_ratio"
    });
  }

  const gu = summary.gpu_util_pct || {};
  const gMean = gu.mean;
  if (!cpuOnlyRun) addKpi({
    label: "GPU Compute",
    value: gMean == null ? ND : gMean.toFixed(1),
    unit: gMean == null ? "" : "%",
    sub: gMean == null ? "no GPU utilization telemetry" : ([gu.p95 != null ? ("p95 " + gu.p95.toFixed(0) + "%") : null, "peak " + (gu.max != null ? gu.max.toFixed(0) + "%" : ND), "idle = busy ≤ " + model.idle_threshold_pct + "%"].concat(scopeText ? [scopeText] : []).filter(Boolean).join(" · ")),
    title: gMean == null ? null : "Time-weighted mean and p95 across observed intervals.",
    ptr: "/summary/gpu_util_pct/mean"
  });

  // Format peak VRAM directly from MiB in a single rounding step (`ANA-12`).
  const vUsedMib = pcts.vram_used_peak_mib != null ? pcts.vram_used_peak_mib : (pcts.vram_used_peak_gib != null ? pcts.vram_used_peak_gib * 1024 : null);
  const vTotalMib = pcts.vram_total_mib != null ? pcts.vram_total_mib : (pcts.vram_total_gib != null ? pcts.vram_total_gib * 1024 : null);
  const vUsed = vUsedMib != null ? (vUsedMib / 1024) : null;
  const vTotal = vTotalMib != null ? (vTotalMib / 1024) : null;
  if (cpuOnlyRun) {
    // No GPU memory tile without GPU telemetry.
  } else if (vUsed != null) {
    const fleet = partialScope ? scopeText : "all GPUs";
    addKpi({
      label: "Peak VRAM",
      value: vUsed.toFixed(1) + (vTotal != null ? " / " + vTotal.toFixed(0) : ""),
      unit: "GiB",
      sub: vTotal ? ((vUsed / vTotal * 100).toFixed(0) + "% of " + (partialScope ? "their capacity · " : "capacity · ") + fleet) : fleet,
      ptr: "/summary/peak_gpu_memory_mib"
    });
  } else {
    const peakMib = summary.peak_gpu_memory_mib;
    addKpi({
      label: "Peak VRAM",
      value: peakMib == null ? ND : (peakMib / 1024).toFixed(1),
      unit: peakMib == null ? "" : "GiB",
      sub: peakMib == null ? "no GPU memory telemetry" : "per-GPU peak",
      ptr: "/summary/peak_gpu_memory_mib"
    });
  }

  const energyRaw = summary.gpu_energy_wh;
  const energyShown = energyRaw != null && energyTotal.stated;
  const energyParts = energyShown ? fmtEnergy(energyRaw).split(" ") : [ND, ""];
  const meanPower = summary.gpu_power_mean_w != null ? ("average " + summary.gpu_power_mean_w.toFixed(0) + " W per GPU") : null;
  const energySub = energyRaw == null
    ? "no GPU power telemetry"
    : (!energyTotal.stated
      ? "not stated · partial node coverage"
      : (energyTotal.sub
        ? [meanPower, "lower bound"].filter(Boolean).join(" · ")
        : (meanPower || "complete (no gaps)")));
  if (!cpuOnlyRun) addKpi({
    label: "GPU Energy",
    prefix: energyShown ? energyTotal.prefix : "",
    value: energyParts[0],
    unit: energyParts[1],
    sub: energySub,
    warn: energyRaw != null && energyTotal.sub != null,
    title: energyRaw == null ? null : (energyTotal.stated
      ? ["integrated GPU board power", meanPower, energyTotal.sub ? "Stretches without telemetry are left out, so the true total is at least this." : null].filter(Boolean).join(" · ")
      : ("Telemetry never covered the whole allocation, so no total is stated. The GPUs that were observed used " + fmtEnergy(energyRaw) + ".")),
    ptr: "/summary/gpu_energy_wh"
  });

  // Main layout: actionable diagnostics first (only when present), then the
  // synchronized telemetry hero, then service lifecycle & topology, then files.
  const main = document.getElementById("hpc-main");
  let highlightWindow = () => {};
  let openLog = null;

  if (hasIssues) {
    const diagCard = el("section", "card");
    diagCard.setAttribute("aria-label", "Diagnostics");
    const diagHead = el("div", "card-head");
    diagHead.appendChild(el("h2", null, "Diagnostics"));
    const diagTools = el("div", "card-tools");
    const issueCount = serviceIssues.length + diagnostics.length;
    diagTools.appendChild(el("span", failed || diagnostics.some(d => d.severity === "critical") ? "pill pill-err" : "pill pill-warn", plural(issueCount, "finding", "findings")));
    diagHead.appendChild(diagTools);
    diagCard.appendChild(diagHead);
    diagCard.appendChild(renderDiagnostics(diagnostics, (a, b) => highlightWindow(a, b), spanS, diagTools, {
      fmtAt: relLabel,
      serviceIssues,
      empty: emptyState,
      openLog: (label, e) => { if (openLog) openLog(label, e); }
    }));
    main.appendChild(diagCard);
  }

  // Service lifecycle & topology card (built now, positioned after the hero timeline).
  const topo = el("section", "card");
  topo.setAttribute("aria-label", "Service topology and lifecycle");
  const topoHead = el("div", "card-head");
  topoHead.appendChild(el("h2", null, "Services & Topology"));
  if (graph.cycle_broken) topoHead.appendChild(el("span", "pill pill-warn", "▲ depends_on cycle broken for layout"));
  topo.appendChild(topoHead);
  const showDagOpen = (graph.nodes || []).length >= 3 || graph.cycle_broken || failedLanes.length > 0 || notStartedLanes.length > 0 || (model.service_lanes || []).length === 0;
  if (showDagOpen) {
    // The graph beside the lifecycle lanes where both fit, else above them.
    const topoSplit = el("div", "topo-split");
    const topoDag = el("div", "topo-dag");
    topoDag.appendChild(renderServiceDag(graph, lanesByName, jobEnded));
    if ((graph.edges || []).length) topoDag.appendChild(dependencyKey());
    if ((graph.nodes || []).length) topoDag.appendChild(dependencyList(graph, lanesByName, jobEnded));
    topoSplit.appendChild(topoDag);
    if ((model.service_lanes || []).length) {
      const topoLife = el("div", "topo-life");
      topoLife.setAttribute("role", "group");
      topoLife.setAttribute("aria-label", "Service lifecycle");
      topoLife.appendChild(renderGantt(model.service_lanes, spanS, time, { fmtAt: relLabel, jobEnded, graph, lanesByName }));
      topoSplit.appendChild(topoLife);
    }
    topo.appendChild(topoSplit);
  } else {
    const topoLife = el("div", "topo-life");
    topoLife.setAttribute("role", "group");
    topoLife.setAttribute("aria-label", "Service lifecycle");
    topoLife.appendChild(renderGantt(model.service_lanes, spanS, time, { fmtAt: relLabel, jobEnded, graph, lanesByName }));
    topo.appendChild(topoLife);
    if ((graph.nodes || []).length) {
      const dagFold = el("details", "sub-fold");
      dagFold.appendChild(el("summary", null, "Service dependency diagram (" + plural(graph.nodes.length, "service", "services") + ")"));
      const topoDag = el("div", "topo-dag");
      topoDag.appendChild(renderServiceDag(graph, lanesByName, jobEnded));
      if ((graph.edges || []).length) topoDag.appendChild(dependencyKey());
      topoDag.appendChild(dependencyList(graph, lanesByName, jobEnded));
      dagFold.appendChild(topoDag);
      topo.appendChild(dagFold);
    }
  }

  // Main synchronized timeline card.
  const tlCard = el("section", "card");
  tlCard.tabIndex = 0;
  tlCard.setAttribute("role", "group");
  tlCard.setAttribute("aria-label", "Synchronized telemetry and phase timeline");
  const tlHead = el("div", "card-head");
  tlHead.appendChild(el("h2", null, "Synchronized Telemetry & Phase Timeline"));
  const tlTools = el("div", "tl-tools");
  const zoomChip = el("span", "zoom-chip hidden");
  zoomChip.setAttribute("role", "status");
  const zoomLabel = el("span", "zoom-chip-label");
  const zoomReset = el("button", "zoom-reset", "Reset");
  zoomReset.type = "button";
  zoomReset.title = "Show the whole run again (0, Esc or double-click a chart)";
  zoomChip.appendChild(zoomLabel);
  zoomChip.appendChild(zoomReset);
  tlTools.appendChild(zoomChip);
  const kbdPop = el("details", "kbd-pop");
  kbdPop.appendChild(el("summary", null, "? Shortcuts"));
  const kbdBody = el("div", "kbd-pop-body");
  for (const [k, d] of [
    ["drag", "Select a time window"],
    ["z", "Zoom to the selection"],
    ["0 / Esc", "Reset zoom & selection"],
    ["double-click", "Reset zoom"],
    ["← / →", "Step cursor across samples"],
    ["[ / ]", "Jump to previous / next phase"],
    ["g", "Jump to next telemetry gap"],
    ["?", "Show or hide these shortcuts"]
  ]) {
    const kc = el("span");
    kc.appendChild(el("kbd", null, k));
    kbdBody.appendChild(kc);
    kbdBody.appendChild(el("span", null, d));
  }
  kbdPop.appendChild(kbdBody);
  tlTools.appendChild(kbdPop);
  // `?` opens and closes the list from anywhere on the page, as its button
  // says; a press or a click anywhere else closes it.
  document.addEventListener("keydown", e => {
    if (e.key !== "?" || e.ctrlKey || e.metaKey || e.altKey) return;
    const t = e.target;
    if (t && (t.tagName === "INPUT" || t.tagName === "SELECT" || t.tagName === "TEXTAREA" || t.isContentEditable)) return;
    e.preventDefault();
    kbdPop.open = !kbdPop.open;
    if (kbdPop.open) kbdBody.scrollIntoView({ block: "nearest" });
  });
  document.addEventListener("mousedown", e => {
    if (kbdPop.open && !kbdPop.contains(e.target)) kbdPop.open = false;
  }, true);
  tlHead.appendChild(tlTools);
  tlCard.appendChild(tlHead);
  main.appendChild(tlCard);

  const charts = [];
  const ticks = model.ticks || [];
  const xs = ticks.map(t => t.rel_s);
  const gpuY = ticks.map(t => t.gpu_util_mean_pct);
  const gpuMin = ticks.map(t => t.gpu_util_min_pct);
  const gpuMax = ticks.map(t => t.gpu_util_max_pct);
  const vramGibY = ticks.map(t => t.vram_used_mib == null ? null : (t.vram_used_mib / 1024.0));
  const pwrY = ticks.map(t => t.gpu_power_total_w);
  const cpuY = ticks.map(t => t.cpu_util_mean_pct);
  const hasSpread = ticks.some(t => t.gpu_util_min_pct != null && t.gpu_util_max_pct != null && (t.gpu_util_max_pct - t.gpu_util_min_pct) > 0.5);
  const drawer = document.getElementById("hpc-brush-drawer");

  // Telemetry gaps: stretches nobody observed (merged coverage windows), and
  // stretches in which fewer nodes reported than in the rest of the run
  // (never idle, and no fleet sum is drawn in them).
  const outageSpans = [];
  for (const cw of (model.coverage_windows || [])) {
    if (cw.observed_fraction > 0 || !(cw.end_rel_s > cw.start_rel_s)) continue;
    const last = outageSpans[outageSpans.length - 1];
    if (last && Math.abs(last.end - cw.start_rel_s) < 1e-6) last.end = Math.max(last.end, cw.end_rel_s);
    else outageSpans.push({ start: cw.start_rel_s, end: cw.end_rel_s });
  }
  const toPartialSpans = list => (list || []).filter(p => p.end_rel_s > p.start_rel_s).map(p => ({
    start: p.start_rel_s,
    end: p.end_rel_s,
    nodes: p.expected_nodes > 0 ? (p.observed_nodes + " of " + p.expected_nodes + " nodes") : "some nodes"
  }));
  const partialSpans = toPartialSpans(model.partial_telemetry);
  const inSortedSpan = (spans, rel) => {
    let lo = 0, hi = spans.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (spans[mid].end <= rel) lo = mid + 1;
      else hi = mid;
    }
    return lo < spans.length && rel >= spans[lo].start && rel < spans[lo].end;
  };
  const inPartialSpan = rel => inSortedSpan(partialSpans, rel);
  // A chart is hatched by the collector that feeds it. The spans above are
  // those of the primary collector (GPU unless the run has none); the CPU
  // chart has its own, so a gap of the GPU collector alone never reaches it.
  const cpuGaps = model.cpu_telemetry_gaps || {};
  const cpuOutageSpans = (cpuGaps.outages || []).filter(g => g.end_rel_s > g.start_rel_s).map(g => ({ start: g.start_rel_s, end: g.end_rel_s }));
  const cpuPartialSpans = toPartialSpans(cpuGaps.partial);
  const overlapsAny = (g, spans) => spans.some(sp => sp.start < g.end && sp.end > g.start);
  const primaryCollector = ((model.coverage_windows || [])[0] || {}).collector || "gpu";
  const primaryTelemetry = (primaryCollector === "gpu" || primaryCollector === "cpu" ? primaryCollector.toUpperCase() : primaryCollector) + " telemetry";
  // Every stretch some chart hatches, for the gap shortcut.
  const gapSpans = outageSpans.concat(partialSpans)
    .concat(cpuOutageSpans.filter(g => !overlapsAny(g, outageSpans)))
    .concat(cpuPartialSpans.filter(g => !overlapsAny(g, partialSpans)))
    .sort((a, b) => a.start - b.start);
  const partialNodesLabel = partialSpans.length && partialSpans.every(sp => sp.nodes === partialSpans[0].nodes) ? partialSpans[0].nodes : "some nodes";

  // The visible time window of the timeline, in seconds after the first
  // sample. Every chart and every time-aligned track follows it.
  const view = { lo: 0, hi: spanS };
  const isZoomed = () => view.lo > 0 || view.hi < spanS;
  let selection = null;
  function applyTimeWindow(lo, hi) {
    view.lo = Math.max(0, Math.min(lo, hi));
    view.hi = Math.min(spanS, Math.max(lo, hi));
    if (!(view.hi - view.lo >= 1)) { view.lo = 0; view.hi = spanS; }
    charts.forEach(c => c.setScale("x", { min: view.lo, max: view.hi }));
    time.layout(view.lo, view.hi);
    fitPhaseLabels();
    placeEvents();
    zoomChip.classList.toggle("hidden", !isZoomed());
    zoomLabel.textContent = "Zoomed " + relRange(view.lo, view.hi);
  }
  function clearSelection() {
    selection = null;
    drawer.classList.add("hidden");
    charts.forEach(c => c.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false));
  }
  function resetZoom() {
    clearSelection();
    applyTimeWindow(0, spanS);
  }
  function zoomToSelection() {
    if (!selection) return;
    const target = selection;
    charts.forEach(c => c.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false));
    applyTimeWindow(target[0], target[1]);
    showBrushWindow(target[0], target[1]);
  }
  zoomReset.addEventListener("click", resetZoom);
  // Shortens the label of a phase to what fits in its segment: the energy goes
  // first, then the duration, then the end of the name. A number is never cut.
  // On a narrow page the segments carry numbers and a list below names them.
  function fitPhaseLabels() {
    const narrow = isNarrowPage();
    phaseSegs.forEach(({ seg, nameSpan, metaSpan, name, duration, energy }, idx) => {
      if (seg.classList.contains("off-window")) return;
      seg.classList.toggle("narrow", seg.clientWidth < 24);
      const show = (label, meta) => {
        nameSpan.textContent = label;
        metaSpan.textContent = meta;
        metaSpan.classList.toggle("hidden", !meta);
      };
      const fits = () => !(nameSpan.offsetWidth + (metaSpan.offsetWidth ? metaSpan.offsetWidth + 5 : 0) > seg.clientWidth - (narrow ? 4 : 16));
      if (narrow) {
        show(String(idx + 1), "");
        if (!fits()) show("", "");
        return;
      }
      for (const meta of [energy ? duration + " · " + energy : null, duration, ""]) {
        if (meta == null) continue;
        show(name, meta);
        if (fits()) return;
      }
      for (let keep = name.length - 1; keep >= 2; keep--) {
        show(name.slice(0, keep).trimEnd() + "…", "");
        if (fits()) return;
      }
      show("", "");
    });
  }
  if (typeof window !== "undefined") window.addEventListener("resize", () => { fitPhaseLabels(); placeEvents(); });

  // Statistics of the selected window, from the same integration as the
  // self-check: they equal `hpc-compose stats --window` for that window.
  const integratorInput = decodeIntegratorInput(model);
  let shownWindowKey = null;
  function showBrushWindow(minRel, maxRel, laneKey) {
    const t0 = Math.round(model.t0_unix + minRel);
    const t1 = Math.max(t0 + 1, Math.round(model.t0_unix + maxRel));
    const from = t0 - model.t0_unix, to = t1 - model.t0_unix;
    selection = [from, to];
    const zoomedHere = isZoomed() && Math.abs(view.lo - from) < 1 && Math.abs(view.hi - to) < 1;
    const key = from + ".." + to + (zoomedHere ? "z" : "") + (laneKey || "");
    if (key === shownWindowKey && !drawer.classList.contains("hidden")) return;
    shownWindowKey = key;
    drawer.classList.remove("hidden");
    drawer.textContent = "";
    const win = integrateRun(integratorInput.samples, integratorInput.events, {
      idleThresholdPct: summary.idle_gpu_threshold_pct == null ? idleThresh : summary.idle_gpu_threshold_pct,
      samplerIntervalSeconds: integratorInput.samplerIntervalSeconds,
      wallSeconds: summary.wall_seconds,
      executionSpanRelS: integratorInput.executionSpanRelS,
      cpuSampleRelS: integratorInput.cpuSampleRelS,
      legacyCoverageFraction: integratorInput.legacyCoverageFraction,
      names: integratorInput.names,
      supportsAllocationConclusions: model.supports_allocation_conclusions !== false,
      totalsEvidence: (model.totals_evidence || {}).gpu_energy,
      window: [from, to]
    });
    const head = el("div", "drawer-head");
    const title = el("div", "drawer-title");
    title.appendChild(document.createTextNode("Selection "));
    const rangeEl = el("span", "mono", relRange(from, to));
    rangeEl.title = utcStamp(t0) + " – " + utcStamp(t1);
    title.appendChild(rangeEl);
    title.appendChild(document.createTextNode(" · " + fmtDur(to - from)));
    head.appendChild(title);
    const quotedJobId = shellQuote(model.job_id);
    const cliCmd = isLive
      ? ("hpc-compose stats --job-id " + quotedJobId + " --summary --window " + t0 + ".." + t1)
      : ("hpc-compose stats --archive-root " + shellQuote(model.archive_label) + " --job-id " + quotedJobId + " --summary --window " + t0 + ".." + t1);
    const actions = el("div", "drawer-actions");
    const zoomBtn = el("button", "btn btn-sm", zoomedHere ? "Reset zoom" : "Zoom to selection");
    zoomBtn.type = "button";
    zoomBtn.title = zoomedHere ? "Show the whole run again (0)" : "Show only this window in every chart and track (z)";
    zoomBtn.addEventListener("click", zoomedHere ? resetZoom : zoomToSelection);
    actions.appendChild(zoomBtn);
    const copyBtn = el("button", "btn btn-sm", "Copy CLI for this window");
    copyBtn.type = "button";
    copyBtn.title = cliCmd;
    copyBtn.addEventListener("click", () => copyText(cliCmd, copyBtn));
    actions.appendChild(copyBtn);
    const closeBtn = el("button", "btn btn-sm", "Close");
    closeBtn.type = "button";
    closeBtn.title = "Clear the selection (Esc also resets the zoom)";
    closeBtn.addEventListener("click", clearSelection);
    actions.appendChild(closeBtn);
    head.appendChild(actions);
    drawer.appendChild(head);
    const statsRow = el("div", "drawer-stats");
    const stat = (label, value, unit, title) => {
      const d = el("div", "dstat");
      d.appendChild(el("span", "dstat-l", label));
      const v = el("span", "dstat-v", value);
      if (unit && value !== ND) v.appendChild(el("span", "unit", " " + unit));
      if (title) d.title = title;
      d.appendChild(v);
      statsRow.appendChild(d);
    };
    const util = win.gpu_util_pct || {};
    const winEvidence = win.allocation_evidence || "complete";
    const suppressTotals = winEvidence === "partial_node_scope";
    const lbPrefix = winEvidence === "lower_bound" ? (GE + " ") : "";
    // CPU readings of the window, from the chart's per-tick means; like the
    // GPU statistics, a reading at the selection's end belongs to what follows.
    const cpuIn = ticks.filter(t => {
      if (t.cpu_util_mean_pct == null) return false;
      if (t.bucket) {
        const bucketStart = t.bucket.start_unix - model.t0_unix;
        const bucketEnd = t.bucket.end_unix - model.t0_unix;
        return bucketStart < to && bucketEnd >= from;
      }
      return t.rel_s >= from && t.rel_s < to;
    }).map(t => t.cpu_util_mean_pct);
    const cpuMean = cpuIn.length ? cpuIn.reduce((a, b) => a + b, 0) / cpuIn.length : null;
    const cpuPeak = cpuIn.length ? maxOf(cpuIn, -Infinity) : null;
    const cpuStat = () => stat(
      model.prebucketed ? "CPU mean · bucket peak (buckets)" : "CPU mean · peak (samples)",
      cpuMean == null ? ND : (cpuMean.toFixed(1) + "% · " + cpuPeak.toFixed(0) + "%"),
      null,
      model.prebucketed
        ? (plural(cpuIn.length, "bucket", "buckets") + " in this window, mean of bucket averages (peaks smoothed)")
        : (plural(cpuIn.length, "CPU sample", "CPU samples") + " in this window, mean of all nodes per sample")
    );
    const rawIntegratorOmitted = !integratorInput.samples.length && !cpuOnlyRun && ticks.some(t => t.gpu_util_mean_pct != null);
    if (rawIntegratorOmitted) {
      drawer.appendChild(el(
        "p",
        "drawer-lead",
        "Raw per-device telemetry samples were omitted to keep this compact HTML report small, so in-browser window integration is unavailable for these " + fmtDur(to - from) + ". Use the CLI command below to compute exact statistics for this window."
      ));
      if (cpuIn.length) {
        cpuStat();
        drawer.appendChild(statsRow);
      }
      const note = el("div", "drawer-note");
      note.appendChild(document.createTextNode("Compute exact window statistics via CLI:"));
      note.appendChild(el("code", null, cliCmd));
      drawer.appendChild(note);
      return;
    }
    // A window nobody observed has no statistics, only the readings around it.
    const noGpu = cpuOnlyRun || (util.mean == null && !(win.observed_seconds > 0));
    const nothingObserved = noGpu && cpuIn.length === 0;
    if (noGpu && !cpuOnlyRun || nothingObserved) {
      const lead = el("p", "drawer-lead", (nothingObserved ? "No telemetry during these " : "No GPU telemetry during these ") + fmtDur(to - from) + (nothingObserved ? "." : "; the CPU was sampled."));
      const next = ticks.find(t => t.rel_s >= to && (cpuOnlyRun ? t.cpu_util_mean_pct != null : t.gpu_util_mean_pct != null));
      if (next) {
        const reading = cpuOnlyRun ? ("CPU " + next.cpu_util_mean_pct.toFixed(1) + "%") : ("GPU " + next.gpu_util_mean_pct.toFixed(1) + "%");
        lead.appendChild(document.createTextNode(" The first reading after it: " + reading + " at " + relLabel(next.rel_s) + "."));
      }
      drawer.appendChild(lead);
    }
    if (cpuOnlyRun || laneKey === "cpu") cpuStat();
    if (!noGpu) {
      const whParts = (win.gpu_energy_wh == null || suppressTotals) ? [ND, ""] : fmtEnergy(win.gpu_energy_wh).split(" ");
      stat("GPU mean · p95 (time-weighted)", util.mean == null ? ND : (util.mean.toFixed(1) + "% · " + util.p95.toFixed(0) + "%"), null,
        util.mean == null ? "No GPU utilization was observed in this window" : null);
      stat(
        "GPU energy",
        whParts[0] === ND ? ND : (lbPrefix + whParts[0]),
        whParts[1],
        suppressTotals
          ? "Not stated: allocation only partly observed in this window"
          : (winEvidence === "lower_bound" ? "Lower bound: telemetry has gaps in this window" : null)
      );
      stat("Mean power per GPU", win.gpu_power_mean_w == null ? ND : win.gpu_power_mean_w.toFixed(0), "W");
      const idleParts = (win.idle_gpu_seconds == null || suppressTotals) ? [ND, ""] : fmtGpuTime(win.idle_gpu_seconds).split(" ");
      stat(
        "Idle GPU time",
        idleParts[0] === ND ? ND : (lbPrefix + idleParts[0]),
        idleParts[1],
        suppressTotals
          ? "Not stated: allocation only partly observed in this window"
          : (win.idle_gpu_seconds != null ? (fmtHms(win.idle_gpu_seconds) + " of GPU-time" + (winEvidence === "lower_bound" ? " (lower bound)" : "")) : null)
      );
    }
    // Observed seconds are node-time: a stretch half the nodes reported
    // counts half.
    stat("Node-time covered", win.observed_seconds == null ? ND : (fmtDur(win.observed_seconds) + " of " + fmtDur(to - from)), null,
      "Seconds of the selection weighted by the share of nodes that reported");
    if (!noGpu) stat("GPU ticks", String(util.sample_count || 0), null, "GPU utilization readings the statistics above use");
    if (!cpuOnlyRun && hasCpu && laneKey !== "cpu" && cpuIn.length) cpuStat();
    drawer.appendChild(statsRow);
    const note = el("div", "drawer-note");
    const evidenceNote = suppressTotals
      ? "Allocation only partly observed in this window: totals suppressed · "
      : (winEvidence === "lower_bound" ? "Lower-bound telemetry in this window (gaps excluded) · " : "");
    note.appendChild(document.createTextNode(evidenceNote + "Computed in the browser by the rules of"));
    note.appendChild(el("code", null, cliCmd));
    drawer.appendChild(note);
  }

  function selectChartWindow(a, b) {
    // A window outside a zoomed view would select nothing visible.
    const needsReset = isZoomed() && (a < view.lo || b > view.hi);
    if (needsReset) applyTimeWindow(0, spanS);
    const placeBrush = () => {
      charts.forEach(c => {
        const l = c.valToPos(a, "x");
        const r = c.valToPos(b, "x");
        c.setSelect({ left: l, width: Math.max(2, r - l), top: 0, height: c.over.clientHeight }, false);
      });
    };
    // After resetting zoom, wait for uPlot to commit the new x-scale before
    // mapping values to brush pixel coordinates.
    if (needsReset && typeof requestAnimationFrame === "function") {
      requestAnimationFrame(placeBrush);
    } else {
      placeBrush();
    }
    showBrushWindow(a, b);
  }
  highlightWindow = (a, b) => {
    selectChartWindow(a, b);
    if (tlCard.scrollIntoView) tlCard.scrollIntoView({ behavior: "auto", block: "start" });
  };

  // Unified plot container so the phase ribbon, event markers, uPlot canvases
  // and state track always share one measured plot width on narrow viewports.
  const tlInner = el("div", "tl-inner");
  const initialPlotWidth = cardPlotWidth(tlCard);
  tlInner.style.width = initialPlotWidth + "px";
  tlCard.appendChild(tlInner);

  // Aligned interactive Phase Ribbon & Event Marker Strip.
  const mainPhases = (model.phase_bands || []).filter(b => b.track === "main");
  const phaseSegs = [];
  // A track with its name in the left gutter, beside the chart axes.
  const trackRow = (label, track) => {
    const row = el("div", "track-row");
    const name = el("span", "gutter-label", label);
    name.setAttribute("aria-hidden", "true");
    row.appendChild(name);
    row.appendChild(track);
    return row;
  };
  let evTrack = null, evLegend = null;
  // Event markers of the visible window. Markers that would sit closer than
  // EVENT_MERGE_PX share one, which counts them and shows the most severe
  // kind among them; the legend explains only what is drawn.
  function placeEvents() {
    if (!evTrack) return;
    const EVENT_MERGE_PX = 14;
    const RANK = { ordinary: 0, overrun: 1, failure: 2 };
    const px = Math.max(120, cardPlotWidth(tlCard) - yGutter() - plotPadRight()) / Math.max(1e-9, view.hi - view.lo);
    const groups = [];
    for (const e of timelineEvents) {
      if (e.rel < view.lo || e.rel > view.hi) continue;
      const last = groups[groups.length - 1];
      const mid = last ? (last.items[0].rel + last.items[last.items.length - 1].rel) / 2 : 0;
      if (last && (e.rel - mid) * px < EVENT_MERGE_PX) {
        last.items.push(e);
        if (RANK[e.kind] > RANK[last.kind]) last.kind = e.kind;
      } else {
        groups.push({ kind: e.kind, items: [e] });
      }
    }
    evTrack.textContent = "";
    const glyphs = { ordinary: "◆", overrun: "▲", failure: "●" };
    const shown = { count: null, ordinary: false, overrun: false, failure: false };
    for (const g of groups) {
      const n = g.items.length, first = g.items[0], last = g.items[n - 1];
      const text = n === 1 ? glyphs[g.kind] : (g.kind === "ordinary" ? String(n) : glyphs[g.kind] + n);
      const m = el("span", "ev-mark" + (g.kind === "overrun" ? " overrun" : (g.kind === "failure" ? " fail" : "")) + (n > 1 ? " ev-group" : ""), text);
      const describe = e => relLabel(e.rel) + " · " + utcStamp(e.ev.ts_unix) + " · " + e.ev.kind + (e.ev.service ? " · " + e.ev.service : "") + (e.ev.phase ? " (" + e.ev.phase + ")" : "");
      m.title = n > 1
        ? (n + " events · " + relRange(first.rel, last.rel) + " · " + Array.from(new Set(g.items.map(e => e.ev.kind))).join(", "))
        : describe(first);
      m.style.left = ((((first.rel + last.rel) / 2 - view.lo) / (view.hi - view.lo)) * 100).toFixed(4) + "%";
      evTrack.appendChild(m);
      if (g.kind !== "ordinary" || n === 1) shown[g.kind] = true;
      if (g.kind === "ordinary" && n > 1 && shown.count == null) shown.count = n;
    }
    const keys = [];
    if (shown.ordinary) keys.push("◆ event");
    if (shown.count != null) keys.push(shown.count + " = " + (NUMBER_WORDS[shown.count] || shown.count) + " events");
    if (shown.overrun) keys.push("▲ overrun");
    if (shown.failure) keys.push("● failure");
    evLegend.textContent = keys.join(" · ");
  }
  if (mainPhases.length > 0) {
    const pTrack = el("div", "phase-track");
    const phaseKeys = el("ol", "phase-legend");
    mainPhases.forEach((b, idx) => {
      const seg = el("button", "phase-seg" + (idx % 2 === 1 ? " odd" : "") + (b.overrun ? " overrun" : ""));
      seg.type = "button";
      const label = phaseDisplayName(b.name, startupIncomplete);
      const name = (b.overrun ? "▲ " : "") + label;
      const duration = fmtDur(b.duration_seconds);
      const energy = phaseEnergyText(b.gpu_energy_wh, phaseRowFor(b.track, b.name));
      // The accessible name starts with the visible label and goes on with
      // what a short segment has no room for.
      const facts = relRange(b.start_rel_s, b.end_rel_s) + (b.expect_idle_gpu ? ", planned idle" : "") + (b.overrun ? ", overrun" : "") + (label !== b.name ? ", phase " + b.name : "");
      const full = name + " " + duration + (energy ? " · " + energy : "") + ", " + facts;
      seg.title = full;
      seg.setAttribute("aria-label", full);
      const nameSpan = el("span", "p-name", name);
      const metaSpan = el("span", "p-meta", duration + (energy ? " · " + energy : ""));
      seg.appendChild(nameSpan);
      seg.appendChild(metaSpan);
      seg.addEventListener("click", () => selectChartWindow(b.start_rel_s, b.end_rel_s));
      pTrack.appendChild(time.span(seg, b.start_rel_s, b.end_rel_s));
      phaseSegs.push({ seg, nameSpan, metaSpan, name, duration, energy });
      const key = el("li", b.overrun ? "overrun" : null);
      const mark = el("span", "phase-key", String(idx + 1));
      mark.setAttribute("aria-hidden", "true");
      key.appendChild(mark);
      key.appendChild(document.createTextNode(name + " " + duration));
      phaseKeys.appendChild(key);
    });
    tlInner.appendChild(trackRow("Phases", pTrack));
    tlInner.appendChild(phaseKeys);
  }
  const timelineEvents = (model.events || [])
    .map(ev => ({ ev, rel: ev.ts_unix - model.t0_unix, kind: eventKind(ev) }))
    .filter(e => e.rel >= 0 && e.rel <= spanS)
    .sort((a, b) => a.rel - b.rel);
  if (timelineEvents.length > 0) {
    evTrack = el("div", "event-track");
    evTrack.setAttribute("role", "img");
    evTrack.setAttribute("aria-label", plural(timelineEvents.length, "event", "events") + " along the run; listed under Lifecycle & phase events below");
    evLegend = el("div", "event-legend");
    tlInner.appendChild(trackRow("Events", evTrack));
    tlInner.appendChild(evLegend);
  }

  // Declared and undeclared idle spans for the GPU lane wash and the state
  // track. A tick only some nodes reported says nothing about the fleet being
  // idle, and expected-idle phases are intersected with measured idle spans.
  const idleSpans = [];
  const declaredIdleSpans = [];
  let curIdle = null, curDeclaredIdle = null;
  for (let i = 0; i + 1 < ticks.length; i++) {
    const a = ticks[i], b = ticks[i + 1];
    const measuredIdle = a.gpu_util_mean_pct != null && a.gpu_util_mean_pct <= idleThresh && !inPartialSpan(a.rel_s);
    const inDeclared = (model.phase_bands || []).some(p => p.expect_idle_gpu && a.ts_unix >= p.start_unix && a.ts_unix < p.end_unix);
    const isUndec = measuredIdle && !inDeclared;
    const isDec = measuredIdle && inDeclared;
    if (isUndec) {
      if (curIdle && Math.abs(curIdle[1] - a.rel_s) < 1e-6) curIdle[1] = b.rel_s;
      else { if (curIdle) idleSpans.push(curIdle); curIdle = [a.rel_s, b.rel_s]; }
    } else if (curIdle) {
      idleSpans.push(curIdle); curIdle = null;
    }
    if (isDec) {
      if (curDeclaredIdle && Math.abs(curDeclaredIdle[1] - a.rel_s) < 1e-6) curDeclaredIdle[1] = b.rel_s;
      else { if (curDeclaredIdle) declaredIdleSpans.push(curDeclaredIdle); curDeclaredIdle = [a.rel_s, b.rel_s]; }
    } else if (curDeclaredIdle) {
      declaredIdleSpans.push(curDeclaredIdle); curDeclaredIdle = null;
    }
  }
  if (curIdle) idleSpans.push(curIdle);
  if (curDeclaredIdle) declaredIdleSpans.push(curDeclaredIdle);

  const samplingNote = el("div", "sampling-note",
    !sampled
      ? ""
      : ("Sampled every " + fmtSecs(dt) + " (median " + (sampling.median_dt_s ? sampling.median_dt_s.toFixed(1) + "s" : ND)
        + ", " + plural(sampling.sample_count || 0, "sample", "samples") + ") · changes shorter than " + fmtSecs(nyquist) + " can be missed · UTC"
        + (model.prebucketed ? " · display pre-bucketed from " + model.raw_tick_count + " ticks" : "")));
  samplingNote.title = (summary.parsed_jsonl_lines || 0) + " telemetry rows read, " + (summary.skipped_jsonl_lines || 0) + " skipped";
  const appMetrics = model.app_metrics || [];
  const validTimePts = m => (m.points || []).filter(p => p.rel_s != null && p.value != null && isFinite(p.value));
  const isTimeSeries = m => m.time_basis !== "step_indexed" && validTimePts(m).length >= 2;
  const isStepSeries = m => !isTimeSeries(m) && (m.points || []).length >= 2;
  const timeAlignedApp = appMetrics.filter(isTimeSeries);
  const stepIndexedApp = appMetrics.filter(isStepSeries);
  const scalarApp = appMetrics.filter(m => (m.points || []).length === 1);
  const APP_COLORS = ["--series-3", "--series-4", "--series-0", "--series-2", "--series-1"];
  const buildScalarAppGrid = (metrics, colorOffset, onJump) => {
    const grid = el("div", "app-scalar-grid");
    metrics.forEach((metric, i) => {
      const colorVar = APP_COLORS[(colorOffset + i) % APP_COLORS.length];
      const pt = (metric.points || [])[0] || {};
      const jumpable = onJump && pt.rel_s != null && isFinite(pt.rel_s);
      const card = el(jumpable ? "button" : "div", "app-scalar-card" + (jumpable ? " clickable" : ""));
      if (jumpable) card.type = "button";
      const nameRow = el("div", "app-scalar-name");
      const pip = el("span", "lane-pip");
      pip.style.background = "var(" + colorVar + ")";
      nameRow.appendChild(pip);
      const dirArrow = metric.direction === "lower_is_better" ? " ↓" : (metric.direction === "higher_is_better" ? " ↑" : "");
      nameRow.appendChild(document.createTextNode(metric.name + dirArrow));
      card.appendChild(nameRow);
      card.appendChild(el("div", "app-scalar-val", fmtAppVal(metric.last, metric.unit)));
      const meta = [];
      if (pt.rel_s != null && isFinite(pt.rel_s)) meta.push("@ " + relLabel(pt.rel_s));
      if (pt.step != null) meta.push("step " + pt.step);
      if (metric.service) meta.push(metric.service);
      meta.push(metric.source === "sidecar" ? "sidecar" : "log extract");
      meta.push("n=1");
      card.appendChild(el("div", "app-scalar-meta", meta.join(" · ")));
      if (jumpable) {
        card.title = "Recorded at " + relLabel(pt.rel_s) + " · click to jump cursor on timeline";
        card.addEventListener("click", () => onJump(pt.rel_s));
      }
      grid.appendChild(card);
    });
    return grid;
  };
  const tooltip = document.getElementById("hpc-tooltip");
  let cursorIdx = 0;
  if (typeof uPlot !== "undefined" && xs.length >= 2) {
    const sync = uPlot.sync("hpc-sync");
    const withUnit = (v, unit, digits) => v == null ? ND : (v.toFixed(digits) + (unit === "%" ? "%" : " " + unit));
    // Time-weighted p50/p95 matching the summary and receipt (`ANA-12`).
    const triple = (p50, p95, peak, unit) => "p50 " + withUnit(p50, unit, 0) + " · p95 " + withUnit(p95, unit, 0) + " · peak " + withUnit(peak, unit, 0);
    const vramCap = vTotal;
    const pwrCap = pcts.power_limit_w;
    const maxPwr = niceMax(Math.max(maxOf(pwrY, 10), pwrCap || 0) * 1.12);
    const maxVram = niceMax(Math.max(maxOf(vramGibY, 1), vramCap || 0) * 1.12);
    const pctSplits = [0, 25, 50, 75, 100];
    const pwrAtCap = pcts.power_peak != null && pwrCap != null && pwrCap > 0 && pcts.power_peak >= pwrCap * 0.99 && pcts.power_peak <= pwrCap * 1.05;
    const pwrPeakText = pwrAtCap
      ? (pwrCap.toFixed(0) + " W (at the " + pwrCap.toFixed(0) + " W cap)")
      : withUnit(pcts.power_peak, "W", 0);
    const pwrP50 = pwrAtCap && pcts.power_p50 != null ? Math.min(pcts.power_p50, pwrCap) : pcts.power_p50;
    const pwrP95 = pwrAtCap && pcts.power_p95 != null ? Math.min(pcts.power_p95, pwrCap) : pcts.power_p95;
    const pwrStats = "p50 " + withUnit(pwrP50, "W", 0) + " · p95 " + withUnit(pwrP95, "W", 0) + " · peak " + pwrPeakText;
    const lanes = [
      { key: "gpu", title: "GPU Compute Utilization", unit: "%", y: gpuY, colorVar: "--tel-useful", fill: hasSpread ? null : [0.20, 0.16], range: [0, 100], splits: pctSplits, stats: triple(pcts.gpu_p50, gu.p95 != null ? gu.p95 : pcts.gpu_p95, pcts.gpu_peak, "%"), height: 112, isGpu: true, envelope: hasSpread },
      { key: "pwr", title: "GPU Power Draw", unit: "W", unitNote: partialScope ? "sum of the observed GPUs" : "sum of all GPUs", y: pwrY, colorVar: "--tel-power", fill: [0.16, 0.14], range: [0, maxPwr], splits: [0, maxPwr / 2, maxPwr], stats: pwrStats, cap: pwrCap, capLabel: pwrCap != null ? ("power cap " + pwrCap.toFixed(0) + " W") : null, height: 90, fleetSum: true },
      { key: "cpu", title: "CPU Utilization", unit: "%", y: cpuY, colorVar: "--text-secondary", fill: null, range: [0, 100], splits: [0, 50, 100], stats: triple(pcts.cpu_p50, pcts.cpu_p95, pcts.cpu_peak, "%"), height: 90 }
    ];
    if (vramGibY.some(v => v != null)) {
      lanes.splice(1, 0, {
        key: "vram", title: "GPU Memory Used", unit: "GiB", unitNote: partialScope ? "sum of the observed GPUs" : "sum of all GPUs", y: vramGibY, colorVar: "--series-0", fill: [0.14, 0.12], range: [0, maxVram], splits: [0, maxVram / 2, maxVram],
        stats: "peak " + withUnit(vUsed, "GiB", 1) + (vramCap != null ? " of " + withUnit(vramCap, "GiB", 0) : ""),
        cap: vramCap, capLabel: vramCap != null ? ("capacity " + vramCap.toFixed(0) + " GiB") : null, height: 90, fleetSum: true
      });
    }
    // A run without GPU telemetry shows its CPU chart alone, not empty GPU charts.
    if (cpuOnlyRun) lanes.splice(0, lanes.length, ...lanes.filter(l => l.key === "cpu"));
    // The gaps each chart hatches, and which of them it labels: the GPU chart
    // labels the gaps of its collector, the CPU chart those of the CPU
    // collector that no label above it already explains.
    for (const lane of lanes) {
      if (lane.key === "cpu" && cpuOnlyRun) {
        lane.gaps = { outage: cpuOutageSpans, partial: cpuPartialSpans, tagOutage: () => true, tagPartial: () => true };
      } else if (lane.key === "cpu") {
        lane.gaps = { outage: cpuOutageSpans, partial: cpuPartialSpans, tagOutage: g => !overlapsAny(g, outageSpans), tagPartial: g => !overlapsAny(g, partialSpans) };
      } else {
        lane.gaps = { outage: outageSpans, partial: partialSpans, tagOutage: () => !!lane.isGpu, tagPartial: () => !!lane.isGpu };
      }
    }
    // What a lane shows at one tick: the value, or why there is none.
    const laneReading = (lane, idx) => {
      const v = lane.y[idx];
      if (v != null) return v.toFixed(lane.unit === "W" ? 0 : 1) + " " + lane.unit;
      if (lane.fleetSum && inPartialSpan(xs[idx])) return ND + " " + partialNodesLabel + " reported";
      return ND + " not observed";
    };

    const laneValEls = [];
    const width = initialPlotWidth;
    lanes.forEach((lane, laneIdx) => {
      const isBottom = laneIdx === lanes.length - 1 && timeAlignedApp.length === 0;
      const laneDiv = el("div", "lane");
      const lHead = el("div", "lane-head");
      const lTitle = el("span", "lane-title");
      const pip = el("span", "lane-pip");
      pip.style.background = "var(" + lane.colorVar + ")";
      lTitle.appendChild(pip);
      lTitle.appendChild(document.createTextNode(lane.title));
      lTitle.appendChild(el("span", "lane-unit", "(" + lane.unit + (lane.unitNote ? ", " + lane.unitNote : "") + (lane.envelope ? ", band = min–max across GPUs" : "") + ")"));
      const right = el("span", "lane-right");
      const lVal = el("span", "lane-val");
      right.appendChild(lVal);
      right.appendChild(el("span", "lane-stats", lane.stats));
      laneValEls.push({ el: lVal, lane });
      lHead.appendChild(lTitle);
      lHead.appendChild(right);
      laneDiv.appendChild(lHead);
      const box = el("div", "chart-box");
      laneDiv.appendChild(box);
      tlInner.appendChild(laneDiv);

      const drawPlugin = {
        hooks: {
          drawClear: [u => {
            const ctx = u.ctx;
            const left = u.bbox.left, top = u.bbox.top, w = u.bbox.width, h = u.bbox.height;
            ctx.save();
            ctx.beginPath();
            ctx.rect(left, top, w, h);
            ctx.clip();
            // Phase zebra bands & subtle vertical phase dividers.
            const ink = css("--text-primary");
            mainPhases.forEach((p, idx) => {
              const x0 = u.valToPos(p.start_rel_s, "x", true);
              const x1 = u.valToPos(p.end_rel_s, "x", true);
              if (idx % 2 === 1 && x1 > x0) {
                ctx.fillStyle = withAlpha(ink, isDarkActive() ? 0.03 : 0.025);
                ctx.fillRect(x0, top, x1 - x0, h);
              }
              if (idx > 0) {
                ctx.strokeStyle = withAlpha(ink, isDarkActive() ? 0.14 : 0.10);
                ctx.lineWidth = 1;
                ctx.setLineDash([3, 3]);
                ctx.beginPath();
                ctx.moveTo(x0, top);
                ctx.lineTo(x0, top + h);
                ctx.stroke();
                ctx.setLineDash([]);
              }
            });
            // Subtle undeclared idle wash on GPU lane only.
            if (lane.isGpu) {
              const amb = css("--tel-undeclared-idle");
              ctx.fillStyle = withAlpha(amb, isDarkActive() ? 0.14 : 0.11);
              for (const sp of idleSpans) {
                const x0 = u.valToPos(sp[0], "x", true);
                const x1 = u.valToPos(sp[1], "x", true);
                if (x1 > x0) ctx.fillRect(x0, top, x1 - x0, h);
              }
            }
            // Shaded min..max envelope across GPUs behind the fleet mean.
            if (lane.envelope) {
              ctx.fillStyle = withAlpha(css(lane.colorVar), isDarkActive() ? 0.24 : 0.17);
              let i = 0;
              while (i < xs.length) {
                while (i < xs.length && (gpuMin[i] == null || gpuMax[i] == null)) i++;
                const start = i;
                while (i < xs.length && gpuMin[i] != null && gpuMax[i] != null) i++;
                if (i - start >= 2) {
                  ctx.beginPath();
                  for (let k = start; k < i; k++) {
                    const x = u.valToPos(xs[k], "x", true);
                    const y = u.valToPos(gpuMax[k], "y", true);
                    if (k === start) ctx.moveTo(x, y); else ctx.lineTo(x, y);
                  }
                  for (let k = i - 1; k >= start; k--) ctx.lineTo(u.valToPos(xs[k], "x", true), u.valToPos(gpuMin[k], "y", true));
                  ctx.closePath();
                  ctx.fill();
                }
              }
            }
            // Hatch over the telemetry gaps of the collector that feeds this
            // chart, with dashed edges and a tag where the chart labels them:
            // dense where nobody observed, sparse where only some nodes
            // reported.
            const bd = css("--border-control");
            const dpr = dprOf();
            const drawGaps = (spans, pattern, tagsFor, tagged) => {
              for (const g of spans) {
                const x0 = u.valToPos(g.start, "x", true);
                const x1 = u.valToPos(g.end, "x", true);
                if (!(x1 > x0)) continue;
                ctx.fillStyle = pattern;
                ctx.fillRect(x0, top, x1 - x0, h);
                ctx.strokeStyle = withAlpha(bd, 0.6);
                ctx.lineWidth = 1;
                ctx.setLineDash([3, 3]);
                ctx.beginPath();
                ctx.moveTo(x0, top); ctx.lineTo(x0, top + h);
                ctx.moveTo(x1, top); ctx.lineTo(x1, top + h);
                ctx.stroke();
                ctx.setLineDash([]);
                if (!tagged(g)) continue;
                // The longest tag that fits between the edges.
                ctx.font = chartFont(11 * dpr);
                const avail = (x1 - x0) - 8 * dpr;
                let tag = null, tw = 0;
                for (const candidate of tagsFor(g)) {
                  tw = ctx.measureText(candidate).width + 14 * dpr;
                  if (tw <= avail) { tag = candidate; break; }
                }
                if (!tag) continue;
                const tx = (x0 + x1) / 2 - tw / 2;
                const ty = top + 6 * dpr;
                const th = 18 * dpr;
                ctx.fillStyle = css("--surface-card");
                ctx.fillRect(tx, ty, tw, th);
                ctx.strokeStyle = css("--border-hairline");
                ctx.strokeRect(tx, ty, tw, th);
                ctx.fillStyle = css("--text-secondary");
                ctx.textAlign = "center";
                ctx.textBaseline = "middle";
                ctx.fillText(tag, (x0 + x1) / 2, ty + th / 2);
              }
            };
            drawGaps(lane.gaps.outage, makeHatchPattern(ctx, false), g => ["no telemetry · " + fmtDur(g.end - g.start), "no telemetry"], lane.gaps.tagOutage);
            drawGaps(lane.gaps.partial, makeHatchPattern(ctx, true), g => ["partial telemetry · " + g.nodes + " · " + fmtDur(g.end - g.start), "partial · " + g.nodes, "partial"], lane.gaps.tagPartial);
            ctx.restore();
          }],
          drawAxes: [u => {
            const ctx = u.ctx;
            const dpr = dprOf();
            const y0 = u.valToPos(0, "y", true);
            if (y0 < u.bbox.top - 1 || y0 > u.bbox.top + u.bbox.height + 1) return;
            ctx.save();
            ctx.strokeStyle = css("--border-control");
            ctx.lineWidth = dpr;
            ctx.beginPath();
            ctx.moveTo(u.bbox.left, y0);
            ctx.lineTo(u.bbox.left + u.bbox.width, y0);
            ctx.stroke();
            ctx.restore();
          }],
          drawSeries: [(u, sidx) => {
            if (sidx !== 1) return;
            const ys = u.data[1];
            const dpr = dprOf();
            const ctx = u.ctx;
            ctx.save();
            ctx.beginPath();
            ctx.rect(u.bbox.left, u.bbox.top - 4 * dpr, u.bbox.width, u.bbox.height + 8 * dpr);
            ctx.clip();
            ctx.fillStyle = css(lane.colorVar);
            for (let i = 0; i < ys.length; i++) {
              if (ys[i] == null) continue;
              const hasLeft = i > 0 && ys[i - 1] != null;
              const hasRight = i + 1 < ys.length && ys[i + 1] != null;
              const prevGap = i > 0 && ys[i - 1] == null;
              const nextGap = i + 1 < ys.length && ys[i + 1] == null;
              const isolated = !hasLeft && !hasRight;
              if (isolated || (hasLeft && nextGap) || (hasRight && prevGap)) {
                const cx = u.valToPos(u.data[0][i], "x", true);
                const cy = u.valToPos(ys[i], "y", true);
                ctx.beginPath();
                ctx.arc(cx, cy, 2.8 * dpr, 0, Math.PI * 2);
                ctx.fill();
              }
            }
            ctx.restore();
          }],
          // Dashed capacity line (VRAM total, board power cap) with its label.
          draw: [u => {
            if (lane.cap == null || !isFinite(lane.cap)) return;
            const ctx = u.ctx;
            const dpr = dprOf();
            const y = u.valToPos(lane.cap, "y", true);
            if (y < u.bbox.top - 1 || y > u.bbox.top + u.bbox.height + 1) return;
            ctx.save();
            ctx.strokeStyle = css("--text-secondary");
            ctx.lineWidth = dpr;
            ctx.setLineDash([5 * dpr, 4 * dpr]);
            ctx.beginPath();
            ctx.moveTo(u.bbox.left, y);
            ctx.lineTo(u.bbox.left + u.bbox.width, y);
            ctx.stroke();
            ctx.setLineDash([]);
            ctx.font = chartFont(10.5 * dpr);
            ctx.fillStyle = css("--text-secondary");
            ctx.textAlign = "right";
            ctx.textBaseline = "bottom";
            ctx.fillText(lane.capLabel || "", u.bbox.left + u.bbox.width - 4 * dpr, y - 2 * dpr);
            ctx.restore();
          }]
        }
      };

      const opts = {
        width,
        height: lane.height + (isBottom ? 22 : 0),
        padding: [8, plotPadRight, 0, 0],
        legend: { show: false },
        axes: [makeXAxis(isBottom, v => isNarrowPage() ? relLabel(v) : (relLabel(v) + "\n" + fmtClock(model.t0_unix + v)), 2), makeYAxis(lane.unit === "GiB" ? "G" : lane.unit, lane.splits)],
        cursor: {
          sync: { key: sync.key },
          y: false,
          drag: { x: true, y: false, setScale: false },
          // Double-click resets the zoom of every chart and track, not the scale of this chart alone.
          bind: { dblclick: () => () => { resetZoom(); } },
          points: { size: 7, width: 2, fill: () => css("--surface-card") }
        },
        scales: { x: { time: false }, y: { range: lane.range } },
        series: [
          { label: "t (+s)" },
          {
            label: lane.title,
            stroke: () => css(lane.colorVar),
            fill: lane.fill ? topFade(lane.colorVar, lane.fill[0], lane.fill[1]) : undefined,
            width: lane.key === "cpu" ? 1.5 : 1.9,
            spanGaps: false,
            points: { show: false }
          }
        ],
        plugins: [drawPlugin],
        hooks: {
          setSelect: [u => {
            if (u.select.width > 4) {
              showBrushWindow(u.posToVal(u.select.left, "x"), u.posToVal(u.select.left + u.select.width, "x"), lane.key);
            }
          }],
          setCursor: [u => {
            const idx = u.cursor.idx;
            if (idx == null || idx < 0 || idx >= xs.length) {
              laneValEls.forEach(item => { item.el.textContent = ""; });
              if (tooltip) tooltip.classList.add("hidden");
              return;
            }
            cursorIdx = idx;
            const tRel = xs[idx];
            const phase = mainPhases.find(p => tRel >= p.start_rel_s && tRel <= p.end_rel_s);
            laneValEls.forEach(item => {
              item.el.textContent = relLabel(tRel) + " · " + laneReading(item.lane, idx);
            });
            if (tooltip && u.cursor.left > 0 && laneIdx === 0) {
              tooltip.textContent = "";
              tooltip.appendChild(el("div", "tt-head", relLabel(tRel) + " · " + utcStamp(model.t0_unix + tRel) + (phase ? (" · " + phase.name) : "")));
              for (const item of laneValEls) {
                const row = el("div", "tt-row");
                const lbl = el("span", "tt-lbl");
                const p = el("span", "lane-pip");
                p.style.background = "var(" + item.lane.colorVar + ")";
                lbl.appendChild(p);
                lbl.appendChild(document.createTextNode(item.lane.title.replace("GPU ", "")));
                row.appendChild(lbl);
                row.appendChild(el("span", "tt-val", laneReading(item.lane, idx)));
                tooltip.appendChild(row);
              }
              if (hasSpread && gpuMin[idx] != null && gpuMax[idx] != null) {
                const row = el("div", "tt-row");
                row.appendChild(el("span", "tt-lbl", "GPU spread"));
                row.appendChild(el("span", "tt-val", gpuMin[idx].toFixed(0) + "–" + gpuMax[idx].toFixed(0) + " %"));
                tooltip.appendChild(row);
              }
              tooltip.classList.remove("hidden");
              const rect = u.over.getBoundingClientRect();
              const tx = Math.max(8, Math.min(window.innerWidth - tooltip.offsetWidth - 12, rect.left + u.cursor.left + 14));
              const ty = Math.max(12, Math.min(window.innerHeight - 170, rect.top + 8));
              tooltip.style.left = tx + "px";
              tooltip.style.top = ty + "px";
            }
          }]
        }
      };
      const chart = new uPlot(opts, [xs, lane.y], box);
      charts.push(chart);
      activeCharts.push({ chart, host: tlCard, syncEl: laneIdx === 0 ? tlInner : null, height: opts.height });
    });

    // Synchronized Application Metrics lanes (time-aligned, AppReported provenance).
    if (timeAlignedApp.length > 0) {
      tlInner.appendChild(appMetricsHeading());
      timeAlignedApp.forEach((metric, mIdx) => {
        const isBottom = mIdx === timeAlignedApp.length - 1;
        const colorVar = APP_COLORS[mIdx % APP_COLORS.length];
        const pts = (metric.points || []).filter(p => p.rel_s != null && p.value != null && isFinite(p.value));
        const appXs = pts.map(p => p.rel_s);
        const appYs = pts.map(p => p.value);
        const appSteps = pts.map(p => p.step);
        const appAxis = appMetricAxis(appYs);
        const range = appAxis.range;
        const splits = appAxis.splits;
        const laneDiv = el("div", "lane");
        const lHead = el("div", "lane-head");
        const lTitle = el("span", "lane-title");
        const pip = el("span", "lane-pip");
        pip.style.background = "var(" + colorVar + ")";
        lTitle.appendChild(pip);
        lTitle.appendChild(document.createTextNode(metric.name));
        const metaBits = [];
        if (metric.unit) metaBits.push(metric.unit);
        if (metric.service) metaBits.push(metric.service);
        metaBits.push(metric.source === "sidecar" ? "sidecar" : "log extract");
        lTitle.appendChild(el("span", "lane-unit", "(" + metaBits.join(" · ") + ")"));
        const right = el("span", "lane-right");
        const lVal = el("span", "lane-val");
        right.appendChild(lVal);
        const dirArrow = metric.direction === "lower_is_better" ? " ↓" : (metric.direction === "higher_is_better" ? " ↑" : "");
        right.appendChild(el("span", "lane-stats",
          "first " + fmtAppVal(metric.first, metric.unit) + " → last " + fmtAppVal(metric.last, metric.unit) + dirArrow
          + " · min " + fmtAppVal(metric.min, null) + " · max " + fmtAppVal(metric.max, null)
          + " (n=" + metric.count + ")"));
        lHead.appendChild(lTitle);
        lHead.appendChild(right);
        laneDiv.appendChild(lHead);
        const box = el("div", "chart-box");
        laneDiv.appendChild(box);
        tlInner.appendChild(laneDiv);

        const appPlugin = {
          hooks: {
            drawClear: [u => {
              const ctx = u.ctx;
              const left = u.bbox.left, top = u.bbox.top, w = u.bbox.width, h = u.bbox.height;
              ctx.save();
              ctx.beginPath();
              ctx.rect(left, top, w, h);
              ctx.clip();
              const ink = css("--text-primary");
              mainPhases.forEach((p, idx) => {
                const x0 = u.valToPos(p.start_rel_s, "x", true);
                const x1 = u.valToPos(p.end_rel_s, "x", true);
                if (idx % 2 === 1 && x1 > x0) {
                  ctx.fillStyle = withAlpha(ink, isDarkActive() ? 0.03 : 0.025);
                  ctx.fillRect(x0, top, x1 - x0, h);
                }
                if (idx > 0) {
                  ctx.strokeStyle = withAlpha(ink, isDarkActive() ? 0.14 : 0.10);
                  ctx.lineWidth = 1;
                  ctx.setLineDash([3, 3]);
                  ctx.beginPath();
                  ctx.moveTo(x0, top);
                  ctx.lineTo(x0, top + h);
                  ctx.stroke();
                  ctx.setLineDash([]);
                }
              });
              ctx.restore();
            }],
            drawAxes: [u => {
              if (!(range[0] <= 0 && range[1] >= 0)) return;
              const ctx = u.ctx;
              const dpr = dprOf();
              const y0 = u.valToPos(0, "y", true);
              if (y0 < u.bbox.top - 1 || y0 > u.bbox.top + u.bbox.height + 1) return;
              ctx.save();
              ctx.strokeStyle = css("--border-control");
              ctx.lineWidth = dpr;
              ctx.beginPath();
              ctx.moveTo(u.bbox.left, y0);
              ctx.lineTo(u.bbox.left + u.bbox.width, y0);
              ctx.stroke();
              ctx.restore();
            }]
          }
        };
        const appOpts = {
          width,
          height: 92 + (isBottom ? 18 : 0),
          padding: [8, plotPadRight, 0, 0],
          legend: { show: false },
          axes: [
            makeXAxis(isBottom, v => isNarrowPage() ? relLabel(v) : (relLabel(v) + "\n" + fmtClock(model.t0_unix + v)), 2),
            {
              stroke: () => css("--text-muted"),
              font: chartFont(10),
              size: yGutter,
              splits: () => splits,
              grid: { stroke: () => css("--border-hairline"), width: 1 },
              ticks: { show: false },
              values: (_u, vals) => vals.map(v => fmtAppVal(v, null))
            }
          ],
          cursor: {
            sync: { key: sync.key },
            y: false,
            drag: { x: true, y: false, setScale: false },
            bind: { dblclick: () => () => { resetZoom(); } },
            points: { size: 7, width: 2, fill: () => css("--surface-card") }
          },
          scales: { x: { time: false, min: 0, max: spanS }, y: { range } },
          series: [
            { label: "t (+s)" },
            {
              label: metric.name,
              stroke: () => css(colorVar),
              fill: topFade(colorVar, 0.14, 0.12),
              width: 1.9,
              spanGaps: true,
              points: { show: pts.length <= 40, size: 4.5 }
            }
          ],
          plugins: [appPlugin],
          hooks: {
            setSelect: [u => {
              if (u.select.width > 4) {
                showBrushWindow(u.posToVal(u.select.left, "x"), u.posToVal(u.select.left + u.select.width, "x"), "app:" + metric.name);
              }
            }],
            setCursor: [u => {
              const idx = u.cursor.idx;
              if (idx == null || idx < 0 || idx >= appXs.length) {
                lVal.textContent = "";
                return;
              }
              const st = appSteps[idx];
              lVal.textContent = relLabel(appXs[idx]) + " · " + fmtAppVal(appYs[idx], metric.unit) + (st != null ? (" (step " + st + ")") : "");
            }]
          }
        };
        const chart = new uPlot(appOpts, [appXs, appYs], box);
        charts.push(chart);
        activeCharts.push({ chart, host: tlCard, syncEl: null, height: appOpts.height });
      });
    }

    // 10px State Track aligned directly beneath the charts.
    const cpuOnly = !ticks.some(t => t.gpu_util_mean_pct != null || t.gpu_power_total_w != null || t.vram_used_mib != null)
      && !(model.coverage_windows || []).some(cw => cw.collector === "gpu" && cw.observed_fraction > 0);
    const stWrap = el("div", "state-track-wrap");
    const stTrack = el("div", "state-track");
    stTrack.setAttribute("role", "img");
    const largestGap = outageSpans.reduce((a, g) => (!a || g.end - g.start > a.end - a.start) ? g : a, null);
    stTrack.setAttribute("aria-label", (cpuOnly ? "CPU" : "GPU") + " state: "
      + (uptimeText == null ? "telemetry coverage not recorded" : "measured " + uptimeText)
      + (!largestGap ? ", no gaps"
        : (outageSpans.length === 1
          ? ", one " + fmtDur(largestGap.end - largestGap.start) + " gap at " + relLabel(largestGap.start)
          : ", " + outageSpans.length + " gaps, the longest " + fmtDur(largestGap.end - largestGap.start) + " at " + relLabel(largestGap.start)))
      + "; see Data tables below");
    // A slight overlap hides sub-pixel seams between adjacent segments.
    const addSeg = (s0, s1, cls, title) => {
      if (!(s1 > s0)) return;
      const d = el("div", "state-seg " + cls);
      d.setAttribute("aria-hidden", "true");
      if (title) d.title = title;
      stTrack.appendChild(time.span(d, s0, s1, { overlap: 0.1 }));
    };
    // Observed stretches start neutral. Only where GPU utilization was read
    // and stayed above the idle threshold does a stretch turn to the
    // "above idle" colour: power or memory readings alone say nothing about
    // compute, and utilization alone does not prove useful work.
    const obsCls = cpuOnly ? "sw-cpu-observed" : "sw-observed";
    const observedSpans = [];
    for (const cw of (model.coverage_windows || [])) {
      if (!(cw.observed_fraction > 0) || !(cw.end_rel_s > cw.start_rel_s)) continue;
      const last = observedSpans[observedSpans.length - 1];
      if (last && Math.abs(last.end - cw.start_rel_s) < 1e-6) last.end = Math.max(last.end, cw.end_rel_s);
      else observedSpans.push({ start: cw.start_rel_s, end: cw.end_rel_s });
    }
    for (const sp of observedSpans) {
      addSeg(sp.start, sp.end, obsCls, cpuOnly ? null : ("Observed · " + relRange(sp.start, sp.end)));
    }
    const busySpans = [];
    if (!cpuOnly) {
      for (let i = 0; i + 1 < ticks.length; i++) {
        const a = ticks[i], b = ticks[i + 1];
        if (!(a.gpu_util_mean_pct != null && a.gpu_util_mean_pct > idleThresh) || inPartialSpan(a.rel_s)) continue;
        const last = busySpans[busySpans.length - 1];
        if (last && Math.abs(last[1] - a.rel_s) < 1e-6) last[1] = b.rel_s; else busySpans.push([a.rel_s, b.rel_s]);
      }
      for (const sp of busySpans) addSeg(sp[0], sp[1], "sw-useful", "Above idle threshold · " + relRange(sp[0], sp[1]));
      for (const sp of declaredIdleSpans) addSeg(sp[0], sp[1], "sw-declared", "Planned idle · " + relRange(sp[0], sp[1]));
      for (const sp of idleSpans) addSeg(sp[0], sp[1], "sw-undeclared", "Unplanned idle · " + relRange(sp[0], sp[1]));
    }
    // The track describes the primary collector, and says so: a CPU-only gap
    // is not marked here, and a GPU-only gap leaves the CPU chart unhatched.
    for (const sp of partialSpans) addSeg(sp.start, sp.end, "sw-partial", "Partial " + primaryTelemetry + " (" + sp.nodes + ") · " + relRange(sp.start, sp.end));
    for (const sp of outageSpans) addSeg(sp.start, sp.end, "swatch-hatch", "No " + primaryTelemetry + " · " + relRange(sp.start, sp.end));
    stWrap.appendChild(stTrack);
    const stLeg = el("div", "state-legend");
    const legendItems = cpuOnly
      ? [["sw-cpu-observed", "CPU observed (no GPU)"]]
      : [["sw-useful", "GPU above idle (> " + idleThresh + "%)"], ["sw-declared", "Planned idle"], ["sw-undeclared", "Unplanned idle"]];
    const inObserved = rel => inSortedSpan(observedSpans, rel);
    const someNoUtil = ticks.some((t, i) => i + 1 < ticks.length && t.gpu_util_mean_pct == null && inObserved(t.rel_s) && !inPartialSpan(t.rel_s));
    if (!cpuOnly && !hasGpuUtil) legendItems.splice(0, 3, ["sw-observed", "GPU observed, utilization not reported"]);
    else if (!cpuOnly && someNoUtil) legendItems.splice(3, 0, ["sw-observed", "Observed, no utilization reading"]);
    if (partialSpans.length) legendItems.push(["sw-partial", "Partial telemetry (" + partialNodesLabel + ")"]);
    legendItems.push(["swatch-hatch", "Not observed"]);
    for (const [cls, lbl] of legendItems) {
      const it = el("span", "state-legend-item");
      it.appendChild(el("span", "swatch " + cls));
      it.appendChild(document.createTextNode(lbl));
      stLeg.appendChild(it);
    }
    const stFoot = el("div", "state-foot");
    stFoot.appendChild(stLeg);
    stFoot.appendChild(samplingNote);
    stWrap.appendChild(stFoot);
    tlInner.appendChild(stWrap);
    if (scalarApp.length > 0 && stepIndexedApp.length === 0) {
      const sw = el("div", "app-scalar-wrap");
      if (timeAlignedApp.length > 0) sw.appendChild(el("h3", "app-scalar-head", "Single-sample readouts"));
      else tlInner.appendChild(appMetricsHeading());
      sw.appendChild(buildScalarAppGrid(scalarApp, timeAlignedApp.length, rel => {
        if (!charts.length || xs.length < 2 || rel < 0 || rel > spanS) return;
        const needsReset = isZoomed() && (rel < view.lo || rel > view.hi);
        if (needsReset) applyTimeWindow(0, spanS);
        const placeCursor = () => {
          charts.forEach(c => {
            const left = c.valToPos(rel, "x");
            if (isFinite(left) && left >= 0) c.setCursor({ left, top: 10 });
          });
        };
        if (needsReset && typeof requestAnimationFrame === "function") requestAnimationFrame(placeCursor);
        else placeCursor();
      }));
      tlInner.appendChild(sw);
    }
    tlCard.addEventListener("mouseleave", () => { if (tooltip) tooltip.classList.add("hidden"); });
  } else {
    const still = "Service lifecycle" + (appMetrics.length > 0 ? " and app metrics" : "") + " below " + (appMetrics.length > 0 ? "are" : "is") + " still available.";
    tlCard.appendChild(el("p", "empty-note", sampled
      ? ("Only " + plural(sampling.sample_count, "telemetry sample was", "telemetry samples were") + " recorded for this run, too few to draw a chart. " + still)
      : ((metricsEnabled ? "No GPU or CPU telemetry was recorded for this run" : "Metrics were off for this run") + ", so there is nothing to chart. " + still)));
    if (sampled) {
      samplingNote.classList.add("tl-foot");
      tlCard.appendChild(samplingNote);
    }
  }
  if ((model.device_heatmap || []).length) {
    tlCard.appendChild(el("hr", "track-divider"));
    const heatEl = renderHeatmap(model.device_heatmap, spanS, time, relLabel);
    if (model.device_heatmap.length > 1) {
      tlCard.appendChild(heatEl);
    } else {
      // A single-GPU run already plots that GPU in the main timeline; keep
      // the per-device strip one click away without duplicating the chart.
      const hmDet = el("details", "sub-fold");
      hmDet.appendChild(el("summary", null, "Per-device GPU breakdown (1 GPU)"));
      hmDet.appendChild(heatEl);
      tlCard.appendChild(hmDet);
    }
  }
  // Charts and tracks start on the same window: the whole run.
  applyTimeWindow(0, spanS);

  const filesCard = renderFiles(model, failed && (model.log_findings || []).length > 0);
  openLog = (label, e) => filesCard.openFindings(label, e);

  // Lifecycle & phase events, collapsed by default (hover syncs the chart
  // cursor). A long list shows its first and its last page, so the end of
  // a retry-heavy run, often its failure, is never cut off; the filter
  // narrows it to failures, one service or one phase.
  if ((model.events || []).length > 0) {
    const all = model.events;
    const PAGE = 100;
    const det = el("details", "tl-events");
    const failures = all.filter(ev => eventKind(ev) !== "ordinary");
    det.appendChild(el("summary", null, "Lifecycle & phase events (" + all.length + (failures.length ? " · " + plural(failures.length, "failure or warning", "failures and warnings") : "") + ")"));
    const tools = el("div", "ev-tools");
    const filterLbl = el("label", "field", "Show ");
    const filter = el("select", "btn btn-sm");
    const options = [["all", "all events (" + all.length + ")", () => true]];
    if (failures.length) options.push(["fail", "failures and warnings (" + failures.length + ")", ev => eventKind(ev) !== "ordinary"]);
    const countBy = key => {
      const m = new Map();
      for (const ev of all) if (ev[key]) m.set(ev[key], (m.get(ev[key]) || 0) + 1);
      return m;
    };
    for (const [svc, n] of countBy("service")) options.push(["s:" + svc, "service " + svc + " (" + n + ")", ev => ev.service === svc]);
    for (const [ph, n] of countBy("phase")) options.push(["p:" + ph, "phase " + ph + " (" + n + ")", ev => ev.phase === ph]);
    for (const [v, label] of options) {
      const o = el("option", null, label);
      o.value = v;
      filter.appendChild(o);
    }
    filterLbl.appendChild(filter);
    tools.appendChild(filterLbl);
    det.appendChild(tools);
    const showOffset = all.some(e => e.log_offset != null);
    const tbl = el("table");
    const thead = el("thead");
    const cols = [["Seq", true], ["Elapsed", true], ["UTC", true], "Event", "Service / phase"];
    if (showOffset) cols.push(["Log offset (bytes)", true]);
    thead.appendChild(headRow(cols));
    tbl.appendChild(thead);
    const tbody = el("tbody");
    tbl.appendChild(tbody);
    const eventRow = ev => {
      const tr = el("tr", eventKind(ev) === "failure" ? "ev-row-fail" : null);
      const rel = ev.ts_unix - model.t0_unix;
      tr.appendChild(el("td", "num", ev.seq));
      tr.appendChild(el("td", "num", relLabel(rel) + (rel < 0 ? " (before window)" : (rel > spanS ? " (after window)" : ""))));
      tr.appendChild(el("td", "num", fmtDate(ev.ts_unix) + " " + fmtClock(ev.ts_unix)));
      const tdKind = el("td", "mono");
      const kind = eventKind(ev);
      if (kind === "overrun") tdKind.appendChild(el("span", "pill pill-warn", "▲ " + ev.kind));
      else if (kind === "failure") tdKind.appendChild(el("span", "pill pill-err", "● " + ev.kind));
      else tdKind.textContent = ev.kind;
      tr.appendChild(tdKind);
      tr.appendChild(el("td", "mono", ev.phase || ev.service || ND));
      if (showOffset) {
        const td = el("td", "num");
        if (ev.log_offset != null && ev.service && filesCard.hasExcerpt(ev.service, ev.log_offset)) {
          const b = el("button", "btn btn-sm", String(ev.log_offset));
          b.type = "button";
          b.setAttribute("aria-label", ev.log_offset + ": show the " + ev.service + " log at this byte");
          b.addEventListener("click", e => filesCard.openExcerpt(ev.service, ev.log_offset, e));
          td.appendChild(b);
        } else {
          td.textContent = ev.log_offset != null ? ev.log_offset : ND;
        }
        tr.appendChild(td);
      }
      tr.addEventListener("mouseenter", () => {
        if (charts.length && xs.length >= 2 && rel >= 0 && rel <= spanS) {
          charts.forEach(c => c.setCursor({ left: c.valToPos(rel, "x"), top: 10 }));
        }
      });
      return tr;
    };
    let listAll = false;
    const renderRows = () => {
      tbody.textContent = "";
      const pick = (options.find(o => o[0] === filter.value) || options[0])[2];
      const list = all.filter(pick);
      if (listAll || list.length <= 2 * PAGE) {
        for (const ev of list) tbody.appendChild(eventRow(ev));
        return;
      }
      for (const ev of list.slice(0, PAGE)) tbody.appendChild(eventRow(ev));
      const hidden = list.slice(PAGE, list.length - PAGE);
      const gapRow = el("tr", "more-row");
      const td = el("td");
      td.colSpan = cols.length;
      td.appendChild(document.createTextNode(plural(hidden.length, "event", "events") + " from " + relLabel(hidden[0].ts_unix - model.t0_unix) + " to " + relLabel(hidden[hidden.length - 1].ts_unix - model.t0_unix) + " not listed · "));
      const more = el("button", "btn btn-sm", "List all " + list.length);
      more.type = "button";
      more.addEventListener("click", () => { listAll = true; renderRows(); });
      td.appendChild(more);
      gapRow.appendChild(td);
      tbody.appendChild(gapRow);
      for (const ev of list.slice(list.length - PAGE)) tbody.appendChild(eventRow(ev));
    };
    filter.addEventListener("change", () => { listAll = false; renderRows(); });
    renderRows();
    det.appendChild(tableWrap(tbl));
    tlCard.appendChild(el("hr", "track-divider"));
    tlCard.appendChild(det);
  }

  // Step-indexed application metrics (or all app metrics when no HW timeline exists).
  const hasTimeline = typeof uPlot !== "undefined" && xs.length >= 2;
  const standaloneCharts = hasTimeline ? stepIndexedApp : timeAlignedApp.concat(stepIndexedApp);
  const standaloneScalars = (hasTimeline && stepIndexedApp.length === 0) ? [] : scalarApp;
  let appCard = null;
  if (standaloneCharts.length > 0 || standaloneScalars.length > 0) {
    appCard = el("section", "card");
    appCard.setAttribute("aria-label", "Application metrics");
    const appHead = el("div", "card-head");
    appHead.appendChild(appMetricsHeading());
    appCard.appendChild(appHead);
    if (standaloneCharts.some(m => m.time_basis === "step_indexed")) {
      appCard.appendChild(el("p", "app-step-note",
        "Extracted from service logs without per-line timestamps; plotted against step/match index rather than wall-clock time. Emit ISO-8601 timestamps or write $HPC_COMPOSE_APP_METRICS_FILE to align directly on the hardware timeline."));
    }
    if (standaloneCharts.length > 0) {
      const grid = el("div", "app-step-grid");
      standaloneCharts.forEach((metric, mIdx) => {
        const colorVar = APP_COLORS[mIdx % APP_COLORS.length];
        const panel = el("div", "app-step-panel");
        const head = el("div", "app-step-head");
        const title = el("span", "lane-title");
        const pip = el("span", "lane-pip");
        pip.style.background = "var(" + colorVar + ")";
        title.appendChild(pip);
        title.appendChild(document.createTextNode(metric.name));
        if (metric.service) title.appendChild(el("span", "lane-unit", "(" + metric.service + ")"));
        head.appendChild(title);
        const valEl = el("span", "lane-val");
        const right = el("span", "lane-right");
        right.appendChild(valEl);
        right.appendChild(el("span", "lane-stats",
          "first " + fmtAppVal(metric.first, metric.unit) + " → last " + fmtAppVal(metric.last, metric.unit) + " (n=" + metric.count + ")"));
        head.appendChild(right);
        panel.appendChild(head);
        const box = el("div", "chart-box");
        panel.appendChild(box);
        grid.appendChild(panel);
        if (typeof uPlot !== "undefined" && (metric.points || []).length >= 2) {
          const sXs = metric.points.map((p, i) => p.step != null ? p.step : (i + 1));
          const sYs = metric.points.map(p => p.value);
          const appAxis = appMetricAxis(sYs);
          const range = appAxis.range;
          const splits = appAxis.splits;
          const pw = standaloneCharts.length === 1
            ? cardPlotWidth(tlCard)
            : Math.max(260, Math.floor((cardPlotWidth(tlCard) - 16) / 2));
          const chart = new uPlot({
            width: pw,
            height: 140,
            padding: [8, plotPadRight, 0, 0],
            legend: { show: false },
            cursor: { y: false },
            axes: [
              makeXAxis(true, v => Math.abs(v - Math.round(v)) < 1e-6 ? ("step " + Math.round(v)) : "", 1),
              {
                stroke: () => css("--text-muted"),
                font: chartFont(10),
                size: 56,
                splits: () => splits,
                grid: { stroke: () => css("--border-hairline"), width: 1 },
                ticks: { show: false },
                values: (_u, vals) => vals.map(v => fmtAppVal(v, null))
              }
            ],
            scales: { x: { time: false }, y: { range } },
            series: [
              { label: "step" },
              {
                label: metric.name,
                stroke: () => css(colorVar),
                fill: topFade(colorVar, 0.14, 0.12),
                width: 1.9,
                points: { show: sXs.length <= 40, size: 4.5 }
              }
            ],
            hooks: {
              setCursor: [u => {
                const idx = u.cursor.idx;
                valEl.textContent = (idx != null && idx >= 0 && idx < sXs.length)
                  ? ("step " + sXs[idx] + " · " + fmtAppVal(sYs[idx], metric.unit))
                  : "";
              }]
            }
          }, [sXs, sYs], box);
          activeCharts.push({ chart, host: panel, syncEl: null, height: 140 });
        }
      });
      appCard.appendChild(grid);
    }
    if (standaloneScalars.length > 0) {
      if (standaloneCharts.length > 0) appCard.appendChild(el("hr", "track-divider"));
      appCard.appendChild(buildScalarAppGrid(standaloneScalars, standaloneCharts.length, null));
    }
  }

  if (appCard) main.appendChild(appCard);
  main.appendChild(topo);
  const custodyCard = renderChainOfCustody(model);
  if (custodyCard) main.appendChild(custodyCard);
  main.appendChild(filesCard);

  // Data tables: phases, telemetry uptime and application metrics.
  const tHost = document.getElementById("hpc-table-view");
  tHost.appendChild(el("h2", null, "Phases and telemetry"));
  const pTbl = el("table");
  const pThead = el("thead");
  // Totals carry their scope: observed GPUs only when the allocation never
  // reported as a whole, a lower bound where the phase has gaps.
  const totalsScope = partialScope ? " · observed GPUs only" : "";
  pThead.appendChild(headRow([
    "Phase", "Track", ["Duration (s)", true], ["Telemetry uptime (%)", true], ["GPU utilization, mean (%)", true],
    ["GPU energy (Wh" + totalsScope + ")", true],
    ["Planned idle (GPU-s" + totalsScope + ")", true], ["Unplanned idle (GPU-s" + totalsScope + ")", true]
  ]));
  pTbl.appendChild(pThead);
  const pTbody = el("tbody");
  const phaseRows = (stats.phases && stats.phases.phases) || [];
  for (let i = 0; i < phaseRows.length; i++) {
    const r = phaseRows[i];
    const tr = el("tr");
    tr.setAttribute("data-fact-ptr", "/phases/phases/" + i);
    const shownName = phaseDisplayName(r.name, startupIncomplete);
    tr.appendChild(el("td", "mono", shownName === r.name ? r.name : (shownName + " (" + r.name + ")")));
    tr.appendChild(el("td", "mono", r.track));
    tr.appendChild(el("td", "num", fmtNum(r.duration_seconds, "", 1)));
    // The sampler starts with the job: while it is queued there is nothing
    // to observe, so its uptime is unknown, not zero.
    const queued = r.kind === "builtin_queue";
    const uptime = el("td", "num", !queued && r.coverage_ratio != null ? formatUptimePctFloor(r.coverage_ratio * 100, r.uncovered_seconds || 0).toFixed(1) : ND);
    if (queued) uptime.title = "Nothing is sampled while the job is queued";
    tr.appendChild(uptime);
    tr.appendChild(el("td", "num", fmtNum(r.gpu_util_pct && r.gpu_util_pct.mean, "", 1)));
    const bound = !partialScope && !queued && phaseBounded(r) ? GE : "";
    const boundCell = (v, digits) => {
      const td = el("td", "num", v == null ? ND : (bound + fmtNum(v, "", digits)));
      if (v != null && bound) td.title = "At least this much: the phase has stretches without telemetry";
      return td;
    };
    tr.appendChild(boundCell(r.gpu_energy_wh, 3));
    tr.appendChild(boundCell(r.declared_idle_gpu_seconds, 1));
    tr.appendChild(boundCell(r.undeclared_idle_gpu_seconds, 1));
    pTbody.appendChild(tr);
  }
  pTbl.appendChild(pTbody);
  tHost.appendChild(tableWrap(pTbl));

  if (appMetrics.length > 0) {
    tHost.appendChild(el("h3", "section-title", "Application metrics"));
    const aTbl = el("table");
    const aHead = el("thead");
    aHead.appendChild(headRow(["Metric", "Service", "Source", "Axis"].concat(["Samples", "First", "Last", "Min", "Max", "Mean"].map(h => [h, true]))));
    aTbl.appendChild(aHead);
    const aBody = el("tbody");
    for (const m of appMetrics) {
      const tr = el("tr");
      tr.appendChild(el("td", "mono", m.name + (m.unit ? " (" + m.unit + ")" : "")));
      tr.appendChild(el("td", "mono", m.service || ND));
      tr.appendChild(el("td", "mono", m.source || ND));
      tr.appendChild(el("td", "mono", m.time_basis || ND));
      tr.appendChild(el("td", "num", String(m.count)));
      tr.appendChild(el("td", "num", fmtAppVal(m.first, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.last, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.min, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.max, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.mean, null)));
      aBody.appendChild(tr);
    }
    aTbl.appendChild(aBody);
    tHost.appendChild(tableWrap(aTbl));
  }

  // Scoped keyboard shortcuts on tlCard (WCAG 2.1.4); Escape stays global.
  let navGapIdx = 0, navPhaseIdx = -1;
  tlCard.addEventListener("mousedown", () => focusAfterPointer(tlCard));
  tlCard.addEventListener("keydown", e => {
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.target && (e.target.tagName === "INPUT" || e.target.tagName === "SELECT" || e.target.tagName === "TEXTAREA")) return;
    if (e.key === "ArrowRight" || e.key === "ArrowLeft") {
      if (xs.length >= 2 && charts.length) {
        e.preventDefault();
        // Constrain arrow-key navigation to samples inside the visible window.
        let loIdx = 0;
        while (loIdx + 1 < xs.length && xs[loIdx] < view.lo) loIdx++;
        let hiIdx = xs.length - 1;
        while (hiIdx > loIdx && xs[hiIdx] > view.hi) hiIdx--;
        const clamped = Math.max(loIdx, Math.min(hiIdx, cursorIdx));
        cursorIdx = Math.max(loIdx, Math.min(hiIdx, clamped + (e.key === "ArrowRight" ? 1 : -1)));
        charts.forEach(c => c.setCursor({ left: c.valToPos(xs[cursorIdx], "x"), top: 10 }));
      }
    } else if (e.key === "0") {
      resetZoom();
    } else if (e.key === "z" || e.key === "Z") {
      zoomToSelection();
    } else if (e.key === "g") {
      if (gapSpans.length) {
        const g = gapSpans[navGapIdx++ % gapSpans.length];
        selectChartWindow(g.start, g.end);
      }
    } else if ((e.key === "]" || e.key === "[") && mainPhases.length) {
      const len = mainPhases.length;
      if (navPhaseIdx < 0) navPhaseIdx = e.key === "]" ? 0 : len - 1;
      else navPhaseIdx = (navPhaseIdx + (e.key === "]" ? 1 : -1) + len) % len;
      const b = mainPhases[navPhaseIdx];
      selectChartWindow(b.start_rel_s, b.end_rel_s);
    }
  });
  document.addEventListener("keydown", e => {
    if (e.key !== "Escape") return;
    const figure = document.getElementById("hpc-print-figure");
    if (figure && figure.open) return;
    // The shortcuts list closes first; zoom and selection stay as they are.
    if (kbdPop.open) {
      kbdPop.open = false;
      return;
    }
    const activeHit = document.querySelector(".fact-hit");
    if (activeHit) {
      document.querySelectorAll(".fact-hit").forEach(n => n.classList.remove("fact-hit"));
      return;
    }
    resetZoom();
  });

  // Opt-in annotations panel (rendered only when annotations were included).
  if ((model.annotations || []).length > 0) {
    renderAdaptivePanel(model.annotations);
  }
}

function makeProvenancePill(prov) {
  const letters = { measured: "M", declared: "D", app_reported: "A", inferred: "I" };
  const pill = el("span", "prov prov-" + (prov || "inferred"));
  pill.appendChild(el("b", null, letters[prov] || "I"));
  pill.appendChild(el("span", null, String(prov || "inferred").replace(/_/g, " ")));
  return pill;
}

function findFactTargets(ptr) {
  const all = Array.from(document.querySelectorAll("[data-fact-ptr]"));
  const exact = all.filter(n => n.getAttribute("data-fact-ptr") === ptr);
  if (exact.length > 0) return exact;
  let bestLen = 0, best = [];
  for (const n of all) {
    const p = n.getAttribute("data-fact-ptr") || "";
    if (p && ptr.startsWith(p + "/") && p.length > bestLen) {
      bestLen = p.length;
      best = [n];
    } else if (p && ptr.startsWith(p + "/") && p.length === bestLen) {
      best.push(n);
    }
  }
  return best;
}

// Who wrote an annotation and when: "human · 2025-12-07 09:34:00 UTC".
function annotationByline(rec) {
  const parts = [rec.author || "unknown author"];
  if (rec.created_at_unix) parts.push(fmtDate(rec.created_at_unix) + " " + fmtClock(rec.created_at_unix) + " UTC");
  parts.push(rec.kind || "note");
  if (rec.trigger) parts.push("trigger " + rec.trigger);
  return parts.join(" · ");
}

function renderAdaptivePanel(entries) {
  const kpi = document.getElementById("hpc-kpi-strip");
  if (kpi && kpi.parentNode) {
    // The divider and the measurements it heads share one landmark.
    const facts = el("section", "facts-block");
    facts.setAttribute("aria-labelledby", "hpc-facts-rule");
    const factsRule = el("h2", "facts-rule no-print", "Recorded measurements");
    factsRule.id = "hpc-facts-rule";
    kpi.parentNode.insertBefore(facts, kpi);
    facts.appendChild(factsRule);
    facts.appendChild(kpi);
  }
  const sec = document.getElementById("hpc-adaptive");
  const host = document.getElementById("hpc-adaptive-entries");
  const live = document.getElementById("hpc-adaptive-live");
  const tableHost = document.getElementById("hpc-table-view");
  const toggleBtn = document.getElementById("hpc-toggle-table");
  if (!sec || !host) return;
  sec.classList.remove("hidden");

  // Lab notes first, then what a tool or a model generated, each under its
  // own heading.
  const notes = entries.filter(item => !isGeneratedAnnotation(item.record || {}));
  const generated = entries.filter(item => isGeneratedAnnotation(item.record || {}));
  const ordered = [];
  if (notes.length) ordered.push({ heading: "Lab notes" }, ...notes);
  if (generated.length) ordered.push({ heading: "Generated interpretation" }, ...generated);
  for (const item of ordered) {
    if (item.heading) {
      host.appendChild(el("h3", "adaptive-group", item.heading));
      continue;
    }
    const rec = item.record || {};
    const ver = item.verification || { valid: false, unbound_numbers: [], dangling_refs: [] };
    if (!ver.valid) {
      const card = el("article", "adaptive-card quarantined");
      const plate = el("div", "q-plate");
      const head = el("div", "adaptive-head");
      const hiddenCount = (ver.unbound_numbers || []).length + (ver.dangling_refs || []).length;
      head.appendChild(el("span", null, annotationByline(rec)));
      plate.appendChild(head);
      plate.appendChild(el("p", "adaptive-body", (hiddenCount === 1 ? "One value is" : (hiddenCount > 1 ? hiddenCount + " values are" : "Its values are")) + " hidden because " + (hiddenCount === 1 ? "its source" : "their sources") + " could not be verified against the recorded measurements above."));
      const det = el("details");
      det.appendChild(el("summary", null, "Read the note with the values hidden (draft YAML withheld)"));
      const p = el("p", "adaptive-body");
      p.textContent = String(rec.summary || "").replace(/[0-9]+(?:[.,][0-9]+)?%?/g, "[hidden]");
      det.appendChild(p);
      plate.appendChild(det);
      card.appendChild(plate);
      host.appendChild(card);
      continue;
    }

    const card = el("article", "adaptive-card");
    const head = el("div", "adaptive-head");
    head.appendChild(makeProvenancePill(rec.provenance));
    head.appendChild(el("span", null, annotationByline(rec)));
    if (rec.model_id) head.appendChild(el("span", "mono", "model: " + rec.model_id));
    card.appendChild(head);

    const citeMap = new Map((rec.citations || []).map(c => [c.token, c]));
    const body = el("p", "adaptive-body");
    const parts = String(rec.summary || "").split(/(\[ref:[^\]]+\])/g);
    for (const part of parts) {
      const m = part.match(/^\[ref:([^\]]+)\]$/);
      if (m && citeMap.has(m[1])) {
        const c = citeMap.get(m[1]);
        const btn = el("button", "cite");
        btn.type = "button";
        btn.setAttribute("data-call-id", c.call_id);
        btn.setAttribute("data-ptr", c.json_pointer);
        btn.textContent = c.formatted + " ";
        btn.appendChild(el("sup", null, c.call_id + " " + (c.provenance === "measured" ? "M" : (c.provenance === "declared" ? "D" : "A"))));
        btn.addEventListener("click", () => {
          document.querySelectorAll(".fact-hit").forEach(n => n.classList.remove("fact-hit"));
          const targets = findFactTargets(c.json_pointer);
          if (targets.length > 0) {
            if (tableHost && targets.some(t => tableHost.contains(t)) && tableHost.classList.contains("hidden")) {
              tableHost.classList.remove("hidden");
              if (toggleBtn) {
                toggleBtn.setAttribute("aria-pressed", "true");
                toggleBtn.textContent = "Hide table view";
              }
            }
            targets.forEach(t => {
              let p = t.parentNode;
              while (p) {
                if (p.tagName === "DETAILS") p.open = true;
                p = p.parentNode;
              }
              t.classList.add("fact-hit");
            });
            targets[0].scrollIntoView({ behavior: "auto", block: "center" });
            if (live) live.textContent = "Highlighted fact " + c.json_pointer + " (" + c.formatted + ")";
          } else if (live) {
            live.textContent = "Cited " + c.call_id + " " + c.json_pointer + " = " + c.formatted;
          }
        });
        body.appendChild(btn);
      } else if (part) {
        body.appendChild(document.createTextNode(part));
      }
    }
    card.appendChild(body);

    if (rec.draft && rec.draft.yaml) {
      const box = el("div", "yaml-box");
      const yHead = el("div", "yaml-head");
      const kindLbl = rec.draft.kind === "phases" ? "slurm.phases" : "extract";
      yHead.appendChild(el("span", null, "DRAFT · " + kindLbl + " · not applied" + (rec.draft.verified_locally ? " · verified locally" : "")));
      const copyBtn = el("button", "btn", "Copy YAML");
      copyBtn.type = "button";
      copyBtn.addEventListener("click", () => copyText(rec.draft.yaml, copyBtn));
      yHead.appendChild(copyBtn);
      box.appendChild(yHead);
      box.appendChild(el("pre", null, rec.draft.yaml));
      if (rec.draft.verification_summary) {
        const det = el("details");
        det.appendChild(el("summary", null, "Inspect rule verification"));
        det.appendChild(el("p", "adaptive-note", rec.draft.verification_summary));
        box.appendChild(det);
      }
      card.appendChild(box);
    }

    if ((rec.tool_calls || []).length > 0) {
      const det = el("details");
      det.appendChild(el("summary", null, "What was sent? (" + rec.tool_calls.length + " read-only tool call" + (rec.tool_calls.length === 1 ? ")" : "s)")));
      const tbl = el("table");
      const thead = el("thead");
      const hr = el("tr");
      for (const h of ["call_id", "tool", "args", "bytes", "log text sent"]) hr.appendChild(el("th", null, h));
      thead.appendChild(hr);
      tbl.appendChild(thead);
      const tbody = el("tbody");
      for (const tc of rec.tool_calls) {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", tc.call_id));
        tr.appendChild(el("td", "mono", tc.tool));
        tr.appendChild(el("td", "mono", tc.args_summary));
        tr.appendChild(el("td", "num", tc.payload_bytes));
        tr.appendChild(el("td", "mono", tc.included_log_text ? "yes" : "no"));
        tbody.appendChild(tr);
      }
      tbl.appendChild(tbody);
      det.appendChild(tbl);
      card.appendChild(det);
    }
    host.appendChild(card);
  }
}

// ---- Multi-run comparison ----

const VERDICT_TONES = {
  significant: ["ok", "✓"],
  confounded: ["warn", "▲"],
  inconclusive: ["neutral", "◐"],
  no_difference: ["neutral", "●"]
};
// The metrics of the tiles under the verdict.
const TILE_METRICS = ["wall_seconds", "gpu_energy_wh", "gpu_util_mean_pct", "time_to_ready_s"];
// How each compared metric is written: decimals and unit of a plain number,
// and the formatter of a duration or a GPU-time.
const METRIC_DISPLAY = {
  wall_seconds: { digits: 0, unit: "s", kind: "duration" },
  gpu_energy_wh: { digits: 1, unit: "Wh" },
  gpu_util_mean_pct: { digits: 1, unit: "%" },
  idle_gpu_seconds: { digits: 0, unit: "GPU-s", kind: "gpu_time" },
  time_to_ready_s: { digits: 0, unit: "s", kind: "duration" },
  peak_vram_gib: { digits: 1, unit: "GiB" }
};
const OVERLAY_METRICS = [
  { key: "gpu_util_pct", label: "GPU %", unit: "%", fixed: [0, 100] },
  { key: "gpu_power_w", label: "Power W", unit: "W" },
  { key: "vram_used_gib", label: "VRAM GiB", unit: "GiB" }
];
// What the role of a matrix row means for the reader.
const ROLE_READING = {
  primary_factor: "primary factor",
  expected_variation: "expected to vary",
  measurement_quality: "within measurement tolerance",
  uncontrolled_confounder: "uncontrolled difference",
  metric_outcome: "outcome"
};
// Headings of the kinds of recorded differences, in reading order (the
// order of `confounder_rank`).
const CONFOUNDER_KINDS = [
  ["host", "Hardware and software"],
  ["resources", "Resources"],
  ["config", "Workload settings"],
  ["provenance", "Provenance"],
  ["evidence", "Telemetry collection"],
  ["outcome", "Outcomes"]
];

// Saves `text` as a file named `name`.
function saveFile(text, type, name) {
  const url = URL.createObjectURL(new Blob([text], { type: type }));
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// Why `run` has no moment for `anchor` (see `resolveAnchorUnix`).
function anchorMissingReason(run, anchor) {
  if (anchor.indexOf("phase:") === 0) return "no " + anchor.slice(6) + " phase";
  if (anchor === "all_services_ready") {
    const never = (run.service_lanes || []).filter(l => l.readiness_probe === true && l.ready_rel_s == null);
    if (never.length) return joinAnd(Array.from(new Set(never.map(l => l.service)))) + " never reported ready";
    return "no service reported ready";
  }
  return "no " + anchorPhrase(anchor);
}

// What a summary of one group of runs holds: the mean with a 95 % interval
// (three runs or more), a range (two) or the single value.
function aggregateSummary(a) {
  if (!a) return null;
  if (!a.comparable) return { notComparable: a.not_comparable_reason || "not comparable", n: a.included_count };
  const lowerBound = a.lower_bound === true;
  if (a.summary_kind === "ci95" && a.mean != null && a.ci95_half_width != null) {
    return { mean: a.mean, lo: a.mean - a.ci95_half_width, hi: a.mean + a.ci95_half_width, hw: a.ci95_half_width, kind: "ci95", n: a.included_count, lowerBound };
  }
  if (a.summary_kind === "range_only" && a.min != null && a.max != null) {
    return { mean: a.mean != null ? a.mean : (a.min + a.max) / 2, lo: a.min, hi: a.max, kind: "range", n: a.included_count, lowerBound };
  }
  if (a.mean != null) return { mean: a.mean, lo: a.mean, hi: a.mean, kind: "single", n: a.included_count, lowerBound };
  return null;
}

// A group summary as one short label; `fmt` writes one value. A value of
// several words (a duration) gets spaces around the range dash. Two values
// that only round to the same text are marked approximate, not equal.
function summaryText(s, fmt) {
  if (!s) return ND;
  if (s.notComparable) return "not comparable";
  const bound = s.lowerBound ? GE + " " : "";
  if (s.kind === "ci95") return bound + fmt(s.mean) + " ± " + fmt(s.hw);
  if (s.kind === "range") {
    const lo = fmt(s.lo), hi = fmt(s.hi);
    if (lo === hi) return bound + (s.hi > s.lo ? "≈ " : "") + lo + " (both)";
    return bound + lo + (lo.indexOf(" ") >= 0 ? " – " : "–") + hi;
  }
  return bound + fmt(s.mean);
}

// The unit a per-run axis of a duration or a GPU time is drawn in, chosen by
// the largest value on it: seconds up to ten minutes, then minutes, then hours.
function axisScale(kind, top) {
  const gpu = kind === "gpu_time";
  if (top >= 7200) return { div: 3600, unit: gpu ? "GPU-h" : "h" };
  if (top >= 600) return { div: 60, unit: gpu ? "GPU-min" : "min" };
  return { div: 1, unit: gpu ? "GPU-s" : "s" };
}

// From this many runs on, one colour or one row per run no longer reads: the
// charts colour by group and draw compact strips.
// Rust twin: src/report/comparison.rs::CROWDED_RUN_COUNT
const CROWDED_RUN_COUNT = 7;
// Longest list of job IDs the page header writes out.
const LISTED_JOBS = 6;

// Job IDs with consecutive numbers joined, such as `201–206, 208`. Beyond
// `maxParts` entries the remaining jobs are only counted.
function jobRanges(ids, maxParts) {
  const parts = [];
  for (const id of ids) {
    const last = parts[parts.length - 1];
    if (last && /^\d+$/.test(id) && Number(id) === Number(last.to) + 1) {
      last.to = id;
      last.n++;
    } else {
      parts.push({ from: id, to: id, n: 1 });
    }
  }
  const shown = maxParts && parts.length > maxParts ? parts.slice(0, maxParts) : parts;
  const left = parts.slice(shown.length).reduce((sum, p) => sum + p.n, 0);
  return shown.map(p => p.n === 1 ? p.from : p.from + (p.n === 2 ? ", " : "–") + p.to).join(", ")
    + (left ? " and " + left + " more" : "");
}

// The runs `idxs` by the value a matrix row has for them, the most frequent
// value first.
function valueCounts(row, idxs) {
  const byValue = new Map();
  for (const idx of idxs) {
    const v = row.values[idx] == null ? null : String(row.values[idx]);
    if (!byValue.has(v)) byValue.set(v, []);
    byValue.get(v).push(idx);
  }
  return Array.from(byValue, entry => ({ value: entry[0], idxs: entry[1] })).sort((a, b) => b.idxs.length - a.idxs.length);
}

// The one value most of the runs `idxs` share, as `{ value }`; null when
// two values are equally frequent.
function modalValue(row, idxs) {
  const counts = valueCounts(row, idxs);
  return counts.length > 1 && counts[0].idxs.length > counts[1].idxs.length ? { value: counts[0].value } : null;
}

// How many runs are compared and which: a few job IDs are listed, more are
// summarized with the full list one click away.
function jobListItem(ids) {
  const part = el("span", "meta-part");
  if (ids.length <= LISTED_JOBS) {
    const jobs = el("span", "job-list");
    jobs.appendChild(el("span", null, ids.length === 1 ? "Job" : "Jobs"));
    for (const id of ids) jobs.appendChild(el("span", "mono", id));
    part.appendChild(jobs);
    return part;
  }
  const more = el("details", "job-more");
  more.appendChild(el("summary", null, ids.length + " runs · jobs " + jobRanges(ids, 3)));
  more.appendChild(el("span", "mono", ids.join(", ")));
  part.appendChild(more);
  return part;
}

function fillSubtitle(model) {
  const sub = document.getElementById("hpc-subtitle");
  if (!sub) return;
  const items = [];
  if (model.run_date_range) {
    const when = el("span", "mono", model.run_date_range);
    when.title = "UTC dates the compared runs span, from the first start to the last end.";
    items.push(when);
  }
  items.push(jobListItem(model.job_ids || []));
  appendSeparated(sub, items);
}

function fillModePill(model) {
  const modeHost = document.getElementById("hpc-mode-pill");
  if (!modeHost) return;
  const terminal = (model.runs || []).every(r => ((r.stats_output || {}).scheduler || {}).terminal === true);
  const mode = model.live !== true
    ? ["▶ ARCHIVE", "pill pill-neutral mode-pill", "Rendered offline from archived runs"]
    : (terminal
      ? ["■ FINAL", "pill pill-neutral mode-pill", "Final report of finished jobs"]
      : ["◐ SNAPSHOT", "pill pill-auth mode-pill", "At least one job is still running; render again for newer data"]);
  const pill = el("span", mode[1], mode[0]);
  pill.title = mode[2];
  modeHost.appendChild(pill);
}

// Writes one comparison into the page. `view.command` is the command that
// writes it, `view.experiment` names its figures where the page holds
// several experiments.
function renderComparison(model, view) {
  const runs = model.run_inclusions || [];
  const total = runs.length;
  const ov = model.overlay || {};
  const levels = ov.factor_levels || [];
  const factor = model.factor_name || null;
  const factorName = factor || "factor";
  const specs = model.metric_specs || [];
  const verdictMetrics = model.verdict_metrics || [];
  const defaultSelection = runs.map(r => r.included_by_default === true);
  const defaultAnalysis = {
    factor_rows: model.factor_rows || [],
    confounders: model.confounders || [],
    contrasts: model.contrasts || [],
    aggregates: model.aggregates || [],
    verdict: model.verdict || { id: "", status: "inconclusive", headline: "", detail: "", reasons: [] },
    sampling_interval_warning: model.sampling_interval_warning == null ? null : model.sampling_interval_warning,
    ci_legend: model.ci_legend || "",
    confounder_count: model.confounder_count || 0,
    identical_field_count: model.identical_field_count || 0,
    excluded_only_field_count: model.excluded_only_field_count || 0,
    measurement_tolerance_count: model.measurement_tolerance_count || 0
  };
  // The runs counted right now, and what they show. The default set carries
  // the analysis hpc-compose computed; any other set is analysed here.
  let selection = defaultSelection.slice();
  let analysis = defaultAnalysis;
  const isDefaultSelection = () => selection.every((v, i) => v === defaultSelection[i]);
  const countedNow = () => selection.filter(Boolean).length;
  const countedDefault = defaultSelection.filter(Boolean).length;
  const levelLabel = lv => factorName + "=" + lv;
  const compactFactorLabels = levels.some(lv => levelLabel(lv).length > 16);
  const shortLevelLabel = lv => compactFactorLabels ? String(lv) : levelLabel(lv);
  const defaultGroups = factorGroups(runs, defaultSelection);
  const defaultReference = defaultGroups.baseline == null ? null : defaultGroups.levels[defaultGroups.baseline];
  // The level compared with the reference in the verdict and the tiles;
  // null is the first level after the reference, the one hpc-compose states.
  let pairChoice = null;
  // The reference level, the levels compared with it (in reading order) and
  // the one shown.
  function shownPair() {
    const primary = (analysis.contrasts || []).filter(c => verdictMetrics.indexOf(c.metric) >= 0);
    const treatments = [];
    for (const c of primary) if (treatments.indexOf(c.treatment_level) < 0) treatments.push(c.treatment_level);
    const treatment = pairChoice != null && treatments.indexOf(pairChoice) >= 0 ? pairChoice : (treatments.length ? treatments[0] : null);
    return {
      reference: primary.length ? primary[0].baseline_level : null,
      treatments: treatments,
      treatment: treatment,
      isDefault: treatment == null || treatment === treatments[0]
    };
  }
  // The verdict about the pair shown.
  function shownVerdict() {
    const pair = shownPair();
    return pair.isDefault ? analysis.verdict : analyzeComparison(model, selection, pair.treatment).verdict;
  }
  // Colours stand for factor levels, or for the groups hpc-compose found in
  // many runs without a factor.
  const crowded = total >= CROWDED_RUN_COUNT;
  const grouping = !factor && model.run_grouping ? model.run_grouping : null;
  const colorLevels = grouping ? grouping.levels : levels;
  const colorLevelOf = idx => {
    const at = grouping ? grouping.level_by_run[idx] : levels.indexOf(runs[idx].factor_value);
    return at == null || at < 0 ? null : at;
  };
  const colorLevelLabel = lv => grouping ? String(lv) : shortLevelLabel(lv);
  const colorLevelTitle = lv => grouping ? (colorLevels.length > 1 ? grouping.label + " " + lv : String(lv)) : levelLabel(lv);
  // The runs with their group as the factor level: means and summaries per
  // group are then those of a level.
  const groupedRuns = grouping ? runs.map((r, idx) => Object.assign({}, r, { factor_value: colorLevels[colorLevelOf(idx)] })) : runs;
  const groupedModel = grouping
    ? Object.assign({}, model, { run_inclusions: groupedRuns, overlay: Object.assign({}, ov, { factor_levels: colorLevels }) })
    : model;
  // The group picked in the legend stands out in every chart.
  let pinnedGroup = null;
  const display = id => METRIC_DISPLAY[id] || { digits: 2, unit: (specs.find(s => s.metric === id) || {}).unit || "" };
  // A metric value as prose and tables state it.
  const metricText = (id, v, lowerBound) => {
    if (v == null || !isFinite(v)) return ND;
    const d = display(id);
    const text = d.kind === "duration" ? fmtDur(v) : (d.kind === "gpu_time" ? fmtGpuTime(v) : v.toFixed(d.digits) + " " + d.unit);
    return (lowerBound ? GE + " " : "") + text;
  };
  // The number alone, for a column whose header names the unit.
  const withoutUnit = (text, unit) => text.endsWith(" " + unit) ? text.slice(0, -unit.length - 1) : text;
  const rawNumber = v => (v == null || !isFinite(v)) ? ND : String(round4(v));
  // How a run's total over the allocation may be stated.
  const totalCell = (r, id, evidenceField) => {
    const evidence = r[evidenceField];
    if (evidence === "partial_node_scope") return { text: ND, title: "Not stated: telemetry never observed the whole allocation." };
    if (r[id] == null) return { text: ND, title: "" };
    const lower = evidence === "lower_bound";
    return { text: metricText(id, r[id], lower), title: lower ? "Lower bound: telemetry has gaps, and nothing is assumed for them." : "" };
  };

  // Header: what was run, when, and which jobs.
  const glyphEl = document.getElementById("hpc-attn-glyph");
  fillModePill(model);
  const verBadge = document.getElementById("hpc-verify-badge");
  if (verBadge) {
    const diffs = analysisDifferences(defaultAnalysis, analyzeComparison(model, defaultSelection));
    if (diffs.length) {
      verBadge.appendChild(el("span", "pill pill-err", "✗ browser ≠ Rust analysis: " + diffs.join(", ")));
    } else {
      const ok = el("span", "pill pill-ok", "✓ Same result recomputed in the browser");
      ok.title = "Checks the arithmetic, not the accuracy of the sensor or sampling. For the default set of " + countedDefault + " runs, this page recomputed the verdict, every interval and effect size, the confounders and the role of every matrix row from the per-run values, and all of it equals what hpc-compose computed. Another selection or level pair is computed by this page alone.";
      verBadge.appendChild(ok);
    }
  }
  fillSubtitle(model);

  // Verdict: the one sentence, and what it rests on when that is not a tile below.
  const verdictHost = document.getElementById("hpc-verdict");
  function renderVerdict() {
    const v = shownVerdict();
    const tone = VERDICT_TONES[v.status] || VERDICT_TONES.inconclusive;
    if (glyphEl) {
      glyphEl.textContent = tone[1];
      glyphEl.className = "glyph " + (tone[0] === "ok" ? "glyph-ok" : (tone[0] === "warn" ? "glyph-warn" : "glyph-muted"));
    }
    if (!verdictHost) return;
    verdictHost.textContent = "";
    verdictHost.className = "verdict" + (isDefaultSelection() && shownPair().isDefault ? "" : " exploratory") + (v.headline ? "" : " hidden");
    if (!v.headline) return;
    // The tiles state the measured differences; the verdict lists only what
    // they do not: the other settings that differ, or the runs left out.
    const reasons = v.reasons || [];
    const lists = v.id === "confounded" || v.id === "too_few_runs" || v.id === "single_level";
    const folded = v.id === "confounded" && reasons.length > 3;
    const longList = lists && !folded && reasons.length > LISTED_JOBS;
    fillVerdict(verdictHost, tone[0], tone[1], v.headline, v.detail, lists && !folded && !longList ? reasons : []);
    if (folded) verdictHost.querySelector(".verdict-body").appendChild(confounderList(reasons));
    else if (longList) {
      const more = el("details", "verdict-more");
      more.appendChild(el("summary", null, "All " + reasons.length + " reasons"));
      const ul = el("ul", "verdict-reasons");
      for (const r of reasons) ul.appendChild(el("li", null, r));
      more.appendChild(ul);
      verdictHost.querySelector(".verdict-body").appendChild(more);
    }
  }
  // Every recorded difference behind a confounded verdict, by kind, folded.
  function confounderList(reasons) {
    const kindOf = new Map();
    for (const c of (analysis.confounders || [])) kindOf.set(c.plain_label + ": " + c.values_summary, c.section);
    const known = CONFOUNDER_KINDS.map(k => k[0]);
    const more = el("details", "verdict-more");
    more.appendChild(el("summary", null, "All " + reasons.length + " recorded differences, by kind"));
    for (const kind of CONFOUNDER_KINDS.concat([["", "Other"]])) {
      const items = reasons.filter(r => kind[0] ? kindOf.get(r) === kind[0] : known.indexOf(kindOf.get(r)) < 0);
      if (!items.length) continue;
      more.appendChild(el("p", "verdict-kind", kind[1] + " · " + items.length));
      const ul = el("ul", "verdict-reasons");
      for (const r of items) ul.appendChild(el("li", null, r));
      more.appendChild(ul);
    }
    return more;
  }

  // Selection bar: how many runs count, and the way back from an exploratory selection.
  const bar = document.getElementById("hpc-trust-strip");
  bar.classList.add("selection-bar");
  bar.setAttribute("aria-label", "Runs counted");
  bar.tabIndex = -1;
  const checkboxes = [];
  function renderSelectionBar() {
    bar.textContent = "";
    const exploring = !isDefaultSelection();
    bar.classList.toggle("exploring", exploring);
    bar.appendChild(el("span", "sel-count", countedNow() + " of " + total + " runs counted"));
    const out = runs.filter((_, idx) => !selection[idx]).map(r => r.job_id);
    if (out.length) {
      const note = el("span", "sel-note");
      note.appendChild(document.createTextNode("not counted: "));
      note.appendChild(el("span", "mono", jobRanges(out, LISTED_JOBS)));
      note.title = out.join(", ");
      bar.appendChild(note);
    }
    // Leaving out every run of the reference level makes the next level the
    // reference; that changes the direction of every difference.
    const now = factorGroups(runs, selection);
    const referenceNow = now.baseline == null ? null : now.levels[now.baseline];
    if (factor && defaultReference != null && referenceNow != null && referenceNow !== defaultReference) {
      bar.appendChild(el("span", "sel-ref", "Reference is now " + levelLabel(referenceNow) + ": no " + levelLabel(defaultReference) + " run is counted."));
    }
    const jump = el("button", "btn btn-sm", "Choose runs ↓");
    jump.type = "button";
    jump.addEventListener("click", e => {
      runCard.scrollIntoView({ block: "start" });
      focusFromAction(runCard, e);
    });
    bar.appendChild(jump);
    const compared = ["significant", "no_difference", "range_only", "single_pair"].indexOf(analysis.verdict.id) >= 0;
    if (compared && analysis.confounder_count === 0) {
      const clean = el("span", "pill pill-ok", "✓ no uncontrolled differences");
      clean.title = "Besides " + factorName + ", no recorded setting differs between the counted runs beyond what is expected to vary or within measurement tolerance.";
      bar.appendChild(clean);
    }
    if (model.non_comparable_warning) {
      const nc = el("span", "pill pill-warn", "▲ " + capitalizeFirst(model.non_comparable_warning));
      nc.title = "Runs come from different projects, specs, or service sets; differences may reflect different workloads rather than a controlled sweep.";
      bar.appendChild(nc);
    }
    if (analysis.sampling_interval_warning) {
      const sw = el("span", "pill pill-warn", "▲ " + capitalizeFirst(analysis.sampling_interval_warning));
      sw.title = "GPU energy, idle GPU time and GPU utilization are withheld when runs used different sampling intervals; wall time remains comparable.";
      bar.appendChild(sw);
    }
    // The marker and the way back sit at the end of the bar, so the count
    // stays where it was when a run is ticked or unticked.
    if (exploring) {
      const explore = el("span", "sel-explore");
      const mark = el("span", "pill pill-explore", "◐ exploratory selection");
      mark.title = "The runs counted differ from the default set. This page recomputed the verdict, tiles, per-run panels, run notes, matrix and data tables for them; the paper figure keeps the default set.";
      explore.appendChild(mark);
      const reset = el("button", "btn btn-sm", "Reset to default set");
      reset.type = "button";
      reset.addEventListener("click", e => {
        selection = defaultSelection.slice();
        checkboxes.forEach((cb, idx) => { cb.checked = selection[idx]; });
        refresh();
        focusFromAction(bar, e);
      });
      explore.appendChild(reset);
      bar.appendChild(explore);
    }
  }

  // Tiles: one level against the reference, one metric each. The bar above
  // them names the pair, and with three levels or more chooses it.
  const kpiHost = document.getElementById("hpc-kpi-strip");
  kpiHost.classList.add("delta-strip");
  const pairBar = el("div", "pair-bar");
  pairBar.setAttribute("aria-label", "Levels compared");
  kpiHost.parentNode.insertBefore(pairBar, kpiHost);
  const tileNote = el("p", "strip-note");
  kpiHost.parentNode.insertBefore(tileNote, kpiHost.nextSibling);
  function renderPairBar() {
    pairBar.textContent = "";
    const pair = shownPair();
    pairBar.classList.toggle("hidden", !factor || pair.treatment == null);
    if (pair.treatment == null) return;
    pairBar.appendChild(el("span", null, "Showing"));
    if (pair.treatments.length > 1) {
      const pick = el("select", "btn btn-sm");
      pick.setAttribute("aria-label", "Level compared with the reference");
      for (const t of pair.treatments) {
        const opt = el("option", null, levelLabel(t));
        opt.value = t;
        pick.appendChild(opt);
      }
      pick.value = pair.treatment;
      pick.addEventListener("change", e => {
        pairChoice = pick.value === pair.treatments[0] ? null : pick.value;
        refreshPair();
        // The bar was rebuilt: focus stays on the level chooser.
        focusFromAction(pairBar.querySelector("select"), e);
      });
      pairBar.appendChild(pick);
    } else {
      pairBar.appendChild(el("span", "mono", levelLabel(pair.treatment)));
    }
    pairBar.appendChild(el("span", null, "vs"));
    pairBar.appendChild(el("span", "mono", levelLabel(pair.reference)));
    pairBar.appendChild(el("span", "pair-note", "(reference, the lowest " + factorName + " counted)"));
    if (pair.treatments.length > 1) pairBar.appendChild(el("span", "pair-note", "· " + (pair.treatments.length + 1) + " levels; every level against the reference is listed below"));
  }
  // Where a total is a lower bound: the levels with such runs and the most
  // telemetry one of their counted runs lacks.
  function lowerBoundNote(c, id) {
    const evidenceField = id === "idle_gpu_seconds" ? "idle_gpu_evidence" : "gpu_energy_evidence";
    const levelsHit = [];
    let missing = 0;
    for (const lv of [c.baseline_level, c.treatment_level]) {
      let hit = false;
      runs.forEach((r, idx) => {
        if (!selection[idx] || r.factor_value !== lv || r[evidenceField] !== "lower_bound") return;
        hit = true;
        if (r.wall_seconds != null && r.coverage_ratio != null) missing = Math.max(missing, r.wall_seconds * (1 - r.coverage_ratio));
      });
      if (hit) levelsHit.push(levelLabel(lv));
    }
    return joinAnd(levelsHit) + " runs lack " + (missing >= 0.5 ? "up to " + fmtDur(Math.round(missing)) + " of " : "some ")
      + "telemetry, so their totals are lower bounds: the difference holds for the observed time only and states no saving over the whole run.";
  }
  function renderTiles() {
    kpiHost.textContent = "";
    tileNote.textContent = "";
    const contrasts = analysis.contrasts || [];
    const pair = shownPair();
    const lead = contrasts.find(c => verdictMetrics.indexOf(c.metric) >= 0 && c.treatment_level === pair.treatment)
      || contrasts.find(c => verdictMetrics.indexOf(c.metric) >= 0) || contrasts[0] || null;
    if (!lead) return;
    const observedNotes = [];
    const observedLabels = [];
    for (const id of TILE_METRICS) {
      const spec = specs.find(s => s.metric === id);
      if (!spec) continue;
      const c = lead ? contrasts.find(x => x.metric === id && x.treatment_level === lead.treatment_level) : null;
      const observed = c != null && c.lower_bound === true;
      const card = el("div", "kpi");
      card.setAttribute("data-metric", id);
      card.appendChild(el("div", "kpi-label", observed ? spec.label + " · observed" : spec.label));
      const big = el("div", "kpi-val");
      const means = el("div", "delta-means");
      const statLine = el("div", "kpi-sub");
      if (!c) {
        big.textContent = ND;
        if (spec.sampling_sensitive && analysis.sampling_interval_warning) {
          statLine.textContent = "withheld: different sampling intervals";
          statLine.title = capitalizeFirst(analysis.sampling_interval_warning);
        } else {
          statLine.textContent = factor ? ("no values for two " + factor + " levels") : "no primary factor to compare";
        }
      } else {
        const diff = c.mean_treat - c.mean_base;
        const change = c.unit === "%" ? [signedText(diff, 1), "pp"] : (c.delta_pct != null ? [signedText(c.delta_pct, 1), "%"] : [signedText(diff, 2), c.unit]);
        const num = el("span", null, change[0]);
        num.appendChild(el("span", "unit", change[1]));
        big.appendChild(num);
        big.title = (observed ? "Observed totals: " : "") + levelLabel(c.treatment_level) + " compared with " + levelLabel(c.baseline_level) + " (reference)" + (c.unit === "%" ? " (difference in percentage points)" : "");
        if (spec.duration && c.speedup_x != null && c.speedup_x > 0) {
          const x = c.speedup_x;
          const speed = Math.abs(x - 1) < 0.005 ? null : (x > 1 ? (x.toFixed(2) + "× faster") : ((1 / x).toFixed(2) + "× slower"));
          if (speed) big.appendChild(el("span", "kpi-second", speed));
        }
        // Level means, baseline first.
        const hasPerLevel = c.base_lower_bound || c.treat_lower_bound;
        const baseLb = hasPerLevel ? !!c.base_lower_bound : !!c.lower_bound;
        const treatLb = hasPerLevel ? !!c.treat_lower_bound : !!c.lower_bound;
        for (const row of [[c.baseline_level, c.mean_base, c.n_base, baseLb], [c.treatment_level, c.mean_treat, c.n_treat, treatLb]]) {
          const lvlEl = el("span", "lvl", shortLevelLabel(row[0]));
          lvlEl.title = levelLabel(row[0]);
          means.appendChild(lvlEl);
          const value = el("span", null, metricText(id, row[1], row[3]));
          value.title = (row[3] ? "lower bound: " : "") + fixedText(row[1], 2) + " " + c.unit;
          means.appendChild(value);
          means.appendChild(el("span", "n", "n = " + row[2]));
        }
        const minCi = (model.tolerances || {}).min_runs_per_level_for_ci || 3;
        const needed = runsToAdd(c, factorName);
        const ivText = intervalPhrase(c);
        const methodNote = c.pct_interval_method === "log_ratio_welch"
          ? "Log-ratio Welch 95 % CI (accounts for reference-group variance)."
          : (c.pct_interval_method === "linear_approx" ? "Approximate percentage interval." : null);
        // Hide Hedges' g below n = 3 per group (`ANA-13`).
        const showEffect = c.n_base >= minCi && c.n_treat >= minCi && c.hedges_g != null;
        if (showEffect) {
          statLine.textContent = [ivText, "effect size " + signedText(c.hedges_g, 2)].filter(Boolean).join(" · ");
        } else {
          statLine.textContent = (ivText || "1 pair · no CI") + (needed ? " · add " + needed + " for 95% CI" : "");
        }
        statLine.title = [
          observed ? "Applies to observed totals only." : null,
          ivText || "One pair of runs, no interval.",
          methodNote,
          showEffect ? ("Hedges' g = " + signedText(c.hedges_g, 2) + " (standardized mean difference).") : null
        ].filter(Boolean).join(" ");
        if (observed) {
          observedLabels.push(spec.label);
          const note = lowerBoundNote(c, id);
          if (observedNotes.indexOf(note) < 0) observedNotes.push(note);
        }
      }
      card.appendChild(big);
      card.appendChild(means);
      card.appendChild(statLine);
      kpiHost.appendChild(card);
    }
    if (observedNotes.length) {
      tileNote.textContent = "▲ " + joinAnd(observedLabels) + " (observed only): " + observedNotes.join(" ");
    }
  }

  const main = document.getElementById("hpc-main");

  // Every level against the reference, when there are more than two levels:
  // the differences side by side, in the order of the levels, not ranked.
  const levelsCard = el("section", "card hidden");
  levelsCard.setAttribute("aria-label", "Every level against the reference");
  main.appendChild(levelsCard);
  function contrastCellTd(c) {
    const td = el("td", "num");
    if (!c) {
      td.textContent = ND;
      return td;
    }
    const change = c.unit === "%" ? signedText(c.mean_treat - c.mean_base, 1) + " pp"
      : (c.delta_pct != null ? signedText(c.delta_pct, 1) + " %" : signedText(c.mean_treat - c.mean_base, 2) + " " + c.unit);
    const wrap = el("div", "lvl-cell");
    const top = el("span", "lvl-delta", (c.lower_bound ? "observed " : "") + change);
    if (c.confounded) {
      const warn = el("span", "lvl-warn", "▲");
      warn.title = "Another setting or provenance attribute also differs between these two groups.";
      top.appendChild(warn);
    }
    wrap.appendChild(top);
    wrap.appendChild(el("span", "lvl-ci", intervalPhrase(c) || "one pair of runs"));
    td.appendChild(wrap);
    return td;
  }
  function rebuildLevels() {
    const pair = shownPair();
    levelsCard.textContent = "";
    levelsCard.classList.toggle("hidden", pair.treatments.length < 2);
    if (pair.treatments.length < 2) return;
    const head = el("div", "card-head");
    head.appendChild(el("h2", null, "Every level against " + levelLabel(pair.reference)));
    head.appendChild(el("span", "card-hint", "Differences of the level means from the reference, in level order; none is ranked or called best."));
    levelsCard.appendChild(head);
    const contrasts = analysis.contrasts || [];
    const metricsShown = verdictMetrics.filter(id => specs.some(s => s.metric === id));
    const tbl = el("table", "cmp-table");
    const thead = el("thead");
    thead.appendChild(headRow([factorName, ["Runs", true]].concat(metricsShown.map(id => [(specs.find(s => s.metric === id) || {}).label || id, true]))));
    tbl.appendChild(thead);
    const tbody = el("tbody");
    let anyConfounded = false;
    for (const t of pair.treatments) {
      const tr = el("tr");
      const any = contrasts.find(c => c.treatment_level === t) || {};
      const nameTd = el("td", "mono", shortLevelLabel(t) + (t === pair.treatment ? " (shown above)" : ""));
      nameTd.title = levelLabel(t);
      tr.appendChild(nameTd);
      tr.appendChild(el("td", "num", any.n_treat != null ? any.n_treat + " vs " + any.n_base : ND));
      for (const id of metricsShown) {
        const c = contrasts.find(x => x.metric === id && x.treatment_level === t);
        if (c && c.confounded) anyConfounded = true;
        tr.appendChild(contrastCellTd(c));
      }
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    const scroller = el("div", "table-scroll");
    scroller.appendChild(tbl);
    levelsCard.appendChild(scroller);
    if (anyConfounded) {
      levelsCard.appendChild(el("p", "lvl-footnote", "▲ Another setting or provenance attribute also differs between this level and the reference (see \"What differs between the runs\" below)."));
    }
  }

  // Where the time went (per-phase breakdown): promoted and expanded when
  // `--by-phase` was passed (`VIS-25`), and available whenever phase deltas
  // were computed (`ANA-19`).
  const byPhaseFocus = payload.by_phase_focus === true;
  const phaseDeltas = model.phase_deltas || [];
  const phaseDriver = model.phase_driver_summary || null;
  const phaseFold = makeFoldCard(
    "Where the time went (by phase)",
    "Per-phase duration and energy breakdown",
    byPhaseFocus || phaseDeltas.length > 0
  );
  const phaseCard = phaseFold.card;
  phaseCard.id = "hpc-phase-breakdown";
  if (byPhaseFocus) {
    phaseCard.setAttribute("data-by-phase", "true");
    phaseFold.tools.appendChild(el("span", "pill pill-auth", "By-phase focus"));
  }
  const phaseBody = phaseFold.body;
  function computePhaseDeltas(modelRuns, inclusions, sel, selectedFactor, tol) {
    if (!modelRuns || modelRuns.length !== inclusions.length) return null;
    const groups = factorGroups(inclusions, sel);
    const pairs = [];
    if (groups.baseline != null && groups.treatments.length > 0) {
      for (const t of groups.treatments) {
        pairs.push([
          groups.levels[groups.baseline],
          groups.includedIdx[groups.baseline],
          groups.levels[t],
          groups.includedIdx[t]
        ]);
      }
    } else {
      const countedIdx = [];
      for (let i = 0; i < sel.length; i++) if (sel[i]) countedIdx.push(i);
      if (countedIdx.length === 2) {
        const i0 = countedIdx[0], i1 = countedIdx[1];
        pairs.push([inclusions[i0].job_id, [i0], inclusions[i1].job_id, [i1]]);
      }
    }
    if (!pairs.length) return [];
    const factorIsSampling = isSamplingIntervalFactor(selectedFactor);
    const out = [];
    for (const [baseLabel, baseIndices, treatLabel, treatIndices] of pairs) {
      const order = [];
      for (const idx of baseIndices.concat(treatIndices)) {
        const run = modelRuns[idx];
        if (!run) continue;
        const bands = (run.phase_bands || [])
          .filter(b => b.track === "main" && b.name !== "queue")
          .slice()
          .sort((a, b) => (a.start_unix || 0) - (b.start_unix || 0));
        for (const band of bands) {
          if (order.indexOf(band.name) < 0) order.push(band.name);
        }
      }
      const meanWall = indices => {
        const vals = indices
          .map(idx => inclusions[idx] && inclusions[idx].wall_seconds)
          .filter(v => v != null && isFinite(v));
        return vals.length ? vals.reduce((a, b) => a + b, 0) / vals.length : null;
      };
      const baseWall = meanWall(baseIndices);
      const treatWall = meanWall(treatIndices);
      const wallDeltaS = (baseWall != null && treatWall != null) ? (treatWall - baseWall) : null;
      const collectPhase = (indices, phaseName) => {
        const durs = [], energies = [], presentIdx = [];
        for (const idx of indices) {
          const run = modelRuns[idx];
          if (!run) continue;
          const matching = (run.phase_bands || []).filter(b => b.track === "main" && b.name === phaseName);
          if (!matching.length) continue;
          presentIdx.push(idx);
          durs.push(matching.reduce((s, b) => s + (b.duration_seconds || 0), 0));
          if (matching.every(b => b.gpu_energy_wh != null && isFinite(b.gpu_energy_wh))) {
            energies.push(matching.reduce((s, b) => s + b.gpu_energy_wh, 0));
          }
        }
        return [durs, energies, presentIdx];
      };
      for (const phaseName of order) {
        const [baseDurs, baseE, basePresent] = collectPhase(baseIndices, phaseName);
        const [treatDurs, treatE, treatPresent] = collectPhase(treatIndices, phaseName);
        if (!baseDurs.length || !treatDurs.length) continue;
        const meanBaseS = baseDurs.reduce((a, b) => a + b, 0) / baseDurs.length;
        const meanTreatS = treatDurs.reduce((a, b) => a + b, 0) / treatDurs.length;
        const deltaS = meanTreatS - meanBaseS;
        const deltaPct = meanBaseS > 0 ? round2(deltaS / meanBaseS * 100) : null;
        const shareOfWallDeltaPct = (wallDeltaS != null && Math.abs(wallDeltaS) >= 0.5)
          ? round2(deltaS / wallDeltaS * 100)
          : null;
        const combinedPresent = basePresent.concat(treatPresent).map(idx => inclusions[idx]).filter(Boolean);
        const energyComparable = !factorIsSampling
          && samplingIntervalComparable(combinedPresent) == null
          && uptimeComparableReason(combinedPresent, tol) == null
          && combinedPresent.every(r => r.gpu_energy_evidence !== "partial_node_scope");
        let energyBaseWh = null, energyTreatWh = null, energyDeltaWh = null;
        if (energyComparable && baseE.length === basePresent.length && treatE.length === treatPresent.length && baseE.length && treatE.length) {
          const eb = baseE.reduce((a, b) => a + b, 0) / baseE.length;
          const et = treatE.reduce((a, b) => a + b, 0) / treatE.length;
          energyBaseWh = round4(eb);
          energyTreatWh = round4(et);
          energyDeltaWh = round4(et - eb);
        }
        out.push({
          phase: phaseName,
          baseline_level: baseLabel,
          treatment_level: treatLabel,
          n_base: baseDurs.length,
          n_treat: treatDurs.length,
          mean_base_s: round2(meanBaseS),
          mean_treat_s: round2(meanTreatS),
          delta_s: round2(deltaS),
          delta_pct: deltaPct,
          share_of_wall_delta_pct: shareOfWallDeltaPct,
          energy_base_wh: energyBaseWh,
          energy_treat_wh: energyTreatWh,
          energy_delta_wh: energyDeltaWh
        });
      }
    }
    return out;
  }
  function summarizePhaseDriverClient(deltas) {
    if (!deltas || !deltas.length) return null;
    const first = deltas[0];
    const pairDeltas = deltas.filter(d => d.baseline_level === first.baseline_level && d.treatment_level === first.treatment_level);
    let driver = null;
    for (const d of pairDeltas) {
      if (Math.abs(d.delta_s) >= 1.0 && d.share_of_wall_delta_pct != null && d.share_of_wall_delta_pct >= 50.0) {
        if (!driver || Math.abs(d.delta_s) > Math.abs(driver.delta_s)) driver = d;
      }
    }
    if (!driver) return null;
    return "Most of the wall-time change was in " + driver.phase + " (" + signedText(driver.delta_s, 1) + " s: "
      + fixedText(driver.mean_base_s, 1) + " s → " + fixedText(driver.mean_treat_s, 1) + " s, "
      + fixedText(driver.share_of_wall_delta_pct, 0) + " % of wall-time delta).";
  }
  function currentPhaseAnalysis() {
    const pair = shownPair();
    const filterForPair = rows => pair.treatment != null
      ? rows.filter(d => d.treatment_level === pair.treatment && (pair.reference == null || d.baseline_level === pair.reference))
      : rows;
    if (isDefaultSelection()) {
      const visible = filterForPair(phaseDeltas);
      const rows = visible.length ? visible : (pair.isDefault ? phaseDeltas : []);
      const driver = pair.isDefault ? phaseDriver : summarizePhaseDriverClient(rows);
      return { all: phaseDeltas, visible: rows, driver: driver, unavailableForExploratory: false };
    }
    const tol = Object.assign({ telemetry_uptime_spread: 0.05 }, model.tolerances || {});
    const recomputed = computePhaseDeltas(model.runs, runs, selection, model.selected_factor, tol);
    if (recomputed != null) {
      const visible = filterForPair(recomputed);
      return { all: recomputed, visible: visible, driver: summarizePhaseDriverClient(visible), unavailableForExploratory: false };
    }
    return { all: [], visible: [], driver: null, unavailableForExploratory: phaseDeltas.length > 0 };
  }
  function rebuildPhases() {
    phaseBody.textContent = "";
    const phaseAnalysis = currentPhaseAnalysis();
    const rowsToShow = phaseAnalysis.visible;
    const phaseMatrixRows = (analysis.factor_rows || []).filter(r => r.section === "phases");
    const show = byPhaseFocus || rowsToShow.length > 0 || phaseAnalysis.unavailableForExploratory;
    phaseCard.classList.toggle("hidden", !show);
    if (!show) return;
    if (phaseAnalysis.unavailableForExploratory) {
      phaseBody.appendChild(el("p", "quick-note", "Per-phase deltas are only available for the default set because per-run phase bands are not embedded in this report."));
      return;
    }
    if (phaseAnalysis.driver) {
      phaseBody.appendChild(el("p", "quick-note", phaseAnalysis.driver));
    }
    if (rowsToShow.length > 0) {
      const tbl = el("table", "cmp-table");
      const thead = el("thead");
      thead.appendChild(headRow(["Phase", "Groups", ["Baseline", true], ["Treatment", true], ["Duration Δ (s)", true], ["Share of wall Δ (%)", true], ["GPU energy Δ (Wh)", true]]));
      tbl.appendChild(thead);
      const tbody = el("tbody");
      for (const d of rowsToShow) {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", phaseDisplayName(d.phase, false)));
        tr.appendChild(el("td", "mono", d.baseline_level + " → " + d.treatment_level));
        tr.appendChild(el("td", "num", fmtDur(d.mean_base_s) + " (n=" + d.n_base + ")"));
        tr.appendChild(el("td", "num", fmtDur(d.mean_treat_s) + " (n=" + d.n_treat + ")"));
        const deltaText = signedText(d.delta_s, 1) + (d.delta_pct != null ? (" (" + signedText(d.delta_pct, 1) + "%)") : "");
        tr.appendChild(el("td", "num", deltaText));
        tr.appendChild(el("td", "num", d.share_of_wall_delta_pct != null ? fixedText(d.share_of_wall_delta_pct, 0) : ND));
        tr.appendChild(el("td", "num", d.energy_delta_wh != null ? signedText(d.energy_delta_wh, 2) : ND));
        tbody.appendChild(tr);
      }
      tbl.appendChild(tbody);
      const scroller = el("div", "table-scroll");
      scroller.appendChild(tbl);
      phaseBody.appendChild(scroller);
    } else if (byPhaseFocus && phaseMatrixRows.length > 0) {
      const tbl = el("table", "matrix");
      matrixHead(tbl, false);
      const tbody = el("tbody");
      for (const row of phaseMatrixRows) tbody.appendChild(matrixRow(row, false));
      tbl.appendChild(tbody);
      const scroller = el("div", "matrix-scroll");
      scroller.appendChild(tbl);
      phaseBody.appendChild(scroller);
    } else if (byPhaseFocus) {
      phaseBody.appendChild(el("p", "quick-note", "No comparable per-phase records were found across the counted runs."));
    }
  }
  if (byPhaseFocus) main.appendChild(phaseCard);

  // Per-run results by factor level: primary metrics immediately visible,
  // secondary metrics one click away. Positioned after Runs and Telemetry overlay.
  const dotCard = el("section", "card");
  const dotTitle = "Results per run" + (factor ? " by " + factor : (grouping && colorLevels.length > 1 ? " by " + grouping.label : ""));
  dotCard.setAttribute("aria-label", dotTitle);
  const dotHead = el("div", "card-head");
  dotHead.appendChild(el("h2", null, dotTitle));
  const dotKey = el("div", "cdp-key");
  dotKey.appendChild(el("span", null, "● counted run"));
  const dotHollowKey = el("span", null, "○ run not counted");
  dotKey.appendChild(dotHollowKey);
  dotKey.appendChild(el("span", null, "◇ mean"));
  const dotCiLegend = el("span");
  dotKey.appendChild(dotCiLegend);
  dotHead.appendChild(dotKey);
  dotCard.appendChild(dotHead);
  const dotGrid = el("div", "cdp-grid");
  dotCard.appendChild(dotGrid);
  const dotMore = el("details", "sub-fold hidden");
  const dotMoreSum = el("summary", null, "More metrics");
  dotMore.appendChild(dotMoreSum);
  const dotMoreGrid = el("div", "cdp-grid");
  dotMore.appendChild(dotMoreGrid);
  dotCard.appendChild(dotMore);

  // Summaries per group of the runs counted now.
  let groupAggregates = [];
  function dotRows(spec) {
    const summaryOf = (label, set) => aggregateSummary((set || []).find(a => a.metric === spec.metric && a.group_label === label));
    const indexes = keep => runs.map((r, idx) => idx).filter(keep);
    const rows = [];
    if (colorLevels.length) {
      const reference = shownPair().reference;
      colorLevels.forEach((lv, i) => rows.push({ label: colorLevelLabel(lv), fullLabel: colorLevelTitle(lv), group: i, colorIdx: i % 6, idxs: indexes(idx => colorLevelOf(idx) === i), summary: summaryOf("factor=" + lv, groupAggregates), reference: lv === reference }));
      const other = indexes(idx => colorLevelOf(idx) == null);
      if (other.length) rows.push({ label: "no " + factorName, colorIdx: null, idxs: other, summary: null });
    } else {
      runs.forEach((r, idx) => rows.push({ label: "Job " + r.job_id, colorIdx: idx % 6, idxs: [idx], summary: null, job: true }));
      rows.push({ label: "All counted", colorIdx: null, idxs: [], summary: summaryOf("all included runs", analysis.aggregates), all: true });
    }
    return rows;
  }

  function renderDotPanel(spec, W) {
    const d = display(spec.metric);
    const rows = dotRows(spec);
    const panel = el("div", "cdp-panel");
    const heading = el("h3", null, spec.label);
    panel.appendChild(heading);
    const observedVals = [];
    for (const row of rows) {
      for (const idx of row.idxs) {
        const v = runs[idx][spec.metric];
        if (v != null && isFinite(v)) observedVals.push(v);
      }
      if (row.summary && row.summary.mean != null && isFinite(row.summary.mean)) observedVals.push(row.summary.mean);
    }
    const allNonNegative = observedVals.every(v => v >= 0);
    const axisMax = spec.unit === "%" ? 100 : null;
    const clampIntervalVal = v => {
      let c = allNonNegative ? Math.max(0, v) : v;
      if (axisMax != null) c = Math.min(axisMax, c);
      return c;
    };
    const vals = observedVals.slice();
    for (const row of rows) {
      if (row.summary && row.summary.lo != null && isFinite(row.summary.lo) && isFinite(row.summary.hi)) {
        vals.push(clampIntervalVal(row.summary.lo), clampIntervalVal(row.summary.hi));
      }
    }
    if (!vals.length) {
      heading.textContent = spec.label + " (" + d.unit + ")";
      panel.appendChild(el("p", "empty-note", "No run recorded this metric."));
      return panel;
    }
    let lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals);
    if (axisMax != null) hi = Math.min(axisMax, hi);
    if (lo > hi) lo = hi;
    // Values equal up to rounding noise are one value: the axis around it is
    // widened instead of spread over the noise. The level means come rounded
    // to two decimals, so a spread below 0.01 is that rounding, not the runs.
    if (hi - lo < Math.max(Math.max(Math.abs(hi), Math.abs(lo), 1) * 1e-6, 0.01)) {
      const pad = Math.abs(hi) > 0 ? Math.abs(hi) * 0.1 : 1;
      lo = allNonNegative ? Math.max(0, lo - pad) : lo - pad;
      hi = axisMax != null ? Math.min(axisMax, hi + pad) : hi + pad;
      if (hi - lo < 1e-9) lo = Math.max(0, hi - pad);
    }
    const padSpan = (hi - lo) * 0.08;
    lo = allNonNegative ? Math.max(0, lo - padSpan) : lo - padSpan;
    hi = axisMax != null ? Math.min(axisMax, hi + padSpan) : hi + padSpan;
    if (!(hi > lo)) hi = lo + 1;
    // Durations and GPU times are drawn in minutes or hours once they are
    // long; the labels write a duration the way the rest of the page does.
    const scale = d.kind ? axisScale(d.kind, hi) : { div: 1, unit: d.unit };
    heading.textContent = spec.label + " (" + scale.unit + ")";
    // How a row's label writes a value: a duration as the page writes
    // durations, a GPU time in the axis unit with one decimal, any other
    // number with the digits listed for it.
    const valueText = d.kind === "duration" ? fmtDur
      : (d.kind === "gpu_time" && scale.div > 1 ? (v => (v / scale.div).toFixed(1)) : (v => v.toFixed(d.digits)));
    const tk = niceTicks(lo / scale.div, hi / scale.div, 4);
    // As many decimals as the step has: a step of 2.5 writes 22.5, not 23.
    const whole = v => Math.abs(v - Math.round(v)) < 1e-9;
    let tickDigits = whole(tk.step) ? 0 : (whole(tk.step * 10) ? 1 : 2);
    // Two ticks never read the same.
    while (tickDigits < 6 && new Set(tk.ticks.map(t => t.toFixed(tickDigits))).size < tk.ticks.length) tickDigits++;
    const LBL = 152, RCOL = 118, TOP = 6, AX = 20;
    // Many runs share one strip per group; the panel stays about 120 px high
    // for up to three groups.
    const RH = crowded ? Math.max(32, Math.min(90, Math.floor(96 / rows.length))) : 30;
    const plotR = W - RCOL - 8;
    const H = TOP + rows.length * RH + AX;
    const x = v => LBL + ((v - lo) / (hi - lo)) * (plotR - LBL);
    const svg = svgEl("svg", { viewBox: "0 0 " + W + " " + H, width: W, height: H, role: "img", "aria-label": spec.label + ", " + dotTitle.toLowerCase() }, "cdp-svg");
    for (const t of tk.ticks) {
      if (t * scale.div < lo - 1e-9 || t * scale.div > hi + 1e-9) continue;
      const tx = x(t * scale.div);
      svg.appendChild(svgEl("line", { x1: tx, x2: tx, y1: TOP, y2: H - AX }, "cdp-gridline"));
      svg.appendChild(svgText(tx, H - 6, t.toFixed(tickDigits), "cdp-tick", "middle"));
    }
    rows.forEach((row, i) => {
      const cy = TOP + i * RH + RH / 2;
      if (row.all) svg.appendChild(svgEl("line", { x1: 0, x2: W, y1: cy - RH / 2, y2: cy - RH / 2 }, "cdp-sep"));
      const fillCls = row.colorIdx == null ? "cdp-all" : ("sf" + row.colorIdx);
      const strokeCls = row.colorIdx == null ? "cdp-all" : ("ss" + row.colorIdx);
      // A job ID is never cut short; a long level value keeps both prefix and suffix, with full text in tooltip.
      const dispLabel = row.job ? row.label : middleEllipsis(row.label, 22);
      const here = row.all ? runs.map((r, idx) => idx) : row.idxs;
      const s = row.summary;
      const countedHere = s && s.n != null ? s.n : here.filter(idx => selection[idx] && runs[idx][spec.metric] != null && isFinite(runs[idx][spec.metric])).length;
      // One counted run needs no count.
      const countText = [row.reference ? "reference" : "", here.length === 1 && countedHere === 1 ? "" : countedHere + " of " + here.length + (here.length === 1 ? " run" : " runs")].filter(Boolean).join(" · ");
      const label = svgText(4, countText ? cy - 1 : cy + 4, dispLabel, "cdp-label");
      const tipLabel = row.fullLabel || row.label;
      if (!row.job && (dispLabel !== tipLabel)) addTooltip(label, tipLabel);
      svg.appendChild(label);
      if (countText) svg.appendChild(svgText(4, cy + 11, countText, "cdp-n"));
      if (s && s.lo != null && !s.notComparable) {
        const iy = crowded ? cy + RH / 2 - 8 : cy + 5;
        if (s.hi > s.lo) {
          const loDraw = Math.max(lo, s.lo);
          const hiDraw = Math.min(hi, s.hi);
          const loClipped = s.lo < lo - 1e-9;
          const hiClipped = s.hi > hi + 1e-9;
          svg.appendChild(svgEl("line", { x1: x(loDraw), x2: x(hiDraw), y1: iy, y2: iy }, "cdp-interval " + strokeCls + (s.kind === "range" ? " cdp-range" : "")));
          if (!loClipped) svg.appendChild(svgEl("line", { x1: x(loDraw), x2: x(loDraw), y1: iy - 4, y2: iy + 4 }, "cdp-interval " + strokeCls));
          if (!hiClipped) svg.appendChild(svgEl("line", { x1: x(hiDraw), x2: x(hiDraw), y1: iy - 4, y2: iy + 4 }, "cdp-interval " + strokeCls));
        }
        const mx = x(s.mean);
        const diamond = svgEl("path", { d: "M" + mx + "," + (iy - 5) + " L" + (mx + 5) + "," + iy + " L" + mx + "," + (iy + 5) + " L" + (mx - 5) + "," + iy + " Z" }, "cdp-mean " + strokeCls);
        const bounds = d.kind ? (metricText(spec.metric, s.lo, false) + " … " + metricText(spec.metric, s.hi, false)) : (s.lo.toFixed(d.digits) + " … " + s.hi.toFixed(d.digits) + " " + d.unit);
        addTooltip(diamond, row.label + ": mean " + metricText(spec.metric, s.mean, s.lowerBound) + (s.kind === "ci95" ? (", 95 % CI " + bounds) : (s.kind === "range" ? (", range " + bounds) : "")));
        svg.appendChild(diamond);
      }
      const drawn = row.idxs.filter(idx => runs[idx][spec.metric] != null && isFinite(runs[idx][spec.metric]));
      const swarm = crowded ? beeswarmOffsets(drawn.map(idx => x(runs[idx][spec.metric])), 7, (RH - 14) / 2 - 3.5) : drawn.map((_, k) => ((k % 3) - 1) * 3);
      drawn.forEach((idx, k) => {
        const r = runs[idx];
        const v = r[spec.metric];
        const counted = selection[idx];
        const dot = svgEl("circle", { cx: x(v), cy: cy - 7 + swarm[k], r: crowded ? 3.3 : 3.8 }, counted ? ("cdp-run " + fillCls) : "cdp-hollow");
        if (row.group != null) dot.setAttribute("data-group", String(row.group));
        addTooltip(dot, "Job " + r.job_id + ": " + metricText(spec.metric, v, false) + (d.kind ? " (" + rawNumber(v) + " " + d.unit + ")" : "") + (counted ? "" : " · not counted"));
        svg.appendChild(dot);
      });
      // A run on a row of its own states its value.
      const own = row.job && drawn.length ? valueText(runs[row.idxs[0]][spec.metric]) : null;
      if (s || own != null) {
        const value = svgText(W - 4, cy + 4, s ? summaryText(s, valueText) : own, "cdp-value", "end");
        if (s && s.notComparable) addTooltip(value, s.notComparable);
        svg.appendChild(value);
      }
    });
    panel.appendChild(svg);
    return panel;
  }
  // The panels are drawn at the width of their grid column, so their text
  // keeps its size in one column or two.
  function dotPanelWidth() {
    const cols = String(getComputedStyle(dotGrid).gridTemplateColumns || "").split(" ").filter(Boolean).length || 1;
    const gap = parseFloat(getComputedStyle(dotGrid).columnGap) || 0;
    const w = Math.round((dotGrid.clientWidth - gap * (cols - 1)) / cols);
    return w > 0 ? Math.max(380, Math.min(960, w)) : 540;
  }
  let dotWidth = 0;
  function rebuildDots() {
    const tolerances = model.tolerances || {};
    groupAggregates = grouping ? buildAggregates(specs, groupedRuns, selection, tolerances) : analysis.aggregates;
    dotCiLegend.textContent = capitalizeFirst(grouping ? buildCiLegend(groupAggregates, true, tolerances)
      : (analysis.ci_legend || buildCiLegend(analysis.aggregates, factor != null, tolerances)));
    dotHollowKey.classList.toggle("hidden", selection.every(Boolean));
    dotWidth = dotPanelWidth();
    dotGrid.textContent = "";
    dotMoreGrid.textContent = "";
    const primarySpecs = specs.filter(s => TILE_METRICS.indexOf(s.metric) >= 0);
    const shownSpecs = primarySpecs.length ? primarySpecs : specs;
    const secondarySpecs = primarySpecs.length ? specs.filter(s => TILE_METRICS.indexOf(s.metric) < 0) : [];
    for (const spec of shownSpecs) dotGrid.appendChild(renderDotPanel(spec, dotWidth));
    if (secondarySpecs.length) {
      dotMore.classList.remove("hidden");
      dotMoreSum.textContent = "More metrics (" + secondarySpecs.length + "): " + secondarySpecs.map(s => s.label).join(", ");
      for (const spec of secondarySpecs) dotMoreGrid.appendChild(renderDotPanel(spec, dotWidth));
    } else {
      dotMore.classList.add("hidden");
    }
    fadeOtherGroups();
  }
  // The dots of the groups not picked in the legend step back.
  function fadeOtherGroups() {
    for (const dot of dotCard.querySelectorAll("circle[data-group]")) {
      dot.classList.toggle("faded", pinnedGroup != null && dot.getAttribute("data-group") !== String(pinnedGroup));
    }
  }
  comparisonResize = () => {
    if (dotPanelWidth() !== dotWidth) rebuildDots();
  };

  // Runs: what each run measured, and whether it counts.
  const runCard = el("section", "card");
  runCard.id = "hpc-runs";
  runCard.tabIndex = -1;
  runCard.setAttribute("aria-label", "Runs");
  const runHead = el("div", "card-head");
  runHead.appendChild(el("h2", null, "Runs"));
  runHead.appendChild(el("span", "card-hint", "Untick a run to see every result without it."));
  runCard.appendChild(runHead);
  const appMetricsByJobId = new Map();
  for (const run of (model.runs || [])) {
    const map = new Map();
    for (const m of (run.app_metrics || [])) map.set(m.name, m);
    appMetricsByJobId.set(String(run.job_id), map);
  }
  const appMetricCols = Array.from(new Set((model.runs || []).flatMap(run => (run.app_metrics || []).map(m => m.name)))).sort().slice(0, 4);
  const runTbl = el("table", "runs-table" + (appMetricCols.length > 0 ? " runs-wide" : ""));
  const runThead = el("thead");
  const runHr = el("tr");
  // Without a factor or groups there is no level to list.
  const levelColumn = factor || (grouping && colorLevels.length > 1 ? grouping.label : null);
  const runCols = [["Counted"], ["Job"], [levelColumn], ["State"], ["Telemetry uptime (%)", true], ["Wall time", true], ["GPU energy (Wh)", true], ["GPU utilization (%)", true]]
    .filter(col => col[0] != null)
    .map(col => ({ label: col[0], numeric: col[1] === true, isApp: false }))
    .concat(appMetricCols.map(label => ({ label, isApp: true })))
    .concat([{ label: "Note", isApp: false }]);
  for (const col of runCols) {
    const th = el("th", col.isApp ? "app-col num" : (col.numeric ? "num" : null));
    if (col.isApp) {
      th.title = "Application-reported final value (" + col.label + ")";
      String(col.label).split("_").forEach((part, i, parts) => {
        const last = i === parts.length - 1;
        th.appendChild(document.createTextNode(last ? part : part + "_"));
        if (!last) th.appendChild(document.createElement("wbr"));
      });
    } else {
      th.textContent = col.label;
    }
    runHr.appendChild(th);
  }
  runThead.appendChild(runHr);
  runTbl.appendChild(runThead);
  const runTbody = el("tbody");
  const noteCells = [];
  function runNote(r, idx) {
    const reasons = (r.exclusion_reasons || []).join("; ");
    if (!r.included_by_default) return selection[idx] ? ("counted in this selection · left out by default: " + reasons) : ("not counted: " + reasons);
    if (!selection[idx]) return "left out of this selection";
    if (r.gpu_energy_evidence === "lower_bound" || r.idle_gpu_evidence === "lower_bound") return "totals are lower bounds: telemetry has gaps";
    return "";
  }
  runs.forEach((r, idx) => {
    const tr = el("tr");
    const tdCb = el("td");
    const cb = document.createElement("input");
    cb.type = "checkbox";
    cb.id = "hpc-run-count-" + idx;
    cb.checked = selection[idx];
    cb.setAttribute("aria-label", "Count job " + r.job_id);
    cb.addEventListener("change", () => {
      selection[idx] = cb.checked;
      refresh();
    });
    checkboxes.push(cb);
    // The whole cell and the job ID toggle the run, not only the box.
    const hit = el("label", "run-hit");
    hit.appendChild(cb);
    tdCb.appendChild(hit);
    tr.appendChild(tdCb);
    const tdJob = el("td", "mono");
    const jobLabel = el("label", "run-hit-id", r.job_id);
    jobLabel.htmlFor = cb.id;
    tdJob.appendChild(jobLabel);
    tr.appendChild(tdJob);
    const tdLevel = el("td", "mono");
    const at = colorLevelOf(idx);
    const si = at == null ? null : at % 6;
    if (si != null) {
      const swatch = el("span", "series-line thick lc" + si + (SERIES_DASHES[si].length ? " dashed" : "") + " level-swatch");
      swatch.setAttribute("aria-hidden", "true");
      tdLevel.appendChild(swatch);
    }
    tdLevel.appendChild(document.createTextNode(at == null ? ND : colorLevels[at]));
    if (levelColumn) tr.appendChild(tdLevel);
    tr.appendChild(el("td", "mono", r.scheduler_state || ND));
    const tdUp = el("td", "num");
    if (r.coverage_ratio != null) {
      const meter = el("span", "cov-meter");
      meter.setAttribute("aria-hidden", "true");
      const fill = el("span", "cov-meter-fill");
      fill.style.width = (Math.max(0, Math.min(1, r.coverage_ratio)) * 100).toFixed(1) + "%";
      meter.appendChild(fill);
      tdUp.appendChild(meter);
      tdUp.appendChild(document.createTextNode(" " + fixedText(formatUptimePctFloor(r.coverage_ratio * 100, 0), 1)));
    } else {
      tdUp.textContent = ND;
    }
    tr.appendChild(tdUp);
    const tdWall = el("td", "num", metricText("wall_seconds", r.wall_seconds, false));
    if (r.wall_seconds != null) tdWall.title = rawNumber(r.wall_seconds) + " s";
    tr.appendChild(tdWall);
    const energy = totalCell(r, "gpu_energy_wh", "gpu_energy_evidence");
    const tdEnergy = el("td", "num", withoutUnit(energy.text, "Wh"));
    if (energy.title) tdEnergy.title = energy.title;
    tr.appendChild(tdEnergy);
    tr.appendChild(el("td", "num", withoutUnit(metricText("gpu_util_mean_pct", r.gpu_util_mean_pct, false), "%")));
    const runAppMap = appMetricsByJobId.get(String(r.job_id)) || new Map();
    for (const name of appMetricCols) {
      const m = runAppMap.get(name);
      const tdApp = el("td", "num", m ? fmtAppVal(m.last, m.unit) : ND);
      if (m) {
        tdApp.title = "App-reported (" + m.source + "): first " + fmtAppVal(m.first, m.unit) + " → last " + fmtAppVal(m.last, m.unit) + " · min " + fmtAppVal(m.min, null) + " · max " + fmtAppVal(m.max, null) + " (n=" + m.count + ")";
      }
      tr.appendChild(tdApp);
    }
    const tdNote = el("td", "note-cell");
    noteCells.push(tdNote);
    tr.appendChild(tdNote);
    runTbody.appendChild(tr);
  });
  runTbl.appendChild(runTbody);
  const runScroll = el("div", "table-scroll" + (total > 24 ? " table-tall" : ""));
  if (total > 24) {
    runScroll.tabIndex = 0;
    runScroll.setAttribute("role", "region");
    runScroll.setAttribute("aria-label", "Runs, scrollable");
  }
  runScroll.appendChild(runTbl);
  runCard.appendChild(runScroll);
  main.appendChild(runCard);
  function renderRunNotes() {
    runs.forEach((r, idx) => { noteCells[idx].textContent = runNote(r, idx).replace(/(\d) %/g, "$1\u00a0%"); });
  }

  // Telemetry of every run on one time axis: thin runs, thick level means.
  const ovCard = el("section", "card");
  ovCard.setAttribute("aria-label", "Telemetry over time");
  const ovHead = el("div", "card-head");
  const ovTitle = el("div", "card-title");
  ovTitle.appendChild(el("h2", null, "Telemetry over time"));
  const ovMark = el("span", "pill pill-explore", "◐ exploratory alignment");
  ovMark.title = "The time axis starts at another moment than the default. The verdict and the tiles do not depend on it.";
  ovTitle.appendChild(ovMark);
  ovHead.appendChild(ovTitle);
  const ovTools = el("div", "card-tools");
  const anchorField = el("label", "field");
  anchorField.appendChild(el("span", null, "t = 0 at"));
  const anchorSel = el("select", "btn btn-sm");
  for (const a of (ov.available_anchors || [])) {
    // An alignment some runs lack says so before it is chosen.
    const lacking = (model.runs || []).filter(r => resolveAnchorUnix(r, a) == null).length;
    const opt = el("option", null, anchorPhrase(a) + (a === ov.anchor_label ? " (default)" : "")
      + (lacking ? " · " + lacking + " of " + runs.length + " runs lack it" : ""));
    opt.value = a;
    anchorSel.appendChild(opt);
  }
  anchorSel.value = ov.anchor_label;
  anchorField.appendChild(anchorSel);
  ovTools.appendChild(anchorField);
  const tabs = el("div", "tabs");
  tabs.setAttribute("role", "tablist");
  tabs.setAttribute("aria-label", "Telemetry metric");
  ovTools.appendChild(tabs);
  ovHead.appendChild(ovTools);
  ovCard.appendChild(ovHead);
  const seriesBar = el("div", "series-bar");
  ovCard.appendChild(seriesBar);
  const ovBox = el("div", "chart-box");
  ovBox.id = "hpc-overlay-panel";
  ovBox.setAttribute("role", "tabpanel");
  ovCard.appendChild(ovBox);
  const ovMeta = el("div", "overlay-meta");
  ovCard.appendChild(ovMeta);
  main.appendChild(ovCard);

  let anchor = ov.anchor_label;
  let overlay = ov;
  let overlayMetric = OVERLAY_METRICS[0];
  const tabButtons = [];
  // The metric tabs control one panel, the chart; only the selected tab is
  // in the Tab order, and the arrow keys move between the tabs.
  const selectTab = b => {
    for (const t of tabButtons) {
      t.setAttribute("aria-selected", String(t === b));
      t.tabIndex = t === b ? 0 : -1;
    }
    ovBox.setAttribute("aria-labelledby", b.id);
  };
  OVERLAY_METRICS.forEach((m, i) => {
    const b = el("button", "tab", m.label);
    b.type = "button";
    b.id = "hpc-overlay-tab-" + i;
    b.setAttribute("role", "tab");
    b.setAttribute("aria-controls", ovBox.id);
    b.addEventListener("click", () => {
      overlayMetric = m;
      selectTab(b);
      overlayChanged();
    });
    tabButtons.push(b);
    tabs.appendChild(b);
  });
  selectTab(tabButtons[0]);
  anchorSel.addEventListener("change", () => {
    anchor = anchorSel.value;
    overlayChanged();
  });

  let ovChartEntry = null;
  const meanName = grouping ? "group mean" : "level mean";
  // Among many runs the pointer picks out one run or, over the legend, one
  // group; `pinnedGroup` is the group clicked in the legend.
  let hotRun = null, hotGroup = null;
  function overlayHighlightChanged() {
    if (ovChartEntry) ovChartEntry.chart.redraw(false, false);
  }
  // Stroke of a run's trace when there are many: grey, in the colour of its
  // group while that group or the run itself is picked out.
  function crowdedStroke(idx, at) {
    const active = hotGroup != null ? hotGroup : pinnedGroup;
    const color = css("--series-" + (at == null ? 0 : at % 6));
    if (hotRun === idx) return color;
    if (active != null && active === at) return withAlpha(color, 0.75);
    return withAlpha(css("--text-muted"), active != null ? 0.15 : (isDarkActive() ? 0.45 : 0.35));
  }
  function groupChip(at, name, n) {
    const chip = el("button", "series-chip");
    chip.type = "button";
    chip.setAttribute("aria-pressed", String(pinnedGroup === at));
    chip.title = "Highlight these runs in the charts";
    chip.appendChild(el("span", "series-line thick lc" + (at % 6) + (SERIES_DASHES[at % 6].length ? " dashed" : "")));
    chip.appendChild(document.createTextNode(name + " · " + n + (n === 1 ? " run" : " runs")));
    chip.addEventListener("click", () => {
      pinnedGroup = pinnedGroup === at ? null : at;
      for (const other of seriesBar.querySelectorAll("button.series-chip")) other.setAttribute("aria-pressed", String(other === chip && pinnedGroup === at));
      fadeOtherGroups();
      overlayHighlightChanged();
    });
    chip.addEventListener("mouseenter", () => { hotGroup = at; overlayHighlightChanged(); });
    chip.addEventListener("mouseleave", () => { hotGroup = null; overlayHighlightChanged(); });
    return chip;
  }
  function rebuildOverlay() {
    const defaultAnchor = anchor === ov.anchor_label;
    overlay = (defaultAnchor && isDefaultSelection() && !grouping) ? ov : alignOverlay(groupedModel, anchor, selection);
    hotRun = null;
    ovMark.classList.toggle("off", defaultAnchor);
    ovMeta.textContent = "";
    ovMeta.appendChild(el("span", "overlay-note", "Each run is resampled every " + fmtSecs(overlay.resample_interval_seconds) + " from t = 0 at " + anchorPhrase(anchor) + " and ends where it ended; a gap in a line is time without telemetry."
      + (colorLevels.length ? " A " + meanName + " is drawn only where every counted run " + (grouping ? "of the group" : "of the level") + " has a sample, so it ends with the shortest run." : "")));
    const missingAnchor = overlay.missing_anchor_job_ids || [];
    if (missingAnchor.length > LISTED_JOBS) {
      ovMeta.appendChild(el("span", "overlay-note", "Not drawn at this alignment, and not in a " + meanName + ": " + missingAnchor.length + " runs without " + anchorPhrase(anchor) + " (" + jobRanges(missingAnchor, LISTED_JOBS) + ")."));
    } else if (missingAnchor.length) {
      const why = missingAnchor.map(id => {
        const r = (model.runs || []).find(x => x.job_id === id);
        return id + " (" + (r ? anchorMissingReason(r, anchor) : "no " + anchorPhrase(anchor)) + ")";
      });
      ovMeta.appendChild(el("span", "overlay-note", "Not drawn at this alignment, and not in a " + meanName + ": " + joinAnd(why) + "."));
    }
    // Only the traces on show can hide each other.
    for (const n of (overlay.overlap_notes || [])) {
      if (n.metric === overlayMetric.key) ovMeta.appendChild(el("span", "overlay-note", n.text));
    }
    if (ovChartEntry) {
      const i = activeCharts.indexOf(ovChartEntry);
      if (i >= 0) activeCharts.splice(i, 1);
      ovChartEntry.chart.destroy();
      ovChartEntry = null;
    }
    ovBox.textContent = "";
    seriesBar.textContent = "";
    const grid = overlay.grid_rel_s || [];
    if (typeof uPlot === "undefined" || grid.length < 2) {
      ovBox.appendChild(el("p", "empty-note", "Too few aligned samples to draw the telemetry."));
      return;
    }
    const gridSpan = grid[grid.length - 1] - grid[0];
    const key = overlayMetric.key;
    const means = colorLevels.length ? (overlay.group_means || []) : [];
    const series = [{ label: "t" }];
    const data = [grid];
    let yMax = 0;
    // Series 1 onwards are the runs, in this order.
    const drawnRuns = [];
    (overlay.runs || []).forEach((r, runIdx) => {
      const origIdx = runs.findIndex(x => x.job_id === r.job_id);
      const effectiveIdx = origIdx >= 0 ? origIdx : runIdx;
      const counted = selection[effectiveIdx];
      const at = colorLevels.length ? colorLevelOf(effectiveIdx) : effectiveIdx;
      const idx = at == null ? 0 : at % 6;
      drawnRuns.push(effectiveIdx);
      const vals = r[key] || [];
      yMax = maxOf(vals, yMax);
      series.push({
        label: "Job " + r.job_id + (counted ? "" : " (not counted)"),
        stroke: () => crowded && counted ? crowdedStroke(effectiveIdx, at) : counted
          ? withAlpha(css("--series-" + idx), means.length ? (isDarkActive() ? 0.72 : 0.5) : 0.95)
          : withAlpha(css("--text-muted"), 0.8),
        width: counted ? (means.length ? 1.1 : 1.9) : 1,
        dash: counted ? (means.length ? undefined : SERIES_DASHES[idx]) : [2, 3],
        spanGaps: false,
        points: { show: false }
      });
      data.push(vals);
      if (!colorLevels.length) {
        const chip = el("span", "series-chip");
        chip.appendChild(el("span", "series-line " + (counted ? ("lc" + idx + (SERIES_DASHES[idx].length ? " dashed" : "")) : "lc-muted dotted")));
        chip.appendChild(document.createTextNode("Job " + r.job_id + (counted ? "" : " · not counted")));
        seriesBar.appendChild(chip);
      }
    });
    for (const g of means) {
      const values = g[key] || [];
      yMax = maxOf(values, yMax);
      const idx = g.series_index % 6;
      // A run without the chosen anchor is not drawn and not in the mean.
      const n = groupedRuns.filter((r, runIdx) => selection[runIdx] && r.factor_value === g.factor_level
        && missingAnchor.indexOf(r.job_id) < 0).length;
      series.push({
        label: colorLevelTitle(g.factor_level) + " mean",
        stroke: () => {
          const active = hotGroup != null ? hotGroup : pinnedGroup;
          return withAlpha(css("--series-" + idx), active != null && active !== g.series_index ? 0.3 : 1);
        },
        width: 2.8,
        dash: SERIES_DASHES[idx],
        spanGaps: false,
        points: { show: false }
      });
      data.push(values);
      if (crowded) {
        seriesBar.appendChild(groupChip(g.series_index, colorLevelLabel(g.factor_level), n));
        continue;
      }
      const chip = el("span", "series-chip");
      chip.appendChild(el("span", "series-line thick lc" + idx + (SERIES_DASHES[idx].length ? " dashed" : "")));
      chip.appendChild(document.createTextNode(shortLevelLabel(g.factor_level) + " · mean of " + n + (n === 1 ? " run" : " runs")));
      seriesBar.appendChild(chip);
    }
    if (means.length) {
      const thin = el("span", "series-chip");
      thin.appendChild(el("span", "series-line thin lc-muted"));
      if (crowded) thin.classList.add("series-key");
      thin.appendChild(document.createTextNode(crowded ? "thin grey: single runs · thick: " + meanName : "thin: single runs"));
      seriesBar.appendChild(thin);
    }
    if (selection.some(v => !v)) {
      const ex = el("span", "series-chip");
      ex.appendChild(el("span", "series-line lc-muted dotted"));
      ex.appendChild(document.createTextNode("dotted grey: not counted"));
      seriesBar.appendChild(ex);
    }
    const top = overlayMetric.fixed ? overlayMetric.fixed[1] : niceMax(Math.max(yMax, 1) * 1.1);
    const splits = overlayMetric.fixed ? [0, 25, 50, 75, 100] : [0, top / 2, top];
    // The run under the pointer is named in the corner of the chart.
    const traceName = el("span", "trace-name");
    traceName.setAttribute("aria-hidden", "true");
    const pickRun = seriesIndex => {
      const idx = seriesIndex == null ? null : drawnRuns[seriesIndex - 1];
      const next = idx == null ? null : idx;
      if (next === hotRun) return;
      hotRun = next;
      const at = next == null ? null : colorLevelOf(next);
      traceName.textContent = next == null ? "" : "Job " + runs[next].job_id + (at == null || colorLevels.length < 2 ? "" : " · " + colorLevelLabel(colorLevels[at]));
      overlayHighlightChanged();
    };
    const chart = new uPlot({
      width: cardPlotWidth(ovCard),
      height: 240,
      padding: [8, plotPadRight, 0, 0],
      legend: { show: false },
      cursor: crowded ? { y: false, points: { show: false }, focus: { prox: 14 } } : { y: false },
      axes: [makeXAxis(true, v => fmtRel(v, gridSpan), 1), makeYAxis(overlayMetric.unit === "GiB" ? "G" : overlayMetric.unit, splits)],
      scales: { x: { time: false }, y: { range: [0, top] } },
      plugins: [{
        hooks: {
          setSeries: [(u, seriesIndex) => { if (crowded) pickRun(seriesIndex); }],
          drawAxes: [u => {
            const ctx = u.ctx;
            const dpr = dprOf();
            const y0 = u.valToPos(0, "y", true);
            if (y0 < u.bbox.top - 1 || y0 > u.bbox.top + u.bbox.height + 1) return;
            ctx.save();
            ctx.strokeStyle = css("--border-control");
            ctx.lineWidth = dpr;
            ctx.beginPath();
            ctx.moveTo(u.bbox.left, y0);
            ctx.lineTo(u.bbox.left + u.bbox.width, y0);
            ctx.stroke();
            ctx.restore();
          }]
        }
      }],
      series
    }, data, ovBox);
    if (crowded) ovBox.appendChild(traceName);
    ovChartEntry = { chart, host: ovCard, height: 240 };
    activeCharts.push(ovChartEntry);
  }
  // The alignment and the metric shown change what the figure and the
  // commands must say about them.
  function overlayChanged() {
    rebuildOverlay();
    rebuildRecreate();
    updateFigureScope();
  }

  // Place per-run dot plots after the Runs table and Telemetry overlay.
  main.appendChild(dotCard);
  if (!byPhaseFocus) main.appendChild(phaseCard);

  // What differs between the runs: open by default when confounders or other
  // differing settings exist; folded cleanly when runs agree on all other settings.
  const mxFold = makeFoldCard("What differs between the runs", "What differs between the runs", false);
  const mxCard = mxFold.card;
  const mxCount = el("span", "pill pill-neutral");
  mxFold.tools.appendChild(mxCount);
  const mxBody = el("div");
  mxFold.body.appendChild(mxBody);
  main.appendChild(mxCard);
  let mxInitialized = false;
  const mxOpen = { outcome: false, rest: false, perRun: false };
  // Most values of one setting the summary lists.
  const MAX_LISTED_VALUES = 6;
  // Columns: the runs of each factor level side by side, levels in order.
  const columns = [];
  const columnGroups = [];
  levels.forEach(lv => {
    const idxs = runs.map((r, idx) => idx).filter(idx => runs[idx].factor_value === lv);
    if (idxs.length) columnGroups.push({ label: factorName + " = " + lv, count: idxs.length });
    idxs.forEach(idx => columns.push(idx));
  });
  const ungrouped = runs.map((r, idx) => idx).filter(idx => columns.indexOf(idx) < 0);
  if (ungrouped.length && columnGroups.length) columnGroups.push({ label: "no " + factorName, count: ungrouped.length });
  ungrouped.forEach(idx => columns.push(idx));
  const groupStarts = new Set();
  columnGroups.reduce((at, g) => { groupStarts.add(at); return at + g.count; }, 0);

  // Whether the difference in this row is mixed up with the effect of the
  // factor: its values are distributed differently between the levels.
  function confounds(row) {
    return factor != null && row.differs_among_included === true && row.role === "uncontrolled_confounder"
      && (analysis.confounders || []).some(c => c.section === row.section && c.path === row.path && c.differs_between_groups === true);
  }
  function rowReading(row) {
    if (!row.differs_among_included) return { text: row.differs_only_via_excluded ? "differs only in runs not counted" : "identical" };
    if (confounds(row)) return { text: ROLE_READING[row.role], glyph: "▲" };
    if (row.role === "uncontrolled_confounder") return { text: factor ? "varies alike in every level" : "differs" };
    return { text: ROLE_READING[row.role] || row.role.replace(/_/g, " ") };
  }
  function matrixHead(tbl, flat, cols) {
    const shown = cols || columns;
    const thead = el("thead");
    const top = el("tr");
    const setting = el("th", null, "Setting");
    const reading = el("th", null, "Reading");
    const grouped = !flat && columnGroups.length > 0;
    if (grouped) {
      setting.rowSpan = 2;
      reading.rowSpan = 2;
    }
    top.appendChild(setting);
    top.appendChild(reading);
    const jobRow = grouped ? el("tr") : top;
    if (grouped) {
      for (const g of columnGroups) {
        const th = el("th", "lvl", g.label);
        th.colSpan = g.count;
        th.scope = "colgroup";
        top.appendChild(th);
      }
    }
    shown.forEach((idx, at) => {
      const th = el("th", "run-col" + (grouped && groupStarts.has(at) ? " lvl-start" : ""), runs[idx].job_id);
      th.scope = "col";
      if (!selection[idx]) th.appendChild(el("span", "cell-sub", "○ not counted"));
      jobRow.appendChild(th);
    });
    thead.appendChild(top);
    if (grouped) thead.appendChild(jobRow);
    tbl.appendChild(thead);
  }
  // The name of a setting and what its difference means.
  function appendSettingCells(tr, row) {
    const tdSetting = el("td", "set-cell");
    tdSetting.appendChild(el("span", "set-label", row.label || row.path));
    // The raw path of the field, where the plain label is not the path itself.
    // It breaks after a dot, not inside a name.
    if (row.label && row.label !== row.path) {
      const sub = el("span", "cell-sub mono");
      String(row.path).split(".").forEach((part, i, parts) => {
        const last = i === parts.length - 1;
        sub.appendChild(document.createTextNode(last ? part : part + "."));
        if (!last) sub.appendChild(document.createElement("wbr"));
      });
      tdSetting.appendChild(sub);
    }
    tr.appendChild(tdSetting);
    const reading = rowReading(row);
    const tdRole = el("td", "role-cell");
    if (reading.glyph) {
      const g = el("span", "glyph-warn role-glyph", reading.glyph);
      g.setAttribute("aria-hidden", "true");
      tdRole.appendChild(g);
    }
    tdRole.appendChild(document.createTextNode(reading.text));
    tr.appendChild(tdRole);
  }
  // Each setting once, with the runs counted by value: what differs reads at
  // a glance however many runs there are.
  function settingSummary(rows, idxs) {
    const tbl = el("table", "matrix setting-summary");
    const thead = el("thead");
    thead.appendChild(headRow(["Setting", "Reading", "Values and runs"]));
    tbl.appendChild(thead);
    const tbody = el("tbody");
    for (const row of rows) {
      const tr = el("tr", confounds(row) ? "row-confounder" : (row.role === "primary_factor" ? "row-factor" : ""));
      appendSettingCells(tr, row);
      const td = el("td", "value-counts");
      const counts = valueCounts(row, idxs);
      if (counts.length > MAX_LISTED_VALUES) {
        td.appendChild(el("span", null, counts.length === idxs.length ? "a different value in each of " + idxs.length + " runs" : counts.length + " different values in " + idxs.length + " runs"));
      } else {
        for (const c of counts) {
          const item = el("span", "value-count");
          const text = c.value == null ? "not recorded" : c.value;
          const shown = /^[0-9a-f]{64}$/i.test(text) ? text.slice(0, 12) + "…" : middleEllipsis(text, 44);
          const value = el("span", "mono", shown);
          if (shown !== text) value.title = text;
          item.appendChild(value);
          item.appendChild(document.createTextNode(" ×" + c.idxs.length + " "));
          const ids = c.idxs.map(idx => runs[idx].job_id);
          const jobs = el("span", "muted", "(" + jobRanges(ids, 3) + ")");
          jobs.title = "Jobs " + ids.join(", ");
          item.appendChild(jobs);
          td.appendChild(item);
        }
      }
      tr.appendChild(td);
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    return tableWrap(tbl);
  }
  function matrixRow(row, flat, cols) {
    const shown = cols || columns;
    const tr = el("tr", confounds(row) ? "row-confounder" : (row.role === "primary_factor" ? "row-factor" : ""));
    appendSettingCells(tr, row);
    // Only the runs that differ from the usual value stand out.
    const usual = !flat && (row.differs_among_included || row.differs_only_via_excluded) && row.role !== "primary_factor" ? modalValue(row, columns) : null;
    shown.forEach((idx, at) => {
      const v = row.values[idx];
      const cls = "mono" + (!flat && columnGroups.length && groupStarts.has(at) ? " lvl-start" : "")
        + (usual && (v == null ? null : String(v)) !== usual.value ? " cell-diff" : "");
      const isHexDigest = !flat && v != null && /^[0-9a-f]{64}$/i.test(String(v));
      const raw = v == null ? null : String(v);
      const displayVal = raw == null
        ? ND
        : (isHexDigest
          ? (raw.slice(0, 16) + "…")
          : (!flat ? raw.replace(/(@?sha256:)([0-9a-f]{12})[0-9a-f]{52}\b/gi, "$1$2…") : raw));
      const shortened = raw != null && displayVal !== raw;
      const td = (raw != null && displayVal.indexOf("/") >= 0)
        ? el("td", cls)
        : el("td", cls, displayVal);
      if (raw != null && displayVal.indexOf("/") >= 0) td.appendChild(pathEl(null, displayVal));
      if (shortened) td.title = raw;
      tr.appendChild(td);
    });
    return tr;
  }
  function rebuildMatrix() {
    const rows = analysis.factor_rows || [];
    const order = { primary_factor: 0, uncontrolled_confounder: 1, expected_variation: 2 };
    const settings = rows.filter(r => r.differs_among_included && order[r.role] != null).sort((a, b) => order[a.role] - order[b.role]);
    const outcomes = rows.filter(r => r.differs_among_included && r.role === "metric_outcome");
    const tolerated = rows.filter(r => r.differs_among_included && r.role === "measurement_quality");
    const leftOutOnly = rows.filter(r => r.differs_only_via_excluded);
    const leftOutSettings = leftOutOnly
      .filter(r => order[r.role] != null)
      .sort((a, b) => (confounderRank(a.section) - confounderRank(b.section)) || (order[a.role] - order[b.role]));
    const leftOutOther = leftOutOnly.filter(r => order[r.role] == null);
    const identical = rows.filter(r => !r.differs_among_included && !r.differs_only_via_excluded);
    const others = settings.filter(r => r.role !== "primary_factor").length;
    const showAllRunDiffs = countedNow() < 2 && settings.length === 0 && leftOutSettings.length > 0;
    mxCount.textContent = showAllRunDiffs
      ? plural(leftOutSettings.length, "difference across all runs", "differences across all runs")
      : (factor
        ? (others === 0 ? "no other setting differs" : plural(others, "other setting differs", "other settings differ"))
        : (settings.length === 0 && leftOutSettings.length > 0
          ? ("0 among counted · " + leftOutSettings.length + " in uncounted")
          : plural(settings.length, "setting differs", "settings differ")));
    mxCount.className = "pill " + (settings.some(confounds) ? "pill-warn" : (factor && others === 0 ? "pill-ok" : "pill-neutral"));
    if (!mxInitialized) {
      mxInitialized = true;
      mxFold.details.open = analysis.confounder_count > 0 || (factor ? others > 0 : settings.length > 0) || showAllRunDiffs;
    } else if (analysis.confounder_count > 0) {
      mxFold.details.open = true;
    }
    mxBody.textContent = "";
    const tbl = el("table", "matrix");
    matrixHead(tbl, false);
    const tbody = el("tbody");
    const span = columns.length + 2;
    if (settings.length) {
      for (const row of settings) tbody.appendChild(matrixRow(row, false));
    } else if (showAllRunDiffs) {
      const noteTr = el("tr", "group-row");
      const noteTd = el("td", "empty-note",
        "Only " + countedNow() + " of " + total + " runs counted; showing setting, provenance, and outcome differences across all runs (including runs not counted).");
      noteTd.colSpan = span;
      noteTr.appendChild(noteTd);
      tbody.appendChild(noteTr);
      for (const row of leftOutSettings) tbody.appendChild(matrixRow(row, false));
    } else {
      const tr = el("tr");
      const td = el("td", "empty-note", "The counted runs agree on every recorded setting.");
      td.colSpan = span;
      tr.appendChild(td);
      tbody.appendChild(tr);
    }
    const group = (key, title, groupRows) => {
      if (!groupRows.length) return;
      const gr = el("tr", "group-row");
      const gtd = el("td");
      gtd.colSpan = span;
      const toggle = el("button", "group-toggle");
      toggle.type = "button";
      const caret = el("span", "caret", "▶");
      caret.setAttribute("aria-hidden", "true");
      toggle.appendChild(caret);
      const text = el("span");
      toggle.appendChild(text);
      gtd.appendChild(toggle);
      gr.appendChild(gtd);
      tbody.appendChild(gr);
      const trs = groupRows.map(row => {
        const tr = matrixRow(row, false);
        tbody.appendChild(tr);
        return tr;
      });
      const apply = () => {
        toggle.setAttribute("aria-expanded", String(mxOpen[key]));
        text.textContent = title + (mxOpen[key] ? " — hide" : " — show");
        trs.forEach(tr => tr.classList.toggle("hidden", !mxOpen[key]));
      };
      toggle.addEventListener("click", () => {
        mxOpen[key] = !mxOpen[key];
        apply();
      });
      apply();
    };
    group("outcome", "Outcome metrics per run · " + plural(outcomes.length, "row", "rows"), outcomes);
    const restLeftOut = showAllRunDiffs ? leftOutOther : leftOutOnly;
    const restParts = [];
    if (identical.length) restParts.push(identical.length + " identical");
    if (tolerated.length) restParts.push(tolerated.length + " within measurement tolerance");
    if (restLeftOut.length) restParts.push(restLeftOut.length + (restLeftOut.length === 1 ? " differs" : " differ") + " only in runs not counted");
    group("rest", restParts.join(" · "), tolerated.concat(restLeftOut, identical));
    tbl.appendChild(tbody);
    // The setting names and the job header stay in view while the matrix
    // scrolls.
    const scroller = el("div", "matrix-scroll");
    scroller.tabIndex = 0;
    scroller.setAttribute("role", "region");
    scroller.setAttribute("aria-label", "Differences between the runs, scrollable");
    scroller.appendChild(tbl);
    const summarized = showAllRunDiffs ? leftOutSettings : settings;
    if (!crowded || !summarized.length) {
      mxBody.appendChild(scroller);
      return;
    }
    const all = runs.map((_, idx) => idx);
    mxBody.appendChild(settingSummary(summarized, showAllRunDiffs ? all : all.filter(idx => selection[idx])));
    const perRun = el("details", "matrix-more");
    perRun.open = mxOpen.perRun;
    perRun.addEventListener("toggle", () => { mxOpen.perRun = perRun.open; });
    perRun.appendChild(el("summary", null, "Every value per run (" + plural(columns.length, "column", "columns") + ")"));
    perRun.appendChild(scroller);
    mxBody.appendChild(perRun);
  }

  // Reproduce: the commands that write this report again, the command for
  // the runs counted now, and the analysis shown as a file.
  const command = String(view.command || "");
  const cuts = [" --html ", " --svg "].map(flag => command.indexOf(flag)).filter(at => at >= 0);
  const commandBase = cuts.length ? command.slice(0, Math.min.apply(null, cuts)) : command;
  // What the page shows, as one file: the runs counted, the reference, the
  // contrasts, summaries and verdict, and the values they were computed from.
  function analysisDocument() {
    const pair = shownPair();
    const counted = [], notCounted = [];
    runs.forEach((r, idx) => (selection[idx] ? counted : notCounted).push(r.job_id));
    return {
      tool: "hpc-compose",
      tool_version: model.tool_version || null,
      computed_by: isDefaultSelection() && pair.isDefault ? "hpc-compose, checked by the report page" : "the report page, from the per-run values hpc-compose recorded",
      source_archive_sha256: model.dataset_sha256 || null,
      factor: model.selected_factor || null,
      selection: { default_set: isDefaultSelection(), counted_job_ids: counted, not_counted_job_ids: notCounted },
      reference_level: pair.reference,
      shown_level: pair.treatment,
      overlay: { anchor: anchor, metric: overlayMetric.key },
      verdict: shownVerdict(),
      contrasts: analysis.contrasts || [],
      aggregates: analysis.aggregates || [],
      confounders: analysis.confounders || [],
      runs: runs.map((r, idx) => ({
        job_id: r.job_id,
        factor_value: r.factor_value == null ? null : r.factor_value,
        counted: selection[idx],
        wall_seconds: r.wall_seconds == null ? null : r.wall_seconds,
        gpu_energy_wh: r.gpu_energy_wh == null ? null : r.gpu_energy_wh,
        gpu_energy_evidence: r.gpu_energy_evidence || null,
        gpu_util_mean_pct: r.gpu_util_mean_pct == null ? null : r.gpu_util_mean_pct,
        idle_gpu_seconds: r.idle_gpu_seconds == null ? null : r.idle_gpu_seconds,
        time_to_ready_s: r.time_to_ready_s == null ? null : r.time_to_ready_s,
        coverage_ratio: r.coverage_ratio == null ? null : r.coverage_ratio
      }))
    };
  }
  let recreateHost = null;
  function rebuildRecreate() {
    if (!recreateHost) return;
    recreateHost.textContent = "";
    const pair = shownPair();
    const viewChanged = anchor !== ov.anchor_label || overlayMetric !== OVERLAY_METRICS[0] || !pair.isDefault;
    if (isDefaultSelection() && !viewChanged) return;
    recreateHost.appendChild(el("h3", "section-title", "Recreate what this page shows"));
    const counted = runs.filter((_, idx) => selection[idx]);
    const notes = [];
    if (counted.length < 2) {
      notes.push("Count at least two runs to compare them.");
    } else if (!isDefaultSelection()) {
      const cmd = withJobs(commandBase, counted.map(r => r.job_id));
      if (cmd) {
        const list = el("div", "cmd-list");
        list.appendChild(copyCommandButton("Report of the " + counted.length + " runs counted now", cmd + " --html selection.html"));
        recreateHost.appendChild(list);
      }
      else notes.push("Runs counted now: " + counted.map(r => r.job_id).join(", ") + ".");
      const forced = counted.filter(r => !r.included_by_default);
      if (forced.length) {
        notes.push("hpc-compose leaves " + joinAnd(forced.map(r => r.job_id)) + " out by its own rule ("
          + joinAnd(forced.map(r => (r.exclusion_reasons || []).join("; ") || "left out by default"))
          + ") and has no option to count " + (forced.length === 1 ? "it" : "them") + "; tick " + (forced.length === 1 ? "it" : "them") + " again on the new page.");
      }
    }
    if (!pair.isDefault) notes.push("The command's verdict compares the first level after the reference; choose " + levelLabel(pair.treatment) + " on its page.");
    if (anchor !== ov.anchor_label || overlayMetric !== OVERLAY_METRICS[0]) {
      const steps = [];
      if (anchor !== ov.anchor_label) steps.push("set t = 0 at " + anchorPhrase(anchor));
      if (overlayMetric !== OVERLAY_METRICS[0]) steps.push("choose " + overlayMetric.label);
      notes.push("hpc-compose has no option for the telemetry view: its figure keeps the default alignment and GPU %, so on its page " + joinAnd(steps) + ".");
    }
    for (const n of notes) recreateHost.appendChild(el("p", "quick-note", n));
  }
  if (command) {
    const cmdFold = makeFoldCard("Reproduce & export", "Reproduce", false);
    const cmdCard = cmdFold.card;
    const shaPill = el("span", "pill pill-neutral mono", "archive sha256 " + String(model.dataset_sha256 || "").slice(0, 12));
    shaPill.title = "SHA-256 over every file of the source archive, runs outside this comparison included: "
      + (model.dataset_sha256 || ND) + ". It names the data read, not the runs counted, which the bar above lists. Rendered by hpc-compose "
      + (model.tool_version || ND) + (model.selected_factor ? ", factor " + model.selected_factor : "") + ".";
    cmdFold.tools.appendChild(shaPill);
    const quick = cuts.length
      ? [["This report (default set)", commandBase + " --html comparison.html"], ["Paper figure (default set, two columns)", commandBase + " --svg comparison.svg"],
        ["Run matrix as JSON: runs, differing fields and phases, without the analysis", commandBase + " --format json"]]
      : [["This report", command]];
    const quickBar = el("div", "cmd-list");
    for (const pair of quick) quickBar.appendChild(copyCommandButton(pair[0], pair[1]));
    cmdFold.body.appendChild(quickBar);
    recreateHost = el("div", "recreate");
    cmdFold.body.appendChild(recreateHost);
    const download = el("button", "btn btn-sm", "Download the analysis shown (JSON)");
    download.type = "button";
    download.title = "The runs counted, the reference, every contrast, summary and the verdict as this page shows them, with the per-run values they come from.";
    download.addEventListener("click", () => saveFile(JSON.stringify(analysisDocument(), null, 2) + "\n", "application/json;charset=utf-8", "hpc-compose-comparison-analysis.json"));
    const downloadRow = el("div", "cmd-actions");
    downloadRow.appendChild(download);
    cmdFold.body.appendChild(downloadRow);
    // An archive reached by an absolute directory is named by a placeholder
    // in every command of the report; say so where the commands are copied.
    if (model.live !== true && model.archive_label === ARCHIVE_ROOT_PLACEHOLDER) {
      const note = el("p", "quick-note");
      note.appendChild(el("code", null, ARCHIVE_ROOT_PLACEHOLDER));
      note.appendChild(document.createTextNode(" in these commands stands for the directory of this archive."));
      cmdFold.body.appendChild(note);
    }
    main.appendChild(cmdCard);
  }
  const cmpCustodyCard = renderComparisonChainOfCustody(model, payload.embedded_in_bundle === true);
  if (cmpCustodyCard) main.appendChild(cmpCustodyCard);

  // Table view: the same comparison as plain tables, with raw numbers.
  const tHost = document.getElementById("hpc-table-view");
  function plainTable(headers, bodyRows) {
    const tbl = el("table", "cmp-table");
    const thead = el("thead");
    // A header sits over its column the way the cells do.
    thead.appendChild(headRow(headers.map((h, i) => [h, bodyRows.length > 0 && bodyRows[0][i][1] === "num"])));
    tbl.appendChild(thead);
    const tbody = el("tbody");
    for (const cells of bodyRows) {
      const tr = el("tr");
      for (const cell of cells) tr.appendChild(el("td", cell[1] || null, cell[0]));
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    return tableWrap(tbl);
  }
  function rebuildTableView() {
    tHost.textContent = "";
    tHost.appendChild(el("h2", null, "Comparison as tables"));
    const countedIds = runs.filter((_, idx) => selection[idx]).map(r => r.job_id);
    const leftOut = runs.filter((_, idx) => !selection[idx]).map(r => r.job_id);
    const pair = shownPair();
    tHost.appendChild(el("p", "table-scope", (isDefaultSelection() ? "Default set: " : "Exploratory selection, computed by the report page: ")
      + countedNow() + " of " + total + " runs counted (" + (jobRanges(countedIds) || "none") + ")"
      + (leftOut.length ? "; not counted: " + jobRanges(leftOut) : "")
      + (pair.reference != null ? ". Reference: " + levelLabel(pair.reference) : "") + "."));
    const num = v => [rawNumber(v), "num"];
    tHost.appendChild(el("h3", "section-title", "Runs"));
    tHost.appendChild(plainTable(
      ["Job", levelColumn || factorName, "Counted", "State", "Telemetry uptime (%)", "Wall time (s)", "GPU energy (Wh)", "GPU utilization (%)", "Idle GPU time (GPU-s)", "Time to ready (s)", "Peak VRAM (GiB)", "Note"],
      runs.map((r, idx) => [
        [r.job_id, "mono"], [groupedRuns[idx].factor_value == null ? ND : groupedRuns[idx].factor_value, "mono"], [selection[idx] ? "yes" : "no"], [r.scheduler_state || ND, "mono"],
        [r.coverage_ratio == null ? ND : fixedText(formatUptimePctFloor(r.coverage_ratio * 100, 0), 1), "num"], num(r.wall_seconds),
        [(r.gpu_energy_wh != null && r.gpu_energy_evidence === "lower_bound" ? GE + " " : "") + rawNumber(r.gpu_energy_wh), "num"], num(r.gpu_util_mean_pct),
        [(r.idle_gpu_seconds != null && r.idle_gpu_evidence === "lower_bound" ? GE + " " : "") + rawNumber(r.idle_gpu_seconds), "num"], num(r.time_to_ready_s), num(r.peak_vram_gib),
        [runNote(r, idx), "note"]
      ])));
    const contrasts = analysis.contrasts || [];
    if (contrasts.length) {
      tHost.appendChild(el("h3", "section-title", "Differences between " + factorName + " levels"));
      tHost.appendChild(plainTable(
        ["Metric", "Levels", "Runs", "Means", "Difference", "Interval", "Hedges' g", "Another setting differs"],
        contrasts.map(c => {
          const pp = c.unit === "%";
          const unit = pp ? "pp" : c.unit;
          const bounds = c.interval_low == null ? null : signedText(c.interval_low, 2) + " … " + signedText(c.interval_high, 2) + " " + unit;
          const hasPerLevel = c.base_lower_bound || c.treat_lower_bound;
          const baseBound = (hasPerLevel ? c.base_lower_bound : c.lower_bound) ? GE + " " : "";
          const treatBound = (hasPerLevel ? c.treat_lower_bound : c.lower_bound) ? GE + " " : "";
          const observed = c.lower_bound ? "observed " : "";
          return [
            [c.label + (c.lower_bound ? " (" + c.unit + ", observed only: lower bounds)" : " (" + c.unit + ")")], [levelLabel(c.treatment_level) + " vs " + levelLabel(c.baseline_level), "mono"], [c.n_treat + " vs " + c.n_base, "num"],
            [treatBound + fixedText(c.mean_treat, 2) + " vs " + baseBound + fixedText(c.mean_base, 2), "num"],
            [observed + (pp ? signedText(c.mean_treat - c.mean_base, 1) + " pp" : (c.delta_pct == null ? ND : signedText(c.delta_pct, 1) + " %")), "num"],
            [observed + (c.interval_kind === "welch_ci95" && bounds ? "95 % CI " + bounds : (c.interval_kind === "pairwise_range" && bounds ? "range " + bounds : "single pair")), "num"],
            [c.hedges_g != null ? signedText(c.hedges_g, 2) : ND, "num"], [c.confounded ? "yes" : "no"]
          ];
        })));
    }
    const activePhaseDeltas = currentPhaseAnalysis().all;
    if (activePhaseDeltas.length) {
      tHost.appendChild(el("h3", "section-title", "Per-phase breakdown"));
      tHost.appendChild(plainTable(
        ["Phase", "Baseline", "Treatment", "Baseline mean (s)", "Treatment mean (s)", "Delta (s)", "Share of wall Δ (%)", "GPU energy Δ (Wh)"],
        activePhaseDeltas.map(d => [
          [phaseDisplayName(d.phase, false), "mono"],
          [d.baseline_level, "mono"],
          [d.treatment_level, "mono"],
          [fixedText(d.mean_base_s, 1), "num"],
          [fixedText(d.mean_treat_s, 1), "num"],
          [signedText(d.delta_s, 1), "num"],
          [d.share_of_wall_delta_pct != null ? fixedText(d.share_of_wall_delta_pct, 1) : ND, "num"],
          [d.energy_delta_wh != null ? signedText(d.energy_delta_wh, 3) : ND, "num"]
        ])
      ));
    }
    tHost.appendChild(el("h3", "section-title", "Summary per group of runs"));
    tHost.appendChild(plainTable(
      ["Metric", "Group", "Runs counted", "Mean", "95 % CI half-width", "Min", "Max", "Summary"],
      (analysis.aggregates || []).map(a => {
        const spec = specs.find(s => s.metric === a.metric) || { label: a.metric };
        const group = a.group_label.indexOf("factor=") === 0 ? levelLabel(a.group_label.slice(7)) : "all counted runs";
        const kind = !a.comparable ? (a.not_comparable_reason || "not comparable")
          : (a.summary_kind === "ci95" ? "mean with 95 % CI" : (a.summary_kind === "range_only" ? "range only (fewer than 3 runs)" : (a.mean != null ? "single run" : "no value")));
        return [
          [spec.label + " (" + display(a.metric).unit + ")"], [group, "mono"], [a.included_count + " of " + a.total_count, "num"],
          [(a.lower_bound && a.mean != null ? GE + " " : "") + rawNumber(a.mean), "num"], num(a.ci95_half_width), num(a.min), num(a.max), [kind]
        ];
      })));
    tHost.appendChild(el("h3", "section-title", "Every recorded field"));
    // On screen one table scrolls; on paper the jobs are split into tables
    // of a few columns each, every one with the setting names, so no column
    // runs off the page.
    const fieldTable = (cls, cols) => {
      const tbl = el("table", "matrix " + cls);
      matrixHead(tbl, true, cols);
      const body = el("tbody");
      for (const row of (analysis.factor_rows || [])) body.appendChild(matrixRow(row, true, cols));
      tbl.appendChild(body);
      return tbl;
    };
    tHost.appendChild(fieldTable("screen-chunk", columns));
    const PRINT_JOBS = 5;
    const chunks = Math.ceil(columns.length / PRINT_JOBS);
    for (let k = 0; k < chunks; k++) {
      const cols = columns.slice(k * PRINT_JOBS, (k + 1) * PRINT_JOBS);
      if (chunks > 1) {
        tHost.appendChild(el("p", "print-chunk-title", "Jobs " + runs[cols[0]].job_id + (cols.length > 1 ? " to " + runs[cols[cols.length - 1]].job_id : "") + " (" + (k + 1) + " of " + chunks + ")"));
      }
      tHost.appendChild(fieldTable("print-chunk", cols));
    }
  }

  // The paper figure: the deterministic figure of the default set that prints
  // and downloads, two columns or one column wide. It does not
  // follow the selection, the alignment, the metric or the level pair chosen
  // here, and says so wherever it is offered.
  const printFigure = document.getElementById("hpc-print-figure");
  const paperCaption = printFigure ? printFigure.querySelector(".paper-caption") : null;
  const figureSize = svgText => {
    const units = /viewBox="0 0 ([0-9.]+) /.exec(svgText || "");
    const mm = /width="([0-9.]+)mm"/.exec(svgText || "");
    return { units: units ? Number(units[1]) : 720, mm: mm ? Number(mm[1]) : 178 };
  };
  const figureScope = view.experiment == null ? "" : '[data-experiment="' + view.experiment + '"] ';
  const FIGURES = [
    { id: "full", label: "Two columns", svg: embeddedPaperSvg(figureScope + ".paper-fig-full") },
    { id: "column", label: "One column", svg: embeddedPaperSvg(figureScope + ".paper-fig-column") }
  ].filter(f => f.svg).map(f => Object.assign(f, figureSize(f.svg)));
  let figure = FIGURES[0];
  // Points at which `units` of figure text print at the figure's own width.
  const printedPt = units => fixedText(units * figure.mm / figure.units * 72 / 25.4, 1);
  let scopeNote = null;
  if (printFigure) {
    scopeNote = el("p", "scope-print-note");
    printFigure.querySelector(".paper-mat").appendChild(scopeNote);
  }
  exportFigure = () => ({
    svg: figure.svg,
    name: "hpc-compose-comparison-" + (view.experiment == null ? "" : view.experiment + "-") + "default-" + countedDefault + "-runs-" + figure.mm + "mm.svg"
  });
  function updateFigureScope() {
    if (!printFigure) return;
    const pair = shownPair();
    const changes = [];
    if (!isDefaultSelection()) changes.push("counts " + countedNow() + " of " + total + " runs");
    if (!pair.isDefault) changes.push("compares " + levelLabel(pair.treatment) + " with the reference");
    if (anchor !== ov.anchor_label) changes.push("aligns traces at " + anchorPhrase(anchor));
    if (overlayMetric !== OVERLAY_METRICS[0]) changes.push("shows " + overlayMetric.label + " over time");
    printFigure.classList.toggle("scope-mismatch", !isDefaultSelection());
    printFigure.classList.toggle("fig-one-column", figure.id === "column");
    const exportButton = document.getElementById("hpc-export-svg");
    if (exportButton) {
      exportButton.textContent = "Download SVG";
      exportButton.title = "Saves the paper figure of the default set (" + countedDefault + " of " + total + " runs counted, traces at "
        + anchorPhrase(ov.anchor_label) + ", GPU %), " + figure.mm + " mm wide. It does not follow a selection, alignment, metric or level pair chosen on this page.";
    }
    if (paperCaption) {
      paperCaption.textContent = "";
      const pick = el("div", "fig-pick");
      pick.setAttribute("role", "group");
      pick.setAttribute("aria-label", "Figure width");
      for (const f of FIGURES) {
        const b = el("button", "btn btn-sm", f.label + " · " + f.mm + " mm");
        b.type = "button";
        b.setAttribute("aria-pressed", String(f === figure));
        b.addEventListener("click", e => {
          figure = f;
          updateFigureScope();
          // The chooser was rebuilt: focus stays on the chosen width.
          focusFromAction(paperCaption.querySelector('[aria-pressed="true"]'), e);
        });
        pick.appendChild(b);
      }
      paperCaption.appendChild(pick);
      paperCaption.appendChild(el("p", "fig-line", "Paper figure of the default set: " + countedDefault + " of " + total + " runs counted"
        + (pair.reference != null && defaultReference != null ? ", reference " + levelLabel(defaultReference) : "")
        + (figure.id === "column" ? "; the one-column figure leaves out the telemetry over time" : ", traces aligned at " + anchorPhrase(ov.anchor_label) + ", GPU %")
        + ". This figure prints and downloads."));
      paperCaption.appendChild(el("p", "fig-line", "Placed " + figure.mm + " mm wide, its axis labels print at " + printedPt(11) + " pt, the smallest text at "
        + printedPt(10) + " pt and the title at " + printedPt(14) + " pt."));
      if (changes.length) {
        paperCaption.appendChild(el("p", "fig-line fig-warn", "▲ This page now " + joinAnd(changes) + "; the figure does not. Reproduce lists the command for the runs counted now."));
      }
    }
    if (scopeNote) {
      scopeNote.textContent = "Figure left out of this printout: it shows the default set of " + countedDefault + " counted runs, while the tables above count "
        + countedNow() + " (" + jobRanges(runs.filter((_, idx) => selection[idx]).map(r => r.job_id)) + "). Reset to the default set to print both, or download the default figure.";
    }
  }

  // Everything that depends on the counted runs.
  function refresh() {
    analysis = isDefaultSelection() ? defaultAnalysis : analyzeComparison(model, selection);
    renderVerdict();
    renderSelectionBar();
    renderPairBar();
    renderTiles();
    rebuildLevels();
    rebuildPhases();
    rebuildDots();
    renderRunNotes();
    rebuildOverlay();
    rebuildMatrix();
    rebuildTableView();
    rebuildRecreate();
    updateFigureScope();
  }
  // Everything that depends on the level pair shown.
  function refreshPair() {
    renderVerdict();
    renderPairBar();
    renderTiles();
    rebuildLevels();
    rebuildPhases();
    rebuildDots();
    rebuildTableView();
    rebuildRecreate();
    updateFigureScope();
  }
  refresh();
}

// ---- Several experiments in one file ----

// Re-measures the comparison on show when the window changes its width.
let comparisonResize = null;
const EXPERIMENT_HASH = "#group=";

const DEFAULT_PAPER_CAPTION = "The figure that prints and downloads: a vector file with fixed fonts and colors, the same for the same data.";

// Empties what `renderComparison` and the index write to, so that another
// comparison, or the first one, can take the place of the markup there.
function clearComparison() {
  for (const id of ["hpc-mode-pill", "hpc-subtitle", "hpc-verify-badge", "hpc-verdict", "hpc-trust-strip", "hpc-kpi-strip", "hpc-main", "hpc-table-view"]) {
    const host = document.getElementById(id);
    if (host) host.textContent = "";
  }
  document.getElementById("hpc-kpi-strip").className = "kpi-strip";
  document.getElementById("hpc-trust-strip").className = "trust-strip no-print";
  const printFigure = document.getElementById("hpc-print-figure");
  if (printFigure) {
    printFigure.classList.remove("scope-mismatch", "fig-one-column");
    const caption = printFigure.querySelector(".paper-caption");
    if (caption) caption.textContent = DEFAULT_PAPER_CAPTION;
  }
  const exportButton = document.getElementById("hpc-export-svg");
  if (exportButton) {
    exportButton.textContent = "Download SVG";
    exportButton.removeAttribute("title");
  }
  for (const n of document.querySelectorAll(".experiment-nav,.pair-bar,.strip-note,.scope-print-note")) n.remove();
  for (const item of activeCharts.splice(0)) item.chart.destroy();
  comparisonResize = null;
}

// The heading of the page, on screen, in print and of the window.
function setPageHeading(heading, tag, facts) {
  document.getElementById("hpc-title").textContent = heading;
  for (const n of document.querySelectorAll(".job-tag")) n.remove();
  if (tag) document.querySelector(".title-row").insertBefore(el("span", "job-tag", tag), document.getElementById("hpc-status-badge"));
  const full = "hpc-compose · " + heading + (tag ? " · " + tag : "");
  document.title = full;
  const printed = document.querySelector(".print-head");
  if (!printed) return;
  printed.querySelector("h1").textContent = full;
  printed.querySelector("p").textContent = facts.filter(Boolean).join(" · ");
}

function showExperimentFigures(key) {
  for (const n of document.querySelectorAll(".fig-experiment")) {
    n.classList.toggle("hidden", n.getAttribute("data-experiment") !== key);
  }
}

// Median, smallest and largest of one metric over the runs of an experiment;
// a total with telemetry gaps makes the median a lower bound.
function metricSpread(runs, id, evidenceField) {
  const known = runs.filter(r => r[id] != null && isFinite(r[id]) && (!evidenceField || r[evidenceField] !== "partial_node_scope"));
  if (!known.length) return null;
  const values = known.map(r => r[id]).sort((a, b) => a - b);
  const mid = values.length >> 1;
  return {
    median: values.length % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2,
    min: values[0],
    max: values[values.length - 1],
    n: values.length,
    lowerBound: evidenceField != null && known.some(r => r[evidenceField] === "lower_bound")
  };
}

// One bar per run in job order, on a scale of 0 to 100 %; a run without GPU
// telemetry is a dash on the baseline.
function utilizationSparkline(runs) {
  const W = 260, H = 34, gap = 2;
  const pitch = Math.min(16, W / runs.length);
  const svg = svgEl("svg", { viewBox: "0 0 " + W + " " + H, role: "img", "aria-label": "Mean GPU utilization of each run, 0 to 100 %" }, "experiment-spark");
  svg.appendChild(svgEl("line", { x1: 0, x2: W, y1: H - 0.5, y2: H - 0.5 }, "spark-base"));
  runs.forEach((r, i) => {
    const v = r.gpu_util_mean_pct;
    const known = v != null && isFinite(v);
    const h = known ? Math.max(1.5, Math.min(100, v) / 100 * (H - 2)) : 2;
    const bar = svgEl("rect", { x: i * pitch, y: H - 1 - h, width: Math.max(1, pitch - gap), height: h }, known ? "spark-bar" : "spark-none");
    addTooltip(bar, "Job " + r.job_id + ": " + (known ? v.toFixed(1) + " % GPU utilization" : "no GPU telemetry"));
    svg.appendChild(bar);
  });
  return svg;
}

// The page of a file that holds several experiments: one card each, with
// what its runs took, and the way to its own comparison.
function renderExperimentIndex(model) {
  fillModePill(model);
  fillSubtitle(model);
  const main = document.getElementById("hpc-main");
  const grid = el("div", "experiment-grid");
  const tableRows = [];
  for (const group of model.experiment_groups) {
    const runs = group.model.run_inclusions || [];
    const unmeasured = runs.filter(r => r.gpu_util_mean_pct == null && r.gpu_energy_wh == null).length;
    const wall = metricSpread(runs, "wall_seconds", null);
    const energy = metricSpread(runs, "gpu_energy_wh", "gpu_energy_evidence");
    const card = el("section", "card experiment-card");
    card.setAttribute("aria-label", group.name);
    card.appendChild(el("h2", null, group.name));
    card.appendChild(el("p", "experiment-runs", plural(runs.length, "run", "runs") + " · " + (runs.length === 1 ? "job " : "jobs ") + jobRanges(group.model.job_ids, 3)
      + (group.model.factor_name ? " · by " + group.model.factor_name : "")));
    const facts = el("dl", "experiment-facts");
    const fact = (label, spread, fmt) => {
      const row = el("div");
      row.appendChild(el("dt", null, label));
      const dd = el("dd");
      if (spread) {
        dd.appendChild(el("strong", null, (spread.lowerBound ? GE + " " : "") + fmt(spread.median)));
        if (spread.n > 1) dd.appendChild(el("span", "muted", " " + fmt(spread.min) + " to " + fmt(spread.max)));
        dd.title = spread.n > 1 ? "Median, then the smallest and largest of " + spread.n + " runs" : "The one run with this value";
      } else {
        dd.appendChild(el("span", "muted", "not measured"));
      }
      row.appendChild(dd);
      facts.appendChild(row);
    };
    fact("Wall time", wall, fmtDur);
    fact("GPU energy", energy, fmtEnergy);
    card.appendChild(facts);
    if (unmeasured < runs.length) {
      card.appendChild(el("p", "experiment-spark-label", "GPU utilization per run"));
      card.appendChild(utilizationSparkline(runs));
    }
    if (unmeasured) card.appendChild(el("p", "experiment-note", plural(unmeasured, "run", "runs") + " without GPU telemetry"));
    const open = el("a", "btn experiment-open", runs.length === 1 ? "Open run" : "Open comparison");
    open.href = EXPERIMENT_HASH + group.slug;
    open.setAttribute("aria-label", open.textContent + ": " + group.name);
    card.appendChild(open);
    grid.appendChild(card);
    tableRows.push([group.name, runs.length, unmeasured, wall, energy]);
  }
  main.appendChild(grid);
  const together = el("p", "experiment-all");
  const all = el("a", null, "Compare all " + model.job_ids.length + " runs together");
  all.href = EXPERIMENT_HASH + "all";
  together.appendChild(all);
  main.appendChild(together);

  const host = document.getElementById("hpc-table-view");
  host.appendChild(el("h2", null, "Experiments as a table"));
  const tbl = el("table");
  const thead = el("thead");
  thead.appendChild(headRow(["Experiment", ["Runs", true], ["Without GPU telemetry", true], ["Median wall time (s)", true], ["Smallest (s)", true], ["Largest (s)", true], ["Median GPU energy (Wh)", true], ["Smallest (Wh)", true], ["Largest (Wh)", true]]));
  tbl.appendChild(thead);
  const tbody = el("tbody");
  for (const [name, count, unmeasured, wall, energy] of tableRows) {
    const tr = el("tr");
    tr.appendChild(el("td", null, name));
    for (const text of [count, unmeasured]
      .concat(wall ? [wall.median, wall.min, wall.max].map(round2) : [ND, ND, ND])
      .concat(energy ? [(energy.lowerBound ? GE + " " : "") + round2(energy.median), round2(energy.min), round2(energy.max)] : [ND, ND, ND])) {
      tr.appendChild(el("td", "num", text));
    }
    tbody.appendChild(tr);
  }
  tbl.appendChild(tbody);
  host.appendChild(tableWrap(tbl));
}

// Shows the comparison, or, for a file with several experiments, what the
// page address asks for: the index, one experiment (`#group=<name>`) or all
// runs together (`#group=all`). Everything is in the file already.
function startComparison(model) {
  window.addEventListener("resize", () => { if (comparisonResize) comparisonResize(); });
  const groups = model.experiment_groups || [];
  if (!groups.length) {
    clearComparison();
    renderComparison(model, { command: payload.cli_command, experiment: null });
    return;
  }
  // The index opens as it stands in the markup.
  const verdictHost = document.getElementById("hpc-verdict");
  const opening = {
    verdict: Array.from(verdictHost.childNodes).map(n => n.cloneNode(true)),
    verdictClass: verdictHost.className,
    heading: document.getElementById("hpc-title").textContent,
    glyphClass: document.getElementById("hpc-attn-glyph").className,
    exportFigure: exportFigure
  };
  const archive = model.dataset_sha256 ? "archive sha256 " + model.dataset_sha256 : "";
  const factsOf = m => [plural(m.job_ids.length, "run", "runs"), m.run_date_range, archive];
  const show = () => {
    const hash = window.location.hash;
    const slug = hash.indexOf(EXPERIMENT_HASH) === 0 ? hash.slice(EXPERIMENT_HASH.length) : null;
    const group = groups.find(g => g.slug === slug) || null;
    clearComparison();
    if (!group && slug !== "all") {
      setPageHeading(opening.heading, "", factsOf(model));
      verdictHost.className = opening.verdictClass;
      for (const n of opening.verdict) verdictHost.appendChild(n.cloneNode(true));
      const glyph = document.getElementById("hpc-attn-glyph");
      glyph.textContent = "";
      glyph.className = opening.glyphClass;
      showExperimentFigures("all");
      exportFigure = () => ({ svg: embeddedPaperSvg('[data-experiment="all"] .paper-fig-full'), name: "hpc-compose-comparison.svg" });
      renderExperimentIndex(model);
      return;
    }
    const nav = el("nav", "experiment-nav no-print");
    nav.setAttribute("aria-label", "Experiments");
    const back = el("a", "btn btn-sm", "← All experiments");
    back.href = "#experiments";
    nav.appendChild(back);
    const topbar = document.querySelector(".topbar");
    topbar.parentNode.insertBefore(nav, topbar);
    const shown = group ? Object.assign({}, group.model, { runs: group.run_indices.map(i => model.runs[i]) }) : model;
    const compared = plural(shown.job_ids.length, "run", "runs") + (shown.factor_name ? " compared by " + shown.factor_name : "");
    setPageHeading(group ? group.name : "All experiments", compared, factsOf(shown));
    showExperimentFigures(group ? group.slug : "all");
    renderComparison(shown, {
      command: group ? (withJobs(String(payload.cli_command || ""), shown.job_ids) || payload.cli_command) : payload.cli_command,
      experiment: group ? group.slug : "all"
    });
  };
  window.addEventListener("hashchange", e => {
    show();
    window.scrollTo(0, 0);
    const title = document.getElementById("hpc-title");
    title.tabIndex = -1;
    focusAfterPointer(title);
  });
  show();
}

function initReportPage() {
  const dataEl = document.getElementById("hpc-report-data");
  if (!dataEl) return;
  payload = JSON.parse(dataEl.textContent || "{}");

  // Theme, data tables, paper figure and SVG download controls.
  const themeSel = document.getElementById("hpc-theme-sel");
  if (themeSel) {
    themeSel.addEventListener("change", () => {
      document.documentElement.setAttribute("data-theme", themeSel.value);
      rethemeCharts();
    });
  }
  if (typeof window !== "undefined" && window.matchMedia) {
    const mq = window.matchMedia("(prefers-color-scheme: dark)");
    if (mq.addEventListener) mq.addEventListener("change", rethemeCharts);
  }
  if (typeof window !== "undefined") {
    window.addEventListener("resize", resizeCharts);
  }

  // Arrow keys, Home and End move between the tabs of any tablist on the
  // page and select the tab they reach, as the tab role promises; only the
  // selected tab stays in the Tab order.
  document.addEventListener("keydown", e => {
    const tab = e.target && e.target.closest ? e.target.closest('[role="tab"]') : null;
    const list = tab ? tab.closest('[role="tablist"]') : null;
    if (!list || e.ctrlKey || e.metaKey || e.altKey) return;
    const tabs = Array.from(list.querySelectorAll('[role="tab"]'));
    const i = tabs.indexOf(tab);
    let next = null;
    if (e.key === "ArrowRight" || e.key === "ArrowDown") next = tabs[(i + 1) % tabs.length];
    else if (e.key === "ArrowLeft" || e.key === "ArrowUp") next = tabs[(i - 1 + tabs.length) % tabs.length];
    else if (e.key === "Home") next = tabs[0];
    else if (e.key === "End") next = tabs[tabs.length - 1];
    if (!next) return;
    e.preventDefault();
    next.click();
    focusFromAction(next, e);
    for (const t of tabs) t.tabIndex = t.getAttribute("aria-selected") === "true" ? 0 : -1;
  });
  bindPanelToggle(document.getElementById("hpc-toggle-table"), document.getElementById("hpc-table-view"), "hidden", "Data tables ↓", "Hide table view");
  bindFigureDialog();

  for (const id of ["hpc-export-svg", "hpc-figure-download"]) {
    const exportBtn = document.getElementById(id);
    if (!exportBtn) continue;
    exportBtn.addEventListener("click", () => {
      const chosen = exportFigure();
      const blob = new Blob([chosen.svg], { type: "image/svg+xml;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = chosen.name;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    });
  }
  // The print and export menu closes after a choice, on Escape (focus goes
  // back to its button) and on a click outside it.
  const outMenu = document.getElementById("hpc-output-menu");
  if (outMenu) {
    // The menu opens rightwards, or leftwards when it would leave the page.
    outMenu.addEventListener("toggle", () => {
      if (!outMenu.open) return;
      outMenu.classList.remove("out-menu-end");
      const pop = outMenu.querySelector(".out-menu-pop");
      if (pop && pop.getBoundingClientRect().right > document.documentElement.clientWidth - 8) outMenu.classList.add("out-menu-end");
    });
    outMenu.addEventListener("click", e => {
      if (e.target && e.target.closest && e.target.closest(".out-menu-pop button")) outMenu.open = false;
    });
    outMenu.addEventListener("keydown", e => {
      if (e.key !== "Escape" || !outMenu.open) return;
      e.stopPropagation();
      outMenu.open = false;
      focusFromAction(outMenu.querySelector("summary"), e);
    });
    document.addEventListener("click", e => {
      if (outMenu.open && !outMenu.contains(e.target)) outMenu.open = false;
    });
  }
  const printBtn = document.getElementById("hpc-print");
  if (printBtn && typeof window !== "undefined" && window.print) {
    printBtn.addEventListener("click", () => window.print());
  }

  if (payload.mode === "comparison") startComparison(payload.model);
  else if (payload.mode === "single_run") renderSingleRun(payload.model);
}

if (typeof document !== "undefined") initReportPage();
