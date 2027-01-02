// Interactive DOM, uPlot chart, and offline presentation layer for HTML reports.
// Runs in the same strict-mode IIFE scope immediately after `assets/ports/*.js`.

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
// figure inside the JSON payload.
function embeddedPaperSvg(selector) {
  if (typeof document === "undefined") return "";
  const host = document.getElementById("hpc-svg-host");
  if (!host) return "";
  const svgEl = host.querySelector(selector ? (selector + " svg") : "svg");
  if (!svgEl || typeof XMLSerializer === "undefined") return "";
  return new XMLSerializer().serializeToString(svgEl);
}

// Serializes an embedded `<svg>` from `#hpc-svg-host` together with its
// declared `viewBox` width (in SVG user units) and physical `width` (in mm)
// read directly from DOM attributes rather than regex-scraping serialized XML.
function embeddedPaperSvgMeta(selector) {
  if (typeof document === "undefined") return { svg: "", units: 720, mm: 178 };
  const host = document.getElementById("hpc-svg-host");
  if (!host) return { svg: "", units: 720, mm: 178 };
  const node = host.querySelector(selector ? (selector + " svg") : "svg");
  if (!node || typeof XMLSerializer === "undefined") return { svg: "", units: 720, mm: 178 };
  const svg = new XMLSerializer().serializeToString(node);
  const vb = (node.getAttribute("viewBox") || "").trim().split(/[\s,]+/);
  const widthAttr = (node.getAttribute("width") || "").trim();
  const unitsVal = vb.length >= 3 ? Number(vb[2]) : NaN;
  const mmVal = widthAttr.endsWith("mm") ? Number(widthAttr.slice(0, -2)) : NaN;
  return {
    svg,
    units: isFinite(unitsVal) && unitsVal > 0 ? unitsVal : 720,
    mm: isFinite(mmVal) && mmVal > 0 ? mmVal : 178
  };
}

// The figure the export button saves and its file name; the comparison page
// names its scope and width.
let exportFigure = () => ({
  svg: embeddedPaperSvg(null),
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

function fillVerdict(host, { tone, glyph, headline, detail, reasons }) {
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

// Resolves all static report mount nodes once so renderers operate on a single
// typed mounts bag and safely guard missing optional containers.
function resolveReportMounts() {
  const byId = id => (typeof document === "undefined" ? null : document.getElementById(id));
  return {
    reportData: byId("hpc-report-data"),
    title: byId("hpc-title"),
    attnGlyph: byId("hpc-attn-glyph"),
    modePill: byId("hpc-mode-pill"),
    statusBadge: byId("hpc-status-badge"),
    verifyBadge: byId("hpc-verify-badge"),
    subtitle: byId("hpc-subtitle"),
    verdict: byId("hpc-verdict"),
    trustStrip: byId("hpc-trust-strip"),
    kpiStrip: byId("hpc-kpi-strip"),
    main: byId("hpc-main"),
    tableView: byId("hpc-table-view"),
    brushDrawer: byId("hpc-brush-drawer"),
    tooltip: byId("hpc-tooltip"),
    svgHost: byId("hpc-svg-host"),
    printFigure: byId("hpc-print-figure"),
    themeSel: byId("hpc-theme-sel"),
    toggleTable: byId("hpc-toggle-table"),
    togglePreview: byId("hpc-toggle-preview"),
    figureClose: byId("hpc-figure-close"),
    exportSvg: byId("hpc-export-svg"),
    figureDownload: byId("hpc-figure-download"),
    outputMenu: byId("hpc-output-menu"),
    printBtn: byId("hpc-print"),
    adaptive: byId("hpc-adaptive"),
    adaptiveEntries: byId("hpc-adaptive-entries"),
    adaptiveLive: byId("hpc-adaptive-live")
  };
}
