// Pure JavaScript ports of Rust formatting, telemetry integration, and
// multi-run comparison analytics embedded inside offline HTML reports.
//
// Each ported function/constant carries a `// Rust twin: src/<path>::<symbol>`
// header checked by unit tests in `src/report/html.rs`. Keep changes here in
// lockstep with the Rust twin; parity is enforced by `tests/report_*.rs`.

const ND = "—";
// What an archive report calls an archive it was given by an absolute path
// (`series::ARCHIVE_ROOT_PLACEHOLDER`).
// Rust twin: src/report/series/model.rs::ARCHIVE_ROOT_PLACEHOLDER
const ARCHIVE_ROOT_PLACEHOLDER = "<archive-root>";
const TIME_STEPS = [1, 2, 5, 10, 15, 20, 30, 60, 120, 300, 600, 900, 1200, 1800, 3600, 7200, 10800, 21600, 43200, 86400];

// Rust twin: src/domain.rs::format_energy_wh
function fmtEnergy(wh) {
  if (wh == null || !isFinite(wh) || wh < 0) return ND;
  const v = Math.abs(wh);
  if (v >= 1000) return (v / 1000).toFixed(2) + " kWh";
  if (v >= 10) return v.toFixed(1) + " Wh";
  return v.toFixed(2) + " Wh";
}

// Local helper for 2-digit zero-padded time components (Rust uses {:02}).
function pad2(n) {
  return (n < 10 ? "0" : "") + n;
}

// Port of the Rust `time_util::format_duration_human`, the one duration format
// of the tool: 45s, 1m 05s, 2h 14m, 2d 03h; a zero minor unit is dropped (2h).
// Rust twin: src/time_util.rs::format_duration_human
function fmtDur(s) {
  if (s == null || !isFinite(s) || s < 0) return ND;
  const t = Math.round(s);
  if (t < 60) return t + "s";
  let major, minor, majorUnit, minorUnit;
  if (t < 3600) {
    major = Math.floor(t / 60); minor = t % 60; majorUnit = "m"; minorUnit = "s";
  } else if (t < 86400) {
    major = Math.floor(t / 3600); minor = Math.floor((t % 3600) / 60); majorUnit = "h"; minorUnit = "m";
  } else {
    major = Math.floor(t / 86400); minor = Math.floor((t % 86400) / 3600); majorUnit = "d"; minorUnit = "h";
  }
  return minor === 0 ? major + majorUnit : major + majorUnit + " " + pad2(minor) + minorUnit;
}

// Port of the Rust `time_util::format_gpu_time`, the one GPU-time formatter of
// the tool: 45 GPU-s, 42 GPU-min, 2.5 GPU-h. A value that rounds into the next
// unit moves up to it.
// Rust twin: src/time_util.rs::format_gpu_time
function fmtGpuTime(gpuSeconds) {
  if (gpuSeconds == null || !isFinite(gpuSeconds) || gpuSeconds < 0) return ND;
  const s = Math.abs(gpuSeconds);
  const seconds = Math.round(s);
  if (seconds < 60) return seconds + " GPU-s";
  const minutes = Math.max(1, Math.round(s / 60));
  if (minutes < 60) return minutes + " GPU-min";
  const tenthsOfAnHour = Math.round(s / 360);
  return (tenthsOfAnHour / 10).toFixed(tenthsOfAnHour % 10 === 0 ? 0 : 1) + " GPU-h";
}

// Elapsed time as +MM:SS (or +H:MM:SS for spans of an hour or more).
// Rust twin: src/report/svg/primitives.rs::format_rel_clock
function fmtRel(s, span) {
  const sign = s < 0 ? "−" : "+";
  const t = Math.round(Math.abs(s));
  if (span >= 3600) return sign + Math.floor(t / 3600) + ":" + pad2(Math.floor((t % 3600) / 60)) + ":" + pad2(t % 60);
  return sign + pad2(Math.floor(t / 60)) + ":" + pad2(t % 60);
}

// UTC wall-clock time HH:MM:SS of a Unix timestamp.
// Rust twin: src/report/svg/primitives.rs::format_utc_clock
function fmtClock(unix) {
  const d = ((Math.round(unix) % 86400) + 86400) % 86400;
  return pad2(Math.floor(d / 3600)) + ":" + pad2(Math.floor((d % 3600) / 60)) + ":" + pad2(d % 60);
}

// Rust twin: src/domain.rs::middle_ellipsis
function middleEllipsis(s, n) {
  const chars = Array.from(String(s == null ? "" : s));
  if (chars.length <= n) return chars.join("");
  if (n === 0) return "";
  const keep = n - 1;
  const head = Math.ceil(keep / 2);
  const tail = keep - head;
  return chars.slice(0, head).join("") + "…" + chars.slice(chars.length - tail).join("");
}

// Rust twin: src/report/svg/primitives.rs::nice_time_step
function niceTimeStep(span, target) {
  const rough = Math.max(1, span) / Math.max(1, target);
  for (const step of TIME_STEPS) {
    if (step >= rough) return step;
  }
  return Math.ceil(rough / 86400) * 86400;
}

// Display name of a phase. The built-in phases are derived from service
// readiness and telemetry, so they read as plain stages; the exact field
// name stays in the details. A startup that never completed says so.
// Rust twin: src/report/svg/single_run_panels.rs::phase_display_name
function phaseDisplayName(name, startupIncomplete) {
  switch (name) {
    case "queue": return "Queue";
    case "boot_to_ready": return startupIncomplete ? "Startup (never all ready)" : "Startup";
    case "active_run": return "Workload";
    case "teardown": return "Teardown";
    case "unobserved_tail": return "Unobserved tail";
    default: return name;
  }
}

// Rust twin: src/report/svg/primitives.rs::anchor_phrase
function anchorPhrase(label) {
  const l = String(label || "");
  if (l.indexOf("phase:") === 0) return l.slice(6) + " start";
  return l.replace(/_/g, " ");
}

// Rust twin: src/shell_quote.rs::quote_always_with_backslash_apostrophe
function shellQuote(s) {
  return "'" + String(s).replace(/'/g, "'\\''") + "'";
}

// Rounds like Rust's `f64::round`: halves away from zero.
function roundAway(v) {
  return v < 0 ? -Math.round(-v) : Math.round(v);
}
// Rust twin: src/job/telemetry_summary.rs::round2
function round2(v) {
  return roundAway(v * 100) / 100;
}
// Rust twin: src/job/telemetry_summary.rs::round4
function round4(v) {
  return roundAway(v * 10000) / 10000;
}

// Index of the first element of the ascending array `sorted` that is greater than `x`.
function firstGreater(sorted, x) {
  let lo = 0, hi = sorted.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (sorted[mid] > x) hi = mid; else lo = mid + 1;
  }
  return lo;
}
