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

// Raw GPU sample rows and coverage events of the run, as the report model embeds them.
// Rust twin: src/report/series/integrator.rs::build_integrator_input
function decodeIntegratorInput(model) {
  const raw = (model && model.integrator) || {};
  return {
    names: raw.names || [],
    samples: (raw.gpu_samples || []).map(r => ({ t: r[0], node: r[1], dev: r[2], util: r[3], power: r[4], kind: r[5], parent: r.length > 6 ? r[6] : null })),
    events: (raw.coverage_events || []).map(r => ({ t: r[0], collector: r[1], scope: r[2], expected: r[3], observed: r[4], degraded: r[5] === 1 })),
    samplerIntervalSeconds: raw.sampler_interval_seconds == null ? null : raw.sampler_interval_seconds,
    executionSpanRelS: raw.execution_span_rel_s || null,
    cpuSampleRelS: raw.cpu_sample_rel_s || null,
    legacyCoverageFraction: raw.legacy_coverage_fraction == null ? null : raw.legacy_coverage_fraction
  };
}

// One-decimal uptime floor matching `crate::job::format_uptime_pct_floor`:
// never rounds sub-100% or non-zero-unobserved uptime up to 100.0%.
// Rust twin: src/job/telemetry_summary.rs::format_uptime_pct_floor
function formatUptimePctFloor(pct, unobservedSeconds) {
  if (pct == null || !isFinite(pct)) return 0;
  const clamped = Math.max(0, Math.min(100, pct));
  const floored = Math.floor(clamped * 10 + 1e-9) / 10;
  if ((unobservedSeconds > 0 || clamped < 100) && floored >= 100) return 99.9;
  return floored;
}

// Clips `[start, end]` to optional `[win[0], win[1]]`; returns null if empty.
// Rust twin: src/job/telemetry_summary.rs::clip_interval
function clipInterval(start, end, win) {
  if (!(end > start)) return null;
  if (!win) return [start, end];
  const lo = Math.max(start, win[0]);
  const hi = Math.min(end, win[1]);
  return hi > lo ? [lo, hi] : null;
}

// Time-weighted summary of a (time, value) series matching
// `telemetry_summary::summarize_series`: each sample holds for the credited
// stretch (capped at one sampler interval on stalls) clipped to `win`.
// Rust twin: src/job/telemetry_summary.rs::summarize_series
function summarizeSeries(series, samplerIntervalSeconds, win) {
  if (!series.length) return null;
  const interval = samplerIntervalSeconds == null ? null : samplerIntervalSeconds;
  const credited = stretch => (interval != null && interval > 0 && stretch > interval * 2) ? interval : stretch;
  const inWindowValues = [];
  for (const p of series) {
    if (!win || (p[0] >= win[0] && p[0] <= win[1])) inWindowValues.push(p[1]);
  }
  const weighted = [];
  let total = 0;
  for (let i = 0; i + 1 < series.length; i++) {
    const stretch = Math.max(0, series[i + 1][0] - series[i][0]);
    if (stretch <= 0) continue;
    const seg = clipInterval(series[i][0], series[i][0] + credited(stretch), win);
    if (seg) {
      const dt = seg[1] - seg[0];
      weighted.push([series[i][1], dt]);
      total += dt;
    }
  }
  if (!inWindowValues.length && !weighted.length) return null;
  // A window that no sampling interval reaches into observed nothing: no
  // utilization, not the value of a lone reading on its boundary.
  if (win && !(total > 0)) return null;
  let min = Infinity, max = -Infinity;
  for (const v of inWindowValues) {
    if (v < min) min = v;
    if (v > max) max = v;
  }
  for (const w of weighted) {
    if (w[0] < min) min = w[0];
    if (w[0] > max) max = w[0];
  }
  const sampleCount = inWindowValues.length ? inWindowValues.length : weighted.length;
  if (sampleCount === 1 && !(total > 0)) {
    const v = round2(inWindowValues[0]);
    return { min: v, mean: v, p95: v, max: v, sample_count: 1 };
  }
  let mean, p95;
  if (total > 0) {
    let acc = 0;
    for (const w of weighted) acc += w[0] * w[1];
    mean = acc / total;
    weighted.sort((a, b) => a[0] - b[0]);
    const target = 0.95 * total;
    p95 = weighted[weighted.length - 1][0];
    acc = 0;
    for (const w of weighted) {
      acc += w[1];
      if (acc >= target) { p95 = w[0]; break; }
    }
  } else {
    let acc = 0;
    for (const v of inWindowValues) acc += v;
    mean = acc / inWindowValues.length;
    const vals = inWindowValues.slice().sort((a, b) => a - b);
    p95 = vals[Math.min(vals.length - 1, Math.max(0, Math.ceil(vals.length * 0.95) - 1))];
  }
  return { min: round2(min), mean: round2(mean), p95: round2(p95), max: round2(max), sample_count: sampleCount };
}

// The run integration of `hpc-compose stats`, rule for rule, on the raw
// samples: trapezoidal board energy (with linear endpoint interpolation across
// clipped windows) and left-sample-hold idle time per device over the stretches
// its node was observed (one sampler interval at the earlier sample for a
// stalled stretch), the credited-interval fleet utilization summary, observed
// against unobserved time, and window-level allocation evidence.
// Rust twin: src/job/telemetry_summary.rs::summarize_observations
function integrateRun(samples, coverageEvents, options) {
  const opt = options || {};
  const idleThreshold = opt.idleThresholdPct == null ? 5.0 : opt.idleThresholdPct;
  const interval = opt.samplerIntervalSeconds == null ? null : opt.samplerIntervalSeconds;
  const win = opt.window || null;
  const names = opt.names || null;

  // A physical GPU is left out of the utilization figures wherever its MIG
  // slices report utilization themselves at the same Unix second.
  const utilParents = new Set();
  for (const s of samples) {
    if (s.kind === 2 && s.parent != null && s.util != null) {
      utilParents.add(Math.floor(s.t) + "|" + s.node + "|" + s.parent);
    }
  }
  const coveredParent = s => s.kind === 0 && utilParents.has(Math.floor(s.t) + "|" + s.node + "|" + s.dev);

  const nodeTimes = new Map();
  const powerByDevice = new Map();
  const utilByDevice = new Map();
  const tickUtil = new Map();
  const put = (byDevice, s, value) => {
    const key = s.node + "|" + s.dev;
    let entry = byDevice.get(key);
    if (!entry) {
      entry = { node: s.node, dev: s.dev, values: new Map() };
      byDevice.set(key, entry);
    }
    entry.values.set(s.t, value);
  };
  for (const s of samples) {
    let seen = nodeTimes.get(s.node);
    if (!seen) {
      seen = new Set();
      nodeTimes.set(s.node, seen);
    }
    seen.add(s.t);
    // Board power is a property of the physical GPU: slices never add any.
    if (s.kind !== 2 && s.power != null && s.power >= 0) put(powerByDevice, s, s.power);
    if (s.util != null && !coveredParent(s)) {
      put(utilByDevice, s, s.util);
      const acc = tickUtil.get(s.t);
      if (acc) { acc[0] += s.util; acc[1] += 1; } else tickUtil.set(s.t, [s.util, 1]);
    }
  }

  const gpuEvents = coverageEvents.filter(e => e.collector === "gpu").sort((a, b) => a.t - b.t);
  const gapsByNode = new Map();
  // Stretches and ticks in which `node` was not observed: full outages, and
  // partial ticks without a sample of that node within two seconds.
  const gapsFor = node => {
    let gaps = gapsByNode.get(node);
    if (gaps) return gaps;
    const seen = nodeTimes.get(node);
    const near = t => !!seen && (seen.has(t - 2) || seen.has(t - 1) || seen.has(t) || seen.has(t + 1) || seen.has(t + 2));
    const unobserved = e => e.observed === 0 || e.scope === "unknown"
      || ((e.scope === "batch_node" || e.degraded || (e.expected > 1 && e.observed < e.expected)) && !near(e.t));
    gaps = { ticks: [], starts: [], ends: [] };
    for (let i = 0; i < gpuEvents.length; i++) {
      const e = gpuEvents[i];
      if (!unobserved(e)) continue;
      gaps.ticks.push(e.t);
      const next = gpuEvents[i + 1];
      if (next && next.t > e.t) {
        gaps.starts.push(e.t);
        gaps.ends.push(next.t);
      }
    }
    gapsByNode.set(node, gaps);
    return gaps;
  };
  // The one stall rule of the run summary: seconds of the stretch between two
  // consecutive readings of one source (coverage events of a collector,
  // samples of a device) that the earlier reading accounts for. More than two
  // sampler intervals apart is a stalled stretch, credited one interval.
  const creditedSeconds = stretch => (interval != null && interval > 0 && stretch > interval * 2) ? interval : stretch;
  // True when a tick strictly inside [start, end] did not observe the node.
  const hasInteriorGap = (gaps, start, end) => {
    const tick = firstGreater(gaps.ticks, start);
    return tick < gaps.ticks.length && gaps.ticks[tick] < end;
  };
  // Seconds of [start, end] outside the outage stretches of its node.
  const coveredSeconds = (gaps, start, end) => {
    let overlap = 0;
    for (let i = firstGreater(gaps.ends, start); i < gaps.starts.length && gaps.starts[i] < end; i++) {
      overlap += Math.min(end, gaps.ends[i]) - Math.max(start, gaps.starts[i]);
    }
    return Math.max(0, (end - start) - Math.min(overlap, end - start));
  };
  // Covered sub-intervals of `[segStart, segEnd]` after subtracting outages.
  const subtractOutageIntervals = (segStart, segEnd, gaps) => {
    if (segEnd <= segStart) return [];
    const segs = [];
    let cursor = segStart;
    for (let i = firstGreater(gaps.ends, segStart); i < gaps.starts.length && gaps.starts[i] < segEnd; i++) {
      const outStart = Math.max(segStart, gaps.starts[i]);
      const outEnd = Math.min(segEnd, gaps.ends[i]);
      if (outStart > cursor) segs.push([cursor, outStart]);
      if (outEnd > cursor) cursor = outEnd;
    }
    if (cursor < segEnd) segs.push([cursor, segEnd]);
    return segs;
  };

  let joules = 0, poweredSeconds = 0, powerStalled = false;
  const powerDevices = Array.from(powerByDevice.values()).sort((a, b) => (a.node - b.node) || (a.dev - b.dev));
  for (const d of powerDevices) {
    const gaps = gapsFor(d.node);
    const series = Array.from(d.values.entries()).sort((a, b) => a[0] - b[0]);
    for (let i = 0; i + 1 < series.length; i++) {
      const start = series[i][0], end = series[i + 1][0];
      if (end <= start) continue;
      if (hasInteriorGap(gaps, start, end)) continue;
      const credited = creditedSeconds(end - start);
      const stalled = credited < end - start;
      const creditedEnd = start + credited;
      if (stalled && clipInterval(creditedEnd, end, win)) powerStalled = true;
      const seg = clipInterval(start, creditedEnd, win);
      if (!seg) continue;
      if (!win) {
        const covered = coveredSeconds(gaps, start, creditedEnd);
        if (covered <= 0) continue;
        const p0 = series[i][1];
        const p1 = stalled ? p0 : series[i + 1][1];
        joules += 0.5 * (p0 + p1) * covered;
        poweredSeconds += covered;
      } else {
        const coveredSegs = subtractOutageIntervals(seg[0], seg[1], gaps);
        if (!coveredSegs.length) continue;
        const span = end - start;
        const p0 = series[i][1], p1 = series[i + 1][1];
        for (const piece of coveredSegs) {
          const dt = piece[1] - piece[0];
          const pa = stalled ? p0 : (p0 + (p1 - p0) * ((piece[0] - start) / span));
          const pb = stalled ? p0 : (p0 + (p1 - p0) * ((piece[1] - start) / span));
          joules += 0.5 * (pa + pb) * dt;
          poweredSeconds += dt;
        }
      }
    }
  }

  let idleSeconds = 0, utilIntervals = 0, idleStalled = false;
  const utilDevices = Array.from(utilByDevice.values()).sort((a, b) => (a.node - b.node) || (a.dev - b.dev));
  for (const d of utilDevices) {
    const gaps = gapsFor(d.node);
    const series = Array.from(d.values.entries()).sort((a, b) => a[0] - b[0]);
    for (let i = 0; i + 1 < series.length; i++) {
      const start = series[i][0], end = series[i + 1][0];
      if (end <= start) continue;
      if (hasInteriorGap(gaps, start, end)) continue;
      const credited = creditedSeconds(end - start);
      const stalled = credited < end - start;
      const creditedEnd = start + credited;
      if (stalled && clipInterval(creditedEnd, end, win)) idleStalled = true;
      const seg = clipInterval(start, creditedEnd, win);
      if (!seg) continue;
      const covered = coveredSeconds(gaps, seg[0], seg[1]);
      if (covered <= 0) continue;
      utilIntervals += 1;
      if (series[i][1] <= idleThreshold) idleSeconds += covered;
    }
  }
  const fleetUtil = Array.from(tickUtil.entries()).sort((a, b) => a[0] - b[0]).map(e => [e[0], e[1][0] / e[1][1]]);

  // Effective wall time: clipped to the execution span overlap with `win` so
  // `stats --window` and browser brush/self-check account for the same wall s.
  let effectiveWall = null;
  if (!win) {
    if (opt.wallSeconds != null) effectiveWall = opt.wallSeconds;
    else if (opt.executionSpanRelS) effectiveWall = Math.max(0, opt.executionSpanRelS[1] - opt.executionSpanRelS[0]);
  } else if (opt.executionSpanRelS) {
    const overlap = clipInterval(opt.executionSpanRelS[0], opt.executionSpanRelS[1], win);
    effectiveWall = overlap ? (overlap[1] - overlap[0]) : null;
  } else if (opt.wallSeconds != null) {
    effectiveWall = Math.min(opt.wallSeconds, Math.max(0, win[1] - win[0]));
  }

  // Observed against unobserved time from the per-tick coverage events (or
  // legacy sample-series fallback when `coverage.jsonl` is absent).
  let observed = null, uncovered = null, legacyStalled = false;
  const fullByCollector = new Map();
  for (const e of coverageEvents) {
    if (!fullByCollector.has(e.collector)) fullByCollector.set(e.collector, []);
    fullByCollector.get(e.collector).push(e);
  }
  for (const list of fullByCollector.values()) list.sort((a, b) => a.t - b.t);

  if (coverageEvents.length) {
    const anyObserved = coverageEvents.some(e => e.observed > 0);
    let best = null;
    for (const name of Array.from(fullByCollector.keys()).sort()) {
      const list = fullByCollector.get(name);
      if (anyObserved && !list.some(e => e.observed > 0)) continue;
      let obs = 0, unc = 0;
      for (let i = 0; i + 1 < list.length; i++) {
        const left = list[i];
        const right = list[i + 1];
        const stretch = right.t - left.t;
        if (stretch <= 0) continue;
        const creditedEnd = left.t + creditedSeconds(stretch);
        const expected = Math.max(left.expected, 1);
        const nodes = Math.min(left.observed, expected);
        const frac = (!left.degraded && nodes >= expected) ? 1 : ((nodes <= 0 || left.scope === "unknown") ? 0 : nodes / expected);
        const credSeg = clipInterval(left.t, creditedEnd, win);
        if (credSeg) {
          const dt = credSeg[1] - credSeg[0];
          obs += dt * frac;
          unc += dt * (1 - frac);
        }
        const stallSeg = clipInterval(creditedEnd, right.t, win);
        if (stallSeg) unc += stallSeg[1] - stallSeg[0];
      }
      const isGpu = name === "gpu";
      let replace = best === null;
      if (best) {
        const bestTotal = best.obs + best.unc, total = obs + unc;
        if (bestTotal > 0 && total <= 0) {
          replace = false;
        } else if (total > 0 && bestTotal <= 0) {
          replace = true;
        } else {
          const bestRatio = bestTotal > 0 ? best.obs / bestTotal : 1;
          const ratio = total > 0 ? obs / total : 1;
          replace = ratio < bestRatio - 1e-9
            || (Math.abs(ratio - bestRatio) <= 1e-9 && ((isGpu && !best.isGpu) || (isGpu === best.isGpu && total > bestTotal)));
        }
      }
      if (replace) best = { obs, unc, isGpu };
    }
    if (best) {
      observed = best.obs;
      uncovered = best.unc;
      if (effectiveWall != null && effectiveWall > observed + uncovered) {
        uncovered += effectiveWall - (observed + uncovered);
      }
    } else if (effectiveWall != null && effectiveWall > 0) {
      observed = 0;
      uncovered = effectiveWall;
    }
  } else {
    const legacySeries = fleetUtil.length ? fleetUtil.map(p => p[0]) : (opt.cpuSampleRelS || []);
    if (legacySeries.length) {
      let creditedSpan = 0, stalledSpan = 0;
      for (let i = 0; i + 1 < legacySeries.length; i++) {
        const start = legacySeries[i], end = legacySeries[i + 1];
        if (end <= start) continue;
        const credited = creditedSeconds(end - start);
        const stalled = credited < end - start;
        const creditedEnd = start + credited;
        const cSeg = clipInterval(start, creditedEnd, win);
        if (cSeg) creditedSpan += cSeg[1] - cSeg[0];
        if (stalled) {
          const sSeg = clipInterval(creditedEnd, end, win);
          if (sSeg) {
            stalledSpan += sSeg[1] - sSeg[0];
            legacyStalled = true;
          }
        }
      }
      const frac = opt.legacyCoverageFraction != null ? opt.legacyCoverageFraction : (creditedSpan > 0 ? 1 : 0);
      observed = creditedSpan * frac;
      uncovered = creditedSpan * (1 - frac) + stalledSpan;
      if (effectiveWall != null && effectiveWall > observed + uncovered) {
        uncovered += effectiveWall - (observed + uncovered);
      }
    } else if (effectiveWall != null && effectiveWall > 0) {
      observed = 0;
      uncovered = effectiveWall;
    }
  }
  const accounted = observed == null ? 0 : observed + uncovered;
  const covRatio = accounted > 0 ? Math.min(1, Math.max(0, observed / accounted)) : null;

  // Window-level allocation evidence matching
  // `telemetry_summary::classify_allocation_evidence_with_gaps`.
  const jitter = (interval != null && interval > 0) ? interval : 0;
  let allocationEvidence = null;
  if (coverageEvents.length) {
    const activeByCollector = new Map();
    for (const [name, list] of fullByCollector.entries()) {
      if (!win) {
        if (list.length) activeByCollector.set(name, list);
      } else {
        const active = [];
        for (let i = 0; i < list.length; i++) {
          const e = list[i];
          const inWin = e.t >= win[0] && e.t <= win[1];
          const governs = (i + 1 < list.length) && clipInterval(e.t, list[i + 1].t, win) != null;
          if (inWin || governs) active.push(e);
        }
        if (active.length) activeByCollector.set(name, active);
      }
    }
    const anyObsActive = Array.from(activeByCollector.values()).some(evts => evts.some(e => e.observed > 0));
    if (anyObsActive) {
      for (const [name, evts] of Array.from(activeByCollector.entries())) {
        if (!evts.some(e => e.observed > 0)) activeByCollector.delete(name);
      }
    }
    let decidingName = null, decidingEvents = null;
    if (activeByCollector.has("gpu")) {
      decidingName = "gpu";
      decidingEvents = activeByCollector.get("gpu");
    } else {
      for (const name of Array.from(activeByCollector.keys()).sort()) {
        const evts = activeByCollector.get(name);
        if (!decidingEvents || evts.length >= decidingEvents.length) {
          decidingName = name;
          decidingEvents = evts;
        }
      }
    }
    if (decidingEvents && decidingEvents.length) {
      let expectedNodes = 1;
      for (const e of decidingEvents) expectedNodes = Math.max(expectedNodes, e.expected || 0);
      const wholeObserved = decidingEvents.some(e => e.observed >= expectedNodes && (expectedNodes === 1 || e.scope === "allocation"));
      const activeGpuNodes = new Set();
      let activeGpuCount = 0;
      if (!win) {
        for (const s of samples) {
          activeGpuCount += 1;
          const nodeName = names ? String(names[s.node] || "").trim() : String(s.node);
          if (nodeName) activeGpuNodes.add(nodeName);
        }
      } else {
        const byDev = new Map();
        for (const s of samples) {
          const key = s.node + "|" + s.dev;
          if (!byDev.has(key)) byDev.set(key, []);
          byDev.get(key).push(s);
        }
        for (const list of byDev.values()) {
          list.sort((a, b) => a.t - b.t);
          for (let i = 0; i < list.length; i++) {
            const s = list[i];
            const inWin = s.t >= win[0] && s.t <= win[1];
            const governs = (i + 1 < list.length) && clipInterval(s.t, list[i + 1].t, win) != null;
            if (inWin || governs) {
              activeGpuCount += 1;
              const nodeName = names ? String(names[s.node] || "").trim() : String(s.node);
              if (nodeName) activeGpuNodes.add(nodeName);
            }
          }
        }
      }
      const gpuMissesNode = activeGpuCount > 0 && Math.max(activeGpuNodes.size, 1) < expectedNodes;
      const partialNodeScope = !wholeObserved || gpuMissesNode || opt.totalsEvidence === "partial_node_scope";
      const fullDeciding = fullByCollector.get(decidingName) || decidingEvents;
      let eventsStalled = false;
      for (let i = 0; i + 1 < fullDeciding.length; i++) {
        const stretch = fullDeciding[i + 1].t - fullDeciding[i].t;
        if (stretch <= 0) continue;
        const credited = creditedSeconds(stretch);
        if (credited < stretch && clipInterval(fullDeciding[i].t + credited, fullDeciding[i + 1].t, win)) {
          eventsStalled = true;
          break;
        }
      }
      const anyIncomplete = decidingEvents.some(e => e.degraded
        || e.observed <= 0
        || e.observed < (e.expected || 0)
        || (e.expected > 1 && (e.scope === "unknown" || e.scope === "batch_node")));
      const hasRunGap = (uncovered != null && uncovered > jitter + 1e-9)
        || (opt.unobservedTailSeconds != null && opt.unobservedTailSeconds > jitter);
      if (partialNodeScope) allocationEvidence = "partial_node_scope";
      else if (eventsStalled || idleStalled || powerStalled || legacyStalled || hasRunGap || anyIncomplete) allocationEvidence = "lower_bound";
      else allocationEvidence = "complete";
    } else if (opt.totalsEvidence === "partial_node_scope" || opt.supportsAllocationConclusions === false) {
      allocationEvidence = "partial_node_scope";
    } else if (idleStalled || powerStalled || legacyStalled) {
      allocationEvidence = "lower_bound";
    }
  } else if (opt.totalsEvidence === "partial_node_scope" || opt.supportsAllocationConclusions === false) {
    allocationEvidence = "partial_node_scope";
  } else if (idleStalled || powerStalled || legacyStalled || (uncovered != null && uncovered > jitter + 1e-9)) {
    allocationEvidence = "lower_bound";
  } else {
    allocationEvidence = "complete";
  }

  const powered = poweredSeconds > 0;
  return {
    gpu_energy_joules: powered ? round2(joules) : null,
    gpu_energy_wh: powered ? round4(joules / 3600.0) : null,
    gpu_power_mean_w: powered ? round2(joules / poweredSeconds) : null,
    idle_gpu_seconds: utilIntervals > 0 ? round2(idleSeconds) : null,
    gpu_util_pct: summarizeSeries(fleetUtil, interval, win),
    observed_seconds: observed,
    uncovered_seconds: uncovered,
    coverage_ratio: covRatio,
    allocation_evidence: allocationEvidence
  };
}

// The page's self-check: redo the run integration in the browser and compare
// every value with the run summary the report embeds.
// Rust twin: src/job/telemetry_summary.rs::summarize_observations
function verifySingleRun(model) {
  const summary = model.stats_output && model.stats_output.summary;
  if (!summary) return { verified: true, skipped: true, reason: "no telemetry summary recorded" };
  const input = decodeIntegratorInput(model);
  if (!input.samples.length && !input.events.length && !(input.cpuSampleRelS && input.cpuSampleRelS.length)) {
    return { verified: true, skipped: true, reason: "no raw samples to cross-check" };
  }
  const analysisWin = model.analysis_window_unix
    ? [model.analysis_window_unix[0] - model.t0_unix, model.analysis_window_unix[1] - model.t0_unix]
    : null;
  const js = integrateRun(input.samples, input.events, {
    idleThresholdPct: summary.idle_gpu_threshold_pct,
    samplerIntervalSeconds: input.samplerIntervalSeconds,
    wallSeconds: summary.wall_seconds,
    executionSpanRelS: input.executionSpanRelS,
    cpuSampleRelS: input.cpuSampleRelS,
    legacyCoverageFraction: input.legacyCoverageFraction,
    names: input.names,
    supportsAllocationConclusions: model.supports_allocation_conclusions !== false,
    totalsEvidence: (model.totals_evidence || {}).gpu_energy,
    unobservedTailSeconds: summary.unobserved_tail_seconds,
    window: analysisWin
  });
  const diffs = [];
  const show = (v, digits) => v == null ? "none" : v.toFixed(digits);
  // One unit of the last digit the summary rounds to.
  const check = (label, rust, mine, digits) => {
    if (rust == null && mine == null) return;
    if (rust == null || mine == null || Math.abs(rust - mine) > 1.01 * Math.pow(10, -digits)) {
      diffs.push(label + ": Rust=" + show(rust, digits) + " JS=" + show(mine, digits));
    }
  };
  check("energy Wh", summary.gpu_energy_wh, js.gpu_energy_wh, 4);
  check("mean power W", summary.gpu_power_mean_w, js.gpu_power_mean_w, 2);
  check("idle GPU s", summary.idle_gpu_seconds, js.idle_gpu_seconds, 2);
  const rustUtil = summary.gpu_util_pct || {};
  const jsUtil = js.gpu_util_pct || {};
  check("GPU mean %", rustUtil.mean, jsUtil.mean, 2);
  check("GPU p95 %", rustUtil.p95, jsUtil.p95, 2);
  check("GPU peak %", rustUtil.max, jsUtil.max, 2);
  const uptimeChecked = js.observed_seconds != null;
  if (uptimeChecked) {
    check("observed s", summary.observed_seconds, js.observed_seconds, 2);
    check("not observed s", summary.uncovered_seconds, js.uncovered_seconds, 2);
    check("telemetry uptime", summary.coverage_ratio, js.coverage_ratio, 9);
  }
  if (summary.allocation_evidence != null && summary.allocation_evidence !== js.allocation_evidence) {
    diffs.push("allocation evidence: Rust=" + summary.allocation_evidence + " JS=" + (js.allocation_evidence || "none"));
  }
  return {
    verified: diffs.length === 0,
    skipped: false,
    uptimeChecked,
    js,
    jsWh: js.gpu_energy_wh,
    jsIdle: js.idle_gpu_seconds,
    jsCov: js.coverage_ratio,
    diffs
  };
}

// `analyzeComparison` is the page's copy of the Rust
// `report::comparison::analyze_selection`, and `alignOverlay` of
// `build_phase_aligned_overlay`: the same rules, the same order of operations
// and the same rounding. `tests/report_comparison.rs` runs both sides on the
// same runs and requires equal results; change the two together.

// t(0.975, df) for df = 1..30 (`comparison::STUDENT_T_975_TABLE`).
// Rust twin: src/report/comparison/stats.rs::STUDENT_T_975_TABLE
const STUDENT_T_975_TABLE = [
  12.706205, 4.302653, 3.182446, 2.776445, 2.570582, 2.446912, 2.364624, 2.306004, 2.262157, 2.228139,
  2.200985, 2.178813, 2.160369, 2.144787, 2.131450, 2.119905, 2.109816, 2.100922, 2.093024, 2.085963,
  2.079614, 2.073873, 2.068658, 2.063899, 2.059539, 2.055529, 2.051831, 2.048407, 2.045230, 2.042272
];

// Two-sided 95 % Student's-t critical value; beyond the table the
// Cornish-Fisher expansion around z = 1.959963984540054.
// Rust twin: src/report/comparison/stats.rs::student_t_975
function studentT975(df) {
  if (!(df > 0)) return NaN;
  if (df <= STUDENT_T_975_TABLE.length) return STUDENT_T_975_TABLE[df - 1];
  const z = 1.959963984540054;
  const z2 = z * z;
  const z3 = z2 * z;
  const z5 = z2 * z2 * z;
  const g1 = (z3 + z) / 4;
  const g2 = (5 * z5 + 16 * z3 + 3 * z) / 96;
  return z + g1 / df + g2 / (df * df);
}

// `value` with `decimals` places, halves rounded away from zero.
// Rust twin: src/report/comparison/model.rs::fixed
function fixedText(value, decimals) {
  const scale = Math.pow(10, decimals);
  const rounded = roundAway(value * scale) / scale;
  return (rounded === 0 ? 0 : rounded).toFixed(decimals);
}

function isZeroText(text) {
  return /^[0.]*$/.test(text);
}

// `fixedText` with a typographic sign, and no sign for a value that rounds to zero.
// Rust twin: src/report/comparison/model.rs::signed
function signedText(value, decimals) {
  const text = fixedText(Math.abs(value), decimals);
  if (isZeroText(text)) return text;
  return (value < 0 ? "−" : "+") + text;
}

// Rust twin: src/report/comparison/factors.rs::factor_short_name
function factorShortName(path) {
  const parts = String(path).split(".");
  return parts[parts.length - 1];
}

// Rust twin: src/report/comparison/model.rs::join_and
function joinAnd(items) {
  if (!items.length) return "";
  if (items.length === 1) return items[0];
  return items.slice(0, -1).join(", ") + " and " + items[items.length - 1];
}

// Rust twin: src/report/comparison/verdict.rs::capitalize
function capitalizeFirst(text) {
  const chars = Array.from(text);
  return chars.length ? chars[0].toUpperCase() + chars.slice(1).join("") : "";
}

// Rust twin: src/report/comparison/model.rs::min_max
function minMax(values) {
  let lo = Infinity, hi = -Infinity;
  for (const v of values) {
    lo = Math.min(lo, v);
    hi = Math.max(hi, v);
  }
  return [lo, hi];
}

// Mean and sample variance (n − 1; zero for a single value).
// Rust twin: src/report/comparison/stats.rs::mean_and_variance
function meanAndVariance(values) {
  const n = values.length;
  let sum = 0;
  for (const v of values) sum += v;
  const mean = sum / n;
  if (n < 2) return [mean, 0];
  let squares = 0;
  for (const v of values) squares += (v - mean) * (v - mean);
  return [mean, squares / (n - 1)];
}

// [differs among counted runs, differs only through runs left out]; a missing
// value counts as its own value.
// Rust twin: src/report/comparison/factors.rs::row_difference
function rowDifference(values, selection) {
  const distinct = keep => {
    const seen = new Set();
    values.forEach((v, idx) => {
      if (keep(idx)) seen.add(v == null ? null : v);
    });
    return seen.size;
  };
  const amongIncluded = distinct(idx => selection[idx] === true) >= 2;
  const amongAll = distinct(() => true) >= 2;
  return [amongIncluded, !amongIncluded && amongAll];
}

// Rust twin: src/report/comparison/factors.rs::short_value
function shortValue(value) {
  if (value == null) return ND;
  const chars = Array.from(value);
  return chars.length > 40 ? chars.slice(0, 39).join("") + "…" : value;
}

// `88003 = H100 · others = A100` when one value is shared by most counted
// runs, else `88001 = a · 88002 = b`.
// Rust twin: src/report/comparison/factors.rs::summarize_included_values
function summarizeIncludedValues(values, runs, selection) {
  const byValue = new Map();
  const firstSeen = [];
  runs.forEach((r, idx) => {
    if (idx >= values.length || !selection[idx]) return;
    const key = values[idx] == null ? null : values[idx];
    if (!byValue.has(key)) {
      byValue.set(key, []);
      firstSeen.push(key);
    }
    byValue.get(key).push(r.job_id);
  });
  let best = -1;
  firstSeen.forEach((key, i) => {
    if (best < 0 || byValue.get(key).length > byValue.get(firstSeen[best]).length) best = i;
  });
  const hasMajority = best >= 0 && byValue.get(firstSeen[best]).length >= 2;
  const parts = [];
  firstSeen.forEach((key, i) => {
    if (hasMajority && i === best) return;
    parts.push(byValue.get(key).join(", ") + " = " + shortValue(key));
  });
  if (hasMajority) parts.push("others = " + shortValue(firstSeen[best]));
  return parts.join(" · ");
}

// Two texts in Unicode code-point order, the order Rust gives strings.
function compareCodePoints(a, b) {
  const x = Array.from(a), y = Array.from(b);
  for (let i = 0; i < Math.min(x.length, y.length); i++) {
    const d = x[i].codePointAt(0) - y[i].codePointAt(0);
    if (d) return d < 0 ? -1 : 1;
  }
  return x.length === y.length ? 0 : (x.length < y.length ? -1 : 1);
}

// Levels in reading order, as `sort_factor_levels` puts them: by value when
// every level is a plain decimal number, otherwise by text.
// Rust twin: src/report/comparison/factors.rs::sort_factor_levels
function sortFactorLevels(levels) {
  const plain = /^-?(?:\d+\.?\d*|\.\d+)$/;
  const numeric = levels.every(l => plain.test(l));
  return levels.slice().sort((a, b) => {
    if (numeric) {
      const d = Number(a) - Number(b);
      if (d) return d < 0 ? -1 : 1;
    }
    return compareCodePoints(a, b);
  });
}

// Counted runs grouped by primary-factor level, levels in reading order.
// The reference (baseline) is the first level with a counted run and the
// other levels with counted runs follow in that order, so neither the order
// of the job list nor run counts decide it.
// Rust twin: src/report/comparison/factors.rs::FactorGroups
function factorGroups(runs, selection) {
  const seen = [];
  for (const r of runs) {
    if (r.factor_value != null && seen.indexOf(r.factor_value) < 0) seen.push(r.factor_value);
  }
  const levels = sortFactorLevels(seen);
  const included = levels.map(() => []);
  const includedIdx = levels.map(() => []);
  runs.forEach((r, idx) => {
    if (r.factor_value == null || !selection[idx]) return;
    const pos = levels.indexOf(r.factor_value);
    included[pos].push(r);
    includedIdx[pos].push(idx);
  });
  let baseline = null;
  const treatments = [];
  for (let pos = 0; pos < levels.length; pos++) {
    if (!included[pos].length) continue;
    if (baseline == null) baseline = pos; else treatments.push(pos);
  }
  return { levels, included, includedIdx, baseline, treatments };
}

// Whether the value mix of a row differs between two contributor index sets.
// Rust twin: src/report/comparison/factors.rs::row_mix_differs_for_indices
function rowMixDiffersForIndices(values, idxA, idxB) {
  const nA = idxA.length, nB = idxB.length;
  if (!nA || !nB) return false;
  const mix = indices => {
    const counts = new Map();
    for (const idx of indices) {
      const v = values[idx] == null ? null : values[idx];
      counts.set(v, (counts.get(v) || 0) + 1);
    }
    return counts;
  };
  const mixA = mix(idxA), mixB = mix(idxB);
  for (const key of new Set(Array.from(mixA.keys()).concat(Array.from(mixB.keys())))) {
    if ((mixA.get(key) || 0) * nB !== (mixB.get(key) || 0) * nA) return true;
  }
  return false;
}

// Whether the value mix of a row differs between the counted runs of two levels.
// Rust twin: src/report/comparison/factors.rs::row_mix_differs
function rowMixDiffers(groups, values, a, b) {
  return rowMixDiffersForIndices(values, groups.includedIdx[a], groups.includedIdx[b]);
}

// Rust twin: src/report/comparison/factors.rs::row_mix_differs_between_any_levels
function rowMixDiffersBetweenAnyLevels(groups, values) {
  const populated = [];
  groups.levels.forEach((_, pos) => {
    if (groups.included[pos].length) populated.push(pos);
  });
  for (let i = 0; i < populated.length; i++) {
    for (let j = i + 1; j < populated.length; j++) {
      if (rowMixDiffers(groups, values, populated[i], populated[j])) return true;
    }
  }
  return false;
}

// Rust twin: src/report/comparison/factors.rs::metric_contributor_indices
function metricContributorIndices(groups, runs, levelPos, metric) {
  return groups.includedIdx[levelPos].filter(idx => {
    const r = runs[idx];
    return r != null && r[metric] != null && isFinite(r[metric]);
  });
}

// Rust twin: src/report/comparison/factors.rs::row_confounds_pair
function rowConfoundsPair(row, baseIdx, treatIdx, runs, tol) {
  if (!rowMixDiffersForIndices(row.values, baseIdx, treatIdx)) return false;
  if (row.section === "evidence") {
    const pairEv = baseIdx.concat(treatIdx).map(idx => (runs[idx] && runs[idx].evidence) || {});
    return !measurementWithinTolerance(row.path, pairEv, tol);
  }
  return true;
}

// Rust twin: src/report/comparison/factors.rs::uptime_comparable
function uptimeComparableReason(contributors, tol) {
  if (contributors.length < 2) return null;
  const ratios = contributors.map(r => r.coverage_ratio).filter(c => c != null);
  if (ratios.length < contributors.length) {
    return "not comparable (telemetry uptime unknown for at least one run)";
  }
  const range = minMax(ratios);
  if (!uptimeSpreadWithinTolerance(range[0], range[1], tol)) {
    return "not comparable (telemetry uptime differs: " + fixedText(formatUptimePctFloor(range[0] * 100, 0), 1) + " … " + fixedText(formatUptimePctFloor(range[1] * 100, 0), 1) + " %)";
  }
  return null;
}

// Match Rust's allowance for floating-point subtraction at the boundary.
// Rust twin: src/report/comparison/factors.rs::uptime_spread_within_tolerance
function uptimeSpreadWithinTolerance(low, high, tol) {
  return high - low <= tol.telemetry_uptime_spread + Number.EPSILON;
}

// Whether sampling-sensitive metrics (GPU energy, idle GPU time, GPU
// utilization) are comparable across `runs`. Checks mixed sampling intervals
// (when two or more runs contribute) and undersampled runs (too few samples or
// interval/wall ratio at or above tolerance, even for single-run aggregates).
// Rust twin: src/report/comparison/factors.rs::sampling_interval_comparable
function samplingIntervalComparable(runs, tol) {
  if (runs.length >= 2) {
    const intervals = Array.from(new Set(
      runs.map(r => r && r.evidence && r.evidence.sampler_interval_seconds).filter(s => s != null)
    )).sort((a, b) => a - b);
    if (intervals.length >= 2) {
      return "measured with different sampling (" + intervals.map(s => s + "s").join(" vs ") + "): energy and idle time are not comparable";
    }
  }
  const minSamples = (tol && tol.min_comparable_samples != null) ? tol.min_comparable_samples : 11;
  const maxRatio = (tol && tol.max_comparable_interval_wall_ratio != null) ? tol.max_comparable_interval_wall_ratio : 0.15;
  const undersampled = runs
    .map(r => (r && r.evidence) || {})
    .filter(e => {
      const lowSamples = e.sample_count != null && e.sample_count < minSamples;
      const coarseRatio = e.sampler_interval_seconds != null
        && e.wall_seconds != null
        && e.wall_seconds > 0
        && (e.sampler_interval_seconds / e.wall_seconds) >= maxRatio;
      return lowSamples || coarseRatio;
    });
  if (undersampled.length) {
    const counts = undersampled.map(e => e.sample_count).filter(n => n != null);
    const intervals = undersampled.map(e => e.sampler_interval_seconds).filter(s => s != null);
    const minCount = counts.length ? Math.min.apply(null, counts) : null;
    const maxDt = intervals.length ? Math.max.apply(null, intervals) : null;
    if (minCount != null && maxDt != null) {
      return "too few telemetry samples (" + minCount + " sample" + (minCount === 1 ? "" : "s") + ", every " + maxDt + "s): energy and idle time are not comparable";
    }
    if (minCount != null) {
      return "too few telemetry samples (" + minCount + " sample" + (minCount === 1 ? "" : "s") + "): energy and idle time are not comparable";
    }
    if (maxDt != null) {
      return "too few telemetry samples (every " + maxDt + "s): energy and idle time are not comparable";
    }
    return "too few telemetry samples: energy and idle time are not comparable";
  }
  return null;
}

// Rust twin: src/report/comparison/factors.rs::is_sampling_interval_factor
function isSamplingIntervalFactor(selectedFactor) {
  return selectedFactor != null && (selectedFactor === "metrics.interval" || selectedFactor.endsWith(".metrics.interval"));
}

// Rust twin: src/report/comparison/factors.rs::has_sampling_sensitive_gpu_metric
function hasSamplingSensitiveGpuMetric(r) {
  return r != null && (
    (r.gpu_energy_wh != null && isFinite(r.gpu_energy_wh))
    || (r.gpu_util_mean_pct != null && isFinite(r.gpu_util_mean_pct))
    || (r.idle_gpu_seconds != null && isFinite(r.idle_gpu_seconds))
  );
}

// Rust twin: src/report/comparison/factors.rs::pair_sampling_warning
function pairSamplingWarning({ baseRuns, treatRuns, baseLevel, treatLevel, selectedFactor, tol }) {
  const baseGpu = (baseRuns || []).filter(hasSamplingSensitiveGpuMetric);
  const treatGpu = (treatRuns || []).filter(hasSamplingSensitiveGpuMetric);
  if (!baseGpu.length || !treatGpu.length) return null;
  const combined = baseGpu.concat(treatGpu);
  const reason = samplingIntervalComparable(combined, tol);
  if (reason != null) return reason;
  if (isSamplingIntervalFactor(selectedFactor)) {
    return "measured with different sampling (" + baseLevel + " vs " + treatLevel + "): energy and idle time are not comparable";
  }
  return null;
}

// Reason why a sampling-sensitive KPI tile for `(baselineLevel, treatmentLevel)`
// was withheld, or null when either level lacks contributors or sampling is
// comparable for the shown pair.
function tileSamplingWithheldReason({
  spec,
  runs,
  selection,
  baselineLevel,
  treatmentLevel,
  selectedFactor,
  tol
}) {
  if (!spec || !spec.sampling_sensitive || baselineLevel == null || treatmentLevel == null) return null;
  const groups = factorGroups(runs, selection);
  const basePos = groups.levels.indexOf(baselineLevel);
  const treatPos = groups.levels.indexOf(treatmentLevel);
  if (basePos < 0 || treatPos < 0) return null;
  const baseIdx = metricContributorIndices(groups, runs, basePos, spec.metric);
  const treatIdx = metricContributorIndices(groups, runs, treatPos, spec.metric);
  if (!baseIdx.length || !treatIdx.length) return null;
  const pairRuns = baseIdx.concat(treatIdx).map(idx => runs[idx]);
  const reason = samplingIntervalComparable(pairRuns, tol);
  if (reason != null) return reason;
  if (isSamplingIntervalFactor(selectedFactor)) {
    return "measured with different sampling (" + baselineLevel + " vs " + treatmentLevel + "): energy and idle time are not comparable";
  }
  return null;
}

// Whether the time a collector missed part of the allocation is at most the
// tolerated share of the wall time.
// Rust twin: src/report/comparison/factors.rs::degraded_time_within_tolerance
function degradedTimeWithinTolerance(run, collector, tol) {
  const ticks = collector.degraded_ticks;
  if (ticks == null || ticks === 0) return !collector.degraded;
  const dt = run.sampler_interval_seconds, wall = run.wall_seconds;
  return dt != null && wall != null && ticks * dt * 100 <= tol.degraded_time_wall_percent * wall;
}

// Whether the measurement-quality fact `path` differs between `runs` (the
// typed evidence of the counted runs) only within the tolerances. A fact the
// records do not hold, a field without a rule and the collector scope are
// never within tolerance.
// Rust twin: src/report/comparison/factors.rs::measurement_within_tolerance
function measurementWithinTolerance(path, runs, tol) {
  if (path === "coverage_ratio") {
    if (runs.some(r => r.telemetry_uptime_ratio == null)) return false;
    if (!runs.length) return true;
    const range = minMax(runs.map(r => r.telemetry_uptime_ratio));
    return uptimeSpreadWithinTolerance(range[0], range[1], tol);
  }
  if (path === "unobserved_tail_s") {
    return runs.every(r => {
      const tail = r.unobserved_tail_seconds;
      if (tail == null) return false;
      return tail === 0
        || (r.sampler_interval_seconds != null && tail <= tol.unobserved_tail_intervals * r.sampler_interval_seconds)
        || (r.wall_seconds != null && tail * 100 <= tol.unobserved_tail_wall_percent * r.wall_seconds);
    });
  }
  if (path === "skipped_jsonl_lines") {
    return runs.every(r => {
      const skipped = r.skipped_jsonl_lines;
      if (skipped == null) return false;
      return skipped === 0
        || (r.parsed_jsonl_lines != null && skipped * 1000 <= tol.skipped_lines_per_mille * r.parsed_jsonl_lines);
    });
  }
  const dot = path.indexOf(".");
  if (dot < 0) return false;
  const collector = path.slice(0, dot), field = path.slice(dot + 1);
  let check;
  if (field === "degraded" || field === "degraded_ticks") {
    check = (run, c) => degradedTimeWithinTolerance(run, c, tol);
  } else if (field === "supports_allocation_conclusions") {
    check = (run, c) => degradedTimeWithinTolerance(run, c, tol)
      && c.observed_nodes >= c.expected_nodes
      && (c.scope === "allocation" || (c.expected_nodes <= 1 && c.scope !== "batch_node"));
  } else if (field === "nodes") {
    check = (run, c) => c.observed_nodes >= c.expected_nodes;
  } else {
    return false;
  }
  return runs.every(run => {
    const c = (run.collectors || []).find(x => x.collector === collector);
    return c != null && check(run, c);
  });
}

// Explanatory note when `row` changes strictly as a consequence of the chosen
// `selectedFactor` (so it must not weaken attribution).
// Rust twin: src/report/comparison/factors.rs::factor_consequence_note
function factorConsequenceNote(row, selectedFactor) {
  if (selectedFactor == null) return null;
  const isRuntimeBackend = selectedFactor === "runtime.backend" || selectedFactor.endsWith(".runtime.backend");
  const path = row.path;
  if (row.section === "provenance") {
    if (path === "script_sha256" || path.endsWith("submitted_script_sha256") || path.endsWith("effective_config_sha256")) {
      return "follows from the chosen factor";
    }
    if (isRuntimeBackend
      && path.startsWith("provenance.image_digests.")
      && (path.endsWith(".artifact_sha256") || path.endsWith(".base_artifact_sha256"))) {
      return "follows from runtime.backend (image artifact format)";
    }
    if (selectedFactor.startsWith("services.") && selectedFactor.endsWith(".wrap")) {
      const svc = selectedFactor.slice("services.".length, -".wrap".length);
      if (path.startsWith("provenance.service_wraps." + svc + ".")) {
        return "follows from the chosen profiler wrapper";
      }
    }
    return null;
  }
  if (row.section === "host") {
    if (isRuntimeBackend && (path === "host.runtime_backend" || path === "host.runtime_version")) {
      return "follows from runtime.backend";
    }
    return null;
  }
  if (row.section === "config") {
    if (path === "name" || path === "slurm.job_name" || path === "x-slurm.job_name") {
      return "cosmetic job label";
    }
    return null;
  }
  return null;
}

// [role, note] of a matrix row whatever the selection is; null for a
// measurement-quality row, whose role depends on the counted runs.
// Rust twin: src/report/comparison/factors.rs::fixed_row_role
function fixedRowRole(row, selectedFactor) {
  if (selectedFactor != null && selectedFactor === row.path) return ["primary_factor", "primary factor"];
  const consequenceNote = factorConsequenceNote(row, selectedFactor);
  if (consequenceNote != null) return ["expected_variation", consequenceNote];
  const path = row.path;
  switch (row.section) {
    case "evidence":
      return null;
    case "metrics":
    case "phases":
      return ["metric_outcome", null];
    case "outcome":
      return (path === "submitted_at" || path === "job_id")
        ? ["expected_variation", "expected run variation"]
        : ["uncontrolled_confounder", "outcome state differs across runs"];
    case "provenance":
      return (path === "script_sha256" || path.endsWith("submitted_script_sha256") || path.endsWith("effective_config_sha256"))
        ? ["expected_variation", "reflects spec/job differences"]
        : ["uncontrolled_confounder", "uncontrolled provenance difference"];
    case "host":
      return (path.indexOf("nodelist") >= 0 || path === "hostname" || path === "nodes")
        ? ["expected_variation", "expected nodelist variation"]
        : ["uncontrolled_confounder", "uncontrolled hardware/software confounder"];
    default:
      return ["uncontrolled_confounder", "unselected differing config/resource field"];
  }
}

// Whether any of `runs` states this metric as a lower bound.
// Rust twin: src/report/comparison/stats.rs::any_lower_bound
function anyLowerBound(spec, runs) {
  return spec.evidence_field != null
    && runs.some(r => r[spec.metric] != null && r[spec.evidence_field] === "lower_bound");
}

// Log-ratio Welch 95 % confidence interval for `(treatment / baseline − 1) * 100`
// when both groups have at least `min_runs_per_level_for_ci` strictly positive
// observations.
// Rust twin: src/report/comparison/stats.rs::log_ratio_welch_ci95_pct
function logRatioWelchCi95Pct(base, treat, tol) {
  const need = tol.min_runs_per_level_for_ci;
  if (base.length < need || treat.length < need
    || !base.every(v => v > 0 && isFinite(v))
    || !treat.every(v => v > 0 && isFinite(v))) {
    return null;
  }
  const logBase = base.map(v => Math.log(v));
  const logTreat = treat.map(v => Math.log(v));
  const statsLb = meanAndVariance(logBase), statsLt = meanAndVariance(logTreat);
  const diffLog = statsLt[0] - statsLb[0];
  const seLb = statsLb[1] / base.length;
  const seLt = statsLt[1] / treat.length;
  const se2Log = seLb + seLt;
  let loLog, hiLog;
  if (se2Log > 0) {
    const dfLog = (se2Log * se2Log) / ((seLt * seLt) / (treat.length - 1) + (seLb * seLb) / (base.length - 1));
    const halfLog = studentT975(Math.max(1, Math.floor(dfLog) || 0)) * Math.sqrt(se2Log);
    loLog = diffLog - halfLog;
    hiLog = diffLog + halfLog;
  } else {
    loLog = diffLog;
    hiLog = diffLog;
  }
  return [round4((Math.exp(loLog) - 1) * 100), round4((Math.exp(hiLog) - 1) * 100)];
}

// Treatment-versus-baseline difference of one metric: a Welch 95 % interval
// when both levels have enough runs, the range of pairwise differences
// below that, nothing for a single pair.
// Rust twin: src/report/comparison/stats.rs::metric_contrast
function metricContrast({ spec, baseLevel, base, treatLevel, treat, confounded, tol }) {
  if (!base.length || !treat.length) return null;
  const nBase = base.length, nTreat = treat.length;
  const statsBase = meanAndVariance(base), statsTreat = meanAndVariance(treat);
  const meanBase = statsBase[0], varBase = statsBase[1];
  const meanTreat = statsTreat[0], varTreat = statsTreat[1];
  const diff = meanTreat - meanBase;
  const need = tol.min_runs_per_level_for_ci;
  let kind, low = null, high = null;
  if (nBase >= need && nTreat >= need) {
    kind = "welch_ci95";
    const seBase = varBase / nBase;
    const seTreat = varTreat / nTreat;
    const se2 = seBase + seTreat;
    if (se2 > 0) {
      // Welch–Satterthwaite degrees of freedom, floored for the t table.
      const df = (se2 * se2) / ((seTreat * seTreat) / (nTreat - 1) + (seBase * seBase) / (nBase - 1));
      const half = studentT975(Math.max(1, Math.floor(df) || 0)) * Math.sqrt(se2);
      low = diff - half;
      high = diff + half;
    } else {
      low = diff;
      high = diff;
    }
  } else if (nBase === 1 && nTreat === 1) {
    kind = "single_pair";
  } else {
    kind = "pairwise_range";
    const rangeBase = minMax(base), rangeTreat = minMax(treat);
    low = rangeTreat[0] - rangeBase[1];
    high = rangeTreat[1] - rangeBase[0];
  }
  let hedgesG = null;
  if (nBase >= need && nTreat >= need) {
    const df = nBase + nTreat - 2;
    const pooled = ((nBase - 1) * varBase + (nTreat - 1) * varTreat) / df;
    if (pooled > 0) hedgesG = (1 - 3 / (4 * df - 1)) * diff / Math.sqrt(pooled);
  }
  const asPct = bound => (bound == null || meanBase === 0) ? null : round4(bound / Math.abs(meanBase) * 100);
  let lowPct = null, highPct = null, pctMethod = null;
  if (kind === "welch_ci95" && spec.unit !== "%") {
    const lr = logRatioWelchCi95Pct(base, treat, tol);
    if (lr) {
      lowPct = lr[0];
      highPct = lr[1];
      pctMethod = "log_ratio_welch";
    } else {
      lowPct = asPct(low);
      highPct = asPct(high);
      if (lowPct != null && highPct != null) pctMethod = "linear_approx";
    }
  } else {
    lowPct = asPct(low);
    highPct = asPct(high);
    if (spec.unit !== "%" && lowPct != null && highPct != null) pctMethod = "linear_approx";
  }
  return {
    metric: spec.metric,
    label: spec.label,
    prose_label: spec.prose_label,
    unit: spec.unit,
    baseline_level: baseLevel,
    treatment_level: treatLevel,
    n_base: nBase,
    n_treat: nTreat,
    mean_base: round4(meanBase),
    mean_treat: round4(meanTreat),
    delta_pct: meanBase !== 0 ? round4(diff / Math.abs(meanBase) * 100) : null,
    speedup_x: (spec.duration && meanBase > 0 && meanTreat > 0) ? round4(meanBase / meanTreat) : null,
    interval_kind: kind,
    interval_low: low == null ? null : round4(low),
    interval_high: high == null ? null : round4(high),
    interval_low_pct: lowPct,
    interval_high_pct: highPct,
    pct_interval_method: pctMethod,
    runs_to_add_base: Math.max(0, need - nBase),
    runs_to_add_treat: Math.max(0, need - nTreat),
    hedges_g: hedgesG == null ? null : round4(hedgesG),
    lower_bound: false,
    base_lower_bound: false,
    treat_lower_bound: false,
    confounded: confounded
  };
}

// Contrasts of every treatment level against the baseline level.
// Rust twin: src/report/comparison/stats.rs::build_contrasts
function buildContrasts({ specs, runs, groups, confounderRows, selectedFactor, tol }) {
  if (groups.baseline == null) return [];
  const baseline = groups.baseline;
  const factorIsSampling = isSamplingIntervalFactor(selectedFactor);
  const out = [];
  for (const treatment of groups.treatments) {
    for (const spec of specs) {
      const baseIdx = metricContributorIndices(groups, runs, baseline, spec.metric);
      const treatIdx = metricContributorIndices(groups, runs, treatment, spec.metric);
      if (!baseIdx.length || !treatIdx.length) continue;
      const baseRuns = baseIdx.map(idx => runs[idx]);
      const treatRuns = treatIdx.map(idx => runs[idx]);
      const combined = baseRuns.concat(treatRuns);
      if (spec.sampling_sensitive && (factorIsSampling || samplingIntervalComparable(combined, tol) != null)) {
        continue;
      }
      if (spec.uptime_sensitive
        && (uptimeComparableReason(baseRuns, tol) != null
          || uptimeComparableReason(treatRuns, tol) != null
          || uptimeComparableReason(combined, tol) != null)) {
        continue;
      }
      const baseVals = baseRuns.map(r => r[spec.metric]);
      const treatVals = treatRuns.map(r => r[spec.metric]);
      const confounded = confounderRows.some(row => rowConfoundsPair(row, baseIdx, treatIdx, runs, tol));
      const contrast = metricContrast({
        spec,
        baseLevel: groups.levels[baseline],
        base: baseVals,
        treatLevel: groups.levels[treatment],
        treat: treatVals,
        confounded,
        tol
      });
      if (!contrast) continue;
      const baseLb = anyLowerBound(spec, baseRuns);
      const treatLb = anyLowerBound(spec, treatRuns);
      contrast.base_lower_bound = baseLb;
      contrast.treat_lower_bound = treatLb;
      contrast.lower_bound = baseLb || treatLb;
      out.push(contrast);
    }
  }
  return out;
}

// `3 runs per level`, or `2 vs 3 runs` (treatment first).
// Rust twin: src/report/comparison/verdict.rs::runs_phrase
function runsPhrase(c) {
  if (c.n_treat === c.n_base) return c.n_base + " run" + (c.n_base === 1 ? "" : "s") + " per level";
  return c.n_treat + " vs " + c.n_base + " runs";
}

// `95 % CI −28.1 … −23.7 %` or `range −31.2 … −24.4 %`, in percent of the
// baseline mean (percentage points for a metric that is itself a percentage,
// metric units when the baseline mean is zero); null for a single pair.
// Rust twin: src/report/comparison/verdict.rs::interval_phrase
function intervalPhrase(c) {
  const lead = c.interval_kind === "welch_ci95" ? "95 % CI" : (c.interval_kind === "pairwise_range" ? "range" : null);
  if (lead == null || c.interval_low == null || c.interval_high == null) return null;
  let b;
  if (c.unit === "%") {
    b = [signedText(c.interval_low, 1), signedText(c.interval_high, 1), "pp"];
  } else if (c.interval_low_pct != null && c.interval_high_pct != null) {
    b = [signedText(c.interval_low_pct, 1), signedText(c.interval_high_pct, 1), "%"];
  } else {
    b = [signedText(c.interval_low, 2), signedText(c.interval_high, 2), c.unit];
  }
  // Bounds that read the same say that the runs did not vary.
  if (b[0] === b[1]) return lead + " " + b[0] + " " + b[2] + " with no spread between runs";
  return lead + " " + b[0] + " … " + b[1] + " " + b[2];
}

// The runs a contrast lacks for a Welch 95 % interval, such as
// `1 TP_SIZE=2 run`; null when both levels have enough.
// Rust twin: src/report/comparison/verdict.rs::runs_to_add
function runsToAdd(c, factor) {
  const need = (count, level) => count > 0 ? (count + " " + factor + "=" + level + " run" + (count === 1 ? "" : "s")) : null;
  const parts = [need(c.runs_to_add_base, c.baseline_level), need(c.runs_to_add_treat, c.treatment_level)].filter(p => p != null);
  return parts.length ? joinAnd(parts) : null;
}

// [size, direction] of a contrast for a sentence; the direction (−1, 0, 1)
// follows the digits shown.
// Rust twin: src/report/comparison/verdict.rs::difference_size
function differenceSize(c) {
  const diff = c.mean_treat - c.mean_base;
  let value, decimals, unit;
  if (c.unit === "%") {
    value = diff; decimals = 1; unit = "percentage points";
  } else if (c.delta_pct != null) {
    value = c.delta_pct; decimals = 1; unit = "%";
  } else {
    value = diff; decimals = 2; unit = c.unit;
  }
  const shown = fixedText(Math.abs(value), decimals);
  const direction = isZeroText(shown) ? 0 : (value < 0 ? -1 : 1);
  return [shown + " " + unit, direction];
}

// Rust twin: src/report/comparison/verdict.rs::observed_difference
function observedDifference(c, factor) {
  const size = differenceSize(c);
  const treat = factor + "=" + c.treatment_level, base = factor + "=" + c.baseline_level;
  const subject = c.lower_bound ? ("Observed " + c.prose_label) : c.label;
  if (size[1] === 0) return subject + " is the same with " + treat + " and " + base;
  return subject + " is " + size[0] + " " + (size[1] < 0 ? "lower" : "higher") + " with " + treat + " than with " + base;
}

// Rust twin: src/report/comparison/verdict.rs::certainty_parenthesis
function certaintyParenthesis(c) {
  const interval = intervalPhrase(c);
  return interval == null ? "" : " (" + interval + "; " + runsPhrase(c) + ")";
}

// Whether the Welch 95 % interval of a contrast excludes zero (requiring
// same-sign agreement between absolute bounds and, for non-percentage ratio
// CIs, the log-ratio percentage bounds).
// Rust twin: src/report/comparison/verdict.rs::excludes_zero
function excludesZero(c) {
  if (c.interval_kind !== "welch_ci95") return false;
  const hasAbs = c.interval_low != null && c.interval_high != null;
  const hasPct = c.unit !== "%" && c.interval_low_pct != null && c.interval_high_pct != null;
  if (hasAbs && hasPct) {
    return (c.interval_low > 0 && c.interval_low_pct > 0) || (c.interval_high < 0 && c.interval_high_pct < 0);
  }
  if (hasAbs) return c.interval_low > 0 || c.interval_high < 0;
  if (hasPct) return c.interval_low_pct > 0 || c.interval_high_pct < 0;
  return false;
}

// `Wall time: 52.00 → 48.00 s (−7.7 %), 95 % CI −6.10 … −1.90 s`.
// Rust twin: src/report/comparison/verdict.rs::describe_contrast
function describeContrast(c) {
  const percentage = c.unit === "%";
  const delta = percentage
    ? " (" + signedText(c.mean_treat - c.mean_base, 1) + " pp)"
    : (c.delta_pct != null ? " (" + signedText(c.delta_pct, 1) + " %)" : "");
  const boundUnit = percentage ? "pp" : c.unit;
  let interval = ", single pair";
  if (c.interval_low != null && c.interval_high != null) {
    const bounds = signedText(c.interval_low, 2) + " … " + signedText(c.interval_high, 2) + " " + boundUnit;
    if (c.interval_kind === "welch_ci95") interval = ", 95 % CI " + bounds;
    else if (c.interval_kind === "pairwise_range") interval = ", range " + bounds;
  }
  const hasPerLevel = c.base_lower_bound || c.treat_lower_bound;
  const baseBound = hasPerLevel ? (c.base_lower_bound ? "≥ " : "") : (c.lower_bound ? "≥ " : "");
  const treatBound = hasPerLevel ? (c.treat_lower_bound ? "≥ " : "") : (c.lower_bound ? "≥ " : "");
  return c.label + ": " + baseBound + fixedText(c.mean_base, 2) + " → " + treatBound + fixedText(c.mean_treat, 2) + " " + c.unit + delta + interval;
}

// How many confounders the verdict sentence names; its reasons list all.
// Rust twin: src/report/comparison/verdict.rs::NAMED_CONFOUNDERS
const NAMED_CONFOUNDERS = 2;

// Reading order of confounder sections, as `confounder_rank` gives it.
// Rust twin: src/report/comparison/verdict.rs::confounder_rank
function confounderRank(section) {
  const order = ["host", "resources", "config", "provenance", "evidence", "outcome"];
  const at = order.indexOf(section);
  return at < 0 ? order.length : at;
}

// Confounders in reading order; equal sections keep their order.
function sortConfounders(list) {
  return list.map((c, i) => [c, i])
    .sort((a, b) => (confounderRank(a[0].section) - confounderRank(b[0].section)) || (a[1] - b[1]))
    .map(p => p[0]);
}

// `a, b, c and 4 more`: at most three paths, then a count.
// Rust twin: src/report/comparison/verdict.rs::listed_paths
function listedPaths(paths) {
  if (paths.length <= 3) return joinAnd(paths);
  return paths.slice(0, 3).join(", ") + " and " + (paths.length - 3) + " more";
}

// Appends plain-language context about factor consequences and withheld
// sampling-sensitive metrics to an unconfounded verdict detail.
// Rust twin: src/report/comparison/verdict.rs::append_verdict_context
function appendVerdictContext(detail, consequenceLabels, samplingWarning) {
  let out = detail || "";
  if (consequenceLabels && consequenceLabels.length) {
    const listed = listedPaths(consequenceLabels);
    const verb = consequenceLabels.length === 1 ? "differs" : "differ";
    const sentence = "The " + listed + " " + verb + " as a result of this choice; no uncontrolled setting differs.";
    out = out ? (out + " " + sentence) : sentence;
  }
  if (samplingWarning != null) {
    const sentence = capitalizeFirst(samplingWarning) + " (GPU energy, idle GPU time and GPU utilization contrasts were withheld; wall time remains comparable).";
    out = out ? (out + " " + sentence) : sentence;
  }
  return out;
}

// The verdict of one selection. A difference is called significant only when
// the Welch 95 % interval of a verdict metric excludes zero and no other
// setting differs between the two levels; with too few runs in a level the
// sentence states the observed range and what to add.
// Rust twin: src/report/comparison/verdict.rs::build_verdict
function buildVerdict({
  model,
  runs,
  selection,
  groups,
  contrasts,
  confounders,
  confounderRows,
  consequenceLabels,
  tol
}) {
  const total = runs.length;
  const included = selection.filter(Boolean).length;
  const verdict = (id, status, headline, detail, reasons) => ({ id, status, headline, detail, reasons });
  const exclusionReasons = [];
  runs.forEach((r, idx) => {
    if (selection[idx]) return;
    const reasons = r.exclusion_reasons || [];
    exclusionReasons.push(r.job_id + ": " + (reasons.length ? reasons.join("; ") : "left out of this selection"));
  });
  if (included < 2) {
    return verdict("too_few_runs", "inconclusive",
      "Too few runs to compare: " + included + " of " + total + " " + (included === 1 ? "is" : "are") + " counted, and at least two are needed.",
      "", exclusionReasons);
  }
  if (model.selected_factor == null) {
    const candidates = model.candidate_factors || [];
    const rejected = model.rejected_factor || null;
    const listed = listedPaths(candidates);
    let detail;
    if (candidates.length === 0) {
      const redacted = model.has_redacted_snapshots === true;
      const scriptDiffers = model.script_sha256_differs === true;
      if (redacted && scriptDiffers) {
        detail = "Visible config settings match, but redacted export fields (environment, commands, scripts, volumes) were omitted and rendered script SHA-256 differs across runs — something outside visible settings changed (pass --factor script_sha256 to group by script).";
      } else if (redacted) {
        detail = "Visible config settings match, but redacted export fields (environment, commands, scripts, volumes) were omitted during export and may differ.";
      } else if (scriptDiffers) {
        detail = "Visible config and resource settings match, but rendered script SHA-256 differs across runs — something outside visible settings changed (pass --factor script_sha256 to group by script).";
      } else {
        detail = "No config or resource setting differs across the runs.";
      }
    } else if (candidates.length === 1) detail = "The one setting that differs is " + candidates[0] + ".";
    else if (rejected) detail = "The " + candidates.length + " settings that differ are " + listed + ".";
    else detail = candidates.length + " config/resource settings differ (" + listed + "); choose one with --factor to compare its levels.";
    return verdict("no_factor", "inconclusive",
      rejected
        ? "The runs are described but not compared: --factor " + rejected.path + " " + rejected.reason + "."
        : "No primary factor is selected, so the runs are described but not compared.",
      detail, []);
  }
  const factor = factorShortName(model.selected_factor);
  if (groups.included.filter(level => level.length).length < 2) {
    return verdict("single_level", "inconclusive",
      "Every counted run uses the same " + factor + ", so there is nothing to compare.", "", exclusionReasons);
  }
  const verdictMetrics = model.verdict_metrics || [];
  const primary = contrasts.filter(c => verdictMetrics.indexOf(c.metric) >= 0);
  if (!primary.length) {
    return verdict("no_metrics", "inconclusive",
      "Wall time, GPU energy and GPU utilization are missing for at least one " + factor + " level, so the levels cannot be compared.",
      "", []);
  }
  // One pair of levels decides the sentence: the first treatment level
  // against the baseline.
  const first = primary[0];
  const pair = primary.filter(c => c.treatment_level === first.treatment_level);
  const evidenceLines = pair.map(describeContrast);
  const needed = runsToAdd(first, factor);
  const basePos = groups.levels.indexOf(first.baseline_level);
  const treatPos = groups.levels.indexOf(first.treatment_level);

  if (first.confounded) {
    const pairPaths = new Set();
    if (basePos >= 0 && treatPos >= 0) {
      const baseIdx = metricContributorIndices(groups, runs, basePos, first.metric);
      const treatIdx = metricContributorIndices(groups, runs, treatPos, first.metric);
      for (const row of (confounderRows || [])) {
        if (rowConfoundsPair(row, baseIdx, treatIdx, runs, tol)) pairPaths.add(row.path);
      }
    }
    const between = sortConfounders(confounders.filter(c => pairPaths.has(c.path)));
    // A plain label reads with an article; a raw path does not.
    const shown = between.slice(0, NAMED_CONFOUNDERS);
    const named = shown.map(c => c.plain_label === c.path ? c.plain_label : "the " + c.plain_label);
    const plain = shown.map(c => c.plain_label);
    const unnamed = between.length - shown.length;
    const others = unnamed + " other recorded field" + (unnamed === 1 ? "" : "s");
    const namedText = unnamed === 0 ? joinAnd(named) : named.join(", ") + " and " + others;
    const plainText = unnamed === 0 ? joinAnd(plain) : plain.join(", ") + " and the " + others + " listed";
    const scope = first.interval_kind === "single_pair" ? "in this one pair of runs" : "in these runs";
    let detail = "To attribute it, compare runs that share the same " + plainText + ".";
    if (needed != null) detail += " For a 95 % CI, also add " + needed + ".";
    return verdict("confounded", "confounded",
      observedDifference(first, factor) + " " + scope + certaintyParenthesis(first) + ", but " + namedText
        + " also differ" + (between.length === 1 ? "s" : "") + " between the two groups, so the "
        + (differenceSize(first)[1] === 0 ? "result" : "difference") + " cannot be attributed to " + factor + " alone.",
      detail,
      between.map(c => c.plain_label + ": " + c.values_summary));
  }

  const pairSamplingWarn = (basePos >= 0 && treatPos >= 0)
    ? pairSamplingWarning({
      baseRuns: groups.included[basePos],
      treatRuns: groups.included[treatPos],
      baseLevel: first.baseline_level,
      treatLevel: first.treatment_level,
      selectedFactor: model.selected_factor,
      tol
    })
    : null;

  const significant = pair.filter(c => !c.confounded && excludesZero(c));
  if (significant.length) {
    const lead = significant[0];
    const size = differenceSize(lead);
    const actualDir = size[1] !== 0 ? size[1] : (lead.mean_treat < lead.mean_base ? -1 : 1);
    const shownSize = size[1] === 0
      ? (lead.unit === "%" ? "< 0.1 percentage points" : (lead.delta_pct != null ? "< 0.1 %" : ("< 0.01 " + lead.unit)))
      : size[0];
    const others = significant.slice(1).map(c => c.lower_bound ? ("observed " + c.prose_label + " (lower-bound telemetry)") : c.prose_label);
    const ciUnclear = pair.filter(c => !c.confounded && !excludesZero(c) && c.interval_kind === "welch_ci95").map(c => c.prose_label);
    const underpowered = pair.filter(c => !c.confounded && c.interval_kind !== "welch_ci95").map(c => c.prose_label);
    const confoundedOthers = pair.filter(c => c.confounded).map(c => c.prose_label);
    const parts = [];
    const leadIn = items => parts.length ? joinAnd(items) : capitalizeFirst(joinAnd(items));
    if (others.length) parts.push(capitalizeFirst(joinAnd(others)) + " also differ" + (others.length === 1 ? "s" : ""));
    if (ciUnclear.length) {
      parts.push(leadIn(ciUnclear)
        + " show" + (ciUnclear.length === 1 ? "s" : "") + " no clear difference ("
        + (ciUnclear.length === 1 ? "its" : "their") + " 95 % CI includes zero)");
    }
    if (underpowered.length) {
      parts.push(leadIn(underpowered) + " ha" + (underpowered.length === 1 ? "s" : "ve") + " too few runs for a 95 % CI");
    }
    if (confoundedOthers.length) {
      parts.push(leadIn(confoundedOthers) + " " + (confoundedOthers.length === 1 ? "is" : "are") + " confounded by another differing setting");
    }
    const baseDetail = parts.length ? parts.join("; ") + "." : "The 95 % Welch interval of the difference excludes zero.";
    const detail = appendVerdictContext(baseDetail, consequenceLabels, pairSamplingWarn);
    const headline = lead.lower_bound
      ? ("Observed " + lead.prose_label + " is " + shownSize + " " + (actualDir < 0 ? "lower" : "higher")
        + " with " + factor + "=" + lead.treatment_level + " than with " + factor + "=" + lead.baseline_level
        + certaintyParenthesis(lead) + "; lower-bound telemetry, so total " + lead.prose_label + " cannot be ordered.")
      : (factor + "=" + lead.treatment_level + " " + (actualDir < 0 ? "lowers" : "raises") + " " + lead.prose_label
        + " by " + shownSize + " compared with " + factor + "=" + lead.baseline_level + certaintyParenthesis(lead) + ".");
    return verdict("significant", "significant", headline, detail, evidenceLines);
  }
  const ciMetrics = pair.filter(c => !c.confounded && c.interval_kind === "welch_ci95");
  if (first.interval_kind === "welch_ci95" && ciMetrics.length) {
    const labels = ciMetrics.map(c => c.prose_label);
    const underpowered = pair.filter(c => !c.confounded && c.interval_kind !== "welch_ci95");
    const confoundedOthers = pair.filter(c => c.confounded).map(c => c.prose_label);
    const parts = [];
    if (underpowered.length) {
      const names = underpowered.map(c => c.prose_label);
      const add = runsToAdd(underpowered[0], factor);
      parts.push(capitalizeFirst(joinAnd(names)) + " ha" + (names.length === 1 ? "s" : "ve")
        + " too few runs for a 95 % CI" + (add != null ? (": add " + add) : ""));
    }
    if (confoundedOthers.length) {
      parts.push((parts.length ? joinAnd(confoundedOthers) : capitalizeFirst(joinAnd(confoundedOthers)))
        + " " + (confoundedOthers.length === 1 ? "is" : "are") + " confounded by another differing setting");
    }
    const baseDetail = parts.length ? parts.join("; ") + "." : "";
    const detail = appendVerdictContext(baseDetail, consequenceLabels, pairSamplingWarn);
    return verdict("no_difference", "no_difference",
      "No clear difference between " + factor + "=" + first.treatment_level + " and " + factor + "=" + first.baseline_level
        + ": the 95 % Welch interval" + (labels.length === 1 ? "" : "s") + " for " + joinAnd(labels)
        + " include" + (labels.length === 1 ? "s" : "") + " zero (" + runsPhrase(first) + ").",
      detail, evidenceLines);
  }
  if (first.interval_kind === "single_pair") {
    const baseDetail = needed != null
      ? ("One run per level shows a difference, not how certain it is: add " + needed + " for a 95 % CI.")
      : "One run per level shows a difference, not how certain it is.";
    const detail = appendVerdictContext(baseDetail, consequenceLabels, pairSamplingWarn);
    return verdict("single_pair", "inconclusive",
      observedDifference(first, factor) + " in this one pair of runs.",
      detail, evidenceLines);
  }
  const baseDetail = needed != null ? ("Too few runs for a 95 % CI: add " + needed + ".") : "Too few runs for a 95 % CI.";
  const detail = appendVerdictContext(baseDetail, consequenceLabels, pairSamplingWarn);
  return verdict("range_only", "inconclusive",
    observedDifference(first, factor) + " in these runs" + certaintyParenthesis(first) + ".",
    detail, evidenceLines);
}

// Summary of one metric over the counted runs of one group: a 95 %
// Student's-t interval from three runs on, the range for two, the value for
// one; an integrated total is not comparable between runs whose sampling
// interval or telemetry uptime differs beyond the tolerance or is unknown.
// Rust twin: src/report/comparison/stats.rs::compute_metric_aggregate
function computeMetricAggregate(spec, groupLabel, included, totalCount, tol) {
  const contributors = included.filter(r => r[spec.metric] != null && isFinite(r[spec.metric]));
  const k = contributors.length;
  const lowerBound = anyLowerBound(spec, contributors);
  const shape = parts => {
    const out = {
      metric: spec.metric,
      unit: spec.unit,
      group_label: groupLabel,
      included_count: k,
      total_count: totalCount,
      comparable: parts.comparable !== false
    };
    for (const key of ["not_comparable_reason", "mean", "std_dev", "ci95_half_width", "min", "max"]) {
      if (parts[key] != null) out[key] = parts[key];
    }
    out.summary_kind = parts.summary_kind || "individual_only";
    out.lower_bound = lowerBound;
    return out;
  };
  if (spec.sampling_sensitive) {
    const reason = samplingIntervalComparable(contributors, tol);
    if (reason != null) {
      return shape({
        comparable: false,
        not_comparable_reason: reason,
        summary_kind: "not_comparable"
      });
    }
  }
  if (spec.uptime_sensitive) {
    const reason = uptimeComparableReason(contributors, tol);
    if (reason != null) {
      return shape({
        comparable: false,
        not_comparable_reason: reason,
        summary_kind: "not_comparable"
      });
    }
  }
  if (k === 0) return shape({});
  const numbers = contributors.map(r => r[spec.metric]);
  let sum = 0;
  for (const v of numbers) sum += v;
  const mean = sum / k;
  const range = minMax(numbers);
  const described = { mean: round2(mean), min: round2(range[0]), max: round2(range[1]) };
  if (k === 1) return shape(described);
  if (k < tol.min_runs_per_level_for_ci) {
    described.summary_kind = "range_only";
    return shape(described);
  }
  let squares = 0;
  for (const v of numbers) squares += (v - mean) * (v - mean);
  const stdDev = Math.sqrt(squares / (k - 1));
  described.std_dev = round4(stdDev);
  described.ci95_half_width = round4(studentT975(k - 1) * stdDev / Math.sqrt(k));
  described.summary_kind = "ci95";
  return shape(described);
}

// Dynamic statistics bar legend computed from actual counted group sizes.
// Rust twin: src/report/comparison/stats.rs::build_ci_legend
function buildCiLegend(aggregates, hasFactor, tol) {
  const minForCi = tol.min_runs_per_level_for_ci || 3;
  const prefix = hasFactor ? "factor=" : "all included runs";
  const matchesScope = label => hasFactor ? label.startsWith(prefix) : (label === prefix);
  let counts = (aggregates || [])
    .filter(a => a.metric === "wall_seconds" && matchesScope(a.group_label) && a.included_count > 0)
    .map(a => a.included_count);
  if (!counts.length) {
    const byGroup = new Map();
    for (const a of (aggregates || [])) {
      if (matchesScope(a.group_label) && a.included_count > 0) {
        byGroup.set(a.group_label, Math.max(byGroup.get(a.group_label) || 0, a.included_count));
      }
    }
    counts = Array.from(byGroup.values());
  }
  const scope = hasFactor ? " per group" : "";
  if (!counts.length) {
    return "no counted runs (need " + minForCi + " runs" + scope + " for 95 % CI)";
  }
  const minN = Math.min.apply(null, counts);
  const maxN = Math.max.apply(null, counts);
  if (maxN <= 1) {
    return "1 run" + scope + " (no interval; need " + minForCi + " for 95 % CI)";
  }
  if (minN >= minForCi) {
    return minN === maxN
      ? ("bar: 95 % CI (" + minN + " runs" + scope + ")")
      : ("bar: 95 % CI (" + minN + "–" + maxN + " runs" + scope + ")");
  }
  if (maxN < minForCi) {
    return minN === maxN
      ? ("bar: observed range (" + minN + " runs" + scope + "; need " + minForCi + " for 95 % CI)")
      : ("bar: observed range where n = 2 (" + minN + "–" + maxN + " runs" + scope + "; need " + minForCi + " for 95 % CI)");
  }
  return "bar: 95 % CI where n ≥ " + minForCi + ", range where n = 2 (" + minN + "–" + maxN + " runs" + scope + ")";
}

// Aggregates of every compared metric over all counted runs and per factor level.
// Rust twin: src/report/comparison/stats.rs::build_aggregates
function buildAggregates(specs, runs, selection, tol) {
  const included = runs.filter((_, idx) => selection[idx]);
  const out = [];
  for (const spec of specs) out.push(computeMetricAggregate(spec, "all included runs", included, runs.length, tol));
  const groups = factorGroups(runs, selection);
  groups.levels.forEach((level, pos) => {
    const levelTotal = runs.filter(r => r.factor_value === level).length;
    for (const spec of specs) out.push(computeMetricAggregate(spec, "factor=" + level, groups.included[pos], levelTotal, tol));
  });
  return out;
}

// Everything the report states that depends on which runs are counted:
// `selection` holds one flag per entry of `model.run_inclusions`. With
// `treatment`, the verdict is about that level against the reference instead
// of the first level after it; every contrast is returned either way.
// Rust twin: src/report/comparison/experiments.rs::analyze_selection
function analyzeComparison(model, selection, treatment) {
  const runs = model.run_inclusions || [];
  const tol = model.tolerances || {};
  const specs = model.metric_specs || [];
  const selected = runs.map((_, idx) => selection[idx] === true);
  const selectedFactor = model.selected_factor == null ? null : model.selected_factor;
  const countedRuns = runs.filter((_, idx) => selected[idx]);
  const countedEvidence = countedRuns.map(r => r.evidence || {});
  const factorRows = (model.factor_rows || []).map(row => {
    let role = fixedRowRole(row, selectedFactor);
    if (!role) {
      role = measurementWithinTolerance(row.path, countedEvidence, tol)
        ? ["measurement_quality", "within measurement tolerance"]
        : ["uncontrolled_confounder", "measurement quality differs beyond tolerance"];
    }
    const difference = rowDifference(row.values, selected);
    return {
      section: row.section,
      path: row.path,
      label: row.label,
      values: row.values,
      role: role[0],
      note: role[1],
      differs_among_included: difference[0],
      differs_only_via_excluded: difference[1]
    };
  });
  const confounderRows = factorRows.filter(r => r.role === "uncontrolled_confounder" && r.differs_among_included);
  const factorConsequenceLabels = [];
  for (const row of factorRows) {
    if (row.role === "expected_variation"
      && row.differs_among_included
      && row.note != null
      && row.note.startsWith("follows from")
      && factorConsequenceLabels.indexOf(row.label) < 0) {
      factorConsequenceLabels.push(row.label);
    }
  }
  const groups = factorGroups(runs, selected);
  const countedGpuRuns = countedRuns.filter(hasSamplingSensitiveGpuMetric);
  let samplingIntervalWarning = countedGpuRuns.length
    ? samplingIntervalComparable(countedGpuRuns, tol)
    : null;
  if (samplingIntervalWarning == null && countedGpuRuns.length && isSamplingIntervalFactor(selectedFactor)) {
    const activeGpuLevels = groups.levels.filter((_, pos) =>
      groups.included[pos].some(hasSamplingSensitiveGpuMetric)
    );
    if (activeGpuLevels.length >= 2) {
      samplingIntervalWarning = "measured with different sampling (" + activeGpuLevels.join(" vs ") + "): energy and idle time are not comparable";
    }
  }
  const confounders = confounderRows.map(row => ({
    section: row.section,
    path: row.path,
    plain_label: row.label,
    values_summary: summarizeIncludedValues(row.values, runs, selected),
    differs_between_groups: rowMixDiffersBetweenAnyLevels(groups, row.values)
  }));
  const contrasts = buildContrasts({ specs, runs, groups, confounderRows, selectedFactor, tol });
  const aggregates = buildAggregates(specs, runs, selected, tol);
  return {
    factor_rows: factorRows,
    confounders: confounders,
    contrasts: contrasts,
    aggregates: aggregates,
    verdict: buildVerdict({
      model,
      runs,
      selection: selected,
      groups,
      contrasts: treatment == null ? contrasts : contrasts.filter(c => c.treatment_level === treatment),
      confounders,
      confounderRows,
      consequenceLabels: factorConsequenceLabels,
      tol
    }),
    sampling_interval_warning: samplingIntervalWarning,
    ci_legend: buildCiLegend(aggregates, selectedFactor != null, tol),
    confounder_count: confounderRows.length,
    identical_field_count: factorRows.filter(r => !r.differs_among_included && !r.differs_only_via_excluded).length,
    excluded_only_field_count: factorRows.filter(r => r.differs_only_via_excluded).length,
    measurement_tolerance_count: factorRows.filter(r => r.role === "measurement_quality" && r.differs_among_included).length
  };
}

// A value with its keys sorted and its absent (null) entries dropped, so two
// analyses compare whatever order their fields were written in.
function canonicalValue(value) {
  if (Array.isArray(value)) return value.map(canonicalValue);
  if (value && typeof value === "object") {
    const out = {};
    for (const key of Object.keys(value).sort()) {
      if (value[key] != null) out[key] = canonicalValue(value[key]);
    }
    return out;
  }
  return value;
}

// Names of the parts in which two analyses of the same selection differ.
function analysisDifferences(a, b) {
  const text = value => JSON.stringify(canonicalValue(value));
  const rowFlags = rows => (rows || []).map(r => [r.path, r.role, r.note, r.differs_among_included, r.differs_only_via_excluded]);
  const counts = x => [x.confounder_count, x.identical_field_count, x.excluded_only_field_count, x.measurement_tolerance_count];
  const parts = [
    ["verdict", x => x.verdict],
    ["contrasts", x => x.contrasts],
    ["confounders", x => x.confounders],
    ["aggregates", x => x.aggregates],
    ["sampling warning", x => x.sampling_interval_warning == null ? null : x.sampling_interval_warning],
    ["ci legend", x => x.ci_legend],
    ["matrix roles", x => rowFlags(x.factor_rows)],
    ["counts", counts]
  ];
  return parts.filter(part => text(part[1](a)) !== text(part[1](b))).map(part => part[0]);
}

// When the overlay's t = 0 falls for one run: the start of a main-track
// declared phase, the moment its last service reported ready, or the start of
// the job. Returns null when the run lacks the selected anchor.
// Rust twin: src/report/comparison/overlay.rs::resolve_anchor_unix
function resolveAnchorUnix(run, anchor) {
  if (anchor === "job_start") return run.t0_unix;
  if (anchor.indexOf("phase:") === 0) {
    const name = anchor.slice(6);
    const band = (run.phase_bands || []).find(b => b.track === "main" && b.name === name);
    return band ? band.start_unix : null;
  }
  if (anchor === "all_services_ready") {
    // A run in which a service with a readiness probe never reported ready
    // has no such moment.
    let ready = null;
    for (const lane of (run.service_lanes || [])) {
      if (lane.readiness_probe === true && lane.ready_rel_s == null) return null;
      if (lane.ready_rel_s != null) ready = ready == null ? lane.ready_rel_s : Math.max(ready, lane.ready_rel_s);
    }
    return ready != null ? (run.t0_unix + Math.max(0, Math.trunc(ready))) : null;
  }
  return null;
}

// Sideways offsets that keep dots of diameter `dot` at the given positions
// from covering each other: each dot takes the free place nearest the middle,
// and where `maxOffset` leaves none, the place with the most room.
// Rust twin: src/report/svg/level_panels.rs::beeswarm_offsets
function beeswarmOffsets(positions, dot, maxOffset) {
  const order = positions.map((_, i) => i).sort((a, b) => (positions[a] - positions[b]) || (a - b));
  const step = dot / 2;
  const steps = Math.max(0, Math.floor(maxOffset / step));
  const offsets = positions.map(() => 0);
  order.forEach((idx, rank) => {
    let bestRoom = -Infinity, best = 0;
    search: for (let k = 0; k <= steps; k++) {
      for (const candidate of [k * step, -k * step]) {
        let room = Infinity;
        for (let i = 0; i < rank; i++) {
          const other = order[i];
          room = Math.min(room, Math.hypot(positions[idx] - positions[other], candidate - offsets[other]));
        }
        if (room > bestRoom + 1e-9) {
          bestRoom = room;
          best = candidate;
        }
        if (room >= dot - 1e-9) break search;
      }
    }
    offsets[idx] = best;
  });
  return offsets;
}

// Element-wise mean of several traces, only where every trace has a value,
// as `mean_trace` computes it: "mean of 3 runs" is three runs wherever drawn.
// Rust twin: src/report/comparison/overlay.rs::mean_trace
function meanTrace(traces, len) {
  const out = [];
  for (let i = 0; i < len; i++) {
    let sum = 0, n = 0;
    for (const trace of traces) {
      const v = trace[i];
      if (v == null) { n = 0; break; }
      sum += v; n++;
    }
    out.push(n ? round2(sum / n) : null);
  }
  return out;
}

// Notes for runs whose traces of one metric are identical, whose lines would
// otherwise hide each other.
// Rust twin: src/report/comparison/overlay.rs::overlap_notes
function overlapNotes(aligned) {
  const same = (a, b) => a.length === b.length && a.every((v, i) => v === b[i]);
  const notes = [];
  for (const [metric, label] of [["gpu_util_pct", "GPU %"], ["gpu_power_w", "Power W"], ["vram_used_gib", "VRAM GiB"]]) {
    const clusters = [];
    for (const run of aligned) {
      const trace = run[metric];
      if (trace.filter(v => v != null).length < 2) continue;
      const found = clusters.find(c => same(c.trace, trace));
      if (found) found.ids.push(run.job_id);
      else clusters.push({ trace: trace, ids: [run.job_id] });
    }
    for (const cluster of clusters) {
      const ids = cluster.ids;
      if (ids.length < 2) continue;
      const listed = ids.length === 2 ? ids[0] + " and " + ids[1] : ids.slice(0, -1).join(", ") + ", and " + ids[ids.length - 1];
      notes.push({ metric: metric, text: "Runs " + listed + " have identical " + label + " traces; their lines overlap." });
    }
  }
  return notes;
}

// The overlay of every run's telemetry with t = 0 at `anchor`: runs lacking the
// anchor are excluded and listed in `missing_anchor_job_ids`. The grid spans
// the full duration (spreading beyond 4,000 intervals) while keeping nearest-
// sample gap tolerance tied to measurement cadence.
// Rust twin: src/report/comparison/overlay.rs::build_phase_aligned_overlay
function alignOverlay(model, anchor, selection) {
  const runs = model.runs || [];
  const inclusions = model.run_inclusions || [];
  const base = model.overlay || {};
  const cadence = Math.max(1, base.sampler_interval_seconds || base.resample_interval_seconds || 5);
  const anchors = runs.map(r => resolveAnchorUnix(r, anchor));
  const missingAnchorJobIds = [];
  let maxSpan = 0;
  runs.forEach((r, idx) => {
    if (anchors[idx] == null) {
      missingAnchorJobIds.push(r.job_id);
    } else {
      maxSpan = Math.max(maxSpan, Math.max(0, r.t_end_unix - anchors[idx]));
    }
  });
  const gridStep = maxSpan > 4000 * cadence ? Math.ceil(maxSpan / 4000) : cadence;
  const steps = Math.floor(maxSpan / gridStep);
  const points = new Set([maxSpan]);
  for (let i = 0; i <= steps; i++) points.add(i * gridStep);
  // Keep breaks that a long run's regular grid would otherwise skip.
  runs.forEach((run, idx) => {
    if (anchors[idx] == null) return;
    const windows = run.coverage_windows || [];
    const windowStarts = windows.map(w => w.start_unix);
    let bestCov = 0;
    for (const w of windows) {
      if (w.observed_fraction > bestCov) bestCov = w.observed_fraction;
    }
    let inPartial = false;
    for (const t of run.ticks || []) {
      const gap = t.gpu_util_mean_pct == null && t.gpu_util_min_pct == null && t.gpu_util_max_pct == null
        && t.vram_used_mib == null && t.gpu_power_total_w == null && t.cpu_util_mean_pct == null;
      let partial;
      if (t.bucket) {
        partial = !!t.bucket.partial_coverage;
      } else {
        const w = windows[firstGreater(windowStarts, t.ts_unix) - 1];
        partial = !!(w && t.ts_unix <= w.end_unix && w.observed_fraction > 0 && w.observed_fraction < bestCov);
      }
      const rel = t.ts_unix - anchors[idx];
      if ((gap || (partial && !inPartial)) && rel >= 0 && rel <= maxSpan) points.add(rel);
      inPartial = partial;
    }
    let inOutage = false;
    for (const w of windows) {
      const missing = w.collector === "gpu" && w.observed_fraction <= 0;
      const rel = w.start_unix - anchors[idx];
      if (missing && !inOutage && rel >= 0 && rel <= maxSpan) points.add(rel);
      inOutage = missing;
    }
  });
  const grid = Array.from(points).sort((a, b) => a - b);
  const alignedEntries = [];
  runs.forEach((run, idx) => {
    const anchorUnix = anchors[idx];
    if (anchorUnix == null) return;
    // Rust supplies disjoint, ordered intervals. Measure distance from the
    // closest interval boundary, not the midpoint chosen for display.
    const ticks = run.ticks || [];
    const starts = ticks.map(t => t.bucket ? t.bucket.start_unix : t.ts_unix);
    const tolerance = run.interval_seconds || cadence;
    const windows = run.coverage_windows || [];
    const windowStarts = windows.map(w => w.start_unix);
    const nearest = target => {
      // Nothing is carried past the end of the run.
      if (target > run.t_end_unix) return null;
      const w = windows[firstGreater(windowStarts, target) - 1];
      if (w && w.collector === "gpu" && w.observed_fraction <= 0 && target < w.end_unix) return null;
      const after = firstGreater(starts, target);
      const before = ticks[after - 1];
      const end = before && (before.bucket ? before.bucket.end_unix : before.ts_unix);
      const dBefore = before ? Math.max(0, target - end) : Infinity;
      const dAfter = after < starts.length ? starts[after] - target : Infinity;
      if (Math.min(dBefore, dAfter) > tolerance) return null;
      return dBefore <= dAfter ? before : ticks[after];
    };
    const util = [], power = [], vram = [];
    for (const rel of grid) {
      const tick = nearest(anchorUnix + rel);
      util.push(tick && tick.gpu_util_mean_pct != null ? tick.gpu_util_mean_pct : null);
      power.push(tick && tick.gpu_power_total_w != null ? tick.gpu_power_total_w : null);
      vram.push(tick && tick.vram_used_mib != null ? round2(tick.vram_used_mib / 1024) : null);
    }
    const inc = inclusions[idx] || {};
    alignedEntries.push({
      origIdx: idx,
      aligned: {
        job_id: run.job_id,
        included_by_default: inc.included_by_default === true,
        factor_value: inc.factor_value == null ? null : inc.factor_value,
        anchor_unix: anchorUnix,
        gpu_util_pct: util,
        gpu_power_w: power,
        vram_used_gib: vram
      }
    });
  });
  const aligned = alignedEntries.map(e => e.aligned);
  const levels = base.factor_levels || [];
  const groupMeans = [];
  levels.forEach((level, seriesIndex) => {
    const members = alignedEntries
      .filter(e => selection[e.origIdx] === true && e.aligned.factor_value === level)
      .map(e => e.aligned);
    if (!members.length) return;
    groupMeans.push({
      factor_level: level,
      series_index: seriesIndex,
      gpu_util_pct: meanTrace(members.map(r => r.gpu_util_pct), grid.length),
      gpu_power_w: meanTrace(members.map(r => r.gpu_power_w), grid.length),
      vram_used_gib: meanTrace(members.map(r => r.vram_used_gib), grid.length)
    });
  });
  const result = {
    anchor_label: anchor,
    available_anchors: base.available_anchors || [],
    sampler_interval_seconds: cadence,
    resample_interval_seconds: gridStep,
    grid_rel_s: grid,
    factor_levels: levels,
    runs: aligned,
    group_means: groupMeans,
    overlap_notes: overlapNotes(aligned)
  };
  if (missingAnchorJobIds.length) result.missing_anchor_job_ids = missingAnchorJobIds;
  return result;
}

// Per-phase duration and comparable GPU energy deltas across shared main-track
// phases (excluding `queue`) for each compared pair of factor levels or pair
// of counted runs.
// Rust twin: src/report/comparison/stats.rs::build_phase_deltas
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
        && samplingIntervalComparable(combinedPresent, tol) == null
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

if (typeof globalThis !== "undefined") {
  globalThis.__hpcVerifySingleRun = verifySingleRun;
  globalThis.__hpcIntegrateRun = integrateRun;
  globalThis.__hpcDecodeIntegratorInput = decodeIntegratorInput;
  globalThis.__hpcFormatGpuTime = fmtGpuTime;
  globalThis.__hpcAnalyzeComparison = analyzeComparison;
  globalThis.__hpcAlignOverlay = alignOverlay;
  globalThis.__hpcAnalysisDifferences = analysisDifferences;
  globalThis.__hpcStudentT975 = studentT975;
  globalThis.__hpcFormatDuration = fmtDur;
  globalThis.__hpcBeeswarmOffsets = beeswarmOffsets;
  globalThis.__hpcComputePhaseDeltas = computePhaseDeltas;
  globalThis.__hpcTileSamplingWithheldReason = tileSamplingWithheldReason;
}
