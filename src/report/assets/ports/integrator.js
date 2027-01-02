// Single-run telemetry integrator and browser-vs-Rust self-verification ports.
// Pure JavaScript (no DOM/browser globals); runs in the report IIFE after `ports/format.js`.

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
