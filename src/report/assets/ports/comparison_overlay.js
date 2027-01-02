// Multi-run comparison selection analysis, overlay alignment, phase deltas, and test hooks.
// Pure JavaScript (no DOM/browser globals); runs after `ports/comparison_stats.js`.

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
