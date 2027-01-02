// Multi-run comparison factor grouping, tolerance checks, and confounder classification ports.
// Pure JavaScript (no DOM/browser globals); runs after `ports/integrator.js`.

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
