// Multi-run comparison Welch confidence intervals, effect sizes, verdicts, and aggregates.
// Pure JavaScript (no DOM/browser globals); runs after `ports/comparison_factors.js`.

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
