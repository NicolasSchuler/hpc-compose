// Multi-run comparison constants, state factory, header, verdict, selection
// bar, KPI delta tiles, level table, and per-phase breakdown.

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

// charts colour by group and draw compact strips.
// Rust twin: src/report/comparison/model.rs::CROWDED_RUN_COUNT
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

function fillSubtitle(model, mounts) {
  const sub = mounts ? mounts.subtitle : document.getElementById("hpc-subtitle");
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

function fillModePill(model, mounts) {
  const modeHost = mounts ? mounts.modePill : document.getElementById("hpc-mode-pill");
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


function createComparisonState(model, view, mounts, controller) {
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
  const selection = defaultSelection.slice();
  const cmp = {
    model,
    view,
    mounts,
    controller,
    runs,
    total,
    ov,
    levels,
    factor,
    factorName,
    specs,
    verdictMetrics,
    defaultSelection,
    defaultAnalysis,
    selection,
    analysis: defaultAnalysis,
    pairChoice: null,
    pinnedGroup: null,
    anchor: ov.anchor_label,
    overlay: ov,
    overlayMetric: OVERLAY_METRICS[0],
    runCard: null,
    checkboxes: [],
    phaseCard: null,
    levelColumn: null,
    runNote: () => "",
    matrixHead: () => {},
    matrixRow: () => el("tr"),
    fadeOtherGroups: () => {},
    overlayHighlightChanged: () => {},
    rebuildRecreate: () => {},
    updateFigureScope: () => {},
    refresh: () => {},
    refreshPair: () => {}
  };
  const isDefaultSelection = () => cmp.selection.every((v, i) => v === defaultSelection[i]);
  const countedNow = () => cmp.selection.filter(Boolean).length;
  const countedDefault = defaultSelection.filter(Boolean).length;
  const levelLabel = lv => factorName + "=" + lv;
  const compactFactorLabels = levels.some(lv => levelLabel(lv).length > 16);
  const shortLevelLabel = lv => compactFactorLabels ? String(lv) : levelLabel(lv);
  const defaultGroups = factorGroups(runs, defaultSelection);
  const defaultReference = defaultGroups.baseline == null ? null : defaultGroups.levels[defaultGroups.baseline];
  // The level compared with the reference in the verdict and the tiles;
  // null is the first level after the reference, the one hpc-compose states.

  // The reference level, the levels compared with it (in reading order) and
  // the one shown.
  function shownPair() {
    const primary = (cmp.analysis.contrasts || []).filter(c => verdictMetrics.indexOf(c.metric) >= 0);
    const treatments = [];
    for (const c of primary) if (treatments.indexOf(c.treatment_level) < 0) treatments.push(c.treatment_level);
    const treatment = cmp.pairChoice != null && treatments.indexOf(cmp.pairChoice) >= 0 ? cmp.pairChoice : (treatments.length ? treatments[0] : null);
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
    return pair.isDefault ? cmp.analysis.verdict : analyzeComparison(model, cmp.selection, pair.treatment).verdict;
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
  return Object.assign(cmp, {
    isDefaultSelection,
    countedNow,
    countedDefault,
    levelLabel,
    compactFactorLabels,
    shortLevelLabel,
    defaultGroups,
    defaultReference,
    shownPair,
    shownVerdict,
    crowded,
    grouping,
    colorLevels,
    colorLevelOf,
    colorLevelLabel,
    colorLevelTitle,
    groupedRuns,
    groupedModel,
    display,
    metricText,
    withoutUnit,
    rawNumber,
    totalCell
  });
}

function mountComparisonSummaryViews(cmp) {
  const {
    model, mounts, runs, total, factor, factorName, specs, verdictMetrics,
    defaultSelection, defaultAnalysis, selection, isDefaultSelection,
    countedNow, countedDefault, levelLabel, shortLevelLabel, defaultReference,
    shownPair, shownVerdict, display, metricText
  } = cmp;
  // Header: what was run, when, and which jobs.
  const glyphEl = mounts.attnGlyph;
  fillModePill(model, mounts);
  const verBadge = mounts.verifyBadge;
  if (verBadge) {
    const diffs = analysisDifferences(defaultAnalysis, analyzeComparison(model, defaultSelection));
    if (diffs.length) {
      verBadge.appendChild(el("span", "pill pill-err", "✗ browser ≠ Rust cmp.analysis: " + diffs.join(", ")));
    } else {
      const ok = el("span", "pill pill-ok", "✓ Same result recomputed in the browser");
      ok.title = "Checks the arithmetic, not the accuracy of the sensor or sampling. For the default set of " + countedDefault + " runs, this page recomputed the verdict, every interval and effect size, the confounders and the role of every matrix row from the per-run values, and all of it equals what hpc-compose computed. Another selection or level pair is computed by this page alone.";
      verBadge.appendChild(ok);
    }
  }
  fillSubtitle(model, mounts);

  // Verdict: the one sentence, and what it rests on when that is not a tile below.
  const verdictHost = mounts.verdict;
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
    fillVerdict(verdictHost, {
      tone: tone[0],
      glyph: tone[1],
      headline: v.headline,
      detail: v.detail,
      reasons: lists && !folded && !longList ? reasons : []
    });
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
    for (const c of (cmp.analysis.confounders || [])) kindOf.set(c.plain_label + ": " + c.values_summary, c.section);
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
      if (cmp.runCard) {
        cmp.runCard.scrollIntoView({ block: "start" });
        focusFromAction(cmp.runCard, e);
      }
    });
    bar.appendChild(jump);
    const compared = ["significant", "no_difference", "range_only", "single_pair"].indexOf(cmp.analysis.verdict.id) >= 0;
    if (compared && cmp.analysis.confounder_count === 0) {
      const clean = el("span", "pill pill-ok", "✓ no uncontrolled differences");
      clean.title = "Besides " + factorName + ", no recorded setting differs between the counted runs beyond what is expected to vary or within measurement tolerance.";
      bar.appendChild(clean);
    }
    if (model.non_comparable_warning) {
      const nc = el("span", "pill pill-warn", "▲ " + capitalizeFirst(model.non_comparable_warning));
      nc.title = "Runs come from different projects, specs, or service sets; differences may reflect different workloads rather than a controlled sweep.";
      bar.appendChild(nc);
    }
    if (cmp.analysis.sampling_interval_warning) {
      const sw = el("span", "pill pill-warn", "▲ " + capitalizeFirst(cmp.analysis.sampling_interval_warning));
      sw.title = "GPU energy, idle GPU time and GPU utilization are withheld when sampling intervals differ or a run has too few samples; wall time remains comparable.";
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
        for (let i = 0; i < defaultSelection.length; i++) cmp.selection[i] = defaultSelection[i];
        cmp.checkboxes.forEach((cb, idx) => { cb.checked = cmp.selection[idx]; });
        cmp.refresh();
        focusFromAction(bar, e);
      });
      explore.appendChild(reset);
      bar.appendChild(explore);
    }
  }

  // Tiles: one level against the reference, one metric each. The bar above
  // them names the pair, and with three levels or more chooses it.
  const kpiHost = mounts.kpiStrip;
  if (kpiHost) kpiHost.classList.add("delta-strip");
  const pairBar = el("div", "pair-bar");
  pairBar.setAttribute("aria-label", "Levels compared");
  const tileNote = el("p", "strip-note");
  if (kpiHost && kpiHost.parentNode) {
    kpiHost.parentNode.insertBefore(pairBar, kpiHost);
    kpiHost.parentNode.insertBefore(tileNote, kpiHost.nextSibling);
  }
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
        cmp.pairChoice = pick.value === pair.treatments[0] ? null : pick.value;
        cmp.refreshPair();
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
    if (!kpiHost) return;
    kpiHost.textContent = "";
    tileNote.textContent = "";
    const contrasts = cmp.analysis.contrasts || [];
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
        const withheldReason = tileSamplingWithheldReason({
          spec,
          runs,
          selection,
          baselineLevel: lead.baseline_level,
          treatmentLevel: lead.treatment_level,
          selectedFactor: model.selected_factor,
          tol: model.tolerances || {}
        });
        if (withheldReason != null) {
          const tooFew = withheldReason.indexOf("too few telemetry samples") >= 0;
          statLine.textContent = tooFew ? "withheld: too few telemetry samples" : "withheld: different sampling intervals";
          statLine.title = capitalizeFirst(withheldReason);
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
        // Hide Hedges' g below n = 3 per group.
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

  const main = mounts.main;

  // Every level against the reference, when there are more than two levels:
  // the differences side by side, in the order of the levels, not ranked.
  const levelsCard = el("section", "card hidden");
  levelsCard.setAttribute("aria-label", "Every level against the reference");
  if (main) main.appendChild(levelsCard);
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
    const contrasts = cmp.analysis.contrasts || [];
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
  // `--by-phase` was passed, and available whenever phase deltas were computed.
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
    const phaseMatrixRows = (cmp.analysis.factor_rows || []).filter(r => r.section === "phases");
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
      cmp.matrixHead(tbl, false);
      const tbody = el("tbody");
      for (const row of phaseMatrixRows) tbody.appendChild(cmp.matrixRow(row, false));
      tbl.appendChild(tbody);
      const scroller = el("div", "matrix-scroll");
      scroller.appendChild(tbl);
      phaseBody.appendChild(scroller);
    } else if (byPhaseFocus) {
      phaseBody.appendChild(el("p", "quick-note", "No comparable per-phase records were found across the counted runs."));
    }
  }
  if (byPhaseFocus && main) main.appendChild(phaseCard);
  cmp.byPhaseFocus = byPhaseFocus;
  cmp.phaseCard = phaseCard;
  cmp.renderVerdict = renderVerdict;
  cmp.renderSelectionBar = renderSelectionBar;
  cmp.renderPairBar = renderPairBar;
  cmp.renderTiles = renderTiles;
  cmp.rebuildLevels = rebuildLevels;
  cmp.currentPhaseAnalysis = currentPhaseAnalysis;
  cmp.rebuildPhases = rebuildPhases;
}
