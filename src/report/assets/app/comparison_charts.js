// Multi-run comparison per-run dot panels, interactive runs table, and
// phase-aligned telemetry overlay chart.

function mountComparisonCharts(cmp) {
  const {
    model, mounts, runs, total, ov, factor, factorName, specs, selection,
    isDefaultSelection, shortLevelLabel, shownPair, crowded, grouping,
    colorLevels, colorLevelOf, colorLevelLabel, colorLevelTitle,
    groupedRuns, groupedModel, display, metricText, withoutUnit,
    rawNumber, totalCell
  } = cmp;
  const main = mounts.main;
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
      rows.push({ label: "All counted", colorIdx: null, idxs: [], summary: summaryOf("all included runs", cmp.analysis.aggregates), all: true });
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
    groupAggregates = grouping ? buildAggregates(specs, groupedRuns, selection, tolerances) : cmp.analysis.aggregates;
    dotCiLegend.textContent = capitalizeFirst(grouping ? buildCiLegend(groupAggregates, true, tolerances)
      : (cmp.analysis.ci_legend || buildCiLegend(cmp.analysis.aggregates, factor != null, tolerances)));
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
      dot.classList.toggle("faded", cmp.pinnedGroup != null && dot.getAttribute("data-group") !== String(cmp.pinnedGroup));
    }
  }
  if (cmp.controller) {
    cmp.controller.onResize = () => {
      if (dotPanelWidth() !== dotWidth) rebuildDots();
    };
  }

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
      cmp.refresh();
    });
    cmp.checkboxes.push(cb);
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
  if (main) main.appendChild(runCard);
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
  if (main) main.appendChild(ovCard);

  // Overlay anchor, aligned series, and active metric live on `cmp`.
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
      cmp.overlayMetric = m;
      selectTab(b);
      overlayChanged();
    });
    tabButtons.push(b);
    tabs.appendChild(b);
  });
  selectTab(tabButtons[0]);
  anchorSel.addEventListener("change", () => {
    cmp.anchor = anchorSel.value;
    overlayChanged();
  });

  let ovChartEntry = null;
  const meanName = grouping ? "group mean" : "level mean";
  // Among many runs the pointer picks out one run or, over the legend, one
  // group; `cmp.pinnedGroup` is the group clicked in the legend.
  let hotRun = null, hotGroup = null;
  function overlayHighlightChanged() {
    if (ovChartEntry) ovChartEntry.chart.redraw(false, false);
  }
  // Stroke of a run's trace when there are many: grey, in the colour of its
  // group while that group or the run itself is picked out.
  function crowdedStroke(idx, at) {
    const active = hotGroup != null ? hotGroup : cmp.pinnedGroup;
    const color = css("--series-" + (at == null ? 0 : at % 6));
    if (hotRun === idx) return color;
    if (active != null && active === at) return withAlpha(color, 0.75);
    return withAlpha(css("--text-muted"), active != null ? 0.15 : (isDarkActive() ? 0.45 : 0.35));
  }
  function groupChip(at, name, n) {
    const chip = el("button", "series-chip");
    chip.type = "button";
    chip.setAttribute("aria-pressed", String(cmp.pinnedGroup === at));
    chip.title = "Highlight these runs in the charts";
    chip.appendChild(el("span", "series-line thick lc" + (at % 6) + (SERIES_DASHES[at % 6].length ? " dashed" : "")));
    chip.appendChild(document.createTextNode(name + " · " + n + (n === 1 ? " run" : " runs")));
    chip.addEventListener("click", () => {
      cmp.pinnedGroup = cmp.pinnedGroup === at ? null : at;
      for (const other of seriesBar.querySelectorAll("button.series-chip")) other.setAttribute("aria-pressed", String(other === chip && cmp.pinnedGroup === at));
      fadeOtherGroups();
      overlayHighlightChanged();
    });
    chip.addEventListener("mouseenter", () => { hotGroup = at; overlayHighlightChanged(); });
    chip.addEventListener("mouseleave", () => { hotGroup = null; overlayHighlightChanged(); });
    return chip;
  }
  function rebuildOverlay() {
    const defaultAnchor = cmp.anchor === ov.anchor_label;
    cmp.overlay = (defaultAnchor && isDefaultSelection() && !grouping) ? ov : alignOverlay(groupedModel, cmp.anchor, selection);
    const overlay = cmp.overlay;
    hotRun = null;
    ovMark.classList.toggle("off", defaultAnchor);
    ovMeta.textContent = "";
    ovMeta.appendChild(el("span", "overlay-note", "Each run is resampled every " + fmtSecs(overlay.resample_interval_seconds) + " from t = 0 at " + anchorPhrase(cmp.anchor) + " and ends where it ended; a gap in a line is time without telemetry."
      + (colorLevels.length ? " A " + meanName + " is drawn only where every counted run " + (grouping ? "of the group" : "of the level") + " has a sample, so it ends with the shortest run." : "")));
    const missingAnchor = overlay.missing_anchor_job_ids || [];
    if (missingAnchor.length > LISTED_JOBS) {
      ovMeta.appendChild(el("span", "overlay-note", "Not drawn at this alignment, and not in a " + meanName + ": " + missingAnchor.length + " runs without " + anchorPhrase(cmp.anchor) + " (" + jobRanges(missingAnchor, LISTED_JOBS) + ")."));
    } else if (missingAnchor.length) {
      const why = missingAnchor.map(id => {
        const r = (model.runs || []).find(x => x.job_id === id);
        return id + " (" + (r ? anchorMissingReason(r, cmp.anchor) : "no " + anchorPhrase(cmp.anchor)) + ")";
      });
      ovMeta.appendChild(el("span", "overlay-note", "Not drawn at this alignment, and not in a " + meanName + ": " + joinAnd(why) + "."));
    }
    // Only the traces on show can hide each other.
    for (const n of (overlay.overlap_notes || [])) {
      if (n.metric === cmp.overlayMetric.key) ovMeta.appendChild(el("span", "overlay-note", n.text));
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
    const key = cmp.overlayMetric.key;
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
          const active = hotGroup != null ? hotGroup : cmp.pinnedGroup;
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
    const top = cmp.overlayMetric.fixed ? cmp.overlayMetric.fixed[1] : niceMax(Math.max(yMax, 1) * 1.1);
    const splits = cmp.overlayMetric.fixed ? [0, 25, 50, 75, 100] : [0, top / 2, top];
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
      axes: [makeXAxis(true, v => fmtRel(v, gridSpan), 1), makeYAxis(cmp.overlayMetric.unit === "GiB" ? "G" : cmp.overlayMetric.unit, splits)],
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
    cmp.rebuildRecreate();
    cmp.updateFigureScope();
  }

  // Place per-run dot plots after the Runs table and Telemetry overlay.
  if (main) {
    main.appendChild(dotCard);
    if (!cmp.byPhaseFocus && cmp.phaseCard) main.appendChild(cmp.phaseCard);
  }

  cmp.runCard = runCard;
  cmp.levelColumn = levelColumn;
  cmp.runNote = runNote;
  cmp.rebuildDots = rebuildDots;
  cmp.fadeOtherGroups = fadeOtherGroups;
  cmp.renderRunNotes = renderRunNotes;
  cmp.rebuildOverlay = rebuildOverlay;
  cmp.overlayHighlightChanged = overlayHighlightChanged;
}
