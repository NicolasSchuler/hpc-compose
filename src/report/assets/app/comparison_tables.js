// Multi-run comparison differing-settings matrix, reproduce & export card,
// accessible data tables, paper figure picker, and comparison entrypoint.

function mountComparisonTablesAndFigure(cmp) {
  const {
    model, view, mounts, runs, total, ov, levels, factor, factorName, specs,
    selection, isDefaultSelection, countedNow, countedDefault, levelLabel,
    defaultReference, shownPair, shownVerdict, crowded, groupedRuns,
    display, rawNumber
  } = cmp;
  const main = mounts.main;
  const mxFold = makeFoldCard("What differs between the runs", "What differs between the runs", false);
  const mxCard = mxFold.card;
  const mxCount = el("span", "pill pill-neutral");
  mxFold.tools.appendChild(mxCount);
  const mxBody = el("div");
  mxFold.body.appendChild(mxBody);
  if (main) main.appendChild(mxCard);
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
      && (cmp.analysis.confounders || []).some(c => c.section === row.section && c.path === row.path && c.differs_between_groups === true);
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
    const rows = cmp.analysis.factor_rows || [];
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
      mxFold.details.open = cmp.analysis.confounder_count > 0 || (factor ? others > 0 : settings.length > 0) || showAllRunDiffs;
    } else if (cmp.analysis.confounder_count > 0) {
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
  // the runs counted now, and the cmp.analysis shown as a file.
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
      overlay: { anchor: cmp.anchor, metric: cmp.overlayMetric.key },
      verdict: shownVerdict(),
      contrasts: cmp.analysis.contrasts || [],
      aggregates: cmp.analysis.aggregates || [],
      confounders: cmp.analysis.confounders || [],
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
    const viewChanged = cmp.anchor !== ov.anchor_label || cmp.overlayMetric !== OVERLAY_METRICS[0] || !pair.isDefault;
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
    if (cmp.anchor !== ov.anchor_label || cmp.overlayMetric !== OVERLAY_METRICS[0]) {
      const steps = [];
      if (cmp.anchor !== ov.anchor_label) steps.push("set t = 0 at " + anchorPhrase(cmp.anchor));
      if (cmp.overlayMetric !== OVERLAY_METRICS[0]) steps.push("choose " + cmp.overlayMetric.label);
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
        ["Run matrix as JSON: runs, differing fields and phases, without the cmp.analysis", commandBase + " --format json"]]
      : [["This report", command]];
    const quickBar = el("div", "cmd-list");
    for (const pair of quick) quickBar.appendChild(copyCommandButton(pair[0], pair[1]));
    cmdFold.body.appendChild(quickBar);
    recreateHost = el("div", "recreate");
    cmdFold.body.appendChild(recreateHost);
    const download = el("button", "btn btn-sm", "Download the cmp.analysis shown (JSON)");
    download.type = "button";
    download.title = "The runs counted, the reference, every contrast, summary and the verdict as this page shows them, with the per-run values they come from.";
    download.addEventListener("click", () => saveFile(JSON.stringify(analysisDocument(), null, 2) + "\n", "application/json;charset=utf-8", "hpc-compose-comparison-cmp.analysis.json"));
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
    if (main) main.appendChild(cmdCard);
  }
  const cmpCustodyCard = renderComparisonChainOfCustody(model, payload.embedded_in_bundle === true);
  if (cmpCustodyCard && main) main.appendChild(cmpCustodyCard);

  // Table view: the same comparison as plain tables, with raw numbers.
  const tHost = mounts.tableView;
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
    if (!tHost) return;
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
      ["Job", cmp.levelColumn || factorName, "Counted", "State", "Telemetry uptime (%)", "Wall time (s)", "GPU energy (Wh)", "GPU utilization (%)", "Idle GPU time (GPU-s)", "Time to ready (s)", "Peak VRAM (GiB)", "Note"],
      runs.map((r, idx) => [
        [r.job_id, "mono"], [groupedRuns[idx].factor_value == null ? ND : groupedRuns[idx].factor_value, "mono"], [selection[idx] ? "yes" : "no"], [r.scheduler_state || ND, "mono"],
        [r.coverage_ratio == null ? ND : fixedText(formatUptimePctFloor(r.coverage_ratio * 100, 0), 1), "num"], num(r.wall_seconds),
        [(r.gpu_energy_wh != null && r.gpu_energy_evidence === "lower_bound" ? GE + " " : "") + rawNumber(r.gpu_energy_wh), "num"], num(r.gpu_util_mean_pct),
        [(r.idle_gpu_seconds != null && r.idle_gpu_evidence === "lower_bound" ? GE + " " : "") + rawNumber(r.idle_gpu_seconds), "num"], num(r.time_to_ready_s), num(r.peak_vram_gib),
        [cmp.runNote(r, idx), "note"]
      ])));
    const contrasts = cmp.analysis.contrasts || [];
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
    const activePhaseDeltas = cmp.currentPhaseAnalysis().all;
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
      (cmp.analysis.aggregates || []).map(a => {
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
      for (const row of (cmp.analysis.factor_rows || [])) body.appendChild(matrixRow(row, true, cols));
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
  const printFigure = mounts.printFigure;
  const paperCaption = printFigure ? printFigure.querySelector(".paper-caption") : null;
  const figureScope = view.experiment == null ? "" : '[data-experiment="' + view.experiment + '"] ';
  const FIGURES = [
    Object.assign({ id: "full", label: "Two columns" }, embeddedPaperSvgMeta(figureScope + ".paper-fig-full")),
    Object.assign({ id: "column", label: "One column" }, embeddedPaperSvgMeta(figureScope + ".paper-fig-column"))
  ].filter(f => f.svg);
  let figure = FIGURES[0];
  const printedPt = units => fixedText(units * figure.mm / figure.units * 72 / 25.4, 1);
  let scopeNote = null;
  if (printFigure) {
    scopeNote = el("p", "scope-print-note");
    const mat = printFigure.querySelector(".paper-mat");
    if (mat) mat.appendChild(scopeNote);
  }
  exportFigure = () => ({
    svg: figure ? figure.svg : "",
    name: "hpc-compose-comparison-" + (view.experiment == null ? "" : view.experiment + "-") + "default-" + countedDefault + "-runs-" + figure.mm + "mm.svg"
  });
  function updateFigureScope() {
    if (!printFigure || !figure) return;
    const pair = shownPair();
    const changes = [];
    if (!isDefaultSelection()) changes.push("counts " + countedNow() + " of " + total + " runs");
    if (!pair.isDefault) changes.push("compares " + levelLabel(pair.treatment) + " with the reference");
    if (cmp.anchor !== ov.anchor_label) changes.push("aligns traces at " + anchorPhrase(cmp.anchor));
    if (cmp.overlayMetric !== OVERLAY_METRICS[0]) changes.push("shows " + cmp.overlayMetric.label + " over time");
    printFigure.classList.toggle("scope-mismatch", !isDefaultSelection());
    printFigure.classList.toggle("fig-one-column", figure.id === "column");
    const exportButton = mounts.exportSvg;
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

  cmp.matrixHead = matrixHead;
  cmp.matrixRow = matrixRow;
  cmp.rebuildMatrix = rebuildMatrix;
  cmp.rebuildRecreate = rebuildRecreate;
  cmp.rebuildTableView = rebuildTableView;
  cmp.updateFigureScope = updateFigureScope;
}

// Writes one comparison into the page. `view.command` is the command that
// writes it, `view.experiment` names its figures where the page holds
// several experiments.
function renderComparison(model, view, mounts, controller) {
  const m = mounts || resolveReportMounts();
  const cmp = createComparisonState(model, view, m, controller || null);
  mountComparisonSummaryViews(cmp);
  mountComparisonCharts(cmp);
  mountComparisonTablesAndFigure(cmp);
  cmp.refresh = () => {
    cmp.analysis = cmp.isDefaultSelection()
      ? cmp.defaultAnalysis
      : analyzeComparison(model, cmp.selection);
    cmp.renderVerdict();
    cmp.renderSelectionBar();
    cmp.renderPairBar();
    cmp.renderTiles();
    cmp.rebuildLevels();
    cmp.rebuildPhases();
    cmp.rebuildDots();
    cmp.renderRunNotes();
    cmp.rebuildOverlay();
    cmp.rebuildMatrix();
    cmp.rebuildTableView();
    cmp.rebuildRecreate();
    cmp.updateFigureScope();
  };
  cmp.refreshPair = () => {
    cmp.renderVerdict();
    cmp.renderPairBar();
    cmp.renderTiles();
    cmp.rebuildLevels();
    cmp.rebuildPhases();
    cmp.rebuildDots();
    cmp.rebuildTableView();
    cmp.rebuildRecreate();
    cmp.updateFigureScope();
  };
  cmp.refresh();
}
