// Single-run lifecycle events table, standalone application metrics,
// accessible data tables, timeline keyboard shortcuts, and annotations.

function renderSingleRunEventsTable(ctx, tl, filesCard) {
  const { model, spanS, relLabel } = ctx;
  const { tlCard, charts, xs } = tl;
  // Lifecycle & phase events, collapsed by default (hover syncs the chart
  // cursor). A long list shows its first and its last page, so the end of
  // a retry-heavy run, often its failure, is never cut off; the filter
  // narrows it to failures, one service or one phase.
  if ((model.events || []).length > 0) {
    const all = model.events;
    const PAGE = 100;
    const det = el("details", "tl-events");
    const failures = all.filter(ev => eventKind(ev) !== "ordinary");
    det.appendChild(el("summary", null, "Lifecycle & phase events (" + all.length + (failures.length ? " · " + plural(failures.length, "failure or warning", "failures and warnings") : "") + ")"));
    const tools = el("div", "ev-tools");
    const filterLbl = el("label", "field", "Show ");
    const filter = el("select", "btn btn-sm");
    const options = [["all", "all events (" + all.length + ")", () => true]];
    if (failures.length) options.push(["fail", "failures and warnings (" + failures.length + ")", ev => eventKind(ev) !== "ordinary"]);
    const countBy = key => {
      const m = new Map();
      for (const ev of all) if (ev[key]) m.set(ev[key], (m.get(ev[key]) || 0) + 1);
      return m;
    };
    for (const [svc, n] of countBy("service")) options.push(["s:" + svc, "service " + svc + " (" + n + ")", ev => ev.service === svc]);
    for (const [ph, n] of countBy("phase")) options.push(["p:" + ph, "phase " + ph + " (" + n + ")", ev => ev.phase === ph]);
    for (const [v, label] of options) {
      const o = el("option", null, label);
      o.value = v;
      filter.appendChild(o);
    }
    filterLbl.appendChild(filter);
    tools.appendChild(filterLbl);
    det.appendChild(tools);
    const showOffset = all.some(e => e.log_offset != null);
    const tbl = el("table");
    const thead = el("thead");
    const cols = [["Seq", true], ["Elapsed", true], ["UTC", true], "Event", "Service / phase"];
    if (showOffset) cols.push(["Log offset (bytes)", true]);
    thead.appendChild(headRow(cols));
    tbl.appendChild(thead);
    const tbody = el("tbody");
    tbl.appendChild(tbody);
    const eventRow = ev => {
      const tr = el("tr", eventKind(ev) === "failure" ? "ev-row-fail" : null);
      const rel = ev.ts_unix - model.t0_unix;
      tr.appendChild(el("td", "num", ev.seq));
      tr.appendChild(el("td", "num", relLabel(rel) + (rel < 0 ? " (before window)" : (rel > spanS ? " (after window)" : ""))));
      tr.appendChild(el("td", "num", fmtDate(ev.ts_unix) + " " + fmtClock(ev.ts_unix)));
      const tdKind = el("td", "mono");
      const kind = eventKind(ev);
      if (kind === "overrun") tdKind.appendChild(el("span", "pill pill-warn", "▲ " + ev.kind));
      else if (kind === "failure") tdKind.appendChild(el("span", "pill pill-err", "● " + ev.kind));
      else tdKind.textContent = ev.kind;
      tr.appendChild(tdKind);
      tr.appendChild(el("td", "mono", ev.phase || ev.service || ND));
      if (showOffset) {
        const td = el("td", "num");
        if (ev.log_offset != null && ev.service && filesCard.hasExcerpt(ev.service, ev.log_offset)) {
          const b = el("button", "btn btn-sm", String(ev.log_offset));
          b.type = "button";
          b.setAttribute("aria-label", ev.log_offset + ": show the " + ev.service + " log at this byte");
          b.addEventListener("click", e => filesCard.openExcerpt(ev.service, ev.log_offset, e));
          td.appendChild(b);
        } else {
          td.textContent = ev.log_offset != null ? ev.log_offset : ND;
        }
        tr.appendChild(td);
      }
      tr.addEventListener("mouseenter", () => {
        if (charts.length && xs.length >= 2 && rel >= 0 && rel <= spanS) {
          charts.forEach(c => c.setCursor({ left: c.valToPos(rel, "x"), top: 10 }));
        }
      });
      return tr;
    };
    let listAll = false;
    const renderRows = () => {
      tbody.textContent = "";
      const pick = (options.find(o => o[0] === filter.value) || options[0])[2];
      const list = all.filter(pick);
      if (listAll || list.length <= 2 * PAGE) {
        for (const ev of list) tbody.appendChild(eventRow(ev));
        return;
      }
      for (const ev of list.slice(0, PAGE)) tbody.appendChild(eventRow(ev));
      const hidden = list.slice(PAGE, list.length - PAGE);
      const gapRow = el("tr", "more-row");
      const td = el("td");
      td.colSpan = cols.length;
      td.appendChild(document.createTextNode(plural(hidden.length, "event", "events") + " from " + relLabel(hidden[0].ts_unix - model.t0_unix) + " to " + relLabel(hidden[hidden.length - 1].ts_unix - model.t0_unix) + " not listed · "));
      const more = el("button", "btn btn-sm", "List all " + list.length);
      more.type = "button";
      more.addEventListener("click", () => { listAll = true; renderRows(); });
      td.appendChild(more);
      gapRow.appendChild(td);
      tbody.appendChild(gapRow);
      for (const ev of list.slice(list.length - PAGE)) tbody.appendChild(eventRow(ev));
    };
    filter.addEventListener("change", () => { listAll = false; renderRows(); });
    renderRows();
    det.appendChild(tableWrap(tbl));
    tlCard.appendChild(el("hr", "track-divider"));
    tlCard.appendChild(det);
  }

}

function renderSingleRunStandaloneAppMetrics(ctx, tl) {
  const { tlCard, xs, timeAlignedApp, stepIndexedApp, scalarApp, APP_COLORS, buildScalarAppGrid } = tl;
  const hasTimeline = typeof uPlot !== "undefined" && xs.length >= 2;
  const standaloneCharts = hasTimeline ? stepIndexedApp : timeAlignedApp.concat(stepIndexedApp);
  const standaloneScalars = (hasTimeline && stepIndexedApp.length === 0) ? [] : scalarApp;
  let appCard = null;
  if (standaloneCharts.length > 0 || standaloneScalars.length > 0) {
    appCard = el("section", "card");
    appCard.setAttribute("aria-label", "Application metrics");
    const appHead = el("div", "card-head");
    appHead.appendChild(appMetricsHeading());
    appCard.appendChild(appHead);
    if (standaloneCharts.some(m => m.time_basis === "step_indexed")) {
      appCard.appendChild(el("p", "app-step-note",
        "Extracted from service logs without per-line timestamps; plotted against step/match index rather than wall-clock time. Emit ISO-8601 timestamps or write $HPC_COMPOSE_APP_METRICS_FILE to align directly on the hardware timeline."));
    }
    if (standaloneCharts.length > 0) {
      const grid = el("div", "app-step-grid");
      standaloneCharts.forEach((metric, mIdx) => {
        const colorVar = APP_COLORS[mIdx % APP_COLORS.length];
        const panel = el("div", "app-step-panel");
        const head = el("div", "app-step-head");
        const title = el("span", "lane-title");
        const pip = el("span", "lane-pip");
        pip.style.background = "var(" + colorVar + ")";
        title.appendChild(pip);
        title.appendChild(document.createTextNode(metric.name));
        if (metric.service) title.appendChild(el("span", "lane-unit", "(" + metric.service + ")"));
        head.appendChild(title);
        const valEl = el("span", "lane-val");
        const right = el("span", "lane-right");
        right.appendChild(valEl);
        right.appendChild(el("span", "lane-stats",
          "first " + fmtAppVal(metric.first, metric.unit) + " → last " + fmtAppVal(metric.last, metric.unit) + " (n=" + metric.count + ")"));
        head.appendChild(right);
        panel.appendChild(head);
        const box = el("div", "chart-box");
        panel.appendChild(box);
        grid.appendChild(panel);
        if (typeof uPlot !== "undefined" && (metric.points || []).length >= 2) {
          const sXs = metric.points.map((p, i) => p.step != null ? p.step : (i + 1));
          const sYs = metric.points.map(p => p.value);
          const appAxis = appMetricAxis(sYs);
          const range = appAxis.range;
          const splits = appAxis.splits;
          const pw = standaloneCharts.length === 1
            ? cardPlotWidth(tlCard)
            : Math.max(260, Math.floor((cardPlotWidth(tlCard) - 16) / 2));
          const chart = new uPlot({
            width: pw,
            height: 140,
            padding: [8, plotPadRight, 0, 0],
            legend: { show: false },
            cursor: { y: false },
            axes: [
              makeXAxis(true, v => Math.abs(v - Math.round(v)) < 1e-6 ? ("step " + Math.round(v)) : "", 1),
              {
                stroke: () => css("--text-muted"),
                font: chartFont(10),
                size: 56,
                splits: () => splits,
                grid: { stroke: () => css("--border-hairline"), width: 1 },
                ticks: { show: false },
                values: (_u, vals) => vals.map(v => fmtAppVal(v, null))
              }
            ],
            scales: { x: { time: false }, y: { range } },
            series: [
              { label: "step" },
              {
                label: metric.name,
                stroke: () => css(colorVar),
                fill: topFade(colorVar, 0.14, 0.12),
                width: 1.9,
                points: { show: sXs.length <= 40, size: 4.5 }
              }
            ],
            hooks: {
              setCursor: [u => {
                const idx = u.cursor.idx;
                valEl.textContent = (idx != null && idx >= 0 && idx < sXs.length)
                  ? ("step " + sXs[idx] + " · " + fmtAppVal(sYs[idx], metric.unit))
                  : "";
              }]
            }
          }, [sXs, sYs], box);
          activeCharts.push({ chart, host: panel, syncEl: null, height: 140 });
        }
      });
      appCard.appendChild(grid);
    }
    if (standaloneScalars.length > 0) {
      if (standaloneCharts.length > 0) appCard.appendChild(el("hr", "track-divider"));
      appCard.appendChild(buildScalarAppGrid(standaloneScalars, standaloneCharts.length, null));
    }
  }
  return appCard;
}

function renderSingleRunDataTables(ctx, tl) {
  const { stats, partialScope, phaseBounded, startupIncomplete } = ctx;
  const { appMetrics } = tl;
  // Data tables: phases, telemetry uptime and application metrics.
  const tHost = ctx.mounts.tableView;
  if (!tHost) return;
  tHost.appendChild(el("h2", null, "Phases and telemetry"));
  const pTbl = el("table");
  const pThead = el("thead");
  // Totals carry their scope: observed GPUs only when the allocation never
  // reported as a whole, a lower bound where the phase has gaps.
  const totalsScope = partialScope ? " · observed GPUs only" : "";
  pThead.appendChild(headRow([
    "Phase", "Track", ["Duration (s)", true], ["Telemetry uptime (%)", true], ["GPU utilization, mean (%)", true],
    ["GPU energy (Wh" + totalsScope + ")", true],
    ["Planned idle (GPU-s" + totalsScope + ")", true], ["Unplanned idle (GPU-s" + totalsScope + ")", true]
  ]));
  pTbl.appendChild(pThead);
  const pTbody = el("tbody");
  const phaseRows = (stats.phases && stats.phases.phases) || [];
  for (let i = 0; i < phaseRows.length; i++) {
    const r = phaseRows[i];
    const tr = el("tr");
    tr.setAttribute("data-fact-ptr", "/phases/phases/" + i);
    const shownName = phaseDisplayName(r.name, startupIncomplete);
    tr.appendChild(el("td", "mono", shownName === r.name ? r.name : (shownName + " (" + r.name + ")")));
    tr.appendChild(el("td", "mono", r.track));
    tr.appendChild(el("td", "num", fmtNum(r.duration_seconds, "", 1)));
    // The sampler starts with the job: while it is queued there is nothing
    // to observe, so its uptime is unknown, not zero.
    const queued = r.kind === "builtin_queue";
    const uptime = el("td", "num", !queued && r.coverage_ratio != null ? formatUptimePctFloor(r.coverage_ratio * 100, r.uncovered_seconds || 0).toFixed(1) : ND);
    if (queued) uptime.title = "Nothing is sampled while the job is queued";
    tr.appendChild(uptime);
    tr.appendChild(el("td", "num", fmtNum(r.gpu_util_pct && r.gpu_util_pct.mean, "", 1)));
    const bound = !partialScope && !queued && phaseBounded(r) ? GE : "";
    const boundCell = (v, digits) => {
      const td = el("td", "num", v == null ? ND : (bound + fmtNum(v, "", digits)));
      if (v != null && bound) td.title = "At least this much: the phase has stretches without telemetry";
      return td;
    };
    tr.appendChild(boundCell(r.gpu_energy_wh, 3));
    tr.appendChild(boundCell(r.declared_idle_gpu_seconds, 1));
    tr.appendChild(boundCell(r.undeclared_idle_gpu_seconds, 1));
    pTbody.appendChild(tr);
  }
  pTbl.appendChild(pTbody);
  tHost.appendChild(tableWrap(pTbl));

  if (appMetrics.length > 0) {
    tHost.appendChild(el("h3", "section-title", "Application metrics"));
    const aTbl = el("table");
    const aHead = el("thead");
    aHead.appendChild(headRow(["Metric", "Service", "Source", "Axis"].concat(["Samples", "First", "Last", "Min", "Max", "Mean"].map(h => [h, true]))));
    aTbl.appendChild(aHead);
    const aBody = el("tbody");
    for (const m of appMetrics) {
      const tr = el("tr");
      tr.appendChild(el("td", "mono", m.name + (m.unit ? " (" + m.unit + ")" : "")));
      tr.appendChild(el("td", "mono", m.service || ND));
      tr.appendChild(el("td", "mono", m.source || ND));
      tr.appendChild(el("td", "mono", m.time_basis || ND));
      tr.appendChild(el("td", "num", String(m.count)));
      tr.appendChild(el("td", "num", fmtAppVal(m.first, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.last, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.min, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.max, null)));
      tr.appendChild(el("td", "num", fmtAppVal(m.mean, null)));
      aBody.appendChild(tr);
    }
    aTbl.appendChild(aBody);
    tHost.appendChild(tableWrap(aTbl));
  }
}

function bindSingleRunTimelineShortcuts(ctx, tl) {
  const { tlCard, kbdPop, charts, xs, gapSpans, view, resetZoom, zoomToSelection, selectChartWindow, mainPhases } = tl;
  // Scoped keyboard shortcuts on tlCard (WCAG 2.1.4); Escape stays global.
  let navGapIdx = 0, navPhaseIdx = -1;
  tlCard.addEventListener("mousedown", () => focusAfterPointer(tlCard));
  tlCard.addEventListener("keydown", e => {
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.target && (e.target.tagName === "INPUT" || e.target.tagName === "SELECT" || e.target.tagName === "TEXTAREA")) return;
    if (e.key === "ArrowRight" || e.key === "ArrowLeft") {
      if (xs.length >= 2 && charts.length) {
        e.preventDefault();
        // Constrain arrow-key navigation to samples inside the visible window.
        let loIdx = 0;
        while (loIdx + 1 < xs.length && xs[loIdx] < view.lo) loIdx++;
        let hiIdx = xs.length - 1;
        while (hiIdx > loIdx && xs[hiIdx] > view.hi) hiIdx--;
        const clamped = Math.max(loIdx, Math.min(hiIdx, tl.cursorIdx));
        tl.cursorIdx = Math.max(loIdx, Math.min(hiIdx, clamped + (e.key === "ArrowRight" ? 1 : -1)));
        charts.forEach(c => c.setCursor({ left: c.valToPos(xs[tl.cursorIdx], "x"), top: 10 }));
      }
    } else if (e.key === "0") {
      resetZoom();
    } else if (e.key === "z" || e.key === "Z") {
      zoomToSelection();
    } else if (e.key === "g") {
      if (gapSpans.length) {
        const g = gapSpans[navGapIdx++ % gapSpans.length];
        selectChartWindow(g.start, g.end);
      }
    } else if ((e.key === "]" || e.key === "[") && mainPhases.length) {
      const len = mainPhases.length;
      if (navPhaseIdx < 0) navPhaseIdx = e.key === "]" ? 0 : len - 1;
      else navPhaseIdx = (navPhaseIdx + (e.key === "]" ? 1 : -1) + len) % len;
      const b = mainPhases[navPhaseIdx];
      selectChartWindow(b.start_rel_s, b.end_rel_s);
    }
  });
  document.addEventListener("keydown", e => {
    if (e.key !== "Escape") return;
    const figure = ctx.mounts.printFigure;
    if (figure && figure.open) return;
    // The shortcuts list closes first; zoom and selection stay as they are.
    if (kbdPop.open) {
      kbdPop.open = false;
      return;
    }
    const activeHit = document.querySelector(".fact-hit");
    if (activeHit) {
      document.querySelectorAll(".fact-hit").forEach(n => n.classList.remove("fact-hit"));
      return;
    }
    resetZoom();
  });

}

function renderSingleRun(model, mounts) {
  const m = mounts || resolveReportMounts();
  const ctx = renderSingleRunHeaderAndKpis(model, m);
  const tl = createSingleRunTimelineControls(ctx);
  mountSingleRunTimelineCharts(ctx, tl);
  const filesCard = renderFiles(model, ctx.failed && (model.log_findings || []).length > 0);
  ctx.openLog = (label, e) => filesCard.openFindings(label, e);
  renderSingleRunEventsTable(ctx, tl, filesCard);
  const appCard = renderSingleRunStandaloneAppMetrics(ctx, tl);
  if (ctx.main) {
    if (appCard) ctx.main.appendChild(appCard);
    ctx.main.appendChild(ctx.topoCard);
    const custodyCard = renderChainOfCustody(model);
    if (custodyCard) ctx.main.appendChild(custodyCard);
    ctx.main.appendChild(filesCard);
  }
  renderSingleRunDataTables(ctx, tl);
  bindSingleRunTimelineShortcuts(ctx, tl);
  if ((model.annotations || []).length > 0) {
    renderAdaptivePanel(model.annotations, m);
  }
}

function makeProvenancePill(prov) {
  const letters = { measured: "M", declared: "D", app_reported: "A", inferred: "I" };
  const pill = el("span", "prov prov-" + (prov || "inferred"));
  pill.appendChild(el("b", null, letters[prov] || "I"));
  pill.appendChild(el("span", null, String(prov || "inferred").replace(/_/g, " ")));
  return pill;
}

function findFactTargets(ptr) {
  const all = Array.from(document.querySelectorAll("[data-fact-ptr]"));
  const exact = all.filter(n => n.getAttribute("data-fact-ptr") === ptr);
  if (exact.length > 0) return exact;
  let bestLen = 0, best = [];
  for (const n of all) {
    const p = n.getAttribute("data-fact-ptr") || "";
    if (p && ptr.startsWith(p + "/") && p.length > bestLen) {
      bestLen = p.length;
      best = [n];
    } else if (p && ptr.startsWith(p + "/") && p.length === bestLen) {
      best.push(n);
    }
  }
  return best;
}

// Who wrote an annotation and when: "human · 2025-12-07 09:34:00 UTC".
function annotationByline(rec) {
  const parts = [rec.author || "unknown author"];
  if (rec.created_at_unix) parts.push(fmtDate(rec.created_at_unix) + " " + fmtClock(rec.created_at_unix) + " UTC");
  parts.push(rec.kind || "note");
  if (rec.trigger) parts.push("trigger " + rec.trigger);
  return parts.join(" · ");
}

function renderAdaptivePanel(entries) {
  const kpi = document.getElementById("hpc-kpi-strip");
  if (kpi && kpi.parentNode) {
    // The divider and the measurements it heads share one landmark.
    const facts = el("section", "facts-block");
    facts.setAttribute("aria-labelledby", "hpc-facts-rule");
    const factsRule = el("h2", "facts-rule no-print", "Recorded measurements");
    factsRule.id = "hpc-facts-rule";
    kpi.parentNode.insertBefore(facts, kpi);
    facts.appendChild(factsRule);
    facts.appendChild(kpi);
  }
  const sec = document.getElementById("hpc-adaptive");
  const host = document.getElementById("hpc-adaptive-entries");
  const live = document.getElementById("hpc-adaptive-live");
  const tableHost = document.getElementById("hpc-table-view");
  const toggleBtn = document.getElementById("hpc-toggle-table");
  if (!sec || !host) return;
  sec.classList.remove("hidden");

  // Lab notes first, then what a tool or a model generated, each under its
  // own heading.
  const notes = entries.filter(item => !isGeneratedAnnotation(item.record || {}));
  const generated = entries.filter(item => isGeneratedAnnotation(item.record || {}));
  const ordered = [];
  if (notes.length) ordered.push({ heading: "Lab notes" }, ...notes);
  if (generated.length) ordered.push({ heading: "Generated interpretation" }, ...generated);
  for (const item of ordered) {
    if (item.heading) {
      host.appendChild(el("h3", "adaptive-group", item.heading));
      continue;
    }
    const rec = item.record || {};
    const ver = item.verification || { valid: false, unbound_numbers: [], dangling_refs: [] };
    if (!ver.valid) {
      const card = el("article", "adaptive-card quarantined");
      const plate = el("div", "q-plate");
      const head = el("div", "adaptive-head");
      const hiddenCount = (ver.unbound_numbers || []).length + (ver.dangling_refs || []).length;
      head.appendChild(el("span", null, annotationByline(rec)));
      plate.appendChild(head);
      plate.appendChild(el("p", "adaptive-body", (hiddenCount === 1 ? "One value is" : (hiddenCount > 1 ? hiddenCount + " values are" : "Its values are")) + " hidden because " + (hiddenCount === 1 ? "its source" : "their sources") + " could not be verified against the recorded measurements above."));
      const det = el("details");
      det.appendChild(el("summary", null, "Read the note with the values hidden (draft YAML withheld)"));
      const p = el("p", "adaptive-body");
      p.textContent = String(rec.summary || "").replace(/[0-9]+(?:[.,][0-9]+)?%?/g, "[hidden]");
      det.appendChild(p);
      plate.appendChild(det);
      card.appendChild(plate);
      host.appendChild(card);
      continue;
    }

    const card = el("article", "adaptive-card");
    const head = el("div", "adaptive-head");
    head.appendChild(makeProvenancePill(rec.provenance));
    head.appendChild(el("span", null, annotationByline(rec)));
    if (rec.model_id) head.appendChild(el("span", "mono", "model: " + rec.model_id));
    card.appendChild(head);

    const citeMap = new Map((rec.citations || []).map(c => [c.token, c]));
    const body = el("p", "adaptive-body");
    const parts = String(rec.summary || "").split(/(\[ref:[^\]]+\])/g);
    for (const part of parts) {
      const m = part.match(/^\[ref:([^\]]+)\]$/);
      if (m && citeMap.has(m[1])) {
        const c = citeMap.get(m[1]);
        const btn = el("button", "cite");
        btn.type = "button";
        btn.setAttribute("data-call-id", c.call_id);
        btn.setAttribute("data-ptr", c.json_pointer);
        btn.textContent = c.formatted + " ";
        btn.appendChild(el("sup", null, c.call_id + " " + (c.provenance === "measured" ? "M" : (c.provenance === "declared" ? "D" : "A"))));
        btn.addEventListener("click", () => {
          document.querySelectorAll(".fact-hit").forEach(n => n.classList.remove("fact-hit"));
          const targets = findFactTargets(c.json_pointer);
          if (targets.length > 0) {
            if (tableHost && targets.some(t => tableHost.contains(t)) && tableHost.classList.contains("hidden")) {
              tableHost.classList.remove("hidden");
              if (toggleBtn) {
                toggleBtn.setAttribute("aria-pressed", "true");
                toggleBtn.textContent = "Hide table view";
              }
            }
            targets.forEach(t => {
              let p = t.parentNode;
              while (p) {
                if (p.tagName === "DETAILS") p.open = true;
                p = p.parentNode;
              }
              t.classList.add("fact-hit");
            });
            targets[0].scrollIntoView({ behavior: "auto", block: "center" });
            if (live) live.textContent = "Highlighted fact " + c.json_pointer + " (" + c.formatted + ")";
          } else if (live) {
            live.textContent = "Cited " + c.call_id + " " + c.json_pointer + " = " + c.formatted;
          }
        });
        body.appendChild(btn);
      } else if (part) {
        body.appendChild(document.createTextNode(part));
      }
    }
    card.appendChild(body);

    if (rec.draft && rec.draft.yaml) {
      const box = el("div", "yaml-box");
      const yHead = el("div", "yaml-head");
      const kindLbl = rec.draft.kind === "phases" ? "slurm.phases" : "extract";
      yHead.appendChild(el("span", null, "DRAFT · " + kindLbl + " · not applied" + (rec.draft.verified_locally ? " · verified locally" : "")));
      const copyBtn = el("button", "btn", "Copy YAML");
      copyBtn.type = "button";
      copyBtn.addEventListener("click", () => copyText(rec.draft.yaml, copyBtn));
      yHead.appendChild(copyBtn);
      box.appendChild(yHead);
      box.appendChild(el("pre", null, rec.draft.yaml));
      if (rec.draft.verification_summary) {
        const det = el("details");
        det.appendChild(el("summary", null, "Inspect rule verification"));
        det.appendChild(el("p", "adaptive-note", rec.draft.verification_summary));
        box.appendChild(det);
      }
      card.appendChild(box);
    }

    if ((rec.tool_calls || []).length > 0) {
      const det = el("details");
      det.appendChild(el("summary", null, "What was sent? (" + rec.tool_calls.length + " read-only tool call" + (rec.tool_calls.length === 1 ? ")" : "s)")));
      const tbl = el("table");
      const thead = el("thead");
      const hr = el("tr");
      for (const h of ["call_id", "tool", "args", "bytes", "log text sent"]) hr.appendChild(el("th", null, h));
      thead.appendChild(hr);
      tbl.appendChild(thead);
      const tbody = el("tbody");
      for (const tc of rec.tool_calls) {
        const tr = el("tr");
        tr.appendChild(el("td", "mono", tc.call_id));
        tr.appendChild(el("td", "mono", tc.tool));
        tr.appendChild(el("td", "mono", tc.args_summary));
        tr.appendChild(el("td", "num", tc.payload_bytes));
        tr.appendChild(el("td", "mono", tc.included_log_text ? "yes" : "no"));
        tbody.appendChild(tr);
      }
      tbl.appendChild(tbody);
      det.appendChild(tbl);
      card.appendChild(det);
    }
    host.appendChild(card);
  }
}
