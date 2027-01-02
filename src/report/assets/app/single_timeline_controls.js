// Synchronized timeline shell, zoom/brush controls, phase ribbon, event
// markers, idle-span detection, and scalar application metric grid.

function createSingleRunTimelineControls(ctx) {
  const {
    model, summary, sampling, spanS, isLive, relLabel, relRange, utcStamp,
    dt, nyquist, time, idleThresh, hasCpu, sampled, phaseRowFor,
    phaseEnergyText, startupIncomplete, cpuOnlyRun, main
  } = ctx;
  // Main synchronized timeline card.
  const tlCard = el("section", "card");
  tlCard.tabIndex = 0;
  tlCard.setAttribute("role", "group");
  tlCard.setAttribute("aria-label", "Synchronized telemetry and phase timeline");
  const tlHead = el("div", "card-head");
  tlHead.appendChild(el("h2", null, "Synchronized Telemetry & Phase Timeline"));
  const tlTools = el("div", "tl-tools");
  const zoomChip = el("span", "zoom-chip hidden");
  zoomChip.setAttribute("role", "status");
  const zoomLabel = el("span", "zoom-chip-label");
  const zoomReset = el("button", "zoom-reset", "Reset");
  zoomReset.type = "button";
  zoomReset.title = "Show the whole run again (0, Esc or double-click a chart)";
  zoomChip.appendChild(zoomLabel);
  zoomChip.appendChild(zoomReset);
  tlTools.appendChild(zoomChip);
  const kbdPop = el("details", "kbd-pop");
  kbdPop.appendChild(el("summary", null, "? Shortcuts"));
  const kbdBody = el("div", "kbd-pop-body");
  for (const [k, d] of [
    ["drag", "Select a time window"],
    ["z", "Zoom to the selection"],
    ["0 / Esc", "Reset zoom & selection"],
    ["double-click", "Reset zoom"],
    ["← / →", "Step cursor across samples"],
    ["[ / ]", "Jump to previous / next phase"],
    ["g", "Jump to next telemetry gap"],
    ["?", "Show or hide these shortcuts"]
  ]) {
    const kc = el("span");
    kc.appendChild(el("kbd", null, k));
    kbdBody.appendChild(kc);
    kbdBody.appendChild(el("span", null, d));
  }
  kbdPop.appendChild(kbdBody);
  tlTools.appendChild(kbdPop);
  // `?` opens and closes the list from anywhere on the page, as its button
  // says; a press or a click anywhere else closes it.
  document.addEventListener("keydown", e => {
    if (e.key !== "?" || e.ctrlKey || e.metaKey || e.altKey) return;
    const t = e.target;
    if (t && (t.tagName === "INPUT" || t.tagName === "SELECT" || t.tagName === "TEXTAREA" || t.isContentEditable)) return;
    e.preventDefault();
    kbdPop.open = !kbdPop.open;
    if (kbdPop.open) kbdBody.scrollIntoView({ block: "nearest" });
  });
  document.addEventListener("mousedown", e => {
    if (kbdPop.open && !kbdPop.contains(e.target)) kbdPop.open = false;
  }, true);
  tlHead.appendChild(tlTools);
  tlCard.appendChild(tlHead);
  if (main) main.appendChild(tlCard);

  const charts = [];
  const ticks = model.ticks || [];
  const xs = ticks.map(t => t.rel_s);
  const gpuY = ticks.map(t => t.gpu_util_mean_pct);
  const gpuMin = ticks.map(t => t.gpu_util_min_pct);
  const gpuMax = ticks.map(t => t.gpu_util_max_pct);
  const vramGibY = ticks.map(t => t.vram_used_mib == null ? null : (t.vram_used_mib / 1024.0));
  const pwrY = ticks.map(t => t.gpu_power_total_w);
  const cpuY = ticks.map(t => t.cpu_util_mean_pct);
  const hasSpread = ticks.some(t => t.gpu_util_min_pct != null && t.gpu_util_max_pct != null && (t.gpu_util_max_pct - t.gpu_util_min_pct) > 0.5);
  const drawer = ctx.mounts.brushDrawer;

  // Telemetry gaps: stretches nobody observed (merged coverage windows), and
  // stretches in which fewer nodes reported than in the rest of the run
  // (never idle, and no fleet sum is drawn in them).
  const outageSpans = [];
  for (const cw of (model.coverage_windows || [])) {
    if (cw.observed_fraction > 0 || !(cw.end_rel_s > cw.start_rel_s)) continue;
    const last = outageSpans[outageSpans.length - 1];
    if (last && Math.abs(last.end - cw.start_rel_s) < 1e-6) last.end = Math.max(last.end, cw.end_rel_s);
    else outageSpans.push({ start: cw.start_rel_s, end: cw.end_rel_s });
  }
  const toPartialSpans = list => (list || []).filter(p => p.end_rel_s > p.start_rel_s).map(p => ({
    start: p.start_rel_s,
    end: p.end_rel_s,
    nodes: p.expected_nodes > 0 ? (p.observed_nodes + " of " + p.expected_nodes + " nodes") : "some nodes"
  }));
  const partialSpans = toPartialSpans(model.partial_telemetry);
  const inSortedSpan = (spans, rel) => {
    let lo = 0, hi = spans.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (spans[mid].end <= rel) lo = mid + 1;
      else hi = mid;
    }
    return lo < spans.length && rel >= spans[lo].start && rel < spans[lo].end;
  };
  const inPartialSpan = rel => inSortedSpan(partialSpans, rel);
  // A chart is hatched by the collector that feeds it. The spans above are
  // those of the primary collector (GPU unless the run has none); the CPU
  // chart has its own, so a gap of the GPU collector alone never reaches it.
  const cpuGaps = model.cpu_telemetry_gaps || {};
  const cpuOutageSpans = (cpuGaps.outages || []).filter(g => g.end_rel_s > g.start_rel_s).map(g => ({ start: g.start_rel_s, end: g.end_rel_s }));
  const cpuPartialSpans = toPartialSpans(cpuGaps.partial);
  const overlapsAny = (g, spans) => spans.some(sp => sp.start < g.end && sp.end > g.start);
  const primaryCollector = ((model.coverage_windows || [])[0] || {}).collector || "gpu";
  const primaryTelemetry = (primaryCollector === "gpu" || primaryCollector === "cpu" ? primaryCollector.toUpperCase() : primaryCollector) + " telemetry";
  // Every stretch some chart hatches, for the gap shortcut.
  const gapSpans = outageSpans.concat(partialSpans)
    .concat(cpuOutageSpans.filter(g => !overlapsAny(g, outageSpans)))
    .concat(cpuPartialSpans.filter(g => !overlapsAny(g, partialSpans)))
    .sort((a, b) => a.start - b.start);
  const partialNodesLabel = partialSpans.length && partialSpans.every(sp => sp.nodes === partialSpans[0].nodes) ? partialSpans[0].nodes : "some nodes";

  // The visible time window of the timeline, in seconds after the first
  // sample. Every chart and every time-aligned track follows it.
  const view = { lo: 0, hi: spanS };
  const isZoomed = () => view.lo > 0 || view.hi < spanS;
  let selection = null;
  function applyTimeWindow(lo, hi) {
    view.lo = Math.max(0, Math.min(lo, hi));
    view.hi = Math.min(spanS, Math.max(lo, hi));
    if (!(view.hi - view.lo >= 1)) { view.lo = 0; view.hi = spanS; }
    charts.forEach(c => c.setScale("x", { min: view.lo, max: view.hi }));
    time.layout(view.lo, view.hi);
    fitPhaseLabels();
    placeEvents();
    zoomChip.classList.toggle("hidden", !isZoomed());
    zoomLabel.textContent = "Zoomed " + relRange(view.lo, view.hi);
  }
  function clearSelection() {
    selection = null;
    if (drawer) drawer.classList.add("hidden");
    charts.forEach(c => c.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false));
  }
  function resetZoom() {
    clearSelection();
    applyTimeWindow(0, spanS);
  }
  function zoomToSelection() {
    if (!selection) return;
    const target = selection;
    charts.forEach(c => c.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false));
    applyTimeWindow(target[0], target[1]);
    showBrushWindow(target[0], target[1]);
  }
  zoomReset.addEventListener("click", resetZoom);
  // Shortens the label of a phase to what fits in its segment: the energy goes
  // first, then the duration, then the end of the name. A number is never cut.
  // On a narrow page the segments carry numbers and a list below names them.
  function fitPhaseLabels() {
    const narrow = isNarrowPage();
    phaseSegs.forEach(({ seg, nameSpan, metaSpan, name, duration, energy }, idx) => {
      if (seg.classList.contains("off-window")) return;
      seg.classList.toggle("narrow", seg.clientWidth < 24);
      const show = (label, meta) => {
        nameSpan.textContent = label;
        metaSpan.textContent = meta;
        metaSpan.classList.toggle("hidden", !meta);
      };
      const fits = () => !(nameSpan.offsetWidth + (metaSpan.offsetWidth ? metaSpan.offsetWidth + 5 : 0) > seg.clientWidth - (narrow ? 4 : 16));
      if (narrow) {
        show(String(idx + 1), "");
        if (!fits()) show("", "");
        return;
      }
      for (const meta of [energy ? duration + " · " + energy : null, duration, ""]) {
        if (meta == null) continue;
        show(name, meta);
        if (fits()) return;
      }
      for (let keep = name.length - 1; keep >= 2; keep--) {
        show(name.slice(0, keep).trimEnd() + "…", "");
        if (fits()) return;
      }
      show("", "");
    });
  }
  if (typeof window !== "undefined") window.addEventListener("resize", () => { fitPhaseLabels(); placeEvents(); });

  // Statistics of the selected window, from the same integration as the
  // self-check: they equal `hpc-compose stats --window` for that window.
  const integratorInput = decodeIntegratorInput(model);
  let shownWindowKey = null;
  function showBrushWindow(minRel, maxRel, laneKey) {
    const t0 = Math.round(model.t0_unix + minRel);
    const t1 = Math.max(t0 + 1, Math.round(model.t0_unix + maxRel));
    const from = t0 - model.t0_unix, to = t1 - model.t0_unix;
    selection = [from, to];
    const zoomedHere = isZoomed() && Math.abs(view.lo - from) < 1 && Math.abs(view.hi - to) < 1;
    const key = from + ".." + to + (zoomedHere ? "z" : "") + (laneKey || "");
    if (!drawer) return;
    if (key === shownWindowKey && !drawer.classList.contains("hidden")) return;
    shownWindowKey = key;
    drawer.classList.remove("hidden");
    drawer.textContent = "";
    const win = integrateRun(integratorInput.samples, integratorInput.events, {
      idleThresholdPct: summary.idle_gpu_threshold_pct == null ? idleThresh : summary.idle_gpu_threshold_pct,
      samplerIntervalSeconds: integratorInput.samplerIntervalSeconds,
      wallSeconds: summary.wall_seconds,
      executionSpanRelS: integratorInput.executionSpanRelS,
      cpuSampleRelS: integratorInput.cpuSampleRelS,
      legacyCoverageFraction: integratorInput.legacyCoverageFraction,
      names: integratorInput.names,
      supportsAllocationConclusions: model.supports_allocation_conclusions !== false,
      totalsEvidence: (model.totals_evidence || {}).gpu_energy,
      window: [from, to]
    });
    const head = el("div", "drawer-head");
    const title = el("div", "drawer-title");
    title.appendChild(document.createTextNode("Selection "));
    const rangeEl = el("span", "mono", relRange(from, to));
    rangeEl.title = utcStamp(t0) + " – " + utcStamp(t1);
    title.appendChild(rangeEl);
    title.appendChild(document.createTextNode(" · " + fmtDur(to - from)));
    head.appendChild(title);
    const quotedJobId = shellQuote(model.job_id);
    const cliCmd = isLive
      ? ("hpc-compose stats --job-id " + quotedJobId + " --summary --window " + t0 + ".." + t1)
      : ("hpc-compose stats --archive-root " + shellQuote(model.archive_label) + " --job-id " + quotedJobId + " --summary --window " + t0 + ".." + t1);
    const actions = el("div", "drawer-actions");
    const zoomBtn = el("button", "btn btn-sm", zoomedHere ? "Reset zoom" : "Zoom to selection");
    zoomBtn.type = "button";
    zoomBtn.title = zoomedHere ? "Show the whole run again (0)" : "Show only this window in every chart and track (z)";
    zoomBtn.addEventListener("click", zoomedHere ? resetZoom : zoomToSelection);
    actions.appendChild(zoomBtn);
    const copyBtn = el("button", "btn btn-sm", "Copy CLI for this window");
    copyBtn.type = "button";
    copyBtn.title = cliCmd;
    copyBtn.addEventListener("click", () => copyText(cliCmd, copyBtn));
    actions.appendChild(copyBtn);
    const closeBtn = el("button", "btn btn-sm", "Close");
    closeBtn.type = "button";
    closeBtn.title = "Clear the selection (Esc also resets the zoom)";
    closeBtn.addEventListener("click", clearSelection);
    actions.appendChild(closeBtn);
    head.appendChild(actions);
    drawer.appendChild(head);
    const statsRow = el("div", "drawer-stats");
    const stat = (label, value, unit, title) => {
      const d = el("div", "dstat");
      d.appendChild(el("span", "dstat-l", label));
      const v = el("span", "dstat-v", value);
      if (unit && value !== ND) v.appendChild(el("span", "unit", " " + unit));
      if (title) d.title = title;
      d.appendChild(v);
      statsRow.appendChild(d);
    };
    const util = win.gpu_util_pct || {};
    const winEvidence = win.allocation_evidence || "complete";
    const suppressTotals = winEvidence === "partial_node_scope";
    const lbPrefix = winEvidence === "lower_bound" ? (GE + " ") : "";
    // CPU readings of the window, from the chart's per-tick means; like the
    // GPU statistics, a reading at the selection's end belongs to what follows.
    const cpuIn = ticks.filter(t => {
      if (t.cpu_util_mean_pct == null) return false;
      if (t.bucket) {
        const bucketStart = t.bucket.start_unix - model.t0_unix;
        const bucketEnd = t.bucket.end_unix - model.t0_unix;
        return bucketStart < to && bucketEnd >= from;
      }
      return t.rel_s >= from && t.rel_s < to;
    }).map(t => t.cpu_util_mean_pct);
    const cpuMean = cpuIn.length ? cpuIn.reduce((a, b) => a + b, 0) / cpuIn.length : null;
    const cpuPeak = cpuIn.length ? maxOf(cpuIn, -Infinity) : null;
    const cpuStat = () => stat(
      model.prebucketed ? "CPU mean · bucket peak (buckets)" : "CPU mean · peak (samples)",
      cpuMean == null ? ND : (cpuMean.toFixed(1) + "% · " + cpuPeak.toFixed(0) + "%"),
      null,
      model.prebucketed
        ? (plural(cpuIn.length, "bucket", "buckets") + " in this window, mean of bucket averages (peaks smoothed)")
        : (plural(cpuIn.length, "CPU sample", "CPU samples") + " in this window, mean of all nodes per sample")
    );
    const rawIntegratorOmitted = !integratorInput.samples.length && !cpuOnlyRun && ticks.some(t => t.gpu_util_mean_pct != null);
    if (rawIntegratorOmitted) {
      drawer.appendChild(el(
        "p",
        "drawer-lead",
        "Raw per-device telemetry samples were omitted to keep this compact HTML report small, so in-browser window integration is unavailable for these " + fmtDur(to - from) + ". Use the CLI command below to compute exact statistics for this window."
      ));
      if (cpuIn.length) {
        cpuStat();
        drawer.appendChild(statsRow);
      }
      const note = el("div", "drawer-note");
      note.appendChild(document.createTextNode("Compute exact window statistics via CLI:"));
      note.appendChild(el("code", null, cliCmd));
      drawer.appendChild(note);
      return;
    }
    // A window nobody observed has no statistics, only the readings around it.
    const noGpu = cpuOnlyRun || (util.mean == null && !(win.observed_seconds > 0));
    const nothingObserved = noGpu && cpuIn.length === 0;
    if (noGpu && !cpuOnlyRun || nothingObserved) {
      const lead = el("p", "drawer-lead", (nothingObserved ? "No telemetry during these " : "No GPU telemetry during these ") + fmtDur(to - from) + (nothingObserved ? "." : "; the CPU was sampled."));
      const next = ticks.find(t => t.rel_s >= to && (cpuOnlyRun ? t.cpu_util_mean_pct != null : t.gpu_util_mean_pct != null));
      if (next) {
        const reading = cpuOnlyRun ? ("CPU " + next.cpu_util_mean_pct.toFixed(1) + "%") : ("GPU " + next.gpu_util_mean_pct.toFixed(1) + "%");
        lead.appendChild(document.createTextNode(" The first reading after it: " + reading + " at " + relLabel(next.rel_s) + "."));
      }
      drawer.appendChild(lead);
    }
    if (cpuOnlyRun || laneKey === "cpu") cpuStat();
    if (!noGpu) {
      const whParts = (win.gpu_energy_wh == null || suppressTotals) ? [ND, ""] : fmtEnergy(win.gpu_energy_wh).split(" ");
      stat("GPU mean · p95 (time-weighted)", util.mean == null ? ND : (util.mean.toFixed(1) + "% · " + util.p95.toFixed(0) + "%"), null,
        util.mean == null ? "No GPU utilization was observed in this window" : null);
      stat(
        "GPU energy",
        whParts[0] === ND ? ND : (lbPrefix + whParts[0]),
        whParts[1],
        suppressTotals
          ? "Not stated: allocation only partly observed in this window"
          : (winEvidence === "lower_bound" ? "Lower bound: telemetry has gaps in this window" : null)
      );
      stat("Mean power per GPU", win.gpu_power_mean_w == null ? ND : win.gpu_power_mean_w.toFixed(0), "W");
      const idleParts = (win.idle_gpu_seconds == null || suppressTotals) ? [ND, ""] : fmtGpuTime(win.idle_gpu_seconds).split(" ");
      stat(
        "Idle GPU time",
        idleParts[0] === ND ? ND : (lbPrefix + idleParts[0]),
        idleParts[1],
        suppressTotals
          ? "Not stated: allocation only partly observed in this window"
          : (win.idle_gpu_seconds != null ? (fmtHms(win.idle_gpu_seconds) + " of GPU-time" + (winEvidence === "lower_bound" ? " (lower bound)" : "")) : null)
      );
    }
    // Observed seconds are node-time: a stretch half the nodes reported
    // counts half.
    stat("Node-time covered", win.observed_seconds == null ? ND : (fmtDur(win.observed_seconds) + " of " + fmtDur(to - from)), null,
      "Seconds of the selection weighted by the share of nodes that reported");
    if (!noGpu) stat("GPU ticks", String(util.sample_count || 0), null, "GPU utilization readings the statistics above use");
    if (!cpuOnlyRun && hasCpu && laneKey !== "cpu" && cpuIn.length) cpuStat();
    drawer.appendChild(statsRow);
    const note = el("div", "drawer-note");
    const evidenceNote = suppressTotals
      ? "Allocation only partly observed in this window: totals suppressed · "
      : (winEvidence === "lower_bound" ? "Lower-bound telemetry in this window (gaps excluded) · " : "");
    note.appendChild(document.createTextNode(evidenceNote + "Computed in the browser by the rules of"));
    note.appendChild(el("code", null, cliCmd));
    drawer.appendChild(note);
  }

  function selectChartWindow(a, b) {
    // A window outside a zoomed view would select nothing visible.
    const needsReset = isZoomed() && (a < view.lo || b > view.hi);
    if (needsReset) applyTimeWindow(0, spanS);
    const placeBrush = () => {
      charts.forEach(c => {
        const l = c.valToPos(a, "x");
        const r = c.valToPos(b, "x");
        c.setSelect({ left: l, width: Math.max(2, r - l), top: 0, height: c.over.clientHeight }, false);
      });
    };
    // After resetting zoom, wait for uPlot to commit the new x-scale before
    // mapping values to brush pixel coordinates.
    if (needsReset && typeof requestAnimationFrame === "function") {
      requestAnimationFrame(placeBrush);
    } else {
      placeBrush();
    }
    showBrushWindow(a, b);
  }
  ctx.highlightWindow = (a, b) => {
    selectChartWindow(a, b);
    if (tlCard.scrollIntoView) tlCard.scrollIntoView({ behavior: "auto", block: "start" });
  };

  // Unified plot container so the phase ribbon, event markers, uPlot canvases
  // and state track always share one measured plot width on narrow viewports.
  const tlInner = el("div", "tl-inner");
  const initialPlotWidth = cardPlotWidth(tlCard);
  tlInner.style.width = initialPlotWidth + "px";
  tlCard.appendChild(tlInner);

  // Aligned interactive Phase Ribbon & Event Marker Strip.
  const mainPhases = (model.phase_bands || []).filter(b => b.track === "main");
  const phaseSegs = [];
  // A track with its name in the left gutter, beside the chart axes.
  const trackRow = (label, track) => {
    const row = el("div", "track-row");
    const name = el("span", "gutter-label", label);
    name.setAttribute("aria-hidden", "true");
    row.appendChild(name);
    row.appendChild(track);
    return row;
  };
  let evTrack = null, evLegend = null;
  // Event markers of the visible window. Markers that would sit closer than
  // EVENT_MERGE_PX share one, which counts them and shows the most severe
  // kind among them; the legend explains only what is drawn.
  function placeEvents() {
    if (!evTrack) return;
    const EVENT_MERGE_PX = 14;
    const RANK = { ordinary: 0, overrun: 1, failure: 2 };
    const px = Math.max(120, cardPlotWidth(tlCard) - yGutter() - plotPadRight()) / Math.max(1e-9, view.hi - view.lo);
    const groups = [];
    for (const e of timelineEvents) {
      if (e.rel < view.lo || e.rel > view.hi) continue;
      const last = groups[groups.length - 1];
      const mid = last ? (last.items[0].rel + last.items[last.items.length - 1].rel) / 2 : 0;
      if (last && (e.rel - mid) * px < EVENT_MERGE_PX) {
        last.items.push(e);
        if (RANK[e.kind] > RANK[last.kind]) last.kind = e.kind;
      } else {
        groups.push({ kind: e.kind, items: [e] });
      }
    }
    evTrack.textContent = "";
    const glyphs = { ordinary: "◆", overrun: "▲", failure: "●" };
    const shown = { count: null, ordinary: false, overrun: false, failure: false };
    for (const g of groups) {
      const n = g.items.length, first = g.items[0], last = g.items[n - 1];
      const text = n === 1 ? glyphs[g.kind] : (g.kind === "ordinary" ? String(n) : glyphs[g.kind] + n);
      const m = el("span", "ev-mark" + (g.kind === "overrun" ? " overrun" : (g.kind === "failure" ? " fail" : "")) + (n > 1 ? " ev-group" : ""), text);
      const describe = e => relLabel(e.rel) + " · " + utcStamp(e.ev.ts_unix) + " · " + e.ev.kind + (e.ev.service ? " · " + e.ev.service : "") + (e.ev.phase ? " (" + e.ev.phase + ")" : "");
      m.title = n > 1
        ? (n + " events · " + relRange(first.rel, last.rel) + " · " + Array.from(new Set(g.items.map(e => e.ev.kind))).join(", "))
        : describe(first);
      m.style.left = ((((first.rel + last.rel) / 2 - view.lo) / (view.hi - view.lo)) * 100).toFixed(4) + "%";
      evTrack.appendChild(m);
      if (g.kind !== "ordinary" || n === 1) shown[g.kind] = true;
      if (g.kind === "ordinary" && n > 1 && shown.count == null) shown.count = n;
    }
    const keys = [];
    if (shown.ordinary) keys.push("◆ event");
    if (shown.count != null) keys.push(shown.count + " = " + (NUMBER_WORDS[shown.count] || shown.count) + " events");
    if (shown.overrun) keys.push("▲ overrun");
    if (shown.failure) keys.push("● failure");
    evLegend.textContent = keys.join(" · ");
  }
  if (mainPhases.length > 0) {
    const pTrack = el("div", "phase-track");
    const phaseKeys = el("ol", "phase-legend");
    mainPhases.forEach((b, idx) => {
      const seg = el("button", "phase-seg" + (idx % 2 === 1 ? " odd" : "") + (b.overrun ? " overrun" : ""));
      seg.type = "button";
      const label = phaseDisplayName(b.name, startupIncomplete);
      const name = (b.overrun ? "▲ " : "") + label;
      const duration = fmtDur(b.duration_seconds);
      const energy = phaseEnergyText(b.gpu_energy_wh, phaseRowFor(b.track, b.name));
      // The accessible name starts with the visible label and goes on with
      // what a short segment has no room for.
      const facts = relRange(b.start_rel_s, b.end_rel_s) + (b.expect_idle_gpu ? ", planned idle" : "") + (b.overrun ? ", overrun" : "") + (label !== b.name ? ", phase " + b.name : "");
      const full = name + " " + duration + (energy ? " · " + energy : "") + ", " + facts;
      seg.title = full;
      seg.setAttribute("aria-label", full);
      const nameSpan = el("span", "p-name", name);
      const metaSpan = el("span", "p-meta", duration + (energy ? " · " + energy : ""));
      seg.appendChild(nameSpan);
      seg.appendChild(metaSpan);
      seg.addEventListener("click", () => selectChartWindow(b.start_rel_s, b.end_rel_s));
      pTrack.appendChild(time.span(seg, b.start_rel_s, b.end_rel_s));
      phaseSegs.push({ seg, nameSpan, metaSpan, name, duration, energy });
      const key = el("li", b.overrun ? "overrun" : null);
      const mark = el("span", "phase-key", String(idx + 1));
      mark.setAttribute("aria-hidden", "true");
      key.appendChild(mark);
      key.appendChild(document.createTextNode(name + " " + duration));
      phaseKeys.appendChild(key);
    });
    tlInner.appendChild(trackRow("Phases", pTrack));
    tlInner.appendChild(phaseKeys);
  }
  const timelineEvents = (model.events || [])
    .map(ev => ({ ev, rel: ev.ts_unix - model.t0_unix, kind: eventKind(ev) }))
    .filter(e => e.rel >= 0 && e.rel <= spanS)
    .sort((a, b) => a.rel - b.rel);
  if (timelineEvents.length > 0) {
    evTrack = el("div", "event-track");
    evTrack.setAttribute("role", "img");
    evTrack.setAttribute("aria-label", plural(timelineEvents.length, "event", "events") + " along the run; listed under Lifecycle & phase events below");
    evLegend = el("div", "event-legend");
    tlInner.appendChild(trackRow("Events", evTrack));
    tlInner.appendChild(evLegend);
  }

  // Declared and undeclared idle spans for the GPU lane wash and the state
  // track. A tick only some nodes reported says nothing about the fleet being
  // idle, and expected-idle phases are intersected with measured idle spans.
  const idleSpans = [];
  const declaredIdleSpans = [];
  let curIdle = null, curDeclaredIdle = null;
  for (let i = 0; i + 1 < ticks.length; i++) {
    const a = ticks[i], b = ticks[i + 1];
    const measuredIdle = a.gpu_util_mean_pct != null && a.gpu_util_mean_pct <= idleThresh && !inPartialSpan(a.rel_s);
    const inDeclared = (model.phase_bands || []).some(p => p.expect_idle_gpu && a.ts_unix >= p.start_unix && a.ts_unix < p.end_unix);
    const isUndec = measuredIdle && !inDeclared;
    const isDec = measuredIdle && inDeclared;
    if (isUndec) {
      if (curIdle && Math.abs(curIdle[1] - a.rel_s) < 1e-6) curIdle[1] = b.rel_s;
      else { if (curIdle) idleSpans.push(curIdle); curIdle = [a.rel_s, b.rel_s]; }
    } else if (curIdle) {
      idleSpans.push(curIdle); curIdle = null;
    }
    if (isDec) {
      if (curDeclaredIdle && Math.abs(curDeclaredIdle[1] - a.rel_s) < 1e-6) curDeclaredIdle[1] = b.rel_s;
      else { if (curDeclaredIdle) declaredIdleSpans.push(curDeclaredIdle); curDeclaredIdle = [a.rel_s, b.rel_s]; }
    } else if (curDeclaredIdle) {
      declaredIdleSpans.push(curDeclaredIdle); curDeclaredIdle = null;
    }
  }
  if (curIdle) idleSpans.push(curIdle);
  if (curDeclaredIdle) declaredIdleSpans.push(curDeclaredIdle);

  const samplingNote = el("div", "sampling-note",
    !sampled
      ? ""
      : ("Sampled every " + fmtSecs(dt) + " (median " + (sampling.median_dt_s ? sampling.median_dt_s.toFixed(1) + "s" : ND)
        + ", " + plural(sampling.sample_count || 0, "sample", "samples") + ") · changes shorter than " + fmtSecs(nyquist) + " can be missed · UTC"
        + (model.prebucketed ? " · display pre-bucketed from " + model.raw_tick_count + " ticks" : "")));
  samplingNote.title = (summary.parsed_jsonl_lines || 0) + " telemetry rows read, " + (summary.skipped_jsonl_lines || 0) + " skipped";
  const appMetrics = model.app_metrics || [];
  const validTimePts = m => (m.points || []).filter(p => p.rel_s != null && p.value != null && isFinite(p.value));
  const isTimeSeries = m => m.time_basis !== "step_indexed" && validTimePts(m).length >= 2;
  const isStepSeries = m => !isTimeSeries(m) && (m.points || []).length >= 2;
  const timeAlignedApp = appMetrics.filter(isTimeSeries);
  const stepIndexedApp = appMetrics.filter(isStepSeries);
  const scalarApp = appMetrics.filter(m => (m.points || []).length === 1);
  const APP_COLORS = ["--series-3", "--series-4", "--series-0", "--series-2", "--series-1"];
  const buildScalarAppGrid = (metrics, colorOffset, onJump) => {
    const grid = el("div", "app-scalar-grid");
    metrics.forEach((metric, i) => {
      const colorVar = APP_COLORS[(colorOffset + i) % APP_COLORS.length];
      const pt = (metric.points || [])[0] || {};
      const jumpable = onJump && pt.rel_s != null && isFinite(pt.rel_s);
      const card = el(jumpable ? "button" : "div", "app-scalar-card" + (jumpable ? " clickable" : ""));
      if (jumpable) card.type = "button";
      const nameRow = el("div", "app-scalar-name");
      const pip = el("span", "lane-pip");
      pip.style.background = "var(" + colorVar + ")";
      nameRow.appendChild(pip);
      const dirArrow = metric.direction === "lower_is_better" ? " ↓" : (metric.direction === "higher_is_better" ? " ↑" : "");
      nameRow.appendChild(document.createTextNode(metric.name + dirArrow));
      card.appendChild(nameRow);
      card.appendChild(el("div", "app-scalar-val", fmtAppVal(metric.last, metric.unit)));
      const meta = [];
      if (pt.rel_s != null && isFinite(pt.rel_s)) meta.push("@ " + relLabel(pt.rel_s));
      if (pt.step != null) meta.push("step " + pt.step);
      if (metric.service) meta.push(metric.service);
      meta.push(metric.source === "sidecar" ? "sidecar" : "log extract");
      meta.push("n=1");
      card.appendChild(el("div", "app-scalar-meta", meta.join(" · ")));
      if (jumpable) {
        card.title = "Recorded at " + relLabel(pt.rel_s) + " · click to jump cursor on timeline";
        card.addEventListener("click", () => onJump(pt.rel_s));
      }
      grid.appendChild(card);
    });
    return grid;
  };

  return {
    tlCard,
    kbdPop,
    charts,
    ticks,
    xs,
    gpuY,
    gpuMin,
    gpuMax,
    vramGibY,
    pwrY,
    cpuY,
    hasSpread,
    outageSpans,
    partialSpans,
    inSortedSpan,
    inPartialSpan,
    cpuOutageSpans,
    cpuPartialSpans,
    overlapsAny,
    primaryTelemetry,
    gapSpans,
    partialNodesLabel,
    view,
    isZoomed,
    applyTimeWindow,
    clearSelection,
    resetZoom,
    zoomToSelection,
    showBrushWindow,
    selectChartWindow,
    tlInner,
    initialPlotWidth,
    mainPhases,
    idleSpans,
    declaredIdleSpans,
    samplingNote,
    appMetrics,
    timeAlignedApp,
    stepIndexedApp,
    scalarApp,
    APP_COLORS,
    buildScalarAppGrid,
    cursorIdx: 0
  };
}
