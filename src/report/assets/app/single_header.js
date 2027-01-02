// Single-run report context builder, header, verdict, KPI strip, diagnostics,
// and service topology card.

function renderSingleRunHeaderAndKpis(model, mounts) {
  const stats = model.stats_output || {};
  const summary = stats.summary || {};
  const sched = stats.scheduler || {};
  const rawState = sched.state || "";
  const stateKnown = rawState && rawState.toLowerCase() !== "unknown";
  const failed = sched.failed === true;
  const sampling = model.sampling || {};
  const pcts = model.percentiles || {};
  const diagnostics = model.diagnostics || [];
  const covKnown = summary.coverage_ratio != null;
  const partial = (covKnown && summary.coverage_ratio < 1) || model.supports_allocation_conclusions === false;
  const spanS = Math.max(1, (model.t_end_unix || 0) - (model.t0_unix || 0));
  const isLive = model.live === true;
  // Under an analysis window every time stays in the run's own clock: the
  // window's first second is `+00:50` of the run, as without `--window`.
  const runSpan = model.run_span_unix || null;
  const relOffset = runSpan ? Math.max(0, (model.t0_unix || 0) - runSpan[0]) : 0;
  const clockSpan = runSpan ? Math.max(1, runSpan[1] - runSpan[0]) : spanS;
  const relLabel = v => fmtRel(v + relOffset, clockSpan);
  const relRange = (a, b) => relLabel(a) + " – " + relLabel(b);
  const utcStamp = unix => fmtDate(unix) + " " + fmtClock(unix) + " UTC";
  const dt = sampling.nominal_dt_s || model.interval_seconds;
  const nyquist = sampling.nyquist_period_s || (2 * dt);
  const time = makeTimeLayout(spanS, relLabel);
  const idleThresh = model.idle_threshold_pct == null ? 5.0 : model.idle_threshold_pct;
  const jobEnded = sched.terminal === true || failed;
  const lanesAll = model.service_lanes || [];
  const failedLanes = lanesAll.filter(l => l.status === "failed");
  const notStartedLanes = lanesAll.filter(l => l.status === "not_started");
  const ticksAll = model.ticks || [];
  // Which device families the run recorded at all.
  const hasGpuUtil = ticksAll.some(t => t.gpu_util_mean_pct != null);
  const hasGpuAny = hasGpuUtil || ticksAll.some(t => t.gpu_power_total_w != null || t.vram_used_mib != null)
    || (model.coverage_windows || []).some(cw => cw.collector === "gpu" && cw.observed_fraction > 0);
  const hasCpu = ticksAll.some(t => t.cpu_util_mean_pct != null);
  const sampled = (sampling.sample_count || 0) > 0;
  // Scope of the GPU numbers when the allocation was only partly observed:
  // they describe the GPUs that reported, not the allocation.
  const gpuNodesObserved = sampling.observed_nodes || 0;
  // A run with gaps but every node reporting is a lower bound, not a part.
  const partialScope = ((model.totals_evidence || {}).gpu_energy === "partial_node_scope")
    || (model.supports_allocation_conclusions === false && gpuNodesObserved > 0 && gpuNodesObserved < (model.expected_nodes || 0));
  const scopeText = partialScope
    ? ("observed GPUs only · " + gpuNodesObserved + " of " + (model.expected_nodes || ND) + " nodes")
    : null;
  // A phase total carries the bound of its own coverage: observed GPUs only
  // when the allocation never reported as a whole, at least this much where
  // the phase has gaps.
  const phaseRowsAll = (stats.phases && stats.phases.phases) || [];
  const phaseRowFor = (track, name) => phaseRowsAll.find(r => r.track === track && r.name === name) || null;
  const phaseBounded = row => !!row && ((row.uncovered_seconds || 0) > 0 || row.degraded_coverage === true);
  const phaseEnergyText = (wh, row) => {
    if (wh == null) return null;
    if (partialScope) return fmtEnergy(wh) + " observed GPUs";
    return (phaseBounded(row) ? GE : "") + fmtEnergy(wh);
  };
  const startupIncomplete = lanesAll.some(l => l.readiness_probe === true && l.ready_rel_s == null);

  const health = model.run_health || null;
  const adequacy = model.sampling_adequacy || null;
  const metricsEnabled = model.metrics_enabled !== false;
  const coarseSampling = adequacy && adequacy.tier === "coarse";

  // Header: unified RunHealth glyph, report mode, health verdict badge, and self-check.
  const glyphEl = mounts.attnGlyph;
  if (glyphEl) {
    let g;
    if (health) {
      g = health.tone === "failed"
        ? [health.glyph || "✗", "glyph-err"]
        : (health.tone === "warning"
          ? [health.glyph || "▲", "glyph-warn"]
          : (health.tone === "progressing"
            ? [health.glyph || "◐", "glyph-info"]
            : [health.glyph || "✓", "glyph-ok"]));
    } else {
      g = failed ? ["✗", "glyph-err"] : (partial ? ["▲", "glyph-warn"] : (covKnown ? ["✓", "glyph-ok"] : ["○", "glyph-muted"]));
    }
    glyphEl.textContent = g[0];
    glyphEl.classList.add(g[1]);
  }
  const modeHost = mounts.modePill;
  if (modeHost) {
    const mode = !isLive
      ? ["▶ ARCHIVE", "pill pill-neutral mode-pill", "Rendered offline from an archived run"]
      : (sched.terminal
        ? ["■ FINAL", "pill pill-neutral mode-pill", "Final report of a finished job"]
        : ["◐ SNAPSHOT", "pill pill-auth mode-pill", "Snapshot of a job that is still running; render again for newer data"]);
    const pill = el("span", mode[1], mode[0]);
    pill.title = mode[2];
    modeHost.appendChild(pill);
  }
  const stBadge = mounts.statusBadge;
  if (stBadge && (stateKnown || (health && health.short_reason))) {
    const label = (health && health.short_reason) ? health.short_reason : rawState;
    const badgeCls = (health ? health.tone === "failed" : failed)
      ? "pill pill-err"
      : ((health && health.tone === "warning") ? "pill pill-warn" : "pill pill-neutral");
    stBadge.appendChild(el("span", badgeCls, label));
  }
  const verBadge = mounts.verifyBadge;
  const ver = verifySingleRun(model);
  if (verBadge) {
    if (!ver.verified) {
      verBadge.appendChild(el("span", "pill pill-err", "✗ browser ≠ Rust integrator: " + ver.diffs.join("; ")));
    } else if (ver.skipped) {
      verBadge.appendChild(el("span", "pill pill-neutral", "○ self-check skipped: " + ver.reason));
    } else {
      const ok = el("span", "pill pill-ok", ver.uptimeChecked
        ? "✓ Same result recomputed in the browser"
        : "✓ Same result recomputed in the browser (uptime unchecked)");
      ok.title = "Checks the arithmetic, not the accuracy of the sensor or sampling. " + (ver.uptimeChecked
        ? "Recomputed GPU energy, idle GPU time, GPU utilization and telemetry uptime from the raw samples; every value equals hpc-compose stats."
        : "Recomputed GPU energy, idle GPU time and GPU utilization from the raw samples; telemetry uptime was not cross-checked because raw coverage events are absent.");
      verBadge.appendChild(ok);
    }
  }

  // Metadata bar: when the run happened and any skipped telemetry rows.
  // Technical provenance (digest, sampler interval, Nyquist) sits in the context strip below.
  const sub = mounts.subtitle;
  if (sub) {
    const items = [];
    if (model.run_time_label) {
      const when = el("span", "mono", model.run_time_label);
      when.title = model.analysis_window_unix
        ? ("The whole job in UTC, then the analysis window (--window " + model.analysis_window_unix[0] + ".." + model.analysis_window_unix[1] + ") in the job's own clock. Every number below covers the window only.")
        : (model.run_time_basis === "job"
          ? "First service start to the end of the job, in UTC, as the supervisor recorded them: the stretch Wall Time measures."
          : "First to last recorded fact of the run, in UTC: the start or the end of the job itself was not recorded.");
      items.push(when);
    }
    const skipped = summary.skipped_jsonl_lines || 0;
    if (skipped > 0) {
      items.push(el("span", "pill pill-warn", "▲ " + plural(skipped, "row", "rows") + " skipped of " + ((summary.parsed_jsonl_lines || 0) + skipped)));
    }
    appendSeparated(sub, items);
  }

  // Verdict banner: one sentence on outcome, efficiency, and the top issue.
  // Driven by the unified RunHealth reducer: complete
  // runs with a short unobserved tail never get a full-width amber banner.
  const verdictHost = mounts.verdict;
  if (verdictHost && model.verdict_sentence) {
    const critical = diagnostics.some(d => d.severity === "critical") || failedLanes.length > 0;
    const warn = diagnostics.some(d => d.severity === "warn") || notStartedLanes.length > 0;
    const healthWarn = health ? health.show_warning_banner === true : partial;
    const tone = (failed || critical || (health && health.tone === "failed"))
      ? "err"
      : ((healthWarn || warn || coarseSampling) ? "warn" : (sampled ? "ok" : "neutral"));
    const glyph = tone === "err" ? "✗" : (tone === "warn" ? "▲" : (tone === "ok" ? "✓" : "○"));
    const detail = (coarseSampling && adequacy && adequacy.warning) ? adequacy.warning : null;
    fillVerdict(verdictHost, {
      tone,
      glyph,
      headline: model.verdict_sentence,
      detail,
      reasons: []
    });
  }

  // Compute service issues, coverage, and totals once so the context strip,
  // headline metrics, and conditional diagnostics share one source of truth.
  const cpuOnlyRun = !hasGpuAny && hasCpu;
  const lanesByName = new Map((model.service_lanes || []).map(l => [l.service, l]));
  const graph = model.service_graph || { nodes: [], edges: [] };
  const logLabels = new Set((model.log_findings || []).map(f => f.label));
  const serviceIssues = failedLanes.map(l => ({
    service: l.service,
    failed: true,
    log: logLabels.has(l.service),
    title: l.service + " failed" + (l.exit_code != null ? " · exit " + l.exit_code : ""),
    summary: "Ended at " + relLabel(l.end_rel_s) + (l.readiness_probe === true && l.ready_rel_s == null ? " without reporting ready" : "")
      + (l.exit_code != null ? "; exit code " + l.exit_code + " as recorded, which alone does not establish a cause." : ".")
  })).concat(notStartedLanes.map(l => {
    const blockers = blockingUpstreams(l.service, graph, lanesByName);
    return {
      service: l.service,
      failed: false,
      log: false,
      title: l.service + " " + serviceState(l.status, jobEnded)[2],
      summary: (blockers.length ? "It waited on " + blockers.join(", ") + "." : "No start was recorded for it.") + " Its lane is empty: nothing of it ran."
    };
  }));
  const hasIssues = serviceIssues.length > 0 || diagnostics.length > 0;

  const uptime = sampling.telemetry_uptime_pct;
  const unobservedS = summary.uncovered_seconds || 0;
  // One decimal, never rounded up to a full 100%.
  const uptimeFloor = uptime == null ? null : formatUptimePctFloor(uptime, unobservedS);
  const uptimeText = uptimeFloor == null ? null : (uptimeFloor.toFixed(1) + "%");
  const evidence = model.totals_evidence || {};
  const energyEvidence = evidence.gpu_energy || (partial ? "lower_bound" : "complete");
  const idleEvidence = evidence.idle_gpu || (model.supports_allocation_conclusions === false ? "partial_node_scope" : (partial ? "lower_bound" : "complete"));
  const energyTotal = totalByEvidence(energyEvidence, uptimeText);
  const idleTotal = totalByEvidence(idleEvidence, uptimeText);

  const idleS = summary.idle_gpu_seconds;
  let undeclared = null;
  for (const ph of ((stats.phases && stats.phases.phases) || [])) {
    if (ph.track === "main" && ph.undeclared_idle_gpu_seconds != null) undeclared = (undeclared || 0) + ph.undeclared_idle_gpu_seconds;
  }
  const idleShown = idleS != null && idleTotal.stated;
  const idleRule = "busy ≤ " + model.idle_threshold_pct + "%";
  const idlePrecise = idleS == null ? "" : (fmtHms(idleS) + " of GPU-time" + (undeclared != null ? " · " + fmtHms(undeclared) + " unplanned" : "") + " · " + idleRule);

  const obsNodes = sampling.observed_nodes || 0;
  const expNodes = model.expected_nodes || 0;
  const nodesText = (!expNodes || obsNodes > expNodes) ? (obsNodes + (obsNodes === 1 ? " node" : " nodes")) : (obsNodes + "/" + expNodes + " nodes");
  // Align gap/unobserved description strictly with `allocation_evidence`.
  const uptimeGapText = partialScope
    ? ("partial node coverage" + (unobservedS >= 0.5 ? (" · " + fmtDur(unobservedS) + " not measured") : ""))
    : (energyEvidence === "lower_bound"
      ? (unobservedS >= 0.5
        ? (fmtDur(unobservedS) + " not measured")
        : (sampling.largest_gap_s > 0 ? (fmtDur(sampling.largest_gap_s) + " gap") : "telemetry had gaps"))
      : (unobservedS >= 0.5
        ? ("last " + fmtDur(unobservedS) + " after sampler stopped")
        : "complete (no gaps)"));
  const uptimeRatio = summary.coverage_ratio;
  const emptyState = !sampled
    ? { tone: "neutral", text: metricsEnabled ? "No telemetry samples to assess" : "Metrics were off for this run" }
    : (coarseSampling
      ? { tone: "warn", text: (adequacy && adequacy.warning) || "Coarse sampling: short bursts may be missed" }
      : ((energyEvidence === "complete" && !(health && health.show_warning_banner))
        ? { tone: "ok", text: "No telemetry anomalies detected" }
        : { tone: "neutral", text: "No telemetry anomaly in the measured time" + (uptimeRatio != null ? " (" + formatUptimePctFloor(uptimeRatio * 100, summary.uncovered_seconds || 0).toFixed(1) + "% of the run measured)" : " (coverage not recorded)") }));

  // Compact context strip: states telemetry coverage, idle GPU summary, clean
  // diagnostic status, and technical provenance once instead of repeating them on tiles.
  const trustStrip = mounts.trustStrip;
  if (trustStrip) {
    const covPill = el("span", "pill");
    if (!cpuOnlyRun) covPill.setAttribute("data-fact-ptr", "/summary/coverage_ratio");
    if (!sampled && !metricsEnabled) {
      covPill.classList.add("pill-neutral");
      covPill.textContent = "○ Metrics were off for this run";
      covPill.title = "Metrics sampling was disabled for this run.";
    } else if (!sampled || uptime == null || uptimeFloor <= 0) {
      covPill.classList.add("pill-warn");
      covPill.textContent = "▲ Not measured · no telemetry recorded";
      covPill.title = "No telemetry samples were recorded for this run.";
    } else if (partialScope) {
      covPill.classList.add("pill-warn");
      covPill.textContent = "▲ Measured " + uptimeText + " · partial node coverage (" + scopeText + ")";
      covPill.title = "Measured " + uptimeText + " of node-time (" + uptimeGapText + ", " + nodesText + "). Totals are not stated because not all nodes were observed.";
    } else if (energyEvidence === "lower_bound") {
      covPill.classList.add("pill-warn");
      const shortGap = unobservedS >= 0.5
        ? (fmtDur(unobservedS) + " not measured")
        : (sampling.largest_gap_s > 0 ? (fmtDur(sampling.largest_gap_s) + " gap") : "gaps excluded");
      covPill.textContent = "▲ Measured " + uptimeText + " · " + shortGap + " · lower bounds";
      covPill.title = "Measured " + uptimeText + " of the run (" + uptimeGapText + ", " + nodesText + "). Unobserved stretches are excluded, so energy and idle totals are lower bounds.";
    } else {
      const healthyTail = !(health && health.show_warning_banner);
      covPill.classList.add(healthyTail ? "pill-ok" : "pill-warn");
      covPill.textContent = unobservedS >= 0.5
        ? ((healthyTail ? "✓ " : "▲ ") + "Measured " + uptimeText + " of the run (last " + fmtDur(unobservedS) + " after sampler stopped)")
        : ("✓ Measured " + uptimeText + " · complete (no gaps) · " + nodesText);
      covPill.title = "Measured " + uptimeText + " of the run (" + uptimeGapText + ", " + nodesText + ").";
    }
    trustStrip.appendChild(covPill);

    if (coarseSampling && adequacy) {
      const coarsePill = el("span", "pill pill-warn",
        "▲ Coarse sampling (every " + fmtSecs(adequacy.interval_seconds) + ", " + plural(adequacy.sample_count, "sample", "samples") + ")");
      if (adequacy.warning) coarsePill.title = adequacy.warning;
      trustStrip.appendChild(coarsePill);
    }

    if (!cpuOnlyRun && idleS != null) {
      const hasUndeclared = undeclared != null && undeclared > 0;
      const zeroOnPartial = idleEvidence === "lower_bound" && idleS < 0.5;
      const idlePill = el("span", "pill " + (hasUndeclared ? "pill-warn" : "pill-neutral"));
      idlePill.setAttribute("data-fact-ptr", "/summary/idle_gpu_seconds");
      if (zeroOnPartial) {
        idlePill.textContent = "Idle GPU unknown (only " + (uptimeText || "partial") + " measured)";
      } else if (idleShown) {
        const prefix = idleTotal.prefix ? (idleTotal.prefix + " ") : "";
        idlePill.textContent = "Idle GPU " + prefix + fmtGpuTime(idleS) + (hasUndeclared ? (" (" + fmtGpuTime(undeclared) + " unplanned)") : "");
      } else {
        idlePill.textContent = "Idle GPU not stated (partial node coverage)";
      }
      idlePill.title = zeroOnPartial
        ? "Only " + (uptimeText || "part") + " of the run was measured and 0s of idle time appeared in that stretch, so total idle GPU time is unknown."
        : (idleTotal.stated
          ? (idlePrecise + (idleTotal.sub ? " · Stretches without telemetry are left out, so the true total is at least this." : ""))
          : ("Telemetry never covered the whole allocation, so no total is stated. The GPUs that were observed were idle for " + fmtHms(idleS) + " of GPU-time."));
      trustStrip.appendChild(idlePill);
    }

    if (!hasIssues) {
      const diagCls = emptyState.tone === "ok" ? "pill-ok" : (emptyState.tone === "warn" ? "pill-warn" : "pill-neutral");
      const diagText = emptyState.tone === "ok"
        ? "✓ No anomalies"
        : (emptyState.tone === "warn"
          ? "▲ Coarse sampling · bursts may be missed"
          : (sampled ? "○ No anomalies in measured time" : (metricsEnabled ? "○ No telemetry to assess" : "○ Metrics off")));
      const diagPill = el("span", "pill " + diagCls, diagText);
      diagPill.title = emptyState.text;
      trustStrip.appendChild(diagPill);
    }

    const prov = el("span", "context-meta",
      "sha256 " + String(model.dataset_sha256 || "").slice(0, 12) + (sampled ? (" · sampled every " + fmtSecs(dt)) : ""));
    prov.title = "Dataset SHA-256: " + (model.dataset_sha256 || ND)
      + (sampled ? (" · Sampled every " + fmtSecs(dt) + " (changes shorter than " + fmtSecs(nyquist) + " can be missed)") : "")
      + " · " + (summary.parsed_jsonl_lines || 0) + " telemetry rows read";
    trustStrip.appendChild(prov);
  }

  // Headline KPI tiles: four scannable metrics for GPU runs, three for CPU-only runs.
  const kpiHost = mounts.kpiStrip;
  if (kpiHost) kpiHost.classList.add("kpi-run");
  function addKpi(o) {
    if (!kpiHost) return;
    const c = el("div", "kpi");
    if (o.ptr) c.setAttribute("data-fact-ptr", o.ptr);
    if (o.title) c.title = o.title;
    c.appendChild(el("div", "kpi-label", o.label));
    const v = el("div", "kpi-val");
    if (o.prefix) v.appendChild(el("span", "lb", o.prefix));
    v.appendChild(document.createTextNode(o.value));
    if (o.unit) v.appendChild(el("span", "unit", o.unit));
    if (o.second) v.appendChild(el("span", "kpi-second", o.second));
    c.appendChild(v);
    if (o.sub) {
      const s = el("div", "kpi-sub");
      if (o.warn) s.appendChild(el("span", "dot dot-warn"));
      s.appendChild(el("span", null, o.sub));
      c.appendChild(s);
    }
    kpiHost.appendChild(c);
  }
  const wallSub = [];
  if (summary.queue_wait_seconds != null) wallSub.push("queued " + fmtDur(summary.queue_wait_seconds));
  if (summary.time_to_ready_seconds != null) wallSub.push((runSpan ? "job ready after " : "ready after ") + fmtDur(summary.time_to_ready_seconds));
  else if (lanesAll.some(l => l.readiness_probe === true && l.ready_rel_s == null)) wallSub.push("never all ready");
  if (model.analysis_window_unix) {
    // The window is not the job: its length, where it sits, and the job's own wall time.
    addKpi({
      label: "Window (of the job)",
      value: fmtDur(model.wall_seconds),
      sub: [relLabel(0) + "–" + relLabel(spanS) + (model.job_wall_seconds != null ? " of " + fmtDur(model.job_wall_seconds) + " job" : "")].concat(wallSub).join(" · "),
      title: "Wall time of the job inside the analysis window. Every number on this page covers the window only.",
      ptr: "/summary/wall_seconds"
    });
  } else {
    addKpi({ label: "Wall time", value: fmtDur(model.wall_seconds), sub: wallSub.join(" · ") || "start to finish", ptr: "/summary/wall_seconds" });
  }

  // A run without GPU telemetry leads with what it measured: CPU.
  if (cpuOnlyRun) {
    if (kpiHost) kpiHost.classList.remove("kpi-run");
    const cu = summary.cpu_util_pct || {};
    addKpi({
      label: "CPU Utilization",
      value: cu.mean == null ? ND : cu.mean.toFixed(1),
      unit: cu.mean == null ? "" : "%",
      sub: [cu.max != null ? ("node peak " + cu.max.toFixed(0) + "%") : null, plural(sampling.observed_nodes || 0, "node", "nodes"), "every " + fmtSecs(dt)].filter(Boolean).join(" · "),
      title: "Time-weighted mean across nodes; node peak is the busiest single node.",
      ptr: "/summary/cpu_util_pct/mean"
    });
    addKpi({
      label: "Telemetry Uptime",
      value: uptimeFloor == null ? ND : uptimeFloor.toFixed(1),
      unit: uptime == null ? "" : "%",
      sub: uptime == null ? "no telemetry uptime records" : (uptimeGapText + " · " + nodesText),
      warn: uptime != null && (uptimeFloor < 100 || unobservedS > 0),
      ptr: "/summary/coverage_ratio"
    });
  }

  const gu = summary.gpu_util_pct || {};
  const gMean = gu.mean;
  if (!cpuOnlyRun) addKpi({
    label: "GPU Compute",
    value: gMean == null ? ND : gMean.toFixed(1),
    unit: gMean == null ? "" : "%",
    sub: gMean == null ? "no GPU utilization telemetry" : ([gu.p95 != null ? ("p95 " + gu.p95.toFixed(0) + "%") : null, "peak " + (gu.max != null ? gu.max.toFixed(0) + "%" : ND), "idle = busy ≤ " + model.idle_threshold_pct + "%"].concat(scopeText ? [scopeText] : []).filter(Boolean).join(" · ")),
    title: gMean == null ? null : "Time-weighted mean and p95 across observed intervals.",
    ptr: "/summary/gpu_util_pct/mean"
  });

  // Format peak VRAM directly from MiB in a single rounding step.
  const vUsedMib = pcts.vram_used_peak_mib != null ? pcts.vram_used_peak_mib : (pcts.vram_used_peak_gib != null ? pcts.vram_used_peak_gib * 1024 : null);
  const vTotalMib = pcts.vram_total_mib != null ? pcts.vram_total_mib : (pcts.vram_total_gib != null ? pcts.vram_total_gib * 1024 : null);
  const vUsed = vUsedMib != null ? (vUsedMib / 1024) : null;
  const vTotal = vTotalMib != null ? (vTotalMib / 1024) : null;
  if (cpuOnlyRun) {
    // No GPU memory tile without GPU telemetry.
  } else if (vUsed != null) {
    const fleet = partialScope ? scopeText : "all GPUs";
    addKpi({
      label: "Peak VRAM",
      value: vUsed.toFixed(1) + (vTotal != null ? " / " + vTotal.toFixed(0) : ""),
      unit: "GiB",
      sub: vTotal ? ((vUsed / vTotal * 100).toFixed(0) + "% of " + (partialScope ? "their capacity · " : "capacity · ") + fleet) : fleet,
      ptr: "/summary/peak_gpu_memory_mib"
    });
  } else {
    const peakMib = summary.peak_gpu_memory_mib;
    addKpi({
      label: "Peak VRAM",
      value: peakMib == null ? ND : (peakMib / 1024).toFixed(1),
      unit: peakMib == null ? "" : "GiB",
      sub: peakMib == null ? "no GPU memory telemetry" : "per-GPU peak",
      ptr: "/summary/peak_gpu_memory_mib"
    });
  }

  const energyRaw = summary.gpu_energy_wh;
  const energyShown = energyRaw != null && energyTotal.stated;
  const energyParts = energyShown ? fmtEnergy(energyRaw).split(" ") : [ND, ""];
  const meanPower = summary.gpu_power_mean_w != null ? ("average " + summary.gpu_power_mean_w.toFixed(0) + " W per GPU") : null;
  const energySub = energyRaw == null
    ? "no GPU power telemetry"
    : (!energyTotal.stated
      ? "not stated · partial node coverage"
      : (energyTotal.sub
        ? [meanPower, "lower bound"].filter(Boolean).join(" · ")
        : (meanPower || "complete (no gaps)")));
  if (!cpuOnlyRun) addKpi({
    label: "GPU Energy",
    prefix: energyShown ? energyTotal.prefix : "",
    value: energyParts[0],
    unit: energyParts[1],
    sub: energySub,
    warn: energyRaw != null && energyTotal.sub != null,
    title: energyRaw == null ? null : (energyTotal.stated
      ? ["integrated GPU board power", meanPower, energyTotal.sub ? "Stretches without telemetry are left out, so the true total is at least this." : null].filter(Boolean).join(" · ")
      : ("Telemetry never covered the whole allocation, so no total is stated. The GPUs that were observed used " + fmtEnergy(energyRaw) + ".")),
    ptr: "/summary/gpu_energy_wh"
  });

  // Main layout: actionable diagnostics first (only when present), then the
  // synchronized telemetry hero, then service lifecycle & topology, then files.
  const main = mounts.main;
  const ctx = {
    model,
    mounts,
    main,
    highlightWindow: () => {},
    openLog: null
  };

  if (hasIssues) {
    const diagCard = el("section", "card");
    diagCard.setAttribute("aria-label", "Diagnostics");
    const diagHead = el("div", "card-head");
    diagHead.appendChild(el("h2", null, "Diagnostics"));
    const diagTools = el("div", "card-tools");
    const issueCount = serviceIssues.length + diagnostics.length;
    diagTools.appendChild(el("span", failed || diagnostics.some(d => d.severity === "critical") ? "pill pill-err" : "pill pill-warn", plural(issueCount, "finding", "findings")));
    diagHead.appendChild(diagTools);
    diagCard.appendChild(diagHead);
    diagCard.appendChild(renderDiagnostics(diagnostics, (a, b) => ctx.highlightWindow(a, b), spanS, diagTools, {
      fmtAt: relLabel,
      serviceIssues,
      empty: emptyState,
      openLog: (label, e) => { if (ctx.openLog) ctx.openLog(label, e); }
    }));
    if (main) main.appendChild(diagCard);
  }

  // Service lifecycle & topology card (built now, positioned after the hero timeline).
  const topo = el("section", "card");
  topo.setAttribute("aria-label", "Service topology and lifecycle");
  const topoHead = el("div", "card-head");
  topoHead.appendChild(el("h2", null, "Services & Topology"));
  if (graph.cycle_broken) topoHead.appendChild(el("span", "pill pill-warn", "▲ depends_on cycle broken for layout"));
  topo.appendChild(topoHead);
  const showDagOpen = (graph.nodes || []).length >= 3 || graph.cycle_broken || failedLanes.length > 0 || notStartedLanes.length > 0 || (model.service_lanes || []).length === 0;
  if (showDagOpen) {
    // The graph beside the lifecycle lanes where both fit, else above them.
    const topoSplit = el("div", "topo-split");
    const topoDag = el("div", "topo-dag");
    topoDag.appendChild(renderServiceDag(graph, lanesByName, jobEnded));
    if ((graph.edges || []).length) topoDag.appendChild(dependencyKey());
    if ((graph.nodes || []).length) topoDag.appendChild(dependencyList(graph, lanesByName, jobEnded));
    topoSplit.appendChild(topoDag);
    if ((model.service_lanes || []).length) {
      const topoLife = el("div", "topo-life");
      topoLife.setAttribute("role", "group");
      topoLife.setAttribute("aria-label", "Service lifecycle");
      topoLife.appendChild(renderGantt(model.service_lanes, spanS, time, { fmtAt: relLabel, jobEnded, graph, lanesByName }));
      topoSplit.appendChild(topoLife);
    }
    topo.appendChild(topoSplit);
  } else {
    const topoLife = el("div", "topo-life");
    topoLife.setAttribute("role", "group");
    topoLife.setAttribute("aria-label", "Service lifecycle");
    topoLife.appendChild(renderGantt(model.service_lanes, spanS, time, { fmtAt: relLabel, jobEnded, graph, lanesByName }));
    topo.appendChild(topoLife);
    if ((graph.nodes || []).length) {
      const dagFold = el("details", "sub-fold");
      dagFold.appendChild(el("summary", null, "Service dependency diagram (" + plural(graph.nodes.length, "service", "services") + ")"));
      const topoDag = el("div", "topo-dag");
      topoDag.appendChild(renderServiceDag(graph, lanesByName, jobEnded));
      if ((graph.edges || []).length) topoDag.appendChild(dependencyKey());
      topoDag.appendChild(dependencyList(graph, lanesByName, jobEnded));
      dagFold.appendChild(topoDag);
      topo.appendChild(dagFold);
    }
  }

  return Object.assign(ctx, {
    stats,
    summary,
    failed,
    sampling,
    pcts,
    partial,
    spanS,
    isLive,
    relLabel,
    relRange,
    utcStamp,
    dt,
    nyquist,
    time,
    idleThresh,
    hasGpuUtil,
    hasCpu,
    sampled,
    partialScope,
    phaseRowFor,
    phaseBounded,
    phaseEnergyText,
    startupIncomplete,
    metricsEnabled,
    cpuOnlyRun,
    uptime,
    uptimeText,
    gu,
    vUsed,
    vTotal,
    topoCard: topo
  });
}
