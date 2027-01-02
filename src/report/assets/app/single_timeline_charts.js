// Synchronized uPlot hardware and time-aligned application metric lanes,
// hover tooltip, state-composition track, and per-device GPU heatmap.

function mountSingleRunTimelineCharts(ctx, tl) {
  const {
    model, sampling, pcts, spanS, relLabel, relRange, utcStamp, time,
    idleThresh, hasGpuUtil, sampled, partialScope, metricsEnabled,
    cpuOnlyRun, uptimeText, gu, vUsed, vTotal
  } = ctx;
  const {
    tlCard, charts, ticks, xs, gpuY, gpuMin, gpuMax, vramGibY, pwrY, cpuY,
    hasSpread, outageSpans, partialSpans, inSortedSpan, inPartialSpan,
    cpuOutageSpans, cpuPartialSpans, overlapsAny, primaryTelemetry,
    partialNodesLabel, view, isZoomed, applyTimeWindow, resetZoom,
    showBrushWindow, tlInner, initialPlotWidth, mainPhases, idleSpans,
    declaredIdleSpans, samplingNote, appMetrics, timeAlignedApp,
    stepIndexedApp, scalarApp, APP_COLORS, buildScalarAppGrid
  } = tl;
  const tooltip = ctx.mounts.tooltip;
  if (typeof uPlot !== "undefined" && xs.length >= 2) {
    const sync = uPlot.sync("hpc-sync");
    const withUnit = (v, unit, digits) => v == null ? ND : (v.toFixed(digits) + (unit === "%" ? "%" : " " + unit));
    // Time-weighted p50/p95 matching the summary and receipt.
    const triple = (p50, p95, peak, unit) => "p50 " + withUnit(p50, unit, 0) + " · p95 " + withUnit(p95, unit, 0) + " · peak " + withUnit(peak, unit, 0);
    const vramCap = vTotal;
    const pwrCap = pcts.power_limit_w;
    const maxPwr = niceMax(Math.max(maxOf(pwrY, 10), pwrCap || 0) * 1.12);
    const maxVram = niceMax(Math.max(maxOf(vramGibY, 1), vramCap || 0) * 1.12);
    const pctSplits = [0, 25, 50, 75, 100];
    const pwrAtCap = pcts.power_peak != null && pwrCap != null && pwrCap > 0 && pcts.power_peak >= pwrCap * 0.99 && pcts.power_peak <= pwrCap * 1.05;
    const pwrPeakText = pwrAtCap
      ? (pwrCap.toFixed(0) + " W (at the " + pwrCap.toFixed(0) + " W cap)")
      : withUnit(pcts.power_peak, "W", 0);
    const pwrP50 = pwrAtCap && pcts.power_p50 != null ? Math.min(pcts.power_p50, pwrCap) : pcts.power_p50;
    const pwrP95 = pwrAtCap && pcts.power_p95 != null ? Math.min(pcts.power_p95, pwrCap) : pcts.power_p95;
    const pwrStats = "p50 " + withUnit(pwrP50, "W", 0) + " · p95 " + withUnit(pwrP95, "W", 0) + " · peak " + pwrPeakText;
    const lanes = [
      { key: "gpu", title: "GPU Compute Utilization", unit: "%", y: gpuY, colorVar: "--tel-useful", fill: hasSpread ? null : [0.20, 0.16], range: [0, 100], splits: pctSplits, stats: triple(pcts.gpu_p50, gu.p95 != null ? gu.p95 : pcts.gpu_p95, pcts.gpu_peak, "%"), height: 112, isGpu: true, envelope: hasSpread },
      { key: "pwr", title: "GPU Power Draw", unit: "W", unitNote: partialScope ? "sum of the observed GPUs" : "sum of all GPUs", y: pwrY, colorVar: "--tel-power", fill: [0.16, 0.14], range: [0, maxPwr], splits: [0, maxPwr / 2, maxPwr], stats: pwrStats, cap: pwrCap, capLabel: pwrCap != null ? ("power cap " + pwrCap.toFixed(0) + " W") : null, height: 90, fleetSum: true },
      { key: "cpu", title: "CPU Utilization", unit: "%", y: cpuY, colorVar: "--text-secondary", fill: null, range: [0, 100], splits: [0, 50, 100], stats: triple(pcts.cpu_p50, pcts.cpu_p95, pcts.cpu_peak, "%"), height: 90 }
    ];
    if (vramGibY.some(v => v != null)) {
      lanes.splice(1, 0, {
        key: "vram", title: "GPU Memory Used", unit: "GiB", unitNote: partialScope ? "sum of the observed GPUs" : "sum of all GPUs", y: vramGibY, colorVar: "--series-0", fill: [0.14, 0.12], range: [0, maxVram], splits: [0, maxVram / 2, maxVram],
        stats: "peak " + withUnit(vUsed, "GiB", 1) + (vramCap != null ? " of " + withUnit(vramCap, "GiB", 0) : ""),
        cap: vramCap, capLabel: vramCap != null ? ("capacity " + vramCap.toFixed(0) + " GiB") : null, height: 90, fleetSum: true
      });
    }
    // A run without GPU telemetry shows its CPU chart alone, not empty GPU charts.
    if (cpuOnlyRun) lanes.splice(0, lanes.length, ...lanes.filter(l => l.key === "cpu"));
    // The gaps each chart hatches, and which of them it labels: the GPU chart
    // labels the gaps of its collector, the CPU chart those of the CPU
    // collector that no label above it already explains.
    for (const lane of lanes) {
      if (lane.key === "cpu" && cpuOnlyRun) {
        lane.gaps = { outage: cpuOutageSpans, partial: cpuPartialSpans, tagOutage: () => true, tagPartial: () => true };
      } else if (lane.key === "cpu") {
        lane.gaps = { outage: cpuOutageSpans, partial: cpuPartialSpans, tagOutage: g => !overlapsAny(g, outageSpans), tagPartial: g => !overlapsAny(g, partialSpans) };
      } else {
        lane.gaps = { outage: outageSpans, partial: partialSpans, tagOutage: () => !!lane.isGpu, tagPartial: () => !!lane.isGpu };
      }
    }
    // What a lane shows at one tick: the value, or why there is none.
    const laneReading = (lane, idx) => {
      const v = lane.y[idx];
      if (v != null) return v.toFixed(lane.unit === "W" ? 0 : 1) + " " + lane.unit;
      if (lane.fleetSum && inPartialSpan(xs[idx])) return ND + " " + partialNodesLabel + " reported";
      return ND + " not observed";
    };

    const laneValEls = [];
    const width = initialPlotWidth;
    lanes.forEach((lane, laneIdx) => {
      const isBottom = laneIdx === lanes.length - 1 && timeAlignedApp.length === 0;
      const laneDiv = el("div", "lane");
      const lHead = el("div", "lane-head");
      const lTitle = el("span", "lane-title");
      const pip = el("span", "lane-pip");
      pip.style.background = "var(" + lane.colorVar + ")";
      lTitle.appendChild(pip);
      lTitle.appendChild(document.createTextNode(lane.title));
      lTitle.appendChild(el("span", "lane-unit", "(" + lane.unit + (lane.unitNote ? ", " + lane.unitNote : "") + (lane.envelope ? ", band = min–max across GPUs" : "") + ")"));
      const right = el("span", "lane-right");
      const lVal = el("span", "lane-val");
      right.appendChild(lVal);
      right.appendChild(el("span", "lane-stats", lane.stats));
      laneValEls.push({ el: lVal, lane });
      lHead.appendChild(lTitle);
      lHead.appendChild(right);
      laneDiv.appendChild(lHead);
      const box = el("div", "chart-box");
      laneDiv.appendChild(box);
      tlInner.appendChild(laneDiv);

      const drawPlugin = {
        hooks: {
          drawClear: [u => {
            const ctx = u.ctx;
            const left = u.bbox.left, top = u.bbox.top, w = u.bbox.width, h = u.bbox.height;
            ctx.save();
            ctx.beginPath();
            ctx.rect(left, top, w, h);
            ctx.clip();
            // Phase zebra bands & subtle vertical phase dividers.
            const ink = css("--text-primary");
            mainPhases.forEach((p, idx) => {
              const x0 = u.valToPos(p.start_rel_s, "x", true);
              const x1 = u.valToPos(p.end_rel_s, "x", true);
              if (idx % 2 === 1 && x1 > x0) {
                ctx.fillStyle = withAlpha(ink, isDarkActive() ? 0.03 : 0.025);
                ctx.fillRect(x0, top, x1 - x0, h);
              }
              if (idx > 0) {
                ctx.strokeStyle = withAlpha(ink, isDarkActive() ? 0.14 : 0.10);
                ctx.lineWidth = 1;
                ctx.setLineDash([3, 3]);
                ctx.beginPath();
                ctx.moveTo(x0, top);
                ctx.lineTo(x0, top + h);
                ctx.stroke();
                ctx.setLineDash([]);
              }
            });
            // Subtle undeclared idle wash on GPU lane only.
            if (lane.isGpu) {
              const amb = css("--tel-undeclared-idle");
              ctx.fillStyle = withAlpha(amb, isDarkActive() ? 0.14 : 0.11);
              for (const sp of idleSpans) {
                const x0 = u.valToPos(sp[0], "x", true);
                const x1 = u.valToPos(sp[1], "x", true);
                if (x1 > x0) ctx.fillRect(x0, top, x1 - x0, h);
              }
            }
            // Shaded min..max envelope across GPUs behind the fleet mean.
            if (lane.envelope) {
              ctx.fillStyle = withAlpha(css(lane.colorVar), isDarkActive() ? 0.24 : 0.17);
              let i = 0;
              while (i < xs.length) {
                while (i < xs.length && (gpuMin[i] == null || gpuMax[i] == null)) i++;
                const start = i;
                while (i < xs.length && gpuMin[i] != null && gpuMax[i] != null) i++;
                if (i - start >= 2) {
                  ctx.beginPath();
                  for (let k = start; k < i; k++) {
                    const x = u.valToPos(xs[k], "x", true);
                    const y = u.valToPos(gpuMax[k], "y", true);
                    if (k === start) ctx.moveTo(x, y); else ctx.lineTo(x, y);
                  }
                  for (let k = i - 1; k >= start; k--) ctx.lineTo(u.valToPos(xs[k], "x", true), u.valToPos(gpuMin[k], "y", true));
                  ctx.closePath();
                  ctx.fill();
                }
              }
            }
            // Hatch over the telemetry gaps of the collector that feeds this
            // chart, with dashed edges and a tag where the chart labels them:
            // dense where nobody observed, sparse where only some nodes
            // reported.
            const bd = css("--border-control");
            const dpr = dprOf();
            const drawGaps = (spans, pattern, tagsFor, tagged) => {
              for (const g of spans) {
                const x0 = u.valToPos(g.start, "x", true);
                const x1 = u.valToPos(g.end, "x", true);
                if (!(x1 > x0)) continue;
                ctx.fillStyle = pattern;
                ctx.fillRect(x0, top, x1 - x0, h);
                ctx.strokeStyle = withAlpha(bd, 0.6);
                ctx.lineWidth = 1;
                ctx.setLineDash([3, 3]);
                ctx.beginPath();
                ctx.moveTo(x0, top); ctx.lineTo(x0, top + h);
                ctx.moveTo(x1, top); ctx.lineTo(x1, top + h);
                ctx.stroke();
                ctx.setLineDash([]);
                if (!tagged(g)) continue;
                // The longest tag that fits between the edges.
                ctx.font = chartFont(11 * dpr);
                const avail = (x1 - x0) - 8 * dpr;
                let tag = null, tw = 0;
                for (const candidate of tagsFor(g)) {
                  tw = ctx.measureText(candidate).width + 14 * dpr;
                  if (tw <= avail) { tag = candidate; break; }
                }
                if (!tag) continue;
                const tx = (x0 + x1) / 2 - tw / 2;
                const ty = top + 6 * dpr;
                const th = 18 * dpr;
                ctx.fillStyle = css("--surface-card");
                ctx.fillRect(tx, ty, tw, th);
                ctx.strokeStyle = css("--border-hairline");
                ctx.strokeRect(tx, ty, tw, th);
                ctx.fillStyle = css("--text-secondary");
                ctx.textAlign = "center";
                ctx.textBaseline = "middle";
                ctx.fillText(tag, (x0 + x1) / 2, ty + th / 2);
              }
            };
            drawGaps(lane.gaps.outage, makeHatchPattern(ctx, false), g => ["no telemetry · " + fmtDur(g.end - g.start), "no telemetry"], lane.gaps.tagOutage);
            drawGaps(lane.gaps.partial, makeHatchPattern(ctx, true), g => ["partial telemetry · " + g.nodes + " · " + fmtDur(g.end - g.start), "partial · " + g.nodes, "partial"], lane.gaps.tagPartial);
            ctx.restore();
          }],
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
          }],
          drawSeries: [(u, sidx) => {
            if (sidx !== 1) return;
            const ys = u.data[1];
            const dpr = dprOf();
            const ctx = u.ctx;
            ctx.save();
            ctx.beginPath();
            ctx.rect(u.bbox.left, u.bbox.top - 4 * dpr, u.bbox.width, u.bbox.height + 8 * dpr);
            ctx.clip();
            ctx.fillStyle = css(lane.colorVar);
            for (let i = 0; i < ys.length; i++) {
              if (ys[i] == null) continue;
              const hasLeft = i > 0 && ys[i - 1] != null;
              const hasRight = i + 1 < ys.length && ys[i + 1] != null;
              const prevGap = i > 0 && ys[i - 1] == null;
              const nextGap = i + 1 < ys.length && ys[i + 1] == null;
              const isolated = !hasLeft && !hasRight;
              if (isolated || (hasLeft && nextGap) || (hasRight && prevGap)) {
                const cx = u.valToPos(u.data[0][i], "x", true);
                const cy = u.valToPos(ys[i], "y", true);
                ctx.beginPath();
                ctx.arc(cx, cy, 2.8 * dpr, 0, Math.PI * 2);
                ctx.fill();
              }
            }
            ctx.restore();
          }],
          // Dashed capacity line (VRAM total, board power cap) with its label.
          draw: [u => {
            if (lane.cap == null || !isFinite(lane.cap)) return;
            const ctx = u.ctx;
            const dpr = dprOf();
            const y = u.valToPos(lane.cap, "y", true);
            if (y < u.bbox.top - 1 || y > u.bbox.top + u.bbox.height + 1) return;
            ctx.save();
            ctx.strokeStyle = css("--text-secondary");
            ctx.lineWidth = dpr;
            ctx.setLineDash([5 * dpr, 4 * dpr]);
            ctx.beginPath();
            ctx.moveTo(u.bbox.left, y);
            ctx.lineTo(u.bbox.left + u.bbox.width, y);
            ctx.stroke();
            ctx.setLineDash([]);
            ctx.font = chartFont(10.5 * dpr);
            ctx.fillStyle = css("--text-secondary");
            ctx.textAlign = "right";
            ctx.textBaseline = "bottom";
            ctx.fillText(lane.capLabel || "", u.bbox.left + u.bbox.width - 4 * dpr, y - 2 * dpr);
            ctx.restore();
          }]
        }
      };

      const opts = {
        width,
        height: lane.height + (isBottom ? 22 : 0),
        padding: [8, plotPadRight, 0, 0],
        legend: { show: false },
        axes: [makeXAxis(isBottom, v => isNarrowPage() ? relLabel(v) : (relLabel(v) + "\n" + fmtClock(model.t0_unix + v)), 2), makeYAxis(lane.unit === "GiB" ? "G" : lane.unit, lane.splits)],
        cursor: {
          sync: { key: sync.key },
          y: false,
          drag: { x: true, y: false, setScale: false },
          // Double-click resets the zoom of every chart and track, not the scale of this chart alone.
          bind: { dblclick: () => () => { resetZoom(); } },
          points: { size: 7, width: 2, fill: () => css("--surface-card") }
        },
        scales: { x: { time: false }, y: { range: lane.range } },
        series: [
          { label: "t (+s)" },
          {
            label: lane.title,
            stroke: () => css(lane.colorVar),
            fill: lane.fill ? topFade(lane.colorVar, lane.fill[0], lane.fill[1]) : undefined,
            width: lane.key === "cpu" ? 1.5 : 1.9,
            spanGaps: false,
            points: { show: false }
          }
        ],
        plugins: [drawPlugin],
        hooks: {
          setSelect: [u => {
            if (u.select.width > 4) {
              showBrushWindow(u.posToVal(u.select.left, "x"), u.posToVal(u.select.left + u.select.width, "x"), lane.key);
            }
          }],
          setCursor: [u => {
            const idx = u.cursor.idx;
            if (idx == null || idx < 0 || idx >= xs.length) {
              laneValEls.forEach(item => { item.el.textContent = ""; });
              if (tooltip) tooltip.classList.add("hidden");
              return;
            }
            tl.cursorIdx = idx;
            const tRel = xs[idx];
            const phase = mainPhases.find(p => tRel >= p.start_rel_s && tRel <= p.end_rel_s);
            laneValEls.forEach(item => {
              item.el.textContent = relLabel(tRel) + " · " + laneReading(item.lane, idx);
            });
            if (tooltip && u.cursor.left > 0 && laneIdx === 0) {
              tooltip.textContent = "";
              tooltip.appendChild(el("div", "tt-head", relLabel(tRel) + " · " + utcStamp(model.t0_unix + tRel) + (phase ? (" · " + phase.name) : "")));
              for (const item of laneValEls) {
                const row = el("div", "tt-row");
                const lbl = el("span", "tt-lbl");
                const p = el("span", "lane-pip");
                p.style.background = "var(" + item.lane.colorVar + ")";
                lbl.appendChild(p);
                lbl.appendChild(document.createTextNode(item.lane.title.replace("GPU ", "")));
                row.appendChild(lbl);
                row.appendChild(el("span", "tt-val", laneReading(item.lane, idx)));
                tooltip.appendChild(row);
              }
              if (hasSpread && gpuMin[idx] != null && gpuMax[idx] != null) {
                const row = el("div", "tt-row");
                row.appendChild(el("span", "tt-lbl", "GPU spread"));
                row.appendChild(el("span", "tt-val", gpuMin[idx].toFixed(0) + "–" + gpuMax[idx].toFixed(0) + " %"));
                tooltip.appendChild(row);
              }
              tooltip.classList.remove("hidden");
              const rect = u.over.getBoundingClientRect();
              const tx = Math.max(8, Math.min(window.innerWidth - tooltip.offsetWidth - 12, rect.left + u.cursor.left + 14));
              const ty = Math.max(12, Math.min(window.innerHeight - 170, rect.top + 8));
              tooltip.style.left = tx + "px";
              tooltip.style.top = ty + "px";
            }
          }]
        }
      };
      const chart = new uPlot(opts, [xs, lane.y], box);
      charts.push(chart);
      activeCharts.push({ chart, host: tlCard, syncEl: laneIdx === 0 ? tlInner : null, height: opts.height });
    });

    // Synchronized Application Metrics lanes (time-aligned, AppReported provenance).
    if (timeAlignedApp.length > 0) {
      tlInner.appendChild(appMetricsHeading());
      timeAlignedApp.forEach((metric, mIdx) => {
        const isBottom = mIdx === timeAlignedApp.length - 1;
        const colorVar = APP_COLORS[mIdx % APP_COLORS.length];
        const pts = (metric.points || []).filter(p => p.rel_s != null && p.value != null && isFinite(p.value));
        const appXs = pts.map(p => p.rel_s);
        const appYs = pts.map(p => p.value);
        const appSteps = pts.map(p => p.step);
        const appAxis = appMetricAxis(appYs);
        const range = appAxis.range;
        const splits = appAxis.splits;
        const laneDiv = el("div", "lane");
        const lHead = el("div", "lane-head");
        const lTitle = el("span", "lane-title");
        const pip = el("span", "lane-pip");
        pip.style.background = "var(" + colorVar + ")";
        lTitle.appendChild(pip);
        lTitle.appendChild(document.createTextNode(metric.name));
        const metaBits = [];
        if (metric.unit) metaBits.push(metric.unit);
        if (metric.service) metaBits.push(metric.service);
        metaBits.push(metric.source === "sidecar" ? "sidecar" : "log extract");
        lTitle.appendChild(el("span", "lane-unit", "(" + metaBits.join(" · ") + ")"));
        const right = el("span", "lane-right");
        const lVal = el("span", "lane-val");
        right.appendChild(lVal);
        const dirArrow = metric.direction === "lower_is_better" ? " ↓" : (metric.direction === "higher_is_better" ? " ↑" : "");
        right.appendChild(el("span", "lane-stats",
          "first " + fmtAppVal(metric.first, metric.unit) + " → last " + fmtAppVal(metric.last, metric.unit) + dirArrow
          + " · min " + fmtAppVal(metric.min, null) + " · max " + fmtAppVal(metric.max, null)
          + " (n=" + metric.count + ")"));
        lHead.appendChild(lTitle);
        lHead.appendChild(right);
        laneDiv.appendChild(lHead);
        const box = el("div", "chart-box");
        laneDiv.appendChild(box);
        tlInner.appendChild(laneDiv);

        const appPlugin = {
          hooks: {
            drawClear: [u => {
              const ctx = u.ctx;
              const left = u.bbox.left, top = u.bbox.top, w = u.bbox.width, h = u.bbox.height;
              ctx.save();
              ctx.beginPath();
              ctx.rect(left, top, w, h);
              ctx.clip();
              const ink = css("--text-primary");
              mainPhases.forEach((p, idx) => {
                const x0 = u.valToPos(p.start_rel_s, "x", true);
                const x1 = u.valToPos(p.end_rel_s, "x", true);
                if (idx % 2 === 1 && x1 > x0) {
                  ctx.fillStyle = withAlpha(ink, isDarkActive() ? 0.03 : 0.025);
                  ctx.fillRect(x0, top, x1 - x0, h);
                }
                if (idx > 0) {
                  ctx.strokeStyle = withAlpha(ink, isDarkActive() ? 0.14 : 0.10);
                  ctx.lineWidth = 1;
                  ctx.setLineDash([3, 3]);
                  ctx.beginPath();
                  ctx.moveTo(x0, top);
                  ctx.lineTo(x0, top + h);
                  ctx.stroke();
                  ctx.setLineDash([]);
                }
              });
              ctx.restore();
            }],
            drawAxes: [u => {
              if (!(range[0] <= 0 && range[1] >= 0)) return;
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
        };
        const appOpts = {
          width,
          height: 92 + (isBottom ? 18 : 0),
          padding: [8, plotPadRight, 0, 0],
          legend: { show: false },
          axes: [
            makeXAxis(isBottom, v => isNarrowPage() ? relLabel(v) : (relLabel(v) + "\n" + fmtClock(model.t0_unix + v)), 2),
            {
              stroke: () => css("--text-muted"),
              font: chartFont(10),
              size: yGutter,
              splits: () => splits,
              grid: { stroke: () => css("--border-hairline"), width: 1 },
              ticks: { show: false },
              values: (_u, vals) => vals.map(v => fmtAppVal(v, null))
            }
          ],
          cursor: {
            sync: { key: sync.key },
            y: false,
            drag: { x: true, y: false, setScale: false },
            bind: { dblclick: () => () => { resetZoom(); } },
            points: { size: 7, width: 2, fill: () => css("--surface-card") }
          },
          scales: { x: { time: false, min: 0, max: spanS }, y: { range } },
          series: [
            { label: "t (+s)" },
            {
              label: metric.name,
              stroke: () => css(colorVar),
              fill: topFade(colorVar, 0.14, 0.12),
              width: 1.9,
              spanGaps: true,
              points: { show: pts.length <= 40, size: 4.5 }
            }
          ],
          plugins: [appPlugin],
          hooks: {
            setSelect: [u => {
              if (u.select.width > 4) {
                showBrushWindow(u.posToVal(u.select.left, "x"), u.posToVal(u.select.left + u.select.width, "x"), "app:" + metric.name);
              }
            }],
            setCursor: [u => {
              const idx = u.cursor.idx;
              if (idx == null || idx < 0 || idx >= appXs.length) {
                lVal.textContent = "";
                return;
              }
              const st = appSteps[idx];
              lVal.textContent = relLabel(appXs[idx]) + " · " + fmtAppVal(appYs[idx], metric.unit) + (st != null ? (" (step " + st + ")") : "");
            }]
          }
        };
        const chart = new uPlot(appOpts, [appXs, appYs], box);
        charts.push(chart);
        activeCharts.push({ chart, host: tlCard, syncEl: null, height: appOpts.height });
      });
    }

    // 10px State Track aligned directly beneath the charts.
    const cpuOnly = !ticks.some(t => t.gpu_util_mean_pct != null || t.gpu_power_total_w != null || t.vram_used_mib != null)
      && !(model.coverage_windows || []).some(cw => cw.collector === "gpu" && cw.observed_fraction > 0);
    const stWrap = el("div", "state-track-wrap");
    const stTrack = el("div", "state-track");
    stTrack.setAttribute("role", "img");
    const largestGap = outageSpans.reduce((a, g) => (!a || g.end - g.start > a.end - a.start) ? g : a, null);
    stTrack.setAttribute("aria-label", (cpuOnly ? "CPU" : "GPU") + " state: "
      + (uptimeText == null ? "telemetry coverage not recorded" : "measured " + uptimeText)
      + (!largestGap ? ", no gaps"
        : (outageSpans.length === 1
          ? ", one " + fmtDur(largestGap.end - largestGap.start) + " gap at " + relLabel(largestGap.start)
          : ", " + outageSpans.length + " gaps, the longest " + fmtDur(largestGap.end - largestGap.start) + " at " + relLabel(largestGap.start)))
      + "; see Data tables below");
    // A slight overlap hides sub-pixel seams between adjacent segments.
    const addSeg = (s0, s1, cls, title) => {
      if (!(s1 > s0)) return;
      const d = el("div", "state-seg " + cls);
      d.setAttribute("aria-hidden", "true");
      if (title) d.title = title;
      stTrack.appendChild(time.span(d, s0, s1, { overlap: 0.1 }));
    };
    // Observed stretches start neutral. Only where GPU utilization was read
    // and stayed above the idle threshold does a stretch turn to the
    // "above idle" colour: power or memory readings alone say nothing about
    // compute, and utilization alone does not prove useful work.
    const obsCls = cpuOnly ? "sw-cpu-observed" : "sw-observed";
    const observedSpans = [];
    for (const cw of (model.coverage_windows || [])) {
      if (!(cw.observed_fraction > 0) || !(cw.end_rel_s > cw.start_rel_s)) continue;
      const last = observedSpans[observedSpans.length - 1];
      if (last && Math.abs(last.end - cw.start_rel_s) < 1e-6) last.end = Math.max(last.end, cw.end_rel_s);
      else observedSpans.push({ start: cw.start_rel_s, end: cw.end_rel_s });
    }
    for (const sp of observedSpans) {
      addSeg(sp.start, sp.end, obsCls, cpuOnly ? null : ("Observed · " + relRange(sp.start, sp.end)));
    }
    const busySpans = [];
    if (!cpuOnly) {
      for (let i = 0; i + 1 < ticks.length; i++) {
        const a = ticks[i], b = ticks[i + 1];
        if (!(a.gpu_util_mean_pct != null && a.gpu_util_mean_pct > idleThresh) || inPartialSpan(a.rel_s)) continue;
        const last = busySpans[busySpans.length - 1];
        if (last && Math.abs(last[1] - a.rel_s) < 1e-6) last[1] = b.rel_s; else busySpans.push([a.rel_s, b.rel_s]);
      }
      for (const sp of busySpans) addSeg(sp[0], sp[1], "sw-useful", "Above idle threshold · " + relRange(sp[0], sp[1]));
      for (const sp of declaredIdleSpans) addSeg(sp[0], sp[1], "sw-declared", "Planned idle · " + relRange(sp[0], sp[1]));
      for (const sp of idleSpans) addSeg(sp[0], sp[1], "sw-undeclared", "Unplanned idle · " + relRange(sp[0], sp[1]));
    }
    // The track describes the primary collector, and says so: a CPU-only gap
    // is not marked here, and a GPU-only gap leaves the CPU chart unhatched.
    for (const sp of partialSpans) addSeg(sp.start, sp.end, "sw-partial", "Partial " + primaryTelemetry + " (" + sp.nodes + ") · " + relRange(sp.start, sp.end));
    for (const sp of outageSpans) addSeg(sp.start, sp.end, "swatch-hatch", "No " + primaryTelemetry + " · " + relRange(sp.start, sp.end));
    stWrap.appendChild(stTrack);
    const stLeg = el("div", "state-legend");
    const legendItems = cpuOnly
      ? [["sw-cpu-observed", "CPU observed (no GPU)"]]
      : [["sw-useful", "GPU above idle (> " + idleThresh + "%)"], ["sw-declared", "Planned idle"], ["sw-undeclared", "Unplanned idle"]];
    const inObserved = rel => inSortedSpan(observedSpans, rel);
    const someNoUtil = ticks.some((t, i) => i + 1 < ticks.length && t.gpu_util_mean_pct == null && inObserved(t.rel_s) && !inPartialSpan(t.rel_s));
    if (!cpuOnly && !hasGpuUtil) legendItems.splice(0, 3, ["sw-observed", "GPU observed, utilization not reported"]);
    else if (!cpuOnly && someNoUtil) legendItems.splice(3, 0, ["sw-observed", "Observed, no utilization reading"]);
    if (partialSpans.length) legendItems.push(["sw-partial", "Partial telemetry (" + partialNodesLabel + ")"]);
    legendItems.push(["swatch-hatch", "Not observed"]);
    for (const [cls, lbl] of legendItems) {
      const it = el("span", "state-legend-item");
      it.appendChild(el("span", "swatch " + cls));
      it.appendChild(document.createTextNode(lbl));
      stLeg.appendChild(it);
    }
    const stFoot = el("div", "state-foot");
    stFoot.appendChild(stLeg);
    stFoot.appendChild(samplingNote);
    stWrap.appendChild(stFoot);
    tlInner.appendChild(stWrap);
    if (scalarApp.length > 0 && stepIndexedApp.length === 0) {
      const sw = el("div", "app-scalar-wrap");
      if (timeAlignedApp.length > 0) sw.appendChild(el("h3", "app-scalar-head", "Single-sample readouts"));
      else tlInner.appendChild(appMetricsHeading());
      sw.appendChild(buildScalarAppGrid(scalarApp, timeAlignedApp.length, rel => {
        if (!charts.length || xs.length < 2 || rel < 0 || rel > spanS) return;
        const needsReset = isZoomed() && (rel < view.lo || rel > view.hi);
        if (needsReset) applyTimeWindow(0, spanS);
        const placeCursor = () => {
          charts.forEach(c => {
            const left = c.valToPos(rel, "x");
            if (isFinite(left) && left >= 0) c.setCursor({ left, top: 10 });
          });
        };
        if (needsReset && typeof requestAnimationFrame === "function") requestAnimationFrame(placeCursor);
        else placeCursor();
      }));
      tlInner.appendChild(sw);
    }
    tlCard.addEventListener("mouseleave", () => { if (tooltip) tooltip.classList.add("hidden"); });
  } else {
    const still = "Service lifecycle" + (appMetrics.length > 0 ? " and app metrics" : "") + " below " + (appMetrics.length > 0 ? "are" : "is") + " still available.";
    tlCard.appendChild(el("p", "empty-note", sampled
      ? ("Only " + plural(sampling.sample_count, "telemetry sample was", "telemetry samples were") + " recorded for this run, too few to draw a chart. " + still)
      : ((metricsEnabled ? "No GPU or CPU telemetry was recorded for this run" : "Metrics were off for this run") + ", so there is nothing to chart. " + still)));
    if (sampled) {
      samplingNote.classList.add("tl-foot");
      tlCard.appendChild(samplingNote);
    }
  }
  if ((model.device_heatmap || []).length) {
    tlCard.appendChild(el("hr", "track-divider"));
    const heatEl = renderHeatmap(model.device_heatmap, spanS, time, relLabel);
    if (model.device_heatmap.length > 1) {
      tlCard.appendChild(heatEl);
    } else {
      // A single-GPU run already plots that GPU in the main timeline; keep
      // the per-device strip one click away without duplicating the chart.
      const hmDet = el("details", "sub-fold");
      hmDet.appendChild(el("summary", null, "Per-device GPU breakdown (1 GPU)"));
      hmDet.appendChild(heatEl);
      tlCard.appendChild(hmDet);
    }
  }
  // Charts and tracks start on the same window: the whole run.
  applyTimeWindow(0, spanS);

}
