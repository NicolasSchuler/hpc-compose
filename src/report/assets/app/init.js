// Multi-experiment controller, experiment index, and page initialization.

const EXPERIMENT_HASH = "#group=";
const DEFAULT_PAPER_CAPTION = "The figure that prints and downloads: a vector file with fixed fonts and colors, the same for the same data.";

// Owns teardown for comparison views across multi-experiment hash switches:
// active uPlot charts, resize handler, abortable listeners, and transient DOM.
class ComparisonController {
  constructor(mounts) {
    this.mounts = mounts;
    this.onResize = null;
    this.abortController = null;
    this._boundResize = () => {
      if (this.onResize) this.onResize();
    };
    if (typeof window !== "undefined") {
      window.addEventListener("resize", this._boundResize);
    }
  }

  signal() {
    if (!this.abortController && typeof AbortController !== "undefined") {
      this.abortController = new AbortController();
    }
    return this.abortController ? this.abortController.signal : undefined;
  }

  clear() {
    if (this.abortController) {
      this.abortController.abort();
      this.abortController = null;
    }
    this.onResize = null;
    const m = this.mounts;
    for (const host of [
      m.modePill,
      m.subtitle,
      m.verifyBadge,
      m.verdict,
      m.trustStrip,
      m.kpiStrip,
      m.main,
      m.tableView
    ]) {
      if (host) host.textContent = "";
    }
    if (m.kpiStrip) m.kpiStrip.className = "kpi-strip";
    if (m.trustStrip) m.trustStrip.className = "trust-strip no-print";
    if (m.printFigure) {
      m.printFigure.classList.remove("scope-mismatch", "fig-one-column");
      const caption = m.printFigure.querySelector(".paper-caption");
      if (caption) caption.textContent = DEFAULT_PAPER_CAPTION;
    }
    if (m.exportSvg) {
      m.exportSvg.textContent = "Download SVG";
      m.exportSvg.removeAttribute("title");
    }
    if (typeof document !== "undefined") {
      for (const n of document.querySelectorAll(".experiment-nav,.pair-bar,.strip-note,.scope-print-note")) {
        n.remove();
      }
    }
    for (const item of activeCharts.splice(0)) item.chart.destroy();
  }

  destroy() {
    this.clear();
    if (typeof window !== "undefined") {
      window.removeEventListener("resize", this._boundResize);
    }
  }
}

// The heading of the page, on screen, in print and of the window.
function setPageHeading(heading, tag, facts, mounts) {
  const m = mounts || resolveReportMounts();
  if (m.title) m.title.textContent = heading;
  for (const n of document.querySelectorAll(".job-tag")) n.remove();
  const titleRow = document.querySelector(".title-row");
  if (tag && titleRow) titleRow.insertBefore(el("span", "job-tag", tag), m.statusBadge);
  const full = "hpc-compose · " + heading + (tag ? " · " + tag : "");
  document.title = full;
  const printed = document.querySelector(".print-head");
  if (!printed) return;
  const printedHeading = printed.querySelector("h1");
  const printedFacts = printed.querySelector("p");
  if (printedHeading) printedHeading.textContent = full;
  if (printedFacts) printedFacts.textContent = facts.filter(Boolean).join(" · ");
}

function showExperimentFigures(key) {
  for (const n of document.querySelectorAll(".fig-experiment")) {
    n.classList.toggle("hidden", n.getAttribute("data-experiment") !== key);
  }
}

// Median, smallest and largest of one metric over the runs of an experiment;
// a total with telemetry gaps makes the median a lower bound.
function metricSpread(runs, id, evidenceField) {
  const known = runs.filter(r => r[id] != null && isFinite(r[id]) && (!evidenceField || r[evidenceField] !== "partial_node_scope"));
  if (!known.length) return null;
  const values = known.map(r => r[id]).sort((a, b) => a - b);
  const mid = values.length >> 1;
  return {
    median: values.length % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2,
    min: values[0],
    max: values[values.length - 1],
    n: values.length,
    lowerBound: evidenceField != null && known.some(r => r[evidenceField] === "lower_bound")
  };
}

// One bar per run in job order, on a scale of 0 to 100 %; a run without GPU
// telemetry is a dash on the baseline.
function utilizationSparkline(runs) {
  const W = 260, H = 34, gap = 2;
  const pitch = Math.min(16, W / runs.length);
  const svg = svgEl("svg", { viewBox: "0 0 " + W + " " + H, role: "img", "aria-label": "Mean GPU utilization of each run, 0 to 100 %" }, "experiment-spark");
  svg.appendChild(svgEl("line", { x1: 0, x2: W, y1: H - 0.5, y2: H - 0.5 }, "spark-base"));
  runs.forEach((r, i) => {
    const v = r.gpu_util_mean_pct;
    const known = v != null && isFinite(v);
    const h = known ? Math.max(1.5, Math.min(100, v) / 100 * (H - 2)) : 2;
    const bar = svgEl("rect", { x: i * pitch, y: H - 1 - h, width: Math.max(1, pitch - gap), height: h }, known ? "spark-bar" : "spark-none");
    addTooltip(bar, "Job " + r.job_id + ": " + (known ? v.toFixed(1) + " % GPU utilization" : "no GPU telemetry"));
    svg.appendChild(bar);
  });
  return svg;
}

// The page of a file that holds several experiments: one card each, with
// what its runs took, and the way to its own comparison.
function renderExperimentIndex(model, mounts) {
  const m = mounts || resolveReportMounts();
  fillModePill(model, m);
  fillSubtitle(model, m);
  const main = m.main;
  const grid = el("div", "experiment-grid");
  const tableRows = [];
  for (const group of model.experiment_groups) {
    const runs = group.model.run_inclusions || [];
    const unmeasured = runs.filter(r => r.gpu_util_mean_pct == null && r.gpu_energy_wh == null).length;
    const wall = metricSpread(runs, "wall_seconds", null);
    const energy = metricSpread(runs, "gpu_energy_wh", "gpu_energy_evidence");
    const card = el("section", "card experiment-card");
    card.setAttribute("aria-label", group.name);
    card.appendChild(el("h2", null, group.name));
    card.appendChild(el("p", "experiment-runs", plural(runs.length, "run", "runs") + " · " + (runs.length === 1 ? "job " : "jobs ") + jobRanges(group.model.job_ids, 3)
      + (group.model.factor_name ? " · by " + group.model.factor_name : "")));
    const facts = el("dl", "experiment-facts");
    const fact = (label, spread, fmt) => {
      const row = el("div");
      row.appendChild(el("dt", null, label));
      const dd = el("dd");
      if (spread) {
        dd.appendChild(el("strong", null, (spread.lowerBound ? GE + " " : "") + fmt(spread.median)));
        if (spread.n > 1) dd.appendChild(el("span", "muted", " " + fmt(spread.min) + " to " + fmt(spread.max)));
        dd.title = spread.n > 1 ? "Median, then the smallest and largest of " + spread.n + " runs" : "The one run with this value";
      } else {
        dd.appendChild(el("span", "muted", "not measured"));
      }
      row.appendChild(dd);
      facts.appendChild(row);
    };
    fact("Wall time", wall, fmtDur);
    fact("GPU energy", energy, fmtEnergy);
    card.appendChild(facts);
    if (unmeasured < runs.length) {
      card.appendChild(el("p", "experiment-spark-label", "GPU utilization per run"));
      card.appendChild(utilizationSparkline(runs));
    }
    if (unmeasured) card.appendChild(el("p", "experiment-note", plural(unmeasured, "run", "runs") + " without GPU telemetry"));
    const open = el("a", "btn experiment-open", runs.length === 1 ? "Open run" : "Open comparison");
    open.href = EXPERIMENT_HASH + group.slug;
    open.setAttribute("aria-label", open.textContent + ": " + group.name);
    card.appendChild(open);
    grid.appendChild(card);
    tableRows.push([group.name, runs.length, unmeasured, wall, energy]);
  }
  if (main) main.appendChild(grid);
  const together = el("p", "experiment-all");
  const all = el("a", null, "Compare all " + model.job_ids.length + " runs together");
  all.href = EXPERIMENT_HASH + "all";
  together.appendChild(all);
  if (main) main.appendChild(together);

  const host = m.tableView;
  if (!host) return;
  host.appendChild(el("h2", null, "Experiments as a table"));
  const tbl = el("table");
  const thead = el("thead");
  thead.appendChild(headRow(["Experiment", ["Runs", true], ["Without GPU telemetry", true], ["Median wall time (s)", true], ["Smallest (s)", true], ["Largest (s)", true], ["Median GPU energy (Wh)", true], ["Smallest (Wh)", true], ["Largest (Wh)", true]]));
  tbl.appendChild(thead);
  const tbody = el("tbody");
  for (const [name, count, unmeasured, wall, energy] of tableRows) {
    const tr = el("tr");
    tr.appendChild(el("td", null, name));
    for (const text of [count, unmeasured]
      .concat(wall ? [wall.median, wall.min, wall.max].map(round2) : [ND, ND, ND])
      .concat(energy ? [(energy.lowerBound ? GE + " " : "") + round2(energy.median), round2(energy.min), round2(energy.max)] : [ND, ND, ND])) {
      tr.appendChild(el("td", "num", text));
    }
    tbody.appendChild(tr);
  }
  tbl.appendChild(tbody);
  host.appendChild(tableWrap(tbl));
}

// Shows the comparison, or, for a file with several experiments, what the
// page address asks for: the index, one experiment (`#group=<name>`) or all
// runs together (`#group=all`). Everything is in the file already.
function startComparison(model, mounts) {
  const m = mounts || resolveReportMounts();
  const controller = new ComparisonController(m);
  const groups = model.experiment_groups || [];
  if (!groups.length) {
    controller.clear();
    renderComparison(model, { command: payload.cli_command, experiment: null }, m, controller);
    return;
  }
  // The index opens as it stands in the markup.
  const verdictHost = m.verdict;
  const opening = {
    verdict: verdictHost ? Array.from(verdictHost.childNodes).map(n => n.cloneNode(true)) : [],
    verdictClass: verdictHost ? verdictHost.className : "verdict",
    heading: m.title ? m.title.textContent : "",
    glyphClass: m.attnGlyph ? m.attnGlyph.className : "glyph",
    exportFigure: exportFigure
  };
  const archive = model.dataset_sha256 ? "archive sha256 " + model.dataset_sha256 : "";
  const factsOf = grpModel => [plural(grpModel.job_ids.length, "run", "runs"), grpModel.run_date_range, archive];
  const show = () => {
    const hash = window.location.hash;
    const slug = hash.indexOf(EXPERIMENT_HASH) === 0 ? hash.slice(EXPERIMENT_HASH.length) : null;
    const group = groups.find(g => g.slug === slug) || null;
    controller.clear();
    if (!group && slug !== "all") {
      setPageHeading(opening.heading, "", factsOf(model), m);
      if (verdictHost) {
        verdictHost.className = opening.verdictClass;
        for (const n of opening.verdict) verdictHost.appendChild(n.cloneNode(true));
      }
      if (m.attnGlyph) {
        m.attnGlyph.textContent = "";
        m.attnGlyph.className = opening.glyphClass;
      }
      showExperimentFigures("all");
      exportFigure = () => ({ svg: embeddedPaperSvg('[data-experiment="all"] .paper-fig-full'), name: "hpc-compose-comparison.svg" });
      renderExperimentIndex(model, m);
      return;
    }
    const nav = el("nav", "experiment-nav no-print");
    nav.setAttribute("aria-label", "Experiments");
    const back = el("a", "btn btn-sm", "← All experiments");
    back.href = "#experiments";
    nav.appendChild(back);
    const topbar = document.querySelector(".topbar");
    if (topbar && topbar.parentNode) topbar.parentNode.insertBefore(nav, topbar);
    const shown = group ? Object.assign({}, group.model, { runs: group.run_indices.map(i => model.runs[i]) }) : model;
    const compared = plural(shown.job_ids.length, "run", "runs") + (shown.factor_name ? " compared by " + shown.factor_name : "");
    setPageHeading(group ? group.name : "All experiments", compared, factsOf(shown), m);
    showExperimentFigures(group ? group.slug : "all");
    renderComparison(shown, {
      command: group ? (withJobs(String(payload.cli_command || ""), shown.job_ids) || payload.cli_command) : payload.cli_command,
      experiment: group ? group.slug : "all"
    }, m, controller);
  };
  window.addEventListener("hashchange", () => {
    show();
    window.scrollTo(0, 0);
    if (m.title) {
      m.title.tabIndex = -1;
      focusAfterPointer(m.title);
    }
  });
  show();
}

function initReportPage() {
  const mounts = resolveReportMounts();
  if (!mounts.reportData) return;
  payload = JSON.parse(mounts.reportData.textContent || "{}");

  // Theme, data tables, paper figure and SVG download controls.
  if (mounts.themeSel) {
    mounts.themeSel.addEventListener("change", () => {
      document.documentElement.setAttribute("data-theme", mounts.themeSel.value);
      rethemeCharts();
    });
  }
  if (typeof window !== "undefined" && window.matchMedia) {
    const mq = window.matchMedia("(prefers-color-scheme: dark)");
    if (mq.addEventListener) mq.addEventListener("change", rethemeCharts);
  }
  if (typeof window !== "undefined") {
    window.addEventListener("resize", resizeCharts);
  }

  // Arrow keys, Home and End move between the tabs of any tablist on the
  // page and select the tab they reach, as the tab role promises; only the
  // selected tab stays in the Tab order.
  document.addEventListener("keydown", e => {
    const tab = e.target && e.target.closest ? e.target.closest('[role="tab"]') : null;
    const list = tab ? tab.closest('[role="tablist"]') : null;
    if (!list || e.ctrlKey || e.metaKey || e.altKey) return;
    const tabs = Array.from(list.querySelectorAll('[role="tab"]'));
    const i = tabs.indexOf(tab);
    let next = null;
    if (e.key === "ArrowRight" || e.key === "ArrowDown") next = tabs[(i + 1) % tabs.length];
    else if (e.key === "ArrowLeft" || e.key === "ArrowUp") next = tabs[(i - 1 + tabs.length) % tabs.length];
    else if (e.key === "Home") next = tabs[0];
    else if (e.key === "End") next = tabs[tabs.length - 1];
    if (!next) return;
    e.preventDefault();
    next.click();
    focusFromAction(next, e);
    for (const t of tabs) t.tabIndex = t.getAttribute("aria-selected") === "true" ? 0 : -1;
  });
  bindPanelToggle(mounts.toggleTable, mounts.tableView, "hidden", "Data tables ↓", "Hide table view");
  bindFigureDialog();

  for (const exportBtn of [mounts.exportSvg, mounts.figureDownload]) {
    if (!exportBtn) continue;
    exportBtn.addEventListener("click", () => {
      const chosen = exportFigure();
      saveFile(chosen.svg, "image/svg+xml;charset=utf-8", chosen.name);
    });
  }
  // The print and export menu closes after a choice, on Escape (focus goes
  // back to its button) and on a click outside it.
  const outMenu = mounts.outputMenu;
  if (outMenu) {
    // The menu opens rightwards, or leftwards when it would leave the page.
    outMenu.addEventListener("toggle", () => {
      if (!outMenu.open) return;
      outMenu.classList.remove("out-menu-end");
      const pop = outMenu.querySelector(".out-menu-pop");
      if (pop && pop.getBoundingClientRect().right > document.documentElement.clientWidth - 8) outMenu.classList.add("out-menu-end");
    });
    outMenu.addEventListener("click", e => {
      if (e.target && e.target.closest && e.target.closest(".out-menu-pop button")) outMenu.open = false;
    });
    outMenu.addEventListener("keydown", e => {
      if (e.key !== "Escape" || !outMenu.open) return;
      e.stopPropagation();
      outMenu.open = false;
      focusFromAction(outMenu.querySelector("summary"), e);
    });
    document.addEventListener("click", e => {
      if (outMenu.open && !outMenu.contains(e.target)) outMenu.open = false;
    });
  }
  if (mounts.printBtn && typeof window !== "undefined" && window.print) {
    mounts.printBtn.addEventListener("click", () => window.print());
  }

  if (payload.mode === "comparison") startComparison(payload.model, mounts);
  else if (payload.mode === "single_run") renderSingleRun(payload.model, mounts);
}

if (typeof document !== "undefined") initReportPage();
