//! Zero-CDN, single-file, offline interactive HTML report generator for
//! `stats --html`, `diff --html`, and `jobs export --report`.
//!
//! Security & integrity invariants:
//! - Browser-enforced `Content-Security-Policy: default-src 'none'` with exact
//!   SHA-256 digests on every inline `<style>` and `<script>` block (no
//!   `'unsafe-inline'`), and `img-src data:` only.
//! - Zero inline `style="…"` attributes: static styling lives in the hashed
//!   stylesheet, dynamic geometry is set through the CSSOM (`element.style`),
//!   SVG presentation attributes, or canvas drawing.
//! - Zero external URLs, zero CDNs, zero inline `onclick=` handlers, and
//!   strict `<`/`>`/`&` escaping inside `<script type="application/json">`.
//! - Inline MIT-licensed `uPlot` v1.6.32 (Copyright (c) 2022 Leon Sorokin) with
//!   attribution preserved in every generated HTML file.
//! - Embeds the shared deterministic Rust SVG figure once, for print, the
//!   "Paper figure" dialog and "Download SVG".
//! - The heading, the verdict of a comparison and the boxes of its cards are
//!   in the markup, so the page keeps its layout when the script fills it.

use std::fmt::Write as _;

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::design_tokens::{
    ComparisonSeriesToken, ThemePalette, design_tokens, render_css_variables,
};

use super::comparison::{ComparisonReportModel, VerdictStatus};
use super::series::{ReportChainOfCustody, SingleRunReportModel};
use super::svg::{render_comparison_column_svg, render_comparison_svg, render_single_run_svg};
use super::xml::{escape_xml_inline, escape_xml_text as xml_escape};

const UPLOT_JS: &str = include_str!("vendor/uplot/uPlot.iife.min.js");
const UPLOT_CSS: &str = include_str!("vendor/uplot/uPlot.min.css");
const UPLOT_LICENSE: &str = include_str!("vendor/uplot/LICENSE.txt");

/// The design tokens the page script draws with: the same palette the page's
/// CSS custom properties are generated from.
#[derive(Serialize)]
struct ReportTokens {
    light: &'static ThemePalette,
    dark: &'static ThemePalette,
    comparison_series: &'static [ComparisonSeriesToken],
}

impl ReportTokens {
    fn current() -> Self {
        let tokens = design_tokens();
        Self {
            light: &tokens.palettes.light,
            dark: &tokens.palettes.dark,
            comparison_series: &tokens.comparison_series,
        }
    }
}

#[derive(Serialize)]
struct SingleRunHtmlPayload<'a> {
    mode: &'static str,
    cli_command: &'a str,
    tokens: ReportTokens,
    model: &'a SingleRunReportModel,
}

#[derive(Serialize)]
struct ComparisonHtmlPayload<'a> {
    mode: &'static str,
    cli_command: &'a str,
    tokens: ReportTokens,
    /// True only when embedded inside a sealed `jobs export --report` bundle (`VIS-26`).
    embedded_in_bundle: bool,
    /// True when `--by-phase` was requested so per-phase breakdown is featured
    /// and expanded by default (`VIS-25`).
    by_phase_focus: bool,
    model: &'a ComparisonReportModel,
}

/// Heading text of one report page.
struct PageHeading {
    /// Document title and print heading.
    title: String,
    /// Main on-screen heading.
    heading: String,
    /// Identifier shown next to the heading, such as `Job 77001`; empty when
    /// the heading already is the identifier.
    tag: String,
}

/// What differs between the pages besides the payload: the text and markup
/// that is in the document before the script runs.
struct PageContent {
    heading: PageHeading,
    /// Facts under the printed heading, such as the state and the date.
    print_facts: Vec<String>,
    /// Inner markup of the parts the script fills in again.
    prerendered: PrerenderedParts,
    /// The paper figure or figures.
    figures: String,
    /// Label and value of every digest the printed page lists.
    provenance: Vec<(String, String)>,
    /// Digest line of the printed footer.
    footer_digests: Vec<String>,
}

/// Markup shown until the script has run, and kept where it is turned off.
/// All of it is empty for a single run, whose script fills hidden parts.
#[derive(Default)]
struct PrerenderedParts {
    /// Verdict tone (`ok`, `warn`, `neutral`) and inner markup.
    verdict: Option<(&'static str, String)>,
    subtitle: String,
    selection_bar: String,
    tiles: String,
    main: String,
}

/// Renders a deterministic, zero-CDN, single-run offline interactive HTML
/// report (`stats --html` and single-job `jobs export --report`).
#[must_use]
pub(crate) fn render_single_run_html(model: &SingleRunReportModel, cli_command: &str) -> String {
    let paper_svg = render_single_run_svg(model, cli_command);
    let payload = SingleRunHtmlPayload {
        mode: "single_run",
        cli_command,
        tokens: ReportTokens::current(),
        model,
    };
    let job_tag = format!("Job {}", model.job_id);
    let heading = if model.display_name == job_tag {
        PageHeading {
            title: job_tag.clone(),
            heading: job_tag,
            tag: String::new(),
        }
    } else {
        PageHeading {
            title: format!("{} · {job_tag}", model.display_name),
            heading: model.display_name.clone(),
            tag: job_tag,
        }
    };
    let state = model.stats_output.inner.scheduler.state.as_str();
    let mut print_facts = vec![
        heading_job(&model.job_id),
        state.to_string(),
        model.run_time_label.clone(),
    ];
    if !model.dataset_sha256.is_empty() {
        print_facts.push(format!("archive sha256 {}", model.dataset_sha256));
    }
    let mut footer_digests = Vec::new();
    if let Some(digest) = &model.bundle_sha256sums_digest {
        footer_digests.push(format!("bundle SHA256SUMS sha256 {digest}"));
    } else if !model.dataset_sha256.is_empty() {
        footer_digests.push(format!("archive sha256 {}", model.dataset_sha256));
    }
    let content = PageContent {
        heading,
        print_facts,
        prerendered: PrerenderedParts::default(),
        figures: paper_svg,
        provenance: model
            .chain_of_custody
            .as_ref()
            .map(custody_digests)
            .unwrap_or_default(),
        footer_digests,
    };
    render_html_shell(&content, &payload, APP_JS)
}

fn heading_job(job_id: &str) -> String {
    format!("Job {job_id}")
}

/// Every digest of a run's chain of custody with its label, in the order of
/// the chain: source, script, configuration, then the image of each service.
fn custody_digests(custody: &ReportChainOfCustody) -> Vec<(String, String)> {
    let mut digests = Vec::new();
    let mut push = |label: String, value: Option<String>| {
        if let Some(value) = value {
            digests.push((label, value));
        }
    };
    let dirty = if custody.git_dirty {
        " (uncommitted changes)"
    } else {
        ""
    };
    let commit = custody.git_sha.as_ref();
    push(
        "Git commit".to_string(),
        commit.map(|sha| format!("{sha}{dirty}")),
    );
    push(
        "Source content sha256".to_string(),
        custody.source_content_hash.clone(),
    );
    push(
        "Batch script sha256".to_string(),
        custody.script_sha256.clone(),
    );
    push(
        "Effective config sha256".to_string(),
        custody.effective_config_sha256.clone(),
    );
    for service in &custody.services {
        for (what, value) in [
            ("image", &service.image_ref),
            ("registry digest", &service.registry_digest),
            ("base image sha256", &service.base_artifact_sha256),
            ("prepare recipe sha256", &service.prepare_recipe_sha256),
            ("runtime image sha256", &service.artifact_sha256),
            ("wrapper sha256", &service.wrap_argv_sha256),
        ] {
            push(format!("{} · {what}", service.service), value.clone());
        }
    }
    digests
}

/// Rendering options for comparison offline HTML reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ComparisonHtmlOptions {
    /// True only when embedded inside a sealed `jobs export --report` bundle.
    pub(crate) embedded_in_bundle: bool,
    /// True when `--by-phase` was requested so per-phase breakdown is featured
    /// and expanded by default.
    pub(crate) by_phase_focus: bool,
}

/// Renders a deterministic, zero-CDN, multi-run comparison offline interactive
/// HTML report (`diff --html`).
#[cfg(test)]
#[must_use]
pub(crate) fn render_comparison_html(model: &ComparisonReportModel, cli_command: &str) -> String {
    render_comparison_html_with_options(model, cli_command, ComparisonHtmlOptions::default())
}

/// Renders a deterministic, zero-CDN, multi-run comparison offline interactive
/// HTML report embedded directly inside a sealed `jobs export --report` bundle.
#[must_use]
pub(crate) fn render_bundle_comparison_html(
    model: &ComparisonReportModel,
    cli_command: &str,
) -> String {
    render_comparison_html_with_options(
        model,
        cli_command,
        ComparisonHtmlOptions {
            embedded_in_bundle: true,
            by_phase_focus: true,
        },
    )
}

/// Renders a deterministic, zero-CDN, multi-run comparison offline interactive
/// HTML report with explicit [`ComparisonHtmlOptions`].
#[must_use]
pub(crate) fn render_comparison_html_with_options(
    model: &ComparisonReportModel,
    cli_command: &str,
    options: ComparisonHtmlOptions,
) -> String {
    let payload = ComparisonHtmlPayload {
        mode: "comparison",
        cli_command,
        tokens: ReportTokens::current(),
        embedded_in_bundle: options.embedded_in_bundle,
        by_phase_focus: options.by_phase_focus,
        model,
    };
    // With several experiments the page shows the figures of the one that is
    // open; `all` are those of every run together.
    let mut figures = comparison_figures(model, cli_command);
    if !model.experiment_groups.is_empty() {
        figures = format!(r#"<div class="fig-experiment" data-experiment="all">{figures}</div>"#);
    }
    let all_jobs = model.job_ids.join(",");
    for group in &model.experiment_groups {
        let command = cli_command.replace(&all_jobs, &group.model.job_ids.join(","));
        let _ = write!(
            figures,
            r#"<div class="fig-experiment hidden" data-experiment="{}">{}</div>"#,
            escape_xml_inline(&group.slug),
            comparison_figures(&group.model, &command)
        );
    }
    let mut print_facts = vec![run_count(model.job_ids.len())];
    if !model.run_date_range.is_empty() {
        print_facts.push(model.run_date_range.clone());
    }
    let archive = (!model.dataset_sha256.is_empty())
        .then(|| format!("archive sha256 {}", model.dataset_sha256));
    print_facts.extend(archive.clone());
    let content = PageContent {
        heading: comparison_heading(model),
        print_facts,
        prerendered: prerender_comparison(model),
        figures,
        provenance: comparison_digests(model),
        footer_digests: archive.into_iter().collect(),
    };
    render_html_shell(&content, &payload, APP_JS)
}

/// The two-column and the one-column figure of one comparison. Both are in
/// the page, so either prints; the page shows one.
fn comparison_figures(model: &ComparisonReportModel, cli_command: &str) -> String {
    format!(
        r#"<div class="paper-fig paper-fig-full">{}</div><div class="paper-fig paper-fig-column">{}</div>"#,
        render_comparison_svg(model, cli_command),
        render_comparison_column_svg(model, cli_command)
    )
}

/// Each distinct digest of the compared runs once, with the runs that share
/// it: runs of one experiment have most of them in common.
fn comparison_digests(model: &ComparisonReportModel) -> Vec<(String, String)> {
    let mut seen: Vec<((String, String), Vec<&str>)> = Vec::new();
    for run in &model.runs {
        let Some(custody) = &run.chain_of_custody else {
            continue;
        };
        for digest in custody_digests(custody) {
            match seen.iter_mut().find(|(known, _)| *known == digest) {
                Some((_, jobs)) => jobs.push(&run.job_id),
                None => seen.push((digest, vec![&run.job_id])),
            }
        }
    }
    seen.into_iter()
        .map(|((label, value), jobs)| {
            let scope = match jobs.as_slice() {
                jobs if jobs.len() == model.runs.len() => "all runs".to_string(),
                [only] => heading_job(only),
                [first, .., last] => format!("{} from {first} to {last}", run_count(jobs.len())),
                [] => String::new(),
            };
            (format!("{label} · {scope}"), value)
        })
        .collect()
}

fn run_count(count: usize) -> String {
    format!("{count} run{}", if count == 1 { "" } else { "s" })
}

/// The opening statement of the experiment index, in place of a verdict.
fn experiment_index_statement(model: &ComparisonReportModel) -> (String, &'static str) {
    (
        format!(
            "These {} belong to {} different experiments, so each experiment is compared on its own.",
            run_count(model.job_ids.len()),
            model.experiment_groups.len()
        ),
        "Open an experiment for its verdict, figures and tables.",
    )
}

/// Most rows of the runs table the first layout holds place for.
const PRERENDERED_RUN_ROWS: usize = 24;

/// Heading facts, verdict, tiles and card boxes of a comparison as the script
/// will lay them out. The class names are those of the script.
fn prerender_comparison(model: &ComparisonReportModel) -> PrerenderedParts {
    let subtitle = xml_escape(&model.run_date_range);
    if !model.experiment_groups.is_empty() {
        let (headline, detail) = experiment_index_statement(model);
        let cards: String = model
            .experiment_groups
            .iter()
            .map(|group| {
                format!(
                    r#"<section class="card experiment-card"><h2>{}</h2><p>{}</p></section>"#,
                    xml_escape(&group.name),
                    run_count(group.model.job_ids.len())
                )
            })
            .collect();
        return PrerenderedParts {
            verdict: Some((
                "neutral",
                prerender_verdict("neutral", "●", &headline, detail),
            )),
            subtitle,
            main: format!(r#"<div class="experiment-grid">{cards}</div>"#),
            ..PrerenderedParts::default()
        };
    }
    // Tone and glyph as `VERDICT_TONES` of the script maps them.
    let (tone, glyph) = match model.verdict.status {
        VerdictStatus::Significant => ("ok", "✓"),
        VerdictStatus::Confounded => ("warn", "▲"),
        VerdictStatus::NoDifference => ("neutral", "●"),
        VerdictStatus::Inconclusive => ("neutral", "◐"),
    };
    let counted = model
        .run_inclusions
        .iter()
        .filter(|run| run.included_by_default)
        .count();
    let tiles: String = if model.contrasts.is_empty() {
        String::new()
    } else {
        model
            .metric_specs
            .iter()
            .filter(|spec| TILE_METRICS.contains(&spec.metric))
            .map(|spec| {
                format!(
                    r#"<div class="kpi"><div class="kpi-label">{}</div><div class="kpi-val">…</div></div>"#,
                    xml_escape(spec.label)
                )
            })
            .collect()
    };
    let rows =
        r#"<div class="skeleton-row"></div>"#.repeat(model.job_ids.len().min(PRERENDERED_RUN_ROWS));
    PrerenderedParts {
        verdict: Some((
            tone,
            prerender_verdict(tone, glyph, &model.verdict.headline, &model.verdict.detail),
        )),
        subtitle,
        selection_bar: format!(
            r#"<span class="sel-count">{counted} of {} runs counted</span>"#,
            model.job_ids.len()
        ),
        tiles,
        main: format!(
            r#"<section class="card skeleton"><h2>Runs</h2>{rows}</section><section class="card skeleton skeleton-chart"><h2>Telemetry over time</h2></section>"#
        ),
    }
}

/// The metrics of the tiles under the verdict, as `TILE_METRICS` of the
/// script lists them.
const TILE_METRICS: [&str; 4] = [
    "wall_seconds",
    "gpu_energy_wh",
    "gpu_util_mean_pct",
    "time_to_ready_s",
];

/// Verdict markup as `fillVerdict` of the script builds it.
fn prerender_verdict(tone: &str, glyph: &str, headline: &str, detail: &str) -> String {
    let glyph_tone = match tone {
        "ok" | "warn" => tone,
        _ => "muted",
    };
    let detail = if detail.is_empty() {
        String::new()
    } else {
        format!(r#"<p class="verdict-detail">{}</p>"#, xml_escape(detail))
    };
    format!(
        r#"<span class="verdict-glyph glyph-{glyph_tone}" aria-hidden="true">{glyph}</span><div class="verdict-body"><p class="verdict-text">{}</p>{detail}</div>"#,
        xml_escape(headline)
    )
}

/// Heading of a comparison page: the workload the runs share, with how many
/// runs are compared and by which factor next to it. Runs that share no name
/// are headed by their number alone, several experiments by both numbers.
fn comparison_heading(model: &ComparisonReportModel) -> PageHeading {
    let run_count = model.job_ids.len();
    if !model.experiment_groups.is_empty() {
        let heading = format!(
            "{run_count} runs in {} experiments",
            model.experiment_groups.len()
        );
        return PageHeading {
            title: heading.clone(),
            heading,
            tag: String::new(),
        };
    }
    let by_factor = model
        .factor_name
        .as_deref()
        .map(|factor| format!("by {factor}"));
    if model.workload_name == format!("{run_count} runs") {
        let heading = format!("Comparison of {run_count} runs");
        return PageHeading {
            title: match &by_factor {
                Some(by_factor) => format!("{heading} {by_factor}"),
                None => heading.clone(),
            },
            heading,
            tag: by_factor.unwrap_or_default(),
        };
    }
    let tag = match &by_factor {
        Some(by_factor) => format!("{run_count} runs compared {by_factor}"),
        None => format!("{run_count} runs compared"),
    };
    PageHeading {
        title: format!("{} · {tag}", model.workload_name),
        heading: model.workload_name.clone(),
        tag,
    }
}

/// The digests the printed page lists under the tables, in two columns.
fn print_provenance_section(digests: &[(String, String)]) -> String {
    if digests.is_empty() {
        return String::new();
    }
    let rows: String = digests
        .iter()
        .map(|(label, value)| {
            format!(
                "<div><dt>{}</dt><dd>{}</dd></div>",
                xml_escape(label),
                xml_escape(value)
            )
        })
        .collect();
    format!(
        r#"
  <section class="print-provenance" aria-label="Provenance digests">
    <h2>Provenance</h2>
    <dl>{rows}</dl>
  </section>
"#
    )
}

fn render_html_shell<T: Serialize>(content: &PageContent, payload: &T, app_js: &str) -> String {
    let PageContent {
        heading,
        print_facts,
        prerendered,
        figures: paper_svg,
        provenance,
        footer_digests,
    } = content;
    let tokens = design_tokens();
    let css_vars = render_css_variables(tokens);
    let json_raw = serde_json::to_string(payload).expect("report payload serializes to JSON");
    let json_safe = escape_json_for_script(&json_raw);
    // The CSP digest covers exactly the text between `<style>` and `</style>`.
    let style_text = format!("\n{css_vars}\n{UPLOT_CSS}\n{REPORT_CSS}\n");
    let csp = content_security_policy(&style_text, paper_svg, app_js);
    let tag_html = if heading.tag.is_empty() {
        String::new()
    } else {
        format!(
            r#"<span class="job-tag">{}</span>"#,
            xml_escape(&heading.tag)
        )
    };
    let (verdict_class, verdict_html) = match &prerendered.verdict {
        Some((tone, html)) => (format!("verdict verdict-{tone}"), html.as_str()),
        None => ("verdict hidden".to_string(), ""),
    };
    let PrerenderedParts {
        subtitle,
        selection_bar,
        tiles,
        main,
        ..
    } = prerendered;
    let tiles_class = if tiles.is_empty() {
        "kpi-strip"
    } else {
        "kpi-strip delta-strip reserved"
    };
    let provenance_html = print_provenance_section(provenance);
    let print_facts = xml_escape(&print_facts.join(" · "));
    let footer_digests = xml_escape(&footer_digests.join(" · "));

    format!(
        r#"<!DOCTYPE html>
<html lang="en" data-theme="auto">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="{csp}">
<title>hpc-compose · {title}</title>
<style>{style_text}</style>
</head>
<body>
<div class="shell">
  <header class="topbar no-print">
    <div class="brand-col">
      <div class="title-row">
        <span id="hpc-attn-glyph" class="glyph" aria-hidden="true"></span>
        <h1 id="hpc-title">{heading_text}</h1>
        {tag_html}
        <span id="hpc-status-badge"></span>
      </div>
      <div class="meta-row">
        <span id="hpc-mode-pill"></span>
        <span id="hpc-subtitle" class="meta-items">{subtitle}</span>
        <span id="hpc-verify-badge"></span>
      </div>
    </div>
    <div class="controls">
      <select id="hpc-theme-sel" class="btn" aria-label="Color theme">
        <option value="auto">Theme: Auto</option>
        <option value="light">Theme: Light</option>
        <option value="dark">Theme: Dark</option>
      </select>
      <button id="hpc-toggle-table" class="btn" type="button" aria-pressed="false">Data tables ↓</button>
      <details id="hpc-output-menu" class="out-menu">
        <summary class="btn">Print &amp; export</summary>
        <div class="out-menu-pop" role="group" aria-label="Print and export">
          <button id="hpc-toggle-preview" class="btn" type="button" aria-haspopup="dialog">Paper figure</button>
          <button id="hpc-print" class="btn" type="button">Print…</button>
          <button id="hpc-export-svg" class="btn btn-primary" type="button">Download SVG</button>
        </div>
      </details>
    </div>
  </header>

  <div class="print-head">
    <h1>hpc-compose · {title}</h1>
    <p>{print_facts}</p>
  </div>
  <noscript><p class="noscript-note no-print">This report draws its charts and tables with JavaScript, which is turned off here. The static figure below states the same result. Open the file with scripts enabled for the interactive views, the tables and the self-check.</p></noscript>
  <section id="hpc-verdict" class="{verdict_class}" aria-label="Verdict">{verdict_html}</section>
  <section id="hpc-trust-strip" class="trust-strip no-print" aria-label="Evidence and telemetry summary">{selection_bar}</section>
  <section id="hpc-kpi-strip" class="{tiles_class}" aria-label="Key metrics">{tiles}</section>
  <main id="hpc-main" class="no-print">{main}</main>
  <section id="hpc-brush-drawer" class="drawer hidden no-print" aria-live="polite"></section>

  <dialog id="hpc-print-figure" class="print-figure" aria-labelledby="hpc-figure-title">
    <div class="figure-bar no-print">
      <h2 id="hpc-figure-title">Paper figure</h2>
      <button id="hpc-figure-download" class="btn btn-primary" type="button">Download SVG</button>
      <button id="hpc-figure-close" class="btn" type="button">Close</button>
    </div>
    <div class="paper-mat" data-theme="light">
      <div class="paper-caption no-print">The figure that prints and downloads: a vector file with fixed fonts and colors, the same for the same data.</div>
      <div id="hpc-svg-host" class="svg-host">{paper_svg}</div>
    </div>
  </dialog>

  <section id="hpc-table-view" class="card hidden" aria-label="Accessible tabular view"></section>
{provenance_html}
  <section id="hpc-adaptive" class="adaptive hidden no-print" aria-labelledby="hpc-adaptive-title">
    <h2 id="hpc-adaptive-title" class="adaptive-rule">Annotations · not measurements</h2>
    <p class="adaptive-note">Notes and interpretations from <code>annotations.jsonl</code>, kept apart from the recorded measurements above. A number in them links to the measurement it cites; a number without a verifiable source is hidden. Left out of print and of the paper figure.</p>
    <div id="hpc-adaptive-entries"></div>
    <div id="hpc-adaptive-live" class="sr-only" aria-live="polite"></div>
  </section>

  <footer class="footer">
    <div class="print-foot">{footer_digests}</div>
    <div>Generated deterministically offline by <strong>hpc-compose</strong> v{ver} · zero external network requests (<code>CSP: default-src 'none'</code>).</div>
    <details class="oss-attribution">
      <summary>Open-source attribution (uPlot v1.6.32, MIT License)</summary>
      <pre class="license-pre">{uplot_license}</pre>
    </details>
  </footer>
</div>
<div id="hpc-tooltip" class="chart-tooltip hidden no-print" role="status" aria-hidden="true"></div>
<script id="hpc-report-data" type="application/json">{json_safe}</script>
<script id="hpc-uplot-lib">{UPLOT_JS}</script>
<script id="hpc-report-app">{app_js}</script>
</body>
</html>
"#,
        title = xml_escape(&heading.title),
        heading_text = xml_escape(&heading.heading),
        ver = env!("CARGO_PKG_VERSION"),
        uplot_license = xml_escape(UPLOT_LICENSE),
    )
}

/// Builds the page's Content-Security-Policy: nothing loads by default, and
/// only the exact inline style blocks (the page stylesheet plus the embedded
/// figure's own `<style>`) and the two inline scripts may apply or run.
/// Browsers apply `style-src` to a `<style>` inside inline SVG as well, so the
/// embedded paper figure's block needs its own hash or the figure renders
/// unstyled (with only a console CSP violation to show for it).
fn content_security_policy(style_text: &str, paper_svg: &str, app_js: &str) -> String {
    let mut style_sources = Vec::new();
    for text in std::iter::once(style_text).chain(style_block_texts(paper_svg)) {
        let source = format!("'sha256-{}'", sha256_base64(text.as_bytes()));
        if !style_sources.contains(&source) {
            style_sources.push(source);
        }
    }
    let style_sources = style_sources.join(" ");
    format!(
        "default-src 'none'; style-src {style_sources}; script-src 'sha256-{}' 'sha256-{}'; img-src data:; base-uri 'none'; form-action 'none'",
        sha256_base64(UPLOT_JS.as_bytes()),
        sha256_base64(app_js.as_bytes()),
    )
}

/// Text of every `<style>…</style>` block in `markup`, in document order.
fn style_block_texts(markup: &str) -> Vec<&str> {
    const OPEN: &str = "<style>";
    const CLOSE: &str = "</style>";
    let mut texts = Vec::new();
    let mut rest = markup;
    while let Some(start) = rest.find(OPEN) {
        let after_open = &rest[start + OPEN.len()..];
        let Some(end) = after_open.find(CLOSE) else {
            break;
        };
        texts.push(&after_open[..end]);
        rest = &after_open[end + CLOSE.len()..];
    }
    texts
}

/// Escapes `<`, `>`, `&`, U+2028, and U+2029 inside `<script type="application/json">`
/// so untrusted job strings can never break out of the script element.
pub(crate) fn escape_json_for_script(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            _ => out.push(ch),
        }
    }
    out
}

/// Computes standard RFC 4648 base64 of the SHA-256 digest of `bytes` for CSP
/// `'sha256-...'` directives (zero extra crate dependencies).
pub(crate) fn sha256_base64(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    crate::domain::base64_encode(&digest)
}

const REPORT_CSS: &str = include_str!("assets/report.css");
#[cfg(test)]
const PORTS_JS: &str = include_str!("assets/ports.js");

/// Deterministic self-verifying vanilla JS application embedded directly inside
/// every offline HTML report, combining the Rust-twin ports in `assets/ports.js`
/// with the DOM/chart UI in `assets/app.js` inside one strict-mode IIFE.
/// Exposes `globalThis.__hpcVerifySingleRun` (and companion parity hooks) so
/// tests can execute the exact JS-vs-Rust integrators directly in Node.js.
pub(crate) const APP_JS: &str = concat!(
    "(function(){\n\"use strict\";\n",
    include_str!("assets/ports.js"),
    "\n",
    include_str!("assets/app.js"),
    "\n})();\n",
);

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::super::comparison::load_comparison_model_from_archive;
    use super::super::series::load_single_run_model_from_archive_with_options;
    use super::super::test_fixtures::{FixtureRun, write_tracked_job};
    use super::*;

    fn single_run_archive() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        let run = FixtureRun {
            with_outage: true,
            gpus: 2,
            ..FixtureRun::new("91001")
        };
        write_tracked_job(dir.path(), &run);
        dir
    }

    fn single_run_page(archive: &Path) -> String {
        let model =
            load_single_run_model_from_archive_with_options(archive, Some("91001"), ".", false)
                .expect("single-run model");
        render_single_run_html(&model, "hpc-compose stats --archive-root . --job-id 91001")
    }

    fn comparison_archive() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        for (job_id, tp_size) in [("92001", "1"), ("92002", "2")] {
            let run = FixtureRun {
                tp_size: tp_size.to_string(),
                ..FixtureRun::new(job_id)
            };
            write_tracked_job(dir.path(), &run);
        }
        dir
    }

    fn comparison_page(archive: &Path) -> String {
        let ids = ["92001".to_string(), "92002".to_string()];
        let model = load_comparison_model_from_archive(
            archive,
            &ids,
            None,
            super::super::series::ReportSource::Archive("."),
        )
        .expect("comparison model");
        render_comparison_html(
            &model,
            "hpc-compose diff --jobs 92001,92002 --archive-root .",
        )
    }

    fn content_security_policy_of(html: &str) -> &str {
        html.split("http-equiv=\"Content-Security-Policy\" content=\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .expect("CSP meta tag")
    }

    fn script_body<'a>(html: &'a str, id: &str) -> &'a str {
        let open = format!("<script id=\"{id}\">");
        html.split(open.as_str())
            .nth(1)
            .and_then(|rest| rest.split("</script>").next())
            .expect("script block")
    }

    /// The policy must pin every inline block by digest and leave nothing
    /// else loadable; inline style attributes would be blocked, so none may
    /// exist.
    fn assert_csp_pins_inline_blocks(html: &str) {
        let csp = content_security_policy_of(html);
        assert!(
            csp.starts_with("default-src 'none'; style-src 'sha256-"),
            "{csp}"
        );
        assert!(csp.contains("; img-src data:; "), "{csp}");
        assert!(
            csp.contains("base-uri 'none'") && csp.contains("form-action 'none'"),
            "{csp}"
        );
        assert!(
            !csp.contains("unsafe-inline") && !csp.contains("blob:"),
            "{csp}"
        );
        let styles = style_block_texts(html);
        let figures = html
            .matches(r#"<svg xmlns="http://www.w3.org/2000/svg" width="#)
            .count();
        assert!(figures >= 1, "no embedded figure");
        assert_eq!(
            styles.len(),
            1 + figures,
            "page stylesheet plus one stylesheet per embedded figure"
        );
        for text in styles {
            let digest = format!("'sha256-{}'", sha256_base64(text.as_bytes()));
            assert!(csp.contains(&digest), "style block {digest} not pinned");
        }
        for id in ["hpc-uplot-lib", "hpc-report-app"] {
            let digest = format!(
                "'sha256-{}'",
                sha256_base64(script_body(html, id).as_bytes())
            );
            assert!(csp.contains(&digest), "script {id} not pinned");
        }
        assert!(!html.contains("style=\""), "inline style attribute found");
        assert!(!html.contains("style='"), "inline style attribute found");
        assert!(!html.contains(" onclick="));
    }

    #[test]
    fn single_run_page_pins_inline_blocks_names_the_run_and_is_deterministic() {
        let archive = single_run_archive();
        let html = single_run_page(archive.path());
        assert_csp_pins_inline_blocks(&html);
        assert!(html.contains("<title>hpc-compose · fixture-bench · Job 91001</title>"));
        assert!(html.contains(r#"<h1 id="hpc-title">fixture-bench</h1>"#));
        assert!(html.contains(r#"<span class="job-tag">Job 91001</span>"#));
        assert!(
            html.contains(
                r#"<section id="hpc-verdict" class="verdict hidden" aria-label="Verdict">"#
            )
        );
        assert_eq!(
            html,
            single_run_page(archive.path()),
            "output must be byte-for-byte stable"
        );
        // PERF-07: paper SVG is embedded strictly once in `#hpc-svg-host`,
        // never duplicated inside the JSON payload.
        let json_payload = html
            .split(r#"<script id="hpc-report-data" type="application/json">"#)
            .nth(1)
            .and_then(|rest| rest.split("</script>").next())
            .expect("json payload");
        assert!(
            !json_payload.contains("\"paper_svg\""),
            "single-run JSON payload must not duplicate paper_svg"
        );
    }

    #[test]
    fn comparison_page_pins_inline_blocks_and_names_runs_and_factor() {
        let archive = comparison_archive();
        let html = comparison_page(archive.path());
        assert_csp_pins_inline_blocks(&html);
        assert!(
            html.contains(
                "<title>hpc-compose · fixture-bench · 2 runs compared by TP_SIZE</title>"
            )
        );
        assert!(html.contains(r#"<h1 id="hpc-title">fixture-bench</h1>"#));
        assert!(html.contains(r#"<span class="job-tag">2 runs compared by TP_SIZE</span>"#));
        // Print carries the two-column figure and the one-column figure at
        // their printed widths; the page shows the one chosen.
        assert!(html.contains(
            r#"<div class="paper-fig paper-fig-full"><svg xmlns="http://www.w3.org/2000/svg" width="178mm""#
        ));
        assert!(html.contains(
            r#"<div class="paper-fig paper-fig-column"><svg xmlns="http://www.w3.org/2000/svg" width="85mm""#
        ));
        assert_eq!(
            html,
            comparison_page(archive.path()),
            "output must be byte-for-byte stable"
        );
        let json_payload = html
            .split(r#"<script id="hpc-report-data" type="application/json">"#)
            .nth(1)
            .and_then(|rest| rest.split("</script>").next())
            .expect("json payload");
        assert!(
            !json_payload.contains("\"paper_svg\""),
            "comparison JSON payload must not duplicate paper_svg"
        );
        assert!(
            !json_payload.contains("\"paper_svg_column\""),
            "comparison JSON payload must not duplicate paper_svg_column"
        );
    }

    #[test]
    fn toolbar_groups_print_and_export_in_one_menu_and_comparison_controls_reach_by_keyboard() {
        let archive = comparison_archive();
        let html = comparison_page(archive.path());
        // "Data tables" stays a button of its own; print and export share one
        // named menu, so the toolbar fits a phone's width.
        let menu_start = html
            .find(r#"<details id="hpc-output-menu" class="out-menu">"#)
            .expect("print and export menu");
        let menu = &html[menu_start..menu_start + html[menu_start..].find("</details>").unwrap()];
        assert!(menu.contains(r#"<summary class="btn">Print &amp; export</summary>"#));
        for id in ["hpc-toggle-preview", "hpc-print", "hpc-export-svg"] {
            assert!(menu.contains(&format!(r#"id="{id}""#)), "{id} in the menu");
        }
        assert!(!menu.contains("hpc-toggle-table"));
        // The whole cell and the job ID toggle a run; the metric tabs keep
        // only the selected tab in the Tab order and control the chart.
        assert!(APP_JS.contains("const hit = el(\"label\", \"run-hit\");"));
        assert!(APP_JS.contains("jobLabel.htmlFor = cb.id;"));
        assert!(APP_JS.contains("t.tabIndex = t === b ? 0 : -1;"));
        assert!(APP_JS.contains("b.setAttribute(\"aria-controls\", ovBox.id);"));
    }

    #[test]
    fn style_blocks_are_found_in_order_and_unterminated_blocks_are_ignored() {
        let markup = "<style>a{}</style><p></p><svg><style>\n.b{}\n</style></svg><style>c";
        assert_eq!(style_block_texts(markup), vec!["a{}", "\n.b{}\n"]);
        assert!(style_block_texts("<p>no styles</p>").is_empty());
    }

    #[test]
    fn app_script_has_no_markup_breakouts_network_primitives_or_inline_styles() {
        for forbidden in [
            "</script",
            "<!--",
            "<script",
            "fetch(",
            "XMLHttpRequest",
            "WebSocket(",
            "EventSource(",
            "style=\"",
            "innerHTML",
            "setAttribute(\"style\"",
        ] {
            assert!(!APP_JS.contains(forbidden), "APP_JS contains {forbidden}");
        }
        let urls: Vec<&str> = APP_JS
            .match_indices("http")
            .map(|(idx, _)| &APP_JS[idx..])
            .filter(|rest| rest.starts_with("http://") || rest.starts_with("https://"))
            .collect();
        assert!(
            urls.iter()
                .all(|rest| rest.starts_with("http://www.w3.org/2000/svg")),
            "only the SVG namespace URL may appear"
        );
        assert!(!REPORT_CSS.contains("@import") && !REPORT_CSS.contains("url("));
    }

    /// The page behaviour below runs only in a browser, so the script text
    /// itself is pinned; the rendered result is checked by screenshot.
    #[test]
    fn single_run_script_states_titles_units_and_notes_the_way_the_tool_does() {
        // One title per finding: the one the CLI and `watch` use.
        assert!(!APP_JS.contains("Sawtooth") && !REPORT_CSS.contains(".diag-tag"));
        assert!(APP_JS.contains("el(\"span\", \"diag-title\", f.title)"));
        // Table view: idle time is GPU-seconds, a queued job has no uptime.
        assert!(APP_JS.contains(
            "[\"Planned idle (GPU-s\" + totalsScope + \")\", true], [\"Unplanned idle (GPU-s\" + totalsScope + \")\", true]"
        ));
        assert!(!APP_JS.contains("Idle (s)"));
        assert!(APP_JS.contains("const queued = r.kind === \"builtin_queue\";"));
        // `?` is a shortcut, lists itself, and Esc closes the list first.
        assert!(APP_JS.contains("[\"?\", \"Show or hide these shortcuts\"]"));
        assert!(
            APP_JS.contains("if (e.key !== \"?\" || e.ctrlKey || e.metaKey || e.altKey) return;")
        );
        let escape = APP_JS
            .find("if (e.key !== \"Escape\") return;")
            .expect("page-wide Escape handler");
        let closes_list = APP_JS[escape..].find("kbdPop.open = false;").unwrap();
        let resets_zoom = APP_JS[escape..].find("resetZoom();").unwrap();
        assert!(closes_list < resets_zoom);
        // GPU-time reads like the rest of the tool.
        assert!(!APP_JS.contains("\"GPU-time\""));
        assert!(APP_JS.contains("globalThis.__hpcFormatGpuTime = fmtGpuTime;"));
        // A live report says that it lists no artifacts, and "none" is only
        // said of logs that were read.
        assert!(APP_JS.contains("Artifacts are not listed in a live report · "));
        assert!(APP_JS.contains("(logsExported ? \" (none)\" : \" (logs not included)\")"));
        // MIG-enabled boards are named as such.
        assert!(APP_JS.contains(
            "MIG-enabled board: NVML reports no utilization; memory and power are included"
        ));
        // Focus set after a pointer action draws no ring; every other
        // programmatic focus goes through the keyboard path.
        assert!(REPORT_CSS.contains("\n.pointer-focus:focus-visible{outline:none}\n"));
        assert_eq!(APP_JS.matches(".focus(").count(), 2);
        assert!(
            APP_JS.contains(
                "tlCard.addEventListener(\"mousedown\", () => focusAfterPointer(tlCard));"
            )
        );
        assert!(!APP_JS.contains("classList.add(\"fact-hit\");\n    block.scrollIntoView"));
        // The state track describes GPU telemetry.
        assert!(APP_JS.contains("const primaryTelemetry = "));
        // The report tells live from archive by the model, not by a label.
        assert!(APP_JS.contains("const isLive = model.live === true;"));
        // The page knows the placeholder of an archive given by an absolute
        // directory and says what it stands for.
        assert!(APP_JS.contains(&format!(
            "const ARCHIVE_ROOT_PLACEHOLDER = \"{}\";",
            super::super::series::ARCHIVE_ROOT_PLACEHOLDER
        )));
        assert!(APP_JS.contains(" in these commands stands for the directory of this archive."));
        // Every "not observed" hatch leans the same way.
        assert!(REPORT_CSS.contains("repeating-linear-gradient(135deg"));
        assert!(!REPORT_CSS.contains("repeating-linear-gradient(45deg"));
        // Paths wrap after a slash rather than inside a name.
        assert!(APP_JS.contains("fileCell.appendChild(pathEl(\"file-path\", e.relative_path));"));
        // B7: citation clicks bind tableHost & toggleBtn and update button text.
        assert!(APP_JS.contains("const tableHost = document.getElementById(\"hpc-table-view\");"));
        assert!(
            APP_JS.contains("const toggleBtn = document.getElementById(\"hpc-toggle-table\");")
        );
        assert!(APP_JS.contains("toggleBtn.textContent = \"Hide table view\";"));
        // H18: copyable CLI commands shell-quote job_id.
        assert!(APP_JS.contains("shellQuote(model.job_id)"));
        // Copy YAML uses copyText() with file:// fallback.
        assert!(APP_JS.contains("copyText(rec.draft.yaml, copyBtn)"));
        // Dark-mode individual run trace opacity exceeds 3:1 contrast threshold.
        assert!(APP_JS.contains("isDarkActive() ? 0.72 : 0.5"));
    }

    #[test]
    fn base64_and_script_json_escaping_prevent_xss_breakout() {
        assert_eq!(
            sha256_base64(b""),
            "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
        );
        let escaped = escape_json_for_script(r#"{"note":"</script><script>alert(1)&</script>"}"#);
        assert!(!escaped.contains("</script>"));
        assert!(!escaped.contains('<'));
        assert!(!escaped.contains('>'));
        assert!(!escaped.contains('&'));
        let parsed: serde_json::Value = serde_json::from_str(&escaped).expect("valid JSON");
        assert_eq!(
            parsed["note"],
            serde_json::json!("</script><script>alert(1)&</script>")
        );
    }

    #[test]
    fn uplot_vendor_assets_carry_mit_license_and_expected_sha256() {
        assert!(UPLOT_LICENSE.contains("The MIT License (MIT)"));
        assert!(UPLOT_LICENSE.contains("Leon Sorokin"));
        let hex_sha = hex::encode(Sha256::digest(UPLOT_JS.as_bytes()));
        assert_eq!(
            hex_sha,
            "19c8d4c6ad88929a79f4ae49d6f7161566dfd0ba3d15cc495e974f787eb78f1f"
        );
        assert!(!UPLOT_CSS.is_empty());
    }

    #[test]
    fn comparison_page_has_unique_dom_ids_and_deduplicated_csp_style_hashes() {
        let archive = comparison_archive();
        let html = comparison_page(archive.path());
        // Single-run SVG defs must not be emitted into comparison figures, and
        // every DOM/SVG `id="..."` before the script payloads must be unique.
        for single_run_def in [
            "id=\"hpc-hatch-unobserved\"",
            "id=\"hpc-grad-gpu\"",
            "id=\"hpc-grad-pwr\"",
        ] {
            assert!(
                !html.contains(single_run_def),
                "comparison HTML must not carry single-run def {single_run_def}"
            );
        }
        let markup = html
            .split(r#"<script id="hpc-report-data""#)
            .next()
            .expect("script payload start");
        let mut seen = std::collections::BTreeSet::new();
        for piece in markup.split(" id=\"").skip(1) {
            let id = piece.split('"').next().expect("closing quote");
            assert!(
                seen.insert(id),
                "duplicate DOM/SVG id `{id}` in comparison HTML"
            );
        }
        // The two embedded comparison SVGs share an identical `<style>` block;
        // `style-src` must deduplicate identical hashes in deterministic order.
        let csp = content_security_policy_of(&html);
        let style_src = csp
            .split("style-src ")
            .nth(1)
            .and_then(|rest| rest.split(';').next())
            .expect("style-src directive");
        let hashes: Vec<&str> = style_src.split_whitespace().collect();
        let unique: std::collections::BTreeSet<&str> = hashes.iter().copied().collect();
        assert_eq!(
            hashes.len(),
            unique.len(),
            "duplicate style-src hashes in CSP: {style_src}"
        );
        assert_eq!(
            hashes.len(),
            2,
            "expected page style hash + one deduplicated SVG style hash: {style_src}"
        );

        // Single-run HTML still includes all single-run defs inside its SVG.
        let single_archive = single_run_archive();
        let single_html = single_run_page(single_archive.path());
        for def in [
            "id=\"hpc-hatch-unobserved\"",
            "id=\"hpc-grad-gpu\"",
            "id=\"hpc-grad-pwr\"",
            "id=\"hpc-hatch-partial\"",
            "id=\"hpc-grad-vram\"",
        ] {
            assert!(
                single_html.contains(def),
                "single-run HTML missing def {def}"
            );
        }
    }

    #[test]
    fn report_script_fixes_cpu_brush_integrator_annotations_and_with_jobs_quoting() {
        // REPORT-02: safe maxOf, bucket overlap, and honest prebucketed label.
        assert!(!APP_JS.contains("Math.max.apply(null, cpuIn)"));
        assert!(APP_JS.contains("maxOf(cpuIn, -Infinity)"));
        assert!(APP_JS.contains("bucketStart < to && bucketEnd >= from"));
        assert!(APP_JS.contains("CPU mean · bucket peak (buckets)"));
        // REPORT-06: verifySingleRun cross-checks allocation_evidence, and
        // integrateRun matches Rust's scope/empty/tail rules.
        assert!(APP_JS.contains("summary.allocation_evidence !== js.allocation_evidence"));
        assert!(
            APP_JS.contains(
                "e.expected > 1 && (e.scope === \"unknown\" || e.scope === \"batch_node\")"
            )
        );
        assert!(!APP_JS.contains("!win && opt.unobservedTailSeconds != null"));
        // REPORT-07: structured annotation classification without author regex.
        assert!(!APP_JS.contains("/mcp|agent|llm|model|bot/i"));
        assert!(APP_JS.contains("rec.provenance === \"inferred\""));
        assert!(APP_JS.contains("rec.kind === \"triage\""));
        assert!(APP_JS.contains("rec.kind === \"draft_spec\""));
        // REPORT-11: withJobs scans past POSIX single-quote escapes.
        assert!(APP_JS.contains("cmd.startsWith(\"'\\\\''\", i)"));
    }

    #[test]
    fn progressive_disclosure_layout_preserves_order_and_fold_controls() {
        // Single-run: 4-tile desktop grid, conditional diagnostics, timeline hero
        // before topology/files, single-GPU heatmap and files folded by default.
        assert!(REPORT_CSS.contains(".kpi-run{grid-template-columns:repeat(4,minmax(0,1fr))}"));
        assert!(REPORT_CSS.contains(".card-details>summary"));
        assert!(APP_JS.contains("if (hasIssues) {"));
        assert!(APP_JS.contains("Per-device GPU breakdown (1 GPU)"));
        assert!(APP_JS.contains("Service dependency diagram ("));
        assert!(APP_JS.contains("makeFoldCard(\"Files, Logs & Commands\""));
        // Comparison: Runs table before dot plots, secondary metrics folded,
        // matrix & reproduce folded cleanly.
        assert!(APP_JS.contains("makeFoldCard(\"What differs between the runs\""));
        assert!(APP_JS.contains("makeFoldCard(\"Reproduce & export\""));
        assert!(APP_JS.contains("More metrics ("));
        let runs_append = APP_JS
            .find("main.appendChild(runCard);")
            .expect("runs card appended");
        let ov_append = APP_JS
            .find("main.appendChild(ovCard);")
            .expect("overlay card appended");
        let dot_append = APP_JS
            .find("main.appendChild(dotCard);")
            .expect("dot card appended");
        assert!(
            runs_append < ov_append && ov_append < dot_append,
            "comparison must order Runs -> Telemetry overlay -> Per-run dot plots"
        );
    }

    #[test]
    fn scalar_app_metrics_and_comparison_all_run_diffs_contracts() {
        assert!(REPORT_CSS.contains(".app-scalar-grid{"));
        assert!(REPORT_CSS.contains(".runs-table th.app-col{"));
        assert!(APP_JS.contains("const buildScalarAppGrid ="));
        assert!(
            APP_JS.contains(
                "const scalarApp = appMetrics.filter(m => (m.points || []).length === 1);"
            )
        );
        assert!(APP_JS.contains("const showAllRunDiffs = countedNow() < 2 && settings.length === 0 && leftOutSettings.length > 0;"));
        assert!(APP_JS.contains(
            "const isHexDigest = !flat && v != null && /^[0-9a-f]{64}$/i.test(String(v));"
        ));
    }

    #[test]
    fn chain_of_custody_panel_is_non_circular_and_csp_clean() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut run = super::super::test_fixtures::FixtureRun::new("94001");
        run.gpus = 2;
        super::super::test_fixtures::write_tracked_job(tmp.path(), &run);
        let mut model = super::super::series::load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("94001"),
            "bundle-94001",
            false,
        )
        .expect("load model");
        model.chain_of_custody = Some(super::super::series::ReportChainOfCustody {
            git_sha: Some("abcdef1234567890abcdef1234567890abcdef12".to_string()),
            git_dirty: true,
            git_branch: Some("main".to_string()),
            source_content_hash: Some("11".repeat(32)),
            script_sha256: Some("22".repeat(32)),
            effective_config_sha256: Some("33".repeat(32)),
            services: vec![
                super::super::series::ReportServiceCustody {
                    service: "trainer".to_string(),
                    image_ref: Some(
                        "docker://nvcr.io/nvidia/pytorch:24.09-py3@sha256:4444444444444444444444444444444444444444444444444444444444444444"
                            .to_string(),
                    ),
                    registry_digest: Some(format!("sha256:{}", "44".repeat(32))),
                    base_artifact_sha256: Some("55".repeat(32)),
                    prepare_recipe_sha256: Some("66".repeat(32)),
                    artifact_sha256: Some("77".repeat(32)),
                    base_verification: Some(crate::trust::ContainerVerificationReceipt {
                        backend: crate::trust::VerificationBackendKind::SshSig,
                        verified_artifact_sha256: "55".repeat(32),
                        verified_artifact_size_bytes: 1_048_576,
                        verified_at_unix: 1_765_000_000,
                        principal: "release-bot@hpc.example".to_string(),
                        key_fingerprint: "SHA256:testfingerprint12345".to_string(),
                        namespace: crate::trust::SignatureNamespace::ContainerV1
                            .as_str()
                            .to_string(),
                        trust_root_sha256: Some("88".repeat(32)),
                        offline: true,
                    }),
                    runtime_verification: None,
                    wrap_label: Some("nsys".to_string()),
                    wrap_argv_sha256: Some("99".repeat(32)),
                },
                super::super::series::ReportServiceCustody {
                    service: "helper".to_string(),
                    image_ref: Some("docker://alpine:3.20".to_string()),
                    registry_digest: None,
                    base_artifact_sha256: None,
                    prepare_recipe_sha256: None,
                    artifact_sha256: Some("aa".repeat(32)),
                    base_verification: None,
                    runtime_verification: None,
                    wrap_label: None,
                    wrap_argv_sha256: None,
                },
            ],
        });
        let html = render_single_run_html(
            &model,
            "hpc-compose stats --archive-root bundle-94001 --html report.html",
        );
        assert!(html.contains("Provenance & Chain of Custody"));
        assert!(html.contains("Generated from the sealed bundle "));
        assert!(html.contains("Verify detached signatures externally via CLI"));
        assert!(html.contains("hpc-compose jobs export --verify "));
        assert!(html.contains("ssh-keygen -Y verify"));
        assert!(html.contains("release-bot@hpc.example"));
        assert!(!html.contains("style=\""), "strict CSP: no inline styles");

        // Embedded bundle report marks `embedded_in_bundle: true`, standalone marks `false`.
        let standalone_data = html
            .split(r#"<script id="hpc-report-data" type="application/json">"#)
            .nth(1)
            .and_then(|s| s.split("</script>").next())
            .expect("standalone payload");
        let standalone_json: serde_json::Value =
            serde_json::from_str(standalone_data).expect("parse standalone payload");
        assert_eq!(standalone_json["model"]["embedded_in_bundle"], false);

        model.embedded_in_bundle = true;
        let bundle_html = render_single_run_html(
            &model,
            "hpc-compose stats --archive-root . --html report.html",
        );
        let bundle_data = bundle_html
            .split(r#"<script id="hpc-report-data" type="application/json">"#)
            .nth(1)
            .and_then(|s| s.split("</script>").next())
            .expect("bundle payload");
        let bundle_json: serde_json::Value =
            serde_json::from_str(bundle_data).expect("parse bundle payload");
        assert_eq!(bundle_json["model"]["embedded_in_bundle"], true);
        assert!(bundle_html.contains("This offline HTML file lives inside the sealed bundle"));
        if let Ok(dump_path) = std::env::var("HPC_COMPOSE_DUMP_CUSTODY_HTML") {
            std::fs::write(dump_path, &html).expect("dump custody html");
        }
    }

    #[test]
    fn comparison_by_phase_and_bundle_flags_are_distinct_in_payload() {
        let archive = comparison_archive();
        let ids = ["92001".to_string(), "92002".to_string()];
        let model = load_comparison_model_from_archive(
            archive.path(),
            &ids,
            None,
            super::super::series::ReportSource::Archive("."),
        )
        .expect("comparison model");
        let plain = render_comparison_html(
            &model,
            "hpc-compose diff --jobs 92001,92002 --archive-root .",
        );
        // Flag tokens inside `cli_command` must not implicitly toggle `by_phase_focus`.
        let plain_with_flag_text = render_comparison_html(
            &model,
            "hpc-compose diff --jobs 92001,92002 --archive-root . --by-phase",
        );
        let by_phase = render_comparison_html_with_options(
            &model,
            "hpc-compose diff --jobs 92001,92002 --archive-root . --by-phase",
            ComparisonHtmlOptions {
                embedded_in_bundle: false,
                by_phase_focus: true,
            },
        );
        let bundled = render_bundle_comparison_html(
            &model,
            "hpc-compose diff --jobs 92001,92002 --archive-root . --by-phase --html report.html",
        );
        assert_ne!(plain, by_phase, "--by-phase comparison HTML must differ");
        let extract_payload = |html: &str| -> serde_json::Value {
            let raw = html
                .split(r#"<script id="hpc-report-data" type="application/json">"#)
                .nth(1)
                .and_then(|s| s.split("</script>").next())
                .expect("payload");
            serde_json::from_str(raw).expect("valid payload JSON")
        };
        let p_plain = extract_payload(&plain);
        let p_flag_text = extract_payload(&plain_with_flag_text);
        let p_phase = extract_payload(&by_phase);
        let p_bundle = extract_payload(&bundled);
        assert_eq!(p_plain["by_phase_focus"], false);
        assert_eq!(p_plain["embedded_in_bundle"], false);
        assert_eq!(p_flag_text["by_phase_focus"], false);
        assert_eq!(p_phase["by_phase_focus"], true);
        assert_eq!(p_phase["embedded_in_bundle"], false);
        assert_eq!(p_bundle["by_phase_focus"], true);
        assert_eq!(p_bundle["embedded_in_bundle"], true);
    }

    fn production_source_defines_symbol(source: &str, symbol: &str) -> bool {
        for raw_line in source.lines() {
            let trimmed = raw_line.trim_start();
            if trimmed.starts_with("mod tests") && trimmed.contains('{') {
                break;
            }
            if trimmed.starts_with("//") {
                continue;
            }
            let mut rest = trimmed;
            if let Some(after_pub) = rest.strip_prefix("pub") {
                let after_pub = after_pub.trim_start();
                if let Some(in_parens) = after_pub.strip_prefix('(') {
                    if let Some((_, after_close)) = in_parens.split_once(')') {
                        rest = after_close.trim_start();
                    }
                } else if after_pub.len() < rest.len() - 3 {
                    rest = after_pub;
                }
            }
            for qualifier in ["async ", "unsafe "] {
                if let Some(after) = rest.strip_prefix(qualifier) {
                    rest = after.trim_start();
                }
            }
            // Handle `const fn` as well as plain `const`.
            let after_item_kw = if let Some(after) = rest.strip_prefix("const fn ") {
                Some(after.trim_start())
            } else {
                ["fn ", "const ", "static ", "struct ", "enum ", "type "]
                    .into_iter()
                    .find_map(|kw| rest.strip_prefix(kw).map(str::trim_start))
            };
            let Some(after_kw) = after_item_kw else {
                continue;
            };
            let Some(tail) = after_kw.strip_prefix(symbol) else {
                continue;
            };
            let boundary = tail
                .bytes()
                .next()
                .is_none_or(|b| !(b.is_ascii_alphanumeric() || b == b'_'));
            if boundary {
                return true;
            }
        }
        false
    }

    #[test]
    fn ports_js_rust_twin_annotations_reference_existing_files_and_symbols() {
        assert!(
            !PORTS_JS.contains("document.") && !PORTS_JS.contains("window."),
            "assets/ports.js must stay pure (no DOM/browser globals)"
        );

        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut annotations = Vec::new();
        for (idx, line) in PORTS_JS.lines().enumerate() {
            let trimmed = line.trim();
            let Some(spec) = trimmed.strip_prefix("// Rust twin:") else {
                continue;
            };
            let spec = spec.trim();
            let Some((rel_path, symbol)) = spec.split_once("::") else {
                panic!(
                    "malformed `// Rust twin:` annotation at assets/ports.js:{}: `{trimmed}` (expected `src/<path>::<symbol>`)",
                    idx + 1
                );
            };
            assert!(
                rel_path.starts_with("src/") && rel_path.ends_with(".rs"),
                "unexpected twin path `{rel_path}` at assets/ports.js:{}",
                idx + 1
            );
            assert!(
                !symbol.is_empty()
                    && symbol
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "unexpected twin symbol `{symbol}` at assets/ports.js:{}",
                idx + 1
            );
            annotations.push((idx + 1, rel_path, symbol));
        }

        assert!(
            annotations.len() >= 50,
            "expected comprehensive Rust-twin annotations in assets/ports.js, found only {}",
            annotations.len()
        );

        let mut cache = std::collections::BTreeMap::<&str, String>::new();
        for (line_no, rel_path, symbol) in annotations {
            let source = cache.entry(rel_path).or_insert_with(|| {
                let full_path = manifest_dir.join(rel_path);
                std::fs::read_to_string(&full_path).unwrap_or_else(|err| {
                    panic!(
                        "assets/ports.js:{line_no} references missing Rust twin file `{rel_path}`: {err}"
                    )
                })
            });
            assert!(
                production_source_defines_symbol(source, symbol),
                "assets/ports.js:{line_no} references `{rel_path}::{symbol}`, which was not found as a production item in `{rel_path}`"
            );
        }
    }

    #[test]
    fn report_js_assets_pass_node_syntax_check() {
        use std::io::Write;
        use std::process::Command;

        let skip_allowed =
            std::env::var("HPC_COMPOSE_SKIP_NODE_TESTS").is_ok_and(|value| value == "1");
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        for rel_path in ["src/report/assets/ports.js", "src/report/assets/app.js"] {
            let full_path = manifest_dir.join(rel_path);
            assert!(full_path.is_file(), "missing report JS asset `{rel_path}`");
            match Command::new("node").arg("--check").arg(&full_path).output() {
                Ok(output) => {
                    assert!(
                        output.status.success(),
                        "`node --check {rel_path}` failed:\n{}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    if !skip_allowed {
                        panic!(
                            "Node.js is required to syntax-check `{rel_path}`: `node` was not found on PATH. \
                             Install Node.js, or set HPC_COMPOSE_SKIP_NODE_TESTS=1 to skip Node checks."
                        );
                    }
                    let _ = writeln!(
                        std::io::stderr(),
                        "skipped report::html::tests::report_js_assets_pass_node_syntax_check: \
                         Node.js (`node`) is not installed and HPC_COMPOSE_SKIP_NODE_TESTS=1 is set"
                    );
                    return;
                }
                Err(err) => panic!("failed to run `node --check {rel_path}`: {err}"),
            }
        }
    }

    /// The page payload as the script reads it.
    fn payload_of(html: &str) -> serde_json::Value {
        let raw = html
            .split(r#"<script id="hpc-report-data" type="application/json">"#)
            .nth(1)
            .and_then(|rest| rest.split("</script>").next())
            .expect("payload");
        serde_json::from_str(raw).expect("payload JSON")
    }

    #[test]
    fn page_stylesheet_and_script_share_the_generated_palette() {
        let archive = single_run_archive();
        let payload = payload_of(&single_run_page(archive.path()));
        let tokens = design_tokens();
        assert_eq!(
            payload["tokens"],
            serde_json::json!({
                "light": tokens.palettes.light,
                "dark": tokens.palettes.dark,
                "comparison_series": tokens.comparison_series,
            })
        );
        // The stylesheet reads the generated variables and sets none of them.
        for prefix in [
            "surface", "border", "text", "attn", "fresh", "series", "tel",
        ] {
            for sep in ["{", ";"] {
                let declaration = format!("{sep}--{prefix}-");
                assert!(!REPORT_CSS.contains(&declaration), "{declaration} is set");
            }
        }
        // Every variable the stylesheet uses is generated or its own.
        let generated = render_css_variables(tokens);
        for used in REPORT_CSS.split("var(").skip(1) {
            let name = used.split([')', ',']).next().expect("variable name");
            assert!(
                generated.contains(&format!("{name}:")) || REPORT_CSS.contains(&format!("{name}:")),
                "{name} is used but never defined"
            );
        }
        for hex in ["#111820", "#1D1D1F", "#D8DFE8", "#E2E2E7"] {
            assert!(!APP_JS.contains(hex), "{hex} is hardcoded in the script");
        }
    }

    #[test]
    fn report_assets_use_design_tokens_and_omit_removed_dead_symbols() {
        let archive = single_run_archive();
        let html = single_run_page(archive.path());
        assert!(
            html.contains(r#"<div class="paper-mat" data-theme="light">"#),
            "paper mat must pin light theme tokens for dark-mode legibility"
        );
        assert!(
            REPORT_CSS.contains(".fig-warn{color:var(--attn-degraded-label)}"),
            "warning caption must use generated degraded label token"
        );
        assert!(
            REPORT_CSS.contains(
                ".u-select{background:color-mix(in srgb,var(--fresh-auth-glyph) 14%,transparent);"
            ),
            "brush selection tint must derive from --fresh-auth-glyph"
        );
        let has_hex_color = REPORT_CSS.match_indices('#').any(|(idx, _)| {
            let tail = &REPORT_CSS[idx + 1..];
            let hex_len = tail.bytes().take_while(u8::is_ascii_hexdigit).count();
            let boundary = tail
                .as_bytes()
                .get(hex_len)
                .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'-' && *b != b'_');
            boundary && matches!(hex_len, 3 | 4 | 6 | 8)
        });
        assert!(
            !has_hex_color,
            "report.css should use generated design-token CSS variables rather than hardcoded hex colors"
        );
        assert!(
            !APP_JS.contains("function fmtSigned("),
            "unused fmtSigned helper should stay removed"
        );
        assert!(
            !APP_JS.contains("payload.paper_svg"),
            "dead payload.paper_svg fallback should stay removed"
        );
        for dead_selector in [".dot-ok", ".dot-err", ".kpi-bound"] {
            assert!(
                !REPORT_CSS.contains(dead_selector),
                "dead selector {dead_selector} should stay removed"
            );
        }
        assert!(
            REPORT_CSS.contains(".pill-explore.off{visibility:hidden}")
                && APP_JS.contains("ovMark.classList.toggle(\"off\", defaultAnchor);"),
            "live exploratory alignment pill visibility toggle must remain intact"
        );
    }

    #[test]
    fn printed_page_reads_title_verdict_tiles_figure_tables_provenance_footer() {
        let archive = single_run_archive();
        let mut model = load_single_run_model_from_archive_with_options(
            archive.path(),
            Some("91001"),
            ".",
            false,
        )
        .expect("single-run model");
        model.chain_of_custody = Some(ReportChainOfCustody {
            git_sha: Some("ab".repeat(20)),
            git_dirty: false,
            git_branch: None,
            source_content_hash: None,
            script_sha256: Some("22".repeat(32)),
            effective_config_sha256: None,
            services: Vec::new(),
        });
        let html = render_single_run_html(&model, "hpc-compose stats");
        let at = |needle: &str| {
            html.find(needle)
                .unwrap_or_else(|| panic!("{needle} is not in the page"))
        };
        let order = [
            at(r#"<div class="print-head">"#),
            at(r#"<section id="hpc-verdict""#),
            at(r#"<section id="hpc-kpi-strip""#),
            at(r#"<dialog id="hpc-print-figure""#),
            at(r#"<section id="hpc-table-view""#),
            at(r#"<section class="print-provenance""#),
            at(r#"<footer class="footer">"#),
        ];
        assert!(order.is_sorted(), "{order:?}");
        for id in ["hpc-verdict", "hpc-kpi-strip", "hpc-print-figure"] {
            let tag = html[at(&format!(r#"id="{id}""#))..]
                .split('>')
                .next()
                .expect("opening tag");
            assert!(!tag.contains("no-print"), "{id} must print");
        }
        assert!(html.contains(&format!(
            "<dt>Batch script sha256</dt><dd>{}</dd>",
            "22".repeat(32)
        )));
        assert!(html.contains(&format!(
            "Job 91001 · {}",
            model.stats_output.inner.scheduler.state
        )));
    }

    #[test]
    fn comparison_states_its_verdict_and_holds_place_before_the_script_runs() {
        let archive = comparison_archive();
        let html = comparison_page(archive.path());
        let markup = html
            .split(r#"<script id="hpc-report-data""#)
            .next()
            .expect("markup");
        let headline = payload_of(&html)["model"]["verdict"]["headline"]
            .as_str()
            .map(xml_escape)
            .expect("headline");
        assert!(markup.contains(&format!(r#"<p class="verdict-text">{headline}</p>"#)));
        assert!(markup.contains(r#"<span class="sel-count">2 of 2 runs counted</span>"#));
        assert!(markup.contains(r#"class="kpi-strip delta-strip reserved""#));
        assert_eq!(markup.matches(r#"<div class="skeleton-row">"#).count(), 2);
        assert!(REPORT_CSS.contains(".reserved{min-height:"));
    }

    #[test]
    fn several_experiments_open_on_an_index_with_figures_of_each() {
        let archive = tempfile::tempdir().expect("tempdir");
        let ids: Vec<String> = (93001..=93004).map(|id| id.to_string()).collect();
        for (i, id) in ids.iter().enumerate() {
            // A second difference besides the name, so neither is the factor.
            let run = FixtureRun {
                tp_size: (i % 2 + 1).to_string(),
                ..FixtureRun::new(id)
            };
            write_tracked_job(archive.path(), &run);
            if i >= 2 {
                let path = archive.path().join(format!(".hpc-compose/jobs/{id}.json"));
                let raw = std::fs::read_to_string(&path).expect("record");
                std::fs::write(&path, raw.replace("fixture-bench", "other-bench")).expect("rename");
            }
        }
        let mut model = load_comparison_model_from_archive(
            archive.path(),
            &ids,
            None,
            super::super::series::ReportSource::Archive("."),
        )
        .expect("comparison model");
        let html = render_bundle_comparison_html(
            &model,
            "hpc-compose diff --jobs 93001,93002,93003,93004 --archive-root .",
        );
        assert_csp_pins_inline_blocks(&html);
        assert!(html.contains(r#"<h1 id="hpc-title">4 runs in 2 experiments</h1>"#));
        assert!(html.contains(r#"<section class="card experiment-card"><h2>other-bench</h2>"#));
        assert!(html.contains(r#"<div class="fig-experiment" data-experiment="all">"#));
        let own = html
            .split(r#"<div class="fig-experiment hidden" data-experiment="other-bench">"#)
            .nth(1)
            .expect("figures of the second experiment");
        assert!(own.contains("diff --jobs 93003,93004 --archive-root ."));
        // Experiment slugs are escaped in HTML attributes and stripped of bidi overrides.
        model.experiment_groups[1].slug = "evil\"<tag>\u{202e}'slug".to_string();
        let escaped_html = render_bundle_comparison_html(
            &model,
            "hpc-compose diff --jobs 93001,93002,93003,93004 --archive-root .",
        );
        let escaped_markup = escaped_html
            .split(r#"<script id="hpc-report-data""#)
            .next()
            .expect("markup before payload");
        assert!(
            escaped_markup.contains(
                r#"<div class="fig-experiment hidden" data-experiment="evil&quot;&lt;tag&gt;&#39;slug">"#
            ),
            "experiment group slug must be XML-escaped and stripped of bidi overrides"
        );
        assert!(!escaped_markup.contains('\u{202e}'));
        // The runs are in the payload once, whatever number of comparisons
        // they take part in.
        let payload = payload_of(&html);
        assert_eq!(payload["model"]["runs"].as_array().map(Vec::len), Some(4));
        assert!(
            payload["model"]["experiment_groups"][1]["model"]
                .get("runs")
                .is_none()
        );
        assert!(APP_JS.contains("const EXPERIMENT_HASH = \"#group=\";"));
    }

    #[test]
    fn report_app_js_handles_compact_brush_exploratory_phases_verify_quoting_dialog_reset_and_menu_escape()
     {
        // Compact HTML with omitted raw integrator samples must not claim "No GPU telemetry".
        assert!(APP_JS.contains(
            "const rawIntegratorOmitted = !integratorInput.samples.length && !cpuOnlyRun && ticks.some(t => t.gpu_util_mean_pct != null);"
        ));
        assert!(APP_JS.contains(
            "Raw per-device telemetry samples were omitted to keep this compact HTML report small"
        ));
        // Exploratory selections recompute per-phase deltas from embedded per-run phase bands.
        assert!(APP_JS.contains("function currentPhaseAnalysis()"));
        assert!(APP_JS.contains("const activePhaseDeltas = currentPhaseAnalysis().all;"));
        // Non-placeholder verify archive labels are shell-quoted in the CLI command.
        assert!(APP_JS.contains(
            "const bundleArg = hasConcreteArchive ? shellQuote(archiveLabel) : \"<bundle-dir-or-tarball>\";"
        ));
        // Navigating away from a comparison resets paper-figure dialog classes, caption, and export title.
        assert!(
            APP_JS
                .contains("printFigure.classList.remove(\"scope-mismatch\", \"fig-one-column\");")
        );
        assert!(APP_JS.contains("exportButton.removeAttribute(\"title\");"));
        // Closing the print & export menu with Escape stops propagation so zoom is not reset.
        let escape_idx = APP_JS
            .find("if (e.key !== \"Escape\" || !outMenu.open) return;")
            .expect("outMenu Escape handler");
        let escape_block = &APP_JS[escape_idx..escape_idx + 160];
        assert!(
            escape_block.contains("e.stopPropagation();"),
            "outMenu Escape handler must call e.stopPropagation(): {escape_block}"
        );
    }
}
