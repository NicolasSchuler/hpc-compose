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
    /// True only when embedded inside a sealed `jobs export --report` bundle.
    embedded_in_bundle: bool,
    /// True when `--by-phase` was requested so per-phase breakdown is featured
    /// and expanded by default.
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
pub(crate) const PORTS_JS_FILES: &[&str] = &[
    "src/report/assets/ports/format.js",
    "src/report/assets/ports/integrator.js",
    "src/report/assets/ports/comparison_factors.js",
    "src/report/assets/ports/comparison_stats.js",
    "src/report/assets/ports/comparison_overlay.js",
];

#[cfg(test)]
pub(crate) const APP_JS_FILES: &[&str] = &[
    "src/report/assets/app/core.js",
    "src/report/assets/app/single_widgets.js",
    "src/report/assets/app/files_custody.js",
    "src/report/assets/app/single_header.js",
    "src/report/assets/app/single_timeline_controls.js",
    "src/report/assets/app/single_timeline_charts.js",
    "src/report/assets/app/single_tables.js",
    "src/report/assets/app/comparison_summary.js",
    "src/report/assets/app/comparison_charts.js",
    "src/report/assets/app/comparison_tables.js",
    "src/report/assets/app/init.js",
];

#[cfg(test)]
const PORTS_JS: &str = concat!(
    include_str!("assets/ports/format.js"),
    "\n",
    include_str!("assets/ports/integrator.js"),
    "\n",
    include_str!("assets/ports/comparison_factors.js"),
    "\n",
    include_str!("assets/ports/comparison_stats.js"),
    "\n",
    include_str!("assets/ports/comparison_overlay.js"),
);

/// Deterministic self-verifying vanilla JS application embedded directly inside
/// every offline HTML report, combining the Rust-twin ports in `assets/ports/*.js`
/// with the DOM/chart UI in `assets/app/*.js` inside one strict-mode IIFE.
/// Exposes `globalThis.__hpcVerifySingleRun` (and companion parity hooks) so
/// tests can execute the exact JS-vs-Rust integrators directly in Node.js.
pub(crate) const APP_JS: &str = concat!(
    "(function(){\n\"use strict\";\n",
    include_str!("assets/ports/format.js"),
    "\n",
    include_str!("assets/ports/integrator.js"),
    "\n",
    include_str!("assets/ports/comparison_factors.js"),
    "\n",
    include_str!("assets/ports/comparison_stats.js"),
    "\n",
    include_str!("assets/ports/comparison_overlay.js"),
    "\n",
    include_str!("assets/app/core.js"),
    "\n",
    include_str!("assets/app/single_widgets.js"),
    "\n",
    include_str!("assets/app/files_custody.js"),
    "\n",
    include_str!("assets/app/single_header.js"),
    "\n",
    include_str!("assets/app/single_timeline_controls.js"),
    "\n",
    include_str!("assets/app/single_timeline_charts.js"),
    "\n",
    include_str!("assets/app/single_tables.js"),
    "\n",
    include_str!("assets/app/comparison_summary.js"),
    "\n",
    include_str!("assets/app/comparison_charts.js"),
    "\n",
    include_str!("assets/app/comparison_tables.js"),
    "\n",
    include_str!("assets/app/init.js"),
    "\n})();\n",
);

#[cfg(test)]
#[path = "html_tests.rs"]
mod tests;
