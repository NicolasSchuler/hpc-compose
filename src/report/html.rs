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
//! - Embeds the shared deterministic Rust SVG figure directly for `@media print`,
//!   on-demand `"Print Preview"`, and `"Export Paper Figure (SVG)"`.

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::design_tokens::{design_tokens, render_css_variables};

use super::comparison::ComparisonReportModel;
use super::series::SingleRunReportModel;
use super::svg::{
    render_comparison_column_svg, render_comparison_svg, render_single_run_svg, xml_escape,
};

const UPLOT_JS: &str = include_str!("vendor/uplot/uPlot.iife.min.js");
const UPLOT_CSS: &str = include_str!("vendor/uplot/uPlot.min.css");
const UPLOT_LICENSE: &str = include_str!("vendor/uplot/LICENSE.txt");

#[derive(Serialize)]
struct SingleRunHtmlPayload<'a> {
    mode: &'static str,
    cli_command: &'a str,
    model: &'a SingleRunReportModel,
    paper_svg: &'a str,
}

#[derive(Serialize)]
struct ComparisonHtmlPayload<'a> {
    mode: &'static str,
    cli_command: &'a str,
    model: &'a ComparisonReportModel,
    /// The full-width figure, which `--svg` writes as well.
    paper_svg: &'a str,
    /// The one-column figure that Print Preview and Export offer next to it.
    paper_svg_column: &'a str,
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

/// Renders a deterministic, zero-CDN, single-run offline interactive HTML
/// report (`stats --html` and single-job `jobs export --report`).
#[must_use]
pub(crate) fn render_single_run_html(model: &SingleRunReportModel, cli_command: &str) -> String {
    let paper_svg = render_single_run_svg(model, cli_command);
    let payload = SingleRunHtmlPayload {
        mode: "single_run",
        cli_command,
        model,
        paper_svg: &paper_svg,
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
    render_html_shell(&heading, &payload, &paper_svg, APP_JS)
}

/// Renders a deterministic, zero-CDN, multi-run comparison offline interactive
/// HTML report (`diff --html` and multi-job `jobs export --report`).
#[must_use]
pub(crate) fn render_comparison_html(model: &ComparisonReportModel, cli_command: &str) -> String {
    let paper_svg = render_comparison_svg(model, cli_command);
    let column_svg = render_comparison_column_svg(model, cli_command);
    let payload = ComparisonHtmlPayload {
        mode: "comparison",
        cli_command,
        model,
        paper_svg: &paper_svg,
        paper_svg_column: &column_svg,
    };
    // Both figures are in the page, so either prints; the page shows one.
    let figures = format!(
        r#"<div class="paper-fig paper-fig-full">{paper_svg}</div><div class="paper-fig paper-fig-column">{column_svg}</div>"#
    );
    render_html_shell(&comparison_heading(model), &payload, &figures, APP_JS)
}

/// Heading of a comparison page: the workload the runs share, with how many
/// runs are compared and by which factor next to it. Runs that share no name
/// are headed by their number alone.
fn comparison_heading(model: &ComparisonReportModel) -> PageHeading {
    let run_count = model.job_ids.len();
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

fn render_html_shell<T: Serialize>(
    heading: &PageHeading,
    payload: &T,
    paper_svg: &str,
    app_js: &str,
) -> String {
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
        <span id="hpc-subtitle" class="meta-items"></span>
        <span id="hpc-verify-badge"></span>
      </div>
    </div>
    <div class="controls">
      <select id="hpc-theme-sel" class="btn" aria-label="Color theme">
        <option value="auto">Theme: Auto</option>
        <option value="light">Theme: Light</option>
        <option value="dark">Theme: Dark</option>
      </select>
      <button id="hpc-toggle-table" class="btn" type="button" aria-pressed="false">Table View</button>
      <details id="hpc-output-menu" class="out-menu">
        <summary class="btn">Print &amp; export</summary>
        <div class="out-menu-pop" role="group" aria-label="Print and export">
          <button id="hpc-toggle-preview" class="btn" type="button" aria-pressed="false">Print Preview</button>
          <button id="hpc-print" class="btn" type="button">Print…</button>
          <button id="hpc-export-svg" class="btn btn-primary" type="button">Export Paper Figure (SVG)</button>
        </div>
      </details>
    </div>
  </header>

  <noscript><p class="noscript-note no-print">This report draws its summary, charts and tables with JavaScript, which is turned off here. The static figure below states the same result. Open the file with scripts enabled for the interactive views, the tables and the self-check.</p></noscript>
  <section id="hpc-verdict" class="verdict hidden no-print" aria-label="Verdict"></section>
  <section id="hpc-trust-strip" class="trust-strip no-print" aria-label="Evidence and telemetry summary"></section>
  <section id="hpc-kpi-strip" class="kpi-strip no-print" aria-label="Key metrics"></section>
  <main id="hpc-main" class="no-print"></main>
  <section id="hpc-brush-drawer" class="drawer hidden no-print" aria-live="polite"></section>
  <section id="hpc-table-view" class="card hidden" aria-label="Accessible tabular view"></section>

  <section id="hpc-print-figure" class="print-figure screen-collapsed" aria-label="Publication vector SVG figure">
    <div class="paper-mat">
      <div class="paper-caption no-print">Publication Vector Figure Preview (720pt deterministic Rust SVG)</div>
      <h2 class="print-only">hpc-compose · {title}</h2>
      <div id="hpc-svg-host" class="svg-host">{paper_svg}</div>
    </div>
  </section>

  <section id="hpc-adaptive" class="adaptive hidden no-print" aria-labelledby="hpc-adaptive-title">
    <h2 id="hpc-adaptive-title" class="adaptive-rule">Annotations · not measurements</h2>
    <p class="adaptive-note">Notes and interpretations from <code>annotations.jsonl</code>, kept apart from the recorded measurements above. A number in them links to the measurement it cites; a number without a verifiable source is hidden. Left out of print and of the paper figure.</p>
    <div id="hpc-adaptive-entries"></div>
    <div id="hpc-adaptive-live" class="sr-only" aria-live="polite"></div>
  </section>

  <footer class="footer no-print">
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
    base64_encode(&digest)
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

const REPORT_CSS: &str = r##"
:root,[data-theme="light"]{--font-sans:ui-sans-serif,-apple-system,BlinkMacSystemFont,"Segoe UI","Noto Sans","Liberation Sans",sans-serif;--font-mono:ui-monospace,"SF Mono","Cascadia Mono","JetBrains Mono","DejaVu Sans Mono",monospace;--surface-base:#F2F4F7;--surface-card:#FFFFFF;--surface-inset:#E7EBF0;--border-hairline:#D8DFE8;--border-control:#747E8C;--text-primary:#111820;--text-secondary:#424D59;--text-muted:#5C6773;--attn-healthy-tint:#DFF0EA;--attn-degraded-tint:#FCF3DF;--attn-action-tint:#FAECE0;--fresh-auth-tint:#DFEEF7}
@media screen and (prefers-color-scheme:dark){:root:not([data-theme="light"]){--surface-base:#0F141A;--surface-card:#171E26;--surface-inset:#0B0F14;--border-hairline:#283340;--border-control:#788696;--text-primary:#F0F4F8;--text-secondary:#B9C4D0;--text-muted:#8896A6;--attn-healthy-tint:#15322C;--attn-degraded-tint:#352A14;--attn-degraded-keyline:#B88414;--attn-action-tint:#3B2418;--fresh-auth-tint:#172E40}:root:not([data-theme="light"]) body{letter-spacing:.005em}}
@media screen{[data-theme="dark"]{--surface-base:#0F141A;--surface-card:#171E26;--surface-inset:#0B0F14;--border-hairline:#283340;--border-control:#788696;--text-primary:#F0F4F8;--text-secondary:#B9C4D0;--text-muted:#8896A6;--attn-healthy-tint:#15322C;--attn-degraded-tint:#352A14;--attn-degraded-keyline:#B88414;--attn-action-tint:#3B2418;--fresh-auth-tint:#172E40}[data-theme="dark"] body{letter-spacing:.005em}}
*{box-sizing:border-box}
::selection{background:var(--fresh-auth-tint);color:var(--text-primary)}
body{margin:0;background:var(--surface-base);color:var(--text-primary);font-family:var(--font-sans);font-size:13px;line-height:1.5;-webkit-font-smoothing:antialiased;caret-color:var(--fresh-auth-glyph)}
code{font-family:var(--font-mono);font-size:.95em}
.mono,.num{font-family:var(--font-mono);font-variant-numeric:tabular-nums}
.muted{color:var(--text-muted)}
.sr-only{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap;border:0}
.shell{max-width:1240px;margin:0 auto;padding:24px 28px 56px}
@media (max-width:640px){.shell{padding:16px 14px 40px}}
.topbar{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:flex-start;gap:14px 16px;padding:0 0 14px;margin-bottom:14px;border-bottom:1px solid var(--border-hairline)}
.brand-col{display:flex;flex-direction:column;gap:5px;min-width:0}
.topbar-run .brand-col{flex:1 1 560px}
.topbar-run .controls{flex:0 1 auto;max-width:100%}
.title-row{display:flex;flex-wrap:wrap;align-items:center;gap:8px 10px}
.title-row h1{margin:0;font-size:22px;line-height:28px;font-weight:650;letter-spacing:-0.025em;text-wrap:balance}
.job-tag{font:500 13px/28px var(--font-mono);color:var(--text-secondary);font-variant-numeric:tabular-nums}
.mode-pill{font-family:var(--font-mono);font-size:10.5px;letter-spacing:.06em;padding:2px 7px}
.glyph{font-size:16px;font-weight:700;line-height:1}
.glyph-ok{color:var(--attn-healthy-fill);fill:var(--attn-healthy-fill)}
.glyph-warn{color:var(--attn-degraded-label);fill:var(--attn-degraded-label)}
.glyph-err{color:var(--attn-action-fill);fill:var(--attn-action-fill)}
.glyph-muted{color:var(--text-muted);fill:var(--text-muted)}
.glyph-info{color:var(--fresh-auth-glyph);fill:var(--fresh-auth-glyph)}
.meta-row{display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;font-size:12px;color:var(--text-secondary);font-variant-numeric:tabular-nums}
.meta-items{display:inline-flex;flex-wrap:wrap;align-items:center;gap:6px 8px}
.meta-row .pill{padding:2px 8px;font-size:10.5px}
.meta-sep{color:var(--text-muted)}
.controls{display:flex;flex-wrap:wrap;align-items:center;gap:8px}
.btn{height:30px;display:inline-flex;align-items:center;gap:6px;background:var(--surface-card);color:var(--text-primary);border:1px solid var(--border-hairline);border-radius:6px;padding:0 11px;font:500 12px/1 var(--font-sans);cursor:pointer;transition:background .15s ease,border-color .15s ease}
.btn:hover{background:var(--surface-inset);border-color:var(--border-control)}
.btn[aria-pressed="true"]{background:var(--surface-inset);border-color:var(--text-secondary);font-weight:600}
.btn:focus-visible,select:focus-visible,button:focus-visible,summary:focus-visible,[tabindex]:focus-visible{outline:2px solid var(--fresh-auth-glyph);outline-offset:2px}
.pointer-focus:focus-visible{outline:none}
.btn-primary{background:var(--text-primary);color:var(--surface-card);border-color:var(--text-primary);font-weight:600}
.btn-primary:hover{opacity:.88;background:var(--text-primary);border-color:var(--text-primary)}
.btn-sm{height:26px;padding:0 9px;font-size:11.5px;border-radius:6px}
.out-menu{position:relative}
.out-menu>summary{list-style:none}
.out-menu>summary::-webkit-details-marker{display:none}
.out-menu>summary::after{content:"▾";font-size:10px;color:var(--text-secondary)}
.out-menu[open]>summary{background:var(--surface-inset);border-color:var(--text-secondary)}
.out-menu-pop{position:absolute;left:0;top:calc(100% + 6px);z-index:30;display:flex;flex-direction:column;align-items:stretch;gap:6px;padding:8px;min-width:200px;max-width:calc(100vw - 32px);background:var(--surface-card);border:1px solid var(--border-hairline);border-radius:8px;box-shadow:0 6px 20px rgba(0,0,0,.14)}
.out-menu-end .out-menu-pop{left:auto;right:0}
.out-menu-pop .btn{justify-content:flex-start;white-space:nowrap}
.verdict{display:flex;gap:12px;align-items:flex-start;margin-bottom:10px;padding:12px 16px;background:var(--surface-card);border:1px solid var(--border-hairline);border-radius:8px}
.verdict-ok{background:var(--attn-healthy-tint);border-color:var(--border-hairline)}
.verdict-warn{background:var(--attn-degraded-tint);border-color:var(--attn-degraded-keyline)}
.verdict-err{background:var(--attn-action-tint);border-color:var(--attn-action-fill)}
.verdict-glyph{font-size:16px;line-height:22px;font-weight:700;flex:none}
.verdict-body{min-width:0}
.verdict-text{margin:0;font-size:14.5px;line-height:22px;font-weight:500;color:var(--text-primary);max-width:78ch;text-wrap:pretty}
.verdict-detail{margin:4px 0 0;font-size:12.5px;line-height:19px;color:var(--text-secondary);max-width:78ch}
.verdict-reasons{margin:6px 0 0;padding-left:18px;font-size:12px;line-height:18px;color:var(--text-secondary)}
.trust-strip{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:12px;font-size:12px}
.trust-strip:empty{display:none}
.trust-strip .pill{max-width:100%}
.context-meta{margin-left:auto;font:500 11px/18px var(--font-mono);color:var(--text-muted);font-variant-numeric:tabular-nums}
@media (max-width:640px){.trust-strip .pill{white-space:normal;text-wrap:pretty}.context-meta{margin-left:0}}
.strip-note{margin:-16px 0 20px;padding:0 2px;font-size:11.5px;line-height:17px;color:var(--text-secondary)}
.strip-note:empty{display:none}
.pill{display:inline-flex;align-items:center;gap:5px;padding:3px 9px;border-radius:999px;font-size:11px;font-weight:600;border:1px solid var(--border-hairline);font-variant-numeric:tabular-nums;white-space:nowrap}
.pill-ok{background:var(--attn-healthy-tint);color:var(--attn-healthy-label);border-color:transparent}
.pill-warn{background:var(--attn-degraded-tint);color:var(--attn-degraded-label);border-color:var(--attn-degraded-keyline)}
.pill-err{background:var(--attn-action-tint);color:var(--attn-action-label);border-color:transparent}
.pill-auth{background:var(--fresh-auth-tint);color:var(--fresh-auth-label);border-color:transparent}
.pill-neutral{background:var(--surface-inset);color:var(--text-secondary);border-color:transparent}
.dot{display:inline-block;width:6px;height:6px;border-radius:50%;flex:none}
.dot-warn{background:var(--attn-degraded-fill);box-shadow:0 0 0 1px var(--attn-degraded-keyline)}
.dot-ok{background:var(--attn-healthy-fill)}
.dot-err{background:var(--attn-action-fill)}
.kpi-strip{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:1px;background:var(--border-hairline);border:1px solid var(--border-hairline);border-radius:8px;overflow:hidden;margin-bottom:24px}
.kpi-strip:empty{display:none}
.kpi-run{grid-template-columns:repeat(4,minmax(0,1fr))}
@media (max-width:960px){.kpi-run{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media (max-width:480px){.kpi-run{grid-template-columns:minmax(0,1fr)}}
.delta-strip{grid-template-columns:repeat(4,minmax(0,1fr))}
@media (max-width:1000px){.delta-strip{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media (max-width:520px){.delta-strip{grid-template-columns:minmax(0,1fr)}}
.delta-strip .kpi{display:grid;grid-template-rows:subgrid;grid-row:span 4;row-gap:6px;align-content:start}
.delta-strip .kpi-val{display:flex;flex-wrap:wrap;align-items:baseline;gap:0 8px;white-space:normal}
.delta-strip .kpi-second{margin-left:0}
.delta-strip .kpi-sub{display:block;line-height:16px}
.kpi{background:var(--surface-card);padding:14px 18px;display:flex;flex-direction:column;gap:5px;min-width:0}
.kpi-label{font-size:10.5px;line-height:14px;font-weight:600;letter-spacing:.05em;text-transform:uppercase;color:var(--text-muted)}
.kpi-val{font:650 26px/30px var(--font-mono);letter-spacing:-0.03em;font-variant-numeric:tabular-nums lining-nums;color:var(--text-primary);white-space:nowrap}
.kpi-val .unit{font-size:13px;font-weight:500;letter-spacing:0;color:var(--text-secondary);margin-left:4px}
.kpi-val .unit.unit-tight{margin-left:0}
.kpi-val .lb{font-size:16px;font-weight:600;color:var(--text-secondary);margin-right:2px}
.kpi-second{font:500 12.5px/18px var(--font-sans);letter-spacing:0;color:var(--text-secondary);margin-left:6px}
.kpi-sub{display:flex;align-items:flex-start;gap:6px;font-size:11.5px;line-height:16px;color:var(--text-secondary);font-variant-numeric:tabular-nums}
.kpi-sub .dot{margin-top:5px}
.delta-means{display:grid;grid-template-columns:minmax(0,max-content) max-content max-content;align-content:start;gap:1px 12px;font:500 12px/18px var(--font-mono);font-variant-numeric:tabular-nums;color:var(--text-primary)}
.delta-means .lvl{color:var(--text-secondary);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:16ch}
.delta-means .n{color:var(--text-secondary);white-space:nowrap}
.lvl-cell{display:flex;flex-direction:column;gap:1px;align-items:flex-end}
.lvl-delta{font-weight:600;color:var(--text-primary);white-space:nowrap}
.lvl-ci{font-size:11px;color:var(--text-secondary);white-space:nowrap}
.lvl-warn{color:var(--warn-label,var(--text-secondary));margin-left:4px;font-weight:600}
.lvl-footnote{margin:8px 0 0;font-size:11.5px;color:var(--text-secondary)}
.card{background:var(--surface-card);border:1px solid var(--border-hairline);border-radius:8px;padding:18px 20px;margin-bottom:16px;overflow-x:auto;scrollbar-width:thin;scrollbar-color:var(--border-control) transparent}
.card-fold{padding:0;overflow:visible;background:transparent}
.card-fold:has(>.card-details[open]){background:var(--surface-card)}
.card-details>summary{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:10px;padding:12px 18px;cursor:pointer;list-style:none;user-select:none;border-radius:7px;transition:background .12s ease}
.card-details>summary:hover{background:var(--surface-inset)}
.card-details[open]>summary{border-bottom:1px solid var(--border-hairline);border-radius:7px 7px 0 0}
.card-details>summary::-webkit-details-marker{display:none}
.card-details>summary .fold-title{display:inline-flex;align-items:center;gap:8px;font-size:14px;line-height:20px;font-weight:600;letter-spacing:-0.015em;color:var(--text-primary)}
.card-details>summary .fold-caret{display:inline-block;width:11px;font-size:9px;color:var(--text-secondary);transition:transform .12s ease}
.card-details[open]>summary .fold-caret{transform:rotate(90deg)}
.card-details-body{padding:16px 20px 18px;overflow-x:auto}
.files-bar{display:flex;justify-content:flex-end;margin-bottom:8px}
.sub-fold{margin-top:12px}
.track-divider + .sub-fold{margin-top:0}
.sub-fold>summary,.tl-events>summary{display:inline-flex;align-items:center;gap:6px;cursor:pointer;font-size:12px;font-weight:500;color:var(--text-secondary);list-style:none;padding:2px 0}
.sub-fold>summary::-webkit-details-marker,.tl-events>summary::-webkit-details-marker{display:none}
.sub-fold>summary::before,.tl-events>summary::before{content:"▶";display:inline-block;font-size:9px;width:10px;transition:transform .12s ease}
.sub-fold[open]>summary::before,.tl-events[open]>summary::before{transform:rotate(90deg)}
.sub-fold[open]>summary,.tl-events[open]>summary{margin-bottom:10px}
.card-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:10px;margin-bottom:14px}
.card h2{margin:0;font-size:15px;line-height:21px;font-weight:600;letter-spacing:-0.015em}
.section-title{margin:18px 0 8px;font-size:12.5px;line-height:18px;font-weight:600;color:var(--text-primary)}
.empty-note{margin:0;font-size:12px;color:var(--text-secondary)}
.topo-split{display:flex;flex-wrap:wrap;align-items:flex-start;gap:14px 36px}
.topo-dag{flex:0 1 auto;min-width:0;max-width:100%}
.topo-life{flex:1 1 380px;min-width:0}
.dag-wrap{overflow-x:auto}
.dag-svg{display:block}
.dag-card{fill:var(--surface-card);stroke:var(--border-control);stroke-width:1}
.dag-card.failed{stroke:var(--attn-action-fill);stroke-width:1.6}
.dag-name{font:600 12px var(--font-sans);fill:var(--text-primary)}
.dag-sub{font:500 10.5px var(--font-mono);fill:var(--text-secondary)}
.dag-glyph{font:700 11px var(--font-sans)}
.dag-pill{fill:var(--surface-inset);stroke:var(--border-control);stroke-width:1}
.dag-pill-text{font:600 9.5px var(--font-sans);fill:var(--text-primary)}
.dag-arrow{fill:var(--text-secondary)}
.edge{fill:none;stroke:var(--text-secondary);stroke-width:1.3}
.edge-started{stroke-dasharray:var(--edge-dash-started)}
.edge-healthy{stroke-width:2.2;stroke-dasharray:var(--edge-dash-healthy)}
.edge-completed{stroke-dasharray:var(--edge-dash-completed)}
.key-row{display:flex;flex-wrap:wrap;gap:6px 14px;margin-top:8px;font-size:11px;color:var(--text-secondary)}
.key-item{display:inline-flex;align-items:center;gap:6px}
.key-line{display:inline-block;width:22px;height:0;border-top:1.5px solid var(--text-secondary)}
.key-line.healthy{border-top-width:2.5px;border-top-style:dashed}
.key-line.completed{border-top-style:dotted}
.key-swatch{display:inline-block;width:14px;height:9px;border-radius:2px}
.gantt{display:flex;flex-direction:column;gap:8px;font-size:11.5px}
.gantt-lane-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:0 12px;margin-bottom:3px}
.gantt-name{display:flex;align-items:baseline;gap:6px;min-width:0;font:600 11.5px var(--font-mono);overflow-wrap:anywhere}
.gantt-track.gantt-track-empty{background:transparent;box-shadow:inset 0 0 0 1px var(--border-control)}
.swatch-empty{box-shadow:inset 0 0 0 1px var(--border-control)}
.dep-text{margin-top:8px;font-size:11.5px;color:var(--text-secondary)}
.dep-text summary{cursor:pointer}
.dep-text ul{margin:6px 0 0;padding-left:18px;font-family:var(--font-mono);overflow-wrap:anywhere}
.gantt-track{position:relative;height:12px;border-radius:4px;background:var(--surface-inset)}
.gs{position:absolute;top:1px;bottom:1px;border-radius:3px}
.gs-boot{background:var(--border-hairline);box-shadow:inset 0 0 0 1px var(--border-control)}
.gs-run{background:var(--tel-useful)}
.gs-run.gs-failed{background:var(--text-secondary)}
.gs-boot.gs-failed{box-shadow:inset 0 0 0 1.5px var(--attn-action-fill)}
.gs-mark{position:absolute;top:-1px;transform:translateX(-50%);font-size:12px;line-height:16px;font-weight:700;color:var(--attn-action-label)}
.gantt-note{font:500 11px var(--font-mono);color:var(--text-secondary);overflow-wrap:anywhere}
.gantt-note.failed{color:var(--attn-action-label)}
.gantt-axis{display:flex;justify-content:space-between;font:500 10.5px var(--font-mono);color:var(--text-muted)}
.swatch-boot{background:var(--border-hairline);box-shadow:inset 0 0 0 1px var(--border-control)}
.swatch-run{background:var(--tel-useful)}
.diag-list{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:10px;align-items:stretch}
.diag{border:1px solid var(--border-hairline);border-radius:10px;padding:10px 12px;background:var(--surface-card)}
.diag-critical{border-color:var(--attn-action-fill);background:var(--attn-action-tint)}
.diag-warn{border-color:var(--attn-degraded-keyline);background:var(--attn-degraded-tint)}
.diag-head{display:flex;align-items:baseline;gap:8px;font-size:12.5px;line-height:18px;font-weight:600}
.diag-title{flex:1 1 auto;min-width:0}
.diag-head .btn{flex:none;align-self:flex-start;margin:-3px -2px 0 0}
.diag-sum{margin:4px 0 8px;font-size:12px;line-height:17px;color:var(--text-secondary);max-width:84ch}
.chips{display:flex;flex-wrap:wrap;gap:5px}
.chip{display:inline-flex;gap:5px;padding:1px 7px;border-radius:5px;background:var(--surface-inset);font:500 11px/18px var(--font-mono);color:var(--text-primary);font-variant-numeric:tabular-nums}
.chip b{font-weight:500;color:var(--text-secondary)}
.diag-more{display:contents}
.card-tools{display:inline-flex;flex-wrap:wrap;align-items:center;justify-content:flex-end;gap:8px}
.diag-empty{display:flex;gap:8px;align-items:center;padding:10px 12px;border-radius:10px;background:var(--attn-healthy-tint);color:var(--attn-healthy-label);font-weight:600;font-size:12.5px}
.diag-empty-neutral{background:var(--surface-inset);color:var(--text-secondary)}
.tl-tools{display:inline-flex;flex-wrap:wrap;align-items:center;justify-content:flex-end;gap:8px}
.zoom-chip{display:inline-flex;align-items:center;height:24px;border-radius:6px;border:1px solid var(--border-control);background:var(--surface-card);font-size:11.5px;color:var(--text-primary);overflow:hidden}
.zoom-chip-label{padding:0 9px;font-family:var(--font-mono);font-variant-numeric:tabular-nums;white-space:nowrap}
.zoom-reset{height:100%;padding:0 9px;border:0;border-left:1px solid var(--border-control);background:var(--surface-inset);color:var(--text-primary);font:600 11.5px var(--font-sans);cursor:pointer}
.zoom-reset:hover{background:var(--border-hairline)}
.zoom-reset:focus-visible{outline-offset:-2px}
.kbd-pop{position:relative;font-size:11.5px;color:var(--text-secondary)}
.kbd-pop summary{list-style:none;cursor:pointer;padding:3px 9px;border-radius:6px;border:1px solid var(--border-hairline);background:var(--surface-inset);font-weight:500}
.kbd-pop summary::-webkit-details-marker{display:none}
.kbd-pop-body{position:absolute;right:0;top:28px;z-index:20;width:max-content;max-width:min(340px,86vw);padding:10px 12px;border-radius:8px;background:var(--surface-card);border:1px solid var(--border-hairline);box-shadow:0 8px 24px rgba(0,0,0,.14);display:grid;grid-template-columns:auto 1fr;gap:6px 12px;align-items:center}
kbd{display:inline-block;padding:1px 5px;border-radius:4px;border:1px solid var(--border-control);background:var(--surface-inset);font:600 11px/15px var(--font-mono);color:var(--text-primary)}
.tl-inner{width:100%}
.phase-track{position:relative;height:28px;margin:0 36px 4px 60px;border-radius:6px;overflow:hidden;background:var(--surface-inset)}
.phase-track::after,.state-track::after{content:"";position:absolute;inset:0;border:1px solid var(--border-hairline);border-radius:inherit;pointer-events:none}
.phase-seg{position:absolute;top:0;bottom:0;display:flex;align-items:center;gap:5px;padding:0 8px;border:0;border-left:1px solid var(--border-control);background:var(--surface-card);color:var(--text-primary);font:500 11px/1 var(--font-mono);font-variant-numeric:tabular-nums;cursor:pointer;overflow:hidden;white-space:nowrap;text-align:left;transition:background .12s ease}
.phase-seg.cut-start{border-left-style:dashed}
.phase-seg:focus-visible{outline-offset:-2px}
.off-window{display:none}
.phase-seg.odd{background:var(--surface-card) linear-gradient(rgba(128,128,140,.07),rgba(128,128,140,.07))}
.phase-seg:hover{background:var(--fresh-auth-tint)}
.phase-seg.overrun{box-shadow:inset 0 -2px 0 var(--attn-degraded-fill)}
.phase-seg .p-meta{color:var(--text-secondary);font-family:var(--font-sans);font-size:11px;overflow:hidden;text-overflow:ellipsis}
.phase-seg.tight > span{visibility:hidden}
.event-track{position:relative;height:16px;margin:0 36px 10px 60px}
.ev-mark{position:absolute;top:2px;transform:translateX(-50%);font-size:11px;line-height:12px;color:var(--text-secondary);cursor:default}
.ev-mark.overrun{color:var(--attn-degraded-label)}
.ev-mark.fail{color:var(--attn-action-label)}
.ev-mark.ev-group{top:1px;font:600 9px/14px var(--font-mono);padding:0 2px;border-radius:3px;background:var(--surface-inset)}
.ev-tools{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:8px}
tr.ev-row-fail td{background:var(--attn-action-tint)}
.lane{margin-bottom:10px}
.lane-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:4px 12px;padding:0 36px 2px 60px}
.lane-title{display:inline-flex;align-items:center;gap:6px;font-size:12px;font-weight:600;color:var(--text-primary)}
.lane-pip{width:8px;height:8px;border-radius:2px;flex:none}
.lane-unit{font-size:11px;font-weight:400;color:var(--text-secondary)}
@media (max-width:640px){.lane-head{flex-direction:column;align-items:flex-start;gap:2px;padding-left:0;padding-right:0}.lane-title{display:flex;flex-wrap:wrap;gap:0 6px}}
.lane-right{display:inline-flex;flex-wrap:wrap;align-items:baseline;gap:12px}
.lane-val{font:600 11.5px/16px var(--font-mono);font-variant-numeric:tabular-nums;color:var(--text-primary)}
.lane-stats{font:500 11px/16px var(--font-mono);font-variant-numeric:tabular-nums;color:var(--text-secondary)}
.app-lane-sep{display:flex;align-items:center;gap:10px;margin:14px 36px 8px 60px;font:600 10.5px/14px var(--font-mono);letter-spacing:.06em;text-transform:uppercase;color:var(--text-muted)}
.app-lane-sep::after{content:"";flex:1;border-top:1px dashed var(--border-hairline)}
@media (max-width:640px){.app-lane-sep{margin-left:0;margin-right:0}}
.app-step-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:16px}
.app-step-panel{min-width:0}
.app-step-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:4px 10px;margin-bottom:4px}
.app-step-note{margin:-4px 0 12px;font-size:11.5px;line-height:17px;color:var(--text-secondary)}
.app-scalar-wrap{margin:12px 36px 0 60px}
@media (max-width:640px){.app-scalar-wrap{margin:12px 0 0}}
.app-scalar-head{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:8px;font:600 10.5px/14px var(--font-mono);letter-spacing:.06em;text-transform:uppercase;color:var(--text-muted)}
.app-scalar-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}
.app-scalar-card{background:var(--surface-inset);border:1px solid var(--border-hairline);border-radius:6px;padding:10px 12px;display:flex;flex-direction:column;gap:3px;min-width:0;text-align:left;font:inherit;color:inherit;width:100%}
.app-scalar-card.clickable{cursor:pointer;transition:border-color .12s ease,background .12s ease}
.app-scalar-card.clickable:hover{border-color:var(--border-control);background:var(--surface-card)}
.app-scalar-name{display:flex;align-items:center;gap:6px;font:600 11.5px/16px var(--font-mono);color:var(--text-primary);overflow-wrap:anywhere}
.app-scalar-val{font:650 20px/24px var(--font-mono);letter-spacing:-0.02em;font-variant-numeric:tabular-nums;color:var(--text-primary)}
.app-scalar-meta{font:500 10.5px/15px var(--font-mono);color:var(--text-secondary);font-variant-numeric:tabular-nums}
.chart-box{width:100%}
.u-title,.u-legend{display:none !important}
.u-hz .u-cursor-x{border-right:1px solid var(--text-secondary);opacity:.55}
.u-hz .u-cursor-y{display:none}
.u-select{background:rgba(86,180,233,.14);border-left:1.5px solid var(--fresh-auth-glyph);border-right:1.5px solid var(--fresh-auth-glyph)}
.state-track-wrap{margin:6px 36px 0 60px}
.state-track{position:relative;height:12px;border-radius:4px;overflow:hidden;background:var(--tel-unobserved-bg) repeating-linear-gradient(135deg,var(--tel-unobserved-hatch) 0 1.25px,transparent 1.25px 4.5px)}
.state-seg{position:absolute;top:0;bottom:0}
.state-foot{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:4px 24px;margin-top:8px}
.state-legend{display:flex;flex-wrap:wrap;gap:4px 14px;font-size:11px;color:var(--text-secondary)}
.sampling-note{font-size:11px;line-height:16px;color:var(--text-secondary);font-variant-numeric:tabular-nums}
.state-legend-item{display:inline-flex;align-items:center;gap:5px}
.swatch{display:inline-block;width:9px;height:9px;border-radius:2px;border:1px solid var(--border-hairline)}
.swatch-hatch{background:var(--tel-unobserved-bg) repeating-linear-gradient(135deg,var(--tel-unobserved-hatch) 0 1px,transparent 1px 4px)}
.sw-useful{background:var(--tel-useful)}
.sw-cpu-observed{background:var(--text-secondary)}
.sw-observed{background:var(--border-control)}
.sw-declared{background:var(--tel-declared-idle)}
.sw-undeclared{background:var(--tel-undeclared-idle)}
.sw-partial{background:var(--surface-card) repeating-linear-gradient(135deg,var(--tel-unobserved-hatch) 0 2px,transparent 2px 7px)}
.tl-foot{margin:10px 36px 0 60px;font-size:11px;line-height:16px;color:var(--text-secondary);font-variant-numeric:tabular-nums}
.heat{margin-top:6px}
.heat-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:8px}
.heat-grid{display:grid;grid-template-columns:minmax(120px,max-content) minmax(0,1fr) max-content;gap:2px 10px;align-items:center}
.heat-colhead{font-size:10.5px;font-weight:600;letter-spacing:.03em;text-transform:uppercase;color:var(--text-secondary)}
.heat-label{font:500 11px var(--font-mono);white-space:nowrap}
.heat-row{position:relative;height:14px;border-radius:3px;overflow:hidden;border:1px solid var(--border-hairline);background:var(--surface-inset)}
.heat-strip{position:absolute;top:0;bottom:0;display:flex}
.has-tip{text-decoration:underline dotted;text-underline-offset:3px;cursor:help}
.heat-cell{display:block;flex:1 1 0;min-width:0}
@media (max-width:640px){.heat-grid{grid-template-columns:minmax(0,1fr) max-content;grid-auto-flow:row dense;row-gap:3px}.heat-grid > .heat-colhead,.heat-grid > .heat-label{grid-column:1}.heat-grid > .heat-stat,.heat-grid > .heat-stathead{grid-column:2}.heat-grid > .heat-row,.heat-grid > .gantt-axis{grid-column:1 / -1}.heat-grid > .heat-spacer{display:none}.heat-label{overflow-wrap:anywhere;white-space:normal}.heat-row{margin-bottom:6px}}
.heat-null{background:var(--tel-unobserved-bg) repeating-linear-gradient(135deg,var(--tel-unobserved-hatch) 0 1px,transparent 1px 4px)}
.heat-stat{display:inline-flex;align-items:center;gap:6px;font:500 11px var(--font-mono);font-variant-numeric:tabular-nums;color:var(--text-secondary);white-space:nowrap}
.heat-stat .pill{padding:0 6px;font-size:10.5px;line-height:14px}
.pill-tip{cursor:help}
.ramp-key{display:inline-flex;flex-wrap:wrap;align-items:center;gap:3px;font-size:11px;color:var(--text-secondary)}
.ramp-key .heat-cell{flex:none;width:14px;height:10px}
.ramp-key .key-gap{margin-left:10px;border:1px solid var(--border-hairline)}
.ramp-0{background:var(--ramp-0);fill:var(--ramp-0)}
.ramp-1{background:var(--ramp-1);fill:var(--ramp-1)}
.ramp-2{background:var(--ramp-2);fill:var(--ramp-2)}
.ramp-3{background:var(--ramp-3);fill:var(--ramp-3)}
.ramp-4{background:var(--ramp-4);fill:var(--ramp-4)}
.ramp-5{background:var(--ramp-5);fill:var(--ramp-5)}
.ramp-6{background:var(--ramp-6);fill:var(--ramp-6)}
.quick-bar{display:grid;grid-template-columns:repeat(auto-fill,minmax(210px,1fr));gap:8px;margin-bottom:12px}
.qcmd{display:flex;flex-direction:column;align-items:stretch;gap:3px;min-width:0;padding:8px 10px;border:1px solid var(--border-hairline);border-radius:8px;background:var(--surface-inset);color:var(--text-primary);text-align:left;cursor:pointer;font:inherit}
.qcmd:hover{border-color:var(--border-control)}
.qcmd-head{display:flex;justify-content:space-between;gap:8px;font-size:12px;font-weight:600}
.qcmd-copy{font-size:11px;font-weight:500;color:var(--text-secondary)}
.qcmd code{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font:11px/16px var(--font-mono);color:var(--text-secondary)}
.file-label{font-weight:600}
.file-path{font:11px/16px var(--font-mono);color:var(--text-secondary);overflow-wrap:anywhere}
.file-cell{display:flex;flex-wrap:wrap;align-items:baseline;gap:0 12px}
.copy-cell{text-align:right;white-space:nowrap}
.files-table{table-layout:fixed;min-width:660px}
.files-table .col-size{width:92px}
.files-table .col-sha{width:128px}
.files-table .col-notes{width:186px}
.files-table .col-cmd{width:136px;text-align:right}
.files-table td.num,.files-table td.mono{white-space:nowrap}
tr.group-row td{background:var(--surface-inset);font-size:11px;font-weight:600;letter-spacing:.03em;text-transform:uppercase;color:var(--text-secondary)}
tbody tr.group-row:hover td{background:var(--surface-inset)}
tr.group-row td{padding-top:6px;padding-bottom:6px}
.group-toggle{display:flex;flex-wrap:wrap;align-items:baseline;gap:4px 8px;width:100%;padding:0;border:0;background:transparent;color:inherit;font:inherit;letter-spacing:inherit;text-transform:inherit;text-align:left;cursor:pointer}
.caret{display:inline-block;width:10px;font-size:9px;line-height:1;transition:transform .12s ease}
.group-toggle[aria-expanded="true"] .caret{transform:rotate(90deg)}
.group-meta{font:500 11.5px/16px var(--font-mono);letter-spacing:0;text-transform:none;font-variant-numeric:tabular-nums;color:var(--text-secondary)}
.group-meta b{font-weight:600;color:var(--text-primary)}
tr.more-row td{font-size:11.5px;color:var(--text-secondary)}
.files-note{margin:10px 0 0;font-size:11.5px;line-height:17px;color:var(--text-secondary)}
.quick-note{margin:-6px 0 10px;font-size:11.5px;line-height:17px;color:var(--text-secondary)}
.pill-btn{font-family:inherit;line-height:inherit;cursor:pointer}
.pill-btn:hover{border-color:var(--border-control)}
.pill-sep{color:var(--text-muted);font-weight:400}
.logf-block{margin-top:10px}
.logf-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:6px 10px;margin-bottom:4px}
.logf-head .excerpt-head,.logf-block > .excerpt-head{margin:0 0 4px}
.logf-head .excerpt-head{margin-bottom:0}
.logf-count{font:500 11px var(--font-mono);color:var(--text-secondary);font-variant-numeric:tabular-nums}
.logf{padding:8px 12px;border-radius:8px;background:var(--surface-inset);font:11.5px/17px var(--font-mono)}
.logf-line{display:grid;grid-template-columns:4ch 12px minmax(0,1fr);gap:0 8px;align-items:baseline}
.logf-no{text-align:right;color:var(--text-secondary);font-variant-numeric:tabular-nums;user-select:none}
.logf-text{white-space:pre-wrap;overflow-wrap:anywhere;color:var(--text-primary)}
.logf-block.jump-hit .logf{box-shadow:inset 3px 0 0 var(--fresh-auth-glyph)}
.excerpts{margin-top:14px}
.excerpt-group{margin:14px 0 0;font-size:12px;line-height:18px;font-weight:600;color:var(--text-primary)}
.excerpt-group + .empty-note{margin-top:4px}
.excerpts summary,.matrix-more summary{cursor:pointer;font-size:12px;font-weight:500;color:var(--text-secondary)}
.excerpt-head{margin:10px 0 4px;font:600 11px var(--font-mono);color:var(--text-primary)}
.excerpt-pre{margin:0;padding:10px 12px;max-height:240px;overflow:auto;border-radius:6px;background:var(--surface-inset);font:11.5px/17px var(--font-mono);white-space:pre;scrollbar-width:thin;scrollbar-color:var(--border-control) transparent}
.chart-tooltip{position:fixed;z-index:50;pointer-events:none;min-width:205px;padding:10px 12px;border-radius:8px;background:var(--surface-card);border:1px solid var(--border-hairline);box-shadow:0 8px 24px rgba(0,0,0,.16);font-size:11.5px}
.tt-head{font:600 11.5px/16px var(--font-mono);color:var(--text-primary);padding-bottom:6px;margin-bottom:6px;border-bottom:1px solid var(--border-hairline)}
.tt-row{display:flex;justify-content:space-between;align-items:center;gap:12px;line-height:18px}
.tt-lbl{display:inline-flex;align-items:center;gap:6px;color:var(--text-secondary)}
.tt-val{font-family:var(--font-mono);font-variant-numeric:tabular-nums;font-weight:600;color:var(--text-primary)}
.series-bar{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:10px}
.series-chip{display:inline-flex;align-items:center;gap:6px;padding:3px 9px;border-radius:999px;font:500 11px/16px var(--font-mono);background:var(--surface-inset);color:var(--text-primary);border:1px solid var(--border-hairline)}
.series-line{display:inline-block;width:18px;height:0;border-top:2px solid currentColor}
.series-line.thick{border-top-width:3px}
.series-line.thin{border-top-width:1px}
.series-line.dashed{border-top-style:dashed}
.series-line.dotted{border-top-style:dotted}
.lc0{border-top-color:var(--series-0)}
.lc1{border-top-color:var(--series-1)}
.lc2{border-top-color:var(--series-2)}
.lc3{border-top-color:var(--series-3)}
.lc4{border-top-color:var(--series-4)}
.lc5{border-top-color:var(--series-5)}
.lc-muted{border-top-color:var(--text-muted)}
.sf0{fill:var(--series-0)}
.sf1{fill:var(--series-1)}
.sf2{fill:var(--series-2)}
.sf3{fill:var(--series-3)}
.sf4{fill:var(--series-4)}
.sf5{fill:var(--series-5)}
.ss0{stroke:var(--series-0)}
.ss1{stroke:var(--series-1)}
.ss2{stroke:var(--series-2)}
.ss3{stroke:var(--series-3)}
.ss4{stroke:var(--series-4)}
.ss5{stroke:var(--series-5)}
.tabs{display:inline-flex;gap:2px;padding:2px;border-radius:8px;background:var(--surface-inset);border:1px solid var(--border-hairline)}
.tab{height:26px;padding:0 12px;border:0;border-radius:6px;background:transparent;color:var(--text-secondary);font:500 12px var(--font-sans);cursor:pointer}
.tab[aria-selected="true"]{background:var(--surface-card);color:var(--text-primary);font-weight:600;box-shadow:0 1px 2px rgba(0,0,0,.1)}
.overlay-meta{display:flex;flex-direction:column;gap:2px;margin-top:10px}
.overlay-note{font-size:11.5px;line-height:17px;color:var(--text-secondary);font-variant-numeric:tabular-nums}
.job-list{display:inline-flex;flex-wrap:wrap;gap:0 8px}
.selection-bar{min-height:26px;padding:8px 12px;background:var(--surface-card);border:1px solid var(--border-hairline);border-radius:8px;gap:6px 10px;color:var(--text-secondary);font-variant-numeric:tabular-nums}
.selection-bar.exploring{position:sticky;top:0;z-index:16;background:var(--surface-card);border-color:var(--border-control);box-shadow:0 4px 14px rgba(0,0,0,.08)}
.sel-count{font-weight:600;color:var(--text-primary)}
.sel-explore{display:inline-flex;align-items:center;gap:8px;margin-left:auto}
.cmd-list{display:flex;flex-direction:column;gap:8px;margin-bottom:12px}
.cmd-list .qcmd code{white-space:normal;overflow-wrap:anywhere;text-overflow:clip;color:var(--text-primary)}
.pill-explore{background:transparent;color:var(--text-primary);border:1px dashed var(--text-secondary)}
.pill-explore.off{visibility:hidden}
.verdict.exploratory{border-style:dashed}
.card-title{display:flex;flex-wrap:wrap;align-items:center;gap:8px}
.card-hint{font-size:11.5px;color:var(--text-secondary)}
.field{display:inline-flex;align-items:center;gap:6px;font-size:12px;color:var(--text-secondary);white-space:nowrap}
.cdp-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:18px 22px}
@media (max-width:880px){.cdp-grid{grid-template-columns:minmax(0,1fr)}}
.cdp-panel h3{margin:0 0 6px;font-size:12.5px;font-weight:600}
.cdp-svg{display:block;width:100%;height:auto}
.cdp-label{font:600 11px var(--font-mono);fill:var(--text-primary)}
.cdp-n{font:500 10.5px var(--font-mono);fill:var(--text-muted)}
.cdp-tick{font:500 10px var(--font-mono);fill:var(--text-muted)}
.cdp-value{font:500 10.5px var(--font-mono);fill:var(--text-secondary)}
.cdp-gridline{stroke:var(--border-hairline);stroke-width:1}
.cdp-sep{stroke:var(--border-control);stroke-width:1}
.cdp-run{stroke:var(--surface-card);stroke-width:1}
.cdp-hollow{fill:var(--surface-card);stroke:var(--text-muted);stroke-width:1.4}
.cdp-interval{fill:none;stroke-width:2.2;stroke-linecap:round}
.cdp-range{stroke-dasharray:1 4.5}
.cdp-mean{stroke:var(--surface-card);stroke-width:1}
.cdp-all{fill:var(--text-primary);stroke:var(--text-primary)}
.cdp-key{display:flex;flex-wrap:wrap;gap:6px 14px;font-size:11px;color:var(--text-secondary)}
.drawer{position:sticky;bottom:14px;z-index:15;background:var(--surface-card);border:1px solid var(--fresh-auth-glyph);border-radius:10px;padding:12px 16px;margin-bottom:14px;box-shadow:0 8px 24px rgba(0,0,0,.12);color:var(--text-primary)}
.drawer-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:8px;margin-bottom:8px;font-variant-numeric:tabular-nums}
.drawer-title{font-size:12.5px;font-weight:600}
.drawer-title .mono{font-weight:600}
.drawer-actions{display:inline-flex;flex-wrap:wrap;gap:6px}
.drawer-stats{display:flex;flex-wrap:wrap;gap:6px 26px;margin-bottom:8px}
.dstat{display:flex;flex-direction:column;gap:1px;min-width:0}
.dstat-l{font-size:11px;font-weight:500;color:var(--text-secondary)}
.dstat-v{font:600 13px/18px var(--font-mono);font-variant-numeric:tabular-nums;color:var(--text-primary);white-space:nowrap}
.dstat-v .unit{font-weight:500;color:var(--text-secondary)}
.drawer-note{display:flex;flex-wrap:wrap;gap:4px 6px;align-items:baseline;font-size:11px;color:var(--text-secondary)}
.drawer-note code{color:var(--text-primary);overflow-wrap:anywhere}
.drawer-lead{margin:0 0 8px;font-size:12.5px;line-height:18px;font-weight:600;color:var(--text-primary)}
@media (max-width:640px){.drawer{padding:8px 10px;bottom:8px;max-height:46vh;overflow:auto}.drawer-stats{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:4px 12px}.dstat-v{white-space:normal}.drawer-note{display:none}.drawer-head{margin-bottom:4px}}
.track-divider{border:0;border-top:1px solid var(--border-hairline);margin:12px 0 10px}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{text-align:left;padding:8px 10px;border-bottom:1px solid var(--border-hairline);vertical-align:middle}
th{font-size:10.5px;letter-spacing:.04em;text-transform:uppercase;color:var(--text-secondary);font-weight:600;background:transparent;border-bottom:1.5px solid var(--border-hairline)}
tbody tr:hover td{background:var(--surface-inset)}
tr.row-confounder td{background:var(--attn-degraded-tint);color:var(--text-primary)}
tr.row-factor td{background:var(--fresh-auth-tint);color:var(--fresh-auth-label);font-weight:600}
.cell-sub{display:block;font-size:10.5px;font-weight:400;color:var(--text-muted)}
.matrix th.lvl{padding-bottom:5px;border-bottom:1px solid var(--border-hairline);font:600 11.5px/16px var(--font-mono);letter-spacing:0;text-transform:none;color:var(--text-primary)}
.matrix th.run-col{vertical-align:top;font-family:var(--font-mono);font-variant-numeric:tabular-nums;letter-spacing:0;text-transform:none;white-space:nowrap}
.matrix th.lvl,.matrix .lvl-start{border-left:1px solid var(--border-hairline)}
.matrix td.set-cell{min-width:170px;max-width:360px}
.matrix .set-label{font-weight:600;color:var(--text-primary)}
.matrix .cell-sub{color:var(--text-secondary);overflow-wrap:anywhere}
.matrix td.role-cell{color:var(--text-secondary);white-space:nowrap}
.matrix tr.row-confounder td,.matrix tr.row-factor td{color:var(--text-primary);font-weight:400}
.matrix tr.group-row td{font-size:12px;font-weight:500;letter-spacing:0;text-transform:none}
.role-glyph{margin-right:5px;font-weight:700}
.level-swatch{margin-right:7px;vertical-align:middle}
.runs-table input{width:15px;height:15px;margin:0;vertical-align:middle;accent-color:var(--text-primary)}
.runs-table .run-hit{display:flex;align-items:center;justify-content:center;min-width:24px;min-height:24px;margin:-8px -10px;padding:8px 10px;cursor:pointer}
.runs-table .run-hit-id{cursor:pointer}
.runs-table .cov-meter{margin-right:2px}
.runs-table td.note-cell{min-width:190px;color:var(--text-secondary)}
.runs-table.runs-wide th,.runs-table.runs-wide td{padding:7px 7px}
.runs-table th.app-col{max-width:128px;line-height:1.28;overflow-wrap:break-word}
.runs-table.runs-wide td.note-cell{min-width:128px}
@media (max-width:900px){.runs-table .cov-meter{display:none}.runs-table td.note-cell{min-width:108px}}
.runs-table td.num{white-space:nowrap}
.cmp-table td:first-child,.cmp-table td.num,.cmp-table td.mono{white-space:nowrap}
.pair-bar{display:flex;flex-wrap:wrap;align-items:center;gap:6px 8px;margin:0 0 10px;font-size:12.5px;color:var(--text-secondary)}
.pair-bar .mono{font-family:var(--font-mono);font-weight:600;color:var(--text-primary)}
.kpi-bound{margin-top:4px;color:var(--text-primary)}
.sel-ref{font-weight:600;color:var(--text-primary)}
.verdict-more{margin-top:6px;font-size:12px;line-height:18px;color:var(--text-secondary)}
.verdict-more summary{cursor:pointer;font-weight:500;color:var(--text-primary)}
.verdict-kind{margin:8px 0 0;font-weight:600;color:var(--text-primary)}
.matrix-scroll{overflow:auto;max-height:72vh;scrollbar-width:thin;scrollbar-color:var(--border-control) transparent}
.matrix-scroll thead{position:sticky;top:0;z-index:2}
.matrix-scroll thead th{background:var(--surface-card)}
.matrix-scroll td.set-cell,.matrix-scroll thead tr:first-child th:first-child{position:sticky;left:0;z-index:1;background:var(--surface-card)}
.matrix-scroll thead tr:first-child th:first-child{z-index:3}
.matrix-scroll tr.row-confounder td.set-cell{background:linear-gradient(var(--attn-degraded-tint),var(--attn-degraded-tint)),var(--surface-card)}
.matrix-scroll tr.row-factor td.set-cell{background:linear-gradient(var(--fresh-auth-tint),var(--fresh-auth-tint)),var(--surface-card)}
.table-scroll{overflow-x:auto}
.table-scope{margin:0 0 8px;font-size:12px;line-height:18px;color:var(--text-primary)}
.cmd-actions{display:flex;flex-wrap:wrap;gap:8px}
.print-chunk,.print-chunk-title,.scope-print-note{display:none}
.paper-fig-column,.fig-one-column .paper-fig-full{display:none}
.fig-one-column .paper-fig-column{display:block}
.svg-host .paper-fig svg{max-width:100%;margin:0 auto}
.svg-host .paper-fig-full svg{width:178mm}
.svg-host .paper-fig-column svg{width:85mm}
.fig-pick{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:6px}
.fig-pick .btn{background:#fff;color:#1D1D1F;border-color:#C7C7CC}
.fig-pick .btn:not([aria-pressed="true"]):hover{background:#F2F2F7;border-color:#8E8E93}
.fig-pick .btn[aria-pressed="true"]{background:#1D1D1F;color:#fff;border-color:#1D1D1F;font-weight:600}
.fig-line{margin:2px 0 0;font-weight:500;line-height:16px}
.fig-warn{color:#7A4A00}
.cov-meter{display:inline-flex;width:54px;height:6px;border-radius:999px;overflow:hidden;border:1px solid var(--border-hairline);vertical-align:middle;background:var(--tel-unobserved-bg) repeating-linear-gradient(135deg,var(--tel-unobserved-hatch) 0 1px,transparent 1px 4px)}
.cov-meter-fill{height:100%;background:var(--tel-useful)}
.print-figure.screen-collapsed{display:none}
.paper-mat{max-width:760px;margin:16px auto;padding:16px;background:#FFFFFF;border:1px solid var(--border-hairline);border-radius:12px;box-shadow:0 6px 20px rgba(0,0,0,.12)}
.paper-caption{font-size:11px;font-weight:600;color:#515154;margin-bottom:10px}
.svg-host svg{width:100%;height:auto;display:block;border-radius:6px}
.print-only{display:none}
.footer{margin-top:24px;padding-top:14px;border-top:1px solid var(--border-hairline);font-size:11.5px;color:var(--text-secondary)}
.oss-attribution{margin-top:6px}
.oss-attribution summary{cursor:pointer}
.license-pre{font-family:var(--font-mono);font-size:11px;white-space:pre-wrap;background:var(--surface-inset);color:var(--text-secondary);padding:12px;border-radius:6px;max-height:180px;overflow:auto;scrollbar-width:thin;scrollbar-color:var(--border-control) transparent}
@media (prefers-reduced-motion:reduce){*,*::before,*::after{transition:none !important;animation:none !important}}
.facts-rule,.adaptive-rule{display:flex;align-items:center;gap:12px;margin:20px 0 12px;font:600 11px/14px var(--font-mono);letter-spacing:.08em;text-transform:uppercase;color:var(--text-secondary);white-space:nowrap}
.facts-rule::before,.facts-rule::after{content:"";flex:1;border-top:1.5px solid var(--border-control)}
.adaptive-rule{color:var(--text-primary)}
.adaptive-rule::before,.adaptive-rule::after{content:"";flex:1;border-top:2px dashed var(--border-control)}
.adaptive-note{margin:0 0 12px;font-size:12px;line-height:18px;color:var(--text-secondary);max-width:72ch}
.adaptive-group{margin:16px 0 8px;font-size:12.5px;line-height:18px;font-weight:600;color:var(--text-primary)}
.noscript-note{margin:0 0 14px;padding:10px 14px;border:1px solid var(--border-control);border-radius:10px;background:var(--surface-card);font-size:12.5px;line-height:19px;max-width:84ch}
.adaptive-card{background:var(--surface-card);border:1px dashed var(--border-control);border-radius:12px;padding:16px 18px;margin-bottom:14px}
.adaptive-head{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:10px;font:11px/16px var(--font-mono);color:var(--text-secondary)}
.adaptive-body{margin:0 0 10px;font-size:13px;line-height:20px;color:var(--text-primary);max-width:74ch}
.adaptive-card > details{margin-top:10px;font-size:12px}
.adaptive-card details > summary{cursor:pointer;color:var(--text-secondary);font-weight:500}
.prov{display:inline-flex;align-items:center;height:20px;border:1px solid var(--text-primary);border-radius:4px;overflow:hidden;font:600 11px/20px var(--font-mono);color:var(--text-primary);background:var(--surface-card)}
.prov b{width:20px;text-align:center;border-right:1px solid var(--text-primary)}
.prov span{padding:0 7px}
.prov-measured b{background:var(--text-primary);color:var(--surface-card)}
.prov-app_reported{border-style:dashed}.prov-app_reported b{border-right-style:dashed}
.prov-inferred{border-style:dotted}.prov-inferred b{border-right-style:dotted}
.prov-inferred span{font-style:italic;color:var(--text-secondary)}
.cite{display:inline-flex;align-items:baseline;gap:4px;margin:0 2px;padding:0 6px;border:1px solid var(--border-control);border-radius:5px;background:var(--surface-inset);color:var(--text-primary);font:500 12px/18px var(--font-mono);font-variant-numeric:tabular-nums;cursor:pointer}
.cite:hover{border-color:var(--fresh-auth-glyph)}
.cite sup{font-size:11px;line-height:1;color:var(--text-secondary)}
.cite:focus-visible,.fact-hit{outline:2.5px solid var(--fresh-auth-glyph);outline-offset:2px;border-radius:6px}
.yaml-box{margin-top:10px;border:1px solid var(--border-hairline);border-radius:8px;overflow:hidden;background:var(--surface-inset)}
.yaml-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:8px;padding:8px 12px;border-bottom:1px solid var(--border-hairline);font:600 11px/14px var(--font-mono);color:var(--text-primary)}
.yaml-box pre{margin:0;padding:12px;max-height:320px;overflow:auto;background:var(--surface-inset);color:var(--text-primary);font:12px/18px var(--font-mono);white-space:pre;tab-size:2}
.yaml-box details{padding:8px 12px;border-top:1px solid var(--border-hairline);background:var(--surface-inset);font-size:12px}
.yaml-box details p{margin:6px 0 0}
.adaptive-card.quarantined{padding:10px;border:2px dashed var(--text-primary);background:var(--tel-unobserved-bg) repeating-linear-gradient(135deg,var(--tel-unobserved-hatch) 0 1px,transparent 1px 4px)}
.q-plate{padding:12px 14px;border:1px solid var(--border-control);border-radius:8px;background:var(--surface-card);color:var(--text-primary)}
.custody-anchors{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:8px;margin-bottom:12px}
.custody-anchor{padding:8px 10px;border:1px solid var(--border-hairline);border-radius:8px;background:var(--surface-inset)}
.custody-anchor-k{display:block;font-size:11px;font-weight:600;text-transform:uppercase;letter-spacing:.04em;color:var(--text-secondary);margin-bottom:2px}
.custody-anchor-v{display:flex;flex-wrap:wrap;align-items:center;gap:6px;font-family:var(--font-mono);font-size:12px;color:var(--text-primary);word-break:break-all}
.custody-services{display:flex;flex-direction:column;gap:8px;margin-bottom:12px}
.custody-svc{padding:10px 12px;border:1px solid var(--border-hairline);border-radius:8px;background:var(--surface-inset)}
.custody-svc-head{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin-bottom:6px;font-weight:600;font-size:13px;color:var(--text-primary)}
.custody-chain{display:flex;flex-wrap:wrap;align-items:center;gap:6px;font-size:12px;color:var(--text-secondary)}
.custody-step{display:inline-flex;align-items:center;gap:4px;padding:3px 7px;border:1px solid var(--border-control);border-radius:6px;background:var(--surface-card);font-family:var(--font-mono);font-size:11.5px;color:var(--text-primary)}
.custody-arrow{color:var(--text-muted);font-weight:600}
.custody-callout{padding:10px 12px;border:1px dashed var(--border-control);border-radius:8px;background:var(--surface-inset)}
.custody-callout-head{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-bottom:6px;font-size:12.5px;color:var(--text-primary)}
.custody-callout-note{margin:0 0 8px;font-size:12px;color:var(--text-secondary);line-height:1.45}
.custody-callout .cmd-list{margin-bottom:0}
.custody-run-block{margin-bottom:12px;padding-bottom:10px;border-bottom:1px solid var(--border-hairline)}
.custody-run-block:last-of-type{margin-bottom:10px;padding-bottom:0;border-bottom:none}
.custody-run-title{font-size:12.5px;font-weight:600;margin:0 0 6px;color:var(--text-primary)}
.hidden{display:none !important}
@media (scripting:none){.controls{display:none}.print-figure.screen-collapsed{display:block}}
@media (forced-colors:active){
  .heat-row,.heat-strip,.heat-cell,.ramp-key .heat-cell,.state-track,.state-seg,.swatch,.key-swatch,.gs,.cov-meter,.cov-meter-fill{forced-color-adjust:none}
  .heat-row,.state-track,.swatch,.key-swatch,.ramp-key .heat-cell,.gantt-track{border:1px solid CanvasText}
  .heat-null,.swatch-hatch,.state-track{background:Canvas repeating-linear-gradient(135deg,CanvasText 0 1px,Canvas 1px 4px)}
  .sw-partial{background:Canvas repeating-linear-gradient(135deg,CanvasText 0 1px,Canvas 1px 8px)}
  .phase-seg,.btn,.qcmd{border:1px solid ButtonText}
}
@media print{
  body{background:#fff;color:#1D1D1F}
  .shell{max-width:none;padding:0}
  .no-print{display:none !important}
  #hpc-table-view{display:block !important;border:none;box-shadow:none;padding:0;margin-bottom:12px}
  .print-only{display:block;font-size:14px;margin:0 0 8px}
  .print-figure,.print-figure.screen-collapsed{display:block !important;margin:0;break-inside:avoid}
  .paper-mat{max-width:none;margin:0;padding:0;border:none;box-shadow:none;background:#fff}
  @page{margin:12mm}
  .matrix-scroll,.table-scroll{overflow:visible;max-height:none}
  #hpc-table-view table{font-size:8pt}
  #hpc-table-view th,#hpc-table-view td{padding:2px 4px;white-space:normal !important;overflow-wrap:break-word}
  #hpc-table-view td.set-cell,#hpc-table-view td.note,#hpc-table-view td.note-cell{overflow-wrap:anywhere}
  #hpc-table-view th{font-size:7pt;letter-spacing:0}
  #hpc-table-view .matrix td.set-cell{min-width:0;max-width:none}
  #hpc-table-view .matrix td.role-cell{white-space:normal}
  #hpc-table-view .screen-chunk{display:none}
  #hpc-table-view table.print-chunk{display:table;margin-bottom:8px}
  #hpc-table-view .print-chunk-title{display:block;margin:8px 0 2px;font-size:8pt;font-weight:600}
  #hpc-table-view .section-title,#hpc-table-view .print-chunk-title{break-after:avoid}
  #hpc-print-figure.scope-mismatch .svg-host{display:none}
  #hpc-print-figure.scope-mismatch .scope-print-note{display:block;margin:0;font-size:10pt}
  thead{display:table-header-group}
  tr{break-inside:avoid}
  *{print-color-adjust:exact}
}
"##;

/// Deterministic self-verifying vanilla JS application embedded directly inside
/// every offline HTML report. Exposes `globalThis.__hpcVerifySingleRun` so tests
/// can execute the exact JS-vs-Rust integrator directly in Node.js.
pub(crate) const APP_JS: &str = r##"(function(){
"use strict";
const ND = "—";
// What an archive report calls an archive it was given by an absolute path
// (`series::ARCHIVE_ROOT_PLACEHOLDER`).
const ARCHIVE_ROOT_PLACEHOLDER = "<archive-root>";
const GE = "≥";
const Y_GUTTER = 60;
// Right plot padding; wide enough that a centered HH:MM:SS label at the end of the axis is not clipped.
const PLOT_PAD_RIGHT = 36;
const SVG_NS = "http://www.w3.org/2000/svg";
const SERIES_DASHES = [[], [6, 3], [2, 2], [8, 3, 2, 3], [4, 4], [10, 4]];
const TIME_STEPS = [1, 2, 5, 10, 15, 20, 30, 60, 120, 300, 600, 900, 1200, 1800, 3600, 7200, 10800, 21600, 43200, 86400];
const FILE_KIND_LABELS = { bundle: "Artifact bundles", artifact: "Artifacts", log: "Logs", telemetry: "Telemetry", script: "Batch script" };

function fmtEnergy(wh) {
  if (wh == null || !isFinite(wh)) return ND;
  if (wh >= 1000) return (wh / 1000).toFixed(2) + " kWh";
  if (wh >= 100) return wh.toFixed(0) + " Wh";
  if (wh >= 10) return wh.toFixed(1) + " Wh";
  return wh.toFixed(2) + " Wh";
}

function fmtNum(v, unit, digits) {
  if (v == null || !isFinite(v)) return ND;
  return v.toFixed(digits == null ? 1 : digits) + (unit ? " " + unit : "");
}

function pad2(n) {
  return (n < 10 ? "0" : "") + n;
}

// Port of the Rust `time_util::format_duration_human`, the one duration format
// of the tool: 45s, 1m 05s, 2h 14m, 2d 03h; a zero minor unit is dropped (2h).
function fmtDur(s) {
  if (s == null || !isFinite(s) || s < 0) return ND;
  const t = Math.round(s);
  if (t < 60) return t + "s";
  let major, minor, majorUnit, minorUnit;
  if (t < 3600) {
    major = Math.floor(t / 60); minor = t % 60; majorUnit = "m"; minorUnit = "s";
  } else if (t < 86400) {
    major = Math.floor(t / 3600); minor = Math.floor((t % 3600) / 60); majorUnit = "h"; minorUnit = "m";
  } else {
    major = Math.floor(t / 86400); minor = Math.floor((t % 86400) / 3600); majorUnit = "d"; minorUnit = "h";
  }
  return minor === 0 ? major + majorUnit : major + majorUnit + " " + pad2(minor) + minorUnit;
}

// Port of the Rust `time_util::format_gpu_time`, the one GPU-time formatter of
// the tool: 45 GPU-s, 42 GPU-min, 2.5 GPU-h. A value that rounds into the next
// unit moves up to it.
function fmtGpuTime(gpuSeconds) {
  if (gpuSeconds == null || !isFinite(gpuSeconds) || gpuSeconds < 0) return ND;
  const s = Math.abs(gpuSeconds);
  const seconds = Math.round(s);
  if (seconds < 60) return seconds + " GPU-s";
  const minutes = Math.max(1, Math.round(s / 60));
  if (minutes < 60) return minutes + " GPU-min";
  const tenthsOfAnHour = Math.round(s / 360);
  return (tenthsOfAnHour / 10).toFixed(tenthsOfAnHour % 10 === 0 ? 0 : 1) + " GPU-h";
}

// The precise reading of a duration, to the second: 45s, 1m 05s, 2h 29m 35s.
function fmtHms(s) {
  if (s == null || !isFinite(s) || s < 0) return ND;
  const t = Math.round(s);
  if (t < 3600) return fmtDur(t);
  return Math.floor(t / 3600) + "h " + pad2(Math.floor((t % 3600) / 60)) + "m " + pad2(t % 60) + "s";
}

function fmtSecs(s) {
  if (s == null || !isFinite(s)) return ND;
  return (Math.abs(s - Math.round(s)) < 1e-9 ? String(Math.round(s)) : s.toFixed(1)) + "s";
}

// Elapsed time as +MM:SS (or +H:MM:SS for spans of an hour or more).
function fmtRel(s, span) {
  const sign = s < 0 ? "−" : "+";
  const t = Math.round(Math.abs(s));
  if (span >= 3600) return sign + Math.floor(t / 3600) + ":" + pad2(Math.floor((t % 3600) / 60)) + ":" + pad2(t % 60);
  return sign + pad2(Math.floor(t / 60)) + ":" + pad2(t % 60);
}

// UTC wall-clock time HH:MM:SS of a Unix timestamp.
function fmtClock(unix) {
  const d = ((Math.round(unix) % 86400) + 86400) % 86400;
  return pad2(Math.floor(d / 3600)) + ":" + pad2(Math.floor((d % 3600) / 60)) + ":" + pad2(d % 60);
}

function fmtBytes(n) {
  if (n == null || !isFinite(n)) return ND;
  if (n < 1024) return n + " B";
  const units = ["KiB", "MiB", "GiB", "TiB"];
  let v = n / 1024;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return (v >= 100 ? v.toFixed(0) : v.toFixed(1)) + " " + units[i];
}

function fmtSigned(v, digits, unit) {
  if (v == null || !isFinite(v)) return ND;
  const mag = Math.abs(v).toFixed(digits);
  const sign = Number(mag) === 0 ? "" : (v > 0 ? "+" : "−");
  return sign + mag + (unit || "");
}

function maxOf(values, floor) {
  let m = floor;
  for (const v of values) {
    if (v != null && isFinite(v) && v > m) m = v;
  }
  return m;
}

function truncate(s, n) {
  const text = String(s == null ? "" : s);
  return text.length > n ? text.slice(0, n - 1) + "…" : text;
}

function middleEllipsis(s, n) {
  const text = String(s == null ? "" : s);
  if (n < 3 || text.length <= n) return text;
  const keep = n - 1;
  const head = Math.ceil(keep / 2);
  const tail = keep - head;
  return text.slice(0, head) + "…" + text.slice(text.length - tail);
}

function niceTimeStep(span, target) {
  const rough = Math.max(1, span) / Math.max(1, target);
  for (const step of TIME_STEPS) {
    if (step >= rough) return step;
  }
  return Math.ceil(rough / 86400) * 86400;
}

function el(tag, cls, text) {
  const n = document.createElement(tag);
  if (cls) n.className = cls;
  if (text != null) n.textContent = String(text);
  return n;
}

// A path that wraps after a slash where it can, and inside a name only when
// one name is wider than its cell. The break marks add nothing to copied text.
function pathEl(cls, path) {
  const n = el("span", cls);
  const parts = String(path).split("/");
  parts.forEach((part, i) => {
    const last = i === parts.length - 1;
    n.appendChild(document.createTextNode(last ? part : part + "/"));
    if (!last) n.appendChild(document.createElement("wbr"));
  });
  return n;
}

function svgEl(tag, attrs, cls) {
  const n = document.createElementNS(SVG_NS, tag);
  if (attrs) {
    for (const k of Object.keys(attrs)) n.setAttribute(k, String(attrs[k]));
  }
  if (cls) n.setAttribute("class", cls);
  return n;
}

function svgText(x, y, text, cls, anchor) {
  const t = svgEl("text", { x: x, y: y }, cls);
  if (anchor) t.setAttribute("text-anchor", anchor);
  t.textContent = text;
  return t;
}

function addTooltip(node, text) {
  const t = svgEl("title");
  t.textContent = text;
  node.appendChild(t);
  return node;
}

function fallbackCopy(text) {
  const ta = document.createElement("textarea");
  ta.value = text;
  ta.setAttribute("readonly", "");
  ta.className = "sr-only";
  document.body.appendChild(ta);
  ta.select();
  let ok = false;
  try { ok = document.execCommand("copy"); } catch (e) { ok = false; }
  ta.remove();
  return ok;
}

function copyText(text, labelEl) {
  const done = ok => {
    if (!labelEl) return;
    const original = labelEl.getAttribute("data-label") || labelEl.textContent;
    labelEl.setAttribute("data-label", original);
    labelEl.textContent = ok ? "Copied" : "Copy failed";
    setTimeout(() => { labelEl.textContent = original; }, 1600);
  };
  if (typeof navigator !== "undefined" && navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(text).then(() => done(true), () => done(fallbackCopy(text)));
  } else {
    done(fallbackCopy(text));
  }
}

// Rounds like Rust's `f64::round`: halves away from zero.
function roundAway(v) {
  return v < 0 ? -Math.round(-v) : Math.round(v);
}
function round2(v) {
  return roundAway(v * 100) / 100;
}
function round4(v) {
  return roundAway(v * 10000) / 10000;
}

// Index of the first element of the ascending array `sorted` that is greater than `x`.
function firstGreater(sorted, x) {
  let lo = 0, hi = sorted.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (sorted[mid] > x) hi = mid; else lo = mid + 1;
  }
  return lo;
}

// Raw GPU sample rows and coverage events of the run, as the report model embeds them.
function decodeIntegratorInput(model) {
  const raw = (model && model.integrator) || {};
  return {
    names: raw.names || [],
    samples: (raw.gpu_samples || []).map(r => ({ t: r[0], node: r[1], dev: r[2], util: r[3], power: r[4], kind: r[5], parent: r.length > 6 ? r[6] : null })),
    events: (raw.coverage_events || []).map(r => ({ t: r[0], collector: r[1], scope: r[2], expected: r[3], observed: r[4], degraded: r[5] === 1 })),
    samplerIntervalSeconds: raw.sampler_interval_seconds == null ? null : raw.sampler_interval_seconds,
    executionSpanRelS: raw.execution_span_rel_s || null,
    cpuSampleRelS: raw.cpu_sample_rel_s || null,
    legacyCoverageFraction: raw.legacy_coverage_fraction == null ? null : raw.legacy_coverage_fraction
  };
}

// One-decimal uptime floor matching `crate::job::format_uptime_pct_floor`:
// never rounds sub-100% or non-zero-unobserved uptime up to 100.0%.
function formatUptimePctFloor(pct, unobservedSeconds) {
  if (pct == null || !isFinite(pct)) return 0;
  const clamped = Math.max(0, Math.min(100, pct));
  const floored = Math.floor(clamped * 10 + 1e-9) / 10;
  if ((unobservedSeconds > 0 || clamped < 100) && floored >= 100) return 99.9;
  return floored;
}

// Clips `[start, end]` to optional `[win[0], win[1]]`; returns null if empty.
function clipInterval(start, end, win) {
  if (!(end > start)) return null;
  if (!win) return [start, end];
  const lo = Math.max(start, win[0]);
  const hi = Math.min(end, win[1]);
  return hi > lo ? [lo, hi] : null;
}

// Time-weighted summary of a (time, value) series matching
// `telemetry_summary::summarize_series`: each sample holds for the credited
// stretch (capped at one sampler interval on stalls) clipped to `win`.
function summarizeSeries(series, samplerIntervalSeconds, win) {
  if (!series.length) return null;
  const interval = samplerIntervalSeconds == null ? null : samplerIntervalSeconds;
  const credited = stretch => (interval != null && interval > 0 && stretch > interval * 2) ? interval : stretch;
  const inWindowValues = [];
  for (const p of series) {
    if (!win || (p[0] >= win[0] && p[0] <= win[1])) inWindowValues.push(p[1]);
  }
  const weighted = [];
  let total = 0;
  for (let i = 0; i + 1 < series.length; i++) {
    const stretch = Math.max(0, series[i + 1][0] - series[i][0]);
    if (stretch <= 0) continue;
    const seg = clipInterval(series[i][0], series[i][0] + credited(stretch), win);
    if (seg) {
      const dt = seg[1] - seg[0];
      weighted.push([series[i][1], dt]);
      total += dt;
    }
  }
  if (!inWindowValues.length && !weighted.length) return null;
  // A window that no sampling interval reaches into observed nothing: no
  // utilization, not the value of a lone reading on its boundary.
  if (win && !(total > 0)) return null;
  let min = Infinity, max = -Infinity;
  for (const v of inWindowValues) {
    if (v < min) min = v;
    if (v > max) max = v;
  }
  for (const w of weighted) {
    if (w[0] < min) min = w[0];
    if (w[0] > max) max = w[0];
  }
  const sampleCount = inWindowValues.length ? inWindowValues.length : weighted.length;
  if (sampleCount === 1 && !(total > 0)) {
    const v = round2(inWindowValues[0]);
    return { min: v, mean: v, p95: v, max: v, sample_count: 1 };
  }
  let mean, p95;
  if (total > 0) {
    let acc = 0;
    for (const w of weighted) acc += w[0] * w[1];
    mean = acc / total;
    weighted.sort((a, b) => a[0] - b[0]);
    const target = 0.95 * total;
    p95 = weighted[weighted.length - 1][0];
    acc = 0;
    for (const w of weighted) {
      acc += w[1];
      if (acc >= target) { p95 = w[0]; break; }
    }
  } else {
    let acc = 0;
    for (const v of inWindowValues) acc += v;
    mean = acc / inWindowValues.length;
    const vals = inWindowValues.slice().sort((a, b) => a - b);
    p95 = vals[Math.min(vals.length - 1, Math.max(0, Math.ceil(vals.length * 0.95) - 1))];
  }
  return { min: round2(min), mean: round2(mean), p95: round2(p95), max: round2(max), sample_count: sampleCount };
}

// The run integration of `hpc-compose stats`, rule for rule, on the raw
// samples: trapezoidal board energy (with linear endpoint interpolation across
// clipped windows) and left-sample-hold idle time per device over the stretches
// its node was observed (one sampler interval at the earlier sample for a
// stalled stretch), the credited-interval fleet utilization summary, observed
// against unobserved time, and window-level allocation evidence.
function integrateRun(samples, coverageEvents, options) {
  const opt = options || {};
  const idleThreshold = opt.idleThresholdPct == null ? 5.0 : opt.idleThresholdPct;
  const interval = opt.samplerIntervalSeconds == null ? null : opt.samplerIntervalSeconds;
  const win = opt.window || null;
  const names = opt.names || null;

  // A physical GPU is left out of the utilization figures wherever its MIG
  // slices report utilization themselves at the same Unix second.
  const utilParents = new Set();
  for (const s of samples) {
    if (s.kind === 2 && s.parent != null && s.util != null) {
      utilParents.add(Math.floor(s.t) + "|" + s.node + "|" + s.parent);
    }
  }
  const coveredParent = s => s.kind === 0 && utilParents.has(Math.floor(s.t) + "|" + s.node + "|" + s.dev);

  const nodeTimes = new Map();
  const powerByDevice = new Map();
  const utilByDevice = new Map();
  const tickUtil = new Map();
  const put = (byDevice, s, value) => {
    const key = s.node + "|" + s.dev;
    let entry = byDevice.get(key);
    if (!entry) {
      entry = { node: s.node, dev: s.dev, values: new Map() };
      byDevice.set(key, entry);
    }
    entry.values.set(s.t, value);
  };
  for (const s of samples) {
    let seen = nodeTimes.get(s.node);
    if (!seen) {
      seen = new Set();
      nodeTimes.set(s.node, seen);
    }
    seen.add(s.t);
    // Board power is a property of the physical GPU: slices never add any.
    if (s.kind !== 2 && s.power != null && s.power >= 0) put(powerByDevice, s, s.power);
    if (s.util != null && !coveredParent(s)) {
      put(utilByDevice, s, s.util);
      const acc = tickUtil.get(s.t);
      if (acc) { acc[0] += s.util; acc[1] += 1; } else tickUtil.set(s.t, [s.util, 1]);
    }
  }

  const gpuEvents = coverageEvents.filter(e => e.collector === "gpu").sort((a, b) => a.t - b.t);
  const gapsByNode = new Map();
  // Stretches and ticks in which `node` was not observed: full outages, and
  // partial ticks without a sample of that node within two seconds.
  const gapsFor = node => {
    let gaps = gapsByNode.get(node);
    if (gaps) return gaps;
    const seen = nodeTimes.get(node);
    const near = t => !!seen && (seen.has(t - 2) || seen.has(t - 1) || seen.has(t) || seen.has(t + 1) || seen.has(t + 2));
    const unobserved = e => e.observed === 0 || e.scope === "unknown"
      || ((e.scope === "batch_node" || e.degraded || (e.expected > 1 && e.observed < e.expected)) && !near(e.t));
    gaps = { ticks: [], starts: [], ends: [] };
    for (let i = 0; i < gpuEvents.length; i++) {
      const e = gpuEvents[i];
      if (!unobserved(e)) continue;
      gaps.ticks.push(e.t);
      const next = gpuEvents[i + 1];
      if (next && next.t > e.t) {
        gaps.starts.push(e.t);
        gaps.ends.push(next.t);
      }
    }
    gapsByNode.set(node, gaps);
    return gaps;
  };
  // The one stall rule of the run summary: seconds of the stretch between two
  // consecutive readings of one source (coverage events of a collector,
  // samples of a device) that the earlier reading accounts for. More than two
  // sampler intervals apart is a stalled stretch, credited one interval.
  const creditedSeconds = stretch => (interval != null && interval > 0 && stretch > interval * 2) ? interval : stretch;
  // True when a tick strictly inside [start, end] did not observe the node.
  const hasInteriorGap = (gaps, start, end) => {
    const tick = firstGreater(gaps.ticks, start);
    return tick < gaps.ticks.length && gaps.ticks[tick] < end;
  };
  // Seconds of [start, end] outside the outage stretches of its node.
  const coveredSeconds = (gaps, start, end) => {
    let overlap = 0;
    for (let i = firstGreater(gaps.ends, start); i < gaps.starts.length && gaps.starts[i] < end; i++) {
      overlap += Math.min(end, gaps.ends[i]) - Math.max(start, gaps.starts[i]);
    }
    return Math.max(0, (end - start) - Math.min(overlap, end - start));
  };
  // Covered sub-intervals of `[segStart, segEnd]` after subtracting outages.
  const subtractOutageIntervals = (segStart, segEnd, gaps) => {
    if (segEnd <= segStart) return [];
    const segs = [];
    let cursor = segStart;
    for (let i = firstGreater(gaps.ends, segStart); i < gaps.starts.length && gaps.starts[i] < segEnd; i++) {
      const outStart = Math.max(segStart, gaps.starts[i]);
      const outEnd = Math.min(segEnd, gaps.ends[i]);
      if (outStart > cursor) segs.push([cursor, outStart]);
      if (outEnd > cursor) cursor = outEnd;
    }
    if (cursor < segEnd) segs.push([cursor, segEnd]);
    return segs;
  };

  let joules = 0, poweredSeconds = 0, powerStalled = false;
  const powerDevices = Array.from(powerByDevice.values()).sort((a, b) => (a.node - b.node) || (a.dev - b.dev));
  for (const d of powerDevices) {
    const gaps = gapsFor(d.node);
    const series = Array.from(d.values.entries()).sort((a, b) => a[0] - b[0]);
    for (let i = 0; i + 1 < series.length; i++) {
      const start = series[i][0], end = series[i + 1][0];
      if (end <= start) continue;
      if (hasInteriorGap(gaps, start, end)) continue;
      const credited = creditedSeconds(end - start);
      const stalled = credited < end - start;
      const creditedEnd = start + credited;
      if (stalled && clipInterval(creditedEnd, end, win)) powerStalled = true;
      const seg = clipInterval(start, creditedEnd, win);
      if (!seg) continue;
      if (!win) {
        const covered = coveredSeconds(gaps, start, creditedEnd);
        if (covered <= 0) continue;
        const p0 = series[i][1];
        const p1 = stalled ? p0 : series[i + 1][1];
        joules += 0.5 * (p0 + p1) * covered;
        poweredSeconds += covered;
      } else {
        const coveredSegs = subtractOutageIntervals(seg[0], seg[1], gaps);
        if (!coveredSegs.length) continue;
        const span = end - start;
        const p0 = series[i][1], p1 = series[i + 1][1];
        for (const piece of coveredSegs) {
          const dt = piece[1] - piece[0];
          const pa = stalled ? p0 : (p0 + (p1 - p0) * ((piece[0] - start) / span));
          const pb = stalled ? p0 : (p0 + (p1 - p0) * ((piece[1] - start) / span));
          joules += 0.5 * (pa + pb) * dt;
          poweredSeconds += dt;
        }
      }
    }
  }

  let idleSeconds = 0, utilIntervals = 0, idleStalled = false;
  const utilDevices = Array.from(utilByDevice.values()).sort((a, b) => (a.node - b.node) || (a.dev - b.dev));
  for (const d of utilDevices) {
    const gaps = gapsFor(d.node);
    const series = Array.from(d.values.entries()).sort((a, b) => a[0] - b[0]);
    for (let i = 0; i + 1 < series.length; i++) {
      const start = series[i][0], end = series[i + 1][0];
      if (end <= start) continue;
      if (hasInteriorGap(gaps, start, end)) continue;
      const credited = creditedSeconds(end - start);
      const stalled = credited < end - start;
      const creditedEnd = start + credited;
      if (stalled && clipInterval(creditedEnd, end, win)) idleStalled = true;
      const seg = clipInterval(start, creditedEnd, win);
      if (!seg) continue;
      const covered = coveredSeconds(gaps, seg[0], seg[1]);
      if (covered <= 0) continue;
      utilIntervals += 1;
      if (series[i][1] <= idleThreshold) idleSeconds += covered;
    }
  }
  const fleetUtil = Array.from(tickUtil.entries()).sort((a, b) => a[0] - b[0]).map(e => [e[0], e[1][0] / e[1][1]]);

  // Effective wall time: clipped to the execution span overlap with `win` so
  // `stats --window` and browser brush/self-check account for the same wall s.
  let effectiveWall = null;
  if (!win) {
    if (opt.wallSeconds != null) effectiveWall = opt.wallSeconds;
    else if (opt.executionSpanRelS) effectiveWall = Math.max(0, opt.executionSpanRelS[1] - opt.executionSpanRelS[0]);
  } else if (opt.executionSpanRelS) {
    const overlap = clipInterval(opt.executionSpanRelS[0], opt.executionSpanRelS[1], win);
    effectiveWall = overlap ? (overlap[1] - overlap[0]) : null;
  } else if (opt.wallSeconds != null) {
    effectiveWall = Math.min(opt.wallSeconds, Math.max(0, win[1] - win[0]));
  }

  // Observed against unobserved time from the per-tick coverage events (or
  // legacy sample-series fallback when `coverage.jsonl` is absent).
  let observed = null, uncovered = null, legacyStalled = false;
  const fullByCollector = new Map();
  for (const e of coverageEvents) {
    if (!fullByCollector.has(e.collector)) fullByCollector.set(e.collector, []);
    fullByCollector.get(e.collector).push(e);
  }
  for (const list of fullByCollector.values()) list.sort((a, b) => a.t - b.t);

  if (coverageEvents.length) {
    const anyObserved = coverageEvents.some(e => e.observed > 0);
    let best = null;
    for (const name of Array.from(fullByCollector.keys()).sort()) {
      const list = fullByCollector.get(name);
      if (anyObserved && !list.some(e => e.observed > 0)) continue;
      let obs = 0, unc = 0;
      for (let i = 0; i + 1 < list.length; i++) {
        const left = list[i];
        const right = list[i + 1];
        const stretch = right.t - left.t;
        if (stretch <= 0) continue;
        const creditedEnd = left.t + creditedSeconds(stretch);
        const expected = Math.max(left.expected, 1);
        const nodes = Math.min(left.observed, expected);
        const frac = (!left.degraded && nodes >= expected) ? 1 : ((nodes <= 0 || left.scope === "unknown") ? 0 : nodes / expected);
        const credSeg = clipInterval(left.t, creditedEnd, win);
        if (credSeg) {
          const dt = credSeg[1] - credSeg[0];
          obs += dt * frac;
          unc += dt * (1 - frac);
        }
        const stallSeg = clipInterval(creditedEnd, right.t, win);
        if (stallSeg) unc += stallSeg[1] - stallSeg[0];
      }
      const isGpu = name === "gpu";
      let replace = best === null;
      if (best) {
        const bestTotal = best.obs + best.unc, total = obs + unc;
        if (bestTotal > 0 && total <= 0) {
          replace = false;
        } else if (total > 0 && bestTotal <= 0) {
          replace = true;
        } else {
          const bestRatio = bestTotal > 0 ? best.obs / bestTotal : 1;
          const ratio = total > 0 ? obs / total : 1;
          replace = ratio < bestRatio - 1e-9
            || (Math.abs(ratio - bestRatio) <= 1e-9 && ((isGpu && !best.isGpu) || (isGpu === best.isGpu && total > bestTotal)));
        }
      }
      if (replace) best = { obs, unc, isGpu };
    }
    if (best) {
      observed = best.obs;
      uncovered = best.unc;
      if (effectiveWall != null && effectiveWall > observed + uncovered) {
        uncovered += effectiveWall - (observed + uncovered);
      }
    } else if (effectiveWall != null && effectiveWall > 0) {
      observed = 0;
      uncovered = effectiveWall;
    }
  } else {
    const legacySeries = fleetUtil.length ? fleetUtil.map(p => p[0]) : (opt.cpuSampleRelS || []);
    if (legacySeries.length) {
      let creditedSpan = 0, stalledSpan = 0;
      for (let i = 0; i + 1 < legacySeries.length; i++) {
        const start = legacySeries[i], end = legacySeries[i + 1];
        if (end <= start) continue;
        const credited = creditedSeconds(end - start);
        const stalled = credited < end - start;
        const creditedEnd = start + credited;
        const cSeg = clipInterval(start, creditedEnd, win);
        if (cSeg) creditedSpan += cSeg[1] - cSeg[0];
        if (stalled) {
          const sSeg = clipInterval(creditedEnd, end, win);
          if (sSeg) {
            stalledSpan += sSeg[1] - sSeg[0];
            legacyStalled = true;
          }
        }
      }
      const frac = opt.legacyCoverageFraction != null ? opt.legacyCoverageFraction : (creditedSpan > 0 ? 1 : 0);
      observed = creditedSpan * frac;
      uncovered = creditedSpan * (1 - frac) + stalledSpan;
      if (effectiveWall != null && effectiveWall > observed + uncovered) {
        uncovered += effectiveWall - (observed + uncovered);
      }
    } else if (effectiveWall != null && effectiveWall > 0) {
      observed = 0;
      uncovered = effectiveWall;
    }
  }
  const accounted = observed == null ? 0 : observed + uncovered;
  const covRatio = accounted > 0 ? Math.min(1, Math.max(0, observed / accounted)) : null;

  // Window-level allocation evidence matching
  // `telemetry_summary::classify_allocation_evidence_with_gaps`.
  const jitter = (interval != null && interval > 0) ? interval : 0;
  let allocationEvidence = null;
  if (coverageEvents.length) {
    const activeByCollector = new Map();
    for (const [name, list] of fullByCollector.entries()) {
      if (!win) {
        if (list.length) activeByCollector.set(name, list);
      } else {
        const active = [];
        for (let i = 0; i < list.length; i++) {
          const e = list[i];
          const inWin = e.t >= win[0] && e.t <= win[1];
          const governs = (i + 1 < list.length) && clipInterval(e.t, list[i + 1].t, win) != null;
          if (inWin || governs) active.push(e);
        }
        if (active.length) activeByCollector.set(name, active);
      }
    }
    const anyObsActive = Array.from(activeByCollector.values()).some(evts => evts.some(e => e.observed > 0));
    if (anyObsActive) {
      for (const [name, evts] of Array.from(activeByCollector.entries())) {
        if (!evts.some(e => e.observed > 0)) activeByCollector.delete(name);
      }
    }
    let decidingName = null, decidingEvents = null;
    if (activeByCollector.has("gpu")) {
      decidingName = "gpu";
      decidingEvents = activeByCollector.get("gpu");
    } else {
      for (const name of Array.from(activeByCollector.keys()).sort()) {
        const evts = activeByCollector.get(name);
        if (!decidingEvents || evts.length >= decidingEvents.length) {
          decidingName = name;
          decidingEvents = evts;
        }
      }
    }
    if (decidingEvents && decidingEvents.length) {
      let expectedNodes = 1;
      for (const e of decidingEvents) expectedNodes = Math.max(expectedNodes, e.expected || 0);
      const wholeObserved = decidingEvents.some(e => e.observed >= expectedNodes && (expectedNodes === 1 || e.scope === "allocation"));
      const activeGpuNodes = new Set();
      let activeGpuCount = 0;
      if (!win) {
        for (const s of samples) {
          activeGpuCount += 1;
          const nodeName = names ? String(names[s.node] || "").trim() : String(s.node);
          if (nodeName) activeGpuNodes.add(nodeName);
        }
      } else {
        const byDev = new Map();
        for (const s of samples) {
          const key = s.node + "|" + s.dev;
          if (!byDev.has(key)) byDev.set(key, []);
          byDev.get(key).push(s);
        }
        for (const list of byDev.values()) {
          list.sort((a, b) => a.t - b.t);
          for (let i = 0; i < list.length; i++) {
            const s = list[i];
            const inWin = s.t >= win[0] && s.t <= win[1];
            const governs = (i + 1 < list.length) && clipInterval(s.t, list[i + 1].t, win) != null;
            if (inWin || governs) {
              activeGpuCount += 1;
              const nodeName = names ? String(names[s.node] || "").trim() : String(s.node);
              if (nodeName) activeGpuNodes.add(nodeName);
            }
          }
        }
      }
      const gpuMissesNode = activeGpuCount > 0 && Math.max(activeGpuNodes.size, 1) < expectedNodes;
      const partialNodeScope = !wholeObserved || gpuMissesNode || opt.totalsEvidence === "partial_node_scope";
      const fullDeciding = fullByCollector.get(decidingName) || decidingEvents;
      let eventsStalled = false;
      for (let i = 0; i + 1 < fullDeciding.length; i++) {
        const stretch = fullDeciding[i + 1].t - fullDeciding[i].t;
        if (stretch <= 0) continue;
        const credited = creditedSeconds(stretch);
        if (credited < stretch && clipInterval(fullDeciding[i].t + credited, fullDeciding[i + 1].t, win)) {
          eventsStalled = true;
          break;
        }
      }
      const anyIncomplete = decidingEvents.some(e => e.degraded
        || e.observed <= 0
        || e.observed < (e.expected || 0)
        || (e.expected > 1 && (e.scope === "unknown" || e.scope === "batch_node")));
      const hasRunGap = (uncovered != null && uncovered > jitter + 1e-9)
        || (opt.unobservedTailSeconds != null && opt.unobservedTailSeconds > jitter);
      if (partialNodeScope) allocationEvidence = "partial_node_scope";
      else if (eventsStalled || idleStalled || powerStalled || legacyStalled || hasRunGap || anyIncomplete) allocationEvidence = "lower_bound";
      else allocationEvidence = "complete";
    } else if (opt.totalsEvidence === "partial_node_scope" || opt.supportsAllocationConclusions === false) {
      allocationEvidence = "partial_node_scope";
    } else if (idleStalled || powerStalled || legacyStalled) {
      allocationEvidence = "lower_bound";
    }
  } else if (opt.totalsEvidence === "partial_node_scope" || opt.supportsAllocationConclusions === false) {
    allocationEvidence = "partial_node_scope";
  } else if (idleStalled || powerStalled || legacyStalled || (uncovered != null && uncovered > jitter + 1e-9)) {
    allocationEvidence = "lower_bound";
  } else {
    allocationEvidence = "complete";
  }

  const powered = poweredSeconds > 0;
  return {
    gpu_energy_joules: powered ? round2(joules) : null,
    gpu_energy_wh: powered ? round4(joules / 3600.0) : null,
    gpu_power_mean_w: powered ? round2(joules / poweredSeconds) : null,
    idle_gpu_seconds: utilIntervals > 0 ? round2(idleSeconds) : null,
    gpu_util_pct: summarizeSeries(fleetUtil, interval, win),
    observed_seconds: observed,
    uncovered_seconds: uncovered,
    coverage_ratio: covRatio,
    allocation_evidence: allocationEvidence
  };
}

// The page's self-check: redo the run integration in the browser and compare
// every value with the run summary the report embeds.
function verifySingleRun(model) {
  const summary = model.stats_output && model.stats_output.summary;
  if (!summary) return { verified: true, skipped: true, reason: "no telemetry summary recorded" };
  const input = decodeIntegratorInput(model);
  if (!input.samples.length && !input.events.length && !(input.cpuSampleRelS && input.cpuSampleRelS.length)) {
    return { verified: true, skipped: true, reason: "no raw samples to cross-check" };
  }
  const analysisWin = model.analysis_window_unix
    ? [model.analysis_window_unix[0] - model.t0_unix, model.analysis_window_unix[1] - model.t0_unix]
    : null;
  const js = integrateRun(input.samples, input.events, {
    idleThresholdPct: summary.idle_gpu_threshold_pct,
    samplerIntervalSeconds: input.samplerIntervalSeconds,
    wallSeconds: summary.wall_seconds,
    executionSpanRelS: input.executionSpanRelS,
    cpuSampleRelS: input.cpuSampleRelS,
    legacyCoverageFraction: input.legacyCoverageFraction,
    names: input.names,
    supportsAllocationConclusions: model.supports_allocation_conclusions !== false,
    totalsEvidence: (model.totals_evidence || {}).gpu_energy,
    unobservedTailSeconds: summary.unobserved_tail_seconds,
    window: analysisWin
  });
  const diffs = [];
  const show = (v, digits) => v == null ? "none" : v.toFixed(digits);
  // One unit of the last digit the summary rounds to.
  const check = (label, rust, mine, digits) => {
    if (rust == null && mine == null) return;
    if (rust == null || mine == null || Math.abs(rust - mine) > 1.01 * Math.pow(10, -digits)) {
      diffs.push(label + ": Rust=" + show(rust, digits) + " JS=" + show(mine, digits));
    }
  };
  check("energy Wh", summary.gpu_energy_wh, js.gpu_energy_wh, 4);
  check("mean power W", summary.gpu_power_mean_w, js.gpu_power_mean_w, 2);
  check("idle GPU s", summary.idle_gpu_seconds, js.idle_gpu_seconds, 2);
  const rustUtil = summary.gpu_util_pct || {};
  const jsUtil = js.gpu_util_pct || {};
  check("GPU mean %", rustUtil.mean, jsUtil.mean, 2);
  check("GPU p95 %", rustUtil.p95, jsUtil.p95, 2);
  check("GPU peak %", rustUtil.max, jsUtil.max, 2);
  const uptimeChecked = js.observed_seconds != null;
  if (uptimeChecked) {
    check("observed s", summary.observed_seconds, js.observed_seconds, 2);
    check("not observed s", summary.uncovered_seconds, js.uncovered_seconds, 2);
    check("telemetry uptime", summary.coverage_ratio, js.coverage_ratio, 9);
  }
  if (summary.allocation_evidence != null && summary.allocation_evidence !== js.allocation_evidence) {
    diffs.push("allocation evidence: Rust=" + summary.allocation_evidence + " JS=" + (js.allocation_evidence || "none"));
  }
  return {
    verified: diffs.length === 0,
    skipped: false,
    uptimeChecked,
    js,
    jsWh: js.gpu_energy_wh,
    jsIdle: js.idle_gpu_seconds,
    jsCov: js.coverage_ratio,
    diffs
  };
}

// Where the time span [start, end] sits inside the visible window [lo, hi],
// in percent of the window width; null when none of it is visible. A span of
// no length (a marker) is visible on both edges of the window.
function spanInWindow(start, end, lo, hi) {
  const width = hi - lo;
  if (!(width > 0) || !(end >= start)) return null;
  const a = Math.max(start, lo), b = Math.min(end, hi);
  if (b < a || (b === a && end > start)) return null;
  return { left: ((a - lo) / width) * 100, width: ((b - a) / width) * 100, cutStart: start < lo, cutEnd: end > hi };
}

// ---- Multi-run comparison: what one selection of runs shows ----
//
// `analyzeComparison` is the page's copy of the Rust
// `report::comparison::analyze_selection`, and `alignOverlay` of
// `build_phase_aligned_overlay`: the same rules, the same order of operations
// and the same rounding. `tests/report_comparison.rs` runs both sides on the
// same runs and requires equal results; change the two together.

// t(0.975, df) for df = 1..30 (`comparison::STUDENT_T_975_TABLE`).
const STUDENT_T_975_TABLE = [
  12.706205, 4.302653, 3.182446, 2.776445, 2.570582, 2.446912, 2.364624, 2.306004, 2.262157, 2.228139,
  2.200985, 2.178813, 2.160369, 2.144787, 2.131450, 2.119905, 2.109816, 2.100922, 2.093024, 2.085963,
  2.079614, 2.073873, 2.068658, 2.063899, 2.059539, 2.055529, 2.051831, 2.048407, 2.045230, 2.042272
];

// Two-sided 95 % Student's-t critical value; beyond the table the
// Cornish-Fisher expansion around z = 1.959963984540054.
function studentT975(df) {
  if (!(df > 0)) return NaN;
  if (df <= STUDENT_T_975_TABLE.length) return STUDENT_T_975_TABLE[df - 1];
  const z = 1.959963984540054;
  const z2 = z * z;
  const z3 = z2 * z;
  const z5 = z2 * z2 * z;
  const g1 = (z3 + z) / 4;
  const g2 = (5 * z5 + 16 * z3 + 3 * z) / 96;
  return z + g1 / df + g2 / (df * df);
}

// `value` with `decimals` places, halves rounded away from zero.
function fixedText(value, decimals) {
  const scale = Math.pow(10, decimals);
  const rounded = roundAway(value * scale) / scale;
  return (rounded === 0 ? 0 : rounded).toFixed(decimals);
}

function isZeroText(text) {
  return /^[0.]*$/.test(text);
}

// `fixedText` with a typographic sign, and no sign for a value that rounds to zero.
function signedText(value, decimals) {
  const text = fixedText(Math.abs(value), decimals);
  if (isZeroText(text)) return text;
  return (value < 0 ? "−" : "+") + text;
}

function factorShortName(path) {
  const parts = String(path).split(".");
  return parts[parts.length - 1];
}

function joinAnd(items) {
  if (!items.length) return "";
  if (items.length === 1) return items[0];
  return items.slice(0, -1).join(", ") + " and " + items[items.length - 1];
}

function capitalizeFirst(text) {
  const chars = Array.from(text);
  return chars.length ? chars[0].toUpperCase() + chars.slice(1).join("") : "";
}

function minMax(values) {
  let lo = Infinity, hi = -Infinity;
  for (const v of values) {
    lo = Math.min(lo, v);
    hi = Math.max(hi, v);
  }
  return [lo, hi];
}

// Mean and sample variance (n − 1; zero for a single value).
function meanAndVariance(values) {
  const n = values.length;
  let sum = 0;
  for (const v of values) sum += v;
  const mean = sum / n;
  if (n < 2) return [mean, 0];
  let squares = 0;
  for (const v of values) squares += (v - mean) * (v - mean);
  return [mean, squares / (n - 1)];
}

// [differs among counted runs, differs only through runs left out]; a missing
// value counts as its own value.
function rowDifference(values, selection) {
  const distinct = keep => {
    const seen = new Set();
    values.forEach((v, idx) => {
      if (keep(idx)) seen.add(v == null ? null : v);
    });
    return seen.size;
  };
  const amongIncluded = distinct(idx => selection[idx] === true) >= 2;
  const amongAll = distinct(() => true) >= 2;
  return [amongIncluded, !amongIncluded && amongAll];
}

function shortValue(value) {
  if (value == null) return ND;
  const chars = Array.from(value);
  return chars.length > 40 ? chars.slice(0, 39).join("") + "…" : value;
}

// `88003 = H100 · others = A100` when one value is shared by most counted
// runs, else `88001 = a · 88002 = b`.
function summarizeIncludedValues(values, runs, selection) {
  const byValue = new Map();
  const firstSeen = [];
  runs.forEach((r, idx) => {
    if (idx >= values.length || !selection[idx]) return;
    const key = values[idx] == null ? null : values[idx];
    if (!byValue.has(key)) {
      byValue.set(key, []);
      firstSeen.push(key);
    }
    byValue.get(key).push(r.job_id);
  });
  let best = -1;
  firstSeen.forEach((key, i) => {
    if (best < 0 || byValue.get(key).length > byValue.get(firstSeen[best]).length) best = i;
  });
  const hasMajority = best >= 0 && byValue.get(firstSeen[best]).length >= 2;
  const parts = [];
  firstSeen.forEach((key, i) => {
    if (hasMajority && i === best) return;
    parts.push(byValue.get(key).join(", ") + " = " + shortValue(key));
  });
  if (hasMajority) parts.push("others = " + shortValue(firstSeen[best]));
  return parts.join(" · ");
}

// Two texts in Unicode code-point order, the order Rust gives strings.
function compareCodePoints(a, b) {
  const x = Array.from(a), y = Array.from(b);
  for (let i = 0; i < Math.min(x.length, y.length); i++) {
    const d = x[i].codePointAt(0) - y[i].codePointAt(0);
    if (d) return d < 0 ? -1 : 1;
  }
  return x.length === y.length ? 0 : (x.length < y.length ? -1 : 1);
}

// Levels in reading order, as `sort_factor_levels` puts them: by value when
// every level is a plain decimal number, otherwise by text.
function sortFactorLevels(levels) {
  const plain = /^-?(?:\d+\.?\d*|\.\d+)$/;
  const numeric = levels.every(l => plain.test(l));
  return levels.slice().sort((a, b) => {
    if (numeric) {
      const d = Number(a) - Number(b);
      if (d) return d < 0 ? -1 : 1;
    }
    return compareCodePoints(a, b);
  });
}

// Counted runs grouped by primary-factor level, levels in reading order.
// The reference (baseline) is the first level with a counted run and the
// other levels with counted runs follow in that order, so neither the order
// of the job list nor run counts decide it.
function factorGroups(runs, selection) {
  const seen = [];
  for (const r of runs) {
    if (r.factor_value != null && seen.indexOf(r.factor_value) < 0) seen.push(r.factor_value);
  }
  const levels = sortFactorLevels(seen);
  const included = levels.map(() => []);
  const includedIdx = levels.map(() => []);
  runs.forEach((r, idx) => {
    if (r.factor_value == null || !selection[idx]) return;
    const pos = levels.indexOf(r.factor_value);
    included[pos].push(r);
    includedIdx[pos].push(idx);
  });
  let baseline = null;
  const treatments = [];
  for (let pos = 0; pos < levels.length; pos++) {
    if (!included[pos].length) continue;
    if (baseline == null) baseline = pos; else treatments.push(pos);
  }
  return { levels, included, includedIdx, baseline, treatments };
}

// Whether the value mix of a row differs between two contributor index sets.
function rowMixDiffersForIndices(values, idxA, idxB) {
  const nA = idxA.length, nB = idxB.length;
  if (!nA || !nB) return false;
  const mix = indices => {
    const counts = new Map();
    for (const idx of indices) {
      const v = values[idx] == null ? null : values[idx];
      counts.set(v, (counts.get(v) || 0) + 1);
    }
    return counts;
  };
  const mixA = mix(idxA), mixB = mix(idxB);
  for (const key of new Set(Array.from(mixA.keys()).concat(Array.from(mixB.keys())))) {
    if ((mixA.get(key) || 0) * nB !== (mixB.get(key) || 0) * nA) return true;
  }
  return false;
}

// Whether the value mix of a row differs between the counted runs of two levels.
function rowMixDiffers(groups, values, a, b) {
  return rowMixDiffersForIndices(values, groups.includedIdx[a], groups.includedIdx[b]);
}

function rowMixDiffersBetweenAnyLevels(groups, values) {
  const populated = [];
  groups.levels.forEach((_, pos) => {
    if (groups.included[pos].length) populated.push(pos);
  });
  for (let i = 0; i < populated.length; i++) {
    for (let j = i + 1; j < populated.length; j++) {
      if (rowMixDiffers(groups, values, populated[i], populated[j])) return true;
    }
  }
  return false;
}

function metricContributorIndices(groups, runs, levelPos, metric) {
  return groups.includedIdx[levelPos].filter(idx => {
    const r = runs[idx];
    return r != null && r[metric] != null && isFinite(r[metric]);
  });
}

function rowConfoundsPair(row, baseIdx, treatIdx, runs, tol) {
  if (!rowMixDiffersForIndices(row.values, baseIdx, treatIdx)) return false;
  if (row.section === "evidence") {
    const pairEv = baseIdx.concat(treatIdx).map(idx => (runs[idx] && runs[idx].evidence) || {});
    return !measurementWithinTolerance(row.path, pairEv, tol);
  }
  return true;
}

function uptimeComparableReason(contributors, tol) {
  if (contributors.length < 2) return null;
  const ratios = contributors.map(r => r.coverage_ratio).filter(c => c != null);
  if (ratios.length < contributors.length) {
    return "not comparable (telemetry uptime unknown for at least one run)";
  }
  const range = minMax(ratios);
  if (!uptimeSpreadWithinTolerance(range[0], range[1], tol)) {
    return "not comparable (telemetry uptime differs: " + fixedText(formatUptimePctFloor(range[0] * 100, 0), 1) + " … " + fixedText(formatUptimePctFloor(range[1] * 100, 0), 1) + " %)";
  }
  return null;
}

// Match Rust's allowance for floating-point subtraction at the boundary.
function uptimeSpreadWithinTolerance(low, high, tol) {
  return high - low <= tol.telemetry_uptime_spread + Number.EPSILON;
}

// Whether the time a collector missed part of the allocation is at most the
// tolerated share of the wall time.
function degradedTimeWithinTolerance(run, collector, tol) {
  const ticks = collector.degraded_ticks;
  if (ticks == null || ticks === 0) return !collector.degraded;
  const dt = run.sampler_interval_seconds, wall = run.wall_seconds;
  return dt != null && wall != null && ticks * dt * 100 <= tol.degraded_time_wall_percent * wall;
}

// Whether the measurement-quality fact `path` differs between `runs` (the
// typed evidence of the counted runs) only within the tolerances. A fact the
// records do not hold, a field without a rule and the collector scope are
// never within tolerance.
function measurementWithinTolerance(path, runs, tol) {
  if (path === "coverage_ratio") {
    if (runs.some(r => r.telemetry_uptime_ratio == null)) return false;
    if (!runs.length) return true;
    const range = minMax(runs.map(r => r.telemetry_uptime_ratio));
    return uptimeSpreadWithinTolerance(range[0], range[1], tol);
  }
  if (path === "unobserved_tail_s") {
    return runs.every(r => {
      const tail = r.unobserved_tail_seconds;
      if (tail == null) return false;
      return tail === 0
        || (r.sampler_interval_seconds != null && tail <= tol.unobserved_tail_intervals * r.sampler_interval_seconds)
        || (r.wall_seconds != null && tail * 100 <= tol.unobserved_tail_wall_percent * r.wall_seconds);
    });
  }
  if (path === "skipped_jsonl_lines") {
    return runs.every(r => {
      const skipped = r.skipped_jsonl_lines;
      if (skipped == null) return false;
      return skipped === 0
        || (r.parsed_jsonl_lines != null && skipped * 1000 <= tol.skipped_lines_per_mille * r.parsed_jsonl_lines);
    });
  }
  const dot = path.indexOf(".");
  if (dot < 0) return false;
  const collector = path.slice(0, dot), field = path.slice(dot + 1);
  let check;
  if (field === "degraded" || field === "degraded_ticks") {
    check = (run, c) => degradedTimeWithinTolerance(run, c, tol);
  } else if (field === "supports_allocation_conclusions") {
    check = (run, c) => degradedTimeWithinTolerance(run, c, tol)
      && c.observed_nodes >= c.expected_nodes
      && (c.scope === "allocation" || (c.expected_nodes <= 1 && c.scope !== "batch_node"));
  } else if (field === "nodes") {
    check = (run, c) => c.observed_nodes >= c.expected_nodes;
  } else {
    return false;
  }
  return runs.every(run => {
    const c = (run.collectors || []).find(x => x.collector === collector);
    return c != null && check(run, c);
  });
}

// [role, note] of a matrix row whatever the selection is; null for a
// measurement-quality row, whose role depends on the counted runs.
function fixedRowRole(row, selectedFactor) {
  if (selectedFactor != null && selectedFactor === row.path) return ["primary_factor", "primary factor"];
  const path = row.path;
  switch (row.section) {
    case "evidence":
      return null;
    case "metrics":
    case "phases":
      return ["metric_outcome", null];
    case "outcome":
      return (path === "submitted_at" || path === "job_id")
        ? ["expected_variation", "expected run variation"]
        : ["uncontrolled_confounder", "outcome state differs across runs"];
    case "provenance":
      return (path.endsWith("submitted_script_sha256") || path.endsWith("effective_config_sha256"))
        ? ["expected_variation", "reflects spec/job differences"]
        : ["uncontrolled_confounder", "uncontrolled provenance difference"];
    case "host":
      return (path.indexOf("nodelist") >= 0 || path === "hostname" || path === "nodes")
        ? ["expected_variation", "expected nodelist variation"]
        : ["uncontrolled_confounder", "uncontrolled hardware/software confounder"];
    default:
      return ["uncontrolled_confounder", "unselected differing config/resource field"];
  }
}

// Whether any of `runs` states this metric as a lower bound.
function anyLowerBound(spec, runs) {
  return spec.evidence_field != null
    && runs.some(r => r[spec.metric] != null && r[spec.evidence_field] === "lower_bound");
}

// Treatment-versus-baseline difference of one metric: a Welch 95 % interval
// when both levels have enough runs, the range of pairwise differences
// below that, nothing for a single pair.
function metricContrast(spec, baseLevel, base, treatLevel, treat, confounded, tol) {
  if (!base.length || !treat.length) return null;
  const nBase = base.length, nTreat = treat.length;
  const statsBase = meanAndVariance(base), statsTreat = meanAndVariance(treat);
  const meanBase = statsBase[0], varBase = statsBase[1];
  const meanTreat = statsTreat[0], varTreat = statsTreat[1];
  const diff = meanTreat - meanBase;
  const need = tol.min_runs_per_level_for_ci;
  let kind, low = null, high = null;
  if (nBase >= need && nTreat >= need) {
    kind = "welch_ci95";
    const seBase = varBase / nBase;
    const seTreat = varTreat / nTreat;
    const se2 = seBase + seTreat;
    if (se2 > 0) {
      // Welch–Satterthwaite degrees of freedom, floored for the t table.
      const df = (se2 * se2) / ((seTreat * seTreat) / (nTreat - 1) + (seBase * seBase) / (nBase - 1));
      const half = studentT975(Math.max(1, Math.floor(df) || 0)) * Math.sqrt(se2);
      low = diff - half;
      high = diff + half;
    } else {
      low = diff;
      high = diff;
    }
  } else if (nBase === 1 && nTreat === 1) {
    kind = "single_pair";
  } else {
    kind = "pairwise_range";
    const rangeBase = minMax(base), rangeTreat = minMax(treat);
    low = rangeTreat[0] - rangeBase[1];
    high = rangeTreat[1] - rangeBase[0];
  }
  let hedgesG = null;
  if (nBase >= 2 && nTreat >= 2) {
    const df = nBase + nTreat - 2;
    const pooled = ((nBase - 1) * varBase + (nTreat - 1) * varTreat) / df;
    if (pooled > 0) hedgesG = (1 - 3 / (4 * df - 1)) * diff / Math.sqrt(pooled);
  }
  const asPct = bound => (bound == null || meanBase === 0) ? null : round4(bound / Math.abs(meanBase) * 100);
  return {
    metric: spec.metric,
    label: spec.label,
    prose_label: spec.prose_label,
    unit: spec.unit,
    baseline_level: baseLevel,
    treatment_level: treatLevel,
    n_base: nBase,
    n_treat: nTreat,
    mean_base: round4(meanBase),
    mean_treat: round4(meanTreat),
    delta_pct: meanBase !== 0 ? round4(diff / Math.abs(meanBase) * 100) : null,
    speedup_x: (spec.duration && meanBase > 0 && meanTreat > 0) ? round4(meanBase / meanTreat) : null,
    interval_kind: kind,
    interval_low: low == null ? null : round4(low),
    interval_high: high == null ? null : round4(high),
    interval_low_pct: asPct(low),
    interval_high_pct: asPct(high),
    runs_to_add_base: Math.max(0, need - nBase),
    runs_to_add_treat: Math.max(0, need - nTreat),
    hedges_g: hedgesG == null ? null : round4(hedgesG),
    lower_bound: false,
    base_lower_bound: false,
    treat_lower_bound: false,
    confounded: confounded
  };
}

// Contrasts of every treatment level against the baseline level.
function buildContrasts(specs, runs, groups, confounderRows, tol) {
  if (groups.baseline == null) return [];
  const baseline = groups.baseline;
  const out = [];
  for (const treatment of groups.treatments) {
    for (const spec of specs) {
      const baseIdx = metricContributorIndices(groups, runs, baseline, spec.metric);
      const treatIdx = metricContributorIndices(groups, runs, treatment, spec.metric);
      if (!baseIdx.length || !treatIdx.length) continue;
      const baseRuns = baseIdx.map(idx => runs[idx]);
      const treatRuns = treatIdx.map(idx => runs[idx]);
      if (spec.uptime_sensitive) {
        const combined = baseRuns.concat(treatRuns);
        if (uptimeComparableReason(baseRuns, tol) != null
          || uptimeComparableReason(treatRuns, tol) != null
          || uptimeComparableReason(combined, tol) != null) {
          continue;
        }
      }
      const baseVals = baseRuns.map(r => r[spec.metric]);
      const treatVals = treatRuns.map(r => r[spec.metric]);
      const confounded = confounderRows.some(row => rowConfoundsPair(row, baseIdx, treatIdx, runs, tol));
      const contrast = metricContrast(spec, groups.levels[baseline], baseVals, groups.levels[treatment], treatVals, confounded, tol);
      if (!contrast) continue;
      const baseLb = anyLowerBound(spec, baseRuns);
      const treatLb = anyLowerBound(spec, treatRuns);
      contrast.base_lower_bound = baseLb;
      contrast.treat_lower_bound = treatLb;
      contrast.lower_bound = baseLb || treatLb;
      out.push(contrast);
    }
  }
  return out;
}

// `3 runs per level`, or `2 vs 3 runs` (treatment first).
function runsPhrase(c) {
  if (c.n_treat === c.n_base) return c.n_base + " run" + (c.n_base === 1 ? "" : "s") + " per level";
  return c.n_treat + " vs " + c.n_base + " runs";
}

// `95 % CI −28.1 … −23.7 %` or `range −31.2 … −24.4 %`, in percent of the
// baseline mean (percentage points for a metric that is itself a percentage,
// metric units when the baseline mean is zero); null for a single pair.
function intervalPhrase(c) {
  const lead = c.interval_kind === "welch_ci95" ? "95 % CI" : (c.interval_kind === "pairwise_range" ? "range" : null);
  if (lead == null || c.interval_low == null || c.interval_high == null) return null;
  let b;
  if (c.unit === "%") {
    b = [signedText(c.interval_low, 1), signedText(c.interval_high, 1), "pp"];
  } else if (c.interval_low_pct != null && c.interval_high_pct != null) {
    b = [signedText(c.interval_low_pct, 1), signedText(c.interval_high_pct, 1), "%"];
  } else {
    b = [signedText(c.interval_low, 2), signedText(c.interval_high, 2), c.unit];
  }
  // Bounds that read the same say that the runs did not vary.
  if (b[0] === b[1]) return lead + " " + b[0] + " " + b[2] + " with no spread between runs";
  return lead + " " + b[0] + " … " + b[1] + " " + b[2];
}

// The runs a contrast lacks for a Welch 95 % interval, such as
// `1 TP_SIZE=2 run`; null when both levels have enough.
function runsToAdd(c, factor) {
  const need = (count, level) => count > 0 ? (count + " " + factor + "=" + level + " run" + (count === 1 ? "" : "s")) : null;
  const parts = [need(c.runs_to_add_base, c.baseline_level), need(c.runs_to_add_treat, c.treatment_level)].filter(p => p != null);
  return parts.length ? joinAnd(parts) : null;
}

// [size, direction] of a contrast for a sentence; the direction (−1, 0, 1)
// follows the digits shown.
function differenceSize(c) {
  const diff = c.mean_treat - c.mean_base;
  let value, decimals, unit;
  if (c.unit === "%") {
    value = diff; decimals = 1; unit = "percentage points";
  } else if (c.delta_pct != null) {
    value = c.delta_pct; decimals = 1; unit = "%";
  } else {
    value = diff; decimals = 2; unit = c.unit;
  }
  const shown = fixedText(Math.abs(value), decimals);
  const direction = isZeroText(shown) ? 0 : (value < 0 ? -1 : 1);
  return [shown + " " + unit, direction];
}

function observedDifference(c, factor) {
  const size = differenceSize(c);
  const treat = factor + "=" + c.treatment_level, base = factor + "=" + c.baseline_level;
  const subject = c.lower_bound ? ("Observed " + c.prose_label) : c.label;
  if (size[1] === 0) return subject + " is the same with " + treat + " and " + base;
  return subject + " is " + size[0] + " " + (size[1] < 0 ? "lower" : "higher") + " with " + treat + " than with " + base;
}

function certaintyParenthesis(c) {
  const interval = intervalPhrase(c);
  return interval == null ? "" : " (" + interval + "; " + runsPhrase(c) + ")";
}

// Whether the Welch 95 % interval of a contrast excludes zero.
function excludesZero(c) {
  return c.interval_kind === "welch_ci95"
    && ((c.interval_low != null && c.interval_low > 0) || (c.interval_high != null && c.interval_high < 0));
}

// `Wall time: 52.00 → 48.00 s (−7.7 %), 95 % CI −6.10 … −1.90 s`.
function describeContrast(c) {
  const percentage = c.unit === "%";
  const delta = percentage
    ? " (" + signedText(c.mean_treat - c.mean_base, 1) + " pp)"
    : (c.delta_pct != null ? " (" + signedText(c.delta_pct, 1) + " %)" : "");
  const boundUnit = percentage ? "pp" : c.unit;
  let interval = ", single pair";
  if (c.interval_low != null && c.interval_high != null) {
    const bounds = signedText(c.interval_low, 2) + " … " + signedText(c.interval_high, 2) + " " + boundUnit;
    if (c.interval_kind === "welch_ci95") interval = ", 95 % CI " + bounds;
    else if (c.interval_kind === "pairwise_range") interval = ", range " + bounds;
  }
  const hasPerLevel = c.base_lower_bound || c.treat_lower_bound;
  const baseBound = hasPerLevel ? (c.base_lower_bound ? "≥ " : "") : (c.lower_bound ? "≥ " : "");
  const treatBound = hasPerLevel ? (c.treat_lower_bound ? "≥ " : "") : (c.lower_bound ? "≥ " : "");
  return c.label + ": " + baseBound + fixedText(c.mean_base, 2) + " → " + treatBound + fixedText(c.mean_treat, 2) + " " + c.unit + delta + interval;
}

// How many confounders the verdict sentence names; its reasons list all.
const NAMED_CONFOUNDERS = 2;

// Reading order of confounder sections, as `confounder_rank` gives it.
function confounderRank(section) {
  const order = ["host", "resources", "config", "provenance", "evidence", "outcome"];
  const at = order.indexOf(section);
  return at < 0 ? order.length : at;
}

// Confounders in reading order; equal sections keep their order.
function sortConfounders(list) {
  return list.map((c, i) => [c, i])
    .sort((a, b) => (confounderRank(a[0].section) - confounderRank(b[0].section)) || (a[1] - b[1]))
    .map(p => p[0]);
}

// The verdict of one selection. A difference is called significant only when
// the Welch 95 % interval of a verdict metric excludes zero and no other
// setting differs between the two levels; with too few runs in a level the
// sentence states the observed range and what to add.
function buildVerdict(model, runs, selection, groups, contrasts, confounders, confounderRows, tol) {
  const total = runs.length;
  const included = selection.filter(Boolean).length;
  const verdict = (id, status, headline, detail, reasons) => ({ id, status, headline, detail, reasons });
  const exclusionReasons = [];
  runs.forEach((r, idx) => {
    if (selection[idx]) return;
    const reasons = r.exclusion_reasons || [];
    exclusionReasons.push(r.job_id + ": " + (reasons.length ? reasons.join("; ") : "left out of this selection"));
  });
  if (included < 2) {
    return verdict("too_few_runs", "inconclusive",
      "Too few runs to compare: " + included + " of " + total + " " + (included === 1 ? "is" : "are") + " counted, and at least two are needed.",
      "", exclusionReasons);
  }
  if (model.selected_factor == null) {
    const candidates = model.candidate_factors || [];
    const rejected = model.rejected_factor || null;
    const listed = candidates.length <= 3 ? joinAnd(candidates)
      : candidates.slice(0, 3).join(", ") + " and " + (candidates.length - 3) + " more";
    let detail;
    if (candidates.length === 0) detail = "No config or resource setting differs across the runs.";
    else if (candidates.length === 1) detail = "The one setting that differs is " + candidates[0] + ".";
    else if (rejected) detail = "The " + candidates.length + " settings that differ are " + listed + ".";
    else detail = candidates.length + " config/resource settings differ (" + listed + "); choose one with --factor to compare its levels.";
    return verdict("no_factor", "inconclusive",
      rejected
        ? "The runs are described but not compared: --factor " + rejected.path + " " + rejected.reason + "."
        : "No primary factor is selected, so the runs are described but not compared.",
      detail, []);
  }
  const factor = factorShortName(model.selected_factor);
  if (groups.included.filter(level => level.length).length < 2) {
    return verdict("single_level", "inconclusive",
      "Every counted run uses the same " + factor + ", so there is nothing to compare.", "", exclusionReasons);
  }
  const verdictMetrics = model.verdict_metrics || [];
  const primary = contrasts.filter(c => verdictMetrics.indexOf(c.metric) >= 0);
  if (!primary.length) {
    return verdict("no_metrics", "inconclusive",
      "Wall time, GPU energy and GPU utilization are missing for at least one " + factor + " level, so the levels cannot be compared.",
      "", []);
  }
  // One pair of levels decides the sentence: the first treatment level
  // against the baseline.
  const first = primary[0];
  const pair = primary.filter(c => c.treatment_level === first.treatment_level);
  const evidenceLines = pair.map(describeContrast);
  const needed = runsToAdd(first, factor);

  if (first.confounded) {
    const basePos = groups.levels.indexOf(first.baseline_level);
    const treatPos = groups.levels.indexOf(first.treatment_level);
    const pairPaths = new Set();
    if (basePos >= 0 && treatPos >= 0) {
      const baseIdx = metricContributorIndices(groups, runs, basePos, first.metric);
      const treatIdx = metricContributorIndices(groups, runs, treatPos, first.metric);
      for (const row of (confounderRows || [])) {
        if (rowConfoundsPair(row, baseIdx, treatIdx, runs, tol)) pairPaths.add(row.path);
      }
    }
    const between = sortConfounders(confounders.filter(c => pairPaths.has(c.path)));
    // A plain label reads with an article; a raw path does not.
    const shown = between.slice(0, NAMED_CONFOUNDERS);
    const named = shown.map(c => c.plain_label === c.path ? c.plain_label : "the " + c.plain_label);
    const plain = shown.map(c => c.plain_label);
    const unnamed = between.length - shown.length;
    const others = unnamed + " other recorded field" + (unnamed === 1 ? "" : "s");
    const namedText = unnamed === 0 ? joinAnd(named) : named.join(", ") + " and " + others;
    const plainText = unnamed === 0 ? joinAnd(plain) : plain.join(", ") + " and the " + others + " listed";
    const scope = first.interval_kind === "single_pair" ? "in this one pair of runs" : "in these runs";
    let detail = "To attribute it, compare runs that share the same " + plainText + ".";
    if (needed != null) detail += " For a 95 % CI, also add " + needed + ".";
    return verdict("confounded", "confounded",
      observedDifference(first, factor) + " " + scope + certaintyParenthesis(first) + ", but " + namedText
        + " also differ" + (between.length === 1 ? "s" : "") + " between the two groups, so the "
        + (differenceSize(first)[1] === 0 ? "result" : "difference") + " cannot be attributed to " + factor + " alone.",
      detail,
      between.map(c => c.plain_label + ": " + c.values_summary));
  }

  const significant = pair.filter(c => !c.confounded && excludesZero(c));
  if (significant.length) {
    const lead = significant[0];
    const size = differenceSize(lead);
    const actualDir = size[1] !== 0 ? size[1] : (lead.mean_treat < lead.mean_base ? -1 : 1);
    const shownSize = size[1] === 0
      ? (lead.unit === "%" ? "< 0.1 percentage points" : (lead.delta_pct != null ? "< 0.1 %" : ("< 0.01 " + lead.unit)))
      : size[0];
    const others = significant.slice(1).map(c => c.lower_bound ? ("observed " + c.prose_label + " (lower-bound telemetry)") : c.prose_label);
    const ciUnclear = pair.filter(c => !c.confounded && !excludesZero(c) && c.interval_kind === "welch_ci95").map(c => c.prose_label);
    const underpowered = pair.filter(c => !c.confounded && c.interval_kind !== "welch_ci95").map(c => c.prose_label);
    const confoundedOthers = pair.filter(c => c.confounded).map(c => c.prose_label);
    const parts = [];
    const leadIn = items => parts.length ? joinAnd(items) : capitalizeFirst(joinAnd(items));
    if (others.length) parts.push(capitalizeFirst(joinAnd(others)) + " also differ" + (others.length === 1 ? "s" : ""));
    if (ciUnclear.length) {
      parts.push(leadIn(ciUnclear)
        + " show" + (ciUnclear.length === 1 ? "s" : "") + " no clear difference ("
        + (ciUnclear.length === 1 ? "its" : "their") + " 95 % CI includes zero)");
    }
    if (underpowered.length) {
      parts.push(leadIn(underpowered) + " ha" + (underpowered.length === 1 ? "s" : "ve") + " too few runs for a 95 % CI");
    }
    if (confoundedOthers.length) {
      parts.push(leadIn(confoundedOthers) + " " + (confoundedOthers.length === 1 ? "is" : "are") + " confounded by another differing setting");
    }
    const headline = lead.lower_bound
      ? ("Observed " + lead.prose_label + " is " + shownSize + " " + (actualDir < 0 ? "lower" : "higher")
        + " with " + factor + "=" + lead.treatment_level + " than with " + factor + "=" + lead.baseline_level
        + certaintyParenthesis(lead) + "; lower-bound telemetry, so total " + lead.prose_label + " cannot be ordered.")
      : (factor + "=" + lead.treatment_level + " " + (actualDir < 0 ? "lowers" : "raises") + " " + lead.prose_label
        + " by " + shownSize + " compared with " + factor + "=" + lead.baseline_level + certaintyParenthesis(lead) + ".");
    return verdict("significant", "significant",
      headline,
      parts.length ? parts.join("; ") + "." : "The 95 % Welch interval of the difference excludes zero.",
      evidenceLines);
  }
  const ciMetrics = pair.filter(c => !c.confounded && c.interval_kind === "welch_ci95");
  if (first.interval_kind === "welch_ci95" && ciMetrics.length) {
    const labels = ciMetrics.map(c => c.prose_label);
    const underpowered = pair.filter(c => !c.confounded && c.interval_kind !== "welch_ci95");
    const confoundedOthers = pair.filter(c => c.confounded).map(c => c.prose_label);
    const parts = [];
    if (underpowered.length) {
      const names = underpowered.map(c => c.prose_label);
      const add = runsToAdd(underpowered[0], factor);
      parts.push(capitalizeFirst(joinAnd(names)) + " ha" + (names.length === 1 ? "s" : "ve")
        + " too few runs for a 95 % CI" + (add != null ? (": add " + add) : ""));
    }
    if (confoundedOthers.length) {
      parts.push((parts.length ? joinAnd(confoundedOthers) : capitalizeFirst(joinAnd(confoundedOthers)))
        + " " + (confoundedOthers.length === 1 ? "is" : "are") + " confounded by another differing setting");
    }
    return verdict("no_difference", "no_difference",
      "No clear difference between " + factor + "=" + first.treatment_level + " and " + factor + "=" + first.baseline_level
        + ": the 95 % Welch interval" + (labels.length === 1 ? "" : "s") + " for " + joinAnd(labels)
        + " include" + (labels.length === 1 ? "s" : "") + " zero (" + runsPhrase(first) + ").",
      parts.length ? parts.join("; ") + "." : "", evidenceLines);
  }
  if (first.interval_kind === "single_pair") {
    return verdict("single_pair", "inconclusive",
      observedDifference(first, factor) + " in this one pair of runs.",
      needed != null
        ? ("One run per level shows a difference, not how certain it is: add " + needed + " for a 95 % CI.")
        : "One run per level shows a difference, not how certain it is.",
      evidenceLines);
  }
  return verdict("range_only", "inconclusive",
    observedDifference(first, factor) + " in these runs" + certaintyParenthesis(first) + ".",
    needed != null ? ("Too few runs for a 95 % CI: add " + needed + ".") : "Too few runs for a 95 % CI.",
    evidenceLines);
}

// Summary of one metric over the counted runs of one group: a 95 %
// Student's-t interval from three runs on, the range for two, the value for
// one; an integrated total is not comparable between runs whose telemetry
// uptime differs beyond the tolerance or is unknown.
function computeMetricAggregate(spec, groupLabel, included, totalCount, tol) {
  const contributors = included.filter(r => r[spec.metric] != null && isFinite(r[spec.metric]));
  const k = contributors.length;
  const lowerBound = anyLowerBound(spec, contributors);
  const shape = parts => {
    const out = {
      metric: spec.metric,
      unit: spec.unit,
      group_label: groupLabel,
      included_count: k,
      total_count: totalCount,
      comparable: parts.comparable !== false
    };
    for (const key of ["not_comparable_reason", "mean", "std_dev", "ci95_half_width", "min", "max"]) {
      if (parts[key] != null) out[key] = parts[key];
    }
    out.summary_kind = parts.summary_kind || "individual_only";
    out.lower_bound = lowerBound;
    return out;
  };
  if (spec.uptime_sensitive) {
    const reason = uptimeComparableReason(contributors, tol);
    if (reason != null) {
      return shape({
        comparable: false,
        not_comparable_reason: reason,
        summary_kind: "not_comparable"
      });
    }
  }
  if (k === 0) return shape({});
  const numbers = contributors.map(r => r[spec.metric]);
  let sum = 0;
  for (const v of numbers) sum += v;
  const mean = sum / k;
  const range = minMax(numbers);
  const described = { mean: round2(mean), min: round2(range[0]), max: round2(range[1]) };
  if (k === 1) return shape(described);
  if (k < tol.min_runs_per_level_for_ci) {
    described.summary_kind = "range_only";
    return shape(described);
  }
  let squares = 0;
  for (const v of numbers) squares += (v - mean) * (v - mean);
  const stdDev = Math.sqrt(squares / (k - 1));
  described.std_dev = round4(stdDev);
  described.ci95_half_width = round4(studentT975(k - 1) * stdDev / Math.sqrt(k));
  described.summary_kind = "ci95";
  return shape(described);
}

// Aggregates of every compared metric over all counted runs and per factor level.
function buildAggregates(specs, runs, selection, tol) {
  const included = runs.filter((_, idx) => selection[idx]);
  const out = [];
  for (const spec of specs) out.push(computeMetricAggregate(spec, "all included runs", included, runs.length, tol));
  const groups = factorGroups(runs, selection);
  groups.levels.forEach((level, pos) => {
    const levelTotal = runs.filter(r => r.factor_value === level).length;
    for (const spec of specs) out.push(computeMetricAggregate(spec, "factor=" + level, groups.included[pos], levelTotal, tol));
  });
  return out;
}

// Everything the report states that depends on which runs are counted:
// `selection` holds one flag per entry of `model.run_inclusions`. With
// `treatment`, the verdict is about that level against the reference instead
// of the first level after it; every contrast is returned either way.
function analyzeComparison(model, selection, treatment) {
  const runs = model.run_inclusions || [];
  const tol = model.tolerances || {};
  const specs = model.metric_specs || [];
  const selected = runs.map((_, idx) => selection[idx] === true);
  const selectedFactor = model.selected_factor == null ? null : model.selected_factor;
  const countedEvidence = runs.filter((_, idx) => selected[idx]).map(r => r.evidence || {});
  const factorRows = (model.factor_rows || []).map(row => {
    let role = fixedRowRole(row, selectedFactor);
    if (!role) {
      role = measurementWithinTolerance(row.path, countedEvidence, tol)
        ? ["measurement_quality", "within measurement tolerance"]
        : ["uncontrolled_confounder", "measurement quality differs beyond tolerance"];
    }
    const difference = rowDifference(row.values, selected);
    return {
      section: row.section,
      path: row.path,
      label: row.label,
      values: row.values,
      role: role[0],
      note: role[1],
      differs_among_included: difference[0],
      differs_only_via_excluded: difference[1]
    };
  });
  const confounderRows = factorRows.filter(r => r.role === "uncontrolled_confounder" && r.differs_among_included);
  const groups = factorGroups(runs, selected);
  const confounders = confounderRows.map(row => ({
    section: row.section,
    path: row.path,
    plain_label: row.label,
    values_summary: summarizeIncludedValues(row.values, runs, selected),
    differs_between_groups: rowMixDiffersBetweenAnyLevels(groups, row.values)
  }));
  const contrasts = buildContrasts(specs, runs, groups, confounderRows, tol);
  return {
    factor_rows: factorRows,
    confounders: confounders,
    contrasts: contrasts,
    aggregates: buildAggregates(specs, runs, selected, tol),
    verdict: buildVerdict(model, runs, selected, groups,
      treatment == null ? contrasts : contrasts.filter(c => c.treatment_level === treatment),
      confounders, confounderRows, tol),
    confounder_count: confounderRows.length,
    identical_field_count: factorRows.filter(r => !r.differs_among_included && !r.differs_only_via_excluded).length,
    excluded_only_field_count: factorRows.filter(r => r.differs_only_via_excluded).length,
    measurement_tolerance_count: factorRows.filter(r => r.role === "measurement_quality" && r.differs_among_included).length
  };
}

// A value with its keys sorted and its absent (null) entries dropped, so two
// analyses compare whatever order their fields were written in.
function canonicalValue(value) {
  if (Array.isArray(value)) return value.map(canonicalValue);
  if (value && typeof value === "object") {
    const out = {};
    for (const key of Object.keys(value).sort()) {
      if (value[key] != null) out[key] = canonicalValue(value[key]);
    }
    return out;
  }
  return value;
}

// Names of the parts in which two analyses of the same selection differ.
function analysisDifferences(a, b) {
  const text = value => JSON.stringify(canonicalValue(value));
  const rowFlags = rows => (rows || []).map(r => [r.path, r.role, r.note, r.differs_among_included, r.differs_only_via_excluded]);
  const counts = x => [x.confounder_count, x.identical_field_count, x.excluded_only_field_count, x.measurement_tolerance_count];
  const parts = [
    ["verdict", x => x.verdict],
    ["contrasts", x => x.contrasts],
    ["confounders", x => x.confounders],
    ["aggregates", x => x.aggregates],
    ["matrix roles", x => rowFlags(x.factor_rows)],
    ["counts", counts]
  ];
  return parts.filter(part => text(part[1](a)) !== text(part[1](b))).map(part => part[0]);
}

// When the overlay's t = 0 falls for one run: the start of a main-track
// declared phase, the moment its last service reported ready, or the start of
// the job. Returns null when the run lacks the selected anchor.
function resolveAnchorUnix(run, anchor) {
  if (anchor === "job_start") return run.t0_unix;
  if (anchor.indexOf("phase:") === 0) {
    const name = anchor.slice(6);
    const band = (run.phase_bands || []).find(b => b.track === "main" && b.name === name);
    return band ? band.start_unix : null;
  }
  if (anchor === "all_services_ready") {
    // A run in which a service with a readiness probe never reported ready
    // has no such moment.
    let ready = null;
    for (const lane of (run.service_lanes || [])) {
      if (lane.readiness_probe === true && lane.ready_rel_s == null) return null;
      if (lane.ready_rel_s != null) ready = ready == null ? lane.ready_rel_s : Math.max(ready, lane.ready_rel_s);
    }
    return ready != null ? (run.t0_unix + Math.max(0, Math.trunc(ready))) : null;
  }
  return null;
}

// Element-wise mean of several traces, only where every trace has a value,
// as `mean_trace` computes it: "mean of 3 runs" is three runs wherever drawn.
function meanTrace(traces, len) {
  const out = [];
  for (let i = 0; i < len; i++) {
    let sum = 0, n = 0;
    for (const trace of traces) {
      const v = trace[i];
      if (v == null) { n = 0; break; }
      sum += v; n++;
    }
    out.push(n ? round2(sum / n) : null);
  }
  return out;
}

// Notes for runs whose traces of one metric are identical, whose lines would
// otherwise hide each other.
function overlapNotes(aligned) {
  const same = (a, b) => a.length === b.length && a.every((v, i) => v === b[i]);
  const notes = [];
  for (const metric of [["GPU %", "gpu_util_pct"], ["Power W", "gpu_power_w"], ["VRAM GiB", "vram_used_gib"]]) {
    const clusters = [];
    for (const run of aligned) {
      const trace = run[metric[1]];
      if (trace.filter(v => v != null).length < 2) continue;
      const found = clusters.find(c => same(c.trace, trace));
      if (found) found.ids.push(run.job_id);
      else clusters.push({ trace: trace, ids: [run.job_id] });
    }
    for (const cluster of clusters) {
      const ids = cluster.ids;
      if (ids.length < 2) continue;
      const listed = ids.length === 2 ? ids[0] + " and " + ids[1] : ids.slice(0, -1).join(", ") + ", and " + ids[ids.length - 1];
      notes.push("Runs " + listed + " have identical " + metric[0] + " traces; their lines overlap.");
    }
  }
  return notes;
}

// The overlay of every run's telemetry with t = 0 at `anchor`: runs lacking the
// anchor are excluded and listed in `missing_anchor_job_ids`. The grid spans
// the full duration (spreading beyond 4,000 intervals) while keeping nearest-
// sample gap tolerance tied to measurement cadence.
function alignOverlay(model, anchor, selection) {
  const runs = model.runs || [];
  const inclusions = model.run_inclusions || [];
  const base = model.overlay || {};
  const cadence = Math.max(1, base.sampler_interval_seconds || base.resample_interval_seconds || 5);
  const anchors = runs.map(r => resolveAnchorUnix(r, anchor));
  const missingAnchorJobIds = [];
  let maxSpan = 0;
  runs.forEach((r, idx) => {
    if (anchors[idx] == null) {
      missingAnchorJobIds.push(r.job_id);
    } else {
      maxSpan = Math.max(maxSpan, Math.max(0, r.t_end_unix - anchors[idx]));
    }
  });
  const gridStep = maxSpan > 4000 * cadence ? Math.ceil(maxSpan / 4000) : cadence;
  const steps = Math.floor(maxSpan / gridStep);
  const points = new Set([maxSpan]);
  for (let i = 0; i <= steps; i++) points.add(i * gridStep);
  // Keep breaks that a long run's regular grid would otherwise skip.
  runs.forEach((run, idx) => {
    if (anchors[idx] == null) return;
    const windows = run.coverage_windows || [];
    const windowStarts = windows.map(w => w.start_unix);
    let bestCov = 0;
    for (const w of windows) {
      if (w.observed_fraction > bestCov) bestCov = w.observed_fraction;
    }
    let inPartial = false;
    for (const t of run.ticks || []) {
      const gap = t.gpu_util_mean_pct == null && t.gpu_util_min_pct == null && t.gpu_util_max_pct == null
        && t.vram_used_mib == null && t.gpu_power_total_w == null && t.cpu_util_mean_pct == null;
      let partial;
      if (t.bucket) {
        partial = !!t.bucket.partial_coverage;
      } else {
        const w = windows[firstGreater(windowStarts, t.ts_unix) - 1];
        partial = !!(w && t.ts_unix <= w.end_unix && w.observed_fraction > 0 && w.observed_fraction < bestCov);
      }
      const rel = t.ts_unix - anchors[idx];
      if ((gap || (partial && !inPartial)) && rel >= 0 && rel <= maxSpan) points.add(rel);
      inPartial = partial;
    }
    let inOutage = false;
    for (const w of windows) {
      const missing = w.collector === "gpu" && w.observed_fraction <= 0;
      const rel = w.start_unix - anchors[idx];
      if (missing && !inOutage && rel >= 0 && rel <= maxSpan) points.add(rel);
      inOutage = missing;
    }
  });
  const grid = Array.from(points).sort((a, b) => a - b);
  const alignedEntries = [];
  runs.forEach((run, idx) => {
    const anchorUnix = anchors[idx];
    if (anchorUnix == null) return;
    // Rust supplies disjoint, ordered intervals. Measure distance from the
    // closest interval boundary, not the midpoint chosen for display.
    const ticks = run.ticks || [];
    const starts = ticks.map(t => t.bucket ? t.bucket.start_unix : t.ts_unix);
    const tolerance = run.interval_seconds || cadence;
    const windows = run.coverage_windows || [];
    const windowStarts = windows.map(w => w.start_unix);
    const nearest = target => {
      // Nothing is carried past the end of the run.
      if (target > run.t_end_unix) return null;
      const w = windows[firstGreater(windowStarts, target) - 1];
      if (w && w.collector === "gpu" && w.observed_fraction <= 0 && target < w.end_unix) return null;
      const after = firstGreater(starts, target);
      const before = ticks[after - 1];
      const end = before && (before.bucket ? before.bucket.end_unix : before.ts_unix);
      const dBefore = before ? Math.max(0, target - end) : Infinity;
      const dAfter = after < starts.length ? starts[after] - target : Infinity;
      if (Math.min(dBefore, dAfter) > tolerance) return null;
      return dBefore <= dAfter ? before : ticks[after];
    };
    const util = [], power = [], vram = [];
    for (const rel of grid) {
      const tick = nearest(anchorUnix + rel);
      util.push(tick && tick.gpu_util_mean_pct != null ? tick.gpu_util_mean_pct : null);
      power.push(tick && tick.gpu_power_total_w != null ? tick.gpu_power_total_w : null);
      vram.push(tick && tick.vram_used_mib != null ? round2(tick.vram_used_mib / 1024) : null);
    }
    const inc = inclusions[idx] || {};
    alignedEntries.push({
      origIdx: idx,
      aligned: {
        job_id: run.job_id,
        included_by_default: inc.included_by_default === true,
        factor_value: inc.factor_value == null ? null : inc.factor_value,
        anchor_unix: anchorUnix,
        gpu_util_pct: util,
        gpu_power_w: power,
        vram_used_gib: vram
      }
    });
  });
  const aligned = alignedEntries.map(e => e.aligned);
  const levels = base.factor_levels || [];
  const groupMeans = [];
  levels.forEach((level, seriesIndex) => {
    const members = alignedEntries
      .filter(e => selection[e.origIdx] === true && e.aligned.factor_value === level)
      .map(e => e.aligned);
    if (!members.length) return;
    groupMeans.push({
      factor_level: level,
      series_index: seriesIndex,
      gpu_util_pct: meanTrace(members.map(r => r.gpu_util_pct), grid.length),
      gpu_power_w: meanTrace(members.map(r => r.gpu_power_w), grid.length),
      vram_used_gib: meanTrace(members.map(r => r.vram_used_gib), grid.length)
    });
  });
  const result = {
    anchor_label: anchor,
    available_anchors: base.available_anchors || [],
    sampler_interval_seconds: cadence,
    resample_interval_seconds: gridStep,
    grid_rel_s: grid,
    factor_levels: levels,
    runs: aligned,
    group_means: groupMeans,
    overlap_notes: overlapNotes(aligned)
  };
  if (missingAnchorJobIds.length) result.missing_anchor_job_ids = missingAnchorJobIds;
  return result;
}

function shellQuote(s) {
  return "'" + String(s).replace(/'/g, "'\\''") + "'";
}

// `cmd` with the job list of its `--jobs` option replaced by `ids`; null
// when it has none.
function withJobs(cmd, ids) {
  const at = cmd.indexOf(" --jobs ");
  if (at < 0) return null;
  const start = at + 8;
  let end;
  if (cmd[start] === "'") {
    let i = start + 1;
    while (i < cmd.length) {
      if (cmd.startsWith("'\\''", i)) {
        i += 4;
      } else if (cmd.startsWith("'\"'\"'", i)) {
        i += 5;
      } else if (cmd[i] === "'") {
        end = i + 1;
        break;
      } else {
        i += 1;
      }
    }
    if (end == null) return null;
  } else {
    end = cmd.indexOf(" ", start);
    if (end < 0) end = cmd.length;
  }
  const list = ids.join(",");
  return cmd.slice(0, start) + (/^[A-Za-z0-9\/._:,-]+$/.test(list) ? list : shellQuote(list)) + cmd.slice(end);
}

// An annotation written by a tool or a model rather than by a person.
function isGeneratedAnnotation(rec) {
  return rec.provenance === "inferred"
    || rec.kind === "triage"
    || rec.kind === "draft_spec"
    || !!rec.model_id
    || (rec.tool_calls || []).length > 0;
}

if (typeof globalThis !== "undefined") {
  globalThis.__hpcVerifySingleRun = verifySingleRun;
  globalThis.__hpcIntegrateRun = integrateRun;
  globalThis.__hpcDecodeIntegratorInput = decodeIntegratorInput;
  globalThis.__hpcSpanInWindow = spanInWindow;
  globalThis.__hpcFormatGpuTime = fmtGpuTime;
  globalThis.__hpcAnalyzeComparison = analyzeComparison;
  globalThis.__hpcAlignOverlay = alignOverlay;
  globalThis.__hpcAnalysisDifferences = analysisDifferences;
  globalThis.__hpcStudentT975 = studentT975;
  globalThis.__hpcFormatDuration = fmtDur;
  globalThis.__hpcSummaryText = summaryText;
  globalThis.__hpcAxisScale = axisScale;
  globalThis.__hpcAnchorMissingReason = anchorMissingReason;
  globalThis.__hpcWithJobs = withJobs;
  globalThis.__hpcIsGeneratedAnnotation = isGeneratedAnnotation;
}
if (typeof document === "undefined") return;

const dataEl = document.getElementById("hpc-report-data");
if (!dataEl) return;
const payload = JSON.parse(dataEl.textContent || "{}");

const activeCharts = [];
function css(name) {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}
function isDarkActive() {
  const t = document.documentElement.getAttribute("data-theme");
  if (t === "dark") return true;
  if (t === "light") return false;
  return typeof window !== "undefined" && window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches;
}
function withAlpha(hex, a) {
  const h = (hex || "").replace("#", "");
  if (h.length === 6) {
    const r = parseInt(h.slice(0, 2), 16);
    const g = parseInt(h.slice(2, 4), 16);
    const b = parseInt(h.slice(4, 6), 16);
    if (!isNaN(r) && !isNaN(g) && !isNaN(b)) return "rgba(" + r + "," + g + "," + b + "," + a + ")";
  }
  return hex || "transparent";
}
function topFade(colorVar, lightAlpha, darkAlpha) {
  return (u) => {
    const h = u.bbox && u.bbox.height;
    if (!isFinite(h) || h <= 0) return "transparent";
    const col = css(colorVar) || "#007A59";
    const g = u.ctx.createLinearGradient(0, u.bbox.top, 0, u.bbox.top + h);
    g.addColorStop(0, withAlpha(col, isDarkActive() ? darkAlpha : lightAlpha));
    g.addColorStop(1, withAlpha(col, 0.0));
    return g;
  };
}
function fmtAxisVal(v, suffix) {
  if (v == null || !isFinite(v)) return "";
  const abs = Math.abs(v);
  let s;
  if (abs === 0) s = "0";
  else if (abs >= 100 || Math.abs(v - Math.round(v)) < 1e-6) s = String(Math.round(v));
  else s = v.toFixed(1);
  return suffix ? (s + suffix) : s;
}
function dprOf() {
  return (typeof window !== "undefined" && window.devicePixelRatio) || 1;
}
// Tick positions on whole clock steps (5 s, 30 s, 5 min, ...) instead of decimal steps.
function timeSplits(u, axisIdx, min, max) {
  const cssWidth = (u.bbox && u.bbox.width) ? u.bbox.width / dprOf() : 600;
  let step = niceTimeStep(max - min, Math.max(2, Math.floor(cssWidth / 110)));
  // A narrow plot still gets two labels: a smaller step when the nice one
  // leaves only one.
  const count = s => Math.floor(max / s + 1e-9) - Math.ceil(min / s - 1e-9) + 1;
  for (let i = TIME_STEPS.indexOf(step) - 1; i >= 0 && count(step) < 2; i--) step = TIME_STEPS[i];
  const out = [];
  for (let t = Math.ceil(min / step) * step; t <= max + 1e-6; t += step) out.push(t);
  return out;
}
function makeXAxis(showLabels, labelFor, lines) {
  const ax = {
    stroke: () => css("--text-secondary") || "#515154",
    grid: { show: false },
    ticks: { show: false },
    splits: timeSplits
  };
  if (!showLabels) {
    ax.size = 6;
    ax.gap = 0;
    ax.values = (u, vals) => vals.map(() => "");
    return ax;
  }
  ax.size = lines === 2 ? 42 : 28;
  ax.gap = 6;
  ax.font = "11px " + (css("--font-mono") || "monospace");
  ax.values = (u, vals) => vals.map(v => v == null ? "" : labelFor(v));
  return ax;
}
function makeYAxis(suffix, splits) {
  const ax = {
    size: Y_GUTTER,
    gap: 8,
    stroke: () => css("--text-secondary") || "#515154",
    grid: { stroke: () => css("--border-hairline") || "#E2E2E7", width: 1 },
    ticks: { show: false },
    font: "11px " + (css("--font-mono") || "monospace"),
    values: (u, vals) => vals.map(v => fmtAxisVal(v, suffix))
  };
  if (splits) ax.splits = () => splits;
  return ax;
}
function rethemeCharts() {
  for (const item of activeCharts) {
    item.chart.redraw(true);
  }
}
function cardPlotWidth(card) {
  let inner = 860;
  if (card && card.clientWidth) {
    const cs = typeof getComputedStyle === "function" ? getComputedStyle(card) : null;
    const pad = cs ? ((parseFloat(cs.paddingLeft) || 0) + (parseFloat(cs.paddingRight) || 0)) : 40;
    inner = card.clientWidth - pad;
  }
  // Narrow enough for a 320 px screen, so no chart scrolls inside its card.
  return Math.max(200, Math.min(1160, Math.floor(inner)));
}
function resizeCharts() {
  for (const item of activeCharts) {
    const w = cardPlotWidth(item.host);
    if (item.syncEl) item.syncEl.style.width = w + "px";
    item.chart.setSize({ width: w, height: item.height });
  }
}

// Theme, Table View, Print Preview & Export SVG controls.
const themeSel = document.getElementById("hpc-theme-sel");
if (themeSel) {
  themeSel.addEventListener("change", () => {
    document.documentElement.setAttribute("data-theme", themeSel.value);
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
// Shows or hides a panel that sits below the fold. The revealed panel is
// brought into view and focused, and the button names what the next press
// does.
function bindPanelToggle(btn, panel, hiddenClass, showLabel, hideLabel) {
  if (!btn || !panel) return;
  panel.tabIndex = -1;
  btn.addEventListener("click", e => {
    const hidden = panel.classList.toggle(hiddenClass);
    btn.setAttribute("aria-pressed", String(!hidden));
    btn.textContent = hidden ? showLabel : hideLabel;
    if (!hidden) {
      panel.scrollIntoView({ behavior: "auto", block: "start" });
      focusFromAction(panel, e);
    }
  });
}
// Moves focus to `node` after the click `e` on a control: without a focus
// ring after a pointer click, with one after a click from the keyboard
// (which reports no click count).
function focusFromAction(node, e) {
  if (e.detail > 0) focusAfterPointer(node);
  else node.focus({ preventScroll: true });
}
// Moves focus to `node` after a pointer action without drawing the focus
// ring: the pointer already shows where the user is. The mark goes when the
// node loses focus, so focus that reaches it by keyboard draws the ring.
function focusAfterPointer(node) {
  node.classList.add("pointer-focus");
  node.addEventListener("blur", () => node.classList.remove("pointer-focus"), { once: true });
  node.focus({ preventScroll: true });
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
bindPanelToggle(document.getElementById("hpc-toggle-table"), document.getElementById("hpc-table-view"), "hidden", "Table View", "Hide table view");
bindPanelToggle(document.getElementById("hpc-toggle-preview"), document.getElementById("hpc-print-figure"), "screen-collapsed", "Print Preview", "Hide print preview");
// The figure the export button saves and its file name; the comparison page
// names its scope and width.
let exportFigure = () => ({
  svg: payload.paper_svg || "",
  name: payload.mode === "comparison" ? "hpc-compose-comparison.svg" : ("hpc-compose-job-" + payload.model.job_id + ".svg")
});
const exportBtn = document.getElementById("hpc-export-svg");
if (exportBtn) {
  exportBtn.addEventListener("click", () => {
    const chosen = exportFigure();
    const blob = new Blob([chosen.svg], { type: "image/svg+xml;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = chosen.name;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  });
}
// The print and export menu closes after a choice, on Escape (focus goes
// back to its button) and on a click outside it.
const outMenu = document.getElementById("hpc-output-menu");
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
    outMenu.open = false;
    focusFromAction(outMenu.querySelector("summary"), e);
  });
  document.addEventListener("click", e => {
    if (outMenu.open && !outMenu.contains(e.target)) outMenu.open = false;
  });
}
const printBtn = document.getElementById("hpc-print");
if (printBtn && typeof window !== "undefined" && window.print) {
  printBtn.addEventListener("click", () => window.print());
}

// 45-degree hatch for a stretch nobody observed; `sparse` is the wider,
// lighter hatch of a stretch only some nodes reported.
function makeHatchPattern(ctx, sparse) {
  const r = dprOf();
  const pitch = sparse ? 11 : 6;
  const p = Math.max(pitch, Math.round(pitch * r));
  const c = document.createElement("canvas");
  c.width = p; c.height = p;
  const g = c.getContext("2d");
  if (!sparse) {
    g.fillStyle = withAlpha(css("--tel-unobserved-bg") || "#EBEBF0", isDarkActive() ? 0.45 : 0.65);
    g.fillRect(0, 0, p, p);
  }
  g.fillStyle = withAlpha(css("--tel-unobserved-hatch") || "#6E6E73", isDarkActive() ? 0.35 : 0.42);
  g.fillRect((p - r) / 2, 0, Math.max(1, sparse ? 1.5 * r : r), p);
  const pat = ctx.createPattern(c, "repeat");
  if (pat && typeof DOMMatrix !== "undefined" && pat.setTransform) {
    pat.setTransform(new DOMMatrix().rotate(45));
  }
  return pat;
}

function niceMax(val) {
  if (!isFinite(val) || val <= 0) return 10;
  const exp = Math.pow(10, Math.floor(Math.log10(val)));
  const n = val / exp;
  const f = n <= 1.2 ? 1.2 : (n <= 1.5 ? 1.5 : (n <= 2 ? 2 : (n <= 2.5 ? 2.5 : (n <= 3 ? 3 : (n <= 4 ? 4 : (n <= 5 ? 5 : (n <= 6 ? 6 : (n <= 8 ? 8 : 10))))))));
  return f * exp;
}

function niceTicks(lo, hi, count) {
  const raw = Math.max(hi - lo, 1e-9) / Math.max(1, count);
  const mag = Math.pow(10, Math.floor(Math.log10(raw)));
  const norm = raw / mag;
  const step = (norm <= 1 ? 1 : (norm <= 2 ? 2 : (norm <= 2.5 ? 2.5 : (norm <= 5 ? 5 : 10)))) * mag;
  const ticks = [];
  for (let t = Math.ceil(lo / step - 1e-9) * step; t <= hi + step * 1e-9; t += step) ticks.push(Math.round(t / step) * step);
  return { ticks, step };
}

function fillVerdict(host, tone, glyph, headline, detail, reasons) {
  host.classList.remove("hidden");
  host.classList.add("verdict-" + tone);
  const toneGlyph = { ok: "glyph-ok", warn: "glyph-warn", err: "glyph-err", neutral: "glyph-muted" };
  const g = el("span", "verdict-glyph " + (toneGlyph[tone] || "glyph-muted"), glyph);
  g.setAttribute("aria-hidden", "true");
  host.appendChild(g);
  const body = el("div", "verdict-body");
  body.appendChild(el("p", "verdict-text", headline));
  if (detail) body.appendChild(el("p", "verdict-detail", detail));
  if (reasons && reasons.length) {
    const ul = el("ul", "verdict-reasons");
    for (const r of reasons) ul.appendChild(el("li", null, r));
    body.appendChild(ul);
  }
  host.appendChild(body);
}

function appendSeparated(host, items) {
  items.forEach((item, i) => {
    if (i > 0) host.appendChild(el("span", "meta-sep", "·"));
    host.appendChild(item);
  });
}

// Lifecycle state of one service: [glyph, glyph class, plain label]. A
// service without a recorded start "never started" once the job has ended,
// and is "not started yet" while it runs.
function serviceState(status, jobEnded) {
  switch (status) {
    case "exited": return ["✓", "glyph-ok", "completed"];
    case "failed": return ["✗", "glyph-err", "failed"];
    case "ready": return ["●", "glyph-ok", "ready"];
    case "running": return ["◐", "glyph-info", "running, not reported ready"];
    case "stopped": return ["○", "glyph-muted", "stopped"];
    case "not_started": return ["○", "glyph-muted", jobEnded === false ? "not started yet" : "never started"];
    default: return ["○", "glyph-muted", "no runtime state"];
  }
}

// The upstream services a service that never started was waiting on and
// that themselves failed, never reported ready or never started:
// "inference (failed)". Empty when nothing upstream explains the wait.
function blockingUpstreams(service, graph, lanesByName) {
  const out = [];
  for (const e of ((graph && graph.edges) || [])) {
    if (e.to !== service) continue;
    const up = lanesByName.get(e.from);
    if (!up) continue;
    const probed = up.readiness_probe === true && up.ready_rel_s == null;
    if (up.status === "failed") out.push(e.from + " (failed" + (up.exit_code != null ? ", exit " + up.exit_code : "") + ")");
    else if (up.status === "not_started") out.push(e.from + " (never started)");
    else if (e.condition === "healthy" && probed) out.push(e.from + " (never ready)");
  }
  return out;
}

function conditionLabel(condition) {
  if (condition === "healthy") return "waits until healthy";
  if (condition === "completed_successfully") return "waits until it completed successfully";
  return "waits until started";
}

// Layered left-to-right service dependency graph as inline SVG.
function renderServiceDag(graph, lanesByName, jobEnded) {
  const nodes = graph.nodes || [];
  const edges = graph.edges || [];
  const wrap = el("div", "dag-wrap");
  if (!nodes.length) {
    wrap.appendChild(el("p", "empty-note", "No service graph was recorded for this job."));
    return wrap;
  }
  const CW = 178, CH = 62, GX = 64, GY = 14, PAD = 10;
  const byLayer = new Map();
  for (const n of nodes) {
    const layer = n.layer || 0;
    if (!byLayer.has(layer)) byLayer.set(layer, []);
    byLayer.get(layer).push(n);
  }
  const cols = Array.from(byLayer.keys()).sort((a, b) => a - b).map(k => byLayer.get(k));
  // One barycenter pass keeps edges short: order each column by its upstream rows.
  const rowOf = new Map();
  cols.forEach((col, ci) => {
    if (ci > 0) {
      const bary = n => {
        const ups = edges.filter(e => e.to === n.name && rowOf.has(e.from)).map(e => rowOf.get(e.from));
        return ups.length ? ups.reduce((a, b) => a + b, 0) / ups.length : Number.MAX_SAFE_INTEGER;
      };
      col.sort((a, b) => (bary(a) - bary(b)) || (a.name < b.name ? -1 : (a.name > b.name ? 1 : 0)));
    }
    col.forEach((n, ri) => rowOf.set(n.name, ri));
  });
  const maxRows = Math.max.apply(null, cols.map(c => c.length));
  const width = PAD * 2 + cols.length * CW + (cols.length - 1) * GX;
  const height = PAD * 2 + maxRows * CH + (maxRows - 1) * GY;
  const svg = svgEl("svg", {
    viewBox: "0 0 " + width + " " + height,
    width: width,
    height: height,
    role: "img",
    "aria-label": "Service dependency graph with " + nodes.length + " services and " + edges.length + " dependencies"
  }, "dag-svg");
  const defs = svgEl("defs");
  const marker = svgEl("marker", { id: "hpc-dag-arrow", viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 7, markerHeight: 7, orient: "auto", markerUnits: "userSpaceOnUse" });
  marker.appendChild(svgEl("path", { d: "M0,0 L8,4 L0,8 z" }, "dag-arrow"));
  defs.appendChild(marker);
  svg.appendChild(defs);
  const pos = new Map();
  cols.forEach((col, ci) => {
    const colH = col.length * CH + (col.length - 1) * GY;
    const y0 = PAD + (height - 2 * PAD - colH) / 2;
    col.forEach((n, ri) => pos.set(n.name, { x: PAD + ci * (CW + GX), y: y0 + ri * (CH + GY) }));
  });
  for (const e of edges) {
    const a = pos.get(e.from), b = pos.get(e.to);
    if (!a || !b) continue;
    const x1 = a.x + CW, y1 = a.y + CH / 2, x2 = b.x - 1, y2 = b.y + CH / 2;
    const dx = Math.max(22, Math.abs(x2 - x1) / 2);
    const cls = e.condition === "healthy" ? "edge edge-healthy" : (e.condition === "completed_successfully" ? "edge edge-completed" : "edge edge-started");
    const path = svgEl("path", {
      d: "M" + x1 + "," + y1 + " C" + (x1 + dx) + "," + y1 + " " + (x2 - dx) + "," + y2 + " " + x2 + "," + y2,
      "marker-end": "url(#hpc-dag-arrow)"
    }, cls);
    addTooltip(path, e.to + " " + conditionLabel(e.condition) + ": " + e.from);
    svg.appendChild(path);
  }
  for (const n of nodes) {
    const p = pos.get(n.name);
    const lane = lanesByName.get(n.name);
    const st = serviceState(lane ? lane.status : null, jobEnded);
    const g = svgEl("g", { transform: "translate(" + p.x + "," + p.y + ")" });
    g.appendChild(svgEl("rect", { x: 0.5, y: 0.5, width: CW - 1, height: CH - 1, rx: 8 }, "dag-card" + (lane && lane.status === "failed" ? " failed" : "")));
    g.appendChild(svgText(10, 19, st[0], "dag-glyph " + st[1]));
    g.appendChild(svgText(24, 19, truncate(n.name, 20), "dag-name"));
    const readinessText = n.readiness_label
      ? ("ready: " + n.readiness_label)
      : (lane && lane.readiness_probe === true ? "readiness probe" : "no readiness probe");
    const line2 = [readinessText, n.node_placement].filter(Boolean).join(" · ");
    g.appendChild(svgText(10, 36, truncate(line2, 26), "dag-sub"));
    const line3 = [];
    if (n.gpus != null) line3.push(n.gpus + (n.gpus === 1 ? " GPU" : " GPUs"));
    if ((n.ports || []).length) line3.push("port " + n.ports.join(","));
    const pillW = 54;
    const line3Max = n.completes_job ? 13 : 26;
    g.appendChild(svgText(10, 52, truncate(line3.join(" · ") || n.image || "", line3Max), "dag-sub"));
    if (n.completes_job) {
      g.appendChild(svgEl("rect", { x: CW - pillW - 8, y: CH - 21, width: pillW, height: 15, rx: 7.5 }, "dag-pill"));
      g.appendChild(svgText(CW - 8 - pillW / 2, CH - 10.5, "ends job", "dag-pill-text", "middle"));
    }
    const facts = [n.name + " (" + st[2] + ")"];
    if (n.image) facts.push("image " + n.image);
    if (n.readiness_label) facts.push("readiness " + n.readiness_label);
    if (n.node_placement) facts.push("placement " + n.node_placement);
    if (n.gpus != null) facts.push(n.gpus + " GPU(s)");
    if (n.completes_job) facts.push("its exit ends the job");
    addTooltip(g, facts.join("\n"));
    svg.appendChild(g);
  }
  wrap.appendChild(svg);
  // A graph wider than its card scrolls: name the region and say so.
  wrap.setAttribute("role", "region");
  wrap.setAttribute("aria-label", "Service dependency graph, scrolls sideways when wider than the page");
  wrap.tabIndex = 0;
  return wrap;
}

// The dependencies as text: one line per service with what it waits for.
function dependencyList(graph, lanesByName, jobEnded) {
  const det = el("details", "dep-text");
  det.appendChild(el("summary", null, "Dependencies as a list"));
  const ul = el("ul");
  for (const n of (graph.nodes || [])) {
    const lane = lanesByName.get(n.name);
    const ups = (graph.edges || []).filter(e => e.to === n.name).map(e => e.from + " (" + conditionLabel(e.condition).replace("waits until ", "") + ")");
    const st = serviceState(lane ? lane.status : null, jobEnded);
    ul.appendChild(el("li", null, n.name + ": " + st[2] + (ups.length ? " · waits for " + ups.join(", ") : " · no dependencies")));
  }
  det.appendChild(ul);
  return det;
}

function dependencyKey() {
  const row = el("div", "key-row");
  for (const [cls, label] of [["", "after started"], ["healthy", "after healthy"], ["completed", "after completed successfully"]]) {
    const item = el("span", "key-item");
    item.appendChild(el("span", "key-line" + (cls ? " " + cls : "")));
    item.appendChild(document.createTextNode(label));
    row.appendChild(item);
  }
  return row;
}

// UTC calendar date (YYYY-MM-DD) of a Unix timestamp.
function fmtDate(unix) {
  const d = new Date(Math.round(unix) * 1000);
  return isNaN(d.getTime()) ? ND : d.toISOString().slice(0, 10);
}

function plural(n, one, many) {
  return n + " " + (n === 1 ? one : many);
}

// Everything in the report that is laid out along the run's time axis outside
// the charts. `layout` places all of it for one visible window, so a zoom
// moves the phase ribbon, the lifecycle lanes, the state track, the event
// markers and the heatmap together with the chart axis.
function makeTimeLayout(spanS, fmtAt) {
  const label = fmtAt || (v => fmtRel(v, spanS));
  const items = [];
  const axes = [];
  return {
    // A block from `start` to `end`; it is clipped to the visible window.
    span(node, start, end, opts) {
      items.push({ node, start, end, opts: opts || {} });
      return node;
    },
    // A marker at one instant.
    point(node, at) {
      items.push({ node, start: at, end: at, opts: {} });
      return node;
    },
    // A strip of equal cells over the whole run: stretched and shifted
    // inside the row that clips it.
    strip(node) {
      items.push({ node, start: 0, end: spanS, opts: { strip: true } });
      return node;
    },
    // A row of three labels: start, middle and end of the visible window.
    axis() {
      const node = el("div", "gantt-axis");
      for (let i = 0; i < 3; i++) node.appendChild(el("span"));
      axes.push(node);
      return node;
    },
    layout(lo, hi) {
      const width = hi - lo;
      if (!(width > 0)) return;
      for (const it of items) {
        if (it.opts.strip) {
          it.node.style.left = (((it.start - lo) / width) * 100).toFixed(4) + "%";
          it.node.style.width = (((it.end - it.start) / width) * 100).toFixed(4) + "%";
          continue;
        }
        const g = spanInWindow(it.start, it.end, lo, hi);
        it.node.classList.toggle("off-window", !g);
        if (!g) continue;
        it.node.style.left = g.left.toFixed(4) + "%";
        if (it.end > it.start) {
          const w = Math.max(it.opts.minWidth || 0, g.width + (it.opts.overlap || 0));
          it.node.style.width = Math.min(100 - g.left, w).toFixed(4) + "%";
          it.node.classList.toggle("cut-start", g.cutStart);
          it.node.classList.toggle("cut-end", g.cutEnd);
        }
      }
      for (const node of axes) {
        [0, 0.5, 1].forEach((f, i) => { node.children[i].textContent = label(lo + width * f); });
      }
    }
  };
}

// Service lifecycle swimlanes: starting (boot to ready), ready or running,
// failures, and services that never started (an empty lane). `ctx.fmtAt`
// states a time in the run's own clock; a readiness outside the visible
// window is said to be before or after it.
function renderGantt(lanes, spanS, time, ctx) {
  const c = ctx || {};
  const at = c.fmtAt || (v => fmtRel(v, spanS));
  const wrap = el("div", "gantt");
  const range = (a, b) => at(a) + "–" + at(b);
  const shown = { boot: false, ready: false, noProbe: false, failed: false, restarts: false, notStarted: false };
  const whereInWindow = v => v < 0 ? " (before window)" : (v > spanS ? " (after window)" : "");
  for (const ln of lanes) {
    const st = serviceState(ln.status, c.jobEnded);
    const failed = ln.status === "failed";
    const notStarted = ln.status === "not_started";
    const ready = ln.ready_rel_s;
    // A service without a readiness probe never reports ready: it runs from its start.
    const noProbe = ln.readiness_probe === false && ready == null;
    const name = el("div", "gantt-name");
    const glyph = el("span", st[1], st[0]);
    glyph.setAttribute("aria-hidden", "true");
    name.appendChild(glyph);
    name.appendChild(document.createTextNode(ln.service));
    name.title = ln.service + ": " + st[2];
    const track = el("div", "gantt-track");
    const addSeg = (a, b, cls, title) => {
      if (!(b > a)) return;
      const seg = el("div", "gs " + cls);
      seg.title = title;
      track.appendChild(time.span(seg, a, b, { minWidth: 0.5 }));
    };
    if (notStarted) {
      // Nothing ran: the lane stays empty instead of reading as work.
      shown.notStarted = true;
    } else if (ready != null && ready >= ln.start_rel_s) {
      addSeg(ln.start_rel_s, ready, "gs-boot", ln.service + " starting " + range(ln.start_rel_s, ready));
      addSeg(ready, ln.end_rel_s, failed ? "gs-run gs-failed" : "gs-run", ln.service + " ready " + range(ready, ln.end_rel_s));
      shown.boot = true;
      shown.ready = true;
    } else if (noProbe) {
      addSeg(ln.start_rel_s, ln.end_rel_s, failed ? "gs-run gs-failed" : "gs-run", ln.service + " running " + range(ln.start_rel_s, ln.end_rel_s) + " · no readiness probe");
      shown.noProbe = true;
    } else {
      addSeg(ln.start_rel_s, ln.end_rel_s, failed ? "gs-boot gs-failed" : "gs-boot", ln.service + " never reported ready");
      shown.boot = true;
    }
    shown.failed = shown.failed || failed;
    shown.restarts = shown.restarts || ln.restart_count > 0;
    if (failed) {
      const mark = el("span", "gs-mark", "✗");
      mark.title = ln.service + " failed at " + at(ln.end_rel_s);
      track.appendChild(time.point(mark, ln.end_rel_s));
    }
    const notes = [];
    if (notStarted) {
      notes.push(st[2]);
      const blockers = blockingUpstreams(ln.service, c.graph, c.lanesByName || new Map());
      if (blockers.length) notes.push("waited on " + blockers.join(", "));
    } else if (ready != null) notes.push("ready " + at(ready) + whereInWindow(ready));
    else if (noProbe) notes.push("running · no readiness probe");
    else if (ln.readiness_probe === true) notes.push("never reported ready");
    if (ln.exit_code != null) {
      if (ln.status === "stopped") notes.push("stopped (exit " + ln.exit_code + ")");
      else notes.push(ln.exit_code === 0 ? "exit 0" : ("✗ exit " + ln.exit_code));
    }
    if (ln.restart_count > 0) notes.push("↻" + ln.restart_count + (ln.restart_count === 1 ? " restart" : " restarts"));
    const note = el("div", "gantt-note" + (failed ? " failed" : ""), notes.join(" · ") || ND);
    if (noProbe) note.title = "No readiness probe is declared: the service counts as running from its start";
    const laneHead = el("div", "gantt-lane-head");
    laneHead.appendChild(name);
    laneHead.appendChild(note);
    const laneRow = el("div");
    laneRow.appendChild(laneHead);
    laneRow.appendChild(track);
    if (notStarted) track.classList.add("gantt-track-empty");
    wrap.appendChild(laneRow);
  }
  wrap.appendChild(time.axis());
  // The key names only the states these lanes show.
  const runLabel = shown.ready ? (shown.noProbe ? "ready, or running (no readiness probe)" : "ready") : "running (no readiness probe)";
  const keys = [];
  if (shown.boot) keys.push(["key-swatch swatch-boot", "starting (boot → ready)"]);
  if (shown.ready || shown.noProbe) keys.push(["key-swatch swatch-run", runLabel]);
  if (shown.failed) keys.push(["", "✗ failed (exit code)"]);
  if (shown.notStarted) keys.push(["key-swatch swatch-empty", c.jobEnded === false ? "not started yet" : "never started"]);
  if (shown.restarts) keys.push(["", "↻ restarts"]);
  const legend = el("div", "key-row");
  for (const [cls, label] of keys) {
    const item = el("span", "key-item");
    if (cls) item.appendChild(el("span", cls));
    item.appendChild(document.createTextNode(label));
    legend.appendChild(item);
  }
  const holder = el("div");
  holder.appendChild(wrap);
  holder.appendChild(legend);
  return holder;
}

// Display name of a phase. The built-in phases are derived from service
// readiness and telemetry, so they read as plain stages; the exact field
// name stays in the details. A startup that never completed says so.
function phaseDisplayName(name, startupIncomplete) {
  switch (name) {
    case "queue": return "Queue";
    case "boot_to_ready": return startupIncomplete ? "Startup (never all ready)" : "Startup";
    case "active_run": return "Workload";
    case "teardown": return "Teardown";
    case "unobserved_tail": return "Unobserved tail";
    default: return name;
  }
}

// How the timeline marks one lifecycle event: failures and watchdog events
// and phase overruns always keep their own marker.
function eventKind(ev) {
  const k = String(ev.kind || "");
  if (k === "phase.overrun" || k === "phase.too_short" || k === "service.backoff") return "overrun";
  if (k.indexOf("fail") >= 0 || k.indexOf("watchdog") >= 0 || k.indexOf("error") >= 0) return "failure";
  if (k === "service.exited" && ev.exit_code != null && ev.exit_code !== 0 && !ev.stop_reason) return "failure";
  if (k === "job.finished" && ((ev.exit_code != null && ev.exit_code !== 0) || (ev.job_status && String(ev.job_status).toUpperCase() !== "COMPLETED"))) return "failure";
  return "ordinary";
}

// Findings shown before the rest is folded behind "Show N more".
const DIAGNOSTICS_SHOWN = 3;

// Telemetry findings, after the services that failed or never started: a
// clean telemetry check says nothing about them. `ctx.empty` says what an
// empty list means: green only where the whole run was observed.
function renderDiagnostics(findings, onHighlight, spanS, tools, ctx) {
  const c = ctx || {};
  const at = c.fmtAt || (v => fmtRel(v, spanS));
  const host = el("div", "diag-list");
  for (const issue of (c.serviceIssues || [])) {
    const card = el("article", "diag diag-critical");
    const head = el("div", "diag-head");
    const g = el("span", issue.failed ? "glyph-err" : "glyph-muted", issue.failed ? "✗" : "○");
    g.setAttribute("aria-hidden", "true");
    head.appendChild(g);
    head.appendChild(el("span", "diag-title", issue.title));
    if (issue.log && c.openLog) {
      const b = el("button", "btn btn-sm", "Log lines");
      b.type = "button";
      b.setAttribute("aria-label", "Show the warning and error lines of the " + issue.service + " log");
      b.addEventListener("click", e => c.openLog(issue.service, e));
      head.appendChild(b);
    }
    card.appendChild(head);
    card.appendChild(el("p", "diag-sum", issue.summary));
    host.appendChild(card);
  }
  if (!findings.length) {
    const empty = c.empty || { tone: "ok", text: "No telemetry anomalies detected" };
    const ok = el("div", "diag-empty diag-empty-" + empty.tone);
    const g = el("span", empty.tone === "ok" ? "glyph-ok" : "glyph-muted", empty.tone === "ok" ? "●" : "○");
    g.setAttribute("aria-hidden", "true");
    ok.appendChild(g);
    ok.appendChild(document.createTextNode(empty.text));
    host.appendChild(ok);
    return host;
  }
  const findingCard = f => {
    const sev = f.severity || "info";
    const card = el("article", "diag diag-" + sev);
    const head = el("div", "diag-head");
    const glyph = sev === "critical" ? ["✗", "glyph-err"] : (sev === "warn" ? ["▲", "glyph-warn"] : ["◐", "glyph-muted"]);
    const g = el("span", glyph[1], glyph[0]);
    g.setAttribute("aria-hidden", "true");
    head.appendChild(g);
    head.appendChild(el("span", "sr-only", sev + ": "));
    head.appendChild(el("span", "diag-title", f.title));
    const w = f.window_rel_s;
    const windowText = w ? (at(w[0]) + " – " + at(w[1])) : null;
    if (w) {
      const b = el("button", "btn btn-sm", "Highlight");
      b.type = "button";
      b.title = "Select " + windowText + " in the timeline";
      b.setAttribute("aria-label", "Highlight " + windowText + " in the timeline");
      b.addEventListener("click", () => onHighlight(w[0], w[1]));
      head.appendChild(b);
    }
    card.appendChild(head);
    card.appendChild(el("p", "diag-sum", f.summary));
    const evidence = (f.evidence || []).concat(w ? [["window", windowText]] : []);
    if (evidence.length) {
      const chips = el("div", "chips");
      for (const pair of evidence) {
        const chip = el("span", "chip");
        chip.appendChild(el("b", null, pair[0]));
        chip.appendChild(document.createTextNode(pair[1]));
        chips.appendChild(chip);
      }
      card.appendChild(chips);
    }
    return card;
  };
  // Most severe first (the model's order); the rest is one press away.
  for (const f of findings.slice(0, DIAGNOSTICS_SHOWN)) host.appendChild(findingCard(f));
  const rest = findings.slice(DIAGNOSTICS_SHOWN);
  if (rest.length) {
    const more = el("div", "diag-more hidden");
    more.id = "hpc-diag-more";
    for (const f of rest) more.appendChild(findingCard(f));
    const showLabel = "Show " + rest.length + " more";
    const btn = el("button", "btn btn-sm", showLabel);
    btn.type = "button";
    btn.setAttribute("aria-expanded", "false");
    btn.setAttribute("aria-controls", more.id);
    btn.addEventListener("click", () => {
      const hidden = more.classList.toggle("hidden");
      btn.setAttribute("aria-expanded", String(!hidden));
      btn.textContent = hidden ? showLabel : "Show fewer";
    });
    host.appendChild(more);
    tools.insertBefore(btn, tools.firstChild);
  }
  return host;
}

// Node x GPU utilization heatmap on the sequential ramp; hatched where unobserved.
function renderHeatmap(rows, spanS, time, fmtAt) {
  const at = fmtAt || (v => fmtRel(v, spanS));
  const wrap = el("div", "heat");
  const head = el("div", "heat-head");
  head.appendChild(el("h3", "section-title", "GPU Utilization by Device"));
  const key = el("span", "ramp-key");
  key.appendChild(document.createTextNode("0%"));
  for (let i = 0; i < 7; i++) key.appendChild(el("span", "heat-cell ramp-" + i));
  key.appendChild(document.createTextNode("100%"));
  key.appendChild(el("span", "heat-cell heat-null key-gap"));
  key.appendChild(document.createTextNode("not observed"));
  head.appendChild(key);
  wrap.appendChild(head);
  const grid = el("div", "heat-grid");
  grid.appendChild(el("div", "heat-colhead", "Node · GPU"));
  grid.appendChild(el("div", "heat-spacer"));
  const statHead = el("div", "heat-colhead heat-stathead");
  const meanHead = el("span", "has-tip", "mean (active)");
  meanHead.title = "from first sustained activity to last activity, declared-idle phases excluded";
  statHead.appendChild(meanHead);
  statHead.appendChild(document.createTextNode(" · p95"));
  grid.appendChild(statHead);
  const pct0 = v => v == null ? ND : (v.toFixed(0) + "%");
  for (const row of rows) {
    grid.appendChild(el("div", "heat-label", row.label));
    // A MIG-enabled board is sampled, but NVML reports no utilization for
    // it: its row stays hatched (not observed) and a badge says why.
    const migSilent = row.mig_board === true && row.buckets.every(v => v == null);
    const migNote = row.mig_board !== true ? null
      : ((migSilent ? "MIG-enabled board: NVML reports no utilization; memory and power are included" : "MIG-enabled board")
        + (row.mig_slices ? " · " + row.mig_slices : ""));
    const track = el("div", "heat-row");
    track.setAttribute("role", "img");
    const n = row.buckets.length || 1;
    // The stretches without a reading, in words: what the hatching shows,
    // for readers who cannot see it (and in forced colors).
    const missing = [];
    row.buckets.forEach((v, i) => {
      if (v != null) return;
      const a = (spanS * i) / n, b = (spanS * (i + 1)) / n;
      const last = missing[missing.length - 1];
      if (last && Math.abs(last[1] - a) < 1e-6) last[1] = b; else missing.push([a, b]);
    });
    const missingText = migSilent ? "not reported for a MIG-enabled board"
      : (missing.length ? "not observed " + missing.map(m => at(m[0]) + "–" + at(m[1])).join(", ") : "observed throughout");
    track.setAttribute("aria-label", row.label + " utilization over time: mean while active " + pct0(row.mean_pct) + ", " + missingText);
    track.title = row.label + " · " + missingText;
    const strip = el("div", "heat-strip");
    row.buckets.forEach((v, i) => {
      const step = v == null ? -1 : Math.min(6, Math.max(0, Math.floor((v / 100) * 7)));
      const cell = el("span", step < 0 ? "heat-cell heat-null" : ("heat-cell ramp-" + step));
      cell.title = row.label + " · " + at((spanS * i) / n) + "–" + at((spanS * (i + 1)) / n) + " · " + (v == null ? (migSilent ? "not observed (MIG-enabled board)" : "not observed") : v.toFixed(0) + "%");
      strip.appendChild(cell);
    });
    track.appendChild(time.strip(strip));
    grid.appendChild(track);
    const stat = el("div", "heat-stat", pct0(row.mean_pct) + " · " + pct0(row.p95_pct));
    if (row.lagging) stat.appendChild(el("span", "pill pill-warn", "▲ lagging"));
    if (migNote) {
      const mig = el("span", "pill pill-neutral pill-tip", "MIG");
      mig.title = migNote;
      stat.appendChild(mig);
    }
    grid.appendChild(stat);
  }
  grid.appendChild(el("div", "heat-spacer"));
  grid.appendChild(time.axis());
  grid.appendChild(el("div", "heat-spacer"));
  wrap.appendChild(grid);
  return wrap;
}

// The files of the run in the inventory's order, one group per kind and per
// artifact bundle: [{ key, kind, name, rows, bytes, stated, expanded }].
function fileGroups(entries) {
  const groups = [];
  const byKey = new Map();
  const groupFor = (key, kind, name, expanded) => {
    let g = byKey.get(key);
    if (!g) {
      g = { key, kind, name, rows: [], bytes: 0, stated: null, expanded };
      byKey.set(key, g);
      groups.push(g);
    }
    return g;
  };
  for (const e of entries) {
    if (e.kind === "bundle") {
      // The bundle row states the size and the file count of the whole
      // bundle, listed or not ("<name> · 9 files" or "<name> · 5000+ files").
      const g = groupFor("bundle:" + e.bundle, "Artifacts", e.bundle || e.label, false);
      g.bytes = e.size_bytes || 0;
      const count = /· (\d+)(\+)? files?$/.exec(e.label || "");
      if (count) {
        g.stated = Number(count[1]);
        g.truncated = !!count[2];
      }
      g.path = e.relative_path;
    } else if (e.kind === "artifact") {
      const g = groupFor(e.bundle != null ? ("bundle:" + e.bundle) : "artifact", "Artifacts", e.bundle || "", false);
      g.rows.push(e);
      if (g.stated == null) g.bytes += e.size_bytes || 0;
    } else {
      const g = groupFor(e.kind, FILE_KIND_LABELS[e.kind] || e.kind, "", e.kind === "log");
      g.rows.push(e);
      g.bytes += e.size_bytes || 0;
    }
  }
  return groups;
}

// Neutral pill counting the error and warning lines of one log: the glyphs
// carry the severity, the text stays neutral.
function logFindingsPill(entry, onOpen) {
  const errors = entry.error_lines || 0, warnings = entry.warning_lines || 0;
  const pill = el(onOpen ? "button" : "span", "pill pill-neutral" + (onOpen ? " pill-btn" : ""));
  if (onOpen) {
    pill.type = "button";
    pill.title = "Show these lines";
    pill.addEventListener("click", onOpen);
  }
  const part = (glyph, cls, text) => {
    const g = el("span", cls, glyph);
    g.setAttribute("aria-hidden", "true");
    pill.appendChild(g);
    pill.appendChild(document.createTextNode(text));
  };
  if (errors > 0) part("✗", "glyph-err", plural(errors, "error", "errors"));
  if (errors > 0 && warnings > 0) pill.appendChild(el("span", "pill-sep", "·"));
  if (warnings > 0) part("▲", "glyph-warn", plural(warnings, "warning", "warnings"));
  return pill;
}

function makeFoldCard(titleText, ariaLabel, openByDefault) {
  const card = el("section", "card card-fold");
  card.setAttribute("aria-label", ariaLabel || titleText);
  const det = el("details", "card-details");
  if (openByDefault) det.open = true;
  const sum = el("summary");
  const titleEl = el("span", "fold-title");
  titleEl.setAttribute("role", "heading");
  titleEl.setAttribute("aria-level", "2");
  const caret = el("span", "fold-caret", "▶");
  caret.setAttribute("aria-hidden", "true");
  titleEl.appendChild(caret);
  titleEl.appendChild(document.createTextNode(titleText));
  sum.appendChild(titleEl);
  const tools = el("span", "card-tools");
  sum.appendChild(tools);
  det.appendChild(sum);
  const body = el("div", "card-details-body");
  det.appendChild(body);
  card.appendChild(det);
  return { card, details: det, summary: sum, tools, body };
}

function shortDigest(hex, n) {
  if (!hex) return ND;
  const s = String(hex);
  return s.length > (n || 12) ? s.slice(0, n || 12) : s;
}

function shortImageRef(ref) {
  if (!ref) return ND;
  const s = String(ref);
  const idx = s.indexOf("@sha256:");
  if (idx >= 0 && s.length > idx + 20) {
    return s.slice(0, idx + 20) + "…";
  }
  return s;
}

function makeCustodyReceiptBadge(receipt, roleLabel) {
  if (!receipt) {
    return el("span", "pill pill-neutral", (roleLabel ? roleLabel + ": " : "") + "Unverified");
  }
  const backend = String(receipt.backend || "verified").replace(/_/g, " ");
  const principal = receipt.principal || receipt.key_fingerprint || "";
  const txt = "Recorded at prepare: verified (" + backend + (principal ? ", " + principal : "") + ")";
  const p = el("span", "pill pill-auth", txt);
  p.title = "Prepare-time container verification receipt (fingerprint " + (receipt.key_fingerprint || ND) + ", namespace " + (receipt.namespace || ND) + ").";
  return p;
}

function appendCustodyBody(container, custody) {
  const anchors = [];
  if (custody.git_sha) {
    anchors.push({
      k: "Git commit",
      v: shortDigest(custody.git_sha, 12) + (custody.git_branch ? " (" + custody.git_branch + ")" : ""),
      title: custody.git_sha,
      pill: custody.git_dirty ? { cls: "pill pill-warn", text: "dirty" } : null
    });
  }
  if (custody.source_content_hash) {
    anchors.push({ k: "Source snapshot", v: "sha256:" + shortDigest(custody.source_content_hash, 12), title: custody.source_content_hash });
  }
  if (custody.script_sha256) {
    anchors.push({ k: "Rendered script", v: "sha256:" + shortDigest(custody.script_sha256, 12), title: custody.script_sha256 });
  }
  if (custody.effective_config_sha256) {
    anchors.push({ k: "Effective config", v: "sha256:" + shortDigest(custody.effective_config_sha256, 12), title: custody.effective_config_sha256 });
  }
  if (anchors.length > 0) {
    const grid = el("div", "custody-anchors");
    for (const a of anchors) {
      const box = el("div", "custody-anchor");
      box.appendChild(el("span", "custody-anchor-k", a.k));
      const val = el("div", "custody-anchor-v");
      const code = el("span", null, a.v);
      if (a.title) code.title = a.title;
      val.appendChild(code);
      if (a.pill) val.appendChild(el("span", a.pill.cls, a.pill.text));
      box.appendChild(val);
      grid.appendChild(box);
    }
    container.appendChild(grid);
  }

  const svcs = custody.services || [];
  if (svcs.length > 0) {
    const list = el("div", "custody-services");
    for (const svc of svcs) {
      const row = el("div", "custody-svc");
      const head = el("div", "custody-svc-head");
      head.appendChild(el("span", null, svc.service));
      if (svc.wrap_label) {
        const wp = el("span", "pill pill-warn mono", "wrap: " + svc.wrap_label + (svc.wrap_argv_sha256 ? " · " + shortDigest(svc.wrap_argv_sha256, 10) : ""));
        if (svc.wrap_argv_sha256) wp.title = "Profiler/command wrapper argv SHA-256: " + svc.wrap_argv_sha256;
        head.appendChild(wp);
      }
      row.appendChild(head);

      const chain = el("div", "custody-chain");
      const pushStep = (label, fullTitle) => {
        if (chain.childNodes.length > 0) chain.appendChild(el("span", "custody-arrow", "→"));
        const st = el("span", "custody-step", label);
        if (fullTitle) st.title = fullTitle;
        chain.appendChild(st);
      };
      if (svc.image_ref) pushStep(shortImageRef(svc.image_ref), svc.image_ref);
      if (svc.registry_digest) pushStep("oci " + shortDigest(svc.registry_digest, 19), svc.registry_digest);
      if (svc.base_artifact_sha256) {
        pushStep("base sha256:" + shortDigest(svc.base_artifact_sha256, 12), svc.base_artifact_sha256);
      }
      if (svc.base_verification) {
        chain.appendChild(makeCustodyReceiptBadge(svc.base_verification, "base"));
      }
      if (svc.prepare_recipe_sha256) {
        pushStep("prepare recipe:" + shortDigest(svc.prepare_recipe_sha256, 12), svc.prepare_recipe_sha256);
      }
      if (svc.artifact_sha256) {
        pushStep("runtime sha256:" + shortDigest(svc.artifact_sha256, 12), svc.artifact_sha256);
      }
      if (svc.runtime_verification) {
        chain.appendChild(makeCustodyReceiptBadge(svc.runtime_verification, "runtime"));
      } else if (!svc.base_verification && (svc.image_ref || svc.artifact_sha256)) {
        chain.appendChild(makeCustodyReceiptBadge(null, null));
      }
      row.appendChild(chain);
      list.appendChild(row);
    }
    container.appendChild(list);
  }
}

function appendExternalVerifyCallout(container, archiveLabel) {
  const bundleArg = archiveLabel && archiveLabel !== ARCHIVE_ROOT_PLACEHOLDER ? archiveLabel : "<bundle-dir-or-tarball>";
  const callout = el("div", "custody-callout");
  const head = el("div", "custody-callout-head");
  head.appendChild(el("span", "pill pill-neutral", "Sealed inside bundle"));
  head.appendChild(el("strong", null, "Verify detached signatures externally via CLI"));
  callout.appendChild(head);
  callout.appendChild(el("p", "custody-callout-note",
    "This offline HTML file lives inside the sealed bundle and intentionally never claims self-verified signature status. Run either command outside the browser against your trusted public key or allowed_signers file:"));
  const bar = el("div", "cmd-list");
  const cmds = [
    ["Verify bundle (hpc-compose)", "hpc-compose jobs export --verify " + bundleArg + " --verify-key <pubkey.pub>"],
    ["Verify SHA256SUMS (OpenSSH)", "ssh-keygen -Y verify -f allowed_signers -I <principal> -n hpc-compose:bundle:v1 -s SIGNATURES/<author>.sshsig < SHA256SUMS"]
  ];
  for (const pair of cmds) {
    const b = el("button", "qcmd");
    b.type = "button";
    b.title = pair[1];
    b.setAttribute("aria-label", "Copy command: " + pair[0]);
    const h = el("span", "qcmd-head");
    h.appendChild(el("span", null, pair[0]));
    const copyLbl = el("span", "qcmd-copy", "Copy");
    h.appendChild(copyLbl);
    b.appendChild(h);
    b.appendChild(el("code", null, pair[1]));
    b.addEventListener("click", () => copyText(pair[1], copyLbl));
    bar.appendChild(b);
  }
  callout.appendChild(bar);
  container.appendChild(callout);
}

function renderChainOfCustody(model) {
  const custody = model.chain_of_custody;
  if (!custody) return null;
  const svcs = custody.services || [];
  const verifiedCount = svcs.filter(s => s.base_verification || s.runtime_verification).length;
  const wrappedCount = svcs.filter(s => s.wrap_label).length;
  const fold = makeFoldCard("Provenance & Chain of Custody", "Provenance and chain of custody", true);
  fold.tools.appendChild(el("span", "pill pill-neutral", "Sealed inside bundle · verify externally"));
  if (verifiedCount > 0) {
    fold.tools.appendChild(el("span", "pill pill-auth", verifiedCount + "/" + svcs.length + " container receipt" + (verifiedCount === 1 ? "" : "s")));
  }
  if (wrappedCount > 0) {
    fold.tools.appendChild(el("span", "pill pill-warn", wrappedCount + " profiler wrap" + (wrappedCount === 1 ? "" : "s")));
  }
  appendCustodyBody(fold.body, custody);
  appendExternalVerifyCallout(fold.body, model.archive_label);
  return fold.card;
}

function renderComparisonChainOfCustody(model) {
  const withCustody = (model.runs || []).filter(r => r && r.chain_of_custody);
  if (withCustody.length === 0) return null;
  const fold = makeFoldCard("Provenance & Chain of Custody", "Provenance and chain of custody", false);
  fold.tools.appendChild(el("span", "pill pill-neutral", "Sealed inside bundle · verify externally"));
  fold.tools.appendChild(el("span", "pill pill-neutral", plural(withCustody.length, "run", "runs")));
  for (const r of withCustody) {
    const blk = el("div", "custody-run-block");
    blk.appendChild(el("h4", "custody-run-title", "Job " + r.job_id + (r.display_name && r.display_name !== ("Job " + r.job_id) ? " · " + r.display_name : "")));
    appendCustodyBody(blk, r.chain_of_custody);
    fold.body.appendChild(blk);
  }
  appendExternalVerifyCallout(fold.body, model.archive_label);
  return fold.card;
}

function renderFiles(model, openByDefault) {
  const inv = model.files_inventory || {};
  const entries = inv.entries || [];
  const quick = inv.quick_commands || [];
  const findings = model.log_findings || [];
  const fold = makeFoldCard("Files, Logs & Commands", "Files and commands", !!openByDefault);
  const card = fold.card;
  const outerDet = fold.details;
  const body = fold.body;
  const groups = fileGroups(entries);
  // A lone group has nothing to make room for.
  if (groups.length === 1) groups[0].expanded = true;
  // Artifact files the inventory left out and no bundle row accounts for.
  const unlistedInGroups = groups.reduce((a, g) => a + Math.max(0, (g.stated || 0) - g.rows.length), 0);
  const unlistedElsewhere = Math.max(0, (inv.omitted_artifact_files || 0) - unlistedInGroups);
  const fileCount = groups.reduce((a, g) => a + Math.max(g.rows.length, g.stated || 0), 0) + unlistedElsewhere;
  const total = groups.reduce((a, g) => a + g.bytes, 0);
  const totalLogFindings = findings.reduce((a, f) => a + (f.error_lines || 0) + (f.warning_lines || 0), 0);
  if (totalLogFindings > 0) {
    const hasErr = findings.some(f => (f.error_lines || 0) > 0);
    fold.tools.appendChild(el("span", hasErr ? "pill pill-err" : "pill pill-warn", plural(totalLogFindings, "log warning or error", "log warnings & errors")));
  }
  fold.tools.appendChild(el("span", "pill pill-neutral", plural(fileCount, "file", "files") + " · " + fmtBytes(total)));
  if (quick.length) {
    const bar = el("div", "quick-bar");
    for (const pair of quick) {
      const label = pair[0], cmd = pair[1];
      const b = el("button", "qcmd");
      b.type = "button";
      b.title = cmd;
      b.setAttribute("aria-label", "Copy command: " + label);
      const h = el("span", "qcmd-head");
      h.appendChild(el("span", null, label));
      const copyLbl = el("span", "qcmd-copy", "Copy");
      h.appendChild(copyLbl);
      b.appendChild(h);
      b.appendChild(el("code", null, cmd));
      b.addEventListener("click", () => copyText(cmd, copyLbl));
      bar.appendChild(b);
    }
    body.appendChild(bar);
    // Where the commands work: they name the run through the project or the
    // archive directory they were made for, so say which.
    const note = el("p", "quick-note");
    if (model.live === true) {
      note.appendChild(document.createTextNode("Run these from the project directory the job was submitted from"));
      if (model.compose_file_name) {
        note.appendChild(document.createTextNode(" (compose file "));
        note.appendChild(el("code", null, model.compose_file_name));
        note.appendChild(document.createTextNode(")"));
      }
      note.appendChild(document.createTextNode(": they find the job through its project."));
    } else if (model.archive_label === ARCHIVE_ROOT_PLACEHOLDER) {
      // An archive reached by an absolute directory is named by a placeholder
      // in every command of the report.
      note.appendChild(el("code", null, ARCHIVE_ROOT_PLACEHOLDER));
      note.appendChild(document.createTextNode(" in these commands stands for the directory of this archive."));
    } else {
      note.appendChild(document.createTextNode("Run these from the directory that contains "));
      note.appendChild(el("code", null, model.archive_label));
      note.appendChild(document.createTextNode(" (the extracted bundle root)."));
    }
    body.appendChild(note);
  }
  // A sealed archive without logs never gains any: say so instead of
  // offering a command that would print nothing.
  if (model.live !== true && !entries.some(e => e.kind === "log")) {
    const note = el("p", "quick-note");
    note.appendChild(document.createTextNode("Logs were left out of this archive, so no log command is offered. Whoever exported it can include them after review with "));
    note.appendChild(el("code", null, "jobs export --include-logs"));
    note.appendChild(document.createTextNode("."));
    body.appendChild(note);
  }

  // Warning and error lines per log; opened from the pill of a log row.
  const findingsDet = el("details", "excerpts");
  const findingBlocks = new Map();
  // The lines of the log are brought into view and marked for a moment with
  // a bar at their left edge: a mark, not an outline that reads as focus.
  let jumpTimer = null;
  const openFindings = label => {
    outerDet.open = true;
    findingsDet.open = true;
    const block = findingBlocks.get(label);
    if (!block) return;
    findingBlocks.forEach(b => b.classList.remove("jump-hit"));
    block.classList.add("jump-hit");
    block.scrollIntoView({ behavior: "auto", block: "center" });
    if (jumpTimer != null) clearTimeout(jumpTimer);
    jumpTimer = setTimeout(() => block.classList.remove("jump-hit"), 2400);
  };

  if (entries.length) {
    const tbl = el("table", "files-table");
    tbl.setAttribute("aria-label", "Produced files");
    const thead = el("thead");
    const hr = el("tr");
    // Fixed column widths: collapsing a group must not move the columns.
    for (const [h, cls] of [["File", null], ["Size", "col-size"], ["SHA-256", "col-sha"], ["Notes", "col-notes"], ["Command", "col-cmd"]]) hr.appendChild(el("th", cls, h));
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = el("tbody");
    const toggles = [];
    for (const g of groups) {
      const count = Math.max(g.rows.length, g.stated || 0);
      const unlisted = count - g.rows.length;
      const gr = el("tr", "group-row");
      const gtd = el("td");
      gtd.colSpan = 5;
      const toggle = el("button", "group-toggle");
      toggle.type = "button";
      const caret = el("span", "caret", "▶");
      caret.setAttribute("aria-hidden", "true");
      toggle.appendChild(caret);
      toggle.appendChild(el("span", null, g.kind));
      const meta = el("span", "group-meta");
      if (g.name) {
        meta.appendChild(el("b", null, g.name));
        meta.appendChild(document.createTextNode(" · "));
      }
      meta.appendChild(document.createTextNode((g.truncated ? (count + "+ files") : plural(count, "file", "files")) + " · " + fmtBytes(g.bytes)));
      toggle.appendChild(meta);
      gtd.appendChild(toggle);
      gr.appendChild(gtd);
      tbody.appendChild(gr);
      const rows = [];
      for (const e of g.rows) {
        const tr = el("tr");
        const tdFile = el("td");
        const fileCell = el("div", "file-cell");
        fileCell.appendChild(el("span", "file-label", e.label));
        fileCell.appendChild(pathEl("file-path", e.relative_path));
        tdFile.appendChild(fileCell);
        tr.appendChild(tdFile);
        tr.appendChild(el("td", "num", e.size_bytes == null ? ND : fmtBytes(e.size_bytes)));
        const tdSha = el("td", "mono", e.sha256 ? e.sha256.slice(0, 12) : ND);
        if (e.sha256) tdSha.title = e.sha256;
        tr.appendChild(tdSha);
        const tdNote = el("td");
        if ((e.error_lines || 0) > 0 || (e.warning_lines || 0) > 0) {
          const listed = e.kind === "log" && findings.some(f => f.label === e.label);
          tdNote.appendChild(logFindingsPill(e, listed ? () => openFindings(e.label) : null));
        } else if (e.error_lines === 0) {
          tdNote.appendChild(el("span", "muted", e.warning_lines === 0 ? "no warnings or errors" : "no error lines"));
        }
        tr.appendChild(tdNote);
        const tdCopy = el("td", "copy-cell");
        const what = e.cli_command || e.relative_path;
        const b = el("button", "btn btn-sm", e.cli_command ? "Copy command" : "Copy path");
        b.type = "button";
        b.title = what;
        b.addEventListener("click", () => copyText(what, b));
        tdCopy.appendChild(b);
        tr.appendChild(tdCopy);
        rows.push(tr);
      }
      if (unlisted > 0) {
        const tr = el("tr", "more-row");
        const td = el("td", null, "+" + unlisted + " more in " + (g.path || "the bundle") + " (not listed here)");
        td.colSpan = 5;
        tr.appendChild(td);
        rows.push(tr);
      }
      const setExpanded = on => {
        toggle.setAttribute("aria-expanded", String(on));
        for (const tr of rows) tr.classList.toggle("hidden", !on);
      };
      toggle.addEventListener("click", () => {
        setExpanded(toggle.getAttribute("aria-expanded") !== "true");
        syncExpandAll();
      });
      for (const tr of rows) tbody.appendChild(tr);
      setExpanded(g.expanded);
      toggles.push({ toggle, setExpanded });
    }
    if (unlistedElsewhere > 0) {
      const tr = el("tr", "more-row");
      const td = el("td", null, "+" + unlistedElsewhere + " more artifact " + (unlistedElsewhere === 1 ? "file" : "files") + " (not listed here)");
      td.colSpan = 5;
      tr.appendChild(td);
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    const expandAll = el("button", "btn btn-sm", "Expand all");
    expandAll.type = "button";
    const allExpanded = () => toggles.every(t => t.toggle.getAttribute("aria-expanded") === "true");
    function syncExpandAll() {
      const all = allExpanded();
      expandAll.textContent = all ? "Collapse all" : "Expand all";
      expandAll.setAttribute("aria-expanded", String(all));
    }
    expandAll.addEventListener("click", () => {
      const on = !allExpanded();
      for (const t of toggles) t.setExpanded(on);
      syncExpandAll();
    });
    syncExpandAll();
    const filesBar = el("div", "files-bar");
    filesBar.appendChild(expandAll);
    body.appendChild(filesBar);
    body.appendChild(tbl);
  } else {
    body.appendChild(el("p", "empty-note", "No produced files were found for this job."));
  }
  // A live report is rendered from a staged copy of the run without its
  // artifacts (they can be many gigabytes): say so instead of showing nothing.
  if (model.live === true && !entries.some(e => e.kind === "bundle" || e.kind === "artifact")) {
    const listed = quick.find(pair => pair[1].indexOf("hpc-compose artifacts ") === 0);
    const note = el("p", "files-note");
    note.appendChild(document.createTextNode("Artifacts are not listed in a live report · "));
    note.appendChild(el("code", null, listed ? listed[1] : ("hpc-compose artifacts --job-id " + shellQuote(model.job_id))));
    body.appendChild(note);
  }

  const excerpts = model.log_excerpts || [];
  const findingLines = findings.reduce((a, f) => a + (f.error_lines || 0) + (f.warning_lines || 0), 0);
  const logsExported = entries.some(e => e.kind === "log");
  const summaryParts = [];
  if (findings.length) summaryParts.push(plural(findingLines, "warning or error line", "warning and error lines") + " in " + plural(findings.length, "log", "logs"));
  if (excerpts.length) summaryParts.push(excerpts.length + " at lifecycle events");
  // "none" is a statement about logs that were read; without them the
  // report says that it has no logs.
  findingsDet.appendChild(el("summary", null, "Log excerpts" + (summaryParts.length ? " (" + summaryParts.join(" · ") + ")" : (logsExported ? " (none)" : " (logs not included)"))));
  findingsDet.appendChild(el("h4", "excerpt-group", "Warnings and errors"));
  if (findings.length) {
    for (const f of findings) {
      const block = el("div", "logf-block");
      const bHead = el("div", "logf-head");
      bHead.appendChild(el("div", "excerpt-head", f.label));
      const counts = [];
      if (f.error_lines > 0) counts.push(plural(f.error_lines, "error", "errors"));
      if (f.warning_lines > 0) counts.push(plural(f.warning_lines, "warning", "warnings"));
      const shown = (f.lines || []).length;
      const all = (f.error_lines || 0) + (f.warning_lines || 0);
      bHead.appendChild(el("span", "logf-count", counts.join(" · ") + (shown < all ? " · first " + shown + " shown" : "")));
      block.appendChild(bHead);
      const list = el("div", "logf");
      for (const line of (f.lines || [])) {
        const row = el("div", "logf-line");
        const no = el("span", "logf-no", line.line_number > 0 ? String(line.line_number) : "…");
        no.title = line.line_number > 0 ? ("line " + line.line_number) : "from log tail";
        row.appendChild(no);
        const g = el("span", line.severity === "error" ? "glyph-err" : "glyph-warn", line.severity === "error" ? "✗" : "▲");
        g.title = line.severity;
        row.appendChild(g);
        row.appendChild(el("span", "logf-text", line.text));
        list.appendChild(row);
      }
      block.appendChild(list);
      findingBlocks.set(f.label, block);
      findingsDet.appendChild(block);
    }
  } else {
    findingsDet.appendChild(el("p", "empty-note", logsExported
      ? "No warning or error lines were found in the exported logs."
      : "No log text is embedded in this report: warning and error lines are listed only for logs exported with the bundle (jobs export --include-logs)."));
  }
  findingsDet.appendChild(el("h4", "excerpt-group", "At lifecycle events"));
  const excerptBlocks = new Map();
  if (excerpts.length) {
    for (const ex of excerpts) {
      const block = el("div", "logf-block");
      block.appendChild(el("div", "excerpt-head", ex.service + " · byte offset " + ex.log_offset));
      block.appendChild(el("pre", "excerpt-pre", (ex.lines || []).join("\n")));
      block.tabIndex = -1;
      excerptBlocks.set(ex.service + "@" + ex.log_offset, block);
      findingsDet.appendChild(block);
    }
  } else {
    findingsDet.appendChild(el("p", "empty-note", logsExported
      ? "No lifecycle event of this run points into a log."
      : "No log text is embedded in this report. Export the bundle with jobs export --include-logs to include excerpts."));
  }
  body.appendChild(findingsDet);
  // Other cards open the lines of one log, or the excerpt at one event,
  // after the click `e` on their control; focus follows to the lines.
  card.openFindings = (label, e) => {
    const block = findingBlocks.get(label);
    if (!block) return false;
    openFindings(label);
    if (!block.hasAttribute("tabindex")) block.tabIndex = -1;
    focusFromAction(block, e);
    return true;
  };
  card.hasExcerpt = (service, offset) => excerptBlocks.has(service + "@" + offset);
  card.openExcerpt = (service, offset, e) => {
    const block = excerptBlocks.get(service + "@" + offset);
    if (!block) return;
    outerDet.open = true;
    findingsDet.open = true;
    block.scrollIntoView({ behavior: "auto", block: "center" });
    focusFromAction(block, e);
  };
  return card;
}

// How an allocation-wide total may be stated, by its evidence class: the
// prefix of the value, whether a value is stated at all, and the sub-line
// that says why (none for a complete total).
function totalByEvidence(evidenceClass, uptimeText) {
  if (evidenceClass === "partial_node_scope") return { prefix: "", stated: false, sub: "not stated · allocation only partly observed" };
  if (evidenceClass === "lower_bound") return { prefix: GE, stated: true, sub: "lower bound · " + (uptimeText ? "telemetry uptime " + uptimeText : "gaps excluded") };
  return { prefix: "", stated: true, sub: null };
}

function fmtAppVal(v, unit) {
  if (v == null || !isFinite(v)) return ND;
  const av = Math.abs(v);
  let s;
  if (av === 0) s = "0";
  else if (av >= 100) s = v.toFixed(1).replace(/\.0$/, "");
  else if (av >= 1) s = v.toFixed(2).replace(/\.?0+$/, "");
  else if (av >= 0.01) s = v.toFixed(3).replace(/\.?0+$/, "");
  else s = v.toPrecision(3);
  if (!unit) return s;
  return unit === "%" ? (s + "%") : (s + " " + unit);
}
function appMetricAxis(vals) {
  let lo = Infinity, hi = -Infinity;
  for (const v of vals) {
    if (v == null || !isFinite(v)) continue;
    if (v < lo) lo = v;
    if (v > hi) hi = v;
  }
  if (!isFinite(lo) || !isFinite(hi)) return { range: [0, 1], splits: [0, 0.5, 1] };
  if (hi === lo) {
    const pad = Math.abs(hi) > 0 ? Math.abs(hi) * 0.15 : 1;
    lo = lo >= 0 ? Math.max(0, lo - pad) : lo - pad;
    hi = hi + pad;
  } else {
    const pad = (hi - lo) * 0.1;
    lo = (lo >= 0 && lo - pad <= 0) ? 0 : (lo - pad);
    hi = hi + pad;
  }
  const tk = niceTicks(lo, hi, 2);
  const step = tk.step;
  const rLo = (lo >= 0) ? Math.max(0, Math.floor(lo / step) * step) : Math.floor(lo / step) * step;
  const rHi = Math.ceil(hi / step) * step;
  const splits = [];
  for (let v = rLo; v <= rHi + step * 1e-6 && splits.length < 6; v += step) splits.push(Math.round(v / step) * step);
  return { range: [rLo, rHi], splits: splits.length >= 2 ? splits : [rLo, (rLo + rHi) / 2, rHi] };
}

function renderSingleRun(model) {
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

  // Header: attention glyph, report mode, scheduler state, and self-check.
  const glyphEl = document.getElementById("hpc-attn-glyph");
  if (glyphEl) {
    const g = failed ? ["✗", "glyph-err"] : (partial ? ["▲", "glyph-warn"] : (covKnown ? ["●", "glyph-ok"] : ["○", "glyph-muted"]));
    glyphEl.textContent = g[0];
    glyphEl.classList.add(g[1]);
  }
  const modeHost = document.getElementById("hpc-mode-pill");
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
  const stBadge = document.getElementById("hpc-status-badge");
  if (stBadge && stateKnown) {
    // Keep terminal COMPLETED neutral so amber is reserved exclusively for
    // degraded telemetry signals rather than conflating scheduler state with coverage.
    stBadge.appendChild(el("span", failed ? "pill pill-err" : "pill pill-neutral", rawState));
  }
  const verBadge = document.getElementById("hpc-verify-badge");
  const ver = verifySingleRun(model);
  if (verBadge) {
    if (!ver.verified) {
      verBadge.appendChild(el("span", "pill pill-err", "✗ browser ≠ Rust integrator: " + ver.diffs.join("; ")));
    } else if (ver.skipped) {
      verBadge.appendChild(el("span", "pill pill-neutral", "○ self-check skipped: " + ver.reason));
    } else {
      const ok = el("span", "pill pill-ok", ver.uptimeChecked ? "✓ Cross-checked" : "✓ Cross-checked (uptime unchecked)");
      ok.title = ver.uptimeChecked
        ? "This page recomputed GPU energy, idle GPU time, GPU utilization and telemetry uptime from the raw samples; every value equals the run summary of hpc-compose stats."
        : "This page recomputed GPU energy, idle GPU time and GPU utilization from the raw samples; telemetry uptime was not cross-checked because raw coverage events are absent.";
      verBadge.appendChild(ok);
    }
  }

  // Metadata bar: when the run happened and any skipped telemetry rows.
  // Technical provenance (digest, sampler interval, Nyquist) sits in the context strip below.
  const sub = document.getElementById("hpc-subtitle");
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
  const verdictHost = document.getElementById("hpc-verdict");
  if (verdictHost && model.verdict_sentence) {
    const critical = diagnostics.some(d => d.severity === "critical") || failedLanes.length > 0;
    const warn = diagnostics.some(d => d.severity === "warn") || notStartedLanes.length > 0;
    // Green only for what was positively established: a finished run that
    // was sampled and whose services all ran.
    const tone = (failed || critical) ? "err" : ((warn || partial) ? "warn" : (sampled ? "ok" : "neutral"));
    const glyph = tone === "err" ? "✗" : (tone === "warn" ? "▲" : (tone === "ok" ? "●" : "○"));
    fillVerdict(verdictHost, tone, glyph, model.verdict_sentence, null, []);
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
  const idleRule = "util ≤ " + model.idle_threshold_pct + "%";
  const idlePrecise = idleS == null ? "" : (fmtHms(idleS) + " of GPU-time" + (undeclared != null ? " · " + fmtHms(undeclared) + " undeclared" : "") + " · " + idleRule);

  const obsNodes = sampling.observed_nodes || 0;
  const expNodes = model.expected_nodes || 0;
  const nodesText = (!expNodes || obsNodes > expNodes) ? (obsNodes + (obsNodes === 1 ? " node" : " nodes")) : (obsNodes + "/" + expNodes + " nodes");
  const uptimeGapText = sampling.largest_gap_s > 0
    ? (fmtDur(sampling.largest_gap_s) + " gap")
    : ((unobservedS > 0 || (uptimeFloor != null && uptimeFloor < 100))
      ? ("partial node coverage" + (unobservedS > 0 ? (" · " + fmtDur(unobservedS) + " unobserved") : ""))
      : "no gaps");
  const uptimeRatio = summary.coverage_ratio;
  const emptyState = !sampled
    ? { tone: "neutral", text: "No telemetry samples to assess" }
    : ((uptimeRatio != null && uptimeRatio >= 1 && !partial)
      ? { tone: "ok", text: "No telemetry anomalies detected" }
      : { tone: "neutral", text: "No telemetry anomaly in the observed time" + (uptimeRatio != null ? " (" + formatUptimePctFloor(uptimeRatio * 100, summary.uncovered_seconds || 0).toFixed(1) + "% of node-time observed)" : " (coverage not recorded)") });

  // Compact context strip: states telemetry coverage, idle GPU summary, clean
  // diagnostic status, and technical provenance once instead of repeating them on tiles.
  const trustStrip = document.getElementById("hpc-trust-strip");
  if (trustStrip) {
    const covDegraded = uptime == null || uptimeFloor < 100 || unobservedS > 0 || partialScope;
    const covPill = el("span", "pill " + (uptime == null ? "pill-neutral" : (covDegraded ? "pill-warn" : "pill-ok")));
    if (!cpuOnlyRun) covPill.setAttribute("data-fact-ptr", "/summary/coverage_ratio");
    if (uptime == null) {
      covPill.textContent = "○ Telemetry coverage not recorded";
    } else if (partialScope) {
      covPill.textContent = "▲ Telemetry " + uptimeText + " · " + scopeText;
    } else if (covDegraded) {
      const shortGap = sampling.largest_gap_s > 0
        ? (fmtDur(sampling.largest_gap_s) + " gap")
        : (unobservedS > 0 ? (fmtDur(unobservedS) + " unobserved") : "partial coverage");
      covPill.textContent = "▲ Telemetry " + uptimeText + " · " + shortGap + " · lower bounds";
    } else {
      covPill.textContent = "● Telemetry " + uptimeText + " · " + nodesText;
    }
    covPill.title = uptime == null
      ? "No telemetry uptime records were written for this run."
      : ("Observed " + uptimeText + " of node-time (" + uptimeGapText + ", " + nodesText + ")." + (covDegraded ? " Unobserved stretches are excluded, so energy and idle totals are lower bounds." : ""));
    trustStrip.appendChild(covPill);

    if (!cpuOnlyRun && idleS != null) {
      const hasUndeclared = undeclared != null && undeclared > 0;
      const idlePill = el("span", "pill " + (hasUndeclared ? "pill-warn" : "pill-neutral"));
      idlePill.setAttribute("data-fact-ptr", "/summary/idle_gpu_seconds");
      if (idleShown) {
        const prefix = idleTotal.prefix ? (idleTotal.prefix + " ") : "";
        idlePill.textContent = "Idle GPU " + prefix + fmtGpuTime(idleS) + (hasUndeclared ? (" (" + fmtGpuTime(undeclared) + " undeclared)") : "");
      } else {
        idlePill.textContent = "Idle GPU not stated (partial nodes)";
      }
      idlePill.title = idleTotal.stated
        ? (idlePrecise + (idleTotal.sub ? " · Stretches without telemetry are left out, so the true total is at least this." : ""))
        : ("Telemetry never covered the whole allocation, so no total is stated. The GPUs that were observed were idle for " + fmtHms(idleS) + " of GPU-time.");
      trustStrip.appendChild(idlePill);
    }

    if (!hasIssues) {
      const diagPill = el("span", "pill " + (emptyState.tone === "ok" ? "pill-ok" : "pill-neutral"), (emptyState.tone === "ok" ? "✓ " : "○ ") + (emptyState.tone === "ok" ? "No anomalies" : (sampled ? "No anomalies in observed time" : "No telemetry to assess")));
      diagPill.title = emptyState.text;
      trustStrip.appendChild(diagPill);
    }

    const prov = el("span", "context-meta", "sha256 " + String(model.dataset_sha256 || "").slice(0, 12) + " · Δt " + fmtSecs(dt));
    prov.title = "Dataset SHA-256: " + (model.dataset_sha256 || ND) + " · Sampler interval " + fmtSecs(dt) + " (Nyquist " + fmtSecs(nyquist) + ") · " + (summary.parsed_jsonl_lines || 0) + " telemetry rows read";
    trustStrip.appendChild(prov);
  }

  // Headline KPI tiles: four scannable metrics for GPU runs, three for CPU-only runs.
  const kpiHost = document.getElementById("hpc-kpi-strip");
  kpiHost.classList.add("kpi-run");
  function addKpi(o) {
    const c = el("div", "kpi");
    if (o.ptr) c.setAttribute("data-fact-ptr", o.ptr);
    if (o.title) c.title = o.title;
    c.appendChild(el("div", "kpi-label", o.label));
    const v = el("div", "kpi-val");
    if (o.prefix) v.appendChild(el("span", "lb", o.prefix));
    v.appendChild(document.createTextNode(o.value));
    if (o.unit) v.appendChild(el("span", o.unit === "%" ? "unit unit-tight" : "unit", o.unit));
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
    addKpi({ label: "Wall Time", value: fmtDur(model.wall_seconds), sub: wallSub.join(" · ") || "start to finish", ptr: "/summary/wall_seconds" });
  }

  // A run without GPU telemetry leads with what it measured: CPU.
  if (cpuOnlyRun) {
    kpiHost.classList.remove("kpi-run");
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
    sub: gMean == null ? "no GPU utilization telemetry" : ([gu.p95 != null ? ("p95 " + gu.p95.toFixed(0) + "%") : null, "peak " + (gu.max != null ? gu.max.toFixed(0) + "%" : ND), "idle ≤ " + model.idle_threshold_pct + "%"].concat(scopeText ? [scopeText] : []).filter(Boolean).join(" · ")),
    title: gMean == null ? null : "Time-weighted mean and p95 across observed intervals. The charts below state percentiles of the raw samples.",
    ptr: "/summary/gpu_util_pct/mean"
  });

  const vUsed = pcts.vram_used_peak_gib, vTotal = pcts.vram_total_gib;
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
  const basis = String(summary.gpu_energy_basis || "");
  const basisText = basis.indexOf("trapezoidal") === 0 ? "trapezoidal integral" : (basis || "integrated power");
  const meanPower = summary.gpu_power_mean_w != null ? ("mean " + summary.gpu_power_mean_w.toFixed(0) + " W/GPU") : null;
  const energySub = energyRaw == null
    ? "no GPU power telemetry"
    : (!energyTotal.stated
      ? "not stated · partial nodes"
      : (energyTotal.sub
        ? [meanPower, "lower bound"].filter(Boolean).join(" · ")
        : [meanPower, basisText].filter(Boolean).join(" · ")));
  if (!cpuOnlyRun) addKpi({
    label: "GPU Energy",
    prefix: energyShown ? energyTotal.prefix : "",
    value: energyParts[0],
    unit: energyParts[1],
    sub: energySub,
    warn: energyRaw != null && energyTotal.sub != null,
    title: energyRaw == null ? null : (energyTotal.stated
      ? [basisText, meanPower, energyTotal.sub ? "Stretches without telemetry are left out, so the true total is at least this." : null].filter(Boolean).join(" · ")
      : ("Telemetry never covered the whole allocation, so no total is stated. The GPUs that were observed used " + fmtEnergy(energyRaw) + ".")),
    ptr: "/summary/gpu_energy_wh"
  });

  // Main layout: actionable diagnostics first (only when present), then the
  // synchronized telemetry hero, then service lifecycle & topology, then files.
  const main = document.getElementById("hpc-main");
  let highlightWindow = () => {};
  let openLog = null;
  const topbar = document.querySelector(".topbar");
  if (topbar) topbar.classList.add("topbar-run");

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
    diagCard.appendChild(renderDiagnostics(diagnostics, (a, b) => highlightWindow(a, b), spanS, diagTools, {
      fmtAt: relLabel,
      serviceIssues,
      empty: emptyState,
      openLog: (label, e) => { if (openLog) openLog(label, e); }
    }));
    main.appendChild(diagCard);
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
  main.appendChild(tlCard);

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
  const drawer = document.getElementById("hpc-brush-drawer");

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
  const inPartialSpan = rel => partialSpans.some(sp => rel >= sp.start && rel < sp.end);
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
    zoomChip.classList.toggle("hidden", !isZoomed());
    zoomLabel.textContent = "Zoomed " + relRange(view.lo, view.hi);
  }
  function clearSelection() {
    selection = null;
    drawer.classList.add("hidden");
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
  // A phase too short for its name shows no cut-off text: its name, times
  // and energy stay in its tooltip and accessible name, and in the table.
  function fitPhaseLabels() {
    for (const { seg, nameSpan } of phaseSegs) {
      seg.classList.remove("tight");
      if (seg.classList.contains("off-window")) continue;
      if (nameSpan.scrollWidth > seg.clientWidth - 10) seg.classList.add("tight");
    }
  }
  if (typeof window !== "undefined") window.addEventListener("resize", () => fitPhaseLabels());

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
  highlightWindow = (a, b) => {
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
  if (mainPhases.length > 0) {
    const pTrack = el("div", "phase-track");
    mainPhases.forEach((b, idx) => {
      const seg = el("button", "phase-seg" + (idx % 2 === 1 ? " odd" : "") + (b.overrun ? " overrun" : ""));
      seg.type = "button";
      const label = phaseDisplayName(b.name, startupIncomplete);
      const energy = phaseEnergyText(b.gpu_energy_wh, phaseRowFor(b.track, b.name));
      seg.title = label + (label !== b.name ? " (" + b.name + ")" : "") + " · " + relRange(b.start_rel_s, b.end_rel_s) + " (" + fmtDur(b.duration_seconds) + (energy ? ", " + energy : "") + (b.expect_idle_gpu ? ", declared idle" : "") + (b.overrun ? ", overrun" : "") + ")";
      seg.setAttribute("aria-label", seg.title);
      const nameSpan = el("span", "p-name", (b.overrun ? "▲ " : "") + label);
      seg.appendChild(nameSpan);
      const metaParts = [fmtDur(b.duration_seconds)];
      if (energy) metaParts.push(energy);
      seg.appendChild(el("span", "p-meta", metaParts.join(" · ")));
      seg.addEventListener("click", () => selectChartWindow(b.start_rel_s, b.end_rel_s));
      pTrack.appendChild(time.span(seg, b.start_rel_s, b.end_rel_s));
      phaseSegs.push({ seg, nameSpan });
    });
    tlInner.appendChild(pTrack);
  }
  if ((model.events || []).length > 0) {
    // Every failure, watchdog and overrun keeps its own marker, and so does
    // the last event; ordinary events that would crowd one spot share a
    // marker that counts them.
    const evTrack = el("div", "event-track");
    const SLOTS = Math.max(8, Math.min(40, Math.floor(cardPlotWidth(tlCard) / 28)));
    const slotOf = rel => Math.min(SLOTS - 1, Math.max(0, Math.floor((rel / spanS) * SLOTS)));
    const groups = new Map();
    model.events.forEach((ev, idx) => {
      const rel = ev.ts_unix - model.t0_unix;
      if (rel < 0 || rel > spanS) return;
      const kind = eventKind(ev);
      const key = (kind === "ordinary" && idx !== model.events.length - 1) ? ("o" + slotOf(rel)) : ("e" + idx);
      let g = groups.get(key);
      if (!g) { g = { kind, events: [], rel }; groups.set(key, g); }
      g.events.push(ev);
    });
    for (const g of groups.values()) {
      const first = g.events[0], last = g.events[g.events.length - 1];
      const m = el("span", "ev-mark" + (g.kind === "overrun" ? " overrun" : (g.kind === "failure" ? " fail" : "")) + (g.events.length > 1 ? " ev-group" : ""),
        g.kind === "overrun" ? "▲" : (g.kind === "failure" ? "●" : (g.events.length > 1 ? String(g.events.length) : "◆")));
      const rel0 = first.ts_unix - model.t0_unix, rel1 = last.ts_unix - model.t0_unix;
      m.title = g.events.length > 1
        ? (g.events.length + " events · " + relRange(rel0, rel1) + " · " + Array.from(new Set(g.events.map(e => e.kind))).join(", "))
        : (relLabel(rel0) + " · " + utcStamp(first.ts_unix) + " · " + first.kind + (first.service ? " · " + first.service : "") + (first.phase ? (" (" + first.phase + ")") : ""));
      evTrack.appendChild(time.point(m, (rel0 + rel1) / 2));
    }
    tlInner.appendChild(evTrack);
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
    "Sampled every " + fmtSecs(dt) + " (median " + (sampling.median_dt_s ? sampling.median_dt_s.toFixed(1) + "s" : ND)
    + ", " + plural(sampling.sample_count || 0, "sample", "samples") + ") · periods < " + fmtSecs(nyquist) + " unresolvable · UTC"
    + (model.prebucketed ? " · display pre-bucketed from " + model.raw_tick_count + " ticks" : ""));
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
  const tooltip = document.getElementById("hpc-tooltip");
  let cursorIdx = 0;
  if (typeof uPlot !== "undefined" && xs.length >= 2) {
    const sync = uPlot.sync("hpc-sync");
    const withUnit = (v, unit, digits) => v == null ? ND : (v.toFixed(digits) + (unit === "%" ? "%" : " " + unit));
    // Percentiles of the plotted samples, not time-weighted like the tiles
    // above, and labelled so.
    const triple = (p50, p95, peak, unit) => "samples: p50 " + withUnit(p50, unit, 0) + " · p95 " + withUnit(p95, unit, 0) + " · peak " + withUnit(peak, unit, 0);
    const vramCap = pcts.vram_total_gib;
    const pwrCap = pcts.power_limit_w;
    const maxPwr = niceMax(Math.max(maxOf(pwrY, 10), pwrCap || 0) * 1.12);
    const maxVram = niceMax(Math.max(maxOf(vramGibY, 1), vramCap || 0) * 1.12);
    const pctSplits = [0, 25, 50, 75, 100];
    const lanes = [
      { key: "gpu", title: "GPU Compute Utilization", unit: "%", y: gpuY, colorVar: "--tel-useful", fill: hasSpread ? null : [0.20, 0.16], range: [0, 100], splits: pctSplits, stats: triple(pcts.gpu_p50, pcts.gpu_p95, pcts.gpu_peak, "%"), height: 112, isGpu: true, envelope: hasSpread },
      { key: "pwr", title: "GPU Power Draw", unit: "W", unitNote: partialScope ? "sum of the observed GPUs" : "sum of all GPUs", y: pwrY, colorVar: "--tel-power", fill: [0.16, 0.14], range: [0, maxPwr], splits: [0, maxPwr / 2, maxPwr], stats: triple(pcts.power_p50, pcts.power_p95, pcts.power_peak, "W"), cap: pwrCap, capLabel: pwrCap != null ? ("power cap " + pwrCap.toFixed(0) + " W") : null, height: 90, fleetSum: true },
      { key: "cpu", title: "CPU Utilization", unit: "%", y: cpuY, colorVar: "--text-secondary", fill: null, range: [0, 100], splits: [0, 50, 100], stats: triple(pcts.cpu_p50, pcts.cpu_p95, pcts.cpu_peak, "%"), height: 90 }
    ];
    if (vramGibY.some(v => v != null)) {
      lanes.splice(1, 0, {
        key: "vram", title: "GPU Memory Used", unit: "GiB", unitNote: partialScope ? "sum of the observed GPUs" : "sum of all GPUs", y: vramGibY, colorVar: "--series-0", fill: [0.14, 0.12], range: [0, maxVram], splits: [0, maxVram / 2, maxVram],
        stats: "peak " + withUnit(pcts.vram_used_peak_gib, "GiB", 1) + (vramCap != null ? " of " + withUnit(vramCap, "GiB", 0) : ""),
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
            const ink = css("--text-primary") || "#1D1D1F";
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
              const amb = css("--tel-undeclared-idle") || "#E69F00";
              ctx.fillStyle = withAlpha(amb, isDarkActive() ? 0.14 : 0.11);
              for (const sp of idleSpans) {
                const x0 = u.valToPos(sp[0], "x", true);
                const x1 = u.valToPos(sp[1], "x", true);
                if (x1 > x0) ctx.fillRect(x0, top, x1 - x0, h);
              }
            }
            // Shaded min..max envelope across GPUs behind the fleet mean.
            if (lane.envelope) {
              ctx.fillStyle = withAlpha(css(lane.colorVar) || "#007A59", isDarkActive() ? 0.24 : 0.17);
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
            const bd = css("--border-control") || "#8A8A8F";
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
                ctx.font = (11 * dpr) + "px " + (css("--font-mono") || "monospace");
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
                ctx.fillStyle = css("--surface-card") || "#FFFFFF";
                ctx.fillRect(tx, ty, tw, th);
                ctx.strokeStyle = css("--border-hairline") || "#E2E2E7";
                ctx.strokeRect(tx, ty, tw, th);
                ctx.fillStyle = css("--text-secondary") || "#515154";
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
            ctx.strokeStyle = css("--border-control") || "#747E8C";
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
            ctx.fillStyle = css(lane.colorVar) || "#007A59";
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
            ctx.strokeStyle = css("--text-secondary") || "#515154";
            ctx.lineWidth = dpr;
            ctx.setLineDash([5 * dpr, 4 * dpr]);
            ctx.beginPath();
            ctx.moveTo(u.bbox.left, y);
            ctx.lineTo(u.bbox.left + u.bbox.width, y);
            ctx.stroke();
            ctx.setLineDash([]);
            ctx.font = (10.5 * dpr) + "px " + (css("--font-mono") || "monospace");
            ctx.fillStyle = css("--text-secondary") || "#515154";
            ctx.textAlign = "right";
            ctx.textBaseline = "bottom";
            ctx.fillText(lane.capLabel || "", u.bbox.left + u.bbox.width - 4 * dpr, y - 2 * dpr);
            ctx.restore();
          }]
        }
      };

      const opts = {
        width,
        height: lane.height + (isBottom ? 18 : 0),
        padding: [8, PLOT_PAD_RIGHT, 0, 0],
        legend: { show: false },
        axes: [makeXAxis(isBottom, v => relLabel(v) + "\n" + fmtClock(model.t0_unix + v), 2), makeYAxis(lane.unit === "GiB" ? "G" : lane.unit, lane.splits)],
        cursor: {
          sync: { key: sync.key },
          y: false,
          drag: { x: true, y: false, setScale: false },
          // Double-click resets the zoom of every chart and track, not the scale of this chart alone.
          bind: { dblclick: () => () => { resetZoom(); } },
          points: { size: 7, width: 2, fill: () => css("--surface-card") || "#FFFFFF" }
        },
        scales: { x: { time: false }, y: { range: lane.range } },
        series: [
          { label: "t (+s)" },
          {
            label: lane.title,
            stroke: () => css(lane.colorVar) || "#007A59",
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
            cursorIdx = idx;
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
      const sep = el("div", "app-lane-sep");
      sep.appendChild(el("span", null, "Application Metrics"));
      sep.appendChild(makeProvenancePill("app_reported"));
      tlInner.appendChild(sep);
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
              const ink = css("--text-primary") || "#111820";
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
              ctx.strokeStyle = css("--border-control") || "#747E8C";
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
          padding: [8, PLOT_PAD_RIGHT, 0, 0],
          legend: { show: false },
          axes: [
            makeXAxis(isBottom, v => relLabel(v) + "\n" + fmtClock(model.t0_unix + v), 2),
            {
              stroke: () => css("--text-muted") || "#5C6773",
              font: "10px var(--font-mono)",
              size: 60,
              splits: () => splits,
              grid: { stroke: () => css("--border-hairline") || "#D8DFE8", width: 1 },
              ticks: { show: false },
              values: (_u, vals) => vals.map(v => fmtAppVal(v, null))
            }
          ],
          cursor: {
            sync: { key: sync.key },
            y: false,
            drag: { x: true, y: false, setScale: false },
            bind: { dblclick: () => () => { resetZoom(); } },
            points: { size: 7, width: 2, fill: () => css("--surface-card") || "#FFFFFF" }
          },
          scales: { x: { time: false, min: 0, max: spanS }, y: { range } },
          series: [
            { label: "t (+s)" },
            {
              label: metric.name,
              stroke: () => css(colorVar) || "#332288",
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
    // A slight overlap hides sub-pixel seams between adjacent segments.
    const addSeg = (s0, s1, cls, title) => {
      if (!(s1 > s0)) return;
      const d = el("div", "state-seg " + cls);
      if (title) d.title = title;
      stTrack.appendChild(time.span(d, s0, s1, { overlap: 0.1 }));
    };
    // Observed stretches start neutral. Only where GPU utilization was read
    // and stayed above the idle threshold does a stretch turn to the
    // "above idle" colour: power or memory readings alone say nothing about
    // compute, and utilization alone does not prove useful work.
    const obsCls = cpuOnly ? "sw-cpu-observed" : "sw-observed";
    for (const cw of (model.coverage_windows || [])) {
      if (cw.observed_fraction > 0) addSeg(cw.start_rel_s, cw.end_rel_s, obsCls, cpuOnly ? null : ("Observed · " + relRange(cw.start_rel_s, cw.end_rel_s)));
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
      for (const sp of declaredIdleSpans) addSeg(sp[0], sp[1], "sw-declared", "Declared idle · " + relRange(sp[0], sp[1]));
      for (const sp of idleSpans) addSeg(sp[0], sp[1], "sw-undeclared", "Undeclared idle · " + relRange(sp[0], sp[1]));
    }
    // The track describes the primary collector, and says so: a CPU-only gap
    // is not marked here, and a GPU-only gap leaves the CPU chart unhatched.
    for (const sp of partialSpans) addSeg(sp.start, sp.end, "sw-partial", "Partial " + primaryTelemetry + " (" + sp.nodes + ") · " + relRange(sp.start, sp.end));
    for (const sp of outageSpans) addSeg(sp.start, sp.end, "swatch-hatch", "No " + primaryTelemetry + " · " + relRange(sp.start, sp.end));
    stWrap.appendChild(stTrack);
    const stLeg = el("div", "state-legend");
    const legendItems = cpuOnly
      ? [["sw-cpu-observed", "CPU observed (no GPU)"]]
      : [["sw-useful", "GPU above idle (> " + idleThresh + "%)"], ["sw-declared", "Declared idle"], ["sw-undeclared", "Undeclared idle"]];
    const inObserved = rel => (model.coverage_windows || []).some(cw => cw.observed_fraction > 0 && rel >= cw.start_rel_s && rel < cw.end_rel_s);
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
      const sh = el("div", "app-scalar-head");
      sh.appendChild(el("span", null, timeAlignedApp.length > 0 ? "Single-sample readouts" : "Application Metrics"));
      if (timeAlignedApp.length === 0) sh.appendChild(makeProvenancePill("app_reported"));
      sw.appendChild(sh);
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
    tlCard.appendChild(el("p", "empty-note", "No multi-sample time series recorded for this job; see Table View or Print Preview."));
    samplingNote.classList.add("tl-foot");
    tlCard.appendChild(samplingNote);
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

  const filesCard = renderFiles(model, failed && (model.log_findings || []).length > 0);
  openLog = (label, e) => filesCard.openFindings(label, e);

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
    const hr = el("tr");
    const cols = showOffset ? ["seq", "elapsed", "UTC", "event", "service / phase", "log_offset"] : ["seq", "elapsed", "UTC", "event", "service / phase"];
    for (const h of cols) hr.appendChild(el("th", null, h));
    thead.appendChild(hr);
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
          b.setAttribute("aria-label", "Show the " + ev.service + " log at byte " + ev.log_offset);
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
    det.appendChild(tbl);
    tlCard.appendChild(el("hr", "track-divider"));
    tlCard.appendChild(det);
  }

  // Step-indexed application metrics (or all app metrics when no HW timeline exists).
  const hasTimeline = typeof uPlot !== "undefined" && xs.length >= 2;
  const standaloneCharts = hasTimeline ? stepIndexedApp : timeAlignedApp.concat(stepIndexedApp);
  const standaloneScalars = (hasTimeline && stepIndexedApp.length === 0) ? [] : scalarApp;
  let appCard = null;
  if (standaloneCharts.length > 0 || standaloneScalars.length > 0) {
    appCard = el("section", "card");
    appCard.setAttribute("aria-label", "Application metrics");
    const appHead = el("div", "card-head");
    const appTitle = el("div", "card-title");
    appTitle.appendChild(el("h2", null, "Application Metrics"));
    appTitle.appendChild(makeProvenancePill("app_reported"));
    appHead.appendChild(appTitle);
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
            padding: [8, PLOT_PAD_RIGHT, 0, 0],
            legend: { show: false },
            cursor: { y: false },
            axes: [
              makeXAxis(true, v => Math.abs(v - Math.round(v)) < 1e-6 ? ("step " + Math.round(v)) : "", 1),
              {
                stroke: () => css("--text-muted") || "#5C6773",
                font: "10px var(--font-mono)",
                size: 56,
                splits: () => splits,
                grid: { stroke: () => css("--border-hairline") || "#D8DFE8", width: 1 },
                ticks: { show: false },
                values: (_u, vals) => vals.map(v => fmtAppVal(v, null))
              }
            ],
            scales: { x: { time: false }, y: { range } },
            series: [
              { label: "step" },
              {
                label: metric.name,
                stroke: () => css(colorVar) || "#332288",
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

  if (appCard) main.appendChild(appCard);
  main.appendChild(topo);
  const custodyCard = renderChainOfCustody(model);
  if (custodyCard) main.appendChild(custodyCard);
  main.appendChild(filesCard);

  // Accessible Table View for phases and telemetry uptime.
  const tHost = document.getElementById("hpc-table-view");
  tHost.appendChild(el("h2", null, "Accessible Tabular Phase & Telemetry Summary"));
  const pTbl = el("table");
  const pThead = el("thead");
  const phr = el("tr");
  // Totals carry their scope: observed GPUs only when the allocation never
  // reported as a whole, a lower bound where the phase has gaps.
  const totalsScope = partialScope ? " · observed GPUs only" : "";
  for (const h of ["Phase", "Track", "Duration (s)", "Telemetry uptime", "GPU Util Mean % (time-weighted)", "GPU Energy (Wh" + totalsScope + ")", "Declared Idle (GPU-s" + totalsScope + ")", "Undeclared Idle (GPU-s" + totalsScope + ")"]) {
    phr.appendChild(el("th", null, h));
  }
  pThead.appendChild(phr);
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
    const uptime = el("td", "num", !queued && r.coverage_ratio != null ? formatUptimePctFloor(r.coverage_ratio * 100, r.uncovered_seconds || 0).toFixed(1) + "%" : ND);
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
  tHost.appendChild(pTbl);

  if (appMetrics.length > 0) {
    tHost.appendChild(el("h3", "section-title", "Application-Reported Metrics"));
    const aTbl = el("table");
    const aHead = el("thead");
    const ahr = el("tr");
    for (const h of ["Metric", "Service", "Source", "Axis", "Samples", "First", "Last", "Min", "Max", "Mean"]) ahr.appendChild(el("th", null, h));
    aHead.appendChild(ahr);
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
    tHost.appendChild(aTbl);
  }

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
        const clamped = Math.max(loIdx, Math.min(hiIdx, cursorIdx));
        cursorIdx = Math.max(loIdx, Math.min(hiIdx, clamped + (e.key === "ArrowRight" ? 1 : -1)));
        charts.forEach(c => c.setCursor({ left: c.valToPos(xs[cursorIdx], "x"), top: 10 }));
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

  // Opt-in annotations panel (rendered only when annotations were included).
  if ((model.annotations || []).length > 0) {
    renderAdaptivePanel(model.annotations);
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

// ---- Multi-run comparison ----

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

// Saves `text` as a file named `name`.
function saveFile(text, type, name) {
  const url = URL.createObjectURL(new Blob([text], { type: type }));
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function anchorPhrase(label) {
  const l = String(label || "");
  if (l.indexOf("phase:") === 0) return l.slice(6) + " start";
  return l.replace(/_/g, " ");
}

// Why `run` has no moment for `anchor` (see `resolveAnchorUnix`).
function anchorMissingReason(run, anchor) {
  if (anchor.indexOf("phase:") === 0) return "no " + anchor.slice(6) + " phase";
  if (anchor === "all_services_ready") {
    const never = (run.service_lanes || []).filter(l => l.readiness_probe === true && l.ready_rel_s == null);
    if (never.length) return joinAnd(Array.from(new Set(never.map(l => l.service)))) + " never reported ready";
    return "no service reported ready";
  }
  return "no " + anchorPhrase(anchor);
}

// What a summary of one group of runs holds: the mean with a 95 % interval
// (three runs or more), a range (two) or the single value.
function aggregateSummary(a) {
  if (!a) return null;
  if (!a.comparable) return { notComparable: a.not_comparable_reason || "not comparable", n: a.included_count };
  const lowerBound = a.lower_bound === true;
  if (a.summary_kind === "ci95" && a.mean != null && a.ci95_half_width != null) {
    return { mean: a.mean, lo: a.mean - a.ci95_half_width, hi: a.mean + a.ci95_half_width, hw: a.ci95_half_width, kind: "ci95", n: a.included_count, lowerBound };
  }
  if (a.summary_kind === "range_only" && a.min != null && a.max != null) {
    return { mean: a.mean != null ? a.mean : (a.min + a.max) / 2, lo: a.min, hi: a.max, kind: "range", n: a.included_count, lowerBound };
  }
  if (a.mean != null) return { mean: a.mean, lo: a.mean, hi: a.mean, kind: "single", n: a.included_count, lowerBound };
  return null;
}

// A group summary as one short label; `fmt` writes one value. A value of
// several words (a duration) gets spaces around the range dash. Two values
// that only round to the same text are marked approximate, not equal.
function summaryText(s, fmt) {
  if (!s) return ND;
  if (s.notComparable) return "not comparable";
  const bound = s.lowerBound ? GE + " " : "";
  if (s.kind === "ci95") return bound + fmt(s.mean) + " ± " + fmt(s.hw);
  if (s.kind === "range") {
    const lo = fmt(s.lo), hi = fmt(s.hi);
    if (lo === hi) return bound + (s.hi > s.lo ? "≈ " : "") + lo + " (both)";
    return bound + lo + (lo.indexOf(" ") >= 0 ? " – " : "–") + hi;
  }
  return bound + fmt(s.mean);
}

// The unit a per-run axis of a duration or a GPU time is drawn in, chosen by
// the largest value on it: seconds up to ten minutes, then minutes, then hours.
function axisScale(kind, top) {
  const gpu = kind === "gpu_time";
  if (top >= 7200) return { div: 3600, unit: gpu ? "GPU-h" : "h" };
  if (top >= 600) return { div: 60, unit: gpu ? "GPU-min" : "min" };
  return { div: 1, unit: gpu ? "GPU-s" : "s" };
}

function renderComparison(model) {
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
    confounder_count: model.confounder_count || 0,
    identical_field_count: model.identical_field_count || 0,
    excluded_only_field_count: model.excluded_only_field_count || 0,
    measurement_tolerance_count: model.measurement_tolerance_count || 0
  };
  // The runs counted right now, and what they show. The default set carries
  // the analysis hpc-compose computed; any other set is analysed here.
  let selection = defaultSelection.slice();
  let analysis = defaultAnalysis;
  const isDefaultSelection = () => selection.every((v, i) => v === defaultSelection[i]);
  const countedNow = () => selection.filter(Boolean).length;
  const countedDefault = defaultSelection.filter(Boolean).length;
  const levelLabel = lv => factorName + "=" + lv;
  const compactFactorLabels = levels.some(lv => levelLabel(lv).length > 16);
  const shortLevelLabel = lv => compactFactorLabels ? String(lv) : levelLabel(lv);
  const defaultGroups = factorGroups(runs, defaultSelection);
  const defaultReference = defaultGroups.baseline == null ? null : defaultGroups.levels[defaultGroups.baseline];
  // The level compared with the reference in the verdict and the tiles;
  // null is the first level after the reference, the one hpc-compose states.
  let pairChoice = null;
  // The reference level, the levels compared with it (in reading order) and
  // the one shown.
  function shownPair() {
    const primary = (analysis.contrasts || []).filter(c => verdictMetrics.indexOf(c.metric) >= 0);
    const treatments = [];
    for (const c of primary) if (treatments.indexOf(c.treatment_level) < 0) treatments.push(c.treatment_level);
    const treatment = pairChoice != null && treatments.indexOf(pairChoice) >= 0 ? pairChoice : (treatments.length ? treatments[0] : null);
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
    return pair.isDefault ? analysis.verdict : analyzeComparison(model, selection, pair.treatment).verdict;
  }
  const seriesIdx = r => {
    const li = r.factor_value != null ? levels.indexOf(r.factor_value) : -1;
    return li < 0 ? null : li % 6;
  };
  const display = id => METRIC_DISPLAY[id] || { digits: 2, unit: (specs.find(s => s.metric === id) || {}).unit || "" };
  // A metric value as prose and tables state it.
  const metricText = (id, v, lowerBound) => {
    if (v == null || !isFinite(v)) return ND;
    const d = display(id);
    const text = d.kind === "duration" ? fmtDur(v) : (d.kind === "gpu_time" ? fmtGpuTime(v) : v.toFixed(d.digits) + " " + d.unit);
    return (lowerBound ? GE + " " : "") + text;
  };
  const rawNumber = v => (v == null || !isFinite(v)) ? ND : String(round4(v));
  // How a run's total over the allocation may be stated.
  const totalCell = (r, id, evidenceField) => {
    const evidence = r[evidenceField];
    if (evidence === "partial_node_scope") return { text: ND, title: "Not stated: telemetry never observed the whole allocation." };
    if (r[id] == null) return { text: ND, title: "" };
    const lower = evidence === "lower_bound";
    return { text: metricText(id, r[id], lower), title: lower ? "Lower bound: telemetry has gaps, and nothing is assumed for them." : "" };
  };

  // Header: what was run, when, and which jobs.
  const glyphEl = document.getElementById("hpc-attn-glyph");
  const modeHost = document.getElementById("hpc-mode-pill");
  if (modeHost) {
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
  const verBadge = document.getElementById("hpc-verify-badge");
  if (verBadge) {
    const diffs = analysisDifferences(defaultAnalysis, analyzeComparison(model, defaultSelection));
    if (diffs.length) {
      verBadge.appendChild(el("span", "pill pill-err", "✗ browser ≠ Rust analysis: " + diffs.join(", ")));
    } else {
      const ok = el("span", "pill pill-ok", "✓ Default set cross-checked");
      ok.title = "For the default set of " + countedDefault + " runs, this page recomputed the verdict, every interval and effect size, the confounders and the role of every matrix row from the per-run values, and all of it equals what hpc-compose computed. Another selection or level pair is computed by this page alone.";
      verBadge.appendChild(ok);
    }
  }
  const sub = document.getElementById("hpc-subtitle");
  if (sub) {
    const items = [];
    if (model.run_date_range) {
      const when = el("span", "mono", model.run_date_range);
      when.title = "UTC dates the compared runs span, from the first start to the last end.";
      items.push(when);
    }
    const jobs = el("span", "job-list");
    jobs.appendChild(el("span", null, total === 1 ? "Job" : "Jobs"));
    for (const id of (model.job_ids || [])) jobs.appendChild(el("span", "mono", id));
    items.push(jobs);
    appendSeparated(sub, items);
  }

  // Verdict: the one sentence, and what it rests on when that is not a tile below.
  const verdictHost = document.getElementById("hpc-verdict");
  function renderVerdict() {
    const v = shownVerdict();
    const tone = VERDICT_TONES[v.status] || VERDICT_TONES.inconclusive;
    if (glyphEl) {
      glyphEl.textContent = tone[1];
      glyphEl.className = "glyph " + (tone[0] === "ok" ? "glyph-ok" : (tone[0] === "warn" ? "glyph-warn" : "glyph-muted"));
    }
    if (!verdictHost) return;
    verdictHost.textContent = "";
    verdictHost.className = "verdict no-print" + (isDefaultSelection() && shownPair().isDefault ? "" : " exploratory") + (v.headline ? "" : " hidden");
    if (!v.headline) return;
    // The tiles state the measured differences; the verdict lists only what
    // they do not: the other settings that differ, or the runs left out.
    const reasons = v.reasons || [];
    const lists = v.id === "confounded" || v.id === "too_few_runs" || v.id === "single_level";
    const folded = v.id === "confounded" && reasons.length > 3;
    fillVerdict(verdictHost, tone[0], tone[1], v.headline, v.detail, lists && !folded ? reasons : []);
    if (folded) verdictHost.querySelector(".verdict-body").appendChild(confounderList(reasons));
  }
  // Every recorded difference behind a confounded verdict, by kind, folded.
  function confounderList(reasons) {
    const kindOf = new Map();
    for (const c of (analysis.confounders || [])) kindOf.set(c.plain_label + ": " + c.values_summary, c.section);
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
      out.forEach((id, i) => {
        if (i > 0) note.appendChild(document.createTextNode(", "));
        note.appendChild(el("span", "mono", id));
      });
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
      runCard.scrollIntoView({ block: "start" });
      focusFromAction(runCard, e);
    });
    bar.appendChild(jump);
    const compared = ["significant", "no_difference", "range_only", "single_pair"].indexOf(analysis.verdict.id) >= 0;
    if (compared && analysis.confounder_count === 0) {
      const clean = el("span", "pill pill-ok", "✓ no uncontrolled differences");
      clean.title = "Besides " + factorName + ", no recorded setting differs between the counted runs beyond what is expected to vary or within measurement tolerance.";
      bar.appendChild(clean);
    }
    // The marker and the way back sit at the end of the bar, so the count
    // stays where it was when a run is ticked or unticked.
    if (exploring) {
      const explore = el("span", "sel-explore");
      const mark = el("span", "pill pill-explore", "◐ exploratory selection");
      mark.title = "The runs counted differ from the default set. This page recomputed the verdict, tiles, per-run panels, run notes, matrix and table view for them; the paper figure, Print Preview and Export keep the default set.";
      explore.appendChild(mark);
      const reset = el("button", "btn btn-sm", "Reset to default set");
      reset.type = "button";
      reset.addEventListener("click", e => {
        selection = defaultSelection.slice();
        checkboxes.forEach((cb, idx) => { cb.checked = selection[idx]; });
        refresh();
        focusFromAction(bar, e);
      });
      explore.appendChild(reset);
      bar.appendChild(explore);
    }
  }

  // Tiles: one level against the reference, one metric each. The bar above
  // them names the pair, and with three levels or more chooses it.
  const kpiHost = document.getElementById("hpc-kpi-strip");
  kpiHost.classList.add("delta-strip");
  const pairBar = el("div", "pair-bar no-print");
  pairBar.setAttribute("aria-label", "Levels compared");
  kpiHost.parentNode.insertBefore(pairBar, kpiHost);
  const tileNote = el("p", "strip-note no-print");
  kpiHost.parentNode.insertBefore(tileNote, kpiHost.nextSibling);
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
        pairChoice = pick.value === pair.treatments[0] ? null : pick.value;
        refreshPair();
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
    kpiHost.textContent = "";
    tileNote.textContent = "";
    const contrasts = analysis.contrasts || [];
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
        statLine.textContent = factor ? ("no values for two " + factor + " levels") : "no primary factor to compare";
      } else {
        const diff = c.mean_treat - c.mean_base;
        const change = c.unit === "%" ? [signedText(diff, 1), "pp"] : (c.delta_pct != null ? [signedText(c.delta_pct, 1), "%"] : [signedText(diff, 2), c.unit]);
        const num = el("span", null, change[0]);
        num.appendChild(el("span", change[1] === "%" ? "unit unit-tight" : "unit", change[1]));
        big.appendChild(num);
        big.title = (observed ? "Observed totals: " : "") + levelLabel(c.treatment_level) + " compared with " + levelLabel(c.baseline_level) + " (reference)";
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
        const needed = runsToAdd(c, factorName);
        const ivText = intervalPhrase(c);
        const effectFull = (c.n_base >= 2 && c.n_treat >= 2)
          ? (c.hedges_g != null ? "Hedges' g " + signedText(c.hedges_g, 2) : "Hedges' g undefined: no within-level variance")
          : "Hedges' g needs 2 runs per level";
        if (c.n_base >= 2 && c.n_treat >= 2) {
          statLine.textContent = [ivText, c.hedges_g != null ? ("g = " + signedText(c.hedges_g, 2)) : null].filter(Boolean).join(" · ") || effectFull;
        } else {
          statLine.textContent = (ivText || "1 pair · no CI") + (needed ? " · add " + needed + " for 95% CI" : "");
        }
        statLine.title = [observed ? "Applies to observed totals only." : null, ivText || "One pair of runs, no interval.", effectFull].filter(Boolean).join(" ");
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

  const main = document.getElementById("hpc-main");

  // Every level against the reference, when there are more than two levels:
  // the differences side by side, in the order of the levels, not ranked.
  const levelsCard = el("section", "card hidden");
  levelsCard.setAttribute("aria-label", "Every level against the reference");
  main.appendChild(levelsCard);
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
    const contrasts = analysis.contrasts || [];
    const metricsShown = verdictMetrics.filter(id => specs.some(s => s.metric === id));
    const tbl = el("table", "cmp-table");
    const thead = el("thead");
    const hr = el("tr");
    for (const h of [factorName, "Runs"].concat(metricsShown.map(id => (specs.find(s => s.metric === id) || {}).label || id))) {
      hr.appendChild(el("th", null, h));
    }
    thead.appendChild(hr);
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

  // Per-run results by factor level: primary metrics immediately visible,
  // secondary metrics one click away. Positioned after Runs and Telemetry overlay.
  const dotCard = el("section", "card");
  dotCard.setAttribute("aria-label", "Per-run results by " + (factor || "run"));
  const dotHead = el("div", "card-head");
  dotHead.appendChild(el("h2", null, "Per-run results by " + (factor || "run")));
  const dotKey = el("div", "cdp-key");
  for (const t of ["● counted run", "○ run not counted", "◆ mean", "bar: 95 % CI from 3 runs, range below"]) dotKey.appendChild(el("span", null, t));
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

  function dotRows(spec) {
    const summaryOf = label => aggregateSummary((analysis.aggregates || []).find(a => a.metric === spec.metric && a.group_label === label));
    const indexes = keep => runs.map((r, idx) => idx).filter(idx => keep(runs[idx]));
    const rows = [];
    if (levels.length) {
      const reference = shownPair().reference;
      levels.forEach((lv, i) => rows.push({ label: shortLevelLabel(lv), fullLabel: levelLabel(lv), colorIdx: i % 6, idxs: indexes(r => r.factor_value === lv), summary: summaryOf("factor=" + lv), reference: lv === reference }));
      const other = indexes(r => r.factor_value == null || levels.indexOf(r.factor_value) < 0);
      if (other.length) rows.push({ label: "no " + factorName, colorIdx: null, idxs: other, summary: null });
    } else {
      runs.forEach((r, idx) => rows.push({ label: "Job " + r.job_id, colorIdx: idx % 6, idxs: [idx], summary: null, job: true }));
      rows.push({ label: "All counted", colorIdx: null, idxs: [], summary: summaryOf("all included runs"), all: true });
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
    const LBL = 152, RCOL = 118, TOP = 6, RH = 30, AX = 20;
    const plotR = W - RCOL - 8;
    const H = TOP + rows.length * RH + AX;
    const x = v => LBL + ((v - lo) / (hi - lo)) * (plotR - LBL);
    const svg = svgEl("svg", { viewBox: "0 0 " + W + " " + H, width: W, height: H, role: "img", "aria-label": spec.label + " per run, grouped by " + (factor || "run") }, "cdp-svg");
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
      const label = svgText(4, cy - 1, dispLabel, "cdp-label");
      const tipLabel = row.fullLabel || row.label;
      if (!row.job && (dispLabel !== tipLabel)) addTooltip(label, tipLabel);
      svg.appendChild(label);
      const here = row.all ? runs.map((r, idx) => idx) : row.idxs;
      const s = row.summary;
      const countedHere = s && s.n != null ? s.n : here.filter(idx => selection[idx] && runs[idx][spec.metric] != null && isFinite(runs[idx][spec.metric])).length;
      svg.appendChild(svgText(4, cy + 11, (row.reference ? "ref. · " : "") + countedHere + " of " + here.length + (here.length === 1 ? " run" : " runs"), "cdp-n"));
      if (s && s.lo != null && !s.notComparable) {
        const iy = cy + 5;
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
        const diamond = svgEl("path", { d: "M" + mx + "," + (iy - 5) + " L" + (mx + 5) + "," + iy + " L" + mx + "," + (iy + 5) + " L" + (mx - 5) + "," + iy + " Z" }, "cdp-mean " + fillCls);
        const bounds = d.kind ? (metricText(spec.metric, s.lo, false) + " … " + metricText(spec.metric, s.hi, false)) : (s.lo.toFixed(d.digits) + " … " + s.hi.toFixed(d.digits) + " " + d.unit);
        addTooltip(diamond, row.label + ": mean " + metricText(spec.metric, s.mean, s.lowerBound) + (s.kind === "ci95" ? (", 95 % CI " + bounds) : (s.kind === "range" ? (", range " + bounds) : "")));
        svg.appendChild(diamond);
      }
      row.idxs.forEach((idx, k) => {
        const r = runs[idx];
        const v = r[spec.metric];
        if (v == null || !isFinite(v)) return;
        const counted = selection[idx];
        const jitter = ((k % 3) - 1) * 3;
        const dot = svgEl("circle", { cx: x(v), cy: cy - 7 + jitter, r: 3.8 }, counted ? ("cdp-run " + fillCls) : "cdp-hollow");
        addTooltip(dot, "Job " + r.job_id + ": " + metricText(spec.metric, v, false) + (d.kind ? " (" + rawNumber(v) + " " + d.unit + ")" : "") + (counted ? "" : " · not counted"));
        svg.appendChild(dot);
      });
      const value = svgText(W - 4, cy + 4, summaryText(s, valueText), "cdp-value", "end");
      if (s && s.notComparable) addTooltip(value, s.notComparable);
      svg.appendChild(value);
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
  }
  window.addEventListener("resize", () => {
    if (dotPanelWidth() !== dotWidth) rebuildDots();
  });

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
  const runCols = ["Counted", "Job", factorName, "State", "Telemetry uptime", "Wall time", "GPU energy", "GPU utilization"]
    .map(label => ({ label, isApp: false }))
    .concat(appMetricCols.map(label => ({ label, isApp: true })))
    .concat([{ label: "Note", isApp: false }]);
  for (const col of runCols) {
    const th = el("th", col.isApp ? "app-col" : null);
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
      refresh();
    });
    checkboxes.push(cb);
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
    const si = seriesIdx(r);
    if (si != null) {
      const swatch = el("span", "series-line thick lc" + si + (SERIES_DASHES[si].length ? " dashed" : "") + " level-swatch");
      swatch.setAttribute("aria-hidden", "true");
      tdLevel.appendChild(swatch);
    }
    tdLevel.appendChild(document.createTextNode(r.factor_value == null ? ND : r.factor_value));
    tr.appendChild(tdLevel);
    tr.appendChild(el("td", "mono", r.scheduler_state || ND));
    const tdUp = el("td", "num");
    if (r.coverage_ratio != null) {
      const meter = el("span", "cov-meter");
      meter.setAttribute("aria-hidden", "true");
      const fill = el("span", "cov-meter-fill");
      fill.style.width = (Math.max(0, Math.min(1, r.coverage_ratio)) * 100).toFixed(1) + "%";
      meter.appendChild(fill);
      tdUp.appendChild(meter);
      tdUp.appendChild(document.createTextNode(" " + fixedText(formatUptimePctFloor(r.coverage_ratio * 100, 0), 1) + " %"));
    } else {
      tdUp.textContent = ND;
    }
    tr.appendChild(tdUp);
    const tdWall = el("td", "num", metricText("wall_seconds", r.wall_seconds, false));
    if (r.wall_seconds != null) tdWall.title = rawNumber(r.wall_seconds) + " s";
    tr.appendChild(tdWall);
    const energy = totalCell(r, "gpu_energy_wh", "gpu_energy_evidence");
    const tdEnergy = el("td", "num", energy.text);
    if (energy.title) tdEnergy.title = energy.title;
    tr.appendChild(tdEnergy);
    tr.appendChild(el("td", "num", metricText("gpu_util_mean_pct", r.gpu_util_mean_pct, false)));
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
  const runScroll = el("div", "table-scroll");
  runScroll.appendChild(runTbl);
  runCard.appendChild(runScroll);
  main.appendChild(runCard);
  function renderRunNotes() {
    runs.forEach((r, idx) => { noteCells[idx].textContent = runNote(r, idx); });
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
  main.appendChild(ovCard);

  let anchor = ov.anchor_label;
  let overlay = ov;
  let overlayMetric = OVERLAY_METRICS[0];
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
      overlayMetric = m;
      selectTab(b);
      overlayChanged();
    });
    tabButtons.push(b);
    tabs.appendChild(b);
  });
  selectTab(tabButtons[0]);
  anchorSel.addEventListener("change", () => {
    anchor = anchorSel.value;
    overlayChanged();
  });

  let ovChartEntry = null;
  function rebuildOverlay() {
    const defaultAnchor = anchor === ov.anchor_label;
    overlay = (defaultAnchor && isDefaultSelection()) ? ov : alignOverlay(model, anchor, selection);
    ovMark.classList.toggle("off", defaultAnchor);
    ovMeta.textContent = "";
    ovMeta.appendChild(el("span", "overlay-note", "Each run is resampled every " + fmtSecs(overlay.resample_interval_seconds) + " from t = 0 at " + anchorPhrase(anchor) + " and ends where it ended; a gap in a line is time without telemetry."
      + (levels.length ? " A level mean is drawn only where every counted run of the level has a sample, so it ends with the shortest run." : "")));
    const missingAnchor = overlay.missing_anchor_job_ids || [];
    if (missingAnchor.length) {
      const why = missingAnchor.map(id => {
        const r = (model.runs || []).find(x => x.job_id === id);
        return id + " (" + (r ? anchorMissingReason(r, anchor) : "no " + anchorPhrase(anchor)) + ")";
      });
      ovMeta.appendChild(el("span", "overlay-note", "Not drawn at this alignment, and not in a level mean: " + joinAnd(why) + "."));
    }
    for (const n of (overlay.overlap_notes || [])) ovMeta.appendChild(el("span", "overlay-note", n));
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
    const key = overlayMetric.key;
    const means = levels.length ? (overlay.group_means || []) : [];
    const series = [{ label: "t" }];
    const data = [grid];
    let yMax = 0;
    (overlay.runs || []).forEach((r, runIdx) => {
      const origIdx = runs.findIndex(x => x.job_id === r.job_id);
      const effectiveIdx = origIdx >= 0 ? origIdx : runIdx;
      const counted = selection[effectiveIdx];
      const li = levels.length ? seriesIdx(runs[effectiveIdx] || r) : effectiveIdx % 6;
      const idx = li == null ? 0 : li;
      const vals = r[key] || [];
      yMax = maxOf(vals, yMax);
      series.push({
        label: "Job " + r.job_id + (counted ? "" : " (not counted)"),
        stroke: () => counted
          ? withAlpha(css("--series-" + idx) || "#0072B2", means.length ? (isDarkActive() ? 0.72 : 0.5) : 0.95)
          : withAlpha(css("--text-muted") || "#6E6E73", 0.8),
        width: counted ? (means.length ? 1.1 : 1.9) : 1,
        dash: counted ? (means.length ? undefined : SERIES_DASHES[idx]) : [2, 3],
        spanGaps: false,
        points: { show: false }
      });
      data.push(vals);
      if (!levels.length) {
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
      const n = runs.filter((r, runIdx) => selection[runIdx] && r.factor_value === g.factor_level
        && missingAnchor.indexOf(r.job_id) < 0).length;
      series.push({
        label: levelLabel(g.factor_level) + " mean",
        stroke: () => css("--series-" + idx) || "#0072B2",
        width: 2.8,
        dash: SERIES_DASHES[idx],
        spanGaps: false,
        points: { show: false }
      });
      data.push(values);
      const chip = el("span", "series-chip");
      chip.appendChild(el("span", "series-line thick lc" + idx + (SERIES_DASHES[idx].length ? " dashed" : "")));
      chip.appendChild(document.createTextNode(shortLevelLabel(g.factor_level) + " · mean of " + n + (n === 1 ? " run" : " runs")));
      seriesBar.appendChild(chip);
    }
    if (means.length) {
      const thin = el("span", "series-chip");
      thin.appendChild(el("span", "series-line thin lc-muted"));
      thin.appendChild(document.createTextNode("thin: single runs"));
      seriesBar.appendChild(thin);
    }
    if (selection.some(v => !v)) {
      const ex = el("span", "series-chip");
      ex.appendChild(el("span", "series-line lc-muted dotted"));
      ex.appendChild(document.createTextNode("dotted grey: not counted"));
      seriesBar.appendChild(ex);
    }
    const top = overlayMetric.fixed ? overlayMetric.fixed[1] : niceMax(Math.max(yMax, 1) * 1.1);
    const splits = overlayMetric.fixed ? [0, 25, 50, 75, 100] : [0, top / 2, top];
    const chart = new uPlot({
      width: cardPlotWidth(ovCard),
      height: 240,
      padding: [8, PLOT_PAD_RIGHT, 0, 0],
      legend: { show: false },
      cursor: { y: false },
      axes: [makeXAxis(true, v => fmtRel(v, gridSpan), 1), makeYAxis(overlayMetric.unit === "GiB" ? "G" : overlayMetric.unit, splits)],
      scales: { x: { time: false }, y: { range: [0, top] } },
      plugins: [{
        hooks: {
          drawAxes: [u => {
            const ctx = u.ctx;
            const dpr = dprOf();
            const y0 = u.valToPos(0, "y", true);
            if (y0 < u.bbox.top - 1 || y0 > u.bbox.top + u.bbox.height + 1) return;
            ctx.save();
            ctx.strokeStyle = css("--border-control") || "#747E8C";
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
    ovChartEntry = { chart, host: ovCard, height: 240 };
    activeCharts.push(ovChartEntry);
  }
  // The alignment and the metric shown change what the figure and the
  // commands must say about them.
  function overlayChanged() {
    rebuildOverlay();
    rebuildRecreate();
    updateFigureScope();
  }

  // Place per-run dot plots after the Runs table and Telemetry overlay.
  main.appendChild(dotCard);

  // What differs between the runs: open by default when confounders or other
  // differing settings exist; folded cleanly when runs agree on all other settings.
  const mxFold = makeFoldCard("What differs between the runs", "What differs between the runs", false);
  const mxCard = mxFold.card;
  const mxCount = el("span", "pill pill-neutral");
  mxFold.tools.appendChild(mxCount);
  const mxBody = el("div");
  mxFold.body.appendChild(mxBody);
  main.appendChild(mxCard);
  let mxInitialized = false;
  const mxOpen = { outcome: false, rest: false };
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

  function rowReading(row) {
    if (!row.differs_among_included) return { text: row.differs_only_via_excluded ? "differs only in runs not counted" : "identical" };
    if (row.role === "uncontrolled_confounder") return { text: ROLE_READING[row.role], glyph: "▲" };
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
  function matrixRow(row, flat, cols) {
    const shown = cols || columns;
    const confounder = row.role === "uncontrolled_confounder" && row.differs_among_included;
    const tr = el("tr", confounder ? "row-confounder" : (row.role === "primary_factor" ? "row-factor" : ""));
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
    shown.forEach((idx, at) => {
      const v = row.values[idx];
      const cls = "mono" + (!flat && columnGroups.length && groupStarts.has(at) ? " lvl-start" : "");
      const isHexDigest = !flat && v != null && /^[0-9a-f]{64}$/i.test(String(v));
      const td = (v != null && String(v).indexOf("/") >= 0)
        ? el("td", cls)
        : el("td", cls, v == null ? ND : (isHexDigest ? (String(v).slice(0, 16) + "…") : v));
      if (v != null && String(v).indexOf("/") >= 0) td.appendChild(pathEl(null, v));
      if (isHexDigest) td.title = String(v);
      tr.appendChild(td);
    });
    return tr;
  }
  function rebuildMatrix() {
    const rows = analysis.factor_rows || [];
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
    mxCount.className = "pill " + (analysis.confounder_count > 0 ? "pill-warn" : (factor && others === 0 ? "pill-ok" : "pill-neutral"));
    if (!mxInitialized) {
      mxInitialized = true;
      mxFold.details.open = analysis.confounder_count > 0 || (factor ? others > 0 : settings.length > 0) || showAllRunDiffs;
    } else if (analysis.confounder_count > 0) {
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
    mxBody.appendChild(scroller);
  }

  // Reproduce: the commands that write this report again, the command for
  // the runs counted now, and the analysis shown as a file.
  const command = String(payload.cli_command || "");
  const cuts = [" --html ", " --svg "].map(flag => command.indexOf(flag)).filter(at => at >= 0);
  const commandBase = cuts.length ? command.slice(0, Math.min.apply(null, cuts)) : command;
  // A command that copies itself when clicked; it is written out in full,
  // job IDs included, and wraps.
  function commandButton(label, text) {
    const b = el("button", "qcmd");
    b.type = "button";
    b.setAttribute("aria-label", "Copy command: " + label);
    const h = el("span", "qcmd-head");
    h.appendChild(el("span", null, label));
    const copyLbl = el("span", "qcmd-copy", "Copy");
    h.appendChild(copyLbl);
    b.appendChild(h);
    b.appendChild(el("code", null, text));
    b.addEventListener("click", () => copyText(text, copyLbl));
    return b;
  }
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
      overlay: { anchor: anchor, metric: overlayMetric.key },
      verdict: shownVerdict(),
      contrasts: analysis.contrasts || [],
      aggregates: analysis.aggregates || [],
      confounders: analysis.confounders || [],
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
    const viewChanged = anchor !== ov.anchor_label || overlayMetric !== OVERLAY_METRICS[0] || !pair.isDefault;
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
        list.appendChild(commandButton("Report of the " + counted.length + " runs counted now", cmd + " --html selection.html"));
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
    if (anchor !== ov.anchor_label || overlayMetric !== OVERLAY_METRICS[0]) {
      const steps = [];
      if (anchor !== ov.anchor_label) steps.push("set t = 0 at " + anchorPhrase(anchor));
      if (overlayMetric !== OVERLAY_METRICS[0]) steps.push("choose " + overlayMetric.label);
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
        ["Run matrix as JSON: runs, differing fields and phases, without the analysis", commandBase + " --format json"]]
      : [["This report", command]];
    const quickBar = el("div", "cmd-list");
    for (const pair of quick) quickBar.appendChild(commandButton(pair[0], pair[1]));
    cmdFold.body.appendChild(quickBar);
    recreateHost = el("div", "recreate");
    cmdFold.body.appendChild(recreateHost);
    const download = el("button", "btn btn-sm", "Download the analysis shown (JSON)");
    download.type = "button";
    download.title = "The runs counted, the reference, every contrast, summary and the verdict as this page shows them, with the per-run values they come from.";
    download.addEventListener("click", () => saveFile(JSON.stringify(analysisDocument(), null, 2) + "\n", "application/json;charset=utf-8", "hpc-compose-comparison-analysis.json"));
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
    main.appendChild(cmdCard);
  }
  const cmpCustodyCard = renderComparisonChainOfCustody(model);
  if (cmpCustodyCard) main.appendChild(cmpCustodyCard);

  // Table view: the same comparison as plain tables, with raw numbers.
  const tHost = document.getElementById("hpc-table-view");
  function plainTable(headers, bodyRows) {
    const tbl = el("table", "cmp-table");
    const thead = el("thead");
    const hr = el("tr");
    for (const h of headers) hr.appendChild(el("th", null, h));
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = el("tbody");
    for (const cells of bodyRows) {
      const tr = el("tr");
      for (const cell of cells) tr.appendChild(el("td", cell[1] || null, cell[0]));
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    return tbl;
  }
  function rebuildTableView() {
    tHost.textContent = "";
    tHost.appendChild(el("h2", null, "Comparison as tables"));
    const countedIds = runs.filter((_, idx) => selection[idx]).map(r => r.job_id);
    const leftOut = runs.filter((_, idx) => !selection[idx]).map(r => r.job_id);
    const pair = shownPair();
    tHost.appendChild(el("p", "table-scope", (isDefaultSelection() ? "Default set: " : "Exploratory selection, computed by the report page: ")
      + countedNow() + " of " + total + " runs counted (" + (countedIds.join(", ") || "none") + ")"
      + (leftOut.length ? "; not counted: " + leftOut.join(", ") : "")
      + (pair.reference != null ? ". Reference: " + levelLabel(pair.reference) : "") + "."));
    const num = v => [rawNumber(v), "num"];
    tHost.appendChild(el("h3", "section-title", "Runs"));
    tHost.appendChild(plainTable(
      ["Job", factorName, "Counted", "State", "Telemetry uptime (%)", "Wall time (s)", "GPU energy (Wh)", "GPU utilization (%)", "Idle GPU time (GPU-s)", "Time to ready (s)", "Peak VRAM (GiB)", "Note"],
      runs.map((r, idx) => [
        [r.job_id, "mono"], [r.factor_value == null ? ND : r.factor_value, "mono"], [selection[idx] ? "yes" : "no"], [r.scheduler_state || ND, "mono"],
        [r.coverage_ratio == null ? ND : fixedText(formatUptimePctFloor(r.coverage_ratio * 100, 0), 1), "num"], num(r.wall_seconds),
        [(r.gpu_energy_wh != null && r.gpu_energy_evidence === "lower_bound" ? GE + " " : "") + rawNumber(r.gpu_energy_wh), "num"], num(r.gpu_util_mean_pct),
        [(r.idle_gpu_seconds != null && r.idle_gpu_evidence === "lower_bound" ? GE + " " : "") + rawNumber(r.idle_gpu_seconds), "num"], num(r.time_to_ready_s), num(r.peak_vram_gib),
        [runNote(r, idx), "note"]
      ])));
    const contrasts = analysis.contrasts || [];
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
            [c.hedges_g != null ? signedText(c.hedges_g, 2) : (c.n_base >= 2 && c.n_treat >= 2 ? "undefined (no spread)" : ND), "num"], [c.confounded ? "yes" : "no"]
          ];
        })));
    }
    tHost.appendChild(el("h3", "section-title", "Summary per group of runs"));
    tHost.appendChild(plainTable(
      ["Metric", "Group", "Runs counted", "Mean", "95 % CI half-width", "Min", "Max", "Summary"],
      (analysis.aggregates || []).map(a => {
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
      for (const row of (analysis.factor_rows || [])) body.appendChild(matrixRow(row, true, cols));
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

  // The paper figure: the deterministic figure of the default set that print,
  // Print Preview and Export use, two columns or one column wide. It does not
  // follow the selection, the alignment, the metric or the level pair chosen
  // here, and says so wherever it is offered.
  const printFigure = document.getElementById("hpc-print-figure");
  const paperCaption = printFigure ? printFigure.querySelector(".paper-caption") : null;
  const figureSize = svgText => {
    const units = /viewBox="0 0 ([0-9.]+) /.exec(svgText || "");
    const mm = /width="([0-9.]+)mm"/.exec(svgText || "");
    return { units: units ? Number(units[1]) : 720, mm: mm ? Number(mm[1]) : 178 };
  };
  const FIGURES = [
    { id: "full", label: "Two columns", svg: payload.paper_svg || "" },
    { id: "column", label: "One column", svg: payload.paper_svg_column || "" }
  ].filter(f => f.svg).map(f => Object.assign(f, figureSize(f.svg)));
  let figure = FIGURES[0];
  // Points at which `units` of figure text print at the figure's own width.
  const printedPt = units => fixedText(units * figure.mm / figure.units * 72 / 25.4, 1);
  let scopeNote = null;
  if (printFigure) {
    scopeNote = el("p", "scope-print-note");
    printFigure.querySelector(".paper-mat").appendChild(scopeNote);
  }
  exportFigure = () => ({
    svg: figure.svg,
    name: "hpc-compose-comparison-default-" + countedDefault + "-runs-" + figure.mm + "mm.svg"
  });
  function updateFigureScope() {
    if (!printFigure) return;
    const pair = shownPair();
    const changes = [];
    if (!isDefaultSelection()) changes.push("counts " + countedNow() + " of " + total + " runs");
    if (!pair.isDefault) changes.push("compares " + levelLabel(pair.treatment) + " with the reference");
    if (anchor !== ov.anchor_label) changes.push("aligns traces at " + anchorPhrase(anchor));
    if (overlayMetric !== OVERLAY_METRICS[0]) changes.push("shows " + overlayMetric.label + " over time");
    printFigure.classList.toggle("scope-mismatch", !isDefaultSelection());
    printFigure.classList.toggle("fig-one-column", figure.id === "column");
    const exportButton = document.getElementById("hpc-export-svg");
    if (exportButton) {
      exportButton.textContent = "Export default figure · " + countedDefault + " runs";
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
        + ". Print and Export use this figure."));
      paperCaption.appendChild(el("p", "fig-line", "Placed " + figure.mm + " mm wide, its axis labels print at " + printedPt(11) + " pt, the smallest text at "
        + printedPt(10) + " pt and the title at " + printedPt(14) + " pt."));
      if (changes.length) {
        paperCaption.appendChild(el("p", "fig-line fig-warn", "▲ This page now " + joinAnd(changes) + "; the figure does not. Reproduce lists the command for the runs counted now."));
      }
    }
    if (scopeNote) {
      scopeNote.textContent = "Figure left out of this printout: it shows the default set of " + countedDefault + " counted runs, while the tables above count "
        + countedNow() + " (" + runs.filter((_, idx) => selection[idx]).map(r => r.job_id).join(", ") + "). Reset to the default set to print both, or export the default figure.";
    }
  }

  // Everything that depends on the counted runs.
  function refresh() {
    analysis = isDefaultSelection() ? defaultAnalysis : analyzeComparison(model, selection);
    renderVerdict();
    renderSelectionBar();
    renderPairBar();
    renderTiles();
    rebuildLevels();
    rebuildDots();
    renderRunNotes();
    rebuildOverlay();
    rebuildMatrix();
    rebuildTableView();
    rebuildRecreate();
    updateFigureScope();
  }
  // Everything that depends on the level pair shown.
  function refreshPair() {
    renderVerdict();
    renderPairBar();
    renderTiles();
    rebuildLevels();
    rebuildDots();
    rebuildTableView();
    rebuildRecreate();
    updateFigureScope();
  }
  refresh();
}

if (payload.mode === "comparison") renderComparison(payload.model);
else if (payload.mode === "single_run") renderSingleRun(payload.model);
})();
"##;

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::report::comparison::load_comparison_model_from_archive;
    use crate::report::series::load_single_run_model_from_archive_with_options;
    use crate::report::test_fixtures::{FixtureRun, write_tracked_job};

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
            crate::report::series::ReportSource::Archive("."),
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
        assert!(html.contains(r#"<section id="hpc-verdict" class="verdict hidden no-print""#));
        assert_eq!(
            html,
            single_run_page(archive.path()),
            "output must be byte-for-byte stable"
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
    }

    #[test]
    fn toolbar_groups_print_and_export_in_one_menu_and_comparison_controls_reach_by_keyboard() {
        let archive = comparison_archive();
        let html = comparison_page(archive.path());
        // Table View stays a button of its own; print and export share one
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
            "\"Declared Idle (GPU-s\" + totalsScope + \")\", \"Undeclared Idle (GPU-s\" + totalsScope + \")\""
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
            crate::report::series::ARCHIVE_ROOT_PLACEHOLDER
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
        let mut run = crate::report::test_fixtures::FixtureRun::new("94001");
        run.gpus = 2;
        crate::report::test_fixtures::write_tracked_job(tmp.path(), &run);
        let mut model = crate::report::series::load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("94001"),
            "bundle-94001",
            false,
        )
        .expect("load model");
        model.chain_of_custody = Some(crate::report::series::ReportChainOfCustody {
            git_sha: Some("abcdef1234567890abcdef1234567890abcdef12".to_string()),
            git_dirty: true,
            git_branch: Some("main".to_string()),
            source_content_hash: Some("11".repeat(32)),
            script_sha256: Some("22".repeat(32)),
            effective_config_sha256: Some("33".repeat(32)),
            services: vec![
                crate::report::series::ReportServiceCustody {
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
                crate::report::series::ReportServiceCustody {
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
        assert!(html.contains("Sealed inside bundle"));
        assert!(html.contains("Verify detached signatures externally via CLI"));
        assert!(html.contains("hpc-compose jobs export --verify "));
        assert!(html.contains("ssh-keygen -Y verify"));
        assert!(html.contains("release-bot@hpc.example"));
        assert!(!html.contains("style=\""), "strict CSP: no inline styles");
        if let Ok(dump_path) = std::env::var("HPC_COMPOSE_DUMP_CUSTODY_HTML") {
            std::fs::write(dump_path, &html).expect("dump custody html");
        }
    }
}
