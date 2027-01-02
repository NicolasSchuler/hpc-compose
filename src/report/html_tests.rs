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
    let model = load_single_run_model_from_archive_with_options(archive, Some("91001"), ".", false)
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
        html.contains(r#"<section id="hpc-verdict" class="verdict hidden" aria-label="Verdict">"#)
    );
    assert_eq!(
        html,
        single_run_page(archive.path()),
        "output must be byte-for-byte stable"
    );
    // paper SVG is embedded strictly once in `#hpc-svg-host`,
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
        html.contains("<title>hpc-compose · fixture-bench · 2 runs compared by TP_SIZE</title>")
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
        "assets/ports/*.js must stay pure (no DOM/browser globals)"
    );

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));

    // Verify every `.js` file on disk under `assets/ports/` and `assets/app/` is wired into `html.rs`.
    for (dir_rel, expected) in [
        ("src/report/assets/ports", PORTS_JS_FILES),
        ("src/report/assets/app", APP_JS_FILES),
    ] {
        let mut on_disk: Vec<String> = std::fs::read_dir(manifest_dir.join(dir_rel))
            .unwrap_or_else(|err| panic!("read `{dir_rel}`: {err}"))
            .map(|entry| {
                let path = entry.expect("dir entry").path();
                path.strip_prefix(manifest_dir)
                    .expect("relative path")
                    .to_string_lossy()
                    .replace('\\', "/")
            })
            .filter(|p| p.ends_with(".js"))
            .collect();
        on_disk.sort();
        let mut wired: Vec<String> = expected.iter().map(|s| (*s).to_string()).collect();
        wired.sort();
        assert_eq!(
            on_disk, wired,
            "`{dir_rel}` files on disk must match `html.rs` include order list"
        );
    }

    let mut annotations: Vec<(String, usize, String, String)> = Vec::new();
    let mut app_twin_count = 0usize;
    for &js_rel in PORTS_JS_FILES.iter().chain(APP_JS_FILES.iter()) {
        let js_src = std::fs::read_to_string(manifest_dir.join(js_rel))
            .unwrap_or_else(|err| panic!("read `{js_rel}`: {err}"));
        if PORTS_JS_FILES.contains(&js_rel) {
            assert!(
                !js_src.contains("document.") && !js_src.contains("window."),
                "`{js_rel}` must stay pure (no DOM/browser globals)"
            );
        }
        for (idx, line) in js_src.lines().enumerate() {
            let trimmed = line.trim();
            let Some(spec) = trimmed.strip_prefix("// Rust twin:") else {
                continue;
            };
            let spec = spec.trim();
            let Some((rel_path, symbol)) = spec.split_once("::") else {
                panic!(
                    "malformed `// Rust twin:` annotation at {js_rel}:{}: `{trimmed}` (expected `src/<path>::<symbol>`)",
                    idx + 1
                );
            };
            assert!(
                rel_path.starts_with("src/") && rel_path.ends_with(".rs"),
                "unexpected twin path `{rel_path}` at {js_rel}:{}",
                idx + 1
            );
            assert!(
                !symbol.is_empty()
                    && symbol
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "unexpected twin symbol `{symbol}` at {js_rel}:{}",
                idx + 1
            );
            if APP_JS_FILES.contains(&js_rel) {
                app_twin_count += 1;
            }
            annotations.push((
                js_rel.to_string(),
                idx + 1,
                rel_path.to_string(),
                symbol.to_string(),
            ));
        }
    }

    assert!(
        annotations.len() >= 50,
        "expected comprehensive Rust-twin annotations across assets/ports/*.js and assets/app/*.js, found only {}",
        annotations.len()
    );
    assert!(
        app_twin_count >= 1,
        "expected at least one verified `// Rust twin:` annotation in assets/app/*.js"
    );

    let mut cache = std::collections::BTreeMap::<String, String>::new();
    for (js_rel, line_no, rel_path, symbol) in annotations {
        let source = cache.entry(rel_path.clone()).or_insert_with(|| {
            let full_path = manifest_dir.join(&rel_path);
            std::fs::read_to_string(&full_path).unwrap_or_else(|err| {
                panic!("{js_rel}:{line_no} references missing Rust twin file `{rel_path}`: {err}")
            })
        });
        assert!(
            production_source_defines_symbol(source, &symbol),
            "{js_rel}:{line_no} references `{rel_path}::{symbol}`, which was not found as a production item in `{rel_path}`"
        );
    }
}

#[test]
fn report_js_assets_pass_node_syntax_check() {
    use std::io::Write;
    use std::process::Command;

    let skip_allowed = std::env::var("HPC_COMPOSE_SKIP_NODE_TESTS").is_ok_and(|value| value == "1");
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    for &rel_path in PORTS_JS_FILES.iter().chain(APP_JS_FILES.iter()) {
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
        let line_prefix = format!("--{prefix}-");
        for line in REPORT_CSS.lines() {
            assert!(
                !line.trim_start().starts_with(&line_prefix),
                "`{line_prefix}` is set in report.css: `{line}`"
            );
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
    for hex in ["#111820", "#1D1D1F", "#D8DFE8", "#E2E2E7"] {
        assert!(!APP_JS.contains(hex), "{hex} is hardcoded in the script");
    }
}

#[test]
fn paper_mat_pins_light_theme_tokens() {
    let archive = single_run_archive();
    let html = single_run_page(archive.path());
    assert!(
        html.contains(r#"<div class="paper-mat" data-theme="light">"#),
        "paper mat must pin light theme tokens for dark-mode legibility"
    );
}

#[test]
fn printed_page_reads_title_verdict_tiles_figure_tables_provenance_footer() {
    let archive = single_run_archive();
    let mut model =
        load_single_run_model_from_archive_with_options(archive.path(), Some("91001"), ".", false)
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
}

fn find_chrome_binary() -> Option<std::path::PathBuf> {
    if let Ok(explicit) = std::env::var("CHROME_BIN") {
        let path = std::path::PathBuf::from(explicit);
        if path.is_file() {
            return Some(path);
        }
    }
    for candidate in [
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
        "/usr/bin/google-chrome",
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
    ] {
        let path = std::path::PathBuf::from(candidate);
        if path.is_file() {
            return Some(path);
        }
    }
    for bin in ["google-chrome", "chromium", "chromium-browser"] {
        if let Ok(output) = std::process::Command::new("which").arg(bin).output()
            && output.status.success()
        {
            let found = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !found.is_empty() {
                return Some(std::path::PathBuf::from(found));
            }
        }
    }
    None
}

#[test]
fn all_18_report_js_hooks_pass_behavioral_parity_with_v8_coverage() {
    use std::io::Write as _;
    use std::process::Command;

    let skip_allowed = std::env::var("HPC_COMPOSE_SKIP_NODE_TESTS").is_ok_and(|value| value == "1");
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let js_paths: Vec<std::path::PathBuf> = PORTS_JS_FILES
        .iter()
        .chain(APP_JS_FILES.iter())
        .map(|rel| manifest_dir.join(rel))
        .collect();

    let single_dir = single_run_archive();
    let single_model = load_single_run_model_from_archive_with_options(
        single_dir.path(),
        Some("91001"),
        ".",
        false,
    )
    .expect("single-run model");

    let comp_dir = comparison_archive();
    let comp_ids = ["92001".to_string(), "92002".to_string()];
    let comp_model = load_comparison_model_from_archive(
        comp_dir.path(),
        &comp_ids,
        None,
        super::super::series::ReportSource::Archive("."),
    )
    .expect("comparison model");

    let rust_t_cases: Vec<(usize, f64)> = [1, 2, 3, 5, 10, 30, 60, 120]
        .into_iter()
        .map(|df| (df, super::super::comparison::student_t_975(df)))
        .collect();

    let tmp = tempfile::tempdir().expect("tempdir");
    let cov_dir = tmp.path().join("v8-cov");
    std::fs::create_dir_all(&cov_dir).expect("create v8 coverage dir");
    let fixture_path = tmp.path().join("fixtures.json");
    let fixture_json = serde_json::json!({
        "singleModel": single_model,
        "compModel": comp_model,
        "rustTCases": rust_t_cases,
    });
    std::fs::write(
        &fixture_path,
        serde_json::to_string(&fixture_json).expect("serialize fixtures"),
    )
    .expect("write fixtures");

    let runner_path = tmp.path().join("exercise_hooks.cjs");
    let runner_js = r#"
const assert = require("assert");
const fs = require("fs");
const vm = require("vm");

const [fixturePath, ...scriptPaths] = process.argv.slice(2);
for (const scriptPath of scriptPaths) {
  vm.runInThisContext(fs.readFileSync(scriptPath, "utf8"), { filename: scriptPath });
}

const expectedHooks = [
  "__hpcVerifySingleRun",
  "__hpcIntegrateRun",
  "__hpcDecodeIntegratorInput",
  "__hpcFormatGpuTime",
  "__hpcAnalyzeComparison",
  "__hpcAlignOverlay",
  "__hpcAnalysisDifferences",
  "__hpcStudentT975",
  "__hpcFormatDuration",
  "__hpcBeeswarmOffsets",
  "__hpcComputePhaseDeltas",
  "__hpcTileSamplingWithheldReason",
  "__hpcSpanInWindow",
  "__hpcSummaryText",
  "__hpcAxisScale",
  "__hpcAnchorMissingReason",
  "__hpcWithJobs",
  "__hpcIsGeneratedAnnotation",
];
for (const hook of expectedHooks) {
  assert.strictEqual(typeof globalThis[hook], "function", "missing global hook " + hook);
}

const { singleModel, compModel, rustTCases } = JSON.parse(fs.readFileSync(fixturePath, "utf8"));

// 1-3: Single-run decoder, integrator (whole, windowed, partial-node scope), and verifier.
const decoded = globalThis.__hpcDecodeIntegratorInput(singleModel);
assert.ok(Array.isArray(decoded.samples) && decoded.samples.length > 0);
assert.ok(Array.isArray(decoded.events) && decoded.events.length > 0);
const whole = globalThis.__hpcIntegrateRun(decoded.samples, decoded.events, {
  samplerIntervalSeconds: decoded.samplerIntervalSeconds,
  executionSpanRelS: decoded.executionSpanRelS,
  cpuSampleRelS: decoded.cpuSampleRelS,
  legacyCoverageFraction: decoded.legacyCoverageFraction,
});
assert.ok(whole.gpu_energy_wh != null && whole.gpu_energy_wh > 0);
const partialCheck = globalThis.__hpcIntegrateRun(
  decoded.samples,
  [{ ts: 0, collector: "gpu", scope: "batch_node", expected: 2, observed: 1, degraded: true }],
  { samplerIntervalSeconds: 5 }
);
assert.strictEqual(partialCheck.allocation_evidence, "partial_node_scope");
const verified = globalThis.__hpcVerifySingleRun(singleModel);
assert.strictEqual(verified.verified, true, JSON.stringify(verified));
const tamperedEvidence = JSON.parse(JSON.stringify(singleModel));
tamperedEvidence.stats_output.summary.allocation_evidence = "partial_node_scope";
const evidenceMismatch = globalThis.__hpcVerifySingleRun(tamperedEvidence);
assert.strictEqual(evidenceMismatch.verified, false);
assert.ok(evidenceMismatch.diffs.some(d => d.includes("allocation evidence")));

// 4-5: Duration & GPU-time formatters, plus unified energy & middle-ellipsis helpers.
assert.strictEqual(globalThis.__hpcFormatGpuTime(0), "0 GPU-s");
assert.strictEqual(globalThis.__hpcFormatGpuTime(59.6), "1 GPU-min");
assert.strictEqual(globalThis.__hpcFormatGpuTime(9000), "2.5 GPU-h");
assert.strictEqual(globalThis.__hpcFormatGpuTime(-1), "—");
assert.strictEqual(globalThis.__hpcFormatDuration(0), "0s");
assert.strictEqual(globalThis.__hpcFormatDuration(65), "1m 05s");
assert.strictEqual(globalThis.__hpcFormatDuration(3600), "1h");
assert.strictEqual(globalThis.__hpcFormatDuration(90000), "1d 01h");
assert.strictEqual(fmtEnergy(4.25), "4.25 Wh");
assert.strictEqual(fmtEnergy(150), "150.0 Wh");
assert.strictEqual(fmtEnergy(1234), "1.23 kWh");
assert.strictEqual(fmtEnergy(-1), "—");
assert.strictEqual(middleEllipsis("knoten-äöü-07", 8), "knot…-07");

// 6: Student's t critical values match Rust across small and large df.
for (const [df, rustVal] of rustTCases) {
  const jsVal = globalThis.__hpcStudentT975(df);
  assert.ok(Math.abs(jsVal - rustVal) < 1e-6, `df=${df}: js=${jsVal} rust=${rustVal}`);
}

// 7: Beeswarm offsets spread colliding dots within maxOffset and keep distinct dots centered.
const spread = globalThis.__hpcBeeswarmOffsets([10, 10, 10], 6, 12);
assert.strictEqual(spread.length, 3);
assert.strictEqual(spread[0], 0);
assert.ok(spread[1] !== 0 && spread[2] !== 0 && spread[1] === -spread[2]);
assert.ok(spread.every(off => Math.abs(off) <= 12));
assert.deepStrictEqual(globalThis.__hpcBeeswarmOffsets([0, 40, 80], 6, 12), [0, 0, 0]);

// 8-12: Comparison analysis, diff check, overlay alignment, phase deltas, and tile withholding.
const defaultSel = compModel.run_inclusions.map(r => r.included_by_default === true);
const analysis = globalThis.__hpcAnalyzeComparison(compModel, defaultSel);
assert.deepStrictEqual(globalThis.__hpcAnalysisDifferences(compModel, analysis), []);
const badAnalysis = Object.assign({}, analysis, { confounder_count: analysis.confounder_count + 1 });
assert.ok(globalThis.__hpcAnalysisDifferences(compModel, badAnalysis).length > 0);
const overlay = globalThis.__hpcAlignOverlay(compModel, compModel.overlay.anchor_label, defaultSel);
assert.ok(overlay.runs.length > 0);
// Withhold `all_services_ready` when any probed service never reported ready.
const unreadyModel = JSON.parse(JSON.stringify(compModel));
unreadyModel.runs[0].service_lanes = [{ service: "api", status: "running", start_rel_s: 0, ready_rel_s: null, end_rel_s: 60, readiness_probe: true }];
const unreadyOverlay = globalThis.__hpcAlignOverlay(unreadyModel, "all_services_ready", defaultSel);
assert.ok(!unreadyOverlay.runs.some(r => r.job_id === unreadyModel.runs[0].job_id));
const phaseDeltas = globalThis.__hpcComputePhaseDeltas(
  compModel.runs,
  compModel.run_inclusions,
  defaultSel,
  compModel.selected_factor,
  compModel.tolerances
);
assert.ok(Array.isArray(phaseDeltas));
const energySpec = compModel.metric_specs.find(s => s.metric === "gpu_energy_wh");
const comparableWithheld = globalThis.__hpcTileSamplingWithheldReason({
  spec: energySpec,
  runs: compModel.run_inclusions,
  selection: defaultSel,
  baselineLevel: "1",
  treatmentLevel: "2",
  selectedFactor: compModel.selected_factor,
  tol: compModel.tolerances,
});
assert.strictEqual(comparableWithheld, null);
const mismatchRuns = JSON.parse(JSON.stringify(compModel.run_inclusions));
mismatchRuns[0].evidence.sampler_interval_seconds = 5;
mismatchRuns[1].evidence.sampler_interval_seconds = 30;
const mismatchWithheld = globalThis.__hpcTileSamplingWithheldReason({
  spec: energySpec,
  runs: mismatchRuns,
  selection: defaultSel,
  baselineLevel: "1",
  treatmentLevel: "2",
  selectedFactor: compModel.selected_factor,
  tol: compModel.tolerances,
});
assert.ok(typeof mismatchWithheld === "string" && mismatchWithheld.includes("5s vs 30s"));

// 13-18: Window span placement, summary text, axis scale, anchor missing reason, withJobs, annotations.
assert.deepStrictEqual(globalThis.__hpcSpanInWindow(20, 60, 0, 100), { left: 20, width: 40, cutStart: false, cutEnd: false });
assert.deepStrictEqual(globalThis.__hpcSpanInWindow(-10, 50, 0, 100), { left: 0, width: 50, cutStart: true, cutEnd: false });
assert.strictEqual(globalThis.__hpcSpanInWindow(110, 120, 0, 100), null);
assert.strictEqual(globalThis.__hpcSummaryText({ kind: "ci95", mean: 50, hw: 5, lowerBound: false }, v => v.toFixed(0)), "50 ± 5");
assert.strictEqual(globalThis.__hpcSummaryText({ kind: "range", mean: 50, lo: 45, hi: 55, lowerBound: true }, v => v.toFixed(0)), "≥ 45–55");
assert.strictEqual(globalThis.__hpcSummaryText({ notComparable: true }, v => v.toFixed(0)), "not comparable");
assert.deepStrictEqual(globalThis.__hpcAxisScale("gpu_time", 7200), { div: 3600, unit: "GPU-h" });
assert.deepStrictEqual(globalThis.__hpcAxisScale("duration", 600), { div: 60, unit: "min" });
assert.deepStrictEqual(globalThis.__hpcAxisScale("duration", 125), { div: 1, unit: "s" });
assert.strictEqual(
  globalThis.__hpcAnchorMissingReason({ service_lanes: [{ service: "vllm", readiness_probe: true, ready_rel_s: null }] }, "all_services_ready"),
  "vllm never reported ready"
);
assert.strictEqual(globalThis.__hpcAnchorMissingReason({}, "phase:eval"), "no eval phase");
assert.strictEqual(
  globalThis.__hpcWithJobs("hpc-compose diff --jobs 1,2 --html out.html", ["3", "4"]),
  "hpc-compose diff --jobs 3,4 --html out.html"
);
assert.strictEqual(
  globalThis.__hpcWithJobs("hpc-compose diff --jobs 'a'\\''b,c' --html out.html", ["9", "10"]),
  "hpc-compose diff --jobs 9,10 --html out.html"
);
assert.strictEqual(globalThis.__hpcWithJobs("hpc-compose stats --job-id 1", ["2"]), null);
assert.strictEqual(globalThis.__hpcIsGeneratedAnnotation({ provenance: "inferred", kind: "note", author: "alice" }), true);
assert.strictEqual(globalThis.__hpcIsGeneratedAnnotation({ provenance: "observed", kind: "triage", author: "alice" }), true);
assert.strictEqual(globalThis.__hpcIsGeneratedAnnotation({ provenance: "observed", kind: "draft_spec", author: "alice" }), true);
assert.strictEqual(globalThis.__hpcIsGeneratedAnnotation({ provenance: "observed", kind: "note", author: "mcp-agent-bot" }), false);

console.log(JSON.stringify({ exercisedHooks: expectedHooks.length }));
"#;
    std::fs::write(&runner_path, runner_js).expect("write runner");

    let output = match Command::new("node")
        .env("NODE_V8_COVERAGE", &cov_dir)
        .arg(&runner_path)
        .arg(&fixture_path)
        .args(&js_paths)
        .output()
    {
        Ok(out) => out,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if !skip_allowed {
                panic!(
                    "Node.js is required for report JS hook parity & V8 coverage tests: `node` was not found on PATH. \
                     Install Node.js, or set HPC_COMPOSE_SKIP_NODE_TESTS=1 to skip Node checks."
                );
            }
            let _ = writeln!(
                std::io::stderr(),
                "skipped report::html::tests::all_18_report_js_hooks_pass_behavioral_parity_with_v8_coverage: \
                 Node.js (`node`) is not installed and HPC_COMPOSE_SKIP_NODE_TESTS=1 is set"
            );
            return;
        }
        Err(err) => panic!("failed to run node hook parity runner: {err}"),
    };
    assert!(
        output.status.success(),
        "report JS hook parity test failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("valid runner JSON");
    assert_eq!(result["exercisedHooks"], 18);

    // Parse NODE_V8_COVERAGE JSON and verify non-trivial execution across `assets/ports/` and `assets/app/`.
    let mut ports_by_file = std::collections::BTreeMap::<String, (usize, usize)>::new();
    let mut app_by_file = std::collections::BTreeMap::<String, (usize, usize)>::new();
    for entry in std::fs::read_dir(&cov_dir).expect("read v8 coverage dir") {
        let path = entry.expect("cov entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let raw = std::fs::read_to_string(&path).expect("read v8 cov json");
        let parsed: serde_json::Value = serde_json::from_str(&raw).expect("parse v8 cov json");
        for script in parsed["result"].as_array().into_iter().flatten() {
            let url = script["url"]
                .as_str()
                .unwrap_or_default()
                .replace('\\', "/");
            let functions = script["functions"]
                .as_array()
                .map_or(&[][..], Vec::as_slice);
            let total = functions.len();
            let hit = functions
                .iter()
                .filter(|f| {
                    f["ranges"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|r| r["count"].as_u64().unwrap_or(0) > 0)
                })
                .count();
            if url.contains("/assets/ports/") && url.ends_with(".js") {
                let entry = ports_by_file.entry(url).or_insert((0, 0));
                *entry = (entry.0.max(hit), entry.1.max(total));
            } else if url.contains("/assets/app/") && url.ends_with(".js") {
                let entry = app_by_file.entry(url).or_insert((0, 0));
                *entry = (entry.0.max(hit), entry.1.max(total));
            }
        }
    }
    let ports_fns = ports_by_file
        .values()
        .fold((0usize, 0usize), |acc, &(h, t)| (acc.0 + h, acc.1 + t));
    let app_fns = app_by_file
        .values()
        .fold((0usize, 0usize), |acc, &(h, t)| (acc.0 + h, acc.1 + t));
    assert!(
        ports_fns.1 > 0 && ports_fns.0 * 100 / ports_fns.1 >= 50,
        "expected >= 50% V8 function coverage on assets/ports/*.js, got {}/{}",
        ports_fns.0,
        ports_fns.1
    );
    assert!(
        app_fns.1 > 0 && app_fns.0 > 0,
        "expected > 0 V8 functions covered on assets/app/*.js, got {}/{}",
        app_fns.0,
        app_fns.1
    );
    let _ = writeln!(
        std::io::stderr(),
        "NODE_V8_COVERAGE: assets/ports/*.js {}/{} functions ({}%), assets/app/*.js {}/{} functions ({}%)",
        ports_fns.0,
        ports_fns.1,
        ports_fns.0 * 100 / ports_fns.1.max(1),
        app_fns.0,
        app_fns.1,
        app_fns.0 * 100 / app_fns.1.max(1),
    );
}

#[test]
fn headless_chrome_renders_single_run_and_comparison_html_with_zero_errors() {
    use std::io::Write as _;
    use std::process::Command;

    if std::env::var("HPC_COMPOSE_SKIP_CHROME_TESTS").is_ok_and(|value| value == "1") {
        let _ = writeln!(
            std::io::stderr(),
            "skipped report::html::tests::headless_chrome_renders_single_run_and_comparison_html_with_zero_errors: \
             HPC_COMPOSE_SKIP_CHROME_TESTS=1 is set"
        );
        return;
    }
    let Some(chrome) = find_chrome_binary() else {
        let _ = writeln!(
            std::io::stderr(),
            "skipped report::html::tests::headless_chrome_renders_single_run_and_comparison_html_with_zero_errors: \
             Chrome/Chromium binary not found on this host"
        );
        return;
    };

    let tmp = tempfile::tempdir().expect("tempdir");
    let single_archive = single_run_archive();
    let single_html_path = tmp.path().join("single.html");
    std::fs::write(&single_html_path, single_run_page(single_archive.path()))
        .expect("write single.html");

    let comp_archive = comparison_archive();
    let comp_ids = ["92001".to_string(), "92002".to_string()];
    let comp_model = load_comparison_model_from_archive(
        comp_archive.path(),
        &comp_ids,
        None,
        super::super::series::ReportSource::Archive("."),
    )
    .expect("comparison model");
    let comp_html_path = tmp.path().join("comparison.html");
    std::fs::write(
        &comp_html_path,
        render_comparison_html_with_options(
            &comp_model,
            "hpc-compose diff --jobs 92001,92002 --archive-root . --by-phase",
            ComparisonHtmlOptions {
                embedded_in_bundle: false,
                by_phase_focus: true,
            },
        ),
    )
    .expect("write comparison.html");

    let run_chrome = |name: &str, html_path: &Path| -> String {
        let profile_dir = tmp.path().join(format!("profile-{name}"));
        let url = format!("file://{}", html_path.display());
        let output = Command::new(&chrome)
            .args([
                "--headless=new",
                "--disable-gpu",
                "--no-sandbox",
                "--no-first-run",
                "--no-default-browser-check",
                "--enable-logging=stderr",
                "--virtual-time-budget=3000",
                "--dump-dom",
            ])
            .arg(format!("--user-data-dir={}", profile_dir.display()))
            .arg(&url)
            .output()
            .unwrap_or_else(|err| panic!("failed to launch Chrome for {name}: {err}"));
        let stderr = String::from_utf8_lossy(&output.stderr);
        let console_errors: Vec<&str> = stderr
            .lines()
            .filter(|line| line.contains(":CONSOLE:"))
            .collect();
        assert!(
            output.status.success(),
            "headless Chrome failed on {name}:\n{stderr}"
        );
        assert!(
            console_errors.is_empty(),
            "headless Chrome reported console/pageerror/CSP diagnostics on {name}:\n{}",
            console_errors.join("\n")
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    };

    let single_dom = run_chrome("single", &single_html_path);
    assert!(
        single_dom.contains(r#"class="kpi-val""#),
        "single-run DOM must render KPI tiles"
    );
    assert!(
        single_dom.contains("uplot"),
        "single-run DOM must mount uPlot charts"
    );
    assert!(
        single_dom.contains("Files, Logs &amp; Commands"),
        "single-run DOM must render Files, Logs & Commands fold card"
    );

    let comp_dom = run_chrome("comparison", &comp_html_path);
    assert!(
        comp_dom.contains(r#"class="run-hit""#),
        "comparison DOM must render clickable run-hit labels"
    );
    assert!(
        comp_dom.contains("aria-controls="),
        "comparison DOM must render accessible metric tabs with aria-controls"
    );
    let runs_pos = comp_dom.find("<h2>Runs</h2>").expect("Runs section");
    let ov_pos = comp_dom
        .find("<h2>Telemetry over time</h2>")
        .expect("Telemetry over time section");
    let dot_pos = comp_dom
        .find("<h2>Results per run")
        .expect("Results per run section");
    assert!(
        runs_pos < ov_pos && ov_pos < dot_pos,
        "comparison DOM must order Runs -> Telemetry over time -> Results per run"
    );
    assert!(
        comp_dom.contains("What differs between the runs")
            && comp_dom.contains("Reproduce &amp; export"),
        "comparison DOM must render fold cards"
    );
}
