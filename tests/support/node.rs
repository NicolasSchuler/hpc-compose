use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output};

/// Environment variable that allows the browser-parity tests to be skipped
/// on a machine without Node.js; it takes effect when set to `1`.
pub(crate) const SKIP_NODE_TESTS_ENV: &str = "HPC_COMPOSE_SKIP_NODE_TESTS";

/// Runs `script` in Node.js for a browser-parity test: a test that runs the
/// JavaScript of the HTML report outside a browser and compares it with what
/// the CLI computes.
///
/// With Node.js installed the script runs and its finished process is
/// returned. Without it the check must not pass unnoticed, so the call
/// panics with a message that says Node.js is required and names
/// [`SKIP_NODE_TESTS_ENV`]. Only when that variable is set to `1` does the
/// call return `None` instead, after writing one line to stderr that names
/// the skipped test (`test_name`); the caller then returns without running
/// the check.
pub(crate) fn run_node_script(test_name: &str, script: &Path) -> Option<Output> {
    let skip_allowed = std::env::var(SKIP_NODE_TESTS_ENV).is_ok_and(|value| value == "1");
    // The stderr of the process itself, not `eprintln!`: the test harness
    // holds back what a passing test prints through the macro, and a check
    // that did not run has to stay visible.
    run_node_script_with(
        "node",
        skip_allowed,
        &mut std::io::stderr(),
        test_name,
        script,
    )
}

/// [`run_node_script`] with the name of the Node.js program, the skip
/// decision and the stream of the skip notice passed in, so that a test can
/// reach each of its three outcomes without changing `PATH` or the
/// environment of the test process.
pub(crate) fn run_node_script_with(
    node_program: &str,
    skip_allowed: bool,
    skip_notice: &mut dyn Write,
    test_name: &str,
    script: &Path,
) -> Option<Output> {
    match Command::new(node_program).arg(script).output() {
        Ok(output) => Some(output),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if !skip_allowed {
                panic!(
                    "Node.js is required for the browser-parity tests: {test_name} runs the \
                     JavaScript of the HTML report in `{node_program}`, which was not found on \
                     PATH. Install Node.js, or set {SKIP_NODE_TESTS_ENV}=1 to skip these tests \
                     on a machine without it."
                );
            }
            let _ = writeln!(
                skip_notice,
                "skipped {test_name}: Node.js (`{node_program}`) is not installed and \
                 {SKIP_NODE_TESTS_ENV}=1 is set, so this browser-parity check did not run"
            );
            None
        }
        Err(err) => panic!("{test_name}: failed to start `{node_program}`: {err}"),
    }
}

/// The text inside the `<script id="{id}" …>` element of a rendered report
/// page: the page script (`hpc-report-app`) or its data (`hpc-report-data`).
pub(crate) fn tag_body<'a>(html: &'a str, id: &str) -> &'a str {
    let open = format!("<script id=\"{id}\"");
    let after_open = &html[html.find(&open).unwrap_or_else(|| panic!("missing {open}"))..];
    let body = &after_open[after_open.find('>').expect("end of opening tag") + 1..];
    &body[..body.find("</script>").expect("closing tag")]
}

/// Runs `script` after the page script in Node.js and returns what it prints
/// as JSON. `None` means Node.js is not installed and the browser-parity
/// tests may be skipped (see [`run_node_script`], which has then named
/// `test_name` on stderr): the calling test returns without its check.
pub(crate) fn run_in_node(
    test_name: &str,
    dir: &Path,
    name: &str,
    app_js: &str,
    script: &str,
) -> Option<serde_json::Value> {
    let runner = dir.join(format!("{name}.cjs"));
    fs::write(&runner, format!("{app_js}\n{script}\n")).expect("write node script");
    let out = run_node_script(test_name, &runner)?;
    assert!(
        out.status.success(),
        "node failed for {name}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Some(
        serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|err| panic!("{name}: node printed no JSON ({err})")),
    )
}

/// Replaces every spelling of the directory a bundle sits in with the
/// `<archive-root>` placeholder a report states instead, in all strings of
/// `value`.
pub(crate) fn state_bundle_dir_as_archive_root(
    value: &mut serde_json::Value,
    spellings: &[String],
) {
    match value {
        serde_json::Value::String(text) => {
            for spelling in spellings {
                if text.contains(spelling.as_str()) {
                    *text = text.replace(spelling.as_str(), "<archive-root>");
                }
            }
        }
        serde_json::Value::Array(items) => items
            .iter_mut()
            .for_each(|item| state_bundle_dir_as_archive_root(item, spellings)),
        serde_json::Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| state_bundle_dir_as_archive_root(field, spellings)),
        _ => {}
    }
}

fn sha256_base64_for_test(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let digest = Sha256::digest(bytes);
    let mut out = String::new();
    for chunk in digest.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let t = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((t >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((t >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((t >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(t & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Verifies offline HTML report CSP hashes, zero CDN/network primitives, and
/// MIT attribution.
pub(crate) fn assert_zero_cdn_and_valid_csp(html: &str) {
    assert!(
        html.contains("default-src 'none'"),
        "HTML must enforce CSP default-src 'none'"
    );
    assert!(html.contains("base-uri 'none'"));
    assert!(html.contains("form-action 'none'"));
    assert!(
        html.contains("Leon Sorokin"),
        "must preserve uPlot MIT attribution"
    );
    assert!(html.contains("The MIT License (MIT)"));

    let uplot_body = tag_body(html, "hpc-uplot-lib");
    let app_body = tag_body(html, "hpc-report-app");
    let expected_uplot = format!("'sha256-{}'", sha256_base64_for_test(uplot_body.as_bytes()));
    let expected_app = format!("'sha256-{}'", sha256_base64_for_test(app_body.as_bytes()));
    assert!(
        html.contains(&expected_uplot),
        "CSP script-src missing exact uPlot sha256 {expected_uplot}"
    );
    assert!(
        html.contains(&expected_app),
        "CSP script-src missing exact app sha256 {expected_app}"
    );

    for forbidden in [
        "<script src=",
        "<link rel=\"stylesheet\"",
        "@import",
        "fetch(",
        "XMLHttpRequest",
        "WebSocket(",
        "EventSource(",
    ] {
        assert!(
            !html.contains(forbidden),
            "offline HTML must not contain network primitive `{forbidden}`"
        );
    }
    for (idx, _) in html.match_indices("http") {
        let slice = &html[idx..];
        if slice.starts_with("http://") || slice.starts_with("https://") {
            assert!(
                slice.starts_with("http://www.w3.org/2000/svg")
                    || slice.starts_with("https://github.com/leeoniya/uPlot"),
                "unexpected external URL in offline HTML: {}",
                &slice[..slice.len().min(60)]
            );
        }
    }
}
