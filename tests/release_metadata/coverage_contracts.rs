use std::fs;
use std::path::{Path, PathBuf};

use crate::support::repo_root;

const PINNED_BROAD_COVERAGE_REGEX: &str = "(^|/)commands/runtime/|(^|/)output/mod\\.rs$|(^|/)term\\.rs$|(^|/)progress\\.rs$|(^|/)manpages\\.rs$|(^|/)main\\.rs$|(^|/)cli/";
const PINNED_STRICT_COVERAGE_REGEX: &str = "(^|/)cli/commands/|(^|/)main\\.rs$";

#[test]
fn coverage_gate_strict_and_broad_run_in_both_justfile_and_ci() {
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let ci_workflow =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");

    let strict_floor = format!("--ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}'");
    let broad_core_gate = format!("--ignore-filename-regex '{PINNED_BROAD_COVERAGE_REGEX}'");

    // Both gates must run in CI AND be mirrored by `just release-check`, so a green
    // `just ci` cannot hide a core-logic coverage regression that only the broad
    // 95/94/93 gate (CI Coverage job) would catch. CONTRIBUTING promises "the just
    // recipes mirror the main CI gates"; this keeps that promise honest.
    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(&strict_floor),
            "{label} should enforce the strict whole-crate coverage floor (94/93/92)"
        );
        assert!(
            content.contains(&broad_core_gate),
            "{label} should enforce the anchored broad core-logic coverage gate (95/94/93)"
        );
    }
}

/// Collapse a shell snippet to a single canonical line so the same pinned
/// literal matches both the one-line `justfile` recipe and the backslash-
/// continued multi-line `ci.yml` step. Line-continuation `\` + newline pairs
/// are dropped first (the coverage regexes themselves only ever use `\.`/`\$`,
/// never `\` immediately before a newline), then all remaining whitespace runs
/// collapse to single spaces.
fn normalize_shell_command(content: &str) -> String {
    content
        .replace("\\\r\n", " ")
        .replace("\\\n", " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn coverage_gate_exclusion_lists_are_pinned_verbatim() {
    // The exclusion list is the load-bearing part of each gate: every file added
    // to it silently shrinks the coverage denominator. These literals are pinned
    // on purpose. Any addition/removal is a DELIBERATE, REVIEWED decision --
    // update this test in the SAME PR that changes the gate and justify the
    // exclusion in the commit message. Do not "just make the test pass".
    let broad_exclusion = format!("--ignore-filename-regex '{PINNED_BROAD_COVERAGE_REGEX}'");
    let strict_exclusion = format!("--ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}'");

    let justfile = normalize_shell_command(
        &fs::read_to_string(repo_root().join("justfile")).expect("read justfile"),
    );
    let ci_workflow = normalize_shell_command(
        &fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml"),
    );

    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(&broad_exclusion),
            "{label} broad-gate exclusion list drifted from the pinned value. If this \
             was intentional, update coverage_gate_exclusion_lists_are_pinned_verbatim \
             in this PR and justify the exclusion change in the commit message."
        );
        assert!(
            content.contains(&strict_exclusion),
            "{label} strict-gate exclusion list drifted from the pinned value. If this \
             was intentional, update coverage_gate_exclusion_lists_are_pinned_verbatim \
             in this PR and justify the exclusion change in the commit message."
        );
    }
}

#[test]
fn coverage_gate_thresholds_are_pinned_against_silent_lowering() {
    // Pin each gate's exclusion regex TOGETHER WITH its numeric floors as one
    // contiguous command, so silently lowering a `--fail-under-*` threshold (or
    // attaching the wrong regex to a set of floors) breaks the build. To
    // deliberately RAISE a floor (ratcheting is future work), update only the
    // pinned numbers below -- that is the sole intended edit to this test.
    let broad_gate = format!(
        "--ignore-filename-regex '{PINNED_BROAD_COVERAGE_REGEX}' --fail-under-lines 95 --fail-under-regions 94 --fail-under-functions 93"
    );
    let strict_gate = format!(
        "--ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}' --fail-under-lines 94 --fail-under-regions 93 --fail-under-functions 92"
    );
    let prod_only_gate = format!(
        "python3 scripts/check_coverage.py lcov.info --ignore-filename-regex '{PINNED_STRICT_COVERAGE_REGEX}' --fail-under-lines 94 --fail-under-functions 92 --write-filtered lcov.prod.info --by-module"
    );

    let bar_prod_gate =
        "--repo-root companions/hpc-compose-bar --fail-under-lines 94 --fail-under-functions 90";
    let mcp_prod_gate =
        "--repo-root companions/hpc-compose-mcp --fail-under-lines 94 --fail-under-functions 88";

    let justfile_raw = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let ci_raw =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");
    let justfile = normalize_shell_command(&justfile_raw);
    let ci_workflow = normalize_shell_command(&ci_raw);

    for (label, content) in [("justfile", &justfile), ("ci.yml", &ci_workflow)] {
        assert!(
            content.contains(&broad_gate),
            "{label} broad gate must keep floors lines>=95/regions>=94/functions>=93 on \
             its pinned exclusion regex; a threshold was lowered or the regex changed. \
             Raising a floor is fine -- update the pinned numbers here in the same PR."
        );
        assert!(
            content.contains(&strict_gate),
            "{label} strict gate must keep floors lines>=94/regions>=93/functions>=92 on \
             its pinned exclusion regex; a threshold was lowered or the regex changed. \
             Raising a floor is fine -- update the pinned numbers here in the same PR."
        );
        assert!(
            content.contains(&prod_only_gate),
            "{label} production-only coverage gate must keep lines>=94, functions>=92, \
             and --write-filtered lcov.prod.info on its pinned exclusion regex; \
             a threshold was lowered or the flags changed."
        );
        assert!(
            content.contains(bar_prod_gate),
            "{label} must enforce hpc-compose-bar production-only coverage floors lines>=94/functions>=90"
        );
        assert!(
            content.contains(mcp_prod_gate),
            "{label} must enforce hpc-compose-mcp production-only coverage floors lines>=94/functions>=88"
        );
    }

    for artifact_path in [
        "lcov.prod.info",
        "target/lcov-bar.prod.info",
        "target/lcov-mcp.prod.info",
    ] {
        assert!(
            ci_raw.contains(artifact_path),
            "CI coverage job should upload the filtered production-only {artifact_path} artifact"
        );
    }
}

#[test]
fn companion_rustdoc_swift_warnings_and_ruff_gates_stay_in_sync() {
    let justfile = fs::read_to_string(repo_root().join("justfile")).expect("read justfile");
    let ci_raw =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read ci.yml");

    for companion in ["companions/hpc-compose-bar", "companions/hpc-compose-mcp"] {
        assert!(
            justfile.contains(&format!(
                "(cd {companion} && RUSTDOCFLAGS=\"-D warnings\" cargo doc --locked --no-deps)"
            )),
            "justfile docs-check should enforce rustdoc -D warnings on {companion}"
        );
        assert!(
            ci_raw.contains(&format!("(cd {companion} && cargo doc --locked --no-deps)")),
            "ci.yml docs job should enforce rustdoc -D warnings on {companion}"
        );
    }
    assert!(
        justfile
            .matches("RUSTDOCFLAGS=\"-D warnings\" cargo doc --locked --no-deps")
            .count()
            >= 4,
        "justfile should run companion rustdoc -D warnings in both companions-check and docs-check"
    );
    assert!(
        ci_raw
            .matches("RUSTDOCFLAGS=\"-D warnings\" cargo doc --locked --no-deps")
            .count()
            >= 2,
        "ci.yml companions job should run rustdoc -D warnings for both companions"
    );

    let swift_cmd = "swift build -Xswiftc -warnings-as-errors && swift test -Xswiftc -warnings-as-errors && swift run hpc-compose-bar-selftest";
    assert!(
        justfile.contains(swift_cmd),
        "justfile companions-check must run Swift build/test with -warnings-as-errors plus selftest"
    );
    assert!(
        ci_raw.contains(swift_cmd),
        "ci.yml macos-authoring must run Swift build/test with -warnings-as-errors plus selftest"
    );

    assert!(
        justfile.contains("ruff check ."),
        "justfile lint must run ruff check ."
    );
    assert!(
        ci_raw.contains("python-lint:")
            && ci_raw.contains("RUFF_SHA256:")
            && ci_raw.contains("ruff check ."),
        "ci.yml must run SHA-256 verified ruff check . in python-lint"
    );
    let ci: serde_norway::Value = serde_norway::from_str(&ci_raw).expect("parse ci.yml");
    let filter_yaml = ci["jobs"]["changes"]["steps"]
        .as_sequence()
        .expect("changes steps")
        .iter()
        .find_map(|step| step.get("with").and_then(|w| w.get("filters")))
        .and_then(serde_norway::Value::as_str)
        .expect("dorny/paths-filter filters string");
    let filters: serde_norway::Value =
        serde_norway::from_str(filter_yaml).expect("parse paths-filter YAML");
    let python_filter: Vec<&str> = filters["python"]
        .as_sequence()
        .expect("python filter list")
        .iter()
        .filter_map(serde_norway::Value::as_str)
        .collect();
    for expected in ["**/*.py", "pyproject.toml"] {
        assert!(
            python_filter.contains(&expected),
            "ci.yml python path filter should watch {expected}; got {python_filter:?}"
        );
    }
}

fn collect_rs_files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    if !dir.is_dir() {
        return;
    }
    for entry in fs::read_dir(dir).expect("read Rust source directory") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_rs_files_under(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn parse_architecture_layers() -> Vec<(String, u8)> {
    let source = fs::read_to_string(repo_root().join("tests/architecture_contracts.rs"))
        .expect("read tests/architecture_contracts.rs");
    let marker = "const LAYERS: &[(&str, u8)] = &[";
    let start = source
        .find(marker)
        .expect("LAYERS table in tests/architecture_contracts.rs")
        + marker.len();
    let end = source[start..]
        .find("];")
        .expect("closing ]; of LAYERS table");
    let entry_re =
        regex::Regex::new(r#"\("([a-z0-9_]+)",\s*(\d+)\)"#).expect("compile layer regex");
    let layers: Vec<(String, u8)> = entry_re
        .captures_iter(&source[start..start + end])
        .map(|caps| {
            (
                caps[1].to_string(),
                caps[2].parse::<u8>().expect("u8 layer"),
            )
        })
        .collect();
    assert!(!layers.is_empty(), "expected non-empty LAYERS table");
    layers
}

#[test]
fn broad_coverage_exclusion_regex_excludes_zero_layer_0_to_2_core_files() {
    let broad_re =
        regex::Regex::new(PINNED_BROAD_COVERAGE_REGEX).expect("compile pinned broad regex");

    // Verify anchored branches do not silently swallow suffix-matching files.
    for must_be_covered in [
        "src/domain.rs",
        "/repo/src/domain.rs",
        "src/bin/gen-manpages.rs",
        "/repo/src/bin/gen-manpages.rs",
        "src/custom_term.rs",
        "src/custom_progress.rs",
        "src/my_cli/mod.rs",
    ] {
        assert!(
            !broad_re.is_match(must_be_covered),
            "broad coverage regex must not exclude {must_be_covered}"
        );
    }
    for must_be_excluded in [
        "src/main.rs",
        "/repo/src/main.rs",
        "src/cli/commands/mod.rs",
        "src/cli/commands/authoring.rs",
        "src/commands/runtime/mod.rs",
        "src/output/mod.rs",
        "src/term.rs",
        "src/progress.rs",
        "src/manpages.rs",
    ] {
        assert!(
            broad_re.is_match(must_be_excluded),
            "broad coverage regex should still exclude {must_be_excluded}"
        );
    }

    let strict_re =
        regex::Regex::new(PINNED_STRICT_COVERAGE_REGEX).expect("compile pinned strict regex");
    for must_match in [
        "src/main.rs",
        "/repo/src/main.rs",
        "src/cli/commands/mod.rs",
        "src/cli/commands/authoring.rs",
    ] {
        assert!(
            strict_re.is_match(must_match),
            "strict coverage regex should exclude {must_match}"
        );
    }
    for must_stay_covered in ["src/domain.rs", "src/cli/mod.rs", "src/commands/mod.rs"] {
        assert!(
            !strict_re.is_match(must_stay_covered),
            "strict coverage regex must not exclude {must_stay_covered}"
        );
    }

    let layers = parse_architecture_layers();
    let src_root = repo_root().join("src");
    let mut violations = Vec::new();
    let mut checked_files = 0usize;

    for (module, layer_idx) in layers {
        // Layer indices in tests/architecture_contracts.rs:
        //   0 = Layer 0 (pure leaves: domain, findings)
        //   1 = Layer 0b (shared primitives; `term` is explicitly excluded by `(^|/)term\.rs$`)
        //   2 = Layer 1 (authoring core: spec, planner, diagnostics, ...)
        //   3 = Layer 2 (runtime/cluster/checks: render, job, cache, ...)
        if layer_idx > 3 || (layer_idx == 1 && module == "term") {
            continue;
        }
        let mut files = Vec::new();
        let file_path = src_root.join(format!("{module}.rs"));
        if file_path.is_file() {
            files.push(file_path);
        }
        collect_rs_files_under(&src_root.join(&module), &mut files);
        assert!(
            !files.is_empty(),
            "Layer 0-2 module `{module}` should have at least one source file under src/"
        );
        for abs_path in files {
            checked_files += 1;
            let rel = abs_path
                .strip_prefix(repo_root())
                .expect("relative to repo root")
                .to_string_lossy()
                .replace('\\', "/");
            let abs_str = abs_path.to_string_lossy().replace('\\', "/");
            if broad_re.is_match(&rel) || broad_re.is_match(&abs_str) {
                violations.push(format!("{rel} (module `{module}`, layer_idx {layer_idx})"));
            }
        }
    }

    assert!(
        checked_files > 50,
        "expected to inspect Layer 0-2 core Rust files, only saw {checked_files}"
    );
    assert!(
        violations.is_empty(),
        "Layer 0-2 core files matched the broad coverage exclusion regex:\n{}",
        violations.join("\n")
    );
}
