//! CLI argument-validation guards.
//!
//! `src/cli/commands.rs` is ~3000 lines of clap derive definitions that
//! llvm-cov cannot instrument and the coverage gate excludes, yet the
//! `conflicts_with`/`requires` rules on them are real, user-facing input
//! validation. A dropped rule (e.g. silently allowing `--tree` together
//! with `--dependencies`) would be invisible to coverage. These tests pin the
//! parse-time rejections so such a regression fails loudly.
//!
//! All of these fire during argument parsing, before any file access, so no
//! compose fixture or fake tooling is required.

use crate::support::*;

fn arg_error(args: &[&str]) -> String {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let output = run_cli(tmp.path(), args);
    assert_failure(&output);
    stderr_text(&output)
}

#[test]
fn inspect_rejects_tree_with_dependencies() {
    let stderr = arg_error(&["inspect", "--tree", "--dependencies"]);
    assert!(
        stderr.contains("cannot be used with"),
        "expected a clap conflict error, got: {stderr}"
    );
}

#[test]
fn inspect_rejects_dependencies_format_without_dependencies() {
    let stderr = arg_error(&["inspect", "--dependencies-format", "dot"]);
    assert!(
        stderr.to_lowercase().contains("required"),
        "expected a clap requires error, got: {stderr}"
    );
}

#[test]
fn diff_rejects_against_spec_with_positional_job_ids() {
    let stderr = arg_error(&["diff", "11111", "22222", "--against-spec"]);
    assert!(
        stderr.contains("cannot be used with"),
        "expected a clap conflict error, got: {stderr}"
    );
}

#[test]
fn diff_rejects_against_spec_with_jobs_matrix() {
    let stderr = arg_error(&["diff", "--against-spec", "--jobs", "1,2,3"]);
    assert!(
        stderr.contains("cannot be used with"),
        "expected a clap conflict error, got: {stderr}"
    );
}

#[test]
fn diff_rejects_job_id_without_against_spec() {
    let stderr = arg_error(&["diff", "--job-id", "12345"]);
    assert!(
        stderr.to_lowercase().contains("required"),
        "expected a clap requires error, got: {stderr}"
    );
}

#[test]
fn diff_rejects_fail_on_change_without_against_spec() {
    let stderr = arg_error(&["diff", "--fail-on-change"]);
    assert!(
        stderr.to_lowercase().contains("required"),
        "expected a clap requires error, got: {stderr}"
    );
}

#[test]
fn up_format_requires_detach_or_dry_run() {
    let stderr = arg_error(&["up", "--format", "json"]);
    assert!(
        stderr.to_lowercase().contains("required"),
        "expected a clap requires error, got: {stderr}"
    );
}

#[test]
fn up_watch_queue_conflicts_with_detach_dry_run_and_local() {
    for args in [
        ["up", "--watch-queue", "--detach"].as_slice(),
        ["up", "--watch-queue", "--dry-run"].as_slice(),
        ["up", "--watch-queue", "--local"].as_slice(),
    ] {
        let stderr = arg_error(args);
        assert!(
            stderr.contains("cannot be used with"),
            "expected a clap conflict error for {args:?}, got: {stderr}"
        );
    }
}

#[test]
fn up_queue_warn_after_requires_watch_queue() {
    let stderr = arg_error(&["up", "--queue-warn-after", "5m"]);
    assert!(
        stderr.to_lowercase().contains("required"),
        "expected a clap requires error, got: {stderr}"
    );
}

// The following pin runtime (dispatch-time) `bail!` cross-flag guards in
// `src/commands/mod.rs`, which are not clap-native but still fire before any
// file access, so they need no fixture either.

#[test]
fn explicit_color_policy_controls_help_and_parse_errors() {
    let tmp = tempfile::tempdir().expect("tmpdir");

    let help_always = run_cli(tmp.path(), &["--color", "always", "watch", "--help"]);
    assert_success(&help_always);
    assert!(stdout_text(&help_always).contains("\u{1b}["));

    let help_never = run_cli(tmp.path(), &["--color", "never", "watch", "--help"]);
    assert_success(&help_never);
    assert!(!stdout_text(&help_never).contains("\u{1b}["));

    let error_always = run_cli(
        tmp.path(),
        &["--color", "always", "definitely-not-a-command"],
    );
    assert_failure(&error_always);
    assert!(stderr_text(&error_always).contains("\u{1b}["));

    let error_never = run_cli(
        tmp.path(),
        &["--color", "never", "definitely-not-a-command"],
    );
    assert_failure(&error_never);
    assert!(!stderr_text(&error_never).contains("\u{1b}["));

    let diagnostic_always = run_cli(
        tmp.path(),
        &["--color", "always", "validate", "-f", "missing.yaml"],
    );
    assert_failure(&diagnostic_always);
    assert!(stderr_text(&diagnostic_always).contains("\u{1b}["));

    let diagnostic_never = run_cli(
        tmp.path(),
        &["--color", "never", "validate", "-f", "missing.yaml"],
    );
    assert_failure(&diagnostic_never);
    assert!(!stderr_text(&diagnostic_never).contains("\u{1b}["));

    let forwarded_always = run_cli_with_env(
        tmp.path(),
        &[
            "run",
            "-f",
            "missing.yaml",
            "service",
            "--",
            "child",
            "--color=always",
        ],
        &[("NO_COLOR", "1"), ("TERM", "dumb")],
    );
    assert_failure(&forwarded_always);
    assert!(
        !stderr_text(&forwarded_always).contains("\u{1b}["),
        "a child command's --color flag must not control hpc-compose diagnostics"
    );

    let explicit_always_with_forwarded_never = run_cli_with_env(
        tmp.path(),
        &[
            "--color",
            "always",
            "run",
            "-f",
            "missing.yaml",
            "service",
            "--",
            "child",
            "--color=never",
        ],
        &[("NO_COLOR", "1"), ("TERM", "dumb")],
    );
    assert_failure(&explicit_always_with_forwarded_never);
    assert!(
        stderr_text(&explicit_always_with_forwarded_never).contains("\u{1b}["),
        "the explicit hpc-compose color policy must win over forwarded argv"
    );

    let forwarded_without_separator = run_cli_with_env(
        tmp.path(),
        &[
            "run",
            "-f",
            "missing.yaml",
            "service",
            "child",
            "--color=always",
        ],
        &[("NO_COLOR", "1"), ("TERM", "dumb")],
    );
    assert_failure(&forwarded_without_separator);
    assert!(
        !stderr_text(&forwarded_without_separator).contains("\u{1b}["),
        "trailing child argv accepted without -- must not control runtime diagnostics"
    );

    let explicit_with_unseparated_child_flag = run_cli_with_env(
        tmp.path(),
        &[
            "--color",
            "always",
            "run",
            "-f",
            "missing.yaml",
            "service",
            "child",
            "--color=never",
        ],
        &[("NO_COLOR", "1"), ("TERM", "dumb")],
    );
    assert_failure(&explicit_with_unseparated_child_flag);
    assert!(
        stderr_text(&explicit_with_unseparated_child_flag).contains("\u{1b}["),
        "the parsed parent policy must win over unseparated trailing child argv"
    );
}

#[test]
fn effective_locale_controls_runtime_diagnostic_unicode() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let output = run_cli_with_env(
        tmp.path(),
        &["--color", "never", "validate", "-f", "missing.yaml"],
        &[
            ("LC_ALL", "C"),
            ("LC_CTYPE", "en_US.UTF-8"),
            ("LANG", "en_US.UTF-8"),
        ],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(
        !stderr.contains('×'),
        "LC_ALL=C must select ASCII diagnostics"
    );
    assert!(
        !stderr.contains('│'),
        "LC_ALL=C must select ASCII diagnostics"
    );
    assert!(stderr.contains("x compose spec not found"));
}

#[test]
fn complete_values_cli_covers_all_kinds_prefix_filter_and_multi_file_reset() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let settings = tmp.path().join(".hpc-compose/settings.toml");
    std::fs::create_dir_all(settings.parent().expect("settings dir")).expect("mkdir");
    std::fs::write(
        &settings,
        r#"
version = 1
[profiles.dev]
[profiles.prod]
[resource_profiles.gpu-a100]
partition = "gpu-fast"
gpus = 1
[resource_profiles.cpu-only]
partition = "cpu-std"
"#,
    )
    .expect("write settings");

    let base = tmp.path().join("base.yaml");
    let overlay = tmp.path().join("overlay.yaml");
    std::fs::write(
        &base,
        "services:\n  db:\n    image: alpine\n  api:\n    image: alpine\n",
    )
    .expect("write base");
    std::fs::write(
        &overlay,
        "services:\n  db: !reset\n  worker:\n    image: alpine\n",
    )
    .expect("write overlay");

    // Profile with prefix filter
    let profiles = run_cli(
        tmp.path(),
        &["__complete-values", "--kind", "profile", "--prefix", "p"],
    );
    assert_success(&profiles);
    assert_eq!(stdout_text(&profiles), "prod\n");

    // Resources
    let resources = run_cli(tmp.path(), &["__complete-values", "--kind=resources"]);
    assert_success(&resources);
    assert_eq!(stdout_text(&resources), "cpu-only\ngpu-a100\n");

    // Partition with prefix
    let partitions = run_cli(
        tmp.path(),
        &["__complete-values", "--kind", "partition", "--prefix=gpu"],
    );
    assert_success(&partitions);
    assert_eq!(stdout_text(&partitions), "gpu-fast\n");

    // Service across multi-file -f with !reset
    let services = run_cli(
        tmp.path(),
        &[
            "__complete-values",
            "--kind",
            "service",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
        ],
    );
    assert_success(&services);
    assert_eq!(stdout_text(&services), "api\nworker\n");
}
