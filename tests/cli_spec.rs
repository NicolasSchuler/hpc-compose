use std::collections::BTreeSet;
use std::fs;
use std::process::Command;

use crate::support::*;
use serde_json::Value;

#[test]
fn validate_and_render_commands_work() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_success(&validate);
    let validate_stdout = stdout_text(&validate);
    assert!(validate_stdout.contains("spec is valid"));
    // Success output points along the authoring -> run funnel, omitting
    // redundant `-f <abs>` when the default ./compose.yaml matches cwd.
    assert!(validate_stdout.contains("Next:"));
    assert!(
        validate_stdout.contains("hpc-compose plan"),
        "{validate_stdout}"
    );
    assert!(
        validate_stdout.contains("hpc-compose up"),
        "{validate_stdout}"
    );
    assert!(
        !validate_stdout.contains(&format!("-f '{}'", compose.display())),
        "default ./compose.yaml should omit redundant absolute -f:\n{validate_stdout}"
    );

    let quiet_validate = run_cli(
        tmpdir.path(),
        &["--quiet", "validate", "-f", compose.to_str().expect("path")],
    );
    assert_success(&quiet_validate);
    assert_eq!(stdout_text(&quiet_validate), "spec is valid\n");

    let validate_json = run_cli(
        tmpdir.path(),
        &[
            "validate",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&validate_json);
    // The "Next:" hint is text-only and must never leak into --format json.
    assert!(!stdout_text(&validate_json).contains("Next:"));
    let validate_value: Value =
        serde_json::from_str(&stdout_text(&validate_json)).expect("validate json");
    assert_eq!(validate_value["valid"], Value::from(true));
    assert_eq!(validate_value["service_count"], Value::from(1));
    assert_eq!(validate_value["services"][0], Value::from("app"));

    let script_path = tmpdir.path().join("job.sbatch");
    let render = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            compose.to_str().expect("path"),
            "--output",
            script_path.to_str().expect("path"),
        ],
    );
    assert_success(&render);
    let script = fs::read_to_string(&script_path).expect("script");
    assert!(script.contains("#SBATCH --job-name=demo"));
    assert!(script.contains("--container-image="));
    // The rendered script can embed resolved secrets, so `render -o` must create
    // it owner-only (0600) like real-submission paths, not with the default umask.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&script_path)
            .expect("script meta")
            .permissions()
            .mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "render -o must write the script as 0600"
        );
    }

    let render_json = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&render_json);
    let render_value: Value =
        serde_json::from_str(&stdout_text(&render_json)).expect("render json");
    assert_eq!(render_value["output_path"], Value::Null);
    assert!(
        render_value["script"]
            .as_str()
            .unwrap_or_default()
            .contains("#SBATCH --job-name=demo")
    );

    let default_script = tmpdir.path().join("hpc-compose.sbatch");
    assert!(!default_script.exists());
    let plan = run_cli(
        tmpdir.path(),
        &["plan", "-f", compose.to_str().expect("path")],
    );
    assert_success(&plan);
    let plan_stdout = stdout_text(&plan);
    assert!(plan_stdout.contains("spec is valid"));
    assert!(plan_stdout.contains("app"));
    assert!(!default_script.exists());

    let quoted_compose = tmpdir.path().join("compose it's spaced.yaml");
    fs::copy(&compose, &quoted_compose).expect("copy spaced compose");
    let explained = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "--explain",
            "-f",
            quoted_compose.to_str().expect("path"),
        ],
    );
    assert_success(&explained);
    let explained_stdout = stdout_text(&explained);
    assert!(!explained_stdout.contains("next: next:"));
    assert!(
        explained_stdout.contains("compose it'\\''s spaced.yaml'"),
        "plan hint must contain a shell-safe resolved compose path: {explained_stdout}"
    );

    let plan_tree = run_cli(
        tmpdir.path(),
        &["plan", "--tree", "-f", compose.to_str().expect("path")],
    );
    assert_success(&plan_tree);
    assert!(stdout_text(&plan_tree).contains("app"));
    assert!(!default_script.exists());

    let plan_script = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "--show-script",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&plan_script);
    let plan_script_stdout = stdout_text(&plan_script);
    assert!(plan_script_stdout.contains("Rendered script:"));
    assert!(plan_script_stdout.contains("#SBATCH --job-name=demo"));
    assert!(!default_script.exists());

    let plan_json = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "-f",
            compose.to_str().expect("path"),
            "--show-script",
            "--format",
            "json",
        ],
    );
    assert_success(&plan_json);
    let plan_value: Value = serde_json::from_str(&stdout_text(&plan_json)).expect("plan json");
    assert_eq!(plan_value["valid"], Value::from(true));
    assert_eq!(
        plan_value["runtime_plan"]["ordered_services"][0]["name"],
        Value::from("app")
    );
    assert!(
        plan_value["script"]
            .as_str()
            .unwrap_or_default()
            .contains("#SBATCH --job-name=demo")
    );
    assert!(!default_script.exists());
}

#[test]
fn render_and_plan_annotate_interleave_provenance_comments() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    // Default renders stay comment-free.
    let plain = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&plain);
    let plain_stdout = stdout_text(&plain);
    assert!(!plain_stdout.contains("# <- "));
    assert!(!plain_stdout.contains("# --- "));

    let annotated = run_cli(
        tmpdir.path(),
        &[
            "render",
            "--annotate",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&annotated);
    let annotated_stdout = stdout_text(&annotated);
    assert!(annotated_stdout.contains("# <- slurm.time\n#SBATCH --time=00:10:00"));
    assert!(annotated_stdout.contains("# <- slurm.job_name\n#SBATCH --job-name=demo"));
    assert!(annotated_stdout.contains("# --- service app (services.app) ---"));

    let plan_annotated = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "--show-script",
            "--annotate",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&plan_annotated);
    let plan_stdout = stdout_text(&plan_annotated);
    assert!(plan_stdout.contains("Rendered script:"));
    assert!(plan_stdout.contains("# <- slurm.time\n#SBATCH --time=00:10:00"));

    // --annotate only makes sense when a script is printed.
    let missing_show_script = run_cli(
        tmpdir.path(),
        &["plan", "--annotate", "-f", compose.to_str().expect("path")],
    );
    assert!(!missing_show_script.status.success());
    let stderr = stderr_text(&missing_show_script);
    assert!(stderr.contains("--show-script"), "stderr: {stderr}");
}

#[test]
fn explain_maps_fields_and_lines_in_both_directions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let compose_arg = compose.to_str().expect("path");

    // Field -> script lines.
    let by_field = run_cli(
        tmpdir.path(),
        &["explain", "-f", compose_arg, "--field", "slurm.time"],
    );
    assert_success(&by_field);
    let by_field_stdout = stdout_text(&by_field);
    assert!(by_field_stdout.contains("#SBATCH --time=00:10:00"));
    assert!(by_field_stdout.contains("slurm.time"));

    // Line -> field, with N taken from the plain `render` output so the two
    // previews are guaranteed to agree on numbering.
    let render = run_cli(tmpdir.path(), &["render", "-f", compose_arg]);
    assert_success(&render);
    let time_line = stdout_text(&render)
        .lines()
        .position(|line| line.starts_with("#SBATCH --time="))
        .expect("time directive in render output")
        + 1;
    let by_line = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            compose_arg,
            "--line",
            &time_line.to_string(),
        ],
    );
    assert_success(&by_line);
    assert!(stdout_text(&by_line).contains("slurm.time"));

    // Bare explain prints the full map; JSON mode reports spans without
    // echoing line contents.
    let map = run_cli(tmpdir.path(), &["explain", "-f", compose_arg]);
    assert_success(&map);
    let map_stdout = stdout_text(&map);
    assert!(map_stdout.contains("SOURCE"));
    assert!(map_stdout.contains("slurm.time"));
    assert!(map_stdout.contains("services.app"));

    let json = run_cli(
        tmpdir.path(),
        &["explain", "-f", compose_arg, "--format", "json"],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("explain json");
    assert_eq!(value["schema_version"], Value::from(1));
    let entries = value["entries"].as_array().expect("entries");
    assert!(!entries.is_empty());
    let time_entry = entries
        .iter()
        .find(|entry| entry["source"] == "slurm.time")
        .expect("time entry");
    assert_eq!(time_entry["start_line"].as_u64(), Some(time_line as u64));
    assert_eq!(
        time_entry["lines"].as_array().map(Vec::len),
        Some(0),
        "full-map mode must not echo line contents"
    );

    // Field queries echo lines in JSON mode.
    let json_field = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            compose_arg,
            "--field",
            "slurm.time",
            "--format",
            "json",
        ],
    );
    assert_success(&json_field);
    let field_value: Value =
        serde_json::from_str(&stdout_text(&json_field)).expect("explain field json");
    assert_eq!(
        field_value["entries"][0]["lines"][0],
        Value::from("#SBATCH --time=00:10:00")
    );

    // Unknown fields fail cleanly and list what is available.
    let unknown = run_cli(
        tmpdir.path(),
        &["explain", "-f", compose_arg, "--field", "slurm.bogus"],
    );
    assert!(!unknown.status.success());
    let unknown_stderr = stderr_text(&unknown);
    assert!(
        unknown_stderr.contains(
            "error: no rendered lines map to spec field 'slurm.bogus'; did you mean 'slurm.nodes'? (available: "
        ),
        "stderr: {unknown_stderr}"
    );
    assert!(
        unknown_stderr.contains("slurm.time"),
        "stderr: {unknown_stderr}"
    );

    // --field and --line are mutually exclusive.
    let conflict = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            compose_arg,
            "--field",
            "slurm.time",
            "--line",
            "1",
        ],
    );
    assert!(!conflict.status.success());
}

#[test]
fn inspect_dependencies_outputs_text_dot_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let image = tmpdir.path().join("image.sqsh");
    fs::write(&image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: deps
slurm:
  cache_dir: {}
services:
  db:
    image: {}
    command: ["sleep", "1"]
    readiness:
      type: sleep
      duration: 1
  api:
    image: {}
    command: ["echo", "api"]
    depends_on:
      db:
        condition: service_healthy
"#,
            cache_dir.display(),
            image.display(),
            image.display()
        ),
    );

    let text = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--dependencies",
        ],
    );
    assert_success(&text);
    let text_out = stdout_text(&text);
    assert!(text_out.contains("dependency graph:"));
    assert!(text_out.contains("db -> api condition=service_healthy readiness=sleep"));

    let dot = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--dependencies",
            "--dependencies-format",
            "dot",
        ],
    );
    assert_success(&dot);
    let dot_out = stdout_text(&dot);
    assert!(dot_out.contains("digraph hpc_compose_dependencies"));
    assert!(dot_out.contains("\"db\" -> \"api\""));

    let json = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--dependencies",
            "--format",
            "json",
        ],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("deps json");
    assert_eq!(value["edges"][0]["from"], Value::from("db"));
    assert_eq!(value["edges"][0]["to"], Value::from("api"));

    let invalid = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--dependencies",
            "--dependencies-format",
            "dot",
            "--format",
            "json",
        ],
    );
    assert_failure(&invalid);
    assert!(stderr_text(&invalid).contains("cannot be combined"));
}

#[test]
fn notify_array_tasks_without_array_reports_helpful_validate_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "array-tasks.yaml",
        r#"
name: array-tasks
slurm:
  notify:
    to: user@example.com
    on:
      - end
      - array_tasks
services:
  app:
    image: redis:7
    command: /bin/true
"#,
    );

    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    let stderr = stderr_text(&validate);
    assert!(stderr.contains("array_tasks"), "stderr: {stderr}");
    assert!(stderr.contains("slurm.array"), "stderr: {stderr}");
}

#[test]
fn validate_rejects_unsupported_spec_version_with_migration_hint() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
version: "3.9"
services:
  app:
    image: redis:7
"#,
    );

    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    // Miette wraps the help text, so compare on whitespace-normalized output.
    let stderr = stderr_text(&validate)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        stderr.contains(
            "unsupported hpc-compose spec version '3.9'; this build supports version '2'"
        ),
        "got: {stderr}"
    );
    assert!(stderr.contains("version: \"2\""), "got: {stderr}");
    assert!(stderr.contains("docker-compose-migration"), "got: {stderr}");
}

#[test]
fn json_format_reports_errors_as_one_ndjson_object_on_stderr() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "version: \"3.9\"\nservices:\n  app:\n    image: redis:7\n",
    );

    let validate = run_cli(
        tmpdir.path(),
        &[
            "validate",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_eq!(validate.status.code(), Some(2));
    let stderr = stderr_text(&validate);
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
    let error: Value = serde_json::from_str(stderr.trim()).expect("NDJSON error object");
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["level"], "error");
    assert_eq!(error["code"], "hpc_compose::spec::unsupported_version");
    assert_eq!(
        error["message"],
        "unsupported hpc-compose spec version '3.9'; this build supports version '2'"
    );
    assert!(
        error["remediation"]
            .as_str()
            .expect("remediation")
            .contains("https://nicolasschuler.github.io/hpc-compose/docker-compose-migration.html")
    );
    assert_eq!(error["exit_code"], 2);
    assert!(error.get("causes").is_none());
}

#[test]
fn extends_is_visible_to_validate_config_plan_and_render() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
name: base
slurm:
  job_name: from-base
services:
  app:
    image: redis:7
    command: echo base
    volumes:
      - ./base-data:/data
"#,
    )
    .expect("base");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
extends: base.yaml
name: child
services:
  app:
    command: echo child
    volumes:
      - ./child-data:/data
"#,
    );

    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_success(&validate);

    let config = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&config);
    let config_value: Value = serde_json::from_str(&stdout_text(&config)).expect("config json");
    assert_eq!(config_value["services"]["app"]["image"], "redis:7");
    assert_eq!(config_value["services"]["app"]["command"], "echo child");
    let volumes = config_value["services"]["app"]["volumes"]
        .as_array()
        .expect("volumes");
    assert_eq!(volumes.len(), 1);
    assert_eq!(volumes[0], "./child-data:/data");
    assert!(stdout_text(&config).find("extends").is_none());

    let plan = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&plan);
    let plan_value: Value = serde_json::from_str(&stdout_text(&plan)).expect("plan json");
    assert_eq!(plan_value["runtime_plan"]["name"], "from-base");

    let render = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&render);
    assert!(stdout_text(&render).contains("echo child"));
}

#[test]
fn lint_reports_opinionated_findings_and_allow_warnings_controls_exit() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
slurm:
  mem: 256M
  cpus_per_task: 2
services:
  app:
    image: redis:7
    depends_on:
      redis:
        condition: service_started
  redis:
    image: redis:7
  sidecar:
    image: redis:7
    volumes:
      - /shared/hpc-compose-lint:/shared
    slurm:
      failure_policy:
        mode: ignore
"#,
    );

    let lint = run_cli(
        tmpdir.path(),
        &["lint", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&lint);
    // Lint findings that fail the gate exit 4 (the exit-code catalog).
    assert_eq!(
        lint.status.code(),
        Some(4),
        "lint findings should exit 4\nstdout:\n{}\nstderr:\n{}",
        stdout_text(&lint),
        stderr_text(&lint),
    );
    let stdout = stdout_text(&lint);
    let stderr = stderr_text(&lint);
    assert!(
        stdout.contains("HPC001"),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("HPC002"),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("slurm.mem='256M' gives less than 512 MiB per requested CPU (128.0 MiB)"),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("HPC003"),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(stderr_text(&lint).contains("lint found"));

    let lint_json = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&lint_json);
    let payload: Value = serde_json::from_str(&stdout_text(&lint_json)).expect("lint json");
    assert_eq!(payload["passed"], Value::from(true));
    assert_eq!(payload["error_count"], Value::from(0));
    assert!(payload["warning_count"].as_u64().unwrap_or_default() >= 3);
}

#[test]
fn lint_reports_node_local_cache_and_volume_findings() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
slurm:
  cache_dir: /tmp/hpc-compose-cache
services:
  app:
    image: redis:7
    volumes:
      - /tmp/data:/data
"#,
    );

    let lint = run_cli(
        tmpdir.path(),
        &["lint", "-f", compose.to_str().expect("path")],
    );
    let stdout = stdout_text(&lint);
    assert!(
        stdout.contains("HPC004") && stdout.contains("cache_dir"),
        "expected HPC004 in stdout:\n{stdout}"
    );
    assert!(
        stdout.contains("HPC005") && stdout.contains("/tmp/data"),
        "expected HPC005 in stdout:\n{stdout}"
    );
    // Advisory rules must not be auto-fixable.
    let lint_json = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    let payload: Value = serde_json::from_str(&stdout_text(&lint_json)).expect("lint json");
    let fixable = payload["fixable_count"].as_u64().unwrap_or(0);
    assert_eq!(fixable, 0, "node-local findings must not be fixable");
}

fn write_static_resource_compose(
    dir: &std::path::Path,
    cache_dir: &std::path::Path,
) -> std::path::PathBuf {
    write_compose(
        dir,
        "static-resources.yaml",
        &format!(
            r#"runtime:
  backend: host
slurm:
  time: '00:10:00'
  cache_dir: {}
  nodes: 1
  ntasks: 1
  cpus_per_task: 4
  gpus: 1
services:
  first:
    command: /bin/true
    environment:
      OMP_NUM_THREADS: '4'
      OMP_PROC_BIND: close
    readiness:
      type: sleep
      duration: 1
    slurm:
      ntasks: 1
      cpus_per_task: 3
      gpus: 1
  second:
    command: /bin/true
    depends_on:
      first:
        condition: service_healthy
    slurm:
      ntasks: 1
      cpus_per_task: 3
      gpus: 1
"#,
            cache_dir.display()
        ),
    )
}

#[test]
fn lint_static_resource_findings_are_advisory_and_never_auto_fixed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_static_resource_compose(tmpdir.path(), cache_root.path());
    let original = fs::read_to_string(&compose).expect("compose");

    for allow_warnings in [false, true] {
        let mut args = vec![
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--fix",
        ];
        if allow_warnings {
            args.push("--allow-warnings");
        }
        let output = run_cli_with_env(tmpdir.path(), &args, &[("SBATCH_GPUS", "99")]);
        assert_eq!(
            output.status.code(),
            Some(if allow_warnings { 0 } else { 4 })
        );
        let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("lint JSON");
        assert_eq!(payload["schema_version"], Value::from(1));
        assert_eq!(payload["passed"], allow_warnings);
        assert_eq!(payload["error_count"], 0);
        assert_eq!(payload["fixable_count"], 0);
        assert!(payload["limitations"].is_array());
        let findings = payload["findings"].as_array().expect("findings");
        let codes: BTreeSet<_> = findings
            .iter()
            .map(|finding| finding["code"].as_str().expect("code"))
            .collect();
        assert_eq!(
            codes,
            BTreeSet::from(["HPC010", "HPC011", "HPC012", "HPC013"])
        );
        for finding in findings {
            assert_eq!(finding["level"], "warning");
            assert!(finding["field"].is_string(), "{finding}");
            assert!(finding["recommendation"].is_string(), "{finding}");
            assert!(finding.get("fix").is_none(), "{finding}");
        }
        assert_eq!(
            fs::read_to_string(&compose).expect("compose after lint"),
            original
        );
    }
}

#[test]
fn lint_static_resources_distinguishes_completion_gates_and_unknown_requests() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_static_resource_compose(tmpdir.path(), cache_root.path());
    let completed = fs::read_to_string(&compose)
        .expect("compose")
        .replace(
            "condition: service_healthy",
            "condition: service_completed_successfully",
        )
        .replace("OMP_NUM_THREADS: '4'", "OMP_NUM_THREADS: '3'");
    fs::write(&compose, completed).expect("completed dependency fixture");
    let output = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("lint JSON");
    assert_eq!(payload["findings"], serde_json::json!([]));
    assert_eq!(payload["warning_count"], 0);

    fs::write(
        &compose,
        format!(
            r#"runtime:
  backend: host
slurm:
  time: '00:10:00'
  cache_dir: {}
  nodes: 1
  ntasks: 2
  cpus_per_task: 2
  gpus: 1
services:
  first:
    command: echo "rank $SLURM_PROCID"
    environment:
      OMP_NUM_THREADS: '4,2'
  second:
    command: /bin/true
    slurm:
      ntasks: 1
      cpus_per_task: 2
"#,
            cache_root.path().display()
        ),
    )
    .expect("unknown resource fixture");
    let output = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("lint JSON");
    assert_eq!(payload["findings"], serde_json::json!([]));
    assert_eq!(payload["warning_count"], 0);
    assert_eq!(payload["error_count"], 0);
    assert!(
        !payload["limitations"]
            .as_array()
            .expect("limitations")
            .is_empty()
    );

    let details = payload["limitation_details"]
        .as_array()
        .expect("scoped limitations");
    assert!(details.iter().any(|detail| {
        detail["rule"] == "HPC010"
            && detail["code"] == "missing_cpu_request"
            && detail["service"] == "first"
            && detail["field"] == "services.first.slurm.cpus_per_task"
            && detail["scope"] == "total_and_per_node"
    }));
    assert!(details.iter().any(|detail| {
        detail["rule"] == "HPC012"
            && detail["code"] == "non_scalar_openmp_threads"
            && detail["field"] == "services.first.environment.OMP_NUM_THREADS"
    }));
    let original = fs::read_to_string(&compose).expect("original source");
    let verbose = run_cli(
        tmpdir.path(),
        &["-v", "lint", "-f", compose.to_str().expect("path")],
    );
    assert_success(&verbose);
    assert!(stdout_text(&verbose).contains("[HPC010 / missing_cpu_request]"));
    assert!(stdout_text(&verbose).contains("services.first.slurm.cpus_per_task"));
    assert_eq!(
        fs::read_to_string(&compose).expect("unchanged source"),
        original
    );

    let text = run_cli(
        tmpdir.path(),
        &["lint", "-f", compose.to_str().expect("path")],
    );
    assert_success(&text);
    assert!(
        !stdout_text(&text).to_lowercase().contains("limitation"),
        "default non-verbose lint should omit Limitations block:\n{}",
        stdout_text(&text)
    );
}

#[test]
fn preflight_static_findings_match_lint_and_strict_treats_them_as_warnings() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_static_resource_compose(tmpdir.path(), cache_root.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let lint = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&lint);
    let lint: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint JSON");

    for strict in [false, true] {
        let mut args = vec![
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ];
        if strict {
            args.push("--strict");
        }
        let output = run_cli_with_env(
            tmpdir.path(),
            &args,
            &[
                ("SBATCH_GPUS", "4"),
                ("SBATCH_JOB_NAME", "unrelated-environment-sentinel"),
            ],
        );
        assert_eq!(output.status.code(), Some(if strict { 3 } else { 0 }));
        let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("preflight JSON");
        assert_eq!(payload["blockers"], serde_json::json!([]));
        if let Some(limitations) = payload.get("limitations") {
            assert!(limitations.is_array());
        }
        let findings = payload["static_findings"]
            .as_array()
            .expect("static findings");
        let plan_findings: Vec<_> = findings
            .iter()
            .filter(|finding| finding["code"] != "HPC014")
            .cloned()
            .collect();
        assert_eq!(
            plan_findings,
            *lint["findings"].as_array().expect("lint findings")
        );
        assert!(findings.iter().any(|finding| {
            finding["code"] == "HPC014"
                && finding["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("SBATCH_GPUS"))
        }));
        for finding in findings {
            assert!(
                payload["actionable_warnings"]
                    .as_array()
                    .expect("warnings")
                    .iter()
                    .any(|warning| warning["message"].as_str().is_some_and(
                        |message| message.contains(finding["code"].as_str().expect("code"))
                    ))
            );
        }
        assert!(!stdout_text(&output).contains("unrelated-environment-sentinel"));
        assert!(!stderr_text(&output).contains("unrelated-environment-sentinel"));
    }
}

#[test]
fn strict_preflight_does_not_promote_static_analysis_limitations_to_warnings() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "unknown-resources.yaml",
        &format!(
            "runtime:\n  backend: host\nslurm:\n  time: '00:10:00'\n  cache_dir: {}\nservices:\n  app:\n    command: /bin/true\n",
            cache_root.path().display()
        ),
    );
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    // Use an isolated home so this test has no unrelated user-config or
    // cache-under-home warning; the cache models shared storage outside it.
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "preflight",
            "--strict",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
        &[("HOME", tmpdir.path().to_str().expect("temporary home"))],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("preflight JSON");
    assert_eq!(payload["blockers"], serde_json::json!([]));
    assert_eq!(payload["actionable_warnings"], serde_json::json!([]));
    assert_eq!(payload["contextual_warnings"], serde_json::json!([]));
    assert!(payload.get("static_findings").is_none());
    assert!(
        !payload["limitations"]
            .as_array()
            .expect("limitations")
            .is_empty()
    );
    let lint = run_cli_with_env(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &[("HOME", tmpdir.path().to_str().expect("temporary home"))],
    );
    assert_success(&lint);
    let lint: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint JSON");
    assert_eq!(payload["limitation_details"], lint["limitation_details"]);
    assert!(
        payload["limitation_details"]
            .as_array()
            .is_some_and(|details| !details.is_empty())
    );
}

#[test]
fn lint_fix_makes_depends_on_condition_explicit_and_preserves_comments() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "# top-level comment\nslurm:\n  cache_dir: ./cache\nservices:\n  # service comment\n  app: # inline\n    image: redis:7\n    depends_on:\n      - redis\n  redis:\n    image: redis:7\n",
    );

    // Dry-run must not modify the file but must propose the change.
    let dry = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--dry-run",
        ],
    );
    let dry_stdout = stdout_text(&dry);
    assert!(
        dry_stdout.contains("+        condition: service_started"),
        "dry-run diff should propose condition line:\n{dry_stdout}"
    );
    // File unchanged.
    let after_dry = fs::read_to_string(&compose).expect("read after dry-run");
    assert!(
        after_dry.contains("- redis"),
        "dry-run must not rewrite the file"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(&compose, fs::Permissions::from_mode(0o600))
            .expect("make compose private");
    }

    // Real fix writes the file. --allow-warnings keeps the exit code clean
    // because HPC001 (readiness mismatch) is advisory and stays after the fix.
    let fix = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--allow-warnings",
        ],
    );
    assert_success(&fix);
    let fix_stdout = stdout_text(&fix);
    assert!(
        fix_stdout.contains("Applied 1 fix(es)"),
        "expected applied summary:\n{fix_stdout}"
    );

    let after = fs::read_to_string(&compose).expect("read after fix");
    assert!(
        after.contains("redis:\n        condition: service_started"),
        "expected explicit condition after fix:\n{after}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = fs::metadata(&compose)
            .expect("compose metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "lint --fix must preserve private mode");
    }
    let leftovers = fs::read_dir(tmpdir.path())
        .expect("read temp dir")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| name.contains(".tmp."))
        .collect::<Vec<_>>();
    assert!(
        leftovers.is_empty(),
        "lint --fix should not leave atomic write temp files behind: {leftovers:?}"
    );
    // Comments outside the rewritten block survive byte-for-byte.
    assert!(after.contains("# top-level comment"));
    assert!(after.contains("# service comment"));
    assert!(after.contains("# inline"));

    // Re-running lint should no longer report HPC006 for this edge.
    let again = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    let payload: Value = serde_json::from_str(&stdout_text(&again)).expect("lint json");
    let codes = payload["findings"]
        .as_array()
        .map(|findings| {
            findings
                .iter()
                .filter_map(|finding| finding["code"].as_str().map(ToString::to_string))
                .collect::<BTreeSet<_>>()
        })
        .unwrap_or_default();
    assert!(
        !codes.contains("HPC006"),
        "HPC006 should be resolved after --fix; remaining codes: {codes:?}"
    );
}

#[test]
fn lint_fix_dry_run_preserves_exact_stdout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "slurm:\n  time: '00:10:00'\nservices:\n  app:\n    image: redis:7\n    depends_on:\n      - redis\n  redis:\n    image: redis:7\n    readiness:\n      type: sleep\n      duration: 1\n",
    );

    let dry = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--dry-run",
        ],
    );

    assert_eq!(dry.status.code(), Some(0));
    // The diff names the file relative to the working directory, so the
    // proposed patch applies with `git apply` from there. Implicit edges report
    // only HPC006 (not redundant HPC001), default non-verbose lint omits
    // Limitations, and --fix --dry-run exits 0 when previewing fixes.
    assert_eq!(
        stdout_text(&dry),
        "WARN HPC006 [fixable] service=app: service 'app' depends on 'redis' without an explicit condition; it currently resolves to 'service_started' (waits for launch, not the upstream readiness probe)\n  field: services.app.depends_on.redis\n  recommendation: Make the condition explicit so author intent is unambiguous (use service_healthy to wait for the upstream readiness probe, or service_completed_successfully for one-shot dependencies). `lint --fix` writes the current default for you.\nlint: 1 warning\n\nProposed changes (--dry-run):\n--- a/compose.yaml\n+++ b/compose.yaml\n@@ -4,7 +4,8 @@\n   app:\n     image: redis:7\n     depends_on:\n-      - redis\n+      redis:\n+        condition: service_started\n   redis:\n     image: redis:7\n     readiness:\n"
    );
}

#[test]
fn lint_reports_inherited_dependency_as_advisory_and_dry_run_is_noop() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_compose(
        tmpdir.path(),
        "base.yaml",
        "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis: {}\n  redis:\n    image: redis:7\n",
    );
    let compose = write_compose(tmpdir.path(), "compose.yaml", "extends: base.yaml\n");
    let original = fs::read_to_string(&compose).expect("leaf source");

    let json = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("lint json");
    assert_eq!(payload["fixable_count"], 0);
    let inherited = payload["findings"]
        .as_array()
        .expect("findings")
        .iter()
        .find(|finding| finding["code"] == "HPC006")
        .expect("inherited HPC006");
    assert!(inherited.get("fix").is_none());
    assert!(
        inherited["recommendation"]
            .as_str()
            .expect("recommendation")
            .contains("extends source")
    );

    let dry = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--dry-run",
            "--allow-warnings",
        ],
    );
    assert_success(&dry);
    let stdout = stdout_text(&dry);
    assert!(
        stdout.contains("lint: 1 warning; passed with --allow-warnings"),
        "{stdout}"
    );
    assert!(
        stdout.contains("lint --fix: no auto-fixable findings; nothing to change"),
        "{stdout}"
    );
    assert!(stdout.contains("extends source"), "{stdout}");
    assert_eq!(fs::read_to_string(compose).expect("leaf source"), original);
}

#[test]
fn lint_explains_service_started_with_and_without_upstream_readiness() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (name, readiness, expected) in [
        ("no-probe.yaml", "", "has no readiness probe"),
        (
            "with-probe.yaml",
            "    readiness:\n      type: sleep\n      duration: 1\n",
            "not the upstream readiness probe",
        ),
    ] {
        let compose = write_compose(
            tmpdir.path(),
            name,
            &format!(
                "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis:\n        condition: service_started\n  redis:\n    image: redis:7\n{readiness}"
            ),
        );
        let lint = run_cli(
            tmpdir.path(),
            &[
                "lint",
                "-f",
                compose.to_str().expect("path"),
                "--allow-warnings",
                "--format",
                "json",
            ],
        );
        assert_success(&lint);
        let payload: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint json");
        let finding = payload["findings"]
            .as_array()
            .expect("findings")
            .iter()
            .find(|finding| finding["code"] == "HPC001")
            .expect("HPC001 for service_started");
        assert!(finding["message"].as_str().unwrap().contains(expected));
        let recommendation = finding["recommendation"].as_str().unwrap();
        assert!(recommendation.contains("service_healthy"));
        assert!(recommendation.contains("launch ordering alone is intentional"));
    }
}

#[test]
fn lint_fixes_local_dependency_while_preserving_inherited_dependency() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_compose(
        tmpdir.path(),
        "base.yaml",
        "services:\n  template:\n    image: redis:7\n    depends_on:\n      redis: {}\n",
    );
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "services:\n  app:\n    extends:\n      file: base.yaml\n      service: template\n    depends_on:\n      cache: {}\n  redis:\n    image: redis:7\n  cache:\n    image: redis:7\n",
    );

    let before = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&before);
    let payload: Value = serde_json::from_str(&stdout_text(&before)).expect("lint json");
    assert_eq!(payload["fixable_count"], 1);
    let edges = payload["findings"]
        .as_array()
        .expect("findings")
        .iter()
        .filter(|finding| finding["code"] == "HPC006")
        .collect::<Vec<_>>();
    assert_eq!(edges.len(), 2);
    let redis = edges
        .iter()
        .find(|finding| finding["field"] == "services.app.depends_on.redis")
        .expect("inherited edge");
    let cache = edges
        .iter()
        .find(|finding| finding["field"] == "services.app.depends_on.cache")
        .expect("local edge");
    assert!(redis.get("fix").is_none());
    assert!(cache.get("fix").is_some());

    let fixed = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--allow-warnings",
        ],
    );
    assert_success(&fixed);
    let stdout = stdout_text(&fixed);
    assert!(stdout.contains("Applied 1 fix(es)"), "{stdout}");
    assert!(stdout.contains("extends source"), "{stdout}");
    let source = fs::read_to_string(&compose).expect("leaf source");
    assert!(source.contains("cache:\n        condition: service_started"));
    assert!(!source.contains("redis:\n        condition: service_started"));
}

#[test]
fn lint_does_not_rewrite_leaf_list_that_merges_inherited_dependencies() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_compose(
        tmpdir.path(),
        "base.yaml",
        "services:\n  app:\n    image: redis:7\n    depends_on: [redis]\n  redis:\n    image: redis:7\n  cache:\n    image: redis:7\n",
    );
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "extends: base.yaml\nservices:\n  app:\n    depends_on: [cache]\n",
    );
    let original = fs::read_to_string(&compose).expect("leaf source");
    let lint = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&lint);
    let payload: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint json");
    // In v2, extends merges depends_on list↔map by service name, so rewriting
    // the leaf list preserves both inherited `redis` and leaf `cache`.
    assert_eq!(payload["fixable_count"], 1);
    assert!(payload.get("applied_fixes").is_some());
    assert_ne!(fs::read_to_string(compose).expect("leaf source"), original);
}

#[test]
fn lint_does_not_restore_dependencies_overridden_by_a_leaf_list() {
    for (name, source) in [
        (
            "root-extends.yaml",
            "extends: base.yaml\nservices:\n  app:\n    depends_on: !override [cache]\n",
        ),
        (
            "service-extends.yaml",
            "services:\n  app:\n    extends: {file: base.yaml, service: app}\n    depends_on: !override [cache]\n  redis:\n    image: redis:7\n  cache:\n    image: redis:7\n",
        ),
        (
            "same-file-extends.yaml",
            "services:\n  template:\n    image: redis:7\n    depends_on:\n      redis:\n        condition: service_started\n  app:\n    extends: template\n    depends_on: !override [cache]\n  redis:\n    image: redis:7\n  cache:\n    image: redis:7\n",
        ),
    ] {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        write_compose(
            tmpdir.path(),
            "base.yaml",
            "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis:\n        condition: service_started\n  redis:\n    image: redis:7\n  cache:\n    image: redis:7\n",
        );
        let compose = write_compose(tmpdir.path(), name, source);
        let before = run_cli(
            tmpdir.path(),
            &[
                "config",
                "-f",
                compose.to_str().expect("path"),
                "--format",
                "json",
            ],
        );
        assert_success(&before);
        let before: Value = serde_json::from_str(&stdout_text(&before)).expect("config json");
        assert_eq!(
            before["services"]["app"]["depends_on"]
                .as_object()
                .unwrap()
                .len(),
            1
        );
        assert!(
            before["services"]["app"]["depends_on"]
                .get("cache")
                .is_some()
        );

        for options in [&["--fix", "--dry-run"][..], &["--fix"][..]] {
            let mut args = vec![
                "lint",
                "-f",
                compose.to_str().expect("path"),
                "--allow-warnings",
                "--format",
                "json",
            ];
            args.extend_from_slice(options);
            let lint = run_cli(tmpdir.path(), &args);
            assert_success(&lint);
            let payload: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint json");
            assert_eq!(payload["fixable_count"], 1, "{name}: {payload}");
            assert!(payload.get("applied_fixes").is_some(), "{name}");
        }

        let rewritten = fs::read_to_string(&compose).expect("rewritten leaf");
        assert!(
            rewritten.contains(
                "depends_on: !override\n      cache:\n        condition: service_started\n"
            ),
            "{name}: {rewritten}"
        );

        let after = run_cli(
            tmpdir.path(),
            &[
                "config",
                "-f",
                compose.to_str().expect("path"),
                "--format",
                "json",
            ],
        );
        assert_success(&after);
        let after: Value = serde_json::from_str(&stdout_text(&after)).expect("config json");
        assert_eq!(after, before, "{name}");
    }
}

#[test]
fn lint_fixes_leaf_list_when_inheritance_preserves_resolved_dependencies() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_compose(
        tmpdir.path(),
        "base.yaml",
        "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis:\n        condition: service_healthy\n  redis:\n    image: redis:7\n    readiness:\n      type: sleep\n      duration: 1\n",
    );
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "extends: base.yaml\nservices:\n  app:\n    depends_on: !override [redis]\n",
    );
    let config = || {
        let output = run_cli(
            tmpdir.path(),
            &[
                "config",
                "-f",
                compose.to_str().expect("path"),
                "--format",
                "json",
            ],
        );
        assert_success(&output);
        serde_json::from_str::<Value>(&stdout_text(&output)).expect("config json")
    };
    let before = config();
    assert_eq!(
        before["services"]["app"]["depends_on"]["redis"]["condition"],
        "service_started"
    );
    let fixed = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&fixed);
    let payload: Value = serde_json::from_str(&stdout_text(&fixed)).expect("lint json");
    assert_eq!(payload["applied_fixes"].as_array().unwrap().len(), 1);
    assert_eq!(config(), before);
}

#[test]
fn lint_fix_handles_quoted_yaml_mapping_keys() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (name, source) in [
        (
            "quoted-service.yaml",
            "services:\n  'app':\n    image: redis:7\n    depends_on:\n      redis: {}\n  redis:\n    image: redis:7\n",
        ),
        (
            "quoted-dependency.yaml",
            "services:\n  app:\n    image: redis:7\n    depends_on:\n      'redis': {}\n  redis:\n    image: redis:7\n",
        ),
        (
            "quoted-structure.yaml",
            "'services':\n  app:\n    image: redis:7\n    'depends_on':\n      \"redis\": {}\n  redis:\n    image: redis:7\n",
        ),
    ] {
        let compose = write_compose(tmpdir.path(), name, source);
        let before = run_cli(
            tmpdir.path(),
            &[
                "lint",
                "-f",
                compose.to_str().expect("path"),
                "--allow-warnings",
                "--format",
                "json",
            ],
        );
        assert_success(&before);
        let payload: Value = serde_json::from_str(&stdout_text(&before)).expect("lint json");
        assert_eq!(payload["fixable_count"], 1, "{name}");

        let fixed = run_cli(
            tmpdir.path(),
            &[
                "lint",
                "-f",
                compose.to_str().expect("path"),
                "--fix",
                "--allow-warnings",
            ],
        );
        assert_success(&fixed);
        let rewritten = fs::read_to_string(&compose).expect("rewritten source");
        assert!(rewritten.contains("condition: service_started"), "{name}");
        assert!(rewritten.contains("redis:"), "{name}");
        let validated = run_cli(
            tmpdir.path(),
            &["validate", "-f", compose.to_str().expect("path")],
        );
        assert_success(&validated);
    }
}

#[test]
fn lint_fix_quotes_dependency_names_when_converting_a_list() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "services:\n  app:\n    image: redis:7\n    depends_on: [\"db.primary\"]\n  \"db.primary\":\n    image: redis:7\n",
    );
    let fixed = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--allow-warnings",
        ],
    );
    assert_success(&fixed);
    let rewritten = fs::read_to_string(&compose).expect("rewritten source");
    assert!(
        rewritten.contains("depends_on:\n      db.primary:\n        condition: service_started\n")
            || rewritten.contains(
                "depends_on:\n      \"db.primary\":\n        condition: service_started\n"
            ),
        "{rewritten}"
    );
    let validated = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_success(&validated);
}

#[test]
fn lint_fix_is_noop_when_nothing_is_fixable() {
    // A spec whose only findings are advisory (node-local cache/volume) has no
    // fixable edges, so --fix must not rewrite the file or print a summary.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "slurm:\n  cache_dir: /tmp/hpc-compose-cache\nservices:\n  app:\n    image: redis:7\n    volumes:\n      - /tmp/data:/data\n",
    );
    let before = fs::read_to_string(&compose).expect("read before");

    let fix = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--fix",
            "--allow-warnings",
        ],
    );
    assert_success(&fix);
    let fix_stdout = stdout_text(&fix);
    assert!(
        !fix_stdout.contains("Applied"),
        "no fix should be applied when nothing is fixable:\n{fix_stdout}"
    );
    let after = fs::read_to_string(&compose).expect("read after");
    assert_eq!(
        before, after,
        "compose file must be unchanged when no fixes apply"
    );
}

#[test]
fn validate_suggests_dependency_condition_typo() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  cache_dir: {}
services:
  app:
    image: redis:7
    depends_on:
      redis:
        condition: service_start
  redis:
    image: redis:7
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    let combined = format!("{}\n{}", stdout_text(&validate), stderr_text(&validate));
    // miette may wrap the help text across lines, so check the pieces.
    assert!(
        combined.contains("Did you") && combined.contains("service_started"),
        "expected a did-you-mean suggestion for the typo:\n{combined}"
    );
}

#[test]
fn validate_suggests_unknown_service_key_typo() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  cache_dir: {}
services:
  app:
    image: redis:7
    comand: /bin/true
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    let combined = format!("{}\n{}", stdout_text(&validate), stderr_text(&validate));
    assert!(
        combined.contains("Did you") && combined.contains("command"),
        "expected a did-you-mean suggestion for the unknown key:\n{combined}"
    );
}

#[test]
fn render_emits_array_directive_and_forwards_array_environment() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  array: 0-9%2
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let script_path = tmpdir.path().join("array.sbatch");

    let render = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            compose.to_str().expect("path"),
            "--output",
            script_path.to_str().expect("path"),
        ],
    );
    assert_success(&render);
    let script = fs::read_to_string(&script_path).expect("script");
    assert!(script.contains("#SBATCH --array=0-9%2"));
    assert!(script.contains("SLURM_ARRAY_TASK_ID"));
    assert!(script.contains("SLURM_ARRAY_JOB_ID"));
}

#[test]
fn notify_email_renders_mail_user_and_normalized_mail_type() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "notify.yaml",
        r#"
name: notify-demo
slurm:
  notify:
    to: user@example.com
    on:
      - fail
      - start
      - end
services:
  app:
    image: redis:7
    command: /bin/true
"#,
    );

    let render = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&render);
    let script = stdout_text(&render);
    assert!(script.contains("#SBATCH --mail-user=user@example.com"));
    assert!(script.contains("#SBATCH --mail-type=BEGIN,END,FAIL"));
}

#[test]
fn notify_email_renders_full_mail_type_event_set_in_canonical_order() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Every non-`all` token, scrambled, with `array` set for `array_tasks`.
    let compose = write_compose(
        tmpdir.path(),
        "notify-full.yaml",
        r#"
name: notify-full
slurm:
  array: "0-9"
  notify:
    to: user@example.com
    on:
      - array_tasks
      - time_limit_50
      - fail
      - start
      - time_limit
      - requeue
      - end
      - time_limit_80
      - stage_out
      - invalid_depend
      - time_limit_90
services:
  app:
    image: redis:7
    command: /bin/true
"#,
    );

    let render = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&render);
    let script = stdout_text(&render);
    assert!(script.contains(
        "#SBATCH --mail-type=BEGIN,END,FAIL,REQUEUE,INVALID_DEPEND,STAGE_OUT,TIME_LIMIT,TIME_LIMIT_90,TIME_LIMIT_80,TIME_LIMIT_50,ARRAY_TASKS"
    ));
}

#[test]
fn render_cli_renders_gpu_gres_requests() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "gres.yaml",
        r#"
name: gres-demo
slurm:
  gres: gpu:h100:4
services:
  trainer:
    image: redis:7
    command: /bin/true
    slurm:
      gres: gpu:h100:2
"#,
    );

    let render = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&render);
    let script = stdout_text(&render);
    assert!(script.contains("#SBATCH --gres=gpu:h100:4"));
    assert!(script.contains("--gres=gpu:h100:2"));
}

#[test]
fn validate_cli_rejects_contradictory_gpus_and_gpu_gres() {
    // A plain `gpus` count together with a GPU-carrying `gres` is contradictory:
    // Slurm renders `--gres` and silently drops `gpus`. Rejected at validate time
    // at both the top level and per service.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "gres-conflict.yaml",
        r#"
name: gres-demo
slurm:
  gres: gpu:h100:4
  gpus: 8
services:
  trainer:
    image: redis:7
    command: /bin/true
"#,
    );

    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    let combined = format!("{}\n{}", stdout_text(&validate), stderr_text(&validate));
    assert!(
        combined.contains("gpus_gres_conflict") || combined.contains("contradictory"),
        "expected a gpus/gres conflict diagnostic:\n{combined}"
    );
}

#[test]
fn render_cli_emits_all_first_class_binding_flags_from_yaml() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "bindings.yaml",
        r#"
name: binding-demo
slurm:
  gpus_per_node: 4
  gpus_per_task: 1
  cpus_per_gpu: 8
  mem_per_gpu: 40G
  gpu_bind: closest
  mem_bind: local
  distribution: block:block
  hint: nomultithread
services:
  trainer:
    image: redis:7
    command: /bin/true
    slurm:
      gpus_per_node: 2
      gpus_per_task: 1
      cpus_per_gpu: 6
      mem_per_gpu: 20G
      gpu_bind: closest
      cpu_bind: cores
      mem_bind: local
      distribution: cyclic
"#,
    );

    let render = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&render);
    let script = stdout_text(&render);
    for expected in [
        "#SBATCH --gpus-per-node=4",
        "#SBATCH --gpus-per-task=1",
        "#SBATCH --cpus-per-gpu=8",
        "#SBATCH --mem-per-gpu=40G",
        "#SBATCH --gpu-bind=closest",
        "#SBATCH --mem-bind=local",
        "#SBATCH --distribution=block:block",
        "#SBATCH --hint=nomultithread",
        "--gpus-per-node=2",
        "--gpus-per-task=1",
        "--cpus-per-gpu=6",
        "--mem-per-gpu=20G",
        "--gpu-bind=closest",
        "--cpu-bind=cores",
        "--mem-bind=local",
        "--distribution=cyclic",
    ] {
        assert!(script.contains(expected), "missing {expected}");
    }
}

#[test]
fn top_level_cpu_bind_is_exported_for_steps_instead_of_an_sbatch_directive() {
    // Regression: sbatch has no --cpu-bind, so '#SBATCH --cpu-bind' never
    // reached the steps; srun reads SLURM_CPU_BIND instead.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "cpu-bind.yaml",
        r#"
name: cpu-bind-demo
slurm:
  cpu_bind: cores
services:
  trainer:
    image: redis:7
    command: /bin/true
"#,
    );
    let render = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&render);
    let script = stdout_text(&render);
    assert!(!script.contains("--cpu-bind"), "{script}");
    assert!(script.contains("export SLURM_CPU_BIND='cores'"), "{script}");
}

#[test]
fn hint_with_cpu_bind_in_one_scope_is_rejected() {
    // srun documents --hint and --cpu-bind (other than verbose) as mutually
    // exclusive; verbose-only binding stays allowed.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (body, scope) in [
        (
            "slurm:\n  hint: nomultithread\n  cpu_bind: cores\nservices:\n  app:\n    image: redis:7\n",
            "slurm.hint=nomultithread cannot be combined",
        ),
        (
            "services:\n  app:\n    image: redis:7\n    slurm:\n      hint: compute_bound\n      cpu_bind: verbose,cores\n",
            "service 'app' slurm.hint=compute_bound cannot be combined",
        ),
    ] {
        let compose = write_compose(tmpdir.path(), "hint.yaml", body);
        let validate = run_cli(
            tmpdir.path(),
            &["validate", "-f", compose.to_str().expect("path")],
        );
        assert_failure(&validate);
        assert!(
            stderr_text(&validate).contains(scope),
            "{}",
            stderr_text(&validate)
        );
    }
    let compose = write_compose(
        tmpdir.path(),
        "hint-verbose.yaml",
        "slurm:\n  hint: nomultithread\n  cpu_bind: verbose\nservices:\n  app:\n    image: redis:7\n",
    );
    assert_success(&run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    ));
}

#[test]
fn config_effective_normalizes_notify_empty_on_and_all() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "empty-on.yaml",
            "on: []",
            serde_json::json!(["end", "fail"]),
        ),
        (
            "all.yaml",
            "on:\n        - start\n        - all\n        - fail",
            serde_json::json!(["all"]),
        ),
    ];

    for (name, on_yaml, expected) in cases {
        let compose = write_compose(
            tmpdir.path(),
            name,
            &format!(
                r#"
name: notify-config
slurm:
  notify:
    to: user@example.com
    {on_yaml}
services:
  app:
    image: redis:7
    command: /bin/true
"#
            ),
        );

        let config = run_cli(
            tmpdir.path(),
            &[
                "config",
                "-f",
                compose.to_str().expect("path"),
                "--format",
                "json",
            ],
        );
        assert_success(&config);
        let value: Value = serde_json::from_str(&stdout_text(&config)).expect("config json");
        assert_eq!(value["slurm"]["notify"]["on"], expected);
    }
}

#[test]
fn render_applies_settings_resource_profile_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        r#"
version = 1

[resource_profiles.gpu-small]
partition = "gpu"
mem = "16G"
gpus = 1
cpus_per_task = 4
"#,
    )
    .expect("settings");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  resources: gpu-small
  mem: 32G
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );

    let render = run_cli(
        tmpdir.path(),
        &["render", "-f", compose.to_str().expect("path")],
    );
    assert_success(&render);
    let script = stdout_text(&render);
    assert!(script.contains("#SBATCH --partition=gpu"));
    assert!(script.contains("#SBATCH --gpus=1"));
    assert!(script.contains("#SBATCH --cpus-per-task=4"));
    assert!(script.contains("#SBATCH --mem=32G"));
    assert!(!script.contains("#SBATCH --mem=16G"));
}

#[test]
fn inspect_and_preflight_commands_cover_dev_workflow() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_mount_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let sbatch_wait = write_fake_sbatch_parsable_runs_script(tmpdir.path());
    let scancel = write_fake_scancel(tmpdir.path(), &tmpdir.path().join("scancel.log"), true);

    let inspect = run_cli(
        tmpdir.path(),
        &["inspect", "-f", compose.to_str().expect("path")],
    );
    assert_success(&inspect);
    let inspect_stdout = stdout_text(&inspect);
    assert!(
        normalized_lines(&inspect_stdout)
            .iter()
            .any(|line| line == "SERVICE IMAGE CACHE"),
        "{inspect_stdout}"
    );
    // The per-service reuse policy is part of the verbose breakdown.
    let verbose_inspect = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "--verbose",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&verbose_inspect);
    // Columns that only hold defaults wait for `-v` too.
    assert!(
        normalized_lines(&stdout_text(&verbose_inspect))
            .iter()
            .any(|line| line == "SERVICE IMAGE CACHE MODE NODES NTASKS"),
        "{}",
        stdout_text(&verbose_inspect)
    );
    assert_eq!(
        kv_value(&stdout_text(&verbose_inspect), "reuse policy").as_deref(),
        Some("reuse prepared image when the cached artifact is committed")
    );

    let preflight = run_cli(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--verbose",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&preflight);
    // Standalone preflight writes its report to stdout; only the progress
    // spinner goes to stderr.
    let preflight_stdout = stdout_text(&preflight);
    assert!(
        preflight_stdout.starts_with("Preflight: "),
        "{preflight_stdout}"
    );
    assert!(preflight_stdout.contains("Passed checks:"));
    assert!(preflight_stdout.contains("srun reports Pyxis container support"));
    assert!(preflight_stdout.contains("cache directory is writable"));

    let active_preflight = run_cli(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--verbose",
            "--fs-probes",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch_wait.to_str().expect("path"),
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&active_preflight);
    assert!(
        stdout_text(&active_preflight)
            .contains("shared filesystem probe passed for cache directory")
    );

    let inspect_json = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&inspect_json);
    let inspect_value: Value =
        serde_json::from_str(&stdout_text(&inspect_json)).expect("inspect json");
    assert_eq!(
        inspect_value["ordered_services"][0]["name"],
        Value::from("app")
    );

    let preflight_json = run_cli(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&preflight_json);
    let preflight_value: Value =
        serde_json::from_str(&stdout_text(&preflight_json)).expect("preflight json");
    assert!(
        preflight_value["summary"]["passed_checks"]
            .as_u64()
            .unwrap_or(0)
            > 0
    );

    let active_preflight_json = run_cli(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--fs-probes",
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch_wait.to_str().expect("path"),
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&active_preflight_json);
    let active_preflight_value: Value =
        serde_json::from_str(&stdout_text(&active_preflight_json)).expect("active preflight json");
    assert!(
        active_preflight_value["passed_checks"]
            .as_array()
            .expect("passed checks")
            .iter()
            .any(|item| item["message"]
                .as_str()
                .is_some_and(|message| message.contains("shared filesystem probe passed")))
    );

    let strict = run_cli(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--strict",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&strict);
    assert!(stderr_text(&strict).contains("preflight reported warnings"));

    let missing_image = tmpdir.path().join("missing.sqsh");
    let missing_compose = write_compose(
        tmpdir.path(),
        "missing-image.yaml",
        &format!(
            r#"
name: missing-image
slurm:
  cache_dir: "{}"
services:
  app:
    image: {}
    command: /bin/true
"#,
            cache_dir.display(),
            missing_image.display()
        ),
    );
    let quiet = run_cli(
        tmpdir.path(),
        &[
            "--quiet",
            "preflight",
            "-f",
            missing_compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&quiet);
    assert!(stdout_text(&quiet).starts_with("Preflight: blocked ("));
    assert_eq!(stderr_text(&quiet), "error: preflight failed\n");
}

#[cfg(unix)]
#[test]
fn filesystem_probe_timeout_uses_resolved_settings_scancel_binary() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_mount_prepare_compose(tmpdir.path(), cache_root.path());
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = tmpdir.path().join("sbatch-probe-hang");
    // Model an accepted job that never publishes result.env. Hung sbatch
    // process cleanup is covered separately in shared_fs_probe unit tests; an
    // immediate acceptance keeps this settings/scancel integration test
    // deterministic under the parallel workspace suite.
    write_script(
        &sbatch,
        "#!/bin/bash\nset -euo pipefail\necho '4242;test-cluster'\n",
    );
    let scancel_log = tmpdir.path().join("probe-scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);
    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings directory");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            "version = 1\n\n[defaults.binaries]\nscancel = {:?}\n",
            scancel.display().to_string()
        ),
    )
    .expect("settings");

    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--fs-probes",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
        &[("HPC_COMPOSE_FS_PROBE_TIMEOUT_MS", "1500")],
    );

    assert_failure(&output);
    assert!(
        stdout_text(&output).contains("canceled submitted job 4242"),
        "unexpected stdout: {}",
        stdout_text(&output)
    );
    assert!(
        stderr_text(&output).ends_with("error: preflight failed\n"),
        "unexpected stderr: {}",
        stderr_text(&output)
    );
    assert_eq!(
        fs::read_to_string(scancel_log).expect("resolved scancel invocation"),
        "4242\n"
    );
}

#[test]
fn config_variables_scopes_and_redacts_sensitive_values() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
name: config-vars
slurm:
  cache_dir: ${CACHE_DIR}
services:
  app:
    image: redis:7
    environment:
      API_TOKEN: ${API_TOKEN}
    command: /bin/sh -lc "printf '%s' ${API_TOKEN} ${RUNTIME_ONLY}"
"#,
    );
    let cache_dir = cache_root.path().display().to_string();
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--variables",
            "--format",
            "json",
        ],
        &[
            ("CACHE_DIR", cache_dir.as_str()),
            ("API_TOKEN", "super-secret-token"),
            ("RUNTIME_ONLY", "expanded-by-the-service-shell"),
            ("UNUSED_SECRET", "should-not-appear"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("variables json");
    assert_eq!(payload["variables"]["CACHE_DIR"], Value::from(cache_dir));
    assert_eq!(payload["variables"]["API_TOKEN"], Value::from("<redacted>"));
    assert!(payload["variables"].get("UNUSED_SECRET").is_none());
    assert!(payload["variables"].get("RUNTIME_ONLY").is_none());
    assert_eq!(payload["sources"]["API_TOKEN"], Value::from("process_env"));

    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--variables",
            "--show-values",
            "--format",
            "json",
        ],
        &[
            ("CACHE_DIR", cache_root.path().to_str().expect("cache path")),
            ("API_TOKEN", "super-secret-token"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("variables json");
    assert_eq!(
        payload["variables"]["API_TOKEN"],
        Value::from("super-secret-token")
    );
}

#[test]
fn config_variables_reports_only_selected_submit_host_inputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
slurm:
  cache_dir: ${CACHE_DIR}
  scratch:
    base: ${SCRATCH_ROOT}/${SLURM_JOB_ID}
    mount: /scratch
  setup: ['echo ${SETUP_ONLY:=default}']
services:
  app:
    image: alpine:3.20
    command: [echo, "$ARGUMENT"]
    environment:
      SELECTED: "${PRIMARY:-${UNUSED_FALLBACK}}"
    prepare:
      commands: ['echo $PREPARE_ONLY']
      env: {INPUT: "${PREPARE_INPUT}"}
    slurm:
      prologue: echo $PROLOGUE_ONLY
      epilogue:
        script: echo $EPILOGUE_ONLY
      hooks:
        - on: restart
          script: echo $HOOK_ONLY
  other:
    image: alpine:3.20
    prepare:
      commands: ['echo ${ALIAS_ONLY:=default}']
"#,
    );
    let cache_dir = cache_root.path().to_str().expect("cache path");
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--variables",
            "--format",
            "json",
        ],
        &[
            ("CACHE_DIR", cache_dir),
            ("SCRATCH_ROOT", "/shared/data"),
            ("SLURM_JOB_ID", "42"),
            ("ARGUMENT", "hello"),
            ("PRIMARY", "selected"),
            ("UNUSED_FALLBACK", "unused"),
            ("PREPARE_INPUT", "source"),
            ("SETUP_ONLY", "unused"),
            ("PREPARE_ONLY", "unused"),
            ("PROLOGUE_ONLY", "unused"),
            ("EPILOGUE_ONLY", "unused"),
            ("HOOK_ONLY", "unused"),
            ("ALIAS_ONLY", "unused"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("variables json");
    assert_eq!(
        payload["variables"],
        serde_json::json!({
            "CACHE_DIR": cache_dir,
            "SCRATCH_ROOT": "/shared/data",
            "ARGUMENT": "hello",
            "PRIMARY": "selected",
            "PREPARE_INPUT": "source",
        })
    );
}

#[test]
fn config_variables_preserves_interpolation_and_authoring_diagnostics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (field, expected) in [
        (
            "working_dir: 'é${BROKEN'",
            "unterminated variable expression",
        ),
        ("command: [echo, 123]", "services.app.command[1]"),
    ] {
        let compose = write_compose(
            tmpdir.path(),
            "compose.yaml",
            &format!("services:\n  app:\n    image: alpine:3.20\n    {field}\n"),
        );
        let output = run_cli_with_env(
            tmpdir.path(),
            &[
                "config",
                "-f",
                compose.to_str().expect("path"),
                "--variables",
            ],
            &[("REQUIRED_DIR", "")],
        );
        assert_failure(&output);
        let diagnostic = stderr_text(&output);
        assert!(diagnostic.contains(expected), "{field}: {diagnostic}");
    }

    // `config --variables` lists missing required variables with
    // `<missing>` markers instead of aborting on the first unset variable.
    let missing_compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "services:\n  app:\n    image: alpine:3.20\n    working_dir: '${REQUIRED_DIR:?choose a directory}'\n",
    );
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "config",
            "-f",
            missing_compose.to_str().expect("path"),
            "--variables",
        ],
        &[("REQUIRED_DIR", "")],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    assert!(stdout.contains("REQUIRED_DIR"), "{stdout}");
    assert!(stdout.contains("<missing>"), "{stdout}");
}

#[test]
fn config_effective_outputs_new_slurm_resource_fields_and_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "resources.yaml",
        &format!(
            r#"
name: resource-config
slurm:
  cache_dir: {}
  nodes: 4
  ntasks: 16
  ntasks_per_node: 4
  gres: nvme:1
  gpus_per_node: 1
  gpus_per_task: 1
  cpus_per_gpu: 8
  mem_per_gpu: 24G
  gpu_bind: closest
  cpu_bind: verbose
  mem_bind: local
  distribution: block:block
  hint: nomultithread
  metrics: {{}}
  watchdog:
    enabled: true
    grace_period: 90
    gpu:
      window: 300
      compute_below_pct: 4
      memory_resident_above_pct: 30
  notify:
    to: ops@example.com
    on:
      - fail
      - start
services:
  app:
    image: redis:7
    command: /bin/true
    slurm:
      placement:
        node_count: 2
        start_index: 1
        exclude: "2"
        allow_overlap: true
      ntasks: 3
      ntasks_per_node: 1
      gpus_per_node: 1
      gpus_per_task: 1
      cpus_per_gpu: 6
      mem_per_gpu: 12G
      gpu_bind: closest
      time_limit: "00:10:00"
      mpi:
        type: pmix
        expected_ranks: 3
"#,
            cache_root.path().display()
        ),
    );

    let config = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&config);
    let value: Value = serde_json::from_str(&stdout_text(&config)).expect("config json");
    let slurm = &value["slurm"];
    assert_eq!(
        slurm["cache_dir"],
        Value::from(cache_root.path().display().to_string())
    );
    assert_eq!(slurm["nodes"], Value::from(4));
    assert_eq!(slurm["ntasks"], Value::from(16));
    assert_eq!(slurm["ntasks_per_node"], Value::from(4));
    assert_eq!(slurm["gres"], Value::from("nvme:1"));
    assert_eq!(slurm["gpus_per_node"], Value::from(1));
    assert_eq!(slurm["gpus_per_task"], Value::from(1));
    assert_eq!(slurm["cpus_per_gpu"], Value::from(8));
    assert_eq!(slurm["mem_per_gpu"], Value::from("24G"));
    assert_eq!(slurm["gpu_bind"], Value::from("closest"));
    assert_eq!(slurm["cpu_bind"], Value::from("verbose"));
    assert_eq!(slurm["mem_bind"], Value::from("local"));
    assert_eq!(slurm["distribution"], Value::from("block:block"));
    assert_eq!(slurm["hint"], Value::from("nomultithread"));
    assert_eq!(
        slurm["metrics"],
        serde_json::json!({
            "enabled": true,
            "interval": 5,
            "collectors": ["gpu", "slurm", "cpu"]
        })
    );
    assert_eq!(
        slurm["watchdog"],
        serde_json::json!({
            "enabled": true,
            "action": "warn",
            "grace_period": 90,
            "gpu": {
                "window": 300,
                "compute_below_pct": 4,
                "memory_resident_above_pct": 30
            },
            "cpu": {
                "window": 1800,
                "compute_below_pct": 5,
                "memory_resident_above_pct": 20
            }
        })
    );
    assert_eq!(
        slurm["notify"],
        serde_json::json!({"to": "ops@example.com", "on": ["start", "fail"]})
    );

    let service_slurm = &value["services"]["app"]["slurm"];
    assert_eq!(service_slurm["placement"]["node_count"], Value::from(2));
    assert_eq!(service_slurm["placement"]["start_index"], Value::from(1));
    assert_eq!(service_slurm["placement"]["exclude"], Value::from("2"));
    assert_eq!(
        service_slurm["placement"]["allow_overlap"],
        Value::from(true)
    );
    assert_eq!(service_slurm["ntasks"], Value::from(3));
    assert_eq!(service_slurm["ntasks_per_node"], Value::from(1));
    assert_eq!(service_slurm["gpus_per_node"], Value::from(1));
    assert_eq!(service_slurm["gpus_per_task"], Value::from(1));
    assert_eq!(service_slurm["cpus_per_gpu"], Value::from(6));
    assert_eq!(service_slurm["mem_per_gpu"], Value::from("12G"));
    assert_eq!(service_slurm["gpu_bind"], Value::from("closest"));
    assert_eq!(service_slurm["time_limit"], Value::from("00:10:00"));
    assert_eq!(service_slurm["mpi"]["expected_ranks"], Value::from(3));
    assert_eq!(
        service_slurm["failure_policy"]["mode"],
        Value::from("fail_job")
    );
}

#[test]
fn config_effective_round_trips_parallelism_at_both_scopes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "parallelism.yaml",
        &format!(
            r#"
name: parallelism-config
slurm:
  cache_dir: "{}"
  nodes: 2
  gpus_per_node: 2
  parallelism:
    tensor: 2
    pipeline: 2
services:
  trainer:
    image: pytorch:latest
    command: /train.sh
    slurm:
      gpus_per_node: 2
      parallelism:
        tensor: 2
        pipeline: 1
"#,
            cache_root.path().display()
        ),
    );

    let config = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&config);
    let value: Value = serde_json::from_str(&stdout_text(&config)).expect("config json");
    assert_eq!(
        value["slurm"]["parallelism"],
        serde_json::json!({ "tensor": 2, "pipeline": 2 })
    );
    assert_eq!(
        value["services"]["trainer"]["slurm"]["parallelism"],
        serde_json::json!({ "tensor": 2, "pipeline": 1 })
    );
}

#[test]
fn validate_rejects_parallelism_gpu_mismatch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "parallelism-mismatch.yaml",
        &format!(
            r#"
name: parallelism-mismatch
slurm:
  cache_dir: "{}"
services:
  trainer:
    image: pytorch:latest
    command: /train.sh
    slurm:
      nodes: 1
      gpus_per_node: 2
      parallelism:
        tensor: 2
        pipeline: 2
"#,
            cache_root.path().display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert!(
        !output.status.success(),
        "validate must fail on a parallelism/GPU mismatch"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("parallelism") && stderr.contains("gpus_per_node"),
        "expected a scoped parallelism/GPU mismatch diagnostic, got: {stderr}"
    );
}

#[test]
fn mpi_config_is_exposed_in_machine_readable_outputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    fs::create_dir_all(tmpdir.path().join("site-mpi")).expect("site mpi");
    let compose = write_compose(
        tmpdir.path(),
        "mpi.yaml",
        &format!(
            r#"
name: mpi-json
slurm:
  nodes: 2
  cache_dir: "{}"
services:
  worker:
    image: debian:bookworm-slim
    command: /usr/local/bin/worker
    slurm:
      nodes: 2
      ntasks_per_node: 2
      mpi:
        type: pmix
        profile: openmpi
        implementation: openmpi
        expected_ranks: 4
        host_mpi:
          bind_paths:
            - ./site-mpi:/opt/site-mpi:ro
          env:
            MPI_DIR: /opt/site-mpi
"#,
            cache_root.path().display()
        ),
    );

    let config = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&config);
    let config_value: Value = serde_json::from_str(&stdout_text(&config)).expect("config json");
    assert_eq!(
        config_value["services"]["worker"]["slurm"]["mpi"]["type"],
        Value::from("pmix")
    );
    assert_eq!(
        config_value["services"]["worker"]["slurm"]["mpi"]["implementation"],
        Value::from("openmpi")
    );
    assert_eq!(
        config_value["services"]["worker"]["slurm"]["mpi"]["profile"],
        Value::from("openmpi")
    );
    assert_eq!(
        config_value["services"]["worker"]["slurm"]["mpi"]["expected_ranks"],
        Value::from(4)
    );
    assert_eq!(
        config_value["services"]["worker"]["slurm"]["mpi"]["host_mpi"]["env"]["MPI_DIR"],
        Value::from("/opt/site-mpi")
    );

    let inspect = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&inspect);
    let inspect_value: Value = serde_json::from_str(&stdout_text(&inspect)).expect("inspect json");
    assert_eq!(
        inspect_value["ordered_services"][0]["slurm"]["mpi"]["type"],
        Value::from("pmix")
    );
    assert_eq!(
        inspect_value["ordered_services"][0]["slurm"]["mpi"]["profile"],
        Value::from("openmpi")
    );
    let rendered_mounts = inspect_value["ordered_services"][0]["volumes"]
        .as_array()
        .expect("volumes");
    assert!(rendered_mounts.iter().any(|mount| {
        mount
            .as_str()
            .unwrap_or_default()
            .contains("site-mpi:/opt/site-mpi:ro")
    }));
    assert!(
        inspect_value["ordered_services"][0]["environment"]
            .as_array()
            .expect("environment")
            .iter()
            .any(|entry| entry[0] == "MPI_DIR")
    );
}

#[test]
fn mpi_profile_validation_rejects_unsupported_launcher_and_rank_mismatch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let invalid_launcher = write_compose(
        tmpdir.path(),
        "invalid-launcher.yaml",
        &format!(
            r#"
services:
  worker:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      mpi:
        type: pmix
        launcher: mpirun
slurm:
  cache_dir: "{}"
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", invalid_launcher.to_str().expect("path")],
    );
    assert_failure(&validate);
    assert!(stderr_text(&validate).contains("launcher"));

    let rank_mismatch = write_compose(
        tmpdir.path(),
        "rank-mismatch.yaml",
        &format!(
            r#"
name: rank-mismatch
slurm:
  nodes: 2
  cache_dir: "{}"
services:
  worker:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      nodes: 2
      ntasks_per_node: 2
      mpi:
        type: pmix
        expected_ranks: 3
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", rank_mismatch.to_str().expect("path")],
    );
    assert_failure(&validate);
    assert!(stderr_text(&validate).contains("expected_ranks=3"));
}

#[test]
fn mpi_profile_validation_rejects_profile_implementation_conflict() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "profile-conflict.yaml",
        &format!(
            r#"
services:
  worker:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      mpi:
        type: pmix
        profile: openmpi
        implementation: mpich
slurm:
  cache_dir: "{}"
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    assert!(stderr_text(&validate).contains("profile=openmpi conflicts"));
}

#[test]
fn mpi_profiles_validate_for_openmpi_mpich_and_intel_mpi() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "profiles.yaml",
        &format!(
            r#"
services:
  open:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      mpi:
        type: pmix
        profile: openmpi
        implementation: openmpi
  mpich:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      mpi:
        type: pmi2
        profile: mpich
        implementation: mpich
  intel:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      mpi:
        type: pmi2
        profile: intel_mpi
        implementation: intel_mpi
slurm:
  cache_dir: "{}"
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_success(&validate);
}

#[test]
fn service_hooks_are_exposed_in_machine_readable_outputs_and_render() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "hooks.yaml",
        &format!(
            r#"
name: hooks-json
slurm:
  cache_dir: "{}"
services:
  trainer:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      prologue: |
        module load cuda/12.1
      epilogue:
        context: container
        script: |
          echo "job=${{SLURM_JOB_ID}}"
      hooks:
        - on: restart
          script: |
            echo "restart ${{HPC_COMPOSE_SERVICE_NAME}}"
        - on: window_exhausted
          context: host
          script: |
            echo "window exhausted"
"#,
            cache_root.path().display()
        ),
    );

    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_success(&validate);

    let config = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&config);
    let config_value: Value = serde_json::from_str(&stdout_text(&config)).expect("config json");
    assert_eq!(
        config_value["services"]["trainer"]["slurm"]["prologue"]["context"],
        Value::from("host")
    );
    assert!(
        config_value["services"]["trainer"]["slurm"]["epilogue"]["script"]
            .as_str()
            .unwrap_or_default()
            .contains("${SLURM_JOB_ID}")
    );
    assert_eq!(
        config_value["services"]["trainer"]["slurm"]["hooks"][0]["on"],
        Value::from("restart")
    );

    let inspect = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&inspect);
    let inspect_value: Value = serde_json::from_str(&stdout_text(&inspect)).expect("inspect json");
    assert_eq!(
        inspect_value["ordered_services"][0]["slurm"]["epilogue"]["context"],
        Value::from("container")
    );
    assert_eq!(
        inspect_value["ordered_services"][0]["slurm"]["hooks"][1]["on"],
        Value::from("window_exhausted")
    );

    let render = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&render);
    let render_value: Value = serde_json::from_str(&stdout_text(&render)).expect("render json");
    let script = render_value["script"].as_str().unwrap_or_default();
    assert!(script.contains("trainer.host-prologue.sh"));
    assert!(script.contains("trainer.host-event-restart-0.sh"));
    assert!(script.contains("trainer.host-event-window_exhausted-1.sh"));
    assert!(script.contains("trainer.container-wrapper.sh"));

    let schema = run_cli(tmpdir.path(), &["schema"]);
    assert_success(&schema);
    assert!(stdout_text(&schema).contains("\"serviceEventHook\""));
    assert!(stdout_text(&schema).contains("\"window_exhausted\""));
}

#[test]
fn validate_rejects_dependency_on_ignore_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
services:
  app:
    image: redis:7
    depends_on:
      - sidecar
  sidecar:
    image: redis:7
    slurm:
      failure_policy:
        mode: ignore
"#,
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    assert!(stderr_text(&validate).contains("cannot be depended on"));
}

#[test]
fn validate_surfaces_interpolation_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
services:
  app:
    image: ${MISSING_IMAGE}
"#,
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    assert!(stderr_text(&validate).contains("missing variable 'MISSING_IMAGE'"));
}

#[test]
fn spec_foundation_aliases_and_normalizations_surface_in_outputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "foundation.yaml",
        r#"
modules:
  - cuda/${CUDA_VERSION}
services:
  single:
    image: redis:7
    command: echo ${TOKEN}
  list:
    image: redis:7
    command:
      - echo
      - ${TOKEN}
  scripted:
    image: redis:7
    script: |
      echo ${TOKEN}
      python train.py
    modules:
      - netcdf/${NETCDF_VERSION}
  explicit:
    image: redis:7
    command:
      - /bin/sh
      - -lc
      - |
        echo ${TOKEN}
        python train.py
"#,
    );

    let env = [
        ("CUDA_VERSION", "12.4"),
        ("NETCDF_VERSION", "4.9"),
        ("TOKEN", "expanded"),
    ];
    let validate = run_cli_with_env(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
        &env,
    );
    assert_success(&validate);

    let plan = run_cli_with_env(
        tmpdir.path(),
        &[
            "plan",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &env,
    );
    assert_success(&plan);
    let plan_value: Value = serde_json::from_str(&stdout_text(&plan)).expect("plan json");
    assert_eq!(plan_value["valid"], Value::from(true));

    let config = run_cli_with_env(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &env,
    );
    assert_success(&config);
    let config_value: Value = serde_json::from_str(&stdout_text(&config)).expect("config json");
    assert_eq!(
        config_value["modules"]["load"],
        serde_json::json!(["cuda/12.4"])
    );
    assert_eq!(
        config_value["services"]["single"]["command"],
        Value::from("echo ${TOKEN}")
    );
    assert_eq!(
        config_value["services"]["list"]["command"],
        serde_json::json!(["echo", "expanded"])
    );
    assert_eq!(
        config_value["services"]["scripted"]["command"][0],
        config_value["services"]["explicit"]["command"][0]
    );
    assert_eq!(
        config_value["services"]["scripted"]["command"][1],
        config_value["services"]["explicit"]["command"][1]
    );
    assert_eq!(
        config_value["services"]["scripted"]["modules"]["load"],
        serde_json::json!(["netcdf/4.9"])
    );
}

#[test]
fn services_and_steps_together_fail_clearly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "both.yaml",
        r#"
services:
  app:
    image: redis:7
steps:
  other:
    image: redis:7
"#,
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    assert!(stderr_text(&validate).contains("unsupported key 'steps'"));
}

#[test]
fn schema_command_emits_checked_in_schema() {
    let output = run_cli(repo_root(), &["schema"]);
    assert_success(&output);
    assert!(stderr_text(&output).is_empty());

    let stdout = stdout_text(&output);
    let value: Value = serde_json::from_str(&stdout).expect("schema json");
    assert_eq!(
        value["$schema"],
        Value::from("http://json-schema.org/draft-07/schema")
    );
    assert_eq!(value["additionalProperties"], Value::from(false));
    assert_eq!(
        value["properties"]["version"]["oneOf"],
        serde_json::json!([
            {
                "type": "string",
                "const": "2"
            },
            {
                "type": "integer",
                "const": 2
            }
        ])
    );
    assert!(value["properties"]["extends"].is_object());
    assert!(value["properties"]["services"].is_object());
    assert!(value["properties"]["modules"].is_object());
    assert!(value["properties"]["spack"].is_object());
    assert!(value["properties"]["environment"].is_object());
    assert!(value["properties"]["slurm"].is_object());
    assert!(value["definitions"]["rootExtends"].is_object());
    assert!(value["definitions"]["serviceExtends"].is_object());
    assert!(value["definitions"]["service"]["properties"]["extends"].is_object());
    assert!(value["definitions"]["service"]["properties"]["script"].is_object());
    assert!(value["definitions"]["service"]["properties"]["modules"].is_object());
    assert_eq!(
        value["definitions"]["dependencyCondition"]["properties"]["condition"]["enum"],
        serde_json::json!([
            "service_started",
            "service_healthy",
            "service_completed_successfully"
        ])
    );
    assert_eq!(
        value["definitions"]["mpi"]["properties"]["type"]["pattern"],
        Value::from("^[A-Za-z0-9_][A-Za-z0-9_.+-]*$")
    );
    assert_eq!(
        value["definitions"]["mpi"]["properties"]["implementation"]["enum"][0],
        Value::from("openmpi")
    );
    assert_eq!(
        value["definitions"]["positiveInteger"]["minimum"],
        Value::from(1)
    );

    let checked_in = fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
        .expect("checked-in schema");
    let expected = if checked_in.ends_with('\n') {
        checked_in
    } else {
        format!("{checked_in}\n")
    };
    assert_eq!(stdout, expected);
}

#[test]
fn schema_output_precedes_kind_and_ignores_context_options() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_settings = tmpdir.path().join("missing-settings.toml");

    let output = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "--settings-file",
            missing_settings.to_str().expect("settings path"),
            "--profile",
            "missing-profile",
            "schema",
            "--kind",
            "settings",
            "--output",
            "status",
        ],
    );

    assert_success(&output);
    assert!(output.stderr.is_empty());
    let checked_in = fs::read_to_string(repo_root().join("schema/outputs/status.schema.json"))
        .expect("checked-in status output schema");
    let expected = if checked_in.ends_with('\n') {
        checked_in
    } else {
        format!("{checked_in}\n")
    };
    assert_eq!(output.stdout, expected.as_bytes());
}

#[test]
fn schema_unknown_output_preserves_exact_registry_order_diagnostic() {
    let output = run_cli(
        repo_root(),
        &["schema", "--output", "definitely-not-a-command"],
    );

    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert_eq!(
        stderr_text(&output),
        "error: unknown output schema 'definitely-not-a-command'; known commands: jobs-list, jobs-export, jobs-trends, status, ps, stats, stats-jsonl, artifacts, diff, diff-matrix, diff-spec, clean, prepare, preflight, doctor, validate, render, cache-inspect, cache-prune, cache-sign, up, cancel, restart, dependencies, metrics-probe, cache-list, spec-config, spec-inspect, doctor-mpi-smoke, doctor-fabric-smoke, doctor-readiness, doctor-phases, doctor-cluster-report, diagnostic-notice, test, pull, reach, notebook-dry-run, notebook, debug, explain, lint, plan, context, workspace-status, workspace-allocate, workspace-extend, workspace-release, vars, events, prompt, remote-status, remote-login, remote-logout\n"
    );
}

#[test]
fn schema_matches_new_resource_validation_surface() {
    let output = run_cli(repo_root(), &["schema"]);
    assert_success(&output);
    let value: Value = serde_json::from_str(&stdout_text(&output)).expect("schema json");
    let slurm = &value["definitions"]["slurm"]["properties"];
    let service_slurm = &value["definitions"]["serviceSlurm"]["properties"];
    let placement = &value["definitions"]["servicePlacement"]["properties"];

    for field in [
        "ntasks",
        "ntasks_per_node",
        "gpus_per_node",
        "gpus_per_task",
        "cpus_per_gpu",
    ] {
        assert_eq!(
            slurm[field]["$ref"],
            Value::from("#/definitions/positiveInteger"),
            "top-level slurm.{field}"
        );
        assert_eq!(
            service_slurm[field]["$ref"],
            Value::from("#/definitions/positiveInteger"),
            "service slurm.{field}"
        );
    }
    assert_eq!(
        placement["node_count"]["$ref"],
        Value::from("#/definitions/positiveInteger")
    );
    assert_eq!(placement["node_percent"]["minimum"], Value::from(1));
    assert_eq!(placement["node_percent"]["maximum"], Value::from(100));
    assert_eq!(
        placement["start_index"]["$ref"],
        Value::from("#/definitions/nonNegativeInteger")
    );
    assert_eq!(
        value["definitions"]["mpi"]["properties"]["expected_ranks"]["$ref"],
        Value::from("#/definitions/positiveInteger")
    );
    for scope in ["slurm", "serviceSlurm"] {
        assert_eq!(
            value["definitions"][scope]["properties"]["parallelism"]["$ref"],
            Value::from("#/definitions/parallelism"),
            "{scope} slurm.parallelism ref"
        );
    }
    let parallelism = &value["definitions"]["parallelism"];
    assert_eq!(
        parallelism["properties"]["tensor"]["$ref"],
        Value::from("#/definitions/positiveInteger")
    );
    assert_eq!(
        parallelism["properties"]["pipeline"]["$ref"],
        Value::from("#/definitions/positiveInteger")
    );
    assert_eq!(
        parallelism["required"],
        serde_json::json!(["tensor", "pipeline"])
    );
    assert_eq!(parallelism["additionalProperties"], Value::from(false));
}

#[test]
fn schema_encodes_runtime_conditionals_and_readiness_bounds() {
    let value = load_schema_json();

    assert_eq!(
        value["definitions"]["secrets"]["propertyNames"]["pattern"],
        Value::from("^[A-Za-z_][A-Za-z0-9_]*$")
    );
    assert_eq!(
        value["definitions"]["secretSource"]["oneOf"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );

    let service_constraints = value["definitions"]["service"]["allOf"]
        .as_array()
        .expect("service constraints");
    for required in [
        serde_json::json!(["script", "command"]),
        serde_json::json!(["script", "entrypoint"]),
    ] {
        assert!(
            service_constraints
                .iter()
                .any(|constraint| constraint["not"]["required"] == required),
            "missing service exclusion for {required}"
        );
    }

    let readiness = value["definitions"]["readiness"]["oneOf"]
        .as_array()
        .expect("readiness variants");
    // Shorthand string + integer port + 4 object variants (sleep, tcp, log, http)
    let obj_variants: Vec<&Value> = readiness
        .iter()
        .filter(|v| v.get("properties").is_some())
        .collect();
    assert_eq!(obj_variants.len(), 4);
    for variant in obj_variants.iter().skip(1) {
        assert_eq!(
            variant["properties"]["timeout"]["$ref"],
            Value::from("#/definitions/positiveSpecDuration")
        );
    }
    assert_eq!(
        obj_variants[2]["properties"]["pattern"]["minLength"],
        Value::from(1)
    );
    assert_eq!(
        obj_variants[3]["properties"]["url"]["minLength"],
        Value::from(1)
    );
}

fn load_schema_json() -> Value {
    let output = run_cli(repo_root(), &["schema"]);
    assert_success(&output);
    serde_json::from_str(&stdout_text(&output)).expect("schema json")
}

fn schema_definition_keys(value: &Value, definition: &str) -> BTreeSet<String> {
    value["definitions"][definition]["properties"]
        .as_object()
        .unwrap_or_else(|| panic!("definition `{definition}` has no properties"))
        .keys()
        .cloned()
        .collect()
}

#[test]
fn schema_root_and_service_keys_match_parser_whitelists() {
    let value = load_schema_json();

    let root_keys: BTreeSet<&str> = [
        "environment",
        "extends",
        "modules",
        "name",
        "runtime",
        "secrets",
        "services",
        "slurm",
        "spack",
        "version",
    ]
    .into_iter()
    .collect();
    let actual_root: BTreeSet<String> = value["properties"]
        .as_object()
        .expect("root properties")
        .keys()
        .cloned()
        .collect();
    let root_ref: BTreeSet<String> = root_keys.iter().map(|s| s.to_string()).collect();
    assert_eq!(actual_root, root_ref, "root property key drift");

    let service_keys: BTreeSet<&str> = [
        "extends",
        "image",
        "command",
        "entrypoint",
        "wrap",
        "script",
        "env_file",
        "environment",
        "modules",
        "spack",
        "volumes",
        "working_dir",
        "depends_on",
        "readiness",
        "assert",
        "prepare",
        "read_only",
        "slurm",
    ]
    .into_iter()
    .collect();
    let actual_service = schema_definition_keys(&value, "service");
    let service_ref: BTreeSet<String> = service_keys.iter().map(|s| s.to_string()).collect();
    assert_eq!(actual_service, service_ref, "service property key drift");
}

#[test]
fn schema_definition_property_keys_match_exhaustive_catalog() {
    let value = load_schema_json();

    let catalog: &[(&str, &[&str])] = &[
        (
            "slurm",
            &[
                "resources",
                "job_name",
                "partition",
                "account",
                "qos",
                "reservation",
                "licenses",
                "time",
                "nodes",
                "ntasks",
                "ntasks_per_node",
                "cpus_per_task",
                "mem",
                "gres",
                "gpus",
                "gpus_per_node",
                "gpus_per_task",
                "cpus_per_gpu",
                "mem_per_gpu",
                "gpu_bind",
                "cpu_bind",
                "mem_bind",
                "distribution",
                "hint",
                "constraint",
                "output",
                "error",
                "chdir",
                "array",
                "dependency",
                "requeue",
                "signal",
                "cache_dir",
                "enroot_temp_dir",
                "runtime_root",
                "cleanup",
                "scratch",
                "stage_in",
                "stage_out",
                "burst_buffer",
                "metrics",
                "watchdog",
                "phases",
                "extract",
                "artifacts",
                "resume",
                "notify",
                "setup",
                "env",
                "submit_args",
                "parallelism",
                "complete_on",
                "teardown_grace",
            ],
        ),
        ("cleanup", &["runtime_cache"]),
        (
            "serviceSlurm",
            &[
                "nodes",
                "placement",
                "ntasks",
                "ntasks_per_node",
                "cpus_per_task",
                "gpus",
                "gres",
                "gpus_per_node",
                "gpus_per_task",
                "cpus_per_gpu",
                "mem_per_gpu",
                "gpu_bind",
                "cpu_bind",
                "mem_bind",
                "distribution",
                "hint",
                "time_limit",
                "extra_srun_args",
                "mpi",
                "failure_policy",
                "prologue",
                "epilogue",
                "hooks",
                "scratch",
                "parallelism",
                "env",
            ],
        ),
        ("scratch", &["scope", "base", "mount", "cleanup"]),
        ("stageIn", &["from", "to", "mode", "hf"]),
        ("hfStageSource", &["repo", "revision", "kind"]),
        ("stageOut", &["from", "to", "when", "mode"]),
        ("burstBuffer", &["directives"]),
        ("metrics", &["enabled", "interval", "collectors"]),
        (
            "watchdog",
            &["enabled", "action", "grace_period", "gpu", "cpu"],
        ),
        (
            "watchdogResource",
            &["window", "compute_below_pct", "memory_resident_above_pct"],
        ),
        (
            "phase",
            &[
                "name",
                "track",
                "enter",
                "exit",
                "expect_idle",
                "expect",
                "expect_count",
                "watchdog",
                "warn_after",
                "min",
                "repeat",
            ],
        ),
        ("phaseWatchdog", &["gpu", "cpu"]),
        (
            "artifacts",
            &[
                "collect",
                "export_dir",
                "paths",
                "bundles",
                "digests",
                "digest_timeout",
            ],
        ),
        ("artifactBundle", &["paths"]),
        ("resume", &["path"]),
        ("notify", &["to", "on"]),
        ("serviceScratch", &["enabled"]),
        (
            "servicePlacement",
            &[
                "node_range",
                "node_count",
                "node_percent",
                "share_with",
                "start_index",
                "exclude",
                "allow_overlap",
            ],
        ),
        ("serviceEventHook", &["on", "context", "script"]),
        (
            "mpi",
            &[
                "type",
                "profile",
                "implementation",
                "expected_ranks",
                "host_mpi",
            ],
        ),
        ("hostMpi", &["bind_paths", "env"]),
        ("parallelism", &["tensor", "pipeline"]),
        ("signal", &["name", "at", "shell"]),
        (
            "failurePolicy",
            &[
                "mode",
                "max_restarts",
                "backoff",
                "window",
                "max_restarts_in_window",
            ],
        ),
        (
            "serviceAssert",
            &["exit_code", "artifacts_contain", "max_duration"],
        ),
        ("prepare", &["commands", "mounts", "env", "root"]),
        ("runtime", &["backend", "gpu", "verify", "isolation"]),
        (
            "runtimeVerify",
            &[
                "policy",
                "method",
                "key",
                "cert_identity",
                "cert_oidc_issuer",
                "require_digest",
                "at_launch",
            ],
        ),
        ("runtimeIsolation", &["mount_home", "remap_root"]),
        (
            "extractRule",
            &["name", "service", "pattern", "unit", "direction"],
        ),
    ];

    for (def_name, expected_keys) in catalog {
        let expected: BTreeSet<String> = expected_keys.iter().map(|s| s.to_string()).collect();
        let actual = schema_definition_keys(&value, def_name);
        assert_eq!(
            actual, expected,
            "property key drift in definition `{def_name}`"
        );

        assert_eq!(
            value["definitions"][def_name]["additionalProperties"],
            Value::from(false),
            "definition `{def_name}` must have additionalProperties: false"
        );
    }

    let phase_trigger_variants: Vec<&Value> = value["definitions"]["phaseTrigger"]["oneOf"]
        .as_array()
        .expect("phaseTrigger.oneOf must be an array")
        .iter()
        .filter(|v| v.get("properties").is_some())
        .collect();
    assert_eq!(
        phase_trigger_variants.len(),
        3,
        "phaseTrigger.oneOf must cover service, marker, and log triggers"
    );
    let mut trigger_types = BTreeSet::new();
    for variant in phase_trigger_variants {
        assert_eq!(
            variant["additionalProperties"],
            Value::from(false),
            "every phaseTrigger.oneOf variant must have additionalProperties: false"
        );
        let kind = variant["properties"]["type"]["const"]
            .as_str()
            .expect("phaseTrigger variant type.const");
        trigger_types.insert(kind.to_string());
    }
    assert_eq!(
        trigger_types,
        ["log", "marker", "service"]
            .into_iter()
            .map(String::from)
            .collect::<BTreeSet<_>>()
    );
}

#[test]
fn schema_enum_values_match_rust_variants() {
    let value = load_schema_json();
    let slurm = &value["definitions"]["slurm"]["properties"];
    let service_slurm = &value["definitions"]["serviceSlurm"]["properties"];

    let cases: &[(&str, Value, &[&str])] = &[
        // runtime enums
        (
            "runtime.backend",
            value["definitions"]["runtime"]["properties"]["backend"]["enum"].clone(),
            &["pyxis", "apptainer", "singularity", "host"],
        ),
        (
            "runtime.gpu",
            value["definitions"]["runtime"]["properties"]["gpu"]["enum"].clone(),
            &["auto", "none", "nvidia"],
        ),
        // mpi enums
        (
            "mpi.implementation",
            value["definitions"]["mpi"]["properties"]["implementation"]["enum"].clone(),
            &[
                "openmpi",
                "mpich",
                "intel_mpi",
                "mvapich2",
                "cray_mpi",
                "hpe_mpi",
                "unknown",
            ],
        ),
        (
            "mpi.profile",
            value["definitions"]["mpi"]["properties"]["profile"]["enum"].clone(),
            &["openmpi", "mpich", "intel_mpi"],
        ),
        // scratch enums
        (
            "scratch.scope",
            value["definitions"]["scratch"]["properties"]["scope"]["enum"].clone(),
            &["shared", "node_local"],
        ),
        (
            "scratch.cleanup",
            value["definitions"]["scratch"]["properties"]["cleanup"]["enum"].clone(),
            &["always", "on_success", "never"],
        ),
        (
            "cleanup.runtime_cache",
            value["definitions"]["cleanup"]["properties"]["runtime_cache"]["enum"].clone(),
            &["never", "on_success", "always"],
        ),
        // stage enums
        (
            "stage_mode",
            value["definitions"]["stageMode"]["enum"].clone(),
            &["rsync", "copy"],
        ),
        (
            "stage_out.when",
            value["definitions"]["stageOut"]["properties"]["when"]["enum"].clone(),
            &["always", "on_success", "on_failure"],
        ),
        // metrics
        (
            "metrics.collectors[item]",
            value["definitions"]["metrics"]["properties"]["collectors"]["items"]["enum"].clone(),
            &["gpu", "slurm", "cpu"],
        ),
        // artifacts
        (
            "artifacts.collect",
            value["definitions"]["artifacts"]["properties"]["collect"]["enum"].clone(),
            &["always", "on_success", "on_failure"],
        ),
        // notify
        (
            "notify.on[item]",
            value["definitions"]["notify"]["properties"]["on"]["items"]["enum"].clone(),
            &[
                "start",
                "end",
                "fail",
                "requeue",
                "invalid_depend",
                "stage_out",
                "time_limit",
                "time_limit_90",
                "time_limit_80",
                "time_limit_50",
                "array_tasks",
                "all",
            ],
        ),
        // failure_policy
        (
            "failure_policy.mode",
            value["definitions"]["failurePolicy"]["properties"]["mode"]["enum"].clone(),
            &["fail_job", "ignore", "restart_on_failure"],
        ),
        // service hooks
        (
            "service_event_hook.on",
            value["definitions"]["serviceEventHook"]["properties"]["on"]["enum"].clone(),
            &["restart", "window_exhausted"],
        ),
        (
            "service_hook.context",
            value["definitions"]["serviceHook"]["oneOf"][1]["properties"]["context"]["enum"]
                .clone(),
            &["host", "container"],
        ),
        // dependency conditions
        (
            "depends_on.condition",
            value["definitions"]["dependencyCondition"]["properties"]["condition"]["enum"].clone(),
            &[
                "service_started",
                "service_healthy",
                "service_completed_successfully",
            ],
        ),
        (
            "dependency.condition",
            value["definitions"]["jobDependency"]["properties"]["condition"]["enum"].clone(),
            &["afterok", "afterany", "afternotok"],
        ),
    ];

    // Touch slurm and service_slurm so bindings aren't flagged unused
    let _ = (&slurm["dependency"], &service_slurm["mpi"]);

    for (label, actual, expected) in cases {
        let expected_json: Vec<Value> = expected.iter().map(|s| Value::from(*s)).collect();
        assert_eq!(
            actual,
            &Value::from(expected_json),
            "enum value drift for `{label}`"
        );
    }
}

#[test]
fn schema_email_notify_on_enum_lists_every_mail_type_token() {
    let tokens = [
        "start",
        "end",
        "fail",
        "requeue",
        "invalid_depend",
        "stage_out",
        "time_limit",
        "time_limit_90",
        "time_limit_80",
        "time_limit_50",
        "array_tasks",
        "all",
    ];

    let value = load_schema_json();
    let enum_json = value["definitions"]["notify"]["properties"]["on"]["items"]["enum"].clone();
    let expected: Vec<Value> = tokens.iter().map(|s| Value::from(*s)).collect();
    assert_eq!(
        enum_json,
        Value::from(expected),
        "notify.on enum drifted from the NotifyEvent variant set"
    );

    // Every schema token must also parse through the real deserializer. Each
    // token is loaded on its own so `array_tasks` gets a matching `array`.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for token in tokens {
        let array_line = if token == "array_tasks" {
            "  array: \"0-3\"\n"
        } else {
            ""
        };
        let body = format!(
            r#"
name: notify-token
slurm:
{array_line}  notify:
    to: user@example.com
    on:
      - {token}
services:
  app:
    image: redis:7
    command: /bin/true
"#,
        );
        let compose = write_compose(tmpdir.path(), "notify-token.yaml", &body);
        let validate = run_cli(
            tmpdir.path(),
            &["validate", "-f", compose.to_str().expect("path")],
        );
        assert_success(&validate);
    }
}

#[test]
fn schema_settings_command_emits_checked_in_schema() {
    let output = run_cli(repo_root(), &["schema", "--kind", "settings"]);
    assert_success(&output);
    assert!(stderr_text(&output).is_empty());

    let stdout = stdout_text(&output);
    let value: Value = serde_json::from_str(&stdout).expect("settings schema json");
    assert_eq!(
        value["$schema"],
        Value::from("http://json-schema.org/draft-07/schema")
    );
    assert_eq!(value["additionalProperties"], Value::from(false));
    assert_eq!(value["properties"]["version"]["const"], Value::from(1));
    assert!(value["properties"]["defaults"].is_object());
    assert!(value["properties"]["profiles"].is_object());
    assert!(value["properties"]["resource_profiles"].is_object());

    let checked_in =
        fs::read_to_string(repo_root().join("schema/hpc-compose-settings.schema.json"))
            .expect("checked-in settings schema");
    let expected = if checked_in.ends_with('\n') {
        checked_in
    } else {
        format!("{checked_in}\n")
    };
    assert_eq!(stdout, expected);
}

#[test]
fn settings_schema_definition_keys_match_exhaustive_catalog() {
    let output = run_cli(repo_root(), &["schema", "--kind", "settings"]);
    assert_success(&output);
    let value: Value = serde_json::from_str(&stdout_text(&output)).expect("settings schema json");

    let catalog: &[(&str, &[&str])] = &[
        (
            "profileDefaults",
            &[
                "compose_file",
                "compose_files",
                "env_files",
                "env",
                "binaries",
                "cache",
                "workspace",
                "login_host",
                "login_user",
                "remote_dir",
                "ssh_opts",
                "cluster_profile",
                "trust",
            ],
        ),
        (
            "binaryOverrides",
            &[
                "enroot",
                "apptainer",
                "singularity",
                "salloc",
                "sbatch",
                "srun",
                "scontrol",
                "sinfo",
                "squeue",
                "sacct",
                "sstat",
                "scancel",
                "ssh",
                "rsync",
                "ssh_keygen",
                "cosign",
            ],
        ),
        ("cacheSettings", &["dir", "enroot_temp_dir"]),
        (
            "workspaceSettings",
            &[
                "name",
                "duration_days",
                "auto_allocate",
                "auto_extend",
                "warn_days_left",
                "queue_buffer_days",
            ],
        ),
        (
            "resourceProfile",
            &[
                "partition",
                "account",
                "qos",
                "time",
                "nodes",
                "ntasks",
                "ntasks_per_node",
                "cpus_per_task",
                "mem",
                "gres",
                "gpus",
                "gpus_per_node",
                "gpus_per_task",
                "cpus_per_gpu",
                "mem_per_gpu",
                "gpu_bind",
                "cpu_bind",
                "mem_bind",
                "distribution",
                "hint",
                "constraint",
            ],
        ),
        (
            "watchSettings",
            &["sort", "wrap", "refresh_ms", "metrics_refresh_ms", "mouse"],
        ),
        (
            "trustSettings",
            &[
                "sign",
                "signing_key",
                "verify_key",
                "allowed_signers",
                "container_verify_key",
                "containers",
                "verify_containers_at_launch",
            ],
        ),
    ];

    for (def_name, expected_keys) in catalog {
        let expected: BTreeSet<String> = expected_keys.iter().map(|s| s.to_string()).collect();
        let actual = schema_definition_keys(&value, def_name);
        assert_eq!(
            actual, expected,
            "settings property key drift in definition `{def_name}`"
        );
        assert_eq!(
            value["definitions"][def_name]["additionalProperties"],
            Value::from(false),
            "settings definition `{def_name}` must have additionalProperties: false"
        );
    }
}

#[test]
fn shipped_examples_render_to_stable_scripts() {
    let repo = repo_root();
    let examples = [
        "minimal-batch.yaml",
        "training-resume.yaml",
        "multi-node-mpi.yaml",
        "postgres-etl.yaml",
    ];

    for example in examples {
        let output = Command::new(bin_path())
            .current_dir(repo)
            .args(["render", "-f"])
            .arg(repo.join("examples").join(example))
            .env_remove("CACHE_DIR")
            .output()
            .expect("render example");
        assert_success(&output);
        let script = stdout_text(&output);
        assert!(script.starts_with("#!/bin/bash\n# shellcheck shell=bash\n"));
        assert!(script.contains("set -euo pipefail\n"));
        assert!(script.contains("resolve_allocation_metadata()"));
        assert!(script.contains("monitor_services()"));
        assert!(!script.contains("${CACHE_DIR:-"));
    }
}

#[test]
fn rendered_minimal_batch_keeps_stable_header_section() {
    let repo = repo_root();
    let output = Command::new(bin_path())
        .current_dir(repo)
        .args(["render", "-f"])
        .arg(repo.join("examples/minimal-batch.yaml"))
        .env_remove("CACHE_DIR")
        .output()
        .expect("render minimal example");
    assert_success(&output);

    let script = stdout_text(&output);
    let header = script.split("\n\n").next().expect("rendered script header");
    assert_eq!(
        header,
        "#!/bin/bash\n# shellcheck shell=bash\n# shellcheck disable=SC2016\n# Generated by hpc-compose for job minimal-batch\n#SBATCH --job-name=minimal-batch\n#SBATCH --nodes=1\n#SBATCH --time=00:10:00\n#SBATCH --cpus-per-task=2\n#SBATCH --mem=4G"
    );
    assert!(script.contains("local -a service_cmd=('/bin/sh' '-lc'"));
    assert!(script.contains("register_service 'app'"));
}

#[test]
fn secrets_from_file_resolve_and_are_redacted_in_config() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    fs::write(tmpdir.path().join("token.txt"), "hf-secret-value-123\n").expect("secret file");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: secrets-demo
slurm:
  cache_dir: {}
secrets:
  hf_token:
    file: ./token.txt
services:
  app:
    image: redis:7
    environment:
      HF_TOKEN: ${{hf_token}}
      MODEL: llama
    command: ["/bin/sh", "-lc", "echo prefix-${{hf_token}}"]
"#,
            cache_root.path().display()
        ),
    );

    // validate must accept the secrets block and resolve ${hf_token}.
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_success(&validate);

    // config must redact the secret-sourced value but keep benign values.
    let config = run_cli(
        tmpdir.path(),
        &["config", "-f", compose.to_str().expect("path")],
    );
    let config_stdout = stdout_text(&config);
    assert!(
        config_stdout.contains("HF_TOKEN: <redacted>"),
        "secret value must be redacted in config:\n{config_stdout}"
    );
    assert!(
        config_stdout.contains("MODEL: llama"),
        "benign value must remain:\n{config_stdout}"
    );
    assert!(
        !config_stdout.contains("hf-secret-value-123"),
        "raw secret value must never appear:\n{config_stdout}"
    );
    assert!(
        config_stdout.contains("echo prefix-<redacted>"),
        "secret interpolation outside environment must be redacted:\n{config_stdout}"
    );

    let config_json = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&config_json);
    let config_json_stdout = stdout_text(&config_json);
    assert!(
        !config_json_stdout.contains("hf-secret-value-123"),
        "config JSON must not leak raw secret values:\n{config_json_stdout}"
    );
    let config_payload: Value =
        serde_json::from_str(&config_json_stdout).expect("config json redacted");
    assert_eq!(
        config_payload["services"]["app"]["environment"]["HF_TOKEN"],
        Value::from("<redacted>")
    );
    assert_eq!(
        config_payload["services"]["app"]["command"][2],
        Value::from("echo prefix-<redacted>")
    );

    let inspect_json = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&inspect_json);
    let inspect_json_stdout = stdout_text(&inspect_json);
    assert!(
        !inspect_json_stdout.contains("hf-secret-value-123"),
        "inspect JSON must not leak raw secret values:\n{inspect_json_stdout}"
    );
    assert!(
        inspect_json_stdout.contains("echo prefix-<redacted>"),
        "runtime plan command should redact secret interpolation:\n{inspect_json_stdout}"
    );

    let inspect_verbose = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--verbose",
        ],
    );
    assert_success(&inspect_verbose);
    let inspect_verbose_stdout = stdout_text(&inspect_verbose);
    assert!(
        !inspect_verbose_stdout.contains("hf-secret-value-123"),
        "inspect verbose text must not leak raw secret values:\n{inspect_verbose_stdout}"
    );
    assert!(
        inspect_verbose_stdout.contains("echo prefix-<redacted>"),
        "inspect verbose command should redact secret interpolation:\n{inspect_verbose_stdout}"
    );

    // --show-values must reveal the secret for operators who opt in.
    let revealed = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            compose.to_str().expect("path"),
            "--show-values",
        ],
    );
    assert!(stdout_text(&revealed).contains("HF_TOKEN: hf-secret-value-123"));
    assert!(stdout_text(&revealed).contains("echo prefix-hf-secret-value-123"));
}

#[test]
fn plan_redacts_secret_values_in_all_output_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    fs::write(tmpdir.path().join("token.txt"), "hf-secret-value-123\n").expect("secret file");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: secrets-plan-demo
slurm:
  cache_dir: {}
secrets:
  hf_token:
    file: ./token.txt
services:
  app:
    image: redis:7
    environment:
      HF_TOKEN: ${{hf_token}}
      MODEL: llama
    command: ["/bin/sh", "-lc", "echo prefix-${{hf_token}}"]
"#,
            cache_root.path().display()
        ),
    );

    // plan --format json must redact the resolved secret in the runtime plan.
    let plan_json = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&plan_json);
    let plan_json_stdout = stdout_text(&plan_json);
    assert!(
        !plan_json_stdout.contains("hf-secret-value-123"),
        "plan JSON must not leak raw secret values:\n{plan_json_stdout}"
    );
    assert!(
        plan_json_stdout.contains("echo prefix-<redacted>"),
        "plan runtime plan command should redact secret interpolation:\n{plan_json_stdout}"
    );

    // plan --verbose text must redact resolved argv too.
    let plan_verbose = run_cli(
        tmpdir.path(),
        &["plan", "-f", compose.to_str().expect("path"), "--verbose"],
    );
    assert_success(&plan_verbose);
    let plan_verbose_stdout = stdout_text(&plan_verbose);
    assert!(
        !plan_verbose_stdout.contains("hf-secret-value-123"),
        "plan verbose text must not leak raw secret values:\n{plan_verbose_stdout}"
    );
    assert!(
        plan_verbose_stdout.contains("echo prefix-<redacted>"),
        "plan verbose command should redact secret interpolation:\n{plan_verbose_stdout}"
    );
}

#[test]
fn secrets_from_env_resolve_via_process_env() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: secrets-env-demo
slurm:
  cache_dir: {}
secrets:
  db_password:
    env: DB_PASSWORD
services:
  app:
    image: redis:7
    environment:
      DB_PASSWORD: ${{db_password}}
    command: /bin/true
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli_with_env(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
        &[("DB_PASSWORD", "s3cret")],
    );
    assert_success(&validate);
    let config = run_cli_with_env(
        tmpdir.path(),
        &["config", "-f", compose.to_str().expect("path")],
        &[("DB_PASSWORD", "s3cret")],
    );
    let config_stdout = stdout_text(&config);
    assert!(config_stdout.contains("DB_PASSWORD: <redacted>"));
    assert!(!config_stdout.contains("s3cret"));
}

#[test]
fn secrets_reject_when_both_file_and_env_set() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    fs::write(tmpdir.path().join("tok.txt"), "x\n").expect("secret file");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: secrets-bad
slurm:
  cache_dir: {}
secrets:
  bad:
    file: ./tok.txt
    env: SOME_VAR
services:
  app:
    image: redis:7
    command: /bin/true
"#,
            cache_root.path().display()
        ),
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&validate);
    let combined = format!("{}\n{}", stdout_text(&validate), stderr_text(&validate));
    assert!(
        combined.contains("exactly one of 'file' or 'env'"),
        "expected one-of validation error:\n{combined}"
    );
}

// --- staged-input content-addressed store (CAS) ---

fn seed_staged_input(
    cache_dir: &std::path::Path,
    kind: hpc_compose::cache::dataset::StagedInputKind,
    uri: &str,
) -> std::path::PathBuf {
    use hpc_compose::cache::dataset::{StagedInputProof, StagedInputSpec, ensure_staged_input};
    let spec = StagedInputSpec::new(kind, uri, Some("v1".into()));
    let (dir, _action) = ensure_staged_input(cache_dir, &spec, |dest| {
        fs::write(dest.join("payload.bin"), b"data").expect("payload");
        Ok(StagedInputProof::default())
    })
    .expect("seed staged input");
    dir
}

#[test]
fn cache_list_reports_staged_dataset_entries() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache dir");
    let dir = seed_staged_input(
        &cache_dir,
        hpc_compose::cache::dataset::StagedInputKind::Dataset,
        "hf://org/cifar10",
    );
    assert!(dir.is_dir());

    let list_text = run_cli(
        tmpdir.path(),
        &[
            "cache",
            "list",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
        ],
    );
    assert_success(&list_text);
    assert!(stdout_text(&list_text).contains("dataset"));

    let list_json = run_cli(
        tmpdir.path(),
        &[
            "cache",
            "list",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&list_json);
    let value: Value = serde_json::from_str(&stdout_text(&list_json)).expect("list json");
    let entries = value.as_array().expect("entries array");
    let dataset = entries
        .iter()
        .find(|e| e["kind"] == "dataset")
        .expect("dataset entry present");
    assert_eq!(dataset["uri"], Value::from("hf://org/cifar10"));
    assert_eq!(dataset["revision"], Value::from("v1"));
    assert_eq!(
        dataset["artifact_path"],
        Value::from(dir.display().to_string())
    );
}

#[test]
fn cache_prune_age_removes_staged_inputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache dir");
    let dir = seed_staged_input(
        &cache_dir,
        hpc_compose::cache::dataset::StagedInputKind::Model,
        "hf://org/llm",
    );
    assert!(dir.is_dir());

    let prune = run_cli(
        tmpdir.path(),
        &[
            "cache",
            "prune",
            "--age",
            "0",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--yes",
        ],
    );
    assert_success(&prune);
    assert!(!dir.exists(), "staged model dir removed by prune --age 0");
}

#[test]
fn rendered_script_unchanged_by_staged_input_cache() {
    // A CAS entry living under the same cache_dir must not change the rendered
    // batch script, and must never leak a datasets/models path or hf:// URI.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let before = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "--show-script",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&before);
    let before_value: Value = serde_json::from_str(&stdout_text(&before)).expect("before json");
    let before_script = before_value["script"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(!before_script.is_empty());

    // Seed staged inputs (dataset + model) under the very same cache dir.
    seed_staged_input(
        &cache_dir,
        hpc_compose::cache::dataset::StagedInputKind::Dataset,
        "hf://org/cifar10",
    );
    seed_staged_input(
        &cache_dir,
        hpc_compose::cache::dataset::StagedInputKind::Model,
        "hf://org/llm",
    );

    let after = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "--show-script",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&after);
    let after_value: Value = serde_json::from_str(&stdout_text(&after)).expect("after json");
    let after_script = after_value["script"].as_str().unwrap_or_default();

    assert_eq!(
        before_script, after_script,
        "presence of a CAS entry must not alter the rendered script"
    );
    assert!(
        !after_script.contains("/datasets/") && !after_script.contains("/models/"),
        "no staged-input cache path may leak into the rendered script"
    );
    assert!(
        !after_script.contains("hf://"),
        "no staged-input URI may leak into the rendered script"
    );
}

#[test]
fn multi_file_overlays_merge_semantics_tags_anchoring_and_provenance() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    fs::create_dir_all(root.join("overlays")).expect("overlays dir");
    fs::write(root.join(".env"), "MODEL_TAG=base-v1\n").expect("write .env");
    fs::write(root.join("base.env"), "FROM_BASE_ENV=1\nSHARED=base\n").expect("base.env");
    fs::write(root.join("site.env"), "FROM_SITE_ENV=2\nSHARED=site\n").expect("site.env");
    fs::write(root.join("token.txt"), "top-secret-token\n").expect("secret");

    let base = write_compose(
        root,
        "base.yaml",
        r#"
name: demo
secrets:
  api_token:
    file: token.txt
slurm:
  partition: cpu
  mem: 8G
  submit_args:
    - "--exclusive"
  complete_on:
    - worker
  metrics:
    collectors: [cpu, mem]
  artifacts:
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/base.json
services:
  db:
    image: redis:7
  worker:
    image: python:${MODEL_TAG}
    entrypoint: ["python3"]
    command: ["-m", "old_worker"]
    env_file: base.env
    environment:
      - KEEP=base
      - OVERRIDE=base
      - DROP_ME=yes
    depends_on:
      - db
    volumes:
      - ./data:/data
      - ./keep:/keep:ro
    slurm:
      extra_srun_args: ["--label"]
    prepare:
      commands:
        - echo base-prep
  legacy:
    image: alpine:3.20
"#,
    );

    let site = write_compose(
        root,
        "overlays/site.yaml",
        r#"
slurm:
  partition: gpu
  submit_args:
    - "--comment=site"
  complete_on:
    - worker
  metrics:
    collectors: [gpu]
  artifacts:
    paths:
      - /hpc-compose/job/site.json
services:
  cache:
    image: redis:7
  worker:
    command: ["-m", "new_worker", "--fast"]
    env_file: [site.env]
    environment:
      OVERRIDE: site
      EXTRA: "${api_token}"
      DROP_ME: !reset
    depends_on:
      db:
        condition: service_started
      cache:
        condition: service_started
    volumes:
      - ./site-data:/data
      - ./extra:/extra
    slurm:
      extra_srun_args: ["--unbuffered"]
    prepare:
      commands:
        - echo site-prep
  legacy: !reset
"#,
    );

    // 1. Merged config validates all field-aware merge rules, !reset, and first-file anchoring.
    let cfg = run_cli(
        root,
        &[
            "config",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
            "--format",
            "json",
        ],
    );
    assert_success(&cfg);
    let parsed: Value = serde_json::from_str(&stdout_text(&cfg)).expect("config json");
    assert_eq!(parsed["slurm"]["partition"], "gpu");
    assert_eq!(parsed["slurm"]["mem"], "8G");
    assert_eq!(
        parsed["slurm"]["submit_args"],
        serde_json::json!(["--exclusive", "--comment=site"])
    );
    assert_eq!(
        parsed["slurm"]["metrics"]["collectors"],
        serde_json::json!(["gpu"])
    );
    assert_eq!(
        parsed["slurm"]["artifacts"]["paths"],
        serde_json::json!(["/hpc-compose/job/base.json", "/hpc-compose/job/site.json"])
    );
    assert!(
        parsed["services"].get("legacy").is_none(),
        "!reset must remove services.legacy"
    );
    assert!(parsed["services"].get("cache").is_some());
    let worker = &parsed["services"]["worker"];
    assert_eq!(worker["image"], "python:base-v1");
    assert_eq!(
        worker["command"],
        serde_json::json!(["-m", "new_worker", "--fast"])
    );
    assert_eq!(worker["environment"]["KEEP"], "base");
    assert_eq!(worker["environment"]["OVERRIDE"], "site");
    assert_eq!(worker["environment"]["FROM_BASE_ENV"], "1");
    assert_eq!(worker["environment"]["FROM_SITE_ENV"], "2");
    assert_eq!(worker["environment"]["SHARED"], "site");
    assert!(worker["environment"].get("DROP_ME").is_none());
    assert_eq!(
        worker["environment"]["EXTRA"], "<redacted>",
        "secret declared in base.yaml must be resolved and redacted"
    );
    assert_eq!(
        worker["volumes"],
        serde_json::json!(["./site-data:/data", "./keep:/keep:ro", "./extra:/extra"])
    );
    assert_eq!(
        worker["slurm"]["extra_srun_args"],
        serde_json::json!(["--label", "--unbuffered"])
    );
    assert_eq!(
        worker["prepare"]["commands"],
        serde_json::json!(["echo base-prep", "echo site-prep"])
    );

    // 2. !override replaces a mapping or list unconditionally.
    let override_file = write_compose(
        root,
        "overlays/override.yaml",
        r#"
services:
  worker:
    environment: !override
      ONLY_THIS: "1"
    volumes: !reset []
"#,
    );
    let overridden = run_cli(
        root,
        &[
            "config",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
            "-f",
            override_file.to_str().expect("override"),
            "--format",
            "json",
        ],
    );
    assert_success(&overridden);
    let over_json: Value = serde_json::from_str(&stdout_text(&overridden)).expect("over json");
    let over_worker = &over_json["services"]["worker"];
    assert_eq!(over_worker["environment"]["ONLY_THIS"], "1");
    assert!(over_worker["environment"].get("KEEP").is_none());
    assert!(
        over_worker.get("volumes").is_none(),
        "!reset [] must clear volumes (omitted when empty): {over_worker}"
    );

    // 3. Unknown custom YAML tag is explicitly rejected with tag, field, and file.
    let bad_tag = write_compose(
        root,
        "overlays/bad-tag.yaml",
        "services:\n  worker:\n    volumes: !mystery [a:b]\n",
    );
    let bad_out = run_cli(
        root,
        &[
            "validate",
            "-f",
            base.to_str().expect("base"),
            "-f",
            bad_tag.to_str().expect("bad"),
        ],
    );
    assert_failure(&bad_out);
    let bad_err = stderr_text(&bad_out);
    assert!(bad_err.contains("!mystery"), "{bad_err}");
    assert!(bad_err.contains("services.worker.volumes"), "{bad_err}");

    // 4. `explain --format json` & text report per-field winning source_file.
    let explain_json_out = run_cli(
        root,
        &[
            "explain",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
            "--format",
            "json",
        ],
    );
    assert_success(&explain_json_out);
    let explain_json: Value =
        serde_json::from_str(&stdout_text(&explain_json_out)).expect("explain json");
    assert_eq!(explain_json["compose_files"].as_array().unwrap().len(), 2);
    let entries = explain_json["entries"].as_array().expect("entries");
    let mem_entry = entries
        .iter()
        .find(|e| e["source"] == "slurm.mem")
        .expect("mem entry");
    assert!(
        mem_entry["source_file"]
            .as_str()
            .unwrap_or_default()
            .ends_with("base.yaml"),
        "expected mem from base.yaml: {mem_entry}"
    );
    let part_entry = entries
        .iter()
        .find(|e| e["source"] == "slurm.partition")
        .expect("partition entry");
    assert!(
        part_entry["source_file"]
            .as_str()
            .unwrap_or_default()
            .ends_with("overlays/site.yaml"),
        "expected partition from overlays/site.yaml: {part_entry}"
    );
    let explain_text = run_cli(
        root,
        &[
            "explain",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
            "--field",
            "slurm.partition",
        ],
    );
    assert_success(&explain_text);
    assert!(
        stdout_text(&explain_text).contains("[from overlays/site.yaml]"),
        "{}",
        stdout_text(&explain_text)
    );

    // 5. `HPC_COMPOSE_FILE` path-list splitting works and explicit `-f` overrides it.
    let joined_env = std::env::join_paths([&base, &site]).expect("join paths");
    let env_cfg = run_cli_with_env(
        root,
        &["config", "--format", "json"],
        &[("HPC_COMPOSE_FILE", joined_env.to_str().expect("utf8"))],
    );
    assert_success(&env_cfg);
    let env_json: Value = serde_json::from_str(&stdout_text(&env_cfg)).expect("env cfg json");
    assert_eq!(env_json["slurm"]["partition"], "gpu");

    // 6. `lint --fix` refuses multi-file overlays cleanly with UsageError (exit 2).
    let fix_out = run_cli(
        root,
        &[
            "lint",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
            "--fix",
        ],
    );
    assert_eq!(fix_out.status.code(), Some(2));
    assert!(stderr_text(&fix_out).contains("multiple compose files"));

    // 7. settings.toml `compose_files` works and rejects combining `compose_file` + `compose_files`.
    fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        "version = 1\n[profiles.gpu]\ncompose_files = [\"base.yaml\", \"overlays/site.yaml\"]\n",
    )
    .expect("settings");
    let ctx_out = run_cli(root, &["--profile", "gpu", "context", "--format", "json"]);
    assert_success(&ctx_out);
    let ctx_json: Value = serde_json::from_str(&stdout_text(&ctx_out)).expect("ctx json");
    assert_eq!(ctx_json["compose_files"].as_array().unwrap().len(), 2);

    fs::write(
        root.join(".hpc-compose/settings.toml"),
        "version = 1\n[defaults]\ncompose_file = \"base.yaml\"\ncompose_files = [\"base.yaml\", \"overlays/site.yaml\"]\n",
    )
    .expect("bad settings");
    let bad_settings = run_cli(root, &["context"]);
    assert_failure(&bad_settings);
    assert!(stderr_text(&bad_settings).contains("both 'compose_file' and 'compose_files'"));
}

/// Cluster-profile warnings `validate` reports for the given compose files.
fn dev_cluster_profile_warnings(
    project: &std::path::Path,
    files: &[&std::path::Path],
) -> Vec<String> {
    let mut args = vec!["validate", "--format", "json"];
    for file in files {
        args.extend(["-f", file.to_str().expect("path")]);
    }
    // What the suite provides on the cluster: the cache directory, and the
    // job the dependency spec waits for.
    let output = run_cli_with_env(
        project,
        &args,
        &[
            ("CACHE_DIR", "/var/cache/hpc-compose"),
            ("PRODUCER_JOB", "1"),
        ],
    );
    assert_success(&output);
    let report: Value = serde_json::from_str(&stdout_text(&output)).expect("validate json");
    report
        .get("cluster_warnings")
        .and_then(Value::as_array)
        .map(|warnings| {
            warnings
                .iter()
                .map(|warning| warning.as_str().expect("warning text").to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// The local dev cluster ships a committed cluster profile next to the specs
/// that run on it. Without a container engine this checks that the two fit:
/// no spec asks for anything the profile does not offer, and each site-policy
/// overlay draws exactly the warning it exists to demonstrate. The live
/// cluster is compared with the same profile by `scripts/devcluster_e2e.sh`.
#[test]
fn dev_cluster_specs_match_committed_cluster_profile() {
    let dev_cluster = repo_root().join("dev-cluster");
    let project = tempfile::tempdir().expect("tmpdir");
    let profile_dir = project.path().join(".hpc-compose");
    fs::create_dir_all(&profile_dir).expect("create profile dir");
    fs::copy(
        dev_cluster.join("cluster-profile.toml"),
        profile_dir.join("cluster.toml"),
    )
    .expect("copy committed cluster profile");

    let copy_specs = |subdir: &str| -> Vec<std::path::PathBuf> {
        let target = project.path().join("specs").join(subdir);
        fs::create_dir_all(&target).expect("create spec dir");
        let mut copied = Vec::new();
        for entry in fs::read_dir(dev_cluster.join("specs").join(subdir)).expect("read specs") {
            let path = entry.expect("spec entry").path();
            if path.extension().and_then(|ext| ext.to_str()) == Some("yaml") {
                let copy = target.join(path.file_name().expect("file name"));
                fs::copy(&path, &copy).expect("copy spec");
                copied.push(copy);
            }
        }
        copied.sort();
        copied
    };

    let mut checked = 0;
    for subdir in ["", "_extra", "_local"] {
        for spec in copy_specs(subdir) {
            let warnings = dev_cluster_profile_warnings(project.path(), &[&spec]);
            assert!(
                warnings.is_empty(),
                "{} does not fit dev-cluster/cluster-profile.toml: {warnings:?}",
                spec.display()
            );
            checked += 1;
        }
    }
    assert!(
        checked >= 20,
        "expected the dev-cluster specs, found {checked}"
    );

    // Overlay file name -> the one warning it must draw (None: it is about
    // something a profile cannot know, so nothing may warn).
    let expected_warnings = [
        ("debug-qos.yaml", None),
        (
            "feature-not-in-partition.yaml",
            Some("was not found in partition 'short' features"),
        ),
        (
            "gpu-on-cpu-partition.yaml",
            Some("partition 'short' does not report GPU GRES"),
        ),
        ("misspelled-partition.yaml", Some("did you mean 'short'?")),
        (
            "time-over-partition-limit.yaml",
            Some("exceeds partition 'short' max_time"),
        ),
        ("unknown-account.yaml", None),
        (
            "unknown-qos.yaml",
            Some("slurm.qos='express' is not present in the cluster profile"),
        ),
    ];
    let policy_specs = copy_specs("_policy");
    let base = project.path().join("specs/_policy/base.yaml");
    assert!(
        dev_cluster_profile_warnings(project.path(), &[&base]).is_empty(),
        "the policy base spec must fit the cluster"
    );
    let overlays = policy_specs
        .iter()
        .filter(|path| **path != base)
        .collect::<Vec<_>>();
    assert_eq!(
        overlays
            .iter()
            .map(|path| path
                .file_name()
                .and_then(|name| name.to_str())
                .expect("name"))
            .collect::<Vec<_>>(),
        expected_warnings.map(|(name, _)| name),
        "every overlay under dev-cluster/specs/_policy needs an expectation here"
    );
    for (overlay, (name, expected)) in overlays.iter().zip(expected_warnings) {
        let warnings = dev_cluster_profile_warnings(project.path(), &[&base, overlay]);
        match expected {
            Some(phrase) => {
                assert_eq!(warnings.len(), 1, "{name}: {warnings:?}");
                assert!(warnings[0].contains(phrase), "{name}: {warnings:?}");
            }
            None => assert!(warnings.is_empty(), "{name}: {warnings:?}"),
        }
    }
}

#[test]
fn lint_warns_hpc015_when_multinode_metrics_steps_approach_max_step_count() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();

    // 2 nodes, 24h walltime, 1s interval, default collectors (gpu + cpu = 2 fan-out steps/tick) -> 172,800 steps.
    let risky = write_compose(
        tmpdir.path(),
        "risky.yaml",
        &format!(
            r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  nodes: 2
  time: "24:00:00"
  metrics:
    enabled: true
    interval: 1
services:
  worker:
    command: ["bash", "-lc", "sleep 10"]
"#,
            cache_root.path().display()
        ),
    );
    let risky_out = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            risky.to_str().expect("risky path"),
            "--format",
            "json",
            "--allow-warnings",
        ],
    );
    assert_success(&risky_out);
    let risky_json: Value = serde_json::from_str(&stdout_text(&risky_out)).expect("risky json");
    let risky_codes: Vec<&str> = risky_json["findings"]
        .as_array()
        .expect("findings")
        .iter()
        .filter_map(|finding| finding["code"].as_str())
        .collect();
    assert!(
        risky_codes.contains(&"HPC015"),
        "expected HPC015 for 2-node 24h 1s sampler, got: {risky_json}"
    );

    // Single-node job does not fan out through srun -> no HPC015.
    let single_node = write_compose(
        tmpdir.path(),
        "single-node.yaml",
        &format!(
            r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  nodes: 1
  time: "24:00:00"
  metrics:
    enabled: true
    interval: 1
services:
  worker:
    command: ["bash", "-lc", "sleep 10"]
"#,
            cache_root.path().display()
        ),
    );
    let single_out = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            single_node.to_str().expect("single path"),
            "--format",
            "json",
            "--allow-warnings",
        ],
    );
    assert_success(&single_out);
    let single_json: Value = serde_json::from_str(&stdout_text(&single_out)).expect("single json");
    assert!(
        !single_json["findings"]
            .as_array()
            .expect("findings")
            .iter()
            .any(|finding| finding["code"] == "HPC015"),
        "single-node spec must not trigger HPC015: {single_json}"
    );

    // 2-node job with 30s interval (5,760 steps over 24h) -> well below 30,000 -> no HPC015.
    let safe_interval = write_compose(
        tmpdir.path(),
        "safe-interval.yaml",
        &format!(
            r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  nodes: 2
  time: "24:00:00"
  metrics:
    enabled: true
    interval: 30
services:
  worker:
    command: ["bash", "-lc", "sleep 10"]
"#,
            cache_root.path().display()
        ),
    );
    let safe_out = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            safe_interval.to_str().expect("safe path"),
            "--format",
            "json",
            "--allow-warnings",
        ],
    );
    assert_success(&safe_out);
    let safe_json: Value = serde_json::from_str(&stdout_text(&safe_out)).expect("safe json");
    assert!(
        !safe_json["findings"]
            .as_array()
            .expect("findings")
            .iter()
            .any(|finding| finding["code"] == "HPC015"),
        "30s interval must not trigger HPC015: {safe_json}"
    );
}

#[test]
fn phases_spec_validates_portable_ere_thresholds_and_healthy_readiness() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = tempfile::tempdir().expect("cache");

    // Valid spec combining service, marker, log, secondary track, repeat, expect_idle, and watchdog overrides.
    let valid_path = write_compose(
        tmpdir.path(),
        "valid-phases.yaml",
        &format!(
            r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  phases:
    - name: model_load
      enter: {{ type: service, service: server, on: started }}
      exit: {{ type: service, service: server, on: healthy }}
      expect: 60
      warn_after: 300
      expect_idle: [gpu]
    - name: warmup
      enter: {{ type: marker }}
      warn_after: 120
    - name: epoch
      enter: {{ type: log, service: worker, pattern: "^epoch [0-9]+ start$" }}
      repeat: true
      expect_count: 5
      min: 5
      expect: 60
      warn_after: 120
      watchdog:
        gpu:
          window: 30
          compute_below_pct: 5
    - name: checkpoint_flush
      track: io
      repeat: true
      enter: {{ type: log, service: worker, pattern: "^step [0-9]+: checkpointing" }}
      exit: {{ type: log, service: worker, pattern: "^step [0-9]+: checkpointed" }}
      expect_idle: [gpu]
services:
  server:
    command: ["bash", "-lc", "sleep 1"]
    readiness:
      type: sleep
      duration: 1
  worker:
    command: ["bash", "-lc", "echo ok"]
"#,
            cache_root.path().display()
        ),
    );
    let ok_out = run_cli(
        tmpdir.path(),
        &["validate", "-f", valid_path.to_str().expect("valid path")],
    );
    assert_success(&ok_out);

    // Reject non-portable PCRE constructs (\d, \b, (?:...), .*?, \1).
    for (label, pattern) in [
        ("digit-shorthand", r"^epoch \d+ start"),
        ("word-boundary", r"\bready\b"),
        ("pcre-group", r"(?:start|begin)"),
        ("lazy-quantifier", r"^step .*? done"),
        ("backref", r"(foo)\1"),
    ] {
        let bad = write_compose(
            tmpdir.path(),
            &format!("bad-{label}.yaml"),
            &format!(
                r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  phases:
    - name: eval
      enter: {{ type: log, service: worker, pattern: "{}" }}
services:
  worker:
    command: ["bash", "-lc", "echo ok"]
"#,
                cache_root.path().display(),
                pattern.replace('\\', "\\\\")
            ),
        );
        let out = run_cli(
            tmpdir.path(),
            &["validate", "-f", bad.to_str().expect("bad")],
        );
        assert!(
            !out.status.success(),
            "expected portable ERE rejection for {label} ({pattern}), got stdout={}",
            stdout_text(&out)
        );
    }

    // Reject on: healthy without readiness, min_seconds > expect_seconds, expect_count without repeat, reserved name.
    for (label, phases_yaml) in [
        (
            "healthy-no-readiness",
            "    - name: load\n      enter: { type: service, service: worker, on: healthy }\n",
        ),
        (
            "min-gt-expect",
            "    - name: eval\n      enter: { type: marker }\n      min: 100\n      expect: 50\n",
        ),
        (
            "expect-count-no-repeat",
            "    - name: epoch\n      enter: { type: marker }\n      expect_count: 5\n",
        ),
        (
            "reserved-unattributed",
            "    - name: unattributed\n      enter: { type: marker }\n",
        ),
    ] {
        let bad = write_compose(
            tmpdir.path(),
            &format!("bad-sem-{label}.yaml"),
            &format!(
                r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  phases:
{}services:
  worker:
    command: ["bash", "-lc", "echo ok"]
"#,
                cache_root.path().display(),
                phases_yaml
            ),
        );
        let out = run_cli(
            tmpdir.path(),
            &["validate", "-f", bad.to_str().expect("bad")],
        );
        assert!(
            !out.status.success(),
            "expected semantic rejection for {label}"
        );
    }
}

#[test]
fn hpc016_warns_for_non_python_phase_log_trigger_and_doctor_phases_dry_runs_logs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = tempfile::tempdir().expect("cache");

    let spec = write_compose(
        tmpdir.path(),
        "phases-log.yaml",
        &format!(
            r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  phases:
    - name: epoch
      enter: {{ type: log, service: trainer, pattern: "^epoch [0-9]+ start" }}
      repeat: true
      expect_count: 2
    - name: checkpoint_flush
      track: io
      repeat: true
      enter: {{ type: log, service: trainer, pattern: "^checkpointing start" }}
      exit: {{ type: log, service: trainer, pattern: "^checkpointing done" }}
services:
  trainer:
    command: ["/usr/local/bin/train-native", "--epochs", "2"]
"#,
            cache_root.path().display()
        ),
    );

    // Non-Python binary using type: log triggers advisory HPC016.
    let lint_out = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            spec.to_str().expect("spec"),
            "--format",
            "json",
            "--allow-warnings",
        ],
    );
    assert_success(&lint_out);
    let lint_json: Value = serde_json::from_str(&stdout_text(&lint_out)).expect("lint json");
    assert!(
        lint_json["findings"]
            .as_array()
            .expect("findings")
            .iter()
            .any(|f| f["code"] == "HPC016"),
        "expected HPC016 warning for non-Python log phase trigger: {lint_json}"
    );

    // Dry-run `doctor phases --log-file` with `\r` progress bar lines and `[hpc-compose] ` banner.
    let log_file = tmpdir.path().join("trainer.log");
    fs::write(
        &log_file,
        "[hpc-compose] 2026-01-01T00:00:00Z service trainer: epoch 0 start\n\
         0%|          |\repoch 1 start\r50%|#####     |\rcheckpointing start\n\
         checkpointing done\n\
         epoch 2 start\n",
    )
    .expect("write log");

    let doc_json_out = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "phases",
            "-f",
            spec.to_str().expect("spec"),
            "--log-file",
            log_file.to_str().expect("log"),
            "--format",
            "json",
        ],
    );
    assert_success(&doc_json_out);
    let doc_json: Value = serde_json::from_str(&stdout_text(&doc_json_out)).expect("doctor json");
    assert_eq!(doc_json["ok"], true);
    assert_eq!(doc_json["service"], "trainer");
    assert_eq!(doc_json["unmatched_phases"], serde_json::json!([]));
    let transitions = doc_json["transitions"].as_array().expect("transitions");
    // Expected sequence:
    // 1. enter epoch #1
    // 2. enter checkpoint_flush #1 (track: io — must NOT close epoch #1!)
    // 3. exit checkpoint_flush #1
    // 4. implicit exit epoch #1
    // 5. enter epoch #2
    assert_eq!(transitions.len(), 5, "transitions: {doc_json}");
    assert_eq!(transitions[0]["phase"], "epoch");
    assert_eq!(transitions[0]["event"], "entered");
    assert_eq!(transitions[0]["iteration"], 1);
    assert_eq!(transitions[1]["phase"], "checkpoint_flush");
    assert_eq!(transitions[1]["track"], "io");
    assert_eq!(transitions[2]["phase"], "checkpoint_flush");
    assert_eq!(transitions[2]["event"], "exited");
    assert_eq!(transitions[3]["phase"], "epoch");
    assert_eq!(transitions[3]["event"], "exited");
    assert_eq!(transitions[3]["trigger_type"], "implicit");
    assert_eq!(transitions[4]["phase"], "epoch");
    assert_eq!(transitions[4]["event"], "entered");
    assert_eq!(transitions[4]["iteration"], 2);

    // Also verify human-readable text output succeeds cleanly.
    let doc_text_out = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "phases",
            "-f",
            spec.to_str().expect("spec"),
            "--log-file",
            log_file.to_str().expect("log"),
        ],
    );
    assert_success(&doc_text_out);
    assert!(stdout_text(&doc_text_out).contains("checkpoint_flush [io]"));
}

#[test]
fn submission_overrides_drive_history_diff_and_resume_without_changing_authored_settings() {
    use hpc_compose::job::{load_submission_record, state_path_for_record};

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let local_image = root.join("image.sqsh");
    fs::write(&local_image, "test image").unwrap();
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            "slurm:\n  cache_dir: {}\n  resume:\n    path: {}\n  metrics:\n    enabled: true\n    interval: 7\nservices:\n  app:\n    image: {}\n    command: echo hello\n",
            root.join("cache").display(),
            root.join("resume").display(),
            local_image.display()
        ),
    );
    let sbatch = root.join("fake-sbatch");
    write_script(
        &sbatch,
        r#"#!/bin/sh
set -eu
id=12345
if test -f invoked; then id=12346; fi
echo "$id" >> invoked
echo "Submitted batch job $id"
"#,
    );
    let submit = |extra: &[&str]| {
        let mut args = vec![
            "up",
            "--detach",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().unwrap(),
        ];
        args.extend_from_slice(extra);
        run_cli(root, &args)
    };
    assert_success(&submit(&["--metrics-interval", "12"]));
    let first = load_submission_record(&compose, Some("12345")).unwrap();
    let config: Value =
        serde_norway::from_str(first.config_snapshot_yaml.as_deref().unwrap()).unwrap();
    assert_eq!(config["slurm"]["metrics"]["interval"], 12);
    let script = fs::read_to_string(first.archived_script_path.as_ref().unwrap()).unwrap();
    assert!(script.contains("METRICS_INTERVAL_SECONDS=12"));
    let state = state_path_for_record(&first);
    fs::create_dir_all(state.parent().unwrap()).unwrap();
    fs::write(state, r#"{"job_status":"FAILED","services":[]}"#).unwrap();

    let unchanged = submit(&["--metrics-interval", "12", "--resume-diff-only"]);
    assert_success(&unchanged);
    assert!(stdout_text(&unchanged).contains("no changes"));
    let retry = submit(&["--metrics-interval", "12", "--dry-run"]);
    assert_success(&retry);
    assert!(
        stderr_text(&retry).contains("unchanged configuration (job 12345)"),
        "{}",
        stderr_text(&retry)
    );

    let drift = submit(&["--no-metrics"]);
    assert_failure(&drift);
    assert!(
        stderr_text(&drift).contains("resume config drift"),
        "{}",
        stderr_text(&drift)
    );
    assert_eq!(fs::read_to_string(root.join("invoked")).unwrap(), "12345\n");
    let changed = submit(&["--no-metrics", "--allow-resume-changes"]);
    assert_success(&changed);
    assert!(!stderr_text(&changed).contains("unchanged configuration"));
    let second = load_submission_record(&compose, Some("12346")).unwrap();
    let config: Value =
        serde_norway::from_str(second.config_snapshot_yaml.as_deref().unwrap()).unwrap();
    assert_eq!(config["slurm"]["metrics"]["enabled"], false);
    assert_eq!(config["slurm"]["metrics"]["interval"], 7);

    let state_file = root.join("scheduler-state");
    fs::write(&state_file, "NONE\n").unwrap();
    let squeue = write_fake_squeue(root, &state_file);
    let sacct = write_fake_sacct(root, &state_file);
    let diff = run_cli(
        root,
        &[
            "diff",
            "12345",
            "12346",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().unwrap(),
            "--sacct-bin",
            sacct.to_str().unwrap(),
        ],
    );
    assert_success(&diff);
    let payload: Value = serde_json::from_slice(&diff.stdout).unwrap();
    let changes = payload["config_changes"].as_array().unwrap();
    for (field, left, right) in [("enabled", "true", "false"), ("interval", "12", "7")] {
        assert!(
            changes.iter().any(|entry| {
                entry["path"] == format!("slurm.metrics.{field}")
                    && entry["left"] == left
                    && entry["right"] == right
            }),
            "{changes:?}"
        );
    }
    let current = run_cli(
        root,
        &[
            "diff",
            "--against-spec",
            "--job-id",
            "12345",
            "--format",
            "json",
        ],
    );
    assert_success(&current);
    let payload: Value = serde_json::from_slice(&current.stdout).unwrap();
    assert!(
        payload["config_changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| {
                entry["path"] == "slurm.metrics.interval"
                    && entry["left"] == "12"
                    && entry["right"] == "7"
            }),
        "{payload}"
    );
}

#[test]
fn lint_hpc018_warns_only_on_escaped_dollar_inside_script() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bad = write_compose(
        tmpdir.path(),
        "bad-script.yaml",
        r#"
services:
  app:
    image: alpine:3.20
    script: |
      echo "$$SLURM_PROCID"
"#,
    );
    let out = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            bad.to_str().unwrap(),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&out);
    let payload: Value = serde_json::from_slice(&out.stdout).expect("lint json");
    let findings = payload["findings"].as_array().expect("findings");
    assert!(
        findings.iter().any(|f| f["code"] == "HPC018"),
        "expected HPC018 on $$VAR inside script:, got {findings:?}"
    );

    let good = write_compose(
        tmpdir.path(),
        "good-script.yaml",
        r#"
services:
  app:
    image: alpine:3.20
    script: |
      echo "$SLURM_PROCID"
  other:
    image: alpine:3.20
    command: ["sh", "-c", "echo $$SLURM_PROCID"]
"#,
    );
    let out = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            good.to_str().unwrap(),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&out);
    let payload: Value = serde_json::from_slice(&out.stdout).expect("lint json");
    let findings = payload["findings"].as_array().expect("findings");
    assert!(
        !findings.iter().any(|f| f["code"] == "HPC018"),
        "unexpected HPC018 on valid script/command, got {findings:?}"
    );
}

#[test]
fn lint_migrate_dry_run_and_apply_preserves_comments_and_sbatch_equivalence() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Part A: surgical migration preserves inline comments verbatim.
    let surgical_v1 = r#"# Top-level comment preserved across migration
version: "1"
name: migrate-surgical
x-slurm:
  time: "00:10:00"
  notify:
    email:
      to: ops@example.com
      on: [end, fail]
  metrics:
    interval_seconds: 15
services:
  worker:
    image: python:3.11-slim
    # Service comment stays intact
    command: python -V
    x-runtime:
      prepare:
        commands:
          - pip install click
"#;
    let surgical_path = write_compose(tmpdir.path(), "surgical.yaml", surgical_v1);
    let dry = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            surgical_path.to_str().unwrap(),
            "--migrate",
            "--dry-run",
        ],
    );
    assert_success(&dry);
    assert_eq!(
        fs::read_to_string(&surgical_path).expect("unchanged"),
        surgical_v1,
        "--dry-run must not modify file"
    );
    let applied = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            surgical_path.to_str().unwrap(),
            "--migrate",
            "--format",
            "json",
        ],
    );
    assert_success(&applied);
    let payload: Value = serde_json::from_slice(&applied.stdout).expect("migrate json");
    let migrated = payload["migrated_files"]
        .as_array()
        .expect("migrated_files");
    assert_eq!(migrated.len(), 1);
    assert_eq!(migrated[0]["changed"], Value::from(true));

    let upgraded_surgical = fs::read_to_string(&surgical_path).expect("read upgraded");
    assert!(upgraded_surgical.contains("# Top-level comment preserved across migration"));
    assert!(upgraded_surgical.contains("# Service comment stays intact"));
    assert!(!upgraded_surgical.contains("version: \"1\""));
    assert!(upgraded_surgical.contains("slurm:"));
    assert!(!upgraded_surgical.contains("x-slurm:"));
    assert!(!upgraded_surgical.contains("x-runtime:"));
    assert_success(&run_cli(
        tmpdir.path(),
        &["validate", "-f", surgical_path.to_str().unwrap()],
    ));

    // Part B: AST migration upgrades x-env, healthcheck, after_job, and `/bin/sh -lc` -> `script:`
    // while keeping `/bin/sh -c` untouched and preserving top-level header comments.
    let ast_v1 = r#"# Header comment preserved on AST migration
version: "1"
name: migrate-ast
x-env:
  modules:
    - cuda/12.4
  env:
    OMP_NUM_THREADS: "4"
x-slurm:
  time: "00:10:00"
  after_job:
    id: "12345"
    condition: afterok
services:
  redis:
    image: redis:7
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "6379"]
      timeout: 30s
  worker:
    image: python:3.11-slim
    command: ["/bin/sh", "-lc", "echo hello\npython -V"]
  literal_sh_c:
    image: alpine:3.20
    command: ["/bin/sh", "-c", "echo keep-sh-c"]
"#;
    let ast_path = write_compose(tmpdir.path(), "ast.yaml", ast_v1);
    assert_success(&run_cli(
        tmpdir.path(),
        &["lint", "-f", ast_path.to_str().unwrap(), "--migrate"],
    ));
    let upgraded_ast = fs::read_to_string(&ast_path).expect("read ast upgraded");
    assert!(upgraded_ast.contains("# Header comment preserved on AST migration"));
    assert!(!upgraded_ast.contains("x-env:"));
    assert!(!upgraded_ast.contains("healthcheck:"));
    assert!(upgraded_ast.contains("script: |"), "got:\n{upgraded_ast}");
    assert!(
        upgraded_ast.contains("echo keep-sh-c") && upgraded_ast.contains("-c"),
        "/bin/sh -c must NOT be promoted to script:\n{upgraded_ast}"
    );
    assert_success(&run_cli(
        tmpdir.path(),
        &["validate", "-f", ast_path.to_str().unwrap()],
    ));
}

#[test]
fn cli_wrap_overlay_disambiguation_precedence_and_validation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base = write_compose(
        tmpdir.path(),
        "base.yaml",
        r#"
name: wrap-test
slurm:
  time: "00:10:00"
services:
  train:
    image: python:3.11-slim
    command: ["python", "train.py"]
  eval:
    image: python:3.11-slim
    command: python eval.py
    wrap: "perf stat --"
"#,
    );
    let overlay = write_compose(
        tmpdir.path(),
        "profile.yaml",
        r#"
services:
  train:
    wrap: "nsys profile --trace=cuda,nvtx -o /hpc-compose/job/profile"
"#,
    );

    // Overlay applies `wrap` without duplicating `command:`.
    let overlay_out = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            base.to_str().unwrap(),
            "-f",
            overlay.to_str().unwrap(),
        ],
    );
    assert_success(&overlay_out);
    let rendered = stdout_text(&overlay_out);
    assert!(
        rendered.contains(
            "('nsys' 'profile' '--trace=cuda,nvtx' '-o' '/hpc-compose/job/profile' 'python' 'train.py')"
        ),
        "expected overlay nsys wrap:\n{rendered}"
    );
    assert!(
        rendered.contains("('perf' 'stat' '--' '/bin/sh' '-lc' 'python eval.py')"),
        "expected base perf wrap on eval:\n{rendered}"
    );

    // Global `--wrap "nsys profile --trace=cuda,nvtx"` must NOT treat `--trace=...` as a service name,
    // and service-scoped `--wrap eval=likwid-perfctr -g MEM --` overrides the global wrap on `eval`.
    let cli_out = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            base.to_str().unwrap(),
            "--wrap",
            "nsys profile --trace=cuda,nvtx",
            "--wrap",
            "eval=likwid-perfctr -g MEM --",
        ],
    );
    assert_success(&cli_out);
    let cli_rendered = stdout_text(&cli_out);
    assert!(
        cli_rendered.contains("('nsys' 'profile' '--trace=cuda,nvtx' 'python' 'train.py')"),
        "expected global --wrap on train:\n{cli_rendered}"
    );
    assert!(
        cli_rendered
            .contains("('likwid-perfctr' '-g' 'MEM' '--' '/bin/sh' '-lc' 'python eval.py')"),
        "expected service-scoped --wrap on eval:\n{cli_rendered}"
    );

    // Unknown service name in `--wrap missing=...` fails clearly.
    let bad_svc = run_cli(
        tmpdir.path(),
        &[
            "plan",
            "-f",
            base.to_str().unwrap(),
            "--wrap",
            "missing=perf stat --",
        ],
    );
    assert!(!bad_svc.status.success());
    assert!(
        stderr_text(&bad_svc).contains("missing"),
        "stderr: {}",
        stderr_text(&bad_svc)
    );

    // Unquoted shell operator in `--wrap` is rejected.
    let bad_op = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            base.to_str().unwrap(),
            "--wrap",
            "perf stat -- | tee out.log",
        ],
    );
    assert!(!bad_op.status.success());
    assert!(
        stderr_text(&bad_op).contains("not allowed in wrap"),
        "stderr: {}",
        stderr_text(&bad_op)
    );
}

#[cfg(unix)]
#[test]
fn broken_pipe_on_stdout_terminates_cleanly_without_panic_or_error_spam() {
    use std::os::fd::{FromRawFd, OwnedFd};
    use std::os::unix::process::ExitStatusExt;
    use std::process::Stdio;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
name: pipe-test
slurm:
  time: "00:10:00"
  mem: 4G
  cpus_per_task: 2
services:
  app:
    image: python:3.11-slim
    command: python -c "print('hello')"
"#,
    );
    let f = compose.to_str().unwrap();

    for args in [
        vec!["plan", "-f", f],
        vec!["render", "-f", f],
        vec!["validate", "-f", f],
        vec!["config", "-f", f],
        vec!["context", "-f", f],
        vec!["lint", "-f", f],
        vec!["inspect", "-f", f],
        vec!["schema"],
    ] {
        // Create an OS pipe and close the read end BEFORE spawning so the very
        // first stdout write deterministically hits EPIPE / SIGPIPE.
        let mut fds = [0_i32; 2];
        // SAFETY: `fds` is a valid 2-element i32 array for pipe(2).
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        // SAFETY: `fds[0]` is a valid newly created read fd.
        unsafe { libc::close(fds[0]) };
        // SAFETY: `fds[1]` is a valid newly created write fd transferred into OwnedFd.
        let write_end = unsafe { OwnedFd::from_raw_fd(fds[1]) };

        let output = Command::new(bin_path())
            .current_dir(tmpdir.path())
            .args(&args)
            .stdout(Stdio::from(write_end))
            .stderr(Stdio::piped())
            .output()
            .expect("spawn command with closed stdout pipe");

        let stderr = stderr_text(&output);
        assert!(
            stderr.is_empty(),
            "command {args:?} should not emit panic or broken-pipe error spam on stderr, got:\n{stderr}"
        );
        assert!(
            output.status.signal() == Some(libc::SIGPIPE) || output.status.success(),
            "command {args:?} should terminate via SIGPIPE or exit 0 (not panic 101 or error 1), got status {:?}",
            output.status
        );
    }
}

#[test]
fn minimal_batch_lint_omits_limitations_by_default_and_prunes_false_unknowns_in_verbose_and_json() {
    let repo = repo_root();
    let minimal = repo.join("examples/minimal-batch.yaml");
    let minimal_str = minimal.to_str().unwrap();

    let default_lint = Command::new(bin_path())
        .current_dir(repo)
        .args(["lint", "-f", minimal_str])
        .output()
        .expect("default lint");
    assert_success(&default_lint);
    let default_stdout = stdout_text(&default_lint);
    assert!(
        default_stdout.contains("spec passed lint"),
        "expected pass line:\n{default_stdout}"
    );
    assert!(
        !default_stdout.contains("Limitations:"),
        "default lint must not print Limitations block:\n{default_stdout}"
    );

    let verbose_lint = Command::new(bin_path())
        .current_dir(repo)
        .args(["-v", "lint", "-f", minimal_str])
        .output()
        .expect("verbose lint");
    assert_success(&verbose_lint);
    let verbose_stdout = stdout_text(&verbose_lint);
    assert!(
        verbose_stdout.contains("Limitations:"),
        "verbose lint should show Limitations:\n{verbose_stdout}"
    );
    assert!(
        !verbose_stdout.contains("missing_cpu_request"),
        "single-task service inheriting slurm.cpus_per_task must not report missing_cpu_request:\n{verbose_stdout}"
    );
    assert!(
        !verbose_stdout.contains("missing_gpu_request"),
        "CPU-only spec must not report missing_gpu_request:\n{verbose_stdout}"
    );
    assert_eq!(
        verbose_stdout.matches("unresolved_node_selection").count(),
        1,
        "unresolved_node_selection must be deduplicated per service:\n{verbose_stdout}"
    );

    let json_lint = Command::new(bin_path())
        .current_dir(repo)
        .args(["lint", "-f", minimal_str, "--format", "json"])
        .output()
        .expect("json lint");
    assert_success(&json_lint);
    let payload: Value = serde_json::from_str(&stdout_text(&json_lint)).expect("lint json");
    assert_eq!(payload["schema_version"], Value::from(1));
    let details = payload["limitation_details"]
        .as_array()
        .expect("limitation_details array");
    assert!(
        !details.iter().any(|d| d["code"] == "missing_gpu_request"),
        "{details:?}"
    );
    assert!(
        !details.iter().any(|d| d["code"] == "missing_cpu_request"),
        "{details:?}"
    );
    assert_eq!(
        details
            .iter()
            .filter(|d| d["code"] == "unresolved_node_selection" && d["service"] == "app")
            .count(),
        1,
        "{details:?}"
    );
}

#[test]
fn server_client_without_complete_on_triggers_hpc020_plan_hint_and_unambiguous_fix() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
name: server-client
slurm:
  time: "00:10:00"
  mem: 4G
  cpus_per_task: 2
services:
  server:
    image: python:3.11-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  client:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: python -c "print('done')"
"#,
    );

    // 1. `plan --explain` warns about holding the allocation until slurm.time.
    let plan = run_cli(
        tmpdir.path(),
        &["plan", "--explain", "-f", compose.to_str().unwrap()],
    );
    assert_success(&plan);
    let plan_stdout = stdout_text(&plan);
    assert!(
        plan_stdout.contains("slurm.complete_on: client") && plan_stdout.contains("00:10:00"),
        "expected complete_on plan hint:\n{plan_stdout}"
    );

    // 2. `lint` emits HPC020 and marks it fixable.
    let lint_json = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().unwrap(),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&lint_json);
    let payload: Value = serde_json::from_str(&stdout_text(&lint_json)).expect("lint json");
    assert_eq!(payload["fixable_count"], Value::from(1));
    let hpc020 = payload["findings"]
        .as_array()
        .expect("findings")
        .iter()
        .find(|f| f["code"] == "HPC020")
        .expect("HPC020 finding");
    assert_eq!(hpc020["field"], Value::from("slurm.complete_on"));
    assert!(
        hpc020["message"].as_str().unwrap().contains("00:10:00"),
        "{hpc020}"
    );

    // 3. `lint --fix --dry-run` exits 0 and previews adding `complete_on: client`.
    let dry = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().unwrap(),
            "--fix",
            "--dry-run",
        ],
    );
    assert_success(&dry);
    let dry_stdout = stdout_text(&dry);
    assert!(
        dry_stdout.contains("+  complete_on: client"),
        "expected complete_on diff:\n{dry_stdout}"
    );
    assert!(
        !fs::read_to_string(&compose)
            .unwrap()
            .contains("complete_on"),
        "dry-run must not modify file"
    );

    // 4. `lint --fix` writes `complete_on: client` and clears HPC020 cleanly.
    let fixed = run_cli(
        tmpdir.path(),
        &["lint", "-f", compose.to_str().unwrap(), "--fix"],
    );
    assert_success(&fixed);
    let fixed_text = fs::read_to_string(&compose).unwrap();
    assert!(
        fixed_text.contains("  complete_on: client\n"),
        "expected written complete_on:\n{fixed_text}"
    );

    let recheck = run_cli(tmpdir.path(), &["lint", "-f", compose.to_str().unwrap()]);
    assert_success(&recheck);

    // 5. Ambiguous multi-sink spec warns HPC020 but is NOT auto-fixable.
    let multi = write_compose(
        tmpdir.path(),
        "multi.yaml",
        r#"
slurm:
  time: "00:10:00"
services:
  server:
    image: python:3.11-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  client_a:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: echo a
  client_b:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: echo b
"#,
    );
    let multi_json = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            multi.to_str().unwrap(),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&multi_json);
    let multi_payload: Value = serde_json::from_str(&stdout_text(&multi_json)).expect("json");
    assert_eq!(multi_payload["fixable_count"], Value::from(0));
    assert!(
        multi_payload["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["code"] == "HPC020")
    );
}

#[test]
fn lint_fix_emits_block_style_preserves_trailing_comments_and_avoids_duplicate_hpc001() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "services:\n  a:\n    image: redis:7\n  app:\n    image: redis:7\n    depends_on: [a]   # wait for a\n",
    );

    // Implicit edge reports HPC006 only, never both HPC001 and HPC006 on the same edge.
    let lint_json = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().unwrap(),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&lint_json);
    let payload: Value = serde_json::from_str(&stdout_text(&lint_json)).expect("lint json");
    let codes: Vec<&str> = payload["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["code"].as_str())
        .collect();
    assert_eq!(codes, vec!["HPC006"]);

    // --fix --dry-run exits 0 and proposes block style with trailing comment kept.
    let dry = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().unwrap(),
            "--fix",
            "--dry-run",
        ],
    );
    assert_success(&dry);
    let dry_stdout = stdout_text(&dry);
    assert!(
        dry_stdout.contains(
            "+    depends_on:   # wait for a\n+      a:\n+        condition: service_started"
        ),
        "expected block style preserving trailing comment:\n{dry_stdout}"
    );
    assert!(
        !dry_stdout.contains("{a: {condition:"),
        "must not emit flow style:\n{dry_stdout}"
    );
}

#[test]
fn lint_migrate_warns_and_creates_backup_only_when_ast_fallback_drops_comments_or_anchors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let lossy = write_compose(
        tmpdir.path(),
        "lossy.yaml",
        r#"# Header preserved
version: "1"
x-slurm:
  time: "00:15:00"
  # Mid-file comment lost on AST fallback
  after_job: "999"
services:
  app: &base_app
    image: python:3.11-slim
    command: ["python", "-V"]
"#,
    );
    let bak = tmpdir.path().join("lossy.yaml.v1.bak");

    // Dry-run warns about lost comment + anchor, quotes time, and writes no backup.
    let dry = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            lossy.to_str().unwrap(),
            "--migrate",
            "--dry-run",
            "--format",
            "json",
        ],
    );
    assert_success(&dry);
    let dry_payload: Value = serde_json::from_str(&stdout_text(&dry)).expect("dry json");
    let notes = dry_payload["migrated_files"][0]["notes"]
        .as_array()
        .expect("notes");
    assert!(
        notes.iter().any(|n| {
            n.as_str()
                .is_some_and(|s| s.contains("1 comment and 1 anchor outside the file header"))
        }),
        "expected comment+anchor loss note: {notes:?}"
    );
    assert!(
        dry_payload["migrated_files"][0]["diff"]
            .as_str()
            .unwrap()
            .contains("time: \"00:15:00\""),
        "HH:MM:SS time string must stay quoted in migrated output"
    );
    assert!(!bak.exists(), "dry-run must not write backup file");

    // In-place migrate writes <file>.v1.bak before overwriting.
    let original_bytes = fs::read_to_string(&lossy).unwrap();
    let applied = run_cli(
        tmpdir.path(),
        &["lint", "-f", lossy.to_str().unwrap(), "--migrate"],
    );
    assert_success(&applied);
    assert!(bak.exists(), "lossy AST migration must write .v1.bak");
    assert_eq!(fs::read_to_string(&bak).unwrap(), original_bytes);
    let migrated = fs::read_to_string(&lossy).unwrap();
    assert!(migrated.contains("time: \"00:15:00\""), "{migrated}");

    // Non-lossy AST migration (only header comment, no mid-file comments/anchors) writes NO backup.
    let lossless = write_compose(
        tmpdir.path(),
        "lossless.yaml",
        "# Header only\nversion: \"1\"\nx-slurm:\n  time: \"00:10:00\"\n  after_job: \"777\"\nservices:\n  app:\n    image: python:3.11-slim\n    command: [\"python\", \"-V\"]\n",
    );
    let lossless_bak = tmpdir.path().join("lossless.yaml.v1.bak");
    assert_success(&run_cli(
        tmpdir.path(),
        &["lint", "-f", lossless.to_str().unwrap(), "--migrate"],
    ));
    assert!(
        !lossless_bak.exists(),
        "non-lossy migration must not create .v1.bak"
    );
}

#[test]
fn lint_migrate_keeps_dependency_semantics_and_exact_v2_yaml_for_every_v1_form() {
    struct Case {
        name: &'static str,
        v1_yaml: &'static str,
        expected_v2_yaml: &'static str,
        expected_dependency_cli: Option<&'static str>,
    }

    let cases = [
        Case {
            name: "after_job_string_defaults_to_afterany",
            v1_yaml: "version: \"1\"\nx-slurm:\n  time: \"00:10:00\"\n  after_job: \"12345\"\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
            expected_v2_yaml: "services:\n  app:\n    image: alpine:3.20\n    command:\n    - 'true'\nslurm:\n  time: \"00:10:00\"\n  dependency:\n    id: '12345'\n    condition: afterany\n",
            expected_dependency_cli: Some("afterany:12345"),
        },
        Case {
            name: "after_job_number_defaults_to_afterany",
            v1_yaml: "version: \"1\"\nx-slurm:\n  time: \"00:10:00\"\n  after_job: 12345\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
            expected_v2_yaml: "services:\n  app:\n    image: alpine:3.20\n    command:\n    - 'true'\nslurm:\n  time: \"00:10:00\"\n  dependency:\n    id: '12345'\n    condition: afterany\n",
            expected_dependency_cli: Some("afterany:12345"),
        },
        Case {
            name: "after_job_mapping_without_condition_defaults_to_afterany",
            v1_yaml: "version: \"1\"\nx-slurm:\n  time: \"00:10:00\"\n  after_job:\n    id: 12345\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
            expected_v2_yaml: "services:\n  app:\n    image: alpine:3.20\n    command:\n    - 'true'\nslurm:\n  time: \"00:10:00\"\n  dependency:\n    id: '12345'\n    condition: afterany\n",
            expected_dependency_cli: Some("afterany:12345"),
        },
        Case {
            name: "after_job_mapping_with_explicit_afterok",
            v1_yaml: "version: \"1\"\nx-slurm:\n  time: \"00:10:00\"\n  after_job:\n    id: \"12345\"\n    condition: afterok\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
            expected_v2_yaml: "services:\n  app:\n    image: alpine:3.20\n    command:\n    - 'true'\nslurm:\n  time: \"00:10:00\"\n  dependency:\n    id: '12345'\n    condition: afterok\n",
            expected_dependency_cli: Some("afterok:12345"),
        },
        Case {
            name: "dependency_singleton",
            v1_yaml: "version: \"1\"\nx-slurm:\n  time: \"00:10:00\"\n  dependency: singleton\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
            expected_v2_yaml: "services:\n  app:\n    image: alpine:3.20\n    command:\n    - 'true'\nslurm:\n  time: \"00:10:00\"\n  dependency:\n    singleton: true\n",
            expected_dependency_cli: Some("singleton"),
        },
        Case {
            name: "after_job_combined_with_singleton",
            v1_yaml: "version: \"1\"\nx-slurm:\n  time: \"00:10:00\"\n  after_job: \"12345\"\n  dependency: singleton\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
            expected_v2_yaml: "services:\n  app:\n    image: alpine:3.20\n    command:\n    - 'true'\nslurm:\n  time: \"00:10:00\"\n  dependency:\n    id: '12345'\n    condition: afterany\n    singleton: true\n",
            expected_dependency_cli: Some("afterany:12345,singleton"),
        },
        Case {
            name: "x_env_root_and_service_modules_spack_env",
            v1_yaml: "version: \"1\"\nx-env:\n  modules:\n    - cuda/12.4\n  spack:\n    view: /opt/spack/view\n  env:\n    FOO: bar\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n    x-env:\n      modules:\n        - openmpi/5.0\n      spack: /opt/spack/svc\n      env:\n        BAZ: qux\n",
            expected_v2_yaml: "services:\n  app:\n    image: alpine:3.20\n    command:\n    - 'true'\n    modules:\n    - openmpi/5.0\n    spack: /opt/spack/svc\n    slurm:\n      env:\n        BAZ: qux\nmodules:\n- cuda/12.4\nspack: /opt/spack/view\nslurm:\n  env:\n    FOO: bar\n",
            expected_dependency_cli: None,
        },
        Case {
            name: "healthcheck_tcp_http_wget_and_disable",
            v1_yaml: "version: \"1\"\nservices:\n  tcp_svc:\n    image: redis:7\n    healthcheck:\n      test: [\"CMD\", \"nc\", \"-z\", \"127.0.0.1\", \"6379\"]\n      timeout: 30s\n  http_svc:\n    image: python:3.11-slim\n    healthcheck:\n      test: [\"CMD-SHELL\", \"curl -f http://127.0.0.1:8000/health\"]\n      timeout: 60\n  wget_svc:\n    image: python:3.11-slim\n    healthcheck:\n      test: \"wget --spider http://127.0.0.1:8080/ready\"\n  disabled_svc:\n    image: alpine:3.20\n    healthcheck:\n      disable: true\n",
            expected_v2_yaml: "services:\n  tcp_svc:\n    image: redis:7\n    readiness:\n      type: tcp\n      host: 127.0.0.1\n      port: 6379\n      timeout: 30s\n  http_svc:\n    image: python:3.11-slim\n    readiness:\n      type: http\n      url: http://127.0.0.1:8000/health\n      status_code: 200\n      timeout: 1m\n  wget_svc:\n    image: python:3.11-slim\n    readiness:\n      type: http\n      url: http://127.0.0.1:8080/ready\n      status_code: 200\n  disabled_svc:\n    image: alpine:3.20\n",
            expected_dependency_cli: None,
        },
    ];

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for case in cases {
        let path = write_compose(tmpdir.path(), &format!("{}.yaml", case.name), case.v1_yaml);

        // Compute the pre-migration upgraded spec + rendered script to assert
        // identical sbatch `--dependency=` semantics and rendered script before
        // and after `lint --migrate`.
        let mut pre_val: serde_norway::Value =
            serde_norway::from_str(case.v1_yaml).expect("parse v1");
        hpc_compose::spec::upgrade_v1_authoring_yaml_value(&mut pre_val).expect("upgrade v1 AST");
        let pre_yaml = serde_norway::to_string(&pre_val).expect("serialize pre v2");
        let pre_spec = hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
            &path,
            &pre_yaml,
            &Default::default(),
        )
        .expect("load pre spec");
        let pre_dep = pre_spec.slurm.dependency_cli_value();
        let pre_plan = hpc_compose::planner::build_plan(&path, pre_spec).expect("pre plan");
        let pre_script = hpc_compose::render::render_script(
            &hpc_compose::runtime_plan::build_runtime_plan(&pre_plan),
        )
        .expect("pre script");

        let migrate = run_cli(
            tmpdir.path(),
            &["lint", "-f", path.to_str().unwrap(), "--migrate"],
        );
        assert_success(&migrate);
        let actual = fs::read_to_string(&path).expect("read migrated");
        assert_eq!(actual, case.expected_v2_yaml, "case {}", case.name);

        let post_spec = hpc_compose::spec::ComposeSpec::load(&path).expect("load migrated v2");
        let post_dep = post_spec.slurm.dependency_cli_value();
        assert_eq!(
            post_dep.as_deref(),
            case.expected_dependency_cli,
            "case {}: sbatch --dependency mismatch",
            case.name
        );
        assert_eq!(
            post_dep, pre_dep,
            "case {}: sbatch --dependency changed across migration",
            case.name
        );

        let post_plan = hpc_compose::planner::build_plan(&path, post_spec).expect("post plan");
        let post_script = hpc_compose::render::render_script(
            &hpc_compose::runtime_plan::build_runtime_plan(&post_plan),
        )
        .expect("post script");
        assert_eq!(
            post_script, pre_script,
            "case {}: rendered .sbatch script changed across migration",
            case.name
        );

        let render = run_cli(tmpdir.path(), &["render", "-f", path.to_str().unwrap()]);
        assert_success(&render);
    }
}

#[test]
fn validate_collects_all_unsupported_docker_keys_including_models_in_one_pass() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
networks:
  backend: {}
volumes:
  pgdata: {}
models:
  llm:
    model: ai/llama3.2
services:
  web:
    build: .
    ports:
      - "8080:8080"
    restart: always
  db:
    image: postgres:16
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "5432"]
"#,
    );

    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().unwrap()],
    );
    assert_eq!(validate.status.code(), Some(2));
    let stderr = stderr_text(&validate);
    for expected in [
        "networks (root)",
        "volumes (root)",
        "models (root)",
        "Docker Model Runner",
        "build (service 'web')",
        "ports (service 'web')",
        "restart (service 'web')",
        "healthcheck (service 'db')",
        "docker-compose-migration",
        "lint --migrate",
    ] {
        assert!(
            stderr.contains(expected),
            "expected '{expected}' in single-pass unsupported-keys output:\n{stderr}"
        );
    }

    let validate_json = run_cli(
        tmpdir.path(),
        &[
            "validate",
            "-f",
            compose.to_str().unwrap(),
            "--format",
            "json",
        ],
    );
    assert_eq!(validate_json.status.code(), Some(2));
    let err_json: Value = serde_json::from_str(stderr_text(&validate_json).trim()).expect("ndjson");
    assert_eq!(
        err_json["code"],
        Value::from("hpc_compose::spec::unsupported_key")
    );
    assert_eq!(err_json["exit_code"], Value::from(2));
}

#[test]
fn missing_spec_error_leads_with_the_path_and_shows_a_minimal_spec() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let output = run_cli(tmpdir.path(), &["validate"]);
    assert_eq!(output.status.code(), Some(2));
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("cpus_per_task: 2") && stderr.contains("image: python:3.11-slim"),
        "missing-spec hint should contain copyable minimal spec snippet:\n{stderr}"
    );
    let lines: Vec<&str> = stderr.trim().lines().collect();
    assert!(lines[0].contains("compose spec not found at "), "{stderr}");
    assert!(
        lines[lines.len() - 1].ends_with("code: hpc_compose::spec::file_not_found"),
        "{stderr}"
    );
}

#[test]
fn cli_discovers_hpc_compose_yaml_before_compose_yaml() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_compose(
        tmpdir.path(),
        "compose.yaml",
        "name: docker-fallback\nservices:\n  legacy:\n    image: alpine:3.20\n",
    );
    write_compose(
        tmpdir.path(),
        "hpc-compose.yaml",
        "name: hpc-preferred\nservices:\n  preferred:\n    image: alpine:3.20\n",
    );

    let output = run_cli(tmpdir.path(), &["plan", "--format", "json"]);
    assert_success(&output);
    let payload: Value = serde_json::from_slice(&output.stdout).expect("plan json");
    assert!(
        payload["compose_file"]
            .as_str()
            .is_some_and(|p| p.ends_with("hpc-compose.yaml")),
        "expected hpc-compose.yaml to win discovery: {payload}"
    );
    assert_eq!(
        payload["runtime_plan"]["name"],
        Value::from("hpc-preferred")
    );
    assert_eq!(
        payload["runtime_plan"]["ordered_services"][0]["name"],
        Value::from("preferred")
    );
}

#[test]
fn cli_accepts_integer_minutes_for_slurm_time_in_validate_and_render() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "hpc-compose.yaml",
        "slurm:\n  time: 30\nservices:\n  app:\n    image: python:3.11-slim\n    command: [\"python\", \"-V\"]\n",
    );
    let validate = run_cli(
        tmpdir.path(),
        &["validate", "-f", compose.to_str().unwrap()],
    );
    assert_success(&validate);

    let render = run_cli(tmpdir.path(), &["render", "-f", compose.to_str().unwrap()]);
    assert_success(&render);
    assert!(
        stdout_text(&render).contains("#SBATCH --time=30"),
        "rendered script should emit #SBATCH --time=30:\n{}",
        stdout_text(&render)
    );
}

#[test]
fn cli_renders_unified_miette_spec_errors_with_suggestions_plain_types_and_json_codes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // 1. Nested unknown key (`slurm.memory`) suggests `"mem"` and preserves JSON code + exit 2.
    let bad_key = write_compose(
        tmpdir.path(),
        "bad-key.yaml",
        "slurm:\n  memory: 4G\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let text_out = run_cli(
        tmpdir.path(),
        &["validate", "-f", bad_key.to_str().unwrap()],
    );
    assert_eq!(text_out.status.code(), Some(2));
    let stderr = stderr_text(&text_out);
    assert!(
        stderr.contains("hpc_compose::spec::deserialize")
            && stderr.contains("Did you mean \"mem\"?")
            && stderr.contains("memory: 4G"),
        "expected miette diagnostic with snippet and suggestion:\n{stderr}"
    );
    let json_out = run_cli(
        tmpdir.path(),
        &[
            "validate",
            "--format",
            "json",
            "-f",
            bad_key.to_str().unwrap(),
        ],
    );
    assert_eq!(json_out.status.code(), Some(2));
    let err_json: Value = serde_json::from_str(stderr_text(&json_out).trim()).expect("ndjson");
    assert_eq!(
        err_json["code"],
        Value::from("hpc_compose::spec::deserialize")
    );
    assert_eq!(err_json["exit_code"], Value::from(2));
    assert!(
        err_json["remediation"]
            .as_str()
            .is_some_and(|r| r.contains("Did you mean \"mem\"?"))
    );

    // 2. `gpus: two` renders plain English without raw `u32`.
    let bad_type = write_compose(
        tmpdir.path(),
        "bad-type.yaml",
        "slurm:\n  gpus: two\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let type_out = run_cli(
        tmpdir.path(),
        &["validate", "-f", bad_type.to_str().unwrap()],
    );
    assert_eq!(type_out.status.code(), Some(2));
    // Where the message wraps depends on the length of the temporary path,
    // and miette uses either ASCII `|` or Unicode `│` depending on terminal capability.
    let stderr = stderr_text(&type_out)
        .replace("\n  | ", " ")
        .replace("\n  │ ", " ");
    assert!(
        stderr.contains("expected a whole number, e.g. gpus: 2")
            && !stderr.contains("expected u32"),
        "expected plain-English type error:\n{stderr}"
    );

    // 3. `runtime.backend: docker` gives HPC cluster explanation.
    let bad_backend = write_compose(
        tmpdir.path(),
        "bad-backend.yaml",
        "runtime:\n  backend: docker\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let backend_out = run_cli(
        tmpdir.path(),
        &["validate", "-f", bad_backend.to_str().unwrap()],
    );
    assert_eq!(backend_out.status.code(), Some(2));
    let stderr = stderr_text(&backend_out);
    assert!(
        stderr.contains("Docker daemon does not run") && stderr.contains("pyxis"),
        "expected Docker backend cluster hint:\n{stderr}"
    );

    // 4. Tab indentation explains YAML tabs.
    let bad_tabs = write_compose(
        tmpdir.path(),
        "bad-tabs.yaml",
        "services:\n\tapp:\n\t\timage: alpine:3.20\n",
    );
    let tabs_out = run_cli(
        tmpdir.path(),
        &["validate", "-f", bad_tabs.to_str().unwrap()],
    );
    assert_eq!(tabs_out.status.code(), Some(2));
    let stderr = stderr_text(&tabs_out);
    assert!(
        stderr.contains("hpc_compose::spec::yaml_syntax")
            && stderr.to_ascii_lowercase().contains("tab"),
        "expected YAML tab diagnostic:\n{stderr}"
    );
}

#[test]
fn lint_emits_hpc022_for_sibling_service_hostname_references() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let spec = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            concat!(
                "version: \"2\"\n",
                "name: redis-hostname-check\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "  complete_on: [app]\n",
                "services:\n",
                "  redis:\n",
                "    image: redis:7.2\n",
                "    readiness:\n",
                "      type: tcp\n",
                "      port: 6379\n",
                "  app:\n",
                "    image: python:3.12\n",
                "    depends_on:\n",
                "      redis:\n",
                "        condition: service_healthy\n",
                "    environment:\n",
                "      REDIS_URL: redis://redis:6379\n",
                "    command: [\"python\", \"-c\", \"print('ok')\"]\n",
            ),
            cache.path().display()
        ),
    );

    let out = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "lint",
            "-f",
            spec.to_str().expect("spec"),
            "--format",
            "json",
        ],
    );
    // Warnings fail lint by default (exit code 4).
    assert_eq!(out.status.code(), Some(4), "{}", stderr_text(&out));
    let payload: Value = serde_json::from_str(&stdout_text(&out)).expect("lint json");
    let findings = payload["findings"].as_array().expect("findings");
    let hpc022 = findings
        .iter()
        .find(|f| f["code"] == "HPC022")
        .unwrap_or_else(|| panic!("expected HPC022 finding in: {payload}"));
    assert!(
        hpc022["message"]
            .as_str()
            .is_some_and(|m| m.contains("redis")),
        "{hpc022}"
    );
    assert!(
        hpc022["recommendation"]
            .as_str()
            .is_some_and(|r| r.contains("127.0.0.1")),
        "{hpc022}"
    );
}

fn write_multi_file_host_stack(
    tmpdir: &std::path::Path,
    cache: &std::path::Path,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let base = write_compose(
        tmpdir,
        "base.yaml",
        &format!(
            concat!(
                "version: \"2\"\n",
                "name: multi-demo\n",
                "runtime:\n",
                "  backend: host\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "  time: \"00:10:00\"\n",
                "services:\n",
                "  db:\n",
                "    command: /bin/true\n",
                "    readiness:\n",
                "      type: sleep\n",
                "      duration: 1s\n",
                "  app:\n",
                "    command: /bin/true\n",
                "    environment:\n",
                "      TAG: ${{TAG:-fallback}}\n",
                "    depends_on:\n",
                "      - db\n",
            ),
            cache.display()
        ),
    );
    let overlay = write_compose(
        tmpdir,
        "overlay.yaml",
        concat!(
            "version: \"2\"\n",
            "slurm:\n",
            "  partition: gpu\n",
            "  complete_on: [app]\n",
        ),
    );
    (base, overlay)
}

#[test]
fn lint_enforces_dry_run_multi_file_strict_env_and_already_v2_migrate_contracts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let (base, overlay) = write_multi_file_host_stack(tmpdir.path(), cache.path());

    let bad_dry = run_cli(
        tmpdir.path(),
        &["lint", "-f", base.to_str().expect("base"), "--dry-run"],
    );
    assert_failure(&bad_dry);
    assert!(
        stderr_text(&bad_dry).contains("--dry-run requires --fix or --migrate"),
        "{}",
        stderr_text(&bad_dry)
    );

    let multi_fix = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--fix",
        ],
    );
    assert_failure(&multi_fix);
    assert!(
        stderr_text(&multi_fix).contains("cannot rewrite specs when multiple compose files"),
        "{}",
        stderr_text(&multi_fix)
    );

    let multi_lint = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&multi_lint);
    let multi_lint_json: Value =
        serde_json::from_str(&stdout_text(&multi_lint)).expect("multi lint json");
    assert_eq!(
        multi_lint_json["compose_files"]
            .as_array()
            .expect("compose_files")
            .len(),
        2
    );

    let strict_env = run_cli(
        tmpdir.path(),
        &["lint", "-f", base.to_str().expect("base"), "--strict-env"],
    );
    assert_failure(&strict_env);
    assert!(
        stderr_text(&strict_env).contains("strict env validation failed"),
        "{}",
        stderr_text(&strict_env)
    );

    let already_v2 = run_cli(
        tmpdir.path(),
        &["lint", "-f", base.to_str().expect("base"), "--migrate"],
    );
    assert_success(&already_v2);
    assert!(
        stdout_text(&already_v2).contains("spec is already v2"),
        "{}",
        stdout_text(&already_v2)
    );
    let migrate_json = run_cli(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--migrate",
            "--dry-run",
            "--format",
            "json",
        ],
    );
    assert_success(&migrate_json);
    let mig_payload: Value =
        serde_json::from_str(&stdout_text(&migrate_json)).expect("migrate json");
    assert_eq!(mig_payload["passed"], Value::Bool(true));
    assert_eq!(
        mig_payload["compose_files"]
            .as_array()
            .expect("compose_files")
            .len(),
        2
    );
}

#[test]
fn explain_and_config_trace_multi_file_overlays_and_reject_invalid_selectors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let (base, overlay) = write_multi_file_host_stack(tmpdir.path(), cache.path());

    let explain_multi = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
        ],
    );
    assert_success(&explain_multi);
    let explain_text = stdout_text(&explain_multi);
    assert!(explain_text.contains("overlay.yaml"), "{explain_text}");
    assert!(explain_text.contains("base.yaml"), "{explain_text}");

    let explain_field = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--field",
            "slurm.partition",
        ],
    );
    assert_success(&explain_field);
    assert!(
        stdout_text(&explain_field).contains("[from overlay.yaml]"),
        "{}",
        stdout_text(&explain_field)
    );

    let explain_multi_json = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--format",
            "json",
        ],
    );
    assert_success(&explain_multi_json);
    let exp_json: Value =
        serde_json::from_str(&stdout_text(&explain_multi_json)).expect("explain json");
    assert_eq!(
        exp_json["compose_files"]
            .as_array()
            .expect("compose_files")
            .len(),
        2
    );

    let explain_bad_field = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            base.to_str().expect("base"),
            "--field",
            "slurm.nonexistent_xyz",
        ],
    );
    assert_failure(&explain_bad_field);
    assert!(
        stderr_text(&explain_bad_field).contains("no rendered lines map to spec field"),
        "{}",
        stderr_text(&explain_bad_field)
    );

    let explain_bad_line = run_cli(
        tmpdir.path(),
        &[
            "explain",
            "-f",
            base.to_str().expect("base"),
            "--line",
            "999999",
        ],
    );
    assert_failure(&explain_bad_line);
    assert!(
        stderr_text(&explain_bad_line).contains("out of range"),
        "{}",
        stderr_text(&explain_bad_line)
    );

    let cfg_json = run_cli(
        tmpdir.path(),
        &[
            "config",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--format",
            "json",
        ],
    );
    assert_success(&cfg_json);
    let cfg_payload: Value = serde_json::from_str(&stdout_text(&cfg_json)).expect("config json");
    assert_eq!(cfg_payload["slurm"]["partition"], Value::from("gpu"));
}

#[test]
fn schema_and_prepare_emit_settings_cluster_report_and_host_noop_outputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let (base, overlay) = write_multi_file_host_stack(tmpdir.path(), cache.path());

    let schema_settings = run_cli(tmpdir.path(), &["schema", "--kind", "settings"]);
    assert_success(&schema_settings);
    let settings_schema: Value =
        serde_json::from_str(&stdout_text(&schema_settings)).expect("settings schema");
    assert!(settings_schema.is_object());

    let schema_cluster = run_cli(
        tmpdir.path(),
        &["schema", "--output", "doctor-cluster-report"],
    );
    assert_success(&schema_cluster);
    let cluster_schema: Value =
        serde_json::from_str(&stdout_text(&schema_cluster)).expect("cluster report schema");
    assert!(cluster_schema.is_object());

    let prep_text = run_cli(
        tmpdir.path(),
        &[
            "prepare",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
        ],
    );
    assert_success(&prep_text);
    assert!(
        stdout_text(&prep_text).contains("No container images to prepare"),
        "{}",
        stdout_text(&prep_text)
    );
    let prep_json = run_cli(
        tmpdir.path(),
        &[
            "prepare",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--format",
            "json",
        ],
    );
    assert_success(&prep_json);
    let prep_payload: Value = serde_json::from_str(&stdout_text(&prep_json)).expect("prepare json");
    assert_eq!(prep_payload["schema_version"], Value::from(1));
}

#[test]
fn preflight_json_quiet_and_fs_probes_enforce_exit_status_and_schema_version() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let (base, overlay) = write_multi_file_host_stack(tmpdir.path(), cache.path());

    let slurm = FakeSlurmCluster::builder(tmpdir.path())
        .sbatch_accept("77777")
        .job_sacct_timeline("77777", vec![FakeSacctStep::state("COMPLETED")])
        .build();
    let fake_srun = write_fake_srun(tmpdir.path());
    let fake_sbatch_probe = write_fake_sbatch_parsable_runs_script(tmpdir.path());

    let preflight_json = run_cli(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--sbatch-bin",
            slurm.sbatch_bin().to_str().expect("sbatch"),
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--format",
            "json",
        ],
    );
    assert_success(&preflight_json);
    let pf_payload: Value =
        serde_json::from_str(&stdout_text(&preflight_json)).expect("preflight json");
    assert_eq!(pf_payload["schema_version"], Value::from(1));
    assert_eq!(pf_payload["summary"]["blockers"], Value::from(0));

    let preflight_quiet = run_cli(
        tmpdir.path(),
        &[
            "-q",
            "preflight",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--sbatch-bin",
            slurm.sbatch_bin().to_str().expect("sbatch"),
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
        ],
    );
    assert_success(&preflight_quiet);
    assert!(stdout_text(&preflight_quiet).trim().is_empty());

    let settings_for_probe = tmpdir.path().join("probe-settings.toml");
    fs::write(
        &settings_for_probe,
        format!(
            concat!(
                "version = 1\n",
                "[defaults.binaries]\n",
                "sbatch = {:?}\n",
                "srun = {:?}\n",
                "squeue = {:?}\n",
                "sacct = {:?}\n",
                "scancel = {:?}\n",
            ),
            fake_sbatch_probe,
            fake_srun,
            slurm.squeue_bin(),
            slurm.sacct_bin(),
            slurm.scancel_bin(),
        ),
    )
    .expect("write probe settings");
    let preflight_fs = run_cli(
        tmpdir.path(),
        &[
            "--settings-file",
            settings_for_probe.to_str().expect("settings"),
            "preflight",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--fs-probes",
            "--format",
            "json",
        ],
    );
    assert_success(&preflight_fs);
    let pf_fs_payload: Value =
        serde_json::from_str(&stdout_text(&preflight_fs)).expect("preflight fs-probes json");
    assert_eq!(pf_fs_payload["schema_version"], Value::from(1));
    assert_eq!(pf_fs_payload["summary"]["blockers"], Value::from(0));
    assert!(
        pf_fs_payload["passed_checks"]
            .as_array()
            .expect("passed checks")
            .iter()
            .any(|item| {
                item["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("shared filesystem probe passed"))
            })
    );
}
