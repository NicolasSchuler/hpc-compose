use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use hpc_compose::cli::{DependencyOutputFormat, OutputFormat};
use hpc_compose::context::{ResolvedBinaries, ResolvedContext, ResolvedValue, ValueSource};
use hpc_compose::lint_fix::AppliedFix;
use hpc_compose::planner::ImageSource;
use hpc_compose::render::ProvenanceSpan;
use hpc_compose::runtime_plan::RuntimePlan;

use super::explain::{format_line_range, select_spans_for_field};
use super::inspect_config::{
    format_config_output, is_missing_variable_error, resolve_enroot_temp_display,
    scoped_interpolation_vars_with_missing, value_source_wire_name,
};
use super::lint::{lint_totals_line, print_fix_summary};
use super::plan::{
    build_plan_hints, cache_looks_home_local, is_docker_hub_remote, print_plan_hints,
};
use super::prepare_preflight::fs_probe_interrupt_detail;
use super::{
    ConfigCommandOptions, InspectOptions, LintOptions, PreflightCommandOptions,
    PrepareCommandOptions, RenderCommandOptions, ValidateCommandOptions, config, context, inspect,
    lint, preflight, prepare, render, schema, validate,
};
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output;
use crate::output::spec::{
    ContextOutput, ContextRuntimePaths, ExplainEntry, ExplainOutput, LintOutput, PlanHint,
    PlanOutput,
};

fn normalize_pretty_field(
    document: &str,
    field: &str,
    nested_document: &str,
    marker: &str,
) -> String {
    let mut lines = nested_document.lines();
    let first = lines.next().expect("nested JSON has a first line");
    let indented = std::iter::once(first.to_string())
        .chain(lines.map(|line| format!("  {line}")))
        .collect::<Vec<_>>()
        .join("\n");
    let needle = format!("  \"{field}\": {indented}");
    assert!(document.contains(&needle), "missing nested field {field}");
    document.replacen(&needle, &format!("  \"{field}\": \"{marker}\""), 1)
}

#[test]
fn value_source_wire_name_matches_serde_snake_case_exhaustively() {
    for source in [
        ValueSource::Cli,
        ValueSource::Profile,
        ValueSource::Defaults,
        ValueSource::Compose,
        ValueSource::Builtin,
        ValueSource::ProcessEnv,
        ValueSource::Secret,
    ] {
        // Exhaustive match guarantees new variants fail to compile until covered.
        match source {
            ValueSource::Cli
            | ValueSource::Profile
            | ValueSource::Defaults
            | ValueSource::Compose
            | ValueSource::Builtin
            | ValueSource::ProcessEnv
            | ValueSource::Secret => {}
        }
        let serde_value = serde_json::to_value(source).expect("serialize ValueSource");
        assert_eq!(
            serde_value.as_str(),
            Some(value_source_wire_name(source)),
            "wire name drift for {source:?}"
        );
    }
    assert_eq!(
        value_source_wire_name(ValueSource::ProcessEnv),
        "process_env"
    );
}

#[test]
fn fs_probe_interrupt_detail_reports_the_actual_cancellation_outcome() {
    use hpc_compose::diagnostics::{Item, ItemKind, Report};

    let probe_failure = |message: &str, job_id: &str| {
        Item::error(message.to_string(), "rerun").with_kind(ItemKind::SharedFsProbeJobFailure {
            job_id: job_id.to_string(),
        })
    };
    let report = |items: Vec<Item>| Report {
        items,
        ..Report::default()
    };

    let cancelled = fs_probe_interrupt_detail(&report(vec![probe_failure(
        "shared filesystem probe failed for cache directory '/c': interrupted while waiting for probe job 9; canceled submitted job 9; probe files left at /c/p",
        "9",
    )]));
    assert!(
        cancelled.contains("canceled submitted job 9"),
        "{cancelled}"
    );

    let failed = fs_probe_interrupt_detail(&report(vec![probe_failure(
        "shared filesystem probe failed for cache directory '/c': interrupted while waiting for probe job 9; failed to cancel submitted job 9: scancel exited with exit status: 1; cancel it manually with `scancel 9`; probe files left at /c/p",
        "9",
    )]));
    assert!(!failed.contains("canceled submitted job"), "{failed}");
    assert!(failed.contains("`scancel 9`"), "{failed}");

    let none = fs_probe_interrupt_detail(&report(vec![Item::ok("sbatch available")]));
    assert!(none.contains("nothing was cancelled"), "{none}");
    assert!(none.contains("squeue --me"), "{none}");
}

fn fixture_binaries() -> ResolvedBinaries {
    let resolved = |value: &str| ResolvedValue {
        value: value.to_string(),
        source: ValueSource::Builtin,
    };
    ResolvedBinaries {
        enroot: resolved("enroot"),
        apptainer: resolved("apptainer"),
        singularity: resolved("singularity"),
        salloc: resolved("salloc"),
        sbatch: resolved("sbatch"),
        srun: resolved("srun"),
        scontrol: resolved("scontrol"),
        sinfo: resolved("sinfo"),
        squeue: resolved("squeue"),
        sacct: resolved("sacct"),
        sstat: resolved("sstat"),
        scancel: resolved("scancel"),
        ssh: resolved("ssh"),
        rsync: resolved("rsync"),
        ssh_keygen: resolved("ssh-keygen"),
        cosign: resolved("cosign"),
    }
}

#[test]
fn spec_outputs_preserve_exact_pretty_json_bytes() {
    let lint_out = LintOutput {
        schema_version: 1,
        passed: true,
        compose_file: PathBuf::from("compose.yaml"),
        compose_files: Vec::new(),
        warning_count: 0,
        error_count: 0,
        fixable_count: 0,
        findings: Vec::new(),
        limitations: Vec::new(),
        limitation_details: Vec::new(),
        applied_fixes: Vec::new(),
        migrated_files: Vec::new(),
    };
    let actual = crate::output::to_pretty_json(&lint_out).expect("serialize lint fixture");
    let expected = r#"{
  "schema_version": 1,
  "passed": true,
  "compose_file": "compose.yaml",
  "warning_count": 0,
  "error_count": 0,
  "fixable_count": 0,
  "findings": [],
  "limitations": []
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));

    let runtime_plan = RuntimePlan {
        name: "demo".to_string(),
        cache_dir: PathBuf::from("cache"),
        runtime: Default::default(),
        slurm: Default::default(),
        ordered_services: Vec::new(),
    };
    let runtime_plan_json =
        crate::output::to_pretty_json(&runtime_plan).expect("serialize runtime plan fixture");
    let plan = PlanOutput {
        schema_version: 1,
        valid: true,
        compose_file: PathBuf::from("compose.yaml"),
        compose_files: Vec::new(),
        runtime_plan,
        cluster_warnings: Vec::new(),
        explanations: vec![PlanHint {
            level: "info",
            message: "ready".to_string(),
        }],
        script: None,
    };
    let actual = crate::output::to_pretty_json(&plan).expect("serialize plan fixture");
    assert!(!actual.ends_with('\n'));
    let actual = normalize_pretty_field(
        &actual,
        "runtime_plan",
        &runtime_plan_json,
        "<runtime-plan>",
    );
    let expected = r#"{
  "schema_version": 1,
  "valid": true,
  "compose_file": "compose.yaml",
  "runtime_plan": "<runtime-plan>",
  "cluster_warnings": [],
  "explanations": [
    {
      "level": "info",
      "message": "ready"
    }
  ],
  "script": null
}"#;
    assert_eq!(actual, expected);

    let explain = ExplainOutput {
        schema_version: 1,
        compose_file: PathBuf::from("compose.yaml"),
        compose_files: Vec::new(),
        entries: vec![ExplainEntry {
            source: "slurm.mem".to_string(),
            source_file: None,
            section: None,
            start_line: 3,
            end_line: 4,
            lines: Vec::new(),
        }],
    };
    let actual = crate::output::to_pretty_json(&explain).expect("serialize explain fixture");
    let expected = r#"{
  "schema_version": 1,
  "compose_file": "compose.yaml",
  "entries": [
    {
      "source": "slurm.mem",
      "section": null,
      "start_line": 3,
      "end_line": 4,
      "lines": []
    }
  ]
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));

    let binaries = fixture_binaries();
    let binaries_json =
        crate::output::to_pretty_json(&binaries).expect("serialize binaries fixture");
    let context_out = ContextOutput {
        schema_version: 1,
        cwd: PathBuf::from("workspace"),
        settings_path: None,
        settings_base_dir: None,
        selected_profile: None,
        login_host: None,
        remote_dir: None,
        ssh_opts: Vec::new(),
        cluster_profile: None,
        compose_file: ResolvedValue {
            value: PathBuf::from("compose.yaml"),
            source: ValueSource::Cli,
        },
        compose_files: Vec::new(),
        binaries,
        interpolation_vars: BTreeMap::new(),
        interpolation_var_sources: BTreeMap::new(),
        compose_load_error: None,
        runtime_paths: ContextRuntimePaths {
            compose_dir: PathBuf::from("."),
            current_submit_dir: PathBuf::from("workspace"),
            default_script_path: PathBuf::from("hpc-compose.sbatch"),
            runtime_job_root_pattern: "workspace/.hpc-compose/{job_id}".to_string(),
            cache_dir: None,
            enroot_temp_dir: ResolvedValue {
                value: PathBuf::from("cache/enroot/tmp"),
                source: ValueSource::Builtin,
            },
            resume_dir: None,
            artifact_export_dir: None,
            metadata_root: ResolvedValue {
                value: PathBuf::from(".hpc-compose"),
                source: ValueSource::Builtin,
            },
            jobs_dir: ResolvedValue {
                value: PathBuf::from(".hpc-compose/jobs"),
                source: ValueSource::Builtin,
            },
        },
    };
    let actual = crate::output::to_pretty_json(&context_out).expect("serialize context fixture");
    assert!(!actual.ends_with('\n'));
    let actual = normalize_pretty_field(&actual, "binaries", &binaries_json, "<binaries>");
    let expected = r#"{
  "schema_version": 1,
  "cwd": "workspace",
  "settings_path": null,
  "settings_base_dir": null,
  "selected_profile": null,
  "compose_file": {
    "value": "compose.yaml",
    "source": "cli"
  },
  "binaries": "<binaries>",
  "interpolation_vars": {},
  "interpolation_var_sources": {},
  "compose_load_error": null,
  "runtime_paths": {
    "compose_dir": ".",
    "current_submit_dir": "workspace",
    "default_script_path": "hpc-compose.sbatch",
    "runtime_job_root_pattern": "workspace/.hpc-compose/{job_id}",
    "cache_dir": null,
    "enroot_temp_dir": {
      "value": "cache/enroot/tmp",
      "source": "builtin"
    },
    "resume_dir": null,
    "artifact_export_dir": null,
    "metadata_root": {
      "value": ".hpc-compose",
      "source": "builtin"
    },
    "jobs_dir": {
      "value": ".hpc-compose/jobs",
      "source": "builtin"
    }
  }
}"#;
    assert_eq!(actual, expected);
}

fn write_compose(root: &Path) -> PathBuf {
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache dir");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            r#"
name: command-demo
slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: /bin/true
"#,
            cache_dir.display(),
            local_image.display()
        ),
    )
    .expect("compose");
    compose
}

fn write_remote_compose(root: &Path) -> PathBuf {
    let cache_dir = root.join("cache-remote");
    fs::create_dir_all(&cache_dir).expect("remote cache dir");
    let compose = root.join("compose-remote.yaml");
    fs::write(
        &compose,
        format!(
            r#"
name: remote-demo
slurm:
  cache_dir: {}
services:
  app:
    image: redis:7
    command: /bin/true
"#,
            cache_dir.display()
        ),
    )
    .expect("remote compose");
    compose
}

fn write_context_compose(root: &Path) -> PathBuf {
    let local_image = root.join("context.sqsh");
    fs::write(&local_image, "sqsh").expect("context image");
    let cache_dir = root.join("cache-context");
    fs::create_dir_all(&cache_dir).expect("context cache");
    let compose = root.join("compose-context.yaml");
    fs::write(
        &compose,
        format!(
            r#"
name: context-demo
slurm:
  cache_dir: {}
  resume:
    path: /shared/runs/demo
  artifacts:
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/logs/**
services:
  app:
    image: {}
    command: /bin/true
"#,
            cache_dir.display(),
            local_image.display()
        ),
    )
    .expect("context compose");
    compose
}

fn write_missing_image_compose(root: &Path) -> PathBuf {
    let cache_dir = root.join("cache-missing");
    fs::create_dir_all(&cache_dir).expect("missing cache");
    let compose = root.join("compose-missing.yaml");
    fs::write(
        &compose,
        format!(
            r#"
name: missing-demo
slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: /bin/true
"#,
            cache_dir.display(),
            root.join("missing.sqsh").display()
        ),
    )
    .expect("missing compose");
    compose
}

fn binaries(root: &Path) -> ResolvedBinaries {
    let enroot = root.join("enroot");
    let sbatch = root.join("sbatch");
    let srun = root.join("srun");
    crate::platform::write_test_script(&enroot, "#!/bin/bash\nexit 0\n");
    crate::platform::write_test_script(&sbatch, "#!/bin/bash\nexit 0\n");
    crate::platform::write_test_script(
        &srun,
        "#!/bin/bash\nif [ \"$1\" = \"--help\" ]; then echo '--container-image'; fi\nexit 0\n",
    );
    let resolved = |value: &Path| ResolvedValue {
        value: value.display().to_string(),
        source: ValueSource::Cli,
    };
    ResolvedBinaries {
        enroot: resolved(&enroot),
        sbatch: resolved(&sbatch),
        srun: resolved(&srun),
        ..fixture_binaries()
    }
}

fn context_for(compose: &Path, root: &Path) -> ResolvedContext {
    ResolvedContext {
        cwd: root.to_path_buf(),
        settings_path: None,
        settings_base_dir: None,
        selected_profile: None,
        compose_file: ResolvedValue {
            value: compose.to_path_buf(),
            source: ValueSource::Cli,
        },
        compose_input: None,
        compose_files: ResolvedValue {
            value: vec![compose.to_path_buf()],
            source: ValueSource::Cli,
        },
        cache_dir: ResolvedValue {
            value: root.join(".cache/hpc-compose"),
            source: ValueSource::Builtin,
        },
        login_host: None,
        login_user: None,
        remote_dir: None,
        ssh_opts: Vec::new(),
        cluster_profile: None,
        enroot_temp_dir: None,
        workspace: None,
        resource_profiles: BTreeMap::new(),
        binaries: binaries(root),
        huggingface_cli_bin: "huggingface-cli".to_string(),
        interpolation_vars: BTreeMap::new(),
        interpolation_var_sources: BTreeMap::new(),
        watch: Default::default(),
        trust: Default::default(),
    }
}

fn write_test_cluster_profile(root: &Path, name: &str) -> PathBuf {
    let path = root.join(".hpc-compose/cluster.toml");
    fs::create_dir_all(path.parent().expect("cluster profile parent"))
        .expect("create cluster profile parent");
    fs::write(
        &path,
        format!("schema_version = 1\n[site]\nname = \"{name}\"\n"),
    )
    .expect("write cluster profile");
    path
}

#[test]
fn resolved_context_cluster_profile_discovery_uses_compose_parent_and_nearest_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path().join("project");
    let compose_dir = project.join("nested");
    let unrelated_cwd = tmpdir.path().join("cwd");
    fs::create_dir_all(&compose_dir).expect("create compose directory");
    fs::create_dir_all(&unrelated_cwd).expect("create unrelated cwd");
    let compose = compose_dir.join("compose.yaml");
    let context = context_for(&compose, &unrelated_cwd);

    write_test_cluster_profile(&unrelated_cwd, "cwd-only");
    assert!(
        load_discovered_cluster_profile(&context)
            .expect("missing compose-parent profile is optional")
            .is_none(),
        "discovery must not fall back to ResolvedContext.cwd"
    );

    write_test_cluster_profile(&project, "compose-parent");
    let discovered = load_discovered_cluster_profile(&context)
        .expect("discover compose-parent profile")
        .expect("compose-parent profile");
    assert_eq!(discovered.site.name.as_deref(), Some("compose-parent"));

    let nearest_path = compose_dir.join(".hpc-compose/cluster.toml");
    fs::create_dir_all(nearest_path.parent().expect("nearest profile parent"))
        .expect("create nearest profile parent");
    fs::write(&nearest_path, "schema_version = [\n").expect("write malformed profile");
    let error = load_discovered_cluster_profile(&context)
        .expect_err("malformed nearest profile must block the valid ancestor");
    assert_eq!(
        error.to_string(),
        format!("failed to parse cluster profile {}", nearest_path.display())
    );
}

#[test]
fn render_writes_owner_only_script_file_and_reports_missing_parent_dir() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmpdir.path());
    let resolved_context = context_for(&compose, tmpdir.path());

    let out_path = tmpdir.path().join("rendered.sbatch");
    render(
        resolved_context.clone(),
        RenderCommandOptions {
            output_path: Some(out_path.clone()),
            annotate: false,
            wrap: Vec::new(),
            format: Some(OutputFormat::Json),
        },
    )
    .expect("render to file");
    let rendered = fs::read_to_string(&out_path).expect("read rendered script");
    assert!(rendered.starts_with("#!/bin/bash"), "{rendered}");
    assert!(rendered.contains("#SBATCH --job-name="), "{rendered}");
    assert_eq!(
        fs::metadata(&out_path)
            .expect("script metadata")
            .permissions()
            .mode()
            & 0o777,
        0o600,
        "rendered scripts must be written owner-only (0600)"
    );

    let render_err = render(
        resolved_context,
        RenderCommandOptions {
            output_path: Some(tmpdir.path().join("missing/output/rendered.sbatch")),
            annotate: false,
            wrap: Vec::new(),
            format: None,
        },
    )
    .expect_err("render should report write failures");
    assert!(
        render_err
            .to_string()
            .contains("failed to write rendered script"),
        "{render_err:#}"
    );
}

#[test]
fn preflight_strict_rejects_warnings_and_missing_local_image_fails_with_environment_error() {
    // Place the fixture outside `/tmp` so Linux preflight does not flag
    // `slurm.cache_dir` as node-local `/tmp` storage.
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmpdir = tempfile::Builder::new()
        .prefix("spec-preflight-")
        .tempdir_in(&test_root)
        .expect("tmpdir");

    let compose = write_compose(tmpdir.path());
    let clean_context = context_for(&compose, tmpdir.path());
    preflight(
        clean_context,
        PreflightCommandOptions {
            strict: false,
            verbose: true,
            fs_probes: false,
            format: Some(OutputFormat::Json),
            quiet: false,
        },
    )
    .expect("clean local spec passes preflight");

    let remote_compose = write_remote_compose(tmpdir.path());
    let strict_warning_context = context_for(&remote_compose, tmpdir.path());
    let strict_warning = preflight(
        strict_warning_context,
        PreflightCommandOptions {
            strict: true,
            verbose: false,
            fs_probes: false,
            format: None,
            quiet: false,
        },
    )
    .expect_err("warnings fail under --strict");
    assert!(
        strict_warning
            .to_string()
            .contains("preflight reported warnings"),
        "{strict_warning:#}"
    );
    assert_eq!(
        crate::exit::exit_code_for(&strict_warning),
        crate::exit::ExitCode::Environment.code()
    );

    let missing_compose = write_missing_image_compose(tmpdir.path());
    let missing_context = context_for(&missing_compose, tmpdir.path());
    let preflight_err = preflight(
        missing_context,
        PreflightCommandOptions {
            strict: false,
            verbose: false,
            fs_probes: false,
            format: None,
            quiet: false,
        },
    )
    .expect_err("missing image must block preflight");
    assert!(
        preflight_err.to_string().contains("preflight failed"),
        "{preflight_err:#}"
    );
    assert_eq!(
        crate::exit::exit_code_for(&preflight_err),
        crate::exit::ExitCode::Environment.code()
    );
}

#[test]
fn validate_strict_env_fails_when_missing_var_falls_back_to_default() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let strict_compose = tmpdir.path().join("compose-strict.yaml");
    fs::create_dir_all(tmpdir.path().join("cache-strict")).expect("strict cache");
    fs::write(
        &strict_compose,
        format!(
            r#"
name: strict-demo
slurm:
  cache_dir: {}
services:
  app:
    image: redis:7
    command: ["/bin/sh", "-lc", "echo ${{NEEDS_DEFAULT:-fallback}}"]
"#,
            tmpdir.path().join("cache-strict").display()
        ),
    )
    .expect("strict compose");
    let strict_context = context_for(&strict_compose, tmpdir.path());
    validate(
        strict_context.clone(),
        ValidateCommandOptions {
            strict_env: false,
            quiet: true,
            format: None,
        },
    )
    .expect("default fallback succeeds without --strict-env");
    let strict_err = validate(
        strict_context,
        ValidateCommandOptions {
            strict_env: true,
            quiet: false,
            format: Some(OutputFormat::Json),
        },
    )
    .expect_err("strict env must reject fallback consumption");
    assert!(
        strict_err
            .to_string()
            .contains("strict env validation failed"),
        "{strict_err:#}"
    );
    assert_eq!(
        crate::exit::exit_code_for(&strict_err),
        crate::exit::ExitCode::Usage.code()
    );
}

#[test]
fn context_handles_missing_compose_and_optional_paths_without_failing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("missing.yaml");
    let missing_context = context_for(&missing, tmpdir.path());
    context(missing_context.clone(), Some(OutputFormat::Json), false)
        .expect("context json tolerates missing compose");
    context(missing_context, None, false).expect("context text tolerates missing compose");

    let context_compose = write_context_compose(tmpdir.path());
    let mut context_with_vars = context_for(&context_compose, tmpdir.path());
    context_with_vars
        .interpolation_vars
        .insert("EXTRA_VAR".into(), "value".into());
    context_with_vars
        .interpolation_var_sources
        .insert("EXTRA_VAR".into(), ValueSource::Profile);
    context(context_with_vars, None, false)
        .expect("context text renders optional paths and variables");
}

#[test]
fn schema_modeline_prints_yaml_language_server_header() {
    schema(None, None, true).expect("schema --modeline succeeds");
    assert!(
        hpc_compose::schema::schema_modeline().starts_with("# yaml-language-server: $schema="),
        "unexpected modeline: {}",
        hpc_compose::schema::schema_modeline()
    );
}

#[test]
fn config_variables_distinguishes_required_missing_from_optional_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("missing-vars.yaml");
    fs::write(
        &compose,
        r#"
name: vars-demo
services:
  app:
    image: alpine:3.20
    environment:
      SET_ONE: ${SET_ONE}
      MISSING_A: ${MISSING_A}
      MISSING_B: ${MISSING_B:?please set B}
      OPT_DEFAULT: ${OPT_DEFAULT:-fallback}
      OPT_UNSET: ${OPT_UNSET-other}
      BOTH_OPT: ${BOTH:-fallback}
      BOTH_REQ: ${BOTH}
    command: [echo, hi]
"#,
    )
    .expect("write compose");
    let mut resolved_context = context_for(&compose, tmpdir.path());
    resolved_context
        .interpolation_vars
        .insert("SET_ONE".into(), "ok".into());
    resolved_context
        .interpolation_var_sources
        .insert("SET_ONE".into(), ValueSource::ProcessEnv);

    let request = load::LoadRequest::from_context(&resolved_context);
    let err = request.clone().resolve().err().expect("unresolved vars");
    assert!(is_missing_variable_error(&err), "{err:#}");
    let referenced = request.referenced_variables();
    let required_missing = request.missing_required_variables();
    let scoped = scoped_interpolation_vars_with_missing(
        &resolved_context.interpolation_vars,
        &resolved_context.interpolation_var_sources,
        &referenced,
        &required_missing,
        false,
    );
    assert_eq!(
        scoped.variables.get("SET_ONE").map(String::as_str),
        Some("ok")
    );
    assert_eq!(
        scoped.json_sources.get("SET_ONE").map(String::as_str),
        Some("process_env")
    );
    assert_eq!(
        scoped.variables.get("MISSING_A").map(String::as_str),
        Some("<missing>")
    );
    assert_eq!(
        scoped.variables.get("MISSING_B").map(String::as_str),
        Some("<missing>")
    );
    assert_eq!(
        scoped.variables.get("BOTH").map(String::as_str),
        Some("<missing>")
    );
    assert_eq!(
        scoped.variables.get("OPT_DEFAULT").map(String::as_str),
        Some("<default>"),
        "optional defaulted variable must not be labeled <missing>"
    );
    assert_eq!(
        scoped.variables.get("OPT_UNSET").map(String::as_str),
        Some("<default>"),
        "optional unset-default variable must not be labeled <missing>"
    );
    assert_eq!(
        scoped.text_sources.get("MISSING_A").map(String::as_str),
        Some("missing")
    );
    assert_eq!(
        scoped.json_sources.get("MISSING_B").map(String::as_str),
        Some("missing")
    );
    assert_eq!(
        scoped.text_sources.get("OPT_DEFAULT").map(String::as_str),
        Some("default")
    );
    assert_eq!(
        scoped.json_sources.get("OPT_DEFAULT").map(String::as_str),
        Some("default")
    );
}

#[test]
fn lint_fix_dry_run_exits_four_when_unfixable_warnings_remain() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("unfixable.yaml");
    fs::write(
        &compose,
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
    )
    .expect("write compose");
    let resolved_context = context_for(&compose, tmpdir.path());
    let err = lint(
        resolved_context,
        LintOptions {
            strict_env: false,
            allow_warnings: false,
            fix: true,
            migrate: false,
            dry_run: true,
            format: Some(OutputFormat::Json),
            verbose: false,
        },
    )
    .expect_err("lint --fix --dry-run must fail when unfixable warnings remain");
    assert_eq!(
        hpc_compose::exit::exit_code_for(&err),
        4,
        "unfixable warnings under --fix --dry-run must exit 4: {err:#}"
    );
}

#[test]
fn multi_file_lint_skips_leaf_fix_planning_without_false_extends_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base = tmpdir.path().join("base.yaml");
    let overlay = tmpdir.path().join("overlay.yaml");
    fs::write(
        &base,
        "slurm:\n  time: '00:10:00'\nservices:\n  redis:\n    image: redis:7\n    readiness:\n      type: sleep\n      duration: 1\n",
    )
    .expect("base");
    fs::write(
        &overlay,
        "services:\n  app:\n    image: redis:7\n    depends_on:\n      - redis\n",
    )
    .expect("overlay");

    let ctx = hpc_compose::context::resolve_with_compose_files(
        &hpc_compose::context::ResolveRequest {
            cwd: tmpdir.path().to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: None,
            binary_overrides: Default::default(),
            huggingface_cli_bin: None,
        },
        &[base.clone(), overlay.clone()],
    )
    .expect("resolve multi-file context");

    let (input, plan) = load::LoadRequest::from_context(&ctx)
        .resolve()
        .expect("resolve multi-file plan");
    let runtime_plan = load::analysis_plan(&plan);
    let single_analysis = hpc_compose::lint::analyze_plan_with_raw_spec(
        &plan,
        &runtime_plan,
        Some(&input.raw_spec),
        None,
    );
    assert!(
        single_analysis.findings.iter().any(|f| f.fix.is_some()),
        "precondition: single-file scope has a finding with SuggestedFix"
    );
    let analysis = hpc_compose::lint::analyze_plan_for_scope(
        &plan,
        &runtime_plan,
        Some(&input.raw_spec),
        None,
        hpc_compose::lint::LintFixScope::MultiFile,
    );
    assert!(
        analysis.findings.iter().all(|f| f.fix.is_none()),
        "multi-file lint must omit finding.fix"
    );
    assert!(
        analysis.findings.iter().all(|f| {
            f.recommendation
                .as_deref()
                .is_none_or(|r| !r.contains("after resolving extends"))
        }),
        "multi-file lint must not emit false extends errors: {:?}",
        analysis.findings
    );
    assert!(
        analysis.findings.iter().any(|f| {
            f.recommendation
                .as_deref()
                .is_some_and(|r| r.contains("owning base or overlay file"))
        }),
        "multi-file lint should point users to the owning file: {:?}",
        analysis.findings
    );

    // Multi-file lint with --allow-warnings must also run end-to-end cleanly.
    lint(
        ctx,
        LintOptions {
            strict_env: false,
            allow_warnings: true,
            fix: false,
            migrate: false,
            dry_run: false,
            format: Some(OutputFormat::Json),
            verbose: false,
        },
    )
    .expect("multi-file lint succeeds");
}

#[test]
fn prepare_and_inspect_accept_local_image_spec() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmpdir.path());
    let resolved_context = context_for(&compose, tmpdir.path());
    prepare(
        resolved_context.clone(),
        PrepareCommandOptions {
            keep_failed_prep: false,
            force_rebuild: true,
            format: Some(OutputFormat::Json),
            quiet: false,
        },
    )
    .expect("prepare json");
    inspect(
        resolved_context.clone(),
        InspectOptions {
            verbose: false,
            tree: false,
            dependencies: false,
            dependencies_format: DependencyOutputFormat::Text,
            wrap: Vec::new(),
            format: Some(OutputFormat::Json),
        },
    )
    .expect("inspect json");
    inspect(
        resolved_context,
        InspectOptions {
            verbose: true,
            tree: false,
            dependencies: false,
            dependencies_format: DependencyOutputFormat::Text,
            wrap: Vec::new(),
            format: None,
        },
    )
    .expect("inspect verbose text");
}

#[test]
fn build_plan_hints_covers_every_warning_info_and_next_branch() {
    use hpc_compose::planner::{ExecutionSpec, PreparedImageSpec, ServicePlacement};
    use hpc_compose::runtime_plan::RuntimeService;
    use hpc_compose::spec::{
        ArtifactsConfig, DependencyCondition, ReadinessSpec, ServiceDependency,
        ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig, SpecDuration,
    };

    let make_svc = |name: &str,
                    source: ImageSource,
                    runtime_image: PathBuf,
                    prepare: Option<PreparedImageSpec>| RuntimeService {
        read_only: false,
        name: name.into(),
        runtime_image,
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare,
        source,
    };

    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    let home_cache = home.join(".cache/hpc-compose-test-hints");

    let mut server = make_svc(
        "api",
        ImageSource::Remote("docker.io/library/python:3.12".into()),
        home_cache.join("api.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["pip install flask".into()],
            env: Vec::new(),
            mounts: vec!["/data:/data".into()],
            root: false,
            force_rebuild: true,
        }),
    );
    server.readiness = Some(ReadinessSpec::Tcp {
        host: None,
        port: 8000,
        timeout: Some(SpecDuration(30)),
    });

    let mut client = make_svc(
        "bench",
        ImageSource::Remote("alpine:3.19".into()),
        home_cache.join("bench.sqsh"),
        None,
    );
    client.depends_on.push(ServiceDependency {
        name: "api".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    });

    let mut slurm = SlurmConfig {
        resume: Some(hpc_compose::spec::ResumeConfig {
            path: "/scratch/resume".into(),
        }),
        artifacts: Some(ArtifactsConfig {
            paths: vec!["out/**".into()],
            ..ArtifactsConfig::default()
        }),
        ..SlurmConfig::default()
    };
    slurm.cache_dir = Some(home_cache.display().to_string());

    let plan = RuntimePlan {
        name: "hints-demo".into(),
        cache_dir: home_cache.clone(),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm,
        ordered_services: vec![server.clone(), client.clone()],
    };
    let inspection = output::PlanInspection::new(&plan, &std::collections::BTreeSet::new());
    let hints = build_plan_hints(
        &inspection,
        &["partition gpu not found".to_string()],
        " -f compose.yaml",
        Some("my-ws"),
    );

    let messages: Vec<&str> = hints.iter().map(|h| h.message.as_str()).collect();
    assert!(
        messages
            .iter()
            .any(|m| m.contains("cluster profile warning: partition gpu not found")),
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|m| m.contains("Add `slurm.complete_on: bench`")),
        "{messages:?}"
    );
    assert!(
        messages.iter().any(|m| m.contains("resume is configured")),
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|m| m.contains("artifact collection is configured")),
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|m| m.contains("missing or uncommitted runtime artifact")),
        "{messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|m| m.contains("rebuilds on prepare because prepare.mounts are present")),
        "{messages:?}"
    );
    assert!(
        messages.iter().any(|m| m.contains("pulls from Docker Hub")),
        "{messages:?}"
    );
    assert!(
        hints.iter().any(|h| h.level == "next"),
        "expected a next hint: {hints:?}"
    );
    if std::env::var_os("HOME").is_some() {
        assert!(
            cache_looks_home_local(&home_cache),
            "expected home-local cache detection"
        );
    }

    let mut client2 = client.clone();
    client2.name = "eval".into();
    let plan_ambiguous = RuntimePlan {
        ordered_services: vec![server, client, client2],
        ..plan
    };
    let insp_amb = output::PlanInspection::new(&plan_ambiguous, &std::collections::BTreeSet::new());
    let amb_hints = build_plan_hints(&insp_amb, &[], "", None);
    assert!(
        amb_hints
            .iter()
            .any(|h| h.message.contains("listing the driving client service(s)")),
        "{amb_hints:?}"
    );

    print_plan_hints(&[]);
    print_plan_hints(&hints);
}

#[test]
fn resolve_enroot_temp_display_tracks_all_precedence_layers() {
    let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
    let env_key = hpc_compose::prepare::ENROOT_TEMP_DIR_ENV;
    let saved = std::env::var_os(env_key);
    let cache_dir = Path::new("/scratch/cache");

    // SAFETY: serialized via env_lock() for test-only env mutation.
    unsafe {
        std::env::set_var(env_key, "/env/tmp");
    }
    let from_env = resolve_enroot_temp_display(Some("/spec/tmp"), Some("/cfg/tmp"), cache_dir);
    assert_eq!(from_env.source, ValueSource::ProcessEnv);
    assert_eq!(from_env.value, PathBuf::from("/env/tmp"));

    unsafe {
        std::env::set_var(env_key, "   ");
    }
    let from_spec = resolve_enroot_temp_display(Some("/spec/tmp"), Some("/cfg/tmp"), cache_dir);
    assert_eq!(from_spec.source, ValueSource::Compose);
    assert_eq!(from_spec.value, PathBuf::from("/spec/tmp"));

    let from_settings = resolve_enroot_temp_display(Some("  "), Some("/cfg/tmp"), cache_dir);
    assert_eq!(from_settings.source, ValueSource::Defaults);
    assert_eq!(from_settings.value, PathBuf::from("/cfg/tmp"));

    let from_builtin = resolve_enroot_temp_display(None, Some(""), cache_dir);
    assert_eq!(from_builtin.source, ValueSource::Builtin);

    unsafe {
        match saved {
            Some(val) => std::env::set_var(env_key, val),
            None => std::env::remove_var(env_key),
        }
    }
}

#[test]
fn spec_command_helpers_cover_explain_field_selection_lint_totals_and_multi_file_fix_clearing() {
    use hpc_compose::lint::{LintFinding, LintLevel};

    let findings = vec![
        LintFinding {
            code: "HPC001".into(),
            level: LintLevel::Warning,
            service: Some("app".into()),
            field: Some("services.app.depends_on".into()),
            message: "implicit condition".into(),
            recommendation: Some("Make it explicit.".into()),
            fix: None,
        },
        LintFinding {
            code: "HPC020".into(),
            level: LintLevel::Error,
            service: None,
            field: None,
            message: "missing complete_on".into(),
            recommendation: Some("Add slurm.complete_on.".into()),
            fix: None,
        },
    ];

    assert_eq!(
        lint_totals_line(&findings, 1, true),
        "lint: 1 error, 1 warning (1 fixable with --fix)"
    );
    assert_eq!(
        lint_totals_line(&findings, 2, false),
        "lint: 1 error, 1 warning"
    );

    assert_eq!(format_line_range(5, 5), "5");
    assert_eq!(format_line_range(5, 9), "5-9");
    assert_eq!(
        crate::path_util::relative_display_path(Path::new("/a/b/compose.yaml"), Path::new("/a/b")),
        "compose.yaml"
    );
    assert_eq!(
        crate::path_util::relative_display_path(
            Path::new("/other/compose.yaml"),
            Path::new("/a/b")
        ),
        "/other/compose.yaml"
    );

    for docker_hub in [
        "docker://ubuntu:24.04",
        "docker://library/ubuntu:24.04",
        "docker://myorg/app:1",
        "docker://docker.io/library/python:3.12",
        "docker://docker.io#library/python:3.12",
        "docker://index.docker.io/library/python:3.12",
        "docker://registry-1.docker.io/library/python:3.12",
        "alpine:3.19",
    ] {
        assert!(
            is_docker_hub_remote(docker_hub),
            "expected Docker Hub host for {docker_hub:?}"
        );
    }
    for other_registry in [
        "docker://ghcr.io/org/app:1",
        "docker://nvcr.io#nvidia/pytorch:24.08",
        "docker://mirror.docker.io.example/app:1",
        "docker://localhost:5000/app:latest",
    ] {
        assert!(
            !is_docker_hub_remote(other_registry),
            "expected non-Docker Hub host for {other_registry:?}"
        );
    }

    let spans: Vec<ProvenanceSpan> = (0..10)
        .map(|i| ProvenanceSpan {
            source: format!("slurm.field_{i}"),
            section: Some("sbatch".into()),
            start_line: i + 1,
            end_line: i + 1,
        })
        .collect();
    let exact = select_spans_for_field(&spans, "slurm.field_1").expect("exact");
    assert_eq!(exact.len(), 1);
    let prefix = select_spans_for_field(&spans, "slurm.field_").expect("prefix");
    assert_eq!(prefix.len(), 10);
    let err = select_spans_for_field(&spans, "slurm.nope").expect_err("unknown field");
    assert!(err.to_string().contains("available sources:"), "{err:#}");

    print_fix_summary(false, false, &[], None, "");
    print_fix_summary(true, true, &[], None, "");
    print_fix_summary(true, false, &[], None, "");
    print_fix_summary(
        true,
        false,
        &[AppliedFix {
            service: "app".into(),
            field: "services.app.depends_on".into(),
            code: "HPC001",
            description: "explicit condition".into(),
        }],
        None,
        " -f compose.yaml",
    );
}

#[test]
fn build_plan_hints_detects_docker_hub_via_registry_host_for_remote() {
    use hpc_compose::planner::{ExecutionSpec, ServicePlacement};
    use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService};
    use hpc_compose::spec::{ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};

    let make_remote_svc = |name: &str, remote: &str| RuntimeService {
        read_only: false,
        name: name.into(),
        runtime_image: PathBuf::from(format!("/shared/cache/{name}.sqsh")),
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: ImageSource::Remote(remote.into()),
    };

    let plan = RuntimePlan {
        name: "docker-hub-hints".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            make_remote_svc("ubuntu", "docker://ubuntu:24.04"),
            make_remote_svc("mirror", "docker://mirror.docker.io.example/app:1"),
        ],
    };
    let inspection = output::PlanInspection::new(&plan, &std::collections::BTreeSet::new());
    let hints = build_plan_hints(&inspection, &[], "", None);
    assert!(
        hints
            .iter()
            .any(|h| h.message.contains("service 'ubuntu' pulls from Docker Hub")),
        "expected Docker Hub hint for docker://ubuntu:24.04: {hints:?}"
    );
    assert!(
        hints
            .iter()
            .all(|h| !h.message.contains("service 'mirror' pulls from Docker Hub")),
        "unexpected Docker Hub hint for mirror domain: {hints:?}"
    );
}

#[test]
fn config_command_preserves_enroot_temp_dir_in_yaml_and_json_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        format!(
            r#"
name: enroot-temp-demo
services:
  app:
    image: alpine:3.20
    command: [echo, hi]
slurm:
  cache_dir: {}
  enroot_temp_dir: /tmp/${{USER}}-enroot-scratch
"#,
            tmpdir.path().join("cache").display()
        ),
    )
    .expect("write compose");

    let mut resolved_context = context_for(&compose, tmpdir.path());
    resolved_context
        .interpolation_vars
        .insert("USER".into(), "alice".into());
    resolved_context
        .interpolation_var_sources
        .insert("USER".into(), ValueSource::ProcessEnv);

    let (input, plan) = load::LoadRequest::from_context(&resolved_context)
        .resolve()
        .expect("resolve spec");
    let effective =
        load::effective_config_from_spec_and_plan(input.spec, &plan).expect("effective config");
    let secret_values = resolved_context.secret_values();

    let json_rendered = format_config_output(&effective, &secret_values, false, OutputFormat::Json)
        .expect("render config json");
    let json_payload: serde_json::Value =
        serde_json::from_str(&json_rendered).expect("valid config json");
    assert_eq!(
        json_payload["slurm"]["enroot_temp_dir"],
        serde_json::json!("/tmp/alice-enroot-scratch")
    );

    let yaml_rendered = format_config_output(&effective, &secret_values, false, OutputFormat::Text)
        .expect("render config yaml");
    let yaml_payload: serde_norway::Value =
        serde_norway::from_str(&yaml_rendered).expect("valid config yaml");
    assert_eq!(
        yaml_payload["slurm"]["enroot_temp_dir"].as_str(),
        Some("/tmp/alice-enroot-scratch")
    );

    config(
        resolved_context.clone(),
        ConfigCommandOptions {
            format: Some(OutputFormat::Json),
            variables: false,
            show_values: false,
        },
    )
    .expect("config json command");
    config(
        resolved_context,
        ConfigCommandOptions {
            format: Some(OutputFormat::Text),
            variables: false,
            show_values: false,
        },
    )
    .expect("config text command");
}
