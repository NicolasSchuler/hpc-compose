use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use miette::Diagnostic;

use super::write_spec;
use crate::spec::*;

/// The planner is the enforcement chokepoint: a `ComposeSpec` built by any route
/// other than `load` (here, a direct serde deserialize that skips the semantic
/// `validate`) must still be fully validated when it reaches `build_plan`. This
/// pins that a spec `load` would reject is rejected by the planner too, with the
/// same diagnostic.
#[test]
fn build_plan_enforces_full_spec_validation() {
    // Both script and command set: `load` rejects this with CommandAndScriptConflict.
    // serde deserializes it fine, bypassing validation.
    let yaml = r#"
services:
  app:
    image: redis:7
    command: "echo hi"
    script: "echo bye"
"#;
    let spec: ComposeSpec = serde_norway::from_str(yaml).expect("deserialize spec");

    let err = crate::planner::build_plan(Path::new("."), spec)
        .expect_err("planner must reject command + script conflict");
    let rendered = format!("{err:#}");
    assert!(
        rendered.contains("script"),
        "planner should surface the conflict diagnostic, got: {rendered}"
    );
    assert!(
        err.downcast_ref::<SpecError>()
            .is_some_and(|se| matches!(se, SpecError::ScriptCommandConflict { .. })),
        "expected ScriptCommandConflict, got: {rendered}"
    );
}

// --- slurm.time walltime format guarding ---

#[test]
fn slurm_time_accepts_full_sbatch_grammar() {
    // Every documented sbatch --time shape, including edge-of-grammar values.
    for value in [
        "90",         // minutes
        "0",          // zero minutes (Slurm treats --time=0 as unlimited)
        "90:00",      // MM:SS
        "1:00:00",    // HH:MM:SS
        "100:00:00",  // HH unbounded in the leading slot
        "1-00",       // D-HH
        "1-23",       // D-HH at the hour bound
        "1-00:30",    // D-HH:MM
        "1-00:30:00", // D-HH:MM:SS
    ] {
        let config = SlurmConfig {
            time: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        assert!(
            config.validate().is_ok(),
            "time '{value}' should be accepted",
        );
    }
}

#[test]
fn slurm_time_rejects_bare_unit_suffixes_with_actionable_help() {
    for value in ["1h", "30m", "2d", "1hour"] {
        let config = SlurmConfig {
            time: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        let err = config
            .validate()
            .expect_err("bare-unit time must be rejected");
        let se = err
            .downcast_ref::<SpecError>()
            .expect("time rejection should be a SpecError");
        assert!(
            se.code()
                .is_some_and(|c| c.to_string() == "hpc_compose::spec::invalid_slurm_time"),
            "time '{value}' should use the invalid_slurm_time code",
        );
        assert!(
            se.help().is_some_and(|h| h.to_string().contains("1:00:00")),
            "help should show the 1h -> 1:00:00 fix",
        );
    }
}

// --- service volume mount-syntax guarding ---

#[test]
fn service_volumes_are_mount_syntax_validated() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Positive: valid host:container[:ro|rw] forms, including a relative host
    // path (resolved at plan time) and both modes.
    let ok = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    volumes:
      - ./data:/workspace/data
      - /scratch/models:/models:ro
      - /out:/out:rw
"#,
    );
    assert!(ComposeSpec::load(&ok).is_ok(), "valid volumes should load");

    // Negative cases, each with the distinct rejection reason.
    let cases = [
        ("- /only-host", "must use host_path:container_path"),
        (
            "- ./data:relative/container",
            "container path must be absolute",
        ),
        ("- ./data:/mnt:cached", "unsupported mode 'cached'"),
        ("- ':/mnt'", "host path must not be empty"),
    ];
    for (entry, expected) in cases {
        let body = format!("services:\n  app:\n    image: redis:7\n    volumes:\n      {entry}\n");
        let path = write_spec(tmpdir.path(), &body);
        let err = ComposeSpec::load(&path).expect_err("bad volume must be rejected");
        let se = err
            .downcast_ref::<SpecError>()
            .expect("volume rejection should be a SpecError");
        assert!(
            se.code()
                .is_some_and(|c| c.to_string() == "hpc_compose::spec::invalid_mount_syntax"),
            "volume '{entry}' should use the invalid_mount_syntax code",
        );
        assert!(
            se.to_string().contains(expected),
            "volume '{entry}' should mention '{expected}'; got {se}",
        );
    }
}

#[test]
fn service_mount_validation_accepts_edge_whitespace_but_rejects_nul() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let whitespace = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    volumes:
      - " ./data : /workspace/data "
"#,
    );
    let spec = ComposeSpec::load(&whitespace).expect("whitespace mount validates");
    assert_eq!(
        spec.services.get("app").expect("app").volumes,
        vec![" ./data : /workspace/data "]
    );

    let nul = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    volumes:
      - "./data:/workspace/data\0"
"#,
    );
    let err = ComposeSpec::load(&nul).expect_err("nul mount rejected");
    let spec_error = err
        .downcast_ref::<SpecError>()
        .expect("mount rejection should be a SpecError");
    match spec_error {
        SpecError::InvalidMountSyntax {
            field,
            value,
            problem,
        } => {
            assert_eq!(field, "service 'app' volumes[0]");
            assert_eq!(value, "./data:/workspace/data\0");
            assert_eq!(problem, "must not contain null bytes");
            assert_eq!(
                spec_error.to_string(),
                "service 'app' volumes[0] has an invalid mount './data:/workspace/data\0': must not contain null bytes"
            );
        }
        other => panic!("expected invalid mount syntax, got {other:?}"),
    }
}

#[test]
fn prepare_mount_validation_reuses_the_service_mount_contract() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: redis:7\n    prepare:\n      commands: [echo prepare]\n      mounts:\n        - \"./data:/workspace/data\\0\"\n",
    );

    let err = ComposeSpec::load(&path).expect_err("prepare mount NUL rejected");
    let spec_error = err
        .downcast_ref::<SpecError>()
        .expect("prepare mount rejection should be a SpecError");
    match spec_error {
        SpecError::InvalidMountSyntax {
            field,
            value,
            problem,
        } => {
            assert_eq!(field, "service 'app' prepare.mounts[0]");
            assert_eq!(value, "./data:/workspace/data\0");
            assert_eq!(problem, "must not contain null bytes");
        }
        other => panic!("expected invalid prepare mount syntax, got {other:?}"),
    }
}

// --- contradictory gpus + gres guard ---

#[test]
fn gpus_and_gpu_gres_together_are_rejected() {
    let config = SlurmConfig {
        gpus: Some(2),
        gres: Some("gpu:a100:2".to_string()),
        ..SlurmConfig::default()
    };
    let err = config
        .validate()
        .expect_err("gpus + gpu gres is contradictory");
    assert!(
        err.downcast_ref::<SpecError>()
            .is_some_and(|se| matches!(se, SpecError::GpusGresConflict { .. })),
        "expected GpusGresConflict",
    );

    // Per-service scope is guarded too.
    let service = ServiceSlurmConfig {
        gpus: Some(1),
        gres: Some("gpu:1".to_string()),
        ..ServiceSlurmConfig::default()
    };
    let err = service
        .validate("trainer")
        .expect_err("service gpus + gpu gres is contradictory");
    assert!(err.to_string().contains("service 'trainer' slurm"));
}

#[test]
fn gpus_with_non_gpu_gres_is_allowed() {
    // A non-GPU gres (e.g. a licensed feature) does not conflict with gpus.
    let config = SlurmConfig {
        gpus: Some(2),
        gres: Some("bandwidth:lustre:100".to_string()),
        ..SlurmConfig::default()
    };
    assert!(
        config.validate().is_ok(),
        "gpus with a non-gpu gres should be allowed",
    );
}

// --- submit_args / extra_srun_args conflict coverage for audited flags ---

#[test]
fn submit_args_conflict_covers_mem_time_partition_qos_and_short_forms() {
    let cases = [
        SlurmConfig {
            mem: Some("4G".into()),
            submit_args: vec!["--mem=8G".into()],
            ..SlurmConfig::default()
        },
        SlurmConfig {
            time: Some("2:00:00".into()),
            submit_args: vec!["--time=1:00:00".into()],
            ..SlurmConfig::default()
        },
        SlurmConfig {
            partition: Some("cpu".into()),
            submit_args: vec!["--partition=gpu".into()],
            ..SlurmConfig::default()
        },
        SlurmConfig {
            qos: Some("low".into()),
            submit_args: vec!["--qos=high".into()],
            ..SlurmConfig::default()
        },
        SlurmConfig {
            reservation: Some("maint_2026".into()),
            submit_args: vec!["--reservation=debug".into()],
            ..SlurmConfig::default()
        },
        SlurmConfig {
            licenses: Some("ansys:2".into()),
            submit_args: vec!["--licenses=comsol:1".into()],
            ..SlurmConfig::default()
        },
        // Short forms are matched too.
        SlurmConfig {
            time: Some("2:00:00".into()),
            submit_args: vec!["-t 1:00:00".into()],
            ..SlurmConfig::default()
        },
        SlurmConfig {
            partition: Some("cpu".into()),
            submit_args: vec!["-p gpu".into()],
            ..SlurmConfig::default()
        },
        SlurmConfig {
            licenses: Some("ansys:2".into()),
            submit_args: vec!["-L comsol:1".into()],
            ..SlurmConfig::default()
        },
    ];
    for config in cases {
        let raw = config.submit_args[0].clone();
        let err = config
            .validate()
            .expect_err("first-class field plus raw submit arg must conflict");
        assert!(
            err.to_string().contains("cannot be combined with raw"),
            "raw '{raw}' should conflict; got {err}",
        );
    }
}

#[test]
fn service_extra_srun_args_conflict_covers_nodes_ntasks_gres() {
    let cases = [
        ServiceSlurmConfig {
            nodes: Some(1),
            extra_srun_args: vec!["--nodes=2".into()],
            ..ServiceSlurmConfig::default()
        },
        ServiceSlurmConfig {
            ntasks: Some(2),
            extra_srun_args: vec!["--ntasks=4".into()],
            ..ServiceSlurmConfig::default()
        },
        ServiceSlurmConfig {
            gres: Some("gpu:2".into()),
            extra_srun_args: vec!["--gres=gpu:1".into()],
            ..ServiceSlurmConfig::default()
        },
        ServiceSlurmConfig {
            cpus_per_task: Some(2),
            extra_srun_args: vec!["-c 4".into()],
            ..ServiceSlurmConfig::default()
        },
    ];
    for config in cases {
        let raw = config.extra_srun_args[0].clone();
        let err = config
            .validate("worker")
            .expect_err("service first-class field plus raw srun arg must conflict");
        assert!(
            err.to_string().contains("cannot be combined with raw"),
            "raw '{raw}' should conflict; got {err}",
        );
    }
}

#[test]
fn env_file_string_form_merges_into_environment() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("service.env"),
        "# base config\nexport BASE_ONLY=from-base\nSHARED='shared value'\n",
    )
    .expect("env file");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let app = spec.services.get("app").expect("app");
    // env_file is resolved away into `environment` at load time.
    assert!(app.env_file.is_none());
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![
            ("BASE_ONLY".to_string(), "from-base".to_string()),
            ("SHARED".to_string(), "shared value".to_string()),
        ]
    );
}

#[test]
fn env_file_redacts_like_inline_environment_not_in_bulk() {
    // env_file entries become `environment` pairs, so they redact exactly like
    // inline `environment:`: a sensitive-looking key is masked by name while a
    // benign value is shown verbatim. This locks the policy that env_file values
    // are NOT redacted in bulk just because they were externalized.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("service.env"),
        "API_TOKEN=abc12345\nLOG_LEVEL=info\n",
    )
    .expect("env file");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let app = spec.services.get("app").expect("app");
    let merged: BTreeMap<String, String> = app
        .environment
        .to_pairs()
        .expect("env")
        .into_iter()
        .collect();
    // No declared `secrets:` values, so only name-based redaction applies.
    let redacted = crate::redaction::redact_env_map(&merged, &BTreeSet::new(), false);
    assert_eq!(redacted["API_TOKEN"], "<redacted>");
    assert_eq!(redacted["LOG_LEVEL"], "info");
}

#[test]
fn env_file_list_form_later_file_wins() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.env"),
        "BASE_ONLY=from-base\nOVERRIDDEN=from-base\n",
    )
    .expect("base env");
    fs::write(
        tmpdir.path().join("override.env"),
        "OVERRIDDEN=from-override\nOVERRIDE_ONLY=yes\n",
    )
    .expect("override env");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: [base.env, override.env]
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let app = spec.services.get("app").expect("app");
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![
            ("BASE_ONLY".to_string(), "from-base".to_string()),
            ("OVERRIDDEN".to_string(), "from-override".to_string()),
            ("OVERRIDE_ONLY".to_string(), "yes".to_string()),
        ]
    );
}

#[test]
fn env_file_inline_environment_overrides_env_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("service.env"),
        "OVERRIDDEN=from-env-file\nENV_FILE_ONLY=kept\n",
    )
    .expect("env file");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
    environment:
      OVERRIDDEN: from-inline
      INLINE_ONLY: yes
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let app = spec.services.get("app").expect("app");
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![
            ("ENV_FILE_ONLY".to_string(), "kept".to_string()),
            ("INLINE_ONLY".to_string(), "yes".to_string()),
            ("OVERRIDDEN".to_string(), "from-inline".to_string()),
        ]
    );
}

#[test]
fn env_file_values_are_literal_not_interpolated() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // The dollar-sign expression must survive verbatim; if env_file contents
    // were interpolated, `${BAR}` (BAR is unset) would either error or expand.
    fs::write(tmpdir.path().join("service.env"), "FOO=${BAR}\n").expect("env file");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let app = spec.services.get("app").expect("app");
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![("FOO".to_string(), "${BAR}".to_string())]
    );
}

#[test]
fn env_file_path_is_interpolated_but_contents_are_not() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let config_dir = tmpdir.path().join("config");
    fs::create_dir(&config_dir).expect("config dir");
    fs::write(config_dir.join("prod.env"), "STAGE_VALUE=${NOT_EXPANDED}\n").expect("stage env");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: config/${STAGE}.env
"#,
    );
    // Provide STAGE explicitly (no process-env or .env dependency).
    let vars = BTreeMap::from([("STAGE".to_string(), "prod".to_string())]);
    let spec = ComposeSpec::load_with_interpolation_vars(&path, &vars).expect("load");
    let app = spec.services.get("app").expect("app");
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![("STAGE_VALUE".to_string(), "${NOT_EXPANDED}".to_string())]
    );
}

#[test]
fn env_file_missing_file_reports_spec_error_with_submit_host_help() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: does-not-exist.env
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("missing env_file");
    assert!(
        err.downcast_ref::<SpecError>()
            .is_some_and(|se| matches!(se, SpecError::EnvFileNotFound { .. })),
        "{err:#}"
    );
    assert!(err.to_string().contains("does-not-exist.env"), "{err}");
    let help = err
        .downcast_ref::<SpecError>()
        .and_then(Diagnostic::help)
        .map(|h| h.to_string())
        .unwrap_or_default();
    assert!(help.contains("submit host"), "help was: {help}");
}

#[test]
fn env_file_malformed_line_reports_spec_error_with_help() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(tmpdir.path().join("service.env"), "BROKEN\n").expect("env file");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("malformed env_file");
    assert!(
        err.downcast_ref::<SpecError>()
            .is_some_and(|se| matches!(se, SpecError::EnvFileMalformedLine { line: 1, .. })),
        "{err:#}"
    );
    assert!(err.to_string().contains("line 1"), "{err}");
    let help = err
        .downcast_ref::<SpecError>()
        .and_then(Diagnostic::help)
        .map(|h| h.to_string())
        .unwrap_or_default();
    assert!(help.contains("KEY=VALUE"), "help was: {help}");
}

#[test]
fn env_file_malformed_line_preserves_exact_reason_framing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let env_path = tmpdir.path().join("service.env");
    let spec_path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
"#,
    );

    for (contents, line, reason) in [
        (
            "GOOD=1\n# comment\nBROKEN\n",
            3,
            "must use KEY=VALUE syntax",
        ),
        ("GOOD=1\n\n = value\n", 3, "has an empty variable name"),
    ] {
        fs::write(&env_path, contents).expect("env file");
        let err = ComposeSpec::load(&spec_path).expect_err("malformed env_file");
        let spec_error = err
            .downcast_ref::<SpecError>()
            .expect("env_file rejection should be a SpecError");
        match spec_error {
            SpecError::EnvFileMalformedLine {
                service,
                path,
                line: actual_line,
                reason: actual_reason,
            } => {
                assert_eq!(service, "app");
                assert_eq!(path, &env_path);
                assert_eq!(*actual_line, line);
                assert_eq!(actual_reason, reason);
                assert_eq!(
                    spec_error.to_string(),
                    format!(
                        "service 'app' env_file '{}' line {line}: {reason}",
                        env_path.display()
                    )
                );
            }
            other => panic!("expected malformed env_file, got {other:?}"),
        }
    }
}

#[test]
fn env_file_paths_resolve_relative_to_compose_directory() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project_dir = tmpdir.path().join("project");
    fs::create_dir(&project_dir).expect("project dir");
    fs::write(project_dir.join("service.env"), "FROM_PROJECT=yes\n").expect("env file");
    let path = write_spec(
        &project_dir,
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
"#,
    );
    // Load by absolute path; the env_file resolves next to the compose file,
    // not next to the process working directory.
    let spec = ComposeSpec::load(&path).expect("load");
    let app = spec.services.get("app").expect("app");
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![("FROM_PROJECT".to_string(), "yes".to_string())]
    );
}

#[test]
fn env_file_rejects_unsafe_variable_names_same_as_inline() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // A leading digit is rejected by validate_safe_env_name; this only fires if
    // env_file entries are merged BEFORE name validation runs.
    fs::write(tmpdir.path().join("service.env"), "1BAD=x\n").expect("env file");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: alpine:latest
    env_file: service.env
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("unsafe env name");
    assert!(
        err.to_string()
            .contains("is not a safe environment variable name"),
        "{err}"
    );
}

#[test]
fn readiness_rejects_unknown_fields_and_non_operational_values() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "unknown field",
            "type: log\n      pattern: ready\n      timeout_second: 5",
            "unknown field `timeout_second`",
        ),
        (
            "empty log pattern",
            "type: log\n      pattern: '   '",
            "readiness.pattern must not be empty",
        ),
        (
            "zero tcp port",
            "type: tcp\n      port: 0",
            "readiness.port must be at least 1",
        ),
        (
            "zero timeout",
            "type: http\n      url: http://127.0.0.1\n      timeout: 0",
            "readiness.timeout must be at least 1",
        ),
        (
            "invalid HTTP status",
            "type: http\n      url: http://127.0.0.1\n      status_code: 700",
            "readiness.status_code must be between 100 and 599",
        ),
    ];

    for (label, readiness, expected) in cases {
        let path = write_spec(
            tmpdir.path(),
            &format!("services:\n  app:\n    image: redis:7\n    readiness:\n      {readiness}\n"),
        );
        let err = ComposeSpec::load(&path).expect_err(label);
        assert!(
            format!("{err:#}").contains(expected),
            "{label} should mention {expected}; got {err:#}"
        );
    }
}

#[test]
fn secret_names_must_be_interpolation_variable_names() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
secrets:
  bad-name:
    env: TOKEN
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("invalid secret name");
    assert!(
        err.to_string()
            .contains("is not a safe environment variable name"),
        "{err:#}"
    );
}

#[test]
fn empty_slurm_time_and_incompatible_resource_forms_are_rejected() {
    let empty_time = SlurmConfig {
        time: Some("   ".into()),
        ..SlurmConfig::default()
    };
    assert!(
        empty_time
            .validate()
            .expect_err("empty time")
            .to_string()
            .contains("slurm.time must not be empty")
    );

    for config in [
        SlurmConfig {
            cpus_per_task: Some(4),
            cpus_per_gpu: Some(2),
            ..SlurmConfig::default()
        },
        SlurmConfig {
            mem: Some("16G".into()),
            mem_per_gpu: Some("8G".into()),
            ..SlurmConfig::default()
        },
    ] {
        assert!(config.validate().is_err());
    }

    let service = ServiceSlurmConfig {
        cpus_per_task: Some(4),
        cpus_per_gpu: Some(2),
        ..ServiceSlurmConfig::default()
    };
    assert!(service.validate("app").is_err());
}

#[test]
fn planner_owned_raw_flags_are_rejected_even_without_typed_values() {
    for raw in ["--nodes=2", "-N2", "-n4"] {
        let config = SlurmConfig {
            submit_args: vec![raw.into()],
            ..SlurmConfig::default()
        };
        let err = config.validate().expect_err("planner-owned submit flag");
        assert!(err.to_string().contains("planner-owned"), "{raw}: {err:#}");
    }

    for raw in ["--ntasks=4", "-n4", "-G2"] {
        let config = ServiceSlurmConfig {
            extra_srun_args: vec![raw.into()],
            ..ServiceSlurmConfig::default()
        };
        let err = config.validate("app").expect_err("planner-owned srun flag");
        assert!(err.to_string().contains("planner-owned"), "{raw}: {err:#}");
    }
}

#[test]
fn raw_submit_options_find_later_flags_and_short_aliases() {
    for (raw, replacement) in [
        ("--comment=study --nodes=2", "slurm.nodes"),
        ("--nice=5 --mem 8G", "slurm.mem"),
        ("--site-feature enabled -N2", "slurm.nodes"),
        ("--comment=study -vN2", "slurm.nodes"),
        ("--comment=study -dafterok:123", "slurm.dependency"),
        ("--comment=study -m block", "slurm.distribution"),
        ("--cpu_bind=cores", "slurm.cpu_bind"),
        ("--mem_bind=local", "slurm.mem_bind"),
        ("\"--nodes=2\"", "slurm.nodes"),
        ("--job-name=other", "slurm.job_name"),
    ] {
        let error = SlurmConfig {
            submit_args: vec!["--comment=first".into(), raw.into()],
            ..SlurmConfig::default()
        }
        .validate()
        .expect_err("planner-owned option after another option");
        let spec_error = error.downcast_ref::<SpecError>().expect("structured error");
        assert!(
            matches!(spec_error, SpecError::InvalidRawSlurmOption { field, .. } if field == "slurm.submit_args[1]"),
            "{error:#}"
        );
        let help = spec_error.help().expect("replacement").to_string();
        assert!(help.contains(replacement), "{raw}: {help}");
        assert!(
            error.to_string().contains("planner-owned"),
            "{raw}: {error:#}"
        );
    }
}

#[test]
fn raw_submit_lexer_respects_slurm_quotes_escapes_and_comments() {
    for raw in [
        r#"--comment="study --nodes=2 # within quotes" --wckey project"#,
        r#"--comment '--nodes=2'"#,
        r#"--comment="literal \"--nodes=2\"""#,
        r#"--comment=study\ with\ spaces\#literal # --nodes=2"#,
        r#"--comment=study# --nodes=2"#,
        r#"--comment=study # --nodes=2 and an unmatched ' in a comment"#,
    ] {
        let config = SlurmConfig {
            submit_args: vec![raw.into()],
            ..SlurmConfig::default()
        };
        config
            .validate()
            .unwrap_or_else(|error| panic!("{raw}: {error:#}"));
        assert!(!raw_options_are_opaque(&config.submit_args, &[]), "{raw}");
    }

    // sbatch concatenates the directive tokens before parsing its options.
    let config = SlurmConfig {
        submit_args: vec!["--comment".into(), "'--nodes=2'".into()],
        ..SlurmConfig::default()
    };
    config
        .validate()
        .expect("option value on a later directive line");
    assert!(!raw_options_are_opaque(&config.submit_args, &[]));
}

#[test]
fn raw_submit_lexer_rejects_malformed_directives_at_the_entry() {
    for (raw, message) in [
        ("--comment='unfinished", "unclosed quote"),
        ("--comment=unfinished\\", "dangling backslash"),
        ("--comment", "missing its value"),
        ("\"\" --nodes=2", "empty raw Slurm argument"),
        ("--", "option terminator"),
        ("hetjob --nodes=2", "expected a Slurm option"),
        ("--exclusive /bin/true", "standalone value"),
        // Regression: comment-only entries rendered as inert '#SBATCH #...' lines.
        ("# --nodes=2", "contains no Slurm option"),
        ("#SBATCH --exclusive", "contains no Slurm option"),
        ("   ", "contains no Slurm option"),
    ] {
        let error = SlurmConfig {
            submit_args: vec![raw.into()],
            ..SlurmConfig::default()
        }
        .validate()
        .expect_err("malformed directive");
        assert!(
            error.to_string().contains("slurm.submit_args[0]"),
            "{raw}: {error:#}"
        );
        assert!(error.to_string().contains(message), "{raw}: {error:#}");
    }
}

#[test]
fn raw_options_reject_abbreviated_long_option_names() {
    // Regression: getopt_long accepts unique prefixes, so '--exclus' or
    // '--het-g' bypassed the full-spelling guards for planner-owned options.
    for (raw, message) in [
        ("--part=gpu", "abbreviates --partition"),
        ("--sig=B:USR1@60", "abbreviates --signal"),
        ("--exclu", "abbreviates --exclude or --exclusive"),
    ] {
        let error = SlurmConfig {
            submit_args: vec![raw.into()],
            ..SlurmConfig::default()
        }
        .validate()
        .expect_err("abbreviated sbatch option");
        assert!(error.to_string().contains(message), "{raw}: {error:#}");
    }
    for (raw, message) in [
        ("--exclus", "abbreviates --exclusive"),
        ("--het-g=1", "abbreviates --het-group"),
        ("--cpus-per-t=99", "abbreviates --cpus-per-task"),
        ("--container-remap", "abbreviates --container-remap-root"),
    ] {
        let error = ServiceSlurmConfig {
            extra_srun_args: vec![raw.into()],
            ..ServiceSlurmConfig::default()
        }
        .validate("worker")
        .expect_err("abbreviated srun option");
        assert!(error.to_string().contains(message), "{raw}: {error:#}");
    }
    // Full names and unknown site options keep their previous behaviour.
    ServiceSlurmConfig {
        extra_srun_args: vec!["--site-feature=on".into(), "--kill-on-bad-exit=1".into()],
        ..ServiceSlurmConfig::default()
    }
    .validate("worker")
    .expect("full and unknown option names");
}

#[test]
fn service_extra_srun_args_reject_dependency_options() {
    // Regression: srun ignores --dependency inside an allocation, so a user
    // expecting it to order services got no ordering and no diagnostic.
    for args in [vec!["--dependency=afterok:123"], vec!["-d", "afterok:456"]] {
        let error = ServiceSlurmConfig {
            extra_srun_args: args.iter().map(|arg| (*arg).into()).collect(),
            ..ServiceSlurmConfig::default()
        }
        .validate("worker")
        .expect_err("srun dependency");
        assert!(
            error
                .to_string()
                .contains("has no effect on a job step inside an allocation"),
            "{args:?}: {error:#}"
        );
    }
}

#[test]
fn raw_srun_options_preserve_literal_values_and_separate_argument_pairs() {
    for args in [
        vec!["--comment", "--nodes=2", "--wckey", "project with spaces"],
        vec!["--comment=literal --nodes=2"],
        vec!["--comment=unclosed ' quote is literal"],
        vec!["--network", "site-value --nodes=2"],
        vec!["--network=site-value --nodes=2"],
        vec!["--site-feature", "site value"],
    ] {
        let config = ServiceSlurmConfig {
            extra_srun_args: args.iter().map(|arg| (*arg).into()).collect(),
            ..ServiceSlurmConfig::default()
        };
        config
            .validate("worker")
            .unwrap_or_else(|error| panic!("{args:?}: {error:#}"));
    }
    for args in [
        vec!["--comment", "--nodes=2"],
        vec!["--comment=literal --nodes=2"],
    ] {
        let args = args.into_iter().map(String::from).collect::<Vec<_>>();
        assert!(!raw_options_are_opaque(&[], &args));
    }
    let config = ServiceSlurmConfig {
        extra_srun_args: vec!["--network site-value".into()],
        ..ServiceSlurmConfig::default()
    };
    let error = config
        .validate("worker")
        .expect_err("not a shell command string");
    assert!(
        error.to_string().contains("literal Slurm option name"),
        "{error:#}"
    );
}

#[test]
fn raw_option_values_follow_srun_and_sbatch_arity() {
    for args in [
        vec!["--wait", "60"],
        vec!["-W", "60"],
        vec!["-W60"],
        vec!["-b", "now+60"],
        vec!["--label", "--wait", "60"],
        vec!["--immediate=60", "--kill-on-bad-exit=1"],
        vec!["-I60", "-K1", "-koff"],
        vec!["--site-feature", "site value"],
    ] {
        let config = ServiceSlurmConfig {
            extra_srun_args: args.iter().map(|value| (*value).into()).collect(),
            ..ServiceSlurmConfig::default()
        };
        config
            .validate("worker")
            .unwrap_or_else(|error| panic!("{args:?}: {error:#}"));
        assert!(
            raw_options_are_opaque(&[], &config.extra_srun_args),
            "{args:?}"
        );
    }
    for raw in [
        "--wait",
        "-W",
        "--wait --comment=study",
        "-W --comment=study",
    ] {
        SlurmConfig {
            submit_args: vec![raw.into()],
            ..SlurmConfig::default()
        }
        .validate()
        .unwrap_or_else(|error| panic!("{raw}: {error:#}"));
    }
    for raw in ["--wait 60", "-W 60"] {
        let error = SlurmConfig {
            submit_args: vec![raw.into()],
            ..SlurmConfig::default()
        }
        .validate()
        .expect_err("sbatch wait has no following value");
        assert!(error.to_string().contains("standalone value"), "{error:#}");
    }
    for flag in ["--wait", "-W"] {
        let error = ServiceSlurmConfig {
            extra_srun_args: vec![flag.into()],
            ..ServiceSlurmConfig::default()
        }
        .validate("worker")
        .expect_err("srun wait requires a value");
        assert!(error.to_string().contains("missing its value"), "{error:#}");
    }
}

#[test]
fn raw_flag_only_and_optional_options_do_not_swallow_service_commands() {
    for flag in [
        "--label",
        "-l",
        "--unbuffered",
        "-u",
        "--disable-status",
        "-X",
        "--wait-for-children",
        "--immediate",
        "-I",
        "--kill-on-bad-exit",
        "-K",
        "--no-kill",
        "-k",
        "--bcast",
        "--x11",
    ] {
        let config = ServiceSlurmConfig {
            extra_srun_args: vec![flag.into(), "/bin/false".into()],
            ..ServiceSlurmConfig::default()
        };
        let error = config
            .validate("worker")
            .expect_err("command cannot become a flag's value");
        assert!(
            error.to_string().contains("extra_srun_args[1]"),
            "{flag}: {error:#}"
        );
        assert!(
            error.to_string().contains("standalone value"),
            "{flag}: {error:#}"
        );
    }
}

#[test]
fn raw_srun_options_reject_resource_and_managed_launcher_overrides() {
    for flag in [
        "--nodes=2",
        "-vN2",
        "-mblock",
        "--cpu_bind=cores",
        "--mem_bind=local",
        "--async",
        "--exclusive",
        "--multi-prog",
        "--mpi=list",
        "--external-launcher",
        "--no-allocate",
        "-Z",
        "--jobid=123",
        "--het-group=1",
        "--job-name=other",
        "-Jother",
        "--nodelist=node2",
        "-wnode2",
        "--exclude=node1",
        "--container-image=other.sqsh",
        "--container-mounts=/data:/data",
        "--container-env=NONE",
        "--container-entrypoint",
        "--no-container-entrypoint",
        "--export=NONE",
        "--output=/tmp/other",
        "--error=/tmp/other",
        "--chdir=/tmp",
        "--task-prolog=/tmp/hook",
        "--pty",
        "--test-only",
        "--help",
        "--",
        "/bin/true",
    ] {
        let error = ServiceSlurmConfig {
            extra_srun_args: vec!["--comment=first".into(), flag.into()],
            ..ServiceSlurmConfig::default()
        }
        .validate("worker")
        .expect_err("managed launcher override");
        let spec_error = error.downcast_ref::<SpecError>().expect("structured error");
        assert!(
            matches!(spec_error, SpecError::InvalidRawSlurmOption { field, .. } if field == "services.worker.slurm.extra_srun_args[1]"),
            "{flag}: {error:#}"
        );
        assert!(
            spec_error.help().is_some(),
            "{flag}: missing supported replacement"
        );
    }
}

#[test]
fn raw_option_uncertainty_preserves_site_options_and_excludes_metadata() {
    for raw in [
        "--nice=5",
        "--exclusive",
        "--mem-per-cpu=2G",
        "--site-feature value",
    ] {
        let config = SlurmConfig {
            submit_args: vec![raw.into()],
            ..SlurmConfig::default()
        };
        config.validate().expect("unmodelled site option");
        assert!(raw_options_are_opaque(&config.submit_args, &[]), "{raw}");
    }
    for raw in ["--mpi=none", "--network=site", "--site-feature=value"] {
        let config = ServiceSlurmConfig {
            extra_srun_args: vec![raw.into()],
            ..ServiceSlurmConfig::default()
        };
        config.validate("worker").expect("unmodelled srun option");
        assert!(
            raw_options_are_opaque(&[], &config.extra_srun_args),
            "{raw}"
        );
    }
    assert!(!raw_options_are_opaque(&[], &[]));
    assert!(!raw_options_are_opaque(
        &[],
        &["--exact".into(), "--overlap".into()]
    ));
    assert!(!raw_options_are_opaque(
        &["--comment=run --wckey=project --mail-type=END --mail-user=ops@example.com".into()],
        &[]
    ));
}

#[test]
fn raw_option_inspection_has_bounded_input_sizes() {
    let error = SlurmConfig {
        submit_args: vec![format!("--comment={}", "a".repeat(65_536))],
        ..SlurmConfig::default()
    }
    .validate()
    .expect_err("bounded directive bytes");
    assert!(error.to_string().contains("inspection limit"), "{error:#}");
    let error = SlurmConfig {
        submit_args: vec!["--nice=5 ".repeat(4097)],
        ..SlurmConfig::default()
    }
    .validate()
    .expect_err("bounded directive tokens");
    assert!(error.to_string().contains("too many"), "{error:#}");
    let error = ServiceSlurmConfig {
        extra_srun_args: vec!["--nice=5".into(); 4097],
        ..ServiceSlurmConfig::default()
    }
    .validate("worker")
    .expect_err("bounded argv entries");
    assert!(
        error.to_string().contains("extra_srun_args[4096]"),
        "{error:#}"
    );
}

#[test]
fn strict_env_follows_typed_interpolation_and_resolved_extends() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let literal = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    command: 'echo ${SHELL_DEFAULT:-literal}'
"#,
    );
    assert!(
        missing_defaulted_variables(&literal, &BTreeMap::new())
            .expect("literal shell command")
            .is_empty(),
        "shell-form commands are intentionally not interpolated"
    );

    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  app:
    image: "${BASE_IMAGE:-redis:7}"
"#,
    )
    .expect("base");
    let child = write_spec(
        tmpdir.path(),
        r#"
extends: base.yaml
services:
  app:
    command: ["redis-server"]
"#,
    );
    assert_eq!(
        missing_defaulted_variables(&child, &BTreeMap::new()).expect("extended defaults"),
        BTreeSet::from(["BASE_IMAGE".to_string()])
    );
}
