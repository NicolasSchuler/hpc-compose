use std::collections::{BTreeMap, BTreeSet};

use miette::Diagnostic;
use proptest::prelude::*;
use proptest::string::string_regex;

use super::write_spec;
use crate::spec::*;

fn prop_config() -> ProptestConfig {
    ProptestConfig {
        cases: 64,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

fn key_strategy() -> impl Strategy<Value = String> {
    string_regex("[A-Za-z_][A-Za-z0-9_-]{0,15}").expect("key regex")
}

fn value_strategy() -> impl Strategy<Value = String> {
    string_regex("[A-Za-z0-9_./:-]{0,12}").expect("value regex")
}

#[test]
fn slurm_config_rejects_newlines_in_sbatch_fields() {
    let config = SlurmConfig {
        job_name: Some("valid-name".to_string()),
        ..SlurmConfig::default()
    };
    assert!(config.validate().is_ok());

    let config = SlurmConfig {
        job_name: Some("bad\nname".to_string()),
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("newline in job_name");
    assert!(err.to_string().contains("slurm.job_name"));

    let config = SlurmConfig {
        partition: Some("bad\0partition".to_string()),
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("null in partition");
    assert!(err.to_string().contains("slurm.partition"));

    let config = SlurmConfig {
        output: Some("bad\rpath".to_string()),
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("line break in output");
    assert!(err.to_string().contains("slurm.output"));

    let config = SlurmConfig {
        reservation: Some("bad\nreservation".to_string()),
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("newline in reservation");
    assert!(err.to_string().contains("slurm.reservation"));

    let config = SlurmConfig {
        licenses: Some("bad\0licenses".to_string()),
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("null in licenses");
    assert!(err.to_string().contains("slurm.licenses"));

    let config = SlurmConfig {
        submit_args: vec!["--comment=ok".to_string(), "--comment=bad\narg".to_string()],
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("line break in submit arg");
    assert!(err.to_string().contains("slurm.submit_args[1]"));
}

#[test]
fn slurm_config_accepts_reservation_and_licenses_pass_through() {
    let config = SlurmConfig {
        reservation: Some("maint_2026".to_string()),
        licenses: Some("ansys:2,comsol:1".to_string()),
        ..SlurmConfig::default()
    };
    assert!(
        config.validate().is_ok(),
        "comma/colon license grammar and a plain reservation name should pass transport-safety validation"
    );
}

#[test]
fn cleanup_runtime_cache_policy_parses_and_defaults_to_never() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let default_path = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: app:latest\n    command: run\n",
    );
    let spec = ComposeSpec::load(&default_path).expect("load default");
    assert_eq!(
        spec.slurm.cleanup.runtime_cache,
        RuntimeCacheCleanupPolicy::Never
    );

    let path = write_spec(
        tmpdir.path(),
        "slurm:\n  cleanup:\n    runtime_cache: on_success\nservices:\n  app:\n    image: app:latest\n    command: run\n",
    );
    let spec = ComposeSpec::load(&path).expect("load on_success");
    assert_eq!(
        spec.slurm.cleanup.runtime_cache,
        RuntimeCacheCleanupPolicy::OnSuccess
    );

    let bad = write_spec(
        tmpdir.path(),
        "slurm:\n  cleanup:\n    bogus: true\nservices:\n  app:\n    image: app:latest\n    command: run\n",
    );
    assert!(
        ComposeSpec::load(&bad).is_err(),
        "unknown key under slurm.cleanup must be rejected"
    );
}

#[test]
fn slurm_config_validates_output_error_log_patterns() {
    // Valid relative and absolute patterns with specifiers are accepted.
    for value in ["logs/%x-%j.out", "/shared/logs/%x-%j.out", "%j.out"] {
        let config = SlurmConfig {
            output: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        assert!(
            config.validate().is_ok(),
            "expected '{value}' to be accepted"
        );
    }

    // Literal `..` traversal is rejected before or after Slurm specifiers.
    for value in ["../escape/%j.out", "%j/../../escape.out"] {
        let config = SlurmConfig {
            output: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        let err = config.validate().expect_err("traversal in output");
        assert!(err.to_string().contains("path traversal"));
    }

    // Empty error pattern is rejected.
    let config = SlurmConfig {
        error: Some("   ".to_string()),
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("empty error");
    assert!(err.to_string().contains("slurm.error"));
}

#[test]
fn slurm_resource_counts_must_be_positive() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (name, body, needle) in [
        (
            "top-level-cpus-per-task",
            r#"
slurm:
  cpus_per_task: 0
services:
  app:
    image: redis:7
"#,
            "slurm.cpus_per_task",
        ),
        (
            "top-level-gpus",
            r#"
slurm:
  gpus: 0
services:
  app:
    image: redis:7
"#,
            "slurm.gpus",
        ),
        (
            "service-cpus-per-task",
            r#"
services:
  app:
    image: redis:7
    slurm:
      cpus_per_task: 0
"#,
            "service 'app' slurm.cpus_per_task",
        ),
        (
            "service-gpus",
            r#"
services:
  app:
    image: redis:7
    slurm:
      gpus: 0
"#,
            "service 'app' slurm.gpus",
        ),
    ] {
        let path = write_spec(tmpdir.path(), body);
        let err = ComposeSpec::load(&path).unwrap_err();
        assert!(
            err.to_string().contains(needle),
            "{name}: expected error containing '{needle}', got {err}"
        );
    }
}

#[test]
fn slurm_binding_fields_reject_raw_flag_conflicts() {
    let config = SlurmConfig {
        gpus_per_node: Some(4),
        submit_args: vec!["--gpus-per-node=8".into()],
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("top-level conflict");
    assert!(err.to_string().contains("gpus_per_node"));

    let service = ServiceSlurmConfig {
        gpu_bind: Some("closest".into()),
        extra_srun_args: vec!["--gpu-bind=none".into()],
        ..ServiceSlurmConfig::default()
    };
    let err = service.validate("trainer").expect_err("service conflict");
    assert!(err.to_string().contains("gpu_bind"));

    let config = SlurmConfig {
        array: Some("0-3".into()),
        submit_args: vec!["--array=0-9".into()],
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("array conflict");
    assert!(err.to_string().contains("array"));

    let config = SlurmConfig {
        dependency: Some(JobDependencySpec {
            id: Some("12345".into()),
            condition: None,
            singleton: false,
        }),
        submit_args: vec!["--dependency=afterok:999".into()],
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("dependency conflict");
    assert!(err.to_string().contains("dependency"));
}

#[test]
fn slurm_array_spec_validation_accepts_supported_forms() {
    for array in ["0", "1-10", "1-10:2", "0,3,8-12", "0-99%10"] {
        let config = SlurmConfig {
            array: Some(array.to_string()),
            ..SlurmConfig::default()
        };
        config
            .validate()
            .unwrap_or_else(|err| panic!("{array} should validate: {err:#}"));
    }
}

#[test]
fn slurm_array_spec_validation_rejects_malformed_forms() {
    for array in [
        "", "1 2", "1\0", "1-", "-1", "1-10:0", "0-9%0", "9-1", "1,,2",
    ] {
        let config = SlurmConfig {
            array: Some(array.to_string()),
            ..SlurmConfig::default()
        };
        assert!(
            config.validate().is_err(),
            "{array:?} should fail validation"
        );
    }
}

#[test]
fn slurm_dependency_parses_shorthand_mapping_and_singleton() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let shorthand = write_spec(
        tmpdir.path(),
        r#"
slurm:
  dependency: "12345"
services:
  app:
    image: alpine
"#,
    );
    let spec = ComposeSpec::load(&shorthand).expect("shorthand");
    assert_eq!(
        spec.slurm.dependency_cli_value().as_deref(),
        Some("afterok:12345")
    );

    let prefixed = write_spec(
        tmpdir.path(),
        r#"
slurm:
  dependency: "afterany:12345"
services:
  app:
    image: alpine
"#,
    );
    let spec = ComposeSpec::load(&prefixed).expect("prefixed shorthand");
    assert_eq!(
        spec.slurm.dependency_cli_value().as_deref(),
        Some("afterany:12345")
    );

    let mapping = write_spec(
        tmpdir.path(),
        r#"
slurm:
  dependency:
    id: "12345_7"
    condition: afterok
    singleton: true
services:
  app:
    image: alpine
"#,
    );
    let spec = ComposeSpec::load(&mapping).expect("mapping");
    assert_eq!(
        spec.slurm.dependency_cli_value().as_deref(),
        Some("afterok:12345_7,singleton")
    );
}

#[test]
fn slurm_dependency_rejects_bad_conditions_and_job_ids() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bad_condition = write_spec(
        tmpdir.path(),
        r#"
slurm:
  dependency:
    id: "12345"
    condition: after
services:
  app:
    image: alpine
"#,
    );
    assert!(ComposeSpec::load(&bad_condition).is_err());

    let bad_id = write_spec(
        tmpdir.path(),
        r#"
slurm:
  dependency:
    id: "abc"
services:
  app:
    image: alpine
"#,
    );
    let err = ComposeSpec::load(&bad_id).expect_err("bad id");
    assert!(err.to_string().contains("slurm.dependency"));
}

#[test]
fn slurm_time_limit_accepts_valid_forms() {
    assert_eq!(parse_slurm_time_limit("30").expect("MM"), 30 * 60);
    assert_eq!(parse_slurm_time_limit("01:30").expect("MM:SS"), 90);
    assert_eq!(parse_slurm_time_limit("01:30:00").expect("HH:MM:SS"), 5_400);
    assert_eq!(
        parse_slurm_time_limit("2-00:00:00").expect("D-HH:MM:SS"),
        2 * 86_400
    );
    assert_eq!(
        parse_slurm_time_limit("1-12").expect("D-HH"),
        86_400 + 12 * 3_600
    );
    // Explicit 0-day prefix still uses D-HH / D-HH:MM (hours, not minutes).
    assert_eq!(parse_slurm_time_limit("0-12").expect("0-HH"), 12 * 3_600);
    assert_eq!(
        parse_slurm_time_limit("0-12:30").expect("0-HH:MM"),
        12 * 3_600 + 30 * 60
    );
    assert_eq!(
        parse_slurm_time_limit("0-12:30:15").expect("0-HH:MM:SS"),
        12 * 3_600 + 30 * 60 + 15
    );
    // Leading field is unbounded: large minutes (MM) and large hours (HH:MM:SS).
    assert_eq!(parse_slurm_time_limit("90").expect("MM > 59"), 90 * 60);
    assert_eq!(
        parse_slurm_time_limit("100:00:00").expect("HH > 23"),
        100 * 3_600
    );
}

#[test]
fn slurm_time_limit_rejects_out_of_range_components() {
    // Seconds out of range in MM:SS.
    let err = parse_slurm_time_limit("00:90").expect_err("00:90");
    assert!(err.to_string().contains("0-59"), "unexpected error: {err}");
    // Minutes out of range in HH:MM:SS.
    let err = parse_slurm_time_limit("1:90:00").expect_err("1:90:00");
    assert!(err.to_string().contains("0-59"), "unexpected error: {err}");
    // Seconds out of range in HH:MM:SS.
    assert!(parse_slurm_time_limit("01:00:60").is_err());
    // Hours out of range once a day prefix carries the magnitude.
    assert!(parse_slurm_time_limit("1-24:00:00").is_err());
    assert!(parse_slurm_time_limit("1-24").is_err());
}

proptest! {
    #![proptest_config(prop_config())]

    #[test]
    fn property_rejects_unsupported_root_keys(
        key in key_strategy().prop_filter("unsupported root key", |key| {
            !matches!(
                key.as_str(),
                "environment" | "extends" | "name" | "modules" | "runtime" | "secrets" | "services" | "slurm" | "spack" | "version"
            )
        })
    ) {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = write_spec(
            tmpdir.path(),
            &format!(
                "services:\n  app:\n    image: redis:7\n{key}: true\n"
            ),
        );
        let err = ComposeSpec::load(&path).expect_err("unsupported root key");
        let needle = format!("unsupported key '{key}'");
        prop_assert!(err.to_string().contains(&needle));
    }

    #[test]
    fn property_rejects_unsupported_service_keys(
        key in key_strategy().prop_filter("unsupported service key", |key| {
            !matches!(
                key.as_str(),
                "extends"
                    | "image"
                    | "command"
                    | "entrypoint"
                    | "wrap"
                    | "script"
                    | "env_file"
                    | "environment"
                    | "modules"
                    | "spack"
                    | "volumes"
                    | "working_dir"
                    | "depends_on"
                    | "readiness"
                    | "assert"
                    | "prepare"
                    | "read_only"
                    | "slurm"
            )
        })
    ) {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = write_spec(
            tmpdir.path(),
            &format!(
                "services:\n  app:\n    image: redis:7\n    {key}: true\n"
            ),
        );
        let err = ComposeSpec::load(&path).expect_err("unsupported service key");
        let needle = format!("unsupported key '{key}'");
        prop_assert!(err.to_string().contains(&needle));
    }

    #[test]
    fn property_accepts_minimal_valid_specs_with_allowed_keys_only(
        name in prop::option::of(string_regex("[a-z][a-z0-9_-]{0,8}").expect("name regex")),
        version in prop::option::of(Just("2".to_string())),
        working_dir in prop::option::of(string_regex("/[A-Za-z0-9_/-]{1,12}").expect("dir regex")),
        command in prop::option::of(value_strategy()),
    ) {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut body = String::new();
        if let Some(name) = name {
            body.push_str(&format!("name: {name}\n"));
        }
        if let Some(version) = version {
            body.push_str(&format!("version: \"{version}\"\n"));
        }
        body.push_str("services:\n  app:\n    image: redis:7\n");
        if let Some(command) = command {
            body.push_str(&format!("    command: \"echo {command}\"\n"));
        }
        if let Some(working_dir) = working_dir {
            body.push_str(&format!("    working_dir: {working_dir}\n"));
        }
        let path = write_spec(tmpdir.path(), &body);
        prop_assert!(ComposeSpec::load(&path).is_ok());
    }

    #[test]
    fn property_nested_defaults_resolve_expected_value(
        a in prop::option::of(value_strategy()),
        b in prop::option::of(value_strategy()),
    ) {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = write_spec(
            tmpdir.path(),
            r#"
services:
  app:
    image: redis:7
    environment:
      KEEP: "${A:-${B:-fallback}}"
"#,
        );
        let mut vars = BTreeMap::new();
        if let Some(a) = a.clone() {
            vars.insert("A".to_string(), a);
        }
        if let Some(b) = b.clone() {
            vars.insert("B".to_string(), b);
        }
        let spec = ComposeSpec::load_with_interpolation_vars(&path, &vars).expect("load");
        let expected = a
            .filter(|value| !value.is_empty())
            .or_else(|| b.filter(|value| !value.is_empty()))
            .unwrap_or_else(|| "fallback".to_string());
        prop_assert_eq!(
            spec.services
                .get("app")
                .expect("app")
                .environment
                .to_pairs()
                .expect("pairs"),
            vec![("KEEP".into(), expected)]
        );
    }

    #[test]
    fn property_strict_env_scanner_tracks_defaulted_variables(
        a in prop::option::of(value_strategy()),
        b in prop::option::of(value_strategy()),
    ) {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = write_spec(
            tmpdir.path(),
            r#"
services:
  app:
    image: redis:7
    environment:
      KEEP: "${A:-${B:-fallback}}"
      ESCAPED: "$${C:-literal}"
"#,
        );
        let mut vars = BTreeMap::new();
        if let Some(a) = a.clone() {
            vars.insert("A".to_string(), a);
        }
        if let Some(b) = b.clone() {
            vars.insert("B".to_string(), b);
        }
        let missing = missing_defaulted_variables(&path, &vars).expect("scan");
        let mut expected = BTreeSet::new();
        let outer_default_used = a.as_ref().is_none_or(|value| value.is_empty());
        if a.is_none() {
            expected.insert("A".to_string());
        }
        if outer_default_used && b.is_none() {
            expected.insert("B".to_string());
        }
        prop_assert_eq!(missing, expected);
    }

    #[test]
    fn property_malformed_interpolation_fails_without_panicking(
        prefix in value_strategy(),
        suffix in value_strategy(),
        malformed in prop_oneof![
            Just("${}".to_string()),
            Just("${A".to_string()),
            Just("${1BAD}".to_string()),
            Just("${A:+oops}".to_string()),
        ],
    ) {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = write_spec(
            tmpdir.path(),
            &format!(
                "services:\n  app:\n    image: redis:7\n    environment:\n      KEEP: \"{prefix}{malformed}{suffix}\"\n      ESCAPED: \"$${{SAFE:-literal}}\"\n"
            ),
        );

        let strict_scan = std::panic::catch_unwind(|| missing_defaulted_variables(&path, &BTreeMap::new()));
        prop_assert!(strict_scan.is_ok());
        prop_assert!(strict_scan.expect("strict scan result").is_err());

        let load = std::panic::catch_unwind(|| ComposeSpec::load_with_interpolation_vars(&path, &BTreeMap::new()));
        prop_assert!(load.is_ok());
        prop_assert!(load.expect("load result").is_err());
    }
}

#[test]
fn prepare_shorthand_and_multiline_command_rejection() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let prepare_shorthand = write_spec(
        tmpdir.path(),
        r#"
runtime:
  backend: apptainer
services:
  app:
    image: redis:7
    prepare:
      - echo hi
"#,
    );
    let spec = ComposeSpec::load(&prepare_shorthand).expect("prepare list shorthand loads");
    assert_eq!(
        spec.services["app"]
            .prepare
            .as_ref()
            .expect("prepare")
            .commands,
        vec!["echo hi".to_string()]
    );

    let multiline = write_spec(
        tmpdir.path(),
        "
services:
  app:
    image: redis:7
    entrypoint: [\"bash\", \"-lc\"]
    command: \"echo a\\npython train.py\\n\"
",
    );
    let err = ComposeSpec::load(&multiline).expect_err("multiline string command rejected in v2");
    assert!(
        err.to_string().contains("multi-line string command"),
        "unexpected: {err}"
    );
}

#[test]
fn secret_requires_a_source() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
secrets:
  tok: {}
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("secret with neither file nor env rejected");
    assert!(
        err.to_string().contains("must set either 'file' or 'env'"),
        "unexpected: {err}"
    );
}

#[test]
fn slurm_job_id_validation_rejects_boundary_forms() {
    let field = "slurm.after_job";
    let cases = [
        ("", "must not be empty"),
        ("12\u{0}34", "must not contain null bytes"),
        ("123 45", "must not contain whitespace"),
        ("12345_7_8", "must be a Slurm job id like 12345"),
        ("0", "job id must be greater than 0"),
        ("0_7", "job id must be greater than 0"),
    ];
    for (input, needle) in cases {
        let err = validate_slurm_job_id(input, field)
            .expect_err(&format!("{input:?} should be rejected"));
        assert!(
            err.to_string().contains(needle),
            "for {input:?} expected {needle:?}, got: {err}"
        );
    }
    assert!(validate_slurm_job_id("_7", field).is_err());
    assert!(validate_slurm_job_id("12345_", field).is_err());
    validate_slurm_job_id("12345", field).expect("plain job id");
    validate_slurm_job_id("12345_7", field).expect("array task id");
}

#[test]
fn artifact_path_rejects_traversal_and_non_container_roots() {
    assert!(
        validate_artifact_path("/../x")
            .unwrap_err()
            .to_string()
            .contains("escapes the root path")
    );
    assert!(validate_artifact_path("/hpc-compose/job/artifacts").is_err());
    assert!(validate_artifact_path("/etc/passwd").is_err());
    assert!(validate_artifact_path("../escape").is_err());
    validate_artifact_path("relative/x").expect("relative path normalized under /hpc-compose/job");
    validate_artifact_path("/hpc-compose/job/data").expect("valid container path");
}

#[test]
fn resume_path_rejects_traversal_and_container_roots() {
    assert!(
        validate_resume_path("/shared/../../etc")
            .unwrap_err()
            .to_string()
            .contains("escapes the root path")
    );
    assert!(
        validate_resume_path("")
            .unwrap_err()
            .to_string()
            .contains("must not be empty")
    );
    assert!(validate_resume_path("relative/run").is_err());
    assert!(validate_resume_path("/hpc-compose/run").is_err());
    validate_resume_path("/shared/runs/../demo").expect("valid host resume path");
}

#[test]
fn slurm_log_pattern_handles_specifiers_and_traversal() {
    let field = "slurm.output";
    validate_slurm_log_pattern(Some("100%%done/%08j.out"), field).expect("specifiers ok");
    validate_slurm_log_pattern(None, field).expect("none ok");
    assert!(
        validate_slurm_log_pattern(Some("a\u{0}b"), field)
            .unwrap_err()
            .to_string()
            .contains("must not contain null bytes")
    );
    assert!(
        validate_slurm_log_pattern(Some("   "), field)
            .unwrap_err()
            .to_string()
            .contains("must not be empty")
    );
    assert!(
        validate_slurm_log_pattern(Some("%%/../x"), field)
            .unwrap_err()
            .to_string()
            .contains("must not use '..' path traversal")
    );
}

#[test]
fn service_assert_artifact_pattern_rejects_bad_forms() {
    let field = "slurm.assert.artifacts_contain";
    assert!(
        validate_service_assert_artifact_pattern("out\n/x", field)
            .unwrap_err()
            .to_string()
            .contains("must not contain line breaks")
    );
    assert!(
        validate_service_assert_artifact_pattern("a\u{0}b", field)
            .unwrap_err()
            .to_string()
            .contains("must not contain null bytes")
    );
    assert!(
        validate_service_assert_artifact_pattern("/hpc-compose/job/../etc", field)
            .unwrap_err()
            .to_string()
            .contains("must not contain '..' path components")
    );
    assert!(
        validate_service_assert_artifact_pattern("/etc/passwd", field)
            .unwrap_err()
            .to_string()
            .contains("must be relative or rooted under")
    );
    validate_service_assert_artifact_pattern("relative/ok.txt", field).expect("relative ok");
    validate_service_assert_artifact_pattern("/hpc-compose/job/out.txt", field).expect("rooted ok");
}

#[test]
fn interpolate_string_collapses_double_dollar_and_nested_brace_defaults() {
    let empty = BTreeMap::<String, String>::new();
    let empty = interpolate::InterpolationVars::new(&empty);
    assert_eq!(
        interpolate_string("${MISSING:-a$$b}", &empty).expect("double-dollar default"),
        "a$b"
    );
    let inner = BTreeMap::from([("INNER".to_string(), "deep".to_string())]);
    let inner = interpolate::InterpolationVars::new(&inner);
    assert_eq!(
        interpolate_string("${MISSING:-${INNER}}", &inner).expect("nested-brace default"),
        "deep"
    );
    let err = interpolate_string("${A:-${B}", &empty).expect_err("unterminated nested default");
    assert!(
        err.to_string().contains("unterminated variable expression"),
        "unexpected error: {err}"
    );
}

#[test]
fn strict_env_scanner_collects_no_colon_nested_defaults_and_ignores_present_empty() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let nested = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: redis:7\n    environment:\n      KEEP: \"${A-${B-fb}}\"\n",
    );
    let missing = missing_defaulted_variables(&nested, &BTreeMap::new()).expect("scan nested");
    assert_eq!(missing, BTreeSet::from(["A".to_string(), "B".to_string()]));

    let present_empty = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: redis:7\n    environment:\n      KEEP: \"${A-fb}\"\n",
    );
    let missing = missing_defaulted_variables(
        &present_empty,
        &BTreeMap::from([("A".to_string(), String::new())]),
    )
    .expect("scan present-empty");
    assert!(
        missing.is_empty(),
        "present-empty must not be missing: {missing:?}"
    );
}

#[test]
fn parallelism_parses_at_both_scopes_and_rejects_unknown_keys() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
name: tp-pp
slurm:
  nodes: 2
  gpus_per_node: 2
  parallelism:
    tensor: 2
    pipeline: 2
services:
  app:
    image: redis:7
    command: run
    slurm:
      gpus_per_node: 4
      parallelism:
        tensor: 4
        pipeline: 1
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load parallelism");
    let top = spec
        .slurm
        .parallelism
        .as_ref()
        .expect("top-level parallelism");
    assert_eq!(top.tensor, 2);
    assert_eq!(top.pipeline, 2);
    let service = spec
        .services
        .get("app")
        .expect("service")
        .slurm
        .parallelism
        .as_ref()
        .expect("service parallelism");
    assert_eq!(service.tensor, 4);
    assert_eq!(service.pipeline, 1);

    let bad = write_spec(
        tmpdir.path(),
        "slurm:\n  parallelism:\n    tensor: 1\n    pipeline: 1\n    bogus: 2\nservices:\n  app:\n    image: redis:7\n    command: run\n",
    );
    assert!(
        ComposeSpec::load(&bad).is_err(),
        "unknown key under parallelism must be rejected"
    );
}

#[test]
fn parallelism_cross_check_passes_skips_and_fails() {
    // Pass: tensor * pipeline == nodes * gpus_per_node (4 == 4).
    let ok = SlurmConfig {
        nodes: Some(2),
        gpus_per_node: Some(2),
        parallelism: Some(ParallelismConfig {
            tensor: 2,
            pipeline: 2,
        }),
        ..SlurmConfig::default()
    };
    assert!(ok.validate().is_ok(), "matching geometry should validate");

    // Skip: no gpus_per_node => only positivity is enforced, no product check.
    let skip = SlurmConfig {
        nodes: Some(8),
        gpus_per_node: None,
        parallelism: Some(ParallelismConfig {
            tensor: 2,
            pipeline: 2,
        }),
        ..SlurmConfig::default()
    };
    assert!(
        skip.validate().is_ok(),
        "missing gpus_per_node should skip the product cross-check"
    );

    // Fail: 4 != 2.
    let bad = SlurmConfig {
        nodes: Some(1),
        gpus_per_node: Some(2),
        parallelism: Some(ParallelismConfig {
            tensor: 2,
            pipeline: 2,
        }),
        ..SlurmConfig::default()
    };
    let err = bad.validate().expect_err("mismatched geometry");
    assert!(err.to_string().contains("slurm"));
    assert!(err.to_string().contains("gpus_per_node"));
    assert!(err.downcast_ref::<SpecError>().is_some_and(|se| {
        se.code().is_some_and(|c| {
            c.to_string()
                .contains("hpc_compose::spec::parallelism_gpu_mismatch")
        })
    }));
}

#[test]
fn parallelism_service_scope_cross_check_is_scoped_and_defaults_nodes_to_one() {
    // Service nodes default to 1 when unset: 2 * 1 != 4.
    let service = ServiceSlurmConfig {
        gpus_per_node: Some(4),
        parallelism: Some(ParallelismConfig {
            tensor: 2,
            pipeline: 1,
        }),
        ..ServiceSlurmConfig::default()
    };
    let err = service
        .validate("trainer")
        .expect_err("service mismatch with implicit nodes=1");
    assert!(err.to_string().contains("service 'trainer' slurm"));

    // With nodes explicit so 2 * 2 == 1 node would mismatch; set nodes=4 => 4 == 4.
    let service_ok = ServiceSlurmConfig {
        nodes: Some(2),
        gpus_per_node: Some(2),
        parallelism: Some(ParallelismConfig {
            tensor: 2,
            pipeline: 2,
        }),
        ..ServiceSlurmConfig::default()
    };
    assert!(service_ok.validate("trainer").is_ok());
}

#[test]
fn parallelism_rejects_non_positive_axes() {
    let bad_tensor = SlurmConfig {
        gpus_per_node: Some(4),
        parallelism: Some(ParallelismConfig {
            tensor: 0,
            pipeline: 1,
        }),
        ..SlurmConfig::default()
    };
    let err = bad_tensor.validate().expect_err("tensor must be >= 1");
    assert!(err.to_string().contains("tensor"));
    assert!(err.downcast_ref::<SpecError>().is_some_and(|se| {
        se.code().is_some_and(|c| {
            c.to_string()
                .contains("hpc_compose::spec::parallelism_non_positive")
        })
    }));

    let bad_pipeline = SlurmConfig {
        parallelism: Some(ParallelismConfig {
            tensor: 1,
            pipeline: 0,
        }),
        ..SlurmConfig::default()
    };
    let err = bad_pipeline.validate().expect_err("pipeline must be >= 1");
    assert!(err.to_string().contains("pipeline"));
}

#[test]
fn parallelism_cross_check_does_not_overflow_u32() {
    // tensor * pipeline overflows u32 (would panic on u32 mul) but is fine in u64.
    let config = SlurmConfig {
        nodes: Some(1),
        gpus_per_node: Some(1),
        parallelism: Some(ParallelismConfig {
            tensor: u32::MAX,
            pipeline: u32::MAX,
        }),
        ..SlurmConfig::default()
    };
    // Must not panic; product != expected so it reports a mismatch.
    let err = config.validate().expect_err("huge product mismatch");
    assert!(err.downcast_ref::<SpecError>().is_some_and(|se| {
        se.code().is_some_and(|c| {
            c.to_string()
                .contains("hpc_compose::spec::parallelism_gpu_mismatch")
        })
    }));
}

#[test]
fn slurm_signal_name_accepts_string_and_numeric_forms() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let by_name = ComposeSpec::load(&write_spec(
        tmpdir.path(),
        r#"
slurm:
  signal:
    name: USR1
    at: 60
services:
  app:
    image: redis:7
"#,
    ))
    .expect("named signal");
    let by_number = ComposeSpec::load(&write_spec(
        tmpdir.path(),
        r#"
slurm:
  signal:
    name: 10
    at: 60
services:
  app:
    image: redis:7
"#,
    ))
    .expect("numeric signal");
    let name_signal = by_name.slurm.signal.clone().expect("named present");
    let number_signal = by_number.slurm.signal.clone().expect("numeric present");
    assert_eq!(name_signal.name, SignalName::Usr1);
    assert_eq!(name_signal.name, number_signal.name);
    // Both spellings render the identical directive value, defaulting to step.
    assert_eq!(name_signal.shell, SignalShellTarget::Step);
    assert_eq!(
        by_name.slurm.signal_directive_value().as_deref(),
        Some("USR1@60")
    );
    assert_eq!(
        by_number.slurm.signal_directive_value().as_deref(),
        Some("USR1@60")
    );
}

#[test]
fn slurm_signal_name_rejects_unknown_value() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for bad in ["BOGUS", "99"] {
        let body = format!(
            r#"
slurm:
  signal:
    name: {bad}
    at: 60
services:
  app:
    image: redis:7
"#
        );
        let err = ComposeSpec::load(&write_spec(tmpdir.path(), &body))
            .expect_err("unknown signal name must be rejected");
        let text = format!("{err:#}");
        assert!(
            text.contains("unsupported slurm.signal.name") && text.contains("USR1"),
            "{bad} should surface the whitelist; got {text}"
        );
    }
}

#[test]
fn signal_at_seconds_rejects_zero_and_ceiling() {
    for value in [0_u64, 65_536] {
        let config = SlurmConfig {
            signal: Some(SignalConfig {
                name: SignalName::Usr1,
                at: SpecDuration(value),
                shell: SignalShellTarget::Step,
            }),
            ..SlurmConfig::default()
        };
        let err = config.validate().expect_err("at_seconds out of range");
        assert!(err.to_string().contains("between 1 and 65535"), "{err:#}");
        assert!(err.downcast_ref::<SpecError>().is_some_and(|se| {
            se.code().is_some_and(|c| {
                c.to_string()
                    .contains("hpc_compose::spec::signal_delay_out_of_range")
            })
        }));
    }
}

#[test]
fn slurm_requeue_and_signal_reject_raw_submit_arg_conflicts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "requeue plus raw --requeue",
            r#"
slurm:
  requeue: true
  submit_args:
    - "--requeue"
services:
  app:
    image: redis:7
"#,
            "slurm.requeue cannot be combined with raw --requeue",
        ),
        (
            "requeue false plus raw --no-requeue",
            r#"
slurm:
  requeue: false
  submit_args:
    - "--no-requeue"
services:
  app:
    image: redis:7
"#,
            "slurm.requeue cannot be combined with raw --no-requeue",
        ),
        (
            "signal plus raw --signal",
            r#"
slurm:
  signal:
    name: USR1
    at: 60
  submit_args:
    - "--signal=USR1@60"
services:
  app:
    image: redis:7
"#,
            "slurm.signal cannot be combined with raw --signal",
        ),
    ];

    for (label, body, expected) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = ComposeSpec::load(&path).expect_err(label);
        let text = format!("{err:#}");
        assert!(
            text.contains(expected),
            "{label} should mention {expected}; got {text}"
        );
    }
}

/// `ComposeSpec::validate` normalizes services (script/command promotion,
/// healthcheck-into-readiness) as well as validating them. Because the planner
/// now re-runs it as an enforcement chokepoint after `load` already ran it once
/// on the CLI path, validation+normalization MUST be idempotent: a second pass
/// over an already-normalized spec must change nothing and error nothing.
///
/// This exercises every normalize step at once: a `script`, a multi-line
/// `command` string with a string `entrypoint` (the array-promotion path), a
/// healthcheck consumed into readiness, and a runtime prepare hook.
#[test]
fn validate_is_idempotent_across_repeated_passes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  worker:
    image: redis:7
    script: |
      echo starting
      exec worker
    prepare:
      commands:
        - echo prep
  api:
    image: python:3.11
    command: ["python", "-u", "app.py"]
    readiness:
      type: http
      url: http://127.0.0.1:8080/health
      timeout: 2m
"#,
    );
    // `load_raw_spec` parses without running the semantic validate/normalize, so
    // the first `validate` call below performs the real normalization work.
    let mut spec = load_raw_spec(&path).expect("parse raw spec");

    spec.validate()
        .expect("first validate/normalize must succeed");
    let after_first = format!("{spec:?}");

    // Sanity: normalization actually happened on the first pass, so the second
    // pass is genuinely re-running over already-normalized state.
    let worker = spec.services.get("worker").expect("worker");
    assert!(worker.script.is_none(), "script must be consumed");
    assert!(
        matches!(worker.command, Some(CommandSpec::Vec(_))),
        "script must be promoted to a /bin/sh -lc array"
    );
    let api = spec.services.get("api").expect("api");
    assert!(api.readiness.is_some());

    spec.validate()
        .expect("second validate/normalize must also succeed (idempotent)");
    let after_second = format!("{spec:?}");

    assert_eq!(
        after_first, after_second,
        "re-running validate/normalize must be a no-op"
    );
}
