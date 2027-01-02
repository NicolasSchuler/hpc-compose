use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;

use miette::Diagnostic;

use super::write_spec;
use crate::spec::*;
use crate::test_support::env_lock;

#[test]
fn readiness_variants_deserialize() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  tcp:
    image: redis:7
    readiness:
      type: tcp
      port: 6379
      host: 127.0.0.1
      timeout: 30
  log:
    image: redis:7
    readiness:
      type: log
      pattern: ready
      timeout: 10
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    assert_eq!(
        spec.services
            .get("tcp")
            .and_then(|svc| svc.readiness.clone()),
        Some(ReadinessSpec::Tcp {
            port: 6379,
            host: Some("127.0.0.1".into()),
            timeout: Some(SpecDuration(30)),
        })
    );
    assert_eq!(
        spec.services
            .get("log")
            .and_then(|svc| svc.readiness.clone()),
        Some(ReadinessSpec::Log {
            pattern: "ready".into(),
            timeout: Some(SpecDuration(10)),
        })
    );
}

#[test]
fn v1_healthcheck_is_rejected_with_migration_hint() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  redis:
    image: redis:7
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "6379"]
      timeout: 30s
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("v2 rejects healthcheck");
    assert!(err.to_string().contains("unsupported key 'healthcheck'"));
    let help = err
        .downcast_ref::<SpecError>()
        .and_then(|se| se.help())
        .expect("help")
        .to_string();
    assert!(help.contains("readiness"), "got: {help}");
    assert!(help.contains("lint --migrate"), "got: {help}");
}

#[test]
fn service_assert_contract_parses_and_validates() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  train:
    image: trainer:latest
    assert:
      exit_code: 0
      artifacts_contain: "model/*.pt"
      max_duration: 7200
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let train = spec.services.get("train").expect("service");
    assert_eq!(
        train
            .assertions
            .as_ref()
            .and_then(ServiceAssertSpec::normalized_artifacts_contain)
            .as_deref(),
        Some("/hpc-compose/job/model/*.pt")
    );
    let config = spec
        .effective_config(&tmpdir.path().join("cache"), &BTreeMap::new())
        .expect("effective config");
    let value = serde_json::to_value(config).expect("config json");
    assert_eq!(value["services"]["train"]["assert"]["exit_code"], 0);
    assert_eq!(
        value["services"]["train"]["assert"]["artifacts_contain"],
        "model/*.pt"
    );
    assert_eq!(value["services"]["train"]["assert"]["max_duration"], 7200);

    for (yaml, needle) in [
        (
            "services:\n  train:\n    image: trainer:latest\n    assert:\n      exit_code: 256\n",
            "assert.exit_code",
        ),
        (
            "services:\n  train:\n    image: trainer:latest\n    assert:\n      artifacts_contain: ''\n",
            "assert.artifacts_contain",
        ),
        (
            "services:\n  train:\n    image: trainer:latest\n    assert:\n      artifacts_contain: /outside/*.pt\n",
            "under /hpc-compose/job",
        ),
        (
            "services:\n  train:\n    image: trainer:latest\n    assert:\n      max_duration: 0\n",
            "assert.max_duration",
        ),
    ] {
        let path = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load(&path).expect_err("invalid assert");
        assert!(
            err.to_string().contains(needle),
            "expected error containing {needle:?}, got {err}"
        );
    }
}

#[test]
fn healthcheck_helper_parsers_cover_remaining_error_paths() {
    assert!(parse_healthcheck_argv(&[]).is_err());
    assert!(parse_healthcheck_argv(&["CMD".into()]).is_err());
    assert!(parse_healthcheck_argv(&["CMD-SHELL".into()]).is_err());
    assert!(parse_healthcheck_argv(&["NONE".into(), "echo".into()]).is_err());

    assert_eq!(
        parse_nc_probe(&["curl".into(), "http://127.0.0.1".into()]).expect("non nc"),
        None
    );
    assert!(parse_nc_probe(&["nc".into(), "127.0.0.1".into(), "80".into()]).is_err());
    assert!(parse_nc_probe(&["nc".into(), "-z".into(), "127.0.0.1".into()]).is_err());
    assert!(
        parse_nc_probe(&["nc".into(), "-z".into(), "127.0.0.1".into(), "nope".into()]).is_err()
    );
    assert_eq!(
        parse_nc_probe(&[
            "nc".into(),
            "-v".into(),
            "-z".into(),
            "127.0.0.1".into(),
            "8080".into(),
        ])
        .expect("nc")
        .expect("some"),
        ("127.0.0.1".into(), 8080)
    );

    assert_eq!(
        parse_http_probe(&[
            "wget".into(),
            "--spider".into(),
            "http://127.0.0.1:8080/health".into(),
        ]),
        Some("http://127.0.0.1:8080/health".into())
    );
    assert_eq!(
        parse_http_probe(&["wget".into(), "http://127.0.0.1:8080/health".into()]),
        None
    );
}

#[test]
fn spec_duration_helper_covers_valid_and_invalid_forms() {
    assert_eq!(parse_spec_duration("0s").expect("zero"), 0);
    assert_eq!(
        parse_spec_duration("1h2m3s").expect("compound duration"),
        3723
    );
    assert_eq!(parse_spec_duration("2m").expect("minutes"), 120);
    assert_eq!(parse_spec_duration("30s").expect("seconds"), 30);
    assert_eq!(parse_spec_duration("1h30m").expect("hours+mins"), 5400);
    assert!(parse_spec_duration("15").is_err());
    assert!(parse_spec_duration("").is_err());
    assert!(parse_spec_duration("ms").is_err());
    assert!(parse_spec_duration("7q").is_err());
    assert!(parse_spec_duration("7m30").is_err());
    assert!(parse_spec_duration("30s2m").is_err());
    assert!(parse_spec_duration("2m2m").is_err());
    assert!(parse_spec_duration("1d").is_err());
    assert!(parse_spec_duration("-5s").is_err());
    assert!(parse_spec_duration("1.5m").is_err());
    assert!(parse_spec_duration("999999999999999999999999s").is_err());
}

#[test]
fn artifact_and_interpolation_validation_cover_remaining_error_paths() {
    assert!(validate_artifact_bundle_name("bad.name").is_err());

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let empty_export_dir = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: "   "
    paths:
      - /hpc-compose/job/metrics/**
services:
  app:
    image: redis:7
"#,
    );
    assert!(
        ComposeSpec::load(&empty_export_dir)
            .expect_err("empty export")
            .to_string()
            .contains("must not be empty")
    );

    let empty_bundle_paths = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: ./results
    bundles:
      logs:
        paths: []
services:
  app:
    image: redis:7
"#,
    );
    assert!(
        ComposeSpec::load(&empty_bundle_paths)
            .expect_err("empty bundle")
            .to_string()
            .contains("bundles.logs.paths must contain at least one source path")
    );

    let bad_healthcheck = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "6379"]
      retries: 2
"#,
    );
    assert!(
        ComposeSpec::load(&bad_healthcheck)
            .expect_err("healthcheck removed in v2")
            .to_string()
            .contains("unsupported key 'healthcheck'")
    );

    let start_period = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "6379"]
      start_period: 5s
"#,
    );
    assert!(
        ComposeSpec::load(&start_period)
            .expect_err("healthcheck removed in v2")
            .to_string()
            .contains("unsupported key 'healthcheck'")
    );

    let list_env = EnvironmentSpec::List(vec!["BROKEN".into()]);
    assert!(list_env.to_pairs().is_err());

    let mut list_env = EnvironmentSpec::List(vec!["URL=http://${HOST}".into()]);
    let mut vars = BTreeMap::new();
    vars.insert("HOST".into(), "localhost".into());
    list_env
        .interpolate_values(&interpolate::InterpolationVars::new(&vars))
        .expect("interpolate env");
    assert_eq!(
        list_env.to_pairs().expect("pairs"),
        vec![("URL".into(), "http://localhost".into())]
    );

    let deps = DependsOnSpec::Map(BTreeMap::from([(
        "db".into(),
        DependsOnConditionSpec {
            condition: Some("service_healthy".into()),
        },
    )]));
    assert_eq!(deps.names().expect("names"), vec!["db".to_string()]);
}

#[test]
fn parse_and_structure_errors_cover_remaining_validation_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let invalid_yaml = write_spec(tmpdir.path(), "services: [\n");
    let err = ComposeSpec::load(&invalid_yaml).expect_err("invalid yaml");
    assert!(err.to_string().contains("failed to parse YAML"));

    let non_mapping_services = write_spec(
        tmpdir.path(),
        r#"
services:
  - app
"#,
    );
    let err = ComposeSpec::load(&non_mapping_services).expect_err("services mapping");
    assert!(err.to_string().contains("'services' must be a mapping"));

    let non_mapping_service = write_spec(
        tmpdir.path(),
        r#"
services:
  app: hello
"#,
    );
    let err = ComposeSpec::load(&non_mapping_service).expect_err("service mapping");
    assert!(err.to_string().contains("'app' must be a mapping"));

    let root_unknown = write_spec(
        tmpdir.path(),
        r#"
version: "2"
unknown: true
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&root_unknown).expect_err("root unknown");
    assert!(
        err.to_string()
            .contains("root uses unsupported key 'unknown'")
    );

    let networks = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    networks: [default]
"#,
    );
    let err = ComposeSpec::load(&networks).expect_err("networks");
    assert!(err.to_string().contains("unsupported key 'networks'"));
    assert!(err.downcast_ref::<SpecError>().is_some_and(|se| {
        se.help()
            .is_some_and(|h| h.to_string().contains("custom container networking"))
    }));

    let restart = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    restart: always
"#,
    );
    let err = ComposeSpec::load(&restart).expect_err("restart");
    assert!(err.to_string().contains("unsupported key 'restart'"));
    assert!(err.downcast_ref::<SpecError>().is_some_and(|se| {
        se.help()
            .is_some_and(|h| h.to_string().contains("slurm.failure_policy"))
    }));

    let deploy = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    deploy: {}
"#,
    );
    let err = ComposeSpec::load(&deploy).expect_err("deploy");
    assert!(err.to_string().contains("unsupported key 'deploy'"));
    assert!(err.downcast_ref::<SpecError>().is_some_and(|se| {
        se.help()
            .is_some_and(|h| h.to_string().contains("long-running orchestrator"))
    }));
}

#[test]
fn environment_map_and_command_defaults_cover_remaining_helpers() {
    let env = EnvironmentSpec::Map(BTreeMap::from([("A".into(), "B".into())]));
    assert_eq!(
        env.to_pairs().expect("pairs"),
        vec![("A".into(), "B".into())]
    );
    assert!(default_true());
}

#[test]
fn deserialize_and_key_type_errors_cover_last_branches() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let bad_image_type = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: [redis:7]
"#,
    );
    let err = ComposeSpec::load(&bad_image_type).expect_err("deserialize");
    assert!(err.to_string().contains("failed to deserialize"));

    let numeric_service_name = write_spec(
        tmpdir.path(),
        r#"
services:
  1:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&numeric_service_name).expect_err("non-string service");
    assert!(err.to_string().contains("service names must be strings"));

    let non_string_root_key = write_spec(
        tmpdir.path(),
        r#"
1: true
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&non_string_root_key).expect_err("non-string key");
    assert!(err.to_string().contains("root contains a non-string key"));
}

#[test]
fn env_file_interpolates_selected_fields() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join(".env"),
        "IMAGE=python:3.11-slim\nSRC_DIR=app\nARG=main\nTOKEN=from-dotenv\n",
    )
    .expect("dotenv");
    fs::create_dir_all(tmpdir.path().join("app")).expect("app");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: ${IMAGE}
    working_dir: ${WORKDIR:-/workspace}
    volumes:
      - ./${SRC_DIR}:/workspace
    environment:
      SECRET_TOKEN: ${TOKEN}
      FALLBACK: ${MISSING:-fallback}
    command:
      - python
      - -m
      - ${ARG}
    prepare:
      commands:
        - echo $TOKEN
      env:
        PREP_TOKEN: ${TOKEN}
  shell:
    image: redis:7
    command: echo $TOKEN
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("python:3.11-slim"));
    assert_eq!(app.working_dir.as_deref(), Some("/workspace"));
    assert_eq!(app.volumes, vec!["./app:/workspace".to_string()]);
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![
            ("FALLBACK".into(), "fallback".into()),
            ("SECRET_TOKEN".into(), "from-dotenv".into()),
        ]
    );
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_vec),
        Some(&["python".to_string(), "-m".to_string(), "main".to_string()][..])
    );
    assert_eq!(
        app.prepare
            .as_ref()
            .expect("prepare")
            .env
            .to_pairs()
            .expect("prepare env"),
        vec![("PREP_TOKEN".into(), "from-dotenv".into())]
    );
    assert_eq!(
        app.prepare.as_ref().expect("prepare").commands,
        vec!["echo $TOKEN".to_string()]
    );
    assert_eq!(
        spec.services
            .get("shell")
            .and_then(|svc| svc.command.as_ref())
            .and_then(CommandSpec::as_string),
        Some("echo $TOKEN")
    );
}

#[test]
fn shell_environment_overrides_dotenv_and_default_operators_work() {
    let _guard = env_lock().lock().expect("env lock");
    let old_image = env::var_os("IMAGE");
    let old_empty = env::var_os("EMPTY");
    unsafe {
        env::set_var("IMAGE", "redis:7");
        env::set_var("EMPTY", "");
    }

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(tmpdir.path().join(".env"), "IMAGE=python:3.11-slim\n").expect("dotenv");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: ${IMAGE}
    environment:
      DASH: ${EMPTY-default}
      COLON: ${EMPTY:-default}
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let env_pairs = spec
        .services
        .get("app")
        .expect("app")
        .environment
        .to_pairs()
        .expect("pairs");
    assert_eq!(
        spec.services.get("app").expect("app").image.as_deref(),
        Some("redis:7")
    );
    assert_eq!(
        env_pairs,
        vec![
            ("COLON".into(), "default".into()),
            ("DASH".into(), "".into())
        ]
    );

    match old_image {
        Some(value) => unsafe { env::set_var("IMAGE", value) },
        None => unsafe { env::remove_var("IMAGE") },
    }
    match old_empty {
        Some(value) => unsafe { env::set_var("EMPTY", value) },
        None => unsafe { env::remove_var("EMPTY") },
    }
}

#[test]
fn nested_default_interpolation_resolves_correct_values() {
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

    let spec = ComposeSpec::load_with_interpolation_vars(
        &path,
        &BTreeMap::from([("A".to_string(), "present".to_string())]),
    )
    .expect("outer value");
    assert_eq!(
        spec.services
            .get("app")
            .expect("app")
            .environment
            .to_pairs()
            .expect("pairs"),
        vec![("KEEP".into(), "present".into())]
    );

    let spec = ComposeSpec::load_with_interpolation_vars(
        &path,
        &BTreeMap::from([("B".to_string(), "inner".to_string())]),
    )
    .expect("inner value");
    assert_eq!(
        spec.services
            .get("app")
            .expect("app")
            .environment
            .to_pairs()
            .expect("pairs"),
        vec![("KEEP".into(), "inner".into())]
    );

    let spec =
        ComposeSpec::load_with_interpolation_vars(&path, &BTreeMap::new()).expect("fallback");
    assert_eq!(
        spec.services
            .get("app")
            .expect("app")
            .environment
            .to_pairs()
            .expect("pairs"),
        vec![("KEEP".into(), "fallback".into())]
    );
}

#[test]
fn strict_env_scanner_handles_nested_defaults_and_escaped_dollars() {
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

    let missing = missing_defaulted_variables(
        &path,
        &BTreeMap::from([("A".to_string(), "present".to_string())]),
    )
    .expect("scan");
    assert!(missing.is_empty());

    let missing = missing_defaulted_variables(
        &path,
        &BTreeMap::from([("B".to_string(), "inner".to_string())]),
    )
    .expect("scan");
    assert_eq!(missing, BTreeSet::from(["A".to_string()]));

    let missing = missing_defaulted_variables(&path, &BTreeMap::new()).expect("scan");
    assert_eq!(missing, BTreeSet::from(["A".to_string(), "B".to_string()]));
}

#[test]
fn strict_env_scanner_ignores_yaml_comments_and_mapping_keys() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    environment:
      "${IGNORED_KEY:-key}": fixed
      KEEP: "${A:-ok}"
    # ${IGNORED_COMMENT:-comment}
"#,
    );

    let missing = missing_defaulted_variables(
        &path,
        &BTreeMap::from([("A".to_string(), "present".to_string())]),
    )
    .expect("scan");
    assert!(missing.is_empty());
}

#[test]
fn referenced_variable_scanner_tracks_only_scalar_values() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: ${IMAGE:-redis:7}
    environment:
      "${IGNORED_KEY:-key}": fixed
      TOKEN: "${API_TOKEN}"
      FALLBACK: "${A:-${B:-fallback}}"
      ESCAPED: "$${IGNORED_ESCAPED:-literal}"
    # ${IGNORED_COMMENT:-comment}
"#,
    );

    let referenced = referenced_variables(&path, &BTreeMap::new()).expect("scan");
    assert_eq!(
        referenced,
        BTreeSet::from([
            "A".to_string(),
            "API_TOKEN".to_string(),
            "B".to_string(),
            "IMAGE".to_string()
        ])
    );
}

#[test]
fn referenced_variable_scanner_ignores_unused_default_branch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: "${IMAGE:-${FALLBACK_IMAGE:-redis:7}}"
"#,
    );

    let referenced =
        referenced_variables(&path, &BTreeMap::from([("IMAGE".into(), "redis:7".into())]))
            .expect("scan");
    assert_eq!(referenced, BTreeSet::from(["IMAGE".to_string()]));
}

#[test]
fn referenced_variables_sees_required_variable_names_and_their_message_vars() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    environment:
      A: "${REQUIRED_A:?msg}"
      B: "${REQUIRED_B?msg}"
      C: "${REQUIRED_C:?need ${NESTED_REF}}"
"#,
    );

    let referenced = referenced_variables(&path, &BTreeMap::new()).expect("scan");
    assert_eq!(
        referenced,
        BTreeSet::from([
            "REQUIRED_A".to_string(),
            "REQUIRED_B".to_string(),
            "REQUIRED_C".to_string(),
            "NESTED_REF".to_string(),
        ])
    );
}

#[test]
fn missing_defaulted_variables_does_not_report_required_variables_but_walks_their_messages() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    environment:
      A: "${REQUIRED_VAR:?please set me}"
      B: "${REQUIRED_VAR2:?fallback is ${NESTED:-default-text}}"
"#,
    );

    let missing = missing_defaulted_variables(&path, &BTreeMap::new()).expect("scan");
    assert!(!missing.contains("REQUIRED_VAR"));
    assert!(!missing.contains("REQUIRED_VAR2"));
    assert_eq!(missing, BTreeSet::from(["NESTED".to_string()]));
}

#[test]
fn strict_env_scanner_reports_malformed_placeholders_without_panicking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    environment:
      KEEP: "${}"
"#,
    );

    let outcome = std::panic::catch_unwind(|| missing_defaulted_variables(&path, &BTreeMap::new()));
    let result = outcome.expect("malformed strict-env scan should not panic");
    let err = result.expect_err("malformed placeholder should fail");
    assert!(format!("{err:#}").contains("invalid variable expression"));
}

#[test]
fn missing_variable_without_default_is_an_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: ${IMAGE}
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("missing");
    let message = format!("{err:#}");
    assert!(message.contains("missing variable 'IMAGE'"));
    assert!(message.contains(&path.display().to_string()));
    assert!(message.contains("service 'app'"));
}

#[test]
fn http_readiness_deserializes_with_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  api:
    image: python:3.11
    readiness:
      type: http
      url: http://127.0.0.1:8080/health
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let service = spec.services.get("api").expect("service");
    match service.readiness.as_ref().expect("readiness") {
        ReadinessSpec::Http {
            url,
            status_code,
            timeout,
        } => {
            assert_eq!(url, "http://127.0.0.1:8080/health");
            assert_eq!(*status_code, 200);
            assert_eq!(*timeout, None);
        }
        other => panic!("expected Http readiness, got {:?}", other),
    }
}

#[test]
fn http_readiness_deserializes_with_custom_values() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  api:
    image: python:3.11
    readiness:
      type: http
      url: http://localhost:9000/ready
      status_code: 204
      timeout: 2m
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let service = spec.services.get("api").expect("service");
    match service.readiness.as_ref().expect("readiness") {
        ReadinessSpec::Http {
            url,
            status_code,
            timeout,
        } => {
            assert_eq!(url, "http://localhost:9000/ready");
            assert_eq!(*status_code, 204);
            assert_eq!(*timeout, Some(SpecDuration(120)));
        }
        other => panic!("expected Http readiness, got {:?}", other),
    }
}

#[test]
fn service_mpi_config_deserializes_supported_types() {
    for raw in ["pmix", "pmi2", "pmi1", "openmpi", "pmix_v4"] {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = write_spec(
            tmpdir.path(),
            &format!(
                r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: {raw}
"#
            ),
        );
        let spec = ComposeSpec::load(&path).expect("load");
        let mpi = spec
            .services
            .get("app")
            .expect("service")
            .slurm
            .mpi
            .as_ref()
            .expect("mpi");
        assert_eq!(mpi.mpi_type.as_srun_value(), raw);
    }
}

#[test]
fn service_placement_deserializes_interpolates_and_validates() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let valid = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_range: "${APP_RANGE:-0-2}"
        exclude: "${APP_EXCLUDE:-1}"
        allow_overlap: true
"#,
    );
    let spec = ComposeSpec::load(&valid).expect("load");
    let placement = spec
        .services
        .get("app")
        .expect("service")
        .slurm
        .placement
        .as_ref()
        .expect("placement");
    assert_eq!(placement.node_range.as_deref(), Some("0-2"));
    assert_eq!(placement.exclude.as_deref(), Some("1"));
    assert!(placement.allow_overlap);

    for (name, body, needle) in [
        (
            "missing-selector",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        allow_overlap: true
"#,
            "exactly one",
        ),
        (
            "multiple-selectors",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_range: "0-1"
        node_count: 2
"#,
            "exactly one",
        ),
        (
            "zero-count",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_count: 0
"#,
            "node_count must be at least 1",
        ),
        (
            "bad-percent",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_percent: 101
"#,
            "node_percent must be between 1 and 100",
        ),
        (
            "share-with-exclude",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        share_with: workers
        exclude: "0"
"#,
            "share_with cannot be combined",
        ),
        (
            "start-index-with-range",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_range: "0-1"
        start_index: 1
"#,
            "start_index is only valid",
        ),
        (
            "descending-range",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_range: "3-1"
"#,
            "descending range",
        ),
        (
            "empty-exclude-segment",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_count: 2
        exclude: "0,,2"
"#,
            "empty range segment",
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
fn service_mpi_rejects_invalid_type_and_raw_mpi_conflict() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let invalid = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: "pmix v4"
"#,
    );
    let err = ComposeSpec::load(&invalid).expect_err("invalid mpi type");
    assert!(err.to_string().contains("failed to deserialize spec"));

    let conflict = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
      extra_srun_args:
        - --mpi=pmi2
"#,
    );
    let err = ComposeSpec::load(&conflict).expect_err("mpi conflict");
    let message = format!("{err:#}");
    assert!(
        message.contains("use one service-level MPI source"),
        "got {message}"
    );
}

#[test]
fn service_mpi_rejects_unknown_profile() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let unknown_profile = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
        profile: vendor_mpi
"#,
    );
    let err = ComposeSpec::load(&unknown_profile).expect_err("unknown mpi profile");
    let message = format!("{err:#}");
    assert!(message.contains("unknown variant"), "got {message}");
    assert!(message.contains("vendor_mpi"), "got {message}");
}
