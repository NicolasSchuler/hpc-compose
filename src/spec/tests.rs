use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;

use miette::Diagnostic;
use proptest::prelude::*;
use proptest::string::string_regex;

use super::*;
use crate::test_support::env_lock;

fn write_spec(tmpdir: &Path, body: &str) -> std::path::PathBuf {
    let path = tmpdir.join("compose.yaml");
    fs::write(&path, body).expect("write compose");
    path
}

#[test]
fn missing_top_level_spec_reports_not_found_with_scaffolding_hint() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("compose.yaml");
    let err = ComposeSpec::load(&missing).expect_err("missing spec");
    assert!(format!("{err:#}").contains("not found"), "{err:#}");
    // The diagnostic help gives first-run users a spec to start from, not the
    // schema/validate hint used for a present-but-invalid file.
    let help = crate::cli_error_report(err)
        .help()
        .map(|help| help.to_string())
        .unwrap_or_default();
    assert!(
        help.contains("compose.yaml") && help.contains("services:"),
        "help should point at creating a spec, got: {help}"
    );
}

#[test]
fn invalid_authoring_values_identify_the_key_or_argument_and_valid_correction() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "environment: {ENABLED: true}",
            "services.app.environment.ENABLED",
            "bool",
            "environment: {ENABLED: \"true\"}",
        ),
        (
            "environment: {COUNT: 123}",
            "services.app.environment.COUNT",
            "number",
            "environment: {COUNT: \"123\"}",
        ),
        (
            "environment: {EMPTY: null}",
            "services.app.environment.EMPTY",
            "null",
            "environment: {EMPTY: \"\"}",
        ),
        (
            "environment: [123]",
            "services.app.environment[0]",
            "number",
            "environment: [\"COUNT=123\"]",
        ),
        (
            "command: [echo, 123]",
            "services.app.command[1]",
            "number",
            "command: [echo, \"123\"]",
        ),
        (
            "entrypoint: true",
            "services.app.entrypoint",
            "bool",
            "entrypoint: \"true\"",
        ),
        (
            "env_file: [123]",
            "services.app.env_file[0]",
            "number",
            "env_file: []",
        ),
        (
            "prepare: {env: {COUNT: 123}}",
            "services.app.prepare.env.COUNT",
            "number",
            "prepare: {env: {COUNT: \"123\"}}",
        ),
    ];
    for (invalid, field, got, corrected) in cases {
        let spec = write_spec(
            tmpdir.path(),
            &format!("services:\n  app:\n    image: alpine:3.20\n    {invalid}\n"),
        );
        let error = ComposeSpec::load_with_interpolation_vars(&spec, &BTreeMap::new())
            .expect_err("invalid authoring value");
        assert!(format!("{error:#}").contains(&spec.display().to_string()));
        let Some(SpecError::InvalidAuthoringType {
            field: actual,
            got: actual_got,
            ..
        }) = error.downcast_ref::<SpecError>()
        else {
            panic!("expected typed authoring error for {invalid}: {error:#}");
        };
        assert_eq!(actual, field);
        assert_eq!(actual_got, got);
        assert!(!format!("{error:#}").contains("untagged enum"));
        let spec = write_spec(
            tmpdir.path(),
            &format!("services:\n  app:\n    image: alpine:3.20\n    {corrected}\n"),
        );
        ComposeSpec::load_with_interpolation_vars(&spec, &BTreeMap::new())
            .unwrap_or_else(|error| panic!("suggested correction {corrected} failed: {error:#}"));
    }
}

#[test]
fn descriptive_type_errors_preserve_valid_null_tagged_and_command_forms() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for fragment in [
        "command: null",
        "command: !!str 123",
        "command: [echo, !!str 123]",
        "command: echo hello",
        "environment: null",
        "environment: {ENABLED: !!str true}",
        "environment: [\"VALUE=hello\"]",
        "env_file: null",
    ] {
        let spec = write_spec(
            tmpdir.path(),
            &format!("services:\n  app:\n    image: alpine:3.20\n    {fragment}\n"),
        );
        ComposeSpec::load_with_interpolation_vars(&spec, &BTreeMap::new())
            .unwrap_or_else(|error| panic!("accepted form {fragment} changed: {error:#}"));
    }
}

#[test]
fn unrelated_env_fields_keep_their_actual_string_or_mapping_contracts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (prefix, reason) in [
        ("secrets: {MY_TOKEN: {env: true}}\n", "expected a string"),
        ("slurm: {env: 123}\n", "expected a map"),
    ] {
        let spec = write_spec(
            tmpdir.path(),
            &format!("{prefix}services:\n  app:\n    image: alpine:3.20\n"),
        );
        let error = ComposeSpec::load_with_interpolation_vars(&spec, &BTreeMap::new())
            .expect_err("invalid field type");
        let message = format!("{error:#}");
        assert!(message.contains(reason), "{message}");
        assert!(!message.contains("KEY=VALUE"));
        assert!(!matches!(
            error.downcast_ref::<SpecError>(),
            Some(SpecError::InvalidAuthoringType { .. })
        ));
    }
}

#[test]
fn missing_variables_name_file_service_and_environment_key_without_echoing_values() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for expression in ["prefix-$AUTHORING_MISSING", "prefix-${AUTHORING_MISSING}"] {
        let spec = write_spec(
            tmpdir.path(),
            &format!(
                "services:\n  app:\n    image: alpine:3.20\n    environment:\n      DATA_ROOT: {expression}\n"
            ),
        );
        let error = ComposeSpec::load_with_interpolation_vars(&spec, &BTreeMap::new())
            .expect_err("missing variable");
        let message = format!("{error:#}");
        assert!(message.contains(&spec.display().to_string()));
        assert!(message.contains("service 'app'"));
        assert!(message.contains("environment key 'DATA_ROOT'"));
        assert!(message.contains("missing variable 'AUTHORING_MISSING'"));
        assert!(
            !message.contains("prefix-"),
            "must not echo the containing value"
        );
        let help = error
            .downcast_ref::<SpecError>()
            .expect("typed missing variable")
            .help()
            .expect("help")
            .to_string();
        assert!(help.contains(".env next to the compose file"));
        assert!(help.contains("${AUTHORING_MISSING:-default}"));
        ComposeSpec::load_with_interpolation_vars(
            &spec,
            &BTreeMap::from([("AUTHORING_MISSING".into(), "/shared/data".into())]),
        )
        .expect("supplying the missing variable repairs the spec");
    }
}

#[test]
fn referenced_variables_follow_effective_inheritance_and_leaf_overrides() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(tmpdir.path().join("base.yaml"), "services:\n  app:\n    image: alpine:3.20\n    environment:\n      INHERITED: ${BASE_VALUE}\n      REPLACED: ${UNUSED_BASE_VALUE}\n").expect("base");
    fs::write(tmpdir.path().join("template.yaml"), "services:\n  task:\n    image: alpine:3.20\n    environment:\n      TEMPLATE: ${TEMPLATE_VALUE}\n").expect("template");
    let path = write_spec(
        tmpdir.path(),
        "extends: base.yaml\nservices:\n  app:\n    environment:\n      REPLACED: ${LEAF_VALUE}\n  worker:\n    extends:\n      file: template.yaml\n      service: task\n",
    );
    let referenced = referenced_variables(&path, &BTreeMap::new()).expect("resolved references");
    assert_eq!(
        referenced,
        BTreeSet::from([
            "BASE_VALUE".into(),
            "LEAF_VALUE".into(),
            "TEMPLATE_VALUE".into()
        ])
    );
}

#[test]
fn referenced_variables_skip_literal_shell_bodies_but_keep_exec_and_environment_inputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base = tmpdir.path().join("base.yaml");
    fs::write(
        &base,
        r#"services:
  app:
    image: alpine:3.20
    command: echo ${NAME:=fallback} $HOME
    entrypoint: ${SHELL:-sh}
    environment:
      command: ${ENV_COMMAND}
  scripted:
    image: alpine:3.20
    script: |
      echo ${OTHER:=fallback} $HOME
  exec:
    image: alpine:3.20
    command: [echo, "${ARGV_INPUT}"]
"#,
    )
    .expect("base");
    let leaf = write_spec(tmpdir.path(), "extends: base.yaml\n");
    let vars = BTreeMap::from([
        ("ENV_COMMAND".into(), "hello".into()),
        ("ARGV_INPUT".into(), "world".into()),
    ]);
    for path in [&base, &leaf] {
        ComposeSpec::load_with_interpolation_vars(path, &vars).expect("valid shell syntax");
        assert_eq!(
            referenced_variables(path, &vars).expect("referenced inputs"),
            BTreeSet::from(["ENV_COMMAND".into(), "ARGV_INPUT".into()])
        );
    }
}

/// Returns the `pub <name>:` field names declared in the struct that opens with
/// `marker`, stopping at the struct's closing brace. Used by the
/// `effective_config` drift guard below.
fn struct_field_names(source: &str, marker: &str) -> Vec<String> {
    let start = source
        .find(marker)
        .unwrap_or_else(|| panic!("struct marker not found: {marker}"));
    let body = &source[start + marker.len()..];
    let mut names = Vec::new();
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed == "}" {
            break;
        }
        if let Some(rest) = trimmed.strip_prefix("pub ")
            && let Some(colon) = rest.find(':')
        {
            let name = &rest[..colon];
            if !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                names.push(name.to_string());
            }
        }
    }
    names
}

/// Returns true when `body` reads `<prefix><field>` as a whole field access
/// (the following character is not a word character), so `gpus` does not match
/// inside `gpus_per_node`.
fn references_field(body: &str, prefix: &str, field: &str) -> bool {
    let needle = format!("{prefix}{field}");
    let mut from = 0;
    while let Some(idx) = body[from..].find(&needle) {
        let end = from + idx + needle.len();
        let boundary = body[end..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
        if boundary {
            return true;
        }
        from = end;
    }
    false
}

/// Extracts the brace-delimited pattern body of `let <struct_name> { ... } =`
/// inside `body`, ensuring exhaustive destructuring with zero `..` wildcards.
fn destructuring_pattern<'a>(body: &'a str, struct_name: &str) -> &'a str {
    let marker = format!("let {struct_name} {{");
    let start = body
        .find(&marker)
        .unwrap_or_else(|| panic!("expected exhaustive destructuring `{marker} ... }}`"))
        + marker.len();
    let rest = &body[start..];
    let end = rest
        .find('}')
        .unwrap_or_else(|| panic!("unterminated destructuring for {struct_name}"));
    let pattern = &rest[..end];
    assert!(
        !pattern.contains(".."),
        "destructuring of {struct_name} must be exhaustive (no `..` wildcard), found: {pattern}"
    );
    pattern
}

/// Returns true when `pattern` ignores `field` via `field: _`.
fn destructuring_ignores_field(pattern: &str, field: &str) -> bool {
    pattern.split(',').any(|entry| {
        let trimmed = entry.trim();
        let Some((name, binding)) = trimmed.split_once(':') else {
            return false;
        };
        name.trim() == field && binding.trim() == "_"
    })
}

#[test]
fn effective_config_maps_every_slurm_field_with_no_silent_drop() {
    // Drift guard. `effective_config` destructures `SlurmConfig` and
    // `ServiceSlurmConfig` exhaustively (zero `..` wildcards), so the compiler
    // forces every newly added field to appear in the destructuring pattern.
    // This guard additionally pins that no non-exempt field is silently bound
    // to `_` instead of mapped into `EffectiveSlurmConfig` /
    // `EffectiveServiceSlurmConfig`.
    let effective_source = fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/spec/effective.rs"
    ))
    .expect("effective source");
    let allocation_source = fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/spec/slurm/allocation.rs"
    ))
    .expect("slurm allocation source");
    let service_source = fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/spec/slurm/service.rs"
    ))
    .expect("slurm service source");
    let body = {
        let impl_start = effective_source
            .find("impl ComposeSpec {")
            .expect("ComposeSpec impl present");
        let after_impl = &effective_source[impl_start..];
        let start = after_impl
            .find("pub fn effective_config(")
            .expect("effective_config present");
        let rest = &after_impl[start..];
        // The method body closes at the first 4-space-indented `}` (impl method).
        let end = rest.find("\n    }\n").map_or(rest.len(), |i| i + 6);
        rest[..end].to_string()
    };

    let slurm_pattern = destructuring_pattern(&body, "SlurmConfig");
    let service_pattern = destructuring_pattern(&body, "ServiceSlurmConfig");

    // Excluded from the materialized snapshot on purpose:
    //  - software_env: #[serde(skip)] internal field, surfaced at the spec level.
    //  - cache_dir:    replaced by the resolved `cache_dir` parameter.
    let slurm_exempt = ["software_env", "cache_dir"];
    for field in struct_field_names(&allocation_source, "pub struct SlurmConfig {") {
        if slurm_exempt.contains(&field.as_str()) {
            continue;
        }
        assert!(
            !destructuring_ignores_field(slurm_pattern, &field),
            "effective_config ignores slurm.{field}: map it into EffectiveSlurmConfig, \
             or add it to slurm_exempt if it is intentionally excluded from `config`"
        );
        assert!(
            references_field(&body, &format!("{field}:"), "")
                || references_field(&body, "", &field),
            "effective_config drops slurm.{field}"
        );
    }

    //  - software_env: #[serde(skip)] internal field.
    //  - failure_policy: derived from the normalized failure policies, not the raw field.
    let service_exempt = ["software_env", "failure_policy"];
    for field in struct_field_names(&service_source, "pub struct ServiceSlurmConfig {") {
        if service_exempt.contains(&field.as_str()) {
            continue;
        }
        assert!(
            !destructuring_ignores_field(service_pattern, &field),
            "effective_config ignores per-service slurm.{field}: map it into \
             EffectiveServiceSlurmConfig, or add it to service_exempt if intentional"
        );
    }
}

#[test]
fn effective_config_preserves_and_omits_enroot_temp_dir() {
    let vars = BTreeMap::from([("USER".to_string(), "alice".to_string())]);
    let spec_with_temp = ComposeSpec::load_with_interpolation_vars_from_str(
        Path::new("compose.yaml"),
        r#"
services:
  app:
    image: alpine:3.20
    command: [echo, hi]
slurm:
  enroot_temp_dir: /tmp/${USER}-enroot
"#,
        &vars,
    )
    .expect("load spec with enroot_temp_dir");
    let effective = spec_with_temp
        .effective_config(Path::new("/shared/cache"), &BTreeMap::new())
        .expect("effective config");
    assert_eq!(
        effective.slurm.enroot_temp_dir.as_deref(),
        Some("/tmp/alice-enroot")
    );
    let json = serde_json::to_value(&effective).expect("serialize effective json");
    assert_eq!(
        json["slurm"]["enroot_temp_dir"],
        serde_json::json!("/tmp/alice-enroot")
    );
    let round_tripped: EffectiveComposeConfig =
        serde_norway::from_str(&serde_norway::to_string(&effective).expect("yaml"))
            .expect("deserialize yaml");
    assert_eq!(
        round_tripped.slurm.enroot_temp_dir.as_deref(),
        Some("/tmp/alice-enroot")
    );

    let spec_without_temp = ComposeSpec::load_with_interpolation_vars_from_str(
        Path::new("compose.yaml"),
        "services:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
        &vars,
    )
    .expect("load spec without enroot_temp_dir");
    let effective_unset = spec_without_temp
        .effective_config(Path::new("/shared/cache"), &BTreeMap::new())
        .expect("effective config unset");
    assert_eq!(effective_unset.slurm.enroot_temp_dir, None);
    let json_unset = serde_json::to_value(&effective_unset).expect("serialize unset json");
    assert!(
        json_unset["slurm"].get("enroot_temp_dir").is_none(),
        "unset enroot_temp_dir must be omitted from serialized config: {json_unset}"
    );
}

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
fn load_minimal_spec_uses_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
name: demo
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    assert_eq!(spec.name.as_deref(), Some("demo"));
    assert_eq!(spec.services.len(), 1);
    assert!(spec.slurm.cache_dir.is_none());
    let service = spec.services.get("app").expect("service");
    assert!(service.command.is_none());
    assert!(service.volumes.is_empty());
}

#[test]
fn effective_config_is_stable_across_input_service_ordering() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let first = write_spec(
        tmpdir.path(),
        r#"
name: demo
services:
  api:
    image: redis:7
    environment:
      LOG_LEVEL: info
  worker:
    image: python:3.11-slim
    depends_on:
      - api
    command: python -m worker
"#,
    );
    let second = tmpdir.path().join("compose-reordered.yaml");
    fs::write(
        &second,
        r#"
name: demo
services:
  worker:
    image: python:3.11-slim
    command: python -m worker
    depends_on:
      - api
  api:
    environment:
      LOG_LEVEL: info
    image: redis:7
"#,
    )
    .expect("write reordered");

    let first_config = ComposeSpec::load(&first)
        .expect("first load")
        .effective_config(&tmpdir.path().join("cache"), &BTreeMap::new())
        .expect("first effective config");
    let second_config = ComposeSpec::load(&second)
        .expect("second load")
        .effective_config(&tmpdir.path().join("cache"), &BTreeMap::new())
        .expect("second effective config");
    let first_json = serde_json::to_value(&first_config).expect("first json");
    let second_json = serde_json::to_value(&second_config).expect("second json");
    assert_eq!(first_json, second_json);
}

#[test]
fn rejects_build_with_actionable_message() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    build: .
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(err.to_string().contains("unsupported key 'build'"));
    assert!(
        err.downcast_ref::<SpecError>()
            .is_some_and(|se| { se.help().is_some_and(|h| h.to_string().contains("prepare")) })
    );
}

#[test]
fn rejects_ports_with_actionable_message() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    ports:
      - "6379:6379"
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(err.to_string().contains("unsupported key 'ports'"));
}

#[test]
fn rejects_unknown_service_key() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    mystery: true
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(err.to_string().contains("unsupported key 'mystery'"));
}

/// Loads a spec that sets `slurm.<field>` on a service, asserts the guard fires
/// with a teaching error (not serde's opaque unknown-field error), and returns the
/// downcast `SpecError`'s help text for further assertions.
fn expect_service_x_slurm_routing_help(field: &str) -> String {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        &format!(
            r#"
services:
  worker:
    image: redis:7
    slurm:
      {field}: some-value
"#
        ),
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    let message = err.to_string();
    assert!(
        message.contains(&format!("unsupported key 'slurm.{field}'")),
        "expected teaching error for slurm.{field}, got: {message}"
    );
    // Must be the guard, not serde's deny_unknown_fields firing after typed parse.
    assert!(
        !message.contains("unknown field") && !message.contains("failed to deserialize"),
        "guard must pre-empt serde's opaque error, got: {message}"
    );
    err.downcast_ref::<SpecError>()
        .expect("SpecError")
        .help()
        .expect("help text")
        .to_string()
}

#[test]
fn rejects_service_x_slurm_partition_with_teaching_error() {
    let help = expect_service_x_slurm_routing_help("partition");
    assert!(
        help.contains("service 'worker' sets slurm.partition"),
        "{help}"
    );
    assert!(help.contains("one partition/account/qos"), "{help}");
    assert!(help.contains("separate compose files"), "{help}");
    assert!(!help.contains("hetjob"), "{help}");
}

#[test]
fn rejects_service_x_slurm_qos_with_teaching_error() {
    let help = expect_service_x_slurm_routing_help("qos");
    assert!(help.contains("service 'worker' sets slurm.qos"), "{help}");
    assert!(help.contains("one partition/account/qos"), "{help}");
    assert!(help.contains("separate compose files"), "{help}");
    assert!(!help.contains("hetjob"), "{help}");
}

#[test]
fn rejects_service_x_slurm_account_with_teaching_error() {
    let help = expect_service_x_slurm_routing_help("account");
    assert!(
        help.contains("service 'worker' sets slurm.account"),
        "{help}"
    );
    assert!(help.contains("one partition/account/qos"), "{help}");
    assert!(help.contains("separate compose files"), "{help}");
    assert!(!help.contains("hetjob"), "{help}");
}

#[test]
fn rejects_service_x_slurm_partition_inherited_via_extends() {
    // The guard runs on the extends-merged YAML. The offending slurm.partition
    // lives only in an external base file, so the sole service in the root spec is
    // `worker` and it acquires the field purely through the merge — proving the
    // guard fires post-merge, not just on a literal per-service key.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  base:
    image: redis:7
    slurm:
      partition: gpu
"#,
    )
    .expect("write base");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  worker:
    extends:
      file: base.yaml
      service: base
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    let message = err.to_string();
    assert!(
        message.contains("service 'worker'"),
        "expected the guard to name the inheriting service, got: {message}"
    );
    assert!(
        message.contains("unsupported key 'slurm.partition'"),
        "expected the guard to fire post-merge, got: {message}"
    );
}

#[test]
fn top_level_x_slurm_partition_qos_account_still_accepted() {
    // Negative control: the guard must only descend into per-service slurm.
    // Top-level x-slurm legitimately owns partition/qos/account.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  partition: gpu
  qos: high
  account: proj-42
services:
  worker:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("top-level allocation fields load");
    assert_eq!(spec.slurm.partition.as_deref(), Some("gpu"));
    assert_eq!(spec.slurm.qos.as_deref(), Some("high"));
    assert_eq!(spec.slurm.account.as_deref(), Some("proj-42"));
}

#[test]
fn service_hooks_accept_shorthand_and_explicit_context() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  trainer:
    image: trainer:latest
    command: python train.py
    slurm:
      prologue: |
        module load cuda/12.1
        nvidia-smi
      epilogue:
        context: container
        script: |
          tar czf /shared/logs-${SLURM_JOB_ID}.tar.gz /hpc-compose/job/logs
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load spec");
    let service = spec.services.get("trainer").expect("trainer");
    let prologue = service.slurm.prologue.as_ref().expect("prologue");
    assert_eq!(prologue.context, ServiceHookContext::Host);
    assert!(prologue.script.contains("module load cuda/12.1"));
    let epilogue = service.slurm.epilogue.as_ref().expect("epilogue");
    assert_eq!(epilogue.context, ServiceHookContext::Container);
    assert!(epilogue.script.contains("${SLURM_JOB_ID}"));
}

#[test]
fn service_event_hooks_accept_restart_and_window_exhausted() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  trainer:
    image: trainer:latest
    command: python train.py
    slurm:
      hooks:
        - on: restart
          script: |
            echo "restart ${SLURM_JOB_ID}"
        - on: window_exhausted
          context: host
          script: |
            echo window
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load spec");
    let service = spec.services.get("trainer").expect("trainer");
    assert_eq!(service.slurm.hooks.len(), 2);
    assert_eq!(service.slurm.hooks[0].on, ServiceHookEvent::Restart);
    assert_eq!(service.slurm.hooks[0].context, ServiceHookContext::Host);
    assert!(service.slurm.hooks[0].script.contains("${SLURM_JOB_ID}"));
    assert_eq!(service.slurm.hooks[1].on, ServiceHookEvent::WindowExhausted);

    let effective = spec
        .effective_config(&tmpdir.path().join("cache"), &BTreeMap::new())
        .expect("effective config");
    let json = serde_json::to_value(effective).expect("effective json");
    assert_eq!(
        json["services"]["trainer"]["slurm"]["hooks"][0]["on"],
        "restart"
    );
    assert_eq!(
        json["services"]["trainer"]["slurm"]["hooks"][1]["context"],
        "host"
    );
}

#[test]
fn service_hooks_reject_empty_scripts_and_unknown_fields() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let empty = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      prologue: ""
"#,
    );
    let err = ComposeSpec::load(&empty).expect_err("empty hook should fail");
    assert!(err.to_string().contains("slurm.prologue"));
    assert!(err.to_string().contains("must not be empty"));

    let unknown = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      epilogue:
        script: echo done
        where: host
"#,
    );
    let err = ComposeSpec::load(&unknown).expect_err("unknown hook field should fail");
    let message = err.to_string();
    assert!(
        message.contains("failed to deserialize spec") || message.contains("unknown field"),
        "unexpected error: {message}"
    );
}

#[test]
fn service_event_hooks_reject_invalid_declarations() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let empty = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      hooks:
        - on: restart
          script: ""
"#,
    );
    let err = ComposeSpec::load(&empty).expect_err("empty event hook should fail");
    assert!(err.to_string().contains("slurm.hooks[0]"));
    assert!(err.to_string().contains("must not be empty"));

    let unknown = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      hooks:
        - on: first_failure
          script: echo first
"#,
    );
    let err = ComposeSpec::load(&unknown).expect_err("unknown event should fail");
    assert!(
        err.to_string().contains("failed to deserialize spec")
            || err.to_string().contains("unknown variant"),
        "unexpected error: {err}"
    );

    let container = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      hooks:
        - on: restart
          context: container
          script: echo restart
"#,
    );
    let err = ComposeSpec::load(&container).expect_err("container event hook should fail");
    assert!(err.to_string().contains("slurm.hooks[0].context"));
    assert!(err.to_string().contains("must be host"));
}

#[test]
fn rejects_non_mapping_root() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(tmpdir.path(), "- not-a-mapping\n");
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(
        err.to_string().contains("'root' must be a mapping"),
        "{err}"
    );
}

#[test]
fn rejects_missing_services() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(tmpdir.path(), "name: demo\n");
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(err.to_string().contains("top-level 'services'"));
}

#[test]
fn spec_version_accepts_v2_and_rejects_mismatches() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    for body in [
        "services:\n  app:\n    image: redis:7\n",
        "version: \"2\"\nservices:\n  app:\n    image: redis:7\n",
        "version: 2\nservices:\n  app:\n    image: redis:7\n",
    ] {
        let path = write_spec(tmpdir.path(), body);
        ComposeSpec::load(&path).unwrap_or_else(|err| panic!("v2 should load: {err:#}"));
    }

    let v1 = write_spec(
        tmpdir.path(),
        "version: \"1\"\nservices:\n  app:\n    image: redis:7\n",
    );
    let err = ComposeSpec::load(&v1).expect_err("v1 should fail");
    let message = err.to_string();
    let help = err
        .downcast_ref::<SpecError>()
        .and_then(|error| error.help())
        .expect("version help")
        .to_string();
    assert_eq!(
        message,
        "unsupported hpc-compose spec version '1'; this build supports version '2'"
    );
    assert!(help.contains("lint --migrate"), "got: {help}");
    assert!(!message.contains("lint --migrate"));

    let compose_version = write_spec(
        tmpdir.path(),
        "version: \"3.9\"\nservices:\n  app:\n    image: redis:7\n",
    );
    let err = ComposeSpec::load(&compose_version).expect_err("compose version should fail");
    let help = err
        .downcast_ref::<SpecError>()
        .and_then(|error| error.help())
        .expect("version help")
        .to_string();
    assert!(help.contains("Docker Compose version"));
    assert!(help.contains("version: \"2\""));

    for (body, expected_kind) in [
        (
            "version: true\nservices:\n  app:\n    image: redis:7\n",
            "bool",
        ),
        (
            "version: [1]\nservices:\n  app:\n    image: redis:7\n",
            "sequence",
        ),
        (
            "version:\n  major: 1\nservices:\n  app:\n    image: redis:7\n",
            "mapping",
        ),
    ] {
        let path = write_spec(tmpdir.path(), body);
        let err = ComposeSpec::load(&path).expect_err("invalid version shape");
        let message = err.to_string();
        assert_eq!(
            message,
            format!("top-level 'version' must be string \"2\" or integer 2, got {expected_kind}")
        );
    }
}

#[test]
fn environment_list_requires_key_value_pairs() {
    let env = EnvironmentSpec::List(vec!["GOOD=1".into(), "BROKEN".into()]);
    let err = env.to_pairs().expect_err("should fail");
    assert!(err.to_string().contains("KEY=VALUE"));
}

#[test]
fn service_environment_rejects_unsafe_variable_names() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    environment:
      BAD-NAME: value
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(
        err.to_string()
            .contains("service 'app' environment.BAD-NAME")
    );
}

#[test]
fn ascii_identifier_policy_preserves_spec_environment_diagnostics() {
    let field = "service 'app' environment";
    for &(name, expected_valid) in crate::domain::ASCII_IDENTIFIER_NAME_CASES {
        let result = validate_safe_env_name(name, field);
        if expected_valid {
            result.unwrap_or_else(|error| panic!("name {name:?} should be valid: {error}"));
        } else {
            let expected = if name.is_empty() {
                format!("{field} contains an empty environment variable name")
            } else {
                format!("{field}.{name} is not a safe environment variable name")
            };
            assert_eq!(
                result.expect_err("invalid environment name").to_string(),
                expected,
                "name {name:?}"
            );
        }
    }
}

#[test]
fn prepare_environment_rejects_unsafe_variable_names() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    prepare:
      env:
        BAD-NAME: value
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(
        err.to_string()
            .contains("service 'app' prepare.env.BAD-NAME")
    );
}

#[test]
fn legacy_x_enroot_is_rejected_with_migration_hint() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    x-enroot:
      prepare:
        commands: ["echo hi"]
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("v2 rejects x-enroot");
    assert!(err.to_string().contains("unsupported key 'x-enroot'"));
    let help = err
        .downcast_ref::<SpecError>()
        .and_then(|se| se.help())
        .expect("help")
        .to_string();
    assert!(
        help.contains("prepare") && help.contains("lint --migrate"),
        "{help}"
    );
}

#[test]
fn software_env_accepts_shorthand_object_and_effective_config_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let env_file = tmpdir.path().join(".env");
    fs::write(
        &env_file,
        "CUDA_MODULE=cuda/12.4\nSPACK_VIEW=/shared/spack/views/ml\n",
    )
    .expect("env");
    let path = write_spec(
        tmpdir.path(),
        r#"
modules:
  - ${CUDA_MODULE}
  - openmpi/5
spack: ${SPACK_VIEW}
slurm:
  env:
    HDF5_USE_FILE_LOCKING: "FALSE"
services:
  app:
    image: python:3.11-slim
    modules:
      purge: false
      load:
        - netcdf/4.9
    slurm:
      env:
        HDF5_USE_FILE_LOCKING: "TRUE"
        OMP_NUM_THREADS: "8"
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load spec");
    assert_eq!(
        spec.software_env().modules.load,
        vec!["cuda/12.4", "openmpi/5"]
    );
    assert_eq!(
        spec.software_env()
            .spack
            .as_ref()
            .map(|spack| spack.view.as_str()),
        Some("/shared/spack/views/ml")
    );
    assert_eq!(spec.slurm.software_env, spec.software_env());
    let service = spec.services.get("app").expect("app service");
    assert_eq!(service.software_env().modules.load, vec!["netcdf/4.9"]);
    assert_eq!(service.slurm.software_env, service.software_env());

    let effective = spec
        .effective_config(&tmpdir.path().join("cache"), &BTreeMap::new())
        .expect("effective config");
    assert_eq!(
        effective
            .slurm
            .env
            .get("HDF5_USE_FILE_LOCKING")
            .map(String::as_str),
        Some("FALSE")
    );
    assert_eq!(
        effective
            .services
            .get("app")
            .and_then(|service| service.slurm.env.get("OMP_NUM_THREADS"))
            .map(String::as_str),
        Some("8")
    );
}

#[test]
fn script_modules_and_command_normalization_work() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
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
"#,
    );
    let vars = BTreeMap::from([
        ("CUDA_VERSION".to_string(), "12.4".to_string()),
        ("NETCDF_VERSION".to_string(), "4.9".to_string()),
        ("TOKEN".to_string(), "expanded".to_string()),
    ]);
    let spec = ComposeSpec::load_with_interpolation_vars(&path, &vars).expect("load spec");
    assert!(spec.services.contains_key("single"));
    assert_eq!(spec.software_env().modules.load, vec!["cuda/12.4"]);
    assert_eq!(
        spec.services
            .get("single")
            .and_then(|service| service.command.as_ref())
            .and_then(CommandSpec::as_string),
        Some("echo ${TOKEN}")
    );
    assert_eq!(
        spec.services
            .get("list")
            .and_then(|service| service.command.as_ref())
            .and_then(CommandSpec::as_vec),
        Some(&["echo".to_string(), "expanded".to_string()][..])
    );
    let scripted = spec.services.get("scripted").expect("scripted");
    assert_eq!(
        scripted.command.as_ref().and_then(CommandSpec::as_vec),
        Some(
            &[
                "/bin/sh".to_string(),
                "-lc".to_string(),
                "echo ${TOKEN}\npython train.py\n".to_string()
            ][..]
        )
    );
    assert_eq!(scripted.software_env().modules.load, vec!["netcdf/4.9"]);
}

#[test]
fn root_extends_merges_before_validation_and_normalization() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
name: base
slurm:
  mem: 8G
services:
  app:
    image: redis:7
    environment:
      BASE: yes
    volumes:
      - /shared/base:/data
      - /shared/keep:/keep:ro
"#,
    )
    .expect("base");
    let child = write_spec(
        tmpdir.path(),
        r#"
extends: base.yaml
name: child
slurm:
  cpus_per_task: 4
services:
  app:
    command: echo child
    environment:
      CHILD: yes
    volumes:
      - /shared/child:/data
      - /tmp/logs:/logs
"#,
    );

    let spec = ComposeSpec::load(&child).expect("load extended spec");
    assert_eq!(spec.name.as_deref(), Some("child"));
    assert_eq!(spec.slurm.mem.as_deref(), Some("8G"));
    assert_eq!(spec.slurm.cpus_per_task, Some(4));
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo child")
    );
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![
            ("BASE".to_string(), "yes".to_string()),
            ("CHILD".to_string(), "yes".to_string())
        ]
    );
    assert_eq!(
        app.volumes,
        vec![
            "/shared/child:/data".to_string(),
            "/shared/keep:/keep:ro".to_string(),
            "/tmp/logs:/logs".to_string()
        ]
    );

    let child_override = write_spec(
        tmpdir.path(),
        r#"
extends: base.yaml
services:
  app:
    command: echo override-child
"#,
    );
    let spec = ComposeSpec::load(&child_override).expect("load child override");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo override-child")
    );
}

#[test]
fn service_extends_supports_same_file_and_external_file_shorthand() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("service-base.yaml"),
        r#"
services:
  worker:
    image: redis:7
    command: echo external
    slurm:
      cpus_per_task: 2
"#,
    )
    .expect("external base");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  base:
    image: alpine:3
    environment:
      SHARED: "1"
  app:
    extends: base
    command: echo app
  worker:
    extends: service-base.yaml
    command: echo child
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load extended services");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("alpine:3"));
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![("SHARED".to_string(), "1".to_string())]
    );
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo app")
    );
    let worker = spec.services.get("worker").expect("worker");
    assert_eq!(worker.image.as_deref(), Some("redis:7"));
    assert_eq!(
        worker.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo child")
    );
    assert_eq!(worker.slurm.cpus_per_task, Some(2));
}

#[test]
fn service_extends_mapping_can_select_external_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  template:
    image: redis:7
    command: echo template
"#,
    )
    .expect("base");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    extends:
      file: base.yaml
      service: template
    command: echo app
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load mapping extends");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo app")
    );
}

#[test]
fn recursive_extends_and_cycle_errors_are_reported() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  app:
    image: redis:7
"#,
    )
    .expect("base");
    fs::write(
        tmpdir.path().join("mid.yaml"),
        r#"
extends: base.yaml
services:
  app:
    command: echo mid
"#,
    )
    .expect("mid");
    let child = write_spec(
        tmpdir.path(),
        r#"
extends: mid.yaml
services:
  app:
    environment:
      CHILD: yes
"#,
    );
    let spec = ComposeSpec::load(&child).expect("recursive extends");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo mid")
    );

    fs::write(
        tmpdir.path().join("cycle-a.yaml"),
        "extends: cycle-b.yaml\nservices:\n  app:\n    image: redis:7\n",
    )
    .expect("cycle a");
    fs::write(
        tmpdir.path().join("cycle-b.yaml"),
        "extends: cycle-a.yaml\nservices:\n  app:\n    image: redis:7\n",
    )
    .expect("cycle b");
    let err = ComposeSpec::load(&tmpdir.path().join("cycle-a.yaml")).expect_err("cycle");
    assert!(format!("{err:#}").contains("extends cycle"));

    let service_cycle = write_spec(
        tmpdir.path(),
        r#"
services:
  a:
    extends: b
  b:
    extends: a
"#,
    );
    let err = ComposeSpec::load(&service_cycle).expect_err("service cycle");
    assert!(err.to_string().contains("service extends cycle"));
}

#[test]
fn extends_reports_missing_files_and_services() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_file = write_spec(
        tmpdir.path(),
        r#"
extends: missing.yaml
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&missing_file).expect_err("missing file");
    assert!(format!("{err:#}").contains("failed to load"));

    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  other:
    image: redis:7
"#,
    )
    .expect("base");
    let missing_service = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    extends:
      file: base.yaml
      service: template
"#,
    );
    let err = ComposeSpec::load(&missing_service).expect_err("missing service");
    assert!(err.to_string().contains("was not found"));
}

#[test]
fn new_foundation_alias_conflicts_are_rejected() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let both_services = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
steps:
  other:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&both_services).expect_err("steps rejected in v2");
    assert!(err.to_string().contains("unsupported key 'steps'"));

    let script_command = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    command: echo hi
    script: echo hi
"#,
    );
    let err = ComposeSpec::load(&script_command).expect_err("script command conflict");
    assert!(err.to_string().contains("both script and command"));

    let script_entrypoint = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    entrypoint: /bin/sh
    script: echo hi
"#,
    );
    let err = ComposeSpec::load(&script_entrypoint).expect_err("script entrypoint conflict");
    assert!(err.to_string().contains("both script and entrypoint"));

    let empty_script = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    script: "   "
"#,
    );
    let err = ComposeSpec::load(&empty_script).expect_err("empty script");
    assert!(err.to_string().contains("script must not be empty"));
    let err = validate_service_script("bad\0script", "service 'app' script").expect_err("nul");
    assert!(err.to_string().contains("null bytes"));

    let root_modules_conflict = write_spec(
        tmpdir.path(),
        r#"
modules:
  - cuda/12
x-env:
  modules:
    - openmpi/5
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&root_modules_conflict).expect_err("root x-env rejected");
    assert!(err.to_string().contains("unsupported key 'x-env'"));

    let service_modules_conflict = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    modules:
      - cuda/12
    x-env:
      modules:
        - openmpi/5
"#,
    );
    let err = ComposeSpec::load(&service_modules_conflict).expect_err("service x-env rejected");
    assert!(err.to_string().contains("unsupported key 'x-env'"));
}

#[test]
fn depends_on_map_rejects_unsupported_condition() {
    let deps = DependsOnSpec::Map(BTreeMap::from([(
        "redis".into(),
        DependsOnConditionSpec {
            condition: Some("service_ready".into()),
        },
    )]));
    let err = deps.entries().expect_err("should fail");
    assert!(err.to_string().contains("service_completed_successfully"));
}

#[test]
fn depends_on_map_accepts_started_healthy_and_completed_successfully() {
    let deps = DependsOnSpec::Map(BTreeMap::from([
        (
            "redis".into(),
            DependsOnConditionSpec {
                condition: Some("service_started".into()),
            },
        ),
        (
            "db".into(),
            DependsOnConditionSpec {
                condition: Some("service_healthy".into()),
            },
        ),
        (
            "preprocess".into(),
            DependsOnConditionSpec {
                condition: Some("service_completed_successfully".into()),
            },
        ),
    ]));
    assert_eq!(
        deps.entries().expect("entries"),
        vec![
            ServiceDependency {
                name: "db".into(),
                condition: DependencyCondition::ServiceHealthy,
                implicit: false,
            },
            ServiceDependency {
                name: "preprocess".into(),
                condition: DependencyCondition::ServiceCompletedSuccessfully,
                implicit: false,
            },
            ServiceDependency {
                name: "redis".into(),
                condition: DependencyCondition::ServiceStarted,
                implicit: false,
            },
        ]
    );
}

#[test]
fn command_accessors_match_variants() {
    let string_cmd = CommandSpec::String("echo hi".into());
    assert!(string_cmd.is_string());
    assert_eq!(string_cmd.as_string(), Some("echo hi"));
    assert!(string_cmd.as_vec().is_none());

    let vec_cmd = CommandSpec::Vec(vec!["python".into(), "-m".into(), "main".into()]);
    assert!(!vec_cmd.is_string());
    assert!(vec_cmd.as_string().is_none());
    assert_eq!(
        vec_cmd.as_vec(),
        Some(&["python".to_string(), "-m".to_string(), "main".to_string()][..])
    );
}

#[test]
fn slurm_resource_count_validation_rejects_zero_for_all_first_class_counts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "top-level nodes",
            r#"
slurm:
  nodes: 0
services:
  app:
    image: redis:7
"#,
            "slurm.nodes",
        ),
        (
            "top-level ntasks",
            r#"
slurm:
  ntasks: 0
services:
  app:
    image: redis:7
"#,
            "slurm.ntasks",
        ),
        (
            "top-level ntasks_per_node",
            r#"
slurm:
  ntasks_per_node: 0
services:
  app:
    image: redis:7
"#,
            "slurm.ntasks_per_node",
        ),
        (
            "top-level cpus_per_task",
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
            "top-level gpus",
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
            "top-level gpus_per_node",
            r#"
slurm:
  gpus_per_node: 0
services:
  app:
    image: redis:7
"#,
            "slurm.gpus_per_node",
        ),
        (
            "top-level gpus_per_task",
            r#"
slurm:
  gpus_per_task: 0
services:
  app:
    image: redis:7
"#,
            "slurm.gpus_per_task",
        ),
        (
            "top-level cpus_per_gpu",
            r#"
slurm:
  cpus_per_gpu: 0
services:
  app:
    image: redis:7
"#,
            "slurm.cpus_per_gpu",
        ),
        (
            "service nodes",
            r#"
services:
  app:
    image: redis:7
    slurm:
      nodes: 0
"#,
            "service 'app' slurm.nodes",
        ),
        (
            "service ntasks",
            r#"
services:
  app:
    image: redis:7
    slurm:
      ntasks: 0
"#,
            "service 'app' slurm.ntasks",
        ),
        (
            "service ntasks_per_node",
            r#"
services:
  app:
    image: redis:7
    slurm:
      ntasks_per_node: 0
"#,
            "service 'app' slurm.ntasks_per_node",
        ),
        (
            "service cpus_per_task",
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
            "service gpus",
            r#"
services:
  app:
    image: redis:7
    slurm:
      gpus: 0
"#,
            "service 'app' slurm.gpus",
        ),
        (
            "service gpus_per_node",
            r#"
services:
  app:
    image: redis:7
    slurm:
      gpus_per_node: 0
"#,
            "service 'app' slurm.gpus_per_node",
        ),
        (
            "service gpus_per_task",
            r#"
services:
  app:
    image: redis:7
    slurm:
      gpus_per_task: 0
"#,
            "service 'app' slurm.gpus_per_task",
        ),
        (
            "service cpus_per_gpu",
            r#"
services:
  app:
    image: redis:7
    slurm:
      cpus_per_gpu: 0
"#,
            "service 'app' slurm.cpus_per_gpu",
        ),
        (
            "service mpi expected ranks",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
        expected_ranks: 0
"#,
            "service 'app' slurm.mpi.expected_ranks",
        ),
    ];

    for (label, body, expected_field) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject zero resource count"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected_field),
            "{label} should mention {expected_field}; got {text}"
        );
        assert!(
            text.contains("must be at least 1"),
            "{label} should preserve positive-count message; got {text}"
        );
    }
}

#[test]
fn slurm_raw_flag_conflicts_cover_notify_dependency_and_resource_aliases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "dependency id",
            r#"
slurm:
  dependency:
    id: "67890"
  submit_args:
    - "--dependency=afterok:67890"
services:
  app:
    image: redis:7
"#,
            "slurm.dependency cannot be combined with raw --dependency",
        ),
        (
            "dependency alias",
            r#"
slurm:
  dependency: singleton
  submit_args:
    - "--dependency singleton"
services:
  app:
    image: redis:7
"#,
            "slurm.dependency cannot be combined with raw --dependency",
        ),
        (
            "notify mail",
            r#"
slurm:
  notify:
    to: ops@example.com
  submit_args:
    - "--mail-type=END"
services:
  app:
    image: redis:7
"#,
            "slurm.notify cannot be combined with raw --mail-type/--mail-user",
        ),
        (
            "gpu bind",
            r#"
slurm:
  gpu_bind: closest
  submit_args:
    - "--gpu-bind=none"
services:
  app:
    image: redis:7
"#,
            "slurm.gpu_bind cannot be combined with raw --gpu-bind",
        ),
        (
            "service mem_per_gpu",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mem_per_gpu: 10G
      extra_srun_args:
        - "--mem-per-gpu=20G"
"#,
            "service 'app' slurm.mem_per_gpu cannot be combined with raw --mem-per-gpu",
        ),
        (
            "service distribution",
            r#"
services:
  app:
    image: redis:7
    slurm:
      distribution: block
      extra_srun_args:
        - "--distribution"
        - "cyclic"
"#,
            "service 'app' slurm.distribution cannot be combined with raw --distribution",
        ),
    ];

    for (label, body, expected) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject duplicate raw Slurm flag"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected),
            "{label} should mention {expected}; got {text}"
        );
    }
}

#[test]
fn slurm_raw_flag_conflicts_reject_short_array_alias() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  array: "0-3"
  submit_args:
    - "-a 0-7"
services:
  app:
    image: redis:7
"#,
    );

    let err = ComposeSpec::load(&path).expect_err("raw -a conflict");
    assert!(
        err.to_string()
            .contains("slurm.array cannot be combined with raw -a"),
        "{err:#}"
    );
}

#[test]
fn service_level_gres_and_extra_srun_args_reject_line_breaks() {
    // Regression: service-level gres / extra_srun_args were not sbatch-safe
    // validated (unlike the top-level gres / submit_args), so an interpolated
    // newline could split the rendered `#SBATCH --gres=` directive or srun line.
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let gres = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: redis:7\n    slurm:\n      gres: \"gpu:1\\nbad\"\n",
    );
    let err = ComposeSpec::load(&gres).expect_err("newline in service gres");
    assert!(
        format!("{err:#}").contains("slurm.gres must not contain line breaks"),
        "{err:#}"
    );

    let srun = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: redis:7\n    slurm:\n      extra_srun_args:\n        - \"--foo\\nbar\"\n",
    );
    let err = ComposeSpec::load(&srun).expect_err("newline in service extra_srun_args");
    assert!(
        format!("{err:#}").contains("slurm.extra_srun_args[0] must not contain line breaks"),
        "{err:#}"
    );
}

#[test]
fn header_strings_from_name_and_runtime_root_reject_line_breaks() {
    // Regression: top-level `name` (the job-name fallback) and
    // `slurm.runtime_root` (the default --output directory) reach the
    // #SBATCH header but were not checked, so a newline injected directives
    // such as '#SBATCH hetjob'.
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let name = write_spec(
        tmpdir.path(),
        "name: \"demo\\n#SBATCH hetjob\"\nservices:\n  app:\n    image: redis:7\n",
    );
    let err = ComposeSpec::load(&name).expect_err("newline in name");
    assert!(
        format!("{err:#}").contains("name must not contain line breaks"),
        "{err:#}"
    );

    let runtime_root = write_spec(
        tmpdir.path(),
        "slurm:\n  runtime_root: \"/shared/run\\r#SBATCH --nodes=1-4\"\nservices:\n  app:\n    image: redis:7\n",
    );
    let err = ComposeSpec::load(&runtime_root).expect_err("carriage return in runtime_root");
    assert!(
        format!("{err:#}").contains("slurm.runtime_root must not contain line breaks"),
        "{err:#}"
    );
}

#[test]
fn raw_flag_conflicts_ignore_longer_prefixes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  array: "0-3"
  gpu_bind: closest
  submit_args:
    - "--array-task-throttle=2"
    - "--gpu-bind-extra=debug"
services:
  app:
    image: redis:7
"#,
    );

    let spec = ComposeSpec::load(&path).expect("longer flag prefixes are not conflicts");
    assert_eq!(spec.slurm.array.as_deref(), Some("0-3"));
    assert_eq!(spec.slurm.submit_args.len(), 2);
}

#[test]
fn slurm_stage_scratch_and_burst_buffer_validation_rejects_invalid_paths_and_directives() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "scratch empty base",
            r#"
slurm:
  scratch:
    base: " "
    mount: /scratch
services:
  app:
    image: redis:7
"#,
            "slurm.scratch.base must not be empty",
        ),
        (
            "scratch relative mount",
            r#"
slurm:
  scratch:
    base: /scratch
    mount: scratch
services:
  app:
    image: redis:7
"#,
            "slurm.scratch.mount must be an absolute container path",
        ),
        (
            "stage-in empty source",
            r#"
slurm:
  stage_in:
    - from: " "
      to: /hpc-compose/job/input
services:
  app:
    image: redis:7
"#,
            "slurm.stage_in[0].from must not be empty",
        ),
        (
            "stage-out nul destination",
            "slurm:\n  stage_out:\n    - from: /hpc-compose/job/out\n      to: \"bad\\0path\"\nservices:\n  app:\n    image: redis:7\n",
            "slurm.stage_out[0].to must not contain null bytes",
        ),
        (
            "burst-buffer prefix",
            r##"
slurm:
  burst_buffer:
    directives:
      - "#BAD capacity=10G"
services:
  app:
    image: redis:7
"##,
            "slurm.burst_buffer.directives[0] must start with '#BB ' or '#DW '",
        ),
    ];

    for (label, body, expected) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject invalid staging config"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected),
            "{label} should mention {expected}; got {text}"
        );
    }
}

#[test]
fn stage_in_hf_uri_validation_rejects_missing_or_floating_rev() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "missing revision",
            r#"
slurm:
  stage_in:
    - to: /models/llama
      hf:
        repo: meta-llama/Llama-3.1-8B
        revision: " "
services:
  app:
    image: redis:7
"#,
            "slurm.stage_in[0].hf",
        ),
        (
            "floating ref main",
            r#"
slurm:
  stage_in:
    - to: /models/llama
      hf:
        repo: meta-llama/Llama-3.1-8B
        revision: main
services:
  app:
    image: redis:7
"#,
            "floating ref",
        ),
        (
            "both from and hf",
            r#"
slurm:
  stage_in:
    - from: /shared/in
      to: /models/llama
      hf:
        repo: meta-llama/Llama-3.1-8B
        revision: abc1234
services:
  app:
    image: redis:7
"#,
            "exactly one of 'from'",
        ),
        (
            "neither from nor hf",
            r#"
slurm:
  stage_in:
    - to: /models/llama
services:
  app:
    image: redis:7
"#,
            "must set either 'from'",
        ),
    ];

    for (label, body, expected) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject invalid hf stage_in"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected),
            "{label} should mention {expected}; got {text}"
        );
    }
}

#[test]
fn stage_in_hf_uri_validation_accepts_pinned_rev_and_preserves_path_mode() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // A pinned commit-SHA-shaped revision validates as a dataset.
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  stage_in:
    - to: /data/cifar
      hf:
        repo: org/cifar10
        revision: abc1234def5678
        kind: dataset
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("hf stage_in should validate");
    let entry = &spec.slurm.stage_in[0];
    assert!(entry.from.is_none());
    let hf = entry.hf.as_ref().expect("hf source");
    assert_eq!(hf.repo, "org/cifar10");
    assert_eq!(hf.revision, "abc1234def5678");
    assert_eq!(hf.kind, crate::spec::HfStageKind::Dataset);

    // A filesystem-path stage_in still validates and round-trips unchanged.
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  stage_in:
    - from: /shared/input
      to: /scratch/input
      mode: copy
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("path stage_in should validate");
    let entry = &spec.slurm.stage_in[0];
    assert_eq!(entry.from.as_deref(), Some("/shared/input"));
    assert_eq!(entry.to, "/scratch/input");
    assert!(entry.hf.is_none());
}

#[test]
fn slurm_notify_and_dependency_helpers_normalize_defaults_and_interpolate_ids() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  dependency:
    id: ${UPSTREAM_JOB:-67890}
    condition: afterok
    singleton: true
  notify:
    to: ${MAIL_TO:-ops@example.com}
services:
  app:
    image: redis:7
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load spec");
    assert!(spec.slurm.has_scheduler_dependency());
    assert_eq!(
        spec.slurm.dependency_cli_value().as_deref(),
        Some("afterok:67890,singleton")
    );
    assert_eq!(
        spec.slurm.notify_email_events(),
        vec![NotifyEvent::End, NotifyEvent::Fail]
    );
    assert_eq!(
        spec.slurm.notify_mail_type_value().as_deref(),
        Some("END,FAIL")
    );
    assert_eq!(spec.slurm.notify_email_recipient(), Some("ops@example.com"));
}

#[test]
fn service_placement_validation_rejects_selector_conflicts_and_invalid_bounds() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "missing selector",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement: {}
"#,
            "must set exactly one of node_range, node_count, node_percent, or share_with",
        ),
        (
            "conflicting selectors",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_range: "0"
        node_count: 1
"#,
            "must set exactly one of node_range, node_count, node_percent, or share_with",
        ),
        (
            "zero node count",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_count: 0
"#,
            "slurm.placement.node_count must be at least 1",
        ),
        (
            "percent too large",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_percent: 101
"#,
            "slurm.placement.node_percent must be between 1 and 100",
        ),
        (
            "start index with range",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        node_range: "0-1"
        start_index: 1
"#,
            "slurm.placement.start_index is only valid with node_count or node_percent",
        ),
        (
            "share with exclude",
            r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        share_with: other
        exclude: "0"
"#,
            "slurm.placement.share_with cannot be combined with start_index or exclude",
        ),
    ];

    for (label, body, expected) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject invalid placement"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected),
            "{label} should mention {expected}; got {text}"
        );
    }
}

#[test]
fn service_placement_rejects_blank_share_with() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    slurm:
      placement:
        share_with: " "
"#,
    );

    let err = ComposeSpec::load(&path).expect_err("blank share_with");
    assert!(
        err.to_string()
            .contains("slurm.placement.share_with must not be empty"),
        "{err:#}"
    );
}

#[test]
fn notify_empty_on_defaults_to_end_fail_and_all_collapses_to_all() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let default_events = write_spec(
        tmpdir.path(),
        r#"
slurm:
  notify:
    to: ops@example.com
    on: []
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&default_events).expect("default notify events");
    assert_eq!(
        spec.slurm.notify_email_events(),
        vec![NotifyEvent::End, NotifyEvent::Fail]
    );
    assert_eq!(
        spec.slurm.notify_mail_type_value().as_deref(),
        Some("END,FAIL")
    );

    let all_events = write_spec(
        tmpdir.path(),
        r#"
slurm:
  notify:
    to: ops@example.com
    on:
      - start
      - all
      - fail
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&all_events).expect("all notify events");
    assert_eq!(spec.slurm.notify_email_events(), vec![NotifyEvent::All]);
    assert_eq!(spec.slurm.notify_mail_type_value().as_deref(), Some("ALL"));
}

// --- richer mail events: canonical ordering, `all` modifier, serde renames,
// and the `array_tasks`-requires-`array` guard ---

#[test]
fn notify_email_events_apply_stable_canonical_order_and_dedupe_full_variant_set() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Every non-`all` token, scrambled and with duplicates, and `array` set so
    // the `array_tasks` guard is satisfied. Output must be canonical + deduped.
    let spec = write_spec(
        tmpdir.path(),
        r#"
slurm:
  array: "0-9"
  notify:
    to: ops@example.com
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
      - fail
      - array_tasks
      - start
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&spec).expect("full notify event set");
    assert_eq!(
        spec.slurm.notify_email_events(),
        vec![
            NotifyEvent::Start,
            NotifyEvent::End,
            NotifyEvent::Fail,
            NotifyEvent::Requeue,
            NotifyEvent::InvalidDepend,
            NotifyEvent::StageOut,
            NotifyEvent::TimeLimit,
            NotifyEvent::TimeLimit90,
            NotifyEvent::TimeLimit80,
            NotifyEvent::TimeLimit50,
            NotifyEvent::ArrayTasks,
        ]
    );
    assert_eq!(
        spec.slurm.notify_mail_type_value().as_deref(),
        Some(
            "BEGIN,END,FAIL,REQUEUE,INVALID_DEPEND,STAGE_OUT,TIME_LIMIT,TIME_LIMIT_90,TIME_LIMIT_80,TIME_LIMIT_50,ARRAY_TASKS"
        )
    );
}

#[test]
fn notify_all_shorthand_preserves_explicit_array_tasks_modifier() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // `all` collapses everything else, but `array_tasks` is an independent
    // modifier Slurm accepts alongside `ALL`, so it must survive.
    let with_modifier = write_spec(
        tmpdir.path(),
        r#"
slurm:
  array: "0-3"
  notify:
    to: ops@example.com
    on:
      - start
      - all
      - array_tasks
      - fail
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&with_modifier).expect("all + array_tasks");
    assert_eq!(
        spec.slurm.notify_email_events(),
        vec![NotifyEvent::All, NotifyEvent::ArrayTasks]
    );
    assert_eq!(
        spec.slurm.notify_mail_type_value().as_deref(),
        Some("ALL,ARRAY_TASKS")
    );

    let plain_all = write_spec(
        tmpdir.path(),
        r#"
slurm:
  notify:
    to: ops@example.com
    on:
      - all
      - end
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&plain_all).expect("all only");
    assert_eq!(spec.slurm.notify_email_events(), vec![NotifyEvent::All]);
    assert_eq!(spec.slurm.notify_mail_type_value().as_deref(), Some("ALL"));
}

#[test]
fn notify_time_limit_variants_deserialize_with_underscored_digits() {
    // Guards the explicit `#[serde(rename = "time_limit_NN")]`: serde's
    // snake_case does NOT insert `_` before digits, so without the renames
    // `time_limit_90` would fail to deserialize.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let spec = write_spec(
        tmpdir.path(),
        r#"
slurm:
  notify:
    to: ops@example.com
    on:
      - time_limit_90
      - time_limit_80
      - time_limit_50
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&spec).expect("time_limit_NN tokens deserialize");
    assert_eq!(
        spec.slurm.notify_email_events(),
        vec![
            NotifyEvent::TimeLimit90,
            NotifyEvent::TimeLimit80,
            NotifyEvent::TimeLimit50,
        ]
    );
    assert_eq!(
        spec.slurm.notify_mail_type_value().as_deref(),
        Some("TIME_LIMIT_90,TIME_LIMIT_80,TIME_LIMIT_50")
    );
}

#[test]
fn notify_array_tasks_without_array_is_rejected() {
    let config = SlurmConfig {
        notify: Some(NotifyConfig {
            to: "ops@example.com".to_string(),
            on: vec![NotifyEvent::End, NotifyEvent::ArrayTasks],
        }),
        ..SlurmConfig::default()
    };
    let err = config
        .validate()
        .expect_err("array_tasks without slurm.array is rejected");
    assert!(
        err.downcast_ref::<SpecError>()
            .is_some_and(|se| matches!(se, SpecError::ArrayTasksRequiresArray)),
        "expected ArrayTasksRequiresArray, got {err:#}",
    );

    // The same config with an array index range set validates cleanly.
    let config = SlurmConfig {
        array: Some("0-9".to_string()),
        notify: Some(NotifyConfig {
            to: "ops@example.com".to_string(),
            on: vec![NotifyEvent::End, NotifyEvent::ArrayTasks],
        }),
        ..SlurmConfig::default()
    };
    assert!(
        config.validate().is_ok(),
        "array_tasks with slurm.array set should validate",
    );
}

#[test]
fn service_mpi_host_config_validation_covers_bind_paths_env_and_profile_conflicts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "relative container bind",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
        host_mpi:
          bind_paths:
            - /opt/mpi:opt/mpi
"#,
            "container path must be absolute",
        ),
        (
            "bad bind mode",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
        host_mpi:
          bind_paths:
            - /opt/mpi:/opt/mpi:cached
"#,
            "unsupported mode 'cached'",
        ),
        (
            "bad env name",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
        host_mpi:
          env:
            BAD-NAME: value
"#,
            "slurm.mpi.host_mpi.env.BAD-NAME",
        ),
        (
            "profile implementation conflict",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
        profile: openmpi
        implementation: mpich
"#,
            "slurm.mpi.profile=openmpi conflicts with slurm.mpi.implementation=mpich",
        ),
    ];

    for (label, body, expected) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject invalid MPI config"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected),
            "{label} should mention {expected}; got {text}"
        );
    }
}

#[test]
fn metrics_block_defaults_to_enabled_interval_and_collectors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  metrics: {}
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    assert!(spec.slurm.metrics_enabled());
    assert_eq!(spec.slurm.metrics_interval_seconds(), 5);
    assert_eq!(
        spec.slurm.metrics_collectors(),
        vec![
            MetricsCollector::Gpu,
            MetricsCollector::Slurm,
            MetricsCollector::Cpu
        ]
    );
}

#[test]
fn metrics_block_rejects_zero_interval() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  metrics:
    interval: 0
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(err.to_string().contains("interval"));
}

#[test]
fn metrics_block_rejects_unknown_collectors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  metrics:
    collectors: [gpu, mystery]
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(!err.to_string().is_empty());
}

#[test]
fn watchdog_block_defaults_to_warn_and_resource_thresholds() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  watchdog: {}
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    assert!(spec.slurm.watchdog_enabled());
    let watchdog = spec
        .slurm
        .effective_watchdog_config()
        .expect("watchdog config");
    assert!(watchdog.enabled);
    assert_eq!(watchdog.action, WatchdogAction::Warn);
    assert_eq!(watchdog.grace_period, 600);
    assert_eq!(watchdog.gpu.window, 1_800);
    assert_eq!(watchdog.gpu.compute_below_pct, 2);
    assert_eq!(watchdog.gpu.memory_resident_above_pct, 20);
    assert_eq!(watchdog.cpu.window, 1_800);
    assert_eq!(watchdog.cpu.compute_below_pct, 5);
    assert_eq!(watchdog.cpu.memory_resident_above_pct, 20);
}

#[test]
fn watchdog_block_parses_explicit_cpu_and_gpu_thresholds() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  watchdog:
    enabled: true
    action: warn
    grace_period: 42
    gpu:
      window: 120
      compute_below_pct: 3
      memory_resident_above_pct: 25
    cpu:
      window: 240
      compute_below_pct: 7
      memory_resident_above_pct: 35
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    let watchdog = spec
        .slurm
        .effective_watchdog_config()
        .expect("watchdog config");
    assert_eq!(watchdog.grace_period, 42);
    assert_eq!(watchdog.gpu.window, 120);
    assert_eq!(watchdog.gpu.compute_below_pct, 3);
    assert_eq!(watchdog.gpu.memory_resident_above_pct, 25);
    assert_eq!(watchdog.cpu.window, 240);
    assert_eq!(watchdog.cpu.compute_below_pct, 7);
    assert_eq!(watchdog.cpu.memory_resident_above_pct, 35);
}

#[test]
fn watchdog_block_rejects_cancel_and_invalid_bounds() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cancel = write_spec(
        tmpdir.path(),
        r#"
slurm:
  watchdog:
    action: cancel
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&cancel).expect_err("cancel is reserved");
    assert!(err.to_string().contains("action=cancel"), "{err:#}");

    let zero_window = write_spec(
        tmpdir.path(),
        r#"
slurm:
  watchdog:
    gpu:
      window: 0
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&zero_window).expect_err("zero window");
    assert!(err.to_string().contains("window"), "{err:#}");

    let bad_percent = write_spec(
        tmpdir.path(),
        r#"
slurm:
  watchdog:
    cpu:
      compute_below_pct: 101
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&bad_percent).expect_err("bad percent");
    assert!(err.to_string().contains("compute_below_pct"), "{err:#}");
}

#[test]
fn artifacts_block_defaults_to_always_and_accepts_job_mount_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/metrics/**
      - /hpc-compose/job/checkpoints/*.pt
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    assert!(spec.slurm.artifacts_enabled());
    assert_eq!(
        spec.slurm.artifacts_collect_policy(),
        ArtifactCollectPolicy::Always
    );
    let artifacts = spec.slurm.artifacts.expect("artifacts");
    assert_eq!(
        artifacts.export_dir.as_deref(),
        Some("./results/${SLURM_JOB_ID}")
    );
    assert_eq!(artifacts.paths.len(), 2);
}

#[test]
fn artifacts_block_rejects_missing_export_dir() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    paths:
      - /hpc-compose/job/metrics/**
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(err.to_string().contains("artifacts.export_dir"));
}

#[test]
fn artifacts_block_rejects_empty_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: ./results
    paths: []
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(
        err.to_string()
            .contains("must contain at least one source path")
    );
}

#[test]
fn resume_block_accepts_absolute_shared_path() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  resume:
    path: /shared/runs/demo
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    assert_eq!(spec.slurm.resume_dir(), Some("/shared/runs/demo"));
}

#[test]
fn resume_block_interpolates_env_values() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let env_file = tmpdir.path().join(".env");
    fs::write(&env_file, "RUN_ID=exp-42\n").expect("env");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  resume:
    path: /shared/$RUN_ID
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("load");
    assert_eq!(spec.slurm.resume_dir(), Some("/shared/exp-42"));
}

#[test]
fn resume_block_rejects_missing_relative_empty_and_container_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let missing = write_spec(
        tmpdir.path(),
        r#"
slurm:
  resume: {}
services:
  app:
    image: redis:7
"#,
    );
    assert!(ComposeSpec::load(&missing).is_err());

    let empty = write_spec(
        tmpdir.path(),
        r#"
slurm:
  resume:
    path: ""
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&empty).expect_err("empty");
    assert!(err.to_string().contains("resume.path"));

    let relative = write_spec(
        tmpdir.path(),
        r#"
slurm:
  resume:
    path: ./runs/demo
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&relative).expect_err("relative");
    assert!(err.to_string().contains("absolute host path"));

    let container = write_spec(
        tmpdir.path(),
        r#"
slurm:
  resume:
    path: /hpc-compose/resume/demo
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&container).expect_err("container");
    assert!(err.to_string().contains("host path"));
}

#[test]
fn artifacts_block_rejects_reserved_default_bundle_name() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: ./results
    bundles:
      default:
        paths:
          - /hpc-compose/job/metrics/**
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(
        err.to_string()
            .contains("bundle name 'default' is reserved")
    );
}

#[test]
fn artifacts_block_normalizes_relative_paths_under_job_mount() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: ./results
    paths:
      - checkpoints/*.pt
services:
  app:
    image: redis:7
"#,
    );
    let spec = ComposeSpec::load(&path).expect("relative artifact path normalizes in v2");
    assert_eq!(
        spec.slurm.artifacts.as_ref().expect("artifacts").paths,
        vec!["checkpoints/*.pt".to_string()]
    );
    assert_eq!(
        spec.slurm
            .artifacts
            .as_ref()
            .expect("artifacts")
            .normalized_bundles()["default"],
        vec!["/hpc-compose/job/checkpoints/*.pt".to_string()]
    );
}

#[test]
fn artifacts_block_rejects_paths_outside_job_mount() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: ./results
    paths:
      - /tmp/output.txt
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(err.to_string().contains("/hpc-compose/job"));
}

#[test]
fn artifacts_block_rejects_recursive_artifacts_sources() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  artifacts:
    export_dir: ./results
    paths:
      - /hpc-compose/job/artifacts/**
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("should fail");
    assert!(
        err.to_string()
            .contains("must not read from /hpc-compose/job/artifacts")
    );
}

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

// --- typed value grammar and option conflicts ---

fn spec_error_code(err: &anyhow::Error) -> Option<String> {
    err.downcast_ref::<SpecError>()
        .and_then(|se| se.code())
        .map(|code| code.to_string())
}

#[test]
fn memory_sizes_follow_slurm_grammar() {
    for value in ["4000", "512M", "32G", "1T", "64k", "32GB", "0"] {
        let config = SlurmConfig {
            mem: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        assert!(
            config.validate().is_ok(),
            "mem '{value}' should be accepted"
        );
    }
    for value in ["1.5G", "4X", "G", "-1G", "4 G", "", "4GiB"] {
        let config = SlurmConfig {
            mem: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        let err = config
            .validate()
            .expect_err("malformed memory must be rejected");
        assert_eq!(
            spec_error_code(&err).as_deref(),
            Some("hpc_compose::spec::invalid_slurm_memory"),
            "mem '{value}': {err:#}"
        );
    }
    let service = ServiceSlurmConfig {
        mem_per_gpu: Some("1.5G".to_string()),
        ..ServiceSlurmConfig::default()
    };
    let err = service
        .validate("app")
        .expect_err("service mem_per_gpu grammar is checked");
    assert!(
        err.to_string()
            .contains("services.app.slurm.mem_per_gpu value '1.5G'"),
        "{err:#}"
    );
}

#[test]
fn gpu_gres_entries_need_a_positive_whole_count() {
    for value in [
        "gpu",
        "gpu:2",
        "gpu:a100:4",
        "gpu:1g.10gb",
        "gpu:3g.20gb:1",
        "gres/gpu:2",
        "nvme:0,gpu:1",
    ] {
        let config = SlurmConfig {
            gres: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        assert!(
            config.validate().is_ok(),
            "gres '{value}' should be accepted"
        );
    }
    for value in [
        "gpu:0",
        "gpu:a100:0",
        "gpu:1.5",
        "gpu:-1",
        "gpu:a100:x",
        "gpu::2",
        "gpu:a:b:2",
    ] {
        let config = SlurmConfig {
            gres: Some(value.to_string()),
            ..SlurmConfig::default()
        };
        let err = config
            .validate()
            .expect_err("bad GPU gres must be rejected");
        assert_eq!(
            spec_error_code(&err).as_deref(),
            Some("hpc_compose::spec::invalid_gpu_gres"),
            "gres '{value}': {err:#}"
        );
    }
}

#[test]
fn gpus_per_node_with_gpu_gres_is_rejected_in_both_scopes() {
    let config = SlurmConfig {
        gpus_per_node: Some(4),
        gres: Some("gpu:4".to_string()),
        ..SlurmConfig::default()
    };
    let err = config.validate().expect_err("mutually exclusive in sbatch");
    assert!(
        err.to_string()
            .contains("slurm.gpus_per_node cannot be combined with a GPU slurm.gres"),
        "{err:#}"
    );
    let service = ServiceSlurmConfig {
        gpus_per_node: Some(1),
        gres: Some("gpu:a100:1".to_string()),
        ..ServiceSlurmConfig::default()
    };
    assert!(service.validate("app").is_err());
    // A non-GPU gres next to gpus_per_node stays allowed.
    let config = SlurmConfig {
        gpus_per_node: Some(4),
        gres: Some("nvme:1".to_string()),
        ..SlurmConfig::default()
    };
    assert!(config.validate().is_ok());
}

#[test]
fn raw_options_contradicting_typed_fields_are_rejected() {
    let cases = [
        (
            SlurmConfig {
                mem: Some("32G".to_string()),
                submit_args: vec!["--mem-per-cpu=2G".to_string()],
                ..SlurmConfig::default()
            },
            "slurm.mem cannot be combined with raw --mem-per-cpu",
        ),
        (
            SlurmConfig {
                mem_per_gpu: Some("16G".to_string()),
                submit_args: vec!["--mem-per-cpu".to_string(), "2G".to_string()],
                ..SlurmConfig::default()
            },
            "slurm.mem_per_gpu cannot be combined with raw --mem-per-cpu",
        ),
        (
            SlurmConfig {
                gpus_per_task: Some(1),
                submit_args: vec!["--ntasks-per-gpu=2".to_string()],
                ..SlurmConfig::default()
            },
            "slurm.gpus_per_task cannot be combined with raw --ntasks-per-gpu",
        ),
        (
            SlurmConfig {
                hint: Some("nomultithread".to_string()),
                submit_args: vec!["--threads-per-core=1".to_string()],
                ..SlurmConfig::default()
            },
            "slurm.hint cannot be combined with raw --threads-per-core",
        ),
        (
            SlurmConfig {
                hint: Some("compute_bound".to_string()),
                submit_args: vec!["-B 2:8:1".to_string()],
                ..SlurmConfig::default()
            },
            "slurm.hint cannot be combined with raw -B",
        ),
    ];
    for (config, expected) in cases {
        let err = config.validate().expect_err(expected);
        assert!(format!("{err:#}").contains(expected), "{err:#}");
    }
    // Without the typed field the raw option stays available.
    let config = SlurmConfig {
        submit_args: vec!["--mem-per-cpu=2G".to_string()],
        ..SlurmConfig::default()
    };
    assert!(config.validate().is_ok());

    let service = ServiceSlurmConfig {
        hint: Some("nomultithread".to_string()),
        extra_srun_args: vec!["--ntasks-per-core=1".to_string()],
        ..ServiceSlurmConfig::default()
    };
    let err = service
        .validate("app")
        .expect_err("service scope is checked");
    assert!(
        format!("{err:#}")
            .contains("service 'app' slurm.hint cannot be combined with raw --ntasks-per-core"),
        "{err:#}"
    );
}

#[test]
fn job_time_variables_in_load_time_fields_are_rejected() {
    // Exec-form arguments and environment values are interpolated on
    // the submission host and passed literally, so a per-task variable would be
    // frozen there (with a default) or fail the load (without one).
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::from([("SLURM_PROCID".to_string(), "0".to_string())]);
    for (fragment, field, name) in [
        (
            "command: [python, train.py, --rank, \"${SLURM_PROCID}\"]",
            "command[3]",
            "SLURM_PROCID",
        ),
        (
            "environment:\n      DEVICES: \"${CUDA_VISIBLE_DEVICES:-0}\"",
            "environment.DEVICES",
            "CUDA_VISIBLE_DEVICES",
        ),
        (
            "environment:\n      - TASK=$SLURM_ARRAY_TASK_ID",
            "environment.TASK",
            "SLURM_ARRAY_TASK_ID",
        ),
        (
            "slurm:\n      env:\n        ADDR: \"${HPC_COMPOSE_DIST_MASTER_ADDR}\"",
            "slurm.env.ADDR",
            "HPC_COMPOSE_DIST_MASTER_ADDR",
        ),
    ] {
        let spec = write_spec(
            tmpdir.path(),
            &format!("services:\n  app:\n    image: alpine:3.20\n    {fragment}\n"),
        );
        let error = ComposeSpec::load_with_interpolation_vars(&spec, &vars)
            .expect_err("job-time variable must be rejected");
        let message = format!("{error:#}");
        assert!(
            message.contains(&format!(
                "{field} references ${name}, which is set only inside the running job"
            )),
            "{message}"
        );
    }
    // Shell-form commands and escaped references stay allowed.
    for fragment in [
        "command: python train.py --rank $SLURM_PROCID",
        "command: [bash, -c, \"python train.py --rank $$SLURM_PROCID\"]",
        "environment:\n      DEVICES: \"${GPU_LIST:-0}\"",
    ] {
        let spec = write_spec(
            tmpdir.path(),
            &format!("services:\n  app:\n    image: alpine:3.20\n    {fragment}\n"),
        );
        ComposeSpec::load_with_interpolation_vars(&spec, &vars)
            .unwrap_or_else(|error| panic!("{fragment} should load: {error:#}"));
    }
}

#[test]
fn runtime_backend_capability_and_binary_matrix() {
    for backend in [
        RuntimeBackend::Pyxis,
        RuntimeBackend::Apptainer,
        RuntimeBackend::Singularity,
        RuntimeBackend::Host,
    ] {
        let is_container = backend != RuntimeBackend::Host;
        assert_eq!(backend.is_containerized(), is_container);
        assert_eq!(backend.is_host(), !is_container);
        assert_eq!(backend.supports_bind_mounts(), is_container);
        assert_eq!(backend.supports_container_hooks(), is_container);
        assert_eq!(backend.supports_image_prepare(), is_container);
        assert_eq!(
            backend.uses_srun_container_flags(),
            backend == RuntimeBackend::Pyxis
        );
    }

    assert_eq!(RuntimeBackend::Pyxis.binary_display_name(), Some("Enroot"));
    assert_eq!(
        RuntimeBackend::Apptainer.binary_display_name(),
        Some("Apptainer")
    );
    assert_eq!(
        RuntimeBackend::Singularity.binary_display_name(),
        Some("Singularity")
    );
    assert_eq!(RuntimeBackend::Host.binary_display_name(), None);

    assert_eq!(
        RuntimeBackend::Pyxis.binary_flag_name(),
        Some("--enroot-bin")
    );
    assert_eq!(
        RuntimeBackend::Apptainer.binary_flag_name(),
        Some("--apptainer-bin")
    );
    assert_eq!(
        RuntimeBackend::Singularity.binary_flag_name(),
        Some("--singularity-bin")
    );
    assert_eq!(RuntimeBackend::Host.binary_flag_name(), None);

    assert_eq!(
        RuntimeBackend::Pyxis.select_binary("enroot-bin", "appt-bin", "sing-bin"),
        Some("enroot-bin")
    );
    assert_eq!(
        RuntimeBackend::Apptainer.select_binary("enroot-bin", "appt-bin", "sing-bin"),
        Some("appt-bin")
    );
    assert_eq!(
        RuntimeBackend::Singularity.select_binary("enroot-bin", "appt-bin", "sing-bin"),
        Some("sing-bin")
    );
    assert_eq!(
        RuntimeBackend::Host.select_binary("enroot-bin", "appt-bin", "sing-bin"),
        None
    );

    assert_eq!(
        RuntimeBackend::Pyxis.select_sif_binary("appt-bin", "sing-bin"),
        None
    );
    assert_eq!(
        RuntimeBackend::Apptainer.select_sif_binary("appt-bin", "sing-bin"),
        Some("appt-bin")
    );
    assert_eq!(
        RuntimeBackend::Singularity.select_sif_binary("appt-bin", "sing-bin"),
        Some("sing-bin")
    );
    assert_eq!(
        RuntimeBackend::Host.select_sif_binary("appt-bin", "sing-bin"),
        None
    );
}

#[test]
fn complete_on_and_teardown_grace_validation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let valid = write_spec(
        tmpdir.path(),
        r#"
slurm:
  complete_on:
    - client
  teardown_grace: 10
services:
  server:
    image: alpine:3.20
  client:
    image: alpine:3.20
    assert:
      exit_code: 0
"#,
    );
    let parsed = ComposeSpec::load(&valid).expect("valid complete_on spec");
    assert_eq!(parsed.slurm.complete_on_services(), &["client".to_string()]);
    assert_eq!(parsed.slurm.teardown_grace_seconds(), 10);

    let empty = write_spec(
        tmpdir.path(),
        r#"
slurm:
  complete_on: []
services:
  server:
    image: alpine:3.20
"#,
    );
    assert!(
        ComposeSpec::load(&empty)
            .expect_err("empty complete_on")
            .to_string()
            .contains("must list at least one driver service")
    );

    let duplicate = write_spec(
        tmpdir.path(),
        r#"
slurm:
  complete_on: [client, client]
services:
  client:
    image: alpine:3.20
"#,
    );
    assert!(
        ComposeSpec::load(&duplicate)
            .expect_err("duplicate complete_on")
            .to_string()
            .contains("duplicate service 'client'")
    );

    let unknown = write_spec(
        tmpdir.path(),
        r#"
slurm:
  complete_on: [clien]
services:
  client:
    image: alpine:3.20
"#,
    );
    let err = ComposeSpec::load(&unknown).expect_err("unknown complete_on");
    assert!(
        err.to_string()
            .contains("slurm.complete_on service 'clien'")
    );

    let conflicting_assert = write_spec(
        tmpdir.path(),
        r#"
slurm:
  complete_on: [client]
services:
  server:
    image: alpine:3.20
    assert:
      exit_code: 0
  client:
    image: alpine:3.20
"#,
    );
    assert!(
        ComposeSpec::load(&conflicting_assert)
            .expect_err("companion assert exit_code 0")
            .to_string()
            .contains("conflicts with slurm.complete_on")
    );

    for bad_grace in [0u64, 601u64] {
        let grace_spec = write_spec(
            tmpdir.path(),
            &format!(
                r#"
slurm:
  teardown_grace: {bad_grace}
services:
  app:
    image: alpine:3.20
"#
            ),
        );
        assert!(
            ComposeSpec::load(&grace_spec)
                .expect_err("out-of-range teardown_grace")
                .to_string()
                .contains("teardown_grace must be between 1 and 600")
        );
    }
}

#[test]
fn extends_merges_mixed_list_and_map_environment() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base = tmpdir.path().join("base.yaml");
    fs::write(
        &base,
        r#"
services:
  api:
    image: python:3.12-slim
    environment:
      - A=1
      - B=2
"#,
    )
    .expect("write base");

    let child = tmpdir.path().join("compose.yaml");
    fs::write(
        &child,
        r#"
extends: ./base.yaml
services:
  api:
    environment:
      B: "3"
      C: "4"
"#,
    )
    .expect("write child");

    let spec = ComposeSpec::load(&child).expect("load extended spec");
    let api = spec.services.get("api").expect("api service");
    let env: BTreeMap<String, String> = api
        .environment
        .to_pairs()
        .expect("env pairs")
        .into_iter()
        .collect();
    assert_eq!(env.get("A").map(String::as_str), Some("1"));
    assert_eq!(env.get("B").map(String::as_str), Some("3"));
    assert_eq!(env.get("C").map(String::as_str), Some("4"));
}

#[test]
fn top_level_slurm_env_rejects_job_time_variables() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  env:
    RANK: "${SLURM_PROCID}"
services:
  app:
    image: alpine:3.20
    command: ["echo", "hi"]
"#,
    );
    let err = ComposeSpec::load(&path).expect_err("top-level slurm.env must reject SLURM_PROCID");
    assert!(
        format!("{err:#}").contains("SLURM_PROCID"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn parallelism_respects_service_placement_node_count() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let ok_path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  nodes: 4
services:
  trainer:
    image: python:3.12-slim
    slurm:
      placement:
        node_count: 2
      gpus_per_node: 4
      parallelism:
        tensor: 4
        pipeline: 2
"#,
    );
    let spec = ComposeSpec::load(&ok_path).expect("load placement parallelism spec");
    crate::planner::build_plan(&ok_path, spec).expect("2 nodes * 4 gpus == 4 * 2");

    let bad_path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  nodes: 4
services:
  trainer:
    image: python:3.12-slim
    slurm:
      placement:
        node_count: 2
      gpus_per_node: 4
      parallelism:
        tensor: 2
        pipeline: 2
"#,
    );
    let bad_spec = ComposeSpec::load(&bad_path).expect("load mismatched placement spec");
    let err =
        crate::planner::build_plan(&bad_path, bad_spec).expect_err("2 nodes * 4 gpus != 2 * 2");
    assert!(
        format!("{err:#}").contains("parallelism"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn variable_discovery_succeeds_on_specs_containing_job_time_variables() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base = tmpdir.path().join("base.yaml");
    let overlay = tmpdir.path().join("overlay.yaml");
    fs::write(
        &base,
        r#"
slurm:
  env:
    TOP_RANK: "${SLURM_PROCID}"
    TOP_TAG: "${TOP_TAG:-default-tag}"
services:
  app:
    image: "${IMAGE:-alpine:3.20}"
    command: ["python", "train.py", "--rank", "${SLURM_PROCID}"]
    environment:
      DEVICES: "${CUDA_VISIBLE_DEVICES:-0}"
      MODEL: "${MODEL}"
"#,
    )
    .expect("write base");
    fs::write(
        &overlay,
        r#"
services:
  app:
    slurm:
      env:
        EXTRA: "${EXTRA_OPT:-fallback}"
"#,
    )
    .expect("write overlay");

    let vars = BTreeMap::from([("MODEL".to_string(), "llama".to_string())]);

    let refs = referenced_variables(&base, &vars).expect("referenced_variables must succeed");
    assert_eq!(
        refs,
        BTreeSet::from([
            "CUDA_VISIBLE_DEVICES".to_string(),
            "IMAGE".to_string(),
            "MODEL".to_string(),
            "SLURM_PROCID".to_string(),
            "TOP_TAG".to_string(),
        ])
    );

    let stack = vec![base.clone(), overlay.clone()];
    let refs_many =
        referenced_variables_many(&stack, &vars).expect("referenced_variables_many must succeed");
    assert!(refs_many.contains("EXTRA_OPT"));
    assert!(refs_many.contains("SLURM_PROCID"));
    assert!(refs_many.contains("CUDA_VISIBLE_DEVICES"));
    assert!(refs_many.contains("MODEL"));

    let missing = missing_defaulted_variables(&base, &vars).expect("missing_defaulted_variables");
    assert_eq!(
        missing,
        BTreeSet::from([
            "CUDA_VISIBLE_DEVICES".to_string(),
            "IMAGE".to_string(),
            "TOP_TAG".to_string(),
        ])
    );

    let missing_many =
        missing_defaulted_variables_many(&stack, &vars).expect("missing_defaulted_variables_many");
    assert!(missing_many.contains("EXTRA_OPT"));
    assert!(missing_many.contains("CUDA_VISIBLE_DEVICES"));

    let input = ComposeInput::capture(&stack);
    assert_eq!(input.referenced_variables(&vars), refs_many);

    // Normal resolution must still reject job-time variables.
    let err = match input.resolve(&vars) {
        Ok(_) => panic!("ComposeInput::resolve must still reject job-time variables"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("SLURM_PROCID"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn v2_shorthands_desugar_cleanly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
version: "2"
slurm:
  nodes: 4
  signal: USR1@120s
  dependency: afterok:12345
  notify: ops@example.com
  metrics: 15s
  watchdog: true
  resume: /shared/ckpt
  phases:
    - name: boot
      enter: api:started
      exit: api:healthy
      expect: 2m
    - name: train
      enter: api:log:^epoch=
      exit: marker
      min: 30s
      warn_after: 1h30m
services:
  api:
    image: alpine:3.20
    readiness: 8000
    slurm:
      placement: nodes:0-1
      failure_policy: restart
  web:
    image: alpine:3.20
    readiness: "127.0.0.1:8080"
    slurm:
      placement: count:1
      failure_policy: fail_job
  health:
    image: alpine:3.20
    readiness: "http://127.0.0.1:9000/health"
    slurm:
      placement: "25%"
      failure_policy: ignore
  logger:
    image: alpine:3.20
    readiness: "log:^READY$"
    slurm:
      placement: share:api
  sleeper:
    image: alpine:3.20
    readiness: "sleep:5s"
"#,
    );
    let spec = ComposeSpec::load(&path).expect("v2 shorthands load");
    assert_eq!(
        spec.slurm.signal,
        Some(SignalConfig {
            name: SignalName::Usr1,
            at: SpecDuration(120),
            shell: SignalShellTarget::Step,
        })
    );
    assert_eq!(
        spec.slurm.dependency_cli_value().as_deref(),
        Some("afterok:12345")
    );
    assert_eq!(spec.slurm.notify_email_recipient(), Some("ops@example.com"));
    assert_eq!(spec.slurm.metrics_interval_seconds(), 15);
    assert!(spec.slurm.watchdog_enabled());
    assert_eq!(
        spec.slurm.resume.as_ref().map(|r| r.path.as_str()),
        Some("/shared/ckpt")
    );
    assert_eq!(spec.slurm.phases.len(), 2);
    assert_eq!(spec.slurm.phases[0].expect, Some(SpecDuration(120)));
    assert_eq!(spec.slurm.phases[1].min, Some(SpecDuration(30)));
    assert_eq!(spec.slurm.phases[1].warn_after, Some(SpecDuration(5400)));
    assert_eq!(
        spec.services["api"].readiness,
        Some(ReadinessSpec::Tcp {
            host: None,
            port: 8000,
            timeout: None,
        })
    );
    assert_eq!(
        spec.services["web"].readiness,
        Some(ReadinessSpec::Tcp {
            host: Some("127.0.0.1".into()),
            port: 8080,
            timeout: None,
        })
    );
    assert_eq!(
        spec.services["health"].readiness,
        Some(ReadinessSpec::Http {
            url: "http://127.0.0.1:9000/health".into(),
            status_code: 200,
            timeout: None,
        })
    );
    assert_eq!(
        spec.services["logger"].readiness,
        Some(ReadinessSpec::Log {
            pattern: "^READY$".into(),
            timeout: None,
        })
    );
    assert_eq!(
        spec.services["sleeper"].readiness,
        Some(ReadinessSpec::Sleep {
            duration: SpecDuration(5),
        })
    );
    assert_eq!(
        spec.services["api"]
            .slurm
            .placement
            .as_ref()
            .and_then(|p| p.node_range.as_deref()),
        Some("0-1")
    );
    assert_eq!(
        spec.services["web"]
            .slurm
            .placement
            .as_ref()
            .and_then(|p| p.node_count),
        Some(1)
    );
    assert_eq!(
        spec.services["health"]
            .slurm
            .placement
            .as_ref()
            .and_then(|p| p.node_percent),
        Some(25)
    );
    assert_eq!(
        spec.services["logger"]
            .slurm
            .placement
            .as_ref()
            .and_then(|p| p.share_with.as_deref()),
        Some("api")
    );
    assert_eq!(
        spec.services["api"]
            .slurm
            .failure_policy
            .as_ref()
            .map(|f| f.mode),
        Some(ServiceFailureMode::RestartOnFailure)
    );
}

#[test]
fn v2_unified_merge_preserves_overlay_fields_and_variant_replaces_unions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base = tmpdir.path().join("base.yaml");
    fs::write(
        &base,
        r#"
slurm:
  nodes: 4
  complete_on: [app]
services:
  app:
    image: alpine:3.20
    command: ["python", "base.py"]
    readiness:
      type: tcp
      port: 8000
      timeout: 30s
    slurm:
      placement:
        node_range: "0-1"
        allow_overlap: true
      failure_policy:
        mode: restart_on_failure
        max_restarts: 5
"#,
    )
    .expect("base");
    let overlay = tmpdir.path().join("overlay.yaml");
    fs::write(
        &overlay,
        r#"
slurm:
  complete_on: [app]
services:
  app:
    command: ["python", "fast.py"]
    readiness: 9000
    slurm:
      placement: count:2
      failure_policy: ignore
"#,
    )
    .expect("overlay");

    // 1. Multi-file overlay: same-variant readiness shorthand (`9000` -> `{type: tcp, port: 9000}`)
    // merges cleanly preserving `timeout: 30s`, while switching placement selector or failure_policy
    // mode replaces the old union cleanly without selector conflicts.
    let spec = ComposeSpec::load_many(&[base.clone(), overlay.clone()]).expect("overlay merge");
    let app = &spec.services["app"];
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_vec),
        Some(&["python".to_string(), "fast.py".to_string()][..])
    );
    assert_eq!(
        app.readiness,
        Some(ReadinessSpec::Tcp {
            host: None,
            port: 9000,
            timeout: Some(SpecDuration(30)),
        })
    );
    let placement = app.slurm.placement.as_ref().expect("placement");
    assert_eq!(placement.node_count, Some(2));
    assert!(placement.node_range.is_none());
    assert_eq!(
        app.slurm.failure_policy.as_ref().map(|f| f.mode),
        Some(ServiceFailureMode::Ignore)
    );

    // 2. Identical behavior via `extends: base.yaml`.
    let extended = tmpdir.path().join("extended.yaml");
    fs::write(
        &extended,
        format!(
            "extends: base.yaml\n{}",
            fs::read_to_string(&overlay).expect("read overlay")
        ),
    )
    .expect("extended");
    let ext_spec = ComposeSpec::load(&extended).expect("extends merge");
    assert_eq!(
        format!("{ext_spec:?}"),
        format!("{spec:?}"),
        "extends and -f overlays must share identical merge algebra"
    );
}

#[test]
fn v2_top_level_environment_and_literal_regex_vs_url_interpolation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
environment:
  SHARED: from-top
  OVERRIDE: from-top
slurm:
  env:
    HOST_ONLY: host-val
  phases:
    - name: ready
      enter: "app:log:^READY$"
  extract:
    - name: loss
      service: app
      pattern: "loss=([0-9.]+)$"
services:
  app:
    image: alpine:3.20
    environment:
      OVERRIDE: from-service
    readiness:
      type: http
      url: "http://${API_HOST:-127.0.0.1}:8080/health"
  log_svc:
    image: alpine:3.20
    readiness: "log:^DONE$"
"#,
    );
    let vars = BTreeMap::from([("API_HOST".to_string(), "10.0.0.5".to_string())]);
    let spec = ComposeSpec::load_with_interpolation_vars(&path, &vars).expect("load spec");
    assert_eq!(
        spec.services["app"].readiness,
        Some(ReadinessSpec::Http {
            url: "http://10.0.0.5:8080/health".into(),
            status_code: 200,
            timeout: None,
        })
    );
    assert_eq!(
        spec.services["log_svc"].readiness,
        Some(ReadinessSpec::Log {
            pattern: "^DONE$".into(),
            timeout: None,
        })
    );
    assert_eq!(spec.slurm.extract[0].pattern, "loss=([0-9.]+)$");

    let plan = crate::planner::build_plan(&path, spec).expect("plan");
    let app_env: BTreeMap<_, _> = plan
        .ordered_services
        .iter()
        .find(|s| s.name == "app")
        .expect("app")
        .environment
        .iter()
        .cloned()
        .collect();
    assert_eq!(app_env.get("SHARED").map(String::as_str), Some("from-top"));
    assert_eq!(
        app_env.get("OVERRIDE").map(String::as_str),
        Some("from-service")
    );
    // Top-level `environment` is container-only (NOT exported in top-level batch software_env).
    assert!(!plan.slurm.software_env.env.contains_key("SHARED"));
    assert_eq!(
        plan.slurm
            .software_env
            .env
            .get("HOST_ONLY")
            .map(String::as_str),
        Some("host-val")
    );
}

#[test]
fn slurm_time_and_service_time_limit_accept_non_negative_integer_minutes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  time: 30
services:
  app:
    image: python:3.11-slim
    command: ["python", "-V"]
    slurm:
      time_limit: 15
"#,
    );
    let spec = ComposeSpec::load(&path).expect("integer minutes should load");
    assert_eq!(spec.slurm.time.as_deref(), Some("30"));
    assert_eq!(spec.services["app"].slurm.time_limit.as_deref(), Some("15"));

    let zero_path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  time: 0
services:
  app:
    image: python:3.11-slim
"#,
    );
    let zero_spec = ComposeSpec::load(&zero_path).expect("zero minutes should load");
    assert_eq!(zero_spec.slurm.time.as_deref(), Some("0"));

    let negative_path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  time: -5
services:
  app:
    image: python:3.11-slim
"#,
    );
    let neg_err = ComposeSpec::load(&negative_path).expect_err("negative time must fail");
    assert!(neg_err.downcast_ref::<SpecError>().is_some());
    assert_eq!(crate::exit::exit_code_for(&neg_err), 2);
}

#[test]
fn unified_miette_spec_errors_cover_unknown_keys_types_docker_tabs_and_undefined_deps() {
    use miette::{Diagnostic, GraphicalReportHandler, GraphicalTheme};

    let render_diag = |err: &anyhow::Error| -> (String, String, String) {
        let spec_err = err
            .downcast_ref::<SpecError>()
            .unwrap_or_else(|| panic!("expected SpecError, got: {err:#}"));
        let code = spec_err.code().expect("code").to_string();
        let help = spec_err.help().expect("help").to_string();
        let mut rendered = String::new();
        GraphicalReportHandler::new_themed(GraphicalTheme::unicode_nocolor())
            .with_width(160)
            .render_report(&mut rendered, spec_err)
            .expect("render miette");
        (code, help, rendered)
    };

    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // 1. Nested unknown key (`slurm.memory`) suggests `"mem"` and includes source span.
    let mem_path = write_spec(
        tmpdir.path(),
        "slurm:\n  memory: 4G\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err = ComposeSpec::load(&mem_path).expect_err("slurm.memory");
    assert_eq!(crate::exit::exit_code_for(&err), 2);
    let (code, help, rendered) = render_diag(&err);
    assert_eq!(code, "hpc_compose::spec::deserialize");
    assert!(help.contains("Did you mean \"mem\"?"), "help: {help}");
    assert!(
        rendered.contains("memory: 4G"),
        "missing source snippet:\n{rendered}"
    );

    // 2. Raw serde integer type error translates `u32` into plain English.
    let gpus_path = write_spec(
        tmpdir.path(),
        "slurm:\n  gpus: two\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err = ComposeSpec::load(&gpus_path).expect_err("gpus: two");
    assert_eq!(crate::exit::exit_code_for(&err), 2);
    let (code, help, rendered) = render_diag(&err);
    assert_eq!(code, "hpc_compose::spec::deserialize");
    assert!(
        err.to_string()
            .contains("expected a whole number, e.g. gpus: 2"),
        "msg: {err}"
    );
    assert!(!err.to_string().contains("u32"), "must not leak u32: {err}");
    assert!(help.contains("gpus: 2"), "help: {help}");
    assert!(
        rendered.contains("gpus: two"),
        "missing snippet:\n{rendered}"
    );

    // 3. `runtime.backend: docker` explains Docker daemon does not run on clusters.
    let docker_path = write_spec(
        tmpdir.path(),
        "runtime:\n  backend: docker\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err = ComposeSpec::load(&docker_path).expect_err("docker backend");
    assert_eq!(crate::exit::exit_code_for(&err), 2);
    let (code, help, rendered) = render_diag(&err);
    assert_eq!(code, "hpc_compose::spec::deserialize");
    assert!(
        help.contains("Docker daemon does not run")
            && help.contains("pyxis")
            && help.contains("apptainer")
            && help.contains("host"),
        "help: {help}"
    );
    assert!(
        rendered.contains("backend: docker"),
        "missing snippet:\n{rendered}"
    );

    // 4. YAML tab indentation mentions tabs and renders a source snippet.
    let tab_path = write_spec(tmpdir.path(), "services:\n\tapp:\n\t\timage: alpine:3.20\n");
    let err = ComposeSpec::load(&tab_path).expect_err("tab indentation");
    assert_eq!(crate::exit::exit_code_for(&err), 2);
    let (code, help, rendered) = render_diag(&err);
    assert_eq!(code, "hpc_compose::spec::yaml_syntax");
    assert!(help.to_ascii_lowercase().contains("tab"), "help: {help}");
    assert!(
        rendered.contains("tab indentation"),
        "missing label:\n{rendered}"
    );

    // 5. Undefined `depends_on` lists defined services and suggests close matches.
    let dep_single = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: alpine:3.20\n    depends_on:\n      - db\n",
    );
    let err = ComposeSpec::load(&dep_single).expect_err("undefined dep single");
    assert_eq!(crate::exit::exit_code_for(&err), 2);
    let (code, help, _) = render_diag(&err);
    assert_eq!(code, "hpc_compose::spec::undefined_dependency");
    assert!(help.contains("Defined services: app"), "help: {help}");

    let dep_typo = write_spec(
        tmpdir.path(),
        "services:\n  redis:\n    image: redis:7\n  app:\n    image: alpine:3.20\n    depends_on:\n      - redsi\n",
    );
    let err = ComposeSpec::load(&dep_typo).expect_err("undefined dep typo");
    let (code, help, _) = render_diag(&err);
    assert_eq!(code, "hpc_compose::spec::undefined_dependency");
    assert!(
        help.contains("Did you mean \"redis\"?") && help.contains("Defined services: app, redis"),
        "help: {help}"
    );
}

#[test]
fn yaml_syntax_error_spans_handle_multibyte_utf8_and_eof_without_panicking() {
    use miette::{Diagnostic, GraphicalReportHandler, GraphicalTheme};

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (name, content) in [
        ("box-drawing-prefix", "# ────\na: [\n"),
        ("eof-two-byte-utf8", "services:\n  app:\n    image: \"café"),
        ("eof-four-byte-emoji", "a: [🚀"),
    ] {
        let path = tmpdir.path().join(format!("{name}.yaml"));
        std::fs::write(&path, content).expect("write malformed utf8 spec");
        let Err(err) = ComposeSpec::load(&path) else {
            panic!("{name}: malformed YAML must return an error");
        };
        assert_eq!(crate::exit::exit_code_for(&err), 2);
        let spec_err = err
            .downcast_ref::<SpecError>()
            .unwrap_or_else(|| panic!("{name}: expected SpecError, got: {err:#}"));
        assert_eq!(
            spec_err.code().expect("code").to_string(),
            "hpc_compose::spec::yaml_syntax"
        );
        let mut rendered = String::new();
        GraphicalReportHandler::new_themed(GraphicalTheme::unicode_nocolor())
            .with_width(160)
            .render_report(&mut rendered, spec_err)
            .unwrap_or_else(|render_err| panic!("{name}: miette render failed: {render_err}"));
        assert!(
            !rendered.is_empty(),
            "{name}: expected non-empty rendered diagnostic"
        );
    }
}

#[test]
fn snapshot_resources_parses_v2_v1_and_rejects_malformed_yaml() {
    let v2 = r#"
version: "2"
slurm:
  nodes: 2
  ntasks_per_node: 4
  cpus_per_task: 8
  gpus_per_task: 1
  mem: 64G
  partition: gpu
services:
  app:
    image: alpine:3.20
    command: ["true"]
"#;
    let parsed = EffectiveComposeConfig::snapshot_resources(v2).expect("parse v2 resources");
    assert_eq!(parsed.nodes, Some(2));
    assert_eq!(parsed.ntasks_per_node, Some(4));
    assert_eq!(parsed.cpus_per_task, Some(8));
    assert_eq!(parsed.gpus_per_task, Some(1));
    assert_eq!(parsed.mem.as_deref(), Some("64G"));
    assert_eq!(parsed.partition.as_deref(), Some("gpu"));

    let v1 = r#"
x-slurm:
  nodes: 1
  gpus_per_node: 2
  mem: 32G
services:
  app:
    image: alpine:3.20
"#;
    let legacy = EffectiveComposeConfig::snapshot_resources(v1).expect("upgrade v1 resources");
    assert_eq!(legacy.nodes, Some(1));
    assert_eq!(legacy.gpus_per_node, Some(2));
    assert_eq!(legacy.mem.as_deref(), Some("32G"));

    assert!(EffectiveComposeConfig::snapshot_resources("slurm: [unclosed").is_none());
}

#[test]
fn serde_spec_errors_cover_spans_aliases_types_variants_and_missing_fields() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    // 1. Sequence index span + inline `- key: value` span + null/unit value + quoted key.
    let seq_inline_yaml = concat!(
        "slurm:\n",
        "  phases:\n",
        "    - name: ok\n",
        "      enter: marker\n",
        "    - name: null\n",
        "      enter: marker\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
    );
    let p1 = write_spec(tmpdir.path(), seq_inline_yaml);
    let err1 = ComposeSpec::load_with_interpolation_vars(&p1, &vars).expect_err("null phase name");
    let spec1 = err1.downcast_ref::<SpecError>().expect("SpecError");
    assert!(format!("{err1:#}").contains("null/empty value"), "{err1:#}");
    assert!(spec1.labels().is_some());

    let seq_scalar_yaml = concat!(
        "slurm:\n",
        "  phases:\n",
        "    - name: ok\n",
        "      enter: marker\n",
        "    - 123\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
    );
    let p_seq = write_spec(tmpdir.path(), seq_scalar_yaml);
    let err_seq = ComposeSpec::load_with_interpolation_vars(&p_seq, &vars).expect_err("seq scalar");
    assert!(err_seq.downcast_ref::<SpecError>().is_some());

    // Inline mapping key on sequence dash leading to deeper error (`- watchdog:\n        enabled: "bad"`).
    let seq_nested_yaml = concat!(
        "slurm:\n",
        "  phases:\n",
        "    - watchdog:\n",
        "        gpu:\n",
        "          min_util: \"bad\"\n",
        "      name: train\n",
        "      enter: marker\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
    );
    let p_nested = write_spec(tmpdir.path(), seq_nested_yaml);
    let err_nested =
        ComposeSpec::load_with_interpolation_vars(&p_nested, &vars).expect_err("nested seq error");
    assert!(err_nested.downcast_ref::<SpecError>().is_some());

    // 2. translate_serde_type_error across unsigned (type + negative value), signed, bool, string,
    //    sequence, map, and integer_example_for_field branches + friendly_serde_got (int, bool, float).
    let type_error_cases: &[(&str, &str)] = &[
        (
            "slurm:\n  \"nodes\": -1\nservices:\n  app:\n    image: alpine:3.20\n",
            "non-negative whole number, e.g. nodes: 2, got integer -1",
        ),
        (
            "slurm:\n  gpus: \"two\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "gpus: 2",
        ),
        (
            "slurm:\n  ntasks: 1.5\nservices:\n  app:\n    image: alpine:3.20\n",
            "ntasks: 4, got decimal number 1.5",
        ),
        (
            "slurm:\n  cpus_per_task: true\nservices:\n  app:\n    image: alpine:3.20\n",
            "cpus_per_task: 4, got boolean true",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness:\n      type: tcp\n      port: \"abc\"\n",
            "expected a whole number",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness:\n      type: http\n      url: \"http://127.0.0.1:8080\"\n      status_code: \"ok\"\n",
            "expected a whole number",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    assert:\n      exit_code: \"zero\"\n",
            "exit_code: 0",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      failure_policy:\n        mode: restart_on_failure\n        max_restarts: \"three\"\n",
            "max_restarts: 3",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement:\n        node_percent: \"half\"\n",
            "node_percent: 50",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      parallelism:\n        tensor: \"two\"\n",
            "tensor: 2",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement:\n        node_count: 1\n        start_index: \"first\"\n",
            "start_index: 1",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    read_only: \"yes\"\n",
            "expected true or false",
        ),
        (
            "slurm:\n  partition: 123\nservices:\n  app:\n    image: alpine:3.20\n",
            "expected a string, got integer 123",
        ),
        (
            "slurm:\n  setup: \"echo hi\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "expected a YAML list",
        ),
        (
            "slurm:\n  env: [1, 2]\nservices:\n  app:\n    image: alpine:3.20\n",
            "expected a mapping",
        ),
    ];
    for (yaml, needle) in type_error_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected type error for:\n{yaml}"));
        let msg = format!("{err:#}");
        assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
    }

    // 3. suggest_spec_key aliases, prefix match, <=10 vs >10 candidates help text.
    let alias_cases: &[(&str, &str)] = &[
        (
            "slurm:\n  walltime: \"01:00:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  memory: 16G\nservices:\n  app:\n    image: alpine:3.20\n",
            "mem",
        ),
        (
            "slurm:\n  queue: gpu\nservices:\n  app:\n    image: alpine:3.20\n",
            "requeue",
        ),
        (
            "slurm:\n  cpus: 4\nservices:\n  app:\n    image: alpine:3.20\n",
            "gpus",
        ),
        (
            "slurm:\n  gpu: 1\nservices:\n  app:\n    image: alpine:3.20\n",
            "gpus",
        ),
        (
            "slurm:\n  tasks: 2\nservices:\n  app:\n    image: alpine:3.20\n",
            "ntasks",
        ),
        (
            "slurm:\n  tasks_per_node: 2\nservices:\n  app:\n    image: alpine:3.20\n",
            "ntasks_per_node",
        ),
        (
            "slurm:\n  name: demo\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  reserv: res1\nservices:\n  app:\n    image: alpine:3.20\n",
            "reservation",
        ),
        (
            "slurm:\n  timelimit: \"00:10:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  time_limit: \"00:10:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  wall_time: \"00:10:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  ram: 16G\nservices:\n  app:\n    image: alpine:3.20\n",
            "mem",
        ),
        (
            "slurm:\n  artif: {}\nservices:\n  app:\n    image: alpine:3.20\n",
            "artifacts",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness:\n      type: tcp\n      port: 80\n      timeout_seconds: 5\n",
            "timeout",
        ),
        (
            "slurm:\n  metrics:\n    interval_seconds: 5\nservices:\n  app:\n    image: alpine:3.20\n",
            "interval",
        ),
    ];
    for (yaml, expected_suggestion) in alias_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected unknown key error for:\n{yaml}"));
        let spec_err = err.downcast_ref::<SpecError>().expect("SpecError");
        let help = spec_err.help().map(|h| h.to_string()).unwrap_or_default();
        assert!(
            help.contains(&format!("Did you mean \"{expected_suggestion}\"?")),
            "expected suggestion '{expected_suggestion}' in help '{help}' for:\n{yaml}"
        );
    }

    // Small candidate set (runtime has <=10 keys) lists valid keys; large set points to schema.
    let small_unknown = write_spec(
        tmpdir.path(),
        "runtime:\n  zzz_unknown_key: 1\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_small =
        ComposeSpec::load_with_interpolation_vars(&small_unknown, &vars).expect_err("unknown");
    let help_small = err_small
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(help_small.contains("Valid keys here:"), "{help_small}");

    let large_unknown = write_spec(
        tmpdir.path(),
        "slurm:\n  zzz_totally_unknown: 1\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_large =
        ComposeSpec::load_with_interpolation_vars(&large_unknown, &vars).expect_err("unknown");
    let help_large = err_large
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(help_large.contains("hpc-compose schema"), "{help_large}");

    // 4. Unknown variants: docker special-case, close typo, and completely unknown.
    for (variant, expected_help) in [
        (
            "docker",
            "Docker daemon does not run on shared HPC clusters",
        ),
        ("pyxs", "Did you mean \"pyxis\"?"),
        ("zzzzzz", "Expected one of:"),
    ] {
        let p = write_spec(
            tmpdir.path(),
            &format!("runtime:\n  backend: {variant}\nservices:\n  app:\n    image: alpine:3.20\n"),
        );
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars).expect_err("bad variant");
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(help.contains(expected_help), "{variant}: {help}");
    }

    // 5. Missing required field (nested and root).
    let missing_nested = write_spec(
        tmpdir.path(),
        "slurm:\n  phases:\n    - enter: marker\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_mn = ComposeSpec::load_with_interpolation_vars(&missing_nested, &vars)
        .expect_err("missing name");
    let help_mn = err_mn
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(
        help_mn.contains("Add the required `name:` field under `slurm.phases[0]`"),
        "{help_mn}"
    );

    let missing_root = write_spec(tmpdir.path(), "slurm:\n  nodes: 1\n");
    let err_mr =
        ComposeSpec::load_with_interpolation_vars(&missing_root, &vars).expect_err("missing svcs");
    let help_mr = err_mr
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(help_mr.contains("top-level `services:`"), "{help_mr}");

    // 6. Generic fallback serde error (not unknown field/variant/type/missing).
    let bad_dur = write_spec(
        tmpdir.path(),
        "slurm:\n  teardown_grace: \"not-a-duration\"\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_dur =
        ComposeSpec::load_with_interpolation_vars(&bad_dur, &vars).expect_err("bad duration");
    let help_dur = err_dur
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(
        help_dur.contains("Check the value at `slurm.teardown_grace`"),
        "{help_dur}"
    );
}

#[test]
fn shorthand_desugaring_covers_top_level_service_readiness_placement_signal_and_dependency() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    let rich_shorthand = concat!(
        "version: 2\n",
        "runtime:\n",
        "  verify: blessed_base\n",
        "modules: [cuda/12.4]\n",
        "slurm:\n",
        "  complete_on: app\n",
        "  resume: /shared/ckpt\n",
        "  notify: ops@hpc.example\n",
        "  burst_buffer: \"#BB create_persistent name=ds\"\n",
        "  metrics: 15\n",
        "  watchdog: warn\n",
        "  signal: B:USR1@120\n",
        "  dependency: 99999\n",
        "  artifacts:\n",
        "    export_dir: ./artifacts\n",
        "    bundles:\n",
        "      logs:\n",
        "        - out/*.log\n",
        "  phases:\n",
        "    - name: init\n",
        "      enter: marker\n",
        "      exit: app:marker\n",
        "    - name: serve\n",
        "      enter: db:ready\n",
        "      exit: app:log:DONE\n",
        "    - name: teardown\n",
        "      enter: app:started\n",
        "      exit: app:exited\n",
        "services:\n",
        "  db:\n",
        "    image: /shared/images/db.sqsh\n",
        "    readiness: 5432\n",
        "    prepare: \"echo build-db\"\n",
        "    slurm:\n",
        "      placement: 0\n",
        "      mpi: pmix\n",
        "      scratch: true\n",
        "      failure_policy: abort\n",
        "  app:\n",
        "    image: /shared/images/app.sqsh\n",
        "    readiness: tcp://127.0.0.1:8080\n",
        "    prepare:\n",
        "      - echo step1\n",
        "      - echo step2\n",
        "    depends_on:\n",
        "      db: healthy\n",
        "    slurm:\n",
        "      placement: share:db\n",
        "      failure_policy: restart:2\n",
        "  worker_a:\n",
        "    image: /shared/images/worker.sqsh\n",
        "    readiness: sleep:5\n",
        "    depends_on:\n",
        "      db: started\n",
        "    slurm:\n",
        "      placement: count:1\n",
        "      failure_policy: restart\n",
        "  worker_b:\n",
        "    image: /shared/images/worker.sqsh\n",
        "    readiness: log:READY\n",
        "    depends_on:\n",
        "      db: completed_successfully\n",
        "    slurm:\n",
        "      placement: 50%\n",
        "      failure_policy: ignore\n",
        "  worker_c:\n",
        "    image: /shared/images/worker.sqsh\n",
        "    readiness: 127.0.0.1:9000\n",
        "    slurm:\n",
        "      placement: nodes:0\n",
        "      failure_policy: fail_job\n",
    );
    let p = write_spec(tmpdir.path(), rich_shorthand);
    let spec = ComposeSpec::load_with_interpolation_vars(&p, &vars).expect("load rich shorthand");
    assert_eq!(spec.version.as_deref(), Some("2"));
    assert_eq!(
        spec.runtime.verify.as_ref().map(|v| v.policy),
        Some(crate::trust::ContainerTrustPolicy::BlessedBase)
    );
    assert_eq!(spec.modules.load, vec!["cuda/12.4"]);
    assert_eq!(spec.slurm.complete_on_services(), vec!["app"]);
    assert_eq!(spec.slurm.resume_dir(), Some("/shared/ckpt"));
    assert_eq!(
        spec.slurm.notify.as_ref().map(|n| n.to.as_str()),
        Some("ops@hpc.example")
    );
    assert_eq!(
        spec.slurm.burst_buffer.as_ref().map(|b| b.directives.len()),
        Some(1)
    );
    assert_eq!(
        spec.slurm
            .metrics
            .as_ref()
            .and_then(|m| m.interval.map(|d| d.as_seconds())),
        Some(15)
    );
    assert_eq!(
        spec.slurm.watchdog.as_ref().map(|w| w.action),
        Some(Some(WatchdogAction::Warn))
    );
    assert_eq!(
        spec.slurm
            .signal
            .as_ref()
            .map(|s| (s.at.as_seconds(), s.shell)),
        Some((120, SignalShellTarget::Batch))
    );
    assert_eq!(
        spec.slurm.dependency.as_ref().and_then(|d| d.id.as_deref()),
        Some("99999")
    );
    assert_eq!(
        spec.slurm
            .artifacts
            .as_ref()
            .and_then(|a| a.bundles.get("logs"))
            .map(|b| b.paths.as_slice()),
        Some(&["out/*.log".to_string()][..])
    );
    assert_eq!(spec.slurm.phases.len(), 3);
    assert!(matches!(
        spec.services["db"].readiness,
        Some(ReadinessSpec::Tcp { port: 5432, .. })
    ));
    assert!(matches!(
        spec.services["app"].readiness,
        Some(ReadinessSpec::Tcp { port: 8080, .. })
    ));
    assert!(matches!(
        spec.services["worker_a"].readiness,
        Some(ReadinessSpec::Sleep { .. })
    ));
    assert!(matches!(
        spec.services["worker_b"].readiness,
        Some(ReadinessSpec::Log { .. })
    ));
    assert!(matches!(
        spec.services["worker_c"].readiness,
        Some(ReadinessSpec::Tcp { port: 9000, .. })
    ));

    // Additional valid shorthands: burst_buffer sequence, metrics bool, watchdog bool,
    // dependency string + singleton, sleep duration string, placement node: and bare range.
    let extra_ok = concat!(
        "slurm:\n",
        "  burst_buffer: [\"#BB stage_in\", \"#BB stage_out\"]\n",
        "  metrics: true\n",
        "  watchdog: true\n",
        "  dependency: \"afterany:555+singleton\"\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
        "    readiness: sleep:2m\n",
        "    slurm:\n",
        "      placement: \"0\"\n",
    );
    let p_extra = write_spec(tmpdir.path(), extra_ok);
    let spec_extra =
        ComposeSpec::load_with_interpolation_vars(&p_extra, &vars).expect("load extra shorthand");
    assert_eq!(
        spec_extra
            .slurm
            .burst_buffer
            .as_ref()
            .map(|b| b.directives.len()),
        Some(2)
    );
    assert!(
        spec_extra
            .slurm
            .dependency
            .as_ref()
            .is_some_and(|d| d.singleton)
    );

    // Invalid shorthand errors across modules, signal, dependency, phase trigger, readiness, placement, failure_policy.
    let bad_shorthands: &[(&str, &str)] = &[
        (
            "modules: [123]\nservices:\n  app:\n    image: alpine:3.20\n",
            "modules[0] must be a string",
        ),
        (
            "slurm:\n  signal: USR1\nservices:\n  app:\n    image: alpine:3.20\n",
            "must use '[B:]<SIGNAL>@<DURATION>'",
        ),
        (
            "slurm:\n  signal: \"@90s\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "must specify both signal name and lead time",
        ),
        (
            "slurm:\n  dependency: \"\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "must not be empty",
        ),
        (
            "slurm:\n  dependency: \"123+\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "empty '+' clause",
        ),
        (
            "slurm:\n  dependency: \"123+456\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "multiple job ids",
        ),
        (
            "slurm:\n  phases:\n    - name: p\n      enter: bogus\nservices:\n  app:\n    image: alpine:3.20\n",
            "must be 'marker'",
        ),
        (
            "slurm:\n  phases:\n    - name: p\n      enter: app:unknown_evt\nservices:\n  app:\n    image: alpine:3.20\n",
            "unrecognized trigger",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: 70000\n",
            "between 1 and 65535",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: tcp://localhost\n",
            "must include a port",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: tcp://localhost:nope\n",
            "invalid TCP port",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: tcp:nope\n",
            "invalid TCP port",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: bogus\n",
            "is not recognized",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement: -1\n",
            "non-negative node index",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement: count:abc\n",
            "positive integer",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement: half%\n",
            "integer percentage",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      failure_policy: restart:abc\n",
            "positive integer after 'restart:'",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      failure_policy: bogus\n",
            "is not recognized",
        ),
    ];
    for (yaml, needle) in bad_shorthands {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected error for:\n{yaml}"));
        let msg = format!("{err:#}");
        assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
    }
}

#[test]
fn overlays_tags_extends_and_merge_rules_cover_error_and_edge_cases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    // 1. Sequence-level !reset and !override tags, volume target replacement,
    //    placement variant switching, and mixed list/map env + depends_on merging.
    let base = tmpdir.path().join("base.yaml");
    fs::write(
        &base,
        concat!(
            "slurm:\n",
            "  setup: [\"echo a\"]\n",
            "services:\n",
            "  db:\n",
            "    image: redis:7\n",
            "  cache:\n",
            "    image: redis:7\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    volumes: [\"/a:/data\", \"/b:/logs\"]\n",
            "    environment:\n",
            "      - A=1\n",
            "      - B=2\n",
            "    depends_on:\n",
            "      - db\n",
            "    slurm:\n",
            "      placement:\n",
            "        node_count: 1\n",
            "        start_index: 0\n",
            "        exclude: \"1\"\n",
        ),
    )
    .expect("base");
    let overlay = tmpdir.path().join("overlay.yaml");
    fs::write(
        &overlay,
        concat!(
            "slurm:\n",
            "  setup: [!reset \"dropped\", !override \"echo a\", \"echo b\"]\n",
            "services:\n",
            "  app:\n",
            "    volumes: [\"/new_a:/data\"]\n",
            "    environment:\n",
            "      B: \"22\"\n",
            "      C: \"3\"\n",
            "    depends_on:\n",
            "      cache:\n",
            "        condition: service_started\n",
            "    slurm:\n",
            "      placement:\n",
            "        share_with: db\n",
        ),
    )
    .expect("overlay");
    let (merged, _prov) =
        ComposeSpec::load_many_with_provenance(&[base.clone(), overlay.clone()], &vars)
            .expect("merge overlays");
    assert_eq!(merged.slurm.setup, vec!["echo a", "echo b"]);
    let app = &merged.services["app"];
    assert_eq!(app.volumes, vec!["/new_a:/data", "/b:/logs"]);
    assert_eq!(
        app.slurm
            .placement
            .as_ref()
            .and_then(|p| p.share_with.as_deref()),
        Some("db")
    );
    assert!(
        app.slurm
            .placement
            .as_ref()
            .and_then(|p| p.node_count)
            .is_none()
    );
    assert!(
        app.slurm
            .placement
            .as_ref()
            .and_then(|p| p.start_index)
            .is_none()
    );
    assert!(
        app.slurm
            .placement
            .as_ref()
            .is_none_or(|p| p.exclude.is_none())
    );
    let dep_names: Vec<String> = app
        .depends_on
        .entries()
        .expect("deps")
        .into_iter()
        .map(|d| d.name)
        .collect();
    assert!(dep_names.contains(&"db".to_string()) && dep_names.contains(&"cache".to_string()));

    // 2. Root !reset produces empty mapping (fails missing `services`), non-map base replaced by map overlay,
    //    and non-map child overlay fails validation.
    let reset_root = tmpdir.path().join("reset-root.yaml");
    fs::write(&reset_root, "!reset\n").expect("reset root");
    let err_rr = ComposeSpec::load_many_with_provenance(&[base.clone(), reset_root], &vars)
        .expect_err("root reset clears services");
    assert!(format!("{err_rr:#}").contains("services"), "{err_rr:#}");

    let scalar_base = tmpdir.path().join("scalar-base.yaml");
    fs::write(&scalar_base, "null\n").expect("scalar base");
    let (from_scalar, _) =
        ComposeSpec::load_many_with_provenance(&[scalar_base, base.clone()], &vars)
            .expect("map overlay replaces non-map base");
    assert!(from_scalar.services.contains_key("app"));

    let scalar_child = tmpdir.path().join("scalar-child.yaml");
    fs::write(&scalar_child, "\"not-a-mapping\"\n").expect("scalar child");
    assert!(ComposeSpec::load_many_with_provenance(&[base.clone(), scalar_child], &vars).is_err());

    // Unsupported root YAML tag mentions `<root>`.
    let bad_tag = tmpdir.path().join("bad-tag.yaml");
    fs::write(
        &bad_tag,
        "!bogus\nservices:\n  app:\n    image: alpine:3.20\n",
    )
    .expect("bad tag");
    let err_tag = ComposeSpec::load_with_interpolation_vars(&bad_tag, &vars).expect_err("bad tag");
    assert!(format!("{err_tag:#}").contains("<root>"), "{err_tag:#}");

    // Non-string entry in environment list during overlay merge fails.
    let bad_env_list = tmpdir.path().join("bad-env-list.yaml");
    fs::write(
        &bad_env_list,
        "services:\n  app:\n    environment:\n      - 123\n",
    )
    .expect("bad env list");
    let err_el = ComposeSpec::load_many_with_provenance(&[base, bad_env_list], &vars)
        .expect_err("non-string env entry");
    assert!(
        format!("{err_el:#}").contains("KEY=VALUE strings"),
        "{err_el:#}"
    );

    // 3. parse_service_extends error cases + root extends errors + cycles + external missing service.
    let no_services_ext = tmpdir.path().join("no-svcs.yaml");
    fs::write(&no_services_ext, "slurm:\n  nodes: 1\n").expect("no svcs");
    let ext_only_other = tmpdir.path().join("other-svc.yaml");
    fs::write(
        &ext_only_other,
        "services:\n  other:\n    image: alpine:3.20\n",
    )
    .expect("other");

    let extends_error_cases: &[(&str, &str)] = &[
        (
            "extends: 123\nservices:\n  app:\n    image: alpine:3.20\n",
            "root extends must be a file path string",
        ),
        (
            "services:\n  app:\n    extends: 123\n",
            "extends must be a string or mapping",
        ),
        (
            "services:\n  app:\n    extends:\n      1: foo\n",
            "non-string key",
        ),
        (
            "services:\n  app:\n    extends:\n      file: 123\n      service: a\n",
            "extends.file must be a string",
        ),
        (
            "services:\n  app:\n    extends:\n      service: 123\n",
            "extends.service must be a string",
        ),
        (
            "services:\n  app:\n    extends:\n      service: a\n      bogus: b\n",
            "unsupported key 'bogus'",
        ),
        (
            "services:\n  app:\n    extends:\n      file: base.yaml\n",
            "must include a service",
        ),
        (
            "services:\n  a:\n    extends: b\n  b:\n    extends: a\n",
            "service extends cycle detected",
        ),
        (
            "services:\n  app:\n    extends: no-svcs.yaml\n",
            "does not define services",
        ),
        (
            "services:\n  app:\n    extends:\n      file: other-svc.yaml\n      service: missing\n",
            "was not found",
        ),
    ];
    for (yaml, needle) in extends_error_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected extends error for:\n{yaml}"));
        let msg = format!("{err:#}");
        assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
    }

    // File-level extends cycle.
    let cyc_a = tmpdir.path().join("cyc-a.yaml");
    let cyc_b = tmpdir.path().join("cyc-b.yaml");
    fs::write(
        &cyc_a,
        "extends: cyc-b.yaml\nservices:\n  a:\n    image: alpine\n",
    )
    .expect("cyc_a");
    fs::write(
        &cyc_b,
        "extends: cyc-a.yaml\nservices:\n  b:\n    image: alpine\n",
    )
    .expect("cyc_b");
    let err_cyc = ComposeSpec::load_with_interpolation_vars(&cyc_a, &vars).expect_err("file cycle");
    assert!(
        format!("{err_cyc:#}").contains("extends cycle detected"),
        "{err_cyc:#}"
    );
}

#[test]
fn compose_validation_covers_verify_isolation_host_backend_deps_phases_extract_and_secrets() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    // 1. RuntimeVerifyConfig::validate & RuntimeIsolationConfig::disables_any_default unit checks.
    assert!(!RuntimeIsolationConfig::default().disables_any_default());
    assert!(
        !RuntimeIsolationConfig {
            mount_home: Some(true),
            remap_root: Some(true),
        }
        .disables_any_default()
    );
    assert!(
        RuntimeIsolationConfig {
            mount_home: Some(false),
            remap_root: None,
        }
        .disables_any_default()
    );
    assert!(
        RuntimeIsolationConfig {
            mount_home: None,
            remap_root: Some(false),
        }
        .disables_any_default()
    );

    let half_oidc = RuntimeVerifyConfig {
        cert_identity: Some("ci@hpc.example".into()),
        cert_oidc_issuer: None,
        ..RuntimeVerifyConfig::default()
    };
    assert!(
        half_oidc
            .validate()
            .expect_err("half oidc")
            .to_string()
            .contains("cert_identity` and `cert_oidc_issuer")
    );
    let cosign_no_auth = RuntimeVerifyConfig {
        policy: crate::trust::ContainerTrustPolicy::BlessedBase,
        method: RuntimeVerifyMethod::Cosign,
        ..RuntimeVerifyConfig::default()
    };
    assert!(
        cosign_no_auth
            .validate()
            .expect_err("cosign needs auth")
            .to_string()
            .contains("method=cosign requires")
    );
    assert!(
        RuntimeVerifyConfig {
            policy: crate::trust::ContainerTrustPolicy::Off,
            method: RuntimeVerifyMethod::Cosign,
            ..RuntimeVerifyConfig::default()
        }
        .validate()
        .is_ok()
    );

    // 2. Host backend rejects active verify, isolation disabling defaults, and service read_only.
    let validation_error_cases: &[(&str, &str)] = &[
        (
            "runtime:\n  backend: host\n  verify: blessed_base\nservices:\n  app:\n    command: [\"true\"]\n",
            "runtime.verify is not supported with runtime.backend: host",
        ),
        (
            "runtime:\n  backend: host\n  isolation:\n    mount_home: false\nservices:\n  app:\n    command: [\"true\"]\n",
            "runtime.isolation is not supported with runtime.backend: host",
        ),
        (
            "runtime:\n  backend: host\nservices:\n  app:\n    command: [\"true\"]\n    read_only: true\n",
            "sets read_only: true, which is not supported with runtime.backend: host",
        ),
        (
            "runtime:\n  verify: blessed_base\nservices:\n  app:\n    image: dockerd://local-app:latest\n",
            "local daemon scheme disallowed",
        ),
        (
            "runtime:\n  verify: blessed_base\nservices:\n  app:\n    image: podman://local-app:latest\n",
            "local daemon scheme disallowed",
        ),
        (
            "runtime:\n  verify: blessed_base\nservices:\n  app:\n    image: docker://python:3.12\n",
            "must be pinned with an immutable @sha256:",
        ),
        // Self-only depends_on (only 1 service defined) gives self-dependency help text.
        (
            "services:\n  solo:\n    image: alpine:3.20\n    depends_on: [ghost]\n",
            "cannot depend on itself",
        ),
        // slurm.phases bad service name and `on: healthy` without readiness.
        (
            "slurm:\n  phases:\n    - name: p\n      enter: ghost:started\nservices:\n  app:\n    image: alpine:3.20\n",
            "slurm.phases[0].enter.service",
        ),
        (
            "slurm:\n  phases:\n    - name: p\n      enter: app:healthy\nservices:\n  app:\n    image: alpine:3.20\n",
            "has no readiness probe configured",
        ),
        // slurm.extract bad service name.
        (
            "slurm:\n  extract:\n    - name: loss\n      service: ghost\n      pattern: \"loss=([0-9.]+)\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "slurm.extract[0].service",
        ),
        // Secrets with both or neither source.
        (
            "secrets:\n  API_KEY:\n    file: a\n    env: B\nservices:\n  app:\n    image: alpine:3.20\n",
            "not both",
        ),
        (
            "secrets:\n  API_KEY: {}\nservices:\n  app:\n    image: alpine:3.20\n",
            "either 'file' or 'env'",
        ),
    ];
    for (yaml, needle) in validation_error_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected validation error for:\n{yaml}"));
        let msg = format!("{err:#}");
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(
            msg.contains(needle) || help.contains(needle),
            "expected '{needle}' in msg:\n{msg}\nhelp:\n{help}"
        );
    }

    // 3. Enforcing verify ALLOWS local .sqsh and .sif artifacts as well as @sha256-pinned remote images.
    let enforcing_ok = concat!(
        "runtime:\n",
        "  verify: blessed_base\n",
        "services:\n",
        "  sqsh_svc:\n",
        "    image: images/base.sqsh\n",
        "  sif_svc:\n",
        "    image: images/base.sif\n",
        "  pinned_svc:\n",
        "    image: docker://ghcr.io#org/app@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n",
    );
    let p_ok = write_spec(tmpdir.path(), enforcing_ok);
    ComposeSpec::load_with_interpolation_vars(&p_ok, &vars)
        .expect("strict verify should allow .sqsh, .sif, and @sha256-pinned remote images");
}

#[test]
fn validation_helpers_cover_duration_array_path_time_phase_and_regex_error_branches() {
    use super::validation::*;

    // SpecDuration From<u64> and From<SpecDuration> conversions.
    let dur: SpecDuration = 42u64.into();
    let secs: u64 = dur.into();
    assert_eq!(secs, 42);

    // parse_spec_duration whitespace and u64 overflow branches.
    assert!(parse_spec_duration("10 s").is_err());
    assert!(parse_spec_duration("213503982334602d").is_err());
    assert!(parse_spec_duration("18446744073709551615s1s").is_err());

    // validate_slurm_array_spec error branches.
    for bad in ["0-5%2%3", "%2", "0-10:2:3", "0-5-10", "5:2", "abc"] {
        assert!(
            validate_slurm_array_spec(Some(bad), "slurm.array").is_err(),
            "expected array error for '{bad}'"
        );
    }

    // validate_shell_hook_script null byte rejection.
    assert!(validate_shell_hook_script("echo \0", "slurm.prologue").is_err());

    // parse_duration_seconds empty, numeric, and invalid.
    assert!(parse_duration_seconds("").is_err());
    assert_eq!(parse_duration_seconds("42").expect("raw seconds"), 42);
    assert!(parse_duration_seconds("not-a-number").is_err());

    // validate_artifact_path & validate_resume_path edge cases.
    assert!(validate_artifact_path("   ").is_err());
    assert!(validate_artifact_path("/hpc-compose/job/a\nb").is_err());
    validate_artifact_path("./out.bin").expect("relative artifact with CurDir normalizes");
    validate_resume_path("/scratch/./ckpt").expect("resume path with CurDir normalizes");

    // validate_service_name empty and invalid characters.
    assert!(validate_service_name("").is_err());
    assert!(validate_service_name("-bad-name").is_err());

    // validate_mount_syntax empty container path.
    assert!(validate_mount_syntax("/host:", "services.app.volumes[0]").is_err());

    // parse_slurm_time_limit empty and unsupported formats.
    assert!(parse_slurm_time_limit("").is_err());
    assert!(parse_slurm_time_limit("1-2:3:4:5").is_err());
    assert!(parse_slurm_time_limit("1:2:3:4").is_err());

    // gres_gpu_count unparseable count returns None.
    assert_eq!(gres_gpu_count("gpu:a100:0"), None);

    // validate_phase_identifier error branches.
    assert!(validate_phase_identifier("", "slurm.phases[0].name").is_err());
    assert!(validate_phase_identifier(" lead ", "slurm.phases[0].name").is_err());
    assert!(validate_phase_identifier(&"a".repeat(65), "slurm.phases[0].name").is_err());
    assert!(validate_phase_identifier("-bad", "slurm.phases[0].name").is_err());

    // validate_portable_phase_ere and reject_non_portable_escape branches.
    for bad in [
        "",
        "a\0b",
        "a\nb",
        "trailing\\",
        "[unclosed",
        r"\w+",
        r"\s+",
        r"\t",
        r"\z",
    ] {
        assert!(
            validate_portable_phase_ere(bad, "slurm.phases[0].enter.pattern").is_err(),
            "expected portable ERE error for '{bad}'"
        );
    }
}

#[test]
fn validate_root_covers_version_variants_v1_hints_compose_migration_hints_and_env_errors() {
    use super::validation::validate_root;

    // Numeric version 2 is accepted; numeric version 9 and docker-compose 2.4 / 3.8 and tagged values are rejected.
    let v2_num: serde_norway::Value =
        serde_norway::from_str("version: 2\nservices:\n  app:\n    image: alpine:3.20\n")
            .expect("yaml");
    validate_root(&v2_num).expect("numeric version 2 allowed");

    for (yaml, needle) in [
        (
            "version: 9\nservices:\n  app:\n    image: alpine:3.20\n",
            "version: \"2\"",
        ),
        (
            "version: \"2.4\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "Docker Compose",
        ),
        (
            "version: \"3.8\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "Docker Compose",
        ),
        (
            "version: !custom \"2\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "tagged value",
        ),
        (
            "x-slurm:\n  partition: gpu\nservices:\n  app:\n    image: alpine:3.20\n",
            "`x-slurm` was renamed to `slurm`",
        ),
        (
            "bogus_top_key: 1\nservices:\n  app:\n    image: alpine:3.20\n",
            "spec reference",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    x-runtime: {}\n",
            "`x-runtime.prepare` was flattened",
        ),
    ] {
        let val: serde_norway::Value = serde_norway::from_str(yaml).expect("parse yaml");
        let err = validate_root(&val).expect_err(&format!("expected error for:\n{yaml}"));
        let msg = format!("{err:#}");
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(
            msg.contains(needle) || help.contains(needle),
            "expected '{needle}' in msg={msg:?} help={help:?}"
        );
    }

    // Exercise every Compose migration hint under services.<name>.
    let compose_keys = [
        ("links: [db]", "links are not needed"),
        ("container_name: foo", "container and host names"),
        ("mem_limit: 4g", "memory is requested from Slurm"),
        ("cpus: 2", "CPUs are requested from Slurm"),
        ("shm_size: 1g", "shared memory (/dev/shm)"),
        ("ulimits: {}", "resource limits come from Slurm"),
        ("devices: []", "devices are not mapped individually"),
        ("user: \"1000\"", "containers run as your cluster user"),
        ("privileged: true", "privileges and Linux capabilities"),
        ("profiles: [dev]", "Compose profiles are not supported"),
        ("secrets: [api]", "service-level secrets are not supported"),
        ("configs: [cfg]", "configs are not supported"),
        ("logging: {}", "logging drivers are not supported"),
        ("labels: {}", "labels have no effect on Slurm jobs"),
        ("tty: true", "batch services have no interactive terminal"),
    ];
    for (snippet, needle) in compose_keys {
        let yaml = format!("services:\n  app:\n    image: alpine:3.20\n    {snippet}\n");
        let val: serde_norway::Value = serde_norway::from_str(&yaml).expect("parse yaml");
        let err =
            validate_root(&val).expect_err(&format!("expected unsupported key for {snippet}"));
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(
            help.contains(needle),
            "expected '{needle}' in help for {snippet}, got:\n{help}"
        );
    }

    // Top-level environment with non-string mapping key hits explain_authoring_type_error.
    let bad_env_err = ComposeSpec::load_with_interpolation_vars_from_str(
        Path::new("compose.yaml"),
        "environment:\n  123: value\nservices:\n  app:\n    image: alpine:3.20\n",
        &BTreeMap::new(),
    )
    .expect_err("non-string environment key should explain error");
    assert!(bad_env_err.to_string().contains("environment"));
}
