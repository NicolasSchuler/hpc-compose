use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;

use miette::Diagnostic;

use super::write_spec;
use crate::spec::*;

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

    // Keep the embedded starter YAML snippet valid against the current spec parser.
    let starter = write_spec(tmpdir.path(), crate::spec_error::MINIMAL_COMPOSE_EXAMPLE);
    let parsed = ComposeSpec::load(&starter).expect("minimal compose example must parse");
    assert!(parsed.services.contains_key("app"));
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
