use std::fs;
use std::path::Path;

use anyhow::Result;
use serde_norway::Value;

use super::merge::load_merged_authoring_value;
use super::{
    BestEffortServiceEntry, LoadSession, extract_service_names_best_effort,
    load_raw_specs_with_provenance,
};

fn load_resolved_authoring_value(path: &Path) -> Result<Value> {
    load_merged_authoring_value(&[path.to_path_buf()], None, &mut LoadSession::default())
}

fn resolved_image(path: &Path, service_name: &str) -> String {
    let value = load_resolved_authoring_value(path).expect("resolve spec");
    value["services"][service_name]["image"]
        .as_str()
        .expect("resolved image")
        .to_string()
}

#[test]
fn yaml_looking_service_name_requires_explicit_extends_mapping() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let compose = directory.path().join("compose.yaml");
    fs::write(
        &compose,
        "services:\n  worker.yaml:\n    image: same-file:1\n  task:\n    extends: worker.yaml\n",
    )
    .expect("write spec");

    let error = load_resolved_authoring_value(&compose).expect_err("ambiguous reference");
    let diagnostic = format!("{error:#}");
    assert!(diagnostic.contains("could name a service in this file or an external file"));
    assert!(diagnostic.contains("extends: {service: worker.yaml}"));
    assert!(diagnostic.contains("extends: {file: worker.yaml, service: task}"));
}

#[test]
fn explicit_mapping_resolves_yaml_looking_service_or_external_file() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let compose = directory.path().join("compose.yaml");
    fs::write(
        directory.path().join("worker.yaml"),
        "services:\n  task:\n    image: external:1\n",
    )
    .expect("write external spec");
    fs::write(
        &compose,
        "services:\n  worker.yaml:\n    image: same-file:1\n  task:\n    extends: {service: worker.yaml}\n",
    )
    .expect("write spec");
    assert_eq!(resolved_image(&compose, "task"), "same-file:1");

    fs::write(
        &compose,
        "services:\n  worker.yaml:\n    image: same-file:1\n  task:\n    extends: {file: worker.yaml, service: task}\n",
    )
    .expect("write spec");
    assert_eq!(resolved_image(&compose, "task"), "external:1");
}

#[test]
fn unambiguous_string_extends_keeps_existing_meaning() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let compose = directory.path().join("compose.yaml");
    fs::write(
        directory.path().join("worker.yaml"),
        "services:\n  task:\n    image: external:1\n",
    )
    .expect("write external spec");
    fs::write(&compose, "services:\n  task:\n    extends: worker.yaml\n").expect("write spec");
    assert_eq!(resolved_image(&compose, "task"), "external:1");

    fs::write(
        &compose,
        "services:\n  template:\n    image: same-file:1\n  task:\n    extends: template\n",
    )
    .expect("write spec");
    assert_eq!(resolved_image(&compose, "task"), "same-file:1");
}

#[test]
fn overlay_merge_handles_modules_shapes_env_file_reset_and_provenance_fallback() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let base = dir.path().join("base.yaml");
    let overlay1 = dir.path().join("overlay1.yaml");
    let overlay2 = dir.path().join("overlay2.yaml");
    fs::write(
        &base,
        r#"
modules: [cuda/12.1]
services:
  app:
    image: alpine:3.20
    env_file: base.env
    environment:
      BASE: "1"
    modules:
      purge: true
      load: [gcc/12]
    readiness: tcp:8080
"#,
    )
    .expect("base");
    fs::write(
        &overlay1,
        r#"
modules:
  purge: true
  load: [nccl/2.20]
services:
  app:
    env_file: extra.env
    modules: [openmpi/5]
"#,
    )
    .expect("overlay1");
    fs::write(
        &overlay2,
        r#"
services:
  app:
    readiness: !reset
"#,
    )
    .expect("overlay2");

    let (spec, prov) =
        load_raw_specs_with_provenance(&[base.clone(), overlay1.clone(), overlay2.clone()])
            .expect("merge overlays");
    assert!(spec.modules.purge);
    assert_eq!(spec.modules.load, vec!["cuda/12.1", "nccl/2.20"]);
    let app = spec.services.get("app").expect("app");
    assert!(app.modules.purge);
    assert_eq!(app.modules.load, vec!["gcc/12", "openmpi/5"]);
    assert_eq!(
        app.env_file.as_ref().expect("env_file").paths(),
        vec!["base.env", "extra.env"]
    );
    assert!(app.readiness.is_none());
    assert_eq!(
        prov.source_file_for("services.app.image.nested_hint"),
        Some(base.as_path())
    );
    assert!(!prov.field_sources.contains_key("services.app.readiness"));
    assert!(
        !prov
            .field_sources
            .contains_key("services.app.readiness.tcp")
    );

    // Root-level !override replaces entire base document cleanly.
    let full_replace = dir.path().join("replace.yaml");
    fs::write(
        &full_replace,
        "!override\nservices:\n  only:\n    image: redis:7\n",
    )
    .expect("replace");
    let (replaced, rep_prov) =
        load_raw_specs_with_provenance(&[base.clone(), full_replace.clone()])
            .expect("root override");
    assert!(replaced.services.contains_key("only"));
    assert!(!replaced.services.contains_key("app"));
    assert_eq!(
        rep_prov.source_file_for("services.only.image"),
        Some(full_replace.as_path())
    );

    // Malformed environment list entry inside overlay surfaces InvalidEnvironmentEntry.
    let bad_env = dir.path().join("bad-env.yaml");
    fs::write(
        &bad_env,
        "services:\n  app:\n    environment:\n      - NO_EQUALS_SIGN\n",
    )
    .expect("bad env");
    let err = load_raw_specs_with_provenance(&[base, bad_env]).expect_err("invalid env");
    assert!(
        format!("{err:#}").contains("KEY=VALUE"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn overlay_reset_with_payload_and_variant_aware_shorthand_merge() {
    let dir = tempfile::tempdir().expect("tempdir");

    let base = dir.path().join("base.yaml");
    fs::write(
        &base,
        concat!(
            "slurm:\n",
            "  signal: B:USR1@2m\n",
            "  metrics:\n",
            "    enabled: true\n",
            "    interval: 10s\n",
            "    collectors: [gpu, cpu]\n",
            "services:\n",
            "  db:\n",
            "    image: redis:7\n",
            "    command: [\"redis-server\"]\n",
            "    readiness: http://localhost:8080/health\n",
            "  app:\n",
            "    image: python:3.12\n",
            "    command: [\"python\", \"app.py\"]\n",
            "    volumes:\n",
            "      - ./a:/a\n",
            "    depends_on:\n",
            "      db: healthy\n",
            "    slurm:\n",
            "      failure_policy: restart:3\n",
        ),
    )
    .expect("base");
    let overlay = dir.path().join("overlay.yaml");
    fs::write(
        &overlay,
        concat!(
            "slurm:\n",
            "  signal: USR1@90s\n",
            "  metrics: 30s\n",
            "services:\n",
            "  db:\n",
            "    readiness: tcp:6379\n",
            "  app:\n",
            "    command: [\"python\", \"override.py\"]\n",
            "    volumes: !reset [\"./ignored:/ignored\"]\n",
            "    slurm:\n",
            "      failure_policy: ignore\n",
        ),
    )
    .expect("overlay");
    let (spec, prov) =
        load_raw_specs_with_provenance(&[base.clone(), overlay.clone()]).expect("merge");
    // Minimal shorthand desugaring preserves base `shell: batch` and `collectors: [gpu, cpu]`!
    let signal = spec.slurm.signal.as_ref().expect("signal");
    assert_eq!(signal.at.as_seconds(), 90);
    assert_eq!(signal.shell, crate::spec::SignalShellTarget::Batch);
    let metrics = spec.slurm.metrics.as_ref().expect("metrics");
    assert_eq!(metrics.interval.map(|d| d.as_seconds()), Some(30));
    assert_eq!(metrics.collectors.len(), 2);
    // Variant-aware replacement switches `db.readiness` from http to tcp cleanly!
    let db = spec.services.get("db").expect("db");
    assert!(matches!(
        db.readiness,
        Some(crate::spec::ReadinessSpec::Tcp { port: 6379, .. })
    ));
    let app = spec.services.get("app").expect("app");
    assert!(app.volumes.is_empty());
    assert_eq!(
        app.slurm.failure_policy.as_ref().map(|fp| fp.mode),
        Some(crate::spec::ServiceFailureMode::Ignore)
    );
    assert_eq!(
        app.slurm
            .failure_policy
            .as_ref()
            .and_then(|fp| fp.max_restarts),
        None
    );
    assert_eq!(
        prov.source_file_for("services.app.depends_on[db].condition"),
        Some(base.as_path())
    );
    assert_eq!(
        prov.source_file_for("services.app.command"),
        Some(overlay.as_path())
    );

    let bad_nested = dir.path().join("bad-nested.yaml");
    fs::write(
        &bad_nested,
        "services:\n  app:\n    volumes: !reset [!bogus \"./x:/x\"]\n",
    )
    .expect("bad nested");
    let err = load_raw_specs_with_provenance(&[base, bad_nested])
        .expect_err("unknown nested tag under !reset must fail");
    assert!(format!("{err:#}").contains("!bogus"), "got: {err:#}");
}

#[test]
fn load_session_caches_documents_by_canonical_identity() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sub = dir.path().join("sub");
    fs::create_dir_all(&sub).expect("create sub");

    let common = dir.path().join("common.yaml");
    let initial = "services:\n  base:\n    image: alpine:3.20\n";
    fs::write(&common, initial).expect("write common");

    let mut session = LoadSession::default();
    let dot_path = dir.path().join("./common.yaml");
    let parent_path = sub.join("../common.yaml");

    let first = session.text(&dot_path, false).expect("first read");
    assert_eq!(first.as_ref(), initial);

    let updated = "services:\n  base:\n    image: alpine:3.21\n";
    fs::write(&common, updated).expect("update common");

    let second = session.text(&parent_path, false).expect("cached read");
    assert_eq!(second.as_ref(), initial);
    assert_eq!(session.documents.len(), 1);

    #[cfg(unix)]
    {
        let link = dir.path().join("common-link.yaml");
        std::os::unix::fs::symlink(&common, &link).expect("symlink");
        let via_link = session.text(&link, false).expect("symlink cached read");
        assert_eq!(via_link.as_ref(), initial);
        assert_eq!(session.documents.len(), 1);
    }

    let err = session
        .verify_unchanged()
        .expect_err("changed file must fail verification");
    assert!(
        format!("{err:#}").contains(&dot_path.display().to_string()),
        "unexpected error: {err:#}"
    );
}

#[test]
fn extract_service_names_best_effort_handles_services_steps_reset_and_unresolved_vars() {
    let dir = tempfile::tempdir().expect("tempdir");
    let compose = dir.path().join("compose.yaml");
    fs::write(
        &compose,
        "services:\n  db: !reset\n  trainer:\n    image: ${UNSET_IMAGE}\n",
    )
    .expect("write compose");
    assert_eq!(
        extract_service_names_best_effort(&compose).expect("extract services"),
        vec![
            BestEffortServiceEntry {
                name: "db".into(),
                reset: true,
            },
            BestEffortServiceEntry {
                name: "trainer".into(),
                reset: false,
            },
        ]
    );

    let steps = dir.path().join("steps.yaml");
    fs::write(&steps, "steps:\n  prep:\n    image: alpine\n").expect("write steps");
    assert_eq!(
        extract_service_names_best_effort(&steps).expect("extract steps"),
        vec![BestEffortServiceEntry {
            name: "prep".into(),
            reset: false,
        }]
    );

    let empty = dir.path().join("empty.yaml");
    fs::write(&empty, "name: only-name\n").expect("write empty");
    assert!(
        extract_service_names_best_effort(&empty)
            .expect("extract empty")
            .is_empty()
    );
}

#[test]
fn extends_resolution_rejects_cycles_invalid_shapes_and_missing_external_targets() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Root extends cycle detection.
    let a = dir.path().join("a.yaml");
    let b = dir.path().join("b.yaml");
    fs::write(
        &a,
        "extends: b.yaml\nservices:\n  app:\n    image: alpine\n",
    )
    .expect("write a");
    fs::write(
        &b,
        "extends: a.yaml\nservices:\n  app:\n    image: alpine\n",
    )
    .expect("write b");
    let err = load_resolved_authoring_value(&a).expect_err("root cycle must fail");
    assert!(
        format!("{err:#}").contains("extends cycle detected"),
        "{err:#}"
    );

    // 2. Non-string root extends.
    let non_str_root = dir.path().join("non-str-root.yaml");
    fs::write(&non_str_root, "extends: 42\n").expect("write non-str");
    let err = load_resolved_authoring_value(&non_str_root).expect_err("non-string root extends");
    assert!(
        err.to_string()
            .contains("root extends must be a file path string"),
        "{err:#}"
    );

    // 3. Root extends with absolute path works cleanly.
    let abs_base = dir.path().join("abs-base.yaml");
    let abs_child = dir.path().join("abs-child.yaml");
    fs::write(&abs_base, "services:\n  app:\n    image: base:1\n").expect("write abs base");
    fs::write(
        &abs_child,
        format!(
            "extends: {}\nservices:\n  app:\n    working_dir: /work\n",
            abs_base.display()
        ),
    )
    .expect("write abs child");
    assert_eq!(resolved_image(&abs_child, "app"), "base:1");

    // 4. Same-file service extends cycle.
    let svc_cycle = dir.path().join("svc-cycle.yaml");
    fs::write(
        &svc_cycle,
        "services:\n  one:\n    extends: two\n  two:\n    extends: one\n",
    )
    .expect("write svc cycle");
    let err = load_resolved_authoring_value(&svc_cycle).expect_err("service cycle");
    assert!(
        err.to_string().contains("service extends cycle detected"),
        "{err:#}"
    );

    // 5. Invalid service extends shapes.
    let no_services_file = dir.path().join("no-services.yaml");
    fs::write(&no_services_file, "name: empty\n").expect("write no services");
    let other_services_file = dir.path().join("other-services.yaml");
    fs::write(
        &other_services_file,
        "services:\n  different:\n    image: alpine\n",
    )
    .expect("write other services");

    for (label, body, expected) in [
        (
            "non-string non-mapping",
            "services:\n  app:\n    extends: 99\n",
            "must be a string or mapping",
        ),
        (
            "non-string mapping key",
            "services:\n  app:\n    extends:\n      1: foo\n",
            "non-string key",
        ),
        (
            "non-string extends.file",
            "services:\n  app:\n    extends:\n      file: 123\n      service: app\n",
            "extends.file must be a string",
        ),
        (
            "non-string extends.service",
            "services:\n  app:\n    extends:\n      service: 123\n",
            "extends.service must be a string",
        ),
        (
            "unsupported key in extends",
            "services:\n  app:\n    extends:\n      service: app\n      bogus: true\n",
            "uses unsupported key 'bogus'",
        ),
        (
            "missing extends.service",
            "services:\n  app:\n    extends:\n      file: other-services.yaml\n",
            "must include a service",
        ),
        (
            "external file lacks services",
            "services:\n  app:\n    extends:\n      file: no-services.yaml\n      service: app\n",
            "does not define services",
        ),
        (
            "external file missing service",
            "services:\n  app:\n    extends:\n      file: other-services.yaml\n      service: missing\n",
            "was not found",
        ),
    ] {
        let path = dir
            .path()
            .join(format!("{}.yaml", label.replace([' ', '/'], "_")));
        fs::write(&path, body).expect("write invalid extends");
        let err = load_resolved_authoring_value(&path).expect_err(label);
        assert!(
            format!("{err:#}").contains(expected),
            "{label}: expected {expected:?}, got {err:#}"
        );
    }

    // 6. Diamond same-file extends reuses permanently resolved base cleanly.
    let diamond = dir.path().join("diamond.yaml");
    fs::write(
        &diamond,
        "services:\n  base:\n    image: shared:1\n  left:\n    extends: base\n  right:\n    extends: base\n  scalar_svc: null\n",
    )
    .expect("write diamond");
    assert_eq!(resolved_image(&diamond, "left"), "shared:1");
    assert_eq!(resolved_image(&diamond, "right"), "shared:1");
}

#[test]
fn overlay_merge_handles_placement_volumes_lists_root_reset_and_tag_errors() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Placement selector replacement, volume target override, dedup-append vs replace lists,
    //    depends_on mixed list/mapping merge, and phase trigger variant replacement.
    let base = dir.path().join("base.yaml");
    let overlay = dir.path().join("overlay.yaml");
    fs::write(
        &base,
        r#"
environment:
  - A=1
slurm:
  setup: ["echo one", "echo two"]
  submit_args: ["--exclusive"]
  complete_on: [app]
  phases:
    - name: boot
      enter:
        type: log
        service: app
        pattern: "^ready$"
services:
  db:
    image: redis:7
  app:
    image: python:3.12
    entrypoint: ["/bin/sh", "-c"]
    volumes:
      - ./data:/data:ro
      - ./logs:/logs
    depends_on:
      - db
    slurm:
      placement:
        node_range: 0-1
        start_index: 0
        exclude: node01
      failure_policy:
        mode: restart
        max_restarts: 5
        backoff: 10s
"#,
    )
    .expect("write base");

    fs::write(
        &overlay,
        r#"
environment:
  B: "2"
slurm:
  setup: ["echo two", "echo three"]
  submit_args: ["--exclusive", "--nice=10"]
  complete_on: [db]
  phases:
    - name: boot
      enter:
        type: marker
        service: app
services:
  app:
    entrypoint: ["/usr/bin/env", "python3"]
    volumes:
      - ./fast-data:/data:rw
      - ./extra:/extra
    depends_on:
      db:
        condition: service_started
    slurm:
      placement:
        share_with: db
      failure_policy:
        mode: fail_job
"#,
    )
    .expect("write overlay");

    let (spec, _) =
        load_raw_specs_with_provenance(&[base.clone(), overlay]).expect("merge complex overlay");
    assert_eq!(spec.slurm.setup, vec!["echo one", "echo two", "echo three"]);
    assert_eq!(spec.slurm.submit_args, vec!["--exclusive", "--nice=10"]);
    assert_eq!(spec.slurm.complete_on_services(), &["db".to_string()]);
    let app = spec.services.get("app").expect("app");
    assert_eq!(
        app.volumes,
        vec![
            "./fast-data:/data:rw".to_string(),
            "./logs:/logs".to_string(),
            "./extra:/extra".to_string(),
        ]
    );
    let placement = app.slurm.placement.as_ref().expect("placement");
    assert_eq!(placement.share_with.as_deref(), Some("db"));
    assert_eq!(placement.node_range, None);
    assert_eq!(placement.start_index, None);
    assert_eq!(placement.exclude, None);

    // 2. Root-level !reset clears base mapping cleanly; !override inside sequence and unsupported root tag.
    let root_reset = dir.path().join("root-reset.yaml");
    fs::write(&root_reset, "!reset\n").expect("write root reset");
    let merged_reset = load_merged_authoring_value(
        &[base.clone(), root_reset],
        None,
        &mut LoadSession::default(),
    )
    .expect("root reset");
    assert!(
        merged_reset
            .as_mapping()
            .is_some_and(serde_norway::Mapping::is_empty)
    );

    let bad_root_tag = dir.path().join("bad-root-tag.yaml");
    fs::write(&bad_root_tag, "!unknown\nservices: {}\n").expect("write bad tag");
    let err = load_merged_authoring_value(&[bad_root_tag], None, &mut LoadSession::default())
        .expect_err("unknown root tag must fail");
    assert!(
        err.to_string()
            .contains("unsupported YAML tag '!unknown' at '<root>'"),
        "{err:#}"
    );

    // 3. Non-string entry in environment list fails with clear diagnostic.
    let non_str_env = dir.path().join("non-str-env.yaml");
    fs::write(&non_str_env, "environment:\n  - 123\n").expect("write non-str env");
    let err = load_merged_authoring_value(&[base, non_str_env], None, &mut LoadSession::default())
        .expect_err("numeric env list entry must fail");
    assert!(
        err.to_string()
            .contains("list entries must be KEY=VALUE strings"),
        "{err:#}"
    );
}

#[test]
fn diagnostics_format_unknown_fields_aliases_variants_types_missing_and_yaml_tabs() {
    use super::diagnostics::{format_serde_spec_error, format_yaml_syntax_error};
    use miette::Diagnostic;

    let dir = tempfile::tempdir().expect("tempdir");
    let spec_path = dir.path().join("compose.yaml");
    let yaml_src = concat!(
        "runtime:\n",
        "  backend: docker\n",
        "slurm:\n",
        "  memory: 16G\n",
        "  \"nodes\": \"two\"\n",
        "  phases:\n",
        "    - name: train\n",
        "      expect: 10s # comment\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
        "    volumes:\n",
        "      - ./a:/a\n",
        "      - ./b:/b\n",
    );
    fs::write(&spec_path, yaml_src).expect("write spec");
    let mut session = LoadSession::default();

    // 1. Unknown field with alias suggestions (`memory` -> `mem`, plus every alias group)
    //    and unique prefix match + >10 candidate schema hint.
    let alias_cases = [
        ("memory", "mem"),
        ("walltime", "time"),
        ("cpus", "cpus_per_task"),
        ("gpu", "gpus"),
        ("queue", "partition"),
        ("tasks", "ntasks"),
        ("tasks_per_node", "ntasks_per_node"),
        ("name", "job_name"),
        ("workdir", "working_dir"),
        ("env_vars", "environment"),
        ("cmd", "command"),
        ("timeout_seconds", "timeout"),
        ("interval_seconds", "interval"),
    ];
    for (given, expected_target) in alias_cases {
        let msg = format!("unknown field `{given}`, expected `{expected_target}` or `other`");
        let err = format_serde_spec_error(&spec_path, "slurm", &msg, None, &mut session);
        let help = err.help().map(|h| h.to_string()).unwrap_or_default();
        assert!(
            help.contains(&format!("Did you mean \"{expected_target}\"?")),
            "alias {given} -> {expected_target}: got help={help:?}"
        );
    }

    // Unique prefix suggestion and >10 candidates fallback help.
    let many_candidates = (0..12)
        .map(|i| format!("`key_{i}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let prefix_err = format_serde_spec_error(
        &spec_path,
        "slurm",
        &format!("unknown field `part`, expected `partition`, {many_candidates}"),
        None,
        &mut session,
    );
    let prefix_help = prefix_err.help().map(|h| h.to_string()).unwrap_or_default();
    assert!(
        prefix_help.contains("Did you mean \"partition\"?"),
        "{prefix_help}"
    );
    assert!(prefix_help.contains("hpc-compose schema"), "{prefix_help}");

    // 2. Unknown variant: special `runtime.backend: docker`, typo suggestion, and unrelated variant.
    let docker_err = format_serde_spec_error(
        &spec_path,
        "runtime.backend",
        "unknown variant `docker`, expected one of `pyxis`, `apptainer`, `singularity`, `host`",
        None,
        &mut session,
    );
    assert!(
        docker_err
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("Docker daemon does not run on shared HPC clusters")
    );
    let typo_variant = format_serde_spec_error(
        &spec_path,
        "runtime.backend",
        "unknown variant `pyxs`, expected one of `pyxis`, `apptainer`, `host`",
        None,
        &mut session,
    );
    assert!(
        typo_variant
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("Did you mean \"pyxis\"?")
    );
    let unrelated_variant = format_serde_spec_error(
        &spec_path,
        ".",
        "unknown variant `zzzzz`, expected one of `pyxis`, `host`",
        None,
        &mut session,
    );
    assert!(
        unrelated_variant
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("Expected one of:")
    );

    // 3. Translated serde type/value errors across unsigned, signed, bool, string, sequence, map
    //    and every `friendly_serde_got` + `integer_example_for_field` branch.
    let type_cases = [
        (
            "slurm.nodes",
            "invalid type: string \"two\", expected u32",
            "nodes: 2",
        ),
        (
            "slurm.gpus",
            "invalid value: integer `-1`, expected u32",
            "non-negative whole number, e.g. gpus: 2",
        ),
        (
            "slurm.ntasks",
            "invalid type: floating point `1.5`, expected i32",
            "decimal number 1.5",
        ),
        (
            "slurm.cpus_per_task",
            "invalid type: boolean `true`, expected u32",
            "boolean true",
        ),
        (
            "services.app.readiness.port",
            "invalid type: unit value, expected u16",
            "null/empty value",
        ),
        (
            "services.app.readiness.status_code",
            "invalid type: string \"ok\", expected u16",
            "status_code: 200",
        ),
        (
            "services.app.assert.exit_code",
            "invalid type: string \"0\", expected i32",
            "exit_code: 0",
        ),
        (
            "services.app.slurm.failure_policy.max_restarts",
            "invalid type: string \"3\", expected u32",
            "max_restarts: 3",
        ),
        (
            "services.app.slurm.placement.node_percent",
            "invalid type: string \"50\", expected u8",
            "node_percent: 50",
        ),
        (
            "slurm.parallelism.tensor",
            "invalid type: string \"2\", expected u32",
            "tensor: 2",
        ),
        (
            "slurm.requeue",
            "invalid type: string \"yes\", expected a boolean",
            "expected true or false",
        ),
        (
            "slurm.partition",
            "invalid type: integer `7`, expected a string",
            "integer 7",
        ),
        (
            "services.app.volumes[1]",
            "invalid type: string \"x\", expected a sequence",
            "expected a YAML list",
        ),
        (
            "slurm.phases[0].expect",
            "invalid type: string \"x\", expected a map",
            "expected a mapping",
        ),
    ];
    for (field, inner, needle) in type_cases {
        let err = format_serde_spec_error(&spec_path, field, inner, None, &mut session);
        assert!(
            err.to_string().contains(needle),
            "field={field}: expected {needle:?} in {err}"
        );
    }

    // 4. Missing required field and generic fallback at root and nested paths.
    let missing_root = format_serde_spec_error(
        &spec_path,
        ".",
        "missing field `services`",
        None,
        &mut session,
    );
    assert!(
        missing_root
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("Add the required `services:` field.")
    );
    let missing_nested = format_serde_spec_error(
        &spec_path,
        "services.app",
        "missing field `image`",
        None,
        &mut session,
    );
    assert!(
        missing_nested
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("under `services.app`")
    );
    let generic_root =
        format_serde_spec_error(&spec_path, ".", "custom failure", None, &mut session);
    assert!(
        generic_root
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("hpc-compose schema")
    );
    let generic_nested = format_serde_spec_error(
        &spec_path,
        "slurm.phases[0].name",
        "custom failure",
        None,
        &mut session,
    );
    assert!(
        generic_nested
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("Check the value at `slurm.phases[0].name`")
    );

    // 5. YAML syntax errors: tab indentation and general syntax error with span.
    let tab_yaml = "services:\n\tapp:\n    image: alpine\n";
    let tab_err = serde_norway::from_str::<Value>(tab_yaml).expect_err("tab yaml");
    let formatted_tab = format_yaml_syntax_error(&spec_path, tab_yaml, &tab_err);
    assert!(
        formatted_tab
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("forbids tab characters")
    );

    let broken_yaml = "services:\n  app: [unclosed\n";
    let broken_err = serde_norway::from_str::<Value>(broken_yaml).expect_err("broken yaml");
    let formatted_broken = format_yaml_syntax_error(&spec_path, broken_yaml, &broken_err);
    assert!(
        formatted_broken
            .help()
            .map(|h| h.to_string())
            .unwrap_or_default()
            .contains("Fix the YAML syntax error")
    );
}
