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
