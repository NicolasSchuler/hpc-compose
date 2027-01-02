use std::fs;

use super::write_spec;
use crate::spec::*;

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
