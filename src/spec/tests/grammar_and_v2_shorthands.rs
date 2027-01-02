use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use miette::Diagnostic;

use super::write_spec;
use crate::spec::*;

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
