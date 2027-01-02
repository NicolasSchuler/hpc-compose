use std::collections::BTreeMap;
use std::path::Path;

use serde_norway::Value;

use super::super::interpolate::InterpolationVars;
use super::super::observability::{
    ExtractRuleSpec, MetricDirection, MetricsCollector, MetricsConfig, NotifyConfig, NotifyEvent,
    PhaseIdleResource, PhaseServiceEvent, PhaseSpec, PhaseTriggerSpec, PhaseWatchdogOverride,
    WatchdogAction, WatchdogConfig, WatchdogResourceConfig, normalize_notify_events,
    notify_event_mail_type, validate_extract_rules, validate_phases,
};
use super::super::{
    ComposeSpec, SignalConfig, SignalName, SignalShellTarget, SlurmConfig, SpecDuration,
    parse_upgraded_snapshot_yaml, upgrade_v1_authoring_yaml_value, upgrade_v1_yaml_value,
};

fn base_phase(name: &str) -> PhaseSpec {
    PhaseSpec {
        name: name.to_string(),
        track: None,
        enter: PhaseTriggerSpec::Marker { service: None },
        exit: None,
        min: None,
        expect: None,
        warn_after: None,
        expect_idle: Vec::new(),
        repeat: false,
        expect_count: None,
        watchdog: None,
    }
}

#[test]
fn observability_notify_watchdog_metrics_and_phase_wire_helpers_cover_all_variants() {
    // NotifyConfig validation: empty recipient, unsafe sbatch char, array_tasks without array.
    let empty_to = NotifyConfig {
        to: "   ".to_string(),
        on: Vec::new(),
    };
    assert!(
        empty_to
            .validate(false)
            .expect_err("empty to must fail")
            .to_string()
            .contains("slurm.notify.to must not be empty")
    );
    let unsafe_to = NotifyConfig {
        to: "alice@example.edu\n#SBATCH --nodes=99".to_string(),
        on: Vec::new(),
    };
    assert!(unsafe_to.validate(false).is_err());
    let array_tasks_only = NotifyConfig {
        to: "alice@example.edu".to_string(),
        on: vec![NotifyEvent::ArrayTasks],
    };
    assert!(array_tasks_only.validate(false).is_err());
    assert!(array_tasks_only.validate(true).is_ok());

    // NotifyEvent normalization and mail-type wire mapping across every variant.
    assert_eq!(
        normalize_notify_events(&[]),
        vec![NotifyEvent::End, NotifyEvent::Fail]
    );
    assert_eq!(
        normalize_notify_events(&[NotifyEvent::Start, NotifyEvent::All]),
        vec![NotifyEvent::All]
    );
    assert_eq!(
        normalize_notify_events(&[NotifyEvent::ArrayTasks, NotifyEvent::All, NotifyEvent::Fail]),
        vec![NotifyEvent::All, NotifyEvent::ArrayTasks]
    );
    let all_individual = [
        (NotifyEvent::Start, "BEGIN"),
        (NotifyEvent::End, "END"),
        (NotifyEvent::Fail, "FAIL"),
        (NotifyEvent::Requeue, "REQUEUE"),
        (NotifyEvent::InvalidDepend, "INVALID_DEPEND"),
        (NotifyEvent::StageOut, "STAGE_OUT"),
        (NotifyEvent::TimeLimit, "TIME_LIMIT"),
        (NotifyEvent::TimeLimit90, "TIME_LIMIT_90"),
        (NotifyEvent::TimeLimit80, "TIME_LIMIT_80"),
        (NotifyEvent::TimeLimit50, "TIME_LIMIT_50"),
        (NotifyEvent::ArrayTasks, "ARRAY_TASKS"),
        (NotifyEvent::All, "ALL"),
    ];
    for (event, wire) in all_individual {
        assert_eq!(notify_event_mail_type(event), wire);
    }
    assert_eq!(
        normalize_notify_events(&[NotifyEvent::TimeLimit50, NotifyEvent::Start]),
        vec![NotifyEvent::Start, NotifyEvent::TimeLimit50]
    );

    // MetricsConfig validation rejects 0s interval.
    let zero_metrics = MetricsConfig {
        enabled: Some(true),
        interval: Some(SpecDuration(0)),
        collectors: Vec::new(),
    };
    assert!(zero_metrics.validate().is_err());

    // WatchdogConfig defaults and validation edge cases.
    let default_wd = WatchdogConfig::default();
    assert_eq!(default_wd.action(), WatchdogAction::Warn);
    assert_eq!(default_wd.grace_period_seconds(), 600);
    assert!(default_wd.validate().is_ok());

    let cancel_wd = WatchdogConfig {
        action: Some(WatchdogAction::Cancel),
        ..WatchdogConfig::default()
    };
    assert!(
        cancel_wd
            .validate()
            .expect_err("cancel action is reserved")
            .to_string()
            .contains("action=cancel is reserved")
    );
    let zero_grace = WatchdogConfig {
        grace_period: Some(SpecDuration(0)),
        ..WatchdogConfig::default()
    };
    assert!(zero_grace.validate().is_err());
    let bad_cpu_pct = WatchdogConfig {
        cpu: Some(WatchdogResourceConfig {
            window: Some(SpecDuration(60)),
            compute_below_pct: Some(101),
            memory_resident_above_pct: None,
        }),
        ..WatchdogConfig::default()
    };
    assert!(bad_cpu_pct.validate().is_err());
    let bad_mem_pct = WatchdogConfig {
        gpu: Some(WatchdogResourceConfig {
            window: Some(SpecDuration(60)),
            compute_below_pct: Some(5),
            memory_resident_above_pct: Some(101),
        }),
        ..WatchdogConfig::default()
    };
    assert!(bad_mem_pct.validate().is_err());

    // Enum wire labels.
    assert_eq!(PhaseIdleResource::Gpu.as_str(), "gpu");
    assert_eq!(PhaseIdleResource::Cpu.as_str(), "cpu");
    assert_eq!(PhaseServiceEvent::Started.as_str(), "started");
    assert_eq!(PhaseServiceEvent::Healthy.as_str(), "healthy");
    assert_eq!(PhaseServiceEvent::Exited.as_str(), "exited");
    assert_eq!(MetricDirection::LowerIsBetter.as_str(), "lower_is_better");
    assert_eq!(MetricDirection::HigherIsBetter.as_str(), "higher_is_better");
}

#[test]
fn observability_phases_and_extract_rules_validate_and_interpolate_edge_cases() {
    // PhaseTriggerSpec::service_name and PhaseSpec::uses_log_trigger / uses_marker_trigger.
    let mut phase = base_phase("train");
    assert_eq!(phase.effective_track(), "main");
    assert!(phase.uses_marker_trigger());
    assert!(!phase.uses_log_trigger());
    assert_eq!(phase.enter.service_name(), None);

    phase.track = Some("aux".to_string());
    assert_eq!(phase.effective_track(), "aux");
    phase.enter = PhaseTriggerSpec::Service {
        service: "trainer".to_string(),
        on: PhaseServiceEvent::Started,
    };
    phase.exit = Some(PhaseTriggerSpec::Log {
        service: "trainer".to_string(),
        pattern: "^done$".to_string(),
    });
    assert_eq!(phase.enter.service_name(), Some("trainer"));
    assert_eq!(
        phase.exit.as_ref().and_then(PhaseTriggerSpec::service_name),
        Some("trainer")
    );
    assert!(phase.uses_log_trigger());
    assert!(!phase.uses_marker_trigger());

    phase.exit = Some(PhaseTriggerSpec::Marker {
        service: Some("trainer".to_string()),
    });
    assert!(!phase.uses_log_trigger());
    assert!(phase.uses_marker_trigger());
    assert_eq!(
        phase.exit.as_ref().and_then(PhaseTriggerSpec::service_name),
        Some("trainer")
    );

    // Phase trigger validation: empty Service.service, empty Marker.service, bad track, invalid cpu watchdog.
    let mut empty_svc_trigger = base_phase("p1");
    empty_svc_trigger.enter = PhaseTriggerSpec::Service {
        service: "  ".to_string(),
        on: PhaseServiceEvent::Healthy,
    };
    assert!(
        validate_phases(&[empty_svc_trigger])
            .expect_err("empty service trigger")
            .to_string()
            .contains(".enter.service must not be empty")
    );

    let mut empty_marker_svc = base_phase("p2");
    empty_marker_svc.enter = PhaseTriggerSpec::Marker {
        service: Some(" ".to_string()),
    };
    assert!(
        validate_phases(&[empty_marker_svc])
            .expect_err("empty marker service")
            .to_string()
            .contains(".enter.service must not be empty")
    );

    let mut bad_exit_trigger = base_phase("p3");
    bad_exit_trigger.exit = Some(PhaseTriggerSpec::Service {
        service: "".to_string(),
        on: PhaseServiceEvent::Exited,
    });
    assert!(validate_phases(&[bad_exit_trigger]).is_err());

    let mut bad_cpu_wd = base_phase("p4");
    bad_cpu_wd.watchdog = Some(PhaseWatchdogOverride {
        gpu: Some(WatchdogResourceConfig {
            window: Some(SpecDuration(60)),
            compute_below_pct: Some(5),
            memory_resident_above_pct: Some(20),
        }),
        cpu: Some(WatchdogResourceConfig {
            window: Some(SpecDuration(0)),
            compute_below_pct: None,
            memory_resident_above_pct: None,
        }),
    });
    assert!(
        validate_phases(&[bad_cpu_wd])
            .expect_err("0s cpu watchdog window")
            .to_string()
            .contains(".watchdog.cpu.window")
    );

    // Phase duration bounds: 0s for min/expect/warn_after, min > warn_after, expect_count == 0.
    for (label, mutate) in [
        (
            "min=0",
            Box::new(|p: &mut PhaseSpec| p.min = Some(SpecDuration(0)))
                as Box<dyn Fn(&mut PhaseSpec)>,
        ),
        (
            "expect=0",
            Box::new(|p: &mut PhaseSpec| p.expect = Some(SpecDuration(0))),
        ),
        (
            "warn_after=0",
            Box::new(|p: &mut PhaseSpec| p.warn_after = Some(SpecDuration(0))),
        ),
        (
            "min>warn_after",
            Box::new(|p: &mut PhaseSpec| {
                p.min = Some(SpecDuration(120));
                p.warn_after = Some(SpecDuration(60));
            }),
        ),
        (
            "expect_count=0",
            Box::new(|p: &mut PhaseSpec| {
                p.repeat = true;
                p.expect_count = Some(0);
            }),
        ),
    ] {
        let mut p = base_phase("bounds");
        mutate(&mut p);
        assert!(
            validate_phases(&[p]).is_err(),
            "expected failure for {label}"
        );
    }

    // Interpolation leaves regex patterns literal (`$`) while interpolating names/tracks/services/units.
    let mut vars_map = BTreeMap::new();
    vars_map.insert("PHASE".to_string(), "eval".to_string());
    vars_map.insert("TRACK".to_string(), "metrics".to_string());
    vars_map.insert("SVC".to_string(), "trainer".to_string());
    vars_map.insert("UNIT".to_string(), "tok/s".to_string());
    let vars = InterpolationVars::new(&vars_map);

    let mut interp_phase = PhaseSpec {
        name: "${PHASE}".to_string(),
        track: Some("${TRACK}".to_string()),
        enter: PhaseTriggerSpec::Log {
            service: "${SVC}".to_string(),
            pattern: "^epoch done$".to_string(),
        },
        exit: Some(PhaseTriggerSpec::Marker {
            service: Some("${SVC}".to_string()),
        }),
        ..base_phase("tmp")
    };
    interp_phase.interpolate(&vars).expect("interpolate phase");
    assert_eq!(interp_phase.name, "eval");
    assert_eq!(interp_phase.track.as_deref(), Some("metrics"));
    assert_eq!(
        interp_phase.enter,
        PhaseTriggerSpec::Log {
            service: "trainer".to_string(),
            pattern: "^epoch done$".to_string(),
        }
    );
    assert_eq!(
        interp_phase.exit,
        Some(PhaseTriggerSpec::Marker {
            service: Some("trainer".to_string()),
        })
    );

    let mut rule = ExtractRuleSpec {
        name: "throughput".to_string(),
        service: "${SVC}".to_string(),
        pattern: r"tps=([0-9.]+)$".to_string(),
        unit: Some("${UNIT}".to_string()),
        direction: Some(MetricDirection::HigherIsBetter),
    };
    rule.interpolate(&vars).expect("interpolate extract rule");
    assert_eq!(rule.service, "trainer");
    assert_eq!(rule.pattern, r"tps=([0-9.]+)$");
    assert_eq!(rule.unit.as_deref(), Some("tok/s"));

    // Extract rules validation edge cases: >32 rules, empty service, empty pattern, >512 byte pattern,
    // >32 char unit, control char unit.
    let too_many: Vec<ExtractRuleSpec> = (0..33)
        .map(|i| ExtractRuleSpec {
            name: format!("m{i}"),
            service: "trainer".to_string(),
            pattern: r"v=([0-9]+)".to_string(),
            unit: None,
            direction: None,
        })
        .collect();
    assert!(
        validate_extract_rules(&too_many)
            .expect_err(">32 rules")
            .to_string()
            .contains("at most 32")
    );

    let mut empty_svc = rule.clone();
    empty_svc.service = "  ".to_string();
    assert!(
        validate_extract_rules(&[empty_svc])
            .expect_err("empty service")
            .to_string()
            .contains(".service must not be empty")
    );

    let mut empty_pat = rule.clone();
    empty_pat.pattern = "   ".to_string();
    assert!(
        validate_extract_rules(&[empty_pat])
            .expect_err("empty pattern")
            .to_string()
            .contains(".pattern must not be empty")
    );

    let mut long_pat = rule.clone();
    long_pat.pattern = format!("({})", "a".repeat(520));
    assert!(
        validate_extract_rules(&[long_pat])
            .expect_err(">512 byte pattern")
            .to_string()
            .contains("exceeds maximum length")
    );

    let mut long_unit = rule.clone();
    long_unit.unit = Some("u".repeat(33));
    assert!(
        validate_extract_rules(&[long_unit])
            .expect_err(">32 char unit")
            .to_string()
            .contains("at most 32 printable characters")
    );

    let mut ctrl_unit = rule;
    ctrl_unit.unit = Some("tok\x07/s".to_string());
    assert!(
        validate_extract_rules(&[ctrl_unit])
            .expect_err("control char unit")
            .to_string()
            .contains("at most 32 printable characters")
    );
}

#[test]
fn migrate_v1_upgrades_snapshot_yaml_after_job_x_env_regex_and_healthcheck_variants() {
    // Non-mapping root is a no-op; malformed snapshot YAML errors.
    let mut seq_val: Value = serde_norway::from_str("- a\n- b\n").expect("seq");
    assert!(!upgrade_v1_yaml_value(&mut seq_val).expect("seq noop"));
    assert!(parse_upgraded_snapshot_yaml(":::not: [valid").is_err());

    // Comprehensive v1 document exercising numeric version, steps->services, x-slurm->slurm,
    // x-env (modules, spack string & mapping, env merge), numeric after_job + singleton,
    // notify.email, phases/extract regex $$ unescaping, x-enroot/x-runtime, healthcheck (string,
    // nc, wget, disable), mpi.launcher, and all duration renames.
    let v1_yaml = r#"
version: 1
x-env:
  modules:
    load: [cuda/12]
  spack:
    view: /opt/spack/view
  env:
    OMP_NUM_THREADS: "4"
    KEEP_EXISTING: "ignored"
x-slurm:
  env:
    KEEP_EXISTING: "preserved"
  after_job: 98765
  dependency: singleton
  notify:
    email:
      to: ops@example.edu
  teardown_grace_seconds: 30
  signal:
    name: USR1
    at_seconds: 90
  metrics:
    interval_seconds: 10
  watchdog:
    grace_period_seconds: 120
    gpu:
      window_seconds: 600
    cpu:
      window_seconds: 300
  artifacts:
    export_dir: ./out
    digest_timeout_seconds: 45
  phases:
    - name: train
      min_seconds: 10
      expect_seconds: 60
      warn_after_seconds: 120
      enter:
        type: log
        service: app
        pattern: "^start$$"
      exit:
        type: log
        service: app
        pattern: "^end$$"
      watchdog:
        gpu:
          window_seconds: 180
        cpu:
          window_seconds: 240
  extract:
    - name: loss
      service: app
      pattern: "loss=([0-9.]+)$$"
steps:
  app:
    image: alpine:3.20
    x-env:
      spack: /opt/svc-view
    x-enroot:
      prepare:
        commands: [echo hi]
    x-slurm:
      mpi:
        type: pmix
        launcher: srun
      failure_policy:
        mode: restart
        backoff_seconds: 5
        window_seconds: 60
    assert:
      max_duration_seconds: 300
    healthcheck:
      test: "curl -f http://localhost:8080/ready"
      timeout: "15s"
  db:
    image: redis:7
    x-runtime:
      prepare:
        commands: [echo db]
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "6379"]
      timeout: 20
  disabled_hc:
    image: alpine:3.20
    healthcheck:
      disable: true
  scalar_xenv:
    image: alpine:3.20
    x-env: null
    healthcheck: null
"#;

    // `parse_upgraded_snapshot_yaml` keeps `$$` untouched (post-interpolation snapshots).
    let snap = parse_upgraded_snapshot_yaml(v1_yaml).expect("parse upgraded snapshot");
    assert!(snap.get("version").is_none());
    assert_eq!(
        snap["slurm"]["env"]["KEEP_EXISTING"].as_str(),
        Some("preserved")
    );
    assert_eq!(snap["slurm"]["env"]["OMP_NUM_THREADS"].as_str(), Some("4"));
    assert_eq!(snap["slurm"]["dependency"]["id"].as_str(), Some("98765"));
    assert_eq!(
        snap["slurm"]["dependency"]["condition"].as_str(),
        Some("afterany")
    );
    assert_eq!(
        snap["slurm"]["dependency"]["singleton"].as_bool(),
        Some(true)
    );
    assert_eq!(
        snap["slurm"]["notify"]["to"].as_str(),
        Some("ops@example.edu")
    );
    assert_eq!(
        snap["slurm"]["phases"][0]["enter"]["pattern"].as_str(),
        Some("^start$$")
    );
    assert_eq!(
        snap["slurm"]["extract"][0]["pattern"].as_str(),
        Some("loss=([0-9.]+)$$")
    );
    assert_eq!(
        snap["services"]["app"]["readiness"]["type"].as_str(),
        Some("http")
    );
    assert_eq!(
        snap["services"]["app"]["readiness"]["timeout"].as_u64(),
        Some(15)
    );
    assert_eq!(
        snap["services"]["db"]["readiness"]["type"].as_str(),
        Some("tcp")
    );
    assert_eq!(
        snap["services"]["db"]["readiness"]["port"].as_u64(),
        Some(6379)
    );
    assert_eq!(
        snap["services"]["db"]["readiness"]["timeout"].as_u64(),
        Some(20)
    );
    assert!(snap["services"]["disabled_hc"].get("readiness").is_none());
    assert!(
        snap["services"]["app"]["slurm"]["mpi"]
            .get("launcher")
            .is_none()
    );
    assert_eq!(
        snap["services"]["app"]["assert"]["max_duration"].as_u64(),
        Some(300)
    );
    assert_eq!(
        snap["services"]["app"]["slurm"]["failure_policy"]["backoff"].as_u64(),
        Some(5)
    );

    // `upgrade_v1_authoring_yaml_value` unescapes `$$` -> `$` in regex patterns.
    let mut authoring: Value = serde_norway::from_str(v1_yaml).expect("parse authoring");
    assert!(upgrade_v1_authoring_yaml_value(&mut authoring).expect("upgrade authoring"));
    assert_eq!(
        authoring["slurm"]["phases"][0]["enter"]["pattern"].as_str(),
        Some("^start$")
    );
    assert_eq!(
        authoring["slurm"]["phases"][0]["exit"]["pattern"].as_str(),
        Some("^end$")
    );
    assert_eq!(
        authoring["slurm"]["extract"][0]["pattern"].as_str(),
        Some("loss=([0-9.]+)$")
    );

    // Mapping `after_job` with numeric `id` and default condition.
    let mut map_after: Value = serde_norway::from_str(
        "x-slurm:\n  after_job:\n    id: 42\nservices:\n  app:\n    image: alpine\n",
    )
    .expect("parse map after_job");
    assert!(upgrade_v1_yaml_value(&mut map_after).expect("upgrade map after_job"));
    assert_eq!(map_after["slurm"]["dependency"]["id"].as_str(), Some("42"));
    assert_eq!(
        map_after["slurm"]["dependency"]["condition"].as_str(),
        Some("afterany")
    );

    // Healthcheck error branches: invalid timeout type, missing test, non-string test item,
    // invalid test type, and unrecognized command.
    for (label, hc_yaml, expected) in [
        (
            "bad timeout type",
            "services:\n  a:\n    healthcheck:\n      test: [CMD, nc, -z, localhost, '80']\n      timeout: true\n",
            "healthcheck.timeout",
        ),
        (
            "missing test",
            "services:\n  a:\n    healthcheck:\n      timeout: 5\n",
            "healthcheck.test is required",
        ),
        (
            "non-string test item",
            "services:\n  a:\n    healthcheck:\n      test: [CMD, 123]\n",
            "healthcheck.test items must be strings",
        ),
        (
            "non-string/list test",
            "services:\n  a:\n    healthcheck:\n      test: 42\n",
            "healthcheck.test must be a string or list",
        ),
        (
            "unrecognized probe",
            "services:\n  a:\n    healthcheck:\n      test: [CMD, echo, ok]\n",
            "recognized nc, curl, or wget",
        ),
    ] {
        let mut doc: Value = serde_norway::from_str(hc_yaml).expect(label);
        let err = upgrade_v1_yaml_value(&mut doc).expect_err(label);
        assert!(
            err.to_string().contains(expected),
            "{label}: expected {expected:?}, got {err:#}"
        );
    }
}

#[test]
fn slurm_allocation_accessors_validation_and_interpolation_cover_edge_branches() {
    let default_cfg = SlurmConfig::default();
    assert_eq!(default_cfg.allocation_nodes(), 1);
    assert!(!default_cfg.is_multi_node());
    assert!(!default_cfg.metrics_enabled());
    assert_eq!(default_cfg.metrics_interval_seconds(), 5);
    assert!(default_cfg.metrics_collectors().is_empty());
    assert!(default_cfg.effective_metrics_collectors(true).is_empty());
    assert!(!default_cfg.watchdog_enabled());
    assert!(!default_cfg.requests_gpu());
    assert!(!default_cfg.artifacts_enabled());
    assert!(!default_cfg.artifacts_digests_enabled());
    assert_eq!(default_cfg.artifacts_digest_timeout_seconds(), 60);
    assert!(default_cfg.complete_on_services().is_empty());
    assert_eq!(default_cfg.teardown_grace_seconds(), 15);
    assert_eq!(default_cfg.resume_dir(), None);
    assert!(default_cfg.notify_email_events().is_empty());
    assert_eq!(default_cfg.notify_email_recipient(), None);
    assert_eq!(default_cfg.notify_mail_type_value(), None);
    assert_eq!(default_cfg.dependency_cli_value(), None);
    assert!(!default_cfg.has_scheduler_dependency());
    assert_eq!(default_cfg.signal_directive_value(), None);

    // Populated SlurmConfig accessors including GPU detection variants and Step/Batch signals.
    let mut populated = SlurmConfig {
        nodes: Some(2),
        gres: Some("gpu:a100:1".into()),
        metrics: Some(MetricsConfig {
            enabled: Some(false),
            interval: Some(SpecDuration(12)),
            collectors: Vec::new(),
        }),
        watchdog: Some(WatchdogConfig {
            enabled: None,
            ..WatchdogConfig::default()
        }),
        notify: Some(NotifyConfig {
            to: "team@example.edu".into(),
            on: vec![NotifyEvent::Start, NotifyEvent::Fail],
        }),
        complete_on: Some(vec!["trainer".into()]),
        teardown_grace: Some(SpecDuration(45)),
        signal: Some(SignalConfig {
            name: SignalName::Usr1,
            at: SpecDuration(120),
            shell: SignalShellTarget::Step,
        }),
        ..SlurmConfig::default()
    };
    assert!(populated.is_multi_node());
    assert!(!populated.metrics_enabled());
    assert_eq!(populated.metrics_interval_seconds(), 12);
    assert_eq!(
        populated.metrics_collectors(),
        vec![
            MetricsCollector::Gpu,
            MetricsCollector::Slurm,
            MetricsCollector::Cpu
        ]
    );
    assert!(populated.watchdog_enabled());
    assert!(populated.requests_gpu());
    assert_eq!(populated.complete_on_services(), &["trainer".to_string()]);
    assert_eq!(populated.teardown_grace_seconds(), 45);
    assert_eq!(populated.notify_email_recipient(), Some("team@example.edu"));
    assert_eq!(
        populated.notify_mail_type_value().as_deref(),
        Some("BEGIN,FAIL")
    );
    assert_eq!(
        populated.signal_directive_value().as_deref(),
        Some("USR1@120")
    );
    populated.signal.as_mut().expect("signal").shell = SignalShellTarget::Batch;
    assert_eq!(
        populated.signal_directive_value().as_deref(),
        Some("B:USR1@120")
    );

    // Validation errors on allocation config.
    for (label, yaml, expected) in [
        (
            "empty resources",
            "slurm:\n  resources: \"   \"\nservices:\n  app:\n    image: alpine\n",
            "slurm.resources",
        ),
        (
            "cpus_per_task + cpus_per_gpu conflict",
            "slurm:\n  cpus_per_task: 4\n  cpus_per_gpu: 4\nservices:\n  app:\n    image: alpine\n",
            "cpus_per_task cannot be combined with slurm.cpus_per_gpu",
        ),
        (
            "mem + mem_per_gpu conflict",
            "slurm:\n  mem: 16G\n  mem_per_gpu: 8G\nservices:\n  app:\n    image: alpine\n",
            "slurm.mem cannot be combined with slurm.mem_per_gpu",
        ),
        (
            "empty complete_on",
            "slurm:\n  complete_on: []\nservices:\n  app:\n    image: alpine\n",
            "must list at least one driver service",
        ),
        (
            "blank complete_on item",
            "slurm:\n  complete_on: [\"  \"]\nservices:\n  app:\n    image: alpine\n",
            "slurm.complete_on[0]",
        ),
        (
            "duplicate complete_on",
            "slurm:\n  complete_on: [app, app]\nservices:\n  app:\n    image: alpine\n",
            "duplicate service 'app'",
        ),
        (
            "teardown_grace out of range low",
            "slurm:\n  teardown_grace: 0s\nservices:\n  app:\n    image: alpine\n",
            "teardown_grace must be between 1 and 600",
        ),
        (
            "teardown_grace out of range high",
            "slurm:\n  teardown_grace: 601s\nservices:\n  app:\n    image: alpine\n",
            "teardown_grace must be between 1 and 600",
        ),
    ] {
        let err = ComposeSpec::load_with_interpolation_vars_from_str(
            Path::new("compose.yaml"),
            yaml,
            &BTreeMap::new(),
        )
        .expect_err(label);
        assert!(
            format!("{err:#}").contains(expected),
            "{label}: expected {expected:?}, got {err:#}"
        );
    }

    // `validate_with_pending_profile(true)` defers omitted-nodes check for parallelism.
    let pending_cfg: SlurmConfig = serde_norway::from_str(
        "resources: gpu4\ngpus_per_node: 2\nparallelism:\n  tensor: 2\n  pipeline: 2\n",
    )
    .expect("parse pending slurm");
    pending_cfg
        .validate_with_pending_profile(true)
        .expect("pending profile allows unresolved nodes");

    // Full `SlurmConfig::interpolate` across optional blocks.
    let mut vars = BTreeMap::new();
    vars.insert("PART".into(), "gpu".into());
    vars.insert("MAIL".into(), "ops@example.edu".into());
    vars.insert("DRIVER".into(), "app".into());
    vars.insert("RUN".into(), "run42".into());
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(
        Path::new("compose.yaml"),
        r#"
slurm:
  partition: "${PART}"
  env:
    RUN_ID: "${RUN}"
  dependency:
    id: "12345"
    condition: afterok
  scratch:
    scope: shared
    base: "/scratch/${RUN}"
    mount: /work
  stage_in:
    - from: "/data/${RUN}"
      to: "/work/in"
  stage_out:
    - from: "/work/out"
      to: "/results/${RUN}"
  artifacts:
    export_dir: "./out/${RUN}"
    digests: true
    digest_timeout: 20s
    paths: ["checkpoints/*.pt"]
  resume:
    path: "/shared/resume/${RUN}"
  notify:
    to: "${MAIL}"
  submit_args: ["--comment=${RUN}"]
  complete_on: ["${DRIVER}"]
  phases:
    - name: "${RUN}"
      enter:
        type: service
        service: "${DRIVER}"
        on: started
  extract:
    - name: loss
      service: "${DRIVER}"
      pattern: "loss=([0-9.]+)$"
      unit: "${RUN}"
services:
  app:
    image: alpine:3.20
"#,
        &vars,
    )
    .expect("load interpolated slurm");
    assert_eq!(spec.slurm.partition.as_deref(), Some("gpu"));
    assert_eq!(
        spec.slurm.env.get("RUN_ID").map(String::as_str),
        Some("run42")
    );
    assert!(spec.slurm.artifacts_enabled());
    assert!(spec.slurm.artifacts_digests_enabled());
    assert_eq!(spec.slurm.artifacts_digest_timeout_seconds(), 20);
    assert_eq!(spec.slurm.resume_dir(), Some("/shared/resume/run42"));
    assert_eq!(spec.slurm.notify_email_recipient(), Some("ops@example.edu"));
    assert_eq!(spec.slurm.complete_on_services(), &["app".to_string()]);
    assert!(spec.slurm.has_scheduler_dependency());
    assert_eq!(
        spec.slurm.dependency_cli_value().as_deref(),
        Some("afterok:12345")
    );
    assert_eq!(spec.slurm.phases[0].name, "run42");
    assert_eq!(spec.slurm.extract[0].unit.as_deref(), Some("run42"));
}
