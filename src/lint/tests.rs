use super::dependencies::lint_missing_complete_on;
use super::hostname::{check_service_name_as_hostname, check_service_name_as_hostname_with_raw};
use super::observability::{lint_metrics_step_budget, lint_phase_log_buffering};
use super::script_limits::lint_batch_script_size;
use super::secrets::lint_plaintext_secrets;
use super::storage_paths::{
    host_looks_shared, image_reference_is_reproducible, lint_ignore_shared_writes,
    lint_image_reproducibility, lint_read_only_writable_scratch, path_is_under, split_mount,
};
use super::*;
use crate::findings::{
    RULE_HPC002, RULE_HPC003, RULE_HPC016, RULE_HPC020, RULE_HPC021, RULE_HPC022, RULE_HPC900,
};
use crate::planner::{ExecutionSpec, ImageSource};
use crate::spec::{
    MetricsCollector, PhaseTriggerSpec, ReadinessSpec, ScratchScope, ServiceFailureMode,
};

#[test]
fn memory_parser_accepts_simple_slurm_units() {
    use crate::memory::parse_memory_bytes;

    assert_eq!(parse_memory_bytes("512M"), Some(512 * 1_024 * 1_024));
    assert_eq!(parse_memory_bytes("1.5G"), Some(1_610_612_736));
    assert_eq!(parse_memory_bytes("2GiB"), Some(2 * 1_024 * 1_024 * 1_024));
    assert_eq!(parse_memory_bytes("4Gc"), None);
}

#[test]
fn hpc002_divides_per_node_memory_by_cpus_per_node_and_skips_mem_zero() {
    use std::path::PathBuf;

    use crate::spec::{RuntimeConfig, SlurmConfig};

    // Regression: --mem is per node, but the ratio divided by the CPUs of
    // the whole allocation, so multi-node jobs got false low-memory warnings.
    let plan = |mem: &str, nodes: u32, ntasks: Option<u32>, ntasks_per_node: Option<u32>| Plan {
        name: "mem-ratio".into(),
        project_dir: PathBuf::from("/project"),
        spec_path: PathBuf::from("/project/compose.yaml"),
        runtime: RuntimeConfig::default(),
        cache_dir: PathBuf::from("/cache"),
        slurm: SlurmConfig {
            mem: Some(mem.into()),
            nodes: Some(nodes),
            ntasks,
            ntasks_per_node,
            cpus_per_task: Some(4),
            ..SlurmConfig::default()
        },
        ordered_services: Vec::new(),
    };
    let findings = |plan: &Plan| {
        let mut findings = Vec::new();
        lint_memory_cpu_ratio(plan, &mut findings);
        findings
    };

    // 8 nodes x 8 tasks x 4 CPUs: 32 CPUs per node share 64G (2 GiB each).
    assert!(findings(&plan("64G", 8, None, Some(8))).is_empty());
    assert!(findings(&plan("64G", 8, Some(64), None)).is_empty());
    // The busiest node decides: 9 tasks on 8 nodes puts 2 tasks on one node.
    assert!(findings(&plan("4G", 8, Some(9), None)).is_empty());
    let low = findings(&plan("1G", 1, None, Some(8)));
    assert_eq!(low.len(), 1);
    assert!(
        low[0]
            .message
            .contains("less than 512 MiB per requested CPU (32.0 MiB)")
    );
    // --mem=0 means all memory of each node.
    assert!(findings(&plan("0", 8, None, Some(8))).is_empty());
    assert!(findings(&plan("0G", 1, None, None)).is_empty());
}

#[test]
fn hpc003_shared_scratch_keeps_global_scope_mode_and_service_gates() {
    use std::path::PathBuf;

    use crate::planner::{ExecutionSpec, PlannedService, ServicePlacement};
    use crate::runtime_plan::build_runtime_plan;
    use crate::spec::{
        RuntimeConfig, ScratchCleanupPolicy, ScratchConfig, ServiceFailurePolicy,
        ServiceScratchConfig, ServiceSlurmConfig, SlurmConfig,
    };

    let failure_policy = ServiceFailurePolicy {
        mode: ServiceFailureMode::Ignore,
        ..ServiceFailurePolicy::default()
    };
    let service = PlannedService {
        read_only: false,
        name: "sidecar".into(),
        image: ImageSource::Host,
        execution: ExecutionSpec::ImageDefault,
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy,
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
    };
    let mut plan = Plan {
        name: "scratch-lint".into(),
        project_dir: PathBuf::from("/project"),
        spec_path: PathBuf::from("/project/compose.yaml"),
        runtime: RuntimeConfig::default(),
        cache_dir: PathBuf::from("/cache"),
        slurm: SlurmConfig {
            scratch: Some(ScratchConfig {
                scope: ScratchScope::Shared,
                base: "/scratch/jobs".into(),
                mount: "/scratch".into(),
                cleanup: ScratchCleanupPolicy::Always,
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };
    let scratch_findings = |plan: &Plan| {
        let runtime_plan = build_runtime_plan(plan);
        let mut findings = Vec::new();
        lint_ignore_shared_writes(plan, &runtime_plan, None, &mut findings);
        findings
    };

    let findings = scratch_findings(&plan);
    assert_eq!(findings.len(), 1);
    assert_eq!(
        findings[0].message,
        "service 'sidecar' ignores failures while shared scratch is enabled"
    );

    plan.ordered_services[0].slurm.scratch = Some(ServiceScratchConfig {
        enabled: Some(false),
    });
    assert!(scratch_findings(&plan).is_empty());

    plan.ordered_services[0].slurm.scratch = None;
    plan.slurm.scratch.as_mut().expect("scratch").scope = ScratchScope::NodeLocal;
    assert!(scratch_findings(&plan).is_empty());

    plan.slurm.scratch.as_mut().expect("scratch").scope = ScratchScope::Shared;
    plan.ordered_services[0].failure_policy.mode = ServiceFailureMode::FailJob;
    assert!(scratch_findings(&plan).is_empty());

    plan.ordered_services[0].failure_policy.mode = ServiceFailureMode::Ignore;
    plan.slurm.scratch = None;
    assert!(scratch_findings(&plan).is_empty());
}

#[test]
fn hpc007_lint_emits_warning_only_for_mutable_images() {
    use std::path::PathBuf;

    use crate::runtime_plan::{RuntimePlan, RuntimeService};
    use crate::spec::{ServiceFailurePolicy, ServiceSlurmConfig};

    fn service(name: &str, source: ImageSource) -> RuntimeService {
        RuntimeService {
            read_only: false,
            name: name.into(),
            runtime_image: PathBuf::from("/cache/x.sqsh"),
            execution: crate::planner::ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: crate::planner::ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source,
        }
    }

    let runtime_plan = RuntimePlan {
            name: "demo".into(),
            cache_dir: PathBuf::from("/cache"),
            runtime: crate::spec::RuntimeConfig::default(),
            slurm: crate::spec::SlurmConfig::default(),
            ordered_services: vec![
                service("mutable", ImageSource::Remote("docker://foo:latest".into())),
                service(
                    "pinned",
                    ImageSource::Remote(
                        "docker://foo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                            .into(),
                    ),
                ),
                service("local", ImageSource::LocalSqsh(PathBuf::from("/img.sqsh"))),
            ],
        };

    let mut findings = Vec::new();
    lint_image_reproducibility(&runtime_plan, &mut findings);
    assert_eq!(findings.len(), 1);
    let finding = &findings[0];
    assert_eq!(finding.code, "HPC007");
    assert_eq!(finding.level, LintLevel::Warning);
    assert_eq!(finding.service.as_deref(), Some("mutable"));
}

#[test]
fn hpc007_flags_mutable_or_missing_image_tags() {
    // `:latest` and missing tags are mutable -> HPC007.
    assert!(!image_reference_is_reproducible("docker://foo:latest"));
    assert!(!image_reference_is_reproducible("docker://foo"));
    assert!(!image_reference_is_reproducible("foo:LATEST"));
    // Explicit version tags and digests are reproducible -> no HPC007.
    assert!(image_reference_is_reproducible("docker://foo:1.2.3"));
    assert!(image_reference_is_reproducible(
        "docker://foo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    ));
    // A registry port must not be mistaken for a tag.
    assert!(!image_reference_is_reproducible(
        "docker://registry.example:5000/foo"
    ));
    assert!(image_reference_is_reproducible(
        "docker://registry.example:5000/foo:1.0"
    ));
    // Enroot's `#` registry separator is stripped before tag inspection.
    assert!(!image_reference_is_reproducible(
        "docker://registry.example#proj/app:latest"
    ));
    assert!(image_reference_is_reproducible(
        "docker://registry.example#proj/app:2.0"
    ));
}

#[test]
fn split_mount_trims_parts_and_rejects_malformed() {
    // host/container are trimmed; the mode token must match `ro`/`rw` exactly.
    assert_eq!(
        split_mount("  /data : /mnt :ro"),
        Some(("/data", "/mnt", Some("ro")))
    );
    assert_eq!(split_mount("/data:/mnt"), Some(("/data", "/mnt", None)));
    // An unsupported mode token is rejected.
    assert_eq!(split_mount("/data:/mnt:private"), None);
    // A bare path with no container target has an invalid shape.
    assert_eq!(split_mount("/only-one"), None);
}

#[test]
fn path_is_under_matches_self_and_descendants_only() {
    assert!(path_is_under("/scratch", "/scratch"));
    assert!(path_is_under("/scratch/job/data", "/scratch"));
    assert!(!path_is_under("/scratchpad", "/scratch"));
    assert!(!path_is_under("/home/user", "/scratch"));
}

#[test]
fn host_looks_shared_uses_explicit_roots_when_provided() {
    let roots = vec!["/shared".to_string(), "/projects".to_string()];
    assert!(host_looks_shared("/shared/data", &roots));
    assert!(host_looks_shared("/projects", &roots));
    assert!(!host_looks_shared("/local/tmp", &roots));
}

#[test]
fn hpc008_checks_resolved_placement_geometry_without_a_service_nodes_field() {
    let temp = tempfile::tempdir().expect("temporary project");
    let path = temp.path().join("compose.yaml");
    let yaml = r#"
runtime:
  backend: host
slurm:
  nodes: 4
  ntasks: 8
  ntasks_per_node: 2
  cpus_per_task: 2
services:
  worker:
    command: ["true"]
    slurm:
      ntasks: 5
      ntasks_per_node: 2
      cpus_per_task: 2
      placement:
        node_count: 2
"#;
    std::fs::write(&path, yaml).expect("compose fixture");
    let spec = crate::spec::ComposeSpec::load_with_interpolation_vars_from_str(
        &path,
        yaml,
        &Default::default(),
    )
    .expect("validated spec");
    let plan = crate::planner::build_plan(&path, spec).expect("planned geometry");
    let runtime = crate::runtime_plan::build_runtime_plan(&plan);
    assert!(runtime.ordered_services[0].slurm.nodes.is_none());
    assert!(
        crate::render::build_srun_command(&runtime.ordered_services[0])
            .contains(&"--nodes=2".into())
    );
    let mut findings = Vec::new();
    resource_checks::lint_task_geometry(&runtime, &mut findings);
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0].code, "HPC008");
    assert_eq!(findings[0].service.as_deref(), Some("worker"));
    assert!(findings[0].message.contains("ntasks(5)"));
    assert!(findings[0].message.contains("= 4"));
}

#[test]
fn hpc009_flags_only_bare_memory_numbers() {
    assert!(value_is_bare_number("1000"));
    assert!(value_is_bare_number("1.5"));
    assert!(!value_is_bare_number("4G"));
    assert!(!value_is_bare_number("512M"));
    assert!(!value_is_bare_number(""));
    assert!(!value_is_bare_number("."));

    let mut findings = Vec::new();
    check_bare_memory_unit(Some("2000"), None, "slurm.mem", &mut findings);
    check_bare_memory_unit(Some("4G"), None, "slurm.mem", &mut findings);
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0].code, "HPC009");
    assert_eq!(findings[0].level, LintLevel::Warning);
    assert!(findings[0].message.contains("megabytes"));
}

#[test]
fn hpc016_respects_pythonunbuffered_empty_or_zero_and_uses_stdbuf_o() {
    use std::path::PathBuf;

    use crate::runtime_plan::RuntimeService;
    use crate::spec::{
        PhaseSpec, RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig,
    };

    let make_plan =
        |source: ImageSource, execution: ExecutionSpec, environment: Vec<(String, String)>| {
            let service = RuntimeService {
                read_only: false,
                name: "trainer".into(),
                runtime_image: PathBuf::from("/cache/trainer.sqsh"),
                execution,
                environment,
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: crate::planner::ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: None,
                source,
            };
            let phase = PhaseSpec {
                name: "train".into(),
                track: None,
                enter: PhaseTriggerSpec::Log {
                    service: "trainer".into(),
                    pattern: "^epoch 1".into(),
                },
                exit: None,
                expect_idle: Vec::new(),
                min: None,
                expect: None,
                warn_after: None,
                repeat: false,
                expect_count: None,
                watchdog: None,
            };
            RuntimePlan {
                name: "hpc016-test".into(),
                cache_dir: PathBuf::from("/cache"),
                runtime: RuntimeConfig::default(),
                slurm: SlurmConfig {
                    phases: vec![phase],
                    ..SlurmConfig::default()
                },
                ordered_services: vec![service],
            }
        };
    let run = |plan: &RuntimePlan| {
        let mut findings = Vec::new();
        lint_phase_log_buffering(plan, &mut findings);
        findings
    };

    // Native binary with PYTHONUNBUFFERED="" must still warn (empty disables it).
    let empty_unbuf = make_plan(
        ImageSource::Host,
        ExecutionSpec::Exec(vec!["/usr/local/bin/train-native".into()]),
        vec![("PYTHONUNBUFFERED".into(), String::new())],
    );
    assert_eq!(run(&empty_unbuf).len(), 1);
    assert_eq!(run(&empty_unbuf)[0].code, "HPC016");

    // Python image with explicit PYTHONUNBUFFERED=0 must NOT be suppressed.
    let py_zero = make_plan(
        ImageSource::Remote("docker://python:3.12".into()),
        ExecutionSpec::Exec(vec!["python".into(), "train.py".into()]),
        vec![("PYTHONUNBUFFERED".into(), "0".into())],
    );
    assert_eq!(run(&py_zero).len(), 1);
    assert_eq!(run(&py_zero)[0].code, "HPC016");

    // Python image with explicit PYTHONUNBUFFERED="" must NOT be suppressed.
    let py_empty = make_plan(
        ImageSource::Remote("docker://python:3.12".into()),
        ExecutionSpec::ImageDefault,
        vec![("PYTHONUNBUFFERED".into(), String::new())],
    );
    assert_eq!(run(&py_empty).len(), 1);

    // Python image without explicit override gets automatic PYTHONUNBUFFERED=1 -> no warning.
    let py_default = make_plan(
        ImageSource::Remote("docker://python:3.12".into()),
        ExecutionSpec::ImageDefault,
        Vec::new(),
    );
    assert!(run(&py_default).is_empty());

    // Bogus STDBUF env var must NOT suppress HPC016, while real _STDBUF_O=L suppresses it.
    let bogus_stdbuf = make_plan(
        ImageSource::Host,
        ExecutionSpec::Exec(vec!["/usr/local/bin/train-native".into()]),
        vec![("STDBUF".into(), "1".into())],
    );
    assert_eq!(run(&bogus_stdbuf).len(), 1);

    let real_stdbuf = make_plan(
        ImageSource::Host,
        ExecutionSpec::Exec(vec!["/usr/local/bin/train-native".into()]),
        vec![("_STDBUF_O".into(), "L".into())],
    );
    assert!(run(&real_stdbuf).is_empty());
}

#[test]
fn hpc017_flags_hardcoded_secrets_without_echoing_secret_values() {
    let mut raw: ComposeSpec = serde_norway::from_str(
        r#"
name: secret-leak-test
services:
  app:
    image: python:3.12
    environment:
      HF_TOKEN: "hf_1234567890abcdefghijklmnop"
      DB_PASSWORD: "super-secret-db-pass"
      SAFE_TOKEN: "${MY_TOKEN:?required}"
      TOKENIZERS_PARALLELISM: "false"
      MAX_TOKENS: "512"
      DATABASE_URL: "postgresql://etl:secretpass123@127.0.0.1:5432/db"
      SAFE_URL: "postgresql://etl:${DB_PASS}@127.0.0.1:5432/db"
    script: |
      echo "using sk-proj1234567890abcdefghijkl"
"#,
    )
    .expect("parse compose");
    let mut findings = Vec::new();
    lint_plaintext_secrets(&raw, &mut findings);

    let fields: Vec<_> = findings
        .iter()
        .map(|f| (f.code.as_str(), f.field.as_deref().unwrap_or("")))
        .collect();
    assert_eq!(
        fields,
        vec![
            ("HPC017", "services.app.environment.DATABASE_URL"),
            ("HPC017", "services.app.environment.DB_PASSWORD"),
            ("HPC017", "services.app.environment.HF_TOKEN"),
            ("HPC017", "services.app.script"),
        ]
    );
    for finding in &findings {
        assert!(!finding.message.contains("hf_1234567890"));
        assert!(!finding.message.contains("super-secret-db-pass"));
        assert!(!finding.message.contains("secretpass123"));
        assert!(!finding.message.contains("sk-proj1234567890"));
    }

    // Interpolated and placeholder/boolean values must not trigger HPC017.
    raw.services.clear();
    let clean: ComposeSpec = serde_norway::from_str(
        r#"
name: clean-test
services:
  app:
    image: python:3.12
    environment:
      HF_TOKEN: "${hf_token}"
      API_KEY: "$API_KEY"
      AUTH_ENABLED: "false"
      TOKENIZERS_PARALLELISM: "false"
      OPENAI_API_KEY: "unused"
      EXAMPLE_PASS: "<password>"
"#,
    )
    .expect("parse clean compose");
    let mut clean_findings = Vec::new();
    lint_plaintext_secrets(&clean, &mut clean_findings);
    assert!(clean_findings.is_empty(), "{clean_findings:?}");

    // Entrypoint, readiness URL, healthcheck, and hooks must also be scanned.
    let extra: ComposeSpec = serde_norway::from_str(
        r#"
name: extra-secret-fields
services:
  app:
    image: python:3.12
    entrypoint: ["/bin/sh", "-c", "export T=hf_1234567890abcdefghijklmnop"]
    readiness:
      type: http
      url: "https://svc:topsecret123@127.0.0.1:8080/health"
    healthcheck:
      test: ["CMD", "curl", "-f", "https://hc:otherpass456@127.0.0.1:8080/health"]
    slurm:
      prologue: "curl -H 'Authorization: Bearer sk-proj1234567890abcdefghijkl' https://example.com"
      epilogue: "echo AKIAIOSFODNN7EXAMPLE"
      hooks:
        - on: restart
          script: "echo ghp_1234567890abcdefghijklmnop"
"#,
    )
    .expect("parse extra compose");
    let mut extra_findings = Vec::new();
    lint_plaintext_secrets(&extra, &mut extra_findings);
    let extra_fields: Vec<&str> = extra_findings
        .iter()
        .filter_map(|f| f.field.as_deref())
        .collect();
    assert_eq!(
        extra_fields,
        vec![
            "services.app.entrypoint",
            "services.app.readiness.url",
            "services.app.slurm.prologue",
            "services.app.slurm.epilogue",
            "services.app.slurm.hooks[0].script",
        ]
    );
    for finding in &extra_findings {
        assert!(!finding.message.contains("topsecret123"));
        assert!(!finding.message.contains("otherpass456"));
        assert!(!finding.message.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(!finding.message.contains("ghp_1234567890"));
    }
}

#[test]
fn hpc019_warns_when_read_only_lacks_scratch_or_writable_tmp() {
    use crate::runtime_plan::RuntimeService;
    use crate::spec::{RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};
    use std::path::PathBuf;

    let mut plan = RuntimePlan {
        name: "ro-test".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: true,
            name: "worker".into(),
            runtime_image: PathBuf::from("/shared/cache/worker.sqsh"),
            execution: ExecutionSpec::Shell("python train.py".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: crate::planner::ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::Remote("docker://python:3.12".into()),
        }],
    };
    let mut findings = Vec::new();
    lint_read_only_writable_scratch(&plan, &mut findings);
    assert!(
        findings.iter().any(|f| f.code == "HPC019"),
        "expected HPC019 warning: {findings:?}"
    );

    // Adding a writable /tmp mount clears HPC019.
    plan.ordered_services[0].volumes = vec!["/shared/tmp:/tmp:rw".into()];
    let mut with_tmp = Vec::new();
    lint_read_only_writable_scratch(&plan, &mut with_tmp);
    assert!(
        !with_tmp.iter().any(|f| f.code == "HPC019"),
        "writable /tmp should clear HPC019: {with_tmp:?}"
    );

    // Using slurm.scratch also clears HPC019.
    plan.ordered_services[0].volumes.clear();
    plan.slurm.scratch = Some(crate::spec::ScratchConfig {
        scope: crate::spec::ScratchScope::NodeLocal,
        base: "/local/scratch".into(),
        mount: "/scratch".into(),
        cleanup: crate::spec::ScratchCleanupPolicy::Always,
    });
    let mut with_scratch = Vec::new();
    lint_read_only_writable_scratch(&plan, &mut with_scratch);
    assert!(
        !with_scratch.iter().any(|f| f.code == "HPC019"),
        "slurm.scratch should clear HPC019: {with_scratch:?}"
    );
}

#[test]
fn hpc021_warns_when_estimated_batch_script_approaches_slurm_max_script_size() {
    use std::path::PathBuf;

    use crate::runtime_plan::{RuntimePlan, RuntimeService};
    use crate::spec::{RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};

    let make_service = |name: String, execution: ExecutionSpec| RuntimeService {
        read_only: false,
        name,
        runtime_image: PathBuf::from("/cache/x.sqsh"),
        execution,
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: crate::planner::ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: ImageSource::Host,
    };
    let make_plan = |services: Vec<RuntimeService>| RuntimePlan {
        name: "size-test".into(),
        cache_dir: PathBuf::from("/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: services,
    };

    // 500 services (~2.4 MB) stay safely below the 3.5 MB warning threshold.
    let medium = make_plan(
        (0..500)
            .map(|i| make_service(format!("svc{i}"), ExecutionSpec::ImageDefault))
            .collect(),
    );
    let mut medium_findings = Vec::new();
    lint_batch_script_size(&medium, &mut medium_findings);
    assert!(
        medium_findings.is_empty(),
        "500 services should not trigger HPC021: {medium_findings:?}"
    );

    // 750 services (~3.6 MB) trigger HPC021 approaching Slurm's 4 MB max_script_size.
    let large = make_plan(
        (0..750)
            .map(|i| make_service(format!("svc{i}"), ExecutionSpec::ImageDefault))
            .collect(),
    );
    let mut large_findings = Vec::new();
    lint_batch_script_size(&large, &mut large_findings);
    assert_eq!(large_findings.len(), 1);
    assert_eq!(large_findings[0].code, RULE_HPC021.code);
    assert!(
        large_findings[0].message.contains("max_script_size"),
        "{}",
        large_findings[0].message
    );

    // A single service with a 3.6 MB inline script also triggers HPC021.
    let huge_script = make_plan(vec![make_service(
        "big".into(),
        ExecutionSpec::Exec(vec!["/bin/sh".into(), "-lc".into(), "a".repeat(3_600_000)]),
    )]);
    let mut script_findings = Vec::new();
    lint_batch_script_size(&huge_script, &mut script_findings);
    assert_eq!(script_findings.len(), 1);
    assert_eq!(script_findings[0].code, RULE_HPC021.code);
}

#[test]
fn hpc022_flags_docker_style_service_hostnames_and_avoids_false_positives() {
    let temp = tempfile::tempdir().expect("temporary project");
    let path = temp.path().join("compose.yaml");
    let yaml = r#"
name: hostname-lint-test
services:
  redis:
    image: redis:7-alpine
    environment:
      SELF_URL: "redis://redis:6379"
  vllm:
    image: python:3.12
    command: ["python", "-m", "vllm"]
  db:
    image: postgres:16
  api:
    image: python:3.12
    command: ["python", "-m", "api"]
  worker:
    image: python:3.12
    volumes:
      - ./redis:/data:ro
    environment:
      REDIS_URL: "redis://redis:6379"
      LLM_BASE: "http://vllm:8000/v1"
      DATABASE_URL: "postgresql://u:p@db:5432/app"
      REDIS_ADDR: "redis:6379"
      HEALTH_OK: "http://127.0.0.1:8000/health"
      LOCALHOST_OK: "http://localhost:8000/health"
      EXTERNAL_API: "https://api.openai.com/v1"
      IMAGE_REF: "redis:7-alpine"
      DOCKER_URI: "docker://redis:7"
      LOCAL_PATH: "/path/to/redis:123"
      MOUNT_LIKE: "./redis:/data:ro"
      PROSE_MENTION: "waiting for redis and db"
    command: ["python", "worker.py", "--host", "redis:6379"]
  client:
    image: python:3.12
    script: |
      curl -fsS http://vllm/health
      echo "${redis:0:5}"
"#;
    std::fs::write(&path, yaml).expect("compose fixture");
    let raw_spec: ComposeSpec = serde_norway::from_str(yaml).expect("raw spec");
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&path, yaml, &Default::default())
        .expect("validated spec");
    let plan = crate::planner::build_plan(&path, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);

    let analysis = analyze_plan_with_raw_spec(&plan, &runtime_plan, Some(&raw_spec), None);
    let hpc022: Vec<_> = analysis
        .findings
        .iter()
        .filter(|f| f.code == RULE_HPC022.code)
        .collect();

    let fields: Vec<(&str, &str)> = hpc022
        .iter()
        .map(|f| {
            (
                f.service.as_deref().unwrap_or(""),
                f.field.as_deref().unwrap_or(""),
            )
        })
        .collect();
    assert_eq!(
        fields,
        vec![
            ("client", "services.client.script"),
            ("worker", "services.worker.environment.DATABASE_URL"),
            ("worker", "services.worker.environment.LLM_BASE"),
            ("worker", "services.worker.environment.REDIS_ADDR"),
            ("worker", "services.worker.environment.REDIS_URL"),
            ("worker", "services.worker.command"),
        ],
        "unexpected HPC022 findings: {hpc022:?}"
    );
    for finding in &hpc022 {
        assert_eq!(finding.level, LintLevel::Warning);
        assert!(
            finding.message.contains("Docker Compose DNS"),
            "{}",
            finding.message
        );
        let rec = finding.recommendation.as_deref().unwrap_or("");
        assert!(rec.contains("127.0.0.1"), "{rec}");
        assert!(rec.contains("${HPC_COMPOSE_PRIMARY_NODE}"), "{rec}");
    }

    // Direct helper call (without raw_spec) also detects every pattern.
    let mut direct = Vec::new();
    check_service_name_as_hostname(&plan, &mut direct);
    assert_eq!(direct.len(), hpc022.len());
}

#[test]
fn hpc022_triggers_on_zero_shipped_examples() {
    let examples_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples");

    let mut checked = 0_usize;
    for entry in std::fs::read_dir(&examples_dir).expect("read examples/") {
        let path = entry.expect("example entry").path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("yaml") {
            continue;
        }
        let input = crate::spec::ComposeInput::capture(std::slice::from_ref(&path));
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("USER".to_string(), "ci".to_string());
        vars.insert("HOME".to_string(), "/tmp/hpc-compose-ci-home".to_string());
        if let Some(secrets) = input.secrets() {
            for secret_name in secrets.keys() {
                vars.insert(secret_name.clone(), "placeholder".to_string());
            }
        }
        let resolved = input
            .resolve(&vars)
            .unwrap_or_else(|err| panic!("failed to resolve {}: {err:#}", path.display()));
        let plan = crate::planner::build_plan(&path, resolved.spec)
            .unwrap_or_else(|err| panic!("failed to plan {}: {err:#}", path.display()));
        let mut findings = Vec::new();
        check_service_name_as_hostname_with_raw(&plan, Some(&resolved.raw_spec), &mut findings);
        assert!(
            findings.is_empty(),
            "example {} unexpectedly triggered HPC022: {findings:?}",
            path.display()
        );
        checked += 1;
    }
    assert!(checked > 20, "expected shipped examples, checked {checked}");
}

#[test]
fn analyze_plan_covers_cluster_warnings_script_estimation_memory_ratios_and_multi_servers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("compose.yaml");
    let yaml = r##"
version: "2"
slurm:
  partition: unknown-part
  nodes: 1
  ntasks: 1
  cpus_per_task: 1
  mem: 1024G
  time: "00:30:00"
  cache_dir: /scratch/cache
  setup:
    - "module load cuda"
  submit_args:
    - "--exclusive"
  burst_buffer:
    directives:
      - "#BB create_persistent name=demo capacity=10GB access_mode=striped type=scratch"
  env:
    GLOBAL_FLAG: "1"
services:
  db:
    image: postgres:16
    readiness:
      type: tcp
      port: 5432
  cache:
    image: redis:7
    readiness:
      type: tcp
      port: 6379
  worker:
    image: ubuntu:24.04
    depends_on:
      db:
        condition: service_healthy
      cache:
        condition: service_healthy
    volumes:
      - /scratch/shared:/shared
      - /scratch/ro:/ro:ro
      - /tmp/local:/local
    slurm:
      failure_policy:
        mode: ignore
      env:
        SVC_FLAG: "1"
      extra_srun_args:
        - "--unbuffered"
      prologue:
        script: "echo prologue"
      epilogue:
        script: "echo epilogue"
      hooks:
        - on: restart
          script: "echo hook"
    command: ["sh", "-c", "echo ok"]
"##;
    std::fs::write(&path, yaml).expect("write compose");
    let raw_spec: ComposeSpec = serde_norway::from_str(yaml).expect("raw spec");
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&path, yaml, &Default::default())
        .expect("validated spec");
    let plan = crate::planner::build_plan(&path, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);

    let profile: ClusterProfile = serde_json::from_value(serde_json::json!({
        "partitions": [{"name": "gpu"}],
        "shared_cache_paths": ["/scratch"]
    }))
    .expect("cluster profile");

    let analysis =
        analyze_plan_with_raw_spec(&plan, &runtime_plan, Some(&raw_spec), Some(&profile));
    assert!(
        analysis.findings.iter().any(|f| f.code == RULE_HPC900.code),
        "expected cluster validation warning: {:?}",
        analysis.findings
    );
    assert!(
        analysis
            .findings
            .iter()
            .any(|f| f.code == RULE_HPC002.code && f.message.contains("more than 512 GiB")),
        "expected high memory-per-CPU warning: {:?}",
        analysis.findings
    );
    assert!(
        analysis.findings.iter().any(|f| f.code == RULE_HPC020.code
            && f.message.contains("services '")
            && f.fix
                == Some(SuggestedFix::CompleteOn {
                    service: "worker".to_string(),
                })),
        "expected multi-server HPC020 label with CompleteOn fix: {:?}",
        analysis.findings
    );
    assert!(
        analysis.findings.iter().any(|f| f.code == RULE_HPC003.code),
        "expected HPC003 ignore-mode shared write warning: {:?}",
        analysis.findings
    );

    // mem=0 (all node memory) skips ratio check.
    let mut plan_mem0 = plan.clone();
    plan_mem0.slurm.mem = Some("0".to_string());
    let mut mem0_findings = Vec::new();
    lint_memory_cpu_ratio(&plan_mem0, &mut mem0_findings);
    assert!(mem0_findings.is_empty());

    // detect_missing_complete_on returns None when every service has a readiness probe (no sink).
    let mut no_sink = runtime_plan.clone();
    for svc in &mut no_sink.ordered_services {
        svc.readiness = Some(ReadinessSpec::Tcp {
            host: None,
            port: 8000,
            timeout: None,
        });
    }
    assert!(detect_missing_complete_on(&no_sink).is_none());

    // Ambiguous multi-sink workflow emits HPC020 with fix: None.
    let mut multi_sink = runtime_plan.clone();
    let mut second_worker = multi_sink
        .ordered_services
        .iter()
        .find(|svc| svc.name == "worker")
        .expect("worker")
        .clone();
    second_worker.name = "worker_b".to_string();
    multi_sink.ordered_services.push(second_worker);
    let mut multi_sink_findings = Vec::new();
    lint_missing_complete_on(
        &multi_sink,
        LintFixScope::SingleFile,
        &mut multi_sink_findings,
    );
    assert_eq!(multi_sink_findings.len(), 1);
    assert_eq!(multi_sink_findings[0].code, RULE_HPC020.code);
    assert_eq!(multi_sink_findings[0].fix, None);
}

#[test]
fn lint_metrics_step_budget_phase_buffering_and_plaintext_secret_edge_cases() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("compose.yaml");
    let yaml = r#"
version: "2"
environment:
  - TOP_API_TOKEN=supersecretvalue12345
  - NUMERIC_TOKEN=3600
  - PLACEHOLDER_SECRET=<replace_me>
  - ESCAPED_SECRET=$$literal_value_xyz
  - INTERP_SECRET=$EXTERNAL_SECRET
slurm:
  nodes: 2
  cache_dir: /scratch/cache
  env:
    SLURM_API_KEY: literal_slurm_secret_value
  metrics:
    enabled: true
    collectors: [slurm]
  phases:
    - name: train
      enter:
        type: log
        service: trainer
        pattern: "start"
      exit:
        type: log
        service: trainer
        pattern: "done"
services:
  trainer:
    image: /scratch/images/custom.sqsh
    environment:
      - _STDBUF_O=L
      - URL_PLACEHOLDER=https://user:<pass>@example.com/api
    slurm:
      env:
        SVC_SECRET_KEY: literal_svc_secret_value
    prepare:
      env:
        - PREPARE_ACCESS_TOKEN=literal_prepare_secret_value
      commands:
        - "echo ok"
    script: "echo running"
"#;
    std::fs::write(&path, yaml).expect("write compose");
    let raw_spec: ComposeSpec = serde_norway::from_str(yaml).expect("raw spec");
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("EXTERNAL_SECRET".to_string(), "resolved".to_string());
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&path, yaml, &vars)
        .expect("validated spec");
    let plan = crate::planner::build_plan(&path, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);

    // Plaintext secret detection covers top-level env list, slurm.env, service.slurm.env,
    // service.prepare.env, numeric/placeholder/escaped/interpolated exemptions, and URL placeholders.
    let mut secret_findings = Vec::new();
    lint_plaintext_secrets(&raw_spec, &mut secret_findings);
    let secret_fields: Vec<&str> = secret_findings
        .iter()
        .filter_map(|f| f.field.as_deref())
        .collect();
    assert!(secret_fields.contains(&"environment.TOP_API_TOKEN"));
    assert!(secret_fields.contains(&"environment.ESCAPED_SECRET"));
    assert!(secret_fields.contains(&"slurm.env.SLURM_API_KEY"));
    assert!(secret_fields.contains(&"services.trainer.slurm.env.SVC_SECRET_KEY"));
    assert!(secret_fields.contains(&"services.trainer.prepare.env.PREPARE_ACCESS_TOKEN"));
    assert!(!secret_fields.contains(&"environment.NUMERIC_TOKEN"));
    assert!(!secret_fields.contains(&"environment.PLACEHOLDER_SECRET"));
    assert!(!secret_fields.contains(&"environment.INTERP_SECRET"));
    assert!(!secret_fields.contains(&"services.trainer.environment.URL_PLACEHOLDER"));

    // Metrics step budget early returns: 0 fanout collectors, missing time, unparseable time, 0s time.
    let mut step_findings = Vec::new();
    lint_metrics_step_budget(&runtime_plan, &mut step_findings);
    assert!(step_findings.is_empty());

    let mut rp = runtime_plan.clone();
    rp.slurm.metrics = Some(crate::spec::MetricsConfig {
        enabled: Some(true),
        interval: None,
        collectors: vec![MetricsCollector::Gpu],
    });
    rp.slurm.time = None;
    lint_metrics_step_budget(&rp, &mut step_findings);
    rp.slurm.time = Some("not-a-time".to_string());
    lint_metrics_step_budget(&rp, &mut step_findings);
    rp.slurm.time = Some("00:00:00".to_string());
    lint_metrics_step_budget(&rp, &mut step_findings);
    assert!(step_findings.is_empty());

    // Phase log buffering: duplicate service in enter+exit, _STDBUF_O hint, LocalSqsh, and Shell execution.
    let mut phase_findings = Vec::new();
    lint_phase_log_buffering(&runtime_plan, &mut phase_findings);
    assert!(phase_findings.is_empty());

    let mut rp_no_stdbuf = runtime_plan.clone();
    rp_no_stdbuf.ordered_services[0].environment.clear();
    rp_no_stdbuf.ordered_services[0].execution = ExecutionSpec::Shell("./train_bin".to_string());
    lint_phase_log_buffering(&rp_no_stdbuf, &mut phase_findings);
    assert_eq!(phase_findings.len(), 1);
    assert_eq!(phase_findings[0].code, RULE_HPC016.code);
}
