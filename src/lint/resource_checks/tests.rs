use std::collections::BTreeSet;
use std::path::PathBuf;

use super::conflicts::ConflictScope;
use super::estimates::strict_gpu_gres_count;
use super::*;
use crate::findings::LimitationScope;
use crate::planner::{ExecutionSpec, ImageSource, ServicePlacement, ServicePlacementMode};
use crate::render::{RenderOptions, build_srun_command, render_script_with_options};
use crate::spec::{
    RuntimeConfig, ServiceDependency, ServiceFailureMode, ServiceFailurePolicy, ServiceSlurmConfig,
    SlurmConfig,
};

fn service(name: &str, cpus: u32, gpus: u32) -> RuntimeService {
    RuntimeService {
        read_only: false,
        name: name.into(),
        wrap: None,
        runtime_image: PathBuf::from("/shared/cache/test.sqsh"),
        execution: ExecutionSpec::Exec(vec!["true".into()]),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig {
            cpus_per_task: Some(cpus),
            gpus: Some(gpus),
            ..ServiceSlurmConfig::default()
        },
        prepare: None,
        source: ImageSource::Remote("docker://alpine:3.20".into()),
    }
}

#[test]
fn raw_submission_export_makes_openmp_forwarding_unknown_but_quoted_metadata_does_not() {
    let mut worker = service("worker", 2, 1);
    worker
        .environment
        .push(("OMP_NUM_THREADS".into(), "8".into()));
    let mut plan = runtime(vec![worker]);
    plan.slurm.submit_args = vec!["--export=NONE".into()];
    let analysis = analyze(&plan, None);
    assert!(findings(&analysis, "HPC012").is_empty());
    assert!(
        analysis
            .limitations
            .iter()
            .any(|item| item.contains("OpenMP thread analysis") && item.contains("forwarding"))
    );
    plan.slurm.submit_args = vec!["--comment='--export=NONE'".into()];
    assert_eq!(findings(&analyze(&plan, None), "HPC012").len(), 1);
}

fn runtime(services: Vec<RuntimeService>) -> RuntimePlan {
    RuntimePlan {
        name: "static-analysis".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(1),
            ntasks: Some(2),
            cpus_per_task: Some(2),
            gpus: Some(2),
            ..SlurmConfig::default()
        },
        ordered_services: services,
    }
}

fn edge(service: &mut RuntimeService, upstream: &str, condition: DependencyCondition) {
    service.depends_on.push(ServiceDependency {
        name: upstream.into(),
        condition,
        implicit: false,
    });
}

fn findings<'a>(result: &'a StaticAnalysis, code: &str) -> Vec<&'a LintFinding> {
    result
        .findings
        .iter()
        .filter(|finding| finding.code == code)
        .collect()
}

fn resource_findings(result: &StaticAnalysis) -> Vec<&LintFinding> {
    result
        .findings
        .iter()
        .filter(|finding| matches!(finding.code.as_str(), "HPC010" | "HPC011"))
        .collect()
}

fn place(service: &mut RuntimeService, indices: &[u32], tasks: u32) {
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Partitioned,
        nodes: u32::try_from(indices.len()).unwrap(),
        ntasks: Some(tasks),
        node_indices: Some(indices.to_vec()),
        allow_overlap: true,
        ..ServicePlacement::default()
    };
}

#[test]
fn started_healthy_and_unrelated_services_remain_potentially_active() {
    for condition in [
        None,
        Some(DependencyCondition::ServiceStarted),
        Some(DependencyCondition::ServiceHealthy),
    ] {
        let mut second = service("second", 3, 2);
        if let Some(condition) = condition {
            edge(&mut second, "first", condition);
        }
        let result = analyze(&runtime(vec![service("first", 3, 2), second]), None);
        for code in ["HPC010", "HPC011"] {
            let warnings = findings(&result, code);
            assert!(!warnings.is_empty(), "{code}: {result:?}");
            assert!(
                warnings
                    .iter()
                    .all(|finding| finding.message.contains("launch of 'second'")
                        && finding.message.contains("'first'")
                        && finding.message.contains("'second'"))
            );
            assert!(warnings.iter().all(|finding| finding.fix.is_none()));
        }
        assert!(
            findings(&result, "HPC010")[0]
                .message
                .contains("request 6 CPUs")
        );
        assert_eq!(
            findings(&result, "HPC010")[0].field.as_deref(),
            Some("services.second.slurm.cpus_per_task")
        );
        assert_eq!(
            findings(&result, "HPC011")[0].field.as_deref(),
            Some("services.second.slurm.gpus")
        );
    }
}

#[test]
fn successful_completion_wait_removes_only_that_upstream() {
    let mut second = service("second", 3, 2);
    edge(
        &mut second,
        "first",
        DependencyCondition::ServiceCompletedSuccessfully,
    );
    let result = analyze(&runtime(vec![service("first", 3, 2), second.clone()]), None);
    assert!(resource_findings(&result).is_empty(), "{result:?}");

    let result = analyze(
        &runtime(vec![
            service("unrelated", 2, 1),
            service("first", 2, 1),
            second,
        ]),
        None,
    );
    let warnings = resource_findings(&result);
    assert!(!warnings.is_empty(), "{result:?}");
    assert!(
        warnings
            .iter()
            .all(|finding| finding.message.contains("'unrelated'")
                && finding.message.contains("'second'")
                && !finding.message.contains("'first'"))
    );
}

#[test]
fn a_completed_upstream_stays_removed_at_later_launches() {
    let mut second = service("second", 2, 1);
    edge(
        &mut second,
        "first",
        DependencyCondition::ServiceCompletedSuccessfully,
    );
    let mut third = service("third", 2, 1);
    edge(&mut third, "second", DependencyCondition::ServiceStarted);
    let result = analyze(&runtime(vec![service("first", 4, 2), second, third]), None);
    assert!(resource_findings(&result).is_empty(), "{result:?}");
}

#[test]
fn restart_policy_does_not_multiply_the_service_request() {
    let mut first = service("first", 2, 1);
    first.failure_policy.mode = ServiceFailureMode::RestartOnFailure;
    first.failure_policy.max_restarts = 100;
    let result = analyze(&runtime(vec![first, service("second", 2, 1)]), None);
    assert!(resource_findings(&result).is_empty(), "{result:?}");
}

#[test]
fn multi_task_service_cpu_count_does_not_fall_back_to_the_allocation() {
    let mut first = service("first", 3, 1);
    first.slurm.cpus_per_task = None;
    first.placement.ntasks = Some(2);
    let result = analyze(&runtime(vec![first.clone(), service("second", 3, 1)]), None);
    assert!(findings(&result, "HPC010").is_empty(), "{result:?}");
    assert!(
        result
            .limitations
            .iter()
            .any(|item| item.contains("missing, inherited"))
    );
    assert!(
        !build_srun_command(&first)
            .iter()
            .any(|arg| arg.starts_with("--cpus-per-task"))
    );
}

#[test]
fn single_task_service_inherits_top_level_cpus_per_task_and_skips_gpu_and_duplicate_node_noise() {
    let mut app = service("app", 1, 1);
    app.slurm.cpus_per_task = None;
    app.slurm.gpus = None;
    let mut plan = runtime(vec![app]);
    plan.slurm.nodes = None;
    plan.slurm.ntasks = None;
    plan.slurm.cpus_per_task = Some(2);
    plan.slurm.gpus = None;

    let result = analyze(&plan, None);
    assert!(
        !result
            .limitation_details
            .iter()
            .any(|detail| detail.code == "missing_cpu_request"),
        "single-task service should inherit top-level cpus_per_task: {:?}",
        result.limitation_details
    );
    assert!(
        !result
            .limitation_details
            .iter()
            .any(|detail| detail.code == "missing_gpu_request"),
        "CPU-only spec should not report missing_gpu_request: {:?}",
        result.limitation_details
    );
    let node_selection_count = result
        .limitation_details
        .iter()
        .filter(|detail| {
            detail.code == "unresolved_node_selection" && detail.service.as_deref() == Some("app")
        })
        .count();
    assert_eq!(
        node_selection_count, 1,
        "unresolved_node_selection should be deduplicated per service: {:?}",
        result.limitation_details
    );
}

#[test]
fn step_per_node_tasks_without_explicit_total_are_unknown() {
    let mut first = service("first", 3, 2);
    first.placement.ntasks = None;
    first.placement.ntasks_per_node = Some(1);
    let result = analyze(&runtime(vec![first, service("second", 3, 2)]), None);
    assert!(findings(&result, "HPC010").is_empty(), "{result:?}");
    assert!(!findings(&result, "HPC011").is_empty(), "{result:?}");
}

#[test]
fn missing_allocation_cpu_bound_does_not_suppress_gpu_checks() {
    let mut plan = runtime(vec![service("first", 3, 2), service("second", 3, 2)]);
    plan.slurm.ntasks = None;
    let result = analyze(&plan, None);
    assert!(findings(&result, "HPC010").is_empty());
    assert!(!findings(&result, "HPC011").is_empty());
}

#[test]
fn allocation_tasks_per_node_and_nodes_provide_an_explicit_total() {
    let mut plan = runtime(vec![service("first", 5, 1), service("second", 5, 1)]);
    plan.slurm.nodes = Some(2);
    plan.slurm.ntasks = None;
    plan.slurm.ntasks_per_node = Some(2);
    let result = analyze(&plan, None);
    let cpu = findings(&result, "HPC010");
    assert_eq!(cpu.len(), 1, "{result:?}");
    assert!(
        cpu[0]
            .message
            .contains("request 10 CPUs across the allocation")
    );
    assert!(cpu[0].message.contains("2 nodes × 2 tasks/node = 4 tasks"));
}

#[test]
fn overlapping_node_placements_can_exceed_only_the_node_budget() {
    let mut first = service("first", 3, 1);
    let mut second = service("second", 3, 1);
    place(&mut first, &[0], 1);
    place(&mut second, &[0], 1);
    let mut plan = runtime(vec![first, second]);
    plan.slurm.nodes = Some(2);
    plan.slurm.ntasks = Some(4);
    plan.slurm.ntasks_per_node = Some(2);
    let result = analyze(&plan, None);
    let cpu = findings(&result, "HPC010");
    assert_eq!(cpu.len(), 1, "{result:?}");
    assert!(
        cpu[0]
            .message
            .contains("request 6 CPUs on allocation node index 0")
    );
    assert!(cpu[0].message.contains("allocation request of 4"));
}

#[test]
fn disjoint_node_placements_do_not_add_their_node_requests() {
    let mut first = service("first", 3, 1);
    let mut second = service("second", 3, 1);
    place(&mut first, &[0], 1);
    place(&mut second, &[1], 1);
    let mut plan = runtime(vec![first, second]);
    plan.slurm.nodes = Some(2);
    plan.slurm.ntasks = Some(4);
    plan.slurm.ntasks_per_node = Some(2);
    let result = analyze(&plan, None);
    assert!(resource_findings(&result).is_empty(), "{result:?}");
}

#[test]
fn unknown_request_on_a_disjoint_node_does_not_block_known_node_comparison() {
    let mut unknown = service("unknown", 1, 1);
    unknown.slurm.cpus_per_task = None;
    place(&mut unknown, &[1], 1);
    let mut first = service("first", 3, 1);
    place(&mut first, &[0], 1);
    let mut second = service("second", 3, 1);
    place(&mut second, &[0], 1);
    let mut plan = runtime(vec![unknown, first, second]);
    plan.slurm.nodes = Some(2);
    plan.slurm.ntasks = Some(4);
    plan.slurm.ntasks_per_node = Some(2);
    plan.slurm.gpus = Some(4);
    let result = analyze(&plan, None);
    let cpu = findings(&result, "HPC010");
    assert_eq!(cpu.len(), 1, "{result:?}");
    assert!(cpu[0].message.contains("allocation node index 0"));
    assert!(!cpu[0].message.contains("'unknown'"));
}

#[test]
fn unknown_node_distribution_does_not_suppress_total_request_conflict() {
    let mut first = service("first", 3, 1);
    let mut second = service("second", 3, 1);
    first.placement.nodes = 2;
    first.placement.ntasks = Some(2);
    second.placement = first.placement.clone();
    let mut plan = runtime(vec![first, second]);
    plan.slurm.nodes = Some(2);
    plan.slurm.ntasks = Some(4);
    let result = analyze(&plan, None);
    let cpu = findings(&result, "HPC010");
    assert_eq!(cpu.len(), 1, "{result:?}");
    assert!(
        cpu[0]
            .message
            .contains("request 12 CPUs across the allocation")
    );
}

#[test]
fn total_gpu_request_is_not_divided_equally_between_nodes() {
    let mut first = service("first", 2, 2);
    let mut second = service("second", 2, 2);
    place(&mut first, &[0], 1);
    place(&mut second, &[0], 1);
    let mut plan = runtime(vec![first, second]);
    plan.slurm.nodes = Some(2);
    plan.slurm.gpus = Some(4);
    let result = analyze(&plan, None);
    assert!(findings(&result, "HPC011").is_empty(), "{result:?}");
}

#[test]
fn explicit_per_node_gpu_budget_detects_node_only_excess() {
    let mut first = service("first", 2, 2);
    let mut second = service("second", 2, 2);
    place(&mut first, &[0], 1);
    place(&mut second, &[0], 1);
    let mut plan = runtime(vec![first, second]);
    plan.slurm.nodes = Some(2);
    plan.slurm.gpus = None;
    plan.slurm.gpus_per_node = Some(2);
    let result = analyze(&plan, None);
    let gpu = findings(&result, "HPC011");
    assert_eq!(gpu.len(), 1, "{result:?}");
    assert!(
        gpu[0]
            .message
            .contains("request 4 GPUs on allocation node index 0")
    );
    // Regression: generated steps use --overlap, so oversubscribed GPUs are
    // time-shared rather than serialized.
    assert!(gpu[0].message.contains("time-share the allocated GPUs"));
    assert!(!gpu[0].message.contains("serialize"));
}

#[test]
fn per_task_gpu_requests_use_explicit_step_task_counts() {
    let mut first = service("first", 1, 1);
    first.slurm.gpus = None;
    first.slurm.gpus_per_task = Some(2);
    first.placement.ntasks = Some(2);
    let mut plan = runtime(vec![first]);
    plan.slurm.gpus = None;
    plan.slurm.gpus_per_task = Some(1);
    let result = analyze(&plan, None);
    let gpu = findings(&result, "HPC011");
    assert!(!gpu.is_empty(), "{result:?}");
    assert!(gpu[0].message.contains("(2 tasks) × 2 GPUs/task = 4 GPUs"));
    assert_eq!(
        gpu[0].field.as_deref(),
        Some("services.first.slurm.gpus_per_task")
    );
}

#[test]
fn strict_gpu_gres_supports_only_one_numeric_gpu_resource() {
    for (value, expected) in [
        ("gpu:2", Some(2)),
        ("gpu:a100:8", Some(8)),
        ("gpu:h100_80gb:1", Some(1)),
        ("gpu", None),
        ("gpu:tesla", None),
        ("gpu:0", None),
        ("gpu:2,shard:4", None),
        ("gpu:a100:1,gpu:h100:1", None),
        ("gpu::2", None),
        ("gpu:2K", None),
        ("gpu: 2", None),
        ("gpu:2 ", None),
        ("gpu:$COUNT", None),
    ] {
        assert_eq!(strict_gpu_gres_count(value), expected, "{value}");
    }
    let mut first = service("first", 2, 1);
    first.slurm.gpus = None;
    first.slurm.gres = Some("gpu:a100:3".into());
    let result = analyze(&runtime(vec![first]), None);
    assert!(!findings(&result, "HPC011").is_empty(), "{result:?}");
}

#[test]
fn mixed_gpu_selectors_and_omitted_gpu_requests_are_unknown() {
    for mixed in [true, false] {
        let mut first = service("first", 3, 1);
        if mixed {
            first.slurm.gres = Some("gpu:2".into());
        } else {
            first.slurm.gpus = None;
        }
        let result = analyze(&runtime(vec![first, service("second", 3, 2)]), None);
        assert!(findings(&result, "HPC011").is_empty(), "{result:?}");
        assert!(!findings(&result, "HPC010").is_empty(), "{result:?}");
    }
}

#[test]
fn opaque_raw_options_suppress_only_affected_comparisons() {
    let mut first = service("first", 3, 2);
    first.slurm.extra_srun_args = vec!["--site-resource-policy=custom".into()];
    let result = analyze(&runtime(vec![first, service("second", 3, 2)]), None);
    assert!(resource_findings(&result).is_empty(), "{result:?}");
    assert!(
        result
            .limitations
            .iter()
            .any(|item| item.contains("opaque raw"))
    );
    let mut plan = runtime(vec![service("first", 3, 2), service("second", 3, 2)]);
    plan.slurm.submit_args = vec!["--comment=research".into()];
    assert!(!resource_findings(&analyze(&plan, None)).is_empty());
    plan.slurm.submit_args = vec!["--site-resource-policy=custom".into()];
    assert!(resource_findings(&analyze(&plan, None)).is_empty());
}

#[test]
fn resource_overflow_is_nonfailing_and_other_resources_are_still_checked() {
    let mut plan = runtime(vec![service("first", 3, 1), service("second", 3, 1)]);
    plan.slurm.nodes = Some(2);
    plan.slurm.gpus = None;
    plan.slurm.gres = Some(format!("gpu:{}", u64::MAX));
    let result = analyze(&plan, None);
    assert!(findings(&result, "HPC011").is_empty());
    assert!(!findings(&result, "HPC010").is_empty());
    assert_eq!(
        result
            .limitations
            .iter()
            .filter(|item| item.contains("u64"))
            .count(),
        1
    );
}

#[test]
fn sum_overflow_does_not_wrap_into_a_false_comparison() {
    let mut first = service("first", u32::MAX, 1);
    first.placement.ntasks = Some(u32::MAX);
    let mut second = first.clone();
    second.name = "second".into();
    let mut plan = runtime(vec![first, second]);
    plan.slurm.ntasks = Some(u32::MAX);
    plan.slurm.cpus_per_task = Some(u32::MAX);
    let result = analyze(&plan, None);
    assert!(findings(&result, "HPC010").is_empty(), "{result:?}");
    assert!(result.limitations.iter().any(|item| item.contains("u64")));
}

#[test]
fn huge_full_allocation_is_compared_as_one_node_interval() {
    let mut first = service("first", 3, 1);
    first.placement.nodes = u32::MAX;
    first.placement.ntasks = Some(u32::MAX);
    first.placement.ntasks_per_node = Some(1);
    first.slurm.gpus = None;
    first.slurm.gpus_per_node = Some(1);
    let mut plan = runtime(vec![first]);
    plan.slurm.nodes = Some(u32::MAX);
    plan.slurm.ntasks = Some(u32::MAX);
    plan.slurm.ntasks_per_node = Some(1);
    plan.slurm.gpus = None;
    plan.slurm.gpus_per_node = Some(1);
    let result = analyze(&plan, None);
    let cpu = findings(&result, "HPC010");
    assert_eq!(cpu.len(), 2, "{result:?}");
    assert!(
        cpu.iter()
            .any(|finding| finding.message.contains("node index 0-4294967294"))
    );
}

#[test]
fn explicit_openmp_checks_only_positive_scalar_values_above_the_step_request() {
    for (value, warning, limitation) in [
        ("3", true, false),
        ("2", false, false),
        ("1", false, false),
        (" 3 ", true, false),
        ("4,2", false, true),
        ("${THREADS}", false, true),
        ("$SLURM_CPUS_PER_TASK", false, true),
        ("-1", false, true),
        ("0", false, true),
        ("auto", false, true),
    ] {
        let mut first = service("first", 2, 1);
        first
            .environment
            .push(("OMP_NUM_THREADS".into(), value.into()));
        let result = analyze(&runtime(vec![first]), None);
        assert_eq!(
            !findings(&result, "HPC012").is_empty(),
            warning,
            "{value}: {result:?}"
        );
        assert_eq!(
            result
                .limitations
                .iter()
                .any(|item| item.contains("positive scalar")),
            limitation,
            "{value}: {result:?}"
        );
    }
}

#[test]
fn openmp_is_not_inferred_from_host_or_missing_cpu_request() {
    let first = service("first", 2, 1);
    let result = analyze(&runtime(vec![first.clone()]), None);
    assert!(findings(&result, "HPC012").is_empty());
    assert!(
        !result
            .limitations
            .iter()
            .any(|item| item.starts_with("OpenMP"))
    );
    let mut first = first;
    first.slurm.cpus_per_task = None;
    first
        .environment
        .push(("OMP_NUM_THREADS".into(), "100".into()));
    assert!(findings(&analyze(&runtime(vec![first]), None), "HPC012").is_empty());
}

#[test]
fn openmp_uses_the_same_override_order_as_rendered_launch_environment() {
    let mut first = service("first", 2, 1);
    first.placement.nodes = 2;
    let mut profile = ClusterProfile::default();
    profile
        .distributed
        .env
        .insert("OMP_NUM_THREADS".into(), "8".into());
    let mut plan = runtime(vec![first]);
    plan.slurm.nodes = Some(2);
    let result = analyze(&plan, Some(&profile));
    assert!(
        findings(&result, "HPC012")[0]
            .message
            .contains("OMP_NUM_THREADS=8 from cluster profile")
    );

    plan.ordered_services[0]
        .environment
        .push(("OMP_NUM_THREADS".into(), "6".into()));
    let result = analyze(&plan, Some(&profile));
    assert_eq!(
        findings(&result, "HPC012")[0].field.as_deref(),
        Some("services.first.environment.OMP_NUM_THREADS")
    );
    plan.slurm
        .software_env
        .env
        .insert("OMP_NUM_THREADS".into(), "4".into());
    let result = analyze(&plan, Some(&profile));
    assert_eq!(
        findings(&result, "HPC012")[0].field.as_deref(),
        Some("slurm.env.OMP_NUM_THREADS")
    );
    plan.ordered_services[0]
        .slurm
        .software_env
        .env
        .insert("OMP_NUM_THREADS".into(), "3".into());
    let result = analyze(&plan, Some(&profile));
    let omp = findings(&result, "HPC012");
    assert_eq!(
        omp[0].field.as_deref(),
        Some("services.first.slurm.env.OMP_NUM_THREADS")
    );
    assert!(
        omp[0]
            .message
            .contains("OMP_NUM_THREADS=3 from service slurm.env")
    );
    let rendered = render_script_with_options(
        &plan,
        &RenderOptions {
            cluster_profile: Some(profile),
            ..RenderOptions::default()
        },
    )
    .unwrap();
    let launch_service = rendered
        .find("local -a service_env=('OMP_NUM_THREADS=6')")
        .unwrap();
    let launch_software = rendered
        .find("local -a software_env=('OMP_NUM_THREADS=3')")
        .unwrap();
    assert!(launch_service < launch_software);
    assert!(!rendered.contains("local -a distributed_profile_env=('OMP_NUM_THREADS=8')"));
}

#[test]
fn unresolved_highest_precedence_openmp_value_does_not_fall_back_to_a_number() {
    let mut first = service("first", 2, 1);
    first
        .environment
        .push(("OMP_NUM_THREADS".into(), "8".into()));
    first
        .slurm
        .software_env
        .env
        .insert("OMP_NUM_THREADS".into(), "${THREADS}".into());
    let result = analyze(&runtime(vec![first]), None);
    assert!(findings(&result, "HPC012").is_empty());
    assert!(
        result
            .limitations
            .iter()
            .any(|item| item.starts_with("OpenMP"))
    );
}

#[test]
fn single_node_services_do_not_receive_distributed_profile_environment() {
    let mut profile = ClusterProfile::default();
    profile
        .distributed
        .env
        .insert("OMP_NUM_THREADS".into(), "8".into());
    let result = analyze(&runtime(vec![service("first", 2, 1)]), Some(&profile));
    assert!(findings(&result, "HPC012").is_empty());
}

#[test]
fn last_duplicate_service_environment_value_is_the_injected_value() {
    let mut first = service("first", 2, 1);
    first.environment = vec![
        ("OMP_NUM_THREADS".into(), "8".into()),
        ("OMP_NUM_THREADS".into(), "1".into()),
    ];
    assert!(findings(&analyze(&runtime(vec![first]), None), "HPC012").is_empty());
}

#[test]
fn sleep_readiness_warns_only_on_healthy_edges() {
    for condition in [
        DependencyCondition::ServiceStarted,
        DependencyCondition::ServiceHealthy,
        DependencyCondition::ServiceCompletedSuccessfully,
    ] {
        let mut first = service("first", 2, 1);
        first.readiness = Some(ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(5),
        });
        let mut second = service("second", 2, 1);
        edge(&mut second, "first", condition);
        let result = analyze(&runtime(vec![first, second]), None);
        let warnings = findings(&result, "HPC013");
        assert_eq!(
            warnings.len(),
            usize::from(condition == DependencyCondition::ServiceHealthy)
        );
        if let Some(warning) = warnings.first() {
            assert_eq!(
                warning.field.as_deref(),
                Some("services.second.depends_on.first.condition")
            );
            assert!(warning.message.contains("delays 5 second(s)"));
            assert!(
                warning
                    .recommendation
                    .as_ref()
                    .unwrap()
                    .contains("TCP, HTTP, or log")
            );
            assert!(warning.fix.is_none());
        }
    }
}

#[test]
fn observable_readiness_probes_do_not_warn_about_fixed_delays() {
    for readiness in [
        None,
        Some(ReadinessSpec::Tcp {
            port: 8000,
            host: None,
            timeout: None,
        }),
        Some(ReadinessSpec::Http {
            url: "http://localhost:8000".into(),
            status_code: 200,
            timeout: None,
        }),
        Some(ReadinessSpec::Log {
            pattern: "ready".into(),
            timeout: None,
        }),
    ] {
        let mut first = service("first", 2, 1);
        first.readiness = readiness;
        let mut second = service("second", 2, 1);
        edge(&mut second, "first", DependencyCondition::ServiceHealthy);
        assert!(findings(&analyze(&runtime(vec![first, second]), None), "HPC013").is_empty());
    }
}

#[test]
fn limitations_are_deterministic_compact_and_deduplicated() {
    let mut plan = runtime(
        (0..20)
            .map(|index| service(&format!("service{index}"), 1, 1))
            .collect(),
    );
    plan.slurm = SlurmConfig::default();
    for service in &mut plan.ordered_services {
        service.slurm = ServiceSlurmConfig::default();
    }
    let result = analyze(&plan, None);
    assert!(resource_findings(&result).is_empty());
    assert!(result.limitations.len() <= 3, "{result:?}");
    assert_eq!(result.limitations, analyze(&plan, None).limitations);
    assert_eq!(
        result.limitation_details,
        analyze(&plan, None).limitation_details
    );
    assert_eq!(
        result
            .limitation_details
            .iter()
            .collect::<BTreeSet<_>>()
            .len(),
        result.limitation_details.len()
    );
}

#[test]
fn unknown_details_identify_the_rule_service_and_missing_field() {
    let mut missing_cpu = service("missing_cpu", 2, 1);
    missing_cpu.slurm.cpus_per_task = None;
    missing_cpu.placement.ntasks = Some(2);
    let mut inherited_tasks = service("inherited_tasks", 2, 1);
    inherited_tasks.placement.ntasks = None;
    let result = analyze(&runtime(vec![missing_cpu, inherited_tasks]), None);
    let missing = result
        .limitation_details
        .iter()
        .find(|detail| detail.code == "missing_cpu_request")
        .expect("missing CPU request");
    assert_eq!(missing.rule, "HPC010");
    assert_eq!(missing.service.as_deref(), Some("missing_cpu"));
    assert_eq!(missing.field, "services.missing_cpu.slurm.cpus_per_task");
    assert_eq!(missing.scope, LimitationScope::TotalAndPerNode);
    assert!(missing.recommendation.contains("not zero"));
    let inherited = result
        .limitation_details
        .iter()
        .find(|detail| detail.code == "inherited_task_count")
        .expect("inherited task count");
    assert_eq!(inherited.service.as_deref(), Some("inherited_tasks"));
    assert_eq!(inherited.field, "services.inherited_tasks.slurm.ntasks");
    assert_eq!(inherited.scope, LimitationScope::Total);
    assert!(findings(&result, "HPC010").is_empty());
}

#[test]
fn per_node_unknowns_do_not_describe_known_totals_as_unknown() {
    let mut plan = runtime(vec![service("worker", 2, 1)]);
    plan.slurm.nodes = Some(2);
    plan.slurm.ntasks = Some(3);
    plan.slurm.ntasks_per_node = Some(2);
    let result = analyze(&plan, None);
    let allocation_cpu = result
        .limitation_details
        .iter()
        .filter(|detail| detail.rule == "HPC010" && detail.service.is_none())
        .collect::<Vec<_>>();
    assert_eq!(allocation_cpu.len(), 1);
    assert_eq!(allocation_cpu[0].code, "unresolved_node_distribution");
    assert_eq!(allocation_cpu[0].scope, LimitationScope::PerNode);
    assert_eq!(allocation_cpu[0].field, "slurm.ntasks_per_node");
}

#[test]
fn openmp_unknowns_use_the_effective_field_and_do_not_warn() {
    let mut worker = service("worker", 2, 1);
    worker
        .environment
        .push(("OMP_NUM_THREADS".into(), "8".into()));
    let mut plan = runtime(vec![worker]);
    plan.slurm
        .software_env
        .env
        .insert("OMP_NUM_THREADS".into(), "4,2".into());
    let result = analyze(&plan, None);
    let detail = result
        .limitation_details
        .iter()
        .find(|detail| detail.rule == "HPC012")
        .expect("unresolved nested thread count");
    assert_eq!(detail.code, "non_scalar_openmp_threads");
    assert_eq!(detail.field, "slurm.env.OMP_NUM_THREADS");
    assert_eq!(detail.service.as_deref(), Some("worker"));
    assert_eq!(detail.scope, LimitationScope::InjectedThreads);
    assert!(findings(&result, "HPC012").is_empty());

    plan.slurm.software_env.env.clear();
    plan.ordered_services[0].slurm.cpus_per_task = None;
    let result = analyze(&plan, None);
    assert!(
        result
            .limitation_details
            .iter()
            .any(|detail| detail.rule == "HPC012" && detail.code == "missing_cpu_request")
    );
    assert!(findings(&result, "HPC012").is_empty());
}

#[test]
fn unsupported_requests_point_to_the_declared_gpu_fields() {
    let mut worker = service("worker", 2, 1);
    worker.slurm.gpus = None;
    worker.slurm.gpus_per_node = Some(1);
    worker.slurm.gpus_per_task = Some(1);
    worker.slurm.cpus_per_task = None;
    worker.slurm.cpus_per_gpu = Some(2);
    worker
        .environment
        .push(("OMP_NUM_THREADS".into(), "8".into()));
    let result = analyze(&runtime(vec![worker]), None);
    assert!(result.limitation_details.iter().any(|detail| {
        detail.code == "mixed_gpu_requests" && detail.field == "services.worker.slurm.gpus_per_node"
    }));
    assert!(result.limitation_details.iter().any(|detail| {
        detail.rule == "HPC012"
            && detail.code == "unresolved_openmp_launch"
            && detail.field == "services.worker.slurm.cpus_per_gpu"
    }));
    assert!(
        !result
            .limitation_details
            .iter()
            .any(|detail| detail.code == "missing_cpu_request")
    );
}

#[test]
fn equivalent_single_node_and_total_conflicts_are_reported_once() {
    let result = analyze(
        &runtime(vec![service("first", 3, 2), service("second", 3, 2)]),
        None,
    );
    for code in ["HPC010", "HPC011"] {
        let warnings = findings(&result, code);
        assert_eq!(warnings.len(), 1, "{result:?}");
        assert!(warnings[0].message.contains("allocation node index 0"));
    }
}

#[test]
fn unchanged_node_conflict_is_not_repeated_after_an_unrelated_launch() {
    let mut first = service("first", 3, 1);
    let mut second = service("second", 3, 1);
    let mut unrelated = service("unrelated", 1, 1);
    place(&mut first, &[0], 1);
    place(&mut second, &[0], 1);
    place(&mut unrelated, &[1], 1);
    let mut plan = runtime(vec![first, second, unrelated]);
    plan.slurm.nodes = Some(2);
    plan.slurm.ntasks = Some(4);
    plan.slurm.ntasks_per_node = Some(2);
    plan.slurm.gpus = Some(4);
    let result = analyze(&plan, None);
    let cpu = findings(&result, "HPC010");
    assert_eq!(cpu.len(), 1, "{result:?}");
    assert!(cpu[0].message.contains("launch of 'second'"));
}

#[test]
fn equal_conflicts_keep_every_disconnected_node_scope_in_one_finding() {
    let mut first = service("first", 3, 1);
    place(&mut first, &[0, 2], 2);
    first.placement.ntasks_per_node = Some(1);
    let mut plan = runtime(vec![first]);
    plan.slurm.nodes = Some(3);
    plan.slurm.ntasks = Some(3);
    plan.slurm.ntasks_per_node = Some(1);
    let result = analyze(&plan, None);
    let cpu = findings(&result, "HPC010");
    assert_eq!(cpu.len(), 1, "{result:?}");
    assert!(cpu[0].message.contains("allocation node index 0"));
    assert!(cpu[0].message.contains("allocation node index 2"));
    assert!(!cpu[0].message.contains("allocation node index 1"));
}

#[test]
fn host_mpi_openmp_override_is_attributed_to_its_winning_source_field() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("compose.yaml");
    let yaml = r#"
runtime:
  backend: host
slurm:
  nodes: 1
  ntasks: 1
  cpus_per_task: 2
services:
  worker:
    command: ["true"]
    environment:
      OMP_NUM_THREADS: "2"
    slurm:
      cpus_per_task: 2
      mpi:
        type: pmix
        host_mpi:
          env:
            OMP_NUM_THREADS: "8"
"#;
    std::fs::write(&path, yaml).unwrap();
    let spec = crate::spec::ComposeSpec::load_with_interpolation_vars_from_str(
        &path,
        yaml,
        &Default::default(),
    )
    .unwrap();
    let plan = crate::planner::build_plan(&path, spec).unwrap();
    let mut runtime = crate::runtime_plan::build_runtime_plan(&plan);
    let result = analyze(&runtime, None);
    let omp = findings(&result, "HPC012");
    assert_eq!(omp.len(), 1, "{result:?}");
    assert_eq!(
        omp[0].field.as_deref(),
        Some("services.worker.slurm.mpi.host_mpi.env.OMP_NUM_THREADS")
    );
    assert!(
        omp[0]
            .message
            .contains("OMP_NUM_THREADS=8 from service slurm.mpi.host_mpi.env")
    );
    runtime
        .slurm
        .software_env
        .env
        .insert("OMP_NUM_THREADS".into(), "4".into());
    let result = analyze(&runtime, None);
    assert_eq!(
        findings(&result, "HPC012")[0].field.as_deref(),
        Some("slurm.env.OMP_NUM_THREADS")
    );
}

#[test]
fn hpc008_flags_only_inconsistent_task_geometry() {
    let mut findings = Vec::new();
    // Consistent: 2 * 4 == 8 -> no finding.
    check_task_geometry(Some(2), Some(8), Some(4), None, "slurm", &mut findings);
    assert!(findings.is_empty());
    // Any field missing -> no finding.
    check_task_geometry(Some(2), None, Some(4), None, "slurm", &mut findings);
    assert!(findings.is_empty());
    // Partial layouts are valid: per-node tasks are a maximum.
    check_task_geometry(Some(2), Some(4), Some(4), None, "slurm", &mut findings);
    assert!(findings.is_empty());
    // The requested total exceeds that maximum.
    check_task_geometry(Some(2), Some(9), Some(4), None, "slurm", &mut findings);
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0].code, "HPC008");
    assert_eq!(findings[0].level, crate::findings::LintLevel::Warning);
}

#[test]
fn conflict_scope_formats_allocation_single_node_and_node_range_cleanly() {
    assert_eq!(
        ConflictScope::Allocation.describe(),
        "across the allocation"
    );
    assert_eq!(
        ConflictScope::Allocation.limitation_scope(),
        LimitationScope::Total
    );
    assert_eq!(
        ConflictScope::SingleNode(0).describe(),
        "on allocation node index 0"
    );
    assert_eq!(
        ConflictScope::SingleNode(3).limitation_scope(),
        LimitationScope::PerNode
    );
    assert_eq!(
        ConflictScope::NodeRange { start: 1, end: 4 }.describe(),
        "on each allocation node index 1-4"
    );
    assert!(ConflictScope::Allocation < ConflictScope::SingleNode(0));
    assert!(ConflictScope::SingleNode(2) < ConflictScope::SingleNode(10));
    assert!(ConflictScope::SingleNode(10) < ConflictScope::NodeRange { start: 0, end: 1 });
}
