//! Deterministic multi-service, multi-cluster `--demo` snapshot builder for
//! visual and renderer verification without live cluster access.

use crate::shell::resolved_fix_command;

use super::transitions::transition_summary;
use super::{
    AlertTransition, BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot,
    PatternFindingBrief, PostMortemEventRow, PostMortemSnapshot, ProjectPollState,
    ProjectStatusSnapshot, SNAPSHOT_SCHEMA_VERSION, ServiceBrief, SessionTransition,
    SessionTransitionKind, TELEMETRY_STALE_AFTER_SECONDS, TelemetryBrief, TransitionKind,
    VisualAttention, failure_headline, job_actions, populate_presentation_fields, reduce_fleet,
    reduce_monitoring_state,
};

struct DemoServiceSpec<'a> {
    name: &'a str,
    status: &'a str,
    ready: bool,
    readiness_label: Option<&'a str>,
    node: &'a str,
    depends_on: &'a [&'a str],
    exit_code: Option<i32>,
    completes_job: bool,
}

fn demo_service(spec: DemoServiceSpec<'_>) -> ServiceBrief {
    ServiceBrief {
        name: spec.name.to_string(),
        status: spec.status.to_string(),
        ready: spec.ready,
        readiness_label: spec.readiness_label.map(str::to_string),
        node: Some(spec.node.to_string()),
        depends_on: spec.depends_on.iter().map(|d| (*d).to_string()).collect(),
        restarts: 0,
        exit_code: spec.exit_code,
        completes_job: spec.completes_job,
        gpu_util_pct: None,
        gpu_count: None,
        waiting_on: Vec::new(),
    }
}

fn observed_samples(samples: &[u8]) -> Vec<Option<u8>> {
    samples.iter().copied().map(Some).collect()
}

/// `service` with the GPU utilization and GPU count attributed to it.
fn with_gpu_share(service: ServiceBrief, gpu_util_pct: f64, gpu_count: u32) -> ServiceBrief {
    ServiceBrief {
        gpu_util_pct: Some(gpu_util_pct),
        gpu_count: Some(gpu_count),
        ..service
    }
}

fn demo_finding(
    id: &str,
    severity: &str,
    title: &str,
    short_summary: &str,
    summary: &str,
) -> PatternFindingBrief {
    PatternFindingBrief {
        id: id.to_string(),
        severity: severity.to_string(),
        title: title.to_string(),
        short_summary: short_summary.to_string(),
        summary: summary.to_string(),
    }
}

fn demo_event(
    seq: u64,
    ts_unix: u64,
    service: &str,
    exit_code: Option<i32>,
    stop_reason: Option<&str>,
    node: Option<&str>,
    collateral: bool,
) -> PostMortemEventRow {
    PostMortemEventRow {
        seq,
        ts_unix,
        service: service.to_string(),
        exit_code,
        stop_reason: stop_reason.map(str::to_string),
        node: node.map(str::to_string),
        collateral,
    }
}

/// Deterministic multi-service, multi-cluster `--demo` snapshot for visual and
/// renderer verification without live cluster access. Failure evidence is
/// factual Slurm/cgroup output, never invented tuning advice.
#[must_use]
pub fn demo_snapshot(now_unix: u64) -> BarSnapshot {
    let haicore_remote = Some("researcher@haicore.example".to_string());
    let failed = JobCardSnapshot {
        job_id: "4242137".to_string(),
        display_name: "vllm-qwen25-72b-tp4".to_string(),
        project_alias: "vllm-eval".to_string(),
        project_root: "/workspace/vllm-eval".to_string(),
        rerun_file: None,
        profile: Some("haicore".to_string()),
        remote: haicore_remote.clone(),
        scheduler_state: "OUT_OF_MEMORY".to_string(),
        terminal: true,
        attention: VisualAttention::ActionRequired,
        freshness: Freshness::Live,
        headline: "vllm-server failed · exit 137 (SIGKILL) on node-01".to_string(),
        reasons: vec!["vllm-server exit 137 on node-01".to_string()],
        reason_kinds: vec!["service_failed".to_string()],
        observed_at_unix: Some(now_unix),
        active_phase: None,
        wall_elapsed_seconds: Some(372),
        wall_limit_seconds: Some(14_400),
        gpu_util_pct: None,
        observed_nodes: 2,
        expected_nodes: 2,
        supports_allocation_conclusions: true,
        array_summary: None,
        post_mortem: Some(PostMortemSnapshot {
            outcome: "OUT_OF_MEMORY · exit 137 (SIGKILL)".to_string(),
            exit_code: Some(137),
            likely_cause: Some(
                "MaxRSS 498/500 GiB · slurmstepd: Detected 1 oom-kill event in StepId=4242137.0"
                    .to_string(),
            ),
            fix: Some("hpc-compose stats --job-id 4242137 --accounting".to_string()),
            phase_at_failure: Some("load_weights · 6m 12s in".to_string()),
            verify_verdict: Some("consistent · 0 errors · 1 warning".to_string()),
            timeline: vec![
                demo_event(
                    17,
                    now_unix.saturating_sub(75),
                    "vllm-server",
                    Some(137),
                    None,
                    Some("node-01"),
                    false,
                ),
                demo_event(
                    18,
                    now_unix.saturating_sub(74),
                    "lm-eval-client",
                    Some(143),
                    Some("cleanup"),
                    Some("node-02"),
                    true,
                ),
                demo_event(
                    19,
                    now_unix.saturating_sub(72),
                    "slurm",
                    None,
                    Some("OUT_OF_MEMORY"),
                    None,
                    false,
                ),
            ],
            event_chain: Vec::new(),
            ..Default::default()
        }),
        seen: false,
        snoozed_until_unix: None,
        telemetry: None,
        services: vec![
            demo_service(DemoServiceSpec {
                name: "redis-cache",
                status: "ready",
                ready: true,
                readiness_label: Some("tcp:6379"),
                node: "node-01",
                depends_on: &[],
                exit_code: None,
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "vllm-server",
                status: "failed",
                ready: false,
                readiness_label: Some("http:8000"),
                node: "node-01",
                depends_on: &["redis-cache"],
                exit_code: Some(137),
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "lm-eval-client",
                status: "stopped",
                ready: false,
                readiness_label: None,
                node: "node-02",
                depends_on: &["vllm-server"],
                exit_code: Some(143),
                completes_job: true,
            }),
        ],
        ..Default::default()
    };
    let running = JobCardSnapshot {
        job_id: "4242155".to_string(),
        display_name: "llama3-70b-finetune-2n".to_string(),
        project_alias: "finetune".to_string(),
        project_root: "/workspace/finetune".to_string(),
        rerun_file: None,
        profile: Some("haicore".to_string()),
        remote: haicore_remote.clone(),
        scheduler_state: "RUNNING".to_string(),
        terminal: false,
        attention: VisualAttention::Healthy,
        freshness: Freshness::Live,
        headline: "all 3 services healthy".to_string(),
        reasons: Vec::new(),
        reason_kinds: Vec::new(),
        observed_at_unix: Some(now_unix),
        active_phase: Some("train".to_string()),
        wall_elapsed_seconds: Some(5_520),
        wall_limit_seconds: Some(14_400),
        gpu_util_pct: Some(92.0),
        observed_nodes: 2,
        expected_nodes: 2,
        supports_allocation_conclusions: true,
        array_summary: None,
        post_mortem: None,
        seen: false,
        snoozed_until_unix: None,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(92.0),
            vram_used_gib: Some(68.4),
            vram_total_gib: Some(80.0),
            power_w: Some(1_140.0),
            power_limit_w: Some(1_400.0),
            cpu_util_pct: Some(48.0),
            // Training that dips about every six minutes (twelve 30 s slots)
            // while the data loader refills.
            gpu_util_history: [
                94, 95, 93, 95, 94, 71, 45, 63, 93, 95, 94, 95, 93, 94, 95, 94, 93, 70, 46, 64, 94,
                95, 93, 95, 94, 95, 94, 93, 94, 92,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(4),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            cpu_util_history: [
                47, 48, 46, 49, 48, 61, 72, 66, 49, 47, 48, 46, 48, 49, 47, 48, 46, 60, 71, 65, 48,
                47, 49, 48, 46, 48, 47, 49, 48, 48,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            pattern_findings: vec![
                demo_finding(
                    "periodic_dips",
                    "warn",
                    "Periodic GPU utilization dips",
                    "dips to 45% about every 6m",
                    "GPU utilization swings between 45% and 95% about every 6m, a sawtooth \
                     typical of data-loader or I/O starvation.",
                ),
                demo_finding(
                    "gpu_imbalance",
                    "info",
                    "Uneven GPU utilization",
                    "node-02 GPU 1 runs 30 pp below median",
                    "node-02 GPU 1 averages 68% while the median GPU of the job runs at 98%.",
                ),
            ],
            pattern_window_seconds: Some(900),
            ..Default::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "weight-stage",
                status: "exited",
                ready: true,
                readiness_label: None,
                node: "node-01",
                depends_on: &[],
                exit_code: Some(0),
                completes_job: false,
            }),
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "trainer-head",
                    status: "ready",
                    ready: true,
                    readiness_label: Some("tcp:29500"),
                    node: "node-01",
                    depends_on: &["weight-stage"],
                    exit_code: None,
                    completes_job: true,
                }),
                98.0,
                2,
            ),
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "trainer-worker",
                    status: "running",
                    ready: true,
                    readiness_label: None,
                    node: "node-02",
                    depends_on: &["trainer-head"],
                    exit_code: None,
                    completes_job: false,
                }),
                86.0,
                2,
            ),
        ],
        ..Default::default()
    };
    let degraded = JobCardSnapshot {
        job_id: "4242140".to_string(),
        display_name: "triton-resnet50-2node".to_string(),
        project_alias: "triton-bench".to_string(),
        project_root: "/workspace/triton-bench".to_string(),
        rerun_file: None,
        profile: Some("haicore".to_string()),
        remote: haicore_remote,
        scheduler_state: "RUNNING".to_string(),
        terminal: false,
        attention: VisualAttention::Degraded,
        freshness: Freshness::Live,
        // As in the live feed, the headline is the most important reason.
        headline: "1 of 2 nodes reporting telemetry".to_string(),
        reasons: vec![
            "1 of 2 nodes reporting telemetry".to_string(),
            "phase 'benchmark' over its 30m warning threshold (41m)".to_string(),
        ],
        reason_kinds: vec!["coverage_degraded".to_string(), "phase_overrun".to_string()],
        observed_at_unix: Some(now_unix),
        active_phase: Some("benchmark".to_string()),
        wall_elapsed_seconds: Some(2_700),
        wall_limit_seconds: Some(7_200),
        gpu_util_pct: Some(64.0),
        observed_nodes: 1,
        expected_nodes: 2,
        supports_allocation_conclusions: false,
        array_summary: None,
        post_mortem: None,
        seen: false,
        snoozed_until_unix: None,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(64.0),
            vram_used_gib: Some(9.6),
            vram_total_gib: Some(80.0),
            power_w: Some(432.0),
            power_limit_w: Some(1_400.0),
            cpu_util_pct: Some(22.0),
            // Three telemetry gaps in 15 minutes of 30 s slots.
            gpu_util_history: [
                observed_samples(&[61, 63, 66, 64, 65]),
                vec![None, None],
                observed_samples(&[58, 62, 64, 66, 65, 63]),
                vec![None],
                observed_samples(&[64, 66, 65, 64, 63, 65, 64, 62]),
                vec![None],
                observed_samples(&[63, 65, 64, 66, 65, 63, 64]),
            ]
            .concat(),
            telemetry_uptime_pct: Some(84.0),
            gpu_count: Some(1),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            cpu_util_history: Vec::new(),
            // No finding: `hpc-compose` sends none for telemetry gaps that
            // the job's degraded reason already states.
            pattern_findings: Vec::new(),
            pattern_window_seconds: Some(900),
            ..Default::default()
        }),
        services: vec![
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "triton-server",
                    status: "ready",
                    ready: true,
                    readiness_label: Some("http:8000"),
                    node: "node-01",
                    depends_on: &[],
                    exit_code: None,
                    completes_job: false,
                }),
                64.0,
                1,
            ),
            demo_service(DemoServiceSpec {
                name: "bench-driver",
                status: "running",
                ready: true,
                readiness_label: None,
                node: "node-02",
                depends_on: &["triton-server"],
                exit_code: None,
                completes_job: true,
            }),
        ],
        ..Default::default()
    };
    let completed = JobCardSnapshot {
        job_id: "4242120".to_string(),
        display_name: "dataset-tokenize-shard".to_string(),
        project_alias: "data-prep".to_string(),
        project_root: "/workspace/data-prep".to_string(),
        rerun_file: None,
        profile: Some("devcluster".to_string()),
        remote: Some("researcher@devcluster.local".to_string()),
        scheduler_state: "COMPLETED".to_string(),
        terminal: true,
        attention: VisualAttention::Completed,
        freshness: Freshness::Live,
        headline: "completed cleanly · tokenizer exit 0".to_string(),
        reasons: Vec::new(),
        reason_kinds: Vec::new(),
        observed_at_unix: Some(now_unix),
        active_phase: None,
        wall_elapsed_seconds: Some(1_104),
        wall_limit_seconds: Some(3_600),
        gpu_util_pct: None,
        observed_nodes: 1,
        expected_nodes: 1,
        supports_allocation_conclusions: true,
        array_summary: None,
        post_mortem: None,
        seen: false,
        snoozed_until_unix: None,
        telemetry: None,
        services: vec![demo_service(DemoServiceSpec {
            name: "tokenizer",
            status: "exited",
            ready: true,
            readiness_label: None,
            node: "node-01",
            depends_on: &[],
            exit_code: Some(0),
            completes_job: true,
        })],
        ..Default::default()
    };
    // A service crashed while the job keeps running: action is needed, but
    // the job is not finished.
    let live_failure = JobCardSnapshot {
        job_id: "4242161".to_string(),
        display_name: "rag-serve-bge-qdrant".to_string(),
        project_alias: "rag-serve".to_string(),
        project_root: "/workspace/rag-serve".to_string(),
        rerun_file: None,
        attention: VisualAttention::ActionRequired,
        headline: "service 'embedder' failed".to_string(),
        reasons: vec!["service 'embedder' failed".to_string()],
        reason_kinds: vec!["service_failed".to_string()],
        active_phase: Some("serve".to_string()),
        wall_elapsed_seconds: Some(4_380),
        wall_limit_seconds: Some(21_600),
        gpu_util_pct: Some(31.0),
        post_mortem: Some(PostMortemSnapshot {
            outcome: "service failed · job still running".to_string(),
            exit_code: Some(139),
            likely_cause: Some("exit_code=139".to_string()),
            fix: Some("hpc-compose debug --job-id 4242161".to_string()),
            phase_at_failure: None,
            verify_verdict: None,
            timeline: vec![demo_event(
                9,
                now_unix.saturating_sub(240),
                "embedder",
                Some(139),
                None,
                Some("node-02"),
                false,
            )],
            event_chain: Vec::new(),
            ..Default::default()
        }),
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(31.0),
            vram_used_gib: Some(22.6),
            vram_total_gib: Some(80.0),
            power_w: Some(388.0),
            power_limit_w: Some(1_400.0),
            cpu_util_pct: Some(17.0),
            // Load drops when the embedder dies. Reported by an hpc-compose
            // that sends neither GPU counts, a history interval, nor findings.
            gpu_util_history: [
                72, 74, 71, 75, 73, 76, 74, 72, 75, 73, 74, 76, 75, 73, 71, 48, 33, 31, 30, 32, 31,
                30, 31, 31,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            ..TelemetryBrief::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "qdrant",
                status: "ready",
                ready: true,
                readiness_label: Some("http:6333"),
                node: "node-01",
                depends_on: &[],
                exit_code: None,
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "embedder",
                status: "failed",
                ready: false,
                readiness_label: Some("http:8080"),
                node: "node-02",
                depends_on: &["qdrant"],
                exit_code: Some(139),
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "api-gateway",
                status: "ready",
                ready: true,
                readiness_label: Some("http:8000"),
                node: "node-01",
                depends_on: &["qdrant", "embedder"],
                exit_code: None,
                completes_job: true,
            }),
        ],
        ..running.clone()
    };
    // More than 90 % of the walltime is used: hpc-compose asks for action
    // although nothing has failed. The numbers are the widest the card shows.
    let walltime_imminent = JobCardSnapshot {
        job_id: "4242149".to_string(),
        display_name: "esm2-650m-embed-uniref50".to_string(),
        project_alias: "protein-embed".to_string(),
        project_root: "/workspace/protein-embed".to_string(),
        rerun_file: None,
        attention: VisualAttention::ActionRequired,
        headline: "walltime 93% elapsed (17m remaining)".to_string(),
        reasons: vec!["walltime 93% elapsed (17m remaining)".to_string()],
        reason_kinds: vec!["walltime_imminent".to_string()],
        active_phase: Some("embed".to_string()),
        wall_elapsed_seconds: Some(13_380),
        wall_limit_seconds: Some(14_400),
        gpu_util_pct: Some(100.0),
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(100.0),
            vram_used_gib: Some(78.4),
            vram_total_gib: Some(80.0),
            power_w: Some(2_560.0),
            power_limit_w: Some(2_800.0),
            cpu_util_pct: Some(61.0),
            gpu_util_history: [
                99, 100, 100, 99, 100, 100, 100, 98, 100, 100, 99, 100, 100, 100, 100, 99, 100,
                100, 100, 100, 99, 100, 100, 100, 100, 99, 100, 100, 100, 100,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(8),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            pattern_window_seconds: Some(900),
            ..TelemetryBrief::default()
        }),
        services: vec![
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "embed-worker",
                    status: "running",
                    ready: true,
                    readiness_label: None,
                    node: "node-01",
                    depends_on: &[],
                    exit_code: None,
                    completes_job: true,
                }),
                100.0,
                8,
            ),
            demo_service(DemoServiceSpec {
                name: "shard-writer",
                status: "running",
                ready: true,
                readiness_label: None,
                node: "node-02",
                depends_on: &["embed-worker"],
                exit_code: None,
                completes_job: false,
            }),
        ],
        ..running.clone()
    };
    // No GPU in the allocation: utilisation, memory, and power are unknown.
    let cpu_only = JobCardSnapshot {
        job_id: "4242158".to_string(),
        display_name: "bwa-mem2-align-batch07".to_string(),
        project_alias: "genomics-align".to_string(),
        project_root: "/workspace/genomics-align".to_string(),
        rerun_file: None,
        profile: Some("devcluster".to_string()),
        remote: Some("researcher@devcluster.local".to_string()),
        headline: "all 2 services healthy".to_string(),
        active_phase: Some("align".to_string()),
        wall_elapsed_seconds: Some(1_920),
        wall_limit_seconds: Some(10_800),
        gpu_util_pct: None,
        observed_nodes: 1,
        expected_nodes: 1,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: None,
            vram_used_gib: None,
            vram_total_gib: None,
            power_w: None,
            power_limit_w: None,
            cpu_util_pct: Some(87.0),
            telemetry_uptime_pct: Some(100.0),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            cpu_util_history: [
                84, 86, 88, 87, 85, 89, 90, 88, 86, 87, 91, 89, 88, 86, 85, 87, 88, 90, 89, 87, 86,
                88, 89, 87, 85, 86, 88, 89, 88, 87,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            ..TelemetryBrief::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "reference-index",
                status: "exited",
                ready: true,
                readiness_label: None,
                node: "node-01",
                depends_on: &[],
                exit_code: Some(0),
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "aligner",
                status: "running",
                ready: true,
                readiness_label: None,
                node: "node-01",
                depends_on: &["reference-index"],
                exit_code: None,
                completes_job: true,
            }),
        ],
        ..running.clone()
    };
    // Two jobs on the cluster that needs a sign-in: carried forward from the
    // last poll that reached it, so they are last-known, not observed.
    let horeka_remote = Some("researcher@horeka.example".to_string());
    let last_seen_on_horeka = now_unix.saturating_sub(2_520);
    let carried_healthy = JobCardSnapshot {
        job_id: "3187204".to_string(),
        display_name: "mistral-7b-lora-sweep-r16".to_string(),
        project_alias: "lora-sweep".to_string(),
        project_root: "/workspace/lora-sweep".to_string(),
        rerun_file: None,
        profile: Some("horeka".to_string()),
        remote: horeka_remote.clone(),
        freshness: Freshness::AuthRequired,
        headline: "all 2 services healthy".to_string(),
        observed_at_unix: Some(last_seen_on_horeka),
        active_phase: Some("train".to_string()),
        wall_elapsed_seconds: Some(9_240),
        wall_limit_seconds: Some(43_200),
        gpu_util_pct: Some(88.0),
        observed_nodes: 1,
        expected_nodes: 1,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(88.0),
            vram_used_gib: Some(31.2),
            vram_total_gib: Some(40.0),
            power_w: Some(612.0),
            power_limit_w: Some(700.0),
            cpu_util_pct: Some(35.0),
            gpu_util_history: [
                84, 86, 88, 87, 89, 88, 86, 88, 90, 88, 87, 89, 88, 86, 87, 88, 89, 88, 87, 88, 89,
                88, 87, 88, 86, 88, 89, 87, 88, 88,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(2),
            history_interval_seconds: Some(30),
            history_end_unix: Some(last_seen_on_horeka),
            // Kept from the last poll that reached the cluster.
            pattern_findings: vec![demo_finding(
                "vram_growth",
                "warn",
                "Growing GPU memory",
                "GPU memory +96 MiB/min",
                "GPU memory in use grew by about 96 MiB per minute over the last 15m \
                 (29.8 to 31.2 GiB) without levelling off.",
            )],
            pattern_window_seconds: Some(900),
            ..TelemetryBrief::default()
        }),
        services: vec![
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "adapter-trainer",
                    status: "running",
                    ready: true,
                    readiness_label: None,
                    node: "hkn0712",
                    depends_on: &[],
                    exit_code: None,
                    completes_job: true,
                }),
                88.0,
                2,
            ),
            demo_service(DemoServiceSpec {
                name: "eval-sidecar",
                status: "ready",
                ready: true,
                readiness_label: Some("http:9000"),
                node: "hkn0712",
                depends_on: &["adapter-trainer"],
                exit_code: None,
                completes_job: false,
            }),
        ],
        ..running.clone()
    };
    let carried_starting = JobCardSnapshot {
        job_id: "3187219".to_string(),
        display_name: "whisper-large-v3-batch".to_string(),
        project_alias: "asr-batch".to_string(),
        project_root: "/workspace/asr-batch".to_string(),
        rerun_file: None,
        profile: Some("horeka".to_string()),
        remote: horeka_remote,
        attention: VisualAttention::Progressing,
        freshness: Freshness::AuthRequired,
        headline: "1 of 3 services ready".to_string(),
        observed_at_unix: Some(last_seen_on_horeka),
        active_phase: Some("warmup".to_string()),
        wall_elapsed_seconds: Some(180),
        wall_limit_seconds: Some(7_200),
        gpu_util_pct: Some(4.0),
        observed_nodes: 1,
        expected_nodes: 1,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(4.0),
            vram_used_gib: Some(3.1),
            vram_total_gib: Some(40.0),
            power_w: Some(96.0),
            power_limit_w: Some(700.0),
            cpu_util_pct: Some(12.0),
            // Three minutes old: six 30 s slots.
            gpu_util_history: [0, 0, 1, 3, 4, 4].into_iter().map(Some).collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(1),
            history_interval_seconds: Some(30),
            history_end_unix: Some(last_seen_on_horeka),
            pattern_findings: vec![demo_finding(
                "startup_idle",
                "info",
                "Slow GPU start",
                "GPUs idle for the first 2m 30s",
                "GPU utilization stayed below 5% for the first 2m 30s of the run while its \
                 services were starting.",
            )],
            pattern_window_seconds: Some(180),
            ..TelemetryBrief::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "model-cache",
                status: "exited",
                ready: true,
                readiness_label: None,
                node: "hkn0518",
                depends_on: &[],
                exit_code: Some(0),
                completes_job: false,
            }),
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "asr-server",
                    status: "starting",
                    ready: false,
                    readiness_label: Some("http:8000"),
                    node: "hkn0518",
                    depends_on: &["model-cache"],
                    exit_code: None,
                    completes_job: false,
                }),
                4.0,
                1,
            ),
            // Not started: it waits for `asr-server` to report healthy.
            ServiceBrief {
                waiting_on: vec!["asr-server".to_string()],
                ..demo_service(DemoServiceSpec {
                    name: "batch-client",
                    status: "unknown",
                    ready: false,
                    readiness_label: None,
                    node: "hkn0518",
                    depends_on: &["asr-server"],
                    exit_code: None,
                    completes_job: true,
                })
            },
        ],
        ..running.clone()
    };
    // Newest first, as `retain_transitions` returns them.
    let transitions = vec![
        AlertTransition {
            job_id: failed.job_id.clone(),
            display_name: failed.display_name.clone(),
            profile: failed.profile.clone(),
            remote: failed.remote.clone(),
            kind: TransitionKind::Failed,
            summary: failure_headline(&failed),
            at_unix: now_unix.saturating_sub(60),
            urgent: true,
        },
        // The fine-tune was degraded for a while and is back to normal.
        AlertTransition {
            job_id: running.job_id.clone(),
            display_name: running.display_name.clone(),
            profile: running.profile.clone(),
            remote: running.remote.clone(),
            kind: TransitionKind::Recovered,
            summary: transition_summary(TransitionKind::Recovered, &running),
            at_unix: now_unix.saturating_sub(150),
            urgent: false,
        },
        AlertTransition {
            job_id: live_failure.job_id.clone(),
            display_name: live_failure.display_name.clone(),
            profile: live_failure.profile.clone(),
            remote: live_failure.remote.clone(),
            kind: TransitionKind::Degraded,
            summary: transition_summary(TransitionKind::Degraded, &live_failure),
            at_unix: now_unix.saturating_sub(240),
            urgent: true,
        },
    ];
    let mut jobs = vec![
        failed,
        running,
        degraded,
        completed,
        live_failure,
        walltime_imminent,
        cpu_only,
        carried_healthy,
        carried_starting,
    ];
    for job in &mut jobs {
        // Mail is configured on the haicore and horeka projects, as their
        // session rows below say.
        job.notify_email_configured = job.profile.as_deref() != Some("devcluster");
        if let Some(post_mortem) = job.post_mortem.as_mut() {
            post_mortem.fix_command = post_mortem.fix.as_deref().and_then(|fix| {
                resolved_fix_command(
                    fix,
                    &job.project_root,
                    job.profile.as_deref(),
                    job.remote.as_deref(),
                )
            });
        }
        job.actions = job_actions(job);
    }
    let sessions = vec![
        ClusterSessionSnapshot {
            profile: "haicore".to_string(),
            settings_profile: Some("haicore".to_string()),
            login_host: "researcher@haicore.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: Some(now_unix + 8040),
            deadline_basis: Some("keepalive_cap".to_string()),
            notify_email_configured: true,
            note: None,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "devcluster".to_string(),
            settings_profile: Some("devcluster".to_string()),
            login_host: "researcher@devcluster.local".to_string(),
            freshness: Freshness::Live,
            deadline_unix: Some(now_unix + 600),
            deadline_basis: Some("while_jobs_active".to_string()),
            notify_email_configured: false,
            note: None,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "horeka".to_string(),
            settings_profile: Some("horeka".to_string()),
            login_host: "researcher@horeka.example".to_string(),
            freshness: Freshness::AuthRequired,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: true,
            note: Some("Not signed in: no SSH session is open (nothing was sent)".to_string()),
            ..Default::default()
        },
    ];
    // Detected by the first poll after the last one that reached the cluster.
    let session_transitions = vec![SessionTransition {
        profile: "horeka".to_string(),
        login_host: "researcher@horeka.example".to_string(),
        kind: SessionTransitionKind::SignInRequired,
        summary: "sign-in needed · 2 jobs not updating · Slurm mail configured".to_string(),
        at_unix: last_seen_on_horeka + 30,
        affected_jobs: 2,
    }];
    let (worst_attention, fleet_freshness, counts) = reduce_fleet(&jobs, &sessions);
    // One project per job; the horeka ones wait for a sign-in.
    let projects: Vec<ProjectStatusSnapshot> = jobs
        .iter()
        .map(|job| {
            let signed_out = job.freshness == Freshness::AuthRequired;
            ProjectStatusSnapshot {
                alias: job.project_alias.clone(),
                project_root: job.project_root.clone(),
                compose_file: job.project_compose_file.clone(),
                profile: job.profile.clone(),
                remote: job.remote.clone(),
                state: if signed_out {
                    ProjectPollState::AuthRequired
                } else {
                    ProjectPollState::Live
                },
                last_success_unix: job.observed_at_unix,
                automatic_polling: true,
                duplicate_alias: false,
                note: signed_out.then(|| {
                    "Not signed in: no SSH session is open (nothing was sent)".to_string()
                }),
                watch_paths: Vec::new(),
            }
        })
        .collect();
    let monitoring_state = reduce_monitoring_state(&projects, &jobs);
    let mut snapshot = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: now_unix,
        poll_interval_seconds: 30,
        worst_attention,
        fleet_freshness,
        pet_state: None,
        counts,
        jobs,
        sessions,
        coalesced_wake_events: 0,
        snoozed_until_unix: None,
        next_deferred_release_unix: None,
        transitions,
        session_transitions,
        // Demo jobs are fabricated, so no alert about them is ever released.
        banner_alerts: Vec::new(),
        monitoring_state: Some(monitoring_state),
        projects,
        last_success_unix: Some(now_unix),
        demo: true,
        telemetry_stale_after_seconds: Some(TELEMETRY_STALE_AFTER_SECONDS),
    };
    populate_presentation_fields(&mut snapshot, now_unix);
    snapshot
}
