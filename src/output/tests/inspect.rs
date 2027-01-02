use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use super::{kv_value, runtime_service, write_compose};
use crate::context::ValueSource;
use crate::output::common::OUTPUT_SCHEMA_VERSION;
use crate::output::inspect::{
    DependencyGraphOutput, PlanInspection, build_dependency_graph, dot_escape,
    format_service_step_geometry, service_names, write_interpolation_vars, write_plan_inspect,
    write_plan_inspect_tree, write_plan_inspect_verbose,
};
use crate::planner::{
    ExecutionSpec, ImageSource, PreparedImageSpec, ServicePlacement, ServicePlacementMode,
};
use crate::runtime_plan::RuntimePlan;
use crate::spec::{
    DependencyCondition, ReadinessSpec, ServiceDependency, ServiceFailurePolicy,
    ServiceSlurmConfig, SlurmConfig,
};
use crate::term::StyleContext;

#[test]
fn service_names_collect_in_order() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            runtime_service(
                ImageSource::Remote("docker://redis:7".into()),
                PathBuf::from("/cache/a.sqsh"),
                None,
            ),
            crate::runtime_plan::RuntimeService {
                name: "worker".into(),
                ..runtime_service(
                    ImageSource::Remote("docker://python:3.11-slim".into()),
                    PathBuf::from("/cache/b.sqsh"),
                    None,
                )
            },
        ],
    };
    assert_eq!(service_names(&plan), vec!["svc/name", "worker"]);
}

#[test]
fn service_step_geometry_preserves_exact_placement_mode_labels() {
    let mut service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        PathBuf::from("/shared/cache/redis.sqsh"),
        None,
    );

    let cases = [
        (ServicePlacementMode::PrimaryNode, "primary_node"),
        (ServicePlacementMode::Partitioned, "partitioned"),
        (ServicePlacementMode::Distributed, "distributed"),
    ];
    for (mode, label) in cases {
        service.placement.mode = mode;
        assert_eq!(
            format_service_step_geometry(&service),
            format!("mode={label} nodes=1 ntasks=1 ntasks_per_node=auto")
        );
    }
}

#[test]
fn inspect_tree_preserves_indentation_for_root_descendants() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        r#"
name: demo
slurm:
  cache_dir: ./cache
services:
  root:
    image: redis:7
    command: /bin/true
  child:
    image: redis:7
    command: /bin/true
    depends_on:
      root:
        condition: service_started
  grandchild:
    image: redis:7
    command: /bin/true
    depends_on:
      child:
        condition: service_started
"#,
    );
    let plan = crate::commands::load::load_plan_from_path(&compose).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let mut out = Vec::new();
    write_plan_inspect_tree(
        &mut out,
        &StyleContext::for_test(false, true),
        &plan,
        &PlanInspection::new(&runtime_plan, &BTreeSet::new()),
    )
    .expect("tree");
    let text = String::from_utf8(out).expect("utf8");
    let lines: Vec<&str> = text.lines().collect();

    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("    └── ") && line.contains("child")),
        "{text}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("        └── ") && line.contains("grandchild")),
        "{text}"
    );

    // ASCII terminals get same-width connectors, so indentation is identical.
    let mut ascii = Vec::new();
    write_plan_inspect_tree(
        &mut ascii,
        &StyleContext::plain(),
        &plan,
        &PlanInspection::new(&runtime_plan, &BTreeSet::new()),
    )
    .expect("ascii tree");
    let ascii = String::from_utf8(ascii).expect("utf8");
    assert!(
        ascii
            .lines()
            .any(|line| line.starts_with("        \\-- ") && line.contains("grandchild")),
        "{ascii}"
    );
    assert!(ascii.is_ascii(), "{ascii}");
}

#[test]
fn dot_escape_escapes_graphviz_special_characters() {
    assert_eq!(dot_escape("plain"), "plain");
    assert_eq!(dot_escape("a\"b"), "a\\\"b");
    assert_eq!(dot_escape("a\\b"), "a\\\\b");
    assert_eq!(dot_escape("a\nb\tc\rd"), "a\\nb\\tc\\rd");
}

#[test]
fn plan_inspect_reports_the_configured_runtime_backend() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig {
            backend: crate::spec::RuntimeBackend::Apptainer,
            ..crate::spec::RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sif"),
            None,
        )],
    };
    let mut out = Vec::new();
    write_plan_inspect(
        &mut out,
        &StyleContext::plain(),
        &PlanInspection::new(&plan, &BTreeSet::new()),
        false,
    )
    .expect("inspect");
    let rendered = String::from_utf8(out).expect("utf8");
    // Defaults and paths wait for `-v`.
    assert_eq!(kv_value(&rendered, "cache dir"), None, "{rendered}");
    assert!(!rendered.contains("NTASKS"), "{rendered}");
    assert_eq!(
        kv_value(&rendered, "runtime").as_deref(),
        Some("apptainer"),
        "inspect must report the real backend:\n{rendered}"
    );
}

#[test]
fn interpolation_variables_render_as_a_table_with_human_sources() {
    let vars = BTreeMap::from([
        ("CACHE".to_string(), "/shared/cache".to_string()),
        ("TOKEN".to_string(), "<redacted>".to_string()),
    ]);
    let sources = BTreeMap::from([
        ("CACHE".to_string(), ValueSource::Compose),
        ("TOKEN".to_string(), ValueSource::Secret),
    ]);
    let mut out = Vec::new();
    write_interpolation_vars(&mut out, &StyleContext::plain(), &vars, &sources).expect("variables");
    assert_eq!(
        String::from_utf8(out).expect("utf8"),
        concat!(
            "VARIABLE  VALUE          SOURCE\n",
            "CACHE     /shared/cache  compose .env\n",
            "TOKEN     <redacted>     secret\n",
        )
    );

    let mut empty = Vec::new();
    write_interpolation_vars(
        &mut empty,
        &StyleContext::plain(),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .expect("empty variables");
    assert_eq!(
        String::from_utf8(empty).expect("utf8"),
        "the compose file references no interpolation variables\n"
    );
}

#[test]
fn inspect_time_limit_warnings_and_allocation_summary_cover_all_branches() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut db = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    db.name = "db".into();
    db.slurm.time_limit = Some("00:10:00".into());

    let mut worker = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    worker.name = "worker".into();
    worker.slurm.time_limit = Some("01:00:00".into());
    worker.depends_on = vec![ServiceDependency {
        name: "db".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];
    worker.placement.mode = ServicePlacementMode::Distributed;
    worker.placement.nodes = 2;

    let mut helper_long = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    helper_long.name = "helper_long".into();
    helper_long.slurm.time_limit = Some("02:00:00".into());

    let mut helper_short = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    helper_short.name = "helper_short".into();
    helper_short.slurm.time_limit = Some("00:05:00".into());

    let mut helper_invalid =
        runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    helper_invalid.name = "helper_invalid".into();
    helper_invalid.slurm.time_limit = Some("not-a-time".into());

    let plan = RuntimePlan {
        name: "time-warnings".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("00:30:00".into()),
            nodes: Some(2),
            ntasks: Some(4),
            gpus: Some(2),
            gpus_per_node: Some(1),
            gpus_per_task: Some(1),
            mem_per_gpu: Some("16G".into()),
            partition: Some("gpu".into()),
            account: Some("acct1".into()),
            submit_args: vec!["--cpus-per-task=1".into()],
            ..SlurmConfig::default()
        },
        ordered_services: vec![db, worker, helper_long, helper_short, helper_invalid],
    };
    let inspection = PlanInspection::new(&plan, &BTreeSet::new());
    let mut out = Vec::new();
    write_plan_inspect(&mut out, &StyleContext::plain(), &inspection, false).expect("inspect");
    let text = String::from_utf8(out).expect("utf8");
    assert!(
        text.contains(
            "service 'worker' advisory time_limit 01:00:00 exceeds allocation time 00:30:00"
        ),
        "{text}"
    );
    assert!(
        text.contains("dependency 'db' advisory time_limit 00:10:00 is shorter than dependent service 'worker' (01:00:00)"),
        "{text}"
    );
    assert!(
        text.contains("helper service 'helper_long' advisory time_limit 02:00:00 outlives distributed service 'worker' (01:00:00)"),
        "{text}"
    );
    assert!(
        text.contains("helper service 'helper_short' advisory time_limit 00:05:00 may exit before distributed service 'worker' (01:00:00)"),
        "{text}"
    );
    assert!(text.contains("2 nodes | 1 CPU | 4 tasks | 2 GPUs, 1 GPU/node, 1 GPU/task | 16G/GPU | 00:30:00 | partition: gpu | account: acct1"), "{text}");

    // Exercise unicode separator, gres suppressing total gpus, plural gpus_per_node/task,
    // ntasks_per_node fallback, submit_args `-c` (two-token) & `--mem-per-cpu` fallback.
    let mut plan2 = plan.clone();
    plan2.slurm = SlurmConfig {
        nodes: Some(1),
        ntasks: None,
        ntasks_per_node: Some(2),
        gpus: Some(1),
        gpus_per_node: Some(2),
        gpus_per_task: Some(2),
        gres: Some("gpu:a100:2".into()),
        mem: None,
        mem_per_gpu: None,
        submit_args: vec!["-c".into(), "4".into(), "--mem-per-cpu".into(), "8G".into()],
        ..SlurmConfig::default()
    };
    let summary_unicode = crate::output::inspect::format_plan_allocation_summary(
        &plan2,
        &StyleContext::for_test(false, true),
    );
    assert_eq!(
        summary_unicode,
        "1 node · 4 CPUs · 2 tasks/node · 2 GPUs/node, 2 GPUs/task, gres gpu:a100:2 · 8G/CPU · partition: cluster default"
    );

    // Single task & single GPU without gres & inline --mem-per-cpu=4G
    let mut plan3 = plan;
    plan3.slurm = SlurmConfig {
        ntasks: Some(1),
        gpus: Some(1),
        submit_args: vec!["--mem-per-cpu=4G".into()],
        ..SlurmConfig::default()
    };
    let summary_plain =
        crate::output::inspect::format_plan_allocation_summary(&plan3, &StyleContext::plain());
    assert_eq!(
        summary_plain,
        "1 node | 1 task | 1 GPU | 4G/CPU | partition: cluster default"
    );
}

#[test]
fn inspect_context_output_covers_full_and_minimal_fields_and_all_value_sources() {
    use crate::context::{ResolvedBinaries, ResolvedValue};

    let rv = |val: &str, source: ValueSource| ResolvedValue {
        value: val.to_string(),
        source,
    };
    let rvp = |val: &str, source: ValueSource| ResolvedValue {
        value: PathBuf::from(val),
        source,
    };
    let binaries = ResolvedBinaries {
        enroot: rv("enroot", ValueSource::Cli),
        apptainer: rv("apptainer", ValueSource::Profile),
        singularity: rv("singularity", ValueSource::Defaults),
        salloc: rv("salloc", ValueSource::Builtin),
        sbatch: rv("sbatch", ValueSource::Compose),
        srun: rv("srun", ValueSource::Builtin),
        scontrol: rv("scontrol", ValueSource::Builtin),
        sinfo: rv("sinfo", ValueSource::Builtin),
        squeue: rv("squeue", ValueSource::ProcessEnv),
        sacct: rv("sacct", ValueSource::Secret),
        sstat: rv("sstat", ValueSource::Builtin),
        scancel: rv("scancel", ValueSource::Builtin),
        ssh: rv("ssh", ValueSource::Builtin),
        rsync: rv("rsync", ValueSource::Builtin),
        ssh_keygen: rv("ssh-keygen", ValueSource::Builtin),
        cosign: rv("cosign", ValueSource::Builtin),
    };

    let full = crate::output::spec::ContextOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        cwd: PathBuf::from("/work"),
        settings_path: Some(PathBuf::from("/work/.hpc-compose/settings.toml")),
        settings_base_dir: Some(PathBuf::from("/work/.hpc-compose")),
        selected_profile: Some("gpu".to_string()),
        login_host: Some("alice@login".to_string()),
        remote_dir: Some("/scratch/alice".to_string()),
        ssh_opts: vec!["-J".to_string(), "bastion".to_string()],
        cluster_profile: Some(PathBuf::from("/work/cluster.toml")),
        compose_file: rvp("/work/compose.yaml", ValueSource::Cli),
        compose_files: vec![
            PathBuf::from("/work/compose.yaml"),
            PathBuf::from("/work/compose.override.yaml"),
        ],
        binaries: binaries.clone(),
        interpolation_vars: BTreeMap::from([
            ("A_CLI".into(), "1".into()),
            ("B_PROF".into(), "2".into()),
            ("C_DEF".into(), "3".into()),
            ("D_COMP".into(), "4".into()),
            ("E_BUILT".into(), "5".into()),
            ("F_ENV".into(), "6".into()),
            ("G_SEC".into(), "<redacted>".into()),
        ]),
        interpolation_var_sources: BTreeMap::from([
            ("A_CLI".into(), ValueSource::Cli),
            ("B_PROF".into(), ValueSource::Profile),
            ("C_DEF".into(), ValueSource::Defaults),
            ("D_COMP".into(), ValueSource::Compose),
            ("E_BUILT".into(), ValueSource::Builtin),
            ("F_ENV".into(), ValueSource::ProcessEnv),
            ("G_SEC".into(), ValueSource::Secret),
        ]),
        compose_load_error: Some("syntax error on line 2".into()),
        runtime_paths: crate::output::spec::ContextRuntimePaths {
            compose_dir: PathBuf::from("/work"),
            current_submit_dir: PathBuf::from("/work"),
            default_script_path: PathBuf::from("/work/compose.sbatch"),
            runtime_job_root_pattern: "/work/.hpc-compose/{job_id}".into(),
            cache_dir: Some(rvp("/scratch/cache", ValueSource::Compose)),
            enroot_temp_dir: rvp("/scratch/tmp", ValueSource::ProcessEnv),
            resume_dir: Some(rvp("/scratch/resume", ValueSource::Compose)),
            artifact_export_dir: Some(rv("/scratch/artifacts", ValueSource::Compose)),
            metadata_root: rvp("/work/.hpc-compose", ValueSource::Builtin),
            jobs_dir: rvp("/work/.hpc-compose/jobs", ValueSource::Builtin),
        },
    };
    let mut out = Vec::new();
    crate::output::inspect::write_context_output(&mut out, &StyleContext::plain(), &full)
        .expect("full context");
    let text = String::from_utf8(out).expect("utf8");
    for needle in [
        "settings base dir",
        "alice@login  (profile gpu)",
        "remote dir",
        "cluster profile",
        "compose files",
        "load error",
        "syntax error on line 2",
        "resume dir",
        "artifact export",
        "(cli)",
        "(profile)",
        "(defaults)",
        "(compose)",
        "(builtin)",
        "(env)",
        "(secret)",
    ] {
        assert!(text.contains(needle), "missing {needle:?} in:\n{text}");
    }

    // Minimal context: no settings, no profile, bare login_host, no cache_dir, empty vars
    let mut minimal = full;
    minimal.settings_path = None;
    minimal.settings_base_dir = None;
    minimal.selected_profile = None;
    minimal.login_host = Some("bare-login".into());
    minimal.remote_dir = None;
    minimal.cluster_profile = None;
    minimal.compose_files.clear();
    minimal.compose_load_error = None;
    minimal.runtime_paths.cache_dir = None;
    minimal.runtime_paths.resume_dir = None;
    minimal.runtime_paths.artifact_export_dir = None;
    minimal.interpolation_vars.clear();
    minimal.interpolation_var_sources.clear();

    let mut min_out = Vec::new();
    crate::output::inspect::write_context_output(&mut min_out, &StyleContext::plain(), &minimal)
        .expect("minimal context");
    let min_text = String::from_utf8(min_out).expect("utf8");
    assert!(min_text.contains("none (builtin defaults)"), "{min_text}");
    assert!(min_text.contains("bare-login"), "{min_text}");
    assert!(min_text.contains("unavailable"), "{min_text}");
    assert!(
        min_text.contains("Interpolation vars:\n  none\n"),
        "{min_text}"
    );

    // Also login_host: None
    minimal.login_host = None;
    let mut no_host_out = Vec::new();
    crate::output::inspect::write_context_output(
        &mut no_host_out,
        &StyleContext::plain(),
        &minimal,
    )
    .expect("no-host context");
    let no_host_text = String::from_utf8(no_host_out).expect("utf8");
    assert!(no_host_text.contains("login host"), "{no_host_text}");
}

#[test]
fn inspect_graph_tree_spaced_report_vars_and_verbose_cover_all_branches() {
    use crate::planner::{Plan, PlannedService};
    use crate::spec::SpecDuration;

    // Diagnostic report spacing is built directly into render_report_with_style.
    let mut spaced_report = crate::diagnostics::Report::default();
    spaced_report
        .items
        .push(crate::diagnostics::Item::error("x", "fix"));
    spaced_report
        .items
        .push(crate::diagnostics::Item::warn("w", "fix"));
    spaced_report
        .items
        .push(crate::diagnostics::Item::contextual("e", "fix"));
    spaced_report.items.push(crate::diagnostics::Item::ok("p"));
    spaced_report.limitations.push("l".to_string());
    let spaced = crate::output::diagnostics::render_report_with_style(
        "Preflight",
        &spaced_report,
        true,
        &StyleContext::for_test(true, false),
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mBlockers:\u{1b}[0m"),
        "{spaced:?}"
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mExpected on this node:\u{1b}[0m"),
        "{spaced:?}"
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mPassed checks:\u{1b}[0m"),
        "{spaced:?}"
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mLimitations:\u{1b}[0m"),
        "{spaced:?}"
    );

    // Dependency graph with all 4 ReadinessSpec variants + None + empty graph
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let make_planned =
        |name: &str, readiness: Option<ReadinessSpec>, deps: Vec<&str>| PlannedService {
            read_only: false,
            name: name.into(),
            image: ImageSource::Host,
            execution: ExecutionSpec::Shell("echo ok".into()),
            environment: Vec::new(),
            volumes: vec!["/a:/b".into()],
            working_dir: None,
            wrap: None,
            depends_on: deps
                .into_iter()
                .map(|d| ServiceDependency {
                    name: d.into(),
                    condition: DependencyCondition::ServiceHealthy,
                    implicit: false,
                })
                .collect(),
            readiness,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
        };
    let plan = Plan {
        name: "graph-demo".into(),
        spec_path: tmpdir.path().join("compose.yaml"),
        project_dir: tmpdir.path().to_path_buf(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            make_planned(
                "s_sleep",
                Some(ReadinessSpec::Sleep {
                    duration: SpecDuration(2),
                }),
                vec![],
            ),
            make_planned(
                "s_tcp",
                Some(ReadinessSpec::Tcp {
                    host: None,
                    port: 5432,
                    timeout: None,
                }),
                vec!["s_sleep"],
            ),
            make_planned(
                "s_log",
                Some(ReadinessSpec::Log {
                    pattern: "READY".into(),
                    timeout: Some(SpecDuration(30)),
                }),
                vec!["s_sleep"],
            ),
            make_planned(
                "s_http",
                Some(ReadinessSpec::Http {
                    url: "http://127.0.0.1:8000/health".into(),
                    status_code: 200,
                    timeout: Some(SpecDuration(15)),
                }),
                vec!["s_tcp"],
            ),
            make_planned("s_root2", None, vec![]),
        ],
    };
    let graph = build_dependency_graph(&plan);
    let mut text_buf = Vec::new();
    crate::output::inspect::write_dependency_graph_text(&mut text_buf, &graph).expect("graph text");
    let graph_text = String::from_utf8(text_buf).expect("utf8");
    for needle in [
        "readiness=sleep",
        "readiness=tcp",
        "readiness=log",
        "readiness=http",
        "readiness=none",
        "s_sleep -> s_tcp",
    ] {
        assert!(
            graph_text.contains(needle),
            "missing {needle} in:\n{graph_text}"
        );
    }
    let mut dot_buf = Vec::new();
    crate::output::inspect::write_dependency_graph_dot(&mut dot_buf, &graph).expect("graph dot");
    let dot_text = String::from_utf8(dot_buf).expect("utf8");
    assert!(
        dot_text.contains("digraph hpc_compose_dependencies"),
        "{dot_text}"
    );
    assert!(dot_text.contains("\"s_sleep\" -> \"s_tcp\""), "{dot_text}");

    // Empty graph branches
    let empty_graph = DependencyGraphOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        nodes: Vec::new(),
        edges: Vec::new(),
        roots: Vec::new(),
        leaves: Vec::new(),
    };
    let mut empty_buf = Vec::new();
    crate::output::inspect::write_dependency_graph_text(&mut empty_buf, &empty_graph)
        .expect("empty graph");
    let empty_text = String::from_utf8(empty_buf).expect("utf8");
    assert!(
        empty_text.contains("  roots: none\n  leaves: none\n"),
        "{empty_text}"
    );
    assert!(empty_text.contains("edges:\n  none\n"), "{empty_text}");

    // Tree with multiple roots, nested children, HostRuntime, LocalSqsh present/missing, and unknown
    let local_sqsh = tmpdir.path().join("present.sqsh");
    fs::write(&local_sqsh, b"sqsh").expect("write sqsh");
    let missing_sif = tmpdir.path().join("missing.sif");
    let mut rt_sleep = runtime_service(
        ImageSource::LocalSqsh(local_sqsh.clone()),
        local_sqsh.clone(),
        None,
    );
    rt_sleep.name = "s_sleep".into();
    let mut rt_tcp = runtime_service(
        ImageSource::LocalSif(missing_sif.clone()),
        missing_sif.clone(),
        None,
    );
    rt_tcp.name = "s_tcp".into();
    let mut rt_log = runtime_service(ImageSource::Host, PathBuf::new(), None);
    rt_log.name = "s_log".into();
    let mut rt_http = runtime_service(
        ImageSource::Remote("docker://python:3.12".into()),
        tmpdir.path().join("prep.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["pip install x".into()],
            env: Vec::new(),
            mounts: vec!["/a:/b".into()],
            root: false,
            force_rebuild: true,
        }),
    );
    rt_http.name = "s_http".into();
    // Omit s_root2 from runtime_plan so write_tree_node hits `None => "unknown"`
    let rt_plan = RuntimePlan {
        name: "tree-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![rt_sleep, rt_tcp, rt_log, rt_http],
    };
    let inspection = PlanInspection::new(&rt_plan, &BTreeSet::new());
    let mut tree_buf = Vec::new();
    write_plan_inspect_tree(&mut tree_buf, &StyleContext::plain(), &plan, &inspection)
        .expect("tree");
    let tree_text = String::from_utf8(tree_buf).expect("utf8");
    assert!(tree_text.contains("s_root2 unknown"), "{tree_text}");
    assert!(tree_text.contains("mounts: 1"), "{tree_text}");
    assert!(
        tree_text.contains("readiness: tcp 127.0.0.1:5432"),
        "{tree_text}"
    );

    // Verbose inspect exercising all 6 reuse_policy_label arms & format_command_block & mpi
    let mut rt_prep_reuse = runtime_service(
        ImageSource::Remote("docker://alpine:3".into()),
        tmpdir.path().join("prep-reuse.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["apk add curl".into()],
            env: Vec::new(),
            mounts: Vec::new(),
            root: false,
            force_rebuild: false,
        }),
    );
    rt_prep_reuse.name = "s_prep_reuse".into();
    let mut rt_remote = runtime_service(
        ImageSource::Remote("docker://alpine:3".into()),
        tmpdir.path().join("base.sqsh"),
        None,
    );
    rt_remote.name = "s_remote".into();
    rt_remote.slurm.mpi = Some(crate::spec::MpiConfig {
        mpi_type: crate::spec::MpiType::new("pmix").expect("mpi type"),
        profile: Some(crate::spec::MpiProfile::Openmpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let mut verbose_plan = plan;
    verbose_plan.ordered_services = vec![
        make_planned("s_sleep", None, vec![]),
        make_planned("s_tcp", None, vec![]),
        make_planned("s_log", None, vec![]),
        make_planned("s_http", None, vec![]),
        make_planned("s_prep_reuse", None, vec![]),
        make_planned("s_remote", None, vec!["s_sleep"]),
    ];
    let mut verbose_rt = rt_plan;
    verbose_rt.ordered_services.push(rt_prep_reuse);
    verbose_rt.ordered_services.push(rt_remote);
    let verbose_inspection = PlanInspection::new(&verbose_rt, &BTreeSet::new());
    let mut verbose_buf = Vec::new();
    write_plan_inspect_verbose(
        &mut verbose_buf,
        &StyleContext::plain(),
        &verbose_plan,
        &verbose_inspection,
        None,
    )
    .expect("verbose inspect");
    let verbose_text = String::from_utf8(verbose_buf).expect("utf8");
    for needle in [
        "uses local .sqsh directly",
        "uses local .sif directly",
        "host runtime",
        "rebuild on prepare because prepare.mounts are present",
        "reuse prepared image when the cached artifact is committed",
        "reuse imported base image when the cached artifact is committed",
        "mpi profile",
        "mpi implementation",
    ] {
        assert!(
            verbose_text.contains(needle),
            "missing {needle:?} in:\n{verbose_text}"
        );
    }

    // Interpolation vars: empty + all 7 ValueSource labels + missing
    let mut empty_vars = Vec::new();
    write_interpolation_vars(
        &mut empty_vars,
        &StyleContext::plain(),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .expect("empty vars");
    assert!(
        String::from_utf8(empty_vars)
            .expect("utf8")
            .contains("no interpolation variables")
    );
    let all_sources = BTreeMap::from([
        ("V1".into(), ValueSource::Cli),
        ("V2".into(), ValueSource::Profile),
        ("V3".into(), ValueSource::Defaults),
        ("V4".into(), ValueSource::Compose),
        ("V5".into(), ValueSource::Builtin),
        ("V6".into(), ValueSource::ProcessEnv),
        ("V7".into(), ValueSource::Secret),
    ]);
    let all_vars = BTreeMap::from([
        ("V1".into(), "1".into()),
        ("V2".into(), "2".into()),
        ("V3".into(), "3".into()),
        ("V4".into(), "4".into()),
        ("V5".into(), "5".into()),
        ("V6".into(), "6".into()),
        ("V7".into(), "<redacted>".into()),
        ("V8".into(), "<missing>".into()),
    ]);
    let mut vars_out = Vec::new();
    write_interpolation_vars(
        &mut vars_out,
        &StyleContext::plain(),
        &all_vars,
        &all_sources,
    )
    .expect("all vars");
    let vars_text = String::from_utf8(vars_out).expect("utf8");
    for label in [
        "cli flag",
        "settings profile",
        "settings defaults",
        "compose .env",
        "built-in default",
        "environment",
        "secret",
        "unknown",
    ] {
        assert!(
            vars_text.contains(label),
            "missing {label:?} in:\n{vars_text}"
        );
    }
}
