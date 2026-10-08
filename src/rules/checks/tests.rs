use std::path::PathBuf;

use super::*;
use crate::planner::{ImageSource, ServicePlacement};
use crate::runtime_plan::RuntimeService;
use crate::spec::{
    MetricsConfig, ResumeConfig, RuntimeConfig, ScratchConfig, ScratchScope, ServiceAssertSpec,
    ServiceFailurePolicy, SignalConfig, SignalName, SignalShellTarget,
};

fn service(name: &str) -> RuntimeService {
    RuntimeService {
        name: name.into(),
        runtime_image: PathBuf::from("/shared/cache/app.sqsh"),
        execution: ExecutionSpec::Exec(vec!["/bin/app".into()]),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: ImageSource::LocalSqsh(PathBuf::from("/shared/cache/app.sqsh")),
    }
}

/// A plan that passes every check: one service, an explicit time limit.
fn plan(services: Vec<RuntimeService>) -> RuntimePlan {
    RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("01:00:00".into()),
            ..SlurmConfig::default()
        },
        ordered_services: services,
    }
}

fn codes(plan: &RuntimePlan) -> Vec<String> {
    let mut findings = Vec::new();
    check(plan, &mut findings);
    findings.into_iter().map(|finding| finding.code).collect()
}

fn has(plan: &RuntimePlan, code: &str) -> bool {
    codes(plan).iter().any(|found| found == code)
}

#[test]
fn baseline_plan_has_no_findings() {
    assert_eq!(codes(&plan(vec![service("app")])), Vec::<String>::new());
}

#[test]
fn missing_and_minutes_seconds_time_limits_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.time = None;
    assert!(has(&demo, "AP-C03"));
    demo.slurm.time = Some("24:00".into());
    assert!(has(&demo, "AP-C06"));
    demo.slurm.time = Some("24:00:00".into());
    assert!(!has(&demo, "AP-C06"));
    demo.ordered_services[0].slurm.time_limit = Some("30:00".into());
    assert!(has(&demo, "AP-C06"));
}

#[test]
fn gpu_intent_and_disabled_passthrough_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.runtime.gpu = RuntimeGpuPolicy::Nvidia;
    assert!(has(&demo, "AP-B03"));
    demo.slurm.gpus = Some(1);
    assert!(!has(&demo, "AP-B03"));

    let mut gated = plan(vec![service("app")]);
    gated.slurm.metrics = Some(MetricsConfig {
        enabled: Some(true),
        collectors: vec![MetricsCollector::Gpu],
        ..MetricsConfig::default()
    });
    assert!(has(&gated, "AP-B03"));

    let mut apptainer = plan(vec![service("app")]);
    apptainer.runtime.backend = RuntimeBackend::Apptainer;
    apptainer.runtime.gpu = RuntimeGpuPolicy::None;
    apptainer.slurm.gpus = Some(1);
    assert!(has(&apptainer, "AP-H43"));
}

#[test]
fn memory_zero_needs_exclusive_nodes() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.mem = Some("0".into());
    assert!(has(&demo, "AP-B06"));
    demo.slurm.submit_args = vec!["--exclusive".into()];
    assert!(!has(&demo, "AP-B06"));
}

#[test]
fn cleaned_scratch_without_stage_out_is_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.scratch = Some(ScratchConfig {
        scope: ScratchScope::NodeLocal,
        base: "/local/scratch".into(),
        mount: "/scratch".into(),
        cleanup: ScratchCleanupPolicy::Always,
    });
    assert!(has(&demo, "AP-I09"));
    demo.slurm.scratch.as_mut().expect("scratch").cleanup = ScratchCleanupPolicy::Never;
    assert!(!has(&demo, "AP-I09"));
}

#[test]
fn shell_syntax_left_in_directive_values_is_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.output = Some("logs/$USER/run-%j.out".into());
    assert!(has(&demo, "AP-A04"));
    demo.slurm.output = Some("logs/%u/run-%j.out".into());
    demo.slurm.submit_args = vec!["--comment=$(date)".into()];
    assert!(has(&demo, "AP-A04"));
    demo.slurm.submit_args.clear();
    demo.slurm.chdir = Some("~/runs".into());
    assert!(has(&demo, "AP-A04"));
}

#[test]
fn arrays_need_a_throttle_indexed_logs_and_a_task_index() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.array = Some("1-500".into());
    demo.slurm.output = Some("logs/%x_%j.out".into());
    let found = codes(&demo);
    for code in ["AP-G06", "AP-G08", "AP-G05"] {
        assert!(found.iter().any(|found| found == code), "{code}: {found:?}");
    }
    demo.slurm.array = Some("1-500%50".into());
    demo.slurm.output = Some("logs/%x_%A_%a.out".into());
    demo.ordered_services[0].environment = vec![("TASK".into(), "$SLURM_ARRAY_TASK_ID".into())];
    assert!(codes(&demo).is_empty(), "{:?}", codes(&demo));
    assert_eq!(array_task_count("1-10:3,20,30-31"), Some(7));
}

#[test]
fn allocated_nodes_without_services_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.nodes = Some(3);
    assert!(has(&demo, "AP-D01"));
    demo.ordered_services[0].placement.mode = ServicePlacementMode::Distributed;
    assert!(!has(&demo, "AP-D01"));
}

#[test]
fn idle_nodes_of_huge_allocations_are_reported_as_index_ranges() {
    let mut primary = service("primary");
    primary.placement.mode = ServicePlacementMode::PrimaryNode;
    let mut partitioned = service("partitioned");
    partitioned.placement.mode = ServicePlacementMode::Partitioned;
    partitioned.placement.node_indices = Some(vec![2, 3]);
    let mut demo = plan(vec![primary, partitioned]);
    demo.slurm.nodes = Some(u32::MAX);
    let mut findings = Vec::new();
    check(&demo, &mut findings);
    let idle = findings
        .iter()
        .find(|finding| finding.code == "AP-D01")
        .expect("AP-D01 finding");
    assert!(
        idle.message
            .ends_with("no service runs on node index 1, 4-4294967294"),
        "{}",
        idle.message
    );

    let mut distributed = service("distributed");
    distributed.placement.mode = ServicePlacementMode::Distributed;
    distributed.placement.exclude_indices = vec![1, 5, 6];
    demo.ordered_services.push(distributed);
    findings.clear();
    check(&demo, &mut findings);
    let idle = findings
        .iter()
        .find(|finding| finding.code == "AP-D01")
        .expect("AP-D01 finding");
    assert!(
        idle.message
            .ends_with("no service runs on node index 1, 5-6"),
        "{}",
        idle.message
    );
}

#[test]
fn restart_contract_gaps_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.requeue = Some(true);
    assert!(has(&demo, "AP-C15"));
    demo.slurm.resume = Some(ResumeConfig {
        path: "/shared/ckpt".into(),
    });
    assert!(!has(&demo, "AP-C15"));
    assert!(has(&demo, "AP-F08"));
    demo.slurm.signal = Some(SignalConfig {
        name: SignalName::Usr1,
        at_seconds: 3600,
        shell: SignalShellTarget::Step,
    });
    assert!(has(&demo, "AP-F08"), "signal at the limit");
    demo.slurm.signal.as_mut().expect("signal").at_seconds = 300;
    assert!(!has(&demo, "AP-F08"));

    let mut long = plan(vec![service("app")]);
    long.slurm.time = Some("2-00:00:00".into());
    assert!(has(&long, "AP-C12"));
}

#[test]
fn in_job_budgets_beyond_the_allocation_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.ordered_services[0].slurm.time_limit = Some("02:00:00".into());
    assert!(has(&demo, "AP-C07"));
    demo.ordered_services[0].slurm.time_limit = None;
    demo.ordered_services[0].assertions = Some(ServiceAssertSpec {
        max_duration_seconds: Some(3_500),
        ..ServiceAssertSpec::default()
    });
    demo.slurm.signal = Some(SignalConfig {
        name: SignalName::Usr1,
        at_seconds: 300,
        shell: SignalShellTarget::Step,
    });
    assert!(
        has(&demo, "AP-C07"),
        "3500 s exceeds 3600 s minus a 300 s lead"
    );
}

#[test]
fn service_only_gpu_and_cpu_requests_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.ordered_services[0].slurm.gpus = Some(1);
    assert!(has(&demo, "AP-A12"));
    demo.slurm.gpus = Some(1);
    assert!(!has(&demo, "AP-A12"));

    let mut cpus = plan(vec![service("app")]);
    cpus.ordered_services[0].slurm.cpus_per_task = Some(8);
    assert!(has(&cpus, "AP-A12"));
    cpus.slurm.ntasks = Some(8);
    assert!(
        !has(&cpus, "AP-A12"),
        "8 allocated tasks cover 8 CPUs on one node"
    );
}

#[test]
fn directive_lines_in_setup_and_scripts_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.setup = vec!["#SBATCH --mem=4G".into()];
    assert!(has(&demo, "AP-A01"));
    demo.slurm.setup.clear();
    demo.ordered_services[0].execution =
        ExecutionSpec::Shell("#!/bin/bash\n#PBS -l nodes=2\npython train.py".into());
    assert!(has(&demo, "AP-A09"));
    demo.ordered_services[0].execution = ExecutionSpec::Shell("#!/bin/bash\n# set up\nrun".into());
    assert!(codes(&demo).is_empty());
}

#[test]
fn environment_rules_cover_step_overrides_devices_paths_and_launchers() {
    for (key, value, code) in [
        ("SLURM_CPU_BIND", "none", "AP-A11"),
        ("CUDA_VISIBLE_DEVICES", "0,1", "AP-E22"),
        ("HIP_VISIBLE_DEVICES", "0", "AP-E24"),
        ("PATH", "/opt/app/bin", "AP-H09"),
        ("LD_PRELOAD", "/opt/libmon.so", "AP-H53"),
        ("I_MPI_HYDRA_BOOTSTRAP", "ssh", "AP-D07"),
        ("CUDA_MPS_PIPE_DIRECTORY", "/tmp/mps", "AP-E28"),
    ] {
        let mut demo = plan(vec![service("app")]);
        demo.ordered_services[0].environment = vec![(key.into(), value.into())];
        assert!(has(&demo, code), "{key}={value}: {:?}", codes(&demo));
    }
    let mut masked = plan(vec![service("app")]);
    masked.ordered_services[0].environment = vec![
        ("HIP_VISIBLE_DEVICES".into(), "0".into()),
        ("ROCR_VISIBLE_DEVICES".into(), "0".into()),
    ];
    assert!(!has(&masked, "AP-E24"));
}

#[test]
fn thread_counts_follow_cpus_per_task() {
    let mut demo = plan(vec![service("app")]);
    demo.ordered_services[0].slurm.cpus_per_task = Some(2);
    demo.ordered_services[0].environment = vec![("MKL_NUM_THREADS".into(), "8".into())];
    assert!(has(&demo, "AP-D27"));
    // The service's software environment overrides `environment`.
    demo.ordered_services[0]
        .slurm
        .software_env
        .env
        .insert("MKL_NUM_THREADS".into(), "2".into());
    assert!(!has(&demo, "AP-D27"), "{:?}", codes(&demo));

    let mut unset = plan(vec![service("app")]);
    unset.ordered_services[0].environment = vec![("OMP_NUM_THREADS".into(), "4".into())];
    assert!(has(&unset, "AP-D29"));
    unset.slurm.cpus_per_task = Some(4);
    assert!(
        !has(&unset, "AP-D29"),
        "steps inherit the allocation cpus_per_task"
    );
}

fn gpu_service(name: &str, gpus_per_node: u32, ntasks_per_node: u32) -> RuntimeService {
    let mut gpu = service(name);
    gpu.slurm.gpus_per_node = Some(gpus_per_node);
    gpu.slurm.cpus_per_task = Some(4);
    gpu.placement.ntasks = None;
    gpu.placement.ntasks_per_node = Some(ntasks_per_node);
    gpu
}

fn gpu_plan(services: Vec<RuntimeService>) -> RuntimePlan {
    let mut demo = plan(services);
    demo.slurm.gpus_per_node = Some(4);
    demo
}

#[test]
fn allocation_gpus_per_task_needs_a_task_count() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.gpus_per_task = Some(1);
    assert!(has(&demo, "AP-E21"));
    demo.slurm.ntasks = Some(4);
    assert!(!has(&demo, "AP-E21"));
}

#[test]
fn multi_task_services_without_rank_awareness_are_reported() {
    let mut explicit = plan(vec![service("app")]);
    explicit.ordered_services[0].placement.ntasks = Some(4);
    explicit.ordered_services[0].execution =
        ExecutionSpec::Exec(vec!["python".into(), "analyze.py".into()]);
    assert!(has(&explicit, "AP-D35"));

    let mut inherited = explicit.clone();
    inherited.slurm.ntasks = Some(4);
    assert!(has(&inherited, "AP-D13"), "{:?}", codes(&inherited));

    for aware in [
        "python train.py --rank $SLURM_PROCID",
        "mpirun ./solver",
        "dask worker tcp://$HPC_COMPOSE_PRIMARY_NODE:8786",
    ] {
        let mut demo = explicit.clone();
        demo.ordered_services[0].execution = ExecutionSpec::Shell(aware.into());
        assert!(!has(&demo, "AP-D35"), "{aware}: {:?}", codes(&demo));
    }
    let mut mpi = explicit.clone();
    mpi.ordered_services[0].slurm.mpi =
        Some(serde_norway::from_str("type: pmix").expect("mpi config"));
    assert!(!has(&mpi, "AP-D35"));
}

#[test]
fn framework_launchers_need_one_task_per_node_and_a_rendezvous() {
    let mut demo = plan(vec![service("trainer")]);
    demo.ordered_services[0].placement.nodes = 2;
    demo.ordered_services[0].placement.ntasks = None;
    demo.ordered_services[0].placement.ntasks_per_node = Some(4);
    demo.ordered_services[0].execution = ExecutionSpec::Shell(
        "torchrun --nproc-per-node=4 --rdzv-endpoint=$HPC_COMPOSE_DIST_RDZV_ENDPOINT train.py"
            .into(),
    );
    assert!(has(&demo, "AP-D47"));
    assert!(!has(&demo, "AP-D46"));

    demo.ordered_services[0].placement.ntasks_per_node = Some(1);
    assert!(!has(&demo, "AP-D47"));
    demo.ordered_services[0].execution =
        ExecutionSpec::Shell("torchrun --nproc-per-node=4 train.py".into());
    assert!(has(&demo, "AP-D46"), "no rendezvous source");

    demo.ordered_services[0].execution = ExecutionSpec::Shell(
        "torchrun --rdzv-endpoint=$HPC_COMPOSE_DIST_RDZV_ENDPOINT train.py".into(),
    );
    demo.ordered_services[0].environment = vec![("MASTER_PORT".into(), "29500".into())];
    assert!(has(&demo, "AP-D46"), "fixed rendezvous port");
}

#[test]
fn gpu_steps_map_tasks_to_gpus() {
    let oversubscribed = gpu_plan(vec![gpu_service("app", 2, 4)]);
    assert!(has(&oversubscribed, "AP-E26"));
    let mut mps = oversubscribed.clone();
    mps.ordered_services[0].slurm.gpus_per_node = None;
    mps.ordered_services[0].slurm.gres = Some("gpu:2,mps:200".into());
    assert!(!has(&mps, "AP-E26"));

    assert!(has(&gpu_plan(vec![gpu_service("app", 4, 2)]), "AP-D36"));

    let unbound = gpu_plan(vec![gpu_service("app", 4, 4)]);
    assert!(has(&unbound, "AP-E18"));
    let mut bound = unbound.clone();
    bound.ordered_services[0].slurm.gpu_bind = Some("single:1".into());
    assert!(!has(&bound, "AP-E18"));
    let mut per_task = unbound.clone();
    per_task.ordered_services[0].slurm.gpus_per_node = None;
    per_task.ordered_services[0].slurm.gpus_per_task = Some(1);
    for code in ["AP-E18", "AP-E26", "AP-D36", "AP-B32"] {
        assert!(!has(&per_task, code), "{code}: {:?}", codes(&per_task));
    }
}

#[test]
fn gpu_steps_with_fewer_cores_than_gpus_are_reported() {
    let mut starved = gpu_plan(vec![gpu_service("trainer", 4, 1)]);
    starved.ordered_services[0].slurm.cpus_per_task = None;
    assert!(has(&starved, "AP-B32"));
    let mut fed = starved.clone();
    fed.slurm.cpus_per_task = Some(32);
    assert!(!has(&fed, "AP-B32"), "steps inherit the allocation value");
    let mut one_per_gpu = gpu_plan(vec![gpu_service("ranks", 4, 4)]);
    one_per_gpu.ordered_services[0].slurm.cpus_per_task = None;
    one_per_gpu.ordered_services[0].slurm.gpus_per_node = None;
    one_per_gpu.ordered_services[0].slurm.gpus_per_task = Some(1);
    assert!(!has(&one_per_gpu, "AP-B32"));
}

#[test]
fn concurrent_steps_share_gpus_and_memory() {
    let mut demo = gpu_plan(vec![gpu_service("server", 1, 1), service("client")]);
    assert!(has(&demo, "AP-D24"));
    demo.ordered_services[1].slurm.gres = Some("none".into());
    assert!(!has(&demo, "AP-D24"));

    // The client waits for the server to finish, so they never overlap.
    let mut sequential = gpu_plan(vec![gpu_service("server", 1, 1), service("client")]);
    sequential.ordered_services[1].depends_on = vec![crate::spec::ServiceDependency {
        name: "server".into(),
        condition: DependencyCondition::ServiceCompletedSuccessfully,
        implicit: false,
    }];
    assert!(!has(&sequential, "AP-D24"));

    let mut workers = gpu_plan(vec![gpu_service("a", 2, 2), gpu_service("b", 2, 2)]);
    workers.slurm.mem = Some("64G".into());
    assert!(has(&workers, "AP-D23"));
    workers.ordered_services[0].slurm.extra_srun_args = vec!["--mem=30G".into()];
    assert!(!has(&workers, "AP-D23"));
}

fn has_with(plan: &RuntimePlan, code: &str, needle: &str) -> bool {
    let mut findings = Vec::new();
    check(plan, &mut findings);
    findings
        .iter()
        .any(|finding| finding.code == code && finding.message.contains(needle))
}

#[test]
fn raw_option_values_are_checked() {
    for (args, code) in [
        (vec!["--begin=16:00"], "AP-A08"),
        (vec!["--export=PATH,HOME"], "AP-A34"),
        (vec!["--switches=1"], "AP-E34"),
        (vec!["--gres-flags=enforce-binding"], "AP-E34"),
        (vec!["--nodelist=node[01-04]"], "AP-E35"),
        (vec!["-x node07"], "AP-E35"),
        (vec!["--time-min=01:00:00"], "AP-C10"),
        (vec!["--mail-type=END"], "AP-A32"),
        (vec!["--oversubscribe"], "AP-E30"),
        (vec!["--acctg-freq=task=5"], "AP-A41"),
    ] {
        let mut demo = plan(vec![service("app")]);
        demo.slurm.submit_args = args.iter().map(|arg| (*arg).to_string()).collect();
        assert!(has(&demo, code), "{args:?}: {:?}", codes(&demo));
    }
    for args in [
        vec!["--begin=now+1hour"],
        vec!["--export=ALL,FOO=1"],
        vec!["--export=NONE"],
        vec!["--switches=1@01:00:00"],
        vec!["--mail-type=END", "--mail-user=me@example.org"],
        vec!["--acctg-freq=task=60"],
        vec!["--comment=x"],
    ] {
        let mut demo = plan(vec![service("app")]);
        demo.slurm.submit_args = args.iter().map(|arg| (*arg).to_string()).collect();
        assert!(codes(&demo).is_empty(), "{args:?}: {:?}", codes(&demo));
    }
}

#[test]
fn raw_options_against_layout_dependencies_and_steps() {
    let mut overcommit = plan(vec![service("app")]);
    overcommit.slurm.submit_args = vec!["--overcommit".into()];
    overcommit.slurm.ntasks_per_node = Some(4);
    assert!(has(&overcommit, "AP-D16"));

    let mut exclusive = plan(vec![service("app")]);
    exclusive.slurm.submit_args = vec!["--exclusive".into()];
    assert!(has(&exclusive, "AP-B15"));
    exclusive.ordered_services[0].slurm.cpus_per_task = Some(16);
    assert!(!has(&exclusive, "AP-B15"));

    let mut dependent = plan(vec![service("app")]);
    dependent.slurm.after_job =
        Some(serde_norway::from_str("{id: '42', condition: afterok}").expect("dependency"));
    assert!(has(&dependent, "AP-G11"));
    dependent.slurm.submit_args = vec!["--kill-on-invalid-dep=yes".into()];
    assert!(!has(&dependent, "AP-G11"));

    let mut shm = plan(vec![service("app")]);
    shm.slurm.scratch = Some(ScratchConfig {
        scope: ScratchScope::NodeLocal,
        base: "/dev/shm".into(),
        mount: "/scratch".into(),
        cleanup: ScratchCleanupPolicy::Never,
    });
    assert!(has(&shm, "AP-I10"));
    shm.slurm.mem = Some("32G".into());
    assert!(!has(&shm, "AP-I10"));

    let mut caps = plan(vec![service("a"), service("b")]);
    caps.ordered_services[0].slurm.extra_srun_args = vec!["--power-cap=200".into()];
    assert!(has(&caps, "AP-A39"));
    caps.ordered_services[1].slurm.extra_srun_args = vec!["--power-cap=200".into()];
    assert!(!has(&caps, "AP-A39"));
}

#[test]
fn module_lists_are_checked() {
    let mut demo = plan(vec![service("app")]);
    demo.runtime.backend = RuntimeBackend::Host;
    demo.slurm.software_env.modules.load = vec!["gcc".into()];
    assert!(has(&demo, "AP-H02"));
    assert!(has(&demo, "AP-H13"));
    demo.slurm.software_env.modules.purge = true;
    demo.slurm.software_env.modules.load = vec!["gcc/13.2.0".into()];
    assert!(codes(&demo).is_empty(), "{:?}", codes(&demo));

    demo.slurm.software_env.modules.load = vec!["PrgEnv-gnu/8.5".into(), "cpe/24.07".into()];
    assert!(has(&demo, "AP-H05"));
    demo.slurm.software_env.modules.load = vec!["openmpi/4.1".into(), "mpich/4.2".into()];
    assert!(has_with(&demo, "AP-H06", "openmpi and mpich"));
    demo.slurm.software_env.modules.load = vec!["cuda/12.2".into(), "cuda/12.4".into()];
    assert!(has_with(&demo, "AP-H06", "cuda in versions"));

    // A service adds to the global modules, unless it purges them first.
    demo.slurm.software_env.modules.load = vec!["gcc/12.3.0".into()];
    demo.ordered_services[0].slurm.software_env.modules.load = vec!["gcc/13.2.0".into()];
    assert!(has_with(&demo, "AP-H06", "gcc in versions"));
    demo.ordered_services[0].slurm.software_env.modules.purge = true;
    assert!(!has(&demo, "AP-H06"), "{:?}", codes(&demo));
}

#[test]
fn paths_volumes_and_reserved_names_are_checked() {
    assert!(software::spack_install_path(
        "/opt/spack/linux-x86_64/gcc-13/zlib-1.3-abcdefghijklmnopqrstuvwxyz012345/lib"
    ));
    assert!(!software::spack_install_path("/opt/spack/views/default"));

    for (volume, code) in [
        ("/etc:/host-etc:ro", Some("AP-H39")),
        ("/var/run/docker.sock:/var/run/docker.sock", Some("AP-H39")),
        ("/etc/slurm:/etc/slurm:ro", None),
        ("/shared/models:/models", Some("AP-H40")),
        ("/shared/models:/models:ro", None),
        ("/shared/checkpoints:/ckpt", None),
    ] {
        let mut demo = plan(vec![service("app")]);
        demo.ordered_services[0].volumes = vec![volume.into()];
        let found = codes(&demo);
        match code {
            Some(code) => assert!(found.iter().any(|c| c == code), "{volume}: {found:?}"),
            None => assert!(found.is_empty(), "{volume}: {found:?}"),
        }
    }

    let mut reserved = plan(vec![service("app")]);
    reserved
        .slurm
        .software_env
        .env
        .insert("JOB_ROOT".into(), "/tmp/x".into());
    assert!(has(&reserved, "AP-J10"));
    let mut prefixed = plan(vec![service("app")]);
    prefixed.ordered_services[0].environment = vec![("HPC_COMPOSE_NODELIST".into(), "x".into())];
    assert!(has(&prefixed, "AP-J10"));
}

#[test]
fn generated_shell_variables_are_listed() {
    // Top-level x-env.env is exported in the batch shell, so AP-J10 must know
    // every variable the renderer defines there.
    let mut demo = plan(vec![service("app")]);
    demo.slurm.scratch = Some(ScratchConfig {
        scope: ScratchScope::NodeLocal,
        base: "/local/scratch".into(),
        mount: "/scratch".into(),
        cleanup: ScratchCleanupPolicy::Always,
    });
    demo.slurm.resume = Some(ResumeConfig {
        path: "/shared/ckpt".into(),
    });
    let script = crate::render::render_script(&demo).expect("render");
    for line in script.lines() {
        let Some((name, _)) = line.split_once('=') else {
            continue;
        };
        if !name.is_empty()
            && name
                .chars()
                .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
        {
            assert!(
                software::renderer_owned(name),
                "{name} is a generated batch-shell variable missing from RENDERER_SHELL_VARIABLES"
            );
        }
    }
}

#[test]
fn framework_caches_without_a_cache_location_are_reported() {
    let mut vllm = plan(vec![service("server")]);
    vllm.ordered_services[0].execution =
        ExecutionSpec::Exec(vec!["vllm".into(), "serve".into(), "model".into()]);
    assert!(has(&vllm, "AP-I05"));
    vllm.ordered_services[0].environment = vec![("HF_HOME".into(), "/scratch/hf".into())];
    assert!(!has(&vllm, "AP-I05"));
}

#[test]
fn filename_patterns_names_ports_and_writers_are_checked() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.output = Some("logs/%x_%A_%a.out".into());
    assert!(has(&demo, "AP-A06"), "%A without array");
    demo.slurm.output = Some("logs/fixed.out".into());
    assert!(has(&demo, "AP-I33"), "no job id");
    demo.slurm.output = Some("logs/%x_%j.out".into());
    assert!(codes(&demo).is_empty(), "{:?}", codes(&demo));

    let mut named = plan(vec![service("app")]);
    named.name = "my job".into();
    assert!(has(&named, "AP-J20"));

    let mut port = plan(vec![service("redis")]);
    port.ordered_services[0].readiness =
        Some(serde_norway::from_str("{type: tcp, port: 6379}").expect("readiness"));
    assert!(has(&port, "AP-J32"));
    port.slurm.submit_args = vec!["--exclusive".into()];
    assert!(!has(&port, "AP-J32"));

    let mut writers = plan(vec![service("a"), service("b")]);
    for writer in &mut writers.ordered_services {
        writer.volumes = vec!["/shared/out:/out".into()];
    }
    assert!(has_with(&writers, "AP-I33", "both mount /shared/out"));
}

#[test]
fn scratch_and_staging_are_checked() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.scratch = Some(ScratchConfig {
        scope: ScratchScope::Shared,
        base: "/shared/scratch".into(),
        mount: "/scratch".into(),
        cleanup: ScratchCleanupPolicy::Never,
    });
    assert!(has(&demo, "AP-I03"));

    let mut staged = plan(vec![service("app")]);
    staged.slurm.stage_in =
        vec![serde_norway::from_str("{from: 'login01:/data/in', to: /scratch/in}").expect("stage")];
    assert!(has(&staged, "AP-I14"));
}

#[test]
fn affinity_and_binding_values_are_checked() {
    let mut threads = plan(vec![service("app")]);
    threads.ordered_services[0].environment = vec![("OMP_NUM_THREADS".into(), "8".into())];
    assert!(has(&threads, "AP-E10"));
    threads.ordered_services[0]
        .environment
        .push(("KMP_AFFINITY".into(), "compact".into()));
    assert!(has(&threads, "AP-E11"));
    assert!(!has(&threads, "AP-E10"));
    threads.ordered_services[0]
        .environment
        .push(("OMP_PLACES".into(), "cores".into()));
    assert!(!has(&threads, "AP-E11"));

    let mut binding = plan(vec![service("app")]);
    binding.ordered_services[0].slurm.cpu_bind = Some("map_cpu:0,4,8".into());
    binding.ordered_services[0].slurm.mem_bind = Some("prefer".into());
    assert!(has(&binding, "AP-E12"));
    assert!(has(&binding, "AP-E16"));

    let mut aware = plan(vec![service("app")]);
    aware.ordered_services[0].environment = vec![("MPICH_GPU_SUPPORT_ENABLED".into(), "1".into())];
    aware.ordered_services[0].slurm.gpu_bind = Some("closest".into());
    assert!(has(&aware, "AP-E19"));
    aware.ordered_services[0].slurm.gpu_bind = Some("none".into());
    assert!(!has(&aware, "AP-E19"));
}

#[test]
fn constraints_layouts_rank_counts_and_phases_are_checked() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.constraint = Some("a&b|c".into());
    assert!(has(&demo, "AP-A07"));
    demo.slurm.constraint = Some("a&(b|c)".into());
    assert!(!has(&demo, "AP-A07"));
    demo.slurm.nodes = Some(2);
    demo.slurm.constraint = Some("a|b".into());
    assert!(has_with(&demo, "AP-A07", "outside square brackets"));
    demo.slurm.constraint = Some("[a|b]".into());
    assert!(!has(&demo, "AP-A07"));

    let mut layout = plan(vec![service("app")]);
    layout.slurm.nodes = Some(2);
    assert!(has(&layout, "AP-B02"));
    layout.slurm.ntasks = Some(5);
    assert!(has_with(&layout, "AP-D11", "do not divide evenly"));
    layout.slurm.ntasks_per_node = Some(3);
    assert!(!has(&layout, "AP-D11"));

    let mut ranks = plan(vec![service("solver")]);
    ranks.ordered_services[0].placement.nodes = 2;
    ranks.ordered_services[0].placement.ntasks = None;
    ranks.ordered_services[0].placement.ntasks_per_node = Some(4);
    ranks.ordered_services[0].slurm.mpi =
        Some(serde_norway::from_str("{type: pmix, expected_ranks: 4}").expect("mpi config"));
    assert!(has(&ranks, "AP-B04"));

    let mut phases = gpu_plan(vec![service("prep"), gpu_service("train", 4, 4)]);
    phases.ordered_services[1].slurm.gpus_per_task = Some(1);
    phases.ordered_services[1].slurm.gpus_per_node = None;
    phases.ordered_services[1].depends_on = vec![crate::spec::ServiceDependency {
        name: "prep".into(),
        condition: DependencyCondition::ServiceCompletedSuccessfully,
        implicit: false,
    }];
    assert!(has(&phases, "AP-G35"), "{:?}", codes(&phases));
}

#[test]
fn signals_without_checkpoints_and_unmonitored_long_runs_are_reported() {
    let mut demo = plan(vec![service("app")]);
    demo.slurm.signal = Some(SignalConfig {
        name: SignalName::Usr1,
        at_seconds: 300,
        shell: SignalShellTarget::default(),
    });
    assert!(has(&demo, "AP-F09"));
    demo.slurm.resume = Some(ResumeConfig {
        path: "/shared/ckpt".into(),
    });
    assert!(!has(&demo, "AP-F09"));

    let mut long = plan(vec![service("app")]);
    long.slurm.time = Some("12:00:00".into());
    assert!(has(&long, "AP-F22"));
    long.slurm.metrics = Some(MetricsConfig {
        enabled: Some(true),
        ..MetricsConfig::default()
    });
    assert!(!has(&long, "AP-F22"));
}

#[test]
fn spec_shell_text_runs_with_its_shell_options() {
    // `sh -ec` stops at a failing `cd`; plain `sh -c` does not.
    let mut strict = service("app");
    strict.execution =
        ExecutionSpec::Exec(vec!["sh".into(), "-ec".into(), "cd /work; ./run".into()]);
    assert!(!has(&plan(vec![strict]), "AP-J06"));
    let mut loose = service("app");
    loose.execution = ExecutionSpec::Exec(vec!["sh".into(), "-c".into(), "cd /work; ./run".into()]);
    assert!(has(&plan(vec![loose]), "AP-J06"));
    // Setup runs after the generated script's `set -euo pipefail`.
    let mut demo = plan(vec![service("app")]);
    demo.slurm.setup = vec!["cd /work".into()];
    assert!(!has(&demo, "AP-J06"));
    // Findings that unread code leaves undetermined are not reported.
    let mut hidden = service("app");
    hidden.execution = ExecutionSpec::Shell("eval \"$SETUP\"\ncd /work\n./run".into());
    assert!(!has(&plan(vec![hidden]), "AP-J06"));
}
