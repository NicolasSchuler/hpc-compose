use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use super::compat::{
    constraint_matches_features, normalize_constraint_token, partition_state_looks_available,
    partition_supports_gpu,
};
use super::io::{
    validate_cluster_env_name, validate_cluster_profile, validate_distributed_profile,
};
use super::model::{CLUSTER_PROFILE_SCHEMA_VERSION, ClusterValidationWarning, PartitionProfile};
use super::probe::{
    binary_available, collect_gpu_models, collect_qos, compatible_mpi_types_for_implementation,
    infer_mpi_implementation_from_path, is_slurm_command_version, merge_scontrol_partitions,
    mpi_installation_name, non_empty, normalize_slurm_version, parse_sinfo_partitions,
    pmi_library_search_dirs, run_capture, split_csv, split_features,
};
use super::*;
use crate::context::ResolvedBinaries;
use crate::diagnostics::{Level, Report};
use crate::mpi_util::advertised_mpi_types;
use crate::runtime_plan::RuntimePlan;
use crate::spec::{MpiImplementation, MpiProfile, RuntimeBackend, ScratchScope, gres_requests_gpu};
use std::os::unix::fs::PermissionsExt;

use crate::context::{ResolvedValue, ValueSource};
use crate::planner::{ExecutionSpec, ImageSource, ServicePlacement};
use crate::runtime_plan::RuntimeService;
use crate::spec::{
    MpiConfig, MpiType, RuntimeConfig, ScratchConfig, ServiceFailurePolicy, ServiceSlurmConfig,
    SlurmConfig,
};
use crate::test_support::env_lock;

fn resolved_binary(path: PathBuf) -> ResolvedValue<String> {
    ResolvedValue {
        value: path.display().to_string(),
        source: ValueSource::Cli,
    }
}

fn resolved_binaries(tmpdir: &Path) -> ResolvedBinaries {
    ResolvedBinaries {
        enroot: resolved_binary(tmpdir.join("enroot")),
        apptainer: resolved_binary(tmpdir.join("missing-apptainer")),
        singularity: resolved_binary(tmpdir.join("missing-singularity")),
        salloc: resolved_binary(tmpdir.join("salloc")),
        sbatch: resolved_binary(tmpdir.join("sbatch")),
        srun: resolved_binary(tmpdir.join("srun")),
        scontrol: resolved_binary(tmpdir.join("scontrol")),
        sinfo: resolved_binary(tmpdir.join("sinfo")),
        squeue: resolved_binary(tmpdir.join("squeue")),
        sacct: resolved_binary(tmpdir.join("sacct")),
        sstat: resolved_binary(tmpdir.join("sstat")),
        scancel: resolved_binary(tmpdir.join("scancel")),
        ssh: resolved_binary(tmpdir.join("ssh")),
        rsync: resolved_binary(tmpdir.join("rsync")),
        ssh_keygen: resolved_binary(tmpdir.join("ssh-keygen")),
        cosign: resolved_binary(tmpdir.join("cosign")),
    }
}

fn write_test_cluster_profile(root: &Path, name: &str) -> PathBuf {
    let path = root.join(CLUSTER_PROFILE_RELATIVE_PATH);
    fs::create_dir_all(path.parent().expect("profile parent")).expect("create profile parent");
    fs::write(
        &path,
        format!("schema_version = 1\n[site]\nname = \"{name}\"\n"),
    )
    .expect("write cluster profile");
    path
}

fn write_executable(path: &Path, body: &str) {
    crate::platform::write_test_script(path, body);
}

fn basic_runtime_plan(cache_dir: PathBuf) -> RuntimePlan {
    RuntimePlan {
        name: "demo".into(),
        cache_dir,
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Pyxis,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "trainer".into(),
            runtime_image: PathBuf::from("/shared/cache/trainer.sqsh"),
            execution: ExecutionSpec::Shell("echo train".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::Remote("docker://ubuntu:24.04".into()),
        }],
    }
}

#[test]
fn cluster_profile_defaults_paths_round_trip_and_reject_bad_schema() {
    let profile: ClusterProfile =
        toml::from_str("[runtimes]\npyxis = true\nenroot = true\n").expect("profile");
    assert_eq!(profile.schema_version, CLUSTER_PROFILE_SCHEMA_VERSION);
    assert!(profile.runtimes.host);
    assert_eq!(profile.distributed, DistributedProfile::default());

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let repo = tmpdir.path().join("repo");
    let nested = repo.join("a/b");
    fs::create_dir_all(&nested).expect("nested");
    fs::create_dir_all(repo.join(".git")).expect("git");
    let path = repo.join(CLUSTER_PROFILE_RELATIVE_PATH);

    write_cluster_profile(&path, &profile).expect("write profile");
    assert_eq!(load_cluster_profile(&path).expect("load profile"), profile);
    assert_eq!(discover_cluster_profile_path(&nested), Some(path.clone()));
    assert_eq!(default_cluster_profile_path(&nested), path);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("private mode");
        write_cluster_profile(&path, &profile).expect("rewrite profile");
        let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "cluster profile rewrite should preserve mode");
    }

    fs::write(&path, "schema_version = 2\n").expect("bad schema");
    let err = load_cluster_profile(&path).expect_err("schema rejected");
    assert!(
        err.to_string()
            .contains("unsupported cluster profile schema version")
    );

    let mut invalid = profile;
    invalid.schema_version = 2;
    let err =
        write_cluster_profile(&repo.join("bad.toml"), &invalid).expect_err("write rejects schema");
    assert!(
        err.to_string()
            .contains("refusing to write cluster profile")
    );
}

#[test]
fn discovered_cluster_profile_preserves_missing_nearest_and_error_precedence() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let repo = tmpdir.path().join("repo");
    let nearer_root = repo.join("work");
    let nested = nearer_root.join("nested");
    fs::create_dir_all(&nested).expect("create nested start");

    assert!(
        load_discovered_cluster_profile(&nested)
            .expect("missing profile is optional")
            .is_none()
    );

    write_test_cluster_profile(&repo, "ancestor");
    let ancestor = load_discovered_cluster_profile(&nested)
        .expect("load ancestor profile")
        .expect("ancestor profile");
    assert_eq!(ancestor.site.name.as_deref(), Some("ancestor"));

    let nearest_path = write_test_cluster_profile(&nearer_root, "nearest");
    let nearest = load_discovered_cluster_profile(&nested)
        .expect("load nearest profile")
        .expect("nearest profile");
    assert_eq!(nearest.site.name.as_deref(), Some("nearest"));

    fs::write(&nearest_path, "schema_version = [\n").expect("corrupt nearest profile");
    let error = load_discovered_cluster_profile(&nested)
        .expect_err("invalid nearest profile must block the valid ancestor");
    assert_eq!(
        error.to_string(),
        format!("failed to parse cluster profile {}", nearest_path.display())
    );
}

#[test]
fn cluster_profile_validates_distributed_env_and_ports() {
    let absent = DistributedProfile::default();
    validate_distributed_profile(&absent).expect("absent distributed profile");
    assert_eq!(absent.effective_rdzv_port_base(), 29_500);
    assert_eq!(absent.effective_rdzv_port_span(), 1_000);

    let fixed = DistributedProfile {
        rdzv_port: Some(31_337),
        ..DistributedProfile::default()
    };
    validate_distributed_profile(&fixed).expect("fixed distributed rendezvous port");
    assert_eq!(fixed.effective_rdzv_port_base(), 29_500);
    assert_eq!(fixed.effective_rdzv_port_span(), 1_000);

    let partial_base = DistributedProfile {
        rdzv_port_base: Some(31_000),
        ..DistributedProfile::default()
    };
    validate_distributed_profile(&partial_base)
        .expect("custom base with the default rendezvous span");
    assert_eq!(partial_base.effective_rdzv_port_base(), 31_000);
    assert_eq!(partial_base.effective_rdzv_port_span(), 1_000);

    let partial_span = DistributedProfile {
        rdzv_port_span: Some(17),
        ..DistributedProfile::default()
    };
    validate_distributed_profile(&partial_span)
        .expect("default base with a custom rendezvous span");
    assert_eq!(partial_span.effective_rdzv_port_base(), 29_500);
    assert_eq!(partial_span.effective_rdzv_port_span(), 17);

    let valid: ClusterProfile = toml::from_str(
        r#"
[distributed]
rdzv_port_base = 31000
rdzv_port_span = 100

[distributed.env]
NCCL_SOCKET_IFNAME = "ib0"
UCX_TLS = "rc,cuda_copy,cuda_ipc"
"#,
    )
    .expect("valid profile");
    validate_cluster_profile(&valid).expect("valid distributed profile");
    assert_eq!(valid.distributed.effective_rdzv_port_base(), 31_000);
    assert_eq!(valid.distributed.effective_rdzv_port_span(), 100);

    let invalid_name: ClusterProfile = toml::from_str(
        r#"
[distributed.env]
HPC_COMPOSE_DIST_MASTER_ADDR = "node01"
"#,
    )
    .expect("invalid env profile parses");
    let err = validate_cluster_profile(&invalid_name).expect_err("reserved env");
    assert!(err.to_string().contains("reserved HPC_COMPOSE_ prefix"));

    let invalid_port: ClusterProfile = toml::from_str(
        r#"
[distributed]
rdzv_port_base = 65530
rdzv_port_span = 20
"#,
    )
    .expect("invalid port profile parses");
    let err = validate_cluster_profile(&invalid_port).expect_err("port range");
    assert_eq!(
        err.to_string(),
        "cluster profile distributed rendezvous port range 65530..=65549 exceeds 65535"
    );

    let invalid_default_span: ClusterProfile = toml::from_str(
        r#"
[distributed]
rdzv_port_base = 65000
"#,
    )
    .expect("invalid default span profile parses");
    let err = validate_cluster_profile(&invalid_default_span).expect_err("default span range");
    assert_eq!(
        err.to_string(),
        "cluster profile distributed rendezvous port range 65000..=65999 exceeds 65535"
    );

    let invalid_default_base: ClusterProfile = toml::from_str(
        r#"
[distributed]
rdzv_port_span = 40000
"#,
    )
    .expect("invalid default base profile parses");
    let err = validate_cluster_profile(&invalid_default_base).expect_err("default base range");
    assert_eq!(
        err.to_string(),
        "cluster profile distributed rendezvous port range 29500..=69499 exceeds 65535"
    );
}

#[test]
fn ascii_identifier_policy_preserves_cluster_env_diagnostics_and_reserved_prefix() {
    for &(name, expected_valid) in crate::domain::ASCII_IDENTIFIER_NAME_CASES {
        let result = validate_cluster_env_name(name, "distributed.env");
        if expected_valid {
            result.unwrap_or_else(|error| panic!("name {name:?} should be valid: {error}"));
        } else {
            let expected = if name.is_empty() {
                "cluster profile distributed.env contains an empty environment variable name"
                    .to_string()
            } else {
                format!(
                    "cluster profile distributed.env.{name} is not a safe environment variable name"
                )
            };
            assert_eq!(
                result.expect_err("invalid cluster env name").to_string(),
                expected,
                "name {name:?}"
            );
        }
    }

    assert_eq!(
        validate_cluster_env_name("HPC_COMPOSE_DIST_MASTER_ADDR", "distributed.env")
            .expect_err("reserved cluster env prefix")
            .to_string(),
        "cluster profile distributed.env.HPC_COMPOSE_DIST_MASTER_ADDR uses the reserved HPC_COMPOSE_ prefix"
    );
    assert_eq!(
        validate_cluster_env_name("HPC_COMPOSE_BAD-NAME", "distributed.env")
            .expect_err("invalid name precedes reserved-prefix check")
            .to_string(),
        "cluster profile distributed.env.HPC_COMPOSE_BAD-NAME is not a safe environment variable name"
    );
    assert_eq!(
        validate_cluster_env_name("BAD-NAME", "network.nccl_env")
            .expect_err("site policy env error uses its own label")
            .to_string(),
        "cluster profile network.nccl_env.BAD-NAME is not a safe environment variable name"
    );
}

#[test]
fn cluster_profile_validates_site_policy_sections() {
    let valid: ClusterProfile = toml::from_str(
        r#"
[site]
name = "Example HPC"
support_url = "https://hpc.example.edu/support"
contact = "support@example.edu"

[[software.modules]]
name = "cuda/12.4"
implementation = "cuda"
version = "12.4"

[software.modules.env]
CUDA_HOME = "/opt/cuda/12.4"

[[filesystems]]
path = "/shared"
kind = "shared"
quota_hint = "10T project quota"

[gpu]
vendor = "nvidia"
model = "H100"
mig_profiles = ["1g.10gb"]
cuda_driver = "550"

[network]
preferred_interfaces = ["ib0"]

[network.nccl_env]
NCCL_SOCKET_IFNAME = "ib0"

[network.ucx_env]
UCX_TLS = "rc,cuda_copy,cuda_ipc"

[containers]
approved_backends = ["pyxis", "apptainer"]
required_bind_paths = ["/opt/site:/opt/site:ro"]

[containers.required_env]
SITE_ENV = "1"

[containers.registry_mirrors]
"docker.io" = "registry.example.edu/dockerhub"

[slurm.defaults]
account = "project"

[slurm.required]
partition = "gpu"
"#,
    )
    .expect("valid site policy profile");
    validate_cluster_profile(&valid).expect("valid site policy");

    let invalid: ClusterProfile = toml::from_str(
        r#"
[[software.modules]]
name = ""
"#,
    )
    .expect("invalid profile parses");
    let err = validate_cluster_profile(&invalid).expect_err("empty module");
    assert!(err.to_string().contains("software.modules[0].name"));
}

#[test]
fn generate_cluster_profile_parses_fake_slurm_and_runtime_tools() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let enroot = tmpdir.path().join("enroot");
    write_executable(&enroot, "#!/bin/sh\n");
    write_executable(
        &tmpdir.path().join("sbatch"),
        "#!/bin/sh\nif [ \"${1:-}\" = \"--version\" ]; then echo 'slurm 24.05.1'; exit 0; fi\nexit 2\n",
    );
    write_executable(
        &tmpdir.path().join("srun"),
        "#!/bin/sh\ncase \"${1:-}\" in\n  --version) echo 'srun 24.05.1' ;;\n  --mpi=list) echo 'MPI plugin types are pmix,pmi2 openmpi pmix' ;;\n  --help) echo 'usage: srun --container-image=IMAGE' ;;\n  *) exit 0 ;;\nesac\n",
    );
    write_executable(
        &tmpdir.path().join("sinfo"),
        "#!/bin/sh\nprintf '%s\\n' 'gpu*|up|02:00:00|4|128|gpu:a100:4|a100,ib' 'broken|row' '|up|01:00:00|1|32|N/A|N/A'\n",
    );
    write_executable(
        &tmpdir.path().join("scontrol"),
        "#!/bin/sh\nprintf '%s\\n' 'PartitionName=gpu State=UP MaxTime=04:00:00 DefaultTime=01:00:00 TRES=cpu=128,gres/gpu:a100:4 AllowQos=normal,debug DefaultQOS=normal' 'PartitionName=cpu State=DOWN MaxTime=UNLIMITED DefaultTime=NONE Gres=(null) AllowQos=ALL'\n",
    );

    let generated = generate_cluster_profile(&resolved_binaries(tmpdir.path()));
    let profile = generated.profile;
    assert_eq!(profile.slurm_version.as_deref(), Some("slurm 24.05.1"));
    assert_eq!(
        profile.mpi_types,
        vec!["openmpi".to_string(), "pmi2".into(), "pmix".into()]
    );
    assert!(profile.runtimes.pyxis);
    assert!(profile.runtimes.enroot);
    assert!(!profile.runtimes.apptainer);
    assert!(!profile.runtimes.singularity);
    assert_eq!(profile.gpu_models, vec!["a100".to_string()]);
    assert_eq!(profile.qos, vec!["debug".to_string(), "normal".into()]);

    let gpu = profile
        .partitions
        .iter()
        .find(|partition| partition.name == "gpu")
        .expect("gpu partition");
    assert_eq!(gpu.state.as_deref(), Some("up"));
    assert_eq!(gpu.max_time.as_deref(), Some("02:00:00"));
    assert_eq!(gpu.default_time.as_deref(), Some("01:00:00"));
    assert_eq!(gpu.nodes, Some(4));
    assert_eq!(gpu.cpus_per_node, Some(128));
    assert_eq!(gpu.features, vec!["a100".to_string(), "ib".into()]);
    assert_eq!(gpu.qos, vec!["normal".to_string(), "debug".into()]);

    let cpu = profile
        .partitions
        .iter()
        .find(|partition| partition.name == "cpu")
        .expect("cpu partition from scontrol");
    assert_eq!(cpu.state.as_deref(), Some("DOWN"));
    assert!(cpu.max_time.is_none());
    assert!(cpu.default_time.is_none());
    assert_eq!(cpu.qos, vec!["ALL".to_string()]);

    assert!(
        generated
            .diagnostics
            .items
            .iter()
            .any(|item| { item.level == Level::Ok && item.message.contains("captured") })
    );
}

#[test]
fn generate_cluster_profile_discovers_loaded_openmpi_root() {
    let _guard = env_lock().lock().expect("env lock");
    let previous = env::var_os("EBROOTOPENMPI");
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mpi_root = tmpdir.path().join("openmpi");
    fs::create_dir_all(mpi_root.join("bin")).expect("mpi bin");
    fs::create_dir_all(mpi_root.join("lib")).expect("mpi lib");
    write_executable(
        &mpi_root.join("bin/ompi_info"),
        "#!/bin/sh\nprintf 'Open MPI 5.0.0\\n'\n",
    );
    write_executable(
        &tmpdir.path().join("srun"),
        "#!/bin/sh\ncase \"${1:-}\" in\n  --version) echo 'srun 24.05.1' ;;\n  --mpi=list) echo 'MPI plugin types are pmix,pmi2' ;;\n  --help) echo 'usage: srun --container-image=IMAGE' ;;\n  *) exit 0 ;;\nesac\n",
    );
    write_executable(
        &tmpdir.path().join("sbatch"),
        "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 'sbatch 24.05.1'; fi\n",
    );
    write_executable(&tmpdir.path().join("sinfo"), "#!/bin/sh\nexit 0\n");
    write_executable(&tmpdir.path().join("scontrol"), "#!/bin/sh\nexit 0\n");

    unsafe {
        env::set_var("EBROOTOPENMPI", &mpi_root);
    }
    let profile = generate_cluster_profile(&resolved_binaries(tmpdir.path())).profile;
    match previous {
        Some(value) => unsafe { env::set_var("EBROOTOPENMPI", value) },
        None => unsafe { env::remove_var("EBROOTOPENMPI") },
    }

    let install = profile
        .mpi_installations
        .iter()
        .find(|install| install.implementation == MpiImplementation::Openmpi)
        .expect("openmpi install");
    assert_eq!(install.version.as_deref(), Some("Open MPI 5.0.0"));
    assert!(
        install
            .bind_paths
            .iter()
            .any(|bind| bind.contains("openmpi"))
    );
    assert!(install.mpi_types.contains(&"pmix".to_string()));
}

#[test]
fn run_capture_reports_success_empty_failure_and_spawn_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let tool = tmpdir.path().join("tool");
    write_executable(
        &tool,
        "#!/bin/sh\ncase \"${1:-}\" in\n  ok) printf 'out\\n'; printf 'err\\n' >&2 ;;\n  empty) exit 0 ;;\n  fail) exit 7 ;;\nesac\n",
    );
    let mut diagnostics = Report::default();

    assert_eq!(
        run_capture(tool.to_str().expect("path"), &["ok"], &mut diagnostics).as_deref(),
        Some("out\nerr")
    );
    assert!(run_capture(tool.to_str().expect("path"), &["empty"], &mut diagnostics).is_none());
    assert!(run_capture(tool.to_str().expect("path"), &["fail"], &mut diagnostics).is_none());
    assert!(
        run_capture(
            tmpdir.path().join("missing").to_str().expect("path"),
            &["x"],
            &mut diagnostics
        )
        .is_none()
    );

    let text = diagnostics.render_verbose();
    assert!(text.contains("captured"));
    assert!(text.contains("exited with status"));
    assert!(text.contains("failed to run"));
}

#[test]
fn normalize_slurm_version_canonicalizes_slurm_clients() {
    assert_eq!(
        normalize_slurm_version("sbatch 24.05.1".to_string()),
        "slurm 24.05.1"
    );
    assert_eq!(
        normalize_slurm_version("srun 24.05.1".to_string()),
        "slurm 24.05.1"
    );
    assert_eq!(
        normalize_slurm_version("custom wrapper 24.05.1".to_string()),
        "custom wrapper 24.05.1"
    );
}

#[test]
fn cluster_helper_parsers_match_exact_features_and_deduplicate_sets() {
    assert_eq!(
        advertised_mpi_types("MPI plugin types: pmix pmi2 pmix_v4 openmpi unknown"),
        vec![
            "openmpi".to_string(),
            "pmi2".into(),
            "pmix".into(),
            "pmix_v4".into(),
            "unknown".into()
        ]
    );
    assert_eq!(
        split_features("a100,(null),N/A,ib"),
        vec!["a100".to_string(), "ib".into()]
    );
    assert_eq!(
        split_csv("normal, ALL, NONE,debug"),
        vec!["normal".to_string(), "ALL".into(), "debug".into()]
    );
    assert_eq!(non_empty("  value  ").as_deref(), Some("value"));
    assert!(non_empty(" \t ").is_none());

    let features = vec!["a100".to_string(), "ib".into()];
    assert!(constraint_matches_features("(a100|v100)&ib", &features));
    assert!(!constraint_matches_features("a100&hbm", &features));
    assert!(!constraint_matches_features("gpu", &["nogpu".to_string()]));

    let partitions = vec![
        PartitionProfile {
            name: "gpu-a".into(),
            gres: Some("gpu:a100:4,gpu:2".into()),
            qos: vec!["normal".into(), "ALL".into()],
            default_qos: Some("debug".into()),
            ..PartitionProfile::default()
        },
        PartitionProfile {
            name: "gpu-h".into(),
            gres: Some("gres/gpu:h100:8".into()),
            ..PartitionProfile::default()
        },
    ];
    assert_eq!(
        collect_gpu_models(&partitions),
        vec!["a100".to_string(), "h100".into()]
    );
    assert_eq!(
        collect_qos(&partitions),
        vec!["debug".to_string(), "normal".into()]
    );
    assert!(partition_state_looks_available("MIXED"));
    assert!(!partition_state_looks_available("down"));
    assert!(partition_supports_gpu(&PartitionProfile {
        name: "gpu".into(),
        gres: Some("GPU:a100:1".into()),
        ..PartitionProfile::default()
    }));
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("enroot");
    fs::write(&path, "").expect("marker");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod");
    assert!(binary_available(path.to_str().expect("path")));
    assert!(!binary_available(
        tmpdir.path().join("missing").to_str().expect("path")
    ));
}

#[test]
fn is_slurm_command_version_recognizes_client_tools_only() {
    for program in ["slurm", "sbatch", "srun", "salloc", "scontrol", "squeue"] {
        assert!(is_slurm_command_version(program), "{program}");
    }
    assert!(!is_slurm_command_version("mpirun"));
    assert!(!is_slurm_command_version("custom wrapper"));
}

#[test]
fn mpi_implementation_inference_and_compatibility() {
    assert_eq!(
        infer_mpi_implementation_from_path("/opt/intel/impi/2021"),
        MpiImplementation::IntelMpi
    );
    assert_eq!(
        infer_mpi_implementation_from_path("/usr/lib/openmpi"),
        MpiImplementation::Openmpi
    );
    assert_eq!(
        infer_mpi_implementation_from_path("/opt/ompi/4.1"),
        MpiImplementation::Openmpi
    );
    assert_eq!(
        infer_mpi_implementation_from_path("/opt/mpich/3.4"),
        MpiImplementation::Mpich
    );
    assert_eq!(
        infer_mpi_implementation_from_path("/opt/exotic"),
        MpiImplementation::Unknown
    );

    // Open MPI / MPICH prefer pmi2 and any pmix flavor; Intel MPI only pmi2.
    assert!(mpi_type_compatible_with_profile(
        MpiProfile::Openmpi,
        "pmix_v4"
    ));
    assert!(mpi_type_compatible_with_profile(MpiProfile::Mpich, "pmi2"));
    assert!(!mpi_type_compatible_with_profile(
        MpiProfile::IntelMpi,
        "pmix"
    ));
    assert!(mpi_type_compatible_with_profile(
        MpiProfile::IntelMpi,
        "pmi2"
    ));

    // Compatibility filter keeps only advertised types the profile accepts;
    // an unknown implementation has no profile and accepts nothing.
    let advertised = vec!["pmi2".to_string(), "pmix".into(), "openmpi".into()];
    assert_eq!(
        compatible_mpi_types_for_implementation(MpiImplementation::Openmpi, &advertised),
        vec!["pmi2".to_string(), "pmix".into()]
    );
    assert!(
        compatible_mpi_types_for_implementation(MpiImplementation::Unknown, &advertised).is_empty()
    );
}

#[test]
fn mpi_installation_name_uses_root_basename_or_source_fallback() {
    assert_eq!(
        mpi_installation_name(
            "env",
            MpiImplementation::Openmpi,
            Some(Path::new("/opt/openmpi-4.1"))
        ),
        "openmpi:openmpi-4.1"
    );
    assert_eq!(
        mpi_installation_name("PATH", MpiImplementation::Mpich, None),
        "mpich:PATH"
    );
}

#[test]
fn constraint_token_and_gpu_helpers() {
    assert_eq!(normalize_constraint_token("(a100"), "a100");
    assert_eq!(normalize_constraint_token("ib)&"), "ib");
    assert_eq!(normalize_constraint_token("gpu-v100"), "gpu-v100");
    assert!(gres_requests_gpu("gpu:a100:4"));
    assert!(gres_requests_gpu("GRES/GPU:1"));
    assert!(!gres_requests_gpu("cpu:8"));
    assert!(!gres_requests_gpu("mygpu:8"));
}

/// sinfo prints one line per group of identical nodes. This is the output of
/// the local dev cluster, where `compose` and `scavenger` span a plain node
/// and a node with simulated GPUs.
#[test]
fn sinfo_partitions_fold_the_node_groups_of_a_mixed_partition() {
    let raw = "compose*|up|1:00:00|1|4|(null)|cpu\n\
               compose*|up|1:00:00|1|4|gpu:simgpu:2|cpu,simgpu\n\
               short|up|5:00|1|4|(null)|cpu\n\
               gpu|up|1:00:00|1|4|gpu:simgpu:2|cpu,simgpu\n\
               scavenger|up|1:00:00|1|8|gpu:simgpu:2|cpu,simgpu\n\
               scavenger|up|1:00:00|1|4|(null)|cpu\n\
               not a partition line\n";
    let partitions = parse_sinfo_partitions(raw);

    let names = partitions
        .iter()
        .map(|partition| partition.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["compose", "short", "gpu", "scavenger"]);

    let compose = &partitions[0];
    assert_eq!(compose.state.as_deref(), Some("up"));
    assert_eq!(compose.max_time.as_deref(), Some("1:00:00"));
    assert_eq!(compose.nodes, Some(2), "both node groups count");
    assert_eq!(compose.cpus_per_node, Some(4));
    assert_eq!(
        compose.gres.as_deref(),
        Some("gpu:simgpu:2"),
        "the GPUs of the second node group must not be lost"
    );
    assert_eq!(compose.features, ["cpu", "simgpu"]);
    assert!(partition_supports_gpu(compose));

    let short = &partitions[1];
    assert_eq!(short.nodes, Some(1));
    assert_eq!(short.gres, None);
    assert_eq!(short.features, ["cpu"]);

    // Whatever the order of the groups: the smallest node, and each feature once.
    let scavenger = &partitions[3];
    assert_eq!(scavenger.nodes, Some(2));
    assert_eq!(scavenger.cpus_per_node, Some(4));
    assert_eq!(scavenger.gres.as_deref(), Some("gpu:simgpu:2"));
    assert_eq!(scavenger.features, ["cpu", "simgpu"]);
}

#[test]
fn merge_scontrol_partitions_creates_and_fills_without_clobbering() {
    let mut partitions = vec![PartitionProfile {
        name: "gpu".into(),
        state: Some("UP".into()),
        ..PartitionProfile::default()
    }];
    let raw = "PartitionName=gpu State=DOWN MaxTime=1-00:00:00 TRES=cpu=128,mem=256G,gres/gpu:a100=4 AllowQos=normal,debug DefaultQOS=normal\n\
               PartitionName=gpu_generic State=UP TRES=cpu=64,gres/gpu=2\n\
               PartitionName=cpu State=UP MaxTime=UNLIMITED DefaultTime=NONE TRES=cpu=4,mem=2G,node=1,billing=4\n\
               NotAPartitionLine here\n";
    merge_scontrol_partitions(&mut partitions, raw);

    assert_eq!(partitions.len(), 3);
    let gpu = &partitions[0];
    // Existing state is preserved (None-guarded), new attributes are filled.
    assert_eq!(gpu.state.as_deref(), Some("UP"));
    assert_eq!(gpu.max_time.as_deref(), Some("1-00:00:00"));
    assert_eq!(gpu.gres.as_deref(), Some("gpu:a100:4"));
    assert!(partition_supports_gpu(gpu));
    assert_eq!(collect_gpu_models(&partitions), vec!["a100".to_string()]);
    assert_eq!(gpu.qos, vec!["normal".to_string(), "debug".into()]);
    // Generic TRES `gres/gpu=2` normalizes to `gpu:2` and supports GPU requests.
    assert_eq!(partitions[1].name, "gpu_generic");
    assert_eq!(partitions[1].gres.as_deref(), Some("gpu:2"));
    assert!(partition_supports_gpu(&partitions[1]));
    // CPU-only TRES summary must not be stored in gres.
    assert_eq!(partitions[2].name, "cpu");
    assert_eq!(partitions[2].gres, None);

    // Heterogeneous `sinfo` CPU count (`4+`) and socket-affinity GRES (`(S:0,2)`) merge cleanly.
    let sinfo = "\
mix|up|1:00:00|2|4+|gpu:a100:2(S:0,2)|a100\n\
mix|up|1:00:00|1|16|gpu:h100:2(S:0,2)|h100\n";
    let merged = parse_sinfo_partitions(sinfo);
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].nodes, Some(3));
    assert_eq!(merged[0].cpus_per_node, Some(4));
    assert_eq!(
        merged[0].gres.as_deref(),
        Some("gpu:a100:2(S:0,2),gpu:h100:2(S:0,2)")
    );
    assert_eq!(gpu.default_qos.as_deref(), Some("normal"));

    let cpu = &partitions[1];
    assert_eq!(cpu.state.as_deref(), Some("UP"));
    // UNLIMITED MaxTime and NONE DefaultTime are filtered to None.
    assert_eq!(cpu.max_time, None);
    assert_eq!(cpu.default_time, None);
}

#[test]
fn cluster_profile_validation_accepts_or_constraints_and_rejects_path_prefixes() {
    let profile = ClusterProfile {
        schema_version: 1,
        generated_at_unix: None,
        slurm_version: None,
        mpi_types: Vec::new(),
        mpi_installations: Vec::new(),
        partitions: vec![PartitionProfile {
            name: "gpu".into(),
            state: Some("UP".into()),
            max_time: Some("04:00:00".into()),
            gres: Some("GPU:a100:4".into()),
            features: vec!["a100".into(), "ib".into()],
            qos: vec!["debug".into()],
            ..PartitionProfile::default()
        }],
        qos: vec!["normal".into()],
        gpu_models: Vec::new(),
        runtimes: RuntimeAvailability {
            pyxis: true,
            enroot: true,
            apptainer: false,
            singularity: false,
            host: true,
        },
        shared_cache_paths: vec!["/shared".into()],
        distributed: DistributedProfile::default(),
        ..ClusterProfile::default()
    };
    let mut plan = basic_runtime_plan(PathBuf::from("/shared/cache"));
    plan.slurm = SlurmConfig {
        partition: Some("gpu".into()),
        qos: Some("debug".into()),
        time: Some("00:30:00".into()),
        constraint: Some("(a100|v100)&ib".into()),
        scratch: Some(ScratchConfig {
            scope: ScratchScope::Shared,
            base: "/shared/scratch".into(),
            mount: "/scratch".into(),
            cleanup: Default::default(),
        }),
        ..SlurmConfig::default()
    };
    plan.ordered_services[0].slurm.gres = Some("GPU:a100:1".into());

    let warnings = profile.validate_runtime_plan(&plan);
    assert_eq!(warnings, Vec::<ClusterValidationWarning>::new());

    let mut wildcard_qos_profile = profile.clone();
    wildcard_qos_profile.partitions[0].qos = vec!["ALL".into()];
    let mut wildcard_qos_plan = plan.clone();
    wildcard_qos_plan.slurm.qos = Some("long".into());
    let warnings = wildcard_qos_profile.validate_runtime_plan(&wildcard_qos_plan);
    assert!(
        !warnings
            .iter()
            .any(|warning| warning.message.contains("slurm.qos"))
    );

    let mut bad_plan = plan;
    bad_plan.cache_dir = PathBuf::from("/sharedness/cache");
    bad_plan.slurm.scratch = Some(ScratchConfig {
        scope: ScratchScope::Shared,
        base: "/sharedness/scratch".into(),
        mount: "/scratch".into(),
        cleanup: Default::default(),
    });
    let warnings = profile.validate_runtime_plan(&bad_plan);
    let messages = warnings
        .iter()
        .map(|warning| warning.message.as_str())
        .collect::<Vec<_>>();
    assert!(messages.iter().any(|message| message.contains("cache_dir")));
    assert!(
        messages
            .iter()
            .any(|message| message.contains("scratch.base"))
    );
}

#[test]
fn cluster_profile_warns_about_incompatible_runtime_partition_and_mpi() {
    let profile = ClusterProfile {
        schema_version: 1,
        generated_at_unix: None,
        slurm_version: None,
        mpi_types: vec!["pmix".into()],
        mpi_installations: Vec::new(),
        partitions: vec![PartitionProfile {
            name: "cpu".into(),
            state: Some("up".into()),
            max_time: Some("01:00:00".into()),
            features: vec!["cpu".into()],
            ..PartitionProfile::default()
        }],
        qos: vec!["normal".into()],
        gpu_models: Vec::new(),
        runtimes: RuntimeAvailability {
            pyxis: false,
            enroot: false,
            apptainer: true,
            singularity: false,
            host: true,
        },
        shared_cache_paths: vec!["/shared".into()],
        distributed: DistributedProfile::default(),
        ..ClusterProfile::default()
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/tmp/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Pyxis,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            partition: Some("cpu".into()),
            time: Some("02:00:00".into()),
            gpus: Some(1),
            ..SlurmConfig::default()
        },
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "trainer".into(),
            wrap: None,
            runtime_image: PathBuf::from("/shared/cache/trainer.sqsh"),
            execution: ExecutionSpec::Shell("echo train".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig {
                mpi: Some(MpiConfig {
                    mpi_type: MpiType::new("pmi2").expect("mpi type"),
                    profile: None,
                    implementation: None,
                    expected_ranks: None,
                    host_mpi: None,
                }),
                ..ServiceSlurmConfig::default()
            },
            prepare: None,
            source: ImageSource::Remote("docker://ubuntu:24.04".into()),
        }],
    };

    let warnings = profile.validate_runtime_plan(&plan);
    let messages = warnings
        .iter()
        .map(|warning| warning.message.as_str())
        .collect::<Vec<_>>();
    assert!(
        messages
            .iter()
            .any(|message| message.contains("runtime.backend=pyxis"))
    );
    assert!(messages.iter().any(|message| message.contains("max_time")));
    assert!(
        messages
            .iter()
            .any(|message| message.contains("does not report GPU"))
    );
    assert!(
        messages
            .iter()
            .any(|message| message.contains("MPI type 'pmi2'"))
    );
    assert!(messages.iter().any(|message| message.contains("cache_dir")));
}

#[test]
fn pmi_library_search_dirs_preserves_srun_adjacent_precedence_over_system_paths() {
    let mut binaries = resolved_binaries(Path::new("/zzzz/opt/slurm/bin"));
    binaries.srun.value = "/zzzz/opt/slurm/bin/srun".into();
    let dirs = pmi_library_search_dirs(&binaries);
    let srun_lib = dirs
        .iter()
        .position(|dir| dir == Path::new("/zzzz/opt/slurm/lib"))
        .expect("srun-adjacent lib dir");
    let usr_lib64 = dirs
        .iter()
        .position(|dir| dir == Path::new("/usr/lib64"))
        .expect("system /usr/lib64");
    assert!(
        srun_lib < usr_lib64,
        "srun-adjacent library path must precede system defaults: {dirs:?}"
    );
}

#[test]
fn generated_cluster_profile_omits_empty_table_arrays_so_hand_appends_parse() {
    let profile = ClusterProfile::default();
    let rendered = toml::to_string_pretty(&profile).expect("serialize default profile");
    assert!(!rendered.contains("filesystems = []"), "{rendered}");
    assert!(!rendered.contains("mpi_installations = []"), "{rendered}");
    assert!(!rendered.contains("modules = []"), "{rendered}");

    let hand_edited = format!(
        "{rendered}\n[[filesystems]]\npath = \"/scratch\"\nkind = \"lustre\"\n\n[[mpi_installations]]\nname = \"openmpi-module\"\nimplementation = \"openmpi\"\nmanual = true\n\n[[software.modules]]\nname = \"cuda/12.4\"\n"
    );
    let parsed: ClusterProfile = toml::from_str(&hand_edited)
        .expect("hand-appended table arrays must parse without duplicate key error");
    assert_eq!(parsed.filesystems.len(), 1);
    assert_eq!(parsed.mpi_installations.len(), 1);
    assert_eq!(parsed.software.modules.len(), 1);
}

struct ClusterEnvGuard {
    saved: Vec<(String, Option<std::ffi::OsString>)>,
}

impl ClusterEnvGuard {
    fn new() -> Self {
        Self { saved: Vec::new() }
    }

    fn set(&mut self, key: &str, value: Option<&std::ffi::OsStr>) {
        if !self.saved.iter().any(|(k, _)| k == key) {
            self.saved.push((key.to_string(), env::var_os(key)));
        }
        match value {
            Some(val) => unsafe { env::set_var(key, val) },
            None => unsafe { env::remove_var(key) },
        }
    }
}

impl Drop for ClusterEnvGuard {
    fn drop(&mut self) {
        for (key, value) in self.saved.iter().rev() {
            match value {
                Some(val) => unsafe { env::set_var(key, val) },
                None => unsafe { env::remove_var(key) },
            }
        }
    }
}

#[test]
fn validate_runtime_plan_covers_apptainer_singularity_empty_partitions_and_down_state() {
    let mut profile = ClusterProfile {
        runtimes: RuntimeAvailability {
            pyxis: false,
            enroot: false,
            apptainer: false,
            singularity: false,
            host: true,
        },
        partitions: Vec::new(),
        ..ClusterProfile::default()
    };

    let mut plan = basic_runtime_plan(PathBuf::from("/shared/cache"));
    plan.runtime.backend = RuntimeBackend::Apptainer;
    plan.slurm.partition = Some("gpu".into());
    let warnings = profile.validate_runtime_plan(&plan);
    assert!(
        warnings
            .iter()
            .any(|w| w.message.contains("runtime.backend=apptainer")),
        "expected apptainer warning: {warnings:?}"
    );
    assert!(
        !warnings.iter().any(|w| w.message.contains("partition")),
        "empty partitions list should skip partition checks: {warnings:?}"
    );

    plan.runtime.backend = RuntimeBackend::Singularity;
    profile.partitions.push(PartitionProfile {
        name: "gpu".into(),
        state: Some("down".into()),
        ..PartitionProfile::default()
    });
    let warnings = profile.validate_runtime_plan(&plan);
    assert!(
        warnings
            .iter()
            .any(|w| w.message.contains("runtime.backend=singularity")),
        "expected singularity warning: {warnings:?}"
    );
    assert!(
        warnings
            .iter()
            .any(|w| w.message.contains("reported as state 'down'")),
        "expected unavailable partition state warning: {warnings:?}"
    );
}

#[test]
fn cluster_io_rejects_missing_file_unwritable_parent_and_invalid_distributed_or_multiline_fields() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("does-not-exist.toml");
    let err = load_cluster_profile(&missing).expect_err("missing profile must fail");
    assert!(err.to_string().contains("failed to read cluster profile"));

    // Parent path blocked by a regular file fails create_dir_all
    let blocker = tmpdir.path().join("blocker");
    fs::write(&blocker, b"file").expect("blocker");
    let nested_bad = blocker.join("sub/cluster.toml");
    let err = write_cluster_profile(&nested_bad, &ClusterProfile::default())
        .expect_err("saving under a file parent must fail");
    assert!(err.to_string().contains("failed to create"));

    // Target path is an existing directory -> atomic write fails
    let dir_target = tmpdir.path().join("dir-target");
    fs::create_dir_all(&dir_target).expect("dir target");
    let err = write_cluster_profile(&dir_target, &ClusterProfile::default())
        .expect_err("saving over a directory must fail");
    assert!(err.to_string().contains("failed to write"));

    for (label, dist) in [
        (
            "rdzv_port",
            DistributedProfile {
                rdzv_port: Some(0),
                ..DistributedProfile::default()
            },
        ),
        (
            "rdzv_port_base",
            DistributedProfile {
                rdzv_port_base: Some(0),
                ..DistributedProfile::default()
            },
        ),
        (
            "rdzv_port_span",
            DistributedProfile {
                rdzv_port_span: Some(0),
                ..DistributedProfile::default()
            },
        ),
    ] {
        let err = validate_distributed_profile(&dist).expect_err(label);
        assert!(
            err.to_string().contains("greater than zero"),
            "{label}: {err}"
        );
    }

    let mut bad_env_dist = DistributedProfile::default();
    bad_env_dist
        .env
        .insert("NCCL_DEBUG".into(), "INFO\nINJECTED=1".into());
    let err = validate_distributed_profile(&bad_env_dist).expect_err("newline in env value");
    assert!(err.to_string().contains("line breaks or null bytes"));

    let mut multiline_profile = ClusterProfile::default();
    multiline_profile.site.name = Some("cluster\nsecond".into());
    let err = validate_cluster_profile(&multiline_profile).expect_err("newline in site.name");
    assert!(err.to_string().contains("line breaks or null bytes"));
}

#[test]
fn cluster_diff_describes_mpi_version_and_bind_paths_discriminator() {
    let before = ClusterProfile {
        mpi_installations: vec![
            MpiInstallationProfile {
                name: "openmpi".into(),
                implementation: MpiImplementation::Openmpi,
                bin_dir: Some("/opt/ompi-a/bin".into()),
                ..MpiInstallationProfile::default()
            },
            MpiInstallationProfile {
                name: "openmpi".into(),
                implementation: MpiImplementation::Openmpi,
                version: Some("4.1.6".into()),
                mpi_types: vec!["pmix".into()],
                bin_dir: None,
                lib_dir: None,
                bind_paths: vec!["/opt/ompi:/opt/ompi:ro".into()],
                ..MpiInstallationProfile::default()
            },
        ],
        ..ClusterProfile::default()
    };
    let after = ClusterProfile {
        mpi_installations: vec![
            MpiInstallationProfile {
                name: "openmpi".into(),
                implementation: MpiImplementation::Openmpi,
                bin_dir: Some("/opt/ompi-a/bin".into()),
                ..MpiInstallationProfile::default()
            },
            MpiInstallationProfile {
                name: "openmpi".into(),
                implementation: MpiImplementation::Openmpi,
                version: Some("5.0.1".into()),
                mpi_types: vec!["pmix".into()],
                bin_dir: None,
                lib_dir: None,
                bind_paths: vec!["/opt/ompi:/opt/ompi:ro".into()],
                ..MpiInstallationProfile::default()
            },
        ],
        ..ClusterProfile::default()
    };
    let drift = diff_cluster_profiles(&before, &after, false);
    let change = drift
        .changes
        .iter()
        .find(|c| c.field.contains("openmpi@/opt/ompi:/opt/ompi:ro"))
        .expect("expected bind_paths discriminator");
    assert!(
        change.baseline.as_deref().unwrap_or("").contains("4.1.6")
            && change.probed.as_deref().unwrap_or("").contains("5.0.1"),
        "expected versions in diff description: {change:?}"
    );
}

#[test]
fn probe_parsing_handles_sparse_sinfo_scontrol_gres_and_tres_variants() {
    // Multiple rows for same partition where first has non-numeric nodes/cpus and duplicate GRES
    let sinfo = "\
gpu|up|02:00:00|N/A|N/A|gpu:a100:4|a100
gpu|up|02:00:00|2|64|gpu:a100:4,gpu:h100:2|h100
";
    let mut parts = parse_sinfo_partitions(sinfo);
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].nodes, Some(2));
    assert_eq!(parts[0].cpus_per_node, Some(64));
    assert_eq!(parts[0].gres.as_deref(), Some("gpu:a100:4,gpu:h100:2"));

    // scontrol merging: AllowQos=NONE, DefaultQOS, direct Gres=, and TRES variants
    let scontrol = "\
PartitionName=directgres AllowQos=NONE DefaultQOS=normal Gres=gpu:l40s:2
PartitionName=tresonly AllowQos=high TRES=cpu=64,,gres/gpu,gpu:a100=4,gpu:h100
";
    merge_scontrol_partitions(&mut parts, scontrol);
    let direct = parts
        .iter()
        .find(|p| p.name == "directgres")
        .expect("directgres");
    assert!(direct.qos.is_empty());
    assert_eq!(direct.default_qos.as_deref(), Some("normal"));
    assert_eq!(direct.gres.as_deref(), Some("gpu:l40s:2"));

    let tres = parts
        .iter()
        .find(|p| p.name == "tresonly")
        .expect("tresonly");
    assert_eq!(tres.qos, vec!["high".to_string()]);
    assert_eq!(tres.gres.as_deref(), Some("gpu,gpu:a100:4,gpu:h100"));
}

#[test]
fn probe_cluster_profile_discovers_intel_mpi_pmi2_env_roots_and_storage_hints() {
    let _lock = env_lock().lock().expect("env lock");
    let mut env_guard = ClusterEnvGuard::new();

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");

    write_executable(
        &bin_dir.join("sinfo"),
        "#!/bin/sh\necho 'gpu|up|1:00:00|1|32|64000|gpu:1|gpu'\n",
    );
    write_executable(
        &bin_dir.join("scontrol"),
        "#!/bin/sh\necho 'PartitionName=gpu DefaultQOS=normal'\n",
    );
    write_executable(
        &bin_dir.join("srun"),
        "#!/bin/sh\nif [ \"$1\" = \"--mpi=list\" ]; then echo 'srun: MPI types are...'; echo 'pmi2'; echo 'pmix'; else echo 'slurm 24.05.1'; fi\n",
    );
    write_executable(&bin_dir.join("sbatch"), "#!/bin/sh\necho 'slurm 24.05.1'\n");
    write_executable(&bin_dir.join("enroot"), "#!/bin/sh\necho 'enroot 3.4.1'\n");

    // Intel MPI root with bin/impi_info and lib/libpmi2.so
    let impi_root = tmpdir.path().join("opt/intel-mpi");
    fs::create_dir_all(impi_root.join("bin")).expect("impi bin");
    fs::create_dir_all(impi_root.join("lib")).expect("impi lib");
    write_executable(
        &impi_root.join("bin/impi_info"),
        "#!/bin/sh\necho 'Intel(R) MPI Library 2021.12.0'\n",
    );
    let pmi2_file = impi_root.join("lib/libpmi2.so");
    fs::write(&pmi2_file, b"elf").expect("libpmi2.so");

    // Unknown MPI root shared between MPI_HOME and MPI_DIR to test env discovery + dedup
    let custom_mpi = tmpdir.path().join("opt/custom-mpi");
    fs::create_dir_all(custom_mpi.join("bin")).expect("custom bin");

    // Extra bin dir on PATH with a second impi_info that exits non-zero (covers binary discovery + version failure)
    let path_impi_root = tmpdir.path().join("opt/path-impi");
    fs::create_dir_all(path_impi_root.join("bin")).expect("path impi bin");
    write_executable(&path_impi_root.join("bin/impi_info"), "#!/bin/sh\nexit 1\n");

    // Storage hint dir
    let scratch_dir = tmpdir.path().join("scratch-area");
    fs::create_dir_all(&scratch_dir).expect("scratch");

    let mut binaries = resolved_binaries(&bin_dir);
    binaries.srun = resolved_binary(bin_dir.join("srun"));

    // Case 1: explicit I_MPI_PMI_LIBRARY + I_MPI_ROOT + MPI_HOME/MPI_DIR + PATH impi_info + SCRATCH
    env_guard.set("I_MPI_ROOT", Some(impi_root.as_os_str()));
    env_guard.set("I_MPI_PMI_LIBRARY", Some(pmi2_file.as_os_str()));
    env_guard.set("MPI_HOME", Some(custom_mpi.as_os_str()));
    env_guard.set("MPI_DIR", Some(custom_mpi.as_os_str()));
    env_guard.set("EBROOTOPENMPI", None);
    env_guard.set("EBROOTMPICH", None);
    env_guard.set("SCRATCH", Some(scratch_dir.as_os_str()));
    let existing_path = env::var_os("PATH").unwrap_or_default();
    let new_path = env::join_paths(
        std::iter::once(path_impi_root.join("bin")).chain(env::split_paths(&existing_path)),
    )
    .expect("join PATH");
    env_guard.set("PATH", Some(&new_path));

    let profile = generate_cluster_profile(&binaries).profile;
    assert!(
        profile
            .shared_cache_paths
            .iter()
            .any(|p| p == &scratch_dir.display().to_string()),
        "expected SCRATCH in shared_cache_paths: {:?}",
        profile.shared_cache_paths
    );
    let impi = profile
        .mpi_installations
        .iter()
        .find(|i| {
            i.implementation == MpiImplementation::IntelMpi
                && i.bin_dir.as_deref() == Some(&impi_root.join("bin").display().to_string())
        })
        .expect("expected I_MPI_ROOT installation");
    assert_eq!(
        impi.pmi_library.as_deref(),
        Some(pmi2_file.display().to_string().as_str())
    );
    assert_eq!(
        impi.env.get("I_MPI_PMI_LIBRARY").map(String::as_str),
        Some(pmi2_file.display().to_string().as_str())
    );
    assert!(impi.version.is_some(), "expected parsed impi version");
    assert!(
        profile
            .mpi_installations
            .iter()
            .any(|i| i.implementation == MpiImplementation::IntelMpi
                && i.bin_dir.as_deref() == Some(&path_impi_root.join("bin").display().to_string())),
        "expected PATH impi_info installation"
    );
    let custom_count = profile
        .mpi_installations
        .iter()
        .filter(|i| i.implementation == MpiImplementation::Unknown)
        .count();
    assert_eq!(custom_count, 1, "MPI_HOME + MPI_DIR duplicate must dedup");

    // Case 2: discover libpmi2.so via LD_LIBRARY_PATH (without I_MPI_PMI_LIBRARY)
    env_guard.set("I_MPI_PMI_LIBRARY", None);
    env_guard.set("LD_LIBRARY_PATH", Some(impi_root.join("lib").as_os_str()));
    let profile2 = generate_cluster_profile(&binaries).profile;
    let impi2 = profile2
        .mpi_installations
        .iter()
        .find(|i| {
            i.implementation == MpiImplementation::IntelMpi
                && i.bin_dir.as_deref() == Some(&impi_root.join("bin").display().to_string())
        })
        .expect("expected I_MPI_ROOT installation in probe 2");
    assert_eq!(
        impi2.pmi_library.as_deref(),
        Some(pmi2_file.display().to_string().as_str())
    );

    // Case 3: missing libpmi2.so and missing impi_info binary in I_MPI_ROOT
    let empty_impi = tmpdir.path().join("opt/empty-impi");
    fs::create_dir_all(empty_impi.join("bin")).expect("empty impi bin");
    env_guard.set("I_MPI_ROOT", Some(empty_impi.as_os_str()));
    env_guard.set("LD_LIBRARY_PATH", Some(tmpdir.path().as_os_str()));
    let profile3 = generate_cluster_profile(&binaries).profile;
    let impi3 = profile3
        .mpi_installations
        .iter()
        .find(|i| {
            i.implementation == MpiImplementation::IntelMpi
                && i.bin_dir.as_deref() == Some(&empty_impi.join("bin").display().to_string())
        })
        .expect("expected empty impi installation");
    assert_eq!(impi3.version, None);

    assert_eq!(
        compatible_mpi_types_for_implementation(
            MpiImplementation::IntelMpi,
            &["pmi2".into(), "pmix".into()]
        ),
        vec!["pmi2".to_string()]
    );
}

#[test]
fn generate_cluster_profile_records_structured_incomplete_probes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Missing binaries fail every probe cleanly and populate structured flags.
    let missing_bins = resolved_binaries(&tmpdir.path().join("no-such-bin"));
    let generated = generate_cluster_profile(&missing_bins);
    assert!(generated.incomplete_probes.partitions);
    assert!(generated.incomplete_probes.slurm_version);
    assert!(generated.incomplete_probes.mpi_types);
}
