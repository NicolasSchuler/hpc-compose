use proptest::prelude::*;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::service;
use crate::planner::normalize::{
    build_execution, build_prepare_plan, normalize_image, normalize_mount,
};
use crate::planner::placement::parse_node_index_expr;
use crate::planner::*;
use crate::spec::{
    CommandSpec, ComposeSpec, DependsOnSpec, EnvironmentSpec, HostMpiConfig, MpiConfig, MpiType,
    PrepareSpec, ReadinessSpec, ResourceProfile, RuntimeBackend, RuntimeConfig, ServiceHookContext,
    ServiceHookSpec, ServiceSlurmConfig, ServiceSpec, SlurmConfig,
};

#[test]
fn resource_profile_defaults_preserve_explicit_slurm_values() {
    let mut services = BTreeMap::new();
    services.insert("app".to_string(), service("alpine:latest"));

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "gpu-small".to_string(),
        ResourceProfile {
            partition: Some("gpu".to_string()),
            mem: Some("16G".to_string()),
            gpus: Some(1),
            cpus_per_task: Some(4),
            ..ResourceProfile::default()
        },
    );

    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        name: Some("profile-demo".to_string()),
        runtime: RuntimeConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        slurm: SlurmConfig {
            resources: Some("gpu-small".to_string()),
            mem: Some("32G".to_string()),
            ..SlurmConfig::default()
        },
        services,
    };

    let plan = build_plan_with_options(
        Path::new("."),
        spec,
        PlanOptions {
            resource_profiles: profiles,
            ..PlanOptions::default()
        },
    )
    .expect("plan");

    assert_eq!(plan.slurm.partition.as_deref(), Some("gpu"));
    assert_eq!(plan.slurm.gpus, Some(1));
    assert_eq!(plan.slurm.cpus_per_task, Some(4));
    assert_eq!(plan.slurm.mem.as_deref(), Some("32G"));
}

#[test]
fn resource_profile_defaults_include_new_resource_fields() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let mut profiles = BTreeMap::new();
    profiles.insert(
        "accelerated".to_string(),
        ResourceProfile {
            // --gpus-per-node excludes a GPU gres, so carry another resource.
            gres: Some("nvme:1".into()),
            gpus_per_node: Some(2),
            gpus_per_task: Some(1),
            cpus_per_gpu: Some(8),
            mem_per_gpu: Some("24G".into()),
            gpu_bind: Some("closest".into()),
            // srun rejects hint with a cpu_bind type; verbose reporting is allowed.
            cpu_bind: Some("verbose".into()),
            mem_bind: Some("local".into()),
            distribution: Some("block:block".into()),
            hint: Some("nomultithread".into()),
            constraint: Some("a100".into()),
            ..ResourceProfile::default()
        },
    );

    let plan = build_plan_with_options(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                resources: Some("accelerated".into()),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([("app".into(), service("redis:7"))]),
        },
        PlanOptions {
            resource_profiles: profiles,
            ..PlanOptions::default()
        },
    )
    .expect("profile defaults");

    assert_eq!(plan.slurm.gres.as_deref(), Some("nvme:1"));
    assert_eq!(plan.slurm.gpus_per_node, Some(2));
    assert_eq!(plan.slurm.gpus_per_task, Some(1));
    assert_eq!(plan.slurm.cpus_per_gpu, Some(8));
    assert_eq!(plan.slurm.mem_per_gpu.as_deref(), Some("24G"));
    assert_eq!(plan.slurm.gpu_bind.as_deref(), Some("closest"));
    assert_eq!(plan.slurm.cpu_bind.as_deref(), Some("verbose"));
    assert_eq!(plan.slurm.mem_bind.as_deref(), Some("local"));
    assert_eq!(plan.slurm.distribution.as_deref(), Some("block:block"));
    assert_eq!(plan.slurm.hint.as_deref(), Some("nomultithread"));
    assert_eq!(plan.slurm.constraint.as_deref(), Some("a100"));
}

proptest! {
    #[test]
    fn property_node_ranges_resolve_to_sorted_in_range_sets(
        allocation_nodes in 1u32..32,
        raw_start in 0u32..64,
        raw_width in 0u32..64,
    ) {
        let start = raw_start % allocation_nodes;
        let width = raw_width % (allocation_nodes - start);
        let end = start + width;
        let expr = if start == end {
            start.to_string()
        } else {
            format!("{start}-{end}")
        };
        let indices = parse_node_index_expr(&expr, allocation_nodes, "placement").expect("indices");
        prop_assert!(!indices.is_empty());
        prop_assert!(indices.windows(2).all(|pair| pair[0] < pair[1]));
        prop_assert!(indices.iter().all(|index| *index < allocation_nodes));
        prop_assert_eq!(indices.first().copied(), Some(start));
        prop_assert_eq!(indices.last().copied(), Some(end));
    }

    #[test]
    fn property_topological_order_places_dependencies_first(service_count in 1usize..8) {
        let mut services = BTreeMap::new();
        for index in 0..service_count {
            let name = format!("s{index}");
            let mut spec = service("redis:7");
            if index > 0 {
                spec.depends_on = DependsOnSpec::List(vec![format!("s{}", index - 1)]);
            }
            services.insert(name, spec);
        }
        let spec = ComposeSpec {
        version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig::default(),
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services,
            };
        let plan = build_plan(Path::new("."), spec).expect("plan");
        let positions = plan
            .ordered_services
            .iter()
            .enumerate()
            .map(|(index, service)| (service.name.clone(), index))
            .collect::<BTreeMap<_, _>>();
        for index in 1..service_count {
            let dependent = positions[&format!("s{index}")];
            let dependency = positions[&format!("s{}", index - 1)];
            prop_assert!(dependency < dependent);
        }
    }
}

#[test]
fn bare_images_normalize_to_docker_uri() {
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([("redis".into(), service("redis:7"))]),
    };
    let plan = build_plan(Path::new("."), spec).expect("plan");
    assert_eq!(
        plan.ordered_services[0].image,
        ImageSource::Remote("docker://redis:7".into())
    );
}

#[test]
fn host_backend_allows_command_without_image() {
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "app".into(),
            ServiceSpec {
                image: None,
                command: Some(CommandSpec::String("module list".into())),
                ..service("ignored:latest")
            },
        )]),
    };

    let plan = build_plan(Path::new("."), spec).expect("host plan");
    assert_eq!(plan.ordered_services[0].image, ImageSource::Host);
}

#[test]
fn host_backend_rejects_service_volumes() {
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "app".into(),
            ServiceSpec {
                image: None,
                command: Some(CommandSpec::String("/bin/true".into())),
                volumes: vec!["./app:/workspace".into()],
                ..service("ignored:latest")
            },
        )]),
    };

    let err = build_plan(Path::new("."), spec).expect_err("host volumes");
    assert!(err.to_string().contains("volumes"));
    assert!(err.to_string().contains("runtime.backend=host"));
}

#[test]
fn host_backend_rejects_host_mpi_bind_paths() {
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "app".into(),
            ServiceSpec {
                image: None,
                command: Some(CommandSpec::String("/bin/true".into())),
                slurm: ServiceSlurmConfig {
                    mpi: Some(MpiConfig {
                        mpi_type: MpiType::new("pmix").expect("mpi type"),
                        profile: None,
                        implementation: None,
                        expected_ranks: None,
                        host_mpi: Some(HostMpiConfig {
                            bind_paths: vec!["/opt/mpi:/opt/mpi:ro".into()],
                            env: EnvironmentSpec::None,
                        }),
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("ignored:latest")
            },
        )]),
    };

    let err = build_plan(Path::new("."), spec).expect_err("host mpi binds");
    assert!(err.to_string().contains("host_mpi.bind_paths"));
    assert!(err.to_string().contains("runtime.backend=host"));
}

#[test]
fn non_pyxis_backends_accept_sif_and_reject_sqsh() {
    let project = Path::new("/tmp/project");
    let source = normalize_image(
        Some("./image.sif"),
        RuntimeBackend::Apptainer,
        project,
        "app",
    )
    .expect("sif image");
    assert!(matches!(source, ImageSource::LocalSif(path) if path.ends_with("image.sif")));

    let err = normalize_image(
        Some("./image.sqsh"),
        RuntimeBackend::Apptainer,
        project,
        "app",
    )
    .expect_err("sqsh rejected");
    assert!(
        err.to_string()
            .contains("expects a remote image or local .sif")
    );
}

#[test]
fn read_only_volume_mode_is_preserved() {
    let mount = normalize_mount("./data:/data:ro", Path::new("/tmp/project")).expect("mount");
    assert_eq!(mount, "/tmp/project/data:/data:ro");
}

#[test]
fn mount_whitespace_is_normalized_consistently_between_validation_and_planning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let spec_with_mount = |mount: &str| ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "app".into(),
            ServiceSpec {
                volumes: vec![mount.into()],
                ..service("redis:7")
            },
        )]),
    };

    let preserved = " ./data :/workspace/data ";
    let mut validation_copy = spec_with_mount(preserved);
    validation_copy
        .validate()
        .expect("validation trims components for its checks");
    let plan = build_plan(&compose, spec_with_mount(preserved)).expect("plan mount");
    assert_eq!(
        plan.ordered_services[0].volumes,
        vec![format!(
            "{}/data:/workspace/data",
            plan.project_dir.display()
        )]
    );

    let leading_container_whitespace = "./data: /workspace/data";
    let mut validation_copy = spec_with_mount(leading_container_whitespace);
    validation_copy
        .validate()
        .expect("validation accepts a trimmed absolute container path");
    let plan = build_plan(&compose, spec_with_mount(leading_container_whitespace))
        .expect("planner uses the same trimmed mount components as validation");
    assert_eq!(
        plan.ordered_services[0].volumes,
        vec![format!(
            "{}/data:/workspace/data",
            plan.project_dir.display()
        )]
    );
}

#[test]
fn build_execution_rejects_ambiguous_mixed_forms() {
    let result = build_execution(
        Some(&CommandSpec::Vec(vec!["/bin/app".into()])),
        Some(&CommandSpec::String("serve".into())),
        None,
        None,
        "app",
    );
    assert!(result.is_err());
}

#[test]
fn build_execution_rejects_exec_form_starting_with_an_option() {
    // Regression: argv ['-N', '2', 'hostname'] rendered as 'srun ... -N 2 hostname',
    // so srun took the user's command as its own options.
    let err = build_execution(
        None,
        Some(&CommandSpec::Vec(vec![
            "-N".into(),
            "2".into(),
            "hostname".into(),
        ])),
        None,
        None,
        "app",
    )
    .expect_err("leading option in exec form");
    assert!(
        err.to_string()
            .contains("srun would parse as its own option")
    );

    // Shell form and a working_dir wrapper put /bin/sh first, so they stay valid.
    assert!(
        build_execution(
            None,
            Some(&CommandSpec::String("-x".into())),
            None,
            None,
            "app"
        )
        .is_ok()
    );
}

#[test]
fn build_execution_allows_exec_form() {
    let execution = build_execution(
        Some(&CommandSpec::Vec(vec!["/bin/app".into()])),
        Some(&CommandSpec::Vec(vec![
            "serve".into(),
            "--port".into(),
            "8080".into(),
        ])),
        None,
        None,
        "app",
    )
    .expect("exec");

    assert_eq!(
        execution,
        ExecutionSpec::Exec(vec![
            "/bin/app".into(),
            "serve".into(),
            "--port".into(),
            "8080".into()
        ])
    );
}

#[test]
fn working_dir_requires_explicit_command() {
    let result = build_execution(None, None, None, Some("/work"), "app");
    assert!(result.is_err());
}

#[test]
fn container_hooks_require_explicit_command_or_entrypoint() {
    let mut app = service("redis:7");
    app.slurm.prologue = Some(ServiceHookSpec {
        context: ServiceHookContext::Container,
        script: "echo prepare".into(),
    });
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([("app".into(), app)]),
    };

    let err = build_plan(Path::new("."), spec).expect_err("image default cannot be wrapped");
    assert!(err.to_string().contains("container-context"));
    assert!(err.to_string().contains("command or entrypoint"));
}

#[test]
fn prepare_mounts_force_rebuild() {
    let spec = PrepareSpec {
        commands: vec!["echo hello".into()],
        mounts: vec!["./data:/data".into()],
        env: EnvironmentSpec::None,
        root: true,
    };
    let prepare = build_prepare_plan(spec, Path::new("/tmp/project"), "svc", "x-runtime.prepare")
        .expect("prepare");
    assert!(prepare.force_rebuild);
    assert_eq!(prepare.mounts, vec!["/tmp/project/data:/data"]);
}

#[test]
fn topo_sort_orders_dependencies() {
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([
            (
                "app".into(),
                ServiceSpec {
                    depends_on: DependsOnSpec::List(vec!["redis".into()]),
                    ..service("redis:7")
                },
            ),
            ("redis".into(), service("redis:7")),
        ]),
    };

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let plan = build_plan(&compose, spec).expect("plan");
    let names = plan
        .ordered_services
        .iter()
        .map(|svc| svc.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["redis", "app"]);
}

#[test]
fn build_plan_rejects_reserved_runtime_mount_destination() {
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "app".into(),
            ServiceSpec {
                volumes: vec!["./data:/hpc-compose/job".into()],
                ..service("redis:7")
            },
        )]),
    };

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let err = build_plan(&compose, spec).expect_err("reserved mount");
    assert!(
        err.to_string()
            .contains("reserved runtime mount destination")
    );
    assert!(err.to_string().contains("/hpc-compose/job"));
}

#[test]
fn plan_resolves_equivalent_volume_mpi_and_automatic_destinations() {
    let dir = tempfile::tempdir().unwrap();
    let compose = dir.path().join("compose.yaml");
    let plan_for = |volume: &str, scratch: &str, enabled: bool| {
        std::fs::write(
            &compose,
            format!(
                r#"
slurm:
  resume: {{path: /shared/checkpoints}}
  scratch: {{base: /shared/work, mount: "{scratch}"}}
services:
  worker:
    image: alpine:3.20
    volumes: ["{volume}"]
    slurm:
      scratch: {{enabled: {enabled}}}
      mpi:
        type: pmix
        host_mpi:
          bind_paths: ["/opt/libs:/opt/other/../mpi:ro"]
"#
            ),
        )
        .unwrap();
        build_plan(&compose, ComposeSpec::load(&compose)?)
    };
    for (volume, destination) in [
        ("/shared/data:/hpc-compose//./job/", "/hpc-compose/job"),
        (
            "/shared/data:/other/../hpc-compose/resume:ro",
            "/hpc-compose/resume",
        ),
        ("/shared/data:/work/./", "/work"),
        ("/opt/different:/opt/mpi/", "/opt/mpi"),
        ("/opt/libs:/opt/mpi:rw", "/opt/mpi"),
    ] {
        let error = plan_for(volume, "/tmp/../work/", true).unwrap_err();
        assert!(error.to_string().contains(destination), "{error:#}");
    }
    let error = plan_for("/data:/data", "/hpc-compose//job/", true).unwrap_err();
    assert!(error.to_string().contains("scratch.mount"), "{error:#}");
    let plan = plan_for("/opt/libs:/opt//mpi/.:ro", "/tmp/../work/", true).unwrap();
    assert_eq!(plan.slurm.scratch.unwrap().mount, "/work");
    assert_eq!(plan.ordered_services[0].volumes, ["/opt/libs:/opt/mpi:ro"]);
    let opted_out = plan_for("/input:/work/", "/work/.", false).unwrap();
    assert_eq!(opted_out.ordered_services[0].volumes[0], "/input:/work");
}

#[test]
fn cache_dir_policy_flags_tmp() {
    assert_eq!(
        cache_path_policy_issue(Path::new("/tmp/hpc-compose")),
        Some(
            "slurm.cache_dir resolves to '/tmp/hpc-compose', which is typically node-local and not shared; choose a shared filesystem path instead"
                .to_string()
        )
    );
    assert_eq!(cache_path_policy_issue(Path::new("/shared/cache")), None);
}

#[test]
fn runtime_root_policy_flags_node_local_override() {
    assert_eq!(
        runtime_root_policy_issue(Path::new("/tmp/runs")),
        Some(
            "slurm.runtime_root resolves to '/tmp/runs', which is typically node-local and not shared; choose a shared filesystem path so per-job logs and state stay visible from compute nodes"
                .to_string()
        )
    );
    assert_eq!(runtime_root_policy_issue(Path::new("/shared/runs")), None);
}

#[test]
fn registry_host_defaults_to_docker_hub_for_bare_refs() {
    assert_eq!(
        registry_host_for_remote("docker://redis:7"),
        "registry-1.docker.io"
    );
    assert_eq!(
        registry_host_for_remote("docker://python:3.11-slim"),
        "registry-1.docker.io"
    );
    assert_eq!(
        registry_host_for_remote("docker://library/redis:7"),
        "registry-1.docker.io"
    );
}

#[test]
fn registry_host_extracts_explicit_registry_hosts() {
    assert_eq!(
        registry_host_for_remote("docker://ghcr.io/ggerganov/llama.cpp:server-cuda"),
        "ghcr.io"
    );
    assert_eq!(
        registry_host_for_remote("docker://registry.scc.kit.edu#proj/app:latest"),
        "registry.scc.kit.edu"
    );
    assert_eq!(
        registry_host_for_remote("docker://localhost:5000/app:latest"),
        "localhost:5000"
    );
}

#[test]
fn readiness_is_cloned_into_plan() {
    let mut svc = service("redis:7");
    svc.readiness = Some(ReadinessSpec::Sleep {
        duration: crate::spec::SpecDuration(5),
    });
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([("redis".into(), svc)]),
    };
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let plan = build_plan(&compose, spec).expect("plan");
    assert_eq!(
        plan.ordered_services[0].readiness,
        Some(ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(5)
        })
    );
}

#[test]
fn pyxis_backend_rejects_local_sif_image() {
    let err = normalize_image(
        Some("./image.sif"),
        RuntimeBackend::Pyxis,
        Path::new("/tmp/project"),
        "app",
    )
    .expect_err("pyxis must reject a local .sif image");
    let msg = err.to_string();
    assert!(
        msg.contains("runtime.backend=pyxis expects a remote image"),
        "unexpected: {msg}"
    );
}

#[test]
fn mount_rejects_unsupported_mode() {
    let err = normalize_mount("./data:/data:rx", Path::new("/tmp/project"))
        .expect_err("unsupported mode rejected");
    let msg = err.to_string();
    assert!(
        msg.contains("unsupported mode") && msg.contains("use ro or rw"),
        "unexpected: {msg}"
    );
}

#[test]
fn prepare_mount_errors_preserve_planner_diagnostics() {
    let cases = [
        (
            "./data:/data:rx",
            "mount './data:/data:rx' uses unsupported mode 'rx'; use ro or rw",
        ),
        (
            "./data:relative/path",
            "mount './data:relative/path' container path must be absolute",
        ),
        (
            " :/data",
            "mount ' :/data' must use non-empty host and container paths",
        ),
        (
            "./data: ",
            "mount './data: ' must use non-empty host and container paths",
        ),
    ];

    for (mount, expected) in cases {
        let err = build_prepare_plan(
            PrepareSpec {
                commands: vec!["echo prepare".into()],
                mounts: vec![mount.into()],
                env: EnvironmentSpec::None,
                root: false,
            },
            Path::new("/tmp/project"),
            "svc",
            "x-runtime.prepare",
        )
        .expect_err("invalid prepare mount");
        assert_eq!(err.to_string(), expected);
    }
}

#[test]
fn prepare_mounts_defensively_reject_nul_bytes() {
    let err = build_prepare_plan(
        PrepareSpec {
            commands: vec!["echo prepare".into()],
            mounts: vec!["./da\0ta:/workspace/da\0ta".into()],
            env: EnvironmentSpec::None,
            root: false,
        },
        Path::new("/tmp/project"),
        "svc",
        "x-runtime.prepare",
    )
    .expect_err("prepare mount NUL must be rejected even after spec validation");
    assert_eq!(
        err.to_string(),
        "mount './da\0ta:/workspace/da\0ta' must not contain null bytes"
    );
}

#[test]
fn prepare_mount_whitespace_is_normalized() {
    let prepare = build_prepare_plan(
        PrepareSpec {
            commands: vec!["echo prepare".into()],
            mounts: vec![" ./data : /workspace/data ".into()],
            env: EnvironmentSpec::None,
            root: false,
        },
        Path::new("/tmp/project"),
        "svc",
        "x-runtime.prepare",
    )
    .expect("whitespace-normalized prepare mount");

    assert_eq!(prepare.mounts, vec!["/tmp/project/data:/workspace/data"]);
}

#[test]
fn mount_rejects_relative_container_path() {
    let err = normalize_mount("./data:relative/path", Path::new("/tmp/project"))
        .expect_err("relative container path rejected");
    assert!(
        err.to_string().contains("container path must be absolute"),
        "unexpected: {err}"
    );
}

#[test]
fn mount_rejects_empty_components() {
    let err =
        normalize_mount(" :/data", Path::new("/tmp/project")).expect_err("empty host rejected");
    assert!(
        err.to_string()
            .contains("non-empty host and container paths"),
        "unexpected: {err}"
    );
}

#[test]
fn registry_host_handles_colon_host_without_dot() {
    assert_eq!(
        registry_host_for_remote("docker://myhost:5000/app:latest"),
        "myhost:5000"
    );
}

#[test]
fn build_plan_with_explicit_home_dir_expands_home_and_cache_purely() {
    let mut services = BTreeMap::new();
    let mut app = service("~/images/app.sqsh");
    app.volumes = vec!["~/data:/data:ro".into(), "~:/home:rw".into()];
    services.insert("app".to_string(), app);

    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        name: Some("explicit-home".to_string()),
        runtime: RuntimeConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        slurm: SlurmConfig::default(),
        services,
    };

    let plan = build_plan_with_options(
        Path::new("synthetic/compose.yaml"),
        spec,
        PlanOptions {
            allow_missing_spec_path: true,
            project_dir_override: Some(PathBuf::from("/work/project")),
            home_dir: Some(PathBuf::from("/explicit/home")),
            ..PlanOptions::default()
        },
    )
    .expect("plan with explicit home dir");

    assert_eq!(
        plan.cache_dir,
        PathBuf::from("/explicit/home/.cache/hpc-compose")
    );
    assert_eq!(
        plan.ordered_services[0].image,
        ImageSource::LocalSqsh(PathBuf::from("/explicit/home/images/app.sqsh"))
    );
    assert_eq!(
        plan.ordered_services[0].volumes,
        vec![
            "/explicit/home/data:/data:ro".to_string(),
            "/explicit/home:/home:rw".to_string(),
        ]
    );
}

#[test]
fn normalize_mount_preserves_current_and_parent_relative_host_paths() {
    assert_eq!(
        normalize_mount(".:/workspace", Path::new(".")).expect("current dir mount"),
        ".:/workspace"
    );
    assert_eq!(
        normalize_mount("./.:/workspace:ro", Path::new(".")).expect("nested dot mount"),
        ".:/workspace:ro"
    );
    assert_eq!(
        normalize_mount("../shared:/shared", Path::new(".")).expect("parent dir mount"),
        "../shared:/shared"
    );
    assert_eq!(
        normalize_mount("../../shared/data:/data", Path::new(".")).expect("grandparent mount"),
        "../../shared/data:/data"
    );
    assert_eq!(
        normalize_mount("../shared:/shared", Path::new("sub")).expect("cancels relative segment"),
        "shared:/shared"
    );
    assert_eq!(
        normalize_mount("../shared:/shared", Path::new("/repo/sub")).expect("absolute parent"),
        "/repo/shared:/shared"
    );
    assert_eq!(
        normalize_mount(".:/workspace", Path::new("/repo")).expect("absolute dot"),
        "/repo:/workspace"
    );
}

#[test]
fn normalize_runtime_mounts_normalizes_scratch_destination_before_collision_checks() {
    let volumes = vec!["./tmp:/scratch".to_string()];
    for raw_scratch in ["/scratch/", "/scratch/.", "/work/../scratch/"] {
        let err = normalize_runtime_mounts(
            "app",
            &volumes,
            Path::new("/repo"),
            None,
            false,
            Some(raw_scratch),
        )
        .expect_err("unnormalized scratch mount must still collide with explicit volume");
        assert!(
            err.to_string()
                .contains("reserved runtime mount destination '/scratch'"),
            "scratch={raw_scratch}: unexpected error: {err}"
        );
    }

    let err = normalize_runtime_mounts(
        "app",
        &[],
        Path::new("/repo"),
        None,
        false,
        Some("/hpc-compose/job/"),
    )
    .expect_err("unnormalized scratch mount must collide with job dir");
    assert!(
        err.to_string()
            .contains("reserved runtime mount destination '/hpc-compose/job'"),
        "unexpected error: {err}"
    );

    let err = normalize_runtime_mounts(
        "app",
        &[],
        Path::new("/repo"),
        None,
        true,
        Some("/hpc-compose/resume/."),
    )
    .expect_err("unnormalized scratch mount must collide with resume dir");
    assert!(
        err.to_string()
            .contains("reserved runtime mount destination '/hpc-compose/resume'"),
        "unexpected error: {err}"
    );

    let safe = vec!["./data:/data".to_string()];
    let normalized = normalize_runtime_mounts(
        "app",
        &safe,
        Path::new("/repo"),
        None,
        true,
        Some("/scratch/"),
    )
    .expect("non-colliding volume allowed");
    assert_eq!(normalized, vec!["/repo/data:/data"]);
}

#[test]
fn wrap_composes_across_exec_shell_script_working_dir_and_rejects_image_default() {
    let wrap_argv = vec![
        "nsys".to_string(),
        "profile".to_string(),
        "--trace=cuda,nvtx".to_string(),
    ];
    let err = build_execution(None, None, Some(&wrap_argv), None, "trainer")
        .expect_err("ImageDefault + wrap must fail");
    assert!(
        err.to_string()
            .contains("sets wrap without an explicit command, entrypoint, or script"),
        "unexpected error: {err}"
    );

    let exec_wrapped = build_execution(
        None,
        Some(&CommandSpec::Vec(vec!["python".into(), "train.py".into()])),
        Some(&wrap_argv),
        None,
        "trainer",
    )
    .expect("wrap exec form");
    assert_eq!(
        exec_wrapped,
        ExecutionSpec::Exec(vec![
            "nsys".into(),
            "profile".into(),
            "--trace=cuda,nvtx".into(),
            "python".into(),
            "train.py".into(),
        ])
    );

    let shell_wrapped = build_execution(
        None,
        Some(&CommandSpec::String("python train.py --epochs 10".into())),
        Some(&wrap_argv),
        Some("/work"),
        "trainer",
    )
    .expect("wrap shell form with working_dir");
    assert_eq!(
        shell_wrapped,
        ExecutionSpec::Exec(vec![
            "nsys".into(),
            "profile".into(),
            "--trace=cuda,nvtx".into(),
            "/bin/sh".into(),
            "-lc".into(),
            "python train.py --epochs 10".into(),
        ])
    );
    let rendered_argv = crate::render::execution_argv(&shell_wrapped, Some("/work"));
    assert_eq!(rendered_argv[0], "/bin/sh");
    assert_eq!(rendered_argv[2], "cd \"$1\" && shift && exec \"$@\"");
    assert_eq!(rendered_argv[4], "/work");
    assert_eq!(rendered_argv[5], "nsys");
    assert_eq!(rendered_argv[8], "/bin/sh");
    assert_eq!(rendered_argv[10], "python train.py --epochs 10");
}

#[test]
fn wrap_renders_cleanly_across_all_four_runtime_backends() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for (backend, image_line) in [
        ("pyxis", "image: python:3.11-slim"),
        ("apptainer", "image: python:3.11-slim"),
        ("singularity", "image: python:3.11-slim"),
        ("host", ""),
    ] {
        let compose = tmpdir.path().join(format!("compose-{backend}.yaml"));
        std::fs::write(
            &compose,
            format!(
                "runtime:\n  backend: {backend}\nservices:\n  app:\n    {image_line}\n    command: [\"python\", \"train.py\"]\n    wrap: \"/opt/nvidia/bin/nsys profile --trace=cuda,nvtx -o '/hpc-compose/job/my run'\"\n"
            ),
        )
        .expect("write compose");
        let spec = ComposeSpec::load(&compose).expect("load spec");
        let plan = build_plan(&compose, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        assert_eq!(
            runtime_plan.ordered_services[0].wrap.as_deref(),
            Some(
                [
                    "/opt/nvidia/bin/nsys".to_string(),
                    "profile".to_string(),
                    "--trace=cuda,nvtx".to_string(),
                    "-o".to_string(),
                    "/hpc-compose/job/my run".to_string(),
                ]
                .as_slice()
            )
        );
        let script = crate::render::render_script(&runtime_plan).expect("render script");
        assert!(
            script.contains("/opt/nvidia/bin/nsys")
                && script.contains("--trace=cuda,nvtx")
                && script.contains("'/hpc-compose/job/my run'")
                && script.contains("python")
                && script.contains("train.py"),
            "backend {backend} rendered unexpected script:\n{script}"
        );
    }
}
