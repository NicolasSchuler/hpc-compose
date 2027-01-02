use std::collections::BTreeMap;
use std::path::Path;

use super::service;
use crate::planner::placement::resolved_rank_count;
use crate::planner::*;
use crate::spec::{
    CommandSpec, ComposeSpec, EnvironmentSpec, HostMpiConfig, MpiConfig, MpiType, PrepareSpec,
    RuntimeBackend, RuntimeConfig, ServicePlacementSpec, ServiceSlurmConfig, ServiceSpec,
    SlurmConfig,
};

#[test]
fn build_plan_rejects_empty_services_and_accepts_multi_node_single_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: None,
            slurm: SlurmConfig::default(),
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::new(),
        },
    )
    .expect_err("empty services");
    assert!(err.to_string().contains("at least one service"));

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: None,
            slurm: SlurmConfig {
                nodes: Some(2),
                ntasks_per_node: Some(4),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([("app".into(), service("redis:7"))]),
        },
    )
    .expect("multi node");
    assert_eq!(plan.slurm.allocation_nodes(), 2);
    assert_eq!(plan.ordered_services.len(), 1);
    assert_eq!(
        plan.ordered_services[0].placement.mode,
        ServicePlacementMode::Distributed
    );
    assert_eq!(plan.ordered_services[0].placement.nodes, 2);
    assert_eq!(plan.ordered_services[0].placement.ntasks_per_node, Some(4));
}

#[test]
fn build_plan_rejects_overlapping_full_allocation_services() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([
            (
                "a".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        nodes: Some(2),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "b".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        nodes: Some(2),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            ),
        ]),
    };

    let err = build_plan(&compose, spec).expect_err("overlapping distributed services");
    assert!(err.to_string().contains("overlap"));
}

#[test]
fn build_plan_accepts_disjoint_partitioned_services() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(8),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([
                (
                    "a".into(),
                    ServiceSpec {
                        slurm: ServiceSlurmConfig {
                            placement: Some(ServicePlacementSpec {
                                node_range: Some("0-3".into()),
                                ..ServicePlacementSpec::default()
                            }),
                            ..ServiceSlurmConfig::default()
                        },
                        ..service("redis:7")
                    },
                ),
                (
                    "b".into(),
                    ServiceSpec {
                        slurm: ServiceSlurmConfig {
                            placement: Some(ServicePlacementSpec {
                                node_range: Some("4-7".into()),
                                ..ServicePlacementSpec::default()
                            }),
                            ..ServiceSlurmConfig::default()
                        },
                        ..service("python:3.11-slim")
                    },
                ),
            ]),
        },
    )
    .expect("partitioned plan");

    let a = plan
        .ordered_services
        .iter()
        .find(|service| service.name == "a")
        .expect("a");
    let b = plan
        .ordered_services
        .iter()
        .find(|service| service.name == "b")
        .expect("b");
    assert_eq!(a.placement.mode, ServicePlacementMode::Partitioned);
    assert_eq!(a.placement.nodes, 4);
    assert_eq!(a.placement.node_indices, Some(vec![0, 1, 2, 3]));
    assert_eq!(b.placement.node_indices, Some(vec![4, 5, 6, 7]));
}

#[test]
fn plan_resolves_sparse_placement_with_start_index_and_exclude() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(8),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "workers".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_count: Some(3),
                            start_index: Some(2),
                            exclude: Some("3,5".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            )]),
        },
    )
    .expect("sparse placement");

    let workers = &plan.ordered_services[0];
    assert_eq!(workers.placement.mode, ServicePlacementMode::Partitioned);
    assert_eq!(workers.placement.nodes, 3);
    assert_eq!(workers.placement.node_indices, Some(vec![2, 4, 6]));
    assert_eq!(workers.placement.exclude_indices, vec![3, 5]);
}

#[test]
fn build_plan_resolves_node_percent_with_start_index_and_exclude() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(10),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "workers".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_percent: Some(50),
                            start_index: Some(2),
                            exclude: Some("3,7".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            )]),
        },
    )
    .expect("percent placement");

    let workers = &plan.ordered_services[0];
    assert_eq!(workers.placement.nodes, 4);
    assert_eq!(workers.placement.node_indices, Some(vec![2, 4, 5, 6]));
    assert_eq!(workers.placement.exclude_indices, vec![3, 7]);
}

#[test]
fn build_plan_rejects_start_index_outside_allocation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(2),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "app".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_count: Some(1),
                            start_index: Some(2),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            )]),
        },
    )
    .expect_err("start index out of allocation");
    assert!(
        err.to_string()
            .contains("start_index=2 is outside the 2 node allocation")
    );
}

#[test]
fn build_plan_rejects_node_count_when_start_index_leaves_too_few_nodes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(3),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "app".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_count: Some(2),
                            start_index: Some(2),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            )]),
        },
    )
    .expect_err("not enough eligible nodes");
    let text = err.to_string();
    assert!(text.contains("requests 2 node(s)"), "{text}");
    assert!(text.contains("only 1 eligible node(s)"), "{text}");
}

#[test]
fn build_plan_resolves_explicit_full_allocation_range_as_distributed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(4),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "trainer".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_range: Some("0-3".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            )]),
        },
    )
    .expect("full allocation placement");

    let trainer = &plan.ordered_services[0];
    assert_eq!(trainer.placement.mode, ServicePlacementMode::Distributed);
    assert_eq!(trainer.placement.nodes, 4);
    assert_eq!(trainer.placement.node_indices, None);
}

#[test]
fn build_plan_rejects_service_nodes_mismatch_with_explicit_placement() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(4),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "app".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        nodes: Some(2),
                        placement: Some(ServicePlacementSpec {
                            node_range: Some("0".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            )]),
        },
    )
    .expect_err("nodes mismatch");
    assert!(
        err.to_string()
            .contains("sets slurm.nodes=2 but slurm.placement resolves to 1 node"),
        "{err:#}"
    );
}

#[test]
fn build_plan_rejects_unknown_share_with_target_with_context() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(2),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "sidecar".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            share_with: Some("missing".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            )]),
        },
    )
    .expect_err("unknown share_with target");
    let text = format!("{err:#}");
    assert!(
        text.contains("service 'sidecar' slurm.placement.share_with references 'missing'"),
        "{text}"
    );
    assert!(text.contains("service 'missing' does not exist"), "{text}");
}

#[test]
fn build_plan_share_with_recomputes_task_geometry_for_sharer() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(4),
                ntasks: Some(8),
                ntasks_per_node: Some(2),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([
                (
                    "worker".into(),
                    ServiceSpec {
                        slurm: ServiceSlurmConfig {
                            placement: Some(ServicePlacementSpec {
                                node_range: Some("0-1".into()),
                                ..ServicePlacementSpec::default()
                            }),
                            ..ServiceSlurmConfig::default()
                        },
                        ..service("python:3.11-slim")
                    },
                ),
                (
                    "sidecar".into(),
                    ServiceSpec {
                        slurm: ServiceSlurmConfig {
                            ntasks: Some(1),
                            placement: Some(ServicePlacementSpec {
                                share_with: Some("worker".into()),
                                ..ServicePlacementSpec::default()
                            }),
                            ..ServiceSlurmConfig::default()
                        },
                        ..service("redis:7")
                    },
                ),
            ]),
        },
    )
    .expect("shared placement");

    let by_name = plan
        .ordered_services
        .iter()
        .map(|service| (service.name.as_str(), &service.placement))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(by_name["worker"].node_indices, Some(vec![0, 1]));
    assert_eq!(by_name["sidecar"].node_indices, Some(vec![0, 1]));
    assert_eq!(by_name["sidecar"].ntasks, Some(1));
    assert_eq!(by_name["sidecar"].ntasks_per_node, None);
    assert!(by_name["sidecar"].allow_overlap);
}

#[test]
fn plan_step_task_geometry_respects_service_overrides_before_allocation_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(6),
                ntasks: Some(24),
                ntasks_per_node: Some(4),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([
                (
                    "inherits".into(),
                    ServiceSpec {
                        slurm: ServiceSlurmConfig {
                            placement: Some(ServicePlacementSpec {
                                node_range: Some("0-1".into()),
                                ..ServicePlacementSpec::default()
                            }),
                            ..ServiceSlurmConfig::default()
                        },
                        ..service("alpine:3.20")
                    },
                ),
                (
                    "task_override".into(),
                    ServiceSpec {
                        slurm: ServiceSlurmConfig {
                            ntasks: Some(6),
                            placement: Some(ServicePlacementSpec {
                                node_range: Some("2-3".into()),
                                ..ServicePlacementSpec::default()
                            }),
                            ..ServiceSlurmConfig::default()
                        },
                        ..service("python:3.11-slim")
                    },
                ),
                (
                    "per_node_override".into(),
                    ServiceSpec {
                        slurm: ServiceSlurmConfig {
                            ntasks_per_node: Some(2),
                            placement: Some(ServicePlacementSpec {
                                node_range: Some("4-5".into()),
                                ..ServicePlacementSpec::default()
                            }),
                            ..ServiceSlurmConfig::default()
                        },
                        ..service("ubuntu:24.04")
                    },
                ),
            ]),
        },
    )
    .expect("task geometry plan");

    let by_name = plan
        .ordered_services
        .iter()
        .map(|service| (service.name.as_str(), &service.placement))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(by_name["inherits"].ntasks, Some(24));
    assert_eq!(by_name["inherits"].ntasks_per_node, Some(4));
    assert_eq!(by_name["task_override"].ntasks, Some(6));
    assert_eq!(by_name["task_override"].ntasks_per_node, None);
    assert_eq!(by_name["per_node_override"].ntasks, Some(24));
    assert_eq!(by_name["per_node_override"].ntasks_per_node, Some(2));
}

#[test]
fn single_node_steps_inherit_allocation_task_geometry() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    for (slurm, expected_ntasks, expected_per_node) in [
        (
            SlurmConfig {
                nodes: Some(1),
                ntasks: Some(4),
                ..SlurmConfig::default()
            },
            Some(4),
            None,
        ),
        (
            SlurmConfig {
                nodes: Some(1),
                ntasks_per_node: Some(3),
                ..SlurmConfig::default()
            },
            None,
            Some(3),
        ),
    ] {
        let plan = build_plan(
            &compose,
            ComposeSpec {
                version: None,
                secrets: BTreeMap::new(),
                runtime: RuntimeConfig::default(),
                name: Some("single-node".into()),
                slurm,
                modules: crate::spec::ModuleEnvSpec::default(),
                spack: None,
                environment: EnvironmentSpec::None,
                services: BTreeMap::from([("app".into(), service("alpine:3.20"))]),
            },
        )
        .expect("single-node plan");
        let placement = &plan.ordered_services[0].placement;
        assert_eq!(placement.ntasks, expected_ntasks);
        assert_eq!(placement.ntasks_per_node, expected_per_node);
    }
}

#[test]
fn service_step_cannot_exceed_explicit_allocation_resources() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("gpu-fit".into()),
            slurm: SlurmConfig {
                gpus: Some(1),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "app".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        gpus: Some(2),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("alpine:3.20")
                },
            )]),
        },
    )
    .expect_err("oversized GPU step");
    assert!(
        err.to_string()
            .contains("requests 2 GPUs, but the allocation requests only 1"),
        "{err:#}"
    );

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("task-fit".into()),
            slurm: SlurmConfig {
                ntasks: Some(2),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "app".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        ntasks: Some(4),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("alpine:3.20")
                },
            )]),
        },
    )
    .expect_err("oversized task step");
    assert!(
        err.to_string()
            .contains("resolves to 4 task(s), but the allocation requests only 2 task(s)"),
        "{err:#}"
    );
}

#[test]
fn multi_node_gres_is_compared_as_an_allocation_wide_gpu_total() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("gpu-fit".into()),
            slurm: SlurmConfig {
                nodes: Some(2),
                gres: Some("gpu:4".into()),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "app".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        gpus: Some(8),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("alpine:3.20")
                },
            )]),
        },
    )
    .expect("eight allocation-wide GPUs fit gpu:4 across two nodes");
    assert_eq!(plan.ordered_services[0].placement.nodes, 2);
}

#[test]
fn multi_node_service_gres_cannot_exceed_allocation_wide_gpus() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("gpu-fit".into()),
            slurm: SlurmConfig {
                nodes: Some(2),
                gpus: Some(8),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "app".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        gres: Some("gpu:5".into()),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("alpine:3.20")
                },
            )]),
        },
    )
    .expect_err("gpu:5 across two nodes exceeds eight allocation-wide GPUs");
    assert!(
        err.to_string()
            .contains("requests 10 GPUs, but the allocation requests only 8"),
        "{err:#}"
    );
}

#[test]
fn plan_rejects_missing_resource_profile_reference() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let err = build_plan_with_options(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                resources: Some("missing".into()),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([("app".into(), service("redis:7"))]),
        },
        PlanOptions::default(),
    )
    .expect_err("missing profile");

    assert!(
        err.to_string()
            .contains("references undefined resource profile 'missing'")
    );
}

#[test]
fn plan_resolves_cache_dir_with_missing_synthetic_spec_path_and_project_override() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project_dir = tmpdir.path().join("project");

    let explicit = build_plan_with_options(
        Path::new("synthetic/compose.yaml"),
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                cache_dir: Some("./cache".into()),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([("app".into(), service("redis:7"))]),
        },
        PlanOptions {
            project_dir_override: Some(project_dir.clone()),
            allow_missing_spec_path: true,
            ..PlanOptions::default()
        },
    )
    .expect("synthetic explicit cache plan");
    assert_eq!(explicit.project_dir, project_dir);
    assert_eq!(explicit.cache_dir, explicit.project_dir.join("cache"));

    let fallback = build_plan_with_options(
        Path::new("synthetic/compose.yaml"),
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig::default(),
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([("app".into(), service("redis:7"))]),
        },
        PlanOptions {
            cache_dir_default: Some(Path::new("/shared/cache").into()),
            project_dir_override: Some(project_dir),
            allow_missing_spec_path: true,
            ..PlanOptions::default()
        },
    )
    .expect("synthetic default cache plan");
    assert_eq!(fallback.cache_dir, Path::new("/shared/cache"));
}

#[test]
fn plan_rejects_service_nodes_mismatch_and_mpi_expected_rank_mismatch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let nodes_mismatch = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(4),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "app".into(),
            ServiceSpec {
                slurm: ServiceSlurmConfig {
                    nodes: Some(2),
                    placement: Some(ServicePlacementSpec {
                        node_range: Some("0".into()),
                        ..ServicePlacementSpec::default()
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err = build_plan(&compose, nodes_mismatch).expect_err("node mismatch");
    assert!(err.to_string().contains("resolves to 1 node"));

    let rank_mismatch = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "trainer".into(),
            ServiceSpec {
                slurm: ServiceSlurmConfig {
                    ntasks_per_node: Some(2),
                    mpi: Some(MpiConfig {
                        mpi_type: MpiType::new("pmix").expect("mpi type"),
                        profile: None,
                        implementation: None,
                        expected_ranks: Some(5),
                        host_mpi: None,
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("python:3.11-slim")
            },
        )]),
    };
    let err = build_plan(&compose, rank_mismatch).expect_err("rank mismatch");
    assert!(err.to_string().contains("expected_ranks=5"));
    assert!(err.to_string().contains("launches 4 rank"));
}

#[test]
fn rank_geometry_overflow_is_reported_instead_of_panicking_or_wrapping() {
    let result = std::panic::catch_unwind(|| {
        resolved_rank_count(&ServicePlacement {
            nodes: u32::MAX,
            ntasks: None,
            ntasks_per_node: Some(2),
            ..ServicePlacement::default()
        })
    });

    let result = result.expect("rank geometry validation must not panic");
    let err = result.expect_err("overflowing rank geometry must be rejected");
    assert!(
        err.to_string().contains("rank count") && err.to_string().contains("exceeds"),
        "{err:#}"
    );
}

#[test]
fn plan_normalizes_host_mpi_bind_paths_env_and_rejects_backend_prepare_conflicts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig::default(),
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "trainer".into(),
                ServiceSpec {
                    environment: EnvironmentSpec::Map(BTreeMap::from([(
                        "APP_ENV".into(),
                        "prod".into(),
                    )])),
                    slurm: ServiceSlurmConfig {
                        mpi: Some(MpiConfig {
                            mpi_type: MpiType::new("pmix").expect("mpi type"),
                            profile: None,
                            implementation: None,
                            expected_ranks: None,
                            host_mpi: Some(HostMpiConfig {
                                bind_paths: vec!["./mpi:/opt/mpi:ro".into()],
                                env: EnvironmentSpec::Map(BTreeMap::from([(
                                    "MPI_HOME".into(),
                                    "/opt/mpi".into(),
                                )])),
                            }),
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            )]),
        },
    )
    .expect("host mpi plan");
    let planned = &plan.ordered_services[0];
    assert_eq!(
        planned.environment,
        vec![
            ("APP_ENV".to_string(), "prod".to_string()),
            ("MPI_HOME".to_string(), "/opt/mpi".to_string()),
        ]
    );
    assert_eq!(
        planned.volumes,
        vec![format!(
            "{}:/opt/mpi:ro",
            plan.project_dir.join("mpi").display()
        )]
    );

    let host_prepare = ComposeSpec {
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
                prepare: Some(PrepareSpec {
                    commands: vec!["echo prepare".into()],
                    mounts: Vec::new(),
                    env: EnvironmentSpec::None,
                    root: true,
                }),
                ..service("ignored:latest")
            },
        )]),
    };
    let err = build_plan(&compose, host_prepare).expect_err("host prepare conflict");
    assert!(err.to_string().contains("image prepare"));
    assert!(err.to_string().contains("runtime.backend=host"));
}

#[test]
fn build_plan_resolves_percent_with_ceil_minimum_one() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let plan = build_plan(
        &compose,
        ComposeSpec {
            version: None,
            secrets: BTreeMap::new(),
            runtime: RuntimeConfig::default(),
            name: Some("demo".into()),
            slurm: SlurmConfig {
                nodes: Some(8),
                ..SlurmConfig::default()
            },
            modules: crate::spec::ModuleEnvSpec::default(),
            spack: None,
            environment: EnvironmentSpec::None,
            services: BTreeMap::from([(
                "workers".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_percent: Some(60),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            )]),
        },
    )
    .expect("percent plan");

    let workers = &plan.ordered_services[0];
    assert_eq!(workers.placement.nodes, 5);
    assert_eq!(workers.placement.node_indices, Some(vec![0, 1, 2, 3, 4]));
}

#[test]
fn build_plan_rejects_accidental_overlap_unless_allowed_or_shared() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let overlapping = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(8),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([
            (
                "a".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_range: Some("0-3".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "b".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_range: Some("3-5".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            ),
        ]),
    };
    let err = build_plan(&compose, overlapping).expect_err("overlap");
    assert!(err.to_string().contains("overlap"));

    let allowed = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(8),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([
            (
                "a".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_range: Some("0-3".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "b".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_range: Some("3-5".into()),
                            allow_overlap: true,
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            ),
        ]),
    };
    build_plan(&compose, allowed).expect("overlap allowed");

    let shared = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(8),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([
            (
                "ps".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            share_with: Some("workers".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "workers".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            node_range: Some("2-5".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            ),
        ]),
    };
    let plan = build_plan(&compose, shared).expect("share placement");
    let ps = plan
        .ordered_services
        .iter()
        .find(|service| service.name == "ps")
        .expect("ps");
    let workers = plan
        .ordered_services
        .iter()
        .find(|service| service.name == "workers")
        .expect("workers");
    assert_eq!(ps.placement.node_indices, workers.placement.node_indices);
}

#[test]
fn build_plan_rejects_invalid_partitioned_placements() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let out_of_bounds = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "a".into(),
            ServiceSpec {
                slurm: ServiceSlurmConfig {
                    placement: Some(ServicePlacementSpec {
                        node_range: Some("0-2".into()),
                        ..ServicePlacementSpec::default()
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err = build_plan(&compose, out_of_bounds).expect_err("out of bounds");
    assert!(err.to_string().contains("only has 2 node"));

    let empty_after_exclude = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([(
            "a".into(),
            ServiceSpec {
                slurm: ServiceSlurmConfig {
                    placement: Some(ServicePlacementSpec {
                        node_range: Some("0-1".into()),
                        exclude: Some("0-1".into()),
                        ..ServicePlacementSpec::default()
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err = build_plan(&compose, empty_after_exclude).expect_err("empty placement");
    assert!(err.to_string().contains("empty node set"));

    let cycle = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        runtime: RuntimeConfig::default(),
        name: Some("demo".into()),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        services: BTreeMap::from([
            (
                "a".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            share_with: Some("b".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "b".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        placement: Some(ServicePlacementSpec {
                            share_with: Some("a".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            ),
        ]),
    };
    let err = build_plan(&compose, cycle).expect_err("share cycle");
    let err_text = format!("{err:#}");
    assert!(err_text.contains("cycle"), "{err_text}");
}
