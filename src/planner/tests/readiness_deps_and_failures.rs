use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::service;
use crate::planner::deps::topo_sort;
use crate::planner::normalize::{
    build_execution, build_prepare_plan, normalize_existing_path, normalize_image, normalize_mount,
    resolve_cache_dir, resolve_path,
};
use crate::planner::*;
use crate::spec::{
    CommandSpec, ComposeSpec, DependencyCondition, DependsOnConditionSpec, DependsOnSpec,
    EnvironmentSpec, PrepareSpec, ReadinessSpec, RuntimeBackend, RuntimeConfig, ServiceDependency,
    ServiceFailureMode, ServiceFailurePolicy, ServiceFailurePolicySpec, ServicePlacementSpec,
    ServiceSlurmConfig, ServiceSpec, SlurmConfig,
};

#[test]
fn build_plan_rejects_distributed_readiness_with_localhost_semantics() {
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
        services: BTreeMap::from([(
            "trainer".into(),
            ServiceSpec {
                readiness: Some(ReadinessSpec::Tcp {
                    host: None,
                    port: 29500,
                    timeout: None,
                }),
                ..service("python:3.11-slim")
            },
        )]),
    };

    let err = build_plan(&compose, spec).expect_err("distributed localhost readiness");
    assert!(err.to_string().contains("localhost semantics"));
}

#[test]
fn distributed_http_readiness_uses_current_authority_classifier() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let spec_for_url = |url: &str| ComposeSpec {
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
                readiness: Some(ReadinessSpec::Http {
                    url: url.into(),
                    status_code: 200,
                    timeout: None,
                }),
                ..service("redis:7")
            },
        )]),
    };

    for url in [
        "http://[::1]:8080/health",
        "http:///health",
        "http://[::1",
        "http://[::1]trailing:8080/health",
    ] {
        let err = build_plan(&compose, spec_for_url(url))
            .expect_err("authority classifies as localhost semantics");
        assert_eq!(
            err.to_string(),
            "service 'app' uses readiness that relies on localhost semantics, but its placement is not confined to the allocation primary node; use sleep/log readiness or explicit non-local hosts"
        );
    }

    for url in [
        "http://[2001:db8::1]:8080/health",
        "http://[]:8080/health",
        "http://:8080/health",
    ] {
        build_plan(&compose, spec_for_url(url)).unwrap_or_else(|err| {
            panic!("authority should classify as non-local for {url}: {err}")
        });
    }
}

#[test]
fn build_plan_rejects_non_primary_placement_readiness_with_localhost_semantics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let explicit_non_primary = ComposeSpec {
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
                readiness: Some(ReadinessSpec::Tcp {
                    host: None,
                    port: 6379,
                    timeout: None,
                }),
                slurm: ServiceSlurmConfig {
                    placement: Some(ServicePlacementSpec {
                        node_range: Some("1".into()),
                        ..ServicePlacementSpec::default()
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err =
        build_plan(&compose, explicit_non_primary).expect_err("non-primary localhost readiness");
    assert!(err.to_string().contains("localhost semantics"));

    let shared_multi_node = ComposeSpec {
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
        services: BTreeMap::from([
            (
                "ps".into(),
                ServiceSpec {
                    readiness: Some(ReadinessSpec::Tcp {
                        host: None,
                        port: 6379,
                        timeout: None,
                    }),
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
                            node_range: Some("0-1".into()),
                            ..ServicePlacementSpec::default()
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("python:3.11-slim")
                },
            ),
        ]),
    };
    let err = build_plan(&compose, shared_multi_node).expect_err("shared localhost readiness");
    assert!(err.to_string().contains("localhost semantics"));
}

#[test]
fn build_prepare_and_execution_cover_error_and_string_variants() {
    let err = build_prepare_plan(
        PrepareSpec {
            commands: Vec::new(),
            mounts: Vec::new(),
            env: EnvironmentSpec::None,
            root: true,
        },
        Path::new("/tmp/project"),
        "svc",
        "x-runtime.prepare",
    )
    .expect_err("missing commands");
    assert!(err.to_string().contains("prepare.commands"));

    let prepared = build_prepare_plan(
        PrepareSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: EnvironmentSpec::Map(BTreeMap::from([("A".into(), "B".into())])),
            root: false,
        },
        Path::new("/tmp/project"),
        "svc",
        "x-runtime.prepare",
    )
    .expect("prepared");
    assert!(!prepared.force_rebuild);
    assert_eq!(prepared.env, vec![("A".into(), "B".into())]);
    assert!(!prepared.root);

    assert_eq!(
        build_execution(
            None,
            Some(&CommandSpec::String("echo hi".into())),
            None,
            None,
            "svc"
        )
        .expect("shell"),
        ExecutionSpec::Shell("echo hi".into())
    );
    assert_eq!(
        build_execution(
            Some(&CommandSpec::String("python".into())),
            None,
            None,
            None,
            "svc"
        )
        .expect("entry shell"),
        ExecutionSpec::Shell("python".into())
    );
    assert_eq!(
        build_execution(
            Some(&CommandSpec::String("python".into())),
            Some(&CommandSpec::String("-m main".into())),
            None,
            None,
            "svc"
        )
        .expect("combined"),
        ExecutionSpec::Shell("python -m main".into())
    );
}

#[test]
fn topo_sort_and_normalize_helpers_cover_error_branches() {
    let services = BTreeMap::from([(
        "app".into(),
        PlannedService {
            read_only: false,
            name: "app".into(),
            image: ImageSource::Remote("docker://redis:7".into()),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: vec![ServiceDependency {
                name: "missing".into(),
                condition: DependencyCondition::ServiceStarted,
                implicit: false,
            }],
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
        },
    )]);
    let err = topo_sort(&services).expect_err("missing dep");
    assert_eq!(
        err.to_string(),
        "service 'app' depends on undefined service 'missing'"
    );

    let mut typo = services.clone();
    typo.get_mut("app").expect("app").depends_on[0].name = "redsi".into();
    typo.insert(
        "redis".into(),
        PlannedService {
            name: "redis".into(),
            depends_on: Vec::new(),
            ..typo["app"].clone()
        },
    );
    let err = topo_sort(&typo).expect_err("typo dep");
    assert_eq!(
        err.to_string(),
        "service 'app' depends on undefined service 'redsi'; did you mean 'redis'? (available: redis)"
    );

    let cycle = BTreeMap::from([
        (
            "a".into(),
            PlannedService {
                read_only: false,
                name: "a".into(),
                image: ImageSource::Remote("docker://redis:7".into()),
                execution: ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: vec![ServiceDependency {
                    name: "b".into(),
                    condition: DependencyCondition::ServiceStarted,
                    implicit: false,
                }],
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: None,
            },
        ),
        (
            "b".into(),
            PlannedService {
                read_only: false,
                name: "b".into(),
                image: ImageSource::Remote("docker://redis:7".into()),
                execution: ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: vec![ServiceDependency {
                    name: "a".into(),
                    condition: DependencyCondition::ServiceStarted,
                    implicit: false,
                }],
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: None,
            },
        ),
    ]);
    let err = topo_sort(&cycle).expect_err("cycle");
    // The message names the full cycle, not only one member.
    assert_eq!(
        err.to_string(),
        "dependency cycle detected around service 'a': a -> b -> a"
    );

    let err = normalize_mount("/host-only", Path::new("/tmp/project")).expect_err("mount");
    assert!(err.to_string().contains("host_path:container_path"));
}

#[test]
fn image_and_path_normalizers_cover_remaining_variants() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_sqsh = tmpdir.path().join("image.sqsh");
    std::fs::write(&local_sqsh, "x").expect("sqsh");

    assert_eq!(
        normalize_image(
            Some(local_sqsh.to_str().expect("path")),
            RuntimeBackend::Pyxis,
            tmpdir.path(),
            "svc"
        )
        .expect("local"),
        ImageSource::LocalSqsh(local_sqsh.clone())
    );
    assert_eq!(
        normalize_image(
            Some("docker://redis:7"),
            RuntimeBackend::Pyxis,
            tmpdir.path(),
            "svc"
        )
        .expect("remote"),
        ImageSource::Remote("docker://redis:7".into())
    );
    assert_eq!(
        normalize_image(
            Some("docker://registry.example/app.sif"),
            RuntimeBackend::Pyxis,
            tmpdir.path(),
            "svc"
        )
        .expect("remote sif-like uri"),
        ImageSource::Remote("docker://registry.example/app.sif".into())
    );

    let err = normalize_image(
        Some("oci://redis:7"),
        RuntimeBackend::Pyxis,
        tmpdir.path(),
        "svc",
    )
    .expect_err("scheme");
    assert!(err.to_string().contains("unsupported image scheme"));
    let err = normalize_image(
        Some("./Dockerfile"),
        RuntimeBackend::Pyxis,
        tmpdir.path(),
        "svc",
    )
    .expect_err("local path");
    assert!(
        err.to_string()
            .contains("Dockerfiles and build contexts are not supported")
    );

    let mount = normalize_mount("./data:/data", tmpdir.path()).expect("mount");
    assert!(mount.contains("/data"));
    assert_eq!(
        resolve_path("relative/path", tmpdir.path()).expect("resolve"),
        tmpdir.path().join("relative/path")
    );
    assert_eq!(
        crate::path_util::normalize_path(PathBuf::from("/tmp/a/./b/../c")),
        PathBuf::from("/tmp/a/c")
    );
}

#[test]
fn resolve_cache_dir_and_existing_path_cover_defaults_and_failures() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let resolved = resolve_cache_dir(&SlurmConfig::default(), tmpdir.path(), None).expect("cache");
    assert!(resolved.ends_with(".cache/hpc-compose"));

    let settings_default = resolve_cache_dir(
        &SlurmConfig::default(),
        tmpdir.path(),
        Some(Path::new("/shared/settings-cache")),
    )
    .expect("settings cache");
    assert_eq!(settings_default, Path::new("/shared/settings-cache"));

    let explicit = resolve_cache_dir(
        &SlurmConfig {
            cache_dir: Some("./cache".into()),
            ..SlurmConfig::default()
        },
        tmpdir.path(),
        Some(Path::new("/shared/settings-cache")),
    )
    .expect("explicit");
    assert_eq!(explicit, tmpdir.path().join("cache"));

    assert_eq!(
        normalize_existing_path(&compose).expect("existing"),
        compose.canonicalize().expect("canon")
    );
    let err = normalize_existing_path(&tmpdir.path().join("missing.yaml")).expect_err("missing");
    assert!(err.to_string().contains("failed to canonicalize"));
}

#[test]
fn build_plan_rejects_service_healthy_without_readiness() {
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
                    depends_on: DependsOnSpec::Map(BTreeMap::from([(
                        "redis".into(),
                        DependsOnConditionSpec {
                            condition: Some("service_healthy".into()),
                        },
                    )])),
                    ..service("redis:7")
                },
            ),
            ("redis".into(), service("redis:7")),
        ]),
    };
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let err = build_plan(&compose, spec).expect_err("missing readiness");
    assert!(err.to_string().contains("service_healthy"));
    assert!(err.to_string().contains("does not define readiness"));
}

#[test]
fn build_plan_preserves_dependency_conditions() {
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
                    depends_on: DependsOnSpec::Map(BTreeMap::from([
                        (
                            "cache".into(),
                            DependsOnConditionSpec {
                                condition: Some("service_started".into()),
                            },
                        ),
                        (
                            "redis".into(),
                            DependsOnConditionSpec {
                                condition: Some("service_healthy".into()),
                            },
                        ),
                    ])),
                    ..service("redis:7")
                },
            ),
            (
                "redis".into(),
                ServiceSpec {
                    readiness: Some(ReadinessSpec::Log {
                        pattern: "ready".into(),
                        timeout: Some(crate::spec::SpecDuration(5)),
                    }),
                    ..service("redis:7")
                },
            ),
            ("cache".into(), service("redis:7")),
        ]),
    };
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let plan = build_plan(&compose, spec).expect("plan");
    assert_eq!(
        plan.ordered_services
            .last()
            .expect("app")
            .depends_on
            .iter()
            .map(|dep| (&dep.name, dep.condition))
            .collect::<Vec<_>>(),
        vec![
            (&"cache".to_string(), DependencyCondition::ServiceStarted),
            (&"redis".to_string(), DependencyCondition::ServiceHealthy),
        ]
    );
}

#[test]
fn build_plan_normalizes_failure_policy_defaults_and_overrides() {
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
            ("default".into(), service("redis:7")),
            (
                "restart-defaults".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        failure_policy: Some(ServiceFailurePolicySpec {
                            mode: ServiceFailureMode::RestartOnFailure,
                            max_restarts: None,
                            backoff: None,
                            window: None,
                            max_restarts_in_window: None,
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "restart-custom".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        failure_policy: Some(ServiceFailurePolicySpec {
                            mode: ServiceFailureMode::RestartOnFailure,
                            max_restarts: Some(7),
                            backoff: Some(crate::spec::SpecDuration(9)),
                            window: Some(crate::spec::SpecDuration(11)),
                            max_restarts_in_window: Some(4),
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "ignore".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        failure_policy: Some(ServiceFailurePolicySpec {
                            mode: ServiceFailureMode::Ignore,
                            max_restarts: None,
                            backoff: None,
                            window: None,
                            max_restarts_in_window: None,
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
        ]),
    };
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let plan = build_plan(&compose, spec).expect("plan");
    let by_name = plan
        .ordered_services
        .iter()
        .map(|service| (service.name.as_str(), service.failure_policy.clone()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        by_name.get("default"),
        Some(&ServiceFailurePolicy::default())
    );
    assert_eq!(
        by_name.get("restart-defaults"),
        Some(&ServiceFailurePolicy {
            mode: ServiceFailureMode::RestartOnFailure,
            max_restarts: 3,
            backoff_seconds: 5,
            window_seconds: 60,
            max_restarts_in_window: 3,
        })
    );
    assert_eq!(
        by_name.get("restart-custom"),
        Some(&ServiceFailurePolicy {
            mode: ServiceFailureMode::RestartOnFailure,
            max_restarts: 7,
            backoff_seconds: 9,
            window_seconds: 11,
            max_restarts_in_window: 4,
        })
    );
    assert_eq!(
        by_name.get("ignore"),
        Some(&ServiceFailurePolicy {
            mode: ServiceFailureMode::Ignore,
            max_restarts: 0,
            backoff_seconds: 0,
            window_seconds: 0,
            max_restarts_in_window: 0,
        })
    );
}

#[test]
fn build_plan_applies_partial_restart_window_overrides() {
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
                "window-seconds-only".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        failure_policy: Some(ServiceFailurePolicySpec {
                            mode: ServiceFailureMode::RestartOnFailure,
                            max_restarts: Some(4),
                            backoff: Some(crate::spec::SpecDuration(9)),
                            window: Some(crate::spec::SpecDuration(30)),
                            max_restarts_in_window: None,
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
            (
                "window-count-only".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        failure_policy: Some(ServiceFailurePolicySpec {
                            mode: ServiceFailureMode::RestartOnFailure,
                            max_restarts: Some(6),
                            backoff: Some(crate::spec::SpecDuration(7)),
                            window: None,
                            max_restarts_in_window: Some(2),
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
        ]),
    };
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let plan = build_plan(&compose, spec).expect("plan");
    let by_name = plan
        .ordered_services
        .iter()
        .map(|service| (service.name.as_str(), service.failure_policy.clone()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        by_name.get("window-seconds-only"),
        Some(&ServiceFailurePolicy {
            mode: ServiceFailureMode::RestartOnFailure,
            max_restarts: 4,
            backoff_seconds: 9,
            window_seconds: 30,
            max_restarts_in_window: 4,
        })
    );
    assert_eq!(
        by_name.get("window-count-only"),
        Some(&ServiceFailurePolicy {
            mode: ServiceFailureMode::RestartOnFailure,
            max_restarts: 6,
            backoff_seconds: 7,
            window_seconds: 60,
            max_restarts_in_window: 2,
        })
    );
}

#[test]
fn build_plan_rejects_invalid_failure_policy_combinations() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");

    let invalid_non_restart = ComposeSpec {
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
                slurm: ServiceSlurmConfig {
                    failure_policy: Some(ServiceFailurePolicySpec {
                        mode: ServiceFailureMode::FailJob,
                        max_restarts: Some(2),
                        backoff: None,
                        window: None,
                        max_restarts_in_window: Some(1),
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err = build_plan(&compose, invalid_non_restart).expect_err("invalid fail_job policy");
    assert!(
        err.to_string()
            .contains("only valid when mode is restart_on_failure")
    );

    let invalid_restart = ComposeSpec {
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
                slurm: ServiceSlurmConfig {
                    failure_policy: Some(ServiceFailurePolicySpec {
                        mode: ServiceFailureMode::RestartOnFailure,
                        max_restarts: Some(0),
                        backoff: Some(crate::spec::SpecDuration(5)),
                        window: Some(crate::spec::SpecDuration(10)),
                        max_restarts_in_window: Some(2),
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err = build_plan(&compose, invalid_restart).expect_err("invalid restart policy");
    assert!(err.to_string().contains("max_restarts"));

    let invalid_window = ComposeSpec {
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
                slurm: ServiceSlurmConfig {
                    failure_policy: Some(ServiceFailurePolicySpec {
                        mode: ServiceFailureMode::RestartOnFailure,
                        max_restarts: Some(2),
                        backoff: Some(crate::spec::SpecDuration(5)),
                        window: Some(crate::spec::SpecDuration(0)),
                        max_restarts_in_window: Some(1),
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err = build_plan(&compose, invalid_window).expect_err("invalid restart window");
    assert!(err.to_string().contains("window"));

    let invalid_window_count = ComposeSpec {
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
                slurm: ServiceSlurmConfig {
                    failure_policy: Some(ServiceFailurePolicySpec {
                        mode: ServiceFailureMode::RestartOnFailure,
                        max_restarts: Some(2),
                        backoff: Some(crate::spec::SpecDuration(5)),
                        window: Some(crate::spec::SpecDuration(10)),
                        max_restarts_in_window: Some(0),
                    }),
                    ..ServiceSlurmConfig::default()
                },
                ..service("redis:7")
            },
        )]),
    };
    let err = build_plan(&compose, invalid_window_count).expect_err("invalid restart window count");
    assert!(err.to_string().contains("max_restarts_in_window"));
}

#[test]
fn build_plan_rejects_dependencies_on_ignore_services() {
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
                    depends_on: DependsOnSpec::List(vec!["sidecar".into()]),
                    ..service("redis:7")
                },
            ),
            (
                "sidecar".into(),
                ServiceSpec {
                    slurm: ServiceSlurmConfig {
                        failure_policy: Some(ServiceFailurePolicySpec {
                            mode: ServiceFailureMode::Ignore,
                            max_restarts: None,
                            backoff: None,
                            window: None,
                            max_restarts_in_window: None,
                        }),
                        ..ServiceSlurmConfig::default()
                    },
                    ..service("redis:7")
                },
            ),
        ]),
    };
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    std::fs::write(&compose, "services: {}\n").expect("write");
    let err = build_plan(&compose, spec).expect_err("ignore dependency");
    assert!(err.to_string().contains("cannot be depended on"));
}
