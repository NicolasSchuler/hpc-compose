use std::env;
use std::path::{Path, PathBuf};

use super::mpi::{check_mpi_support, profile_mpi_type_remediation};
use super::policy::{
    check_cluster_profile, check_distributed_launch_hints, check_distributed_profile_context,
    check_site_policy, execution_text, service_env_value, service_has_any_env_prefix,
};
use super::registry::{
    check_registry_credentials, credential_entries, credential_path_display,
    enroot_credentials_path,
};
use super::storage::{
    available_bytes, check_cache_dir_access, check_cache_path_policy, check_disk_space,
    check_disk_space_with_available, check_local_and_mount_paths, check_resume_path,
    check_runtime_root_policy, check_shared_fs_probes, check_skip_prepare_readiness,
    host_path_from_mount,
};
use super::tools::{
    check_binary, check_cluster_bind_paths_with_paths, check_haicore_mount_helpers_with_paths,
    check_metrics_collectors, check_pyxis_support, check_software_environment, find_binary,
    host_module_command_available_with,
};
use crate::cluster::ClusterProfile;
use crate::diagnostics::{Item, Level, Report};
use crate::domain::registry_host_for_remote;
use crate::runtime_plan::RuntimePlan;
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;

use super::*;
use crate::diagnostics::{GroupedReport, ReportSummary};
use crate::test_support::env_lock;

/// Preflight without an `--fs-probes` progress renderer.
fn run(plan: &RuntimePlan, options: &Options) -> Report {
    run_with_fs_probe_reporter(plan, options, &NoopFsProbeReporter)
}

#[cfg(unix)]
#[test]
fn disk_space_reports_available_and_stays_quiet_when_ample() {
    let dir = tempfile::tempdir().expect("tempdir");
    let avail = available_bytes(dir.path()).expect("statvfs available bytes");
    assert!(avail > 0, "expected a positive available-bytes reading");
    let missing_cache = dir.path().join("cache").join("future");
    assert!(
        available_bytes(&missing_cache).is_some_and(|bytes| bytes > 0),
        "missing cache dirs should probe the nearest existing ancestor"
    );
    // A normal test filesystem has far more than the low-space threshold,
    // so the check must add no item (it warns only when space is low).
    let mut report = Report::default();
    check_disk_space(&mut report, dir.path());
    assert!(
        report.items.is_empty(),
        "ample-space check should be silent, got: {:?}",
        report.items
    );
}
use crate::cluster::{MpiInstallationProfile, RuntimeAvailability};
use crate::planner::{
    ExecutionSpec, ImageSource, PreparedImageSpec, ServicePlacement, ServicePlacementMode,
};
use crate::runtime_plan::RuntimeService;
use crate::spec::{
    MetricsCollector, MetricsConfig, MpiConfig, MpiProfile, MpiType, ReadinessSpec,
    ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig,
};

fn runtime_plan(tmpdir: &Path) -> RuntimePlan {
    RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "app".into(),
            runtime_image: tmpdir.join("cache/base/app.sqsh"),
            execution: ExecutionSpec::Shell("echo hi".into()),
            environment: Vec::new(),
            volumes: vec![tmpdir.join("src").display().to_string() + ":/src"],
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: Some(PreparedImageSpec {
                commands: vec!["echo prep".into()],
                mounts: vec![tmpdir.join("deps").display().to_string() + ":/deps"],
                env: Vec::new(),
                root: true,
                force_rebuild: true,
            }),
            source: ImageSource::Remote("docker://registry.scc.kit.edu#proj/app:latest".into()),
        }],
    }
}

fn write_fake_binary(path: &Path, body: &str) {
    fs::write(path, body).expect("write fake binary");
    let mut perms = fs::metadata(path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

#[test]
fn shared_fs_probe_failure_becomes_preflight_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    let sbatch = tmpdir.path().join("sbatch-fail");
    let scancel = tmpdir.path().join("scancel");
    write_fake_binary(
        &sbatch,
        "#!/bin/bash\necho scheduler rejected probe >&2\nexit 7\n",
    );
    write_fake_binary(&scancel, "#!/bin/bash\nexit 0\n");
    let mut plan = runtime_plan(tmpdir.path());
    plan.cache_dir = cache_dir;

    let mut report = Report::default();
    check_shared_fs_probes(
        &mut report,
        &plan,
        &Options {
            sbatch_bin: sbatch.display().to_string(),
            scancel_bin: scancel.display().to_string(),
            fs_probes: true,
            ..Options::default()
        },
        &super::NoopFsProbeReporter,
    );

    assert!(report.items.iter().any(|item| {
        item.level == Level::Error
            && item
                .message
                .contains("shared filesystem probe failed for cache directory")
            && item.message.contains("scheduler rejected probe")
    }));
}

#[test]
fn preflight_report_reexports_preserve_grouped_policy() {
    let report = Report {
        items: vec![Item {
            level: Level::Warn,
            contextual: true,
            message: "metrics collector remains contextual".into(),
            remediation: None,
        }],
        ..Report::default()
    };
    let grouped: GroupedReport = report.grouped();
    let summary: &ReportSummary = &grouped.summary;
    assert_eq!(summary.contextual_warnings, 1);
    assert_eq!(
        grouped.contextual_warnings[0].message,
        report.items[0].message
    );
}

#[test]
fn service_env_helpers_read_environment_pairs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.ordered_services[0].environment = vec![
        ("OMPI_MCA_btl".into(), "self".into()),
        ("CUDA_VISIBLE_DEVICES".into(), "0".into()),
    ];
    let service = &plan.ordered_services[0];

    assert_eq!(
        service_env_value(service, "CUDA_VISIBLE_DEVICES"),
        Some("0")
    );
    assert_eq!(service_env_value(service, "OMPI_MCA_btl"), Some("self"));
    assert_eq!(service_env_value(service, "MISSING"), None);
    // The env name is uppercased before matching, so a lowercase env name
    // still matches an uppercase prefix.
    plan.ordered_services[0].environment = vec![("ompi_mca_btl".into(), "self".into())];
    let service = &plan.ordered_services[0];
    assert!(service_has_any_env_prefix(service, &["OMPI_"]));
    assert!(!service_has_any_env_prefix(service, &["NCCL_"]));
}

#[test]
fn profile_mpi_type_remediation_is_specific_per_profile() {
    assert!(profile_mpi_type_remediation(MpiProfile::Openmpi).contains("pmix"));
    assert!(profile_mpi_type_remediation(MpiProfile::Mpich).contains("pmi2"));
    assert!(profile_mpi_type_remediation(MpiProfile::IntelMpi).contains("I_MPI_PMI_LIBRARY"));
}

#[test]
fn execution_text_renders_each_execution_shape() {
    assert_eq!(execution_text(&ExecutionSpec::ImageDefault), "");
    assert_eq!(
        execution_text(&ExecutionSpec::Shell("echo hi".into())),
        "echo hi"
    );
    assert_eq!(
        execution_text(&ExecutionSpec::Exec(vec![
            "python".into(),
            "-m".into(),
            "train".into()
        ])),
        "python -m train"
    );
}

#[test]
fn mount_host_path_preserves_legacy_shape_handling() {
    for (mount, expected) in [
        ("/host/bare", "/host/bare"),
        ("/host/readonly:/container:ro", "/host/readonly"),
        ("/host/readwrite:/container:rw", "/host/readwrite"),
        ("/host/unsupported:/container:rx", "/host/unsupported"),
        ("/host/extra:/container:ro:extra", "/host/extra"),
    ] {
        assert_eq!(host_path_from_mount(mount), expected, "mount {mount:?}");
    }
}

#[test]
fn preflight_reports_missing_mounts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = runtime_plan(tmpdir.path());
    let report = run(
        &plan,
        &Options {
            require_submit_tools: false,
            ..Options::default()
        },
    );
    assert!(report.has_errors());
    for kind in ["runtime volume", "prepare mount"] {
        let item = report
            .items
            .iter()
            .find(|item| item.level == Level::Error && item.message.starts_with(kind))
            .unwrap_or_else(|| panic!("missing {kind} should block preflight"));
        let advice = item.remediation.as_deref().expect("mount guidance");
        assert!(advice.contains("before preflight"), "{advice}");
        assert!(!advice.contains("slurm.setup"), "{advice}");
    }
}

#[test]
fn preflight_detects_pyxis_missing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let srun = tmpdir.path().join("srun");
    write_fake_binary(&srun, "#!/bin/bash\necho no-pyxis\n");

    let mut report = Report::default();
    check_pyxis_support(&mut report, srun.to_str().expect("path"));
    assert!(
        report.items.iter().any(|item| item.level == Level::Error
            && item.message.contains("Pyxis support appears unavailable")),
        "expected missing Pyxis support finding, got {:#?}",
        report.items
    );
}

#[test]
fn preflight_checks_requested_mpi_types() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join("src")).expect("src");
    fs::create_dir_all(tmpdir.path().join("deps")).expect("deps");
    let srun = tmpdir.path().join("srun");
    let sbatch = tmpdir.path().join("sbatch");
    let enroot = tmpdir.path().join("enroot");
    write_fake_binary(
        &srun,
        "#!/bin/bash\nif [[ \"${1:-}\" == \"--help\" ]]; then echo 'usage: srun --container-image=IMAGE'; exit 0; fi\nif [[ \"${1:-}\" == \"--mpi=list\" ]]; then echo 'MPI plugin types are...'; echo 'pmix pmi2 openmpi'; exit 0; fi\nexit 0\n",
    );
    write_fake_binary(&sbatch, "#!/bin/bash\nexit 0\n");
    write_fake_binary(&enroot, "#!/bin/bash\nexit 0\n");
    let mut plan = runtime_plan(tmpdir.path());
    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmix").expect("mpi type"),
        profile: None,
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let report = run(
        &plan,
        &Options {
            enroot_bin: enroot.display().to_string(),
            sbatch_bin: sbatch.display().to_string(),
            srun_bin: srun.display().to_string(),
            scontrol_bin: "scontrol".into(),
            require_submit_tools: true,
            skip_prepare: false,
            ..Options::default()
        },
    );
    assert!(
        report
            .items
            .iter()
            .any(|item| { item.level == Level::Ok && item.message.contains("MPI type 'pmix'") })
    );

    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmi1").expect("mpi type"),
        profile: None,
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let report = run(
        &plan,
        &Options {
            enroot_bin: enroot.display().to_string(),
            sbatch_bin: sbatch.display().to_string(),
            srun_bin: srun.display().to_string(),
            scontrol_bin: "scontrol".into(),
            require_submit_tools: true,
            skip_prepare: false,
            ..Options::default()
        },
    );
    assert!(
        report.items.iter().any(|item| {
            item.level == Level::Warn && item.message.contains("did not advertise")
        })
    );
}

#[test]
fn preflight_checks_mpi_profiles_and_reports_host_mpi_snippet() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join("src")).expect("src");
    fs::create_dir_all(tmpdir.path().join("deps")).expect("deps");
    let srun = tmpdir.path().join("srun");
    let sbatch = tmpdir.path().join("sbatch");
    let enroot = tmpdir.path().join("enroot");
    write_fake_binary(
        &srun,
        "#!/bin/bash\nif [[ \"${1:-}\" == \"--help\" ]]; then echo 'usage: srun --container-image=IMAGE'; exit 0; fi\nif [[ \"${1:-}\" == \"--mpi=list\" ]]; then echo 'MPI plugin types are...'; echo 'pmix pmi2'; exit 0; fi\nexit 0\n",
    );
    write_fake_binary(&sbatch, "#!/bin/bash\nexit 0\n");
    write_fake_binary(&enroot, "#!/bin/bash\nexit 0\n");
    let mut plan = runtime_plan(tmpdir.path());
    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmi1").expect("mpi type"),
        profile: Some(MpiProfile::Openmpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let cluster_profile = ClusterProfile {
        schema_version: 1,
        generated_at_unix: None,
        slurm_version: None,
        mpi_types: vec!["pmix".into(), "pmi2".into()],
        mpi_installations: vec![MpiInstallationProfile {
            name: "openmpi:site".into(),
            implementation: crate::spec::MpiImplementation::Openmpi,
            version: Some("Open MPI 5".into()),
            mpi_types: vec!["pmix".into()],
            bin_dir: Some("/opt/openmpi/bin".into()),
            lib_dir: Some("/opt/openmpi/lib".into()),
            bind_paths: vec!["/opt/openmpi:/opt/openmpi:ro".into()],
            env: BTreeMap::from([("MPI_HOME".into(), "/opt/openmpi".into())]),
            pmi_library: None,
            manual: false,
        }],
        partitions: Vec::new(),
        qos: Vec::new(),
        gpu_models: Vec::new(),
        runtimes: RuntimeAvailability {
            pyxis: true,
            enroot: true,
            apptainer: false,
            singularity: false,
            host: true,
        },
        shared_cache_paths: Vec::new(),
        distributed: crate::cluster::DistributedProfile::default(),
        ..ClusterProfile::default()
    };

    let report = run(
        &plan,
        &Options {
            enroot_bin: enroot.display().to_string(),
            sbatch_bin: sbatch.display().to_string(),
            srun_bin: srun.display().to_string(),
            scontrol_bin: "scontrol".into(),
            require_submit_tools: true,
            skip_prepare: false,
            cluster_profile: Some(cluster_profile),
            ..Options::default()
        },
    );
    let rendered = report.render();
    assert!(rendered.contains("profile 'openmpi' usually expects"));
    assert!(rendered.contains("/opt/openmpi:/opt/openmpi:ro"));
}

#[test]
fn preflight_warns_when_mpi_list_query_fails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join("src")).expect("src");
    fs::create_dir_all(tmpdir.path().join("deps")).expect("deps");
    let srun = tmpdir.path().join("srun");
    let sbatch = tmpdir.path().join("sbatch");
    let enroot = tmpdir.path().join("enroot");
    write_fake_binary(
        &srun,
        "#!/bin/bash\nif [[ \"${1:-}\" == \"--help\" ]]; then echo 'usage: srun --container-image=IMAGE'; exit 0; fi\nif [[ \"${1:-}\" == \"--mpi=list\" ]]; then exit 2; fi\nexit 0\n",
    );
    write_fake_binary(&sbatch, "#!/bin/bash\nexit 0\n");
    write_fake_binary(&enroot, "#!/bin/bash\nexit 0\n");
    let mut plan = runtime_plan(tmpdir.path());
    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmix").expect("mpi type"),
        profile: None,
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });

    let report = run(
        &plan,
        &Options {
            enroot_bin: enroot.display().to_string(),
            sbatch_bin: sbatch.display().to_string(),
            srun_bin: srun.display().to_string(),
            scontrol_bin: "scontrol".into(),
            require_submit_tools: true,
            skip_prepare: false,
            ..Options::default()
        },
    );
    assert!(report.items.iter().any(|item| {
        item.level == Level::Warn && item.message.contains("exited without listing")
    }));
}

#[test]
fn preflight_skip_prepare_requires_runtime_image() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join("src")).expect("src");
    fs::create_dir_all(tmpdir.path().join("deps")).expect("deps");
    let plan = runtime_plan(tmpdir.path());
    let report = run(
        &plan,
        &Options {
            require_submit_tools: false,
            skip_prepare: true,
            ..Options::default()
        },
    );
    assert!(report.render().contains("skip-prepare requested"));
}

#[test]
fn skip_prepare_requires_the_matching_commit_for_base_and_prepared_images() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    let path = plan.ordered_services[0].runtime_image.clone();
    fs::create_dir_all(path.parent().expect("parent")).expect("cache directory");
    fs::write(&path, "image").expect("cache file");
    let ready = |plan: &RuntimePlan| {
        let mut report = Report::default();
        check_skip_prepare_readiness(&mut report, plan);
        assert_eq!(report.items.len(), 1);
        !report.has_errors()
    };
    assert!(!ready(&plan), "a bare file is not committed");
    let service = &plan.ordered_services[0];
    let prepare = service.prepare.as_ref().expect("prepared service");
    let key = crate::runtime_plan::prepared_image_cache_key(service, prepare, plan.runtime.backend);
    crate::cache::upsert_prepared_manifest(&path, &service.name, &service.source, &key, prepare)
        .expect("commit prepared image");
    assert!(ready(&plan));
    plan.ordered_services[0].prepare = None;
    assert!(
        !ready(&plan),
        "prepared metadata cannot commit a base image"
    );
    let service = &plan.ordered_services[0];
    crate::cache::upsert_base_manifest(&path, &service.name, &service.source, "stale")
        .expect("mismatched base key");
    assert!(!ready(&plan));
    crate::cache::upsert_base_manifest(
        &path,
        &service.name,
        &service.source,
        &crate::runtime_plan::base_image_cache_key(service),
    )
    .expect("commit base image");
    assert!(ready(&plan));
    let backup = path.with_extension("bak");
    fs::rename(&path, &backup).expect("move aside image");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&backup, &path).expect("image symlink");
        assert!(!ready(&plan));
        fs::remove_file(&path).expect("remove test symlink");
    }
    fs::create_dir(&path).expect("directory in place of image");
    assert!(!ready(&plan));
}

#[test]
fn report_helpers_cover_empty_and_error_rendering() {
    let empty = Report::default();
    assert!(!empty.has_errors());
    assert!(!empty.has_warnings());
    assert_eq!(empty.render(), "");

    let report = Report {
        items: vec![
            Item {
                level: Level::Ok,
                contextual: false,
                message: "fine".into(),
                remediation: None,
            },
            Item {
                level: Level::Warn,
                contextual: false,
                message: "warn".into(),
                remediation: Some("fix".into()),
            },
            Item {
                level: Level::Warn,
                contextual: true,
                message: "metrics collector 'gpu' requires nvidia-smi".into(),
                remediation: Some("Install nvidia-smi on compute nodes".into()),
            },
            Item {
                level: Level::Error,
                contextual: false,
                message: "boom".into(),
                remediation: Some("repair".into()),
            },
        ],
        ..Report::default()
    };
    assert!(report.has_errors());
    assert!(report.has_warnings());
    let rendered = report.render();
    let grouped = report.grouped();
    let summary = grouped.summary;
    assert_eq!(summary.blockers, 1);
    assert_eq!(summary.actionable_warnings, 1);
    assert_eq!(summary.contextual_warnings, 1);
    assert_eq!(summary.passed_checks, 1);
    assert_eq!(
        summary.blockers
            + summary.actionable_warnings
            + summary.contextual_warnings
            + summary.passed_checks,
        report.items.len()
    );
    assert_eq!(grouped.blockers[0].message, "boom");
    assert_eq!(grouped.actionable_warnings[0].message, "warn");
    assert_eq!(
        grouped.contextual_warnings[0].message,
        "metrics collector 'gpu' requires nvidia-smi"
    );
    assert_eq!(grouped.passed_checks[0].message, "fine");
    assert!(rendered.starts_with("Preflight: blocked (1 blocker, 1 warning"));
    let verbose = report.render_verbose();
    assert!(verbose.contains("fine"));
}

#[test]
fn cluster_profile_checks_are_added_to_preflight_report() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.cache_dir = tmpdir.path().join("cache");

    let compatible = ClusterProfile {
        schema_version: 1,
        generated_at_unix: None,
        slurm_version: None,
        mpi_types: Vec::new(),
        mpi_installations: Vec::new(),
        partitions: Vec::new(),
        qos: Vec::new(),
        gpu_models: Vec::new(),
        runtimes: RuntimeAvailability {
            pyxis: true,
            enroot: true,
            apptainer: false,
            singularity: false,
            host: true,
        },
        shared_cache_paths: vec![tmpdir.path().display().to_string()],
        distributed: crate::cluster::DistributedProfile::default(),
        ..ClusterProfile::default()
    };
    let mut report = Report::default();
    check_cluster_profile(&mut report, &plan, &compatible);
    assert!(report.items.iter().any(|item| {
        item.level == Level::Ok && item.message.contains("cluster profile is compatible")
    }));

    let mut distributed_plan = plan.clone();
    distributed_plan.slurm.nodes = Some(2);
    distributed_plan.ordered_services[0].placement.nodes = 2;
    distributed_plan.ordered_services[0].placement.mode =
        crate::planner::ServicePlacementMode::Distributed;
    let distributed_profile = ClusterProfile {
        distributed: crate::cluster::DistributedProfile {
            rdzv_port: Some(31_337),
            rdzv_port_base: None,
            rdzv_port_span: None,
            env: BTreeMap::from([("UCX_TLS".into(), "rc,cuda_copy,cuda_ipc".into())]),
        },
        ..compatible.clone()
    };
    let mut report = Report::default();
    check_cluster_profile(&mut report, &distributed_plan, &distributed_profile);
    assert!(report.items.iter().any(|item| {
        item.level == Level::Ok
            && item.message.contains("distributed env applies")
            && item.message.contains("UCX_TLS")
    }));
    assert!(report.items.iter().any(|item| {
        item.level == Level::Ok && item.message.contains("rendezvous port is fixed")
    }));

    let incompatible = ClusterProfile {
        runtimes: RuntimeAvailability {
            pyxis: false,
            enroot: true,
            apptainer: false,
            singularity: false,
            host: true,
        },
        shared_cache_paths: vec!["/shared".into()],
        ..compatible
    };
    let mut report = Report::default();
    check_cluster_profile(&mut report, &plan, &incompatible);
    assert!(report.items.iter().any(|item| {
        item.level == Level::Warn && item.message.contains("runtime.backend=pyxis")
    }));
    assert!(
        report
            .items
            .iter()
            .any(|item| { item.level == Level::Warn && item.message.contains("cache_dir") })
    );
}

#[test]
fn distributed_profile_context_preserves_effective_rendezvous_diagnostics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.nodes = Some(2);
    plan.ordered_services[0].placement.nodes = 2;
    plan.ordered_services[0].placement.mode = ServicePlacementMode::Distributed;

    let cases = [
        (crate::cluster::DistributedProfile::default(), None),
        (
            crate::cluster::DistributedProfile {
                rdzv_port: Some(31_337),
                ..Default::default()
            },
            Some("cluster profile distributed rendezvous port is fixed at 31337"),
        ),
        (
            crate::cluster::DistributedProfile {
                rdzv_port_base: Some(31_000),
                ..Default::default()
            },
            Some("cluster profile distributed rendezvous ports derive from range 31000..=31999"),
        ),
        (
            crate::cluster::DistributedProfile {
                rdzv_port_span: Some(17),
                ..Default::default()
            },
            Some("cluster profile distributed rendezvous ports derive from range 29500..=29516"),
        ),
        (
            crate::cluster::DistributedProfile {
                rdzv_port_base: Some(32_000),
                rdzv_port_span: Some(23),
                ..Default::default()
            },
            Some("cluster profile distributed rendezvous ports derive from range 32000..=32022"),
        ),
    ];

    for (distributed, expected) in cases {
        let profile = ClusterProfile {
            distributed,
            ..ClusterProfile::default()
        };
        let mut report = Report::default();
        check_distributed_profile_context(&mut report, &plan, &profile);
        assert_eq!(
            report
                .items
                .iter()
                .map(|item| item.message.as_str())
                .collect::<Vec<_>>(),
            expected.into_iter().collect::<Vec<_>>()
        );
    }
}

#[test]
fn structured_software_env_preflight_warns_for_host_side_setup() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.software_env = crate::spec::SoftwareEnvConfig {
        modules: crate::spec::ModuleEnvSpec {
            purge: false,
            load: vec!["cuda/12.4".into()],
        },
        spack: Some(crate::spec::SpackEnvSpec {
            view: tmpdir.path().join("missing-view").display().to_string(),
        }),
        env: BTreeMap::new(),
    };

    let mut report = Report::default();
    check_software_environment(&mut report, &plan);
    let text = report.render();
    assert!(text.contains("modules is host-side"));
    assert!(text.contains("Spack view is missing"));
}

#[test]
fn site_policy_profile_warns_without_mutating_specs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = runtime_plan(tmpdir.path());
    let profile = ClusterProfile {
        containers: crate::cluster::ContainerPolicyProfile {
            approved_backends: vec!["host".into()],
            ..Default::default()
        },
        slurm: crate::cluster::SlurmPolicyProfile {
            defaults: BTreeMap::from([("account".into(), "proj".into())]),
            required: BTreeMap::from([("partition".into(), "gpu".into())]),
        },
        ..ClusterProfile::default()
    };

    let mut report = Report::default();
    check_site_policy(&mut report, &plan, &profile);
    let text = report.render();
    assert!(text.contains("runtime.backend=pyxis is not listed"));
    assert!(text.contains("recommends slurm.account=proj"));
    assert!(text.contains("requires slurm.partition=gpu"));
}

#[test]
fn check_binary_and_find_binary_cover_success_and_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake = tmpdir.path().join("tool");
    write_fake_binary(&fake, "#!/bin/bash\nexit 0\n");

    let mut report = Report::default();
    assert!(check_binary(
        &mut report,
        fake.to_str().expect("path"),
        "tool is available",
        "fix it"
    ));
    assert!(report.render_verbose().contains("tool is available"));
    assert_eq!(
        find_binary(fake.to_str().expect("path")),
        Some(fake.clone())
    );

    let missing = tmpdir.path().join("missing-tool");
    assert!(!check_binary(
        &mut report,
        missing.to_str().expect("path"),
        "never",
        "install it"
    ));
    assert!(report.render().contains("required binary"));
}

#[test]
fn check_pyxis_support_error_branch_is_reported() {
    let mut report = Report::default();
    check_pyxis_support(&mut report, "/path/does/not/exist");
    assert!(report.render().contains("failed to execute"));
}

#[test]
fn cache_path_policy_and_home_warning_are_reported() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let home = std::env::var("HOME").expect("home");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from(home).join(".cache/hpc-compose"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: runtime_plan(tmpdir.path()).ordered_services,
    };
    let mut report = Report::default();
    check_cache_path_policy(&mut report, &plan);
    let text = report.render_verbose();
    assert!(text.contains("passes shared-path policy"));
    assert!(text.contains("defaults under HOME"));
    assert!(text.contains("Prepare runs on the login node"));

    let explicit_home = RuntimePlan {
        slurm: SlurmConfig {
            cache_dir: Some("~/shared-cache".into()),
            ..SlurmConfig::default()
        },
        ..plan.clone()
    };
    let mut report = Report::default();
    check_cache_path_policy(&mut report, &explicit_home);
    let text = report.render_verbose();
    assert!(text.contains("resolves under HOME"));
    assert!(text.contains("compute nodes must reuse the same cache"));

    let tmp_cache = RuntimePlan {
        cache_dir: PathBuf::from("/tmp/hpc-compose"),
        ..plan
    };
    let mut report = Report::default();
    check_cache_path_policy(&mut report, &tmp_cache);
    assert!(report.render().contains("not shared"));
}

#[test]
fn cache_dir_access_reports_creation_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let parent_file = tmpdir.path().join("not-a-dir");
    fs::write(&parent_file, "x").expect("file");
    let target = parent_file.join("cache");
    let mut report = Report::default();
    check_cache_dir_access(&mut report, &target);
    assert!(report.render().contains("not creatable"));
}

#[test]
fn local_sqsh_presence_and_mount_presence_are_reported() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join("src")).expect("src");
    fs::create_dir_all(tmpdir.path().join("deps")).expect("deps");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "image").expect("image");

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "local".into(),
            runtime_image: local_image.clone(),
            execution: ExecutionSpec::Shell("echo hi".into()),
            environment: Vec::new(),
            volumes: vec![tmpdir.path().join("src").display().to_string() + ":/src"],
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: Some(PreparedImageSpec {
                commands: vec!["echo prep".into()],
                mounts: vec![tmpdir.path().join("deps").display().to_string() + ":/deps"],
                env: Vec::new(),
                root: true,
                force_rebuild: true,
            }),
            source: ImageSource::LocalSqsh(local_image),
        }],
    };
    let mut report = Report::default();
    check_local_and_mount_paths(&mut report, &plan);
    let text = report.render_verbose();
    assert!(text.contains("local image for service 'local' is present"));
    assert!(text.contains("runtime volume for service 'local' is present"));
    assert!(text.contains("prepare mount for service 'local' is present"));
}

#[test]
fn resume_path_reports_ok_and_temp_root_warning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.resume = Some(crate::spec::ResumeConfig {
        path: "/shared/runs/demo".into(),
    });

    let mut report = Report::default();
    check_resume_path(&mut report, &plan);
    assert!(
        report
            .render_verbose()
            .contains("resume directory is configured on host storage")
    );

    plan.slurm.resume = Some(crate::spec::ResumeConfig {
        path: "/tmp/demo".into(),
    });
    let mut report = Report::default();
    check_resume_path(&mut report, &plan);
    let text = report.render();
    assert!(text.contains("node-local temporary root"));
    assert!(text.contains("slurm.resume.path"));
}

#[test]
fn skip_prepare_skips_local_services_without_prepare() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local = tmpdir.path().join("local.sqsh");
    fs::write(&local, "x").expect("local");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "local".into(),
            runtime_image: local.clone(),
            execution: ExecutionSpec::Shell("echo hi".into()),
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
            source: ImageSource::LocalSqsh(local),
        }],
    };
    let mut report = Report::default();
    check_skip_prepare_readiness(&mut report, &plan);
    assert!(report.items.is_empty());
}

#[test]
fn haicore_helper_positive_branch_is_coverable() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let task_prolog = tmpdir.path().join("task_prolog.hk");
    let helper_a = tmpdir.path().join("scratch");
    let helper_b = tmpdir.path().join("libslurmfull.so");
    let helper_c = tmpdir.path().join("libhwloc.so.15");
    fs::write(&task_prolog, "").expect("task prolog");
    fs::create_dir_all(&helper_a).expect("helper_a");
    fs::write(&helper_b, "").expect("helper_b");
    fs::write(&helper_c, "").expect("helper_c");

    let mut report = Report::default();
    check_haicore_mount_helpers_with_paths(
        &mut report,
        &task_prolog,
        &tmpdir.path().join("fallback"),
        &[&helper_a, &helper_b, &helper_c],
    );
    assert_eq!(report.items.len(), 4);
    assert_eq!(report.items[0].level, Level::Ok);
    assert_eq!(
        report.items[0].message,
        "found a Slurm task_prolog helper mount used by Pyxis sites"
    );
    assert_eq!(report.items[0].remediation, None);
    for (item, path) in report.items[1..]
        .iter()
        .zip([&helper_a, &helper_b, &helper_c])
    {
        assert_eq!(item.level, Level::Ok);
        assert_eq!(
            item.message,
            format!("site Pyxis helper path is present: {}", path.display())
        );
        assert_eq!(item.remediation, None);
    }
}

#[test]
fn haicore_missing_helpers_preserve_exact_order_messages_and_remediations() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let helper_a = tmpdir.path().join("scratch");
    let helper_b = tmpdir.path().join("libslurmfull.so");
    let helper_c = tmpdir.path().join("libhwloc.so.15");
    let mut report = Report::default();

    check_haicore_mount_helpers_with_paths(
        &mut report,
        &tmpdir.path().join("task_prolog.hk"),
        &tmpdir.path().join("task_prolog"),
        &[&helper_a, &helper_b, &helper_c],
    );

    assert_eq!(report.items.len(), 4);
    assert_eq!(report.items[0].level, Level::Warn);
    assert_eq!(
        report.items[0].message,
        "neither /etc/slurm/task_prolog.hk nor /etc/slurm/task_prolog exists on this node"
    );
    assert_eq!(
        report.items[0].remediation.as_deref(),
        Some(
            "This is expected on non-cluster machines; on sites whose Pyxis setup relies on a task_prolog helper mount, verify the required path."
        )
    );
    for (item, path) in report.items[1..]
        .iter()
        .zip([&helper_a, &helper_b, &helper_c])
    {
        assert_eq!(item.level, Level::Warn);
        assert_eq!(
            item.message,
            format!(
                "site Pyxis helper path is absent on this node: {}",
                path.display()
            )
        );
        assert_eq!(
            item.remediation.as_deref(),
            Some(
                "This is only a problem on the actual cluster if Pyxis requires this helper mount."
            )
        );
    }
    let grouped = report.grouped();
    assert_eq!(grouped.contextual_warnings.len(), 4);
    assert!(grouped.actionable_warnings.is_empty());
}

#[test]
fn cluster_bind_paths_uses_profile_required_bind_paths_when_profile_active() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let present_host = tmpdir.path().join("opt-site");
    let missing_host = tmpdir.path().join("missing-bind");
    let bare_present = tmpdir.path().join("bare-scratch");
    fs::create_dir_all(&present_host).expect("present host");
    fs::create_dir_all(&bare_present).expect("bare present");

    // Even when task_prolog.hk exists on the host, an active cluster profile
    // takes full ownership of bind-path checks and must not emit hardcoded
    // HAICORE helper items.
    let task_prolog_hk = tmpdir.path().join("task_prolog.hk");
    fs::write(&task_prolog_hk, "").expect("task_prolog.hk");

    let mut profile = ClusterProfile::default();
    profile.containers.required_bind_paths = vec![
        format!("{}:/opt/site:ro", present_host.display()),
        bare_present.display().to_string(),
        format!("{}:/opt/missing", missing_host.display()),
    ];

    let mut report = Report::default();
    check_cluster_bind_paths_with_paths(
        &mut report,
        Some(&profile),
        &task_prolog_hk,
        &tmpdir.path().join("task_prolog"),
        &[&tmpdir.path().join("unused-helper")],
    );

    assert_eq!(report.items.len(), 3, "{:?}", report.items);
    assert_eq!(report.items[0].level, Level::Ok);
    assert_eq!(
        report.items[0].message,
        format!(
            "cluster profile required bind path is present: {}",
            present_host.display()
        )
    );
    assert_eq!(report.items[1].level, Level::Ok);
    assert_eq!(
        report.items[1].message,
        format!(
            "cluster profile required bind path is present: {}",
            bare_present.display()
        )
    );
    assert_eq!(report.items[2].level, Level::Warn);
    assert!(report.items[2].contextual);
    assert_eq!(
        report.items[2].message,
        format!(
            "cluster profile required bind path is absent on this node: {}",
            missing_host.display()
        )
    );
    assert!(
        report
            .items
            .iter()
            .all(|item| !item.message.contains("task_prolog")
                && !item.message.contains("Pyxis helper")),
        "active profile must suppress hardcoded HAICORE helper checks: {:?}",
        report.items
    );

    // An active profile with empty required_bind_paths emits nothing.
    let empty_profile = ClusterProfile::default();
    let mut empty_report = Report::default();
    check_cluster_bind_paths_with_paths(
        &mut empty_report,
        Some(&empty_profile),
        &task_prolog_hk,
        &tmpdir.path().join("task_prolog"),
        &[&tmpdir.path().join("unused-helper")],
    );
    assert!(empty_report.items.is_empty(), "{:?}", empty_report.items);
}

#[test]
fn cluster_bind_paths_runs_haicore_helpers_only_when_unprofiled_with_task_prolog_hk() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let task_prolog_hk = tmpdir.path().join("task_prolog.hk");
    let fallback_prolog = tmpdir.path().join("task_prolog");
    let helper_present = tmpdir.path().join("scratch");
    let helper_absent = tmpdir.path().join("libhwloc.so.15");
    fs::create_dir_all(&helper_present).expect("helper_present");

    // 1. Unprofiled non-HAICORE host (task_prolog.hk absent, even if generic
    //    task_prolog exists): emit zero spurious HAICORE/RHEL warnings.
    fs::write(&fallback_prolog, "").expect("generic task_prolog");
    let mut non_haicore = Report::default();
    check_cluster_bind_paths_with_paths(
        &mut non_haicore,
        None,
        &task_prolog_hk,
        &fallback_prolog,
        &[&helper_present, &helper_absent],
    );
    assert!(
        non_haicore.items.is_empty(),
        "unprofiled non-HAICORE host must not emit HAICORE helper items: {:?}",
        non_haicore.items
    );

    // 2. Unprofiled HAICORE host (task_prolog.hk present): preserve HAICORE
    //    bind-path helper checks.
    fs::write(&task_prolog_hk, "").expect("task_prolog.hk");
    let mut haicore = Report::default();
    check_cluster_bind_paths_with_paths(
        &mut haicore,
        None,
        &task_prolog_hk,
        &fallback_prolog,
        &[&helper_present, &helper_absent],
    );
    assert_eq!(haicore.items.len(), 3, "{:?}", haicore.items);
    assert_eq!(haicore.items[0].level, Level::Ok);
    assert_eq!(
        haicore.items[0].message,
        "found a Slurm task_prolog helper mount used by Pyxis sites"
    );
    assert_eq!(haicore.items[1].level, Level::Ok);
    assert_eq!(
        haicore.items[1].message,
        format!(
            "site Pyxis helper path is present: {}",
            helper_present.display()
        )
    );
    assert_eq!(haicore.items[2].level, Level::Warn);
    assert!(haicore.items[2].contextual);
    assert_eq!(
        haicore.items[2].message,
        format!(
            "site Pyxis helper path is absent on this node: {}",
            helper_absent.display()
        )
    );
}

#[test]
fn metrics_collectors_are_reported_as_contextual_warnings() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let _guard = env_lock().lock().expect("lock");
    let old_path = env::var_os("PATH");
    unsafe {
        env::set_var("PATH", tmpdir.path());
    }
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.metrics = Some(MetricsConfig {
        enabled: Some(true),
        interval: Some(crate::spec::SpecDuration(5)),
        collectors: vec![MetricsCollector::Gpu, MetricsCollector::Slurm],
    });

    let mut report = Report::default();
    check_metrics_collectors(&mut report, &plan);
    let grouped = report.grouped();
    assert_eq!(report.items.len(), 2);
    assert_eq!(grouped.contextual_warnings.len(), 2);
    assert!(grouped.actionable_warnings.is_empty());
    assert_eq!(report.items[0].level, Level::Warn);
    assert_eq!(
        report.items[0].message,
        "metrics collector 'gpu' requested but none of 'nvidia-smi', 'amd-smi', or 'rocm-smi' was found on this node"
    );
    assert_eq!(
        report.items[0].remediation.as_deref(),
        Some(
            "GPU metrics are best-effort. This is expected on some login nodes; verify that compute nodes providing GPUs also provide nvidia-smi (NVIDIA) or amd-smi/rocm-smi (AMD ROCm) if you want runtime GPU telemetry."
        )
    );
    assert_eq!(report.items[1].level, Level::Warn);
    assert_eq!(
        report.items[1].message,
        "metrics collector 'slurm' requested but 'sstat' was not found on this node"
    );
    assert_eq!(
        report.items[1].remediation.as_deref(),
        Some(
            "Step-level CPU and memory telemetry is best-effort. This is expected on some login nodes; verify that compute nodes provide sstat and that Slurm accounting is enabled if you want runtime stats."
        )
    );

    match old_path {
        Some(path) => unsafe { env::set_var("PATH", path) },
        None => unsafe { env::remove_var("PATH") },
    }
}

#[test]
fn available_metrics_collectors_preserve_exact_order_and_messages() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let _guard = env_lock().lock().expect("lock");
    let nvidia_smi = tmpdir.path().join("nvidia-smi");
    let sstat = tmpdir.path().join("sstat");
    write_fake_binary(&nvidia_smi, "#!/bin/bash\nexit 0\n");
    write_fake_binary(&sstat, "#!/bin/bash\nexit 0\n");
    let old_path = env::var_os("PATH");
    unsafe {
        env::set_var("PATH", tmpdir.path());
    }
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.metrics = Some(MetricsConfig {
        enabled: Some(true),
        interval: Some(crate::spec::SpecDuration(5)),
        collectors: vec![MetricsCollector::Gpu, MetricsCollector::Slurm],
    });

    let mut report = Report::default();
    check_metrics_collectors(&mut report, &plan);

    assert_eq!(report.items.len(), 2);
    assert_eq!(report.items[0].level, Level::Ok);
    assert_eq!(
        report.items[0].message,
        format!(
            "metrics collector 'gpu' can query nvidia-smi: {}",
            nvidia_smi.display()
        )
    );
    assert_eq!(report.items[0].remediation, None);
    assert_eq!(report.items[1].level, Level::Ok);
    assert_eq!(
        report.items[1].message,
        format!(
            "metrics collector 'slurm' can query sstat: {}",
            sstat.display()
        )
    );
    assert_eq!(report.items[1].remediation, None);

    match old_path {
        Some(path) => unsafe { env::set_var("PATH", path) },
        None => unsafe { env::remove_var("PATH") },
    }
}

#[test]
fn http_readiness_requires_curl_on_host() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let _guard = env_lock().lock().expect("lock");
    let old_path = env::var_os("PATH");
    unsafe {
        env::set_var("PATH", tmpdir.path());
    }
    let mut plan = runtime_plan(tmpdir.path());
    plan.ordered_services[0].readiness = Some(ReadinessSpec::Http {
        url: "http://127.0.0.1:8080/health".into(),
        status_code: 200,
        timeout: Some(crate::spec::SpecDuration(30)),
    });

    let report = run(&plan, &Options::default());
    assert!(report.items.iter().any(|item| {
        item.message
            .contains("HTTP readiness checks require 'curl' on the host")
    }));

    match old_path {
        Some(path) => unsafe { env::set_var("PATH", path) },
        None => unsafe { env::remove_var("PATH") },
    }
}

#[test]
fn multi_node_preflight_requires_scontrol_and_rejects_localhost_distributed_readiness() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join("src")).expect("src");
    fs::create_dir_all(tmpdir.path().join("deps")).expect("deps");
    let srun = tmpdir.path().join("srun");
    let sbatch = tmpdir.path().join("sbatch");
    let enroot = tmpdir.path().join("enroot");
    write_fake_binary(
        &srun,
        "#!/bin/bash\nif [[ \"${1:-}\" == \"--help\" ]]; then echo 'usage: srun --container-image=IMAGE'; fi\n",
    );
    write_fake_binary(&sbatch, "#!/bin/bash\nexit 0\n");
    write_fake_binary(&enroot, "#!/bin/bash\nexit 0\n");

    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.nodes = Some(2);
    plan.ordered_services[0].placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(1),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };
    plan.ordered_services[0].readiness = Some(ReadinessSpec::Tcp {
        host: None,
        port: 29500,
        timeout: None,
    });

    let report = run(
        &plan,
        &Options {
            enroot_bin: enroot.display().to_string(),
            sbatch_bin: sbatch.display().to_string(),
            srun_bin: srun.display().to_string(),
            scontrol_bin: tmpdir.path().join("missing-scontrol").display().to_string(),
            require_submit_tools: true,
            skip_prepare: false,
            ..Options::default()
        },
    );
    let text = report.render();
    assert!(text.contains("required binary"));
    assert!(text.contains("multi-node service 'app' uses readiness"));
}

#[test]
fn registry_helpers_cover_multiple_paths_and_parsing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let creds = tmpdir.path().join(".credentials");
    fs::write(
        &creds,
        "\n# comment\nmachine registry-1.docker.io login foo password bar\nmachine nvcr.io login x password y\nmachine authn.nvidia.com login a password b\nmachine registry.scc.kit.edu login c password d\nmachine ghcr.io login e password f\nignored line\n",
    )
    .expect("creds");

    let entries = credential_entries(Some(&creds)).expect("entries");
    assert!(entries.contains("registry-1.docker.io"));
    assert!(entries.contains("nvcr.io"));
    assert!(entries.contains("authn.nvidia.com"));
    assert!(entries.contains("registry.scc.kit.edu"));
    assert!(entries.contains("ghcr.io"));
    assert_eq!(
        registry_host_for_remote("docker://redis:7"),
        "registry-1.docker.io"
    );
    assert_eq!(host_path_from_mount("/tmp/a:/b"), "/tmp/a");
    assert_eq!(host_path_from_mount("/tmp/a"), "/tmp/a");
    assert_eq!(
        credential_path_display(None),
        "ENROOT_CONFIG_PATH/.credentials"
    );
    assert_eq!(
        credential_path_display(Some(&creds)),
        creds.display().to_string()
    );
}

#[test]
fn registry_credentials_cover_ok_and_warn_variants() {
    let _guard = env_lock().lock().expect("lock");
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let config_dir = tmpdir.path().join("enroot-config");
    fs::create_dir_all(&config_dir).expect("config_dir");
    let creds = config_dir.join(".credentials");
    fs::write(
        &creds,
        "machine registry-1.docker.io login foo password bar\nmachine nvcr.io login x password y\nmachine authn.nvidia.com login a password b\nmachine registry.scc.kit.edu login c password d\nmachine ghcr.io login e password f\n",
    )
    .expect("creds");
    let old_enroot = env::var_os("ENROOT_CONFIG_PATH");
    let old_xdg = env::var_os("XDG_CONFIG_HOME");
    unsafe {
        env::set_var("ENROOT_CONFIG_PATH", &config_dir);
        env::remove_var("XDG_CONFIG_HOME");
    }

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            RuntimeService {
                read_only: false,
                name: "hub".into(),
                runtime_image: tmpdir.path().join("hub.sqsh"),
                execution: ExecutionSpec::Shell("echo hi".into()),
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
                source: ImageSource::Remote("docker://redis:7".into()),
            },
            RuntimeService {
                read_only: false,
                name: "ngc".into(),
                runtime_image: tmpdir.path().join("ngc.sqsh"),
                execution: ExecutionSpec::Shell("echo hi".into()),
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
                source: ImageSource::Remote("docker://nvcr.io/nvidia/pytorch:24.01-py3".into()),
            },
            RuntimeService {
                read_only: false,
                name: "kit".into(),
                runtime_image: tmpdir.path().join("kit.sqsh"),
                execution: ExecutionSpec::Shell("echo hi".into()),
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
                source: ImageSource::Remote("docker://registry.scc.kit.edu#proj/app:latest".into()),
            },
            RuntimeService {
                read_only: false,
                name: "ghcr".into(),
                runtime_image: tmpdir.path().join("ghcr.sqsh"),
                execution: ExecutionSpec::Shell("echo hi".into()),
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
                source: ImageSource::Remote("docker://ghcr.io/example/private:latest".into()),
            },
            RuntimeService {
                read_only: false,
                name: "local".into(),
                runtime_image: tmpdir.path().join("local.sqsh"),
                execution: ExecutionSpec::Shell("echo hi".into()),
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
                source: ImageSource::LocalSqsh(tmpdir.path().join("local.sqsh")),
            },
        ],
    };

    let mut report = Report::default();
    check_registry_credentials(&mut report, &plan);
    let text = report.render_verbose();
    assert!(text.contains("Docker Hub credentials detected"));
    assert!(text.contains("NGC credentials detected"));
    assert!(
        text.contains("registry credentials detected for 'registry.scc.kit.edu' (service 'kit')")
    );
    assert!(text.contains("registry credentials detected for 'ghcr.io'"));
    assert!(!text.contains("service 'local'"));

    fs::write(&creds, "machine nvcr.io login x password y\n").expect("partial creds");
    let mut report = Report::default();
    check_registry_credentials(&mut report, &plan);
    let text = report.render();
    assert!(text.contains("Docker Hub credentials not found"));
    assert!(text.contains("NGC credentials look incomplete"));
    assert!(text.contains("credentials for registry 'registry.scc.kit.edu' were not found"));
    assert!(text.contains("credentials for registry 'ghcr.io' were not found"));

    unsafe {
        match old_enroot {
            Some(v) => env::set_var("ENROOT_CONFIG_PATH", v),
            None => env::remove_var("ENROOT_CONFIG_PATH"),
        }
        match old_xdg {
            Some(v) => env::set_var("XDG_CONFIG_HOME", v),
            None => env::remove_var("XDG_CONFIG_HOME"),
        }
    }
}

#[test]
fn enroot_credentials_path_and_entries_cover_env_and_error_cases() {
    let _guard = env_lock().lock().expect("lock");
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let old_enroot = env::var_os("ENROOT_CONFIG_PATH");
    let old_xdg = env::var_os("XDG_CONFIG_HOME");

    let cfg = tmpdir.path().join("cfg");
    let xdg = tmpdir.path().join("xdg");
    unsafe {
        env::set_var("ENROOT_CONFIG_PATH", &cfg);
        env::remove_var("XDG_CONFIG_HOME");
    }
    assert_eq!(enroot_credentials_path(), Some(cfg.join(".credentials")));

    unsafe {
        env::remove_var("ENROOT_CONFIG_PATH");
        env::set_var("XDG_CONFIG_HOME", &xdg);
    }
    assert_eq!(
        enroot_credentials_path(),
        Some(xdg.join("enroot/.credentials"))
    );

    let missing = tmpdir.path().join("missing.credentials");
    assert!(
        credential_entries(Some(&missing))
            .expect("missing")
            .is_empty()
    );
    let dir_err = credential_entries(Some(tmpdir.path())).expect_err("dir should fail");
    assert!(dir_err.to_string().contains("failed to read"));
    assert!(find_binary("definitely-not-on-path").is_none());

    unsafe {
        match old_enroot {
            Some(v) => env::set_var("ENROOT_CONFIG_PATH", v),
            None => env::remove_var("ENROOT_CONFIG_PATH"),
        }
        match old_xdg {
            Some(v) => env::set_var("XDG_CONFIG_HOME", v),
            None => env::remove_var("XDG_CONFIG_HOME"),
        }
    }
}

#[test]
fn host_module_command_available_detects_moduleshome_init_bash() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    assert!(!host_module_command_available_with(
        tmpdir.path().to_str(),
        &[],
        false
    ));
    let init_dir = tmpdir.path().join("init");
    fs::create_dir_all(&init_dir).expect("init dir");
    fs::write(init_dir.join("bash"), "module() { :; }\n").expect("init bash");
    assert!(host_module_command_available_with(
        tmpdir.path().to_str(),
        &[],
        false
    ));
}

#[test]
fn preflight_probes_pyxis_isolation_flags_and_container_verify_prereqs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_srun = tmpdir.path().join("srun");
    write_fake_binary(
        &fake_srun,
        "#!/bin/sh\necho 'Usage: srun [--container-image=IMAGE] [--container-readonly]'\n",
    );
    let mut plan = RuntimePlan {
        name: "iso-preflight".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig {
            backend: crate::spec::RuntimeBackend::Pyxis,
            gpu: crate::spec::RuntimeGpuPolicy::Auto,
            verify: Some(crate::spec::RuntimeVerifyConfig {
                policy: crate::trust::ContainerTrustPolicy::BlessedBase,
                method: crate::spec::RuntimeVerifyMethod::SshSig,
                key: Some(tmpdir.path().join("missing.pub").display().to_string()),
                cert_identity: None,
                cert_oidc_issuer: None,
                require_digest: Some(true),
                at_launch: false,
            }),
            isolation: Some(crate::spec::RuntimeIsolationConfig {
                mount_home: Some(false),
                remap_root: Some(false),
            }),
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: true,
            name: "app".into(),
            runtime_image: tmpdir.path().join("app.sqsh"),
            execution: ExecutionSpec::Shell("echo ok".into()),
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
            source: ImageSource::Remote("docker://python:3.12".into()),
        }],
    };
    let mut report = Report::default();
    super::tools::check_pyxis_support_for_plan(
        &mut report,
        &fake_srun.display().to_string(),
        Some(&plan),
    );
    let rendered = report.render_verbose();
    assert!(
        rendered.contains("--no-container-mount-home")
            && rendered.contains("--no-container-remap-root"),
        "missing Pyxis isolation flags must be reported: {rendered}"
    );
    assert!(
        !rendered.contains("--container-readonly is not listed"),
        "supported --container-readonly must not fail: {rendered}"
    );

    // Check container verification key probe fails when missing.
    let mut vreport = Report::default();
    super::tools::check_container_verification_prerequisites(&mut vreport, &plan);
    let vtext = vreport.render_verbose();
    assert!(vtext.contains("missing.pub"), "{vtext}");

    // When key exists, verification prereq check passes cleanly.
    let real_key = tmpdir.path().join("verify.pub");
    fs::write(
        &real_key,
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMockKey test@hpc\n",
    )
    .expect("key");
    plan.runtime.verify.as_mut().unwrap().key = Some(real_key.display().to_string());
    let mut ok_report = Report::default();
    super::tools::check_container_verification_prerequisites(&mut ok_report, &plan);
    assert!(!ok_report.has_errors(), "{}", ok_report.render_verbose());
}

#[test]
fn distributed_launch_hints_cover_rendezvous_fabrics_nproc_and_execution_shapes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    // Single-node service is skipped completely.
    plan.ordered_services[0].placement.nodes = 1;
    let mut report = Report::default();
    check_distributed_launch_hints(&mut report, &plan, None);
    assert!(report.items.is_empty());

    // Multi-node with ImageDefault (no rendezvous ref), no fabric env, and nproc mismatch via plan.slurm.gpus_per_node.
    plan.slurm.gpus_per_node = Some(4);
    plan.ordered_services[0].placement.nodes = 2;
    plan.ordered_services[0].execution = ExecutionSpec::ImageDefault;
    plan.ordered_services[0].environment = vec![("NPROC_PER_NODE".into(), "2".into())];
    let mut profile = ClusterProfile::default();
    profile
        .network
        .nccl_env
        .insert("NCCL_IB_DISABLE".into(), "0".into());

    let mut report = Report::default();
    check_distributed_launch_hints(&mut report, &plan, Some(&profile));
    assert!(report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("does not reference generated distributed rendezvous env")
    }));
    assert!(report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("has no NCCL/UCX/OFI env and cluster profile has distributed env hints")
    }));
    assert!(report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("sets nproc_per_node=2, but GPU request implies 4 process(es) per node")
    }));

    // UCX / OFI recommendations also trigger fabric hint; Exec referencing rendezvous + matching nproc clears warnings.
    for fabric in ["ucx", "ofi"] {
        let mut fabric_profile = ClusterProfile::default();
        match fabric {
            "ucx" => {
                fabric_profile
                    .network
                    .ucx_env
                    .insert("UCX_TLS".into(), "rc".into());
            }
            "ofi" => {
                fabric_profile
                    .network
                    .ofi_env
                    .insert("FI_PROVIDER".into(), "efa".into());
            }
            _ => unreachable!(),
        }
        let mut fab_report = Report::default();
        check_distributed_launch_hints(&mut fab_report, &plan, Some(&fabric_profile));
        assert!(
            fab_report.items.iter().any(|i| {
                i.level == Level::Warn && i.message.contains("has no NCCL/UCX/OFI env")
            }),
            "expected fabric warning for {fabric}"
        );
    }

    // Exec referencing HPC_COMPOSE_DIST_RDZV_ENDPOINT + service NCCL_ env + matching HPC_COMPOSE_DIST_NPROC_PER_NODE -> 0 warnings.
    plan.ordered_services[0].execution = ExecutionSpec::Exec(vec![
        "torchrun".into(),
        "--rdzv_endpoint=$HPC_COMPOSE_DIST_RDZV_ENDPOINT".into(),
    ]);
    plan.ordered_services[0].slurm.gpus_per_node = Some(8);
    plan.ordered_services[0].environment = vec![
        ("NCCL_DEBUG".into(), "INFO".into()),
        ("HPC_COMPOSE_DIST_NPROC_PER_NODE".into(), "8".into()),
    ];
    let mut clean_report = Report::default();
    check_distributed_launch_hints(&mut clean_report, &plan, Some(&profile));
    assert!(
        clean_report.items.is_empty(),
        "expected no warnings when rendezvous, fabric env, and nproc match: {:?}",
        clean_report.items
    );

    // When profile.distributed.env already provides UCX_ env, fabric warning is suppressed even without service env.
    plan.ordered_services[0].environment =
        vec![("HPC_COMPOSE_DIST_NPROC_PER_NODE".into(), "8".into())];
    profile
        .distributed
        .env
        .insert("UCX_NET_DEVICES".into(), "mlx5_0:1".into());
    let mut dist_env_report = Report::default();
    check_distributed_launch_hints(&mut dist_env_report, &plan, Some(&profile));
    assert!(
        dist_env_report.items.is_empty(),
        "{:?}",
        dist_env_report.items
    );
}

#[test]
fn site_policy_checks_backends_defaults_required_and_all_26_slurm_policy_keys() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm = SlurmConfig {
        partition: Some("gpu".into()),
        account: Some("acct1".into()),
        qos: Some("normal".into()),
        reservation: Some("res1".into()),
        licenses: Some("fs:1".into()),
        time: Some("01:00:00".into()),
        constraint: Some("a100".into()),
        gres: Some("gpu:2".into()),
        mem: Some("64G".into()),
        mem_per_gpu: Some("32G".into()),
        nodes: Some(2),
        ntasks: Some(8),
        ntasks_per_node: Some(4),
        cpus_per_task: Some(6),
        cpus_per_gpu: Some(12),
        gpus: Some(4),
        gpus_per_node: Some(2),
        gpus_per_task: Some(1),
        gpu_bind: Some("closest".into()),
        cpu_bind: Some("cores".into()),
        mem_bind: Some("local".into()),
        distribution: Some("block:cyclic".into()),
        hint: Some("nomultithread".into()),
        cache_dir: Some("/shared/cache".into()),
        output: Some("logs/out.log".into()),
        error: Some("logs/err.log".into()),
        ..SlurmConfig::default()
    };

    let all_26_keys: [(&str, &str); 26] = [
        ("partition", "gpu"),
        ("account", "acct1"),
        ("qos", "normal"),
        ("reservation", "res1"),
        ("licenses", "fs:1"),
        ("time", "01:00:00"),
        ("constraint", "a100"),
        ("gres", "gpu:2"),
        ("mem", "64G"),
        ("mem_per_gpu", "32G"),
        ("nodes", "2"),
        ("ntasks", "8"),
        ("ntasks_per_node", "4"),
        ("cpus_per_task", "6"),
        ("cpus_per_gpu", "12"),
        ("gpus", "4"),
        ("gpus_per_node", "2"),
        ("gpus_per_task", "1"),
        ("gpu_bind", "closest"),
        ("cpu_bind", "cores"),
        ("mem_bind", "local"),
        ("distribution", "block:cyclic"),
        ("hint", "nomultithread"),
        ("cache_dir", "/shared/cache"),
        ("output", "logs/out.log"),
        ("error", "logs/err.log"),
    ];

    let mut profile = ClusterProfile::default();
    profile.containers.approved_backends = vec!["pyxis".into(), "apptainer".into()];
    for (k, v) in all_26_keys {
        profile.slurm.required.insert(k.into(), v.into());
        // Defaults already satisfied must stay silent.
        profile.slurm.defaults.insert(k.into(), v.into());
    }
    // Unknown key falls through `_ => None` and warns as missing.
    profile
        .slurm
        .required
        .insert("unknown_slurm_key".into(), "val".into());

    let mut report = Report::default();
    check_site_policy(&mut report, &plan, &profile);
    assert!(report.items.iter().any(|i| {
        i.level == Level::Ok && i.message == "cluster profile approves runtime.backend=pyxis"
    }));
    for (k, v) in all_26_keys {
        assert!(
            report.items.iter().any(|i| {
                i.level == Level::Ok
                    && i.message == format!("cluster profile required slurm.{k} is set to {v}")
            }),
            "missing Ok for required key {k}"
        );
    }
    assert!(report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("requires slurm.unknown_slurm_key=val, but the spec does not set it")
    }));

    // Mismatched backend, missing default, required mismatch, and required missing.
    let mut strict_profile = ClusterProfile::default();
    strict_profile.containers.approved_backends = vec!["apptainer".into()];
    strict_profile
        .slurm
        .defaults
        .insert("partition".into(), "cpu".into());
    strict_profile
        .slurm
        .required
        .insert("account".into(), "other-acct".into());
    strict_profile
        .slurm
        .required
        .insert("qos".into(), "urgent".into());
    plan.slurm.partition = None;
    plan.slurm.qos = None;

    let mut mismatch_report = Report::default();
    check_site_policy(&mut mismatch_report, &plan, &strict_profile);
    assert!(mismatch_report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("runtime.backend=pyxis is not listed in cluster profile containers.approved_backends")
    }));
    assert!(mismatch_report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("recommends slurm.partition=cpu, but the spec does not set it")
    }));
    assert!(mismatch_report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("requires slurm.account=other-acct, but the spec sets acct1")
    }));
    assert!(mismatch_report.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("requires slurm.qos=urgent, but the spec does not set it")
    }));
}

#[test]
fn mpi_support_covers_missing_bin_empty_exit_profile_mismatches_intel_pmi_and_host_mpi() {
    let _guard = env_lock();
    let prev_pmi = env::var_os("I_MPI_PMI_LIBRARY");
    unsafe { env::remove_var("I_MPI_PMI_LIBRARY") };

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("none").expect("mpi type"),
        profile: Some(MpiProfile::Openmpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });

    // 1. Missing srun binary -> warn.
    let missing_srun = tmpdir.path().join("missing-srun");
    let mut report_missing = Report::default();
    check_mpi_support(
        &mut report_missing,
        missing_srun.to_str().unwrap(),
        &plan,
        None,
    );
    assert!(
        report_missing
            .items
            .iter()
            .any(|i| { i.level == Level::Warn && i.message.contains("failed to query") })
    );

    // 2. Non-zero exit with empty output -> warn.
    let failing_srun = tmpdir.path().join("failing-srun");
    crate::platform::write_test_script(&failing_srun, "#!/bin/sh\nexit 1\n");
    let mut report_empty = Report::default();
    check_mpi_support(
        &mut report_empty,
        failing_srun.to_str().unwrap(),
        &plan,
        None,
    );
    assert!(report_empty.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("exited without listing MPI plugin types")
    }));

    // 3. Fake srun listing only pmix & pmi2; test mismatches across Openmpi, Mpich, IntelMpi.
    let fake_srun = tmpdir.path().join("fake-srun");
    crate::platform::write_test_script(
        &fake_srun,
        "#!/bin/sh\necho 'MPI plugin types are...'\necho '  pmix'\necho '  pmi2'\n",
    );

    let mut cluster_profile = ClusterProfile::default();
    let mut mpi_env = BTreeMap::new();
    mpi_env.insert("OMPI_MCA_btl".into(), "self,vader".into());
    cluster_profile
        .mpi_installations
        .push(MpiInstallationProfile {
            name: "openmpi-5".into(),
            implementation: crate::spec::MpiImplementation::Openmpi,
            bind_paths: vec!["/opt/openmpi:/opt/openmpi:ro".into()],
            env: mpi_env,
            ..MpiInstallationProfile::default()
        });

    // Openmpi with MpiType::None -> unadvertised + profile mismatch + missing host_mpi snippet.
    let mut report_ompi = Report::default();
    check_mpi_support(
        &mut report_ompi,
        fake_srun.to_str().unwrap(),
        &plan,
        Some(&cluster_profile),
    );
    assert!(
        report_ompi
            .items
            .iter()
            .any(|i| { i.level == Level::Warn && i.message.contains("did not advertise it") })
    );
    assert!(report_ompi.items.iter().any(|i| {
        i.level == Level::Warn && i.message.contains("MPI profile 'openmpi' usually expects")
    }));
    assert!(report_ompi.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message.contains("host_mpi is not configured")
            && i.remediation
                .as_deref()
                .is_some_and(|r| r.contains("bind_paths:") && r.contains("OMPI_MCA_btl"))
    }));

    // Mpich with MpiType::None -> profile mismatch.
    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("none").expect("mpi type"),
        profile: Some(MpiProfile::Mpich),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let mut report_mpich = Report::default();
    check_mpi_support(&mut report_mpich, fake_srun.to_str().unwrap(), &plan, None);
    assert!(report_mpich.items.iter().any(|i| {
        i.level == Level::Warn && i.message.contains("MPI profile 'mpich' usually expects")
    }));

    // IntelMpi with MpiType::Pmix -> profile mismatch + missing I_MPI_PMI_LIBRARY.
    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmix").expect("mpi type"),
        profile: Some(MpiProfile::IntelMpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let mut report_intel = Report::default();
    check_mpi_support(&mut report_intel, fake_srun.to_str().unwrap(), &plan, None);
    assert!(report_intel.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("MPI profile 'intel_mpi' usually expects")
    }));
    assert!(report_intel.items.iter().any(|i| {
        i.level == Level::Warn
            && i.message
                .contains("uses MPI profile 'intel_mpi' without I_MPI_PMI_LIBRARY")
    }));

    // Providing pmi_library in cluster profile suppresses missing I_MPI_PMI_LIBRARY warning.
    let mut intel_profile = ClusterProfile::default();
    intel_profile
        .mpi_installations
        .push(MpiInstallationProfile {
            name: "intel-mpi".into(),
            implementation: crate::spec::MpiImplementation::IntelMpi,
            pmi_library: Some("/usr/lib64/libpmi2.so".into()),
            ..MpiInstallationProfile::default()
        });
    plan.ordered_services[0].slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmi2").expect("mpi type"),
        profile: Some(MpiProfile::IntelMpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let mut report_intel_ok = Report::default();
    check_mpi_support(
        &mut report_intel_ok,
        fake_srun.to_str().unwrap(),
        &plan,
        Some(&intel_profile),
    );
    assert!(report_intel_ok.items.iter().any(|i| {
        i.level == Level::Ok
            && i.message
                .contains("is compatible with slurm.mpi.type='pmi2'")
    }));
    assert!(
        !report_intel_ok
            .items
            .iter()
            .any(|i| { i.message.contains("without I_MPI_PMI_LIBRARY") })
    );

    if let Some(val) = prev_pmi {
        unsafe { env::set_var("I_MPI_PMI_LIBRARY", val) };
    }
}

#[test]
fn storage_checks_cover_runtime_root_sif_mounts_disk_space_probes_and_skip_prepare() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());

    // 1. check_runtime_root_policy: None -> silent; /tmp/bad -> Error; /shared -> Ok.
    let mut rr_none = Report::default();
    check_runtime_root_policy(&mut rr_none, &plan);
    assert!(rr_none.items.is_empty());

    plan.slurm.runtime_root = Some("/tmp/bad-runtime-root".into());
    let mut rr_bad = Report::default();
    check_runtime_root_policy(&mut rr_bad, &plan);
    assert!(rr_bad.items.iter().any(|i| i.level == Level::Error));

    plan.slurm.runtime_root = Some("/shared/project/runtime".into());
    let mut rr_ok = Report::default();
    check_runtime_root_policy(&mut rr_ok, &plan);
    assert!(rr_ok.items.iter().any(|i| {
        i.level == Level::Ok && i.message.contains("runtime root passes shared-path policy")
    }));

    // 2. check_cache_dir_access: writable Ok + non-writable Error (when non-root on unix).
    let good_cache = tmpdir.path().join("good-cache");
    let mut acc_ok = Report::default();
    check_cache_dir_access(&mut acc_ok, &good_cache);
    assert!(
        acc_ok
            .items
            .iter()
            .any(|i| { i.level == Level::Ok && i.message.contains("cache directory is writable") })
    );

    #[cfg(unix)]
    if unsafe { libc::geteuid() } != 0 {
        let ro_cache = tmpdir.path().join("ro-cache");
        fs::create_dir_all(&ro_cache).expect("mkdir ro");
        fs::set_permissions(&ro_cache, fs::Permissions::from_mode(0o555)).expect("chmod 555");
        let mut acc_ro = Report::default();
        check_cache_dir_access(&mut acc_ro, &ro_cache);
        fs::set_permissions(&ro_cache, fs::Permissions::from_mode(0o755)).expect("restore 755");
        assert!(
            acc_ro
                .items
                .iter()
                .any(|i| { i.level == Level::Error && i.message.contains("is not writable") })
        );
    }

    // 3. LocalSif present & missing, plus absolute vs relative missing mounts.
    let existing_sif = tmpdir.path().join("model.sif");
    fs::write(&existing_sif, b"SIF").expect("write sif");
    plan.ordered_services[0].source = ImageSource::LocalSif(existing_sif.clone());
    plan.ordered_services[0].volumes = vec![
        "/nonexistent/abs/mount:/abs".into(),
        "nonexistent-rel-mount:/rel".into(),
    ];
    plan.ordered_services[0].prepare = None;
    let mut sif_present = Report::default();
    check_local_and_mount_paths(&mut sif_present, &plan);
    assert!(sif_present.items.iter().any(|i| {
        i.level == Level::Ok
            && i.message
                .contains("local SIF image for service 'app' is present")
    }));
    assert!(sif_present.items.iter().any(|i| {
        i.level == Level::Error
            && i.message.contains("/nonexistent/abs/mount")
            && i.remediation
                .as_deref()
                .is_some_and(|r| r.contains("ws_allocate"))
    }));
    assert!(sif_present.items.iter().any(|i| {
        i.level == Level::Error
            && i.message.contains("nonexistent-rel-mount")
            && i.remediation
                .as_deref()
                .is_some_and(|r| r.contains("For remote runs"))
    }));

    plan.ordered_services[0].source = ImageSource::LocalSif(tmpdir.path().join("missing.sif"));
    plan.ordered_services[0].volumes.clear();
    let mut sif_missing = Report::default();
    check_local_and_mount_paths(&mut sif_missing, &plan);
    assert!(sif_missing.items.iter().any(|i| {
        i.level == Level::Error
            && i.message
                .contains("local SIF image for service 'app' does not exist")
            && i.remediation.as_deref().is_some_and(|r| r.contains(".sif"))
    }));

    // 4. check_disk_space_with_available: None, ample (>=2 GiB), low (<2 GiB).
    let mut ds_none = Report::default();
    check_disk_space_with_available(&mut ds_none, &good_cache, None);
    assert!(ds_none.items.is_empty());

    let mut ds_ample = Report::default();
    check_disk_space_with_available(&mut ds_ample, &good_cache, Some(3 * 1024 * 1024 * 1024));
    assert!(ds_ample.items.is_empty());

    let mut ds_low = Report::default();
    check_disk_space_with_available(&mut ds_low, &good_cache, Some(512 * 1024 * 1024));
    assert_eq!(ds_low.items.len(), 1);
    assert_eq!(ds_low.items[0].level, Level::Warn);
    assert!(ds_low.items[0].message.contains("0.5 GiB available"));

    // 5. check_skip_prepare_readiness skips ImageSource::Host.
    plan.ordered_services[0].source = ImageSource::Host;
    let mut skip_host = Report::default();
    check_skip_prepare_readiness(&mut skip_host, &plan);
    assert!(skip_host.items.is_empty());

    // 6. check_shared_fs_probes: missing scancel binary -> early Error.
    plan.slurm.runtime_root = None;
    plan.cache_dir = tmpdir.path().join("probe-cache");
    let mut probe_no_scancel = Report::default();
    check_shared_fs_probes(
        &mut probe_no_scancel,
        &plan,
        &Options {
            sbatch_bin: tmpdir.path().join("unused-sbatch").display().to_string(),
            scancel_bin: tmpdir.path().join("missing-scancel").display().to_string(),
            fs_probes: true,
            ..Options::default()
        },
        &super::NoopFsProbeReporter,
    );
    assert!(
        probe_no_scancel
            .items
            .iter()
            .any(|i| { i.level == Level::Error && i.message.contains("scancel") })
    );

    // 7. check_shared_fs_probes: fake sbatch reporting <2 GiB headroom emits Ok + low-headroom Warn.
    let fake_sbatch = tmpdir.path().join("fake-sbatch-low-headroom");
    let fake_scancel = tmpdir.path().join("fake-scancel-ok");
    crate::platform::write_test_script(
        &fake_sbatch,
        "#!/bin/sh\nfor arg in \"$@\"; do script=\"$arg\"; done\ndir=\"$(dirname \"$script\")\"\nprintf 'compute:ok\\n' > \"$dir/compute-sentinel\"\nprintf 'status=ok\\navailable_kb=524288\\n' > \"$dir/result.env\"\necho 424242\n",
    );
    crate::platform::write_test_script(&fake_scancel, "#!/bin/sh\nexit 0\n");
    let mut probe_low = Report::default();
    check_shared_fs_probes(
        &mut probe_low,
        &plan,
        &Options {
            sbatch_bin: fake_sbatch.display().to_string(),
            scancel_bin: fake_scancel.display().to_string(),
            fs_probes: true,
            ..Options::default()
        },
        &super::NoopFsProbeReporter,
    );
    assert!(
        probe_low.items.iter().any(|i| {
            i.level == Level::Ok
                && i.message.contains("shared filesystem probe passed")
                && i.message.contains("compute headroom 0.5 GiB")
        }),
        "expected Ok with headroom: {:?}",
        probe_low.items
    );
    assert!(
        probe_low.items.iter().any(|i| {
            i.level == Level::Warn && i.message.contains("saw only 0.5 GiB available on compute")
        }),
        "expected low headroom Warn: {:?}",
        probe_low.items
    );
}
