use std::path::{Path, PathBuf};

use super::options::Options;
use crate::cluster::ClusterProfile;
use crate::diagnostics::{Item, Level, Report};
use crate::domain::{MountParts, split_mount_parts};
use crate::process_probe;
use crate::readiness_analysis::readiness_uses_implicit_localhost;
use crate::runtime_plan::RuntimePlan;
use crate::spec::{MetricsCollector, ReadinessSpec};

pub(super) fn check_runtime_backend(report: &mut Report, plan: &RuntimePlan, options: &Options) {
    let backend = plan.runtime.backend;
    match (
        backend.select_binary(
            &options.enroot_bin,
            &options.apptainer_bin,
            &options.singularity_bin,
        ),
        backend.binary_display_name(),
        backend.binary_flag_name(),
    ) {
        (Some(bin), Some(display), Some(flag)) => {
            check_binary(
                report,
                bin,
                &format!("{display} is available"),
                &format!(
                    "Install {display} on the login node or pass {flag} with the correct path."
                ),
            );
        }
        _ => report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: "host runtime selected; no container runtime required".to_string(),
            remediation: None,
        }),
    }
}

pub(super) fn check_binary(
    report: &mut Report,
    binary: &str,
    ok_message: &str,
    remediation: &str,
) -> bool {
    if let Some(path) = find_binary(binary) {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!("{ok_message}: {}", path.display()),
            remediation: None,
        });
        true
    } else {
        report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: format!("required binary '{binary}' was not found"),
            remediation: Some(remediation.to_string()),
        });
        false
    }
}

/// Records whether an optional host binary is available. `expected_missing`
/// marks the missing case as contextual: absent on login nodes by design.
fn check_optional_binary(
    report: &mut Report,
    binary: &str,
    ok_message: &str,
    missing_message: &str,
    remediation: &str,
    expected_missing: bool,
) -> bool {
    if let Some(path) = find_binary(binary) {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!("{ok_message}: {}", path.display()),
            remediation: None,
        });
        true
    } else {
        report.items.push(Item {
            level: Level::Warn,
            contextual: expected_missing,
            message: missing_message.to_string(),
            remediation: Some(remediation.to_string()),
        });
        false
    }
}

#[cfg(test)]
pub(super) fn check_pyxis_support(report: &mut Report, srun_bin: &str) {
    check_pyxis_support_for_plan(report, srun_bin, None);
}

pub(super) fn check_pyxis_support_for_plan(
    report: &mut Report,
    srun_bin: &str,
    plan: Option<&RuntimePlan>,
) {
    match process_probe::capture(srun_bin, &["--help"], "srun") {
        Ok(output) => {
            let text = String::from_utf8_lossy(&output.stdout).to_string()
                + &String::from_utf8_lossy(&output.stderr);
            if text.contains("--container-image") {
                report.items.push(Item {
                    level: Level::Ok,
                    contextual: false,
                    message: "srun reports Pyxis container support".to_string(),
                    remediation: None,
                });
                if let Some(plan) = plan {
                    let needs_ro = plan.ordered_services.iter().any(|s| s.read_only);
                    let needs_no_home = plan
                        .runtime
                        .isolation
                        .as_ref()
                        .is_some_and(|i| i.mount_home == Some(false));
                    let needs_no_remap = plan
                        .runtime
                        .isolation
                        .as_ref()
                        .is_some_and(|i| i.remap_root == Some(false));
                    for (needed, flag, spec_field) in [
                        (needs_ro, "--container-readonly", "services.<svc>.read_only"),
                        (
                            needs_no_home,
                            "--no-container-mount-home",
                            "runtime.isolation.mount_home: false",
                        ),
                        (
                            needs_no_remap,
                            "--no-container-remap-root",
                            "runtime.isolation.remap_root: false",
                        ),
                    ] {
                        if needed && !text.contains(flag) {
                            report.items.push(Item {
                                level: Level::Error,
                                contextual: false,
                                message: format!(
                                    "srun does not advertise {flag} required by {spec_field}"
                                ),
                                remediation: Some(format!(
                                    "Upgrade Pyxis on this cluster or remove {spec_field} from the compose spec."
                                )),
                            });
                        }
                    }
                }
            } else {
                report.items.push(Item {
                    level: Level::Error,
                    contextual: false,
                    message: "srun does not advertise --container-image; Pyxis support appears unavailable".to_string(),
                    remediation: Some("Check whether the Pyxis plugin is enabled on this cluster or run on a login node that provides Pyxis.".to_string()),
                });
            }
        }
        Err(err) => report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: format!("failed to execute '{srun_bin} --help': {err}"),
            remediation: Some(
                "Verify the Slurm client installation and PATH on this node.".to_string(),
            ),
        }),
    }
}

pub(super) fn check_container_verification_prerequisites(report: &mut Report, plan: &RuntimePlan) {
    let Some(verify) = plan.runtime.verify.as_ref() else {
        return;
    };
    if !verify.policy.is_active() {
        return;
    }
    if let Some(key) = verify.key.as_deref()
        && !(key.starts_with("ssh-")
            || key.starts_with("ecdsa-sha2-")
            || key.starts_with("sk-ssh-")
            || key.starts_with("sk-ecdsa-sha2-"))
    {
        let path = Path::new(key);
        if path.is_file() {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("container verification key is readable: {}", path.display()),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: if verify.policy.is_enforcing() {
                    Level::Error
                } else {
                    Level::Warn
                },
                contextual: false,
                message: format!("container verification key not found: {}", path.display()),
                remediation: Some(
                    "Set `runtime.verify.key` to an existing public key or `allowed_signers` file."
                        .to_string(),
                ),
            });
        }
    }
    if matches!(verify.method, crate::spec::RuntimeVerifyMethod::Cosign) {
        if let Some(resolved) = find_binary("cosign") {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("cosign is available: {}", resolved.display()),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: if verify.policy.is_enforcing() {
                    Level::Error
                } else {
                    Level::Warn
                },
                contextual: false,
                message: "cosign was not found on PATH for runtime.verify.method=cosign".to_string(),
                remediation: Some(
                    "Install cosign or configure `[defaults.binaries].cosign` in .hpc-compose/settings.toml."
                        .to_string(),
                ),
            });
        }
    }
}

pub(super) fn check_metrics_collectors(report: &mut Report, plan: &RuntimePlan) {
    if !plan.slurm.metrics_enabled() {
        return;
    }

    for collector in plan.slurm.metrics_collectors() {
        match collector {
            MetricsCollector::Gpu => {
                if let Some((found, resolved)) = ["nvidia-smi", "amd-smi", "rocm-smi"]
                    .into_iter()
                    .find_map(|bin| find_binary(bin).map(|path| (bin, path)))
                {
                    report.items.push(Item {
                        level: Level::Ok,
                        contextual: false,
                        message: format!(
                            "metrics collector 'gpu' can query {found}: {}",
                            resolved.display()
                        ),
                        remediation: None,
                    });
                } else {
                    report.items.push(Item {
                        level: Level::Warn,
                        contextual: true,
                        message: "metrics collector 'gpu' requested but none of 'nvidia-smi', 'amd-smi', or 'rocm-smi' was found on this node".to_string(),
                        remediation: Some(
                            "GPU metrics are best-effort. This is expected on some login nodes; verify that compute nodes providing GPUs also provide nvidia-smi (NVIDIA) or amd-smi/rocm-smi (AMD ROCm) if you want runtime GPU telemetry.".to_string(),
                        ),
                    });
                }
            }
            MetricsCollector::Slurm => {
                check_optional_binary(
                    report,
                    "sstat",
                    "metrics collector 'slurm' can query sstat",
                    "metrics collector 'slurm' requested but 'sstat' was not found on this node",
                    "Step-level CPU and memory telemetry is best-effort. This is expected on some login nodes; verify that compute nodes provide sstat and that Slurm accounting is enabled if you want runtime stats.",
                    true,
                );
            }
            MetricsCollector::Cpu => {
                // The CPU collector reads /proc/stat and /proc/loadavg on the
                // compute nodes; there is no external binary to probe. Missing
                // /proc (non-Linux nodes) marks the collector unavailable at
                // runtime via warn-once diagnostics rather than failing preflight.
            }
        }
    }
}

pub(super) const MODULE_INIT_SCRIPT_PATHS: &[&str] = &[
    "/etc/profile.d/modules.sh",
    "/etc/profile.d/lmod.sh",
    "/etc/profile.d/z00_lmod.sh",
    "/usr/share/lmod/lmod/init/bash",
    "/usr/share/modules/init/bash",
    "/usr/share/Modules/init/bash",
];

pub(super) fn host_module_command_available(modules_home: Option<&str>) -> bool {
    host_module_command_available_with(
        modules_home,
        MODULE_INIT_SCRIPT_PATHS,
        find_binary("module").is_some(),
    )
}

pub(super) fn host_module_command_available_with(
    modules_home: Option<&str>,
    search_paths: &[&str],
    has_module_bin: bool,
) -> bool {
    if has_module_bin {
        return true;
    }
    if let Some(home) = modules_home.filter(|value| !value.trim().is_empty())
        && Path::new(home).join("init/bash").is_file()
    {
        return true;
    }
    search_paths.iter().any(|path| Path::new(path).is_file())
}

pub(super) fn check_software_environment(report: &mut Report, plan: &RuntimePlan) {
    let modules_requested = plan.slurm.software_env.modules.purge
        || !plan.slurm.software_env.modules.load.is_empty()
        || plan.ordered_services.iter().any(|service| {
            service.slurm.software_env.modules.purge
                || !service.slurm.software_env.modules.load.is_empty()
        });
    if modules_requested {
        let modules_home = std::env::var("MODULESHOME").ok();
        if host_module_command_available(modules_home.as_deref()) {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: "structured modules can load through the host module command".to_string(),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: "modules is configured but the host module command was not found"
                    .to_string(),
                remediation: Some(
                    "Run on a login node with Environment Modules/Lmod initialized, or keep site-specific setup in slurm.setup."
                        .to_string(),
                ),
            });
        }
        if plan.runtime.backend.is_containerized() {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: "modules is host-side; container filesystem visibility remains explicit"
                    .to_string(),
                remediation: Some(
                    "If loaded modules provide libraries or data needed inside the container, add explicit volumes or host_mpi.bind_paths/env as appropriate."
                        .to_string(),
                ),
            });
        }
    }

    for (label, view) in software_spack_views(plan) {
        let path = Path::new(&view);
        if path.exists() {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("{label} Spack view is present: {}", path.display()),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!("{label} Spack view is missing: {}", path.display()),
                remediation: Some(
                    "Create the Spack view on shared storage or update spack for the target cluster."
                        .to_string(),
                ),
            });
        }
        if plan.runtime.backend.is_containerized() {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "{label} Spack view is host-side; container bind mounts remain explicit"
                ),
                remediation: Some(
                    "Bind the Spack view into the container with service volumes if binaries or libraries must be visible inside the image."
                        .to_string(),
                ),
            });
        }
    }
}

fn software_spack_views(plan: &RuntimePlan) -> Vec<(String, String)> {
    let mut views = Vec::new();
    if let Some(spack) = &plan.slurm.software_env.spack {
        views.push(("top-level spack".to_string(), spack.view.clone()));
    }
    for service in &plan.ordered_services {
        if let Some(spack) = &service.slurm.software_env.spack {
            views.push((
                format!("service '{}' spack", service.name),
                spack.view.clone(),
            ));
        }
    }
    views
}

pub(super) fn check_readiness_host_tools(report: &mut Report, plan: &RuntimePlan) {
    let has_http_readiness = plan
        .ordered_services
        .iter()
        .any(|service| matches!(service.readiness, Some(ReadinessSpec::Http { .. })));
    if has_http_readiness {
        check_optional_binary(
            report,
            "curl",
            "HTTP readiness checks can query curl",
            "HTTP readiness checks require 'curl' on the host, but it was not found on this node",
            "Install curl on the host or switch readiness.type to a probe that uses tools already available on the batch node.",
            false,
        );
    }

    for service in &plan.ordered_services {
        if service.placement.nodes <= 1 {
            continue;
        }
        if !readiness_uses_implicit_localhost(service.readiness.as_ref()) {
            continue;
        }
        report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: format!(
                "multi-node service '{}' uses readiness that still relies on localhost semantics",
                service.name
            ),
            remediation: Some(
                "Use readiness.type=sleep or readiness.type=log, or switch TCP/HTTP readiness to an explicit non-local host or URL."
                    .to_string(),
            ),
        });
    }
}

const HAICORE_TASK_PROLOG_PATH: &str = "/etc/slurm/task_prolog.hk";
const FALLBACK_TASK_PROLOG_PATH: &str = "/etc/slurm/task_prolog";
const HAICORE_HELPER_PATHS: &[&str] = &[
    "/scratch",
    "/usr/lib64/slurm/libslurmfull.so",
    "/usr/lib64/libhwloc.so.15",
];

/// Checks site-required Pyxis host bind paths.
///
/// When a [`ClusterProfile`] is active, checks are driven solely by
/// `profile.containers.required_bind_paths`. When no profile is active, the
/// legacy HAICORE helper mount checks run only if `/etc/slurm/task_prolog.hk`
/// exists on the current host so non-HAICORE Pyxis clusters do not receive
/// spurious site-specific warnings.
pub(super) fn check_cluster_bind_paths(
    report: &mut Report,
    cluster_profile: Option<&ClusterProfile>,
) {
    let default_helpers: Vec<&Path> = HAICORE_HELPER_PATHS.iter().map(Path::new).collect();
    check_cluster_bind_paths_with_paths(
        report,
        cluster_profile,
        Path::new(HAICORE_TASK_PROLOG_PATH),
        Path::new(FALLBACK_TASK_PROLOG_PATH),
        &default_helpers,
    );
}

pub(super) fn check_cluster_bind_paths_with_paths(
    report: &mut Report,
    cluster_profile: Option<&ClusterProfile>,
    haicore_task_prolog: &Path,
    fallback_prolog: &Path,
    haicore_helper_paths: &[&Path],
) {
    if let Some(profile) = cluster_profile {
        for entry in &profile.containers.required_bind_paths {
            let host_path = bind_entry_host_path(entry);
            if host_path.exists() {
                report.items.push(Item {
                    level: Level::Ok,
                    contextual: false,
                    message: format!(
                        "cluster profile required bind path is present: {}",
                        host_path.display()
                    ),
                    remediation: None,
                });
            } else {
                report.items.push(Item {
                    level: Level::Warn,
                    contextual: true,
                    message: format!(
                        "cluster profile required bind path is absent on this node: {}",
                        host_path.display()
                    ),
                    remediation: Some(
                        "Verify this host bind path exists on the cluster nodes where Pyxis mounts it, or update containers.required_bind_paths in the cluster profile."
                            .to_string(),
                    ),
                });
            }
        }
        return;
    }

    if haicore_task_prolog.exists() {
        check_haicore_mount_helpers_with_paths(
            report,
            haicore_task_prolog,
            fallback_prolog,
            haicore_helper_paths,
        );
    }
}

fn bind_entry_host_path(entry: &str) -> &Path {
    let host = match split_mount_parts(entry) {
        MountParts::HostContainer { host, .. } => host,
        MountParts::UnsupportedMode(_) | MountParts::InvalidShape => {
            entry.split_once(':').map_or(entry, |(host, _)| host)
        }
    };
    Path::new(host.trim())
}

pub(super) fn check_haicore_mount_helpers_with_paths(
    report: &mut Report,
    task_prolog: &Path,
    fallback_prolog: &Path,
    helper_paths: &[&Path],
) {
    if task_prolog.exists() || fallback_prolog.exists() {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: "found a Slurm task_prolog helper mount used by Pyxis sites".to_string(),
            remediation: None,
        });
    } else {
        report.items.push(Item {
            level: Level::Warn,
            contextual: true,
            message:
                "neither /etc/slurm/task_prolog.hk nor /etc/slurm/task_prolog exists on this node"
                    .to_string(),
            remediation: Some("This is expected on non-cluster machines; on sites whose Pyxis setup relies on a task_prolog helper mount, verify the required path.".to_string()),
        });
    }

    for p in helper_paths {
        if p.exists() {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("site Pyxis helper path is present: {}", p.display()),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: Level::Warn,
                contextual: true,
                message: format!(
                    "site Pyxis helper path is absent on this node: {}",
                    p.display()
                ),
                remediation: Some(
                    "This is only a problem on the actual cluster if Pyxis requires this helper mount."
                        .to_string(),
                ),
            });
        }
    }
}

pub(super) fn find_binary(binary: &str) -> Option<PathBuf> {
    process_probe::resolve_executable(binary).ok()
}
