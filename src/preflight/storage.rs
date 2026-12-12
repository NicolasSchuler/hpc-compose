use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use super::options::Options;
use super::shared_fs_probe::{
    FsProbeReporter, SharedFsProbeSlurmArgs, run_shared_fs_probe, shared_fs_probe_targets,
};
use super::tools::check_binary;
use crate::cache::observation::runtime_image_ready;
use crate::diagnostics::{Item, Level, Report};
use crate::domain::{MountParts, split_mount_parts};
use crate::path_util::{cache_path_policy_issue, is_node_local_path, runtime_root_policy_issue};
use crate::planner::ImageSource;
use crate::runtime_plan::RuntimePlan;

const LOW_SPACE_THRESHOLD_BYTES: u64 = 2 * 1024 * 1024 * 1024; // 2 GiB

pub(super) fn check_runtime_root_policy(report: &mut Report, plan: &RuntimePlan) {
    // Only an explicit x-slurm.runtime_root override is policed; the default
    // <submit_dir>/.hpc-compose layout is governed by the submission environment.
    let Some(raw) = plan.slurm.runtime_root.as_deref() else {
        return;
    };
    let resolved = env::current_dir()
        .map(|cwd| crate::path_util::absolute_path(Path::new(raw), &cwd))
        .unwrap_or_else(|_| PathBuf::from(raw));
    if let Some(issue) = runtime_root_policy_issue(&resolved) {
        report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: issue,
            remediation: Some("Set x-slurm.runtime_root to a shared workspace or another filesystem visible from both login and compute nodes.".to_string()),
        });
    } else {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!(
                "runtime root passes shared-path policy: {}",
                resolved.display()
            ),
            remediation: None,
        });
    }
}

pub(super) fn check_cache_path_policy(report: &mut Report, plan: &RuntimePlan) {
    if let Some(issue) = cache_path_policy_issue(&plan.cache_dir) {
        report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: issue,
            remediation: Some("Set x-slurm.cache_dir to a shared workspace or another filesystem visible from both login and compute nodes.".to_string()),
        });
    } else {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!(
                "cache directory passes shared-path policy: {}",
                plan.cache_dir.display()
            ),
            remediation: None,
        });
    }

    if let Some(home) = env::var_os("HOME").map(PathBuf::from)
        && plan.cache_dir.starts_with(&home)
    {
        let message = if plan.slurm.cache_dir.is_none() {
            format!(
                "cache directory defaults under HOME: {}",
                plan.cache_dir.display()
            )
        } else {
            format!(
                "cache directory resolves under HOME: {}",
                plan.cache_dir.display()
            )
        };
        report.items.push(Item {
            level: Level::Warn,
            contextual: false,
            message,
            remediation: Some("Prepare runs on the login node, but compute nodes must reuse the same cache at runtime. Choose a shared filesystem path such as workspace, project, or other shared storage; a local HOME path can prepare successfully and still fail at runtime.".to_string()),
        });
    }
}

pub(super) fn check_cache_dir_access(report: &mut Report, cache_dir: &Path) {
    if let Err(err) = fs::create_dir_all(cache_dir) {
        report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: format!(
                "cache directory '{}' is not creatable: {err}",
                cache_dir.display()
            ),
            remediation: Some(
                "Choose a writable x-slurm.cache_dir and ensure the parent directory exists."
                    .to_string(),
            ),
        });
        return;
    }

    let probe = cache_dir.join(format!(".hpc-compose-write-probe.{}", std::process::id()));
    match fs::write(&probe, "probe") {
        Ok(()) => {
            let _ = fs::remove_file(&probe);
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("cache directory is writable: {}", cache_dir.display()),
                remediation: None,
            });
        }
        Err(err) => report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: format!(
                "cache directory '{}' is not writable: {err}",
                cache_dir.display()
            ),
            remediation: Some(
                "Pick a writable cache directory on a shared filesystem before submitting jobs."
                    .to_string(),
            ),
        }),
    }
}

pub(super) fn check_local_and_mount_paths(report: &mut Report, plan: &RuntimePlan) {
    for service in &plan.ordered_services {
        let local_image = match &service.source {
            ImageSource::LocalSqsh(path) => Some((path, "local image", ".sqsh")),
            ImageSource::LocalSif(path) => Some((path, "local SIF image", ".sif")),
            ImageSource::Remote(_) | ImageSource::Host => None,
        };
        if let Some((path, label, ext)) = local_image {
            if path.is_file() {
                report.items.push(Item {
                    level: Level::Ok,
                    contextual: false,
                    message: format!(
                        "{label} for service '{}' is present: {}",
                        service.name,
                        path.display()
                    ),
                    remediation: None,
                });
            } else {
                report.items.push(Item {
                    level: Level::Error,
                    contextual: false,
                    message: format!(
                        "{label} for service '{}' does not exist or is not a regular file: {}",
                        service.name,
                        path.display()
                    ),
                    remediation: Some(format!(
                        "Fix the image path in compose.yaml or create the {ext} file before submitting."
                    )),
                });
            }
        }

        for mount in &service.volumes {
            check_mount_path(report, &service.name, mount, "runtime volume");
        }
        if let Some(prepare) = &service.prepare {
            for mount in &prepare.mounts {
                check_mount_path(report, &service.name, mount, "prepare mount");
            }
        }
    }
}

/// Available bytes for an unprivileged user on the filesystem holding `path`,
/// or `None` when it cannot be determined (unsupported platform / error).
#[cfg(unix)]
#[allow(clippy::unnecessary_cast)] // statvfs field widths vary across platforms
pub(super) fn available_bytes(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let probe_path = path.ancestors().find(|candidate| candidate.exists())?;
    let c_path = CString::new(probe_path.as_os_str().as_bytes()).ok()?;
    // SAFETY: `statvfs` only reads the NUL-terminated path and writes into the
    // zeroed struct; we check the return code before using any field.
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return None;
    }
    // f_bavail = blocks available to unprivileged users; f_frsize = fragment size.
    (stat.f_bavail as u64).checked_mul(stat.f_frsize as u64)
}

#[cfg(not(unix))]
pub(super) fn available_bytes(_path: &Path) -> Option<u64> {
    None
}

/// Warns when the cache filesystem is low on space. Quota/no-space exhaustion is
/// a common HPC failure mode that otherwise surfaces only as a confusing tar or
/// enroot error mid-run. Stays silent when space is ample so it adds no noise.
pub(super) fn check_disk_space(report: &mut Report, cache_dir: &Path) {
    let Some(avail) = available_bytes(cache_dir) else {
        return;
    };
    if avail < LOW_SPACE_THRESHOLD_BYTES {
        let gib = avail as f64 / (1024.0 * 1024.0 * 1024.0);
        report.items.push(Item {
            level: Level::Warn,
            contextual: false,
            message: format!(
                "cache filesystem at '{}' has only {gib:.1} GiB available",
                cache_dir.display()
            ),
            remediation: Some(
                "Image import and artifact writes can exhaust this; free space, raise your quota, or point x-slurm.cache_dir at a filesystem with more room before submitting."
                    .to_string(),
            ),
        });
    }
}

pub(super) fn check_shared_fs_probes(
    report: &mut Report,
    plan: &RuntimePlan,
    options: &Options,
    reporter: &dyn FsProbeReporter,
) {
    let targets = shared_fs_probe_targets(plan);
    if targets.is_empty() {
        report.items.push(Item {
            level: Level::Warn,
            contextual: false,
            message: "shared filesystem probes were requested, but no shared filesystem paths were found".to_string(),
            remediation: Some(
                "Set x-slurm.cache_dir, x-slurm.runtime_root, resume, or shared scratch paths before running active filesystem probes."
                    .to_string(),
            ),
        });
        return;
    }
    if !check_binary(
        report,
        &options.scancel_bin,
        "scancel is available for filesystem probe cleanup",
        "Active filesystem probes need scancel for bounded cleanup; install Slurm client tools or pass --scancel-bin.",
    ) {
        return;
    }

    let slurm_args = SharedFsProbeSlurmArgs {
        partition: plan.slurm.partition.as_deref(),
        account: plan.slurm.account.as_deref(),
        qos: plan.slurm.qos.as_deref(),
        reservation: plan.slurm.reservation.as_deref(),
    };
    let total = targets.len();
    for (index, target) in targets.into_iter().enumerate() {
        // After Ctrl-C the running probe was cancelled; skip the rest.
        if crate::interrupt::is_interrupted() {
            break;
        }
        reporter.probe_started(index + 1, total, target.label, &target.path);
        match run_shared_fs_probe(
            &target,
            &options.sbatch_bin,
            &options.scancel_bin,
            options.fs_probe_timeout,
            &slurm_args,
            reporter,
        ) {
            Ok(outcome) => {
                report.items.push(Item {
                    level: Level::Ok,
                    contextual: false,
                    message: format!(
                        "shared filesystem probe passed for {}: {} (compute saw login write, login saw compute write, rename atomicity ok{})",
                        target.label,
                        target.path.display(),
                        format_probe_headroom(outcome.available_bytes).as_deref().unwrap_or(""),
                    ),
                    remediation: None,
                });
                if let Some(avail) = outcome.available_bytes
                    && avail < LOW_SPACE_THRESHOLD_BYTES
                {
                    let gib = avail as f64 / (1024.0 * 1024.0 * 1024.0);
                    report.items.push(Item {
                        level: Level::Warn,
                        contextual: false,
                        message: format!(
                            "shared filesystem probe for {} saw only {gib:.1} GiB available on compute: {}",
                            target.label,
                            target.path.display()
                        ),
                        remediation: Some(
                            "Free space, raise your quota, or choose a shared filesystem with more headroom before submitting image-heavy or artifact-heavy jobs."
                                .to_string(),
                        ),
                    });
                }
            }
            Err(err) => report.items.push(Item {
                level: Level::Error,
                contextual: false,
                message: format!(
                    "shared filesystem probe failed for {} '{}': {err}",
                    target.label,
                    target.path.display()
                ),
                remediation: Some(
                    "Choose a path that is visible and coherent from both login and compute nodes, then rerun `hpc-compose preflight --fs-probes`."
                        .to_string(),
                ),
            }),
        }
    }
}

fn format_probe_headroom(available_bytes: Option<u64>) -> Option<String> {
    available_bytes.map(|bytes| {
        let gib = bytes as f64 / (1024.0 * 1024.0 * 1024.0);
        format!(", compute headroom {gib:.1} GiB")
    })
}

pub(super) fn check_resume_path(report: &mut Report, plan: &RuntimePlan) {
    let Some(resume_dir) = plan.slurm.resume_dir() else {
        return;
    };

    let resume_path = Path::new(resume_dir);
    if is_node_local_path(resume_dir) {
        report.items.push(Item {
            level: Level::Warn,
            contextual: false,
            message: format!(
                "resume directory uses a node-local temporary root and may not survive requeue/resume safely: {}",
                resume_path.display()
            ),
            remediation: Some(
                "Use a shared filesystem path such as /shared/$USER/... for x-slurm.resume.path."
                    .to_string(),
            ),
        });
        return;
    }

    report.items.push(Item {
        level: Level::Ok,
        contextual: false,
        message: format!(
            "resume directory is configured on host storage: {}",
            resume_path.display()
        ),
        remediation: None,
    });
}

fn check_mount_path(report: &mut Report, service_name: &str, mount: &str, kind: &str) {
    let host = host_path_from_mount(mount);
    let path = Path::new(host);
    if path.exists() {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!(
                "{kind} for service '{service_name}' is present: {}",
                path.display()
            ),
            remediation: None,
        });
    } else {
        let remediation = if path.is_absolute() {
            "If this is a cluster workspace or site storage path (not a file in your repo), \
             provision it first with your site's allocation command (e.g. ws_allocate), then \
             create the sub-directories declaratively in an x-slurm.setup step (e.g. `mkdir -p \
             $WORKSPACE/{cache,data,results}`): hpc-compose stages your repo but does not allocate \
             cluster workspaces or create site storage directories. Otherwise create the host \
             directory/file or fix the mount path in compose.yaml."
        } else {
            "Create the host directory/file (commit an in-repo directory with a .gitkeep so it \
             stages), declare it in an x-slurm.setup `mkdir -p` step, or fix the mount path in \
             compose.yaml."
        };
        report.items.push(Item {
            level: Level::Error,
            contextual: false,
            message: format!(
                "{kind} for service '{service_name}' is missing: {}",
                path.display()
            ),
            remediation: Some(remediation.to_string()),
        });
    }
}

pub(super) fn check_skip_prepare_readiness(report: &mut Report, plan: &RuntimePlan) {
    for service in &plan.ordered_services {
        if matches!(service.source, ImageSource::Host) {
            continue;
        }
        let requires_cached_runtime =
            matches!(service.source, ImageSource::Remote(_)) || service.prepare.is_some();
        if !requires_cached_runtime {
            continue;
        }
        if runtime_image_ready(service, plan.runtime.backend) {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!(
                    "skip-prepare can reuse runtime image for service '{}': {}",
                    service.name,
                    service.runtime_image.display()
                ),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: Level::Error,
                contextual: false,
                message: format!(
                    "skip-prepare requested, but the runtime image for service '{}' has not been \
                     prepared yet or has no matching cache manifest: {}",
                    service.name,
                    service.runtime_image.display()
                ),
                remediation: Some(
                    "Run `hpc-compose up` or `hpc-compose prepare` without --skip-prepare to \
                     build a regular image file and its matching manifest. A failed rebuild \
                     can leave an image file without a valid manifest."
                        .to_string(),
                ),
            });
        }
    }
}

pub(super) fn host_path_from_mount(mount: &str) -> &str {
    match split_mount_parts(mount) {
        MountParts::HostContainer { host, .. } => host,
        MountParts::UnsupportedMode(_) | MountParts::InvalidShape => {
            mount.split_once(':').map_or(mount, |(host, _)| host)
        }
    }
}
