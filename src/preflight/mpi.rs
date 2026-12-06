use std::env;

use crate::cluster::{ClusterProfile, MpiInstallationProfile, mpi_type_compatible_with_profile};
use crate::diagnostics::{Item, Level, Report};
use crate::mpi_util::{advertised_mpi_types, preferred_mpi_type_description};
use crate::process_probe;
use crate::runtime_plan::RuntimePlan;
use crate::spec::MpiProfile;

pub(super) fn check_mpi_support(
    report: &mut Report,
    srun_bin: &str,
    plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
) {
    if !plan
        .ordered_services
        .iter()
        .any(|service| service.slurm.mpi.is_some())
    {
        return;
    }

    let output = match process_probe::capture(srun_bin, &["--mpi=list"], "srun") {
        Ok(output) => output,
        Err(err) => {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!("failed to query '{srun_bin} --mpi=list': {err}"),
                remediation: Some(
                    "Run 'srun --mpi=list' on the target cluster and confirm the requested x-slurm.mpi.type is available.".to_string(),
                ),
            });
            return;
        }
    };

    let text = String::from_utf8_lossy(&output.stdout).to_string()
        + &String::from_utf8_lossy(&output.stderr);
    if !output.status.success() && text.trim().is_empty() {
        report.items.push(Item {
            level: Level::Warn,
            contextual: false,
            message: format!("'{srun_bin} --mpi=list' exited without listing MPI plugin types"),
            remediation: Some(
                "Run 'srun --mpi=list' on the target cluster and confirm the requested x-slurm.mpi.type is available.".to_string(),
            ),
        });
        return;
    }

    let advertised = advertised_mpi_types(&text);
    for service in &plan.ordered_services {
        let Some(mpi) = &service.slurm.mpi else {
            continue;
        };
        let service_name = service.name.as_str();
        let mpi_type = mpi.mpi_type.as_srun_value();
        if advertised.iter().any(|value| value == mpi_type) {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("srun reports MPI type '{mpi_type}' for service '{service_name}'"),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "service '{service_name}' requests x-slurm.mpi.type='{mpi_type}', but 'srun --mpi=list' did not advertise it"
                ),
                remediation: Some(
                    "Use a supported services.<name>.x-slurm.mpi.type for this cluster, or keep site-specific MPI launch flags in services.<name>.x-slurm.extra_srun_args.".to_string(),
                ),
            });
        }

        if let Some(profile) = mpi.profile {
            if mpi_type_compatible_with_profile(profile, mpi_type) {
                report.items.push(Item {
                    level: Level::Ok,
                    contextual: false,
                    message: format!(
                        "service '{service_name}' MPI profile '{}' is compatible with x-slurm.mpi.type='{mpi_type}'",
                        profile.as_str()
                    ),
                    remediation: None,
                });
            } else {
                report.items.push(Item {
                    level: Level::Warn,
                    contextual: false,
                    message: format!(
                        "service '{service_name}' MPI profile '{}' usually expects {}, but x-slurm.mpi.type='{mpi_type}' was requested",
                        profile.as_str(),
                        preferred_mpi_type_description(profile)
                    ),
                    remediation: Some(profile_mpi_type_remediation(profile).to_string()),
                });
            }

            let has_intel_pmi_env = service
                .environment
                .iter()
                .any(|(name, _)| name == "I_MPI_PMI_LIBRARY");
            if profile == MpiProfile::IntelMpi
                && !has_intel_pmi_env
                && env::var_os("I_MPI_PMI_LIBRARY").is_none()
                && !cluster_profile_has_pmi_library(cluster_profile)
            {
                report.items.push(Item {
                    level: Level::Warn,
                    contextual: false,
                    message: format!(
                        "service '{service_name}' uses MPI profile 'intel_mpi' without I_MPI_PMI_LIBRARY and no Slurm PMI-2 library was discovered"
                    ),
                    remediation: Some(
                        "Set services.<name>.x-slurm.mpi.host_mpi.env.I_MPI_PMI_LIBRARY to the cluster's libpmi2.so path.".to_string(),
                    ),
                });
            }

            if let Some(install) = matching_mpi_installation(cluster_profile, profile)
                && mpi.host_mpi.is_none()
                && (!install.bind_paths.is_empty() || !install.env.is_empty())
            {
                report.items.push(Item {
                    level: Level::Warn,
                    contextual: false,
                    message: format!(
                        "service '{service_name}' selects MPI profile '{}' and cluster profile has MPI installation '{}', but host_mpi is not configured",
                        profile.as_str(),
                        install.name
                    ),
                    remediation: Some(host_mpi_remediation_snippet(install)),
                });
            }
        }
    }
}

pub(super) fn profile_mpi_type_remediation(profile: MpiProfile) -> &'static str {
    match profile {
        MpiProfile::Openmpi => {
            "Use x-slurm.mpi.type=pmix, a versioned pmix_v* plugin, or pmi2 if that is what this cluster advertises."
        }
        MpiProfile::Mpich => {
            "Use x-slurm.mpi.type=pmi2, or a PMIx plugin only when this MPICH stack is PMIx-capable on this cluster."
        }
        MpiProfile::IntelMpi => {
            "Use x-slurm.mpi.type=pmi2 and set I_MPI_PMI_LIBRARY when the Intel MPI stack needs Slurm's PMI-2 library."
        }
    }
}

fn cluster_profile_has_pmi_library(profile: Option<&ClusterProfile>) -> bool {
    profile.is_some_and(|profile| {
        profile
            .mpi_installations
            .iter()
            .any(|install| install.pmi_library.is_some())
    })
}

fn matching_mpi_installation(
    profile: Option<&ClusterProfile>,
    mpi_profile: MpiProfile,
) -> Option<&MpiInstallationProfile> {
    profile.and_then(|profile| {
        profile
            .mpi_installations
            .iter()
            .find(|install| install.implementation == mpi_profile.implementation())
    })
}

fn host_mpi_remediation_snippet(install: &MpiInstallationProfile) -> String {
    let mut lines = vec!["Add an explicit host MPI block, for example:".to_string()];
    lines.push("x-slurm.mpi.host_mpi:".to_string());
    if !install.bind_paths.is_empty() {
        lines.push("  bind_paths:".to_string());
        for bind in &install.bind_paths {
            lines.push(format!("    - {bind}"));
        }
    }
    if !install.env.is_empty() {
        lines.push("  env:".to_string());
        for (key, value) in &install.env {
            lines.push(format!("    {key}: {value}"));
        }
    }
    lines.join("\n")
}
