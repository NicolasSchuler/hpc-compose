//! Cluster capability report rendering and drift comparison for `doctor
//! cluster-report`.

use std::env;
use std::path::{Path, PathBuf};

use crate::cli::OutputFormat;
use crate::cluster::{
    ClusterProfile, ClusterProfileDrift, IncompleteClusterProbes, default_cluster_profile_path,
    diff_cluster_profiles, discover_cluster_profile_path, generate_cluster_profile,
    load_cluster_profile, merge_probed_preserving_policy, write_cluster_profile,
};
use crate::context::ResolvedBinaries;
use crate::diagnostics::{Item, Level, Report};
use anyhow::{Context, Result, bail};

use crate::output;
use crate::output::doctor::ClusterReportJsonOutput;

/// Options for `doctor cluster-report`.
#[derive(Debug, Clone, Default)]
pub(crate) struct ClusterReportOptions {
    pub out: Option<PathBuf>,
    pub diff: bool,
    pub check: bool,
    pub against: Option<PathBuf>,
    pub include_volatile: bool,
    pub replace_policy: bool,
    pub remote: Option<String>,
    pub configured_cluster_profile: Option<PathBuf>,
    pub login_host: Option<String>,
    pub login_user: Option<String>,
    pub ssh_opts: Vec<String>,
}

#[derive(serde::Deserialize, Default)]
struct RemoteDiagnosticItem {
    #[serde(default)]
    message: String,
    #[serde(default)]
    remediation: Option<String>,
}

#[derive(serde::Deserialize, Default)]
struct RemoteGroupedReport {
    #[serde(default)]
    blockers: Vec<RemoteDiagnosticItem>,
    #[serde(default)]
    actionable_warnings: Vec<RemoteDiagnosticItem>,
    #[serde(default)]
    contextual_warnings: Vec<RemoteDiagnosticItem>,
    #[serde(default)]
    passed_checks: Vec<RemoteDiagnosticItem>,
}

impl RemoteGroupedReport {
    fn into_report(self) -> Report {
        let mut items = Vec::new();
        for item in self.blockers {
            items.push(Item {
                level: Level::Error,
                contextual: false,
                kind: None,
                message: item.message,
                remediation: item.remediation,
            });
        }
        for item in self.actionable_warnings {
            items.push(Item {
                level: Level::Warn,
                contextual: false,
                kind: None,
                message: item.message,
                remediation: item.remediation,
            });
        }
        for item in self.contextual_warnings {
            items.push(Item {
                level: Level::Warn,
                contextual: true,
                kind: None,
                message: item.message,
                remediation: item.remediation,
            });
        }
        for item in self.passed_checks {
            items.push(Item {
                level: Level::Ok,
                contextual: false,
                kind: None,
                message: item.message,
                remediation: item.remediation,
            });
        }
        Report {
            items,
            ..Report::default()
        }
    }
}

#[derive(serde::Deserialize)]
struct RemoteClusterReportEnvelope {
    profile: ClusterProfile,
    #[serde(default)]
    diagnostics: RemoteGroupedReport,
}

impl RemoteClusterReportEnvelope {
    /// Derives [`IncompleteClusterProbes`] from a remote JSON wire envelope
    /// whose schema predates structured probe-failure flags. Local probing
    /// fills [`IncompleteClusterProbes`] directly in `cluster::probe`.
    fn into_parts(self) -> (ClusterProfile, Report, IncompleteClusterProbes) {
        let report = self.diagnostics.into_report();
        let failed = |cmd_hint: &str| {
            report.items.iter().any(|item| {
                matches!(item.level, Level::Warn | Level::Error)
                    && !item.contextual
                    && item.message.contains(cmd_hint)
                    && (item.message.contains("exited with status")
                        || item.message.contains("failed to run")
                        || item.message.contains("not found")
                        || item.message.contains("timed out"))
            })
        };
        let incomplete = IncompleteClusterProbes {
            partitions: failed("sinfo") || failed("scontrol"),
            slurm_version: failed("--version"),
            mpi_types: failed("--mpi=list"),
        };
        (self.profile, report, incomplete)
    }
}

pub(crate) fn doctor_cluster_report_with_options(
    format: Option<OutputFormat>,
    binaries: &ResolvedBinaries,
    opts: ClusterReportOptions,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let cwd = std::env::current_dir()?;

    let (probed_profile, diagnostics, incomplete_probes) = if let Some(remote_flag) =
        opts.remote.as_deref()
    {
        let bare_host =
            crate::commands::runtime::resolve_remote_host(remote_flag, opts.login_host.as_deref())?;
        let env_user = env::var("HPC_COMPOSE_REMOTE_USER").ok();
        let host = crate::commands::runtime::apply_login_user(
            &bare_host,
            opts.login_user.as_deref(),
            env_user.as_deref(),
        );
        let remote_args = vec![
            "doctor".to_string(),
            "cluster-report".to_string(),
            "--out".to_string(),
            "-".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ];
        let stdout = match crate::commands::runtime::run_remote_host_command_capture(
            &binaries.ssh.value,
            &host,
            None,
            &opts.ssh_opts,
            &remote_args,
        ) {
            crate::commands::runtime::RemoteHostCaptureOutcome::Ok(out) => out,
            crate::commands::runtime::RemoteHostCaptureOutcome::VersionSkew(msg)
            | crate::commands::runtime::RemoteHostCaptureOutcome::Unreachable {
                detail: msg, ..
            } => {
                bail!("remote cluster-report probe on {host} failed: {msg}");
            }
        };
        let parsed: RemoteClusterReportEnvelope =
            serde_json::from_str(&stdout).with_context(|| {
                format!(
                    "failed to parse remote `doctor cluster-report --format json` output from {host}"
                )
            })?;
        parsed.into_parts()
    } else {
        let generated = generate_cluster_profile(binaries);
        (
            generated.profile,
            generated.diagnostics,
            generated.incomplete_probes,
        )
    };

    if opts.diff || opts.check {
        let baseline_path = opts
            .against
            .or(opts.configured_cluster_profile)
            .or_else(|| discover_cluster_profile_path(&cwd))
            .unwrap_or_else(|| default_cluster_profile_path(&cwd));
        if !baseline_path.is_file() {
            bail!(
                "cluster profile baseline {} does not exist; generate one first with `hpc-compose doctor cluster-report` or pass --against <PATH>",
                baseline_path.display()
            );
        }
        let baseline = load_cluster_profile(&baseline_path)?;
        let mut effective_probed = probed_profile.clone();
        let mut incomplete_probe_reasons: Vec<&'static str> = Vec::new();
        if effective_probed.partitions.is_empty()
            && !baseline.partitions.is_empty()
            && incomplete_probes.partitions
        {
            effective_probed.partitions = baseline.partitions.clone();
            effective_probed.qos = baseline.qos.clone();
            effective_probed.gpu_models = baseline.gpu_models.clone();
            incomplete_probe_reasons.push("partition/qos/gpu_models probe failed");
        }
        if effective_probed.slurm_version.is_none()
            && baseline.slurm_version.is_some()
            && incomplete_probes.slurm_version
        {
            effective_probed.slurm_version = baseline.slurm_version.clone();
            incomplete_probe_reasons.push("slurm_version probe failed");
        }
        if effective_probed.mpi_types.is_empty()
            && !baseline.mpi_types.is_empty()
            && incomplete_probes.mpi_types
        {
            effective_probed.mpi_types = baseline.mpi_types.clone();
            incomplete_probe_reasons.push("mpi_types probe failed");
        }
        let mut drift = diff_cluster_profiles(&baseline, &effective_probed, opts.include_volatile);
        drift.baseline_path = Some(baseline_path.clone());
        let has_drift = drift.has_drift;
        let change_count = drift.changes.len();
        match output_format {
            OutputFormat::Text => {
                print_cluster_profile_drift(&baseline_path, &drift);
                if diagnostics.has_warnings() || diagnostics.has_errors() {
                    output::print_report("Cluster report", &diagnostics, false);
                }
            }
            OutputFormat::Json => {
                println!(
                    "{}",
                    crate::output::to_pretty_json(&ClusterReportJsonOutput {
                        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                        path: Some(baseline_path.as_path()),
                        wrote: false,
                        profile: &probed_profile,
                        diagnostics: diagnostics.grouped(),
                        drift: Some(drift),
                    })?
                );
            }
        }
        if !incomplete_probe_reasons.is_empty() {
            bail!(
                "cluster capability probe was incomplete ({}); refusing to report reliable drift against {}",
                incomplete_probe_reasons.join("; "),
                baseline_path.display()
            );
        }
        if opts.check && has_drift {
            bail!(
                "cluster profile drift detected against {} ({change_count} change(s))",
                baseline_path.display()
            );
        }
        return Ok(());
    }

    let out_path = opts
        .out
        .or(opts.configured_cluster_profile)
        .unwrap_or_else(|| default_cluster_profile_path(&cwd));
    let print_toml = out_path.as_os_str() == "-";
    let final_profile = if !print_toml && !opts.replace_policy && out_path.is_file() {
        let existing = load_cluster_profile(&out_path)?;
        merge_probed_preserving_policy(&existing, &probed_profile)
    } else {
        probed_profile
    };
    if !print_toml {
        write_cluster_profile(&out_path, &final_profile)?;
    }
    match output_format {
        OutputFormat::Text => {
            if print_toml {
                println!("{}", toml::to_string_pretty(&final_profile)?);
            } else {
                println!("cluster profile: {}", out_path.display());
                print_cluster_profile_summary(&final_profile);
                if diagnostics.has_warnings() {
                    output::print_report("Cluster report", &diagnostics, false);
                }
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&ClusterReportJsonOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    path: (!print_toml).then_some(out_path.as_path()),
                    wrote: !print_toml,
                    profile: &final_profile,
                    diagnostics: diagnostics.grouped(),
                    drift: None,
                })?
            );
        }
    }
    Ok(())
}

fn print_cluster_profile_drift(baseline_path: &Path, drift: &ClusterProfileDrift) {
    println!("cluster profile baseline: {}", baseline_path.display());
    if !drift.has_drift {
        println!(
            "drift: none ({} volatile difference(s) ignored)",
            drift.volatile_ignored_count
        );
        return;
    }
    println!(
        "drift: {} change(s) detected ({} volatile difference(s) ignored)",
        drift.changes.len(),
        drift.volatile_ignored_count
    );
    for change in &drift.changes {
        let tag = match change.kind {
            crate::cluster::ClusterDriftKind::Added => "+",
            crate::cluster::ClusterDriftKind::Removed => "-",
            crate::cluster::ClusterDriftKind::Changed => "~",
        };
        let before = change.baseline.as_deref().unwrap_or("<none>");
        let after = change.probed.as_deref().unwrap_or("<none>");
        println!("  {tag} {}: {before} -> {after}", change.field);
    }
}

fn print_cluster_profile_summary(profile: &ClusterProfile) {
    println!("  partitions: {}", profile.partitions.len());
    println!(
        "  runtimes: pyxis={} apptainer={} singularity={} host={}",
        profile.runtimes.pyxis,
        profile.runtimes.apptainer,
        profile.runtimes.singularity,
        profile.runtimes.host
    );
    if !profile.mpi_types.is_empty() {
        println!("  mpi: {}", profile.mpi_types.join(", "));
    }
    if !profile.mpi_installations.is_empty() {
        println!("  mpi installations: {}", profile.mpi_installations.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn normalize_pretty_field(
        document: &str,
        field: &str,
        nested_document: &str,
        marker: &str,
    ) -> String {
        let mut lines = nested_document.lines();
        let first = lines.next().expect("nested JSON has a first line");
        let indented = std::iter::once(first.to_string())
            .chain(lines.map(|line| format!("  {line}")))
            .collect::<Vec<_>>()
            .join("\n");
        let needle = format!("  \"{field}\": {indented}");
        assert!(document.contains(&needle), "missing nested field {field}");
        document.replacen(&needle, &format!("  \"{field}\": \"{marker}\""), 1)
    }

    #[test]
    fn cluster_report_output_preserves_exact_pretty_json_bytes() {
        let profile = ClusterProfile::default();
        let diagnostics = Report::default().grouped();
        let profile_json =
            crate::output::to_pretty_json(&profile).expect("serialize cluster profile fixture");
        let diagnostics_json = crate::output::to_pretty_json(&diagnostics)
            .expect("serialize cluster diagnostics fixture");
        let cluster = ClusterReportJsonOutput {
            schema_version: 1,
            path: None,
            wrote: false,
            profile: &profile,
            diagnostics,
            drift: None,
        };
        let actual = crate::output::to_pretty_json(&cluster)
            .expect("serialize cluster report output fixture");
        assert!(!actual.ends_with('\n'));
        let actual = normalize_pretty_field(&actual, "profile", &profile_json, "<profile>");
        let actual =
            normalize_pretty_field(&actual, "diagnostics", &diagnostics_json, "<diagnostics>");
        let expected = r#"{
  "schema_version": 1,
  "path": null,
  "wrote": false,
  "profile": "<profile>",
  "diagnostics": "<diagnostics>"
}"#;
        assert_eq!(actual, expected);
    }

    #[test]
    fn remote_grouped_report_into_report_maps_all_buckets_and_levels() {
        let grouped = RemoteGroupedReport {
            blockers: vec![RemoteDiagnosticItem {
                message: "sbatch missing".to_string(),
                remediation: Some("load slurm module".to_string()),
            }],
            actionable_warnings: vec![RemoteDiagnosticItem {
                message: "sinfo failed to run".to_string(),
                remediation: None,
            }],
            contextual_warnings: vec![RemoteDiagnosticItem {
                message: "enroot not configured on login node".to_string(),
                remediation: Some("expected on compute nodes".to_string()),
            }],
            passed_checks: vec![RemoteDiagnosticItem {
                message: "scontrol ok".to_string(),
                remediation: None,
            }],
        };

        let report = grouped.into_report();
        assert_eq!(report.items.len(), 4);
        assert_eq!(report.items[0].level, Level::Error);
        assert!(!report.items[0].contextual);
        assert_eq!(report.items[0].message, "sbatch missing");
        assert_eq!(
            report.items[0].remediation.as_deref(),
            Some("load slurm module")
        );

        assert_eq!(report.items[1].level, Level::Warn);
        assert!(!report.items[1].contextual);
        assert_eq!(report.items[1].message, "sinfo failed to run");

        assert_eq!(report.items[2].level, Level::Warn);
        assert!(report.items[2].contextual);
        assert_eq!(
            report.items[2].message,
            "enroot not configured on login node"
        );

        assert_eq!(report.items[3].level, Level::Ok);
        assert!(!report.items[3].contextual);
        assert_eq!(report.items[3].message, "scontrol ok");
    }

    #[test]
    fn remote_envelope_detects_incomplete_probes_from_non_contextual_failures() {
        let envelope_with = |actionable: &[&str], contextual: &[&str], passed: &[&str]| {
            RemoteClusterReportEnvelope {
                profile: ClusterProfile::default(),
                diagnostics: RemoteGroupedReport {
                    blockers: Vec::new(),
                    actionable_warnings: actionable
                        .iter()
                        .map(|m| RemoteDiagnosticItem {
                            message: (*m).to_string(),
                            remediation: None,
                        })
                        .collect(),
                    contextual_warnings: contextual
                        .iter()
                        .map(|m| RemoteDiagnosticItem {
                            message: (*m).to_string(),
                            remediation: None,
                        })
                        .collect(),
                    passed_checks: passed
                        .iter()
                        .map(|m| RemoteDiagnosticItem {
                            message: (*m).to_string(),
                            remediation: None,
                        })
                        .collect(),
                },
            }
            .into_parts()
            .2
        };

        let failed = envelope_with(
            &[
                "sinfo exited with status 1",
                "sbatch --version failed to run: EACCES",
                "srun --mpi=list timed out after 5s",
            ],
            &[],
            &[],
        );
        assert!(failed.partitions && failed.slurm_version && failed.mpi_types);

        let contextual_and_ok = envelope_with(
            &["sinfo returned zero partitions"],
            &["sinfo timed out"],
            &["sinfo not found"],
        );
        assert!(
            !contextual_and_ok.partitions
                && !contextual_and_ok.slurm_version
                && !contextual_and_ok.mpi_types
        );
    }
}
