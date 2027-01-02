//! `hpc-compose pull` — resolve a tracked job's artifact payload and print the
//! `rsync` command to copy it to a laptop.
//!
//! Read-only and connection-free: it loads the tracked record + artifact
//! manifest, summarizes the collected files, and prints an `rsync` line (with
//! SSH connection multiplexing so an OTP login node prompts once). It never
//! copies anything, opens a connection, or spawns a process.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    archives::{
        ArtifactManifest, artifact_manifest_path_for_record, artifact_payload_dir_for_record,
        count_directory_files_and_bytes, resolve_export_dir, verify_exported_provenance_for_job,
    },
    repository::load_submission_record,
};

use crate::output::runtime::PullOutput;
use crate::remote::{OTP_MULTIPLEX_NOTE, control_master_opts_str};
use crate::{output, term};

/// Build the cluster-side path label and the rsync command `pull` suggests.
/// Factored out so the ControlMaster opts (one OTP per session) and the
/// login_host-filled-vs-`<login-node>`-placeholder behavior are unit-testable:
/// a divergent ControlPath spelling here would silently cost a second OTP prompt.
#[cfg(test)]
fn pull_rsync_command(
    login_host: Option<&str>,
    payload_dir: &Path,
    into_display: &str,
) -> (String, String) {
    pull_rsync_command_with_opts(
        login_host,
        &control_master_opts_str(),
        payload_dir,
        into_display,
    )
}

fn pull_rsync_command_with_opts(
    login_host: Option<&str>,
    ssh_opts: &str,
    source_dir: &Path,
    into_display: &str,
) -> (String, String) {
    let login = login_host.unwrap_or("<login-node>");
    let cluster_path = format!("{login}:{}", source_dir.display());
    // Quote once for the local shell. Modern rsync protects these literal
    // filename bytes when passing them onward to the remote shell.
    let source = crate::shell_quote::quote_if_needed_for_display(&format!("{cluster_path}/"));
    let destination = crate::shell_quote::quote_if_needed_for_display(&format!("{into_display}/"));
    let ssh_transport = crate::shell_quote::quote(&format!("ssh {ssh_opts}"));
    let suggested_command = format!("rsync -avz -e {ssh_transport} -- {source} {destination}");
    (cluster_path, suggested_command)
}

pub(crate) fn pull(
    context: ResolvedContext,
    job_id: Option<String>,
    into: Option<PathBuf>,
    exported: bool,
    ssh_host_override: Option<String>,
    ssh_opts_override: Option<String>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let record = load_submission_record(&context.compose_file.value, job_id.as_deref())?;
    // Same preconditions as `artifacts`/export_artifacts, but read-only.
    let export_template = record.artifact_export_dir.as_deref().with_context(|| {
        format!(
            "tracked submission metadata for job {} does not include slurm.artifacts.export_dir; resubmit with artifact tracking enabled",
            record.job_id
        )
    })?;
    let manifest_path = artifact_manifest_path_for_record(&record);
    if !manifest_path.exists() {
        bail!(
            "tracked artifact manifest does not exist for job {} at {}; run the job and wait for teardown collection to finish first",
            record.job_id,
            manifest_path.display()
        );
    }
    let manifest: ArtifactManifest =
        serde_json::from_str(&std::fs::read_to_string(&manifest_path).with_context(|| {
            format!(
                "failed to read artifact manifest {}",
                manifest_path.display()
            )
        })?)
        .with_context(|| {
            format!(
                "failed to parse artifact manifest {}",
                manifest_path.display()
            )
        })?;

    let bundles: Vec<String> = manifest.bundles.keys().cloned().collect();
    let (source_dir, files, bytes) = if exported {
        let export_dir = resolve_export_dir(&record.compose_file, export_template, &record.job_id);
        verify_exported_provenance_for_job(&export_dir, &record.job_id)?;
        let (files, bytes) = count_directory_files_and_bytes(&export_dir);
        (export_dir, files, bytes)
    } else {
        let payload_dir = artifact_payload_dir_for_record(&record);
        // Every collected relative path: the implicit default plus each bundle.
        let mut relative_paths: std::collections::BTreeSet<String> =
            manifest.copied_relative_paths.iter().cloned().collect();
        for bundle in manifest.bundles.values() {
            relative_paths.extend(bundle.copied_relative_paths.iter().cloned());
        }
        let files = relative_paths.len();
        // Best-effort byte total from the locally-present payload files: bounded
        // metadata reads over the known file list, never a tree walk, copy, or
        // network call. Files absent locally are skipped.
        let bytes = relative_paths
            .iter()
            .filter_map(|rel| std::fs::metadata(payload_dir.join(rel)).ok())
            .map(|meta| meta.len())
            .sum();
        (payload_dir, files, bytes)
    };

    let into = into.unwrap_or_else(|| PathBuf::from("."));
    let into_display = into.display().to_string();
    // Descriptive only. Never fall back to current_hostname: that is the laptop
    // host, not the cluster login host — a `<login-node>` placeholder is safer.
    let login_host = ssh_host_override
        .filter(|value| !value.trim().is_empty())
        .or_else(|| context.login_host.clone());
    let effective_ssh_opts = ssh_opts_override
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(control_master_opts_str);
    let (cluster_path, suggested_command) = pull_rsync_command_with_opts(
        login_host.as_deref(),
        &effective_ssh_opts,
        &source_dir,
        &into_display,
    );

    match output::resolve_output_format(format) {
        OutputFormat::Json => {
            let out = PullOutput {
                schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                job_id: record.job_id.clone(),
                exported,
                bundles,
                login_host,
                cluster_path,
                into: into_display,
                files,
                bytes,
                suggested_command,
                ssh_multiplex_hint: OTP_MULTIPLEX_NOTE.to_string(),
            };
            println!(
                "{}",
                crate::output::to_pretty_json(&out).context("failed to serialize pull output")?
            );
        }
        OutputFormat::Text => {
            let header = if exported {
                "Pull exported artifacts"
            } else {
                "Pull artifacts"
            };
            println!("{}", term::styled_section_header(header));
            println!("  job:     {}", record.job_id);
            println!("  files:   {files} ({bytes} bytes)");
            if !bundles.is_empty() {
                println!("  bundles: {}", bundles.join(", "));
            }
            println!();
            println!("Copy the artifacts to your laptop:");
            println!("  {suggested_command}");
            println!();
            if exported {
                println!(
                    "{}",
                    term::styled_dim(
                        "This copies exported bundles, tarballs, and _hpc-compose/bundles/*.{json,sha256} checksum sidecars. Verify locally with `sha256sum -c _hpc-compose/bundles/*.sha256` inside the destination directory."
                    )
                );
            } else {
                println!(
                    "{}",
                    term::styled_dim(&format!(
                        "This copies the payload to your machine. To populate the configured \
                         export_dir on the cluster (what downstream jobs read), run \
                         `hpc-compose artifacts --job-id {}`.",
                        record.job_id
                    ))
                );
            }
            println!("{}", term::styled_dim(OTP_MULTIPLEX_NOTE));
            if login_host.is_none() {
                println!(
                    "{}",
                    term::styled_dim("Set login_host in settings to fill in the cluster host.")
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "pull_tests.rs"]
mod tests;
