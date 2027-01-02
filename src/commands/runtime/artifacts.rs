//! Artifact listing and manifest verification handlers (`artifacts`,
//! `artifacts verify`).

use std::path::PathBuf;

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::job::archives::ArtifactExportOptions;
use anyhow::{Context, Result};

use super::common::{export_artifacts_with_progress, resolve_verify_trust_inputs};
use crate::output;

/// Options for `hpc-compose artifacts`.
#[derive(Debug, Clone, Default)]
pub(crate) struct ArtifactsOptions {
    pub(crate) job_id: Option<String>,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) bundles: Vec<String>,
    pub(crate) tarball: bool,
    pub(crate) sign: bool,
    pub(crate) sign_key: Option<PathBuf>,
    pub(crate) quiet: bool,
}

pub(crate) fn artifacts(context: ResolvedContext, options: ArtifactsOptions) -> Result<()> {
    let ArtifactsOptions {
        job_id,
        format,
        bundles,
        tarball,
        sign,
        sign_key,
        quiet,
    } = options;
    let output_format = output::resolve_output_format(format);
    let mut report = match export_artifacts_with_progress(
        !quiet && output_format == OutputFormat::Text,
        &context.compose_file.value,
        job_id.as_deref(),
        &ArtifactExportOptions {
            selected_bundles: bundles,
            tarball,
        },
    ) {
        Ok(report) => report,
        Err(err) => {
            // Running `artifacts` inside an unpacked exported archive directory
            // hits portable relative runtime roots or a mismatched metadata
            // root; surface a clear archive-specific explanation instead of a
            // low-level path-safety error.
            let is_location_mismatch = err.chain().any(|cause| {
                cause
                    .downcast_ref::<crate::job::repository::SubmissionRecordLocationError>()
                    .is_some()
            });
            let looks_like_archive = context.cwd.join("manifest.json").is_file()
                || context.cwd.join("SHA256SUMS").is_file()
                || context
                    .compose_file
                    .value
                    .parent()
                    .is_some_and(|dir| dir.join("manifest.json").is_file());
            if looks_like_archive && is_location_mismatch {
                return Err(crate::exit::UsageError::new(
                    "artifacts export is only available for live tracked runs, not unpacked read-only archives (inspect exported runs with `hpc-compose status --archive-root .` or `hpc-compose stats --archive-root . --summary`)",
                )
                .into());
            }
            return Err(err);
        }
    };
    if sign || sign_key.is_some() || context.trust.sign {
        let key_source = crate::signing::discover_signing_key(
            sign_key.as_deref(),
            context.trust.signing_key.as_deref(),
            &context.cwd,
        )?;
        crate::job::archives::sign_exported_artifact_bundles(
            &mut report,
            &key_source,
            &context.binaries.ssh_keygen.value,
        )?;
    }
    match output_format {
        OutputFormat::Text => {
            output::print_artifact_export_report(&report)
                .context("failed to write artifacts output")?;
            if report.bundles.iter().any(|b| b.signature_path.is_some()) {
                for bundle in &report.bundles {
                    if let Some(sig) = &bundle.signature_path {
                        println!(
                            "  signature ({}): {} ({})",
                            bundle.name,
                            sig.display(),
                            bundle.signer_fingerprint.as_deref().unwrap_or("")
                        );
                    }
                }
                println!(
                    "  verify:     hpc-compose artifacts --verify {} --verify-key <AUTHOR_PUBKEY>",
                    report.export_dir.display()
                );
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::ArtifactsOutput::exported(report))
                    .context("failed to serialize artifacts output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn artifacts_verify(
    context: Option<&ResolvedContext>,
    export_dir: PathBuf,
    bundles: Vec<String>,
    verify_key: Option<String>,
    allowed_signers: Option<PathBuf>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let (verify_key, allowed_signers) =
        resolve_verify_trust_inputs(verify_key, allowed_signers, context);
    let report = crate::job::archives::verify_exported_artifacts_with_trust(
        &export_dir,
        &bundles,
        verify_key.as_deref(),
        allowed_signers.as_deref(),
    )?;
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            for line in output::logs::format_artifact_verify_lines(&report) {
                println!("{line}");
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::ArtifactsOutput::verified(report))
                    .context("failed to serialize artifacts verify output")?
            );
        }
    }
    Ok(())
}
