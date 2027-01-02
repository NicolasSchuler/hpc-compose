//! Remote run-bundle export (`hpc-compose jobs export --remote`): remote
//! staging, rsync fetch, local verification, and optional tarball packaging.

use std::fs;
use std::io;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, anyhow, bail};

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::job::archives::{
    RunBundleExportReport, build_bundle_tarball_no_clobber, verify_run_bundle,
};
use crate::remote::{
    LocalStagingGuard, OTP_MULTIPLEX_NOTE, RemoteCommandBuilder, RemoteFollowupTarget,
    RemoteStagingGuard, build_base_ssh_args, build_rsync_ssh_transport, ensure_control_master_dir,
    manual_install_hint, parse_version, prepare_followup_ssh_opts, probe_remote_binary,
};
use crate::term::StyleContext;

use super::super::common::JobsExportRunOptions;

/// Delegates `jobs export --remote` to the login node, fetches the bundle over
/// ControlMaster `rsync`, verifies it locally, and optionally writes a tarball.
pub(crate) fn remote_jobs_export(
    context: &ResolvedContext,
    remote_flag: &str,
    options: JobsExportRunOptions,
    quiet: bool,
) -> Result<()> {
    let local_out = crate::path_util::absolute_path(&options.out_dir, &context.cwd);
    if fs::symlink_metadata(&local_out).is_ok() {
        bail!(
            "bundle destination {} already exists; choose a fresh --out directory",
            local_out.display()
        );
    }
    let out_name = local_out
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            anyhow!(
                "bundle destination {} has no file name",
                local_out.display()
            )
        })?;
    let local_parent = local_out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if options.tarball {
        let tar_path = local_parent.join(format!("{out_name}.tar.gz"));
        let sha_path = local_parent.join(format!("{out_name}.tar.gz.sha256"));
        if fs::symlink_metadata(&tar_path).is_ok() {
            bail!(
                "bundle tarball destination {} already exists; remove it or choose a fresh --out path",
                tar_path.display()
            );
        }
        if fs::symlink_metadata(&sha_path).is_ok() {
            bail!(
                "bundle tarball checksum destination {} already exists; remove it or choose a fresh --out path",
                sha_path.display()
            );
        }
    }

    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let RemoteFollowupTarget {
        bare_host,
        host,
        spec_rels,
        staged_settings_rel,
        stage,
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, &host, false)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let remote_bin = match probe_remote_binary(ssh_bin, &base_ssh_args, &host, required)? {
        Some(binary) => match binary.version {
            Some(v) if v >= required => binary.path,
            Some(v) => bail!(
                "remote hpc-compose at {} on {host} is version {}.{}.{}, older than required {}.{}.{}",
                binary.path,
                v.0,
                v.1,
                v.2,
                required.0,
                required.1,
                required.2
            ),
            None => bail!(
                "remote hpc-compose at {} on {host} reported an unrecognized version",
                binary.path
            ),
        },
        None => bail!(
            "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` first (it installs it), or {}",
            manual_install_hint()
        ),
    };

    let nonce = format!(
        "{}-{}",
        std::process::id(),
        crate::time_util::unix_timestamp_millis()
    );
    let remote_tmp_root = format!(".hpc-compose-export-{nonce}");
    let remote_out_rel = format!("{remote_tmp_root}/bundle");
    let mut export_builder = RemoteCommandBuilder::home_relative_export(
        &remote_tmp_root,
        &remote_out_rel,
        &stage,
        &remote_bin,
    );
    if let Some(settings_rel) = staged_settings_rel.as_deref() {
        export_builder = export_builder.arg("--settings-file").arg(settings_rel);
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        export_builder = export_builder.arg("--profile").arg(profile);
    }
    export_builder = export_builder.args(["jobs", "export"]);
    for spec_rel in &spec_rels {
        export_builder = export_builder.arg("-f").arg(spec_rel);
    }
    if let Some(job_id) = options.job_id.as_deref() {
        export_builder = export_builder.arg("--job-id").arg(job_id);
    }
    if !options.jobs.is_empty() {
        export_builder = export_builder.arg("--jobs").arg(options.jobs.join(","));
    }
    if options.include_logs {
        export_builder = export_builder.arg("--include-logs");
    }
    if options.include_artifacts {
        export_builder = export_builder.arg("--include-artifacts");
    }
    if options.include_annotations {
        export_builder = export_builder.arg("--include-annotations");
    }
    if options.ro_crate {
        export_builder = export_builder.arg("--ro-crate");
    }
    if options.report {
        export_builder = export_builder.arg("--report");
    }
    if options.badge {
        export_builder = export_builder.arg("--badge");
    }
    let remote_cmd = export_builder.args(["--format", "json"]).to_posix_sh();

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote jobs export"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("  {}  {}", style.muted("dest:"), local_out.display());
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    fs::create_dir_all(local_parent)
        .with_context(|| format!("failed to create {}", local_parent.display()))?;
    let local_staging = local_parent.join(format!(".{out_name}.remote-fetch-{nonce}"));
    fs::create_dir_all(&local_staging)
        .with_context(|| format!("failed to create {}", local_staging.display()))?;
    let mut local_guard = LocalStagingGuard::new(local_staging.clone());

    let mut ssh_cmd_args = base_ssh_args.clone();
    ssh_cmd_args.push("--".to_string());
    ssh_cmd_args.push(host.clone());
    ssh_cmd_args.push(remote_cmd);
    let remote_output = Command::new(ssh_bin)
        .args(&ssh_cmd_args)
        .output()
        .context("failed to run ssh for remote `jobs export`")?;
    let mut remote_guard =
        RemoteStagingGuard::new(ssh_bin, &base_ssh_args, &host, &remote_tmp_root);

    if !remote_output.status.success() {
        let stderr = String::from_utf8_lossy(&remote_output.stderr);
        let stdout = String::from_utf8_lossy(&remote_output.stdout);
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        bail!("remote `jobs export` on {host} failed: {detail}");
    }

    let rsync_bin = context.binaries.rsync.value.as_str();
    let ssh_transport = build_rsync_ssh_transport(ssh_bin, &base_ssh_args);
    let remote_src = format!("{host}:{remote_out_rel}/");
    let local_dst = format!("{}/", local_staging.display());
    let rsync_status = Command::new(rsync_bin)
        .args([
            "-a",
            "-z",
            "-e",
            &ssh_transport,
            "--",
            &remote_src,
            &local_dst,
        ])
        .stdout(Stdio::from(io::stderr()))
        .status()
        .with_context(|| format!("failed to run '{rsync_bin}' to fetch exported bundle"))?;

    remote_guard.cleanup_now();

    if !rsync_status.success() {
        bail!("failed to fetch exported bundle from {host} via {rsync_bin}");
    }

    let verified = verify_run_bundle(&local_staging)
        .context("fetched remote bundle failed local integrity verification")?;

    fs::rename(&local_staging, &local_out).with_context(|| {
        format!(
            "failed to commit fetched bundle {} to {}",
            local_staging.display(),
            local_out.display()
        )
    })?;
    local_guard.disarm();

    let (tarball_path, tarball_sha256) = if options.tarball {
        let (path, sha) = build_bundle_tarball_no_clobber(&local_out)?;
        (Some(path), Some(sha))
    } else {
        (None, None)
    };

    let report = RunBundleExportReport {
        out_dir: local_out.clone(),
        receipt_path: local_out.join("bundle-receipt.json"),
        redaction_report_path: local_out.join("redaction-report.json"),
        provenance_statement_path: local_out
            .join("provenance-statement.json")
            .is_file()
            .then(|| local_out.join("provenance-statement.json")),
        checksums_path: local_out.join("SHA256SUMS"),
        ro_crate_path: options
            .ro_crate
            .then(|| local_out.join("ro-crate-metadata.json")),
        report_path: options.report.then(|| local_out.join("report.html")),
        badge_path: options.badge.then(|| local_out.join("badge.svg")),
        tarball_path,
        tarball_sha256,
        signature_path: None,
        tarball_signature_path: None,
        signer_fingerprint: None,
        file_count: verified.files_verified,
        receipt: verified.receipt,
        redaction: verified.redaction,
    };

    match crate::output::resolve_output_format(options.format) {
        OutputFormat::Text => {
            println!(
                "Exported publish-safe bundle from {host} to {} ({} files, {} job(s), replay verified)",
                report.out_dir.display(),
                report.file_count,
                report.receipt.jobs.len()
            );
            println!("  receipt:    {}", report.receipt_path.display());
            println!("  redaction:  {}", report.redaction_report_path.display());
            if let Some(provenance) = &report.provenance_statement_path {
                println!("  provenance: {}", provenance.display());
            }
            println!("  checksums:  {}", report.checksums_path.display());
            if let Some(ro_crate) = &report.ro_crate_path {
                println!("  ro-crate:   {}", ro_crate.display());
            }
            if let Some(html_report) = &report.report_path {
                println!("  report:     {}", html_report.display());
            }
            if let Some(badge) = &report.badge_path {
                println!("  badge:      {}", badge.display());
            }
            if let Some(tarball) = &report.tarball_path {
                println!(
                    "  tarball:    {} (sha256: {})",
                    tarball.display(),
                    report.tarball_sha256.as_deref().unwrap_or("")
                );
            }
            println!(
                "  replay:     hpc-compose status --offline --archive-root {}",
                report.out_dir.display()
            );
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(
                    &crate::output::contract::JobsExportOutput::exported(report)
                )
                .context("failed to serialize jobs export output")?
            );
        }
    }
    Ok(())
}
