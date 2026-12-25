//! Run commands against an existing stage, including spec comparison and artifact retrieval.

use super::super::ssh_hint::OTP_MULTIPLEX_NOTE;
use super::capture::{SSH_REMOTE_CAPTURE_TIMEOUT, prepare_followup_ssh_opts};
use super::command::{FollowupAdjustments, FollowupEnvDefaults, rewrite_followup_args_many};
use super::install::{manual_install_hint, parse_version, probe_remote_binary};
use super::staging::{
    REMOTE_USER_ENV, apply_login_user, remote_stage_path_with_base, remote_stage_root,
    resolve_remote_host, stage_relative_compose_files, validate_remote_destination,
};
use super::sync::build_rsync_ssh_transport;
use super::transport::{
    SSH_LOCAL_CONTROL_TIMEOUT, TimedCommandOutput, build_base_ssh_args, build_interactive_ssh_args,
    child_status_result, ensure_control_master_dir, posix_sh, run_command_output_with_timeout,
};
use crate::cli::Invocation;
use crate::job::diagnosis::remote_comparison_yaml;
use crate::shell_quote;
use crate::term::StyleContext;
use anyhow::{Context, Result, anyhow, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// Dispatch helper for the tracked-job follow-up commands
/// (`status`/`ps`/`stats`/`logs`/`pull`/`watch`/`debug`/`cancel`/`down`). When
/// `--remote` was supplied, delegate to [`remote_followup`] and return
/// `Some(result)`; otherwise return `None` so the caller runs the command
/// against local tracking state. The caller resolves the context first, so
/// context-dependent argument validation keeps running ahead of the remote
/// branch exactly as before.
pub(crate) fn maybe_remote_followup(
    invocation: &Invocation,
    context: &ResolvedContext,
    remote: Option<&str>,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Option<Result<()>> {
    remote.map(|remote_flag| remote_followup(invocation, context, remote_flag, adjust, quiet))
}

/// The validated login-node destination and staged paths a remote follow-up
/// runs against. Resolved before any confirmation prompt so the prompt names
/// the exact host and stage the delegated command will touch.
#[derive(Debug, Clone)]
pub(crate) struct RemoteFollowupTarget {
    bare_host: String,
    host: String,
    spec_rels: Vec<String>,
    staged_settings_rel: Option<String>,
    stage: String,
}

impl RemoteFollowupTarget {
    /// Resolves and validates the SSH destination (flag or `login_host`, plus
    /// the login user) and the staged compose/settings paths.
    pub(crate) fn resolve(context: &ResolvedContext, remote_flag: &str) -> Result<Self> {
        let bare_host = resolve_remote_host(remote_flag, context.login_host.as_deref())?;
        let env_user = env::var(REMOTE_USER_ENV).ok();
        let host = apply_login_user(
            &bare_host,
            context.login_user.as_deref(),
            env_user.as_deref(),
        );
        validate_remote_destination(&host)?;
        let compose_files = context.effective_compose_files();
        let compose_file = compose_files[0].clone();
        let project_dir = remote_stage_root(context, &compose_file)?;
        let spec_rels = stage_relative_compose_files(&compose_files, &project_dir)?;
        let staged_settings_rel = context
            .settings_path
            .as_ref()
            .map(|settings_path| {
                settings_path
                    .strip_prefix(&project_dir)
                    .map(|rel| rel.to_string_lossy().to_string())
                    .with_context(|| {
                        format!(
                            "--remote cannot forward settings file '{}' because it is outside the staged project '{}'",
                            settings_path.display(),
                            project_dir.display()
                        )
                    })
            })
            .transpose()?;
        let stage = remote_stage_path_with_base(&project_dir, context.remote_dir.as_deref());
        Ok(Self {
            bare_host,
            host,
            spec_rels,
            staged_settings_rel,
            stage,
        })
    }

    /// Context lines for a destructive remote confirmation prompt.
    pub(crate) fn confirmation_details(&self) -> Vec<String> {
        vec![
            format!("login node: {}", self.host),
            format!("stage: {}:{}", self.host, self.stage),
        ]
    }

    pub(crate) fn host(&self) -> &str {
        &self.host
    }

    pub(crate) fn spec_rel(&self) -> &str {
        &self.spec_rels[0]
    }

    pub(crate) fn stage(&self) -> &str {
        &self.stage
    }
}

/// Runs a read-only command inside the login node's staged checkout over the
/// active ControlMaster SSH connection and returns its captured stdout.
pub(crate) fn run_remote_followup_capture(
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    subcommand_args: &[String],
    quiet: bool,
) -> Result<String> {
    run_remote_followup_capture_with_min_version(context, target, subcommand_args, None, quiet)
}

fn run_remote_followup_capture_with_min_version(
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    subcommand_args: &[String],
    min_version: Option<(u64, u64, u64)>,
    quiet: bool,
) -> Result<String> {
    let RemoteFollowupTarget {
        bare_host,
        host,
        staged_settings_rel,
        stage,
        ..
    } = target;
    let show_banner = !quiet
        && crate::diagnostics::current_notice_format() != crate::diagnostics::NoticeFormat::Json;
    ensure_control_master_dir()?;
    let effective_opts = prepare_followup_ssh_opts(context, host, false)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let probe_required = min_version
        .unwrap_or_else(|| parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0)));
    let binary = probe_remote_binary(ssh_bin, &base_ssh_args, host, probe_required)?.ok_or_else(
        || {
            anyhow!(
                "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` \
                 first (it installs it), or {}",
                manual_install_hint()
            )
        },
    )?;
    if let Some(required) = min_version {
        match binary.version {
            Some(v) if v >= required => {}
            Some(v) => bail!(
                "remote hpc-compose at {} on {host} is version {}.{}.{}, older than required {}.{}.{}. Update hpc-compose on both hosts",
                binary.path,
                v.0,
                v.1,
                v.2,
                required.0,
                required.1,
                required.2
            ),
            None => bail!(
                "remote hpc-compose at {} on {host} reported an unrecognized version (required >= {}.{}.{}). Update hpc-compose on both hosts",
                binary.path,
                required.0,
                required.1,
                required.2
            ),
        }
    }
    let remote_bin = binary.path;

    let mut parts = vec![
        "cd".to_string(),
        "--".to_string(),
        shell_quote::quote(stage),
        "&&".to_string(),
        shell_quote::quote(&remote_bin),
    ];
    if let Some(settings_rel) = staged_settings_rel.as_deref() {
        parts.push("--settings-file".to_string());
        parts.push(shell_quote::quote(settings_rel));
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        parts.push("--profile".to_string());
        parts.push(shell_quote::quote(profile));
    }
    parts.extend(subcommand_args.iter().map(|arg| shell_quote::quote(arg)));
    let remote_cmd = parts.join(" ");

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote follow-up"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    let mut args = base_ssh_args;
    args.push("--".to_string());
    args.push(host.clone());
    args.push(remote_cmd);
    let (status, stdout, stderr) = match run_command_output_with_timeout(
        Command::new(ssh_bin).args(&args),
        SSH_REMOTE_CAPTURE_TIMEOUT,
    )
    .context("failed to run ssh for the remote follow-up command")?
    {
        TimedCommandOutput::Exited {
            status,
            stdout,
            stderr,
        } => (status, stdout, stderr),
        TimedCommandOutput::TimedOut => {
            return Err(crate::exit::EnvironmentError::new(format!(
                "remote follow-up command on {host} timed out after {}s",
                SSH_REMOTE_CAPTURE_TIMEOUT.as_secs()
            ))
            .into());
        }
    };
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr).trim().to_string();
        if !stderr.is_empty() {
            bail!("{stderr}");
        }
        return child_status_result(
            status,
            "remote follow-up command was terminated by a signal",
        )
        .map(|()| String::new());
    }
    Ok(String::from_utf8_lossy(&stdout).to_string())
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct ComparisonInput {
    job_id: String,
    submitted_at: u64,
    comparison_yaml: Option<String>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct RemoteStatusRecordEnvelope {
    record: ComparisonInput,
}

/// The ordinary status projection deliberately omits the configuration. Only
/// this explicit comparison request reads the redacted snapshot of a main job.
pub(crate) fn print_comparison_input(
    context: &ResolvedContext,
    job_id: Option<&str>,
) -> Result<()> {
    let record =
        crate::job::repository::load_submission_record(&context.compose_file.value, job_id)?;
    let snapshot = (record.kind == crate::job::repository::SubmissionKind::Main)
        .then_some(record.config_snapshot_yaml)
        .flatten();
    let envelope = RemoteStatusRecordEnvelope {
        record: ComparisonInput {
            job_id: record.job_id,
            submitted_at: record.submitted_at,
            comparison_yaml: snapshot
                .as_deref()
                .map(remote_comparison_yaml)
                .transpose()?,
        },
    };
    println!("{}", serde_json::to_string(&envelope)?);
    Ok(())
}

/// Laptop-side `diff --remote --against-spec`: fetches the tracked run's
/// comparison data read-only from the login node over the active
/// ControlMaster session (never uploading or clobbering the remote stage),
/// computes the current effective config locally on the laptop, and runs
/// `build_spec_diff_report` locally.
pub(crate) fn remote_diff_against_spec(
    context: &ResolvedContext,
    remote_flag: &str,
    job_id: Option<String>,
    fail_on_change: bool,
    format: Option<super::super::DiffOutputFormat>,
    quiet: bool,
) -> Result<()> {
    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let mut remote_args = vec![
        "status".to_string(),
        "--for-spec-diff".to_string(),
        "-f".to_string(),
        target.spec_rel().to_string(),
        "--format".to_string(),
        "json".to_string(),
    ];
    if let Some(id) = job_id.as_deref() {
        remote_args.push("--job-id".to_string());
        remote_args.push(id.to_string());
    }
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let stdout = run_remote_followup_capture_with_min_version(
        context,
        &target,
        &remote_args,
        Some(required),
        quiet,
    )
    .map_err(|err| enrich_spec_diff_remote_error(err, target.host()))?;
    let envelope: RemoteStatusRecordEnvelope =
        serde_json::from_str(&stdout).with_context(|| {
            format!(
                "failed to parse comparison input from {}. Update hpc-compose on both hosts",
                target.host()
            )
        })?;
    let record = envelope.record;
    let Some(snapshot_yaml) = record.comparison_yaml.as_deref() else {
        bail!(
            "remote tracked job {} on {} has no config snapshot to compare against; `run`-style submissions and records written before config snapshots existed do not carry one",
            record.job_id,
            target.host()
        );
    };

    let (effective_config, explicit_cache_dir) =
        crate::commands::load::load_effective_config_with_spec_cache_dir(
            crate::commands::load::LoadRequest::from_context(context),
        )?;
    let current_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &crate::redaction::diagnostic_secret_values(context),
    )?;
    let project_dir = remote_stage_root(context, &context.compose_file.value)?;
    let local_cache_path = Path::new(&effective_config.slurm.cache_dir);
    let relative_cache_dir_suffix = local_cache_path
        .strip_prefix(&project_dir)
        .ok()
        .map(|rel| rel.to_string_lossy().replace('\\', "/"))
        .filter(|rel| !rel.is_empty())
        .map(|rel| (target.stage().to_string(), rel));
    let diff_options = hpc_compose::job::diagnosis::SpecDiffOptions {
        normalize_implicit_cache_dir: explicit_cache_dir.is_none()
            && context.cache_dir.source == crate::context::ValueSource::Builtin,
        relative_cache_dir_suffix,
    };
    let report = hpc_compose::job::diagnosis::build_spec_diff_report_with_options(
        &record.job_id,
        record.submitted_at,
        &context.compose_file.value,
        snapshot_yaml,
        &remote_comparison_yaml(&current_yaml)?,
        &diff_options,
    )?;
    let changed = report.has_changes();
    match format.unwrap_or(super::super::DiffOutputFormat::Text) {
        super::super::DiffOutputFormat::Text => {
            crate::output::print_spec_diff_report(&report)
                .context("failed to write diff output")?;
        }
        super::super::DiffOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&crate::output::contract::DiffSpecOutput::new(
                    report
                ))
                .context("failed to serialize diff output")?
            );
        }
        super::super::DiffOutputFormat::Markdown => {
            crate::output::print_spec_diff_markdown(&report)
                .context("failed to write diff markdown output")?;
        }
    }
    if fail_on_change && changed {
        bail!(
            "config changed since remote job {} on {}; review the diff above before resubmitting",
            record.job_id,
            target.host()
        );
    }
    Ok(())
}

fn enrich_spec_diff_remote_error(err: anyhow::Error, host: &str) -> anyhow::Error {
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("--for-spec-diff")
        && (lower.contains("unexpected argument")
            || lower.contains("unknown")
            || lower.contains("unrecognized")
            || lower.contains("found argument"))
    {
        anyhow!(
            "remote hpc-compose on {host} does not support `status --for-spec-diff`. Update hpc-compose on both hosts"
        )
    } else {
        err
    }
}

struct LocalStagingGuard {
    path: PathBuf,
    armed: bool,
}

impl LocalStagingGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for LocalStagingGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

struct RemoteStagingGuard<'a> {
    ssh_bin: &'a str,
    base_ssh_args: &'a [String],
    host: &'a str,
    root: &'a str,
    armed: bool,
}

impl<'a> RemoteStagingGuard<'a> {
    fn new(ssh_bin: &'a str, base_ssh_args: &'a [String], host: &'a str, root: &'a str) -> Self {
        Self {
            ssh_bin,
            base_ssh_args,
            host,
            root,
            armed: true,
        }
    }

    fn cleanup_now(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let mut args = self.base_ssh_args.to_vec();
        args.push("--".to_string());
        args.push(self.host.to_string());
        args.push(posix_sh(&format!("rm -rf -- \"$HOME/{}\"", self.root)));
        let _ = run_command_output_with_timeout(
            Command::new(self.ssh_bin).args(&args),
            SSH_LOCAL_CONTROL_TIMEOUT,
        );
    }
}

impl Drop for RemoteStagingGuard<'_> {
    fn drop(&mut self) {
        self.cleanup_now();
    }
}

/// Delegates `jobs export --remote` to the login node into an isolated remote
/// temporary directory outside the rsync stage, fetches the exported bundle
/// back to the laptop's `--out` directory via `rsync` over the same
/// ControlMaster SSH session, removes the remote temporary directory, verifies
/// the fetched bundle locally, and optionally builds a deterministic local
/// tarball.
pub(crate) fn remote_jobs_export(
    context: &ResolvedContext,
    remote_flag: &str,
    options: super::super::lifecycle::JobsExportCliOptions,
    quiet: bool,
) -> Result<()> {
    let Some(raw_out) = options.out.as_ref() else {
        return Err(crate::exit::UsageError::new(
            "jobs export --remote requires --out <DIR> (or use --verify <DIR> locally to verify an existing bundle)",
        )
        .into());
    };
    let local_out = crate::path_util::absolute_path(raw_out, &context.cwd);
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
    // Compute a safe remote absolute path under `$HOME` via `export_dir="$HOME/<remote_tmp_root>/<out_name>"`
    // so it always lives outside the rsync stage dir and never depends on remote `pwd`.
    let mut export_args: Vec<String> = Vec::new();
    if let Some(settings_rel) = staged_settings_rel.as_deref() {
        export_args.push("--settings-file".to_string());
        export_args.push(shell_quote::quote(settings_rel));
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        export_args.push("--profile".to_string());
        export_args.push(shell_quote::quote(profile));
    }
    export_args.push("jobs".to_string());
    export_args.push("export".to_string());
    for spec_rel in &spec_rels {
        export_args.push("-f".to_string());
        export_args.push(shell_quote::quote(spec_rel));
    }
    if let Some(job_id) = options.job_id.as_deref() {
        export_args.push("--job-id".to_string());
        export_args.push(shell_quote::quote(job_id));
    }
    if !options.jobs.is_empty() {
        export_args.push("--jobs".to_string());
        export_args.push(shell_quote::quote(&options.jobs.join(",")));
    }
    if options.include_logs {
        export_args.push("--include-logs".to_string());
    }
    if options.include_artifacts {
        export_args.push("--include-artifacts".to_string());
    }
    if options.include_annotations {
        export_args.push("--include-annotations".to_string());
    }
    if options.ro_crate {
        export_args.push("--ro-crate".to_string());
    }
    if options.report {
        export_args.push("--report".to_string());
    }
    if options.badge {
        export_args.push("--badge".to_string());
    }
    export_args.push("--format".to_string());
    export_args.push("json".to_string());
    export_args.push("--out".to_string());
    export_args.push("\"$remote_export_out\"".to_string());

    let remote_cmd = format!(
        "remote_export_root=\"$HOME/{}\"; remote_export_out=\"$HOME/{}\"; mkdir -p -- \"$remote_export_root\" && cd -- {} && {} {}",
        remote_tmp_root,
        remote_out_rel,
        shell_quote::quote(&stage),
        shell_quote::quote(&remote_bin),
        export_args.join(" ")
    );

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
    ssh_cmd_args.push(posix_sh(&remote_cmd));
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

    let verified = hpc_compose::job::archives::verify_run_bundle(&local_staging)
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
        let (path, sha) = hpc_compose::job::archives::build_bundle_tarball_no_clobber(&local_out)?;
        (Some(path), Some(sha))
    } else {
        (None, None)
    };

    let report = hpc_compose::job::archives::RunBundleExportReport {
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

pub(crate) fn remote_followup(
    invocation: &Invocation,
    context: &ResolvedContext,
    remote_flag: &str,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Result<()> {
    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    remote_followup_to(invocation, context, &target, adjust, quiet)
}

/// Runs the follow-up on an already-resolved destination. The `Remote
/// follow-up` banner goes to stderr only for interactive text output: `--quiet`
/// and JSON mode (whose stderr must stay NDJSON) suppress it.
pub(crate) fn remote_followup_to(
    invocation: &Invocation,
    context: &ResolvedContext,
    target: &RemoteFollowupTarget,
    adjust: FollowupAdjustments,
    quiet: bool,
) -> Result<()> {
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
    let effective_opts = prepare_followup_ssh_opts(context, host, adjust.mux_only)?;
    let base_ssh_args = build_base_ssh_args(&effective_opts);
    let ssh_bin = context.binaries.ssh.value.as_str();
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let remote_binary = probe_remote_binary(ssh_bin, &base_ssh_args, host, required)?
        .ok_or_else(|| {
            anyhow!(
                "remote hpc-compose was not found on {host}; run `hpc-compose up --remote={bare_host}` \
                 first (it installs it), or {}",
                manual_install_hint()
            )
        })?;
    let remote_bin = remote_binary.path;
    let remote_supports_watch_tui_flags = remote_binary
        .version
        .is_some_and(|version| version >= (0, 4, 0));

    let to_utf8 = |args: &[std::ffi::OsString]| -> Result<Vec<String>> {
        args.iter()
            .map(|arg| {
                arg.to_str()
                    .context("remote forwarding requires UTF-8 arguments")
                    .map(str::to_owned)
            })
            .collect()
    };
    let raw = to_utf8(invocation.arguments())?;
    let workload = to_utf8(&invocation.payload)?;
    let env_profile = env::var("HPC_COMPOSE_PROFILE")
        .ok()
        .filter(|value| !value.is_empty());
    let env_defaults = FollowupEnvDefaults {
        profile: env_profile.as_deref(),
        settings_file: staged_settings_rel.is_some(),
    };
    let mut adjust = adjust;
    let mut prepend_no_color = false;
    if let Some(fwd) = adjust.watch_tui.take()
        && remote_supports_watch_tui_flags
    {
        let hint_remote = fwd
            .remote_hint
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| host.clone());
        adjust.extra_args.push("--hint-remote".to_string());
        adjust.extra_args.push(hint_remote);
        for file in fwd.local_files {
            adjust.extra_args.push("--hint-file".to_string());
            adjust.extra_args.push(file);
        }
        if let Some(profile) = fwd.profile.filter(|value| !value.trim().is_empty()) {
            adjust.extra_args.push("--hint-profile".to_string());
            adjust.extra_args.push(profile);
        }
        if !fwd.explicit_glyphs {
            adjust.extra_args.push("--glyphs".to_string());
            adjust.extra_args.push(if fwd.local_unicode {
                "utf8".to_string()
            } else {
                "ascii".to_string()
            });
        }
        if fwd.forward_no_color && !fwd.explicit_color {
            prepend_no_color = true;
        }
    }
    let notify_env_prefix = adjust
        .notify_mode
        .and_then(crate::term::remote_notify_env_prefix);
    if let Some(mode) = adjust.notify_mode
        && !raw
            .iter()
            .any(|arg| arg == "--notify" || arg.starts_with("--notify="))
    {
        adjust
            .extra_args
            .push(format!("--notify={}", mode.as_cli_str()));
    }
    let interactive_tty = adjust.tty;
    let mut parts = vec![
        "cd".to_string(),
        "--".to_string(),
        shell_quote::quote(stage),
        "&&".to_string(),
    ];
    if let Some(prefix) = notify_env_prefix {
        parts.push(prefix);
    }
    parts.push(shell_quote::quote(&remote_bin));
    if prepend_no_color {
        parts.push("--color".to_string());
        parts.push("never".to_string());
    }
    parts.extend(
        rewrite_followup_args_many(
            &raw,
            &workload,
            spec_rels,
            staged_settings_rel.as_deref(),
            env_defaults,
            adjust,
        )
        .iter()
        .map(|arg| shell_quote::quote(arg)),
    );
    let remote_cmd = parts.join(" ");

    if show_banner {
        let style = StyleContext::stderr();
        eprintln!("{}", style.heading("Remote follow-up"));
        eprintln!("  {}  {host}", style.muted("host:"));
        eprintln!("  {} {host}:{stage}", style.muted("stage:"));
        eprintln!("{}", style.muted(OTP_MULTIPLEX_NOTE));
    }

    let mut args = if interactive_tty {
        build_interactive_ssh_args(&effective_opts, false)
    } else {
        base_ssh_args
    };
    args.push("--".to_string());
    args.push(host.clone());
    args.push(remote_cmd);
    let status = Command::new(ssh_bin)
        .args(&args)
        .status()
        .context("failed to run ssh for the remote follow-up command")?;
    child_status_result(
        status,
        "remote follow-up command was terminated by a signal",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enrich_spec_diff_remote_error_translates_unknown_flag_errors_and_passes_others_through() {
        for raw in [
            "error: unexpected argument '--for-spec-diff' found",
            "unknown option --for-spec-diff",
            "unrecognized flag --for-spec-diff",
            "found argument '--for-spec-diff' which wasn't expected",
        ] {
            let enriched = enrich_spec_diff_remote_error(anyhow!("{raw}"), "alice@cluster");
            assert!(
                enriched
                    .to_string()
                    .contains("does not support `status --for-spec-diff`"),
                "{enriched:#}"
            );
        }
        let other = enrich_spec_diff_remote_error(anyhow!("network reset"), "alice@cluster");
        assert_eq!(other.to_string(), "network reset");
    }

    #[cfg(unix)]
    #[test]
    fn staging_guards_clean_up_on_drop_and_skip_when_disarmed() {
        let tmp = tempfile::tempdir().expect("tmpdir");

        // LocalStagingGuard removes dir when armed, keeps dir when disarmed.
        let armed_dir = tmp.path().join("armed");
        fs::create_dir_all(&armed_dir).expect("mkdir armed");
        {
            let _guard = LocalStagingGuard::new(armed_dir.clone());
        }
        assert!(!armed_dir.exists(), "armed guard must remove dir on drop");

        let disarmed_dir = tmp.path().join("disarmed");
        fs::create_dir_all(&disarmed_dir).expect("mkdir disarmed");
        {
            let mut guard = LocalStagingGuard::new(disarmed_dir.clone());
            guard.disarm();
        }
        assert!(disarmed_dir.exists(), "disarmed guard must preserve dir");

        // RemoteStagingGuard invokes ssh rm -rf once.
        let ssh_log = tmp.path().join("rm-ssh.log");
        let fake_ssh = tmp.path().join("fake-ssh");
        crate::platform::write_test_script(
            &fake_ssh,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
                ssh_log.display()
            ),
        );
        let ssh_bin = fake_ssh.display().to_string();
        {
            let mut guard =
                RemoteStagingGuard::new(&ssh_bin, &[], "alice@cluster", ".hpc-compose-export-123");
            guard.cleanup_now();
            // Second call / Drop must be a no-op.
            guard.cleanup_now();
        }
        let log = fs::read_to_string(&ssh_log).expect("read ssh log");
        assert_eq!(
            log.lines().count(),
            1,
            "cleanup must run exactly once: {log}"
        );
        assert!(log.contains(".hpc-compose-export-123"), "{log}");
    }

    #[test]
    fn remote_followup_target_resolve_rejects_settings_outside_staged_project() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let proj = tmp.path().join("proj");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&proj).expect("proj");
        fs::create_dir_all(&outside).expect("outside");
        let compose = proj.join("compose.yaml");
        fs::write(&compose, "version: \"2\"\nname: fu\nservices: {}\n").expect("compose");

        let mut ctx = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: proj.clone(),
            compose_file_override: Some(compose),
            ..Default::default()
        })
        .expect("ctx");
        ctx.settings_path = Some(outside.join("settings.toml"));
        ctx.settings_base_dir = None;

        let err = RemoteFollowupTarget::resolve(&ctx, "alice@cluster")
            .expect_err("settings outside project must fail");
        assert!(
            err.to_string()
                .contains("--remote cannot forward settings file"),
            "{err:#}"
        );
    }
}
