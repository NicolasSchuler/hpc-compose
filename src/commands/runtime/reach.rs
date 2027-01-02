//! `hpc-compose reach` — resolve the SSH port-forward to reach a tracked
//! service from a laptop.
//!
//! Read-only: the compute node comes from tracked status and the port from the
//! service's TCP/HTTP readiness. By default it prints the `ssh -L` command (with
//! connection multiplexing so an OTP login node only prompts once); `--open`
//! runs that forward in the foreground (Ctrl-C to stop) and never daemonizes.

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::observations::{SchedulerOptions, build_status_snapshot};

use super::common::{resolve_tracked_record, tracked_job_hint};
use crate::commands::load;
use crate::output::runtime::ReachOutput;
use crate::readiness_analysis::readiness_endpoint;
use crate::remote::{
    CONTROL_MASTER_SSH_OPTS, OTP_MULTIPLEX_NOTE, RemoteFollowupTarget,
    effective_remote_ssh_opts_for_context, ssh_forward_command, ssh_forward_command_with_opts,
};
use crate::{output, term};
use hpc_compose::spec::ReadinessSpec;

/// Port overrides for `reach`: `remote` is the service port on the compute
/// node (`--port`), `local` the laptop-side tunnel port (`--local-port`).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ReachPorts {
    pub(crate) remote: Option<u16>,
    pub(crate) local: Option<u16>,
}

/// The parts of a readiness URL that `reach` rewrites: everything between
/// `scheme://` and the first `/`, `?`, or `#` is the authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadinessUrlParts<'a> {
    scheme: &'a str,
    /// The authority's explicit port, if it has a valid one.
    port: Option<u16>,
    /// Path, query, and fragment, verbatim (possibly empty).
    suffix: &'a str,
}

/// Splits `scheme://[userinfo@]host[:port][/path][?query][#fragment]`,
/// accepting bracketed IPv6 hosts. Returns `None` without a `://` separator.
fn split_readiness_url(url: &str) -> Option<ReadinessUrlParts<'_>> {
    let (scheme, rest) = url.split_once("://")?;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(authority_end);
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host_port)| host_port);
    let port = match host_port.strip_prefix('[') {
        Some(bracketed) => bracketed
            .split_once(']')
            .and_then(|(_, after_host)| after_host.strip_prefix(':')),
        None => host_port.rsplit_once(':').map(|(_, port)| port),
    }
    .and_then(|port| port.parse().ok());
    Some(ReadinessUrlParts {
        scheme,
        port,
        suffix,
    })
}

/// Points a readiness URL at the laptop end of the tunnel: the authority
/// becomes `127.0.0.1:<local_port>` (the compute-node host, any userinfo, and
/// the remote port are dropped) while the scheme, path, query, and fragment
/// are kept. A string without `://` is returned unchanged.
fn with_local_port(url: &str, local_port: u16) -> String {
    match split_readiness_url(url) {
        Some(ReadinessUrlParts { scheme, suffix, .. }) => {
            format!("{scheme}://127.0.0.1:{local_port}{suffix}")
        }
        None => url.to_string(),
    }
}

/// Sanitizes a raw string into a safe OpenSSH `Host` alias (`[A-Za-z0-9._-]`,
/// never starting with `-`, never containing whitespace, wildcards, or control
/// characters).
#[must_use]
pub(crate) fn sanitize_ssh_config_alias(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_') {
            out.push(ch);
        } else {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches(|ch: char| ch == '-' || ch == '.');
    if trimmed.is_empty() {
        "hpc-service".to_string()
    } else {
        trimmed.to_string()
    }
}

fn sanitize_ssh_config_token(raw: &str, fallback: &str) -> String {
    let clean: String = raw
        .chars()
        .filter(|ch| {
            ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_' | '@' | ':' | '[' | ']')
        })
        .collect();
    let trimmed = clean.trim_start_matches('-');
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.to_string()
    }
}

fn validate_ssh_config_host_token(label: &str, value: &str) -> Result<()> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("reach --ssh-config requires a non-empty {label}");
    }
    if trimmed.starts_with('-')
        || !trimmed.chars().all(|ch| {
            ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_' | '@' | ':' | '[' | ']')
        })
    {
        bail!(
            "reach --ssh-config rejected unsafe {label} containing whitespace, control characters, or OpenSSH syntax characters"
        );
    }
    Ok(())
}

fn ssh_login_user<'a>(clean_login: &'a str, clean_compute: &str) -> Option<&'a str> {
    if clean_compute.contains('@') {
        return None;
    }
    let (user, host) = clean_login.split_once('@')?;
    if user.is_empty()
        || host.is_empty()
        || user.starts_with('-')
        || !user
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_'))
    {
        return None;
    }
    Some(user)
}

/// Renders a read-only, copy-pasteable `~/.ssh/config` `Host` block forwarding
/// `127.0.0.1:<local_port>` to `<loopback>:<remote_port>` on `<compute_node>`
/// through `<login_host>`.
///
/// Never writes to `~/.ssh/config`. Every interpolated token is sanitized so
/// whitespace, newlines, control characters, wildcards, or OpenSSH directive
/// characters cannot inject extra config lines.
#[must_use]
pub(crate) fn render_ssh_config_block(
    alias: &str,
    login_host: &str,
    compute_node: &str,
    local_port: u16,
    remote_port: u16,
    loopback_host: Option<&str>,
) -> String {
    let clean_alias = sanitize_ssh_config_alias(alias);
    let clean_login = sanitize_ssh_config_token(login_host, "login-node");
    let clean_compute = sanitize_ssh_config_token(compute_node, "compute-node");
    let raw_loopback = loopback_host
        .map(|h| sanitize_ssh_config_token(h, "127.0.0.1"))
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let formatted_loopback = if raw_loopback.contains(':') && !raw_loopback.starts_with('[') {
        format!("[{raw_loopback}]")
    } else {
        raw_loopback
    };
    let user_line = ssh_login_user(&clean_login, &clean_compute)
        .map(|user| format!("\n    User {user}"))
        .unwrap_or_default();
    format!(
        "Host {clean_alias}\n    HostName {clean_compute}{user_line}\n    ProxyJump {clean_login}\n    LocalForward 127.0.0.1:{local_port} {formatted_loopback}:{remote_port}\n    ServerAliveInterval 60\n    ServerAliveCountMax 3"
    )
}

/// Output or forwarding mode for `hpc-compose reach`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Default)]
pub(crate) enum ReachMode {
    #[default]
    Text,
    Json,
    Open,
    SshConfig,
}

impl ReachMode {
    /// Resolves and validates the mutually exclusive reach CLI flags.
    pub(crate) fn from_cli_flags(
        open: bool,
        ssh_config: bool,
        format: Option<OutputFormat>,
    ) -> Result<Self> {
        let json = matches!(output::resolve_output_format(format), OutputFormat::Json);
        if open && ssh_config {
            bail!("reach --open cannot be combined with --ssh-config");
        }
        if ssh_config && json {
            bail!(
                "reach --ssh-config outputs OpenSSH config syntax and cannot be combined with --format json"
            );
        }
        if open && json {
            bail!(
                "reach --open cannot be combined with --format json (it runs an interactive ssh)"
            );
        }
        Ok(match (open, ssh_config, json) {
            (true, false, false) => Self::Open,
            (false, true, false) => Self::SshConfig,
            (false, false, true) => Self::Json,
            (false, false, false) => Self::Text,
            _ => unreachable!("reach mode conflicts checked above"),
        })
    }
}

/// Options for local and remote `hpc-compose reach`.
#[derive(Debug, Clone)]
pub(crate) struct ReachOptions {
    pub(crate) service: String,
    pub(crate) job_id: Option<String>,
    pub(crate) ports: ReachPorts,
    pub(crate) mode: ReachMode,
    pub(crate) quiet: bool,
}

/// Resolves the compute node and ports for a tracked service and either prints
/// the `ssh -L` command, opens it in the foreground (`ReachMode::Open`), emits
/// JSON (`ReachMode::Json`), or emits a copy-pasteable `~/.ssh/config` `Host`
/// block (`ReachMode::SshConfig`).
pub(crate) fn reach_with_options(context: ResolvedContext, options: ReachOptions) -> Result<()> {
    let ReachOptions {
        service,
        job_id,
        ports,
        mode,
        quiet: _,
    } = options;
    let port = ports.remote;

    let record = resolve_tracked_record(&context, job_id.as_deref())?
        .with_context(|| tracked_job_hint(job_id.as_deref()))?;

    let tracked_context =
        super::debug::resolve_context_for_tracked_compose(&context, record.compose_files())?;
    let plan = load::load_plan(load::LoadRequest::from_context(&tracked_context))?;
    if !plan.ordered_services.iter().any(|s| s.name == service) {
        let available: Vec<&str> = plan
            .ordered_services
            .iter()
            .map(|s| s.name.as_str())
            .collect();
        let mut message = format!(
            "service '{service}' is not defined in {}",
            record.compose_file.display()
        );
        if let Some(suggestion) = crate::suggest::nearest_default(&service, &available) {
            message.push_str(&format!("; did you mean '{suggestion}'?"));
        }
        if !available.is_empty() {
            message.push_str(&format!(" (available: {})", available.join(", ")));
        }
        bail!(message);
    }

    // Remote port + URL: an explicit --port wins; otherwise reuse the
    // readiness-derived endpoint (TCP/HTTP only). Sleep/Log services need --port.
    let service_readiness = plan
        .ordered_services
        .iter()
        .find(|candidate| candidate.name == service)
        .and_then(|candidate| candidate.readiness.as_ref());
    let endpoint = service_readiness.and_then(readiness_endpoint);
    let loopback_host = service_readiness.and_then(readiness_loopback_host);
    let (remote_port, url) = match (port, endpoint) {
        (Some(port), _) => (port, format!("http://127.0.0.1:{port}")),
        (None, Some(endpoint)) => {
            let url = endpoint
                .url
                .clone()
                .unwrap_or_else(|| format!("http://127.0.0.1:{}", endpoint.port));
            // The URL's own authority port wins: it is read correctly even
            // when a query or fragment directly follows the port.
            let port = split_readiness_url(&url)
                .and_then(|parts| parts.port)
                .unwrap_or(endpoint.port);
            (port, url)
        }
        (None, None) => bail!(
            "service '{service}' has no TCP or HTTP readiness port to forward; pass --port <PORT>"
        ),
    };
    let local_port = ports.local.unwrap_or(remote_port);
    let url = with_local_port(&url, local_port);

    // Compute node from tracked status; login host from settings or the host.
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let snapshot = build_status_snapshot(
        &record.compose_file,
        Some(&record.job_id),
        &scheduler_options,
    )?;
    let compute_node = snapshot
        .services
        .iter()
        .find(|row| row.service_name == service)
        .and_then(|row| row.nodelist.clone())
        .and_then(|nodes| {
            nodes
                .split(|ch: char| ch == ',' || ch.is_ascii_whitespace())
                .find(|token| !token.is_empty())
                .map(str::to_string)
        });
    let login_host = context
        .login_host
        .clone()
        .or_else(crate::platform::current_fqdn_hostname);

    if matches!(mode, ReachMode::Open | ReachMode::SshConfig) && login_host.is_none() {
        let flag = match mode {
            ReachMode::SshConfig => "--ssh-config",
            ReachMode::Open => "--open",
            ReachMode::Text | ReachMode::Json => unreachable!(),
        };
        bail!(
            "reach {flag} needs a login host; set `login_host` in settings or run from the login node"
        );
    }

    let login = login_host.as_deref().unwrap_or("<login-node>");
    let ssh_command = ssh_forward_command(
        local_port,
        remote_port,
        compute_node.as_deref().unwrap_or("<compute-node>"),
        login,
    );
    let loopback_warning = loopback_host.as_deref().map(|host| {
        let node_label = compute_node.as_deref().unwrap_or("the compute node");
        format!(
            "readiness check targets loopback ({host}); SSH forwarding from the login node to {node_label} requires the service to listen on 0.0.0.0 or the compute node interface"
        )
    });

    if mode == ReachMode::Json {
        let out = ReachOutput {
            schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
            service,
            job_id: record.job_id.clone(),
            compute_node,
            login_host,
            local_port,
            remote_port,
            url,
            ssh_command,
            loopback_host,
            loopback_warning,
        };
        println!(
            "{}",
            crate::output::to_pretty_json(&out).context("failed to serialize reach output")?
        );
        return Ok(());
    }

    // Without a compute node the forward cannot work; never print or run a
    // command that still contains the `<compute-node>` placeholder.
    let Some(compute) = compute_node.as_deref() else {
        let mut rerun = format!(
            "hpc-compose reach{} {} --job-id {}",
            output::command_context_args(&context, &record.compose_file),
            crate::shell_quote::quote_if_needed_for_display(&service),
            record.job_id
        );
        if let Some(port) = ports.remote {
            rerun.push_str(&format!(" --port {port}"));
        }
        if let Some(port) = ports.local {
            rerun.push_str(&format!(" --local-port {port}"));
        }
        match mode {
            ReachMode::Open => rerun.push_str(" --open"),
            ReachMode::SshConfig => rerun.push_str(" --ssh-config"),
            ReachMode::Text | ReachMode::Json => {}
        }
        let message = compute_node_unknown_message(
            &record.job_id,
            &snapshot.scheduler.state,
            snapshot.scheduler.terminal,
            &rerun,
        );
        if matches!(mode, ReachMode::Open | ReachMode::SshConfig) {
            bail!(message);
        }
        println!("{message}");
        return Ok(());
    };

    match mode {
        ReachMode::SshConfig => {
            validate_ssh_config_host_token("login host", login)?;
            validate_ssh_config_host_token("compute node", compute)?;
            let alias = sanitize_ssh_config_alias(&format!("hpc-{service}-{}", record.job_id));
            let block = render_ssh_config_block(
                &alias,
                login,
                compute,
                local_port,
                remote_port,
                loopback_host.as_deref(),
            );
            println!("{block}");
            eprintln!("# Add to ~/.ssh/config, then connect with: ssh {alias}");
            Ok(())
        }
        ReachMode::Open => {
            if let Some(warning) = loopback_warning.as_deref() {
                eprintln!("warning: {warning}");
            }
            run_reach_forward(
                &context.binaries.ssh.value,
                ReachForward {
                    local_port,
                    remote_port,
                    compute,
                    login,
                    url: &url,
                    extra_ssh_opts: &[],
                },
            )
        }
        ReachMode::Text => {
            println!("{}", term::styled_section_header("Reach service"));
            println!("  service: {service} (job {})", record.job_id);
            println!("  url:     {url}");
            println!();
            println!("Forward the port from your laptop:");
            println!("  {ssh_command}");
            if let Some(warning) = loopback_warning.as_deref() {
                println!();
                println!("{} {warning}", term::styled_note("note"));
            }
            println!();
            println!("{}", term::styled_dim(OTP_MULTIPLEX_NOTE));
            Ok(())
        }
        ReachMode::Json => unreachable!("JSON handled above"),
    }
}

/// Two-phase `reach --remote[=HOST]` supporting `--ssh-config` output in
/// addition to default text, JSON, and `--open`.
pub(crate) fn remote_reach_with_options(
    context: &ResolvedContext,
    remote_flag: &str,
    options: ReachOptions,
) -> Result<()> {
    let ReachOptions {
        service,
        job_id,
        ports,
        mode,
        quiet,
    } = options;

    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let mut remote_args = vec![
        "reach".to_string(),
        "-f".to_string(),
        target.spec_rel().to_string(),
        service.clone(),
        "--format".to_string(),
        "json".to_string(),
    ];
    if let Some(id) = job_id.as_deref() {
        remote_args.push("--job-id".to_string());
        remote_args.push(id.to_string());
    }
    if let Some(port) = ports.remote {
        remote_args.push("--port".to_string());
        remote_args.push(port.to_string());
    }
    if let Some(local_port) = ports.local {
        remote_args.push("--local-port".to_string());
        remote_args.push(local_port.to_string());
    }

    let stdout = super::remote::run_remote_followup_capture(context, &target, &remote_args, quiet)?;
    let mut resolved: ReachOutput = serde_json::from_str(&stdout).with_context(|| {
        format!(
            "failed to parse remote `reach --format json` output from {}",
            target.host()
        )
    })?;

    let extra_ssh_opts = effective_remote_ssh_opts_for_context(context)?;
    let login = target.host();
    resolved.login_host = Some(login.to_string());
    resolved.ssh_command = ssh_forward_command_with_opts(
        resolved.local_port,
        resolved.remote_port,
        resolved.compute_node.as_deref().unwrap_or("<compute-node>"),
        login,
        &extra_ssh_opts,
    );

    if mode == ReachMode::Json {
        println!(
            "{}",
            crate::output::to_pretty_json(&resolved).context("failed to serialize reach output")?
        );
        return Ok(());
    }

    let Some(compute) = resolved.compute_node.as_deref() else {
        let mut rerun = format!(
            "hpc-compose reach --remote={} {} --job-id {}",
            crate::shell_quote::quote_if_needed_for_display(login),
            crate::shell_quote::quote_if_needed_for_display(&resolved.service),
            resolved.job_id
        );
        if let Some(port) = ports.remote {
            rerun.push_str(&format!(" --port {port}"));
        }
        if let Some(port) = ports.local {
            rerun.push_str(&format!(" --local-port {port}"));
        }
        match mode {
            ReachMode::Open => rerun.push_str(" --open"),
            ReachMode::SshConfig => rerun.push_str(" --ssh-config"),
            ReachMode::Text | ReachMode::Json => {}
        }
        let message = format!(
            "job {} on {login} has no compute node reported yet for service '{}'; re-run `{rerun}` once the job is RUNNING",
            resolved.job_id, resolved.service
        );
        if matches!(mode, ReachMode::Open | ReachMode::SshConfig) {
            bail!(message);
        }
        println!("{message}");
        return Ok(());
    };

    match mode {
        ReachMode::SshConfig => {
            validate_ssh_config_host_token("login host", login)?;
            validate_ssh_config_host_token("compute node", compute)?;
            let alias =
                sanitize_ssh_config_alias(&format!("hpc-{}-{}", resolved.service, resolved.job_id));
            let block = render_ssh_config_block(
                &alias,
                login,
                compute,
                resolved.local_port,
                resolved.remote_port,
                resolved.loopback_host.as_deref(),
            );
            println!("{block}");
            eprintln!("# Add to ~/.ssh/config, then connect with: ssh {alias}");
            Ok(())
        }
        ReachMode::Open => {
            if let Some(warning) = resolved.loopback_warning.as_deref() {
                eprintln!("warning: {warning}");
            }
            run_reach_forward(
                &context.binaries.ssh.value,
                ReachForward {
                    local_port: resolved.local_port,
                    remote_port: resolved.remote_port,
                    compute,
                    login,
                    url: &resolved.url,
                    extra_ssh_opts: &extra_ssh_opts,
                },
            )
        }
        ReachMode::Text => {
            println!("{}", term::styled_section_header("Reach service"));
            println!("  service: {} (job {})", resolved.service, resolved.job_id);
            println!("  url:     {}", resolved.url);
            println!();
            println!("Forward the port from your laptop:");
            println!("  {}", resolved.ssh_command);
            if let Some(warning) = resolved.loopback_warning.as_deref() {
                println!();
                println!("{} {warning}", term::styled_note("note"));
            }
            println!();
            println!("{}", term::styled_dim(OTP_MULTIPLEX_NOTE));
            Ok(())
        }
        ReachMode::Json => unreachable!("JSON handled above"),
    }
}

/// Returns the loopback host literal if a TCP/HTTP readiness check targets
/// loopback (`127.0.0.1`, `localhost`, or `::1`), warning that a server bound
/// strictly to loopback on a compute node cannot be reached from the login node.
fn readiness_loopback_host(spec: &ReadinessSpec) -> Option<String> {
    let raw_host = match spec {
        ReadinessSpec::Tcp { host, .. } => host.as_deref().unwrap_or("127.0.0.1"),
        ReadinessSpec::Http { url, .. } => {
            let (_, rest) = url.split_once("://")?;
            let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
            let authority = &rest[..authority_end];
            let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
            if let Some(bracketed) = host_port.strip_prefix('[') {
                bracketed.split_once(']')?.0
            } else {
                host_port
                    .rsplit_once(':')
                    .map_or(host_port, |(host, _)| host)
            }
        }
        ReadinessSpec::Sleep { .. } | ReadinessSpec::Log { .. } => return None,
    };
    let trimmed = raw_host.trim();
    let lower = trimmed.trim_end_matches('.').to_ascii_lowercase();
    if lower == "localhost" {
        return Some("localhost".to_string());
    }
    if let Ok(ip) = trimmed.parse::<std::net::IpAddr>()
        && ip.is_loopback()
    {
        return Some(trimmed.to_string());
    }
    None
}

/// Explains why `reach` has no compute node to forward to, keyed on the
/// scheduler state, with the command to re-run once the node is known.
fn compute_node_unknown_message(job_id: &str, state: &str, terminal: bool, rerun: &str) -> String {
    if terminal {
        format!(
            "job {job_id} is no longer running (state: {state}); there is no compute node to reach"
        )
    } else if term::classify_scheduler_state(state) == term::SchedulerTone::Running {
        format!(
            "job {job_id} is running but its compute node is not reported yet (state: {state}); re-run `{rerun}` in a moment"
        )
    } else {
        format!(
            "job {job_id} is not running yet (state: {state}); waiting for node assignment, re-run `{rerun}` once it is RUNNING"
        )
    }
}

/// One foreground port-forward: laptop `local_port` to `compute:remote_port`
/// through `login`, reachable at `url` once up.
struct ReachForward<'a> {
    local_port: u16,
    remote_port: u16,
    compute: &'a str,
    login: &'a str,
    url: &'a str,
    extra_ssh_opts: &'a [String],
}

/// Runs the port-forward in the foreground (Ctrl-C to stop). Never daemonized.
fn run_reach_forward(ssh_bin: &str, forward: ReachForward<'_>) -> Result<()> {
    let ReachForward {
        local_port,
        remote_port,
        compute,
        login,
        url,
        extra_ssh_opts,
    } = forward;
    println!(
        "forwarding 127.0.0.1:{local_port} -> {compute}:{remote_port} via {login} (Ctrl-C to stop)"
    );
    println!("open {url} in your browser once the tunnel is up");
    let forward = format!("{local_port}:{compute}:{remote_port}");
    let mut args: Vec<&str> = vec!["-N"];
    args.extend(extra_ssh_opts.iter().map(String::as_str));
    args.extend(CONTROL_MASTER_SSH_OPTS);
    args.extend(["-L", forward.as_str(), "--", login]);
    let status = std::process::Command::new(ssh_bin)
        .args(&args)
        .status()
        .context("failed to execute 'ssh'")?;
    if !status.success() {
        if let Some(code) = status.code() {
            return Err(crate::exit::ExitCodeError(code).into());
        }
        bail!("ssh exited abnormally");
    }
    Ok(())
}

#[cfg(test)]
#[path = "reach_tests.rs"]
mod tests;
