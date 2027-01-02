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
mod tests {
    use super::{
        ReachForward, ReachMode, ReachOptions, ReachOutput, ReadinessUrlParts,
        compute_node_unknown_message, readiness_loopback_host, render_ssh_config_block,
        run_reach_forward, sanitize_ssh_config_alias, split_readiness_url,
        validate_ssh_config_host_token, with_local_port,
    };

    #[test]
    fn compute_node_unknown_message_never_suggests_a_placeholder_command() {
        let rerun = "hpc-compose reach -f 'c.yaml' api --job-id 42";
        assert_eq!(
            compute_node_unknown_message("42", "PENDING", false, rerun),
            "job 42 is not running yet (state: PENDING); waiting for node assignment, re-run `hpc-compose reach -f 'c.yaml' api --job-id 42` once it is RUNNING"
        );
        assert_eq!(
            compute_node_unknown_message("42", "RUNNING", false, rerun),
            "job 42 is running but its compute node is not reported yet (state: RUNNING); re-run `hpc-compose reach -f 'c.yaml' api --job-id 42` in a moment"
        );
        assert_eq!(
            compute_node_unknown_message("42", "COMPLETED", true, rerun),
            "job 42 is no longer running (state: COMPLETED); there is no compute node to reach"
        );
        for state in ["PENDING", "RUNNING", "unknown"] {
            assert!(!compute_node_unknown_message("42", state, false, rerun).contains('<'));
        }
    }

    #[test]
    fn local_port_rewrites_the_url_authority_to_loopback() {
        let cases = [
            (
                "http://127.0.0.1:8000/health",
                18000,
                "http://127.0.0.1:18000/health",
            ),
            ("http://127.0.0.1:8000", 8000, "http://127.0.0.1:8000"),
            (
                "http://localhost/v1:8000",
                9000,
                "http://127.0.0.1:9000/v1:8000",
            ),
            // A compute-node host never reaches the laptop-facing URL, and a
            // query or fragment right after the port stays intact.
            (
                "http://worker:18000/health?ready=1",
                18000,
                "http://127.0.0.1:18000/health?ready=1",
            ),
            (
                "http://worker:18000?ready=1",
                19000,
                "http://127.0.0.1:19000?ready=1",
            ),
            (
                "https://gpu042:8443#/dashboard",
                9443,
                "https://127.0.0.1:9443#/dashboard",
            ),
            ("https://gpu042", 8443, "https://127.0.0.1:8443"),
            (
                "http://10.1.2.3:8000/v1/models?x=1#top",
                8000,
                "http://127.0.0.1:8000/v1/models?x=1#top",
            ),
            (
                "http://[2001:db8::7]:8080/metrics",
                18080,
                "http://127.0.0.1:18080/metrics",
            ),
            (
                "http://user:pass@node07:8000/p",
                8000,
                "http://127.0.0.1:8000/p",
            ),
            ("not a url", 9000, "not a url"),
        ];
        for (url, local_port, expected) in cases {
            assert_eq!(with_local_port(url, local_port), expected, "{url}");
        }
    }

    #[test]
    fn readiness_url_split_reads_the_remote_port_before_query_or_fragment() {
        let port = |url: &str| split_readiness_url(url).and_then(|parts| parts.port);
        assert_eq!(port("http://worker:18000?ready=1"), Some(18000));
        assert_eq!(port("http://worker:18000#ready"), Some(18000));
        assert_eq!(port("http://worker:18000/health"), Some(18000));
        assert_eq!(port("http://[::1]:8082/health"), Some(8082));
        assert_eq!(port("http://user:pass@node:7000"), Some(7000));
        // No explicit (or a malformed) port leaves the scheme default to the
        // readiness endpoint.
        assert_eq!(port("http://worker/health"), None);
        assert_eq!(port("http://[2001:db8::7]/"), None);
        assert_eq!(port("https://node.invalid:nope/health"), None);
        assert_eq!(port("http://[::1]trailing:8083/health"), None);
        assert_eq!(split_readiness_url("not a url"), None);
        assert_eq!(
            split_readiness_url("http://worker:18000?ready=1"),
            Some(ReadinessUrlParts {
                scheme: "http",
                port: Some(18000),
                suffix: "?ready=1",
            })
        );
    }

    #[test]
    fn reach_output_preserves_exact_pretty_json_bytes() {
        let output = ReachOutput {
            schema_version: 1,
            service: "api".to_string(),
            job_id: "42".to_string(),
            compute_node: None,
            login_host: None,
            local_port: 8000,
            remote_port: 8000,
            url: "http://127.0.0.1:8000".to_string(),
            ssh_command: "ssh -L fixture".to_string(),
            loopback_host: None,
            loopback_warning: None,
        };

        let actual = crate::output::to_pretty_json(&output).expect("serialize reach fixture");
        let expected = r#"{
  "schema_version": 1,
  "service": "api",
  "job_id": "42",
  "local_port": 8000,
  "remote_port": 8000,
  "url": "http://127.0.0.1:8000",
  "ssh_command": "ssh -L fixture"
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));

        let with_ipv6 = ReachOutput {
            loopback_host: Some("::1".to_string()),
            ..output
        };
        let encoded = crate::output::to_pretty_json(&with_ipv6).expect("serialize ipv6 reach");
        let decoded: ReachOutput = serde_json::from_str(&encoded).expect("round-trip reach json");
        assert_eq!(decoded.loopback_host.as_deref(), Some("::1"));
    }

    #[test]
    fn render_ssh_config_block_emits_copy_pasteable_openssh_host_stanza() {
        let block = render_ssh_config_block(
            "hpc-vllm-4815162",
            "alice@login.cluster.edu",
            "gpu-node-07",
            18000,
            8000,
            None,
        );
        let expected = "\
Host hpc-vllm-4815162
    HostName gpu-node-07
    User alice
    ProxyJump alice@login.cluster.edu
    LocalForward 127.0.0.1:18000 127.0.0.1:8000
    ServerAliveInterval 60
    ServerAliveCountMax 3";
        assert_eq!(block, expected);

        // Bare login host without `user@` emits no User line.
        let bare = render_ssh_config_block("api", "login01", "gpu01", 8080, 8080, None);
        assert!(
            !bare.contains("\n    User "),
            "bare login host must not emit User directive:\n{bare}"
        );

        // Compute node already carrying a user does not get a second User line.
        let compute_with_user =
            render_ssh_config_block("api", "alice@login01", "bob@gpu01", 8080, 8080, None);
        assert!(
            !compute_with_user.contains("\n    User "),
            "compute node with explicit user must not emit User directive:\n{compute_with_user}"
        );

        // IPv6 loopback gets bracketed cleanly for OpenSSH LocalForward.
        let ipv6 = render_ssh_config_block("api", "login01", "gpu01", 8080, 8080, Some("::1"));
        assert!(
            ipv6.contains("LocalForward 127.0.0.1:8080 [::1]:8080"),
            "{ipv6}"
        );
    }

    #[test]
    fn render_ssh_config_block_sanitizes_control_chars_whitespace_and_injection() {
        assert_eq!(
            sanitize_ssh_config_alias("--evil * \nProxyCommand id"),
            "evil----ProxyCommand-id"
        );
        assert_eq!(sanitize_ssh_config_alias("   ...---   "), "hpc-service");

        let block = render_ssh_config_block(
            "api\nHost *\nProxyCommand sh",
            "login01\nLocalCommand evil",
            "gpu01\r\nForwardAgent yes",
            8000,
            8000,
            Some("127.0.0.1\nUser root"),
        );
        // Exactly 6 lines — no injected OpenSSH directives are possible.
        let lines: Vec<&str> = block.lines().collect();
        assert_eq!(lines.len(), 6, "{block}");
        assert!(lines[0].starts_with("Host "));
        assert!(lines[1].starts_with("    HostName "));
        assert!(lines[2].starts_with("    ProxyJump "));
        assert!(lines[3].starts_with("    LocalForward 127.0.0.1:8000 "));
        assert_eq!(lines[4], "    ServerAliveInterval 60");
        assert_eq!(lines[5], "    ServerAliveCountMax 3");

        assert!(validate_ssh_config_host_token("login host", "alice@login.hpc:22").is_ok());
        for bad in [
            "",
            "login01\nProxyCommand id",
            "login 01",
            "-oProxyCommand=id",
            "gpu01#comment",
            "gpu*",
        ] {
            assert!(
                validate_ssh_config_host_token("host", bad).is_err(),
                "unsafe host token {bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn reach_mode_flags_reject_open_with_ssh_config_and_ssh_config_with_json() {
        use hpc_compose::cli::OutputFormat;

        let err = ReachMode::from_cli_flags(true, true, None).expect_err("open + ssh-config");
        assert!(err.to_string().contains("--ssh-config"), "{err}");
        let err = ReachMode::from_cli_flags(false, true, Some(OutputFormat::Json))
            .expect_err("ssh-config + json");
        assert!(err.to_string().contains("--format json"), "{err}");
        let err = ReachMode::from_cli_flags(true, false, Some(OutputFormat::Json))
            .expect_err("open + json");
        assert!(err.to_string().contains("--format json"), "{err}");
        assert_eq!(
            ReachMode::from_cli_flags(false, true, Some(OutputFormat::Text)).unwrap(),
            ReachMode::SshConfig
        );
        assert_eq!(
            ReachMode::from_cli_flags(true, false, Some(OutputFormat::Text)).unwrap(),
            ReachMode::Open
        );
        assert_eq!(
            ReachMode::from_cli_flags(false, false, Some(OutputFormat::Json)).unwrap(),
            ReachMode::Json
        );
        assert_eq!(
            ReachMode::from_cli_flags(false, false, Some(OutputFormat::Text)).unwrap(),
            ReachMode::Text
        );
    }

    #[test]
    fn readiness_loopback_host_detects_loopback_targets_across_tcp_http_sleep_and_log() {
        use hpc_compose::spec::{ReadinessSpec, SpecDuration};

        let tcp_default = ReadinessSpec::Tcp {
            port: 8000,
            host: None,
            timeout: None,
        };
        assert_eq!(
            readiness_loopback_host(&tcp_default).as_deref(),
            Some("127.0.0.1")
        );

        let tcp_localhost = ReadinessSpec::Tcp {
            port: 8000,
            host: Some("LOCALHOST.".to_string()),
            timeout: None,
        };
        assert_eq!(
            readiness_loopback_host(&tcp_localhost).as_deref(),
            Some("localhost")
        );

        let tcp_ipv6_loopback = ReadinessSpec::Tcp {
            port: 8000,
            host: Some("::1".to_string()),
            timeout: None,
        };
        assert_eq!(
            readiness_loopback_host(&tcp_ipv6_loopback).as_deref(),
            Some("::1")
        );

        let tcp_wildcard = ReadinessSpec::Tcp {
            port: 8000,
            host: Some("0.0.0.0".to_string()),
            timeout: None,
        };
        assert_eq!(readiness_loopback_host(&tcp_wildcard), None);

        let http_ipv6 = ReadinessSpec::Http {
            url: "http://user:pw@[::1]:8080/health?ok=1".to_string(),
            status_code: 200,
            timeout: None,
        };
        assert_eq!(readiness_loopback_host(&http_ipv6).as_deref(), Some("::1"));

        let http_ipv4 = ReadinessSpec::Http {
            url: "http://127.0.0.2:8080/health".to_string(),
            status_code: 200,
            timeout: None,
        };
        assert_eq!(
            readiness_loopback_host(&http_ipv4).as_deref(),
            Some("127.0.0.2")
        );

        let http_remote = ReadinessSpec::Http {
            url: "http://gpu04.cluster:8080/health".to_string(),
            status_code: 200,
            timeout: None,
        };
        assert_eq!(readiness_loopback_host(&http_remote), None);

        let http_malformed = ReadinessSpec::Http {
            url: "not-a-url".to_string(),
            status_code: 200,
            timeout: None,
        };
        assert_eq!(readiness_loopback_host(&http_malformed), None);

        let sleep = ReadinessSpec::Sleep {
            duration: SpecDuration(2),
        };
        assert_eq!(readiness_loopback_host(&sleep), None);

        let log = ReadinessSpec::Log {
            pattern: "ready".to_string(),
            timeout: None,
        };
        assert_eq!(readiness_loopback_host(&log), None);
    }

    #[cfg(unix)]
    #[test]
    fn run_reach_forward_invokes_ssh_and_propagates_exit_code() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let args_log = tmp.path().join("ssh.args");
        let ssh_ok = tmp.path().join("fake-ssh-ok");
        crate::platform::write_test_script(
            &ssh_ok,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nexit 0\n",
                args_log.display()
            ),
        );

        run_reach_forward(
            &ssh_ok.display().to_string(),
            ReachForward {
                local_port: 18080,
                remote_port: 8080,
                compute: "gpu07",
                login: "alice@login.cluster",
                url: "http://127.0.0.1:18080",
                extra_ssh_opts: &["-p".to_string(), "2222".to_string()],
            },
        )
        .expect("fake ssh ok");
        let recorded = std::fs::read_to_string(&args_log).expect("read ssh args");
        assert!(recorded.contains("-N\n"), "{recorded}");
        assert!(recorded.contains("-p\n2222\n"), "{recorded}");
        assert!(
            recorded.contains("-L\n18080:gpu07:8080\n--\nalice@login.cluster\n"),
            "reach forward must separate options from login with `--`: {recorded}"
        );

        // Option-like login values stay strictly after `--`.
        run_reach_forward(
            &ssh_ok.display().to_string(),
            ReachForward {
                local_port: 18080,
                remote_port: 8080,
                compute: "gpu07",
                login: "-oProxyCommand=evil",
                url: "http://127.0.0.1:18080",
                extra_ssh_opts: &[],
            },
        )
        .expect("fake ssh ok with option-like login");
        let dashed = std::fs::read_to_string(&args_log).expect("read dashed ssh args");
        assert!(
            dashed.contains("-L\n18080:gpu07:8080\n--\n-oProxyCommand=evil\n"),
            "option-like login must appear after `--`: {dashed}"
        );

        let ssh_fail = tmp.path().join("fake-ssh-fail");
        crate::platform::write_test_script(&ssh_fail, "#!/bin/sh\nexit 255\n");
        let err = run_reach_forward(
            &ssh_fail.display().to_string(),
            ReachForward {
                local_port: 18080,
                remote_port: 8080,
                compute: "gpu07",
                login: "alice@login.cluster",
                url: "http://127.0.0.1:18080",
                extra_ssh_opts: &[],
            },
        )
        .expect_err("nonzero ssh should fail");
        assert_eq!(
            err.downcast_ref::<crate::exit::ExitCodeError>()
                .map(|e| e.0),
            Some(255)
        );
    }

    #[test]
    fn ssh_config_sanitization_fallbacks_and_invalid_login_users() {
        // Blank / stripped tokens fall back to safe placeholders.
        let block = render_ssh_config_block("api", "   !!!  ", "  ### ", 8000, 8000, Some("   "));
        assert!(block.contains("    HostName compute-node\n"), "{block}");
        assert!(block.contains("    ProxyJump login-node\n"), "{block}");
        assert!(
            block.contains("    LocalForward 127.0.0.1:8000 127.0.0.1:8000\n"),
            "{block}"
        );

        // Malformed user@ prefixes (empty user, empty host, leading dash, unsafe char) emit no User line.
        for login in ["@login01", "alice@", "a:b@login01"] {
            let rendered = render_ssh_config_block("api", login, "gpu01", 8080, 8080, None);
            assert!(
                !rendered.contains("\n    User "),
                "invalid login '{login}' must not emit User directive:\n{rendered}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn run_reach_forward_reports_missing_binary_and_signal_termination() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let missing = tmp.path().join("no-such-ssh");
        let err_missing = run_reach_forward(
            &missing.display().to_string(),
            ReachForward {
                local_port: 18080,
                remote_port: 8080,
                compute: "gpu07",
                login: "alice@login.cluster",
                url: "http://127.0.0.1:18080",
                extra_ssh_opts: &[],
            },
        )
        .expect_err("missing ssh must fail");
        assert!(
            err_missing.to_string().contains("failed to execute 'ssh'"),
            "{err_missing:#}"
        );

        let ssh_sig = tmp.path().join("fake-ssh-sig");
        crate::platform::write_test_script(&ssh_sig, "#!/bin/sh\nkill -TERM $$\n");
        let err_sig = run_reach_forward(
            &ssh_sig.display().to_string(),
            ReachForward {
                local_port: 18080,
                remote_port: 8080,
                compute: "gpu07",
                login: "alice@login.cluster",
                url: "http://127.0.0.1:18080",
                extra_ssh_opts: &[],
            },
        )
        .expect_err("signaled ssh must fail");
        assert!(
            err_sig.to_string().contains("ssh exited abnormally"),
            "{err_sig:#}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn reach_with_options_covers_service_lookup_pending_and_running_modes() {
        let test_root =
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        std::fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("reach-unit-")
            .tempdir_in(&test_root)
            .expect("tmpdir");

        let compose = tmp.path().join("compose.yaml");
        std::fs::write(
            &compose,
            format!(
                concat!(
                    "name: reach-unit\n",
                    "runtime:\n  backend: host\n",
                    "slurm:\n",
                    "  cache_dir: {}\n",
                    "services:\n",
                    "  api:\n",
                    "    command: [sleep, \"5\"]\n",
                    "    readiness:\n",
                    "      type: http\n",
                    "      url: http://127.0.0.1:8080/health\n",
                    "  worker:\n",
                    "    command: [sleep, \"5\"]\n",
                    "  tcp_svc:\n",
                    "    command: [sleep, \"5\"]\n",
                    "    readiness:\n",
                    "      type: tcp\n",
                    "      host: 0.0.0.0\n",
                    "      port: 9000\n",
                ),
                tmp.path().join("cache").display()
            ),
        )
        .expect("write compose");

        let plan =
            crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let record = hpc_compose::job::repository::build_submission_record(
            &compose,
            tmp.path(),
            &tmp.path().join("hpc-compose.sbatch"),
            &plan,
            "6001",
        )
        .expect("record");
        hpc_compose::job::repository::write_submission_record(&record).expect("write record");

        let fake_squeue = tmp.path().join("fake-squeue");
        let fake_sacct = tmp.path().join("fake-sacct");
        let fake_ssh = tmp.path().join("fake-ssh");
        let squeue_state = tmp.path().join("squeue-state");
        std::fs::write(&squeue_state, "PENDING\n").expect("write pending");
        crate::platform::write_test_script(
            &fake_squeue,
            &format!("#!/bin/sh\ncat '{}'\n", squeue_state.display()),
        );
        crate::platform::write_test_script(&fake_sacct, "#!/bin/sh\nexit 0\n");
        crate::platform::write_test_script(&fake_ssh, "#!/bin/sh\nexit 0\n");

        let mut context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: tmp.path().to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..Default::default()
        })
        .expect("context");
        context.login_host = Some("alice@login.cluster".to_string());
        context.binaries.squeue.value = fake_squeue.display().to_string();
        context.binaries.sacct.value = fake_sacct.display().to_string();
        context.binaries.ssh.value = fake_ssh.display().to_string();

        // 1. Unknown service suggests nearest match and lists available services.
        let err_unknown = super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "apii".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Text,
                quiet: false,
            },
        )
        .expect_err("unknown service must fail");
        assert!(
            err_unknown.to_string().contains("did you mean 'api'")
                && err_unknown
                    .to_string()
                    .contains("available: api, tcp_svc, worker"),
            "{err_unknown:#}"
        );

        // 2. Service with no readiness port and no --port errors clearly.
        let err_no_port = super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "worker".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Text,
                quiet: false,
            },
        )
        .expect_err("service without port must fail");
        assert!(
            err_no_port
                .to_string()
                .contains("has no TCP or HTTP readiness port"),
            "{err_no_port:#}"
        );

        // 3. Pending job (no compute node yet): text succeeds with hint, --open and --ssh-config bail.
        super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "api".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts {
                    remote: Some(8080),
                    local: Some(18080),
                },
                mode: ReachMode::Text,
                quiet: false,
            },
        )
        .expect("pending text succeeds");
        assert!(
            super::reach_with_options(
                context.clone(),
                ReachOptions {
                    service: "api".to_string(),
                    job_id: Some("6001".to_string()),
                    ports: super::ReachPorts {
                        remote: Some(8080),
                        local: Some(18080),
                    },
                    mode: ReachMode::Open,
                    quiet: false,
                },
            )
            .is_err()
        );
        assert!(
            super::reach_with_options(
                context.clone(),
                ReachOptions {
                    service: "api".to_string(),
                    job_id: Some("6001".to_string()),
                    ports: super::ReachPorts::default(),
                    mode: ReachMode::SshConfig,
                    quiet: false,
                },
            )
            .is_err()
        );

        // 4. Running job with nodelist in state.json -> Text, JSON, --ssh-config, and --open all succeed.
        std::fs::write(&squeue_state, "RUNNING\n").expect("write running");
        let job_root = hpc_compose::job::repository::runtime_job_root_for_record(&record);
        std::fs::create_dir_all(&job_root).expect("mkdir job_root");
        std::fs::write(
            job_root.join("state.json"),
            r#"{"schema_version":1,"job_id":"6001","job_status":"RUNNING","services":[{"service_name":"api","nodelist":"gpu-07,gpu-08"}]}"#,
        )
        .expect("write state.json");

        super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "api".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Text,
                quiet: false,
            },
        )
        .expect("running text");
        super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "api".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Json,
                quiet: false,
            },
        )
        .expect("running json");
        super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "api".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::SshConfig,
                quiet: false,
            },
        )
        .expect("running ssh-config");
        super::reach_with_options(
            context,
            ReachOptions {
                service: "api".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Open,
                quiet: false,
            },
        )
        .expect("running open");

        // 5. TCP readiness service without loopback warning -> Text + --open cleanly omit loopback warning.
        std::fs::write(
            job_root.join("state.json"),
            r#"{"schema_version":1,"job_id":"6001","job_status":"RUNNING","services":[{"service_name":"tcp_svc","nodelist":"gpu-09"}]}"#,
        )
        .expect("write tcp state");
        let mut ctx_tcp = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: tmp.path().to_path_buf(),
            compose_file_override: Some(compose),
            ..Default::default()
        })
        .expect("tcp context");
        ctx_tcp.login_host = Some("alice@login.cluster".to_string());
        ctx_tcp.binaries.squeue.value = fake_squeue.display().to_string();
        ctx_tcp.binaries.sacct.value = fake_sacct.display().to_string();
        ctx_tcp.binaries.ssh.value = fake_ssh.display().to_string();
        super::reach_with_options(
            ctx_tcp.clone(),
            ReachOptions {
                service: "tcp_svc".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Text,
                quiet: false,
            },
        )
        .expect("tcp text");
        super::reach_with_options(
            ctx_tcp.clone(),
            ReachOptions {
                service: "tcp_svc".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Open,
                quiet: false,
            },
        )
        .expect("tcp open");

        // 6. Non-existent job id surfaces tracked_job_hint error.
        let err_missing_job = super::reach_with_options(
            ctx_tcp,
            ReachOptions {
                service: "tcp_svc".to_string(),
                job_id: Some("999999".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::Text,
                quiet: false,
            },
        )
        .expect_err("unknown job id must fail");
        assert!(
            err_missing_job.to_string().contains("999999"),
            "{err_missing_job:#}"
        );
    }
}
