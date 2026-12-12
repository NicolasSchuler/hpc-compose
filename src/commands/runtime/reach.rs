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

use super::exec::current_hostname;
use super::ssh_hint::{
    CONTROL_MASTER_SSH_OPTS, OTP_MULTIPLEX_NOTE, ssh_forward_command, ssh_forward_command_with_opts,
};
use super::{resolve_tracked_record, tracked_job_hint};
use crate::commands::load;
use crate::output::runtime::ReachOutput;
use crate::readiness_analysis::readiness_endpoint;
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

pub(crate) fn reach(
    context: ResolvedContext,
    service: String,
    job_id: Option<String>,
    ports: ReachPorts,
    open: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let port = ports.remote;
    let json = matches!(output::resolve_output_format(format), OutputFormat::Json);
    if open && json {
        bail!("reach --open cannot be combined with --format json (it runs an interactive ssh)");
    }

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
    let login_host = context.login_host.clone().or_else(current_hostname);

    if open && login_host.is_none() {
        bail!(
            "reach --open needs a login host; set `login_host` in settings or run from the login node"
        );
    }

    let login = login_host.as_deref().unwrap_or("<login-node>");
    let ssh_command = ssh_forward_command(
        local_port,
        remote_port,
        compute_node.as_deref().unwrap_or("<compute-node>"),
        login,
    );
    let loopback_warning = loopback_host.map(|host| {
        let node_label = compute_node.as_deref().unwrap_or("the compute node");
        format!(
            "readiness check targets loopback ({host}); SSH forwarding from the login node to {node_label} requires the service to listen on 0.0.0.0 or the compute node interface"
        )
    });

    if json {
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
        if open {
            rerun.push_str(" --open");
        }
        let message = compute_node_unknown_message(
            &record.job_id,
            &snapshot.scheduler.state,
            snapshot.scheduler.terminal,
            &rerun,
        );
        if open {
            bail!(message);
        }
        println!("{message}");
        return Ok(());
    };

    if open {
        if let Some(warning) = loopback_warning.as_deref() {
            eprintln!("warning: {warning}");
        }
        return run_reach_forward(
            &context.binaries.ssh.value,
            ReachForward {
                local_port,
                remote_port,
                compute,
                login,
                url: &url,
                extra_ssh_opts: &[],
            },
        );
    }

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

/// Two-phase `reach --remote[=HOST]`: resolves the compute node, ports, and URL
/// on the login node over the active ControlMaster SSH connection, then renders
/// or opens the foreground SSH port-forward locally on the laptop.
#[allow(clippy::too_many_arguments)]
pub(crate) fn remote_reach(
    context: &ResolvedContext,
    remote_flag: &str,
    service: String,
    job_id: Option<String>,
    ports: ReachPorts,
    open: bool,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let json = matches!(output::resolve_output_format(format), OutputFormat::Json);
    if open && json {
        bail!("reach --open cannot be combined with --format json (it runs an interactive ssh)");
    }

    let target = super::remote::RemoteFollowupTarget::resolve(context, remote_flag)?;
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

    let extra_ssh_opts = super::remote::effective_remote_ssh_opts_for_context(context)?;
    let login = target.host();
    resolved.login_host = Some(login.to_string());
    resolved.ssh_command = ssh_forward_command_with_opts(
        resolved.local_port,
        resolved.remote_port,
        resolved.compute_node.as_deref().unwrap_or("<compute-node>"),
        login,
        &extra_ssh_opts,
    );

    if json {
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
        if open {
            rerun.push_str(" --open");
        }
        let message = format!(
            "job {} on {login} has no compute node reported yet for service '{}'; re-run `{rerun}` once the job is RUNNING",
            resolved.job_id, resolved.service
        );
        if open {
            bail!(message);
        }
        println!("{message}");
        return Ok(());
    };

    if open {
        if let Some(warning) = resolved.loopback_warning.as_deref() {
            eprintln!("warning: {warning}");
        }
        return run_reach_forward(
            &context.binaries.ssh.value,
            ReachForward {
                local_port: resolved.local_port,
                remote_port: resolved.remote_port,
                compute,
                login,
                url: &resolved.url,
                extra_ssh_opts: &extra_ssh_opts,
            },
        );
    }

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
    args.extend(["-L", forward.as_str(), login]);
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
        ReachOutput, ReadinessUrlParts, compute_node_unknown_message, split_readiness_url,
        with_local_port,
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
    }
}
