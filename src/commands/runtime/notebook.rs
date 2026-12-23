//! Presets and helpers for the `hpc-compose notebook` command.
//!
//! `notebook` launches a tracked interactive server (JupyterLab or VS Code
//! `code tunnel`) as a one-service compose job. This module holds the
//! preset table and the pure helpers (command construction, URL extraction,
//! tunnel-hint rendering); the submit/readiness/URL-print flow lives in
//! [`crate::commands::runtime`].

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use hpc_compose::spec::{
    CommandSpec, DependsOnSpec, EnvironmentSpec, ModuleEnvSpec, ReadinessSpec, RuntimeBackend,
    ServiceSlurmConfig, ServiceSpec,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::ssh_hint::{OTP_MULTIPLEX_NOTE, ssh_forward_command};
use crate::output::runtime::NotebookConnectionOutput;
use crate::term::StyleContext;

/// Which interactive server preset to launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum NotebookKind {
    /// JupyterLab notebook server.
    #[default]
    Jupyter,
    /// VS Code remote tunnel (`code tunnel`).
    VsCode,
    /// Marimo reactive Python notebook server.
    Marimo,
    /// RStudio Server web IDE.
    #[serde(rename = "rstudio")]
    RStudio,
}

impl NotebookKind {
    /// Returns the stable preset label.
    #[must_use]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Jupyter => "jupyter",
            Self::VsCode => "vscode",
            Self::Marimo => "marimo",
            Self::RStudio => "rstudio",
        }
    }

    /// Returns the canonical HTTP listen port for this server preset (`0` when
    /// no local port is used, as for VS Code remote tunnels).
    #[must_use]
    pub(crate) fn default_port(self) -> u16 {
        match self {
            Self::Jupyter => 8888,
            Self::VsCode => 0,
            Self::Marimo => 2718,
            Self::RStudio => 8787,
        }
    }
}

/// Resolved notebook options produced from CLI flags.
#[derive(Debug, Clone)]
pub(crate) struct NotebookArgs {
    pub kind: NotebookKind,
    /// Override image; when `None`, the preset default is used (vscode has no
    /// default and requires an explicit image).
    pub image: Option<String>,
    pub port: u16,
    /// Jupyter auth token; when `None` a random token is generated.
    pub token: Option<String>,
    pub working_dir: Option<String>,
    /// `host:container` mounts in addition to the preset's workspace.
    pub volumes: Vec<String>,
    /// VS Code tunnel name.
    pub tunnel_name: String,
    /// Extra argv appended to the server command (trailing args after `--`).
    pub extra_args: Vec<String>,
}

/// One notebook preset.
#[derive(Debug, Clone)]
pub(crate) struct NotebookPreset {
    pub kind: NotebookKind,
    pub default_image: Option<&'static str>,
    /// Regex matched against the service log to confirm the server is up.
    pub readiness_log_pattern: &'static str,
    /// Regex used to scrape the connection URL from the service log. `None`
    /// means the URL is constructed from known pieces (Jupyter: port+token).
    pub scrape_url_regex: Option<&'static str>,
    /// Whether the user needs an SSH tunnel to reach the server.
    pub needs_tunnel: bool,
}

/// Returns the preset for a given kind.
#[must_use]
pub(crate) fn preset_for(kind: NotebookKind) -> NotebookPreset {
    match kind {
        NotebookKind::Jupyter => NotebookPreset {
            kind,
            default_image: Some("jupyter/scipy-notebook:latest"),
            // Jupyter prints `... is running at:` then a URL ending in
            // `/lab?token=`. Matching the tokenized URL is robust across
            // Jupyter Server versions.
            readiness_log_pattern: r"/lab\?token=",
            // URL is constructed from the known port + token, not scraped,
            // so the printed link always points at localhost (what the user
            // reaches after tunneling).
            scrape_url_regex: None,
            needs_tunnel: true,
        },
        NotebookKind::VsCode => NotebookPreset {
            kind,
            default_image: None,
            readiness_log_pattern: r"vscode\.dev/tunnel/",
            scrape_url_regex: Some(r"https://vscode\.dev/tunnel/\S+"),
            needs_tunnel: false,
        },
        NotebookKind::Marimo => NotebookPreset {
            kind,
            // No unpinned default container image is shipped; users either
            // supply `--image <IMAGE>` with `marimo` installed or launch on
            // `--backend host` where `marimo` is available in their env.
            default_image: None,
            readiness_log_pattern: r"http://[^\s]+:\d+",
            scrape_url_regex: None,
            needs_tunnel: true,
        },
        NotebookKind::RStudio => NotebookPreset {
            kind,
            default_image: Some("rocker/rstudio:latest"),
            // `rserver` is quiet on stdout so readiness uses TCP probing
            // (`readiness_spec` / `readiness_spec_for_args`); keep a narrow
            // fallback pattern that never matches binary-missing diagnostics
            // like `rserver: command not found`.
            readiness_log_pattern: r"Listening on|http://",
            scrape_url_regex: None,
            needs_tunnel: true,
        },
    }
}

/// Resolves the effective image, bailing when a required one is missing.
pub(crate) fn resolve_image(args: &NotebookArgs, preset: &NotebookPreset) -> Result<String> {
    if let Some(image) = args.image.clone() {
        if image.trim().is_empty() {
            bail!("--image requires a non-empty image");
        }
        return Ok(image);
    }
    match preset.default_image {
        Some(image) => Ok(image.to_string()),
        None => match preset.kind {
            NotebookKind::VsCode => bail!(
                "notebook --kind {} requires --image (no default image is shipped); supply an image containing the `code` CLI",
                preset.kind.as_str()
            ),
            NotebookKind::Marimo => bail!(
                "notebook --kind {} requires --image (no default image is shipped); supply an image with `marimo` installed (or use --backend host)",
                preset.kind.as_str()
            ),
            _ => bail!(
                "notebook --kind {} requires --image (no default image is shipped)",
                preset.kind.as_str()
            ),
        },
    }
}

/// Resolves the effective image for `backend`, returning `Ok(None)` when
/// running directly on `--backend host` without an explicit `--image`.
pub(crate) fn resolve_image_for_backend(
    args: &NotebookArgs,
    preset: &NotebookPreset,
    backend: RuntimeBackend,
) -> Result<Option<String>> {
    if backend == RuntimeBackend::Host {
        return match args.image.as_deref() {
            Some(image) if image.trim().is_empty() => bail!("--image requires a non-empty image"),
            Some(image) => Ok(Some(image.to_string())),
            None => Ok(None),
        };
    }
    resolve_image(args, preset).map(Some)
}

/// Rootless-safe POSIX shell launcher for RStudio Server (`rserver`).
///
/// Running `rserver` directly bypasses Rocker's root-only `/init` `PASSWORD`
/// setup. This launcher writes the `$PASSWORD` environment variable and
/// expected username into owner-only `0600` files inside a `0700` temp
/// directory and wires `--auth-pam-helper-path` to a tiny PAM helper that
/// validates login submissions without exposing the password on argv or
/// depending on PAM environment pass-through.
const RSTUDIO_LAUNCH_SCRIPT: &str = r#"set -eu
port="$1"
shift
auth_dir="$(mktemp -d "${TMPDIR:-/tmp}/hpc-compose-rstudio.XXXXXX")"
chmod 700 "$auth_dir"
printf '%s\n' "${PASSWORD:-}" >"$auth_dir/password"
chmod 600 "$auth_dir/password"
printf '%s\n' "${RSTUDIO_USER:-${USER:-$(id -un)}}" >"$auth_dir/username"
chmod 600 "$auth_dir/username"
cat >"$auth_dir/pam-helper" <<'EOF'
#!/bin/sh
set -eu
if [ "$#" -ne 1 ]; then exit 1; fi
helper_dir="$(dirname "$0")"
IFS= read -r expected_user <"$helper_dir/username" || exit 1
IFS= read -r expected_password <"$helper_dir/password" || exit 1
if [ -z "$expected_user" ] || [ -z "$expected_password" ]; then exit 1; fi
if [ "$1" != "$expected_user" ]; then exit 1; fi
IFS= read -r submitted || true
[ "$submitted" = "$expected_password" ]
EOF
chmod 700 "$auth_dir/pam-helper"
exec rserver \
  --www-address=0.0.0.0 \
  --www-port "$port" \
  --auth-none=0 \
  --auth-pam-helper-path="$auth_dir/pam-helper" \
  --server-user="$(id -un)" \
  --server-daemonize=0 \
  "$@""#;

/// Builds the server command for the preset.
#[must_use]
pub(crate) fn build_server_command(args: &NotebookArgs, token: &str) -> Vec<String> {
    let mut command = match args.kind {
        NotebookKind::Jupyter => vec![
            "jupyter".to_string(),
            "lab".to_string(),
            "--no-browser".to_string(),
            "--ip=0.0.0.0".to_string(),
            "--port".to_string(),
            args.port.to_string(),
            "--ServerApp.token".to_string(),
            token.to_string(),
            "--ServerApp.allow_remote_access".to_string(),
            "True".to_string(),
            "--ServerApp.allow_origin".to_string(),
            "'*'".to_string(),
        ],
        NotebookKind::VsCode => vec![
            "code".to_string(),
            "tunnel".to_string(),
            "--accept-server-license-terms".to_string(),
            "--name".to_string(),
            args.tunnel_name.clone(),
        ],
        NotebookKind::Marimo => vec![
            "marimo".to_string(),
            "edit".to_string(),
            "--headless".to_string(),
            "--host".to_string(),
            "0.0.0.0".to_string(),
            "--port".to_string(),
            args.port.to_string(),
            "--token-password".to_string(),
            token.to_string(),
        ],
        NotebookKind::RStudio => vec![
            "sh".to_string(),
            "-c".to_string(),
            RSTUDIO_LAUNCH_SCRIPT.to_string(),
            "hpc-compose-rstudio".to_string(),
            args.port.to_string(),
        ],
    };
    command.extend(args.extra_args.iter().cloned());
    command
}

/// Returns the readiness probe to attach to the synthesized service.
#[must_use]
pub(crate) fn readiness_spec(preset: &NotebookPreset) -> ReadinessSpec {
    match preset.kind {
        NotebookKind::RStudio => ReadinessSpec::Tcp {
            port: NotebookKind::RStudio.default_port(),
            host: Some("127.0.0.1".to_string()),
            timeout: None,
        },
        NotebookKind::Jupyter | NotebookKind::VsCode | NotebookKind::Marimo => ReadinessSpec::Log {
            pattern: preset.readiness_log_pattern.to_string(),
            timeout: None,
        },
    }
}

/// Returns the readiness probe using the explicit port from `args` (important
/// for TCP-probed presets such as RStudio Server when `--port` overrides `8787`).
#[must_use]
pub(crate) fn readiness_spec_for_args(
    args: &NotebookArgs,
    preset: &NotebookPreset,
) -> ReadinessSpec {
    match preset.kind {
        NotebookKind::RStudio => ReadinessSpec::Tcp {
            port: args.port,
            host: Some("127.0.0.1".to_string()),
            timeout: None,
        },
        NotebookKind::Jupyter | NotebookKind::VsCode | NotebookKind::Marimo => {
            readiness_spec(preset)
        }
    }
}

/// Builds the synthesized notebook service spec.
#[cfg(test)]
#[must_use]
pub(crate) fn build_notebook_service_spec(
    args: &NotebookArgs,
    image: &str,
    command: Vec<String>,
    readiness: ReadinessSpec,
) -> ServiceSpec {
    build_notebook_service_spec_with_token(args, Some(image), command, readiness, None)
}

/// Builds the synthesized notebook service spec, supporting optional container
/// `image` (`None` on `--backend host`) and preset auth environment variables
/// (such as Rocker's `PASSWORD` for RStudio Server).
#[must_use]
pub(crate) fn build_notebook_service_spec_with_token(
    args: &NotebookArgs,
    image: Option<&str>,
    command: Vec<String>,
    readiness: ReadinessSpec,
    token: Option<&str>,
) -> ServiceSpec {
    let mut env: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    match args.kind {
        NotebookKind::Jupyter => {
            env.insert("JUPYTER_PORT".to_string(), args.port.to_string());
        }
        NotebookKind::RStudio => {
            env.insert("RSTUDIO_PORT".to_string(), args.port.to_string());
            if let Some(password) = token.filter(|t| !t.is_empty()) {
                env.insert("PASSWORD".to_string(), password.to_string());
            }
        }
        NotebookKind::VsCode | NotebookKind::Marimo => {}
    }
    ServiceSpec {
        image: image.map(str::to_string),
        command: Some(CommandSpec::Vec(command)),
        entrypoint: None,
        wrap: None,
        script: None,
        env_file: None,
        environment: EnvironmentSpec::Map(env),
        modules: ModuleEnvSpec::default(),
        spack: None,
        volumes: args.volumes.clone(),
        working_dir: args.working_dir.clone(),
        depends_on: DependsOnSpec::None,
        readiness: Some(readiness),
        assertions: None,
        prepare: None,
        read_only: false,
        slurm: ServiceSlurmConfig::default(),
    }
}

/// The connection information printed to the user once the server is ready.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NotebookConnection {
    /// The URL the user should open (already rewritten to localhost for
    /// Jupyter, or the scraped vscode.dev link).
    pub url: String,
    /// SSH port-forward for Jupyter-on-Slurm; `None` for `--local` and for
    /// VS Code tunnels, which need no forward.
    pub tunnel: Option<NotebookTunnel>,
    /// Interactive login username for password-authenticated presets (such as
    /// RStudio Server).
    pub username: Option<String>,
    /// Interactive login password for password-authenticated presets (such as
    /// RStudio Server).
    pub password: Option<String>,
}

/// The laptop-side SSH port-forward that reaches a notebook on a compute node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NotebookTunnel {
    /// Copy-pasteable `ssh -N ... -L` command.
    pub command: String,
    /// False when the compute node was unknown and `command` carries a
    /// `<compute-node>` placeholder.
    pub compute_node_known: bool,
}

impl NotebookConnection {
    /// Prose tunnel hint reported as `tunnel_hint` by `--format json`.
    #[must_use]
    pub(crate) fn tunnel_hint(&self) -> Option<String> {
        self.tunnel
            .as_ref()
            .map(|tunnel| tunnel_hint_text(&tunnel.command))
    }
}

/// Computes the connection to print.
///
/// Jupyter: the URL is constructed from the known port + token so it always
/// points at `127.0.0.1` (what the user reaches after tunneling). On Slurm a
/// tunnel hint is added. VS Code: the URL is scraped from the log and no
/// tunnel is needed.
pub(crate) fn build_connection(
    args: &NotebookArgs,
    preset: &NotebookPreset,
    token: &str,
    log_text: &str,
    compute_node: Option<&str>,
    login_node: Option<&str>,
    local: bool,
) -> Result<NotebookConnection> {
    match args.kind {
        NotebookKind::Jupyter => {
            let url = format!(
                "http://127.0.0.1:{port}/lab?token={token}",
                port = args.port
            );
            let tunnel = if local || !preset.needs_tunnel {
                None
            } else {
                Some(jupyter_tunnel(args.port, compute_node, login_node))
            };
            Ok(NotebookConnection {
                url,
                tunnel,
                username: None,
                password: None,
            })
        }
        NotebookKind::Marimo => {
            let url = format!(
                "http://127.0.0.1:{port}/?access_token={token}",
                port = args.port
            );
            let tunnel = if local || !preset.needs_tunnel {
                None
            } else {
                Some(jupyter_tunnel(args.port, compute_node, login_node))
            };
            Ok(NotebookConnection {
                url,
                tunnel,
                username: None,
                password: None,
            })
        }
        NotebookKind::RStudio => {
            let url = format!("http://127.0.0.1:{port}/", port = args.port);
            let tunnel = if local || !preset.needs_tunnel {
                None
            } else {
                Some(jupyter_tunnel(args.port, compute_node, login_node))
            };
            let username = std::env::var("USER")
                .ok()
                .filter(|u| !u.is_empty())
                .unwrap_or_else(|| "rstudio".to_string());
            Ok(NotebookConnection {
                url,
                tunnel,
                username: Some(username),
                password: Some(token.to_string()),
            })
        }
        NotebookKind::VsCode => {
            let regex = preset
                .scrape_url_regex
                .context("vscode preset must define a scrape regex")?;
            let re = regex::Regex::new(regex)
                .with_context(|| format!("invalid notebook url regex `{regex}`"))?;
            let url = re
                .find(log_text)
                .with_context(|| {
                    "notebook became ready but the connection URL was not found in the service log"
                })?
                .as_str()
                .trim_end_matches(')')
                .to_string();
            Ok(NotebookConnection {
                url,
                tunnel: None,
                username: None,
                password: None,
            })
        }
    }
}

/// Builds the SSH port-forward for a Jupyter server on a remote compute node.
///
/// Uses the same connection-multiplexing options as `reach`/`pull` (via
/// [`ssh_forward_command`]), so a login node that requires an OTP/2FA prompts
/// only once for the whole laptop session instead of charging a fresh prompt
/// for the notebook tunnel (see [`OTP_MULTIPLEX_NOTE`]).
#[must_use]
fn jupyter_tunnel(
    port: u16,
    compute_node: Option<&str>,
    login_node: Option<&str>,
) -> NotebookTunnel {
    let compute = compute_node.unwrap_or("<compute-node>");
    let login = login_node.unwrap_or("<login-node>");
    NotebookTunnel {
        command: ssh_forward_command(port, port, compute, login),
        compute_node_known: compute_node.is_some(),
    }
}

/// The prose form of a tunnel command, as reported in JSON `tunnel_hint`.
fn tunnel_hint_text(command: &str) -> String {
    format!(
        "On your laptop, forward the port:\n  {command}\n\
         then open the URL above in your browser.\n{OTP_MULTIPLEX_NOTE}"
    )
}

/// Follow-up commands shown beneath the notebook connection steps.
pub(crate) struct NotebookManageCommands<'a> {
    /// `hpc-compose status ...` for the tracked notebook job.
    pub status: &'a str,
    /// `hpc-compose cancel ...` that stops the notebook.
    pub stop: &'a str,
}

/// Human-readable connection instructions printed once the notebook is ready:
/// numbered steps (tunnel, then browser) when a tunnel is needed, otherwise just
/// the browser step, followed by the status and stop commands. Commands and
/// the URL stay unstyled so they copy verbatim.
#[must_use]
pub(crate) fn connection_lines(
    connection: &NotebookConnection,
    manage: &NotebookManageCommands<'_>,
    style: &StyleContext,
) -> Vec<String> {
    let mut steps = Vec::new();
    if let Some(tunnel) = &connection.tunnel {
        steps.push((
            "Open SSH tunnel (from your laptop):",
            tunnel.command.as_str(),
        ));
    }
    steps.push(("Open in browser:", connection.url.as_str()));

    let mut lines = vec![style.heading("Notebook ready")];
    let numbered = steps.len() > 1;
    for (index, (label, value)) in steps.into_iter().enumerate() {
        let (label, indent) = if numbered {
            (format!("{}. {label}", index + 1), "     ")
        } else {
            (label.to_string(), "    ")
        };
        lines.push(format!("  {}", style.heading(&label)));
        lines.push(format!("{indent}{value}"));
    }
    if connection.username.is_some() || connection.password.is_some() {
        lines.push(format!("  {}", style.heading("Credentials:")));
        if let Some(username) = connection.username.as_deref() {
            lines.push(format!("    {} {username}", style.muted("Username:")));
        }
        if let Some(password) = connection.password.as_deref() {
            lines.push(format!("    {} {password}", style.muted("Password:")));
        }
    }
    if let Some(tunnel) = &connection.tunnel {
        if !tunnel.compute_node_known {
            lines.push(format!(
                "  {}",
                style.muted(&format!(
                    "replace <compute-node> with the job's node from `{}`",
                    manage.status
                ))
            ));
        }
        lines.push(format!("  {}", style.muted(OTP_MULTIPLEX_NOTE)));
    }
    lines.push(String::new());
    lines.push(format!("  {} {}", style.muted("Status:"), manage.status));
    lines.push(format!("  {}   {}", style.muted("Stop:"), manage.stop));
    lines
}

/// The `status` and `cancel` follow-ups for a notebook, in that order. Both
/// carry `--job-id` so they target this notebook's job even after another
/// submission became the latest one. `context_args` is the ` -f FILE ...`
/// prefix shared by every follow-up command.
#[must_use]
pub(crate) fn notebook_followup_commands(context_args: &str, job_id: &str) -> [String; 2] {
    let target = format!(
        "{context_args} --job-id {}",
        crate::shell_quote::quote_if_needed_for_display(job_id)
    );
    [
        format!("hpc-compose status{target}"),
        format!("hpc-compose cancel{target}"),
    ]
}

/// Builds the machine-readable connection output. Pure; opens no connection.
#[must_use]
pub(crate) fn build_connection_output(
    connection: &NotebookConnection,
    compute_node: Option<&str>,
    login_host: Option<&str>,
    job_id: &str,
    file: &std::path::Path,
) -> NotebookConnectionOutput {
    NotebookConnectionOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        url: connection.url.clone(),
        username: connection.username.clone(),
        password: connection.password.clone(),
        tunnel_hint: connection.tunnel_hint(),
        compute_node: compute_node.map(str::to_string),
        login_host: login_host.map(str::to_string),
        job_id: job_id.to_string(),
        next_commands: notebook_followup_commands(&format!(" -f {}", file.display()), job_id)
            .to_vec(),
    }
}

/// Makes one log line safe to embed in an error message: keeps the newest
/// carriage-return segment that still shows visible text (the final state of a
/// redrawn progress line, even when a trailing erase such as Rich's
/// `\r\x1b[K` cleared it), with terminal escape sequences (CSI, OSC/DCS/APC
/// strings, and two-character escapes) and every other control character
/// except tab dropped, so a crashed server's log cannot restyle, retitle, or
/// clear the user's terminal.
#[must_use]
pub(crate) fn strip_terminal_controls(line: &str) -> String {
    line.rsplit('\r')
        .map(strip_segment_controls)
        .find(|segment| !segment.trim().is_empty())
        .unwrap_or_default()
}

/// Strips escape sequences and control characters (except tab) from one
/// carriage-return segment (see [`strip_terminal_controls`]).
fn strip_segment_controls(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\u{1b}' => match chars.next() {
                // CSI: parameter and intermediate bytes up to a final byte.
                Some('[') => {
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                // OSC, DCS, SOS, PM, APC: a string ended by BEL or ESC \.
                Some(']' | 'P' | 'X' | '^' | '_') => {
                    while let Some(next) = chars.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                // Any other escape is two characters long (ESC c, ESC 7, ...).
                _ => {}
            },
            '\t' => out.push(ch),
            ch if ch.is_control() => {}
            ch => out.push(ch),
        }
    }
    out
}

/// Generates an opaque 192-bit (48 hex char) random token for an interactive
/// notebook URL. Reads OS entropy from `/dev/urandom` on Unix, falling back to
/// SHA-256 over process/time entropy when unavailable.
#[must_use]
pub(crate) fn generate_token() -> String {
    #[cfg(unix)]
    {
        use std::io::Read;
        if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
            let mut raw = [0u8; 24];
            if file.read_exact(&mut raw).is_ok() {
                return hex::encode(raw);
            }
        }
    }
    let mut digest = Sha256::new();
    digest.update(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos().to_string())
            .unwrap_or_default()
            .as_bytes(),
    );
    digest.update(std::process::id().to_le_bytes());
    digest.update(b"hpc-compose-notebook");
    let bytes = digest.finalize();
    // 48 hex chars is plenty for an unguessable interactive token.
    hex::encode(&bytes[..24])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jupyter_command_includes_port_and_token() {
        let args = NotebookArgs {
            kind: NotebookKind::Jupyter,
            image: None,
            port: 8888,
            token: None,
            working_dir: None,
            volumes: vec![],
            tunnel_name: "demo".into(),
            extra_args: vec!["--NotebookApp.password='".to_string()],
        };
        let command = build_server_command(&args, "tok123");
        assert_eq!(command[..2], ["jupyter", "lab"][..]);
        let port_idx = command.iter().position(|c| c == "8888").expect("port");
        assert_eq!(command[port_idx - 1], "--port");
        let token_idx = command.iter().position(|c| c == "tok123").expect("token");
        assert_eq!(command[token_idx - 1], "--ServerApp.token");
        // Extra trailing args are appended verbatim.
        assert!(command.iter().any(|c| c.starts_with("--NotebookApp")));
    }

    #[test]
    fn vscode_command_uses_tunnel_subcommand() {
        let args = NotebookArgs {
            kind: NotebookKind::VsCode,
            image: Some("ghcr.io/example/code:1".into()),
            port: 0,
            token: None,
            working_dir: None,
            volumes: vec![],
            tunnel_name: "my-tunnel".into(),
            extra_args: vec![],
        };
        let command = build_server_command(&args, "");
        assert_eq!(
            command[..3],
            ["code", "tunnel", "--accept-server-license-terms"][..]
        );
        let name_idx = command.iter().position(|c| c == "my-tunnel").expect("name");
        assert_eq!(command[name_idx - 1], "--name");
    }

    #[test]
    fn resolve_image_requires_explicit_image_for_vscode() {
        let args = NotebookArgs {
            kind: NotebookKind::VsCode,
            image: None,
            port: 0,
            token: None,
            working_dir: None,
            volumes: vec![],
            tunnel_name: "t".into(),
            extra_args: vec![],
        };
        let preset = preset_for(NotebookKind::VsCode);
        let err = resolve_image(&args, &preset).expect_err("should require image");
        assert!(err.to_string().contains("requires --image"));
    }

    #[test]
    fn resolve_image_uses_preset_default_for_jupyter() {
        let args = NotebookArgs {
            kind: NotebookKind::Jupyter,
            image: None,
            port: 8888,
            token: None,
            working_dir: None,
            volumes: vec![],
            tunnel_name: "t".into(),
            extra_args: vec![],
        };
        let preset = preset_for(NotebookKind::Jupyter);
        let image = resolve_image(&args, &preset).expect("default image");
        assert!(image.starts_with("jupyter/scipy-notebook"));
    }

    #[test]
    fn jupyter_connection_constructs_localhost_url_with_tunnel_on_slurm() {
        let args = NotebookArgs {
            kind: NotebookKind::Jupyter,
            image: None,
            port: 8888,
            token: Some("abc".into()),
            working_dir: None,
            volumes: vec![],
            tunnel_name: "t".into(),
            extra_args: vec![],
        };
        let preset = preset_for(NotebookKind::Jupyter);
        let conn = build_connection(
            &args,
            &preset,
            "abc",
            "ignored",
            Some("gpu-node-07"),
            Some("login.hpc.example"),
            false,
        )
        .expect("conn");
        assert_eq!(conn.url, "http://127.0.0.1:8888/lab?token=abc");
        let tunnel = conn.tunnel.clone().expect("tunnel on slurm");
        assert!(tunnel.compute_node_known);
        assert!(tunnel.command.starts_with("ssh -N "));
        assert!(
            tunnel
                .command
                .ends_with("-L 8888:gpu-node-07:8888 login.hpc.example")
        );
        let hint = conn.tunnel_hint().expect("tunnel hint on slurm");
        // Carries the port-forward with the shared connection-multiplexing opts
        // (one OTP per session), like reach/pull -- not a bare `ssh -L`.
        assert!(hint.contains("-L 8888:gpu-node-07:8888 login.hpc.example"));
        assert!(hint.contains("ControlMaster=auto"));
        assert!(hint.contains("ControlPath=~/.ssh/cm-%r@%h:%p"));
        assert!(hint.contains("only prompts on the first connection"));
    }

    #[test]
    fn tunnel_hint_text_keeps_the_json_prose_bytes() {
        let conn = NotebookConnection {
            url: "http://127.0.0.1:8888/lab?token=abc".to_string(),
            tunnel: Some(jupyter_tunnel(8888, Some("gpu07"), Some("login01"))),
            username: None,
            password: None,
        };
        assert_eq!(
            conn.tunnel_hint().expect("hint"),
            format!(
                "On your laptop, forward the port:\n  ssh -N -o ControlMaster=auto -o ControlPath=~/.ssh/cm-%r@%h:%p -o ControlPersist=10m -L 8888:gpu07:8888 login01\nthen open the URL above in your browser.\n{OTP_MULTIPLEX_NOTE}"
            )
        );
    }

    #[test]
    fn connection_lines_number_tunnel_then_browser_steps() {
        let conn = NotebookConnection {
            url: "http://127.0.0.1:8888/lab?token=abc".to_string(),
            tunnel: Some(jupyter_tunnel(8888, Some("gpu07"), Some("login01"))),
            username: None,
            password: None,
        };
        let manage = NotebookManageCommands {
            status: "hpc-compose status -f 'nb.yaml'",
            stop: "hpc-compose cancel -f 'nb.yaml'",
        };
        let lines = connection_lines(&conn, &manage, &StyleContext::plain());
        assert_eq!(
            lines,
            vec![
                "Notebook ready".to_string(),
                "  1. Open SSH tunnel (from your laptop):".to_string(),
                "     ssh -N -o ControlMaster=auto -o ControlPath=~/.ssh/cm-%r@%h:%p -o ControlPersist=10m -L 8888:gpu07:8888 login01".to_string(),
                "  2. Open in browser:".to_string(),
                "     http://127.0.0.1:8888/lab?token=abc".to_string(),
                format!("  {OTP_MULTIPLEX_NOTE}"),
                String::new(),
                "  Status: hpc-compose status -f 'nb.yaml'".to_string(),
                "  Stop:   hpc-compose cancel -f 'nb.yaml'".to_string(),
            ]
        );
    }

    #[test]
    fn connection_lines_without_tunnel_show_only_the_browser_step() {
        let conn = NotebookConnection {
            url: "http://127.0.0.1:8888/lab?token=t".to_string(),
            tunnel: None,
            username: None,
            password: None,
        };
        let manage = NotebookManageCommands {
            status: "hpc-compose status",
            stop: "hpc-compose cancel",
        };
        let lines = connection_lines(&conn, &manage, &StyleContext::plain());
        assert_eq!(
            lines,
            vec![
                "Notebook ready".to_string(),
                "  Open in browser:".to_string(),
                "    http://127.0.0.1:8888/lab?token=t".to_string(),
                String::new(),
                "  Status: hpc-compose status".to_string(),
                "  Stop:   hpc-compose cancel".to_string(),
            ]
        );
    }

    #[test]
    fn connection_lines_flag_an_unknown_compute_node() {
        let conn = NotebookConnection {
            url: "http://127.0.0.1:8888/lab?token=t".to_string(),
            tunnel: Some(jupyter_tunnel(8888, None, Some("login01"))),
            username: None,
            password: None,
        };
        let manage = NotebookManageCommands {
            status: "hpc-compose status",
            stop: "hpc-compose cancel",
        };
        let lines = connection_lines(&conn, &manage, &StyleContext::plain());
        assert!(lines[2].contains("-L 8888:<compute-node>:8888 login01"));
        assert!(
            lines.contains(
                &"  replace <compute-node> with the job's node from `hpc-compose status`"
                    .to_string()
            ),
            "{lines:#?}"
        );
    }

    #[test]
    fn jupyter_connection_local_has_no_tunnel_hint() {
        let args = NotebookArgs {
            kind: NotebookKind::Jupyter,
            image: None,
            port: 8888,
            token: Some("t".into()),
            working_dir: None,
            volumes: vec![],
            tunnel_name: "t".into(),
            extra_args: vec![],
        };
        let preset = preset_for(NotebookKind::Jupyter);
        let conn = build_connection(&args, &preset, "t", "", None, None, true).expect("conn");
        assert!(conn.tunnel.is_none());
        assert!(conn.tunnel_hint().is_none());
    }

    #[test]
    fn vscode_connection_scrapes_url_and_needs_no_tunnel() {
        let args = NotebookKind::build_vscode_args();
        let preset = preset_for(NotebookKind::VsCode);
        let log = "info: To access this tunnel, open this link in your browser: https://vscode.dev/tunnel/hpc-node/my-tunnel\n";
        let conn = build_connection(&args, &preset, "", log, None, None, false).expect("conn");
        assert_eq!(conn.url, "https://vscode.dev/tunnel/hpc-node/my-tunnel");
        assert!(conn.tunnel.is_none());
    }

    #[test]
    fn vscode_connection_errors_when_url_missing() {
        let args = NotebookKind::build_vscode_args();
        let preset = preset_for(NotebookKind::VsCode);
        let err = build_connection(&args, &preset, "", "no url here", None, None, false)
            .expect_err("missing url");
        assert!(err.to_string().contains("connection URL was not found"));
    }

    impl NotebookKind {
        fn build_vscode_args() -> NotebookArgs {
            NotebookArgs {
                kind: NotebookKind::VsCode,
                image: Some("img".into()),
                port: 0,
                token: None,
                working_dir: None,
                volumes: vec![],
                tunnel_name: "my-tunnel".into(),
                extra_args: vec![],
            }
        }
    }

    #[test]
    fn build_connection_output_carries_fields_and_next_commands() {
        let conn = NotebookConnection {
            url: "http://127.0.0.1:8888/lab?token=abc".to_string(),
            tunnel: Some(jupyter_tunnel(8888, Some("gpu07"), Some("login01"))),
            username: None,
            password: None,
        };
        let out = build_connection_output(
            &conn,
            Some("gpu07"),
            Some("login01"),
            "4815162",
            std::path::Path::new("nb.yaml"),
        );
        assert_eq!(out.url, conn.url);
        assert_eq!(out.compute_node.as_deref(), Some("gpu07"));
        assert_eq!(out.login_host.as_deref(), Some("login01"));
        assert_eq!(out.job_id, "4815162");
        // Follow-ups target this notebook's job, never whatever is latest.
        assert_eq!(
            out.next_commands,
            vec![
                "hpc-compose status -f nb.yaml --job-id 4815162".to_string(),
                "hpc-compose cancel -f nb.yaml --job-id 4815162".to_string(),
            ]
        );
        // Round-trips through serde and includes the resolved login host.
        let json = serde_json::to_string(&out).expect("json");
        assert!(json.contains("\"login_host\":\"login01\""));
    }

    #[test]
    fn notebook_connection_output_preserves_exact_pretty_json_bytes() {
        let full = NotebookConnectionOutput {
            schema_version: 1,
            url: "http://127.0.0.1:8888/lab?token=abc".to_string(),
            username: None,
            password: None,
            tunnel_hint: Some("ssh -L 8888:gpu07:8888 login01".to_string()),
            compute_node: Some("gpu07".to_string()),
            login_host: Some("login01".to_string()),
            job_id: "4815162".to_string(),
            next_commands: vec![
                "hpc-compose status -f nb.yaml".to_string(),
                "hpc-compose cancel -f nb.yaml".to_string(),
            ],
        };
        let actual = crate::output::to_pretty_json(&full).expect("serialize notebook fixture");
        let expected = r#"{
  "schema_version": 1,
  "url": "http://127.0.0.1:8888/lab?token=abc",
  "tunnel_hint": "ssh -L 8888:gpu07:8888 login01",
  "compute_node": "gpu07",
  "login_host": "login01",
  "job_id": "4815162",
  "next_commands": [
    "hpc-compose status -f nb.yaml",
    "hpc-compose cancel -f nb.yaml"
  ]
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));

        let omitted = NotebookConnectionOutput {
            schema_version: 1,
            url: "https://vscode.dev/tunnel/demo".to_string(),
            username: None,
            password: None,
            tunnel_hint: None,
            compute_node: None,
            login_host: None,
            job_id: "local-1".to_string(),
            next_commands: Vec::new(),
        };
        let actual =
            crate::output::to_pretty_json(&omitted).expect("serialize omitted notebook fixture");
        let expected = r#"{
  "schema_version": 1,
  "url": "https://vscode.dev/tunnel/demo",
  "job_id": "local-1",
  "next_commands": []
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));
    }

    #[test]
    fn notebook_followup_commands_pin_the_job_id_after_the_context_args() {
        assert_eq!(
            notebook_followup_commands(" -f 'nb.yaml' --profile 'gpu'", "4815162"),
            [
                "hpc-compose status -f 'nb.yaml' --profile 'gpu' --job-id 4815162".to_string(),
                "hpc-compose cancel -f 'nb.yaml' --profile 'gpu' --job-id 4815162".to_string(),
            ]
        );
        // Ids that need quoting stay one shell word.
        let [status, _] = notebook_followup_commands("", "local job");
        assert_eq!(status, "hpc-compose status --job-id 'local job'");
    }

    #[test]
    fn strip_terminal_controls_removes_escapes_and_control_characters() {
        let cases = [
            ("plain text\twith tab", "plain text\twith tab"),
            ("\x1b[31mred\x1b[0m done", "red done"),
            ("\x1b[2J\x1b[Hcleared", "cleared"),
            ("\x1b]0;evil title\x07after", "after"),
            ("\x1b]8;;https://x.example\x1b\\link\x1b]8;;\x1b\\", "link"),
            ("\x1bPq#0;2;0;0;0\x1b\\sixel", "sixel"),
            ("\x1bcreset", "reset"),
            ("bell\x07 and\x08 backspace\x7f", "bell and backspace"),
            ("c1\u{9b}31m csi", "c131m csi"),
            (" 10%\r 50%\r100%", "100%"),
            ("done\r", "done"),
            // A trailing erase (Rich, tqdm) clears the line it follows; the
            // cleared text is still the last visible state.
            ("Downloading 90%\r\x1b[K", "Downloading 90%"),
            ("bar 10%\rbar 99%\r      \r", "bar 99%"),
            ("\r\x1b[K", ""),
            ("trailing escape\x1b", "trailing escape"),
            ("unicode ✓ stays", "unicode ✓ stays"),
        ];
        for (raw, expected) in cases {
            assert_eq!(strip_terminal_controls(raw), expected, "{raw:?}");
        }
    }

    #[test]
    fn generate_token_is_hex_and_changes() {
        let a = generate_token();
        let b = generate_token();
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(a.len(), 48);
        // Practically always different; guard against a constant fallback.
        assert_ne!(a, b);
    }

    #[test]
    fn readiness_spec_carries_preset_pattern() {
        let preset = preset_for(NotebookKind::Jupyter);
        let readiness = readiness_spec(&preset);
        match readiness {
            ReadinessSpec::Log { pattern, .. } => assert_eq!(pattern, preset.readiness_log_pattern),
            _ => panic!("expected log readiness"),
        }
    }

    #[test]
    fn build_service_spec_wires_image_command_and_readiness() {
        let args = NotebookArgs {
            kind: NotebookKind::Jupyter,
            image: None,
            port: 8888,
            token: Some("t".into()),
            working_dir: Some("/workspace".into()),
            volumes: vec!["./project:/workspace".into()],
            tunnel_name: "t".into(),
            extra_args: vec![],
        };
        let preset = preset_for(NotebookKind::Jupyter);
        let image = resolve_image(&args, &preset).unwrap();
        let command = build_server_command(&args, "t");
        let readiness = readiness_spec(&preset);
        let spec = build_notebook_service_spec(&args, &image, command.clone(), readiness);
        assert_eq!(spec.image.as_deref(), Some("jupyter/scipy-notebook:latest"));
        assert_eq!(spec.command, Some(CommandSpec::Vec(command)));
        assert_eq!(spec.working_dir.as_deref(), Some("/workspace"));
        assert_eq!(spec.volumes, vec!["./project:/workspace".to_string()]);
        assert!(spec.readiness.is_some());
        assert_eq!(
            spec.environment,
            EnvironmentSpec::Map(
                [("JUPYTER_PORT".to_string(), "8888".to_string())]
                    .into_iter()
                    .collect()
            )
        );
    }

    #[test]
    fn marimo_preset_builds_headless_token_command_url_and_host_backend_image() {
        assert_eq!(NotebookKind::Marimo.as_str(), "marimo");
        assert_eq!(NotebookKind::Marimo.default_port(), 2718);
        let args = NotebookArgs {
            kind: NotebookKind::Marimo,
            image: None,
            port: 2718,
            token: Some("marimo-secret".into()),
            working_dir: Some("/work".into()),
            volumes: vec![],
            tunnel_name: "t".into(),
            extra_args: vec!["--watch".to_string()],
        };
        let preset = preset_for(NotebookKind::Marimo);
        assert!(preset.needs_tunnel);
        assert!(preset.scrape_url_regex.is_none());

        // Container backends require an explicit --image; host backend allows None.
        let err = resolve_image(&args, &preset).expect_err("marimo container requires --image");
        assert!(err.to_string().contains("requires --image"), "{err}");
        assert!(err.to_string().contains("--backend host"), "{err}");
        assert_eq!(
            resolve_image_for_backend(&args, &preset, RuntimeBackend::Host).expect("host image"),
            None
        );

        let command = build_server_command(&args, "marimo-secret");
        assert_eq!(
            command,
            vec![
                "marimo",
                "edit",
                "--headless",
                "--host",
                "0.0.0.0",
                "--port",
                "2718",
                "--token-password",
                "marimo-secret",
                "--watch",
            ]
        );
        match readiness_spec_for_args(&args, &preset) {
            ReadinessSpec::Log { pattern, .. } => {
                let re = regex::Regex::new(&pattern).expect("valid marimo regex");
                assert!(re.is_match("URL: http://0.0.0.0:2718/?access_token=abc"));
            }
            other => panic!("expected log readiness for marimo, got {other:?}"),
        }

        let conn = build_connection(
            &args,
            &preset,
            "marimo-secret",
            "",
            Some("gpu-01"),
            Some("login.cluster"),
            false,
        )
        .expect("marimo conn");
        assert_eq!(
            conn.url,
            "http://127.0.0.1:2718/?access_token=marimo-secret"
        );
        let tunnel = conn.tunnel.expect("marimo needs tunnel on slurm");
        assert!(
            tunnel
                .command
                .ends_with("-L 2718:gpu-01:2718 login.cluster")
        );

        let local_conn =
            build_connection(&args, &preset, "marimo-secret", "", None, None, true).expect("local");
        assert!(local_conn.tunnel.is_none());
    }

    #[test]
    fn rstudio_preset_uses_rocker_image_auth_enabled_tcp_readiness_and_password_env() {
        assert_eq!(NotebookKind::RStudio.as_str(), "rstudio");
        assert_eq!(NotebookKind::RStudio.default_port(), 8787);
        assert_eq!(
            serde_json::to_string(&NotebookKind::RStudio).expect("serde"),
            "\"rstudio\""
        );
        let args = NotebookArgs {
            kind: NotebookKind::RStudio,
            image: None,
            port: 9797,
            token: Some("r-pass-123".into()),
            working_dir: Some("/work".into()),
            volumes: vec![],
            tunnel_name: "t".into(),
            extra_args: vec![],
        };
        let preset = preset_for(NotebookKind::RStudio);
        assert!(preset.needs_tunnel);
        assert_eq!(
            resolve_image(&args, &preset).expect("rocker default"),
            "rocker/rstudio:latest"
        );
        assert_eq!(
            resolve_image_for_backend(&args, &preset, RuntimeBackend::Host).expect("host image"),
            None
        );

        let command = build_server_command(&args, "r-pass-123");
        assert_eq!(command[0], "sh");
        assert_eq!(command[1], "-c");
        assert_eq!(command[3], "hpc-compose-rstudio");
        assert_eq!(command[4], "9797");
        let script = &command[2];
        assert!(script.contains("exec rserver"), "{script}");
        assert!(script.contains("--www-address=0.0.0.0"), "{script}");
        assert!(script.contains("--www-port \"$port\""), "{script}");
        assert!(script.contains("--auth-none=0"), "{script}");
        assert!(
            script.contains("--auth-pam-helper-path=\"$auth_dir/pam-helper\""),
            "{script}"
        );
        assert!(script.contains("--server-daemonize=0"), "{script}");
        assert!(
            !script.contains("auth-none=1"),
            "rstudio must never disable auth on 0.0.0.0"
        );
        assert!(
            !script.contains("r-pass-123") && !command.iter().any(|arg| arg.contains("r-pass-123")),
            "rstudio password must come from $PASSWORD env, not command argv"
        );

        let fallback_re = regex::Regex::new(preset.readiness_log_pattern).expect("valid regex");
        assert!(
            !fallback_re.is_match("sh: 1: rserver: command not found"),
            "readiness fallback pattern must not match missing rserver diagnostics"
        );

        match readiness_spec_for_args(&args, &preset) {
            ReadinessSpec::Tcp { port, host, .. } => {
                assert_eq!(port, 9797);
                assert_eq!(host.as_deref(), Some("127.0.0.1"));
            }
            other => panic!("expected TCP readiness for rstudio, got {other:?}"),
        }
        match readiness_spec(&preset) {
            ReadinessSpec::Tcp { port, host, .. } => {
                assert_eq!(port, 8787);
                assert_eq!(host.as_deref(), Some("127.0.0.1"));
            }
            other => panic!("expected default TCP readiness for rstudio, got {other:?}"),
        }

        let spec = build_notebook_service_spec_with_token(
            &args,
            Some("rocker/rstudio:latest"),
            command,
            readiness_spec_for_args(&args, &preset),
            Some("r-pass-123"),
        );
        assert_eq!(spec.image.as_deref(), Some("rocker/rstudio:latest"));
        assert_eq!(
            spec.environment,
            EnvironmentSpec::Map(
                [
                    ("PASSWORD".to_string(), "r-pass-123".to_string()),
                    ("RSTUDIO_PORT".to_string(), "9797".to_string()),
                ]
                .into_iter()
                .collect()
            )
        );

        let conn = build_connection(
            &args,
            &preset,
            "r-pass-123",
            "",
            Some("cpu-12"),
            Some("login.hpc"),
            false,
        )
        .expect("rstudio conn");
        assert_eq!(conn.url, "http://127.0.0.1:9797/");
        assert!(
            conn.username.as_deref().is_some_and(|u| !u.is_empty()),
            "rstudio connection must expose login username"
        );
        assert_eq!(conn.password.as_deref(), Some("r-pass-123"));
        let tunnel = conn.tunnel.as_ref().expect("rstudio tunnel");
        assert!(tunnel.command.ends_with("-L 9797:cpu-12:9797 login.hpc"));

        let lines = connection_lines(
            &conn,
            &NotebookManageCommands {
                status: "hpc-compose status",
                stop: "hpc-compose cancel",
            },
            &StyleContext::plain(),
        );
        assert!(
            lines.iter().any(|l| l.contains("Username:")),
            "connection_lines must show RStudio username: {lines:#?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("Password: r-pass-123")),
            "connection_lines must show RStudio password: {lines:#?}"
        );

        let out = build_connection_output(
            &conn,
            Some("cpu-12"),
            Some("login.hpc"),
            "777",
            std::path::Path::new("nb.yaml"),
        );
        assert_eq!(out.username, conn.username);
        assert_eq!(out.password.as_deref(), Some("r-pass-123"));
        let json = serde_json::to_string(&out).expect("json");
        assert!(json.contains("\"username\":"), "{json}");
        assert!(json.contains("\"password\":\"r-pass-123\""), "{json}");
    }

    #[cfg(unix)]
    #[test]
    fn rstudio_pam_helper_script_validates_syntax_and_enforces_password() {
        use std::io::Write;
        use std::process::{Command, Stdio};

        let syntax = Command::new("sh")
            .args(["-n", "-c", RSTUDIO_LAUNCH_SCRIPT])
            .status()
            .expect("sh -n");
        assert!(syntax.success(), "RSTUDIO_LAUNCH_SCRIPT must be valid sh");

        let tmp = tempfile::tempdir().expect("tmpdir");
        let fake_bin = tmp.path().join("bin");
        std::fs::create_dir_all(&fake_bin).expect("fake bin");
        let helper_record = tmp.path().join("helper_path.txt");
        let args_record = tmp.path().join("rserver_args.txt");
        let fake_rserver = fake_bin.join("rserver");
        std::fs::write(
            &fake_rserver,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nfor arg in \"$@\"; do\n  case \"$arg\" in\n    --auth-pam-helper-path=*) printf '%s' \"${{arg#*=}}\" > '{}' ;;\n  esac\ndone\n",
                args_record.display(),
                helper_record.display(),
            ),
        )
        .expect("write fake rserver");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake_rserver, PermissionsExt::from_mode(0o755))
                .expect("chmod");
        }
        let path_env = format!(
            "{}:{}",
            fake_bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let status = Command::new("sh")
            .args([
                "-c",
                RSTUDIO_LAUNCH_SCRIPT,
                "hpc-compose-rstudio",
                "9797",
                "--extra-flag=1",
            ])
            .env("PATH", &path_env)
            .env("TMPDIR", tmp.path())
            .env("PASSWORD", "s3cr3t-pass")
            .env("RSTUDIO_USER", "alice")
            .status()
            .expect("run launcher");
        assert!(status.success(), "launcher exited with {status}");
        let args_text = std::fs::read_to_string(&args_record).expect("read args");
        assert!(args_text.contains("--extra-flag=1"), "{args_text}");
        let helper_path = std::fs::read_to_string(&helper_record).expect("helper path");

        let run_helper = |user: &str, pass: &str| {
            let mut child = Command::new(&helper_path)
                .arg(user)
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .stdin(Stdio::piped())
                .spawn()
                .expect("spawn helper");
            writeln!(child.stdin.as_mut().expect("stdin"), "{pass}").expect("write stdin");
            child.wait().expect("wait helper").success()
        };
        assert!(
            run_helper("alice", "s3cr3t-pass"),
            "matching credentials must succeed even with scrubbed environment"
        );
        assert!(
            !run_helper("alice", "wrong-pass"),
            "wrong password must be rejected"
        );
        assert!(
            !run_helper("bob", "s3cr3t-pass"),
            "wrong username must be rejected"
        );
    }
}
