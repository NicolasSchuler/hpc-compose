//! Policy-compiled read-only surface for `hpc-compose-mcp`.
//!
//! Mechanically enforces:
//! - Only the 8 bounded read-only MCP tools exist (zero actuator/mutator surface).
//! - `MAPPED_CLI_PATHS` and `COMPILED_OUT_FLAGS` are compiled at build time from
//!   `agent-command-policy.toml` / `docs/src/agent-command-policy.json`, rejecting
//!   every flag that escalates above `automatic-read-only` or adds mutation,
//!   polling, sensitive-output, or non-`--remote` network effects (including
//!   `--open`, `--receipt-svg`, `--badge`, `--html`, `--svg`, `--verbose`,
//!   `--debug`, `--all-profiles`), plus defense-in-depth flags and short-flag
//!   clusters containing `v` or `y`.
//! - Any `--remote=<host>` call injects fail-closed `--mux-only` + `ProxyCommand=false`.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use anyhow::{Result, bail};
use regex::Regex;
use serde_json::Value as JsonValue;

include!(concat!(env!("OUT_DIR"), "/compiled_policy.rs"));

pub(crate) const AGENT_POLICY_JSON: &str =
    include_str!("../../../docs/src/agent-command-policy.json");

const FAIL_CLOSED_MUX_SSH_OPTS: &str =
    "-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=false -o ConnectTimeout=5";

pub(crate) const ALLOWED_TOOLS: &[&str] = &[
    "fleet",
    "status",
    "stats",
    "compare",
    "drift",
    "events",
    "log_window",
    "extract",
];

pub(crate) const DEFAULT_FLEET_LIMIT: usize = 20;
pub(crate) const MAX_FLEET_JOBS: usize = 50;
pub(crate) const MAX_COMPARE_JOBS: usize = 4;
pub(crate) const MAX_EVENTS: usize = 200;
pub(crate) const MAX_LOG_WINDOW_LINES: usize = 200;
pub(crate) const MAX_LOG_WINDOW_BYTES: usize = 16 * 1024;
pub(crate) const MAX_LOG_WINDOW_CALLS_PER_JOB: usize = 3;
pub(crate) const MAX_EXTRACT_SCAN_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_EXTRACT_SERIES_POINTS: usize = 2_000;
pub(crate) const MAX_STDIO_LINE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_SESSION_RECEIPTS: usize = 256;

/// Slurm job and array IDs, or a locally generated timestamp and process ID.
pub(crate) const JOB_ID_PATTERN: &str = r"^([0-9]+(_[0-9]+)?|local-[0-9]+-[0-9]+)$";
/// Safe service and identifier pattern shared by runtime validation and MCP input schemas.
pub(crate) const IDENT_PATTERN: &str = r"^[A-Za-z0-9][A-Za-z0-9._-]*$";
/// Unix-timestamp `<start>..<end>` analysis window pattern shared with MCP input schemas.
pub(crate) const WINDOW_PATTERN: &str = r"^[0-9]+\.\.[0-9]+$";

static JOB_ID_RE: OnceLock<Regex> = OnceLock::new();
static IDENT_RE: OnceLock<Regex> = OnceLock::new();
static WINDOW_RE: OnceLock<Regex> = OnceLock::new();

pub(crate) fn validate_job_id(id: &str) -> Result<&str> {
    let re = JOB_ID_RE
        .get_or_init(|| Regex::new(JOB_ID_PATTERN).expect("JOB_ID_PATTERN is a valid regex"));
    if re.is_match(id) {
        Ok(id)
    } else {
        bail!("invalid job_id '{id}'")
    }
}

pub(crate) fn validate_ident<'a>(kind: &str, v: &'a str) -> Result<&'a str> {
    let re =
        IDENT_RE.get_or_init(|| Regex::new(IDENT_PATTERN).expect("IDENT_PATTERN is a valid regex"));
    if re.is_match(v) {
        Ok(v)
    } else {
        bail!("invalid {kind} '{v}'")
    }
}

/// Validates an SSH `--remote=<host>` destination: rejects empty values,
/// leading `-`, whitespace/control characters, path separators, and shell
/// metacharacters while permitting standard `host`, `user@host`, and
/// bracketed `[ipv6]` / `user@[ipv6]` forms.
pub(crate) fn validate_remote_host(remote: &str) -> Result<&str> {
    if remote.is_empty() {
        bail!("invalid remote host: must not be empty");
    }
    if remote.starts_with('-') {
        bail!("invalid remote host '{remote}': must not begin with '-'");
    }
    if remote
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        bail!("invalid remote host '{remote}': whitespace and control characters are not allowed");
    }
    if remote.contains(['/', '\\']) {
        bail!("invalid remote host '{remote}': path separators are not allowed");
    }

    let (user, host) = match remote.split_once('@') {
        Some((u, h)) => {
            if u.is_empty() || h.is_empty() || h.contains('@') {
                bail!(
                    "invalid remote host '{remote}': user@host must contain exactly one non-empty '@' pair"
                );
            }
            (Some(u), h)
        }
        None => (None, remote),
    };

    if let Some(u) = user {
        let mut bytes = u.bytes();
        let first = bytes.next().unwrap_or_default();
        if !(first.is_ascii_alphanumeric() || first == b'_')
            || !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            bail!("invalid remote host '{remote}': invalid user component '{u}'");
        }
    }

    if let Some(inner) = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        if inner.is_empty() || !inner.contains(':') || inner.contains(['[', ']']) {
            bail!(
                "invalid remote host '{remote}': brackets are reserved for a non-empty IPv6 literal"
            );
        }
        let (addr, zone) = match inner.split_once('%') {
            Some((a, z)) => {
                if a.is_empty() || z.is_empty() || z.contains('%') {
                    bail!("invalid remote host '{remote}': malformed IPv6 zone identifier");
                }
                (a, Some(z))
            }
            None => (inner, None),
        };
        if !addr
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || matches!(b, b':' | b'.'))
        {
            bail!("invalid remote host '{remote}': invalid IPv6 literal");
        }
        if let Some(z) = zone {
            let mut bytes = z.bytes();
            let first = bytes.next().unwrap_or_default();
            if !first.is_ascii_alphanumeric()
                || !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            {
                bail!("invalid remote host '{remote}': invalid IPv6 zone '{z}'");
            }
        }
    } else {
        if host.contains(['[', ']', ':']) {
            bail!(
                "invalid remote host '{remote}': ports are not accepted and IPv6 literals must be bracketed"
            );
        }
        let mut bytes = host.bytes();
        let first = bytes.next().unwrap_or_default();
        if !first.is_ascii_alphanumeric()
            || !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            bail!("invalid remote host '{remote}': invalid hostname component '{host}'");
        }
    }

    Ok(remote)
}

/// Prepends `FAIL_CLOSED_MUX_SSH_OPTS` ahead of any existing
/// `HPC_COMPOSE_REMOTE_SSH_OPTS` so OpenSSH's first-value-wins precedence
/// enforces fail-closed mux-only options while preserving caller `-p`/`-i` flags.
#[must_use]
pub(crate) fn merged_fail_closed_ssh_opts(existing: Option<&str>) -> String {
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(extra) => format!("{FAIL_CLOSED_MUX_SSH_OPTS} {extra}"),
        None => FAIL_CLOSED_MUX_SSH_OPTS.to_string(),
    }
}

pub(crate) fn validate_window(window: &str) -> Result<&str> {
    let re = WINDOW_RE
        .get_or_init(|| Regex::new(WINDOW_PATTERN).expect("WINDOW_PATTERN is a valid regex"));
    if !re.is_match(window) {
        bail!("invalid stats window '{window}' (expected <start_unix>..<end_unix>)");
    }
    let Some((start_str, end_str)) = window.split_once("..") else {
        bail!("invalid stats window '{window}' (expected <start_unix>..<end_unix>)");
    };
    let start: u64 = start_str.parse().map_err(|_| {
        anyhow::anyhow!("invalid stats window '{window}': start timestamp out of range")
    })?;
    let end: u64 = end_str.parse().map_err(|_| {
        anyhow::anyhow!("invalid stats window '{window}': end timestamp out of range")
    })?;
    if start >= end {
        bail!(
            "invalid stats window '{window}': start ({start}) must be strictly less than end ({end})"
        );
    }
    Ok(window)
}

/// Asserts that an assembled argv list is non-empty, uses only the exact
/// automatic-read-only subcommand allowlist, and contains zero compiled-out
/// flags or short-flag clusters containing `v` or `y`.
pub(crate) fn verify_compiled_argv(argv: &[String]) -> Result<()> {
    if argv.is_empty() {
        bail!("policy violation: empty argv is forbidden in hpc-compose-mcp");
    }

    let first = argv[0].as_str();
    let second = argv.get(1).map(String::as_str);
    let allowed_subcommand = MAPPED_CLI_PATHS.iter().any(|path| {
        let mut parts = path.split_whitespace();
        match (parts.next(), parts.next(), parts.next()) {
            (Some(p1), None, None) => first == p1,
            (Some(p1), Some(p2), None) => first == p1 && second == Some(p2),
            _ => false,
        }
    });
    if !allowed_subcommand {
        let is_group_prefix = MAPPED_CLI_PATHS
            .iter()
            .any(|path| path.split_once(' ').is_some_and(|(head, _)| head == first));
        let label = match second {
            Some(s) if is_group_prefix => format!("{first} {s}"),
            _ => first.to_string(),
        };
        bail!("policy violation: subcommand '{label}' is not in automatic-read-only allowlist");
    }

    for arg in argv {
        let base = arg.split('=').next().unwrap_or(arg.as_str());
        if COMPILED_OUT_FLAGS.contains(&base) {
            bail!("policy violation: compiled-out flag '{base}' is forbidden in hpc-compose-mcp");
        }
        if arg.starts_with('-')
            && !arg.starts_with("--")
            && arg.len() > 1
            && arg[1..].chars().any(|c| matches!(c, 'v' | 'y'))
        {
            bail!(
                "policy violation: short-flag cluster '{arg}' contains compiled-out verbose/yes flag"
            );
        }
    }

    Ok(())
}

/// Maps an MCP tool name to the `hpc-compose` CLI command path it wraps (or
/// `None` for local bounded file-read tools `log_window` and `extract`).
#[must_use]
fn mapped_cli_path_for_tool(tool: &str) -> Option<&'static str> {
    TOOL_CLI_MAPPINGS
        .iter()
        .find_map(|&(name, cli_path)| (name == tool).then_some(cli_path))
}

/// Dynamically counts how many tools in `tools` expose a non-`automatic-read-only`
/// actuator surface according to `policy_json` (`docs/src/agent-command-policy.json`).
pub(crate) fn count_actuator_tools(tools: &[&str], policy_json: &str) -> Result<usize> {
    let doc: JsonValue = serde_json::from_str(policy_json)?;
    let commands = doc["commands"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing commands array in policy JSON"))?;
    let tiers: BTreeMap<&str, &str> = commands
        .iter()
        .filter_map(|c| {
            let path = c["path"].as_str()?;
            let tier = c["authorization_tier"].as_str()?;
            Some((path, tier))
        })
        .collect();

    let mut exposed = 0usize;
    for &tool in tools {
        if let Some(cli_path) = mapped_cli_path_for_tool(tool) {
            if tiers.get(cli_path).copied() != Some("automatic-read-only") {
                exposed += 1;
            }
        } else if matches!(tool, "log_window" | "extract") {
            // Local bounded read-only file tools; verify no mutating CLI path shares the name.
            if tiers
                .get(tool)
                .is_some_and(|tier| *tier != "automatic-read-only")
            {
                exposed += 1;
            }
        } else if tiers.get(tool).copied() != Some("automatic-read-only") {
            // Any unmapped tool name is checked directly against policy and fails closed if absent
            // or non-read-only.
            exposed += 1;
        }
    }
    Ok(exposed)
}

fn is_read_only_base_effect(effect: &str) -> bool {
    matches!(effect, "local-read" | "scheduler-read")
}

fn verify_override_compiled_out(
    context: &str,
    flags: &[&str],
    tier: Option<&str>,
    add_effects: &[&str],
) -> Result<()> {
    let tier_escalates = tier.is_some_and(|t| t != "automatic-read-only");
    let adds_non_network_disallowed = add_effects
        .iter()
        .any(|effect| !is_read_only_base_effect(effect) && *effect != "network-or-ssh");
    let adds_network = add_effects.contains(&"network-or-ssh");

    if !tier_escalates && !adds_non_network_disallowed && !adds_network {
        return Ok(());
    }

    if flags == ["--remote"] {
        if tier_escalates || adds_non_network_disallowed {
            bail!(
                "policy violation: '{context} --remote' escalated tier ({tier:?}) or added forbidden effects ({add_effects:?})"
            );
        }
        return Ok(());
    }

    for &flag in flags {
        if flags.len() > 1 && flag == "--remote" {
            continue;
        }
        if !COMPILED_OUT_FLAGS.contains(&flag) {
            bail!(
                "policy violation: non-read-only override flag '{flag}' on '{context}' is missing from COMPILED_OUT_FLAGS"
            );
        }
    }
    Ok(())
}

/// Runtime double-check of `docs/src/agent-command-policy.json` matching `build.rs`.
pub fn verify_embedded_policy_tiers() -> Result<()> {
    let doc: JsonValue = serde_json::from_str(AGENT_POLICY_JSON)?;
    let commands = doc["commands"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing commands array in policy JSON"))?;

    if let Some(global_overrides) = doc["global_overrides"].as_array() {
        for override_entry in global_overrides {
            let flag = override_entry["flag"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("global_overrides entry missing 'flag'"))?;
            let tier = override_entry
                .get("authorization_tier")
                .and_then(JsonValue::as_str);
            let add_effects: Vec<&str> = override_entry["add_effects"]
                .as_array()
                .map(|items| items.iter().filter_map(JsonValue::as_str).collect())
                .unwrap_or_default();
            verify_override_compiled_out("global", &[flag], tier, &add_effects)?;
        }
    }

    for &path in MAPPED_CLI_PATHS {
        let entry = commands
            .iter()
            .find(|c| c["path"].as_str() == Some(path))
            .ok_or_else(|| anyhow::anyhow!("missing command '{path}' in policy"))?;
        let tier = entry["authorization_tier"].as_str().unwrap_or("");
        if tier != "automatic-read-only" {
            bail!("command '{path}' tier is '{tier}', not 'automatic-read-only'");
        }
        let effects = entry["effects"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("command '{path}' missing effects array"))?;
        for effect in effects {
            let eff = effect.as_str().unwrap_or("");
            if !is_read_only_base_effect(eff) {
                bail!("command '{path}' has non-read-only base effect '{eff}'");
            }
        }
        if let Some(overrides) = entry.get("overrides").and_then(JsonValue::as_array) {
            for override_entry in overrides {
                let flags: Vec<&str> = override_entry["flags"]
                    .as_array()
                    .map(|items| items.iter().filter_map(JsonValue::as_str).collect())
                    .unwrap_or_default();
                let override_tier = override_entry
                    .get("authorization_tier")
                    .and_then(JsonValue::as_str);
                let add_effects: Vec<&str> = override_entry["add_effects"]
                    .as_array()
                    .map(|items| items.iter().filter_map(JsonValue::as_str).collect())
                    .unwrap_or_default();
                verify_override_compiled_out(path, &flags, override_tier, &add_effects)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "policy_tests.rs"]
mod tests;
