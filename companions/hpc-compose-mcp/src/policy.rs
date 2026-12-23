//! Policy-compiled read-only surface for `hpc-compose-mcp`.
//!
//! Mechanically enforces:
//! - Only the 8 bounded read-only MCP tools exist (zero actuator/mutator surface).
//! - Sensitive/write/verbose flags (`--show-values`, `--show-script`, `--verbose`,
//!   `--debug`, `--html`, `--svg`, `--include-annotations`, `--yes`, `--submit`,
//!   `--out`) and short-flag clusters containing `v` or `y` are compiled out.
//! - Any `--remote=<host>` call injects fail-closed `--mux-only` + `ProxyCommand=false`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use anyhow::{Result, bail};
use regex::Regex;
use serde_json::Value as JsonValue;

pub const AGENT_POLICY_JSON: &str = include_str!("../../../docs/src/agent-command-policy.json");

pub const FAIL_CLOSED_MUX_SSH_OPTS: &str =
    "-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=false -o ConnectTimeout=5";

pub const ALLOWED_TOOLS: &[&str] = &[
    "fleet",
    "status",
    "stats",
    "compare",
    "drift",
    "events",
    "log_window",
    "extract",
];

pub const COMPILED_OUT_FLAGS: &[&str] = &[
    "--show-values",
    "--show-script",
    "--verbose",
    "-v",
    "--debug",
    "--html",
    "--svg",
    "--include-annotations",
    "--yes",
    "-y",
    "--submit",
    "--out",
    "--output",
    "--script-out",
    "--run",
    "--fix",
    "--all-profiles",
    "--for-spec-diff",
];

pub const MAX_FLEET_JOBS: usize = 50;
pub const MAX_COMPARE_JOBS: usize = 4;
pub const MAX_EVENTS: usize = 200;
pub const MAX_LOG_WINDOW_LINES: usize = 200;
pub const MAX_LOG_WINDOW_BYTES: usize = 16 * 1024;
pub const MAX_LOG_WINDOW_CALLS_PER_JOB: usize = 3;
pub const MAX_EXTRACT_SCAN_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_EXTRACT_SERIES_POINTS: usize = 2_000;
pub const MAX_STDIO_LINE_BYTES: usize = 1024 * 1024;
pub const MAX_SESSION_RECEIPTS: usize = 256;

/// Slurm job and array IDs, or a locally generated timestamp and process ID.
pub const JOB_ID_PATTERN: &str = r"^([0-9]+(_[0-9]+)?|local-[0-9]+-[0-9]+)$";

static JOB_ID_RE: OnceLock<Regex> = OnceLock::new();
static IDENT_RE: OnceLock<Regex> = OnceLock::new();
static WINDOW_RE: OnceLock<Regex> = OnceLock::new();

pub fn validate_job_id(id: &str) -> Result<&str> {
    let re = JOB_ID_RE.get_or_init(|| Regex::new(JOB_ID_PATTERN).unwrap());
    if re.is_match(id) {
        Ok(id)
    } else {
        bail!("invalid job_id '{id}'")
    }
}

pub fn validate_ident<'a>(kind: &str, v: &'a str) -> Result<&'a str> {
    let re = IDENT_RE.get_or_init(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._-]*$").unwrap());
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
pub fn validate_remote_host(remote: &str) -> Result<&str> {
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
pub fn merged_fail_closed_ssh_opts(existing: Option<&str>) -> String {
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(extra) => format!("{FAIL_CLOSED_MUX_SSH_OPTS} {extra}"),
        None => FAIL_CLOSED_MUX_SSH_OPTS.to_string(),
    }
}

pub fn validate_window(window: &str) -> Result<&str> {
    let re = WINDOW_RE.get_or_init(|| Regex::new(r"^[0-9]+\.\.[0-9]+$").unwrap());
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
pub fn verify_compiled_argv(argv: &[String]) -> Result<()> {
    if argv.is_empty() {
        bail!("policy violation: empty argv is forbidden in hpc-compose-mcp");
    }

    let first = argv[0].as_str();
    let second = argv.get(1).map(String::as_str);
    let allowed_subcommand = matches!(
        (first, second),
        ("status" | "stats" | "diff" | "events", _)
            | ("jobs", Some("list"))
            | ("doctor", Some("phases"))
    );
    if !allowed_subcommand {
        let label = match second {
            Some(s) if matches!(first, "jobs" | "doctor") => format!("{first} {s}"),
            _ => first.to_string(),
        };
        bail!("policy violation: subcommand '{label}' is not in automatic-read-only allowlist");
    }

    let forbidden_flags: BTreeSet<&str> = COMPILED_OUT_FLAGS.iter().copied().collect();
    for arg in argv {
        let base = arg.split('=').next().unwrap_or(arg.as_str());
        if forbidden_flags.contains(base) {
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
pub fn mapped_cli_path_for_tool(tool: &str) -> Option<&'static str> {
    match tool {
        "fleet" => Some("jobs list"),
        "status" => Some("status"),
        "stats" => Some("stats"),
        "compare" | "drift" => Some("diff"),
        "events" => Some("events"),
        _ => None,
    }
}

/// Dynamically counts how many tools in `tools` expose a non-`automatic-read-only`
/// actuator surface according to `policy_json` (`docs/src/agent-command-policy.json`).
pub fn count_actuator_tools(tools: &[&str], policy_json: &str) -> Result<usize> {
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

/// Runtime double-check of `docs/src/agent-command-policy.json` matching `build.rs`.
pub fn verify_embedded_policy_tiers() -> Result<()> {
    let doc: JsonValue = serde_json::from_str(AGENT_POLICY_JSON)?;
    let commands = doc["commands"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing commands array in policy JSON"))?;
    for path in [
        "jobs list",
        "status",
        "stats",
        "diff",
        "events",
        "doctor phases",
    ] {
        let entry = commands
            .iter()
            .find(|c| c["path"].as_str() == Some(path))
            .ok_or_else(|| anyhow::anyhow!("missing command '{path}' in policy"))?;
        let tier = entry["authorization_tier"].as_str().unwrap_or("");
        if tier != "automatic-read-only" {
            bail!("command '{path}' tier is '{tier}', not 'automatic-read-only'");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_compiler_verifies_automatic_read_only_and_rejects_forbidden_flags() {
        verify_embedded_policy_tiers().expect("embedded policy tiers valid");
        assert!(verify_compiled_argv(&["status".into(), "--format".into(), "json".into()]).is_ok());
        assert!(verify_compiled_argv(&["jobs".into(), "list".into()]).is_ok());
        let doctor_argv: Vec<String> = vec![
            "doctor".into(),
            "phases".into(),
            "-f".into(),
            "c.yaml".into(),
        ];
        assert!(verify_compiled_argv(&doctor_argv).is_ok());

        // Empty argv and disallowed subcommands / sibling verbs.
        assert!(verify_compiled_argv(&[]).is_err());
        assert!(verify_compiled_argv(&["jobs".into()]).is_err());
        assert!(verify_compiled_argv(&["jobs".into(), "export".into()]).is_err());
        assert!(verify_compiled_argv(&["doctor".into()]).is_err());
        assert!(verify_compiled_argv(&["doctor".into(), "cluster-report".into()]).is_err());
        assert!(verify_compiled_argv(&["doctor".into(), "fabric-smoke".into()]).is_err());
        assert!(verify_compiled_argv(&["cancel".into(), "--yes".into()]).is_err());
        assert!(verify_compiled_argv(&["up".into()]).is_err());

        // Compiled-out long flags and short-flag clusters.
        assert!(verify_compiled_argv(&["status".into(), "--show-values".into()]).is_err());
        assert!(verify_compiled_argv(&["stats".into(), "--html".into(), "x.html".into()]).is_err());
        assert!(verify_compiled_argv(&["status".into(), "--submit".into()]).is_err());
        assert!(verify_compiled_argv(&["status".into(), "--out=foo".into()]).is_err());
        assert!(verify_compiled_argv(&["status".into(), "--for-spec-diff".into()]).is_err());
        assert!(verify_compiled_argv(&["diff".into(), "--for-spec-diff".into()]).is_err());
        assert!(verify_compiled_argv(&["status".into(), "-vv".into()]).is_err());
        assert!(verify_compiled_argv(&["status".into(), "-qv".into()]).is_err());
        assert!(verify_compiled_argv(&["status".into(), "-fy".into()]).is_err());
    }

    #[test]
    fn validate_ident_and_remote_host_reject_injection_and_accept_valid_forms() {
        assert!(validate_ident("service", "trainer").is_ok());
        assert!(validate_ident("service", "api-worker_1.0").is_ok());
        for bad in ["", "-v", "--help", ".", "..", ".hidden", "a/b", "a b"] {
            assert!(
                validate_ident("service", bad).is_err(),
                "expected validate_ident to reject {bad:?}"
            );
        }

        for ok in [
            "login01",
            "login-01.cluster.edu",
            "alice@login01",
            "u.name@cluster-1.hpc.edu",
            "[2001:db8::1]",
            "alice@[2001:db8::1]",
            "alice@[fe80::1%en0]",
        ] {
            assert!(
                validate_remote_host(ok).is_ok(),
                "expected validate_remote_host to accept {ok:?}"
            );
        }

        for bad in [
            "",
            "-oProxyCommand=id",
            "user@-oProxyCommand=id",
            "host name",
            "host\nline",
            "host;id",
            "host$(id)",
            "host`id`",
            "host|cat",
            "host/path",
            "host:2222",
            "@host",
            "user@",
            "a@b@c",
            "[]",
            "[localhost]",
            "[::1;id]",
        ] {
            assert!(
                validate_remote_host(bad).is_err(),
                "expected validate_remote_host to reject {bad:?}"
            );
        }
    }

    #[test]
    fn ssh_opts_use_portable_false_and_prepend_ahead_of_existing_opts() {
        assert!(FAIL_CLOSED_MUX_SSH_OPTS.contains("ProxyCommand=false"));
        assert!(!FAIL_CLOSED_MUX_SSH_OPTS.contains("/usr/bin/false"));
        assert_eq!(merged_fail_closed_ssh_opts(None), FAIL_CLOSED_MUX_SSH_OPTS);
        assert_eq!(
            merged_fail_closed_ssh_opts(Some("   ")),
            FAIL_CLOSED_MUX_SSH_OPTS
        );
        let merged = merged_fail_closed_ssh_opts(Some("-p 2222 -i ~/.ssh/id_ed25519"));
        assert!(merged.starts_with(FAIL_CLOSED_MUX_SSH_OPTS));
        assert!(merged.ends_with("-p 2222 -i ~/.ssh/id_ed25519"));
    }

    #[test]
    fn count_actuator_tools_detects_zero_for_allowed_and_flags_mutators() {
        assert_eq!(
            count_actuator_tools(ALLOWED_TOOLS, AGENT_POLICY_JSON).unwrap(),
            0
        );
        assert_eq!(
            count_actuator_tools(&["status", "cancel", "up", "down"], AGENT_POLICY_JSON).unwrap(),
            3
        );
    }

    #[test]
    fn validate_window_enforces_format_and_strict_start_before_end() {
        assert_eq!(validate_window("100..200").unwrap(), "100..200");
        assert_eq!(validate_window("0..1").unwrap(), "0..1");
        for bad in [
            "5..1",
            "10..10",
            "abc..def",
            "10..",
            "..20",
            "10..20..30",
            "",
        ] {
            let err = validate_window(bad).unwrap_err().to_string();
            assert!(!err.is_empty(), "{bad}");
        }
        let reversed = validate_window("5..1").unwrap_err().to_string();
        assert!(reversed.contains("strictly less than"), "{reversed}");
    }
}
