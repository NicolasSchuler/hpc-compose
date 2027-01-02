//! hpc-workspace (`ws_*`) lifecycle integration.
//!
//! Many HPC sites (KIT HoreKa/HAICORE style) manage expiring scratch
//! directories with the hpc-workspace tools: `ws_allocate <name> [days]`
//! creates an expiring directory, `ws_find <name>` prints its path,
//! `ws_extend <name> <days>` renews it, `ws_release <name>` frees it, and
//! `ws_list` shows workspaces with their remaining lifetime. This module
//! backs the `workspace` command group with:
//!
//! * thin wrappers around the five tools (each binary overridable so fake
//!   tools can stand in during tests),
//! * a tolerant line-based `ws_list` parser (field sets vary across
//!   hpc-workspace versions and sites),
//! * the persisted per-profile state file
//!   `.hpc-compose/workspace-state.toml` next to `settings.toml`, and
//! * the release guard that refuses to free a workspace still referenced by
//!   tracked job records.
//!
//! Resolved workspace paths deliberately live in the state file rather than
//! `settings.toml` or `cluster.toml`: profiles can target different clusters,
//! and `cluster.toml` is one-per-repo.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::process_probe::{self, ProbeError, ProbeOptions, ProbeOutput};
use crate::time_util::{SECONDS_PER_DAY, SECONDS_PER_HOUR};

/// File name of the persisted workspace state, stored in the same directory
/// as `settings.toml`.
pub(crate) const WORKSPACE_STATE_FILE_NAME: &str = "workspace-state.toml";

/// Relative location of the workspace state file from a repo root, used when
/// no settings file exists yet.
pub(crate) const WORKSPACE_STATE_RELATIVE_PATH: &str = ".hpc-compose/workspace-state.toml";

/// Fallback allocation/renewal duration in days when neither the CLI flag nor
/// the settings `duration_days` is set.
pub(crate) const DEFAULT_WORKSPACE_DURATION_DAYS: u32 = 30;

/// State-file map key used when no settings profile is selected.
pub(crate) const DEFAULT_STATE_PROFILE_KEY: &str = "default";

const WORKSPACE_STATE_SCHEMA_VERSION: u32 = 1;
const WORKSPACE_TOOL_TIMEOUT: Duration = Duration::from_secs(30);
const WORKSPACE_TOOL_MAX_OUTPUT_BYTES: usize = 1024 * 1024;

/// Persisted resolved workspace facts, keyed by settings profile name.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceState {
    /// State-file schema version (currently 1).
    #[serde(default = "default_state_schema_version")]
    pub(crate) version: u32,
    /// Facts per settings profile; key [`DEFAULT_STATE_PROFILE_KEY`] when no
    /// profile is selected.
    #[serde(default)]
    pub(crate) profiles: BTreeMap<String, WorkspaceStateEntry>,
}

impl Default for WorkspaceState {
    fn default() -> Self {
        Self {
            version: WORKSPACE_STATE_SCHEMA_VERSION,
            profiles: BTreeMap::new(),
        }
    }
}

fn default_state_schema_version() -> u32 {
    WORKSPACE_STATE_SCHEMA_VERSION
}

/// Resolved facts recorded for one profile's workspace.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceStateEntry {
    /// Workspace name passed to the `ws_*` tools.
    pub(crate) name: String,
    /// Path printed by `ws_find`.
    pub(crate) path: PathBuf,
    /// Absolute expiry time (unix seconds) computed from `ws_list`'s
    /// remaining time; `None` when `ws_list` was unavailable or did not
    /// report a parseable remaining time.
    #[serde(default)]
    pub(crate) expiry_epoch: Option<u64>,
    /// Extensions still available per `ws_list`; `None` when not reported.
    #[serde(default)]
    pub(crate) extensions_remaining: Option<u32>,
    /// Unix time this entry was last refreshed from the `ws_*` tools.
    pub(crate) last_checked: u64,
}

/// Returns the workspace state file path for a resolved context: next to the
/// discovered `settings.toml` when one exists, otherwise under
/// `<repo-root-or-cwd>/.hpc-compose/`.
#[must_use]
pub(crate) fn workspace_state_path(settings_path: Option<&Path>, cwd: &Path) -> PathBuf {
    match settings_path.and_then(Path::parent) {
        Some(dir) => dir.join(WORKSPACE_STATE_FILE_NAME),
        None => crate::path_util::repo_root_or_cwd(cwd).join(WORKSPACE_STATE_RELATIVE_PATH),
    }
}

/// Loads the workspace state file, returning an empty default when the file
/// does not exist yet.
///
/// The state file is a regenerable cache of `ws_*` facts, so an unparsable
/// file or an unknown schema version must never brick the very commands
/// whose refresh would repair it (and `release` must never fail *after*
/// `ws_release` ran because of it): both cases warn on stderr and fall back
/// to the empty default, which the caller's refresh rewrites in canonical
/// form.
///
/// # Errors
///
/// Returns an error only when an existing file cannot be read at all (for
/// example, permission denied) — a genuine I/O failure, not stale content.
pub(crate) fn load_workspace_state(path: &Path) -> Result<WorkspaceState> {
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(WorkspaceState::default());
        }
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to read workspace state {}", path.display()));
        }
    };
    match toml::from_str::<WorkspaceState>(&raw) {
        Ok(state) if state.version == WORKSPACE_STATE_SCHEMA_VERSION => Ok(state),
        Ok(state) => {
            crate::diagnostics::warn(format!(
                "workspace state {} has unsupported schema version {} (expected {}); \
                 treating it as empty - it is a regenerable cache and will be rebuilt",
                path.display(),
                state.version,
                WORKSPACE_STATE_SCHEMA_VERSION
            ));
            Ok(WorkspaceState::default())
        }
        Err(err) => {
            crate::diagnostics::warn(format!(
                "workspace state {} is unreadable ({err}); treating it as empty - \
                 it is a regenerable cache and will be rebuilt",
                path.display()
            ));
            Ok(WorkspaceState::default())
        }
    }
}

/// Atomically writes the workspace state file, creating parent directories.
///
/// # Errors
///
/// Returns an error when serialization or the atomic write fails.
pub(crate) fn save_workspace_state(path: &Path, state: &WorkspaceState) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let rendered = toml::to_string_pretty(state).context("failed to serialize workspace state")?;
    crate::secure_io::write_atomic(path, rendered.as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))
}

/// Records an observation into the state map under `profile_key`.
pub(crate) fn record_observation(
    state: &mut WorkspaceState,
    profile_key: &str,
    observation: &WorkspaceObservation,
    now: u64,
) {
    state.profiles.insert(
        profile_key.to_string(),
        WorkspaceStateEntry {
            name: observation.name.clone(),
            path: observation.path.clone(),
            expiry_epoch: observation.expiry_epoch,
            extensions_remaining: observation.extensions_remaining,
            last_checked: now,
        },
    );
}

/// Paths of the five hpc-workspace executables used by the `workspace`
/// commands. Each is overridable per invocation via the matching
/// `--ws-*-bin` flag (following the `--sbatch-bin` pattern), which is also
/// what lets fake-tool test fixtures stand in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkspaceTools {
    /// `ws_find` — prints an existing workspace's path.
    pub(crate) ws_find: String,
    /// `ws_allocate` — creates an expiring workspace.
    pub(crate) ws_allocate: String,
    /// `ws_extend` — renews an existing workspace.
    pub(crate) ws_extend: String,
    /// `ws_release` — frees a workspace.
    pub(crate) ws_release: String,
    /// `ws_list` — lists workspaces with remaining lifetime.
    pub(crate) ws_list: String,
}

fn run_tool(bin: &str, args: &[&str]) -> Result<ProbeOutput> {
    run_tool_with_options(
        bin,
        args,
        ProbeOptions {
            timeout: WORKSPACE_TOOL_TIMEOUT,
            max_output_bytes: WORKSPACE_TOOL_MAX_OUTPUT_BYTES,
        },
    )
}

fn run_tool_with_options(bin: &str, args: &[&str], options: ProbeOptions) -> Result<ProbeOutput> {
    let mut command = Command::new(bin);
    command.args(args);
    let command_name = Path::new(bin)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(bin);
    let invocation = if args.is_empty() {
        bin.to_string()
    } else {
        format!("{bin} {}", args.join(" "))
    };
    match process_probe::run(&mut command, command_name, options) {
        Ok(output) => Ok(output),
        Err(err @ ProbeError::Unavailable { .. }) => Err(err).with_context(|| {
            format!(
                "failed to run `{invocation}`: are the hpc-workspace tools installed and on PATH \
                 (override the path with the matching --ws-*-bin flag)?"
            )
        }),
        Err(err) => Err(err).with_context(|| format!("failed to run `{invocation}`")),
    }
}

fn ensure_success(bin: &str, args: &[&str], output: &ProbeOutput) -> Result<()> {
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let detail = stderr.trim();
    let invocation = if args.is_empty() {
        bin.to_string()
    } else {
        format!("{bin} {}", args.join(" "))
    };
    bail!(
        "`{invocation}` exited with {}{}",
        output.status,
        if detail.is_empty() {
            String::new()
        } else {
            format!(": {detail}")
        }
    );
}

/// Runs `ws_find <name>` and returns the workspace path when it exists.
///
/// A zero exit with a non-empty trimmed stdout means the workspace exists; a
/// non-zero exit means "not found" (hpc-workspace's contract).
///
/// # Errors
///
/// Returns an error only when the tool cannot be executed at all (for
/// example, not installed / not on PATH).
pub(crate) fn find_workspace(tools: &WorkspaceTools, name: &str) -> Result<Option<PathBuf>> {
    let output = run_tool(&tools.ws_find, &[name])?;
    if !output.status.success() {
        return Ok(None);
    }
    let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if path.is_empty() {
        return Ok(None);
    }
    Ok(Some(PathBuf::from(path)))
}

/// Runs `ws_allocate <name> <days>` to create a workspace.
///
/// Callers must guard with [`find_workspace`] first and only allocate when
/// the workspace is missing: re-allocating an existing workspace errors on
/// some hpc-workspace versions and silently extends on others, so
/// hpc-compose never relies on either behavior.
///
/// # Errors
///
/// Returns an error when the tool cannot be executed or exits non-zero.
pub(crate) fn allocate_workspace(tools: &WorkspaceTools, name: &str, days: u32) -> Result<()> {
    let days = days.to_string();
    let args = [name, days.as_str()];
    let output = run_tool(&tools.ws_allocate, &args)?;
    ensure_success(&tools.ws_allocate, &args, &output)
}

/// Runs `ws_extend <name> <days>` to renew a workspace.
///
/// # Errors
///
/// Returns an error when the tool cannot be executed or exits non-zero.
pub(crate) fn extend_workspace(tools: &WorkspaceTools, name: &str, days: u32) -> Result<()> {
    let days = days.to_string();
    let args = [name, days.as_str()];
    let output = run_tool(&tools.ws_extend, &args)?;
    ensure_success(&tools.ws_extend, &args, &output)
}

/// Runs `ws_release <name>` to free a workspace.
///
/// # Errors
///
/// Returns an error when the tool cannot be executed or exits non-zero.
pub(crate) fn release_workspace(tools: &WorkspaceTools, name: &str) -> Result<()> {
    let args = [name];
    let output = run_tool(&tools.ws_release, &args)?;
    ensure_success(&tools.ws_release, &args, &output)
}

/// Runs `ws_list` and parses its output tolerantly into per-workspace
/// entries.
///
/// # Errors
///
/// Returns an error when the tool cannot be executed or exits non-zero.
pub(crate) fn list_workspaces(tools: &WorkspaceTools) -> Result<Vec<WsListEntry>> {
    let output = run_tool(&tools.ws_list, &[])?;
    ensure_success(&tools.ws_list, &[], &output)?;
    Ok(parse_ws_list(&String::from_utf8_lossy(&output.stdout)))
}

/// One workspace block parsed from `ws_list` output.
///
/// Every field except the id is optional: field sets vary across
/// hpc-workspace versions and sites, and the parser tolerates missing or
/// unknown lines rather than failing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct WsListEntry {
    /// Workspace id from the `id:` line that starts a block.
    pub(crate) id: String,
    /// `workspace directory` field.
    pub(crate) directory: Option<PathBuf>,
    /// Remaining lifetime in seconds computed from the `remaining time`
    /// field; `None` when absent or unparseable.
    pub(crate) remaining_seconds: Option<u64>,
    /// Raw `remaining time` value as printed by `ws_list`.
    pub(crate) remaining_display: Option<String>,
    /// Raw `expiration date` value (locale-formatted, deliberately not
    /// parsed; carried as a display fallback).
    pub(crate) expiration_display: Option<String>,
    /// `available extensions` field.
    pub(crate) available_extensions: Option<u32>,
}

/// Parses `ws_list` output: blocks start at `id:` lines (the key before the
/// first `:` is trimmed and compared case-insensitively, so `Id : name`
/// variants are recognized too); within a block, known fields are matched on
/// their lowercase key prefix. Unknown lines — including arbitrary non-ASCII
/// or lossy-decoded noise — are skipped and missing fields stay `None`; the
/// parser never slices at fixed byte offsets, so it cannot panic on
/// multi-byte UTF-8 input.
#[must_use]
pub(crate) fn parse_ws_list(raw: &str) -> Vec<WsListEntry> {
    let mut entries = Vec::new();
    let mut current: Option<WsListEntry> = None;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((key, value)) = trimmed.split_once(':') else {
            continue;
        };
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("id") {
            if let Some(entry) = current.take() {
                entries.push(entry);
            }
            current = Some(WsListEntry {
                id: value.to_string(),
                ..WsListEntry::default()
            });
            continue;
        }
        let Some(entry) = current.as_mut() else {
            continue;
        };
        if value.is_empty() {
            continue;
        }
        let key = key.to_ascii_lowercase();
        if key.starts_with("workspace directory") {
            entry.directory = Some(PathBuf::from(value));
        } else if key.starts_with("remaining time") {
            entry.remaining_display = Some(value.to_string());
            entry.remaining_seconds = parse_remaining_time_seconds(value);
        } else if key.starts_with("expiration date") {
            entry.expiration_display = Some(value.to_string());
        } else if key.starts_with("available extensions") {
            entry.available_extensions = value.parse().ok();
        }
    }
    if let Some(entry) = current.take() {
        entries.push(entry);
    }
    entries
}

/// Parses a tolerant `N days M hours ...` remaining-time phrase into seconds.
///
/// Recognizes `day`/`hour`/`minute`/`second` units (singular or plural, with
/// trailing punctuation tolerated); unknown tokens are skipped. Returns
/// `None` when no duration token matched, so callers can fall back to the
/// raw display string.
#[must_use]
pub(crate) fn parse_remaining_time_seconds(raw: &str) -> Option<u64> {
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    let mut total: u64 = 0;
    let mut matched = false;
    for pair in tokens.windows(2) {
        let Ok(value) = pair[0].trim_matches(',').parse::<u64>() else {
            continue;
        };
        let unit = pair[1]
            .trim_matches(|c: char| !c.is_ascii_alphabetic())
            .to_ascii_lowercase();
        let unit_seconds = if unit.starts_with("day") {
            SECONDS_PER_DAY
        } else if unit.starts_with("hour") {
            SECONDS_PER_HOUR
        } else if unit.starts_with("min") {
            60
        } else if unit.starts_with("sec") {
            1
        } else {
            continue;
        };
        total = total.saturating_add(value.saturating_mul(unit_seconds));
        matched = true;
    }
    matched.then_some(total)
}

/// Live facts about one workspace: the `ws_find` path plus best-effort
/// expiry details from `ws_list`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkspaceObservation {
    /// Workspace name.
    pub(crate) name: String,
    /// Path printed by `ws_find`.
    pub(crate) path: PathBuf,
    /// Absolute expiry time (unix seconds) computed as `now` plus the parsed
    /// remaining time; `None` when unavailable.
    pub(crate) expiry_epoch: Option<u64>,
    /// Raw remaining-time string from `ws_list`.
    pub(crate) remaining_display: Option<String>,
    /// Raw expiration-date string from `ws_list`; display fallback when the
    /// remaining time could not be parsed.
    pub(crate) expiry_display: Option<String>,
    /// Extensions still available per `ws_list`.
    pub(crate) extensions_remaining: Option<u32>,
}

/// Looks up one workspace: `ws_find` decides existence and yields the path;
/// `ws_list` fills expiry details best-effort (a missing or failing `ws_list`
/// degrades the extra fields to `None` instead of failing the lookup).
///
/// # Errors
///
/// Returns an error only when `ws_find` itself cannot be executed.
pub(crate) fn observe_workspace(
    tools: &WorkspaceTools,
    name: &str,
    now: u64,
) -> Result<Option<WorkspaceObservation>> {
    let Some(path) = find_workspace(tools, name)? else {
        return Ok(None);
    };
    let entry = list_workspaces(tools)
        .ok()
        .and_then(|entries| entries.into_iter().find(|entry| entry.id == name));
    let (expiry_epoch, remaining_display, expiry_display, extensions_remaining) = match entry {
        Some(entry) => (
            entry
                .remaining_seconds
                .map(|seconds| now.saturating_add(seconds)),
            entry.remaining_display,
            entry.expiration_display,
            entry.available_extensions,
        ),
        None => (None, None, None, None),
    };
    Ok(Some(WorkspaceObservation {
        name: name.to_string(),
        path,
        expiry_epoch,
        remaining_display,
        expiry_display,
        extensions_remaining,
    }))
}

/// Returns the sorted, deduplicated job ids of tracked submission records
/// whose cache or effective runtime directory lies under `workspace_path`.
///
/// Both `workspace_path` and each candidate path are normalized and have their
/// deepest existing ancestor canonicalized so symlinked workspace roots and
/// unnormalized path spellings compare consistently.
///
/// `workspace release` refuses to free a workspace while any tracked job
/// still keeps cache or runtime state under it.
#[must_use]
pub(crate) fn job_ids_blocking_release(
    records: &[crate::job::SubmissionRecord],
    workspace_path: &Path,
) -> Vec<String> {
    let workspace = crate::path_util::comparable_path(workspace_path);
    if workspace.as_os_str().is_empty() {
        return Vec::new();
    }
    let mut ids: Vec<String> = records
        .iter()
        .filter(|record| {
            crate::path_util::comparable_path(&record.cache_dir).starts_with(&workspace)
                || crate::path_util::comparable_path(&crate::job::runtime_job_root_for_record(
                    record,
                ))
                .starts_with(&workspace)
        })
        .map(|record| record.job_id.clone())
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL_WS_LIST: &str = "\
id: hpc-compose-cache
     workspace directory  : /hkfs/work/workspace/scratch/ab1234-hpc-compose-cache
     remaining time       : 29 days 23 hours
     creation time        : Thu Jul  3 10:00:00 2026
     expiration date      : Mon Aug  3 10:00:00 2026
     available extensions : 3
";

    #[test]
    fn parse_ws_list_reads_a_full_block() {
        let entries = parse_ws_list(FULL_WS_LIST);
        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        assert_eq!(entry.id, "hpc-compose-cache");
        assert_eq!(
            entry.directory.as_deref(),
            Some(Path::new(
                "/hkfs/work/workspace/scratch/ab1234-hpc-compose-cache"
            ))
        );
        assert_eq!(
            entry.remaining_seconds,
            Some(29 * SECONDS_PER_DAY + 23 * SECONDS_PER_HOUR)
        );
        assert_eq!(entry.remaining_display.as_deref(), Some("29 days 23 hours"));
        assert_eq!(
            entry.expiration_display.as_deref(),
            Some("Mon Aug  3 10:00:00 2026")
        );
        assert_eq!(entry.available_extensions, Some(3));
    }

    #[test]
    fn parse_ws_list_handles_multiple_blocks_and_minimal_fields() {
        let raw = "\
id: first
     workspace directory  : /scratch/u-first
id: second
";
        let entries = parse_ws_list(raw);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].id, "first");
        assert_eq!(
            entries[0].directory.as_deref(),
            Some(Path::new("/scratch/u-first"))
        );
        assert_eq!(entries[0].remaining_seconds, None);
        assert_eq!(entries[0].available_extensions, None);
        assert_eq!(entries[1].id, "second");
        assert_eq!(entries[1].directory, None);
    }

    #[test]
    fn parse_ws_list_tolerates_variant_casing_unknown_fields_and_preamble() {
        // Site/version variants: preamble text before any block, different
        // casing, unknown fields, and a filesystem suffix on known keys.
        let raw = "\
Workspaces on filesystem scratch:

Id: ws-a
     Workspace directory (scratch) : /scratch/ws-a
     Remaining Time       : 1 day, 2 hours
     some future field    : whatever
     available extensions : not-a-number
";
        let entries = parse_ws_list(raw);
        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        assert_eq!(entry.id, "ws-a");
        assert_eq!(entry.directory.as_deref(), Some(Path::new("/scratch/ws-a")));
        assert_eq!(
            entry.remaining_seconds,
            Some(SECONDS_PER_DAY + 2 * SECONDS_PER_HOUR)
        );
        // Unparseable extension counts degrade to None instead of failing.
        assert_eq!(entry.available_extensions, None);
    }

    #[test]
    fn parse_ws_list_never_panics_on_multibyte_utf8_lines() {
        // Regression: the old parser sliced `trimmed[..3]`, which panics when
        // byte 3 falls inside a multi-byte character ('€' spans bytes 1-3
        // here). Such lines must be skipped as unknown noise, not panic.
        let raw = "\
a€rie: not a block
id: ok
     workspace directory  : /scratch/ok
€€: more noise
";
        let entries = parse_ws_list(raw);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "ok");
        assert_eq!(
            entries[0].directory.as_deref(),
            Some(Path::new("/scratch/ok"))
        );
    }

    #[test]
    fn parse_ws_list_tolerates_lossy_decoded_noise() {
        // from_utf8_lossy replaces invalid bytes with U+FFFD; interleaved
        // replacement-character noise must not derail block parsing.
        let raw = format!(
            "{r}{r}garbage {r}\nid: survivor\n     remaining time       : 2 days\n{r}: {r}\n",
            r = char::REPLACEMENT_CHARACTER
        );
        let entries = parse_ws_list(&raw);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "survivor");
        assert_eq!(entries[0].remaining_seconds, Some(2 * SECONDS_PER_DAY));
    }

    #[test]
    fn parse_ws_list_accepts_space_before_the_id_colon() {
        // Block detection is as tolerant as field matching: the key before
        // the first ':' is trimmed and compared case-insensitively.
        let raw = "\
Id : foo
     workspace directory  : /scratch/foo
";
        let entries = parse_ws_list(raw);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "foo");
        assert_eq!(
            entries[0].directory.as_deref(),
            Some(Path::new("/scratch/foo"))
        );
    }

    #[test]
    fn parse_remaining_time_covers_variants() {
        assert_eq!(
            parse_remaining_time_seconds("29 days 23 hours"),
            Some(29 * SECONDS_PER_DAY + 23 * SECONDS_PER_HOUR)
        );
        assert_eq!(
            parse_remaining_time_seconds("3 days"),
            Some(3 * SECONDS_PER_DAY)
        );
        assert_eq!(
            parse_remaining_time_seconds("23 hours"),
            Some(23 * SECONDS_PER_HOUR)
        );
        assert_eq!(
            parse_remaining_time_seconds("1 day, 2 hours, 5 minutes"),
            Some(SECONDS_PER_DAY + 2 * SECONDS_PER_HOUR + 5 * 60)
        );
        assert_eq!(parse_remaining_time_seconds("0 days 0 hours"), Some(0));
        assert_eq!(parse_remaining_time_seconds("42 seconds"), Some(42));
        // No recognizable duration token: callers fall back to the raw string.
        assert_eq!(parse_remaining_time_seconds("expired"), None);
        assert_eq!(parse_remaining_time_seconds(""), None);
    }

    #[test]
    fn workspace_state_round_trips_and_falls_back_on_stale_content() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("workspace-state.toml");

        // Missing file loads as the empty default.
        let mut state = load_workspace_state(&path).expect("default state");
        assert_eq!(state, WorkspaceState::default());

        state.profiles.insert(
            "dev".to_string(),
            WorkspaceStateEntry {
                name: "ws".to_string(),
                path: PathBuf::from("/scratch/u-ws"),
                expiry_epoch: Some(1_800_000_000),
                extensions_remaining: Some(2),
                last_checked: 1_799_000_000,
            },
        );
        save_workspace_state(&path, &state).expect("save");
        let reloaded = load_workspace_state(&path).expect("reload");
        assert_eq!(reloaded, state);

        // Stale content must never brick a command: an unknown schema version
        // or an unparsable file is a regenerable cache and falls back to the
        // empty default (with a stderr warning) instead of erroring.
        fs::write(&path, "version = 999\n").expect("future version");
        assert_eq!(
            load_workspace_state(&path).expect("future version tolerated"),
            WorkspaceState::default()
        );
        fs::write(&path, "not [valid toml").expect("corrupt state");
        assert_eq!(
            load_workspace_state(&path).expect("corrupt state tolerated"),
            WorkspaceState::default()
        );
    }

    #[test]
    fn workspace_state_path_prefers_settings_location() {
        let settings = PathBuf::from("/repo/.hpc-compose/settings.toml");
        assert_eq!(
            workspace_state_path(Some(&settings), Path::new("/elsewhere")),
            PathBuf::from("/repo/.hpc-compose/workspace-state.toml")
        );
        // Without settings, fall back to the repo root/cwd convention.
        let dir = tempfile::tempdir().expect("tempdir");
        assert_eq!(
            workspace_state_path(None, dir.path()),
            dir.path().join(WORKSPACE_STATE_RELATIVE_PATH)
        );
    }

    fn record_with(
        job_id: &str,
        cache_dir: &str,
        runtime_root: Option<&str>,
    ) -> crate::job::SubmissionRecord {
        record_with_submit_dir(job_id, "/repo", cache_dir, runtime_root)
    }

    fn record_with_submit_dir(
        job_id: &str,
        submit_dir: &str,
        cache_dir: &str,
        runtime_root: Option<&str>,
    ) -> crate::job::SubmissionRecord {
        let mut value = serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": job_id,
            "submitted_at": 0,
            "compose_file": format!("{submit_dir}/compose.yaml"),
            "submit_dir": submit_dir,
            "script_path": format!("{submit_dir}/run.sbatch"),
            "cache_dir": cache_dir,
            "batch_log": format!("{submit_dir}/logs/x.out"),
            "service_logs": {}
        });
        if let Some(root) = runtime_root {
            value["runtime_root"] = serde_json::json!(root);
        }
        serde_json::from_value(value).expect("record")
    }

    #[test]
    fn job_ids_blocking_release_matches_cache_dir_and_runtime_root_prefixes() {
        let workspace = Path::new("/scratch/u-ws");
        let records = vec![
            record_with("111", "/scratch/u-ws/hpc-compose-cache", None),
            record_with("222", "/other/cache", Some("/scratch/u-ws/runtime")),
            record_with("333", "/other/cache", None),
            // Same job id twice must dedup; sibling prefix must not match.
            record_with("111", "/scratch/u-ws/hpc-compose-cache", None),
            record_with("444", "/scratch/u-ws-other/cache", None),
        ];
        assert_eq!(
            job_ids_blocking_release(&records, workspace),
            vec!["111".to_string(), "222".to_string()]
        );
        assert!(job_ids_blocking_release(&[], workspace).is_empty());
    }

    #[test]
    fn job_ids_blocking_release_matches_default_runtime_dir_under_workspace() {
        let workspace = Path::new("/scratch/u-ws");
        let records = vec![
            // `runtime_root: None` falls back to `<submit_dir>/.hpc-compose/<job_id>`.
            record_with_submit_dir("555", "/scratch/u-ws/project", "/other/cache", None),
            record_with_submit_dir("666", "/scratch/u-ws-other/project", "/other/cache", None),
        ];
        assert_eq!(
            job_ids_blocking_release(&records, workspace),
            vec!["555".to_string()]
        );
    }

    #[cfg(unix)]
    #[test]
    fn job_ids_blocking_release_resolves_symlinked_workspace_and_missing_tails() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let real_ws = tmp.path().join("real/ws");
        let project = real_ws.join("project");
        let sibling_ws = tmp.path().join("real/ws-other");
        fs::create_dir_all(&project).expect("create project");
        fs::create_dir_all(&sibling_ws).expect("create sibling");

        let link_ws = tmp.path().join("link-ws");
        std::os::unix::fs::symlink(&real_ws, &link_ws).expect("symlink workspace");

        let link_cache = link_ws.join("not-yet-created-cache");
        let link_runtime = link_ws.join("runtime/sub/..");
        let sibling_cache = sibling_ws.join("cache");

        let records = vec![
            record_with("101", &link_cache.display().to_string(), None),
            record_with_submit_dir("202", &project.display().to_string(), "/other/cache", None),
            record_with(
                "303",
                "/other/cache",
                Some(&link_runtime.display().to_string()),
            ),
            record_with("404", &sibling_cache.display().to_string(), None),
        ];

        assert_eq!(
            job_ids_blocking_release(&records, &real_ws),
            vec!["101".to_string(), "202".to_string(), "303".to_string()]
        );
        assert_eq!(
            job_ids_blocking_release(&records, &link_ws),
            vec!["101".to_string(), "202".to_string(), "303".to_string()]
        );
    }

    #[test]
    fn workspace_state_defaults_version_and_surfaces_io_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let omitted_version = dir.path().join("omitted-version.toml");
        fs::write(&omitted_version, "[profiles]\n").expect("write state without version");
        let loaded = load_workspace_state(&omitted_version).expect("load omitted version");
        assert_eq!(loaded.version, WORKSPACE_STATE_SCHEMA_VERSION);

        // Reading a directory as a state file triggers a real I/O error rather than NotFound.
        let err = load_workspace_state(dir.path()).expect_err("directory read should fail");
        assert!(err.to_string().contains("failed to read workspace state"));

        // Creating parent directories underneath an existing regular file fails.
        let blocking_file = dir.path().join("not-a-dir");
        fs::write(&blocking_file, "file").expect("write blocking file");
        let bad_parent_path = blocking_file.join("nested").join("workspace-state.toml");
        let err = save_workspace_state(&bad_parent_path, &WorkspaceState::default())
            .expect_err("create_dir_all under file should fail");
        assert!(err.to_string().contains("failed to create"));

        // Writing atomically over an existing directory fails on rename/write.
        let target_dir = dir.path().join("state-as-dir");
        fs::create_dir(&target_dir).expect("create target dir");
        let err = save_workspace_state(&target_dir, &WorkspaceState::default())
            .expect_err("saving over directory should fail");
        assert!(err.to_string().contains("failed to write"));
    }

    #[test]
    fn workspace_tool_wrappers_cover_errors_empty_output_and_degraded_list() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("does-not-exist").display().to_string();
        let ws_find_empty = dir.path().join("ws_find_empty");
        crate::platform::write_test_script(&ws_find_empty, "#!/bin/sh\nprintf '   \\n'\n");
        let ws_find_ok = dir.path().join("ws_find_ok");
        crate::platform::write_test_script(&ws_find_ok, "#!/bin/sh\necho /scratch/ws-ok\n");
        let ws_fail_quiet = dir.path().join("ws_fail_quiet");
        crate::platform::write_test_script(&ws_fail_quiet, "#!/bin/sh\nexit 2\n");
        let ws_fail_stderr = dir.path().join("ws_fail_stderr");
        crate::platform::write_test_script(
            &ws_fail_stderr,
            "#!/bin/sh\necho 'quota exceeded' >&2\nexit 1\n",
        );

        let missing_tools = WorkspaceTools {
            ws_find: missing.clone(),
            ws_allocate: missing.clone(),
            ws_extend: missing.clone(),
            ws_release: missing.clone(),
            ws_list: missing,
        };
        let err = find_workspace(&missing_tools, "demo").expect_err("missing binary should fail");
        assert!(err.to_string().contains("failed to run"));

        let empty_tools = WorkspaceTools {
            ws_find: ws_find_empty.display().to_string(),
            ws_allocate: ws_fail_quiet.display().to_string(),
            ws_extend: ws_fail_stderr.display().to_string(),
            ws_release: ws_fail_quiet.display().to_string(),
            ws_list: ws_fail_quiet.display().to_string(),
        };
        assert_eq!(
            find_workspace(&empty_tools, "demo").expect("empty stdout"),
            None
        );

        let err_quiet = allocate_workspace(&empty_tools, "demo", 7).expect_err("quiet failure");
        assert!(err_quiet.to_string().contains("exited with"));
        assert!(!err_quiet.to_string().contains("quota exceeded"));

        let err_stderr = extend_workspace(&empty_tools, "demo", 7).expect_err("stderr failure");
        assert!(err_stderr.to_string().contains("quota exceeded"));

        // When ws_find succeeds but ws_list fails, observe_workspace degrades metadata to None.
        let degraded_tools = WorkspaceTools {
            ws_find: ws_find_ok.display().to_string(),
            ws_allocate: ws_fail_quiet.display().to_string(),
            ws_extend: ws_fail_quiet.display().to_string(),
            ws_release: ws_fail_quiet.display().to_string(),
            ws_list: ws_fail_quiet.display().to_string(),
        };
        let obs = observe_workspace(&degraded_tools, "ws-ok", 1_700_000_000)
            .expect("observe should degrade")
            .expect("workspace found");
        assert_eq!(obs.path, PathBuf::from("/scratch/ws-ok"));
        assert_eq!(obs.expiry_epoch, None);
        assert_eq!(obs.remaining_display, None);
        assert_eq!(obs.expiry_display, None);
        assert_eq!(obs.extensions_remaining, None);
    }

    #[test]
    fn parse_ws_list_and_release_guard_edge_cases() {
        let raw = "\
id: empty-vals
     workspace directory  :
     remaining time       : 5 fortnights 2 weeks
";
        let entries = parse_ws_list(raw);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].directory, None);
        assert_eq!(entries[0].remaining_seconds, None);
        assert_eq!(parse_remaining_time_seconds("10 fortnights"), None);

        let records = vec![record_with("111", "/scratch/ws/cache", None)];
        assert!(job_ids_blocking_release(&records, Path::new("")).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn run_tool_enforces_timeout_and_output_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let slow_ws = dir.path().join("ws_find_slow");
        crate::platform::write_test_script(&slow_ws, "#!/bin/sh\nsleep 10\n");
        let started = std::time::Instant::now();
        let timeout_err = run_tool_with_options(
            slow_ws.to_str().expect("utf8 path"),
            &["demo"],
            ProbeOptions {
                timeout: Duration::from_millis(100),
                max_output_bytes: 1024,
            },
        )
        .expect_err("hanging workspace tool must time out");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "hanging workspace tool must terminate promptly at probe timeout"
        );
        assert!(matches!(
            timeout_err.downcast_ref::<ProbeError>(),
            Some(ProbeError::TimedOut { .. })
        ));
        assert!(timeout_err.to_string().contains("failed to run"));

        let verbose_ws = dir.path().join("ws_list_verbose");
        crate::platform::write_test_script(
            &verbose_ws,
            "#!/bin/sh\nprintf '0123456789abcdef\\n'\n",
        );
        let limit_err = run_tool_with_options(
            verbose_ws.to_str().expect("utf8 path"),
            &[],
            ProbeOptions {
                timeout: Duration::from_secs(5),
                max_output_bytes: 8,
            },
        )
        .expect_err("oversized workspace tool output must fail");
        assert!(matches!(
            limit_err.downcast_ref::<ProbeError>(),
            Some(ProbeError::OutputLimitExceeded { .. })
        ));
        assert!(limit_err.to_string().contains("failed to run"));
    }
}
