//! Configuration (`config.toml`) and tracked project registry (`projects.toml`)
//! for `hpc-compose-bar`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

/// Density preset for status-line and menu-bar glance summaries.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum GlanceMode {
    /// Show only the status glyph or icon.
    Icon,
    /// Show the glyph alongside the single worst-state summary.
    Worst,
    /// Show compact attention counts alongside the glyph.
    #[default]
    Counts,
}

/// Policy governing automatic remote SSH polling over an open ControlMaster.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum KeepalivePolicy {
    /// Never renew idle ControlPersist automatically; only poll when triggered manually.
    Manual,
    /// Poll only while at least one tracked job is active (non-terminal).
    #[default]
    WhileJobsActive,
    /// Cap automatic polling to `cap_hours` after the session was first observed.
    CapHours {
        /// Maximum hours to keep polling automatically after session observation.
        cap_hours: u64,
    },
}

fn default_quiet_hours_enabled() -> bool {
    true
}

fn default_quiet_hours_start() -> String {
    "22:00".to_string()
}

fn default_quiet_hours_end() -> String {
    "07:00".to_string()
}

/// Quiet-hours window holding back non-urgent alerts overnight.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QuietHoursConfig {
    /// Whether quiet-hours suppression is active for non-urgent alerts.
    #[serde(default = "default_quiet_hours_enabled")]
    pub enabled: bool,
    /// Local wall-clock `HH:MM` start (e.g. `"22:00"`).
    #[serde(default = "default_quiet_hours_start")]
    pub start: String,
    /// Local wall-clock `HH:MM` end (e.g. `"07:00"`).
    #[serde(default = "default_quiet_hours_end")]
    pub end: String,
}

impl Default for QuietHoursConfig {
    fn default() -> Self {
        Self {
            enabled: default_quiet_hours_enabled(),
            start: default_quiet_hours_start(),
            end: default_quiet_hours_end(),
        }
    }
}

/// Enabled outbound notification sinks configured in `config.toml`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct NotificationSinksConfig {
    /// Deliver desktop banners via `terminal-notifier` or `osascript` on macOS.
    #[serde(default)]
    pub macos: bool,
    /// Deliver status alerts via `tmux display-message`.
    #[serde(default)]
    pub terminal: bool,
    /// Deliver desktop alerts via `notify-send` on Linux.
    #[serde(default)]
    pub linux_notify: bool,
    /// Optional `https://` ntfy topic endpoint for outbound push alerts.
    #[serde(default)]
    pub ntfy_url: Option<String>,
    /// Optional argv-only local command receiving alert JSON on stdin.
    #[serde(default)]
    pub shell_hook: Option<Vec<String>>,
}

/// Top-level `config.toml` configuration for `hpc-compose-bar`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BarConfig {
    /// Target interval between automatic polls, in seconds.
    #[serde(default = "default_poll_interval")]
    pub poll_interval_seconds: u64,
    /// Default glance density mode for status-line renderers.
    #[serde(default)]
    pub glance_mode: GlanceMode,
    /// Show Batch the lynx in the Linux tray and status lines (off by default).
    #[serde(default)]
    pub pet_enabled: bool,
    /// Policy limiting automatic remote SSH polling.
    #[serde(default)]
    pub keepalive_policy: KeepalivePolicy,
    /// Overnight suppression window for non-urgent alerts.
    #[serde(default)]
    pub quiet_hours: QuietHoursConfig,
    /// Path or program name for the `hpc-compose` CLI binary.
    #[serde(default = "default_hpc_compose_bin")]
    pub hpc_compose_bin: String,
    /// Path or program name for the OpenSSH client binary.
    #[serde(default = "default_ssh_bin")]
    pub ssh_bin: String,
    /// Optional preferred terminal emulator for `open` hand-offs.
    #[serde(default)]
    pub terminal: Option<String>,
    /// Outbound notification sink settings.
    #[serde(default)]
    pub notifications: NotificationSinksConfig,
}

fn default_poll_interval() -> u64 {
    30
}

fn default_hpc_compose_bin() -> String {
    "hpc-compose".to_string()
}

fn default_ssh_bin() -> String {
    "ssh".to_string()
}

impl Default for BarConfig {
    fn default() -> Self {
        Self {
            poll_interval_seconds: default_poll_interval(),
            glance_mode: GlanceMode::Counts,
            pet_enabled: false,
            keepalive_policy: KeepalivePolicy::WhileJobsActive,
            quiet_hours: QuietHoursConfig::default(),
            hpc_compose_bin: default_hpc_compose_bin(),
            ssh_bin: default_ssh_bin(),
            terminal: None,
            notifications: NotificationSinksConfig::default(),
        }
    }
}

/// Schema version of the structured JSON emitted by `hpc-compose-bar config --json`.
pub const CONFIG_SCHEMA_VERSION: u32 = 1;

/// Structured JSON representation of effective configuration emitted by
/// `hpc-compose-bar config --json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EffectiveConfigOutput {
    /// Output schema version (currently [`CONFIG_SCHEMA_VERSION`]).
    pub schema_version: u32,
    /// Path to `config.toml` that was loaded (or defaulted when absent).
    pub config_path: String,
    /// Target interval between automatic polls, in seconds.
    pub poll_interval_seconds: u64,
    /// Default glance density mode for status-line renderers.
    pub glance_mode: GlanceMode,
    /// Show Batch the lynx in the Linux tray and status lines.
    pub pet_enabled: bool,
    /// Policy limiting automatic remote SSH polling.
    pub keepalive_policy: KeepalivePolicy,
    /// Overnight suppression window for non-urgent alerts.
    pub quiet_hours: QuietHoursConfig,
    /// Path or program name for the `hpc-compose` CLI binary.
    pub hpc_compose_bin: String,
    /// Path or program name for the OpenSSH client binary.
    pub ssh_bin: String,
    /// Optional preferred terminal emulator for `open` hand-offs.
    pub terminal: Option<String>,
    /// Outbound notification sink settings.
    pub notifications: NotificationSinksConfig,
}

impl EffectiveConfigOutput {
    /// Builds an [`EffectiveConfigOutput`] from a resolved `config_path` and [`BarConfig`].
    #[must_use]
    pub fn from_config(config_path: &Path, config: &BarConfig) -> Self {
        Self {
            schema_version: CONFIG_SCHEMA_VERSION,
            config_path: config_path.display().to_string(),
            poll_interval_seconds: config.poll_interval_seconds,
            glance_mode: config.glance_mode,
            pet_enabled: config.pet_enabled,
            keepalive_policy: config.keepalive_policy.clone(),
            quiet_hours: config.quiet_hours.clone(),
            hpc_compose_bin: config.hpc_compose_bin.clone(),
            ssh_bin: config.ssh_bin.clone(),
            terminal: config.terminal.clone(),
            notifications: config.notifications.clone(),
        }
    }
}

/// One tracked project entry persisted in `projects.toml`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TrackedProject {
    /// Short display alias shown in menus and job cards.
    pub alias: String,
    /// Local directory containing the project's Compose files.
    pub project_root: PathBuf,
    /// Optional explicit Compose filename or relative path.
    #[serde(default)]
    pub compose_file: Option<String>,
    /// Optional cluster settings profile passed via `--profile`.
    #[serde(default)]
    pub profile: Option<String>,
    /// Optional SSH destination passed via `--remote`.
    #[serde(default)]
    pub remote: Option<String>,
    /// Whether Slurm email alerts are configured on this cluster target.
    #[serde(default)]
    pub notify_email_configured: bool,
}

impl TrackedProject {
    /// The configured Compose file, `None` when unset or blank.
    #[must_use]
    pub fn configured_compose_file(&self) -> Option<&str> {
        self.compose_file
            .as_deref()
            .filter(|f| !f.trim().is_empty())
    }

    /// Identity of this project (root, Compose file, profile, remote host);
    /// see [`crate::snapshot::project_identity_key`]. The alias is a display
    /// name only and may repeat.
    #[must_use]
    pub fn identity_key(&self) -> String {
        crate::keys::project_identity_key(
            &self.project_root.display().to_string(),
            self.configured_compose_file(),
            self.profile.as_deref(),
            self.remote.as_deref(),
        )
    }
}

/// Registry of tracked projects loaded from `projects.toml`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct ProjectsRegistry {
    /// Tracked project entries polled by `hpc-compose-bar poll`.
    #[serde(default)]
    pub projects: Vec<TrackedProject>,
}

impl ProjectsRegistry {
    /// Aliases that more than one entry uses. Each entry is still tracked on
    /// its own (by [`TrackedProject::identity_key`]); the alias only fails
    /// to tell them apart in menus and alerts.
    #[must_use]
    pub fn duplicate_aliases(&self) -> BTreeSet<String> {
        let mut seen = BTreeSet::new();
        self.projects
            .iter()
            .filter(|p| !seen.insert(p.alias.as_str()))
            .map(|p| p.alias.clone())
            .collect()
    }
}

/// Resolves the default state directory (`HPC_COMPOSE_BAR_STATE_DIR`,
/// `XDG_STATE_HOME/hpc-compose-bar`, or `~/.local/state/hpc-compose-bar`).
pub fn default_state_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("HPC_COMPOSE_BAR_STATE_DIR")
        && !dir.trim().is_empty()
    {
        return PathBuf::from(dir);
    }
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg).join("hpc-compose-bar");
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join(".local/state/hpc-compose-bar")
}

/// Resolves the default config directory (`HPC_COMPOSE_BAR_CONFIG_DIR`,
/// `XDG_CONFIG_HOME/hpc-compose-bar`, or `~/.config/hpc-compose-bar`).
pub fn default_config_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("HPC_COMPOSE_BAR_CONFIG_DIR")
        && !dir.trim().is_empty()
    {
        return PathBuf::from(dir);
    }
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg).join("hpc-compose-bar");
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join(".config/hpc-compose-bar")
}

/// Returns `true` when `value` is a strict 24-hour `HH:MM` wall-clock time
/// (`00:00`..=`23:59`).
#[must_use]
pub fn is_valid_hhmm(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 5 || bytes[2] != b':' {
        return false;
    }
    if !bytes[0].is_ascii_digit()
        || !bytes[1].is_ascii_digit()
        || !bytes[3].is_ascii_digit()
        || !bytes[4].is_ascii_digit()
    {
        return false;
    }
    let hh = (bytes[0] - b'0') * 10 + (bytes[1] - b'0');
    let mm = (bytes[3] - b'0') * 10 + (bytes[4] - b'0');
    hh < 24 && mm < 60
}

/// Validates an outbound `ntfy_url` sink: must be an `https://` URL with a
/// non-empty host and no whitespace or control characters.
pub fn validate_ntfy_url(url: &str) -> Result<()> {
    let Some(rest) = url.strip_prefix("https://") else {
        bail!("invalid notifications.ntfy_url '{url}': must start with https://");
    };
    let host = rest.split('/').next().unwrap_or("");
    if host.is_empty() || url.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        bail!(
            "invalid notifications.ntfy_url '{url}': must be an https:// URL with a host and no whitespace or control characters"
        );
    }
    Ok(())
}

/// Validates semantic constraints on a parsed [`BarConfig`] so invalid
/// `quiet_hours` or `ntfy_url` entries fail loudly instead of being silently
/// ignored at dispatch time.
pub fn validate_config(cfg: &BarConfig) -> Result<()> {
    if !is_valid_hhmm(&cfg.quiet_hours.start) {
        bail!(
            "invalid quiet_hours.start '{}': expected HH:MM (00:00..23:59)",
            cfg.quiet_hours.start
        );
    }
    if !is_valid_hhmm(&cfg.quiet_hours.end) {
        bail!(
            "invalid quiet_hours.end '{}': expected HH:MM (00:00..23:59)",
            cfg.quiet_hours.end
        );
    }
    if let Some(url) = cfg.notifications.ntfy_url.as_deref() {
        validate_ntfy_url(url)?;
    }
    Ok(())
}

const CONFIG_ROOT_KEYS: &[&str] = &[
    "poll_interval_seconds",
    "glance_mode",
    "pet_enabled",
    "keepalive_policy",
    "quiet_hours",
    "hpc_compose_bin",
    "ssh_bin",
    "terminal",
    "notifications",
];
const KEEPALIVE_ALL_KEYS: &[&str] = &["mode", "cap_hours"];
const KEEPALIVE_MODE_ONLY_KEYS: &[&str] = &["mode"];
const QUIET_HOURS_KEYS: &[&str] = &["enabled", "start", "end"];
const NOTIFICATIONS_KEYS: &[&str] = &[
    "macos",
    "terminal",
    "linux_notify",
    "ntfy_url",
    "shell_hook",
];
const PROJECTS_ROOT_KEYS: &[&str] = &["projects"];
const PROJECT_ENTRY_KEYS: &[&str] = &[
    "alias",
    "project_root",
    "compose_file",
    "profile",
    "remote",
    "notify_email_configured",
];

/// Default Compose filenames searched by `hpc-compose-bar add` when
/// `--compose-file` is omitted, matching `hpc-compose`'s discovery order.
pub const COMPOSE_FILE_CANDIDATES: &[&str] = &[
    "hpc-compose.yaml",
    "hpc-compose.yml",
    "compose.yaml",
    "compose.yml",
];

/// Inputs for registering a project in `projects.toml` via `hpc-compose-bar add`.
#[derive(Debug, Clone, Default)]
pub struct AddProjectOptions {
    /// Directory containing the project's Compose file.
    pub path: PathBuf,
    /// Optional explicit display alias (defaults to sanitized directory name).
    pub alias: Option<String>,
    /// Optional explicit Compose filename or path (auto-discovered if omitted).
    pub compose_file: Option<String>,
    /// Optional cluster settings profile (`--profile`).
    pub profile: Option<String>,
    /// Optional SSH login host (`--remote`).
    pub remote: Option<String>,
    /// Preview the entry without writing `projects.toml`.
    pub dry_run: bool,
}

/// Outcome of [`add_project`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddProjectOutcome {
    /// A new `[[projects]]` block was appended to `projects.toml`.
    Added {
        /// Newly registered project record.
        project: TrackedProject,
        /// Path to the updated `projects.toml`.
        projects_path: PathBuf,
    },
    /// A project with the same identity is already present in `projects.toml`.
    AlreadyTracked {
        /// Alias of the already-registered project entry.
        existing_alias: String,
        /// Path to the existing `projects.toml`.
        projects_path: PathBuf,
    },
    /// `--dry-run` preview of the TOML block that would be appended.
    DryRun {
        /// Candidate project record that would be registered.
        project: TrackedProject,
        /// Rendered `[[projects]]` TOML snippet.
        entry_toml: String,
        /// Target `projects.toml` path that would be written.
        projects_path: PathBuf,
    },
}

/// Optimal string alignment (Damerau-Levenshtein) edit distance for typo hints.
fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let (m, n) = (a.len(), b.len());
    if m == 0 {
        return n;
    }
    if n == 0 {
        return m;
    }
    let mut dp = vec![vec![0usize; n + 1]; m + 1];
    for (i, row) in dp.iter_mut().enumerate() {
        row[0] = i;
    }
    for (j, cell) in dp[0].iter_mut().enumerate() {
        *cell = j;
    }
    for i in 1..=m {
        for j in 1..=n {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut best = (dp[i - 1][j] + 1)
                .min(dp[i][j - 1] + 1)
                .min(dp[i - 1][j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                best = best.min(dp[i - 2][j - 2] + 1);
            }
            dp[i][j] = best;
        }
    }
    dp[m][n]
}

fn closest_valid_key<'a>(unknown: &str, allowed: &[&'a str]) -> Option<&'a str> {
    let max_dist = (unknown.chars().count() / 2).clamp(2, 5);
    let mut best = allowed
        .iter()
        .copied()
        .map(|candidate| (edit_distance(unknown, candidate), candidate))
        .filter(|(dist, _)| *dist <= max_dist)
        .min_by_key(|(dist, candidate)| (*dist, *candidate))
        .map(|(_, candidate)| candidate);
    if best.is_none() && unknown.len() >= 3 {
        let lower = unknown.to_ascii_lowercase();
        best = allowed
            .iter()
            .copied()
            .filter(|candidate| candidate.starts_with(&lower) || lower.starts_with(candidate))
            .min_by_key(|candidate| (candidate.len().abs_diff(lower.len()), *candidate));
    }
    best
}

fn validate_table_keys(table: &toml::Table, section: &str, allowed: &[&str]) -> Result<()> {
    for key in table.keys() {
        if !allowed.contains(&key.as_str()) {
            let clean = crate::sanitize::sanitize_remote_text(key);
            if let Some(suggestion) = closest_valid_key(key, allowed) {
                bail!("unknown key '{clean}' in {section} (did you mean '{suggestion}'?)");
            }
            bail!(
                "unknown key '{clean}' in {section}; valid keys: {}",
                allowed.join(", ")
            );
        }
    }
    Ok(())
}

fn validate_config_raw_keys(raw: &str) -> Result<()> {
    let table: toml::Table = toml::from_str(raw)?;
    validate_table_keys(&table, "config.toml", CONFIG_ROOT_KEYS)?;
    if let Some(kp) = table
        .get("keepalive_policy")
        .and_then(toml::Value::as_table)
    {
        let allowed = match kp.get("mode").and_then(toml::Value::as_str) {
            Some("manual" | "while_jobs_active") => KEEPALIVE_MODE_ONLY_KEYS,
            _ => KEEPALIVE_ALL_KEYS,
        };
        validate_table_keys(kp, "[keepalive_policy]", allowed)?;
    }
    if let Some(qh) = table.get("quiet_hours").and_then(toml::Value::as_table) {
        validate_table_keys(qh, "[quiet_hours]", QUIET_HOURS_KEYS)?;
    }
    if let Some(notif) = table.get("notifications").and_then(toml::Value::as_table) {
        validate_table_keys(notif, "[notifications]", NOTIFICATIONS_KEYS)?;
    }
    Ok(())
}

fn validate_projects_raw_keys(raw: &str) -> Result<()> {
    let table: toml::Table = toml::from_str(raw)?;
    validate_table_keys(&table, "projects.toml", PROJECTS_ROOT_KEYS)?;
    if let Some(projects) = table.get("projects").and_then(toml::Value::as_array) {
        for (idx, item) in projects.iter().enumerate() {
            if let Some(entry) = item.as_table() {
                validate_table_keys(entry, &format!("projects[{idx}]"), PROJECT_ENTRY_KEYS)?;
            }
        }
    }
    Ok(())
}

/// Returns a fully commented default `config.toml` suitable for saving to
/// `~/.config/hpc-compose-bar/config.toml` (`hpc-compose-bar config --print-defaults`).
#[must_use]
pub fn default_config_toml() -> &'static str {
    r#"# hpc-compose-bar configuration (~/.config/hpc-compose-bar/config.toml)
# Every key shown below matches the built-in defaults unless commented out.

# Seconds between automatic background polls while at least one job is active.
poll_interval_seconds = 30

# Status-line density for `render tmux|swiftbar|waybar`: "counts", "worst", or "icon".
glance_mode = "counts"

# Show Batch the lynx instead of the GPU waveform in status lines and Linux tray.
pet_enabled = false

# Executable name or absolute path of the core `hpc-compose` CLI.
hpc_compose_bin = "hpc-compose"

# Executable name or absolute path of OpenSSH (`ssh -O check` 0-packet guard).
ssh_bin = "ssh"

# Optional terminal program for `hpc-compose-bar open` hand-offs.
# Examples: "Terminal.app", "iTerm2", "ghostty", "kitty", "wezterm", "alacritty".
# terminal = "Terminal.app"

# Controls automatic polling of remote SSH clusters (never prompts for 2FA):
#   mode = "while_jobs_active"  - poll remote clusters only while a job is active (default)
#   mode = "manual"             - never poll remote clusters automatically (`poll --manual` only)
#   mode = "cap_hours"          - poll for up to `cap_hours` after an SSH session opens
[keepalive_policy]
mode = "while_jobs_active"
# cap_hours = 8

# Local wall-clock quiet hours (24-hour HH:MM). Non-urgent alerts (completions,
# degradations, recoveries, sign-in notices) wait until quiet hours end; urgent
# failures always alert immediately.
[quiet_hours]
enabled = true
start = "22:00"
end = "07:00"

# Outbound notification sinks for alert transitions.
# Note: the macOS menu bar app posts native banners from snapshot.json directly
# and runs polls with `--no-desktop-notify` so desktop banners never duplicate.
[notifications]
# macOS desktop notifications via `terminal-notifier` / `osascript` for CLI polls.
macos = false
# Terminal multiplexer message via `tmux display-message`.
terminal = false
# Linux desktop notifications via `notify-send` (off by default).
linux_notify = false
# Optional https:// ntfy push endpoint (sent via `curl --config -`, never in argv).
# ntfy_url = "https://ntfy.sh/your-private-topic"
# Optional argv-only local command receiving alert JSON on stdin (never `sh -c`).
# shell_hook = ["/usr/local/bin/my-alert-hook", "--source", "hpc-compose-bar"]
"#
}

/// Loads and validates `config.toml` from `dir`, returning defaults when absent.
pub fn load_config(dir: &Path) -> Result<BarConfig> {
    let path = dir.join("config.toml");
    if !path.is_file() {
        return Ok(BarConfig::default());
    }
    let raw = fs::read_to_string(&path)
        .with_context(|| format!("failed to read config {}", path.display()))?;
    validate_config_raw_keys(&raw)
        .with_context(|| format!("invalid config in {}", path.display()))?;
    let cfg: BarConfig =
        toml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))?;
    validate_config(&cfg).with_context(|| format!("invalid config in {}", path.display()))?;
    Ok(cfg)
}

/// Reads `projects.toml`. An entry identical to an earlier one (same root,
/// Compose file, profile, and remote host) is dropped, since polling it
/// twice can only list the same jobs twice; a warning on stderr names it.
/// Entries that only share an alias are kept, with a warning to rename one.
pub fn load_projects(dir: &Path) -> Result<ProjectsRegistry> {
    let path = dir.join("projects.toml");
    if !path.is_file() {
        return Ok(ProjectsRegistry::default());
    }
    let raw = fs::read_to_string(&path)
        .with_context(|| format!("failed to read projects {}", path.display()))?;
    validate_projects_raw_keys(&raw)
        .with_context(|| format!("invalid projects config in {}", path.display()))?;
    let mut registry: ProjectsRegistry =
        toml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))?;
    let mut identities = BTreeSet::new();
    registry.projects.retain(|project| {
        let unique = identities.insert(project.identity_key());
        if !unique {
            eprintln!(
                "hpc-compose-bar: {}: ignoring a second entry for project '{}' with the same project_root, compose_file, profile, and remote",
                path.display(),
                crate::sanitize::sanitize_remote_text(&project.alias)
            );
        }
        unique
    });
    for alias in registry.duplicate_aliases() {
        eprintln!(
            "hpc-compose-bar: {}: alias '{}' names more than one project; each is tracked separately, but menus and alerts cannot tell them apart until one is renamed",
            path.display(),
            crate::sanitize::sanitize_remote_text(&alias)
        );
    }
    Ok(registry)
}

/// Derives a safe default project alias from a canonical directory path.
#[must_use]
pub fn derive_default_alias(project_root: &Path) -> String {
    let raw = project_root
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    if crate::sanitize::validate_safe_ident("alias", raw).is_ok() {
        return raw.to_string();
    }
    let mut sanitized: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '-'
            }
        })
        .collect();
    while sanitized.contains("..") {
        sanitized = sanitized.replace("..", "-");
    }
    while sanitized.contains("--") {
        sanitized = sanitized.replace("--", "-");
    }
    let trimmed = sanitized
        .trim_start_matches(|ch: char| !ch.is_ascii_alphanumeric())
        .trim_end_matches('-');
    if !trimmed.is_empty() && crate::sanitize::validate_safe_ident("alias", trimmed).is_ok() {
        trimmed.to_string()
    } else {
        "project".to_string()
    }
}

/// Finds the first standard Compose spec present in `project_root`.
#[must_use]
pub fn discover_compose_file(project_root: &Path) -> Option<&'static str> {
    COMPOSE_FILE_CANDIDATES
        .iter()
        .copied()
        .find(|candidate| project_root.join(candidate).is_file())
}

fn validate_compose_file_arg(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("invalid compose_file: value must not be empty");
    }
    if trimmed
        .chars()
        .any(|ch| ch.is_control() || crate::sanitize::is_bidi_control(ch))
    {
        bail!("invalid compose_file '{trimmed}': must not contain control characters");
    }
    if trimmed.starts_with('-') {
        bail!("invalid compose_file '{trimmed}': must not start with '-'");
    }
    Ok(trimmed.to_string())
}

/// Formats one [`TrackedProject`] as a clean `[[projects]]` TOML entry.
#[must_use]
pub fn format_project_toml_entry(project: &TrackedProject) -> String {
    let quote = |value: &str| toml::Value::String(value.to_string()).to_string();
    let mut out = String::from("[[projects]]\n");
    out.push_str(&format!("alias = {}\n", quote(&project.alias)));
    out.push_str(&format!(
        "project_root = {}\n",
        quote(&project.project_root.display().to_string())
    ));
    if let Some(compose_file) = project.configured_compose_file() {
        out.push_str(&format!("compose_file = {}\n", quote(compose_file)));
    }
    if let Some(profile) = project.profile.as_deref() {
        out.push_str(&format!("profile = {}\n", quote(profile)));
    }
    if let Some(remote) = project.remote.as_deref() {
        out.push_str(&format!("remote = {}\n", quote(remote)));
    }
    if project.notify_email_configured {
        out.push_str("notify_email_configured = true\n");
    }
    out
}

/// Validates and registers a project in `<cfg_dir>/projects.toml`.
///
/// Loads the existing `projects.toml` first so malformed files fail loudly
/// instead of being clobbered. Duplicate project identities (matching
/// `project_root`, `compose_file`, `profile`, and `remote`) return
/// [`AddProjectOutcome::AlreadyTracked`] without rewriting disk.
pub fn add_project(cfg_dir: &Path, options: &AddProjectOptions) -> Result<AddProjectOutcome> {
    if !options.path.exists() {
        bail!(
            "project directory '{}' does not exist",
            options.path.display()
        );
    }
    if !options.path.is_dir() {
        bail!(
            "project path '{}' is not a directory",
            options.path.display()
        );
    }
    let project_root = fs::canonicalize(&options.path).with_context(|| {
        format!(
            "failed to canonicalize project directory {}",
            options.path.display()
        )
    })?;

    let alias = match options.alias.as_deref() {
        Some(explicit) => crate::sanitize::validate_safe_ident("alias", explicit)?.to_string(),
        None => derive_default_alias(&project_root),
    };
    let profile = match options.profile.as_deref() {
        Some(explicit) => {
            Some(crate::sanitize::validate_safe_ident("profile", explicit)?.to_string())
        }
        None => None,
    };
    let remote = match options.remote.as_deref() {
        Some(explicit) => Some(crate::sanitize::validate_remote_host(explicit)?.to_string()),
        None => None,
    };

    let compose_file = match options.compose_file.as_deref() {
        Some(explicit) => {
            let validated = validate_compose_file_arg(explicit)?;
            let candidate_path = if Path::new(&validated).is_absolute() {
                PathBuf::from(&validated)
            } else {
                project_root.join(&validated)
            };
            if !candidate_path.is_file() {
                bail!(
                    "compose file '{}' does not exist in {}",
                    validated,
                    project_root.display()
                );
            }
            validated
        }
        None => match discover_compose_file(&project_root) {
            Some(found) => found.to_string(),
            None => bail!(
                "no compose file found in {} (checked {}); pass --compose-file <FILE> to specify one",
                project_root.display(),
                COMPOSE_FILE_CANDIDATES.join(", ")
            ),
        },
    };

    // Load existing projects first so malformed TOML is never silently overwritten.
    let registry = load_projects(cfg_dir)?;
    let projects_path = cfg_dir.join("projects.toml");
    let candidate = TrackedProject {
        alias,
        project_root,
        compose_file: Some(compose_file),
        profile,
        remote,
        notify_email_configured: false,
    };
    let candidate_identity = candidate.identity_key();

    if let Some(existing) = registry.projects.iter().find(|existing| {
        if existing.identity_key() == candidate_identity {
            return true;
        }
        if existing.profile != candidate.profile || existing.remote != candidate.remote {
            return false;
        }
        let Ok(canonical_existing_root) = fs::canonicalize(&existing.project_root) else {
            return false;
        };
        if canonical_existing_root != candidate.project_root {
            return false;
        }
        let existing_effective_compose = existing
            .configured_compose_file()
            .or_else(|| discover_compose_file(&canonical_existing_root));
        if existing_effective_compose == candidate.configured_compose_file() {
            return true;
        }
        existing_effective_compose
            .zip(candidate.configured_compose_file())
            .is_some_and(|(a, b)| {
                fs::canonicalize(canonical_existing_root.join(a)).ok()
                    == fs::canonicalize(candidate.project_root.join(b)).ok()
            })
    }) {
        return Ok(AddProjectOutcome::AlreadyTracked {
            existing_alias: existing.alias.clone(),
            projects_path,
        });
    }

    let entry_toml = format_project_toml_entry(&candidate);
    if options.dry_run {
        return Ok(AddProjectOutcome::DryRun {
            project: candidate,
            entry_toml,
            projects_path,
        });
    }

    let existing_raw = if projects_path.is_file() {
        fs::read_to_string(&projects_path)
            .with_context(|| format!("failed to read {}", projects_path.display()))?
    } else {
        String::new()
    };
    let updated = if existing_raw.trim().is_empty() {
        entry_toml
    } else {
        let mut buf = existing_raw;
        if !buf.ends_with('\n') {
            buf.push('\n');
        }
        if !buf.ends_with("\n\n") {
            buf.push('\n');
        }
        buf.push_str(&entry_toml);
        buf
    };

    validate_projects_raw_keys(&updated)
        .context("internal error: generated projects.toml failed key validation")?;
    let _: ProjectsRegistry = toml::from_str(&updated)
        .context("internal error: generated projects.toml failed TOML parse")?;

    crate::fs_lock::write_private_atomic(cfg_dir, "projects.toml", updated.as_bytes())?;
    // Verify the persisted file parses cleanly via the production loader.
    let _ = load_projects(cfg_dir)?;

    Ok(AddProjectOutcome::Added {
        project: candidate,
        projects_path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_config_validates_quiet_hours_and_ntfy_url() {
        let tmp = tempfile::tempdir().unwrap();
        // Default / valid config passes.
        fs::write(
            tmp.path().join("config.toml"),
            r#"
[quiet_hours]
enabled = true
start = "22:00"
end = "07:00"

[notifications]
ntfy_url = "https://ntfy.example/private-topic"
"#,
        )
        .unwrap();
        let cfg = load_config(tmp.path()).unwrap();
        assert_eq!(cfg.quiet_hours.start, "22:00");
        assert_eq!(
            cfg.notifications.ntfy_url.as_deref(),
            Some("https://ntfy.example/private-topic")
        );

        // Invalid quiet_hours rejected.
        for bad in ["24:00", "23:60", "7:00", "not-a-time", "99:99"] {
            fs::write(
                tmp.path().join("config.toml"),
                format!("[quiet_hours]\nenabled = true\nstart = {bad:?}\nend = \"07:00\"\n"),
            )
            .unwrap();
            let err = load_config(tmp.path()).unwrap_err().to_string();
            assert!(err.contains("invalid config"), "{bad}: {err}");
        }

        // Invalid ntfy_url rejected.
        for bad_url in [
            "http://ntfy.example/topic",
            "https://",
            "https:///topic",
            "https://ntfy.example/my topic",
            "https://ntfy.example/topic\nX-Evil: 1",
        ] {
            fs::write(
                tmp.path().join("config.toml"),
                format!("[notifications]\nntfy_url = {bad_url:?}\n"),
            )
            .unwrap();
            assert!(load_config(tmp.path()).is_err(), "{bad_url:?}");
        }
    }

    #[test]
    fn load_config_and_projects_reject_unknown_keys_with_typo_suggestions() {
        let tmp = tempfile::tempdir().unwrap();

        fs::write(
            tmp.path().join("config.toml"),
            "poll_intervall_seconds = 5\n",
        )
        .unwrap();
        let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
        assert!(err.contains("poll_intervall_seconds"), "{err}");
        assert!(
            err.contains("did you mean 'poll_interval_seconds'"),
            "{err}"
        );

        fs::write(
            tmp.path().join("config.toml"),
            "[notification]\nmacos = true\n",
        )
        .unwrap();
        let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
        assert!(err.contains("notification"), "{err}");
        assert!(err.contains("did you mean 'notifications'"), "{err}");

        fs::write(
            tmp.path().join("config.toml"),
            "[quiet_hours]\nenabeld = false\nstart = \"22:00\"\nend = \"07:00\"\n",
        )
        .unwrap();
        let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
        assert!(err.contains("enabeld"), "{err}");
        assert!(err.contains("did you mean 'enabled'"), "{err}");

        fs::write(
            tmp.path().join("config.toml"),
            "[notifications]\nntfy = \"https://ntfy.example/topic\"\n",
        )
        .unwrap();
        let err = format!("{:#}", load_config(tmp.path()).unwrap_err());
        assert!(err.contains("ntfy"), "{err}");
        assert!(err.contains("did you mean 'ntfy_url'"), "{err}");

        fs::write(
            tmp.path().join("config.toml"),
            "[keepalive_policy]\nmode = \"manual\"\ncap_hours = 4\n",
        )
        .unwrap();
        assert!(load_config(tmp.path()).is_err());

        fs::write(
            tmp.path().join("projects.toml"),
            "[[projects]]\nalias = \"a\"\nproject_root = \"/tmp\"\ncompose_fil = \"compose.yaml\"\n",
        )
        .unwrap();
        let err = format!("{:#}", load_projects(tmp.path()).unwrap_err());
        assert!(err.contains("compose_fil"), "{err}");
        assert!(err.contains("did you mean 'compose_file'"), "{err}");

        fs::write(
            tmp.path().join("projects.toml"),
            "[[project]]\nalias = \"a\"\nproject_root = \"/tmp\"\n",
        )
        .unwrap();
        let err = format!("{:#}", load_projects(tmp.path()).unwrap_err());
        assert!(err.contains("project"), "{err}");
        assert!(err.contains("did you mean 'projects'"), "{err}");
    }

    #[test]
    fn default_config_toml_parses_to_default_and_documents_all_sections() {
        let tmp = tempfile::tempdir().unwrap();
        let rendered = default_config_toml();
        for required in [
            "poll_interval_seconds",
            "glance_mode",
            "pet_enabled",
            "hpc_compose_bin",
            "ssh_bin",
            "terminal",
            "keepalive_policy",
            "quiet_hours",
            "notifications",
            "macos",
            "linux_notify",
            "ntfy_url",
            "shell_hook",
        ] {
            assert!(
                rendered.contains(required),
                "missing {required} in default config"
            );
        }
        fs::write(tmp.path().join("config.toml"), rendered).unwrap();
        let parsed = load_config(tmp.path()).unwrap();
        assert_eq!(parsed, BarConfig::default());
    }

    #[test]
    fn derive_default_alias_sanitizes_directory_names() {
        assert_eq!(derive_default_alias(Path::new("/work/train")), "train");
        assert_eq!(
            derive_default_alias(Path::new("/work/my project!")),
            "my-project"
        );
        assert_eq!(derive_default_alias(Path::new("/work/.hidden")), "hidden");
        assert_eq!(derive_default_alias(Path::new("/work/foo..bar")), "foo-bar");
        assert_eq!(derive_default_alias(Path::new("/work/---")), "project");
        assert_eq!(derive_default_alias(Path::new("/")), "project");
    }

    #[test]
    fn partial_quiet_hours_table_uses_default_fields() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("config.toml"),
            "[quiet_hours]\nenabled = false\n",
        )
        .unwrap();
        let cfg = load_config(tmp.path()).unwrap();
        assert!(!cfg.quiet_hours.enabled);
        assert_eq!(cfg.quiet_hours.start, "22:00");
        assert_eq!(cfg.quiet_hours.end, "07:00");

        fs::write(
            tmp.path().join("config.toml"),
            "[quiet_hours]\nstart = \"23:30\"\n",
        )
        .unwrap();
        let cfg2 = load_config(tmp.path()).unwrap();
        assert!(cfg2.quiet_hours.enabled);
        assert_eq!(cfg2.quiet_hours.start, "23:30");
        assert_eq!(cfg2.quiet_hours.end, "07:00");
    }

    #[test]
    fn add_project_deduplicates_against_existing_entry_without_compose_file() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_dir = tmp.path().join("cfg");
        let proj = tmp.path().join("my-proj");
        fs::create_dir_all(&cfg_dir).unwrap();
        fs::create_dir_all(&proj).unwrap();
        fs::write(proj.join("compose.yaml"), "services: {}\n").unwrap();
        let projects_toml = format!(
            "[[projects]]\nalias = \"existing\"\nproject_root = {:?}\n",
            proj.display().to_string()
        );
        fs::write(cfg_dir.join("projects.toml"), &projects_toml).unwrap();

        let outcome = add_project(
            &cfg_dir,
            &AddProjectOptions {
                path: proj.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            outcome,
            AddProjectOutcome::AlreadyTracked {
                existing_alias: "existing".to_string(),
                projects_path: cfg_dir.join("projects.toml"),
            }
        );
        // projects.toml was not rewritten with a duplicate entry.
        assert_eq!(
            fs::read_to_string(cfg_dir.join("projects.toml")).unwrap(),
            projects_toml
        );
    }

    #[test]
    fn default_state_and_config_dirs_follow_env_precedence() {
        let saved: Vec<(&str, Option<String>)> = [
            "HPC_COMPOSE_BAR_STATE_DIR",
            "XDG_STATE_HOME",
            "HPC_COMPOSE_BAR_CONFIG_DIR",
            "XDG_CONFIG_HOME",
            "HOME",
        ]
        .into_iter()
        .map(|k| (k, std::env::var(k).ok()))
        .collect();

        // SAFETY: nextest runs each unit test in its own process; we restore all vars below.
        unsafe {
            std::env::set_var("HOME", "/tmp/bar-test-home");
            std::env::set_var("HPC_COMPOSE_BAR_STATE_DIR", "/tmp/explicit-state");
            std::env::set_var("HPC_COMPOSE_BAR_CONFIG_DIR", "/tmp/explicit-cfg");
        }
        assert_eq!(default_state_dir(), PathBuf::from("/tmp/explicit-state"));
        assert_eq!(default_config_dir(), PathBuf::from("/tmp/explicit-cfg"));

        unsafe {
            std::env::remove_var("HPC_COMPOSE_BAR_STATE_DIR");
            std::env::remove_var("HPC_COMPOSE_BAR_CONFIG_DIR");
            std::env::set_var("XDG_STATE_HOME", "/tmp/xdg-state");
            std::env::set_var("XDG_CONFIG_HOME", "/tmp/xdg-cfg");
        }
        assert_eq!(
            default_state_dir(),
            PathBuf::from("/tmp/xdg-state/hpc-compose-bar")
        );
        assert_eq!(
            default_config_dir(),
            PathBuf::from("/tmp/xdg-cfg/hpc-compose-bar")
        );

        unsafe {
            std::env::remove_var("XDG_STATE_HOME");
            std::env::remove_var("XDG_CONFIG_HOME");
        }
        assert_eq!(
            default_state_dir(),
            PathBuf::from("/tmp/bar-test-home/.local/state/hpc-compose-bar")
        );
        assert_eq!(
            default_config_dir(),
            PathBuf::from("/tmp/bar-test-home/.config/hpc-compose-bar")
        );

        unsafe {
            for (k, v) in saved {
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }
    }

    #[test]
    fn config_validation_raw_keys_edit_distance_and_projects_dedup_edges() {
        // `is_valid_hhmm` rejects malformed strings and `validate_config` checks `quiet_hours.end`.
        assert!(!is_valid_hhmm("9:00"));
        assert!(!is_valid_hhmm("ab:cd"));
        let mut bad_end = BarConfig::default();
        bad_end.quiet_hours.end = "25:99".to_string();
        assert!(
            validate_config(&bad_end)
                .unwrap_err()
                .to_string()
                .contains("quiet_hours.end")
        );

        // `edit_distance` empty-string base cases.
        assert_eq!(edit_distance("", "abc"), 3);
        assert_eq!(edit_distance("abc", ""), 3);

        // `validate_config_raw_keys` allows `cap_hours` for non-manual/non-while_jobs_active mode.
        assert!(
            validate_config_raw_keys("[keepalive_policy]\nmode = \"until_cap\"\ncap_hours = 4\n")
                .is_ok()
        );
        // `validate_projects_raw_keys` tolerates non-table items in raw check before serde rejects.
        assert!(validate_projects_raw_keys("projects = [\"not-a-table\"]\n").is_ok());

        // `load_projects` deduplicates identical project identities and warns on duplicate aliases.
        let tmp = tempfile::tempdir().unwrap();
        let proj_a = tmp.path().join("proj-a");
        let proj_b = tmp.path().join("proj-b");
        fs::create_dir_all(&proj_a).unwrap();
        fs::create_dir_all(&proj_b).unwrap();
        fs::write(
            tmp.path().join("projects.toml"),
            format!(
                concat!(
                    "[[projects]]\nalias = \"shared\"\nproject_root = {:?}\n\n",
                    "[[projects]]\nalias = \"shared\"\nproject_root = {:?}\n\n",
                    "[[projects]]\nalias = \"shared\"\nproject_root = {:?}\n",
                ),
                proj_a.display().to_string(),
                proj_a.display().to_string(),
                proj_b.display().to_string(),
            ),
        )
        .unwrap();
        let reg = load_projects(tmp.path()).unwrap();
        assert_eq!(reg.projects.len(), 2);
        assert_eq!(reg.duplicate_aliases().len(), 1);

        // `validate_compose_file_arg` rejects empty, control/bidi, and leading `-`.
        assert!(validate_compose_file_arg("   ").is_err());
        assert!(validate_compose_file_arg("compose\u{202E}.yaml").is_err());
        assert!(validate_compose_file_arg("-evil.yaml").is_err());

        // `format_project_entry` emits `compose_file` and `notify_email_configured = true`.
        let rendered = format_project_toml_entry(&TrackedProject {
            alias: "demo".into(),
            project_root: proj_a.clone(),
            compose_file: Some("train.yaml".into()),
            profile: Some("gpu".into()),
            remote: Some("login.example.edu".into()),
            notify_email_configured: true,
        });
        assert!(rendered.contains("compose_file = \"train.yaml\""));
        assert!(rendered.contains("notify_email_configured = true"));
    }

    #[test]
    fn add_project_handles_absolute_compose_file_missing_existing_root_canonical_dedup_and_append()
    {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_dir = tmp.path().join("cfg");
        let proj = tmp.path().join("proj");
        let proj2 = tmp.path().join("proj2");
        fs::create_dir_all(&cfg_dir).unwrap();
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&proj2).unwrap();
        let abs_spec = proj.join("custom.yaml");
        fs::write(&abs_spec, "services: {}\n").unwrap();
        fs::write(proj2.join("compose.yaml"), "services: {}\n").unwrap();

        // Seed projects.toml with: (1) a stale nonexistent root, (2) proj with `./custom.yaml`,
        // and NO trailing newline to test newline normalization when appending.
        fs::write(
            cfg_dir.join("projects.toml"),
            format!(
                concat!(
                    "[[projects]]\nalias = \"gone\"\nproject_root = {:?}\n\n",
                    "[[projects]]\nalias = \"proj\"\nproject_root = {:?}\ncompose_file = \"./custom.yaml\""
                ),
                tmp.path().join("does-not-exist").display().to_string(),
                proj.display().to_string(),
            ),
        )
        .unwrap();

        // Adding with absolute path pointing to the same canonical `custom.yaml` deduplicates.
        let dup = add_project(
            &cfg_dir,
            &AddProjectOptions {
                path: proj.clone(),
                compose_file: Some(abs_spec.display().to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(matches!(
            dup,
            AddProjectOutcome::AlreadyTracked { existing_alias, .. } if existing_alias == "proj"
        ));

        // Adding a new project appends cleanly with normalized blank line separation.
        let added = add_project(
            &cfg_dir,
            &AddProjectOptions {
                path: proj2.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(matches!(added, AddProjectOutcome::Added { .. }));
        let reg = load_projects(&cfg_dir).unwrap();
        assert_eq!(reg.projects.len(), 3);
    }

    #[test]
    fn effective_config_output_round_trips_all_bar_config_fields_as_json() {
        let cfg = BarConfig {
            poll_interval_seconds: 60,
            glance_mode: GlanceMode::Worst,
            pet_enabled: true,
            keepalive_policy: KeepalivePolicy::CapHours { cap_hours: 8 },
            quiet_hours: QuietHoursConfig {
                enabled: false,
                start: "23:30".to_string(),
                end: "06:15".to_string(),
            },
            hpc_compose_bin: "/opt/bin/hpc-compose".to_string(),
            ssh_bin: "/usr/bin/ssh".to_string(),
            terminal: Some("ghostty".to_string()),
            notifications: NotificationSinksConfig {
                macos: true,
                terminal: true,
                linux_notify: false,
                ntfy_url: Some("https://ntfy.example/topic".to_string()),
                shell_hook: Some(vec!["/usr/local/bin/hook".to_string()]),
            },
        };
        let path = Path::new("/tmp/cfg/config.toml");
        let output = EffectiveConfigOutput::from_config(path, &cfg);
        let json = serde_json::to_string_pretty(&output).unwrap();
        let decoded: EffectiveConfigOutput = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, output);
        assert_eq!(decoded.schema_version, CONFIG_SCHEMA_VERSION);
        assert_eq!(decoded.config_path, "/tmp/cfg/config.toml");
        assert_eq!(decoded.hpc_compose_bin, "/opt/bin/hpc-compose");
        assert_eq!(
            decoded.keepalive_policy,
            KeepalivePolicy::CapHours { cap_hours: 8 }
        );
    }
}
