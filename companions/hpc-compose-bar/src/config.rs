//! Configuration (`config.toml`) and tracked project registry (`projects.toml`)
//! for `hpc-compose-bar`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum GlanceMode {
    Icon,
    Worst,
    #[default]
    Counts,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum KeepalivePolicy {
    /// Never renew idle ControlPersist automatically; only poll when triggered manually.
    Manual,
    /// Poll only while at least one tracked job is active (non-terminal).
    #[default]
    WhileJobsActive,
    /// Cap automatic polling to `cap_hours` after the session was first observed.
    CapHours { cap_hours: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QuietHoursConfig {
    pub enabled: bool,
    /// Local wall-clock `HH:MM` start (e.g. `"22:00"`).
    pub start: String,
    /// Local wall-clock `HH:MM` end (e.g. `"07:00"`).
    pub end: String,
}

impl Default for QuietHoursConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            start: "22:00".to_string(),
            end: "07:00".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct NotificationSinksConfig {
    #[serde(default)]
    pub macos: bool,
    #[serde(default)]
    pub terminal: bool,
    #[serde(default)]
    pub linux_notify: bool,
    #[serde(default)]
    pub ntfy_url: Option<String>,
    #[serde(default)]
    pub shell_hook: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BarConfig {
    #[serde(default = "default_poll_interval")]
    pub poll_interval_seconds: u64,
    #[serde(default)]
    pub glance_mode: GlanceMode,
    /// Show Batch the lynx in the Linux tray and status lines (off by default).
    #[serde(default)]
    pub pet_enabled: bool,
    #[serde(default)]
    pub keepalive_policy: KeepalivePolicy,
    #[serde(default)]
    pub quiet_hours: QuietHoursConfig,
    #[serde(default = "default_hpc_compose_bin")]
    pub hpc_compose_bin: String,
    #[serde(default = "default_ssh_bin")]
    pub ssh_bin: String,
    #[serde(default)]
    pub terminal: Option<String>,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TrackedProject {
    pub alias: String,
    pub project_root: PathBuf,
    #[serde(default)]
    pub compose_file: Option<String>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub remote: Option<String>,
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
        crate::snapshot::project_identity_key(
            &self.project_root.display().to_string(),
            self.configured_compose_file(),
            self.profile.as_deref(),
            self.remote.as_deref(),
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ProjectsRegistry {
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

pub fn load_config(dir: &Path) -> Result<BarConfig> {
    let path = dir.join("config.toml");
    if !path.is_file() {
        return Ok(BarConfig::default());
    }
    let raw = fs::read_to_string(&path)
        .with_context(|| format!("failed to read config {}", path.display()))?;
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
}
