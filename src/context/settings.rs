//! Settings schema, resolved context models, validation, discovery, and I/O.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::spec::ResourceProfile;

use super::binaries::{
    BinaryOverrides, ResolvedBinaries, ResolvedValue, ValueSource, default_huggingface_cli_bin,
};

const SETTINGS_SCHEMA_VERSION: u32 = 1;
pub(super) const SETTINGS_RELATIVE_PATH: &str = ".hpc-compose/settings.toml";
const MIN_WATCH_REFRESH_MS: u64 = 100;
const MIN_WATCH_METRICS_REFRESH_MS: u64 = 500;

/// Cryptographic signing and container verification settings (`[defaults.trust]`
/// / `[profiles.<name>.trust]`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TrustSettings {
    /// Auto-sign exported run bundles and standalone artifacts when `true`.
    #[serde(default)]
    pub sign: Option<bool>,
    /// SSH signing key path or `"auto"` for smart key discovery.
    #[serde(default)]
    pub signing_key: Option<String>,
    /// Plain OpenSSH `.pub` key path or inline public key used by `--verify`.
    #[serde(default)]
    pub verify_key: Option<String>,
    /// OpenSSH `allowed_signers` file path used by `--verify`.
    #[serde(default)]
    pub allowed_signers: Option<String>,
    /// Plain `.pub` key / PEM key / `allowed_signers` path used for container verification.
    #[serde(default)]
    pub container_verify_key: Option<String>,
    /// Default container verification policy (`off`, `warn`, `blessed_base`, `blessed_only`).
    #[serde(default)]
    pub containers: Option<crate::trust::ContainerTrustPolicy>,
    /// Emit compute-node `sha256sum` checks of `.sqsh`/`.sif` artifacts before `srun`.
    #[serde(default)]
    pub verify_containers_at_launch: Option<bool>,
}

/// Cache path defaults in settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CacheSettings {
    /// Default cache root directory when `slurm.cache_dir` is omitted.
    #[serde(default)]
    pub dir: Option<String>,
    /// Directory enroot uses for its temporary extraction scratch
    /// (`ENROOT_TEMP_PATH`) during prepare-time image import. Defaults to
    /// `<cache_dir>/enroot/tmp` (on the shared cache); point it at fast
    /// node-local storage (e.g. `/tmp/$USER-hpc-compose-enroot`) when the shared
    /// cache filesystem causes `Stale file handle` errors during squashfs
    /// creation. The final image and layer cache stay under `cache_dir`.
    #[serde(default)]
    pub enroot_temp_dir: Option<String>,
}

/// Workspace lifecycle defaults in settings, consumed by the `workspace`
/// command group's hpc-workspace (`ws_find`/`ws_allocate`/`ws_extend`/
/// `ws_release`/`ws_list`) integration.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceSettings {
    /// Workspace name passed to the `ws_*` tools (for example
    /// `hpc-compose-cache`).
    #[serde(default)]
    pub name: Option<String>,
    /// Allocation/renewal duration in days for `ws_allocate` and the
    /// `ws_extend` default. Defaults to 30 at use sites when unset.
    #[serde(default)]
    pub duration_days: Option<u32>,
    /// Allocate a missing workspace automatically at submit time. Reserved for
    /// future submit-time workspace automation.
    #[serde(default)]
    pub auto_allocate: Option<bool>,
    /// Extend the workspace automatically at submit time when it would expire
    /// too soon. Reserved for future submit-time workspace automation.
    #[serde(default)]
    pub auto_extend: Option<bool>,
    /// Warn when fewer than this many days of workspace lifetime remain
    /// (default 7 at use sites). Reserved for future submit-time workspace
    /// automation.
    #[serde(default)]
    pub warn_days_left: Option<u32>,
    /// Extra buffer in days added on top of a job's expected queue+run time
    /// when deciding whether the workspace outlives the job (default 2 at use
    /// sites). Reserved for future submit-time workspace automation.
    #[serde(default)]
    pub queue_buffer_days: Option<u32>,
}

/// Workspace lifecycle settings after field-wise profile-over-defaults merge.
pub type ResolvedWorkspaceSettings = WorkspaceSettings;

/// Shared schema for `[defaults]` and `[profiles.<name>]` blocks in
/// `.hpc-compose/settings.toml`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SettingsLayer {
    /// Compose spec file path when `-f` / `--file` is omitted.
    #[serde(default)]
    pub compose_file: Option<String>,
    /// Ordered Compose spec overlay stack when `-f` / `--file` is omitted.
    /// Mutually exclusive with `compose_file` in the same settings block.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub compose_files: Vec<String>,
    /// `.env` files loaded before variable interpolation (profile entries are
    /// applied after shared defaults).
    #[serde(default)]
    pub env_files: Vec<String>,
    /// Literal interpolation variables (profile entries override shared defaults).
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Executable path overrides for Slurm and runtime tools.
    #[serde(default)]
    pub binaries: BinaryOverrides,
    /// Cache path and Enroot temp-dir configuration.
    #[serde(default)]
    pub cache: CacheSettings,
    /// hpc-workspace (`ws_*`) lifecycle settings for the `workspace` command
    /// group. A profile's `workspace` block overrides defaults per field.
    #[serde(default)]
    pub workspace: Option<WorkspaceSettings>,
    /// SSH login host used as the `up --remote` delegation destination and shown
    /// in connection hints. May be a bare host, a `~/.ssh/config` alias, or
    /// `user@host`. Used to open the connection.
    #[serde(default)]
    pub login_host: Option<String>,
    /// SSH username applied to a bare [`Self::login_host`] (or bare `--remote`
    /// host) so the `up --remote` destination becomes `user@host`. Overridden by
    /// an explicit `user@` and by `HPC_COMPOSE_REMOTE_USER`.
    #[serde(default)]
    pub login_user: Option<String>,
    /// Optional base directory on the login node under which `up --remote`
    /// stages the project (replaces `.hpc-compose-remote`).
    #[serde(default)]
    pub remote_dir: Option<String>,
    /// SSH options passed ahead of ControlMaster defaults
    /// (`HPC_COMPOSE_REMOTE_SSH_OPTS` still takes highest precedence).
    #[serde(default)]
    pub ssh_opts: Vec<String>,
    /// Path to the cluster capability profile TOML for this context (resolved
    /// relative to the settings base directory).
    #[serde(default)]
    pub cluster_profile: Option<String>,
    /// Cryptographic signing and container verification configuration.
    #[serde(default)]
    pub trust: Option<TrustSettings>,
}

/// Shared defaults block (`[defaults]`) in settings.
pub type SettingsDefaults = SettingsLayer;

/// Named profile block (`[profiles.<name>]`) in settings.
pub type SettingsProfile = SettingsLayer;

/// Watch TUI display preferences in settings.
///
/// Values are stored as primitives (parsed by the watch UI) so this lib type
/// stays decoupled from the binary's TUI enums. Environment variables and CLI
/// flags still take precedence over these defaults.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WatchSettings {
    /// Service ordering: `spec` or `triage`.
    #[serde(default)]
    pub sort: Option<String>,
    /// Wrap long log lines instead of truncating.
    #[serde(default)]
    pub wrap: Option<bool>,
    /// Scheduler/log refresh cadence in milliseconds.
    #[serde(default)]
    pub refresh_ms: Option<u64>,
    /// Metrics refresh cadence in milliseconds.
    #[serde(default)]
    pub metrics_refresh_ms: Option<u64>,
    /// Enable mouse capture (scroll-wheel log scrolling).
    #[serde(default)]
    pub mouse: Option<bool>,
}

/// `.hpc-compose/settings.toml` root schema.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// Settings file format version.
    #[serde(default = "default_settings_schema_version")]
    pub version: u32,
    /// Profile selected automatically when `--profile` is omitted.
    #[serde(default)]
    pub default_profile: Option<String>,
    /// Shared base configuration inherited by all profiles.
    #[serde(default)]
    pub defaults: SettingsDefaults,
    /// Named settings profiles keyed by profile name.
    #[serde(default)]
    pub profiles: BTreeMap<String, SettingsProfile>,
    /// Named Slurm resource profiles referenced from `slurm.resources`.
    #[serde(default)]
    pub resource_profiles: BTreeMap<String, ResourceProfile>,
    /// Default watch TUI preferences.
    #[serde(default)]
    pub watch: WatchSettings,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            version: SETTINGS_SCHEMA_VERSION,
            default_profile: None,
            defaults: SettingsDefaults::default(),
            profiles: BTreeMap::new(),
            resource_profiles: BTreeMap::new(),
            watch: WatchSettings::default(),
        }
    }
}

/// Collects the concrete values of interpolation variables resolved through
/// [`ValueSource::Secret`] for value-equality redaction.
#[must_use]
pub(crate) fn secret_value_set(
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for (key, source) in sources {
        if *source == ValueSource::Secret
            && let Some(value) = vars.get(key)
        {
            out.insert(value.clone());
        }
    }
    out
}

pub(super) fn default_resolved_compose_files() -> ResolvedValue<Vec<PathBuf>> {
    ResolvedValue {
        value: Vec::new(),
        source: ValueSource::Builtin,
    }
}

pub(super) fn is_empty_resolved_compose_files(resolved: &ResolvedValue<Vec<PathBuf>>) -> bool {
    resolved.value.is_empty()
}

/// Resolved signing and container trust settings (profile over defaults, plus
/// `HPC_COMPOSE_ALLOWED_SIGNERS` environment override).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResolvedTrustSettings {
    /// Auto-sign exported run bundles and artifacts when `true`.
    #[serde(default)]
    pub sign: bool,
    /// Configured SSH signing key path or `"auto"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signing_key: Option<String>,
    /// Configured plain `.pub` key path or inline public key for `--verify`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_key: Option<String>,
    /// Resolved OpenSSH `allowed_signers` file path for `--verify`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_signers: Option<PathBuf>,
    /// Resolved container verification key / `allowed_signers` path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_verify_key: Option<String>,
    /// Effective default container verification policy.
    #[serde(default)]
    pub containers: crate::trust::ContainerTrustPolicy,
    /// Emit compute-node `sha256sum` checks before `srun`.
    #[serde(default)]
    pub verify_containers_at_launch: bool,
}

/// Effective context used to execute commands.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedContext {
    /// Working directory from which resolution started.
    pub cwd: PathBuf,
    /// Discovered or explicitly supplied `settings.toml` path, if any.
    pub settings_path: Option<PathBuf>,
    /// Base directory containing `settings.toml` for resolving relative settings paths.
    pub settings_base_dir: Option<PathBuf>,
    /// Active profile name after applying CLI, environment, and default precedence.
    pub selected_profile: Option<String>,
    /// Resolved Compose file path and provenance.
    pub compose_file: ResolvedValue<PathBuf>,
    /// Full ordered Compose file stack (primary file followed by any overlays).
    #[serde(
        default = "default_resolved_compose_files",
        skip_serializing_if = "is_empty_resolved_compose_files"
    )]
    pub compose_files: ResolvedValue<Vec<PathBuf>>,
    /// Immutable input captured for this invocation. Never persist its raw YAML.
    #[serde(skip)]
    pub(crate) compose_input: Option<crate::spec::ComposeInput>,
    /// Resolved default cache root path and provenance.
    pub cache_dir: ResolvedValue<PathBuf>,
    /// SSH login host used as the `up --remote` delegation destination and shown
    /// in connection hints. Profile overrides defaults; `None` when unset.
    #[serde(default)]
    pub login_host: Option<String>,
    /// SSH username applied to a bare [`Self::login_host`] for `up --remote`.
    /// Profile overrides defaults; overridden by an explicit `user@` and by
    /// `HPC_COMPOSE_REMOTE_USER`. `None` when unset.
    #[serde(default)]
    pub login_user: Option<String>,
    /// Base remote staging directory on the login node (`None` uses `.hpc-compose-remote`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_dir: Option<String>,
    /// Profile-resolved SSH options applied ahead of ControlMaster defaults.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ssh_opts: Vec<String>,
    /// Explicit cluster capability profile path configured by the active profile or defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_profile: Option<PathBuf>,
    /// Override for enroot's temporary extraction scratch directory used during
    /// prepare-time image import. `None` falls back to `<cache_dir>/enroot/tmp`
    /// on the shared cache.
    #[serde(default)]
    pub enroot_temp_dir: Option<String>,
    /// hpc-workspace (`ws_*`) lifecycle settings for the `workspace` command
    /// group. Field-wise profile-over-defaults merge; `None` when neither the
    /// profile nor the shared defaults define a `workspace` block.
    #[serde(default)]
    pub workspace: Option<ResolvedWorkspaceSettings>,
    /// Named Slurm resource profiles available to the planner.
    pub resource_profiles: BTreeMap<String, ResourceProfile>,
    /// Resolved executable paths or commands with provenance.
    pub binaries: ResolvedBinaries,
    /// `huggingface-cli` path used by `hf://` stage-in, executed cluster-side
    /// inside the Slurm allocation. Sourced from the `--huggingface-cli-bin`
    /// flag; defaults to `huggingface-cli`. Not a laptop-probed binary, so it is
    /// kept out of [`ResolvedBinaries`] / settings `binaries`.
    #[serde(default = "default_huggingface_cli_bin")]
    pub huggingface_cli_bin: String,
    /// Merged key-value map supplied to Compose variable interpolation.
    pub interpolation_vars: BTreeMap<String, String>,
    /// Provenance source for each resolved interpolation variable.
    pub interpolation_var_sources: BTreeMap<String, ValueSource>,
    /// Watch TUI display defaults from settings.
    #[serde(default)]
    pub watch: WatchSettings,
    /// Resolved cryptographic signing and container verification settings.
    #[serde(default)]
    pub trust: ResolvedTrustSettings,
}

impl ResolvedContext {
    /// Returns the value-equality redaction set: every value resolved through
    /// the top-level `secrets:` block. Every output path redacts against this so
    /// a benign-keyed value that equals a declared secret is still hidden.
    #[must_use]
    pub fn secret_values(&self) -> BTreeSet<String> {
        secret_value_set(&self.interpolation_vars, &self.interpolation_var_sources)
    }

    /// Includes credentials interpolated from the environment under an ordinary
    /// key when persisting diagnostics or preparing data for publication.
    #[must_use]
    pub(crate) fn diagnostic_secret_values(&self) -> BTreeSet<String> {
        let mut values = self.secret_values();
        values.extend(crate::redaction::name_matched_secret_values(
            &self.interpolation_vars,
        ));
        values
    }

    /// Returns the full ordered Compose file stack (always non-empty; falls
    /// back to `[self.compose_file.value]` when `compose_files` is empty).
    #[must_use]
    pub(crate) fn effective_compose_files(&self) -> Vec<PathBuf> {
        if self.compose_files.value.is_empty() {
            vec![self.compose_file.value.clone()]
        } else {
            self.compose_files.value.clone()
        }
    }
}

/// Inputs used when resolving a command context.
#[derive(Debug, Clone, Default)]
pub struct ResolveRequest {
    /// Working directory where command resolution begins.
    pub cwd: PathBuf,
    /// Explicit `--profile` selection, if provided.
    pub profile: Option<String>,
    /// Explicit `--settings` file path, if provided.
    pub settings_file: Option<PathBuf>,
    /// Explicit `-f` / `--file` Compose spec override, if provided.
    pub compose_file_override: Option<PathBuf>,
    /// CLI-supplied executable path overrides.
    pub binary_overrides: BinaryOverrides,
    /// Explicit `--huggingface-cli-bin` override, when set on the command line.
    pub huggingface_cli_bin: Option<String>,
}

impl ResolveRequest {
    /// Builds a request rooted at the current process directory.
    ///
    /// # Errors
    ///
    /// Returns an error when the process working directory cannot be read.
    pub fn from_current_dir() -> Result<Self> {
        Ok(Self {
            cwd: env::current_dir().context("failed to determine current working directory")?,
            ..Self::default()
        })
    }
}

pub(super) fn default_settings_schema_version() -> u32 {
    SETTINGS_SCHEMA_VERSION
}

fn validate_layer_compose_files(section: &str, layer: &SettingsLayer) -> Result<()> {
    if layer.compose_file.is_some() && !layer.compose_files.is_empty() {
        return Err(crate::exit::UsageError::new(format!(
            "[{section}] sets both 'compose_file' and 'compose_files'; use only one"
        ))
        .into());
    }
    Ok(())
}

fn validate_settings_compose_files(settings: &Settings) -> Result<()> {
    validate_layer_compose_files("defaults", &settings.defaults)?;
    for (name, profile) in &settings.profiles {
        validate_layer_compose_files(&format!("profiles.{name}"), profile)?;
    }
    Ok(())
}

fn validate_watch_settings(settings: &WatchSettings) -> Result<()> {
    if let Some(sort) = settings.sort.as_deref()
        && !matches!(sort, "spec" | "triage")
    {
        return Err(crate::exit::UsageError::new(format!(
            "invalid [watch].sort '{sort}'; expected 'spec' or 'triage'"
        ))
        .into());
    }
    if let Some(refresh_ms) = settings.refresh_ms
        && refresh_ms < MIN_WATCH_REFRESH_MS
    {
        return Err(crate::exit::UsageError::new(format!(
            "invalid [watch].refresh_ms {refresh_ms}; expected at least {MIN_WATCH_REFRESH_MS}"
        ))
        .into());
    }
    if let Some(refresh_ms) = settings.metrics_refresh_ms
        && refresh_ms < MIN_WATCH_METRICS_REFRESH_MS
    {
        return Err(crate::exit::UsageError::new(format!(
            "invalid [watch].metrics_refresh_ms {refresh_ms}; expected at least {MIN_WATCH_METRICS_REFRESH_MS}"
        ))
        .into());
    }
    Ok(())
}

/// Resolves `.hpc-compose/settings.toml` by searching upward from `start`.
#[must_use]
pub fn discover_settings_path(start: &Path) -> Option<PathBuf> {
    for dir in start.ancestors() {
        let candidate = dir.join(SETTINGS_RELATIVE_PATH);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Returns `<repo-root-or-cwd>/.hpc-compose/settings.toml`.
#[must_use]
pub fn repo_adjacent_settings_path(start: &Path) -> PathBuf {
    crate::path_util::repo_root_or_cwd(start).join(SETTINGS_RELATIVE_PATH)
}

/// Returns the project base directory corresponding to a settings file path.
///
/// For `<project>/.hpc-compose/settings.toml` this returns `<project>`; for an
/// explicit settings file outside `.hpc-compose/` this returns its parent
/// directory.
#[must_use]
pub(crate) fn settings_base_dir(path: &Path) -> PathBuf {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    if parent.file_name() == Some(OsStr::new(".hpc-compose")) {
        return parent
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
    }
    parent.to_path_buf()
}

/// Loads settings if a path exists.
///
/// # Errors
///
/// Returns an error when the file cannot be parsed, has an unsupported schema
/// version, or contains invalid watch preferences.
pub fn load_settings(path: &Path) -> Result<Settings> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read settings file {}", path.display()))?;
    let settings: Settings = toml::from_str(&raw).map_err(|err| {
        let err_text = err.to_string();
        let inner = if err_text.contains("unknown field `compose_files`")
            || err_text.contains("unknown field `compose_file`")
        {
            format!("{err_text}\nhint: compose_files belongs under [defaults] or [profiles.<name>]")
        } else {
            err_text
        };
        anyhow::Error::from(crate::exit::UsageError::new(inner))
            .context(format!("failed to parse settings file {}", path.display()))
    })?;
    if settings.version != SETTINGS_SCHEMA_VERSION {
        return Err(crate::exit::UsageError::new(format!(
            "unsupported settings schema version {}; expected {}",
            settings.version, SETTINGS_SCHEMA_VERSION
        ))
        .into());
    }
    validate_watch_settings(&settings.watch)?;
    validate_settings_compose_files(&settings)?;
    Ok(settings)
}

/// Loads settings if `path` exists, otherwise returns `None`.
///
/// # Errors
///
/// Returns parsing or schema errors when a file exists but is invalid.
pub fn load_settings_if_exists(path: &Path) -> Result<Option<Settings>> {
    if !path.exists() {
        return Ok(None);
    }
    Ok(Some(load_settings(path)?))
}

/// Writes settings to disk, creating parent directories as needed.
///
/// # Errors
///
/// Returns an error when the settings version or watch preferences are invalid,
/// or when serialization or file writes fail.
pub fn write_settings(path: &Path, settings: &Settings) -> Result<()> {
    if settings.version != SETTINGS_SCHEMA_VERSION {
        bail!(
            "refusing to write settings with unsupported schema version {}",
            settings.version
        );
    }
    validate_watch_settings(&settings.watch)?;
    validate_settings_compose_files(settings)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let rendered = toml::to_string_pretty(settings).context("failed to serialize settings")?;
    crate::secure_io::write_atomic(path, rendered.as_bytes(), true)
        .with_context(|| format!("failed to write {}", path.display()))?;
    Ok(())
}
