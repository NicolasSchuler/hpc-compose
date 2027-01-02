//! Execution-context resolution across CLI overrides, settings profiles, `.env`, and secrets.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::dotenv::parse_dotenv_lines;

use super::binaries::{
    BinaryOverrides, ResolvedBinaries, ResolvedValue, ValueSource, default_huggingface_cli_bin,
    resolve_binaries,
};
use super::settings::{
    ResolveRequest, ResolvedContext, ResolvedTrustSettings, ResolvedWorkspaceSettings,
    SETTINGS_RELATIVE_PATH, Settings, SettingsLayer, TrustSettings, WorkspaceSettings,
    discover_settings_path, load_settings, settings_base_dir,
};

const DEFAULT_COMPOSE_FILE: &str = "compose.yaml";
/// Default compose filenames searched in order when `-f` and settings omit one.
/// `hpc-compose.yaml|yml` take priority so editors match the SchemaStore entry
/// without colliding with Docker Compose's `compose.yaml` schema.
const BUILTIN_COMPOSE_CANDIDATES: &[&str] = &[
    "hpc-compose.yaml",
    "hpc-compose.yml",
    DEFAULT_COMPOSE_FILE,
    "compose.yml",
];

/// Environment variable overriding the default OpenSSH `allowed_signers` path.
pub(crate) const ALLOWED_SIGNERS_ENV: &str = "HPC_COMPOSE_ALLOWED_SIGNERS";

/// Lightweight settings/profile resolution for `doctor cluster-report`,
/// avoiding compose parsing, `.env` loading, and workload secret resolution.
#[derive(Debug, Clone)]
pub(crate) struct ClusterReportContext {
    /// Effective tool paths.
    pub(crate) binaries: ResolvedBinaries,
    /// Optional cluster profile path configured on the active profile or defaults.
    pub(crate) cluster_profile: Option<PathBuf>,
    /// Optional SSH login host configured on the active profile or defaults.
    pub(crate) login_host: Option<String>,
    /// Optional SSH login user configured on the active profile or defaults.
    pub(crate) login_user: Option<String>,
    /// Extra SSH flags configured on the active profile or defaults.
    pub(crate) ssh_opts: Vec<String>,
}

/// Returns the nearest (deepest) ancestor of `cwd` containing either
/// `.hpc-compose/settings.toml` or `.git`, falling back to `cwd` when neither
/// marker exists.
fn nearest_project_boundary(cwd: &Path) -> PathBuf {
    for dir in cwd.ancestors() {
        if dir.join(SETTINGS_RELATIVE_PATH).is_file() || dir.join(".git").exists() {
            return dir.to_path_buf();
        }
    }
    cwd.to_path_buf()
}

/// Discovers the default Compose file from `cwd` when neither `-f` nor
/// settings selects one. Searches `cwd` and ancestor directories up to the
/// nearest `.hpc-compose/settings.toml` root or git repository root (never
/// escaping outside that project boundary), falling back to
/// `<cwd>/compose.yaml` when no candidate exists.
#[must_use]
pub(crate) fn default_discovered_compose_file(cwd: &Path) -> PathBuf {
    let boundary = nearest_project_boundary(cwd);
    discover_compose_file_within(cwd, &boundary)
}

fn discover_compose_file_within(cwd: &Path, boundary: &Path) -> PathBuf {
    let normalized_cwd = crate::path_util::normalize_path(cwd.to_path_buf());
    let normalized_boundary = crate::path_util::normalize_path(boundary.to_path_buf());
    let within_boundary = normalized_cwd.starts_with(&normalized_boundary);
    for dir in normalized_cwd.ancestors() {
        for name in BUILTIN_COMPOSE_CANDIDATES {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return candidate;
            }
        }
        if !within_boundary || dir == normalized_boundary {
            break;
        }
    }
    crate::path_util::absolute_path(Path::new(DEFAULT_COMPOSE_FILE), cwd)
}

/// Resolves command-level context from settings, profile, and CLI overrides.
///
/// # Errors
///
/// Returns an error when settings parsing fails, a requested profile is
/// missing, or a referenced env file cannot be read.
pub fn resolve(request: &ResolveRequest) -> Result<ResolvedContext> {
    resolve_inner(request, &[])
}

/// Resolves command-level context from settings, profile, and an explicit
/// ordered list of Compose overlay files (when non-empty, supersedes
/// `request.compose_file_override` and settings `compose_file`/`compose_files`).
///
/// # Errors
///
/// Returns an error when settings parsing fails, a requested profile is
/// missing, or a referenced env file cannot be read.
pub(crate) fn resolve_with_compose_files(
    request: &ResolveRequest,
    compose_files_override: &[PathBuf],
) -> Result<ResolvedContext> {
    resolve_inner(request, compose_files_override)
}

/// Resolves only the settings/profile fields needed by `doctor cluster-report`
/// (binaries, configured cluster profile path, and SSH transport settings)
/// without reading compose files, `.env` files, or workload secrets.
///
/// # Errors
///
/// Returns an error when settings parsing fails, a requested profile is
/// missing, or a requested settings file path does not exist.
pub(crate) fn resolve_cluster_report_context(
    request: &ResolveRequest,
) -> Result<ClusterReportContext> {
    let selected = select_settings(request)?;
    let settings_base = selected
        .path
        .as_deref()
        .map(settings_base_dir)
        .unwrap_or_else(|| request.cwd.clone());
    Ok(resolve_cluster_transport_and_binaries(
        &request.binary_overrides,
        selected.profile(),
        selected.defaults(),
        &settings_base,
    ))
}

/// Resolves only the effective binary paths from settings, profile, and CLI
/// overrides.
///
/// # Errors
///
/// Returns an error when settings parsing fails, a requested profile is
/// missing, or a requested settings file path does not exist.
pub(crate) fn resolve_binaries_only(request: &ResolveRequest) -> Result<ResolvedBinaries> {
    let selected = select_settings(request)?;
    Ok(resolve_binaries(
        &request.binary_overrides,
        selected.profile().map(|profile| &profile.binaries),
        selected.defaults().map(|defaults| &defaults.binaries),
    ))
}

struct SelectedSettings {
    path: Option<PathBuf>,
    settings: Option<Settings>,
    profile_name: Option<String>,
}

impl SelectedSettings {
    fn profile(&self) -> Option<&SettingsLayer> {
        let name = self.profile_name.as_ref()?;
        let settings = self
            .settings
            .as_ref()
            .expect("a selected profile must have loaded settings");
        Some(
            settings
                .profiles
                .get(name)
                .expect("the selected profile was validated during settings selection"),
        )
    }

    fn defaults(&self) -> Option<&SettingsLayer> {
        self.settings.as_ref().map(|settings| &settings.defaults)
    }
}

fn select_settings(request: &ResolveRequest) -> Result<SelectedSettings> {
    let path = if let Some(path) = request.settings_file.as_ref() {
        let resolved = crate::path_util::absolute_path(path, &request.cwd);
        if !resolved.exists() {
            return Err(crate::exit::UsageError::new(format!(
                "settings file does not exist: {}",
                path.display()
            ))
            .into());
        }
        Some(resolved)
    } else {
        discover_settings_path(&request.cwd)
    };

    let settings = match path.as_ref() {
        Some(path) => Some(load_settings(path)?),
        None => None,
    };

    let profile_name = request.profile.clone().or_else(|| {
        settings
            .as_ref()
            .and_then(|settings| settings.default_profile.clone())
    });
    match (settings.as_ref(), profile_name.as_ref()) {
        (Some(settings), Some(name)) => {
            if !settings.profiles.contains_key(name) {
                let candidates = settings
                    .profiles
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>();
                let location = match path.as_ref() {
                    Some(path) => format!("settings file {}", path.display()),
                    None => "settings".to_string(),
                };
                return Err(
                    crate::exit::UsageError::new(crate::suggest::unknown_name_in(
                        "profile",
                        name,
                        &location,
                        &candidates,
                    ))
                    .into(),
                );
            }
        }
        (None, Some(name)) => {
            return Err(crate::exit::UsageError::new(format!(
                "profile '{}' was requested, but no settings file was found (expected {} in this repository tree)",
                name, SETTINGS_RELATIVE_PATH
            ))
            .into());
        }
        _ => {}
    }

    Ok(SelectedSettings {
        path,
        settings,
        profile_name,
    })
}

/// Shared transport, cluster-profile, and binary resolution used by both full
/// command resolution and `doctor cluster-report`.
fn resolve_cluster_transport_and_binaries(
    binary_overrides: &BinaryOverrides,
    profile_cfg: Option<&SettingsLayer>,
    defaults_cfg: Option<&SettingsLayer>,
    settings_base: &Path,
) -> ClusterReportContext {
    let binaries = resolve_binaries(
        binary_overrides,
        profile_cfg.map(|profile| &profile.binaries),
        defaults_cfg.map(|defaults| &defaults.binaries),
    );
    let login_host = resolve_optional_setting(
        profile_cfg.and_then(|profile| profile.login_host.as_deref()),
        defaults_cfg.and_then(|defaults| defaults.login_host.as_deref()),
    );
    let login_user = resolve_optional_setting(
        profile_cfg.and_then(|profile| profile.login_user.as_deref()),
        defaults_cfg.and_then(|defaults| defaults.login_user.as_deref()),
    );
    let ssh_opts = profile_cfg
        .filter(|profile| !profile.ssh_opts.is_empty())
        .map(|profile| profile.ssh_opts.clone())
        .or_else(|| defaults_cfg.map(|defaults| defaults.ssh_opts.clone()))
        .unwrap_or_default();
    let cluster_profile = resolve_optional_setting(
        profile_cfg.and_then(|profile| profile.cluster_profile.as_deref()),
        defaults_cfg.and_then(|defaults| defaults.cluster_profile.as_deref()),
    )
    .map(|raw| resolve_string_path(&raw, settings_base));
    ClusterReportContext {
        binaries,
        cluster_profile,
        login_host,
        login_user,
        ssh_opts,
    }
}

struct ResolveRoots<'a> {
    cwd: &'a Path,
    settings_base: &'a Path,
    discovery_boundary: &'a Path,
}

#[derive(Default)]
struct InterpolationEnv {
    vars: BTreeMap<String, String>,
    sources: BTreeMap<String, ValueSource>,
}

impl InterpolationEnv {
    fn insert(&mut self, key: String, value: String, source: ValueSource) {
        self.sources.insert(key.clone(), source);
        self.vars.insert(key, value);
    }

    fn apply_layer(
        &mut self,
        layer: &SettingsLayer,
        settings_base: &Path,
        source: ValueSource,
    ) -> Result<()> {
        for raw in &layer.env_files {
            let path = resolve_string_path(raw, settings_base);
            if !path.exists() {
                bail!("settings env file does not exist: {}", path.display());
            }
            for (key, value) in parse_env_file(&path)? {
                self.insert(key, value, source);
            }
        }
        for (key, value) in &layer.env {
            self.insert(key.clone(), value.clone(), source);
        }
        Ok(())
    }

    fn load_compose_dotenv(&mut self, compose_file: &Path) -> Result<()> {
        let compose_dir = compose_file
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        let compose_dotenv = compose_dir.join(".env");
        if compose_dotenv.exists() {
            for (key, value) in parse_env_file(&compose_dotenv)? {
                self.insert(key, value, ValueSource::Compose);
            }
        }
        Ok(())
    }
}

fn resolve_inner(
    request: &ResolveRequest,
    compose_files_override: &[PathBuf],
) -> Result<ResolvedContext> {
    let selected = select_settings(request)?;
    let profile_cfg = selected.profile();
    let defaults_cfg = selected.defaults();

    let resolved_settings_base_dir = selected.path.as_deref().map(settings_base_dir);
    let settings_base = resolved_settings_base_dir
        .clone()
        .unwrap_or_else(|| request.cwd.clone());

    let discovery_boundary = nearest_project_boundary(&request.cwd);
    let roots = ResolveRoots {
        cwd: &request.cwd,
        settings_base: &settings_base,
        discovery_boundary: &discovery_boundary,
    };
    let compose_files = resolve_compose_files(
        compose_files_override,
        request.compose_file_override.as_deref(),
        profile_cfg,
        defaults_cfg,
        &roots,
    );
    let compose_file = ResolvedValue {
        value: compose_files.value[0].clone(),
        source: compose_files.source,
    };

    let ClusterReportContext {
        binaries,
        cluster_profile,
        login_host,
        login_user,
        ssh_opts,
    } = resolve_cluster_transport_and_binaries(
        &request.binary_overrides,
        profile_cfg,
        defaults_cfg,
        &settings_base,
    );
    let cache_dir = resolve_cache_dir_default(
        profile_cfg.and_then(|profile| profile.cache.dir.as_deref()),
        defaults_cfg.and_then(|defaults| defaults.cache.dir.as_deref()),
        &settings_base,
    );
    let remote_dir = resolve_optional_setting(
        profile_cfg.and_then(|profile| profile.remote_dir.as_deref()),
        defaults_cfg.and_then(|defaults| defaults.remote_dir.as_deref()),
    );
    let enroot_temp_dir = resolve_optional_setting(
        profile_cfg.and_then(|profile| profile.cache.enroot_temp_dir.as_deref()),
        defaults_cfg.and_then(|defaults| defaults.cache.enroot_temp_dir.as_deref()),
    );
    let workspace = resolve_workspace_settings(
        profile_cfg.and_then(|profile| profile.workspace.as_ref()),
        defaults_cfg.and_then(|defaults| defaults.workspace.as_ref()),
    );
    let trust = resolve_trust_settings(
        profile_cfg.and_then(|profile| profile.trust.as_ref()),
        defaults_cfg.and_then(|defaults| defaults.trust.as_ref()),
        &settings_base,
    );

    let mut interp = InterpolationEnv::default();
    interp.load_compose_dotenv(&compose_file.value)?;
    if let Some(defaults) = defaults_cfg {
        interp.apply_layer(defaults, &settings_base, ValueSource::Defaults)?;
    }
    if let Some(profile) = profile_cfg {
        interp.apply_layer(profile, &settings_base, ValueSource::Profile)?;
    }
    for (key, value) in env::vars() {
        interp.insert(key, value, ValueSource::ProcessEnv);
    }
    let compose_input = crate::spec::ComposeInput::capture(&compose_files.value);
    let resolved_secrets = match compose_input.secrets() {
        Some(secrets) => resolve_secret_specs(&compose_file.value, secrets, &interp.vars)?,
        None => BTreeMap::new(),
    };
    for (name, value) in resolved_secrets {
        interp.insert(name, value, ValueSource::Secret);
    }

    Ok(ResolvedContext {
        cwd: request.cwd.clone(),
        settings_path: selected.path.clone(),
        settings_base_dir: resolved_settings_base_dir,
        selected_profile: selected.profile_name.clone(),
        compose_file,
        compose_files,
        compose_input: Some(compose_input),
        cache_dir,
        login_host,
        login_user,
        remote_dir,
        ssh_opts,
        cluster_profile,
        enroot_temp_dir,
        workspace,
        resource_profiles: selected
            .settings
            .as_ref()
            .map(|settings| settings.resource_profiles.clone())
            .unwrap_or_default(),
        binaries,
        huggingface_cli_bin: request
            .huggingface_cli_bin
            .clone()
            .unwrap_or_else(default_huggingface_cli_bin),
        interpolation_vars: interp.vars,
        interpolation_var_sources: interp.sources,
        watch: selected
            .settings
            .as_ref()
            .map(|settings| settings.watch.clone())
            .unwrap_or_default(),
        trust,
    })
}

fn resolve_compose_files(
    cli_files_override: &[PathBuf],
    cli_file_override: Option<&Path>,
    profile_cfg: Option<&SettingsLayer>,
    defaults_cfg: Option<&SettingsLayer>,
    roots: &ResolveRoots<'_>,
) -> ResolvedValue<Vec<PathBuf>> {
    if !cli_files_override.is_empty() {
        return ResolvedValue {
            value: cli_files_override
                .iter()
                .map(|path| crate::path_util::absolute_path(path, roots.cwd))
                .collect(),
            source: ValueSource::Cli,
        };
    }
    if let Some(path) = cli_file_override {
        return ResolvedValue {
            value: vec![crate::path_util::absolute_path(path, roots.cwd)],
            source: ValueSource::Cli,
        };
    }
    for (layer, source) in [
        (profile_cfg, ValueSource::Profile),
        (defaults_cfg, ValueSource::Defaults),
    ] {
        if let Some(layer) = layer {
            if !layer.compose_files.is_empty() {
                return ResolvedValue {
                    value: layer
                        .compose_files
                        .iter()
                        .map(|raw| resolve_string_path(raw, roots.settings_base))
                        .collect(),
                    source,
                };
            }
            if let Some(path) = layer.compose_file.as_deref() {
                return ResolvedValue {
                    value: vec![resolve_string_path(path, roots.settings_base)],
                    source,
                };
            }
        }
    }
    // Prefer hpc-compose.yaml|yml (matches SchemaStore without colliding with
    // Docker Compose's compose.yaml schema), then compose.yaml|yml, walking
    // upward to `discovery_boundary` (settings root or git root) when invoked
    // from a subdirectory. Keep `<cwd>/compose.yaml` as the reported path when
    // none exist so missing-spec diagnostics stay backwards compatible.
    let value = discover_compose_file_within(roots.cwd, roots.discovery_boundary);
    ResolvedValue {
        value: vec![value],
        source: ValueSource::Builtin,
    }
}

fn resolve_trust_settings(
    profile: Option<&TrustSettings>,
    defaults: Option<&TrustSettings>,
    settings_base: &Path,
) -> ResolvedTrustSettings {
    let pick_str = |f: fn(&TrustSettings) -> Option<&str>| -> Option<String> {
        profile
            .and_then(f)
            .or_else(|| defaults.and_then(f))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let resolve_maybe_path = |raw: String| -> String {
        if raw.eq_ignore_ascii_case("auto")
            || raw.starts_with("ssh-")
            || raw.starts_with("ecdsa-sha2-")
            || raw.starts_with("sk-ssh-")
            || raw.starts_with("sk-ecdsa-sha2-")
        {
            raw
        } else {
            resolve_string_path(&raw, settings_base)
                .display()
                .to_string()
        }
    };
    let allowed_signers = env::var(ALLOWED_SIGNERS_ENV)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|raw| resolve_string_path(&raw, settings_base))
        .or_else(|| {
            pick_str(|t| t.allowed_signers.as_deref())
                .map(|raw| resolve_string_path(&raw, settings_base))
        });

    ResolvedTrustSettings {
        sign: profile
            .and_then(|t| t.sign)
            .or_else(|| defaults.and_then(|t| t.sign))
            .unwrap_or(false),
        signing_key: pick_str(|t| t.signing_key.as_deref()).map(resolve_maybe_path),
        verify_key: pick_str(|t| t.verify_key.as_deref()).map(resolve_maybe_path),
        allowed_signers,
        container_verify_key: pick_str(|t| t.container_verify_key.as_deref())
            .map(resolve_maybe_path),
        containers: profile
            .and_then(|t| t.containers)
            .or_else(|| defaults.and_then(|t| t.containers))
            .unwrap_or_default(),
        verify_containers_at_launch: profile
            .and_then(|t| t.verify_containers_at_launch)
            .or_else(|| defaults.and_then(|t| t.verify_containers_at_launch))
            .unwrap_or(false),
    }
}

fn resolve_cache_dir_default(
    profile_value: Option<&str>,
    defaults_value: Option<&str>,
    settings_base: &Path,
) -> ResolvedValue<PathBuf> {
    if let Some(path) = profile_value {
        return ResolvedValue {
            value: resolve_string_path(path, settings_base),
            source: ValueSource::Profile,
        };
    }
    if let Some(path) = defaults_value {
        return ResolvedValue {
            value: resolve_string_path(path, settings_base),
            source: ValueSource::Defaults,
        };
    }
    ResolvedValue {
        value: crate::path_util::default_cache_dir(),
        source: ValueSource::Builtin,
    }
}

/// Resolves an optional scalar setting: profile value wins over the shared
/// default, or `None` when neither layer sets it.
pub(super) fn resolve_optional_setting(
    profile_value: Option<&str>,
    defaults_value: Option<&str>,
) -> Option<String> {
    profile_value.or(defaults_value).map(str::to_string)
}

/// Resolves workspace lifecycle settings field-wise: each field takes the
/// profile value when set, else the shared default. Returns `None` only when
/// neither layer defines a `workspace` block at all.
pub(super) fn resolve_workspace_settings(
    profile_value: Option<&WorkspaceSettings>,
    defaults_value: Option<&WorkspaceSettings>,
) -> Option<ResolvedWorkspaceSettings> {
    if profile_value.is_none() && defaults_value.is_none() {
        return None;
    }
    fn pick<T: Clone>(
        profile: Option<&WorkspaceSettings>,
        defaults: Option<&WorkspaceSettings>,
        field: impl Fn(&WorkspaceSettings) -> Option<T>,
    ) -> Option<T> {
        profile
            .and_then(&field)
            .or_else(|| defaults.and_then(&field))
    }
    Some(ResolvedWorkspaceSettings {
        name: pick(profile_value, defaults_value, |w| w.name.clone()),
        duration_days: pick(profile_value, defaults_value, |w| w.duration_days),
        auto_allocate: pick(profile_value, defaults_value, |w| w.auto_allocate),
        auto_extend: pick(profile_value, defaults_value, |w| w.auto_extend),
        warn_days_left: pick(profile_value, defaults_value, |w| w.warn_days_left),
        queue_buffer_days: pick(profile_value, defaults_value, |w| w.queue_buffer_days),
    })
}

/// Resolves the compose file's top-level `secrets:` block into a map of
/// name -> value, so the caller can merge them tagged [`ValueSource::Secret`].
///
/// `file:` sources are read relative to the compose file directory; `env:`
/// sources read the named variable from `lookup_vars` (the interpolation map
/// built so far, which already includes process env).
fn resolve_secret_specs(
    compose_file: &Path,
    secrets: &BTreeMap<String, crate::spec::SecretSpec>,
    lookup_vars: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let compose_dir = compose_file
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let mut resolved = BTreeMap::new();
    for (name, spec) in secrets {
        let value = if let Some(file_rel) = &spec.file {
            let path = resolve_string_path(file_rel, &compose_dir);
            let raw = fs::read_to_string(&path).with_context(|| {
                format!(
                    "secret '{name}' file '{}' could not be read",
                    path.display()
                )
            })?;
            raw.trim().to_string()
        } else if let Some(env_name) = &spec.env {
            lookup_vars
                .get(env_name)
                .with_context(|| {
                    format!("secret '{name}' references env var '{env_name}' which is not set")
                })?
                .clone()
        } else {
            // SecretSpec::validate enforces one-of; unreachable for a valid spec.
            continue;
        };
        resolved.insert(name.clone(), value);
    }
    Ok(resolved)
}

pub(super) fn resolve_string_path(value: &str, base: &Path) -> PathBuf {
    let expanded = shellexpand::tilde(value).to_string();
    let raw = PathBuf::from(expanded);
    crate::path_util::absolute_path(&raw, base)
}

pub(super) fn parse_env_file(path: &Path) -> Result<BTreeMap<String, String>> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read env file {}", path.display()))?;
    parse_dotenv_lines(&raw).map_err(|error| {
        anyhow::anyhow!(
            "failed to parse {}: line {} {}",
            path.display(),
            error.line,
            error.kind.reason()
        )
    })
}
