//! Repo-adjacent settings and execution-context resolution.

mod binaries;
mod resolve;
mod settings;

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

pub use crate::domain::is_sensitive_name;
pub use crate::spec::ResourceProfile;

pub use binaries::{BinaryOverrides, ResolvedBinaries, ResolvedValue, ValueSource};
pub use resolve::resolve;
pub(crate) use resolve::{
    ALLOWED_SIGNERS_ENV, default_discovered_compose_file, resolve_binaries_only,
    resolve_cluster_report_context, resolve_with_compose_files,
};
pub use settings::{
    CacheSettings, ResolveRequest, ResolvedContext, ResolvedTrustSettings,
    ResolvedWorkspaceSettings, Settings, SettingsDefaults, SettingsLayer, SettingsProfile,
    TrustSettings, WatchSettings, WorkspaceSettings, discover_settings_path, load_settings,
    load_settings_if_exists, repo_adjacent_settings_path, write_settings,
};
pub(crate) use settings::{secret_value_set, settings_base_dir};

/// Detects the nearest git root from `start`, or returns `start`.
///
/// This public compatibility wrapper preserves the historical function-item
/// provenance while delegating the path policy to its crate-private owner.
#[must_use]
pub fn repo_root_or_cwd(start: &Path) -> PathBuf {
    crate::path_util::repo_root_or_cwd(start)
}
