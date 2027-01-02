//! Cluster-internal layer 1: upward discovery, TOML loading, validation, and
//! atomic writing of `.hpc-compose/cluster.toml` profiles.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use super::model::{
    CLUSTER_PROFILE_RELATIVE_PATH, CLUSTER_PROFILE_SCHEMA_VERSION, ClusterProfile,
    DistributedProfile,
};
use crate::domain::is_ascii_identifier;

/// Resolves the default profile path relative to the current repository or cwd.
#[must_use]
pub(crate) fn default_cluster_profile_path(start: &Path) -> PathBuf {
    crate::path_util::repo_root_or_cwd(start).join(CLUSTER_PROFILE_RELATIVE_PATH)
}

/// Discovers `.hpc-compose/cluster.toml` by searching upward from `start`.
#[must_use]
pub(crate) fn discover_cluster_profile_path(start: &Path) -> Option<PathBuf> {
    for dir in start.ancestors() {
        let candidate = dir.join(CLUSTER_PROFILE_RELATIVE_PATH);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Discovers and loads the nearest cluster profile, if one exists.
pub(crate) fn load_discovered_cluster_profile(start: &Path) -> Result<Option<ClusterProfile>> {
    let Some(path) = discover_cluster_profile_path(start) else {
        return Ok(None);
    };
    Ok(Some(load_cluster_profile(&path)?))
}

/// Loads a cluster profile from disk.
pub(crate) fn load_cluster_profile(path: &Path) -> Result<ClusterProfile> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read cluster profile {}", path.display()))?;
    let profile: ClusterProfile = toml::from_str(&raw)
        .with_context(|| format!("failed to parse cluster profile {}", path.display()))?;
    if profile.schema_version != CLUSTER_PROFILE_SCHEMA_VERSION {
        bail!(
            "unsupported cluster profile schema version {}; expected {}",
            profile.schema_version,
            CLUSTER_PROFILE_SCHEMA_VERSION
        );
    }
    validate_cluster_profile(&profile)?;
    Ok(profile)
}

/// Writes a cluster profile to disk, creating parent directories.
pub(crate) fn write_cluster_profile(path: &Path, profile: &ClusterProfile) -> Result<()> {
    if profile.schema_version != CLUSTER_PROFILE_SCHEMA_VERSION {
        bail!(
            "refusing to write cluster profile with unsupported schema version {}",
            profile.schema_version
        );
    }
    validate_cluster_profile(profile)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let rendered =
        toml::to_string_pretty(profile).context("failed to serialize cluster profile")?;
    crate::secure_io::write_atomic_preserving_mode(path, rendered.as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))
}

pub(super) fn validate_cluster_profile(profile: &ClusterProfile) -> Result<()> {
    validate_distributed_profile(&profile.distributed)?;
    validate_site_policy_profile(profile)
}

pub(super) fn validate_distributed_profile(distributed: &DistributedProfile) -> Result<()> {
    if distributed.rdzv_port == Some(0) {
        bail!("cluster profile distributed.rdzv_port must be greater than zero");
    }
    if distributed.rdzv_port_base == Some(0) {
        bail!("cluster profile distributed.rdzv_port_base must be greater than zero");
    }
    if distributed.rdzv_port_span == Some(0) {
        bail!("cluster profile distributed.rdzv_port_span must be greater than zero");
    }
    let base = distributed.effective_rdzv_port_base();
    let span = distributed.effective_rdzv_port_span();
    let end = u32::from(base) + u32::from(span) - 1;
    if end > u32::from(u16::MAX) {
        bail!(
            "cluster profile distributed rendezvous port range {}..={} exceeds {}",
            base,
            end,
            u16::MAX
        );
    }
    for (name, value) in &distributed.env {
        validate_cluster_env_name(name, "distributed.env")?;
        if value.contains('\0') || value.contains('\n') || value.contains('\r') {
            bail!(
                "cluster profile distributed.env.{name} must not contain line breaks or null bytes"
            );
        }
    }
    Ok(())
}

pub(super) fn validate_cluster_env_name(name: &str, label: &str) -> Result<()> {
    if name.is_empty() {
        bail!("cluster profile {label} contains an empty environment variable name");
    }
    if !is_ascii_identifier(name) {
        bail!("cluster profile {label}.{name} is not a safe environment variable name");
    }
    if name.starts_with("HPC_COMPOSE_") {
        bail!("cluster profile {label}.{name} uses the reserved HPC_COMPOSE_ prefix");
    }
    Ok(())
}

fn validate_site_policy_profile(profile: &ClusterProfile) -> Result<()> {
    validate_optional_text(profile.site.name.as_deref(), "site.name")?;
    validate_optional_text(profile.site.description.as_deref(), "site.description")?;
    validate_optional_text(profile.site.support_url.as_deref(), "site.support_url")?;
    validate_optional_text(profile.site.contact.as_deref(), "site.contact")?;
    for (index, module) in profile.software.modules.iter().enumerate() {
        validate_required_text(&module.name, &format!("software.modules[{index}].name"))?;
        validate_optional_text(
            module.implementation.as_deref(),
            &format!("software.modules[{index}].implementation"),
        )?;
        validate_optional_text(
            module.version.as_deref(),
            &format!("software.modules[{index}].version"),
        )?;
        validate_env_map(
            &module.env,
            &format!("software.modules[{index}].env"),
            false,
        )?;
    }
    for (index, filesystem) in profile.filesystems.iter().enumerate() {
        validate_required_text(&filesystem.path, &format!("filesystems[{index}].path"))?;
        validate_optional_text(
            filesystem.kind.as_deref(),
            &format!("filesystems[{index}].kind"),
        )?;
        validate_optional_text(
            filesystem.quota_hint.as_deref(),
            &format!("filesystems[{index}].quota_hint"),
        )?;
        validate_optional_text(
            filesystem.description.as_deref(),
            &format!("filesystems[{index}].description"),
        )?;
    }
    validate_optional_text(profile.gpu.vendor.as_deref(), "gpu.vendor")?;
    validate_optional_text(profile.gpu.model.as_deref(), "gpu.model")?;
    validate_optional_text(profile.gpu.cuda_driver.as_deref(), "gpu.cuda_driver")?;
    validate_optional_text(profile.gpu.rocm_driver.as_deref(), "gpu.rocm_driver")?;
    validate_text_list(&profile.gpu.mig_profiles, "gpu.mig_profiles")?;
    validate_text_list(
        &profile.network.preferred_interfaces,
        "network.preferred_interfaces",
    )?;
    validate_env_map(&profile.network.nccl_env, "network.nccl_env", false)?;
    validate_env_map(&profile.network.ucx_env, "network.ucx_env", false)?;
    validate_env_map(&profile.network.ofi_env, "network.ofi_env", false)?;
    validate_env_map(&profile.network.ray_env, "network.ray_env", false)?;
    validate_env_map(&profile.network.dask_env, "network.dask_env", false)?;
    validate_text_list(
        &profile.containers.approved_backends,
        "containers.approved_backends",
    )?;
    validate_env_map(
        &profile.containers.required_env,
        "containers.required_env",
        false,
    )?;
    validate_text_list(
        &profile.containers.required_bind_paths,
        "containers.required_bind_paths",
    )?;
    validate_env_map(&profile.slurm.defaults, "slurm.defaults", true)?;
    validate_env_map(&profile.slurm.required, "slurm.required", true)?;
    for (registry, mirror) in &profile.containers.registry_mirrors {
        validate_required_text(registry, "containers.registry_mirrors key")?;
        validate_required_text(mirror, &format!("containers.registry_mirrors.{registry}"))?;
    }
    Ok(())
}

fn validate_env_map(
    values: &BTreeMap<String, String>,
    label: &str,
    allow_slurm_policy_keys: bool,
) -> Result<()> {
    for (name, value) in values {
        if allow_slurm_policy_keys {
            validate_required_text(name, &format!("{label} key"))?;
        } else {
            validate_cluster_env_name(name, label)?;
        }
        validate_required_text(value, &format!("{label}.{name}"))?;
    }
    Ok(())
}

fn validate_text_list(values: &[String], label: &str) -> Result<()> {
    for (index, value) in values.iter().enumerate() {
        validate_required_text(value, &format!("{label}[{index}]"))?;
    }
    Ok(())
}

fn validate_optional_text(value: Option<&str>, label: &str) -> Result<()> {
    if let Some(value) = value {
        validate_required_text(value, label)?;
    }
    Ok(())
}

fn validate_required_text(value: &str, label: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("cluster profile {label} must not be empty");
    }
    if value.contains('\0') || value.contains('\n') || value.contains('\r') {
        bail!("cluster profile {label} must not contain line breaks or null bytes");
    }
    Ok(())
}
