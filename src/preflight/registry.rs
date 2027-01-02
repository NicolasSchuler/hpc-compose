//! Preflight detection of Enroot container registry credentials for remote
//! image references.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::diagnostics::{Item, ItemKind, Report};
use crate::domain::registry_host_for_remote;
use crate::planner::ImageSource;
use crate::runtime_plan::RuntimePlan;

pub(super) fn check_registry_credentials(report: &mut Report, plan: &RuntimePlan) {
    if !plan.runtime.backend.uses_pyxis() {
        return;
    }
    let credential_path = enroot_credentials_path();
    let entries = credential_entries(credential_path.as_deref()).unwrap_or_default();

    for service in &plan.ordered_services {
        let ImageSource::Remote(remote) = &service.source else {
            continue;
        };
        let registry = registry_host_for_remote(remote);
        match registry.as_str() {
            "registry-1.docker.io" => {
                if entries.contains("registry-1.docker.io") {
                    report.items.push(Item::ok(format!(
                        "Docker Hub credentials detected for service '{}'",
                        service.name
                    )));
                } else {
                    report.items.push(
                        Item::warn(
                            format!(
                                "Docker Hub credentials not found for service '{}'; anonymous pulls may be rate-limited",
                                service.name
                            ),
                            "Add 'machine registry-1.docker.io ...' to your Enroot credentials file if rate limits become a problem.",
                        )
                        .with_kind(ItemKind::MissingDockerHubCredentials {
                            service: service.name.clone(),
                        }),
                    );
                }
            }
            "nvcr.io" => {
                let has_nvcr = entries.contains("nvcr.io");
                let has_authn = entries.contains("authn.nvidia.com");
                if has_nvcr && has_authn {
                    report.items.push(Item::ok(format!(
                        "NGC credentials detected for service '{}'",
                        service.name
                    )));
                } else {
                    report.items.push(Item::warn(
                        format!(
                            "NGC credentials look incomplete for service '{}'",
                            service.name
                        ),
                        "Add both 'machine nvcr.io ...' and 'machine authn.nvidia.com ...' entries to ENROOT_CONFIG_PATH/.credentials.",
                    ));
                }
            }
            host => {
                if entries.contains(host) {
                    report.items.push(Item::ok(format!(
                        "registry credentials detected for '{}' (service '{}')",
                        host, service.name
                    )));
                } else {
                    report.items.push(Item::warn(
                        format!(
                            "credentials for registry '{}' were not found for service '{}'",
                            host, service.name
                        ),
                        format!(
                            "If '{}' is private, add 'machine {} ...' to {}.",
                            host,
                            host,
                            credential_path_display(credential_path.as_deref())
                        ),
                    ));
                }
            }
        }
    }
}

pub(super) fn enroot_credentials_path() -> Option<PathBuf> {
    if let Ok(config_path) = env::var("ENROOT_CONFIG_PATH") {
        return Some(PathBuf::from(config_path).join(".credentials"));
    }
    if let Ok(xdg) = env::var("XDG_CONFIG_HOME") {
        return Some(PathBuf::from(xdg).join("enroot/.credentials"));
    }
    env::var("HOME")
        .ok()
        .map(|home| PathBuf::from(home).join(".config/enroot/.credentials"))
}

pub(super) fn credential_entries(path: Option<&Path>) -> Result<std::collections::HashSet<String>> {
    let Some(path) = path else {
        return Ok(std::collections::HashSet::new());
    };
    if !path.exists() {
        return Ok(std::collections::HashSet::new());
    }
    let raw =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let mut entries = std::collections::HashSet::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        if parts.next() != Some("machine") {
            continue;
        }
        if let Some(host) = parts.next() {
            entries.insert(host.to_string());
        }
    }
    Ok(entries)
}

pub(super) fn credential_path_display(path: Option<&Path>) -> String {
    path.map(|p| p.display().to_string())
        .unwrap_or_else(|| "ENROOT_CONFIG_PATH/.credentials".to_string())
}
