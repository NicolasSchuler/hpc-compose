//! Static lint checks for storage paths, shared writes, scratch, and image reproducibility (`HPC003`, `HPC004`, `HPC005`, `HPC007`, `HPC019`).

use std::path::Path;

use crate::cluster::ClusterProfile;
use crate::domain::{MountParts, split_mount_parts};
use crate::findings::{
    LintFinding, RULE_HPC003, RULE_HPC004, RULE_HPC005, RULE_HPC007, RULE_HPC019,
};
use crate::path_util::{cache_path_policy_issue, is_node_local_path};
use crate::planner::{ImageSource, Plan};
use crate::runtime_plan::{RuntimePlan, service_allows_configured_scratch};
use crate::spec::{ScratchScope, ServiceFailureMode};

/// HPC019: warns when `services.<svc>.read_only: true` is configured without
/// `slurm.scratch` or a writable `/tmp` bind mount, which commonly causes
/// `EROFS` failures in Python `tempfile`, PyTorch, or Triton caches.
pub(super) fn lint_read_only_writable_scratch(
    runtime_plan: &RuntimePlan,
    findings: &mut Vec<LintFinding>,
) {
    for service in &runtime_plan.ordered_services {
        if !service.read_only {
            continue;
        }
        let has_scratch =
            runtime_plan.slurm.scratch.is_some() && service_allows_configured_scratch(service);
        let has_writable_tmp = service.volumes.iter().any(|mount| {
            let Some((_, container, mode)) = split_mount(mount) else {
                return false;
            };
            let is_ro = mode.is_some_and(|m| m.split(',').any(|tok| tok == "ro"));
            !is_ro && (container == "/tmp" || container.starts_with("/tmp/"))
        });
        if !has_scratch && !has_writable_tmp {
            findings.push(LintFinding::from_rule(
                RULE_HPC019,
                format!(
                    "service '{}' sets read_only: true without slurm.scratch or a writable /tmp mount; temporary writes (Python tempfile, Triton, PyTorch caches) may fail with EROFS",
                    service.name
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.read_only", service.name)),
                Some(
                    "Configure top-level `slurm.scratch` or mount a writable `/tmp` volume (e.g. `./tmp:/tmp:rw`) when running with `read_only: true`."
                        .to_string(),
                ),
            ));
        }
    }
}

/// HPC004: `slurm.cache_dir` resolves under a node-local root. Advisory:
/// the right replacement is cluster-specific, so this is not auto-fixable.
pub(super) fn lint_cache_path_policy(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    if let Some(issue) = cache_path_policy_issue(&runtime_plan.cache_dir) {
        findings.push(LintFinding::from_rule(
            RULE_HPC004,
            issue,
            None,
            Some("slurm.cache_dir".to_string()),
            Some(
                "Set slurm.cache_dir to a shared workspace or another filesystem visible from both login and compute nodes. This finding is advisory; `lint --fix` will not rewrite paths."
                    .to_string(),
            ),
        ));
    }
}

/// HPC005: a service volume whose host side lives under a node-local root.
/// Advisory: the right replacement is cluster-specific, so this is not
/// auto-fixable.
pub(super) fn lint_node_local_volumes(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &runtime_plan.ordered_services {
        for mount in &service.volumes {
            let Some((host, _container, _mode)) = split_mount(mount) else {
                continue;
            };
            if !is_node_local_path(host) {
                continue;
            }
            findings.push(LintFinding::from_rule(
                RULE_HPC005,
                format!(
                    "service '{}' mounts host path '{}' which is typically node-local and not visible from compute nodes",
                    service.name, host
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.volumes", service.name)),
                Some(
                    "Move the host path under shared storage visible from both login and compute nodes, or use job-local scratch. This finding is advisory; `lint --fix` will not rewrite paths."
                        .to_string(),
                ),
            ));
        }
    }
}

/// HPC007: a remote container image referenced by a mutable or imprecise tag
/// (`:latest`, or no tag at all) instead of being pinned to an immutable
/// `@sha256:` digest. Advisory: pinning is reproducibility hygiene, and the
/// correct digest is environment-specific, so this is not auto-fixable.
pub(super) fn lint_image_reproducibility(
    runtime_plan: &RuntimePlan,
    findings: &mut Vec<LintFinding>,
) {
    for service in &runtime_plan.ordered_services {
        let ImageSource::Remote(reference) = &service.source else {
            // Local `.sqsh`/`.sif` artifacts and host runtime are already
            // file-pinned; only remote registry references can drift.
            continue;
        };
        if image_reference_is_reproducible(reference) {
            continue;
        }
        findings.push(LintFinding::from_rule(
            RULE_HPC007,
            format!(
                "service '{}' uses image '{}' which relies on a mutable or missing tag",
                service.name, reference
            ),
            Some(service.name.clone()),
            Some(format!("services.{}.image", service.name)),
            Some(
                "Pin the image by digest (e.g. repo/name@sha256:...), or at least an explicit non-`latest` version tag, for reproducible runs. This finding is advisory; `lint --fix` will not rewrite image references."
                    .to_string(),
            ),
        ));
    }
}

/// Returns `true` when a remote image reference is reproducible enough to skip
/// the HPC007 warning: it is either pinned to an immutable `@sha256:` digest or
/// carries an explicit, non-`latest` tag. A `:latest` tag or a missing tag both
/// count as unpinned.
pub(super) fn image_reference_is_reproducible(reference: &str) -> bool {
    // Strip the transport scheme (`docker://`, `dockerd://`, `podman://`, …)
    // and any Enroot registry separator so we inspect the image path itself.
    let path = reference
        .split_once("://")
        .map_or(reference, |(_scheme, rest)| rest);
    let path = path.rsplit('#').next().unwrap_or(path);
    // A digest pin is the gold standard and is always reproducible.
    if path.contains("@sha256:") {
        return true;
    }
    // A tag lives after the last ':' that follows the final '/', so a registry
    // port like `host:5000/repo` is not mistaken for a tag.
    let last_segment = path.rsplit('/').next().unwrap_or(path);
    let Some((_name, tag)) = last_segment.rsplit_once(':') else {
        // No tag at all -> implicitly `:latest`, so not reproducible.
        return false;
    };
    !tag.is_empty() && !tag.eq_ignore_ascii_case("latest")
}

/// HPC003: warns when a service with `failure_policy.mode: ignore` has a
/// writable shared mount or shared scratch enabled.
pub(super) fn lint_ignore_shared_writes(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
    findings: &mut Vec<LintFinding>,
) {
    let shared_roots = cluster_profile
        .map(|profile| profile.shared_cache_paths.as_slice())
        .unwrap_or(&[]);
    for service in &runtime_plan.ordered_services {
        if service.failure_policy.mode != ServiceFailureMode::Ignore {
            continue;
        }
        for mount in &service.volumes {
            let Some((host, container, mode)) = split_mount(mount) else {
                continue;
            };
            if mode == Some("ro") || !host_looks_shared(host, shared_roots) {
                continue;
            }
            findings.push(LintFinding::from_rule(
                RULE_HPC003,
                format!(
                    "service '{}' ignores failures but has a writable mount from '{}' to '{}'",
                    service.name, host, container
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.volumes", service.name)),
                Some(
                    "Use a read-only mount, write to job-local scratch, or avoid mode=ignore for services that can mutate shared state."
                        .to_string(),
                ),
            ));
        }
        if let Some(scratch) = &plan.slurm.scratch
            && scratch.scope == ScratchScope::Shared
            && service_allows_configured_scratch(service)
        {
            findings.push(LintFinding::from_rule(
                RULE_HPC003,
                format!(
                    "service '{}' ignores failures while shared scratch is enabled",
                    service.name
                ),
                Some(service.name.clone()),
                Some("slurm.scratch".to_string()),
                Some(
                    "Disable service scratch for this sidecar or avoid mode=ignore when it writes to shared scratch."
                        .to_string(),
                ),
            ));
        }
    }
}

pub(super) fn split_mount(value: &str) -> Option<(&str, &str, Option<&str>)> {
    match split_mount_parts(value) {
        MountParts::HostContainer {
            host,
            container,
            mode,
        } => Some((host.trim(), container.trim(), mode)),
        MountParts::UnsupportedMode(_) | MountParts::InvalidShape => None,
    }
}

pub(super) fn host_looks_shared(host: &str, shared_roots: &[String]) -> bool {
    if shared_roots.is_empty() {
        return !is_node_local_path(host);
    }
    shared_roots.iter().any(|root| path_is_under(host, root))
}

pub(super) fn path_is_under(path: &str, root: &str) -> bool {
    let path = Path::new(path);
    let root = Path::new(root);
    path == root || path.starts_with(root)
}
