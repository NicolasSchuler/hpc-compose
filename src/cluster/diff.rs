//! Layer-1 cluster capability profile diffing and policy-preserving merge (`OP-03`).
//!
//! Strictly classifies fields into three groups:
//! - **Volatile** (ignored unless `include_volatile` is set): `generated_at_unix`,
//!   `partitions[].state`, `shared_cache_paths`.
//! - **Probed capabilities** (drift-tracked): `slurm_version`, `runtimes`,
//!   `mpi_types`, `mpi_installations`, `qos`, `gpu_models`, and `partitions`
//!   (added/removed + per-partition capacity/limits/gres/features/qos).
//! - **Site-maintained policy** (never flagged as probe drift and preserved by
//!   default on profile refresh unless `--replace-policy` is explicitly passed):
//!   `distributed`, `site`, `software`, `filesystems`, `gpu`, `network`,
//!   `containers`, `slurm`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::model::{ClusterProfile, MpiInstallationProfile, PartitionProfile};

/// Direction of a capability drift change between a checked-in baseline profile
/// and a freshly probed cluster profile.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ClusterDriftKind {
    /// Capability or partition was added on the live cluster.
    Added,
    /// Capability or partition disappeared from the live cluster.
    Removed,
    /// Capability field value changed on the live cluster.
    Changed,
}

/// One detected difference between a baseline and probed cluster profile.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub(crate) struct ClusterDriftChange {
    /// Logical profile section (e.g. `slurm`, `runtimes`, `partitions`, `mpi`, `qos`, `gpu_models`).
    pub(crate) section: String,
    /// Dot/bracket path identifying the changed field (e.g. `partitions[gpu].max_time`).
    pub(crate) field: String,
    /// Added, removed, or changed.
    pub(crate) kind: ClusterDriftKind,
    /// Formatted baseline value, if present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) baseline: Option<String>,
    /// Formatted live probed value, if present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) probed: Option<String>,
    /// `true` when this field is classified as volatile (`generated_at_unix`,
    /// `partitions[].state`, `shared_cache_paths`).
    #[serde(default)]
    pub(crate) volatile: bool,
}

/// Structured drift report comparing a checked-in cluster profile against a
/// live cluster probe (`doctor cluster-report --diff` / `--check`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub(crate) struct ClusterProfileDrift {
    /// Path to the checked-in baseline profile that was compared, if loaded from disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) baseline_path: Option<PathBuf>,
    /// `true` when any included (non-ignored) drift change was found.
    pub(crate) has_drift: bool,
    /// Whether volatile fields were included in `changes` and `has_drift`.
    pub(crate) volatile_included: bool,
    /// Ordered list of detected drift changes.
    pub(crate) changes: Vec<ClusterDriftChange>,
    /// Number of volatile differences suppressed because `include_volatile` was `false`.
    pub(crate) volatile_ignored_count: usize,
}

/// Compares a baseline [`ClusterProfile`] against a live `probed` profile.
///
/// Site-maintained policy sections (`distributed`, `site`, `software`,
/// `filesystems`, `gpu`, `network`, `containers`, `slurm`) are intentionally
/// ignored because probes never author human site policy.
#[must_use]
pub(crate) fn diff_cluster_profiles(
    baseline: &ClusterProfile,
    probed: &ClusterProfile,
    include_volatile: bool,
) -> ClusterProfileDrift {
    let mut changes = Vec::new();
    let mut volatile_ignored_count = 0usize;

    // 1. Volatile top-level fields.
    if baseline.generated_at_unix != probed.generated_at_unix {
        record_change(
            &mut changes,
            &mut volatile_ignored_count,
            include_volatile,
            ClusterDriftChange {
                section: "metadata".to_string(),
                field: "generated_at_unix".to_string(),
                kind: option_kind(
                    baseline.generated_at_unix.is_some(),
                    probed.generated_at_unix.is_some(),
                ),
                baseline: baseline.generated_at_unix.map(|v| v.to_string()),
                probed: probed.generated_at_unix.map(|v| v.to_string()),
                volatile: true,
            },
        );
    }

    let base_cache = sorted_unique(&baseline.shared_cache_paths);
    let probe_cache = sorted_unique(&probed.shared_cache_paths);
    if base_cache != probe_cache {
        record_change(
            &mut changes,
            &mut volatile_ignored_count,
            include_volatile,
            ClusterDriftChange {
                section: "storage".to_string(),
                field: "shared_cache_paths".to_string(),
                kind: vec_kind(&base_cache, &probe_cache),
                baseline: format_vec_opt(&base_cache),
                probed: format_vec_opt(&probe_cache),
                volatile: true,
            },
        );
    }

    // 2. Probed Slurm version.
    if baseline.slurm_version != probed.slurm_version {
        changes.push(ClusterDriftChange {
            section: "slurm".to_string(),
            field: "slurm_version".to_string(),
            kind: option_kind(
                baseline.slurm_version.is_some(),
                probed.slurm_version.is_some(),
            ),
            baseline: baseline.slurm_version.clone(),
            probed: probed.slurm_version.clone(),
            volatile: false,
        });
    }

    // 3. Probed runtime availability.
    compare_bool_field(
        &mut changes,
        "runtimes",
        "runtimes.pyxis",
        baseline.runtimes.pyxis,
        probed.runtimes.pyxis,
    );
    compare_bool_field(
        &mut changes,
        "runtimes",
        "runtimes.enroot",
        baseline.runtimes.enroot,
        probed.runtimes.enroot,
    );
    compare_bool_field(
        &mut changes,
        "runtimes",
        "runtimes.apptainer",
        baseline.runtimes.apptainer,
        probed.runtimes.apptainer,
    );
    compare_bool_field(
        &mut changes,
        "runtimes",
        "runtimes.singularity",
        baseline.runtimes.singularity,
        probed.runtimes.singularity,
    );
    compare_bool_field(
        &mut changes,
        "runtimes",
        "runtimes.host",
        baseline.runtimes.host,
        probed.runtimes.host,
    );

    // 4. Probed sets: mpi_types, qos, gpu_models.
    compare_string_set(
        &mut changes,
        "mpi",
        "mpi_types",
        &baseline.mpi_types,
        &probed.mpi_types,
    );
    compare_string_set(&mut changes, "qos", "qos", &baseline.qos, &probed.qos);
    compare_string_set(
        &mut changes,
        "gpu_models",
        "gpu_models",
        &baseline.gpu_models,
        &probed.gpu_models,
    );

    // 5. Probed MPI installations (keyed by installation name).
    compare_mpi_installations(
        &mut changes,
        &baseline.mpi_installations,
        &probed.mpi_installations,
    );

    // 6. Probed partitions (keyed by partition name).
    compare_partitions(
        &mut changes,
        &mut volatile_ignored_count,
        include_volatile,
        &baseline.partitions,
        &probed.partitions,
    );

    let has_drift = !changes.is_empty();
    ClusterProfileDrift {
        baseline_path: None,
        has_drift,
        volatile_included: include_volatile,
        changes,
        volatile_ignored_count,
    }
}

/// Replaces probed capability fields from `probed` while preserving all
/// human-maintained site policy sections from `existing`.
#[must_use]
pub(crate) fn merge_probed_preserving_policy(
    existing: &ClusterProfile,
    probed: &ClusterProfile,
) -> ClusterProfile {
    let mut merged = probed.clone();
    for entry in &existing.mpi_installations {
        if entry.manual
            && !merged
                .mpi_installations
                .iter()
                .any(|p| p.name == entry.name && p.bin_dir == entry.bin_dir)
        {
            merged.mpi_installations.push(entry.clone());
        }
    }
    merged.distributed = existing.distributed.clone();
    merged.site = existing.site.clone();
    merged.software = existing.software.clone();
    merged.filesystems = existing.filesystems.clone();
    merged.gpu = existing.gpu.clone();
    merged.network = existing.network.clone();
    merged.containers = existing.containers.clone();
    merged.slurm = existing.slurm.clone();
    merged
}

fn record_change(
    changes: &mut Vec<ClusterDriftChange>,
    volatile_ignored_count: &mut usize,
    include_volatile: bool,
    change: ClusterDriftChange,
) {
    if change.volatile && !include_volatile {
        *volatile_ignored_count += 1;
    } else {
        changes.push(change);
    }
}

fn option_kind(has_base: bool, has_probe: bool) -> ClusterDriftKind {
    match (has_base, has_probe) {
        (false, true) => ClusterDriftKind::Added,
        (true, false) => ClusterDriftKind::Removed,
        _ => ClusterDriftKind::Changed,
    }
}

fn vec_kind(base: &[String], probe: &[String]) -> ClusterDriftKind {
    option_kind(!base.is_empty(), !probe.is_empty())
}

fn sorted_unique(values: &[String]) -> Vec<String> {
    let set: BTreeSet<String> = values.iter().cloned().collect();
    set.into_iter().collect()
}

fn format_vec_opt(values: &[String]) -> Option<String> {
    (!values.is_empty()).then(|| values.join(", "))
}

fn compare_bool_field(
    changes: &mut Vec<ClusterDriftChange>,
    section: &str,
    field: &str,
    base: bool,
    probe: bool,
) {
    if base != probe {
        changes.push(ClusterDriftChange {
            section: section.to_string(),
            field: field.to_string(),
            kind: ClusterDriftKind::Changed,
            baseline: Some(base.to_string()),
            probed: Some(probe.to_string()),
            volatile: false,
        });
    }
}

fn compare_string_set(
    changes: &mut Vec<ClusterDriftChange>,
    section: &str,
    field: &str,
    base: &[String],
    probe: &[String],
) {
    let base_norm = sorted_unique(base);
    let probe_norm = sorted_unique(probe);
    if base_norm != probe_norm {
        changes.push(ClusterDriftChange {
            section: section.to_string(),
            field: field.to_string(),
            kind: vec_kind(&base_norm, &probe_norm),
            baseline: format_vec_opt(&base_norm),
            probed: format_vec_opt(&probe_norm),
            volatile: false,
        });
    }
}

fn mpi_installation_identity_key(
    install: &MpiInstallationProfile,
    has_duplicate_name: bool,
) -> String {
    if !has_duplicate_name {
        return install.name.clone();
    }
    let discriminator = install
        .bin_dir
        .as_deref()
        .or(install.lib_dir.as_deref())
        .or_else(|| install.bind_paths.first().map(String::as_str))
        .unwrap_or("default");
    format!("{}@{discriminator}", install.name)
}

fn compare_mpi_installations(
    changes: &mut Vec<ClusterDriftChange>,
    base: &[MpiInstallationProfile],
    probe: &[MpiInstallationProfile],
) {
    let base_auto: Vec<&MpiInstallationProfile> = base.iter().filter(|i| !i.manual).collect();
    let probe_auto: Vec<&MpiInstallationProfile> = probe.iter().filter(|i| !i.manual).collect();

    let mut base_name_counts: BTreeMap<&str, usize> = BTreeMap::new();
    for install in &base_auto {
        *base_name_counts.entry(install.name.as_str()).or_insert(0) += 1;
    }
    let mut probe_name_counts: BTreeMap<&str, usize> = BTreeMap::new();
    for install in &probe_auto {
        *probe_name_counts.entry(install.name.as_str()).or_insert(0) += 1;
    }

    let is_dup = |name: &str| {
        base_name_counts.get(name).copied().unwrap_or(0) > 1
            || probe_name_counts.get(name).copied().unwrap_or(0) > 1
    };

    let base_map: BTreeMap<String, &MpiInstallationProfile> = base_auto
        .into_iter()
        .map(|i| (mpi_installation_identity_key(i, is_dup(&i.name)), i))
        .collect();
    let probe_map: BTreeMap<String, &MpiInstallationProfile> = probe_auto
        .into_iter()
        .map(|i| (mpi_installation_identity_key(i, is_dup(&i.name)), i))
        .collect();
    let keys: BTreeSet<&str> = base_map
        .keys()
        .chain(probe_map.keys())
        .map(String::as_str)
        .collect();

    for key in keys {
        match (base_map.get(key), probe_map.get(key)) {
            (None, Some(p)) => changes.push(ClusterDriftChange {
                section: "mpi".to_string(),
                field: format!("mpi_installations[{key}]"),
                kind: ClusterDriftKind::Added,
                baseline: None,
                probed: Some(format_mpi_summary(p)),
                volatile: false,
            }),
            (Some(b), None) => changes.push(ClusterDriftChange {
                section: "mpi".to_string(),
                field: format!("mpi_installations[{key}]"),
                kind: ClusterDriftKind::Removed,
                baseline: Some(format_mpi_summary(b)),
                probed: None,
                volatile: false,
            }),
            (Some(b), Some(p)) if b != p => changes.push(ClusterDriftChange {
                section: "mpi".to_string(),
                field: format!("mpi_installations[{key}]"),
                kind: ClusterDriftKind::Changed,
                baseline: Some(format_mpi_summary(b)),
                probed: Some(format_mpi_summary(p)),
                volatile: false,
            }),
            _ => {}
        }
    }
}

fn format_mpi_summary(install: &MpiInstallationProfile) -> String {
    let mut parts = vec![format!("{:?}", install.implementation)];
    if let Some(version) = install.version.as_deref() {
        parts.push(version.to_string());
    }
    if !install.mpi_types.is_empty() {
        parts.push(format!("types={}", install.mpi_types.join(",")));
    }
    if let Some(bin) = install.bin_dir.as_deref() {
        parts.push(format!("bin={bin}"));
    }
    parts.join(" ")
}

fn compare_partitions(
    changes: &mut Vec<ClusterDriftChange>,
    volatile_ignored_count: &mut usize,
    include_volatile: bool,
    base: &[PartitionProfile],
    probe: &[PartitionProfile],
) {
    let base_map: BTreeMap<&str, &PartitionProfile> =
        base.iter().map(|p| (p.name.as_str(), p)).collect();
    let probe_map: BTreeMap<&str, &PartitionProfile> =
        probe.iter().map(|p| (p.name.as_str(), p)).collect();
    let names: BTreeSet<&str> = base_map.keys().chain(probe_map.keys()).copied().collect();

    for name in names {
        match (base_map.get(name), probe_map.get(name)) {
            (None, Some(p)) => changes.push(ClusterDriftChange {
                section: "partitions".to_string(),
                field: format!("partitions[{name}]"),
                kind: ClusterDriftKind::Added,
                baseline: None,
                probed: Some(format_partition_summary(p)),
                volatile: false,
            }),
            (Some(b), None) => changes.push(ClusterDriftChange {
                section: "partitions".to_string(),
                field: format!("partitions[{name}]"),
                kind: ClusterDriftKind::Removed,
                baseline: Some(format_partition_summary(b)),
                probed: None,
                volatile: false,
            }),
            (Some(b), Some(p)) => {
                if b.state != p.state {
                    record_change(
                        changes,
                        volatile_ignored_count,
                        include_volatile,
                        ClusterDriftChange {
                            section: "partitions".to_string(),
                            field: format!("partitions[{name}].state"),
                            kind: option_kind(b.state.is_some(), p.state.is_some()),
                            baseline: b.state.clone(),
                            probed: p.state.clone(),
                            volatile: true,
                        },
                    );
                }
                compare_opt_str(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].max_time"),
                    b.max_time.as_deref(),
                    p.max_time.as_deref(),
                );
                compare_opt_str(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].default_time"),
                    b.default_time.as_deref(),
                    p.default_time.as_deref(),
                );
                compare_opt_u32(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].nodes"),
                    b.nodes,
                    p.nodes,
                );
                compare_opt_u32(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].cpus_per_node"),
                    b.cpus_per_node,
                    p.cpus_per_node,
                );
                compare_opt_str(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].gres"),
                    b.gres.as_deref(),
                    p.gres.as_deref(),
                );
                compare_string_set(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].features"),
                    &b.features,
                    &p.features,
                );
                compare_string_set(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].qos"),
                    &b.qos,
                    &p.qos,
                );
                compare_opt_str(
                    changes,
                    "partitions",
                    &format!("partitions[{name}].default_qos"),
                    b.default_qos.as_deref(),
                    p.default_qos.as_deref(),
                );
            }
            (None, None) => {}
        }
    }
}

fn format_partition_summary(part: &PartitionProfile) -> String {
    let mut parts = Vec::new();
    if let Some(nodes) = part.nodes {
        parts.push(format!("nodes={nodes}"));
    }
    if let Some(cpus) = part.cpus_per_node {
        parts.push(format!("cpus_per_node={cpus}"));
    }
    if let Some(max_time) = part.max_time.as_deref() {
        parts.push(format!("max_time={max_time}"));
    }
    if let Some(gres) = part.gres.as_deref() {
        parts.push(format!("gres={gres}"));
    }
    if parts.is_empty() {
        part.name.clone()
    } else {
        parts.join(", ")
    }
}

fn compare_opt_str(
    changes: &mut Vec<ClusterDriftChange>,
    section: &str,
    field: &str,
    base: Option<&str>,
    probe: Option<&str>,
) {
    if base != probe {
        changes.push(ClusterDriftChange {
            section: section.to_string(),
            field: field.to_string(),
            kind: option_kind(base.is_some(), probe.is_some()),
            baseline: base.map(str::to_string),
            probed: probe.map(str::to_string),
            volatile: false,
        });
    }
}

fn compare_opt_u32(
    changes: &mut Vec<ClusterDriftChange>,
    section: &str,
    field: &str,
    base: Option<u32>,
    probe: Option<u32>,
) {
    if base != probe {
        changes.push(ClusterDriftChange {
            section: section.to_string(),
            field: field.to_string(),
            kind: option_kind(base.is_some(), probe.is_some()),
            baseline: base.map(|v| v.to_string()),
            probed: probe.map(|v| v.to_string()),
            volatile: false,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::super::model::{ContainerPolicyProfile, SiteProfile};
    use super::*;

    #[test]
    fn diff_ignores_volatile_and_site_policy_by_default_and_detects_capability_drift() {
        let mut baseline = ClusterProfile {
            generated_at_unix: Some(100),
            slurm_version: Some("slurm 23.11.4".into()),
            shared_cache_paths: vec!["/pfs/a".into()],
            site: SiteProfile {
                name: Some("HAICORE".into()),
                ..SiteProfile::default()
            },
            containers: ContainerPolicyProfile {
                approved_backends: vec!["pyxis".into()],
                ..ContainerPolicyProfile::default()
            },
            partitions: vec![PartitionProfile {
                name: "gpu".into(),
                state: Some("up".into()),
                max_time: Some("1-00:00:00".into()),
                nodes: Some(16),
                ..PartitionProfile::default()
            }],
            ..ClusterProfile::default()
        };
        baseline.runtimes.pyxis = true;

        // Probed profile differs ONLY in volatile fields + missing policy -> zero drift by default!
        let mut volatile_only = baseline.clone();
        volatile_only.generated_at_unix = Some(200);
        volatile_only.shared_cache_paths = vec!["/pfs/b".into()];
        volatile_only.partitions[0].state = Some("drain".into());
        volatile_only.site = SiteProfile::default();
        volatile_only.containers = ContainerPolicyProfile::default();

        let no_drift = diff_cluster_profiles(&baseline, &volatile_only, false);
        assert!(!no_drift.has_drift);
        assert!(no_drift.changes.is_empty());
        assert_eq!(no_drift.volatile_ignored_count, 3);

        let with_volatile = diff_cluster_profiles(&baseline, &volatile_only, true);
        assert!(with_volatile.has_drift);
        assert_eq!(with_volatile.changes.len(), 3);
        assert!(with_volatile.changes.iter().all(|c| c.volatile));

        // Merge preserves site-maintained policy while adopting probed capabilities!
        let mut upgraded = volatile_only.clone();
        upgraded.slurm_version = Some("slurm 24.05.3".into());
        upgraded.partitions[0].max_time = Some("2-00:00:00".into());

        let cap_drift = diff_cluster_profiles(&baseline, &upgraded, false);
        assert!(cap_drift.has_drift);
        assert_eq!(cap_drift.changes.len(), 2);
        assert!(cap_drift.changes.iter().any(|c| c.field == "slurm_version"));
        assert!(
            cap_drift
                .changes
                .iter()
                .any(|c| c.field == "partitions[gpu].max_time")
        );

        let merged = merge_probed_preserving_policy(&baseline, &upgraded);
        assert_eq!(merged.slurm_version.as_deref(), Some("slurm 24.05.3"));
        assert_eq!(merged.partitions[0].max_time.as_deref(), Some("2-00:00:00"));
        assert_eq!(merged.site.name.as_deref(), Some("HAICORE"));
        assert_eq!(merged.containers.approved_backends, vec!["pyxis"]);
    }

    #[test]
    fn diff_tracks_added_removed_changed_partitions_mpi_runtimes_and_sets() {
        let mut baseline = ClusterProfile {
            slurm_version: None,
            mpi_types: vec!["pmix".into()],
            qos: vec!["normal".into()],
            gpu_models: vec!["a100".into()],
            mpi_installations: vec![
                MpiInstallationProfile {
                    name: "ompi-old".into(),
                    version: Some("4.1.5".into()),
                    mpi_types: vec!["pmix".into()],
                    bin_dir: Some("/opt/ompi4/bin".into()),
                    ..MpiInstallationProfile::default()
                },
                MpiInstallationProfile {
                    name: "ompi-shared".into(),
                    version: Some("4.1.6".into()),
                    mpi_types: vec!["pmix_v4".into()],
                    ..MpiInstallationProfile::default()
                },
            ],
            partitions: vec![
                PartitionProfile {
                    name: "old-cpu".into(),
                    nodes: Some(8),
                    cpus_per_node: Some(64),
                    max_time: Some("1-00:00:00".into()),
                    gres: Some("gpu:0".into()),
                    ..PartitionProfile::default()
                },
                PartitionProfile {
                    name: "gpu".into(),
                    nodes: Some(16),
                    cpus_per_node: Some(64),
                    max_time: Some("1-00:00:00".into()),
                    default_time: Some("01:00:00".into()),
                    gres: Some("gpu:a100:4".into()),
                    features: vec!["ib".into()],
                    qos: vec!["normal".into()],
                    default_qos: Some("normal".into()),
                    ..PartitionProfile::default()
                },
            ],
            ..ClusterProfile::default()
        };
        baseline.runtimes.pyxis = true;
        baseline.runtimes.enroot = true;

        let mut probed = ClusterProfile {
            slurm_version: Some("slurm 24.05.3".into()),
            mpi_types: vec!["pmix".into(), "pmix_v4".into()],
            qos: vec!["normal".into(), "high".into()],
            gpu_models: vec!["a100".into(), "h100".into()],
            mpi_installations: vec![
                MpiInstallationProfile {
                    name: "ompi-shared".into(),
                    version: Some("5.0.2".into()),
                    mpi_types: vec!["pmix_v4".into()],
                    bin_dir: Some("/opt/ompi5/bin".into()),
                    ..MpiInstallationProfile::default()
                },
                MpiInstallationProfile {
                    name: "mpich-new".into(),
                    version: Some("4.2".into()),
                    ..MpiInstallationProfile::default()
                },
            ],
            partitions: vec![
                PartitionProfile {
                    name: "gpu".into(),
                    nodes: Some(32),
                    cpus_per_node: Some(128),
                    max_time: Some("2-00:00:00".into()),
                    default_time: None,
                    gres: Some("gpu:h100:4".into()),
                    features: vec!["ib".into(), "nvlink".into()],
                    qos: vec!["normal".into(), "high".into()],
                    default_qos: Some("high".into()),
                    ..PartitionProfile::default()
                },
                PartitionProfile {
                    name: "bare-new".into(),
                    ..PartitionProfile::default()
                },
            ],
            ..ClusterProfile::default()
        };
        probed.runtimes.pyxis = true;
        probed.runtimes.apptainer = true;
        probed.runtimes.singularity = true;
        probed.runtimes.host = true;

        let drift = diff_cluster_profiles(&baseline, &probed, false);
        assert!(drift.has_drift);
        let find = |field: &str| {
            drift
                .changes
                .iter()
                .find(|c| c.field == field)
                .unwrap_or_else(|| panic!("expected drift change for {field}: {:?}", drift.changes))
        };
        assert_eq!(find("slurm_version").kind, ClusterDriftKind::Added);
        assert_eq!(find("runtimes.enroot").kind, ClusterDriftKind::Changed);
        assert_eq!(find("runtimes.apptainer").kind, ClusterDriftKind::Changed);
        assert_eq!(find("mpi_types").kind, ClusterDriftKind::Changed);
        assert_eq!(find("qos").kind, ClusterDriftKind::Changed);
        assert_eq!(find("gpu_models").kind, ClusterDriftKind::Changed);
        assert_eq!(
            find("mpi_installations[ompi-old]").kind,
            ClusterDriftKind::Removed
        );
        assert_eq!(
            find("mpi_installations[ompi-shared]").kind,
            ClusterDriftKind::Changed
        );
        assert_eq!(
            find("mpi_installations[mpich-new]").kind,
            ClusterDriftKind::Added
        );
        assert_eq!(find("partitions[old-cpu]").kind, ClusterDriftKind::Removed);
        assert_eq!(find("partitions[bare-new]").kind, ClusterDriftKind::Added);
        assert_eq!(
            find("partitions[bare-new]").probed.as_deref(),
            Some("bare-new")
        );
        assert_eq!(
            find("partitions[gpu].nodes").kind,
            ClusterDriftKind::Changed
        );
        assert_eq!(
            find("partitions[gpu].default_time").kind,
            ClusterDriftKind::Removed
        );
        assert_eq!(
            find("partitions[gpu].cpus_per_node").kind,
            ClusterDriftKind::Changed
        );
    }

    #[test]
    fn duplicate_mpi_names_and_manual_mpi_installations_are_handled_distinctly() {
        let baseline = ClusterProfile {
            mpi_installations: vec![
                MpiInstallationProfile {
                    name: "openmpi".into(),
                    version: Some("4.1.5".into()),
                    bin_dir: Some("/opt/ompi4/bin".into()),
                    ..MpiInstallationProfile::default()
                },
                MpiInstallationProfile {
                    name: "openmpi".into(),
                    version: Some("5.0.1".into()),
                    bin_dir: Some("/opt/ompi5/bin".into()),
                    ..MpiInstallationProfile::default()
                },
                MpiInstallationProfile {
                    name: "site-custom".into(),
                    version: Some("1.0".into()),
                    bin_dir: Some("/custom/mpi/bin".into()),
                    manual: true,
                    ..MpiInstallationProfile::default()
                },
            ],
            ..ClusterProfile::default()
        };
        let probed = ClusterProfile {
            mpi_installations: vec![
                MpiInstallationProfile {
                    name: "openmpi".into(),
                    version: Some("4.1.5".into()),
                    bin_dir: Some("/opt/ompi4/bin".into()),
                    ..MpiInstallationProfile::default()
                },
                MpiInstallationProfile {
                    name: "openmpi".into(),
                    version: Some("5.0.3".into()),
                    bin_dir: Some("/opt/ompi5/bin".into()),
                    ..MpiInstallationProfile::default()
                },
            ],
            ..ClusterProfile::default()
        };

        let drift = diff_cluster_profiles(&baseline, &probed, false);
        assert!(drift.has_drift);
        assert!(
            drift
                .changes
                .iter()
                .all(|c| !c.field.contains("site-custom")),
            "manual MPI installation should not trigger false removal drift: {:?}",
            drift.changes
        );
        assert!(
            drift.changes.iter().any(|c| {
                c.field.contains("openmpi")
                    && c.field.contains("/opt/ompi5/bin")
                    && c.kind == ClusterDriftKind::Changed
            }),
            "second duplicate-name MPI installation change must be detected: {:?}",
            drift.changes
        );

        let merged = merge_probed_preserving_policy(&baseline, &probed);
        assert!(
            merged
                .mpi_installations
                .iter()
                .any(|m| m.name == "site-custom" && m.manual),
            "merge_probed_preserving_policy must preserve manual MPI entries: {:?}",
            merged.mpi_installations
        );
    }
}
