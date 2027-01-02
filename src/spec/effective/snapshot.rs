//! Resilient partial readers over persisted or publish-redacted config snapshots.

use anyhow::Result;

use super::{EffectiveComposeConfig, EffectiveWatchdogConfig};
use crate::spec::migrate_v1::parse_upgraded_snapshot_yaml;
use crate::spec::observability::{ExtractRuleSpec, PhaseSpec};
use crate::spec::validation::{SpecDuration, gres_requests_gpu};

fn slurm_section(doc: &serde_norway::Value) -> Option<&serde_norway::Mapping> {
    doc.get("slurm")
        .or_else(|| doc.get("x-slurm"))
        .and_then(serde_norway::Value::as_mapping)
}

fn slurm_mapping_requests_gpu(map: &serde_norway::Mapping) -> bool {
    ["gpus", "gpus_per_node", "gpus_per_task", "cpus_per_gpu"]
        .iter()
        .any(|key| {
            map.get(*key)
                .and_then(serde_norway::Value::as_u64)
                .unwrap_or(0)
                > 0
        })
        || map.get("mem_per_gpu").is_some_and(|value| !value.is_null())
        || map
            .get("gres")
            .and_then(serde_norway::Value::as_str)
            .is_some_and(gres_requests_gpu)
}

/// The resources a persisted config snapshot asks Slurm for. Fields the spec
/// leaves to the cluster are `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(default)]
pub(crate) struct SnapshotResources {
    pub(crate) nodes: Option<u64>,
    pub(crate) ntasks: Option<u64>,
    pub(crate) ntasks_per_node: Option<u64>,
    pub(crate) cpus_per_task: Option<u64>,
    pub(crate) gpus: Option<u64>,
    pub(crate) gpus_per_node: Option<u64>,
    pub(crate) gpus_per_task: Option<u64>,
    pub(crate) gres: Option<String>,
    pub(crate) mem: Option<String>,
    pub(crate) partition: Option<String>,
}

impl EffectiveComposeConfig {
    /// The Slurm resources a persisted or publish-redacted config snapshot
    /// asks for; `None` when it cannot be read.
    #[must_use]
    pub(crate) fn snapshot_resources(snapshot_yaml: &str) -> Option<SnapshotResources> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?.clone();
        serde_norway::from_value(serde_norway::Value::Mapping(slurm)).ok()
    }

    /// Parses declared `slurm.phases` directly from a persisted or
    /// publish-redacted config snapshot (upgrading legacy v1 snapshots in
    /// memory) without requiring unrelated fields to remain intact.
    #[must_use]
    pub(crate) fn snapshot_declared_phases(snapshot_yaml: &str) -> Option<Vec<PhaseSpec>> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        match slurm.get("phases") {
            Some(value) if !value.is_null() => serde_norway::from_value(value.clone()).ok(),
            _ => Some(Vec::new()),
        }
    }

    /// Parses `slurm.watchdog` directly from a persisted or publish-redacted
    /// config snapshot (upgrading legacy v1 snapshots in memory), ignoring
    /// redacted fields outside `slurm.watchdog`.
    pub(crate) fn snapshot_watchdog_config(
        snapshot_yaml: &str,
    ) -> Result<Option<EffectiveWatchdogConfig>> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml)?;
        let Some(slurm) = slurm_section(&doc) else {
            anyhow::bail!("missing slurm section in config snapshot");
        };
        match slurm.get("watchdog") {
            Some(value) if !value.is_null() => Ok(Some(serde_norway::from_value(value.clone())?)),
            _ => Ok(None),
        }
    }

    /// Parses the requested allocation node count (`slurm.nodes`, defaulting
    /// to `1`) from a persisted or publish-redacted config snapshot.
    #[must_use]
    pub(crate) fn snapshot_allocation_nodes(snapshot_yaml: &str) -> Option<u32> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        match slurm.get("nodes") {
            Some(value) if !value.is_null() => value
                .as_u64()
                .filter(|&nodes| nodes > 0)
                .and_then(|nodes| u32::try_from(nodes).ok()),
            _ => Some(1),
        }
    }

    /// Parses the positive telemetry sampler interval (`slurm.metrics.interval`)
    /// from a persisted or publish-redacted config snapshot.
    #[must_use]
    pub(crate) fn snapshot_metrics_interval_seconds(snapshot_yaml: &str) -> Option<u64> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        let metrics = slurm.get("metrics")?.as_mapping()?;
        let interval = metrics
            .get("interval")
            .or_else(|| metrics.get("interval_seconds"))?;
        let duration: SpecDuration = serde_norway::from_value(interval.clone()).ok()?;
        let seconds = duration.as_seconds();
        (seconds > 0).then_some(seconds)
    }

    /// Reports whether the allocation or any service in a persisted or
    /// publish-redacted config snapshot explicitly requests GPUs.
    #[must_use]
    pub(crate) fn snapshot_requests_gpu(snapshot_yaml: &str) -> Option<bool> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        if slurm_mapping_requests_gpu(slurm) {
            return Some(true);
        }
        let service_requests = doc
            .get("services")
            .and_then(serde_norway::Value::as_mapping)
            .is_some_and(|services| {
                services.values().any(|service| {
                    service
                        .as_mapping()
                        .and_then(|map| map.get("slurm").or_else(|| map.get("x-slurm")))
                        .and_then(serde_norway::Value::as_mapping)
                        .is_some_and(slurm_mapping_requests_gpu)
                })
            });
        Some(service_requests)
    }

    /// Parses `slurm.extract` rules from a persisted or publish-redacted
    /// config snapshot.
    #[must_use]
    pub(crate) fn snapshot_extract_rules(snapshot_yaml: &str) -> Vec<ExtractRuleSpec> {
        let Ok(doc) = parse_upgraded_snapshot_yaml(snapshot_yaml) else {
            return Vec::new();
        };
        slurm_section(&doc)
            .and_then(|slurm| slurm.get("extract"))
            .and_then(|value| serde_norway::from_value(value.clone()).ok())
            .unwrap_or_default()
    }
}
