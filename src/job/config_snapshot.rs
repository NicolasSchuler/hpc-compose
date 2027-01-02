//! Typed deserialization and query helpers for persisted effective Compose config snapshots.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer};

use crate::spec::EffectiveComposeConfig;

/// Serializes the effective config as YAML for the persisted job-state
/// snapshot (and `diff` comparisons), redacting resolved secret values first.
///
/// The snapshot is written to `.hpc-compose/` on a shared filesystem, so it
/// must not carry cleartext secrets. Pass the secret value set from
/// [`crate::context::ResolvedContext::secret_values`] (declared `secrets:`
/// values) so values referenced under benign env names are caught in addition
/// to name-based redaction.
pub(crate) fn effective_config_snapshot_yaml(
    config: &EffectiveComposeConfig,
    secret_values: &BTreeSet<String>,
) -> Result<String> {
    let value = crate::redaction::redacted_yaml_value(config, secret_values, false)
        .context("failed to redact effective config for snapshot")?;
    serde_norway::to_string(&value).context("failed to serialize effective config as yaml")
}

/// Lenient typed view over a persisted `config_snapshot_yaml` (or compose YAML)
/// document.
///
/// Tolerates unknown fields and older/newer schema shapes (including legacy
/// `x-slurm` blocks) so read-only consumers like service graph layout and run
/// comparisons can inspect project name, services, `depends_on`, readiness
/// probes, and Slurm resources without walking raw untyped YAML maps.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedConfigSnapshot {
    /// Top-level Compose project `name`, if declared.
    #[serde(deserialize_with = "de_opt_string")]
    pub name: Option<String>,
    /// Top-level `slurm:` configuration block, if present.
    #[serde(deserialize_with = "de_opt_struct")]
    pub slurm: Option<TypedSlurmSnapshot>,
    /// Legacy `x-slurm:` configuration block from v1 specs, if present.
    #[serde(rename = "x-slurm", deserialize_with = "de_opt_struct")]
    pub legacy_slurm: Option<TypedSlurmSnapshot>,
    /// Whether a legacy top-level `resume:` block is declared.
    #[serde(rename = "resume", deserialize_with = "de_is_non_null")]
    pub(crate) has_root_resume: bool,
    /// Declared services keyed by service name.
    #[serde(deserialize_with = "de_services_map")]
    pub services: BTreeMap<String, TypedServiceSnapshot>,
}

impl TypedConfigSnapshot {
    /// Parses a persisted config snapshot or raw compose YAML string into a
    /// lenient typed view, applying v1->v2 upgrade normalization first when
    /// applicable and falling back to direct lenient YAML parsing.
    pub fn from_yaml_str(raw: &str) -> Result<Self> {
        let value = crate::spec::parse_upgraded_snapshot_yaml(raw).or_else(|_| {
            serde_norway::from_str::<serde_norway::Value>(raw).map_err(anyhow::Error::from)
        })?;
        serde_norway::from_value(value).context("failed to decode typed config snapshot")
    }

    /// Returns the effective top-level Slurm block (`slurm:` or legacy `x-slurm:`).
    #[must_use]
    pub fn effective_slurm(&self) -> Option<&TypedSlurmSnapshot> {
        self.slurm.as_ref().or(self.legacy_slurm.as_ref())
    }

    /// Returns `true` when the snapshot declares a non-null `slurm.resume`,
    /// `x-slurm.resume`, or legacy top-level `resume` block.
    #[must_use]
    pub(crate) fn has_resume(&self) -> bool {
        self.has_root_resume || self.effective_slurm().is_some_and(|s| s.has_resume)
    }

    /// Returns `true` when `slurm.requeue` (or legacy `x-slurm.requeue`) is
    /// explicitly enabled in the snapshot.
    #[must_use]
    pub(crate) fn requeue_enabled(&self) -> bool {
        self.effective_slurm().and_then(|s| s.requeue) == Some(true)
    }

    /// Returns the effective job display name (`slurm.job_name`, else root `name`).
    #[must_use]
    pub fn effective_job_name(&self) -> Option<String> {
        self.effective_slurm()
            .and_then(|slurm| slurm.job_name.as_deref())
            .or(self.name.as_deref())
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
    }
}

/// Top-level `slurm:` (or legacy `x-slurm:`) section of a [`TypedConfigSnapshot`].
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedSlurmSnapshot {
    /// Explicit Slurm job name (`slurm.job_name`).
    #[serde(deserialize_with = "de_opt_string")]
    pub job_name: Option<String>,
    /// Services whose completion ends the allocation (`slurm.complete_on`).
    #[serde(deserialize_with = "de_string_list")]
    pub complete_on: Vec<String>,
    /// Requested Slurm partition.
    #[serde(deserialize_with = "de_opt_string")]
    pub partition: Option<String>,
    /// Requested Slurm billing account.
    #[serde(deserialize_with = "de_opt_string")]
    pub account: Option<String>,
    /// Requested Slurm QOS.
    #[serde(deserialize_with = "de_opt_string")]
    pub qos: Option<String>,
    /// Requested walltime string.
    #[serde(deserialize_with = "de_opt_scalar")]
    pub time: Option<String>,
    /// Requested allocation node count.
    #[serde(deserialize_with = "de_opt_u64")]
    pub nodes: Option<u64>,
    /// Requested total task count.
    #[serde(deserialize_with = "de_opt_u64")]
    pub ntasks: Option<u64>,
    /// Requested tasks per node.
    #[serde(deserialize_with = "de_opt_u64")]
    pub ntasks_per_node: Option<u64>,
    /// Requested CPUs per task.
    #[serde(deserialize_with = "de_opt_u64")]
    pub cpus_per_task: Option<u64>,
    /// Requested memory specification.
    #[serde(deserialize_with = "de_opt_scalar")]
    pub mem: Option<String>,
    /// Requested generic resource (`--gres`) string.
    #[serde(deserialize_with = "de_opt_string")]
    pub gres: Option<String>,
    /// Requested total GPU count.
    #[serde(deserialize_with = "de_opt_u32")]
    pub gpus: Option<u32>,
    /// Requested GPUs per node.
    #[serde(deserialize_with = "de_opt_u32")]
    pub gpus_per_node: Option<u32>,
    /// Requested GPUs per task.
    #[serde(deserialize_with = "de_opt_u32")]
    pub gpus_per_task: Option<u32>,
    /// Requested CPUs per GPU.
    #[serde(deserialize_with = "de_opt_u32")]
    pub cpus_per_gpu: Option<u32>,
    /// Requested memory per GPU.
    #[serde(deserialize_with = "de_opt_scalar")]
    pub mem_per_gpu: Option<String>,
    /// Requested Slurm node feature constraint.
    #[serde(deserialize_with = "de_opt_string")]
    pub constraint: Option<String>,
    /// Whether a non-null `resume` block is configured under `slurm`/`x-slurm`.
    #[serde(rename = "resume", deserialize_with = "de_is_non_null")]
    pub(crate) has_resume: bool,
    /// Whether `requeue` is enabled under `slurm`/`x-slurm`.
    #[serde(deserialize_with = "de_opt_bool")]
    pub(crate) requeue: Option<bool>,
}

/// One `services.<name>` entry inside a [`TypedConfigSnapshot`].
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedServiceSnapshot {
    /// Container image reference, if declared.
    #[serde(deserialize_with = "de_opt_string")]
    pub image: Option<String>,
    /// Normalized `depends_on` edges declared on this service.
    #[serde(deserialize_with = "de_depends_on")]
    pub depends_on: Vec<TypedDependsOnEntry>,
    /// Top-level `readiness` probe definition, if present.
    #[serde(deserialize_with = "de_opt_struct")]
    pub readiness: Option<TypedReadinessSnapshot>,
    /// Compose `healthcheck` definition, if present.
    #[serde(deserialize_with = "de_opt_struct")]
    pub healthcheck: Option<TypedHealthcheckSnapshot>,
    /// Per-service `slurm:` settings, if present.
    #[serde(deserialize_with = "de_opt_struct")]
    pub slurm: Option<TypedServiceSlurmSnapshot>,
    /// Legacy per-service `x-slurm:` settings from v1 specs, if present.
    #[serde(rename = "x-slurm", deserialize_with = "de_opt_struct")]
    pub legacy_slurm: Option<TypedServiceSlurmSnapshot>,
    /// Published `ports:` entries.
    #[serde(deserialize_with = "de_ports")]
    pub ports: Vec<TypedPortSnapshot>,
    /// Internal `expose:` entries.
    #[serde(deserialize_with = "de_ports")]
    pub expose: Vec<TypedPortSnapshot>,
    /// Compose `deploy:` block, if present.
    #[serde(deserialize_with = "de_opt_struct")]
    pub deploy: Option<TypedDeploySnapshot>,
}

impl TypedServiceSnapshot {
    /// Returns the effective per-service Slurm block (`slurm:` or legacy `x-slurm:`).
    #[must_use]
    pub fn effective_slurm(&self) -> Option<&TypedServiceSlurmSnapshot> {
        self.slurm.as_ref().or(self.legacy_slurm.as_ref())
    }

    /// Returns the service's readiness spec, checking both top-level `readiness`
    /// and legacy `slurm.readiness`.
    #[must_use]
    pub fn effective_readiness(&self) -> Option<&TypedReadinessSnapshot> {
        self.readiness
            .as_ref()
            .or_else(|| self.effective_slurm().and_then(|s| s.readiness.as_ref()))
    }
}

/// One normalized `depends_on` edge declaration on a service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedDependsOnEntry {
    /// Name of the upstream service depended upon.
    pub service: String,
    /// Optional raw condition string (e.g. `service_healthy`).
    pub condition: Option<String>,
}

/// Per-service `slurm:` (or legacy `x-slurm:`) resource & placement settings.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedServiceSlurmSnapshot {
    /// Requested node count for this service step.
    #[serde(deserialize_with = "de_opt_u64")]
    pub nodes: Option<u64>,
    /// Requested task count for this service step.
    #[serde(deserialize_with = "de_opt_u64")]
    pub ntasks: Option<u64>,
    /// Requested tasks per node for this service step.
    #[serde(deserialize_with = "de_opt_u64")]
    pub ntasks_per_node: Option<u64>,
    /// Requested CPUs per task for this service step.
    #[serde(deserialize_with = "de_opt_u64")]
    pub cpus_per_task: Option<u64>,
    /// Requested memory for this service step.
    #[serde(deserialize_with = "de_opt_scalar")]
    pub mem: Option<String>,
    /// Requested GPU count for this service step.
    #[serde(deserialize_with = "de_opt_u32")]
    pub gpus: Option<u32>,
    /// Requested GPUs per node for this service step.
    #[serde(deserialize_with = "de_opt_u32")]
    pub gpus_per_node: Option<u32>,
    /// Requested GPUs per task for this service step.
    #[serde(deserialize_with = "de_opt_u32")]
    pub gpus_per_task: Option<u32>,
    /// Requested CPUs per GPU for this service step.
    #[serde(deserialize_with = "de_opt_u32")]
    pub cpus_per_gpu: Option<u32>,
    /// Requested memory per GPU for this service step.
    #[serde(deserialize_with = "de_opt_scalar")]
    pub mem_per_gpu: Option<String>,
    /// Requested generic resource (`--gres`) string for this service step.
    #[serde(deserialize_with = "de_opt_string")]
    pub gres: Option<String>,
    /// Explicit node index placement (`slurm.node_index`).
    #[serde(deserialize_with = "de_opt_scalar")]
    pub node_index: Option<String>,
    /// Structured placement hints (`slurm.placement`).
    #[serde(deserialize_with = "de_opt_struct")]
    pub placement: Option<TypedPlacementSnapshot>,
    /// Legacy readiness probe nested under `slurm.readiness`.
    #[serde(deserialize_with = "de_opt_struct")]
    pub readiness: Option<TypedReadinessSnapshot>,
}

/// Per-service `slurm.placement` fields.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedPlacementSnapshot {
    /// Explicit node range string (e.g. `0-1`).
    #[serde(deserialize_with = "de_opt_scalar")]
    pub node_range: Option<String>,
    /// Companion service to co-locate with (`share_with`).
    #[serde(deserialize_with = "de_opt_string")]
    pub share_with: Option<String>,
    /// Requested node count within the allocation.
    #[serde(deserialize_with = "de_opt_u64")]
    pub node_count: Option<u64>,
    /// Requested percentage of allocation nodes.
    #[serde(deserialize_with = "de_opt_u64")]
    pub node_percent: Option<u64>,
}

/// Per-service `readiness` probe view.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedReadinessSnapshot {
    /// Readiness probe kind (`tcp`, `http`, `log`, `cmd`, `sleep`, ...).
    #[serde(rename = "type", deserialize_with = "de_opt_string")]
    pub kind: Option<String>,
    /// Target port for TCP readiness checks.
    #[serde(deserialize_with = "de_opt_scalar")]
    pub port: Option<String>,
    /// Target URL for HTTP readiness checks.
    #[serde(deserialize_with = "de_opt_string")]
    pub url: Option<String>,
    /// Delay duration in seconds for `sleep` readiness checks.
    #[serde(deserialize_with = "de_opt_u64")]
    pub seconds: Option<u64>,
}

/// Compose `healthcheck` view for fallback compose files.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedHealthcheckSnapshot {
    /// Whether the Compose healthcheck is explicitly disabled.
    #[serde(deserialize_with = "de_opt_bool")]
    pub disable: Option<bool>,
    /// Command shape of `healthcheck.test`.
    #[serde(deserialize_with = "de_opt_healthcheck_test")]
    pub test: Option<TypedHealthcheckTest>,
}

/// Command shape inside Compose `healthcheck.test`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedHealthcheckTest {
    /// Sequence form (e.g. `["CMD", "curl", ...]`).
    Sequence(Vec<String>),
    /// Single shell string form.
    Shell(String),
    /// Any other non-null YAML shape.
    Opaque,
}

/// Published or exposed port entry inside a service snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedPortSnapshot {
    /// Normalized display label (e.g. `8080:80` or `6379`).
    pub label: String,
}

/// Compose `deploy.resources.reservations.devices` view for GPU counting.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedDeploySnapshot {
    /// Nested `deploy.resources` block.
    #[serde(deserialize_with = "de_opt_struct")]
    pub resources: Option<TypedDeployResources>,
}

/// Compose `deploy.resources` section.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedDeployResources {
    /// Nested `deploy.resources.reservations` block.
    #[serde(deserialize_with = "de_opt_struct")]
    pub reservations: Option<TypedDeployReservations>,
}

/// Compose `deploy.resources.reservations` section.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedDeployReservations {
    /// Reserved devices declared on the service.
    #[serde(deserialize_with = "de_devices")]
    pub devices: Vec<TypedDeviceReservation>,
}

/// One Compose device reservation entry.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TypedDeviceReservation {
    /// Device driver name (e.g. `nvidia`).
    #[serde(deserialize_with = "de_opt_string")]
    pub driver: Option<String>,
    /// Requested device count.
    #[serde(deserialize_with = "de_opt_u32")]
    pub count: Option<u32>,
    /// Requested device capabilities (e.g. `["gpu"]`).
    #[serde(deserialize_with = "de_string_list")]
    pub capabilities: Vec<String>,
}

fn de_is_non_null<'de, D>(deserializer: D) -> std::result::Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<serde_norway::Value>::deserialize(deserializer)
        .ok()
        .flatten()
        .is_some_and(|value| !value.is_null()))
}

fn scalar_from_value(value: &serde_norway::Value) -> Option<String> {
    match value {
        serde_norway::Value::String(text) => Some(text.clone()),
        serde_norway::Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn de_opt_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(value.and_then(|v| v.as_str().map(str::to_string)))
}

fn de_opt_scalar<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(value.as_ref().and_then(scalar_from_value))
}

fn de_opt_u64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(value.and_then(|v| v.as_u64()))
}

fn de_opt_u32<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(value
        .and_then(|v| v.as_u64())
        .and_then(|n| u32::try_from(n).ok()))
}

fn de_opt_bool<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(value.and_then(|v| v.as_bool()))
}

fn de_opt_struct<'de, D: Deserializer<'de>, T: serde::de::DeserializeOwned>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(value.and_then(|v| serde_norway::from_value::<T>(v).ok()))
}

fn de_string_list<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(match value {
        Some(serde_norway::Value::Sequence(items)) => items
            .iter()
            .filter_map(serde_norway::Value::as_str)
            .map(str::to_string)
            .collect(),
        Some(serde_norway::Value::String(single)) => vec![single],
        _ => Vec::new(),
    })
}

fn de_services_map<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, TypedServiceSnapshot>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    let mut out = BTreeMap::new();
    if let Some(serde_norway::Value::Mapping(map)) = value {
        for (key, val) in map {
            let Some(name) = key.as_str() else {
                continue;
            };
            let svc = serde_norway::from_value::<TypedServiceSnapshot>(val).unwrap_or_default();
            out.insert(name.to_string(), svc);
        }
    }
    Ok(out)
}

fn de_depends_on<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<TypedDependsOnEntry>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(match value {
        Some(serde_norway::Value::Sequence(items)) => items
            .iter()
            .filter_map(serde_norway::Value::as_str)
            .map(|service| TypedDependsOnEntry {
                service: service.to_string(),
                condition: None,
            })
            .collect(),
        Some(serde_norway::Value::Mapping(map)) => map
            .iter()
            .filter_map(|(name, spec)| {
                let service = name.as_str()?.to_string();
                let condition = match spec {
                    serde_norway::Value::String(short) => Some(short.clone()),
                    serde_norway::Value::Mapping(_) => spec
                        .get("condition")
                        .and_then(serde_norway::Value::as_str)
                        .map(str::to_string),
                    _ => None,
                };
                Some(TypedDependsOnEntry { service, condition })
            })
            .collect(),
        _ => Vec::new(),
    })
}

fn de_opt_healthcheck_test<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<TypedHealthcheckTest>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    Ok(value.map(|val| match val {
        serde_norway::Value::Sequence(items) => TypedHealthcheckTest::Sequence(
            items
                .iter()
                .filter_map(serde_norway::Value::as_str)
                .map(str::to_string)
                .collect(),
        ),
        serde_norway::Value::String(command) => TypedHealthcheckTest::Shell(command),
        _ => TypedHealthcheckTest::Opaque,
    }))
}

fn de_ports<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<TypedPortSnapshot>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    let Some(serde_norway::Value::Sequence(items)) = value else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for item in items {
        let label = match &item {
            serde_norway::Value::Mapping(_) => {
                let target = item.get("target").and_then(scalar_from_value);
                let published = item.get("published").and_then(scalar_from_value);
                match (published, target) {
                    (Some(published), Some(target)) => Some(format!("{published}:{target}")),
                    (None, Some(target)) => Some(target),
                    _ => None,
                }
            }
            other => scalar_from_value(other),
        };
        if let Some(label) = label {
            out.push(TypedPortSnapshot { label });
        }
    }
    Ok(out)
}

fn de_devices<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<TypedDeviceReservation>, D::Error> {
    let value = Option::<serde_norway::Value>::deserialize(deserializer)?;
    let Some(serde_norway::Value::Sequence(items)) = value else {
        return Ok(Vec::new());
    };
    Ok(items
        .into_iter()
        .filter_map(|item| serde_norway::from_value::<TypedDeviceReservation>(item).ok())
        .collect())
}

#[cfg(test)]
mod tests {
    //! Typed deserialization and query helpers for persisted effective Compose config snapshots.

    use std::collections::{BTreeMap, BTreeSet};
    use std::fs;

    use super::*;
    use crate::spec::ComposeSpec;

    #[test]
    fn effective_config_snapshot_persists_exact_redacted_yaml_bytes() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            r#"name: snapshot-demo
slurm:
  cache_dir: /shared/hpc-compose-cache
services:
  app:
    image: alpine:3.20
    command: echo prefix-literal-secret-suffix
    environment:
      API_TOKEN: name-sensitive
      MIRROR: literal-secret
      SAFE: visible
"#,
        )
        .expect("write compose fixture");

        let mut spec = ComposeSpec::load(&compose).expect("load compose fixture");
        let plan = crate::planner::build_plan(&compose, spec.clone()).expect("build plan");
        spec.slurm = plan.slurm.clone();
        let normalized_policies = plan
            .ordered_services
            .iter()
            .map(|service| (service.name.clone(), service.failure_policy.clone()))
            .collect::<BTreeMap<_, _>>();
        let effective = spec
            .effective_config(&plan.cache_dir, &normalized_policies)
            .expect("effective config");
        let secret_values = BTreeSet::from(["literal-secret".to_string()]);
        let snapshot =
            effective_config_snapshot_yaml(&effective, &secret_values).expect("snapshot yaml");

        let expected = r#"name: snapshot-demo
runtime:
  backend: pyxis
  gpu: auto
slurm:
  cache_dir: /shared/hpc-compose-cache
services:
  app:
    image: alpine:3.20
    command: echo prefix-<redacted>-suffix
    environment:
      API_TOKEN: <redacted>
      MIRROR: <redacted>
      SAFE: visible
    slurm:
      failure_policy:
        mode: fail_job
"#;
        assert_eq!(snapshot.as_bytes(), expected.as_bytes());

        // The watchdog and telemetry readers load the snapshot back as the
        // typed config, so every field the writer omits must be optional.
        let reloaded: EffectiveComposeConfig = serde_norway::from_str(&snapshot)
            .expect("snapshot loads back as the typed effective config");
        assert!(reloaded.modules.is_empty() && reloaded.spack.is_none());
        assert!(
            reloaded.services["app"].modules.is_empty() && reloaded.services["app"].spack.is_none()
        );

        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        let script_path = tmpdir.path().join("job.sbatch");
        fs::write(&script_path, "#!/bin/sh\n").expect("write script");
        let options = crate::job::SubmissionRecordBuildOptions {
            config_snapshot_yaml: Some(snapshot.clone()),
            ..crate::job::SubmissionRecordBuildOptions::default()
        };
        let record = crate::job::build_submission_record_with_options(
            &compose,
            tmpdir.path(),
            &script_path,
            &runtime_plan,
            "12345",
            &options,
        )
        .expect("build record");
        crate::job::write_submission_record(&record).expect("persist record");
        let persisted = crate::job::load_submission_record(&compose, Some("12345"))
            .expect("reload persisted record");
        assert_eq!(
            persisted.config_snapshot_yaml.as_deref().map(str::as_bytes),
            Some(expected.as_bytes())
        );
    }

    #[test]
    fn typed_config_snapshot_decodes_resources_dependencies_readiness_and_tolerates_unknown_fields()
    {
        let yaml = r#"
name: demo-exp
future_root_field: [1, 2, 3]
slurm:
  job_name: train-run
  partition: gpu
  nodes: 2
  gpus: 8
  time: "02:00:00"
  complete_on: bench
  unknown_slurm_flag: true
services:
  server:
    image: vllm/vllm-openai:latest
    unknown_service_flag: { nested: value }
    readiness:
      type: http
      url: "http://127.0.0.1:8000/health"
    slurm:
      gpus: 4
      placement:
        node_range: "0"
  bench:
    image: python:3.12
    depends_on:
      server:
        condition: service_healthy
    ports: ["8080:80", { published: 8443, target: 443 }]
"#;
        let parsed = TypedConfigSnapshot::from_yaml_str(yaml).expect("typed snapshot");
        assert_eq!(parsed.name.as_deref(), Some("demo-exp"));
        assert_eq!(parsed.effective_job_name().as_deref(), Some("train-run"));
        let slurm = parsed.effective_slurm().expect("slurm");
        assert_eq!(slurm.partition.as_deref(), Some("gpu"));
        assert_eq!(slurm.nodes, Some(2));
        assert_eq!(slurm.gpus, Some(8));
        assert_eq!(slurm.time.as_deref(), Some("02:00:00"));
        assert_eq!(slurm.complete_on, vec!["bench".to_string()]);

        let server = &parsed.services["server"];
        assert_eq!(server.image.as_deref(), Some("vllm/vllm-openai:latest"));
        assert_eq!(
            server.effective_readiness().and_then(|r| r.kind.as_deref()),
            Some("http")
        );
        assert_eq!(server.effective_slurm().and_then(|s| s.gpus), Some(4));

        let bench = &parsed.services["bench"];
        assert_eq!(
            bench.depends_on,
            vec![TypedDependsOnEntry {
                service: "server".to_string(),
                condition: Some("service_healthy".to_string()),
            }]
        );
        assert_eq!(
            bench.ports,
            vec![
                TypedPortSnapshot {
                    label: "8080:80".to_string()
                },
                TypedPortSnapshot {
                    label: "8443:443".to_string()
                },
            ]
        );
    }

    #[test]
    fn typed_config_snapshot_detects_resume_and_requeue_without_substring_false_positives() {
        let with_slurm_resume = TypedConfigSnapshot::from_yaml_str(
            "name: a\nslurm:\n  requeue: true\n  resume:\n    dir: /checkpoints\n",
        )
        .expect("parse slurm resume");
        assert!(with_slurm_resume.has_resume());
        assert!(with_slurm_resume.requeue_enabled());

        let with_legacy_resume = TypedConfigSnapshot::from_yaml_str(
            "name: b\nx-slurm:\n  requeue: false\n  resume: /legacy\n",
        )
        .expect("parse legacy resume");
        assert!(with_legacy_resume.has_resume());
        assert!(!with_legacy_resume.requeue_enabled());

        let with_root_resume =
            TypedConfigSnapshot::from_yaml_str("name: c\nresume:\n  dir: /old\n")
                .expect("parse root resume");
        assert!(with_root_resume.has_resume());

        let comment_and_null = TypedConfigSnapshot::from_yaml_str(
            "name: d\nslurm:\n  # resume: /commented\n  resume: null\nservices:\n  app:\n    command: |\n      echo\n      resume: not-a-key\n",
        )
        .expect("parse comment/null");
        assert!(!comment_and_null.has_resume());
        assert!(!comment_and_null.requeue_enabled());
    }
}
