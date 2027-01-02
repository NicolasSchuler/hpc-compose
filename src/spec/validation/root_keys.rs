//! Top-level and service key allowlist checks, version guards, and authoring hints.

use anyhow::{Result, bail};
use serde_norway::{Mapping, Value};

use super::slurm_syntax::validate_service_name;
use super::{ROOT_ALLOWED_KEYS, SERVICE_ALLOWED_KEYS};
use crate::spec_error::SpecError;
use crate::suggest;

const SUPPORTED_SPEC_VERSION: &str = "2";

/// Per-service `slurm` fields that select the allocation's partition/account/qos.
/// These are job-level attributes fixed at submission: one hpc-compose allocation
/// runs in a single partition/account/qos, so they cannot be routed per service.
/// Rejected with a teaching error instead of serde's opaque "unknown field".
const SERVICE_SLURM_ALLOCATION_ROUTING_FIELDS: &[&str] = &["partition", "qos", "account"];

/// Published Docker Compose migration guide, linked from migration hints.
const COMPOSE_MIGRATION_GUIDE_URL: &str =
    "https://nicolasschuler.github.io/hpc-compose/docker-compose-migration.html";

pub(in super::super) fn validate_root(value: &Value) -> Result<()> {
    let Some(root) = value.as_mapping() else {
        return Err(SpecError::InvalidFieldType {
            field: "root".into(),
            got: "non-mapping".into(),
        }
        .into());
    };
    validate_spec_version(root)?;
    let mut unsupported = Vec::new();
    collect_unsupported_mapping_keys("root", root, ROOT_ALLOWED_KEYS, &mut unsupported)?;
    let services_key = Value::String("services".into());
    let Some(services) = root.get(&services_key) else {
        if !unsupported.is_empty() {
            return Err(unsupported_keys_error(unsupported));
        }
        return Err(SpecError::MissingServices.into());
    };
    let Some(service_map) = services.as_mapping() else {
        if !unsupported.is_empty() {
            return Err(unsupported_keys_error(unsupported));
        }
        return Err(SpecError::InvalidFieldType {
            field: "services".into(),
            got: "non-mapping".into(),
        }
        .into());
    };
    for (name, service) in service_map {
        let Some(service_name) = name.as_str() else {
            bail!("service names must be strings");
        };
        validate_service_name(service_name)?;
        let Some(service_mapping) = service.as_mapping() else {
            if !unsupported.is_empty() {
                return Err(unsupported_keys_error(unsupported));
            }
            return Err(SpecError::InvalidFieldType {
                field: service_name.to_string(),
                got: "non-mapping".into(),
            }
            .into());
        };
        collect_unsupported_mapping_keys(
            &format!("service '{service_name}'"),
            service_mapping,
            SERVICE_ALLOWED_KEYS,
            &mut unsupported,
        )?;
        collect_service_slurm_allocation_routing_fields(
            service_name,
            service_mapping,
            &mut unsupported,
        );
    }
    if !unsupported.is_empty() {
        return Err(unsupported_keys_error(unsupported));
    }
    for (name, service) in service_map {
        if let (Some(service_name), Some(service_mapping)) = (name.as_str(), service.as_mapping()) {
            validate_script_conflicts(service_name, service_mapping)?;
        }
    }
    Ok(())
}

fn validate_spec_version(root: &Mapping) -> Result<()> {
    let version_key = Value::String("version".into());
    let Some(value) = root.get(&version_key) else {
        return Ok(());
    };
    let version = spec_version_label(value)?;
    if version == SUPPORTED_SPEC_VERSION {
        return Ok(());
    }
    Err(SpecError::UnsupportedSpecVersion {
        version: version.clone(),
        supported: SUPPORTED_SPEC_VERSION,
        help_text: migration_hint_for_version(&version),
    }
    .into())
}

fn spec_version_label(value: &Value) -> Result<String> {
    match value {
        Value::String(version) => Ok(version.clone()),
        Value::Number(version) => {
            if version.as_u64() == Some(2) {
                Ok(SUPPORTED_SPEC_VERSION.to_string())
            } else {
                Ok(version.to_string())
            }
        }
        other => Err(SpecError::InvalidSpecVersion {
            got: value_kind(other).to_string(),
        }
        .into()),
    }
}

fn migration_hint_for_version(version: &str) -> String {
    if version == "1" {
        return "hpc-compose v0.5+ uses spec version \"2\" (with `slurm:`, `prepare:`, `modules:`, `spack:`, and duration strings). Run `hpc-compose lint --migrate --dry-run` to preview automatic migration, then `hpc-compose lint --migrate` to upgrade in place.".to_string();
    }
    if looks_like_docker_compose_version(version) {
        return format!(
            "Top-level `version` is the hpc-compose schema version, not a Docker Compose version. Use `version: \"2\"` or omit `version` after migrating; see {COMPOSE_MIGRATION_GUIDE_URL}"
        );
    }
    "Use `version: \"2\"` or omit `version` for v2 specs. Upgrade hpc-compose if this file targets a newer schema.".to_string()
}

fn looks_like_docker_compose_version(version: &str) -> bool {
    matches!(
        version,
        "3" | "3.0" | "3.1" | "3.2" | "3.3" | "3.4" | "3.5" | "3.6" | "3.7" | "3.8" | "3.9"
    ) || version.starts_with("2.")
        || version.starts_with("3.")
}

fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Sequence(_) => "sequence",
        Value::Mapping(_) => "mapping",
        Value::Tagged(_) => "tagged value",
    }
}

/// Adds author-facing detail when an untagged string/list/map decoder failed.
/// Called only after serde rejects the document, so successful YAML meanings
/// (including null option values and explicit string tags) stay unchanged.
pub(in super::super) fn explain_authoring_type_error(
    value: &Value,
    path: &serde_path_to_error::Path,
) -> Option<SpecError> {
    use serde_path_to_error::Segment;

    let mut current = value;
    for segment in path {
        current = match segment {
            Segment::Map { key } => current.as_mapping()?.get(Value::String(key.clone()))?,
            Segment::Seq { index } => current.as_sequence()?.get(*index)?,
            _ => return None,
        };
    }
    let keys = path
        .iter()
        .map(|segment| match segment {
            Segment::Map { key } => Some(key.as_str()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    // Only these fields use the untagged authoring DTOs. Other `env` keys
    // have different contracts: secret.env is a variable-name string and
    // slurm.env is a mapping, so their serde diagnostics remain authoritative.
    let key = match keys.as_slice() {
        ["environment"] => "environment",
        [
            "services",
            _,
            key @ ("command" | "entrypoint" | "env_file" | "environment"),
        ] => *key,
        ["services", _, "prepare", "env"] => "env",
        _ => return None,
    };
    let field = path.to_string();
    let (expected, help) = match key {
        "command" | "entrypoint" => (
            "a string or a list of strings",
            "Use shell form (`command: echo hello`) or an argument list (`command: [\"echo\", \"hello\"]`). Quote numbers and booleans used as arguments, for example \"123\" or \"true\".",
        ),
        "env_file" => (
            "a file path string or a list of file path strings",
            "Use `env_file: config/app.env` or `env_file: [config/base.env, config/app.env]`. Paths are relative to the compose file's directory.",
        ),
        "environment" | "env" => (
            "a mapping of string values or a list of KEY=VALUE strings",
            "Quote environment values that YAML treats as numbers, booleans, or null, for example `COUNT: \"123\"` or `ENABLED: \"true\"`. Use `NAME: \"${NAME}\"` for interpolation, or `NAME: \"\"` for an empty value.",
        ),
        _ => return None,
    };
    let invalid = |field: String, expected: &str, value: &Value| SpecError::InvalidAuthoringType {
        field,
        expected: expected.to_string(),
        got: value_kind(value).to_string(),
        help_text: help.to_string(),
    };
    if let Value::Sequence(items) = current {
        return items.iter().enumerate().find_map(|(index, item)| {
            (!matches!(item, Value::String(_)))
                .then(|| invalid(format!("{field}[{index}]"), "a string", item))
        });
    }
    if matches!(key, "environment" | "env")
        && let Value::Mapping(entries) = current
    {
        for (name, value) in entries {
            let Some(name) = name.as_str() else {
                return Some(invalid(field.clone(), "a mapping with string keys", name));
            };
            if !matches!(value, Value::String(_)) {
                return Some(invalid(format!("{field}.{name}"), "a string", value));
            }
        }
        return None;
    }
    Some(invalid(field, expected, current))
}

fn validate_script_conflicts(service_name: &str, mapping: &Mapping) -> Result<()> {
    if !mapping.contains_key(Value::String("script".into())) {
        return Ok(());
    }
    if mapping.contains_key(Value::String("command".into())) {
        return Err(SpecError::ScriptCommandConflict {
            service: service_name.to_string(),
            conflict: "command".into(),
        }
        .into());
    }
    if mapping.contains_key(Value::String("entrypoint".into())) {
        return Err(SpecError::ScriptCommandConflict {
            service: service_name.to_string(),
            conflict: "entrypoint".into(),
        }
        .into());
    }
    Ok(())
}

struct UnsupportedKeyFinding {
    scope: String,
    key: String,
    hint: String,
    single_help_text: String,
    is_v1_key: bool,
    is_compose_key: bool,
}

fn unsupported_keys_error(mut findings: Vec<UnsupportedKeyFinding>) -> anyhow::Error {
    if findings.len() == 1 {
        let finding = findings.pop().expect("checked len == 1");
        return SpecError::UnsupportedServiceKey {
            scope: finding.scope,
            key: finding.key,
            help_text: finding.single_help_text,
        }
        .into();
    }
    let has_v1 = findings.iter().any(|finding| finding.is_v1_key);
    let has_compose = findings.iter().any(|finding| finding.is_compose_key);
    let summary = findings
        .iter()
        .map(|finding| format!("  - {} ({}): {}", finding.key, finding.scope, finding.hint))
        .collect::<Vec<_>>()
        .join("\n");
    let mut help_parts = Vec::new();
    if has_v1 {
        help_parts.push(
            "Run `hpc-compose lint --migrate --dry-run` to preview upgrading legacy v1 keys to v2."
                .to_string(),
        );
    }
    if has_compose {
        help_parts.push(format!(
            "See the Docker Compose migration guide: {COMPOSE_MIGRATION_GUIDE_URL}"
        ));
    }
    if help_parts.is_empty() {
        help_parts.push("See the spec reference for supported keys.".to_string());
    }
    SpecError::UnsupportedKeys {
        count: findings.len(),
        summary,
        help_text: help_parts.join(" "),
    }
    .into()
}

/// Rejects per-service `slurm.partition`/`qos`/`account`. A single hpc-compose
/// allocation runs in one partition/account/qos, so these cannot be routed per
/// service. Descends only into the service's own `slurm` mapping and never
/// touches the top-level `slurm` (where `SlurmConfig` legitimately owns these
/// fields). Runs in `validate_root` on the raw YAML, before serde's
/// `deny_unknown_fields` would emit an opaque "unknown field" error.
fn collect_service_slurm_allocation_routing_fields(
    service_name: &str,
    mapping: &Mapping,
    out: &mut Vec<UnsupportedKeyFinding>,
) {
    let Some(slurm) = mapping.get(Value::String("slurm".into())) else {
        return;
    };
    let Some(slurm) = slurm.as_mapping() else {
        return;
    };
    for field in SERVICE_SLURM_ALLOCATION_ROUTING_FIELDS {
        if slurm.contains_key(Value::String((*field).to_string())) {
            let hint = format!(
                "service '{service_name}' sets slurm.{field}, but a single hpc-compose allocation runs in one partition/account/qos. Set slurm.{field} at the top level; components that need different partitions belong in separate compose files."
            );
            out.push(UnsupportedKeyFinding {
                scope: format!("service '{service_name}'"),
                key: format!("slurm.{field}"),
                single_help_text: hint.clone(),
                hint,
                is_v1_key: false,
                is_compose_key: false,
            });
        }
    }
}

fn collect_unsupported_mapping_keys(
    scope: &str,
    mapping: &Mapping,
    allowed: &[&str],
    out: &mut Vec<UnsupportedKeyFinding>,
) -> Result<()> {
    for key in mapping.keys() {
        let Some(key_name) = key.as_str() else {
            bail!("{scope} contains a non-string key");
        };
        if allowed.contains(&key_name) {
            continue;
        }
        if let Some(hint) = v1_spec_migration_hint(key_name) {
            out.push(UnsupportedKeyFinding {
                scope: scope.to_string(),
                key: key_name.to_string(),
                hint: hint.to_string(),
                single_help_text: format!(
                    "{hint} Run `hpc-compose lint --migrate --dry-run` to preview upgrading this v1 spec to v2."
                ),
                is_v1_key: true,
                is_compose_key: false,
            });
            continue;
        }
        if let Some(hint) = compose_migration_hint(key_name) {
            out.push(UnsupportedKeyFinding {
                scope: scope.to_string(),
                key: key_name.to_string(),
                hint: hint.to_string(),
                single_help_text: format!("{hint}. See {COMPOSE_MIGRATION_GUIDE_URL}"),
                is_v1_key: false,
                is_compose_key: true,
            });
            continue;
        }
        let help_text = match suggest::nearest_default(key_name, allowed) {
            Some(s) => {
                format!("See the spec reference for supported keys. Did you mean \"{s}\"?")
            }
            None => "See the spec reference for supported keys.".to_string(),
        };
        out.push(UnsupportedKeyFinding {
            scope: scope.to_string(),
            key: key_name.to_string(),
            hint: help_text.clone(),
            single_help_text: help_text,
            is_v1_key: false,
            is_compose_key: false,
        });
    }
    Ok(())
}

/// Teaching hint for removed v1 spec keys so authors migrating from `v0.4.x`
/// get an immediate, actionable upgrade path via `hpc-compose lint --migrate`.
fn v1_spec_migration_hint(key: &str) -> Option<&'static str> {
    match key {
        "x-slurm" => Some("`x-slurm` was renamed to `slurm` in spec v2."),
        "x-env" => Some(
            "`x-env` was replaced by top-level/service `modules`, `spack`, and `slurm.env` in spec v2.",
        ),
        "x-runtime" => Some("`x-runtime.prepare` was flattened to `prepare` in spec v2."),
        "x-enroot" => Some("`x-enroot.prepare` was replaced by `prepare` in spec v2."),
        "steps" => Some("Top-level `steps` was removed in spec v2; use `services`."),
        "healthcheck" => Some("`healthcheck` was removed in spec v2; use `readiness`."),
        _ => None,
    }
}

/// What to use instead of a Docker Compose key that hpc-compose does not
/// support. Every suggested key exists in the spec (`SERVICE_ALLOWED_KEYS`,
/// per-service `slurm`, or top-level `slurm`).
fn compose_migration_hint(key: &str) -> Option<&'static str> {
    let hint = match key {
        "build" => {
            "build is not supported; use image: plus prepare: to customize an image before submission"
        }
        "ports" | "expose" => {
            "ports do not need publishing: services share the node's host network, so a listening port is reachable directly; wait for it with readiness (tcp or http)"
        }
        "links" => {
            "links are not needed: services share the host network; use depends_on for start order and readiness for availability"
        }
        "networks" | "network_mode" => {
            "custom container networking is not supported under this Slurm/Enroot execution model; services share the host network"
        }
        "hostname" | "container_name" => {
            "container and host names are not configurable: each service is addressed by its key under services (for example `hpc-compose logs --service <name>`) and runs on the allocation's nodes"
        }
        "restart" => {
            "Compose restart policies are not supported; use services.<name>.slurm.failure_policy instead"
        }
        "deploy" => {
            "deploy is not supported; this tool targets one Slurm allocation, not a long-running orchestrator; set resources under slurm"
        }
        "mem_limit" | "mem_reservation" | "memswap_limit" => {
            "memory is requested from Slurm for the whole allocation, not per container: set top-level slurm.mem (memory per node)"
        }
        "cpus" | "cpu_count" | "cpu_shares" | "cpuset" => {
            "CPUs are requested from Slurm: set services.<name>.slurm.cpus_per_task (or top-level slurm.cpus_per_task)"
        }
        "shm_size" => {
            "shared memory (/dev/shm) comes from the compute node and counts toward the job's memory; raise top-level slurm.mem if it runs out"
        }
        "ulimits" => {
            "resource limits come from Slurm and the node; pass srun flags such as --propagate through services.<name>.slurm.extra_srun_args, or ask your site support for higher limits"
        }
        "devices" => {
            "devices are not mapped individually; request GPUs with slurm.gpus, slurm.gpus_per_node, or slurm.gres and the runtime exposes them"
        }
        "user" => {
            "containers run as your cluster user; per-service users are not supported (prepare.root requests root or fakeroot for image preparation commands where the backend supports it)"
        }
        "privileged" | "cap_add" | "cap_drop" | "security_opt" => {
            "privileges and Linux capabilities cannot be changed on a shared cluster; services run unprivileged as your user"
        }
        "profiles" => {
            "Compose profiles are not supported; keep optional services in a separate compose file (share definitions with extends), or use settings profiles (--profile) for per-environment differences"
        }
        "secrets" => {
            "service-level secrets are not supported; declare top-level secrets (file or env sources) and reference them as ${name} in environment"
        }
        "configs" => {
            "configs are not supported; mount configuration files with volumes (host_path:container_path:ro)"
        }
        "logging" => {
            "logging drivers are not supported; each service's stdout and stderr go to its own log file (see `hpc-compose logs`)"
        }
        "labels" => {
            "labels have no effect on Slurm jobs; remove them (the job name comes from name or slurm.job_name)"
        }
        "tty" | "stdin_open" => {
            "batch services have no interactive terminal; use `hpc-compose run` or `hpc-compose shell` for an interactive session"
        }
        "models" => {
            "Docker Model Runner (`models:`) is not supported; run the model server (for example vLLM or llama.cpp) as a service under `services:` with a `readiness:` probe"
        }
        "volumes" => {
            "top-level named volumes are not supported; bind-mount shared cluster paths directly under `services.<name>.volumes` (`host_path:container_path[:ro|rw]`)"
        }
        _ => return None,
    };
    Some(hint)
}
