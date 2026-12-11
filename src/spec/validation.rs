use std::path::Path;

use anyhow::{Context, Result, bail};
use serde_norway::{Mapping, Value};

use crate::domain::{MountParts, is_ascii_identifier, split_mount_parts};
use crate::spec_error::SpecError;
use crate::suggest;
use crate::tracked_paths::{
    JOB_CONTAINER_DIR, is_under_job_container_dir, under_job_container_dir,
};

const SUPPORTED_SPEC_VERSION: &str = "1";
const ROOT_ALLOWED_KEYS: &[&str] = &[
    "extends", "name", "modules", "runtime", "secrets", "services", "steps", "version", "x-env",
    "x-slurm",
];
const SERVICE_ALLOWED_KEYS: &[&str] = &[
    "extends",
    "image",
    "command",
    "entrypoint",
    "script",
    "env_file",
    "environment",
    "modules",
    "volumes",
    "working_dir",
    "depends_on",
    "readiness",
    "healthcheck",
    "assert",
    "x-env",
    "x-slurm",
    "x-runtime",
    "x-enroot",
];

/// Per-service `x-slurm` fields that select the allocation's partition/account/qos.
/// These are job-level attributes fixed at submission: one hpc-compose allocation
/// runs in a single partition/account/qos, so they cannot be routed per service.
/// Rejected with a teaching error instead of serde's opaque "unknown field".
const SERVICE_SLURM_ALLOCATION_ROUTING_FIELDS: &[&str] = &["partition", "qos", "account"];

/// Published Docker Compose migration guide, linked from migration hints.
const COMPOSE_MIGRATION_GUIDE_URL: &str =
    "https://nicolasschuler.github.io/hpc-compose/docker-compose-migration.html";

pub(super) fn validate_positive_u32(value: Option<u32>, field: &str) -> Result<()> {
    if matches!(value, Some(0)) {
        bail!("{field} must be at least 1");
    }
    Ok(())
}

pub(super) fn validate_sbatch_safe_string(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    if value.contains('\n') || value.contains('\r') {
        bail!("{field} must not contain line breaks");
    }
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    Ok(())
}

/// srun(1): `--hint` cannot be combined with `--cpu-bind` other than the
/// `verbose`/`quiet` reporting keywords; Slurm rejects or overrides the pair.
pub(super) fn validate_hint_cpu_bind(
    hint: Option<&str>,
    cpu_bind: Option<&str>,
    scope: &str,
) -> Result<()> {
    let (Some(hint), Some(cpu_bind)) = (hint, cpu_bind) else {
        return Ok(());
    };
    if cpu_bind
        .split(',')
        .all(|token| matches!(token.trim(), "verbose" | "quiet"))
    {
        return Ok(());
    }
    bail!(
        "{scope}.hint={hint} cannot be combined with {scope}.cpu_bind={cpu_bind}; srun treats --hint and --cpu-bind (other than verbose) as mutually exclusive, so keep one of them"
    )
}

/// sbatch(1): `--mem` and `--mem-per-gpu` take a whole number with an optional
/// K, M, G or T suffix (mebibytes without one). A trailing `B` after the unit
/// (`32GB`) is tolerated because Slurm reads only the first suffix character.
pub(super) fn validate_slurm_memory_size(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    let trimmed = value.trim();
    let digits_end = trimmed
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let suffix = trimmed[digits_end..].to_ascii_uppercase();
    let valid = digits_end > 0
        && matches!(
            suffix.as_str(),
            "" | "K" | "M" | "G" | "T" | "KB" | "MB" | "GB" | "TB"
        );
    if !valid {
        return Err(SpecError::InvalidSlurmMemory {
            field: field.to_string(),
            value: value.to_string(),
        }
        .into());
    }
    Ok(())
}

/// GRES grammar for GPU entries (sbatch(1) `--gres`: `name[[:type]:count]`):
/// `gpu`, `gpu:<count>`, `gpu:<type>` or `gpu:<type>:<count>`, with a whole
/// count of at least 1. Other GRES names are left to Slurm.
pub(super) fn validate_gpu_gres(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    let invalid = |problem: &str| -> anyhow::Error {
        SpecError::InvalidGpuGres {
            field: field.to_string(),
            value: value.to_string(),
            problem: problem.to_string(),
        }
        .into()
    };
    // A field made of digits, signs and dots is meant as a count; anything else
    // in the second position is a type name (MIG types such as 1g.10gb included).
    let looks_numeric = |part: &str| {
        part.chars()
            .all(|ch| ch.is_ascii_digit() || matches!(ch, '.' | '-' | '+'))
    };
    let valid_count = |part: &str| {
        part.chars().all(|ch| ch.is_ascii_digit()) && part.parse::<u64>().is_ok_and(|n| n >= 1)
    };
    for entry in value.split(',') {
        let fields = entry.trim().split(':').collect::<Vec<_>>();
        if !fields
            .first()
            .is_some_and(|name| gres_resource_name_is_gpu(name))
        {
            continue;
        }
        if fields.iter().any(|part| part.trim().is_empty()) {
            return Err(invalid("an entry has an empty ':' field"));
        }
        match fields.as_slice() {
            [_] => {}
            [_, second] => {
                if looks_numeric(second) && !valid_count(second) {
                    return Err(invalid(
                        "the GPU count must be a whole number of at least 1",
                    ));
                }
            }
            [_, _, count] => {
                if !valid_count(count) {
                    return Err(invalid(
                        "the GPU count must be a whole number of at least 1",
                    ));
                }
            }
            _ => return Err(invalid("a GPU entry has more than name, type and count")),
        }
    }
    Ok(())
}

/// sbatch(1) and srun(1): `--gpus-per-node` is mutually exclusive with
/// `--gres=gpu`.
pub(super) fn validate_gpus_per_node_gres(
    gpus_per_node: Option<u32>,
    gres: Option<&str>,
    scope: &str,
) -> Result<()> {
    if gpus_per_node.is_some() && gres.is_some_and(gres_requests_gpu) {
        bail!(
            "{scope}.gpus_per_node cannot be combined with a GPU {scope}.gres; Slurm treats --gpus-per-node and --gres=gpu as mutually exclusive, so keep one of them"
        );
    }
    Ok(())
}

pub(super) fn validate_sbatch_safe_strings<'a>(
    values: impl IntoIterator<Item = &'a str>,
    field: &str,
) -> Result<()> {
    for (index, value) in values.into_iter().enumerate() {
        validate_sbatch_safe_string(Some(value), &format!("{field}[{index}]"))?;
    }
    Ok(())
}

pub(super) fn validate_service_assert_artifact_pattern(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if value.contains('\n') || value.contains('\r') {
        bail!("{field} must not contain line breaks");
    }
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    let normalized = if value.starts_with('/') {
        value.to_string()
    } else {
        under_job_container_dir(value)
    };
    if !is_under_job_container_dir(&normalized) {
        bail!("{field} must be relative or rooted under {JOB_CONTAINER_DIR}");
    }
    if normalized.split('/').any(|part| part == "..") {
        bail!("{field} must not contain '..' path components");
    }
    Ok(())
}

/// Validates an `x-slurm.output`/`x-slurm.error` filename pattern. Slurm fills
/// `%`-specifiers at runtime, so we replace them with a harmless placeholder
/// before checking literal path components. Rejects empty / whitespace-only
/// patterns, embedded NULs, and literal `..` traversal. Relative patterns are
/// allowed (resolved against the submit dir, like Slurm); absolute patterns are
/// allowed as-is. Intentionally minimal.
pub(super) fn validate_slurm_log_pattern(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    // Replace each Slurm specifier (including optional width, e.g. `%08j`) with
    // a placeholder path-safe token, while preserving escaped `%%` literals.
    let mut normalized = String::new();
    let mut chars = value.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '%' {
            if matches!(chars.peek(), Some('%')) {
                chars.next();
                normalized.push('%');
                continue;
            }
            while matches!(chars.peek(), Some(next) if next.is_ascii_digit()) {
                chars.next();
            }
            if chars.peek().is_some() {
                chars.next();
            }
            normalized.push('x');
            continue;
        }
        normalized.push(ch);
    }
    for component in Path::new(&normalized).components() {
        if matches!(component, std::path::Component::ParentDir) {
            bail!("{field} '{value}' must not use '..' path traversal");
        }
    }
    Ok(())
}

pub(super) fn validate_slurm_array_spec(value: Option<&str>, field: &str) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    if value.is_empty() {
        bail!("{field} must not be empty");
    }
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    if value.chars().any(char::is_whitespace) {
        bail!("{field} must not contain whitespace");
    }

    let mut parts = value.split('%');
    let indexes = parts.next().unwrap_or_default();
    let concurrency = parts.next();
    if parts.next().is_some() {
        bail!("{field} must contain at most one '%' concurrency limit");
    }
    if let Some(limit) = concurrency {
        validate_positive_decimal(limit, &format!("{field} concurrency limit"))?;
    }
    if indexes.is_empty() {
        bail!("{field} must include at least one array index");
    }
    for item in indexes.split(',') {
        validate_slurm_array_item(item, field)?;
    }
    Ok(())
}

fn validate_slurm_array_item(item: &str, field: &str) -> Result<()> {
    if item.is_empty() {
        bail!("{field} must not contain empty array index items");
    }
    let mut step_parts = item.split(':');
    let range = step_parts.next().unwrap_or_default();
    let step = step_parts.next();
    if step_parts.next().is_some() {
        bail!("{field} array index item '{item}' contains more than one step separator");
    }
    if let Some(step) = step {
        validate_positive_decimal(step, &format!("{field} step"))?;
    }

    let mut range_parts = range.split('-');
    let start = range_parts.next().unwrap_or_default();
    let end = range_parts.next();
    if range_parts.next().is_some() {
        bail!("{field} array index item '{item}' contains more than one range separator");
    }
    let start = validate_non_negative_decimal(start, &format!("{field} range start"))?;
    match end {
        Some(raw_end) => {
            let end = validate_non_negative_decimal(raw_end, &format!("{field} range end"))?;
            if end < start {
                bail!("{field} range end must be greater than or equal to the start");
            }
        }
        None if step.is_some() => {
            bail!("{field} step syntax requires a range such as N-M:S");
        }
        None => {}
    }
    Ok(())
}

pub(super) fn validate_slurm_job_id(value: &str, field: &str) -> Result<()> {
    if value.is_empty() {
        bail!("{field}.id must not be empty");
    }
    if value.contains('\0') {
        bail!("{field}.id must not contain null bytes");
    }
    if value.chars().any(char::is_whitespace) {
        bail!("{field}.id must not contain whitespace");
    }
    let mut parts = value.split('_');
    let job_id = parts.next().unwrap_or_default();
    let task_id = parts.next();
    if parts.next().is_some() {
        bail!("{field}.id must be a Slurm job id like 12345 or array task id like 12345_7");
    }
    let job_id = validate_non_negative_decimal(job_id, &format!("{field}.id job id"))?;
    if job_id == 0 {
        bail!("{field}.id job id must be greater than 0");
    }
    if let Some(task_id) = task_id {
        validate_non_negative_decimal(task_id, &format!("{field}.id array task id"))?;
    }
    Ok(())
}

fn validate_non_negative_decimal(value: &str, field: &str) -> Result<u64> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        bail!("{field} must be a non-negative integer");
    }
    value
        .parse::<u64>()
        .with_context(|| format!("{field} must be a valid non-negative integer"))
}

fn validate_positive_decimal(value: &str, field: &str) -> Result<u64> {
    let parsed = validate_non_negative_decimal(value, field)?;
    if parsed == 0 {
        bail!("{field} must be greater than 0");
    }
    Ok(parsed)
}

pub(super) fn validate_shell_hook_script(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field}.script must not be empty");
    }
    if value.contains('\0') {
        bail!("{field}.script must not contain null bytes");
    }
    Ok(())
}

pub(super) fn parse_healthcheck_argv(items: &[String]) -> Result<Vec<String>> {
    if items.is_empty() {
        bail!("healthcheck.test must not be empty");
    }
    match items[0].as_str() {
        "CMD" => {
            if items.len() < 2 {
                bail!("healthcheck.test CMD form must include a command");
            }
            Ok(items[1..].to_vec())
        }
        "CMD-SHELL" => {
            let Some(shell) = items.get(1) else {
                bail!("healthcheck.test CMD-SHELL form must include a shell command");
            };
            Ok(shell.split_whitespace().map(ToString::to_string).collect())
        }
        _ => Err(SpecError::HealthcheckInvalidTest.into()),
    }
}

pub(super) fn parse_nc_probe(argv: &[String]) -> Result<Option<(String, u16)>> {
    if argv.first().map(String::as_str) != Some("nc") {
        return Ok(None);
    }
    let mut non_flags = Vec::new();
    let mut has_zero_scan = false;
    let mut index = 1;
    while index < argv.len() {
        match argv[index].as_str() {
            "-z" => {
                has_zero_scan = true;
                index += 1;
            }
            flag if flag.starts_with('-') => {
                index += 1;
            }
            value => {
                non_flags.push(value.to_string());
                index += 1;
            }
        }
    }
    if !has_zero_scan {
        bail!("healthcheck nc probes must include '-z'; use explicit readiness otherwise");
    }
    if non_flags.len() != 2 {
        bail!("healthcheck nc probes must use 'nc -z HOST PORT'");
    }
    let port = non_flags[1]
        .parse::<u16>()
        .context("healthcheck nc probe port must be a valid TCP port")?;
    Ok(Some((non_flags[0].clone(), port)))
}

pub(super) fn parse_http_probe(argv: &[String]) -> Option<String> {
    match argv.first().map(String::as_str) {
        Some("curl") => argv.iter().rev().find(|item| looks_like_url(item)).cloned(),
        Some("wget") if argv.iter().any(|item| item == "--spider") => {
            argv.iter().rev().find(|item| looks_like_url(item)).cloned()
        }
        _ => None,
    }
}

pub(super) fn parse_duration_seconds(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("healthcheck duration must not be empty");
    }
    if trimmed.chars().all(|ch| ch.is_ascii_digit()) {
        return trimmed
            .parse::<u64>()
            .context("healthcheck duration must be a valid integer number of seconds");
    }

    let mut total = 0_u64;
    let mut number = String::new();
    for ch in trimmed.chars() {
        if ch.is_ascii_digit() {
            number.push(ch);
            continue;
        }
        if number.is_empty() {
            bail!("unsupported healthcheck duration '{trimmed}'; use values like 30s or 2m");
        }
        let value = number
            .parse::<u64>()
            .context("healthcheck duration segment must be numeric")?;
        let factor = match ch {
            'h' => 3600,
            'm' => 60,
            's' => 1,
            _ => {
                bail!("unsupported healthcheck duration unit '{ch}' in '{trimmed}'; use h, m, or s")
            }
        };
        total = total.saturating_add(value.saturating_mul(factor));
        number.clear();
    }
    if !number.is_empty() {
        bail!("unsupported healthcheck duration '{trimmed}'; include a unit suffix");
    }
    Ok(total)
}

pub(super) fn validate_artifact_bundle_name(name: &str) -> Result<()> {
    if name == "default" {
        bail!("x-slurm.artifacts bundle name 'default' is reserved for top-level artifact paths");
    }
    if name.is_empty()
        || !name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        bail!("x-slurm.artifacts bundle names must match [A-Za-z0-9_-]+, got '{name}'");
    }
    Ok(())
}

pub(super) fn validate_artifact_path(path: &str) -> Result<()> {
    let candidate = Path::new(path);
    if !candidate.is_absolute() {
        return Err(SpecError::ArtifactsInvalidPath {
            path: path.to_string(),
        }
        .into());
    }

    let mut normalized = Vec::new();
    for component in candidate.components() {
        match component {
            std::path::Component::RootDir => {}
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop().context(format!(
                    "x-slurm.artifacts.paths entry '{path}' escapes the root path"
                ))?;
            }
            std::path::Component::Normal(part) => {
                normalized.push(part.to_string_lossy().into_owned())
            }
            std::path::Component::Prefix(_) => {
                bail!("x-slurm.artifacts.paths entry '{path}' must use Unix-style absolute paths");
            }
        }
    }

    if normalized.first().map(String::as_str) != Some("hpc-compose")
        || normalized.get(1).map(String::as_str) != Some("job")
    {
        return Err(SpecError::ArtifactsInvalidPath {
            path: path.to_string(),
        }
        .into());
    }
    if normalized.get(2).map(String::as_str) == Some("artifacts") {
        return Err(SpecError::ArtifactsReadsExportTree.into());
    }
    Ok(())
}

pub(super) fn validate_resume_path(path: &str) -> Result<()> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        bail!("x-slurm.resume.path must not be empty");
    }

    let candidate = Path::new(trimmed);
    if !candidate.is_absolute() {
        return Err(SpecError::ResumeRelativePath {
            path: path.to_string(),
        }
        .into());
    }

    let mut normalized = Vec::new();
    for component in candidate.components() {
        match component {
            std::path::Component::RootDir => {}
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop().context(format!(
                    "x-slurm.resume.path entry '{path}' escapes the root path"
                ))?;
            }
            std::path::Component::Normal(part) => {
                normalized.push(part.to_string_lossy().into_owned())
            }
            std::path::Component::Prefix(_) => {
                bail!("x-slurm.resume.path '{path}' must use Unix-style absolute paths");
            }
        }
    }

    if normalized.first().map(String::as_str) == Some("hpc-compose") {
        return Err(SpecError::ResumeContainerPath {
            path: path.to_string(),
        }
        .into());
    }
    Ok(())
}

pub(super) fn validate_root(value: &Value) -> Result<()> {
    let Some(root) = value.as_mapping() else {
        return Err(SpecError::InvalidFieldType {
            field: "root".into(),
            got: "non-mapping".into(),
        }
        .into());
    };
    validate_mapping_keys("root", root, ROOT_ALLOWED_KEYS)?;
    validate_spec_version(root)?;
    validate_modules_alias_conflict("root", root)?;
    let services_key = Value::String("services".into());
    let steps_key = Value::String("steps".into());
    let services = root.get(&services_key);
    let steps = root.get(&steps_key);
    if services.is_some() && steps.is_some() {
        bail!("spec must not define both top-level 'services' and 'steps'; use only one");
    }
    let Some(services) = services.or(steps) else {
        return Err(SpecError::MissingServices.into());
    };
    let Some(service_map) = services.as_mapping() else {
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
        let Some(service_mapping) = service.as_mapping() else {
            return Err(SpecError::InvalidFieldType {
                field: service_name.to_string(),
                got: "non-mapping".into(),
            }
            .into());
        };
        validate_mapping_keys(
            &format!("service '{service_name}'"),
            service_mapping,
            SERVICE_ALLOWED_KEYS,
        )?;
        validate_modules_alias_conflict(&format!("service '{service_name}'"), service_mapping)?;
        validate_script_conflicts(service_name, service_mapping)?;
        validate_service_slurm_allocation_routing_fields(service_name, service_mapping)?;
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
            if version.as_u64() == Some(1) {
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
    if version == "2" {
        return format!(
            "hpc-compose supports schema version 1 only. If this is a v1 spec, use `version: \"1\"` or omit `version`; v1 accepts both `services` and `steps`. If this is a Docker Compose file, see {COMPOSE_MIGRATION_GUIDE_URL}"
        );
    }
    if looks_like_docker_compose_version(version) {
        return format!(
            "Top-level `version` is the hpc-compose schema version, not a Docker Compose version. Use `version: \"1\"` or omit `version` after migrating; see {COMPOSE_MIGRATION_GUIDE_URL}"
        );
    }
    "Use `version: \"1\"` or omit `version` for v1 specs. Upgrade hpc-compose if this file targets a newer schema.".to_string()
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
pub(super) fn explain_authoring_type_error(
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
    // x-env.env is a mapping, so their serde diagnostics remain authoritative.
    let key = match keys.as_slice() {
        [
            "services",
            _,
            key @ ("command" | "entrypoint" | "env_file" | "environment"),
        ] => *key,
        ["services", _, "x-runtime" | "x-enroot", "prepare", "env"] => "env",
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

fn validate_modules_alias_conflict(scope: &str, mapping: &Mapping) -> Result<()> {
    let modules_key = Value::String("modules".into());
    let x_env_key = Value::String("x-env".into());
    let Some(x_env) = mapping.get(&x_env_key) else {
        return Ok(());
    };
    let Some(x_env_mapping) = x_env.as_mapping() else {
        return Ok(());
    };
    if mapping.contains_key(&modules_key)
        && x_env_mapping.contains_key(Value::String("modules".into()))
    {
        bail!("{scope} sets both 'modules' and 'x-env.modules'; use only one spelling");
    }
    Ok(())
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

/// Rejects per-service `x-slurm.partition`/`qos`/`account`. A single hpc-compose
/// allocation runs in one partition/account/qos, so these cannot be routed per
/// service. Descends only into the service's own `x-slurm` mapping and never
/// touches the top-level `x-slurm` (where `SlurmConfig` legitimately owns these
/// fields). Runs in `validate_root` on the raw YAML, before serde's
/// `deny_unknown_fields` would emit an opaque "unknown field" error.
fn validate_service_slurm_allocation_routing_fields(
    service_name: &str,
    mapping: &Mapping,
) -> Result<()> {
    let Some(x_slurm) = mapping.get(Value::String("x-slurm".into())) else {
        return Ok(());
    };
    let Some(x_slurm) = x_slurm.as_mapping() else {
        return Ok(());
    };
    for field in SERVICE_SLURM_ALLOCATION_ROUTING_FIELDS {
        if x_slurm.contains_key(Value::String((*field).to_string())) {
            return Err(SpecError::UnsupportedServiceKey {
                scope: format!("service '{service_name}'"),
                key: format!("x-slurm.{field}"),
                help_text: format!(
                    "service '{service_name}' sets x-slurm.{field}, but a single hpc-compose allocation runs in one partition/account/qos. Set x-slurm.{field} at the top level; components that need different partitions belong in separate compose files."
                ),
            }
            .into());
        }
    }
    Ok(())
}

fn validate_mapping_keys(scope: &str, mapping: &Mapping, allowed: &[&str]) -> Result<()> {
    for key in mapping.keys() {
        let Some(key_name) = key.as_str() else {
            bail!("{scope} contains a non-string key");
        };
        if allowed.contains(&key_name) {
            continue;
        }
        let message = match compose_migration_hint(key_name) {
            Some(hint) => format!("{hint}. See {COMPOSE_MIGRATION_GUIDE_URL}"),
            None => {
                let other = key_name;
                let help_text = match suggest::nearest_default(other, allowed) {
                    Some(s) => {
                        format!("See the spec reference for supported keys. Did you mean \"{s}\"?")
                    }
                    None => "See the spec reference for supported keys.".to_string(),
                };
                return Err(SpecError::UnsupportedServiceKey {
                    scope: scope.to_string(),
                    key: other.to_string(),
                    help_text,
                }
                .into());
            }
        };
        return Err(SpecError::UnsupportedServiceKey {
            scope: scope.to_string(),
            key: key_name.to_string(),
            help_text: message,
        }
        .into());
    }
    Ok(())
}

/// What to use instead of a Docker Compose key that hpc-compose does not
/// support. Every suggested key exists in the spec (`SERVICE_ALLOWED_KEYS`,
/// per-service `x-slurm`, or top-level `x-slurm`).
fn compose_migration_hint(key: &str) -> Option<&'static str> {
    let hint = match key {
        "build" => {
            "build is not supported; use image: plus x-runtime.prepare to customize an image before submission"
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
            "Compose restart policies are not supported; use services.<name>.x-slurm.failure_policy instead"
        }
        "deploy" => {
            "deploy is not supported; this tool targets one Slurm allocation, not a long-running orchestrator; set resources under x-slurm"
        }
        "mem_limit" | "mem_reservation" | "memswap_limit" => {
            "memory is requested from Slurm for the whole allocation, not per container: set top-level x-slurm.mem (memory per node)"
        }
        "cpus" | "cpu_count" | "cpu_shares" | "cpuset" => {
            "CPUs are requested from Slurm: set services.<name>.x-slurm.cpus_per_task (or top-level x-slurm.cpus_per_task)"
        }
        "shm_size" => {
            "shared memory (/dev/shm) comes from the compute node and counts toward the job's memory; raise top-level x-slurm.mem if it runs out"
        }
        "ulimits" => {
            "resource limits come from Slurm and the node; pass srun flags such as --propagate through services.<name>.x-slurm.extra_srun_args, or ask your site support for higher limits"
        }
        "devices" => {
            "devices are not mapped individually; request GPUs with x-slurm.gpus, x-slurm.gpus_per_node, or x-slurm.gres and the runtime exposes them"
        }
        "user" => {
            "containers run as your cluster user; per-service users are not supported (x-runtime.prepare.root requests root or fakeroot for image preparation commands where the backend supports it)"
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
            "labels have no effect on Slurm jobs; remove them (the job name comes from name or x-slurm.job_name)"
        }
        "tty" | "stdin_open" => {
            "batch services have no interactive terminal; use `hpc-compose run` or `hpc-compose shell` for an interactive session"
        }
        _ => return None,
    };
    Some(hint)
}

fn looks_like_url(value: &str) -> bool {
    value.starts_with("http://") || value.starts_with("https://")
}

pub(super) fn default_true() -> bool {
    true
}

pub(super) fn validate_safe_env_name(name: &str, field: &str) -> Result<()> {
    if name.is_empty() {
        bail!("{field} contains an empty environment variable name");
    }
    if !is_ascii_identifier(name) {
        bail!("{field}.{name} is not a safe environment variable name");
    }
    Ok(())
}

/// Rule derived from the renderer/planner (`planner::ParsedMount::parse` and
/// `render::build_pyxis_mounts`): a mount is `host_path:container_path[:ro|rw]`
/// with non-empty host and container, an absolute container path, an optional
/// `ro`/`rw` mode, and no embedded null bytes. Relative host paths are allowed
/// (they resolve against the project directory at plan time).
pub(super) fn validate_mount_syntax(value: &str, field: &str) -> Result<()> {
    let invalid = |problem: &str| -> anyhow::Error {
        SpecError::InvalidMountSyntax {
            field: field.to_string(),
            value: value.to_string(),
            problem: problem.to_string(),
        }
        .into()
    };
    match split_mount_parts(value) {
        MountParts::HostContainer {
            host, container, ..
        } => {
            if host.trim().is_empty() {
                return Err(invalid("host path must not be empty"));
            }
            if container.trim().is_empty() {
                return Err(invalid("container path must not be empty"));
            }
            if !Path::new(container.trim()).is_absolute() {
                return Err(invalid("container path must be absolute"));
            }
            if value.contains('\0') {
                return Err(invalid("must not contain null bytes"));
            }
            Ok(())
        }
        MountParts::UnsupportedMode(mode) => {
            Err(invalid(&format!("unsupported mode '{mode}'; use ro or rw")))
        }
        MountParts::InvalidShape => {
            Err(invalid("must use host_path:container_path[:ro|rw] syntax"))
        }
    }
}

fn validate_non_empty_no_null(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    Ok(())
}

pub(super) fn validate_stage_path(value: &str, field: &str) -> Result<()> {
    validate_non_empty_no_null(value, field)
}

pub(super) fn validate_service_script(value: &str, field: &str) -> Result<()> {
    validate_non_empty_no_null(value, field)
}

/// Validates a Slurm `--time` walltime value against Slurm's documented
/// `sbatch --time` grammar (minutes, MM:SS, HH:MM:SS, D-HH, D-HH:MM,
/// D-HH:MM:SS). Rejects convenience spellings like `1h`/`30m` that `sbatch`
/// does not accept, so they surface at `validate` time rather than dying at
/// submission.
pub(super) fn validate_slurm_time_format(value: Option<&str>, field: &str) -> Result<()> {
    let Some(raw) = value else {
        return Ok(());
    };
    if raw.trim().is_empty() {
        return Err(SpecError::EmptyField {
            field: field.to_string(),
        }
        .into());
    }
    if parse_slurm_time_limit(raw).is_err() {
        return Err(SpecError::InvalidSlurmTime {
            field: field.to_string(),
            value: raw.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Parses a short duration string (`30s`, `2m`, `1h`, or a bare number of
/// seconds) into seconds. Used by CLI flags like `notebook --timeout`.
///
/// # Errors
///
/// Returns an error when the input is empty or uses an unsupported unit.
pub fn parse_short_duration(raw: &str) -> Result<u64> {
    parse_duration_seconds(raw)
}

/// Parses a Slurm-style walltime string into seconds.
///
/// Supports `MM`, `MM:SS`, `HH:MM:SS`, `D-HH`, `D-HH:MM`, and
/// `D-HH:MM:SS`.
///
/// # Errors
///
/// Returns an error when the input is empty or does not match a supported
/// Slurm walltime format.
pub fn parse_slurm_time_limit(input: &str) -> Result<u64> {
    let input = input.trim();
    if input.is_empty() {
        bail!("time limit must not be empty");
    }

    let has_days = input.contains('-');
    let (days, rest) = if let Some((days, rest)) = input.split_once('-') {
        (
            parse_walltime_component(days, "days")?,
            Some(rest.trim().to_string()),
        )
    } else {
        (0, None)
    };
    let rest = rest.as_deref().unwrap_or(input);
    let parts = rest
        .split(':')
        .map(|part| parse_walltime_component(part, "time component"))
        .collect::<Result<Vec<_>>>()?;
    validate_walltime_ranges(&parts, has_days, input)?;
    let seconds = match parts.as_slice() {
        [minutes] => minutes.saturating_mul(60),
        [minutes, seconds] => minutes.saturating_mul(60).saturating_add(*seconds),
        [hours, minutes, seconds] => hours
            .saturating_mul(3_600)
            .saturating_add(minutes.saturating_mul(60))
            .saturating_add(*seconds),
        _ => bail!("unsupported Slurm time limit format '{input}'"),
    };

    if !has_days {
        return Ok(seconds);
    }
    match parts.len() {
        1 => Ok(days
            .saturating_mul(86_400)
            .saturating_add(parts[0].saturating_mul(3_600))),
        2 => Ok(days
            .saturating_mul(86_400)
            .saturating_add(parts[0].saturating_mul(3_600))
            .saturating_add(parts[1].saturating_mul(60))),
        3 => Ok(days.saturating_mul(86_400).saturating_add(seconds)),
        _ => bail!("unsupported Slurm time limit format '{input}'"),
    }
}

fn parse_walltime_component(input: &str, label: &str) -> Result<u64> {
    input
        .parse::<u64>()
        .with_context(|| format!("invalid {label} value '{input}'"))
}

/// Validates the range of each `:`-separated time component.
///
/// The leading component (minutes for bare time-of-day forms, or hours when a
/// `D-` day prefix is present) is left unbounded to match Slurm, which only
/// allows a large value in the most-significant position. Every minutes and
/// seconds field must be 0-59, and when days are present the hours field is
/// bounded to 0-23.
fn validate_walltime_ranges(parts: &[u64], has_days: bool, input: &str) -> Result<()> {
    // Position of fields, from least to most significant, depends on length:
    //   [MM], [MM, SS], [HH, MM, SS]; a leading `D-` shifts HH out of the
    //   unbounded slot because days then carry the unbounded magnitude.
    let bad = match (parts, has_days) {
        // Bare minutes (`MM`) — leading field, unbounded.
        ([_minutes], false) => false,
        // Days plus bare hours (`D-HH`) — hours bounded, days unbounded.
        ([hours], true) => *hours > 23,
        // `MM:SS` — minutes leading and unbounded, seconds bounded.
        ([_minutes, seconds], false) => *seconds > 59,
        // `D-HH:MM` — hours and minutes bounded, days unbounded.
        ([hours, minutes], true) => *hours > 23 || *minutes > 59,
        // `HH:MM:SS` — hours leading and unbounded, minutes/seconds bounded.
        ([_hours, minutes, seconds], false) => *minutes > 59 || *seconds > 59,
        // `D-HH:MM:SS` — hours/minutes/seconds bounded, days unbounded.
        ([hours, minutes, seconds], true) => *hours > 23 || *minutes > 59 || *seconds > 59,
        _ => false,
    };
    if bad {
        bail!(
            "minutes and seconds must be 0-59 (and hours 0-23 with a day prefix) in time limit '{input}'"
        );
    }
    Ok(())
}

/// Returns whether a comma-separated Slurm GRES value contains an exact GPU
/// resource name (`gpu` or `gres/gpu`, case-insensitively).
#[must_use]
pub fn gres_requests_gpu(gres: &str) -> bool {
    gres.split(',').any(|part| {
        part.trim()
            .split(':')
            .next()
            .is_some_and(gres_resource_name_is_gpu)
    })
}

fn gres_resource_name_is_gpu(name: &str) -> bool {
    name.eq_ignore_ascii_case("gpu") || name.eq_ignore_ascii_case("gres/gpu")
}

/// Returns the summed GPU count from exact GPU GRES entries. Model-qualified
/// forms without an explicit count (for example `gpu:a100`) count as one;
/// similarly named non-GPU resources such as `mygpu:2` are ignored.
pub(crate) fn gres_gpu_count(gres: &str) -> Option<u32> {
    let mut found = false;
    let mut total = 0_u32;
    for part in gres.split(',') {
        let fields = part.trim().split(':').collect::<Vec<_>>();
        if !fields
            .first()
            .is_some_and(|name| gres_resource_name_is_gpu(name))
        {
            continue;
        }
        found = true;
        let count = fields
            .last()
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(1);
        if count == 0 {
            return None;
        }
        total = total.checked_add(count)?;
    }
    found.then_some(total)
}

/// Hard-errors when both a plain `gpus` count and a GPU-carrying `gres` request
/// are set: the renderer emits `--gres` and silently drops `gpus`, so the two
/// together express a contradictory allocation.
pub(super) fn validate_gpus_gres_conflict(
    gpus: Option<u32>,
    gres: Option<&str>,
    scope: &str,
) -> Result<()> {
    if gpus.is_some() && gres.is_some_and(gres_requests_gpu) {
        return Err(SpecError::GpusGresConflict {
            scope: scope.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Validates a semantic phase name or concurrent track identifier.
///
/// Identifiers must be non-empty ASCII tokens (`[A-Za-z0-9_][A-Za-z0-9_-]{0,63}`)
/// and cannot collide with the synthetic conservation bucket `unattributed`.
pub(super) fn validate_phase_identifier(value: &str, field: &str) -> Result<()> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("{field} must not be empty");
    }
    if trimmed != value {
        bail!("{field} '{value}' must not have leading or trailing whitespace");
    }
    if value.len() > 64 {
        bail!("{field} '{value}' must be at most 64 characters");
    }
    if matches!(value, "unattributed" | "(unattributed)") {
        bail!("{field} '{value}' is reserved for unattributed telemetry conservation");
    }
    let mut bytes = value.bytes();
    let first = bytes.next().unwrap_or_default();
    if !(first.is_ascii_alphanumeric() || first == b'_')
        || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        bail!("{field} '{value}' must start with [A-Za-z0-9_] and contain only [A-Za-z0-9_-]");
    }
    Ok(())
}

/// Validates a `type: log` phase trigger pattern against the **POSIX ERE ∩ Rust
/// `regex` linear-time common subset** so in-job `LC_ALL=C grep -E` and local
/// `hpc-compose doctor phases --log-file` agree identically.
pub(super) fn validate_portable_phase_ere(pattern: &str, field: &str) -> Result<()> {
    if pattern.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if pattern.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    if pattern.contains('\n') || pattern.contains('\r') {
        bail!("{field} must not contain line breaks");
    }

    let chars: Vec<char> = pattern.chars().collect();
    let len = chars.len();
    let mut i = 0;
    let mut in_bracket = false;
    let mut bracket_start = 0;

    while i < len {
        let ch = chars[i];
        if in_bracket {
            if ch == '[' {
                if i + 1 < len && chars[i + 1] == ':' {
                    // POSIX bracket class such as [:digit:] or [:space:].
                    let mut j = i + 2;
                    while j + 1 < len && !(chars[j] == ':' && chars[j + 1] == ']') {
                        j += 1;
                    }
                    if j + 1 >= len {
                        bail!("{field} has an unclosed POSIX character class '[:...'");
                    }
                    let class_name: String = chars[i + 2..j].iter().collect();
                    if !matches!(
                        class_name.as_str(),
                        "alnum"
                            | "alpha"
                            | "blank"
                            | "cntrl"
                            | "digit"
                            | "graph"
                            | "lower"
                            | "print"
                            | "punct"
                            | "space"
                            | "upper"
                            | "xdigit"
                    ) {
                        bail!(
                            "{field} uses POSIX character class '[:{class_name}:]' which is not a standard portable POSIX ERE class"
                        );
                    }
                    i = j + 2;
                    continue;
                }
                bail!(
                    "{field} uses nested '[' inside a character class '[...]' which differs between POSIX ERE (grep -E) and Rust regex; only POSIX '[:class:]' classes are allowed inside '[...]'"
                );
            }
            if ch == '\\' {
                bail!(
                    "{field} uses '\\' inside a character class '[...]' which is a literal backslash in POSIX ERE (grep -E) but an escape in Rust regex; place literal '-' at the start/end or use standard POSIX classes like '[:space:]'"
                );
            }
            if i + 1 < len
                && ((ch == '&' && chars[i + 1] == '&')
                    || (ch == '-' && chars[i + 1] == '-')
                    || (ch == '~' && chars[i + 1] == '~'))
            {
                bail!(
                    "{field} uses '{ch}{ch}' inside a character class '[...]' which is a set operator in Rust regex but literal characters in POSIX ERE (grep -E)"
                );
            }
            if ch == ']' && i > bracket_start {
                in_bracket = false;
            }
            i += 1;
            continue;
        }

        if ch == '[' {
            in_bracket = true;
            bracket_start = i + 1;
            if bracket_start < len && chars[bracket_start] == '^' {
                bracket_start += 1;
            }
            i += 1;
            continue;
        }

        if ch == '\\' {
            if i + 1 >= len {
                bail!("{field} has a trailing backslash");
            }
            reject_non_portable_escape(chars[i + 1], field)?;
            i += 2;
            continue;
        }

        if ch == '(' && i + 1 < len && chars[i + 1] == '?' {
            bail!(
                "{field} uses PCRE group syntax '(?...' which is not portable to POSIX ERE (grep -E); use standard ERE groups '(...)'"
            );
        }

        if matches!(ch, '*' | '+' | '?' | '}') && i + 1 < len && chars[i + 1] == '?' {
            bail!(
                "{field} uses non-greedy quantifier '{ch}?' which is not supported in POSIX ERE (grep -E); use greedy quantifiers or negated character classes like '[^ ]+'"
            );
        }

        i += 1;
    }

    regex::RegexBuilder::new(pattern)
        .size_limit(1 << 20)
        .build()
        .with_context(|| format!("{field} is not a valid portable POSIX ERE / Rust regex"))?;
    Ok(())
}

fn reject_non_portable_escape(next: char, field: &str) -> Result<()> {
    match next {
        'd' | 'D' => bail!(
            "{field} uses '\\{next}' which is not portable to POSIX ERE (grep -E); use '[0-9]' or '[^0-9]'"
        ),
        'w' | 'W' => bail!(
            "{field} uses '\\{next}' which is not portable to POSIX ERE (grep -E); use '[A-Za-z0-9_]' or '[^A-Za-z0-9_]'"
        ),
        's' | 'S' => bail!(
            "{field} uses '\\{next}' which is not portable to POSIX ERE (grep -E); use '[[:space:]]' or '[^[:space:]]'"
        ),
        'b' | 'B' | 'A' | 'z' | 'Z' => bail!(
            "{field} uses anchor escape '\\{next}' which is not portable to POSIX ERE (grep -E); use '^', '$', or explicit separators"
        ),
        '0' => bail!(
            "{field} uses escape '\\0' which is not portable between POSIX ERE (grep -E) and Rust regex"
        ),
        '1'..='9' => bail!(
            "{field} uses backreference '\\{next}' which is not linear-time and is unsupported in POSIX ERE / Rust regex"
        ),
        'p' | 'P' | 'x' | 'u' | 'U' | 'n' | 'r' | 't' => bail!(
            "{field} uses escape '\\{next}' which is not portable across POSIX ERE (grep -E) implementations"
        ),
        c if c.is_ascii_alphabetic() => bail!(
            "{field} uses escape '\\{c}' which is not portable across POSIX ERE (grep -E) and Rust regex"
        ),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::validate_portable_phase_ere;

    #[test]
    fn portable_phase_ere_accepts_common_posix_ere_patterns() {
        for pattern in [
            r"^epoch [0-9]+ start$",
            r"step [[:digit:]]+[[:space:]]+done",
            r"[^[:space:]]+: ready",
            r"^[-a-zA-Z0-9_]+ (ok|done)$",
            r"a&&b --flag ~~tilde",
            r"\[INFO\] rank\([0-9]+\)",
            r"[]a]literal",
        ] {
            assert!(
                validate_portable_phase_ere(pattern, "pattern").is_ok(),
                "expected portable pattern to pass: {pattern}"
            );
        }
    }

    #[test]
    fn portable_phase_ere_rejects_bracket_escapes_nested_brackets_set_ops_and_nul_escape() {
        for (label, pattern) in [
            ("backslash-in-bracket", r"[\]]"),
            ("escaped-backslash-in-bracket", r"[\\]"),
            ("escaped-dash-in-bracket", r"[a\-z]"),
            ("nested-bracket-class", r"[a-z[0-9]]"),
            ("literal-nested-bracket", r"[a[b]"),
            ("collating-symbol", r"[[.ch.]]"),
            ("equivalence-class", r"[[=a=]]"),
            ("negated-posix-class", r"[[:^digit:]]"),
            ("non-posix-word-class", r"[[:word:]]"),
            ("non-posix-ascii-class", r"[[:ascii:]]"),
            ("unclosed-posix-class", r"[[:digit]"),
            ("bracket-intersection", r"[a-z&&[^aeiou]]"),
            ("bracket-difference", r"[a-z--aeiou]"),
            ("bracket-double-dash", r"[--]"),
            ("bracket-symmetric-diff", r"[a-z~~0-9]"),
            ("nul-escape", r"foo\0bar"),
            ("backref-1", r"(foo)\1"),
            ("pcre-group", r"(?:foo)"),
            ("lazy-quantifier", r"foo.*?bar"),
        ] {
            assert!(
                validate_portable_phase_ere(pattern, "pattern").is_err(),
                "expected portable ERE rejection for {label} ({pattern})"
            );
        }
    }
}
