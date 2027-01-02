//! Slurm grammar, resource, identifier, and safe-string validation helpers.

use anyhow::{Context, Result, bail};

use crate::domain::is_ascii_identifier;
use crate::spec_error::SpecError;

pub(in super::super) fn validate_positive_u32(value: Option<u32>, field: &str) -> Result<()> {
    if matches!(value, Some(0)) {
        bail!("{field} must be at least 1");
    }
    Ok(())
}

pub(in super::super) fn validate_sbatch_safe_string(
    value: Option<&str>,
    field: &str,
) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    if value.contains('\n') || value.contains('\r') {
        bail!("{field} must not contain line breaks");
    }
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    Ok(())
}

pub(in super::super) fn validate_sbatch_safe_strings<'a>(
    values: impl IntoIterator<Item = &'a str>,
    field: &str,
) -> Result<()> {
    for (index, value) in values.into_iter().enumerate() {
        validate_sbatch_safe_string(Some(value), &format!("{field}[{index}]"))?;
    }
    Ok(())
}

/// srun(1): `--hint` cannot be combined with `--cpu-bind` other than the
/// `verbose`/`quiet` reporting keywords; Slurm rejects or overrides the pair.
pub(in super::super) fn validate_hint_cpu_bind(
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
pub(in super::super) fn validate_slurm_memory_size(value: Option<&str>, field: &str) -> Result<()> {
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
pub(in super::super) fn validate_gpu_gres(value: Option<&str>, field: &str) -> Result<()> {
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
pub(in super::super) fn validate_gpus_per_node_gres(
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

/// Hard-errors when both a plain `gpus` count and a GPU-carrying `gres` request
/// are set: the renderer emits `--gres` and silently drops `gpus`, so the two
/// together express a contradictory allocation.
pub(in super::super) fn validate_gpus_gres_conflict(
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

pub(in super::super) fn validate_slurm_array_spec(value: Option<&str>, field: &str) -> Result<()> {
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

pub(in super::super) fn validate_slurm_job_id(value: &str, field: &str) -> Result<()> {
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

pub(in super::super) fn validate_shell_hook_script(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field}.script must not be empty");
    }
    if value.contains('\0') {
        bail!("{field}.script must not contain null bytes");
    }
    Ok(())
}

pub(in super::super) fn validate_safe_env_name(name: &str, field: &str) -> Result<()> {
    if name.is_empty() {
        bail!("{field} contains an empty environment variable name");
    }
    if !is_ascii_identifier(name) {
        bail!("{field}.{name} is not a safe environment variable name");
    }
    Ok(())
}

/// Validates that a service name matches `^[A-Za-z0-9][A-Za-z0-9_.-]*$`.
pub(in super::super) fn validate_service_name(name: &str) -> Result<()> {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        bail!("service name must not be empty");
    };
    if !first.is_ascii_alphanumeric()
        || !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        bail!(
            "service name '{name}' is invalid; service names must match ^[A-Za-z0-9][A-Za-z0-9_.-]*$"
        );
    }
    Ok(())
}

pub(in super::super) fn validate_non_empty_no_null(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if value.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    Ok(())
}

pub(in super::super) fn validate_service_script(value: &str, field: &str) -> Result<()> {
    validate_non_empty_no_null(value, field)
}
