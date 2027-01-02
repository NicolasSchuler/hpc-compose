//! Submit-host variable interpolation, dotenv loading, and usage tracking.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::iter::Peekable;
use std::path::Path;
use std::str::CharIndices;

use anyhow::{Context, Result, bail};

use crate::domain::{ascii_identifier_continue, ascii_identifier_start};
use crate::dotenv::{DotenvLineError, parse_dotenv_lines};
use crate::spec_error::SpecError;

/// Controls whether submit-host interpolation rejects job-time variables
/// (`SLURM_PROCID`, `CUDA_VISIBLE_DEVICES`, etc.) or permits them during
/// variable-usage discovery passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InterpolationMode {
    /// Enforce load-time checks, rejecting job-time variables in
    /// submit-host-interpolated fields.
    Strict,
    /// Discover referenced and missing-defaulted variables without failing on
    /// job-time variables.
    DiscoverUsage,
}

/// Diagnostic passes use the same typed field traversal and branch selection
/// as loading. A missing required variable is reported by the normal loader,
/// so discovery can continue past it to collect the remaining inputs.
pub(super) struct InterpolationVars<'a> {
    values: &'a BTreeMap<String, String>,
    usage: Option<&'a RefCell<InterpolationUsage>>,
    allow_missing: bool,
    preserve_slurm_job_id: bool,
}

impl<'a> InterpolationVars<'a> {
    pub(super) fn new(values: &'a BTreeMap<String, String>) -> Self {
        Self {
            values,
            usage: None,
            allow_missing: false,
            preserve_slurm_job_id: false,
        }
    }

    fn get(&self, name: &str) -> Option<&str> {
        if self.preserve_slurm_job_id && name == "SLURM_JOB_ID" {
            return Some("${SLURM_JOB_ID}");
        }
        if let Some(usage) = self.usage {
            usage.borrow_mut().referenced.insert(name.to_string());
        }
        self.values.get(name).map(String::as_str)
    }

    fn record_missing_default(&self, name: &str) {
        if let Some(usage) = self.usage {
            usage.borrow_mut().missing_defaults.insert(name.to_string());
        }
    }
}

#[derive(Default)]
pub(super) struct InterpolationUsage {
    pub(super) referenced: BTreeSet<String>,
    pub(super) missing_defaults: BTreeSet<String>,
}

pub(super) fn track_interpolation_usage(
    values: &BTreeMap<String, String>,
    allow_missing: bool,
    interpolate: impl FnOnce(&InterpolationVars) -> Result<()>,
) -> Result<InterpolationUsage> {
    let usage = RefCell::new(InterpolationUsage::default());
    interpolate(&InterpolationVars {
        usage: Some(&usage),
        allow_missing,
        ..InterpolationVars::new(values)
    })?;
    Ok(usage.into_inner())
}

pub(super) fn interpolation_vars(path: &Path) -> Result<BTreeMap<String, String>> {
    let mut vars = load_dotenv_vars(path.parent().unwrap_or_else(|| Path::new(".")))?;
    for (key, value) in env::vars() {
        vars.insert(key, value);
    }
    Ok(vars)
}

fn referenced_variables_in_string(
    input: &str,
    values: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    let usage = track_interpolation_usage(values, true, |vars| {
        interpolate_string(input, vars).map(drop)
    })?;
    Ok(usage.referenced)
}

/// Variables that exist only inside the running job, most of them per task:
/// srun(1) task and step variables, the GPU visibility lists Slurm sets per
/// step, PMI ranks, and job identity that is unknown before submission.
/// `HPC_COMPOSE_DIST_*` helpers are matched by prefix.
const JOB_TIME_VARIABLES: &[&str] = &[
    "SLURM_PROCID",
    "SLURM_LOCALID",
    "SLURM_NODEID",
    "SLURM_TASK_PID",
    "SLURM_GTIDS",
    "SLURM_STEP_ID",
    "SLURM_STEPID",
    "SLURM_STEP_NODELIST",
    "SLURM_STEP_NUM_NODES",
    "SLURM_STEP_NUM_TASKS",
    "SLURM_STEP_TASKS_PER_NODE",
    "SLURM_STEP_GPUS",
    "SLURM_JOB_ID",
    "SLURM_JOBID",
    "SLURM_JOB_NODELIST",
    "SLURM_NODELIST",
    "SLURM_JOB_GPUS",
    "SLURM_ARRAY_JOB_ID",
    "SLURM_ARRAY_TASK_ID",
    "SLURMD_NODENAME",
    "CUDA_VISIBLE_DEVICES",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
    "GPU_DEVICE_ORDINAL",
    "PMI_RANK",
    "PMIX_RANK",
    "OMPI_COMM_WORLD_RANK",
    "OMPI_COMM_WORLD_LOCAL_RANK",
];

/// Returns `true` when `text` contains any unescaped `${...}` or `$NAME`
/// Compose interpolation reference (`$$` is an escaped literal dollar sign).
#[must_use]
pub(crate) fn contains_interpolation_reference(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if bytes.get(i + 1) == Some(&b'$') {
                i += 2;
                continue;
            }
            if bytes
                .get(i + 1)
                .is_some_and(|&b| b == b'{' || ascii_identifier_start(b as char))
            {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// A job-time variable (see [`JOB_TIME_VARIABLES`]) that `input` would
/// interpolate on the submission host. Malformed expressions are left to the
/// interpolation itself.
pub(super) fn job_time_variable_reference(input: &str) -> Option<String> {
    if !input.contains('$') {
        return None;
    }
    let names = referenced_variables_in_string(input, &BTreeMap::new()).ok()?;
    names.into_iter().find(|name| {
        JOB_TIME_VARIABLES.contains(&name.as_str()) || name.starts_with("HPC_COMPOSE_DIST_")
    })
}

#[derive(Clone, Copy)]
enum BracedExpressionOperator {
    Direct,
    RequiredNonEmpty,
    DefaultIfUnsetOrEmpty,
    RequiredIfUnset,
    DefaultIfUnset,
}

struct ParsedBracedExpression<'a> {
    name: &'a str,
    operator: BracedExpressionOperator,
    operand: &'a str,
}

enum BracedExpressionParseError {
    InvalidName,
    UnsupportedOperator,
}

fn parse_braced_expression(
    expr: &str,
) -> Result<ParsedBracedExpression<'_>, BracedExpressionParseError> {
    let mut chars = expr.char_indices();
    let Some((_, first)) = chars.next() else {
        return Err(BracedExpressionParseError::InvalidName);
    };
    if !ascii_identifier_start(first) {
        return Err(BracedExpressionParseError::InvalidName);
    }
    let name_end = chars
        .find_map(|(index, ch)| (!ascii_identifier_continue(ch)).then_some(index))
        .unwrap_or(expr.len());
    let name = &expr[..name_end];
    let suffix = &expr[name_end..];

    let (operator, operand) = if suffix.is_empty() {
        (BracedExpressionOperator::Direct, "")
    } else if let Some(operand) = suffix.strip_prefix(":?") {
        (BracedExpressionOperator::RequiredNonEmpty, operand)
    } else if let Some(operand) = suffix.strip_prefix(":-") {
        (BracedExpressionOperator::DefaultIfUnsetOrEmpty, operand)
    } else if let Some(operand) = suffix.strip_prefix('?') {
        (BracedExpressionOperator::RequiredIfUnset, operand)
    } else if let Some(operand) = suffix.strip_prefix('-') {
        (BracedExpressionOperator::DefaultIfUnset, operand)
    } else {
        return Err(BracedExpressionParseError::UnsupportedOperator);
    };

    Ok(ParsedBracedExpression {
        name,
        operator,
        operand,
    })
}

/// Failure modes of [`parse_env_file`]: either the file could not be read, or a
/// line violated the `KEY=VALUE` grammar. Keeping the two distinct lets the
/// caller map an I/O failure and a malformed line to different diagnostics.
pub(super) enum ParseEnvFileError {
    /// The file could not be read (missing, permissions, etc.).
    Io(std::io::Error),
    /// A line violated the `KEY=VALUE` grammar.
    Line(DotenvLineError),
}

/// Reads and parses a dotenv-style file at an explicit path. Existence is *not*
/// checked here -- the caller decides how to surface a missing file (e.g. the
/// `env_file:` loader raises [`SpecError::EnvFileNotFound`] first).
pub(super) fn parse_env_file(path: &Path) -> Result<BTreeMap<String, String>, ParseEnvFileError> {
    let raw = fs::read_to_string(path).map_err(ParseEnvFileError::Io)?;
    parse_dotenv_lines(&raw).map_err(ParseEnvFileError::Line)
}

fn load_dotenv_vars(project_dir: &Path) -> Result<BTreeMap<String, String>> {
    let dotenv_path = project_dir.join(".env");
    if !dotenv_path.exists() {
        return Ok(BTreeMap::new());
    }

    let raw = fs::read_to_string(&dotenv_path)
        .context(format!("failed to read {}", dotenv_path.display()))?;
    parse_dotenv_lines(&raw).map_err(|error| {
        anyhow::anyhow!(
            "failed to parse {}: line {} {}",
            dotenv_path.display(),
            error.line,
            error.kind.reason()
        )
    })
}

pub(super) fn interpolate_optional_string(
    value: &mut Option<String>,
    vars: &InterpolationVars,
) -> Result<()> {
    if let Some(current) = value {
        *current = interpolate_string(current, vars)?;
    }
    Ok(())
}

pub(super) fn interpolate_vec_strings(
    values: &mut [String],
    vars: &InterpolationVars,
) -> Result<()> {
    for value in values {
        *value = interpolate_string(value, vars)?;
    }
    Ok(())
}

pub(super) fn interpolate_string_preserving_slurm_job_id(
    raw: &str,
    vars: &InterpolationVars,
) -> Result<String> {
    interpolate_string(
        raw,
        &InterpolationVars {
            preserve_slurm_job_id: true,
            ..*vars
        },
    )
}

pub(super) fn interpolate_string(input: &str, vars: &InterpolationVars) -> Result<String> {
    if !input.contains('$') {
        return Ok(input.to_string());
    }

    let mut out = String::new();
    let mut chars = input.char_indices().peekable();
    while let Some((start, ch)) = chars.next() {
        if ch != '$' {
            out.push(ch);
        } else if chars.next_if(|&(_, ch)| ch == '$').is_some() {
            out.push('$');
        } else if chars.next_if(|&(_, ch)| ch == '{').is_some() {
            let expr = read_braced_expression(input, start, &mut chars)?;
            out.push_str(&resolve_braced_variable(expr, vars, input, start)?);
        } else if chars
            .next_if(|&(_, ch)| ascii_identifier_start(ch))
            .is_some()
        {
            while chars
                .next_if(|&(_, ch)| ascii_identifier_continue(ch))
                .is_some()
            {}
            let end = chars.peek().map_or(input.len(), |&(index, _)| index);
            let name = &input[start + 1..end];
            out.push_str(resolve_required_variable(name, vars)?);
        } else {
            out.push('$');
        }
    }
    Ok(out)
}

fn read_braced_expression<'a>(
    input: &'a str,
    start: usize,
    chars: &mut Peekable<CharIndices<'a>>,
) -> Result<&'a str> {
    let mut nested_braces = 0usize;
    while let Some((index, ch)) = chars.next() {
        match ch {
            '$' if chars.next_if(|&(_, ch)| ch == '$').is_some() => continue,
            '$' if chars.next_if(|&(_, ch)| ch == '{').is_some() => nested_braces += 1,
            '}' if nested_braces == 0 => return Ok(&input[start + 2..index]),
            '}' => nested_braces -= 1,
            _ => {}
        }
    }

    bail!("unterminated variable expression in '{}'", &input[start..]);
}

fn resolve_braced_variable(
    expr: &str,
    vars: &InterpolationVars,
    input: &str,
    start: usize,
) -> Result<String> {
    let parsed = parse_braced_expression(expr).map_err(|error| match error {
        BracedExpressionParseError::InvalidName => {
            anyhow::anyhow!("invalid variable expression in '{}'", &input[start..])
        }
        BracedExpressionParseError::UnsupportedOperator => {
            anyhow::anyhow!("invalid variable expression '${{{expr}}}' in '{input}'")
        }
    })?;

    match parsed.operator {
        BracedExpressionOperator::Direct => {
            resolve_required_variable(parsed.name, vars).map(str::to_owned)
        }
        BracedExpressionOperator::RequiredNonEmpty => {
            resolve_required_variable_with_message(parsed.name, parsed.operand, vars, true)
        }
        BracedExpressionOperator::DefaultIfUnsetOrEmpty => match vars.get(parsed.name) {
            Some(value) if !value.is_empty() => Ok(value.to_owned()),
            Some(_) => interpolate_string(parsed.operand, vars),
            None => {
                vars.record_missing_default(parsed.name);
                interpolate_string(parsed.operand, vars)
            }
        },
        BracedExpressionOperator::RequiredIfUnset => {
            resolve_required_variable_with_message(parsed.name, parsed.operand, vars, false)
        }
        BracedExpressionOperator::DefaultIfUnset => match vars.get(parsed.name) {
            Some(value) => Ok(value.to_owned()),
            None => {
                vars.record_missing_default(parsed.name);
                interpolate_string(parsed.operand, vars)
            }
        },
    }
}

fn resolve_required_variable<'a>(name: &str, vars: &'a InterpolationVars) -> Result<&'a str> {
    match vars.get(name) {
        Some(value) => Ok(value),
        None if vars.allow_missing => Ok(""),
        None => Err(SpecError::MissingVariable {
            name: name.to_string(),
        }
        .into()),
    }
}

/// Resolves a `${VAR:?message}` (`require_non_empty`) or `${VAR?message}`
/// (`!require_non_empty`) required-variable expression.
///
/// Returns the value when the variable satisfies the requirement, otherwise a
/// [`SpecError::RequiredVariableUnset`] miette diagnostic whose message echoes
/// the (interpolated) user message. The error is boxed through `anyhow` so the
/// diagnostic metadata survives the downcast in `cli_error_report`.
fn resolve_required_variable_with_message(
    name: &str,
    raw_message: &str,
    vars: &InterpolationVars,
    require_non_empty: bool,
) -> Result<String> {
    let value = vars.get(name);
    if let Some(value) = value.filter(|value| !(require_non_empty && value.is_empty())) {
        return Ok(value.to_owned());
    }

    if vars.allow_missing {
        if !raw_message.is_empty() {
            let _ = interpolate_string(raw_message, vars)?;
        }
        return Ok(String::new());
    }

    let message = if raw_message.is_empty() {
        if value.is_some() {
            format!("'{name}' is required but empty")
        } else {
            format!("'{name}' is required but not set")
        }
    } else {
        let user_message = interpolate_string(raw_message, vars)?;
        format!("'{name}' is required: {user_message}")
    };

    let help_text = format!(
        "Set `{name}` before running this command, e.g. `export {name}=...`, add it to the `.env` file next to the compose file, or pass it however this command's caller supplies interpolation variables."
    );

    Err(SpecError::RequiredVariableUnset {
        name: name.to_string(),
        message,
        help_text,
    }
    .into())
}

#[cfg(test)]
#[path = "interpolate_tests.rs"]
mod tests;
