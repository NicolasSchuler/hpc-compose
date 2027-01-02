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

#[cfg(test)]
use crate::dotenv::DotenvLineErrorKind;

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
mod tests {
    use super::*;

    #[derive(Clone, Copy)]
    enum Expected<'a, T> {
        Ok(T),
        Err(&'a str),
    }

    #[test]
    fn braced_expression_table_preserves_resolution_and_reference_scanning() {
        struct Case {
            label: &'static str,
            input: &'static str,
            vars: &'static [(&'static str, &'static str)],
            interpolation: Expected<'static, &'static str>,
            references: Expected<'static, &'static [&'static str]>,
        }

        const SET_EMPTY_NESTED: &[(&str, &str)] =
            &[("SET", "value"), ("EMPTY", ""), ("NESTED", "nested")];
        const SET_EMPTY: &[(&str, &str)] = &[("SET", "value"), ("EMPTY", "")];
        const NO_VARS: &[(&str, &str)] = &[];
        const SET_REF: &[&str] = &["SET"];
        const EMPTY_REF: &[&str] = &["EMPTY"];
        const UNSET_REF: &[&str] = &["UNSET"];
        const EMPTY_NESTED_REFS: &[&str] = &["EMPTY", "NESTED"];
        const UNSET_NESTED_REFS: &[&str] = &["UNSET", "NESTED"];

        let cases = [
            Case {
                label: "direct set",
                input: "${SET}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok("value"),
                references: Expected::Ok(SET_REF),
            },
            Case {
                label: "direct empty",
                input: "${EMPTY}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok(""),
                references: Expected::Ok(EMPTY_REF),
            },
            Case {
                label: "direct unset",
                input: "${UNSET}",
                vars: NO_VARS,
                interpolation: Expected::Err("missing variable 'UNSET'"),
                references: Expected::Ok(UNSET_REF),
            },
            Case {
                label: "colon question set skips malformed message",
                input: "${SET:?${}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok("value"),
                references: Expected::Ok(SET_REF),
            },
            Case {
                label: "colon question empty traverses nested message",
                input: "${EMPTY:?empty ${NESTED:-fallback}}",
                vars: SET_EMPTY_NESTED,
                interpolation: Expected::Err("'EMPTY' is required: empty nested"),
                references: Expected::Ok(EMPTY_NESTED_REFS),
            },
            Case {
                label: "colon question unset traverses nested message default",
                input: "${UNSET:?unset ${NESTED:-fallback}}",
                vars: SET_EMPTY,
                interpolation: Expected::Err("'UNSET' is required: unset fallback"),
                references: Expected::Ok(UNSET_NESTED_REFS),
            },
            Case {
                label: "colon dash set skips malformed default",
                input: "${SET:-${}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok("value"),
                references: Expected::Ok(SET_REF),
            },
            Case {
                label: "colon dash empty traverses nested default",
                input: "${EMPTY:-empty ${NESTED:-fallback}}",
                vars: SET_EMPTY_NESTED,
                interpolation: Expected::Ok("empty nested"),
                references: Expected::Ok(EMPTY_NESTED_REFS),
            },
            Case {
                label: "colon dash unset traverses nested default",
                input: "${UNSET:-unset ${NESTED:-fallback}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok("unset fallback"),
                references: Expected::Ok(UNSET_NESTED_REFS),
            },
            Case {
                label: "question set skips malformed message",
                input: "${SET?${}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok("value"),
                references: Expected::Ok(SET_REF),
            },
            Case {
                label: "question empty skips malformed message",
                input: "${EMPTY?${}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok(""),
                references: Expected::Ok(EMPTY_REF),
            },
            Case {
                label: "question unset traverses nested message default",
                input: "${UNSET?unset ${NESTED:-fallback}}",
                vars: SET_EMPTY,
                interpolation: Expected::Err("'UNSET' is required: unset fallback"),
                references: Expected::Ok(UNSET_NESTED_REFS),
            },
            Case {
                label: "dash set skips malformed default",
                input: "${SET-${}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok("value"),
                references: Expected::Ok(SET_REF),
            },
            Case {
                label: "dash empty skips malformed default",
                input: "${EMPTY-${}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok(""),
                references: Expected::Ok(EMPTY_REF),
            },
            Case {
                label: "dash unset traverses nested default",
                input: "${UNSET-unset ${NESTED:-fallback}}",
                vars: SET_EMPTY,
                interpolation: Expected::Ok("unset fallback"),
                references: Expected::Ok(UNSET_NESTED_REFS),
            },
            Case {
                label: "empty expression",
                input: "${}",
                vars: NO_VARS,
                interpolation: Expected::Err("invalid variable expression in '${}'"),
                references: Expected::Err("invalid variable expression in '${}'"),
            },
            Case {
                label: "invalid name",
                input: "${1BAD}",
                vars: NO_VARS,
                interpolation: Expected::Err("invalid variable expression in '${1BAD}'"),
                references: Expected::Err("invalid variable expression in '${1BAD}'"),
            },
            Case {
                label: "unsupported operator",
                input: "${SET:+alternate}",
                vars: SET_EMPTY,
                interpolation: Expected::Err(
                    "invalid variable expression '${SET:+alternate}' in '${SET:+alternate}'",
                ),
                references: Expected::Err(
                    "invalid variable expression '${SET:+alternate}' in '${SET:+alternate}'",
                ),
            },
            Case {
                label: "unterminated expression",
                input: "${SET",
                vars: SET_EMPTY,
                interpolation: Expected::Err("unterminated variable expression in '${SET'"),
                references: Expected::Err("unterminated variable expression in '${SET'"),
            },
            Case {
                label: "unterminated expression after multibyte text",
                input: "é${SET",
                vars: SET_EMPTY,
                interpolation: Expected::Err("unterminated variable expression in '${SET'"),
                references: Expected::Err("unterminated variable expression in '${SET'"),
            },
            Case {
                label: "invalid name after multibyte text in a selected fallback",
                input: "${UNSET:-🧪${1BAD}}",
                vars: NO_VARS,
                interpolation: Expected::Err("invalid variable expression in '${1BAD}'"),
                references: Expected::Err("invalid variable expression in '${1BAD}'"),
            },
            Case {
                label: "adjacent Unicode and nested default",
                input: "é${UNSET:-猫${NESTED}}🎉",
                vars: SET_EMPTY_NESTED,
                interpolation: Expected::Ok("é猫nested🎉"),
                references: Expected::Ok(UNSET_NESTED_REFS),
            },
            Case {
                label: "unterminated nested expression",
                input: "${SET:-${NESTED}",
                vars: SET_EMPTY_NESTED,
                interpolation: Expected::Err(
                    "unterminated variable expression in '${SET:-${NESTED}'",
                ),
                references: Expected::Err("unterminated variable expression in '${SET:-${NESTED}'"),
            },
            Case {
                label: "taken malformed nested default",
                input: "${UNSET:-${}}",
                vars: NO_VARS,
                interpolation: Expected::Err("invalid variable expression in '${}'"),
                references: Expected::Err("invalid variable expression in '${}'"),
            },
        ];

        for case in cases {
            let values = case
                .vars
                .iter()
                .map(|&(key, value)| (key.to_string(), value.to_string()))
                .collect::<BTreeMap<_, _>>();

            let vars = InterpolationVars::new(&values);
            match case.interpolation {
                Expected::Ok(expected) => assert_eq!(
                    interpolate_string(case.input, &vars)
                        .unwrap_or_else(|error| panic!("{}: {error}", case.label)),
                    expected,
                    "{} interpolation",
                    case.label
                ),
                Expected::Err(expected) => assert_eq!(
                    interpolate_string(case.input, &vars)
                        .expect_err(case.label)
                        .to_string(),
                    expected,
                    "{} interpolation error",
                    case.label
                ),
            }

            let result = referenced_variables_in_string(case.input, &values);
            match case.references {
                Expected::Ok(expected) => {
                    let references =
                        result.unwrap_or_else(|error| panic!("{}: {error}", case.label));
                    assert_eq!(
                        references,
                        expected
                            .iter()
                            .map(|name| (*name).to_string())
                            .collect::<BTreeSet<_>>(),
                        "{} references",
                        case.label
                    );
                }
                Expected::Err(expected) => assert_eq!(
                    result.expect_err(case.label).to_string(),
                    expected,
                    "{} reference error",
                    case.label
                ),
            }
        }
    }

    #[test]
    fn dotenv_loader_handles_quotes_exports_missing_and_parse_errors() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        assert!(
            load_dotenv_vars(tmpdir.path())
                .expect("missing dotenv")
                .is_empty()
        );

        fs::write(
            tmpdir.path().join(".env"),
            "\n# comment\nexport DOUBLE=\"two words\"\nSINGLE='one word'\nPLAIN=value\nEMPTY=\n",
        )
        .expect("dotenv");
        let vars = load_dotenv_vars(tmpdir.path()).expect("load dotenv");
        assert_eq!(vars.get("DOUBLE").map(String::as_str), Some("two words"));
        assert_eq!(vars.get("SINGLE").map(String::as_str), Some("one word"));
        assert_eq!(vars.get("PLAIN").map(String::as_str), Some("value"));
        assert_eq!(vars.get("EMPTY").map(String::as_str), Some(""));

        fs::write(tmpdir.path().join(".env"), "BROKEN\n").expect("broken dotenv");
        assert!(
            load_dotenv_vars(tmpdir.path())
                .expect_err("missing equals")
                .to_string()
                .contains("must use KEY=VALUE syntax")
        );

        fs::write(tmpdir.path().join(".env"), "=nope\n").expect("empty key dotenv");
        assert!(
            load_dotenv_vars(tmpdir.path())
                .expect_err("empty key")
                .to_string()
                .contains("empty variable name")
        );
    }

    #[test]
    fn parse_env_file_reuses_dotenv_line_grammar() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join("service.env");

        fs::write(&path, "# comment\nexport A=one\nB='two words'\n").expect("write env file");
        let vars = match parse_env_file(&path) {
            Ok(vars) => vars,
            Err(_) => panic!("expected a parseable env file"),
        };
        assert_eq!(vars.get("A").map(String::as_str), Some("one"));
        assert_eq!(vars.get("B").map(String::as_str), Some("two words"));

        fs::write(&path, "GOOD=1\nBROKEN\n").expect("write malformed env file");
        match parse_env_file(&path) {
            Err(ParseEnvFileError::Line(error)) => {
                assert_eq!(error.line, 2);
                assert_eq!(error.kind, DotenvLineErrorKind::MissingEquals);
            }
            other => panic!("expected a malformed-line error, got {:?}", other.is_ok()),
        }
    }

    #[test]
    fn dotenv_parser_preserves_edge_grammar_and_last_value_wins() {
        let vars = parse_dotenv_lines(concat!(
            "  # comment with leading whitespace\n",
            " export EMPTY =   \n",
            "DUPLICATE=first\n",
            " DUPLICATE = second \n",
            "DOUBLE=\"two words\"\n",
            "SINGLE='one word'\n",
            "EMPTY_DOUBLE=\"\"\n",
            "EMPTY_SINGLE=''\n",
            "UNMATCHED_SINGLE='left\n",
            "UNMATCHED_DOUBLE=\"right\n",
            "MISMATCHED_SINGLE='left\"\n",
            "MISMATCHED_DOUBLE=\"right'\n",
        ))
        .expect("dotenv grammar");

        assert_eq!(vars.get("EMPTY").map(String::as_str), Some(""));
        assert_eq!(vars.get("DUPLICATE").map(String::as_str), Some("second"));
        assert_eq!(vars.get("DOUBLE").map(String::as_str), Some("two words"));
        assert_eq!(vars.get("SINGLE").map(String::as_str), Some("one word"));
        assert_eq!(vars.get("EMPTY_DOUBLE").map(String::as_str), Some(""));
        assert_eq!(vars.get("EMPTY_SINGLE").map(String::as_str), Some(""));
        assert_eq!(
            vars.get("UNMATCHED_SINGLE").map(String::as_str),
            Some("'left")
        );
        assert_eq!(
            vars.get("UNMATCHED_DOUBLE").map(String::as_str),
            Some("\"right")
        );
        assert_eq!(
            vars.get("MISMATCHED_SINGLE").map(String::as_str),
            Some("'left\"")
        );
        assert_eq!(
            vars.get("MISMATCHED_DOUBLE").map(String::as_str),
            Some("\"right'")
        );
    }

    #[test]
    fn dotenv_loader_reports_exact_line_and_reason() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join(".env");

        fs::write(&path, "GOOD=1\n# comment\nBROKEN\n").expect("dotenv");
        assert_eq!(
            load_dotenv_vars(tmpdir.path())
                .expect_err("missing equals")
                .to_string(),
            format!(
                "failed to parse {}: line 3 must use KEY=VALUE syntax",
                path.display()
            )
        );

        fs::write(&path, "GOOD=1\n\n = value\n").expect("dotenv");
        assert_eq!(
            load_dotenv_vars(tmpdir.path())
                .expect_err("empty key")
                .to_string(),
            format!(
                "failed to parse {}: line 3 has an empty variable name",
                path.display()
            )
        );
    }

    #[test]
    fn parse_env_file_missing_file_is_a_plain_io_error() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("does-not-exist.env");
        match parse_env_file(&missing) {
            Err(ParseEnvFileError::Io(error)) => {
                assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
            }
            other => panic!("expected an I/O error, got {:?}", other.is_ok()),
        }
    }

    #[test]
    fn interpolate_string_covers_required_defaults_escapes_and_errors() {
        let values = BTreeMap::from([
            ("FOO".to_string(), "value".to_string()),
            ("EMPTY".to_string(), String::new()),
            ("INNER".to_string(), "inner".to_string()),
        ]);
        let vars = InterpolationVars::new(&values);

        assert_eq!(
            interpolate_string("pre-$FOO-${FOO}-$$", &vars).expect("basic interpolation"),
            "pre-value-value-$"
        );
        assert_eq!(
            interpolate_string("${EMPTY:-fallback}", &vars).expect("colon default"),
            "fallback"
        );
        assert_eq!(
            interpolate_string("${EMPTY-fallback}", &vars).expect("dash default"),
            ""
        );
        assert_eq!(
            interpolate_string("${MISSING:-${INNER:-fallback}}", &vars).expect("nested default"),
            "inner"
        );
        assert_eq!(
            interpolate_string("literal $9 and $$FOO", &vars).expect("literal dollars"),
            "literal $9 and $FOO"
        );
        assert_eq!(
            interpolate_string("${FOO?bad}", &vars).expect("required var satisfied"),
            "value"
        );

        for input in ["$MISSING", "${MISSING}", "${}", "${1BAD}", "${FOO"] {
            assert!(
                interpolate_string(input, &vars).is_err(),
                "{input} should be rejected"
            );
        }
    }

    #[test]
    fn ascii_identifier_policy_preserves_interpolation_scanning() {
        for &(name, expected) in crate::domain::ASCII_IDENTIFIER_NAME_CASES {
            let mut chars = name.chars();
            let actual = chars.next().is_some_and(|first| {
                ascii_identifier_start(first) && chars.all(ascii_identifier_continue)
            });
            assert_eq!(actual, expected, "name {name:?}");
        }

        let values = BTreeMap::from([
            ("_".to_string(), "under".to_string()),
            ("A".to_string(), "a".to_string()),
            ("A0".to_string(), "a0".to_string()),
            ("A_B9".to_string(), "token".to_string()),
        ]);
        let vars = InterpolationVars::new(&values);
        let input = "$_/$A.$A0:$A_B9 $9 $é $- $";
        assert_eq!(
            interpolate_string(input, &vars).expect("bare interpolation"),
            "under/a.a0:token $9 $é $- $"
        );

        let referenced =
            referenced_variables_in_string(input, &values).expect("bare reference scan");
        assert_eq!(
            referenced,
            BTreeSet::from([
                "_".to_string(),
                "A".to_string(),
                "A0".to_string(),
                "A_B9".to_string(),
            ])
        );
    }

    #[test]
    fn interpolate_string_required_colon_question_errors_on_unset_or_empty() {
        let values = BTreeMap::from([
            ("FOO".to_string(), "value".to_string()),
            ("EMPTY".to_string(), String::new()),
            ("INNER".to_string(), "inner".to_string()),
        ]);
        let vars = InterpolationVars::new(&values);

        assert_eq!(
            interpolate_string("${FOO:?bad}", &vars).expect("set variable passes"),
            "value"
        );
        assert_eq!(
            interpolate_string("${EMPTY:?bad}", &vars)
                .expect_err("empty rejected")
                .to_string(),
            "'EMPTY' is required: bad"
        );
        assert!(interpolate_string("${MISSING:?bad}", &vars).is_err());
        assert_eq!(
            interpolate_string("${MISSING:?}", &vars)
                .expect_err("unset rejected")
                .to_string(),
            "'MISSING' is required but not set"
        );
        assert_eq!(
            interpolate_string("${EMPTY:?}", &vars)
                .expect_err("empty rejected")
                .to_string(),
            "'EMPTY' is required but empty"
        );
        assert_eq!(
            interpolate_string("${MISSING:?need ${INNER}}", &vars)
                .expect_err("message is interpolated")
                .to_string(),
            "'MISSING' is required: need inner"
        );
        assert_eq!(
            interpolate_string("${MISSING:?need ${ALSO_MISSING:-fallback-msg}}", &vars)
                .expect_err("message default is interpolated")
                .to_string(),
            "'MISSING' is required: need fallback-msg"
        );
    }

    #[test]
    fn interpolate_string_required_bare_question_allows_empty_but_not_unset() {
        let values = BTreeMap::from([
            ("FOO".to_string(), "value".to_string()),
            ("EMPTY".to_string(), String::new()),
        ]);
        let vars = InterpolationVars::new(&values);

        assert_eq!(
            interpolate_string("${FOO?bad}", &vars).expect("set variable passes"),
            "value"
        );
        assert_eq!(
            interpolate_string("${EMPTY?bad}", &vars).expect("empty passes for bare ?"),
            ""
        );
        assert!(interpolate_string("${MISSING?bad}", &vars).is_err());
        assert_eq!(
            interpolate_string("${MISSING?}", &vars)
                .expect_err("unset rejected")
                .to_string(),
            "'MISSING' is required but not set"
        );
    }

    #[test]
    fn interpolate_string_required_operators_do_not_collide_with_default_operators() {
        let values = BTreeMap::from([("EMPTY".to_string(), String::new())]);
        let vars = InterpolationVars::new(&values);

        assert_eq!(
            interpolate_string("${EMPTY:-?}", &vars).expect("colon-dash default keeps '?'"),
            "?"
        );
        assert_eq!(
            interpolate_string("${MISSING:?-}", &vars)
                .expect_err("colon-question rejected")
                .to_string(),
            "'MISSING' is required: -"
        );
        assert_eq!(
            interpolate_string("${MISSING?-}", &vars)
                .expect_err("bare question rejected")
                .to_string(),
            "'MISSING' is required: -"
        );
    }

    #[test]
    fn contains_interpolation_reference_distinguishes_live_refs_from_escapes() {
        assert!(contains_interpolation_reference("$FOO"));
        assert!(contains_interpolation_reference("prefix ${BAR:-1} suffix"));
        assert!(contains_interpolation_reference("$_UNDERSCORE"));
        assert!(contains_interpolation_reference("$$ESCAPED then $REAL"));
        assert!(contains_interpolation_reference("$$ESCAPED then ${REAL}"));
        assert!(!contains_interpolation_reference("echo $$FOO $${BAR}"));
        assert!(!contains_interpolation_reference("echo $1 $$ $ plain"));
        assert!(!contains_interpolation_reference(""));
    }
}
