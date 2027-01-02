//! Bounded inspection of the raw Slurm escape hatches. Batch entries are
//! directive lines; srun entries have already been split into literal argv.

mod flag_tables;

use anyhow::Result;

use self::flag_tables::{
    FIRST_CLASS_SERVICE_SLURM_FLAGS, FIRST_CLASS_TOP_LEVEL_SLURM_FLAGS, OptionValue,
    abbreviated_long_option, is_metadata_option, managed_srun_help, option_value,
    typed_raw_conflict,
};
use crate::spec_error::SpecError;

const MAX_RAW_ARGUMENT_BYTES: usize = 65_536;
const MAX_RAW_TOKENS: usize = 4_096;

#[derive(Debug)]
struct RawToken {
    value: String,
    index: usize,
}

pub(super) struct SubmitArgConflictContext<'a> {
    pub(super) submit_args: &'a [String],
    pub(super) has_mem: bool,
    pub(super) has_mem_per_gpu: bool,
    pub(super) has_gpus_per_task: bool,
    pub(super) has_ntasks_per_node: bool,
    pub(super) has_hint: bool,
    pub(super) has_email_notify: bool,
}

pub(super) struct ExtraSrunArgConflictContext<'a> {
    pub(super) extra_srun_args: &'a [String],
    pub(super) has_mem_per_gpu: bool,
    pub(super) has_gpus_per_task: bool,
    pub(super) has_ntasks_per_node: bool,
    pub(super) has_hint: bool,
    pub(super) has_mpi: bool,
}

pub(super) fn validate_submit_arg_conflicts(ctx: &SubmitArgConflictContext<'_>) -> Result<()> {
    let field = "slurm.submit_args";
    let tokens = submit_tokens(ctx.submit_args, field)?;
    let set_fields = [
        ("mem", ctx.has_mem),
        ("mem_per_gpu", ctx.has_mem_per_gpu),
        ("gpus_per_task", ctx.has_gpus_per_task),
        ("ntasks_per_node", ctx.has_ntasks_per_node),
        ("hint", ctx.has_hint),
    ]
    .into_iter()
    .filter_map(|(name, set)| set.then_some(name))
    .collect::<Vec<_>>();
    inspect_options(&tokens, field, false, |index, flag, _| {
        if let Some(typed_field) = typed_raw_conflict(flag, &set_fields) {
            return Err(raw_error(
                field,
                index,
                format!(
                    "slurm.{typed_field} cannot be combined with raw {flag}; Slurm treats the two as mutually exclusive"
                ),
                format!("Keep either slurm.{typed_field} or {flag}."),
            ));
        }
        if let Some((typed_field, _)) = FIRST_CLASS_TOP_LEVEL_SLURM_FLAGS
            .iter()
            .find(|(_, owned)| *owned == flag)
        {
            return Err(raw_error(
                field,
                index,
                format!(
                    "slurm.{typed_field} cannot be combined with raw {flag}; {flag} is planner-owned"
                ),
                format!("Use slurm.{typed_field} instead."),
            ));
        }
        if ctx.has_email_notify && matches!(flag, "--mail-type" | "--mail-user") {
            return Err(raw_error(
                field,
                index,
                "slurm.notify cannot be combined with raw --mail-type/--mail-user submit args",
                "Use slurm.notify for the recipient and notification events.",
            ));
        }
        if matches!(
            flag,
            "--wrap" | "--test-only" | "--help" | "--usage" | "--version" | "-h" | "-V"
        ) {
            return Err(raw_error(
                field,
                index,
                format!("raw {flag} replaces or bypasses the generated batch script"),
                "Use service command or script fields; omit raw options that prevent the managed batch script from running.",
            ));
        }
        Ok(())
    })?;
    Ok(())
}

pub(super) fn validate_extra_srun_arg_conflicts(
    ctx: &ExtraSrunArgConflictContext<'_>,
    service_name: &str,
) -> Result<()> {
    let field = format!("services.{service_name}.slurm.extra_srun_args");
    let tokens = srun_tokens(ctx.extra_srun_args, &field)?;
    let set_fields = [
        ("mem_per_gpu", ctx.has_mem_per_gpu),
        ("gpus_per_task", ctx.has_gpus_per_task),
        ("ntasks_per_node", ctx.has_ntasks_per_node),
        ("hint", ctx.has_hint),
    ]
    .into_iter()
    .filter_map(|(name, set)| set.then_some(name))
    .collect::<Vec<_>>();
    inspect_options(&tokens, &field, true, |index, flag, value| {
        if let Some(typed_field) = typed_raw_conflict(flag, &set_fields) {
            return Err(raw_error(
                &field,
                index,
                format!(
                    "service '{service_name}' slurm.{typed_field} cannot be combined with raw {flag}; Slurm treats the two as mutually exclusive"
                ),
                format!("Keep either services.{service_name}.slurm.{typed_field} or {flag}."),
            ));
        }
        if let Some((typed_field, _)) = FIRST_CLASS_SERVICE_SLURM_FLAGS
            .iter()
            .find(|(_, owned)| *owned == flag)
        {
            return Err(raw_error(
                &field,
                index,
                format!(
                    "service '{service_name}' slurm.{typed_field} cannot be combined with raw {flag}; {flag} is planner-owned"
                ),
                format!("Use services.{service_name}.slurm.{typed_field} instead."),
            ));
        }
        if ctx.has_mpi && flag == "--mpi" {
            return Err(raw_error(
                &field,
                index,
                format!(
                    "service '{service_name}' sets both slurm.mpi and slurm.extra_srun_args with --mpi; use one service-level MPI source"
                ),
                format!("Use services.{service_name}.slurm.mpi instead."),
            ));
        }
        if flag == "--mpi" && value == Some("list") {
            return Err(raw_error(
                &field,
                index,
                "raw --mpi=list lists MPI plugins instead of launching the service",
                "Use service slurm.mpi to select MPI; run srun --mpi=list separately to inspect available plugins.",
            ));
        }
        if let Some(help) = managed_srun_help(flag) {
            return Err(raw_error(
                &field,
                index,
                if matches!(flag, "--dependency" | "-d") {
                    format!("raw {flag} has no effect on a job step inside an allocation")
                } else {
                    format!("raw {flag} overrides the managed service launcher")
                },
                help,
            ));
        }
        Ok(())
    })?;
    Ok(())
}

/// Unknown raw scheduler behavior prevents resource proofs. Metadata has no
/// resource effect. Repeating the generated step --exact/--overlap is harmless;
/// everything else stays conservative, including raw MPI.
pub(crate) fn raw_options_are_opaque(submit_args: &[String], extra_srun_args: &[String]) -> bool {
    let inspect = |tokens: Result<Vec<RawToken>>, field: &str, is_srun: bool| {
        tokens
            .and_then(|tokens| inspect_options(&tokens, field, is_srun, |_, _, _| Ok(())))
            .unwrap_or(true)
    };
    inspect(
        submit_tokens(submit_args, "submit_args"),
        "submit_args",
        false,
    ) || inspect(
        srun_tokens(extra_srun_args, "extra_srun_args"),
        "extra_srun_args",
        true,
    )
}

/// One option lexed from raw `submit_args` or `extra_srun_args`, with its
/// value when it takes one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawOption {
    /// Entry index in the raw list.
    pub index: usize,
    /// Option name as written (`--begin`, `-w`); abbreviations are rejected
    /// by validation, so names are complete.
    pub flag: String,
    /// Attached or separate value.
    pub value: Option<String>,
}

/// Lexes raw options for lint rules. Malformed entries yield no options;
/// validation reports them separately.
pub(crate) fn raw_options(args: &[String], is_srun: bool) -> Vec<RawOption> {
    let field = if is_srun {
        "extra_srun_args"
    } else {
        "slurm.submit_args"
    };
    let tokens = if is_srun {
        srun_tokens(args, field)
    } else {
        submit_tokens(args, field)
    };
    let mut options = Vec::new();
    let lexed = tokens.and_then(|tokens| {
        inspect_options(&tokens, field, is_srun, |index, flag, value| {
            options.push(RawOption {
                index,
                flag: flag.to_string(),
                value: value.map(str::to_string),
            });
            Ok(())
        })
    });
    if lexed.is_err() {
        options.clear();
    }
    options
}

fn raw_error(
    field: &str,
    index: usize,
    message: impl Into<String>,
    help: impl Into<String>,
) -> anyhow::Error {
    SpecError::InvalidRawSlurmOption {
        field: format!("{field}[{index}]"),
        message: message.into(),
        help_text: help.into(),
    }
    .into()
}

fn submit_tokens(args: &[String], field: &str) -> Result<Vec<RawToken>> {
    let mut tokens = Vec::new();
    for (index, line) in args.iter().enumerate() {
        validate_raw_size(line, field, index)?;
        let tokens_before = tokens.len();
        // Slurm's directive lexer removes quotes/backslashes and treats an
        // unescaped # outside quotes as a comment, even inside a token. It
        // performs no shell expansion, substitution, or command evaluation.
        let mut value = String::new();
        let mut quote = None;
        let mut escaped = false;
        let mut started = false;
        for (column, ch) in line.char_indices() {
            if quote.is_none() && ch.is_ascii_whitespace() && !(escaped && ch == ' ') {
                if started {
                    push_token(&mut tokens, std::mem::take(&mut value), field, index)?;
                    started = false;
                }
                escaped = false;
            } else if escaped {
                value.push(ch);
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
                started = true;
            } else if let Some((delimiter, _)) = quote {
                if ch == delimiter {
                    quote = None;
                } else {
                    value.push(ch);
                }
            } else if matches!(ch, '\'' | '"') {
                quote = Some((ch, column));
                started = true;
            } else if ch == '#' {
                break;
            } else {
                value.push(ch);
                started = true;
            }
        }
        if let Some((_, column)) = quote {
            return Err(raw_error(
                field,
                index,
                format!("unclosed quote at byte {}", column + 1),
                "Close the quote within this submit_args entry.",
            ));
        }
        if escaped {
            return Err(raw_error(
                field,
                index,
                "dangling backslash at the end of the directive",
                "Escape a literal backslash with another backslash, or remove it.",
            ));
        }
        if started {
            push_token(&mut tokens, value, field, index)?;
        }
        // A pasted '#SBATCH --exclusive' or '# --mem=4G' lexes to nothing and
        // would render as an inert directive line, so the option silently
        // disappears.
        if tokens.len() == tokens_before {
            return Err(raw_error(
                field,
                index,
                "entry contains no Slurm option (it is empty or only a comment)",
                "Remove the entry, or write the option without a leading '#'; Slurm never applies a commented directive.",
            ));
        }
    }
    Ok(tokens)
}

fn srun_tokens(args: &[String], field: &str) -> Result<Vec<RawToken>> {
    let mut tokens = Vec::with_capacity(args.len().min(MAX_RAW_TOKENS));
    for (index, arg) in args.iter().enumerate() {
        validate_raw_size(arg, field, index)?;
        push_token(&mut tokens, arg.clone(), field, index)?;
    }
    Ok(tokens)
}

fn validate_raw_size(value: &str, field: &str, index: usize) -> Result<()> {
    if index >= MAX_RAW_TOKENS || value.len() > MAX_RAW_ARGUMENT_BYTES {
        return Err(raw_error(
            field,
            index,
            "raw Slurm options exceed the inspection limit",
            "Use at most 4096 entries or tokens and at most 65536 bytes per entry.",
        ));
    }
    Ok(())
}

fn push_token(tokens: &mut Vec<RawToken>, value: String, field: &str, index: usize) -> Result<()> {
    if value.is_empty() {
        return Err(raw_error(
            field,
            index,
            "empty raw Slurm argument",
            "Remove the empty argument; use --option= for an explicitly empty option value.",
        ));
    }
    if tokens.len() >= MAX_RAW_TOKENS {
        return Err(raw_error(
            field,
            index,
            "too many raw Slurm option tokens",
            "Use at most 4096 raw Slurm option tokens.",
        ));
    }
    tokens.push(RawToken { value, index });
    Ok(())
}

fn inspect_options(
    tokens: &[RawToken],
    field: &str,
    is_srun: bool,
    mut visit: impl FnMut(usize, &str, Option<&str>) -> Result<()>,
) -> Result<bool> {
    let mut cursor = 0;
    let mut opaque = false;
    while let Some(token) = tokens.get(cursor) {
        cursor += 1;
        if token.value == "--" || !token.value.starts_with('-') || token.value == "-" {
            return Err(raw_error(
                field,
                token.index,
                "expected a Slurm option, not a command, option terminator, or standalone value",
                "Put commands in service command or script fields. Write optional Slurm option values as --option=value; required values may be separate arguments.",
            ));
        }
        if token.value.starts_with("--") {
            let (flag, attached) = token
                .value
                .split_once('=')
                .map_or((token.value.as_str(), false), |(name, _)| (name, true));
            if flag.chars().any(char::is_whitespace) {
                return Err(raw_error(
                    field,
                    token.index,
                    "whitespace in a literal Slurm option name",
                    "Use separate extra_srun_args entries for an option and its value, or use --option=value.",
                ));
            }
            if let Some(full_names) = abbreviated_long_option(flag, is_srun) {
                return Err(raw_error(
                    field,
                    token.index,
                    format!("raw {flag} abbreviates {}", full_names.join(" or ")),
                    "Write the full Slurm option name; abbreviated options bypass hpc-compose's option checks.",
                ));
            }
            let arity = option_value(flag, is_srun);
            let value = if attached {
                token.value.split_once('=').map(|(_, value)| value)
            } else {
                separate_value(tokens, cursor, arity)
            };
            visit(token.index, flag, value)?;
            opaque |= !(is_metadata_option(flag)
                || (is_srun && !attached && matches!(flag, "--exact" | "--overlap")));
            if !attached {
                consume_value(tokens, &mut cursor, field, token.index, flag, arity)?;
            }
        } else {
            // Slurm accepts clustered no-argument short options (-vN2).
            // Stop at an option taking a value: its entire tail is that value.
            for (offset, ch) in token.value[1..].char_indices() {
                let flag = format!("-{ch}");
                let arity = option_value(&flag, is_srun);
                let tail = &token.value[1 + offset + ch.len_utf8()..];
                let value = match arity {
                    OptionValue::None => None,
                    _ if !tail.is_empty() => Some(tail),
                    _ => separate_value(tokens, cursor, arity),
                };
                visit(token.index, &flag, value)?;
                opaque = true;
                if arity != OptionValue::None {
                    if tail.is_empty() {
                        consume_value(tokens, &mut cursor, field, token.index, &flag, arity)?;
                    }
                    break;
                }
            }
        }
    }
    Ok(opaque)
}

/// The value `consume_value` would take from the next token, if any.
fn separate_value(tokens: &[RawToken], cursor: usize, arity: OptionValue) -> Option<&str> {
    let next = tokens.get(cursor)?;
    match arity {
        OptionValue::Required => Some(next.value.as_str()),
        OptionValue::Unknown if !next.value.starts_with('-') => Some(next.value.as_str()),
        _ => None,
    }
}

fn consume_value(
    tokens: &[RawToken],
    cursor: &mut usize,
    field: &str,
    index: usize,
    flag: &str,
    arity: OptionValue,
) -> Result<()> {
    match arity {
        OptionValue::Required => {
            if *cursor == tokens.len() {
                return Err(raw_error(
                    field,
                    index,
                    format!("raw {flag} is missing its value"),
                    "Provide the option value in the same directive or as the next literal srun argument.",
                ));
            }
            *cursor += 1;
        }
        OptionValue::Unknown
            if tokens
                .get(*cursor)
                .is_some_and(|next| !next.value.starts_with('-')) =>
        {
            *cursor += 1;
        }
        // getopt requires an optional value to be attached to its option.
        OptionValue::None | OptionValue::Optional | OptionValue::Unknown => {}
    }
    Ok(())
}
