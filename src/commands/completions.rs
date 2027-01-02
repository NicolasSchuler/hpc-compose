//! Shell completion script generation for Bash, Zsh, and Fish.

use std::collections::BTreeSet;
use std::io::{self, Write};

use crate::cli::build_cli_command;
use anyhow::{Context, Result, bail};
use clap_complete::Shell;

const BASH_DYNAMIC_TEMPLATE: &str = include_str!("completions/bash_dynamic.bash");
const ZSH_DYNAMIC_TEMPLATE: &str = include_str!("completions/zsh_dynamic.zsh");
const FISH_DYNAMIC_FUNCTIONS: &str = include_str!("completions/fish_dynamic.fish");

const STATIC_COMPLETION_ANCHOR: &str = "_hpc-compose() {";
const STATIC_COMPLETION_RENAMED: &str = "_hpc-compose_static() {";
const VALUE_FLAGS_PLACEHOLDER: &str = "__HPC_COMPOSE_VALUE_FLAGS__";
const BASH_KIND_PLACEHOLDER: &str = "        __HPC_COMPOSE_DYNAMIC_KIND_PLACEHOLDER__)\n            printf '%s\\n' \"$command_path\" >/dev/null\n            ;;";
const ZSH_KIND_PLACEHOLDER: &str = "        __HPC_COMPOSE_DYNAMIC_KIND_PLACEHOLDER__)\n            print -r -- \"$command_path\" >/dev/null\n            ;;";

pub(crate) fn completions(shell: Shell) -> Result<()> {
    completions_to_writer(shell, &mut io::stdout())
}

fn completions_to_writer(shell: Shell, writer: &mut impl Write) -> Result<()> {
    let mut cmd = build_cli_command();
    let mut output = Vec::new();
    clap_complete::generate(shell, &mut cmd, "hpc-compose", &mut output);
    let output = add_dynamic_completion_hooks(shell, &cmd, output)?;
    super::write_all_ignoring_broken_pipe(writer, &output, "failed to write shell completions")
}

/// Long flags whose values the hidden `__complete-values` endpoint lists,
/// paired with the `--kind` it is asked for.
const DYNAMIC_VALUE_FLAGS: &[(&str, &str)] = &[
    ("partition", "partition"),
    ("resources", "resources"),
    ("bundle", "bundle"),
    ("profile", "profile"),
    ("service", "service"),
    ("job-id", "job-id"),
];

/// Collects every visible short (`-x`) and long (`--flag`) option across the
/// Clap command tree that consumes a separate next argv token.
fn value_taking_flags(cli: &clap::Command) -> Vec<String> {
    fn walk(command: &clap::Command, flags: &mut BTreeSet<String>) {
        for arg in command.get_arguments() {
            if arg.is_hide_set() {
                continue;
            }
            if !arg.get_action().takes_values() || arg.is_require_equals_set() {
                continue;
            }
            if let Some(short) = arg.get_short() {
                flags.insert(format!("-{short}"));
            }
            if let Some(long) = arg.get_long() {
                flags.insert(format!("--{long}"));
            }
        }
        for sub in command.get_subcommands().filter(|sub| !sub.is_hide_set()) {
            walk(sub, flags);
        }
    }
    let mut flags = BTreeSet::new();
    walk(cli, &mut flags);
    flags.into_iter().collect()
}

/// Generates Bash or Zsh `case "$flag"` arms for [`DYNAMIC_VALUE_FLAGS`]
/// directly from the live Clap tree so global flags match everywhere and
/// subcommand-specific flags match only the command paths that accept them.
fn dynamic_kind_cases(cli: &clap::Command, print_cmd: &str) -> String {
    let mut out = Vec::new();
    for (flag, kind) in DYNAMIC_VALUE_FLAGS {
        let is_global = cli
            .get_arguments()
            .any(|arg| arg.get_long() == Some(*flag) && arg.is_global_set());
        if is_global {
            out.push(format!("        --{flag}) {print_cmd} {kind} ;;"));
            continue;
        }
        let paths = command_paths_accepting(cli, flag);
        if paths.is_empty() {
            continue;
        }
        let pattern = paths
            .iter()
            .map(|path| {
                let escaped = path.join("\\ ");
                format!("{escaped}|{escaped}\\ *")
            })
            .collect::<Vec<_>>()
            .join("|");
        out.push(format!(
            "        --{flag})\n            case \"$command_path\" in\n                {pattern}) {print_cmd} {kind} ;;\n            esac\n            ;;"
        ));
    }
    out.join("\n")
}

/// Builds one Fish `complete` line per (flag, command path) that accepts a
/// [`DYNAMIC_VALUE_FLAGS`] flag, derived from the Clap tree so Fish only offers
/// `--service`, `--job-id`, and friends where the command really takes them.
/// A global flag (`--profile`) gets one unscoped line.
fn fish_value_completions(cli: &clap::Command) -> String {
    let mut lines = String::new();
    for (flag, kind) in DYNAMIC_VALUE_FLAGS {
        let values = format!("(__hpc_compose_complete_values {kind})");
        let global = cli
            .get_arguments()
            .any(|arg| arg.get_long() == Some(*flag) && arg.is_global_set());
        if global {
            lines.push_str(&format!(
                "complete -c hpc-compose -l {flag} -r -f -a \"{values}\"\n"
            ));
            continue;
        }
        for path in command_paths_accepting(cli, flag) {
            let condition = path
                .iter()
                .map(|name| format!("__hpc_compose_dynamic_contains_command {name}"))
                .collect::<Vec<_>>()
                .join("; and ");
            lines.push_str(&format!(
                "complete -c hpc-compose -l {flag} -r -f -n \"{condition}\" -a \"{values}\"\n"
            ));
        }
    }
    lines
}

/// Subcommand paths (for example `["logs"]` or `["cache", "inspect"]`) whose
/// own visible arguments include `--<flag>`. Hidden commands and hidden
/// compatibility flags are skipped so completion never advertises them.
fn command_paths_accepting(cli: &clap::Command, flag: &str) -> Vec<Vec<String>> {
    fn walk(command: &clap::Command, prefix: &[String], flag: &str, out: &mut Vec<Vec<String>>) {
        for sub in command.get_subcommands().filter(|sub| !sub.is_hide_set()) {
            let mut path = prefix.to_vec();
            path.push(sub.get_name().to_string());
            let accepts = sub
                .get_arguments()
                .any(|arg| arg.get_long() == Some(flag) && !arg.is_hide_set());
            if accepts {
                out.push(path.clone());
            }
            walk(sub, &path, flag, out);
        }
    }
    let mut out = Vec::new();
    walk(cli, &[], flag, &mut out);
    out
}

fn replace_once_required(
    haystack: &str,
    needle: &str,
    replacement: &str,
    label: &str,
) -> Result<String> {
    if !haystack.contains(needle) {
        bail!("failed to inject dynamic completions: expected anchor '{label}' was not found");
    }
    Ok(haystack.replacen(needle, replacement, 1))
}

fn add_dynamic_completion_hooks(
    shell: Shell,
    cli: &clap::Command,
    output: Vec<u8>,
) -> Result<Vec<u8>> {
    match shell {
        Shell::Bash => {
            let script =
                String::from_utf8(output).context("bash completions were not valid UTF-8")?;
            Ok(inject_bash_dynamic_completion(&script, cli)?.into_bytes())
        }
        Shell::Zsh => {
            let script =
                String::from_utf8(output).context("zsh completions were not valid UTF-8")?;
            Ok(inject_zsh_dynamic_completion(&script, cli)?.into_bytes())
        }
        Shell::Fish => {
            let mut script =
                String::from_utf8(output).context("fish completions were not valid UTF-8")?;
            script.push_str(FISH_DYNAMIC_FUNCTIONS);
            script.push('\n');
            script.push_str(&fish_value_completions(cli));
            Ok(script.into_bytes())
        }
        _ => Ok(output),
    }
}

fn render_dynamic_template(
    template: &str,
    kind_placeholder: &str,
    print_cmd: &str,
    cli: &clap::Command,
) -> Result<String> {
    let value_flags = value_taking_flags(cli).join("|");
    let kind_cases = dynamic_kind_cases(cli, print_cmd);
    let rendered = replace_once_required(
        template,
        VALUE_FLAGS_PLACEHOLDER,
        &value_flags,
        VALUE_FLAGS_PLACEHOLDER,
    )?;
    replace_once_required(
        &rendered,
        kind_placeholder,
        &kind_cases,
        "__HPC_COMPOSE_DYNAMIC_KIND_PLACEHOLDER__",
    )
}

fn inject_bash_dynamic_completion(script: &str, cli: &clap::Command) -> Result<String> {
    let mut script = replace_once_required(
        script,
        STATIC_COMPLETION_ANCHOR,
        STATIC_COMPLETION_RENAMED,
        STATIC_COMPLETION_ANCHOR,
    )?;
    let dynamic = render_dynamic_template(
        BASH_DYNAMIC_TEMPLATE,
        BASH_KIND_PLACEHOLDER,
        "printf '%s\\n'",
        cli,
    )?;
    script.push_str(&dynamic);
    Ok(script)
}

/// The dispatch footer `clap_complete` appends to zsh scripts. When the file is
/// autoloaded from `fpath`, it re-invokes `_hpc-compose` immediately; left in
/// place it would run before the dynamic `_hpc-compose` wrapper is defined and
/// recurse into the autoload stub, so it is moved to the very end.
const ZSH_DISPATCH_FOOTER: &str = r#"if [ "$funcstack[1]" = "_hpc-compose" ]; then
    _hpc-compose "$@"
else
    compdef _hpc-compose hpc-compose
fi
"#;

fn inject_zsh_dynamic_completion(script: &str, cli: &clap::Command) -> Result<String> {
    let script = replace_once_required(script, ZSH_DISPATCH_FOOTER, "", "ZSH_DISPATCH_FOOTER")?;
    let mut script = replace_once_required(
        &script,
        STATIC_COMPLETION_ANCHOR,
        STATIC_COMPLETION_RENAMED,
        STATIC_COMPLETION_ANCHOR,
    )?;
    let dynamic = render_dynamic_template(
        ZSH_DYNAMIC_TEMPLATE,
        ZSH_KIND_PLACEHOLDER,
        "print -r --",
        cli,
    )?;
    script.push_str(&dynamic);
    script.push('\n');
    script.push_str(ZSH_DISPATCH_FOOTER);
    Ok(script)
}

#[cfg(test)]
#[path = "completions_tests.rs"]
mod tests;
