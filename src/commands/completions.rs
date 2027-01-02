use std::collections::BTreeSet;
use std::io::{self, Write};

use anyhow::{Context, Result, bail};
use clap_complete::Shell;
use hpc_compose::cli::build_cli_command;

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
mod tests {
    use super::*;

    #[test]
    fn completions_emits_supported_shell_output() {
        let mut bash = Vec::new();
        completions_to_writer(Shell::Bash, &mut bash).expect("bash completions");
        let bash = String::from_utf8_lossy(&bash);
        assert!(bash.contains("hpc-compose"));
        assert!(bash.contains("_hpc-compose_static"));
        assert!(bash.contains("__complete-values --kind"));
        assert!(bash.contains("COMPREPLY=()"));
        assert!(!bash.contains("mapfile"));
        assert!(bash.contains("artifacts|artifacts\\ *)"));
        assert!(bash.contains("--profile) printf '%s\\n' profile ;;"));
        assert!(bash.contains("--archive-root"));
        assert!(!bash.contains(VALUE_FLAGS_PLACEHOLDER));
        assert!(!bash.contains(" __complete-values completions"));

        let mut zsh = Vec::new();
        completions_to_writer(Shell::Zsh, &mut zsh).expect("zsh completions");
        let zsh = String::from_utf8_lossy(&zsh);
        assert!(zsh.contains("#compdef hpc-compose"));
        assert!(zsh.contains("_hpc-compose_static"));
        assert!(zsh.contains("__complete-values --kind"));
        assert!(!zsh.contains("'__complete-values:'"));
        assert!(zsh.contains("--profile) print -r -- profile ;;"));
        assert!(zsh.contains("--archive-root"));
        assert!(!zsh.contains(VALUE_FLAGS_PLACEHOLDER));

        let mut fish = Vec::new();
        completions_to_writer(Shell::Fish, &mut fish).expect("fish completions");
        let fish = String::from_utf8_lossy(&fish);
        assert!(fish.contains("__hpc_compose_complete_values"));
        assert!(fish.contains("__complete-values --kind"));
        assert!(
            fish.contains(
                r#"-l bundle -r -f -n "__hpc_compose_dynamic_contains_command artifacts""#
            )
        );
        assert!(!fish.contains(r#"-f -a "__complete-values""#));
        // Fish wires the same live values as Bash and Zsh: the global
        // `--profile` everywhere, `--service`/`--job-id` where they exist.
        assert!(
            fish.contains(r#"-l profile -r -f -a "(__hpc_compose_complete_values profile)""#),
            "fish is missing live profile completion"
        );
        for (flag, command) in [("service", "logs"), ("job-id", "status")] {
            assert!(
                fish.contains(&format!(
                    r#"-l {flag} -r -f -n "__hpc_compose_dynamic_contains_command {command}" -a "(__hpc_compose_complete_values {flag})""#
                )),
                "fish is missing live {flag} completion for {command}"
            );
        }
    }

    #[test]
    fn missing_completion_anchor_returns_explicit_error() {
        let cli = build_cli_command();
        let bash_err = inject_bash_dynamic_completion("echo no-anchor", &cli)
            .expect_err("missing bash anchor must fail");
        assert!(
            bash_err.to_string().contains(STATIC_COMPLETION_ANCHOR),
            "{bash_err}"
        );

        let zsh_footer_err = inject_zsh_dynamic_completion("_hpc-compose() {\n}\n", &cli)
            .expect_err("missing zsh footer must fail");
        assert!(
            zsh_footer_err.to_string().contains("ZSH_DISPATCH_FOOTER"),
            "{zsh_footer_err}"
        );

        let zsh_fn_err = inject_zsh_dynamic_completion(ZSH_DISPATCH_FOOTER, &cli)
            .expect_err("missing zsh function anchor must fail");
        assert!(
            zsh_fn_err.to_string().contains(STATIC_COMPLETION_ANCHOR),
            "{zsh_fn_err}"
        );
    }

    /// Fish offers `--service` and `--job-id` (with live values) only on the
    /// commands whose Clap definition takes them, never on `validate`, `plan`,
    /// or `completions`.
    #[test]
    fn fish_service_and_job_id_completions_are_scoped_to_accepting_commands() {
        let mut fish_bytes = Vec::new();
        completions_to_writer(Shell::Fish, &mut fish_bytes).expect("fish completions");
        let fish = String::from_utf8(fish_bytes).expect("utf8");
        let cli = build_cli_command();
        let top_level_accepting = |flag: &str| {
            cli.get_subcommands()
                .filter(|sub| {
                    !sub.is_hide_set()
                        && sub
                            .get_arguments()
                            .any(|arg| arg.get_long() == Some(flag) && !arg.is_hide_set())
                })
                .map(|sub| sub.get_name().to_string())
                .collect::<Vec<_>>()
        };
        let accepting = [
            ("service", top_level_accepting("service")),
            ("job-id", top_level_accepting("job-id")),
        ];

        for (flag, commands) in &accepting {
            assert!(!commands.is_empty(), "no command accepts --{flag}");
            let prefix = format!("complete -c hpc-compose -l {flag} -r -f");
            let lines: Vec<&str> = fish
                .lines()
                .filter(|line| line.starts_with(&prefix))
                .collect();
            for line in &lines {
                assert!(
                    line.contains(" -n \""),
                    "unscoped --{flag} completion: {line}"
                );
                for unrelated in ["validate", "plan", "completions"] {
                    assert!(
                        !line.contains(&format!("contains_command {unrelated}\"")),
                        "--{flag} offered on {unrelated}: {line}"
                    );
                }
            }
            for command in commands {
                assert!(
                    lines
                        .iter()
                        .any(|line| line.contains(&format!("contains_command {command}\""))),
                    "missing --{flag} completion for {command}"
                );
            }
        }

        // Nested subcommands use both path segments so a sibling command with
        // the same tail name does not inherit the flag.
        assert!(fish.contains(
            r#"-l service -r -f -n "__hpc_compose_dynamic_contains_command cache; and __hpc_compose_dynamic_contains_command inspect""#
        ));
        assert!(
            !fish.contains(
                r#"-l service -r -f -n "__hpc_compose_dynamic_contains_command inspect""#
            ),
            "top-level inspect has no --service"
        );
    }

    #[test]
    fn zsh_dynamic_completion_falls_back_to_static_without_live_values() {
        let Ok(probe) = std::process::Command::new("zsh")
            .arg("-fc")
            .arg("true")
            .status()
        else {
            return; // zsh is not installed on this host
        };
        if !probe.success() {
            return;
        }
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut zsh = Vec::new();
        completions_to_writer(Shell::Zsh, &mut zsh).expect("zsh completions");
        std::fs::write(tmpdir.path().join("_hpc-compose"), zsh).expect("write completion");
        let bin = tmpdir.path().join("bin");
        std::fs::create_dir(&bin).expect("bin dir");
        let fake_cli = bin.join("hpc-compose");

        for (live_values, expected) in [("", "static"), ("app\\ndb\\n", "compadd:-- app db")] {
            // The wrapper asks `hpc-compose __complete-values` for candidates.
            std::fs::write(&fake_cli, format!("#!/bin/sh\nprintf '{live_values}'\n"))
                .expect("write fake cli");
            std::fs::set_permissions(
                &fake_cli,
                std::os::unix::fs::PermissionsExt::from_mode(0o755),
            )
            .expect("chmod fake cli");
            let script = format!(
                r#"fpath=({dir} $fpath)
PATH={bin}:$PATH
compdef() {{ :; }}
_arguments() {{ print -r -- static; return 0; }}
_describe() {{ return 0; }}
compadd() {{ print -r -- "compadd:$*"; return 0; }}
autoload -Uz _hpc-compose
words=(hpc-compose logs --service "")
CURRENT=4
_hpc-compose"#,
                dir = tmpdir.path().display(),
                bin = bin.display()
            );
            let output = std::process::Command::new("zsh")
                .arg("-fc")
                .arg(script)
                .output()
                .expect("run zsh");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(
                stdout.trim(),
                expected,
                "live values {live_values:?}: stdout={stdout} stderr={stderr}"
            );
        }
    }

    #[test]
    fn zsh_dispatch_footer_runs_once_after_dynamic_wrapper() {
        let mut zsh = Vec::new();
        completions_to_writer(Shell::Zsh, &mut zsh).expect("zsh completions");
        let zsh = String::from_utf8(zsh).expect("utf8");
        assert_eq!(
            zsh.matches("$funcstack[1]").count(),
            1,
            "the autoload dispatch footer must appear exactly once"
        );
        let wrapper_at = zsh
            .rfind("\n_hpc-compose() {")
            .expect("dynamic _hpc-compose wrapper");
        let footer_at = zsh.find(ZSH_DISPATCH_FOOTER).expect("dispatch footer");
        assert!(
            footer_at > wrapper_at,
            "dispatch footer must follow the final _hpc-compose definition"
        );
        assert!(zsh.trim_end().ends_with("fi"));
        assert_eq!(
            zsh.matches("\n_hpc-compose() {").count(),
            1,
            "only the dynamic wrapper may be named _hpc-compose"
        );
        assert!(!zsh.contains("}\ncompdef _hpc-compose hpc-compose\n"));
    }

    #[test]
    fn zsh_completion_autoloads_without_recursion() {
        let Ok(probe) = std::process::Command::new("zsh")
            .arg("-fc")
            .arg("true")
            .status()
        else {
            return; // zsh is not installed on this host
        };
        if !probe.success() {
            return;
        }
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut zsh = Vec::new();
        completions_to_writer(Shell::Zsh, &mut zsh).expect("zsh completions");
        std::fs::write(tmpdir.path().join("_hpc-compose"), zsh).expect("write completion");
        // Autoload the generated file from fpath and invoke it the way compinit
        // would; stub the completion builtins so only the dispatch is exercised.
        let script = format!(
            r#"fpath=({dir} $fpath)
compdef() {{ :; }}
_arguments() {{ return 0; }}
_describe() {{ return 0; }}
compadd() {{ return 0; }}
autoload -Uz _hpc-compose
words=(hpc-compose logs --job-id "")
CURRENT=4
_hpc-compose && print -r -- ok"#,
            dir = tmpdir.path().display()
        );
        let output = std::process::Command::new("zsh")
            .arg("-fc")
            .arg(script)
            .output()
            .expect("run zsh");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stderr.contains("maximum nested function level") && !stderr.contains("recursion"),
            "zsh completion recursed: {stderr}"
        );
        assert!(
            stderr.trim().is_empty(),
            "zsh completion wrote errors: {stderr}"
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("ok"),
            "zsh completion did not return cleanly: status={:?} stderr={stderr}",
            output.status
        );
    }

    #[test]
    fn completions_treats_broken_pipe_as_clean_early_completion() {
        struct BrokenPipeWriter;

        impl std::io::Write for BrokenPipeWriter {
            fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "downstream reader closed",
                ))
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        completions_to_writer(Shell::Zsh, &mut BrokenPipeWriter)
            .expect("broken pipe is a clean early completion");
    }
}
