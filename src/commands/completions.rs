use std::io::{self, Write};

use anyhow::{Context, Result};
use clap_complete::Shell;
use hpc_compose::cli::build_cli_command;

pub(crate) fn completions(shell: Shell) -> Result<()> {
    completions_to_writer(shell, &mut io::stdout())
}

fn completions_to_writer(shell: Shell, writer: &mut impl Write) -> Result<()> {
    let (output, fish_value_completions) = std::thread::Builder::new()
        .name("hpc-compose-completions".to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            let mut cmd = build_cli_command();
            let mut output = Vec::new();
            clap_complete::generate(shell, &mut cmd, "hpc-compose", &mut output);
            let fish_value_completions =
                (shell == Shell::Fish).then(|| fish_value_completions(&cmd));
            (output, fish_value_completions)
        })
        .context("failed to spawn completion generator")?
        .join()
        .map_err(|_| anyhow::anyhow!("completion generator panicked"))?;
    let output = add_dynamic_completion_hooks(shell, output, fish_value_completions)?;
    if let Err(error) = writer.write_all(&output) {
        if error.kind() == io::ErrorKind::BrokenPipe {
            return Ok(());
        }
        return Err(error).context("failed to write shell completions");
    }
    Ok(())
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

fn add_dynamic_completion_hooks(
    shell: Shell,
    output: Vec<u8>,
    fish_value_completions: Option<String>,
) -> Result<Vec<u8>> {
    match shell {
        Shell::Bash => {
            let script =
                String::from_utf8(output).context("bash completions were not valid UTF-8")?;
            Ok(inject_bash_dynamic_completion(script).into_bytes())
        }
        Shell::Zsh => {
            let script =
                String::from_utf8(output).context("zsh completions were not valid UTF-8")?;
            Ok(inject_zsh_dynamic_completion(script).into_bytes())
        }
        Shell::Fish => {
            let mut script =
                String::from_utf8(output).context("fish completions were not valid UTF-8")?;
            script.push_str(FISH_DYNAMIC_FUNCTIONS);
            script.push('\n');
            script.push_str(&fish_value_completions.unwrap_or_default());
            Ok(script.into_bytes())
        }
        _ => Ok(output),
    }
}

fn inject_bash_dynamic_completion(script: String) -> String {
    let mut script = script.replacen("_hpc-compose() {", "_hpc-compose_static() {", 1);
    script.push_str(BASH_DYNAMIC_COMPLETIONS);
    script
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

fn inject_zsh_dynamic_completion(script: String) -> String {
    let script = script.replacen(ZSH_DISPATCH_FOOTER, "", 1);
    let mut script = script.replacen("_hpc-compose() {", "_hpc-compose_static() {", 1);
    script.push_str(ZSH_DYNAMIC_COMPLETIONS);
    script.push('\n');
    script.push_str(ZSH_DISPATCH_FOOTER);
    script
}

const BASH_DYNAMIC_COMPLETIONS: &str = r#"

__hpc_compose_dynamic_command() {
    local -a commands
    local word skip_next=""
    for word in "${COMP_WORDS[@]:1:COMP_CWORD-1}"; do
        if [[ -n "$skip_next" ]]; then
            skip_next=""
            continue
        fi
        case "$word" in
            --) break ;;
            -f|--file|--profile|--settings-file|--color|--format|--output|--into|--timeout|--log-file|--queue-warn-after|--env)
                skip_next=1
                continue
                ;;
        esac
        [[ "$word" == -* ]] && continue
        commands+=("$word")
    done
    printf '%s\n' "${commands[*]}"
}

__hpc_compose_dynamic_kind() {
    local command_path="$1"
    local flag="$2"
    case "$flag" in
        --partition) printf '%s\n' partition ;;
        --profile) printf '%s\n' profile ;;
        --resources) printf '%s\n' resources ;;
        --service) printf '%s\n' service ;;
        --job-id) printf '%s\n' job-id ;;
        --bundle)
            case "$command_path" in
                artifacts|artifacts\ *) printf '%s\n' bundle ;;
            esac
            ;;
    esac
}

__hpc_compose_dynamic_arg() {
    local flag="$1"
    local i
    for ((i = 1; i < COMP_CWORD; i++)); do
        case "${COMP_WORDS[i]}" in
            "$flag")
                if ((i + 1 < COMP_CWORD)); then
                    printf '%s\n' "${COMP_WORDS[$((i + 1))]}"
                    return
                fi
                ;;
            "$flag"=*)
                printf '%s\n' "${COMP_WORDS[i]#*=}"
                return
                ;;
            -f*)
                if [[ "$flag" == "-f" && "${COMP_WORDS[i]}" != "-f" ]]; then
                    printf '%s\n' "${COMP_WORDS[i]#-f}"
                    return
                fi
                ;;
        esac
    done
}

__hpc_compose_dynamic_values() {
    local kind="$1"
    local cur="$2"
    local file profile settings job_id
    local -a globals args
    file="$(__hpc_compose_dynamic_arg --file)"
    if [[ -z "$file" ]]; then
        file="$(__hpc_compose_dynamic_arg -f)"
    fi
    profile="$(__hpc_compose_dynamic_arg --profile)"
    settings="$(__hpc_compose_dynamic_arg --settings-file)"
    job_id="$(__hpc_compose_dynamic_arg --job-id)"
    [[ -n "$profile" ]] && globals+=(--profile "$profile")
    [[ -n "$settings" ]] && globals+=(--settings-file "$settings")
    args=(__complete-values --kind "$kind" --prefix "$cur")
    [[ -n "$file" ]] && args+=(--file "$file")
    [[ -n "$job_id" ]] && args+=(--job-id "$job_id")
    command hpc-compose "${globals[@]}" "${args[@]}" 2>/dev/null
}

_hpc-compose() {
    local cur prev command_path kind
    cur="${COMP_WORDS[COMP_CWORD]}"
    prev="${COMP_WORDS[$((COMP_CWORD - 1))]}"
    command_path="$(__hpc_compose_dynamic_command)"
    kind="$(__hpc_compose_dynamic_kind "$command_path" "$prev")"
    if [[ -n "$kind" ]]; then
        COMPREPLY=()
        while IFS= read -r value; do
            COMPREPLY+=("$value")
        done < <(__hpc_compose_dynamic_values "$kind" "$cur")
        if ((${#COMPREPLY[@]} > 0)); then
            return 0
        fi
    fi
    _hpc-compose_static "$@"
}
"#;

const ZSH_DYNAMIC_COMPLETIONS: &str = r#"

__hpc_compose_dynamic_command() {
    local -a commands
    local word skip_next
    for word in "${words[@]:1:$((CURRENT - 2))}"; do
        if [[ -n "$skip_next" ]]; then
            skip_next=
            continue
        fi
        case "$word" in
            --) break ;;
            -f|--file|--profile|--settings-file|--color|--format|--output|--into|--timeout|--log-file|--queue-warn-after|--env)
                skip_next=1
                continue
                ;;
        esac
        [[ "$word" == -* ]] && continue
        commands+=("$word")
    done
    print -r -- "${commands[*]}"
}

__hpc_compose_dynamic_kind() {
    local command_path="$1"
    local flag="$2"
    case "$flag" in
        --partition) print -r -- partition ;;
        --profile) print -r -- profile ;;
        --resources) print -r -- resources ;;
        --service) print -r -- service ;;
        --job-id) print -r -- job-id ;;
        --bundle)
            case "$command_path" in
                artifacts|artifacts\ *) print -r -- bundle ;;
            esac
            ;;
    esac
}

__hpc_compose_zsh_arg() {
    local flag="$1"
    local i=1
    while ((i < CURRENT)); do
        case "${words[i]}" in
            "$flag")
                if ((i + 1 < CURRENT)); then
                    print -r -- "${words[$((i + 1))]}"
                    return
                fi
                ;;
            "$flag"=*)
                print -r -- "${words[i]#*=}"
                return
                ;;
            -f*)
                if [[ "$flag" == "-f" && "${words[i]}" != "-f" ]]; then
                    print -r -- "${words[i]#-f}"
                    return
                fi
                ;;
        esac
        ((i++))
    done
}

__hpc_compose_zsh_values() {
    local kind="$1"
    local file profile settings job_id
    local -a globals args
    file="$(__hpc_compose_zsh_arg --file)"
    if [[ -z "$file" ]]; then
        file="$(__hpc_compose_zsh_arg -f)"
    fi
    profile="$(__hpc_compose_zsh_arg --profile)"
    settings="$(__hpc_compose_zsh_arg --settings-file)"
    job_id="$(__hpc_compose_zsh_arg --job-id)"
    [[ -n "$profile" ]] && globals+=(--profile "$profile")
    [[ -n "$settings" ]] && globals+=(--settings-file "$settings")
    args=(__complete-values --kind "$kind" --prefix "$PREFIX")
    [[ -n "$file" ]] && args+=(--file "$file")
    [[ -n "$job_id" ]] && args+=(--job-id "$job_id")
    command hpc-compose "${globals[@]}" "${args[@]}" 2>/dev/null
}

_hpc-compose() {
    local prev command_path kind
    prev="${words[$((CURRENT - 1))]}"
    command_path="$(__hpc_compose_dynamic_command)"
    kind="$(__hpc_compose_dynamic_kind "$command_path" "$prev")"
    if [[ -n "$kind" ]]; then
        local -a values
        values=("${(@f)$(__hpc_compose_zsh_values "$kind")}")
        # Empty output splits into one empty word; drop it so no candidates
        # falls back to the static completions below.
        values=(${(@)values:#})
        if ((${#values} > 0)); then
            compadd -- "${values[@]}"
            return
        fi
    fi
    _hpc-compose_static "$@"
}
"#;

/// Fish helpers behind the generated [`fish_value_completions`] lines.
const FISH_DYNAMIC_FUNCTIONS: &str = r#"

function __hpc_compose_dynamic_arg
    set -l flag $argv[1]
    set -l words (commandline -opc)
    set -l count_words (count $words)
    for i in (seq 1 $count_words)
        switch $words[$i]
            case $flag
                set -l next (math $i + 1)
                if test $next -le $count_words
                    printf '%s\n' $words[$next]
                    return
                end
            case "$flag=*"
                string replace -r "^$flag=" "" -- $words[$i]
                return
            case "-f*"
                if test "$flag" = "-f"; and test "$words[$i]" != "-f"
                    string replace -r "^-f" "" -- $words[$i]
                    return
                end
        end
    end
end

function __hpc_compose_dynamic_contains_command --argument-names wanted
    set -l words (commandline -opc)
    string match -q -- "* $wanted *" " $words "
end

function __hpc_compose_complete_values
    set -l kind $argv[1]
    set -l token (commandline -ct)
    set -l file (__hpc_compose_dynamic_arg --file)
    if test -z "$file"
        set file (__hpc_compose_dynamic_arg -f)
    end
    set -l profile (__hpc_compose_dynamic_arg --profile)
    set -l settings (__hpc_compose_dynamic_arg --settings-file)
    set -l job_id (__hpc_compose_dynamic_arg --job-id)
    set -l globals
    set -l args __complete-values --kind $kind --prefix "$token"
    if test -n "$profile"
        set globals $globals --profile "$profile"
    end
    if test -n "$settings"
        set globals $globals --settings-file "$settings"
    end
    if test -n "$file"
        set args $args --file "$file"
    end
    if test -n "$job_id"
        set args $args --job-id "$job_id"
    end
    command hpc-compose $globals $args 2>/dev/null
end
"#;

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
        assert!(!bash.contains(" __complete-values completions"));

        let mut zsh = Vec::new();
        completions_to_writer(Shell::Zsh, &mut zsh).expect("zsh completions");
        let zsh = String::from_utf8_lossy(&zsh);
        assert!(zsh.contains("#compdef hpc-compose"));
        assert!(zsh.contains("_hpc-compose_static"));
        assert!(zsh.contains("__complete-values --kind"));
        assert!(!zsh.contains("'__complete-values:'"));
        assert!(zsh.contains("--profile) print -r -- profile ;;"));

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

    /// Fish offers `--service` and `--job-id` (with live values) only on the
    /// commands whose Clap definition takes them, never on `validate`, `plan`,
    /// or `completions`.
    #[test]
    fn fish_service_and_job_id_completions_are_scoped_to_accepting_commands() {
        let (fish, accepting) = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                let mut fish = Vec::new();
                completions_to_writer(Shell::Fish, &mut fish).expect("fish completions");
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
                (String::from_utf8(fish).expect("utf8"), accepting)
            })
            .expect("spawn completion thread")
            .join()
            .expect("completion thread panicked");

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
                    lines.iter().any(|line| line.contains(&format!(
                        "-n \"__hpc_compose_dynamic_contains_command {command}\""
                    ))),
                    "--{flag} live values missing for {command}"
                );
            }
        }
        // Nested subcommands carry every path component in the condition.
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
