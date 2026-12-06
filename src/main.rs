use hpc_compose::cli::{init_early_presentation, parse_cli_from};
use hpc_compose::commands::{run_cli, run_completion_values_from_raw_args};
use hpc_compose::report_cli_error;

fn main() {
    let raw_args = std::env::args_os().collect::<Vec<_>>();
    init_early_presentation(&raw_args);
    match run_completion_values_from_raw_args(&raw_args) {
        Ok(true) => return,
        Ok(false) => {}
        Err(err) => {
            let code = hpc_compose::exit::exit_code_for(&err);
            report_cli_error(err, code);
            std::process::exit(code);
        }
    }
    let cli = parse_cli_from(&raw_args);
    if let Err(err) = run_cli(cli, &raw_args) {
        // main.rs is the only exit site: derive the process code from the typed
        // error layer's stable catalog (see `hpc_compose::exit`). This maps a
        // command's failure onto 1 (generic), 2 (usage/spec), 3 (environment),
        // 4 (lint), 130 (Ctrl-C), or a child process's own status.
        let code = hpc_compose::exit::exit_code_for(&err);
        // Renders the failure exactly once: silent for a child's pass-through
        // status, one line for Ctrl-C or details the command already printed,
        // an NDJSON object under `--format json`, a Miette diagnostic for spec
        // errors, and `error:`/`caused by:` lines otherwise.
        report_cli_error(err, code);
        std::process::exit(code);
    }
}
