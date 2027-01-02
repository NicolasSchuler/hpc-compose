//! Shared CLI help text, workflow group tables, exit-code descriptions, and
//! curated command examples.

use std::fmt::Write as _;

use clap::builder::StyledStr;
use clap::builder::styling::Styles;

/// Environment variable providing default compose spec file(s) (`-f/--file`).
pub(crate) const ENV_COMPOSE_FILE: &str = "HPC_COMPOSE_FILE";
/// Environment variable selecting the default settings profile (`--profile`).
pub(crate) const ENV_COMPOSE_PROFILE: &str = "HPC_COMPOSE_PROFILE";
/// Environment variable selecting an explicit settings file (`--settings-file`).
pub(crate) const ENV_COMPOSE_SETTINGS_FILE: &str = "HPC_COMPOSE_SETTINGS_FILE";
/// Environment variable enabling offline mode (`--offline`).
pub(crate) const ENV_COMPOSE_OFFLINE: &str = "HPC_COMPOSE_OFFLINE";

/// Shared exit-code documentation row used by both `hpc-compose --help` and
/// the generated section-1 manpage `EXIT STATUS` table.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExitCodeDoc {
    pub(crate) code: &'static str,
    pub(crate) short: &'static str,
    pub(crate) manpage: &'static str,
}

pub(super) const FILE_ARG_HELP: &str = "Compose spec file(s); repeat -f for overlays (default: active context, then ./compose.yaml or ./compose.yml)";

pub(super) const FILE_ARG_LONG_HELP: &str = "Compose specification file(s) to read; repeat -f/--file to merge overlays left-to-right (Docker Compose semantics, including !reset and !override tags). The first file anchors relative paths, .env, and .hpc-compose/. When omitted, hpc-compose uses the active context compose_files/compose_file, then ./compose.yaml, then ./compose.yml. Accepted before or after the subcommand; HPC_COMPOSE_FILE sets a default (splitting multiple files on ':' / ';') that an explicit -f/--file overrides.";

/// Workflow groups shown under `hpc-compose --help`, in display order. This is
/// the single source of truth for that listing: [`top_level_help`] renders the
/// help block from it, and `tests` cross-checks it against the real clap
/// subcommand set, so the list can never silently drift from the actual command
/// surface again (it previously dropped `pull`, `checkpoints`, `experiment`, and
/// `reach`). Every non-hidden top-level command must appear in exactly one group.
pub(super) const WORKFLOW_GROUPS: &[(&str, &str, &[&str])] = &[
    (
        "Everyday",
        "plan, submit, monitor, and stop jobs",
        &["plan", "up", "status", "logs", "watch", "debug", "cancel"],
    ),
    (
        "Check setup",
        "validate specs, lint, and verify cluster tooling",
        &[
            "doctor",
            "preflight",
            "validate",
            "lint",
            "context",
            "config",
        ],
    ),
    (
        "Results",
        "inspect services, metrics, comparisons, and outputs",
        &[
            "ps",
            "stats",
            "events",
            "diff",
            "jobs",
            "artifacts",
            "pull",
            "reach",
        ],
    ),
    (
        "Interactive",
        "one-off jobs, allocations, shells, notebooks, and local tests",
        &["alloc", "run", "shell", "notebook", "dev", "test"],
    ),
    (
        "Plumbing",
        "low-level rendering, caches, workspaces, remotes, and cleanup",
        &[
            "inspect",
            "render",
            "explain",
            "prepare",
            "schema",
            "completions",
            "cache",
            "workspace",
            "remote",
            "clean",
            "restart",
            "prompt",
            "down",
        ],
    ),
];

/// First commands to try, shown in both `-h` and `--help`.
const START_HERE: &[(&str, &str)] = &[
    (
        "hpc-compose plan",
        "Validate and preview without touching Slurm",
    ),
    (
        "hpc-compose up --dry-run",
        "Preview the allocation and batch script",
    ),
    (
        "hpc-compose up",
        "Submit, watch, and stream logs in one command",
    ),
    (
        "hpc-compose debug --preflight",
        "Diagnose the latest tracked run",
    ),
];

const START_HERE_NOTE: &str = "\
Commands read ./compose.yaml (or ./compose.yml) unless -f FILE or
HPC_COMPOSE_FILE points elsewhere. `up` submits one Slurm job and may consume
allocation quota; preview it with --dry-run first.";

/// Process exit codes shared between `--help` and the generated manpage
/// `EXIT STATUS` section so the two surfaces cannot drift.
pub(crate) const EXIT_CODE_DOCS: &[ExitCodeDoc] = &[
    ExitCodeDoc {
        code: "0",
        short: "success",
        manpage: "The command completed successfully.",
    },
    ExitCodeDoc {
        code: "1",
        short: "generic failure",
        manpage: "A generic failure with no more specific category: an unexpected error, local I/O, or an external tool reporting an error.",
    },
    ExitCodeDoc {
        code: "2",
        short: "usage error or invalid spec",
        manpage: "A usage error (an invalid flag or argument combination) or an invalid spec. clap also exits 2 for parse-level usage errors such as an unknown flag or a missing argument.",
    },
    ExitCodeDoc {
        code: "3",
        short: "preflight or environment failure",
        manpage: "A preflight or environment-readiness failure, including an unreachable cluster. Emitted when preflight or doctor finds blockers, and by the reachability checks in up --remote and the remote follow-up commands.",
    },
    ExitCodeDoc {
        code: "4",
        short: "lint findings failed the gate",
        manpage: "Lint findings are present and failed the configured gate. Pass lint --allow-warnings to treat warning-level findings as advisory.",
    },
    ExitCodeDoc {
        code: "130",
        short: "interrupted by Ctrl-C (SIGINT)",
        manpage: "Interrupted by Ctrl-C (SIGINT). Long-running phases release their locks and staging files before exiting; a second Ctrl-C terminates immediately.",
    },
];

const SHORT_HELP_FOOTER: &str =
    "Run `hpc-compose --help` for every command grouped by workflow, plus exit codes.";

const TOP_LEVEL_HELP_FOOTER: &str = "Use `hpc-compose help <command>` for command details.";

fn push_heading(out: &mut StyledStr, styles: &Styles, text: &str) {
    let header = styles.get_header();
    let _ = write!(out, "{}{text}{}", header.render(), header.render_reset());
}

/// Writes `  <literal><pad>  <description>` rows aligned on one column.
fn push_rows(out: &mut StyledStr, styles: &Styles, rows: &[(&str, &str)], width: usize) {
    let literal = styles.get_literal();
    for (term, description) in rows {
        let pad = width.saturating_sub(term.len());
        let _ = write!(
            out,
            "\n  {}{term}{}{:pad$}  {description}",
            literal.render(),
            literal.render_reset(),
            ""
        );
    }
}

fn push_start_here(out: &mut StyledStr, styles: &Styles) {
    push_heading(out, styles, "Start here:");
    let width = START_HERE
        .iter()
        .map(|(term, _)| term.len())
        .max()
        .unwrap_or(0);
    push_rows(out, styles, START_HERE, width);
    let _ = write!(out, "\n\n{START_HERE_NOTE}");
}

/// Root `-h` epilogue: just the `Start here:` guide and a pointer to `--help`.
pub(super) fn top_level_short_help(styles: &Styles) -> StyledStr {
    let mut out = StyledStr::new();
    push_start_here(&mut out, styles);
    let _ = write!(out, "\n\n{SHORT_HELP_FOOTER}");
    out
}

/// Root `--help` epilogue: the `Start here:` guide, every command listed under
/// its [`WORKFLOW_GROUPS`] entry with the one-line `about` clap already knows,
/// and an exit-code summary. Generated from the live command tree so it cannot
/// drift from the real command set (guarded by
/// `tests::workflow_groups_match_every_command_exactly_once`).
pub(super) fn top_level_long_help(cmd: &clap::Command, styles: &Styles) -> StyledStr {
    let mut out = StyledStr::new();
    push_start_here(&mut out, styles);

    let width = WORKFLOW_GROUPS
        .iter()
        .flat_map(|(_, _, names)| names.iter())
        .map(|name| name.len())
        .max()
        .unwrap_or(0);
    for (label, description, names) in WORKFLOW_GROUPS {
        out.push_str("\n\n");
        push_heading(&mut out, styles, &format!("{label}: {description}"));
        let rows: Vec<(&str, String)> = names
            .iter()
            .map(|name| {
                let about = cmd
                    .find_subcommand(name)
                    .and_then(clap::Command::get_about)
                    .map(ToString::to_string)
                    .unwrap_or_default();
                (*name, about)
            })
            .collect();
        let rows: Vec<(&str, &str)> = rows
            .iter()
            .map(|(name, about)| (*name, about.as_str()))
            .collect();
        push_rows(&mut out, styles, &rows, width);
    }

    out.push_str("\n\n");
    push_heading(&mut out, styles, "Exit codes:");
    let exit_rows: Vec<(&str, &str)> = EXIT_CODE_DOCS
        .iter()
        .map(|doc| (doc.code, doc.short))
        .collect();
    let code_width = exit_rows
        .iter()
        .map(|(code, _)| code.len())
        .max()
        .unwrap_or(0);
    push_rows(&mut out, styles, &exit_rows, code_width);
    let _ = write!(out, "\n\n{TOP_LEVEL_HELP_FOOTER}");
    out
}

/// Root help layout: the `Start here:` guide (or the grouped command listing
/// with `--help`) comes before the global options, under a styled heading.
pub(super) fn root_help_template(styles: &Styles) -> StyledStr {
    let mut template = StyledStr::new();
    template.push_str("{about-with-newline}\n{usage-heading} {usage}{after-help}\n\n");
    push_heading(&mut template, styles, "Global options:");
    template.push_str("\n{options}");
    template
}

pub(super) const VALIDATE_HELP: &str = "\
Examples:
  hpc-compose validate -f compose.yaml
  hpc-compose validate -f compose.yaml --strict-env
  hpc-compose validate -f compose.yaml --format json";

pub(super) const LINT_HELP: &str = "\
Examples:
  hpc-compose lint -f compose.yaml
  hpc-compose lint -f compose.yaml --allow-warnings
  hpc-compose lint -f compose.yaml --fix
  hpc-compose lint -f compose.yaml --fix --dry-run
  hpc-compose lint -f compose.yaml --format json";

pub(super) const RENDER_HELP: &str = "\
Examples:
  hpc-compose render -f compose.yaml
  hpc-compose render -f compose.yaml --annotate
  hpc-compose render -f compose.yaml --output job.sbatch
  hpc-compose render -f compose.yaml --format json";

pub(super) const EXPLAIN_HELP: &str = "\
Examples:
  hpc-compose explain -f compose.yaml
  hpc-compose explain -f compose.yaml --field slurm.time
  hpc-compose explain -f compose.yaml --field services.app.readiness
  hpc-compose explain -f compose.yaml --line 42
  hpc-compose explain -f compose.yaml --format json

Line numbers refer to the preview script exactly as printed by `render` and
`plan --show-script` (JOB_ROOT keeps the portable ${SLURM_SUBMIT_DIR:-$PWD}
form), not to a submitted .sbatch, which can bake absolute runtime paths.";

pub(super) const PREPARE_HELP: &str = "\
Examples:
  hpc-compose prepare -f compose.yaml
  hpc-compose prepare -f compose.yaml --force-rebuild
  hpc-compose prepare -f compose.yaml --format json";

pub(super) const PREFLIGHT_HELP: &str = "\
Examples:
  hpc-compose preflight -f compose.yaml
  hpc-compose preflight -f compose.yaml --strict
  hpc-compose preflight -f compose.yaml --fs-probes
  hpc-compose preflight -f compose.yaml --format json";

pub(super) const INSPECT_HELP: &str = "\
Examples:
  hpc-compose inspect -f compose.yaml
  hpc-compose inspect --verbose -f compose.yaml
  hpc-compose inspect -f compose.yaml --format json";

pub(super) const CONFIG_HELP: &str = "\
Examples:
  hpc-compose config -f compose.yaml
  hpc-compose config -f compose.yaml --format json
  hpc-compose config -f compose.yaml --variables

Use config for effective YAML, config --variables for interpolation sources,
and context for settings/profile selection and resolved paths.";

pub(super) const SCHEMA_HELP: &str = "\
Examples:
  hpc-compose schema
  hpc-compose schema --modeline
  hpc-compose schema > hpc-compose.schema.json";

pub(super) const PLAN_HELP: &str = "\
Examples:
  hpc-compose plan -f compose.yaml
  hpc-compose plan --verbose -f compose.yaml
  hpc-compose plan --explain -f compose.yaml
  hpc-compose plan --show-script -f compose.yaml
  hpc-compose plan --show-script --annotate -f compose.yaml
  hpc-compose plan -f compose.yaml --format json

plan --explain adds operational hints. The separate explain command maps
generated script lines to YAML fields; inspect --verbose shows normalized
service details and mounts. These authoring views do not check runtime tools.";

pub(super) const UP_HELP: &str = "\
Examples:
  hpc-compose up -f compose.yaml
  hpc-compose up --detach -f compose.yaml
  hpc-compose up --detach --format json -f compose.yaml
  hpc-compose up --detach --format json --print-endpoints -f compose.yaml
  hpc-compose up --dry-run -f compose.yaml
  hpc-compose up --watch-queue --queue-warn-after 15m -f compose.yaml
  hpc-compose up --watch-mode line -f compose.yaml
  hpc-compose up --hold-on-exit always -f compose.yaml
  hpc-compose up --remote -f compose.yaml

Flag constraints:
  --format requires --detach or --dry-run.
  --watch-queue cannot be combined with --detach, --dry-run, or --local.
  --queue-warn-after requires --watch-queue.
  With --remote, rsync deletions on the login node are previewed and require
  confirmation (or --yes in non-interactive shells).";

pub(super) const TEST_HELP: &str = "\
Examples:
  hpc-compose test --local -f compose.yaml
  hpc-compose test --submit --time 00:01:00 -f compose.yaml
  hpc-compose test --submit --dev-cluster -f compose.yaml
  hpc-compose test --preemption --preemption-grace 10s -f compose.yaml
  hpc-compose test --submit --timeout 180s --format json -f compose.yaml

Smoke tests are finite: every service must start, pass configured readiness, and complete successfully.
--dev-cluster delegates test --submit to the checked-in local Slurm dev cluster from a source checkout.
Preemption tests submit to Slurm, send the configured slurm.signal, requeue the job, and require a resumed attempt with passing service assertions.";

pub(super) const DEV_HELP: &str = "\
Examples:
  hpc-compose dev -f compose.yaml
  hpc-compose dev -f compose.yaml --watch-paths ./src
  hpc-compose dev -f compose.yaml --debounce-ms 500 --keep-running

Local dev mode watches bind-mounted source directories and asks the local supervisor to restart affected services.";

pub(super) const ALLOC_HELP: &str = "\
Examples:
  hpc-compose alloc -f compose.yaml
  hpc-compose alloc -f compose.yaml -- bash -lc 'hpc-compose run app -- python -m pytest'
  hpc-compose alloc -f compose.yaml --skip-prepare";

pub(super) const STATUS_HELP: &str = "\
Examples:
  hpc-compose status -f compose.yaml
  hpc-compose status -f compose.yaml --array
  hpc-compose status -f compose.yaml --verify
  hpc-compose status -f compose.yaml --verify --format json
  hpc-compose status --remote -f compose.yaml

Add -v for file paths, the script hash, and where each log lives.

Use --verify to report contradictions between scheduler state, tracked runtime
files, logs, checkpoints, and artifacts. It is read-only and suggests explicit
next commands instead of repairing state automatically.";

pub(super) const STATS_HELP: &str = "\
Examples:
  hpc-compose stats -f compose.yaml
  hpc-compose stats -f compose.yaml --format json
  hpc-compose stats -f compose.yaml --receipt --format markdown
  hpc-compose stats -f compose.yaml --accounting --format csv
  hpc-compose stats -f compose.yaml --format csv

A finished job shows its summary and requested vs used resources. Add -v for
the host, the collectors, the last samples, and the Slurm steps.";

pub(super) const DIFF_HELP: &str = "\
Examples:
  hpc-compose diff 12345 12346 -f compose.yaml
  hpc-compose diff 12345 12346 --format json
  hpc-compose diff 12345 12346 --format markdown
  hpc-compose diff --jobs 12345,12346,12347 --format csv
  hpc-compose diff --against-spec --job-id 12345 -f compose.yaml
  hpc-compose diff --against-spec --fail-on-change && hpc-compose up";

pub(super) const ARTIFACTS_HELP: &str = "\
Examples:
  hpc-compose artifacts -f compose.yaml
  hpc-compose artifacts -f compose.yaml --bundle checkpoints --tarball
  hpc-compose artifacts -f compose.yaml --format json";

pub(super) const LOGS_HELP: &str = "\
Examples:
  hpc-compose logs -f compose.yaml
  hpc-compose logs -f compose.yaml --service app --follow
  hpc-compose logs app --follow
  hpc-compose logs --remote -f compose.yaml app
  hpc-compose logs -f compose.yaml --grep 'error|oom' --since 30m
  hpc-compose logs -f compose.yaml --job-id 12345 -n 200
  hpc-compose logs -f compose.yaml --tmux
  hpc-compose logs -f compose.yaml --tmux --service app --session demo --no-attach

Without --follow, multi-service logs are grouped cleanly per service. With --tmux, panes tail tracked service logs without managing service processes.";

pub(super) const PS_HELP: &str = "\
Examples:
  hpc-compose ps -f compose.yaml
  hpc-compose ps -f compose.yaml --job-id 12345
  hpc-compose ps -f compose.yaml --format json";

pub(super) const WATCH_HELP: &str = "\
Examples:
  hpc-compose watch -f compose.yaml
  hpc-compose watch -f compose.yaml --service app
  hpc-compose watch -f compose.yaml --job-id 12345 --lines 200
  hpc-compose watch -f compose.yaml --watch-mode line
  hpc-compose watch -f compose.yaml --hold-on-exit always
  hpc-compose watch -f compose.yaml --readonly --glyphs ascii
  hpc-compose watch --archive-root ./bundle --job-id 12345
  hpc-compose watch --archive-root ./bundle --job-id 12345 --replay
  hpc-compose watch --archive-root ./bundle --job-id 12345 --export-cast demo.cast
  hpc-compose watch --remote -f compose.yaml
  hpc-compose watch --remote -f compose.yaml --watch-mode tui

With --remote, watch defaults to line mode over SSH; pass --watch-mode tui on
an interactive terminal to open the alternate-screen TUI over an SSH PTY
(preserving laptop-local command hints and glyph/color preferences).";

pub(super) const DEBUG_HELP: &str = "\
Examples:
  hpc-compose debug -f compose.yaml
  hpc-compose debug -f compose.yaml --preflight
  hpc-compose debug -f compose.yaml --service app --lines 200
  hpc-compose debug -f compose.yaml --format json
  hpc-compose debug --remote -f compose.yaml

A job that succeeded gets one line and a next command. Add -v, --service, or
--lines to see its services and logs anyway.";

pub(super) const CANCEL_HELP: &str = "\
Examples:
  hpc-compose cancel -f compose.yaml
  hpc-compose cancel -f compose.yaml --job-id 12345
  hpc-compose cancel -f compose.yaml --yes
  hpc-compose cancel --remote -f compose.yaml

cancel only stops the job: tracked metadata, logs, and runtime state are kept,
so `hpc-compose logs`, `status`, `debug`, and `artifacts` still work afterwards.
Run `hpc-compose down` to export artifacts and remove tracked state.
A prompt appears when targeting the latest tracked job or a --job-id with no
tracked metadata; pass --yes in scripts or other non-interactive shells.
With --remote, the confirmation happens locally before the cancel is forwarded.";

pub(super) const RESTART_HELP: &str = "\
Examples:
  hpc-compose restart -f compose.yaml worker
  hpc-compose restart -f compose.yaml api worker --wait --timeout 60s
  hpc-compose restart -f compose.yaml --all --job-id 12345 --wait
  hpc-compose restart --remote -f compose.yaml worker --wait

Publishes a file-based restart request under <job>/control/restart/ so the
in-allocation supervisor stops and relaunches the requested service(s) without
ending the Slurm allocation or running any login-node daemon.";

pub(super) const DOWN_HELP: &str = "\
Examples:
  hpc-compose down -f compose.yaml
  hpc-compose down --job-id 12345
  hpc-compose down --job-id 12345 --no-export
  hpc-compose down --job-id 12345 --purge-cache --yes
  hpc-compose down --remote -f compose.yaml

down is destructive: it stops the job if still active, auto-exports collected
artifacts to slurm.artifacts.export_dir (unless --no-export), and then deletes
the tracked metadata, logs, and runtime state for that job. Use
`hpc-compose cancel` to stop a job while keeping its logs and tracking.";

pub(super) const RUN_HELP: &str = "\
Examples:
  hpc-compose run -f compose.yaml app -- python -m pytest
  hpc-compose run -f compose.yaml app -- bash
  hpc-compose run --image docker://python:3.12 -- python -V
  hpc-compose run --image docker://python:3.12 --dataset /scratch/data --output ./results -- python infer.py

In service mode the -- separator is required: everything after it is the
command, and hpc-compose flags go before SERVICE.";

pub(super) const SHELL_HELP: &str = "\
Examples:
  hpc-compose shell --image docker://ubuntu:24.04
  hpc-compose shell --image docker://nvidia/cuda:12.4.1-base-ubuntu22.04 --gpus 1
  hpc-compose shell --image docker://python:3.12 --resources cpu-small
  hpc-compose shell -f compose.yaml --service app
  hpc-compose shell --remote -f compose.yaml --service app -- bash -lc 'nvidia-smi'";

pub(super) const NOTEBOOK_HELP: &str = "\
Examples:
  hpc-compose notebook --kind jupyter --gpus 1 --volume ./project:/workspace
  hpc-compose notebook --kind jupyter --local --volume ./src:/workspace
  hpc-compose notebook --kind marimo --backend host --gpus 1
  hpc-compose notebook --kind rstudio --cpus-per-task 4 --mem 16G
  hpc-compose notebook --kind vscode --image ghcr.io/example/code:1 --gpus 1
  hpc-compose notebook --dry-run --script-out notebook.sbatch
  hpc-compose notebook --follow --kind jupyter
  hpc-compose notebook --kind jupyter --format json
Set login_host in settings so the tunnel hint names your real SSH login host.
Stop the server with the management command printed after launch.";

pub(super) const REACH_HELP: &str = "\
Examples:
  hpc-compose reach api -f compose.yaml
  hpc-compose reach api -f compose.yaml --ssh-config
  hpc-compose reach api -f compose.yaml --format json
  hpc-compose reach jupyter --port 8888 --open
  hpc-compose reach api --local-port 18080
On an OTP/2FA login node, the printed ssh command reuses one authenticated
connection (ControlMaster), so you enter the OTP only once.";

pub(super) const PULL_HELP: &str = "\
Examples:
  hpc-compose pull -f compose.yaml --into ./results
  hpc-compose pull --job-id 4815162 --into ./results
  hpc-compose pull -f compose.yaml --format json
hpc-compose only prints the rsync command (it copies nothing). The ssh transport
uses ControlMaster, so an OTP/2FA login node prompts only once.";

pub(super) const CACHE_HELP: &str = "\
Examples:
  hpc-compose cache list
  hpc-compose cache inspect -f compose.yaml
  hpc-compose cache prune --age 7 --yes";

pub(super) const CACHE_LIST_HELP: &str = "\
Examples:
  hpc-compose cache list
  hpc-compose cache list --cache-dir '<shared-cache-dir>'
  hpc-compose cache list --format json";

pub(super) const CACHE_INSPECT_HELP: &str = "\
Examples:
  hpc-compose cache inspect -f compose.yaml
  hpc-compose cache inspect -f compose.yaml --service app
  hpc-compose cache inspect -f compose.yaml --format json";

pub(super) const CACHE_PRUNE_HELP: &str = "\
Examples:
  hpc-compose cache prune --age 14 --dry-run
  hpc-compose --profile dev cache prune --age 14 --yes
  hpc-compose cache prune --all-unused -f compose.yaml --yes
  hpc-compose cache prune --age 7 --cache-dir '<shared-cache-dir>' --yes
  hpc-compose cache prune --age 7 --yes --format json";

pub(super) const CACHE_SIGN_HELP: &str = "\
Examples:
  hpc-compose cache sign /shared/images/pytorch-2.4.sqsh
  hpc-compose cache sign /shared/images/pytorch-2.4.sqsh --sign-key ~/.ssh/id_ed25519
  hpc-compose cache sign /shared/images/pytorch-2.4.sqsh --format json";

pub(super) const WORKSPACE_HELP: &str = "\
Examples:
  hpc-compose workspace status
  hpc-compose workspace allocate
  hpc-compose workspace extend --days 30
  hpc-compose workspace release --yes
Configure the workspace name in settings, e.g.:
  [profiles.dev.workspace]
  name = \"hpc-compose-cache\"
  duration_days = 30";

pub(super) const WORKSPACE_STATUS_HELP: &str = "\
Examples:
  hpc-compose workspace status
  hpc-compose workspace status --format json
  hpc-compose --profile dev workspace status";

pub(super) const WORKSPACE_ALLOCATE_HELP: &str = "\
Examples:
  hpc-compose workspace allocate
  hpc-compose workspace allocate --duration-days 60
  hpc-compose workspace allocate --format json
Idempotent: an existing workspace is reported as already allocated.";

pub(super) const WORKSPACE_EXTEND_HELP: &str = "\
Examples:
  hpc-compose workspace extend
  hpc-compose workspace extend --days 30
  hpc-compose workspace extend --format json";

pub(super) const WORKSPACE_RELEASE_HELP: &str = "\
Examples:
  hpc-compose workspace release
  hpc-compose workspace release --yes
Refuses to release while tracked jobs keep cache or runtime state under the
workspace; run `hpc-compose down --job-id <id>` or `hpc-compose clean` first.";

pub(super) const JOBS_HELP: &str = "\
Examples:
  hpc-compose jobs
  hpc-compose jobs list --disk-usage
  hpc-compose jobs list --lineage
  hpc-compose jobs list --format json
  hpc-compose jobs list --with-status --format json
  hpc-compose jobs list --all-profiles --with-status --mux-only --format json";

pub(super) const EVENTS_HELP: &str = "\
Examples:
  hpc-compose events
  hpc-compose events --job-id 123456 --since 4 --format json
  hpc-compose events --service server --limit 20
  hpc-compose events --archive-root ./bundle --format json";

pub(super) const PROMPT_HELP: &str = "\
Examples:
  hpc-compose prompt
  hpc-compose prompt --format starship
  hpc-compose prompt --format tmux
  hpc-compose prompt --show-completed --format json

Starship (~/.config/starship.toml):
  [custom.hpc_compose]
  command = \"hpc-compose prompt --format starship\"
  when = \"true\"
  format = \"[$output]($style) \"";

pub(super) const REMOTE_HELP: &str = "\
Examples:
  hpc-compose remote status
  hpc-compose remote status --all-profiles --format json
  hpc-compose remote login --remote=user@login.cluster.example
  hpc-compose remote logout";

pub(super) const JOBS_EXPORT_HELP: &str = "\
Examples:
  hpc-compose jobs export --out ./artifact-bundle
  hpc-compose jobs export --job-id 123456 --out ./run-123456 --tarball
  hpc-compose jobs export --jobs 123456,123457 --out ./comparison-bundle --include-logs
  hpc-compose jobs export --verify ./artifact-bundle";

pub(super) const JOBS_TRENDS_HELP: &str = "\
Examples:
  hpc-compose jobs trends
  hpc-compose jobs trends --since 30d --totals
  hpc-compose jobs trends --since 2026-12-01 --totals --format markdown
  hpc-compose jobs trends --limit 20 --metric tokens_per_sec --metric val_loss
  hpc-compose jobs trends --archive-root ./bundle --format csv
  hpc-compose jobs trends --format json";

pub(super) const CLEAN_HELP: &str = "\
Examples:
  hpc-compose clean --age 7 --yes
  hpc-compose clean --all --dry-run
  hpc-compose clean --age 7 --deep --dry-run --disk-usage
  hpc-compose clean --age 7 --deep --yes
  hpc-compose clean --all --yes --format json";

pub(super) const CONTEXT_HELP: &str = "\
Examples:
  hpc-compose context
  hpc-compose context --format json
  hpc-compose --profile dev context";

pub(super) const DOCTOR_HELP: &str = "\
Examples:
  hpc-compose doctor
  hpc-compose doctor cluster-report
  hpc-compose doctor readiness -f compose.yaml --service api
  hpc-compose doctor readiness -f compose.yaml --service api --run
  hpc-compose doctor mpi-smoke -f compose.yaml --service trainer
  hpc-compose doctor fabric-smoke -f compose.yaml --service trainer --checks auto

Tool overrides such as --sbatch-bin are accepted before or after the subcommand.";

pub(super) const COMPLETIONS_HELP: &str = "\
Notes:
  Bash, Zsh, and Fish completions include live values for local project state, such as compose services, settings profiles, resource profiles, cluster partitions, tracked job ids, and artifact bundles. PowerShell and Elvish use static command/flag completions.

Examples:
  hpc-compose completions bash
  hpc-compose completions zsh > ~/.zfunc/_hpc-compose
  hpc-compose completions fish > ~/.config/fish/completions/hpc-compose.fish";

const TOP_LEVEL_EXAMPLES: &[&str] = &[
    "hpc-compose plan",
    "hpc-compose up --dry-run",
    "hpc-compose up -f compose.yaml",
    "hpc-compose debug -f compose.yaml --preflight",
    "hpc-compose validate -f compose.yaml",
    "hpc-compose inspect --verbose -f compose.yaml",
    "hpc-compose config -f compose.yaml",
    "hpc-compose preflight -f compose.yaml",
];

/// Curated man-page examples for command paths whose clap after-help has no
/// `Examples:` block. Every other page reuses the examples shown by `--help`.
#[must_use]
pub fn examples_for_path(path: &[&str]) -> &'static [&'static str] {
    match path {
        [] => TOP_LEVEL_EXAMPLES,
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{EXIT_CODE_DOCS, WORKFLOW_GROUPS};

    /// Real, non-hidden top-level command names from the actual clap tree.
    /// Excludes clap's auto-generated `help` subcommand, which is not a workflow
    /// command and is intentionally absent from the groups.
    fn real_top_level_commands() -> BTreeSet<String> {
        crate::cli::build_cli_command()
            .get_subcommands()
            .filter(|cmd| !cmd.is_hide_set())
            .map(|cmd| cmd.get_name().to_string())
            .filter(|name| name != "help")
            .collect()
    }

    /// Flattened group membership, asserting no command is listed twice.
    fn grouped_commands() -> BTreeSet<String> {
        let mut seen = BTreeSet::new();
        for (group, _description, names) in WORKFLOW_GROUPS {
            for &name in *names {
                assert!(
                    seen.insert(name.to_string()),
                    "command '{name}' appears in more than one workflow group (second: {group})"
                );
            }
        }
        seen
    }

    /// Drift guard: every non-hidden command is in exactly one group, and
    /// every grouped name is a real command.
    #[test]
    fn workflow_groups_match_every_command_exactly_once() {
        let real = real_top_level_commands();
        let grouped = grouped_commands();

        let missing: Vec<&String> = real.difference(&grouped).collect();
        assert!(
            missing.is_empty(),
            "commands missing from the --help workflow groups (drift): {missing:?}"
        );

        let stale: Vec<&String> = grouped.difference(&real).collect();
        assert!(
            stale.is_empty(),
            "workflow groups list names that are not real, non-hidden commands: {stale:?}"
        );
    }

    /// Scope budget: each top-level command is a discovery cost, so adding one
    /// is a deliberate UX decision. Prefer a subcommand over growing this cap;
    /// bump the budget intentionally in the same change that adds a command.
    #[test]
    fn top_level_command_count_stays_within_budget() {
        const MAX_TOP_LEVEL_COMMANDS: usize = 40;
        let count = real_top_level_commands().len();
        assert!(
            count <= MAX_TOP_LEVEL_COMMANDS,
            "non-hidden top-level command count {count} exceeds budget \
             {MAX_TOP_LEVEL_COMMANDS}; consolidate via a subcommand or deprecating alias, \
             or bump the budget intentionally"
        );
    }

    /// The long epilogue lists every group with each command's own `about`,
    /// and the short epilogue stays a compact `Start here:` guide.
    #[test]
    fn top_level_help_lists_all_groups() {
        let cmd = crate::cli::build_cli_command();
        let styles = crate::cli::HELP_STYLES;
        let long = super::top_level_long_help(&cmd, &styles).to_string();
        let short = super::top_level_short_help(&styles).to_string();
        for (label, description, _) in WORKFLOW_GROUPS {
            assert!(
                long.contains(&format!("{label}: {description}")),
                "help missing group '{label}'"
            );
        }
        assert!(long.contains("  plan         Validate and preview a static execution plan"));
        assert!(long.contains("  completions  Generate shell completions"));
        assert!(long.contains("Exit codes:\n  0    success"));
        assert!(long.contains("  4    lint findings failed the gate"));
        assert!(long.contains("  130  interrupted by Ctrl-C (SIGINT)"));
        assert!(short.starts_with("Start here:"));
        assert!(!short.contains("Everyday:"));
        assert!(!short.contains("Exit codes:"));
        assert!(
            !long.contains('\u{1b}'),
            "styled help must render plain via Display"
        );
    }

    /// The `--help` exit-code summary lists every first-party code in the
    /// `hpc_compose::exit` catalog, including `130` for Ctrl-C.
    #[test]
    fn exit_code_summary_covers_the_first_party_catalog() {
        use crate::exit::ExitCode;
        let catalog = [
            ExitCode::Success,
            ExitCode::General,
            ExitCode::Usage,
            ExitCode::Environment,
            ExitCode::Lint,
            ExitCode::Interrupted,
        ];
        for code in catalog {
            // Exhaustive on purpose: a new catalog entry must be listed above.
            match code {
                ExitCode::Success
                | ExitCode::General
                | ExitCode::Usage
                | ExitCode::Environment
                | ExitCode::Lint
                | ExitCode::Interrupted => {}
            }
            let code = code.code().to_string();
            assert!(
                EXIT_CODE_DOCS.iter().any(|doc| doc.code == code),
                "--help exit-code summary is missing {code}"
            );
        }
    }

    /// Anti-drift guard: the structured `next_commands` hints printed after a
    /// run/read only ever point at real commands, so a rename can't leave a
    /// dangling "Next:" suggestion (the discoverability analogue of the workflow
    /// group drift guard above).
    #[test]
    fn next_step_hints_reference_only_real_commands() {
        let real = real_top_level_commands();
        let mut hints = crate::output::submit_next_commands(Some("123"), true, "");
        hints.extend(crate::output::inspect_next_commands(Some("123"), true, ""));
        hints.extend(crate::output::validate_next_commands(None, ""));
        hints.extend(crate::output::ready_to_run_next_commands(None, ""));
        for hint in hints {
            // Each hint is "hpc-compose <command> ...".
            let command = hint
                .strip_prefix("hpc-compose ")
                .and_then(|rest| rest.split_whitespace().next())
                .unwrap_or_default();
            assert!(
                real.contains(command),
                "next-step hint references unknown command '{command}' in: {hint}"
            );
        }
    }
}
