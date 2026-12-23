# CLI commands

Use this page to look up commands and flags.
For a walkthrough, start with the [offline preview](offline-preview.md),
[your first cluster job](quickstart.md) or [Submit a job](runbook.md).
[YAML fields](spec-reference.md) explains the settings in `compose.yaml`.

> **Check your version before submitting or stopping a job.** Run
> `hpc-compose --version` and [find the matching manual](installation.md#match-the-manual-to-your-version).

## Command index

Jump to the section that documents each command group:

| Commands | Section |
| --- | --- |
| `context`, `completions` | [Authoring and setup](#authoring-and-setup) |
| `--profile`, `--settings-file`, `context`, `validate --strict-env`, `lint`, `schema` | [Settings-aware commands](#settings-aware-commands) |
| `plan`, `validate`, `lint`, `config`, `schema`, `inspect`, `preflight`, `doctor`, `prepare`, `render`, `explain`, `up`, `test`, `dev`, `alloc`, `run`, `shell`, `notebook` | [Plan and run](#plan-and-run) |
| `lint` finding codes (`HPC001`–`HPC022`, `HPC900`) | [Lint rules](lint-rules.md) |
| `debug`, `status`, `ps`, `watch`, `events`, `prompt`, `logs`, `stats`, `diff`, `artifacts`, `reach`, `pull`, `restart`, `cancel`, `down`, `jobs`, `clean` | [Tracked runtime](#tracked-runtime) |
| `remote status`, `remote login`, `remote logout` | [Remote ControlMaster sessions](#remote-controlmaster-sessions) |
| `cache list`, `cache inspect`, `cache prune`, `cache sign` | [Cache maintenance](#cache-maintenance) |
| `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` | [Workspace lifecycle](#workspace-lifecycle) |
| `--<tool>-bin` overrides | [Tool overrides](#tool-overrides) |

## Manual pages

Every command also ships a Unix man page, generated from the same definitions as this reference:

```bash
man hpc-compose
man hpc-compose-up
man hpc-compose-status
```

Release archives install them under `share/man/man1/`. From a source checkout, regenerate them with `cargo run --features manpage-bin --bin gen-manpages`.

## Common flags

Global flags work before or after the subcommand (`hpc-compose -f job.yaml up` and `hpc-compose up -f job.yaml` are equivalent).

| Flag | Use it for | Notes |
| --- | --- | --- |
| `--profile <NAME>` | Select a profile from the project-local settings file | Applies to every command. Environment default: `HPC_COMPOSE_PROFILE`. |
| `--settings-file <PATH>` | Use an explicit settings file | Bypasses upward discovery of `.hpc-compose/settings.toml`. Environment default: `HPC_COMPOSE_SETTINGS_FILE`. |
| `-f`, `--file <FILE>` | Select one or more compose files (repeat `-f` for overlays) | Repeat `-f base.yaml -f site.yaml` to merge overlays left-to-right (Docker Compose semantics, including `!reset` and `!override` YAML tags; the first file anchors `.env`, relative mounts, and `.hpc-compose/`). When omitted, `hpc-compose` uses the active context `compose_files`/`compose_file`, then `./compose.yaml`, then `./compose.yml`. Environment default: `HPC_COMPOSE_FILE` (split on the platform path separator — `:` on Unix, `;` on Windows; an explicit `-f` wins). `notebook` and `run --image` synthesize their own spec: they reject `-f` but ignore `HPC_COMPOSE_FILE`. |
| `--color auto\|always\|never` | Control ANSI color output | Use `--color never` for logs, CI captures, or assistive tooling that should receive plain text. |
| `-q`, `--quiet` | Suppress non-essential progress labels and follow-up hints | `up --detach` then prints only the job ID. |
| `-v`, `--verbose` / `--debug` | Show detail sections and diagnostics | `plan`, `inspect`, `preflight`, `lint`, and `ps` show their detailed views with either flag. |
| `--offline` | Forbid SSH, remote delegation, Slurm scheduler contact, submissions, allocations, and cancels | Static authoring commands still work. External/scheduler paths fail before tool invocation; explicit dry-run previews such as `up --dry-run`, `up --remote --dry-run`, and `notebook --dry-run` remain local previews. Environment default: `HPC_COMPOSE_OFFLINE=1` (also `true`, `yes`, `on`). |
| `-y`, `--yes` | Confirm a destructive action without prompting | Accepted by `up` (remote sync deletions), `cancel`, `down`, `clean`, `cache prune` and `workspace release`. When a confirmation is required, a non-interactive shell must provide `--yes`. Review the exact target first. |
| `--format json` | Machine-readable output | Preferred on non-streaming commands. |

An empty `HPC_COMPOSE_FILE`, `HPC_COMPOSE_PROFILE`, or `HPC_COMPOSE_SETTINGS_FILE` counts as unset, so `export HPC_COMPOSE_PROFILE=` clears a default. An explicit empty flag such as `--file ""` is still a usage error (exit `2`).

Use `--color auto|always|never` to select color behavior explicitly.

Running `hpc-compose` with no arguments and `hpc-compose -h` print the same short `Start here:` guide and global options; `hpc-compose --help` adds every command grouped by workflow and an exit-code summary.

### Color environment variables

When `--color auto` (the default) is in effect, `hpc-compose` honors the
`NO_COLOR` and [CLICOLORS](https://bixense.com/clicolors/) conventions.
`--color always` or `--color never` always wins over every
environment variable below. The `auto` policy resolves in this precedence order
(highest first):

| # | Signal | Effect |
| --- | --- | --- |
| 1 | `NO_COLOR` set to a non-empty value | Color off. Wins over `CLICOLOR_FORCE`: a color-off signal dominates a color-on one. |
| 2 | `CLICOLOR_FORCE` set to a value other than `0` | Color on, even when the stream is not a terminal and even under `TERM=dumb`. |
| 3 | `TERM=dumb` | Color off. |
| 4 | Stream is not a terminal | Color off. |
| 5 | `CLICOLOR=0` | Color off on a terminal. |
| 6 | Otherwise (a terminal; `CLICOLOR` unset or non-zero) | Color on. |

The CLICOLORS spec predates `NO_COLOR` and does not itself mention it; letting
`NO_COLOR` win the `NO_COLOR` vs `CLICOLOR_FORCE` conflict follows no-color.org
and common practice.

## Authoring and setup

| Command | Use it for | Notes |
| --- | --- | --- |
| `context` | Print the resolved execution context | Shows the selected profile, binaries, interpolation vars, runtime paths, and value sources. |
| `completions` | Generate shell completion scripts | Bash, Zsh, and Fish include live local values for service names, settings profiles (`--profile`), resource profiles, partitions, tracked job ids, and artifact bundles. PowerShell and Elvish use static command/flag completions from Clap. |

Check the selected profile, file and paths. Sensitive values are hidden by
default. Adding `--show-values` can expose credentials in your terminal or CI
logs. See [how redaction works](secrets.md#redaction).

```bash
hpc-compose context --format json
```

Print the completion script for Zsh.

```bash
hpc-compose completions zsh
```

## Settings-aware commands

Use these commands and global flags when you want the project-local settings file (`.hpc-compose/settings.toml`) to remember compose path, env files, env vars, and binary overrides. The YAML these commands operate on is documented in [YAML fields](spec-reference.md).

| Command or flag | Purpose | Notes |
| --- | --- | --- |
| `-v`, `--verbose` | Increase diagnostic verbosity | Global flag; repeat as `-vv` for debug-level logs unless `RUST_LOG` is set. Existing `plan --verbose` and `inspect --verbose` usage continues to work through this global flag. |
| `--debug` | Enable debug diagnostics | Global flag; shorthand for debug-level logging. `RUST_LOG` wins when present. |
| `--profile <NAME>` | Select the profile from settings | Global flag; applies to every subcommand. |
| `--settings-file <PATH>` | Use an explicit settings file | Global flag; bypasses upward auto-discovery of `.hpc-compose/settings.toml`. |
| `hpc-compose context` | Print fully resolved execution context | Shows selected settings/profile, compose path, binaries, referenced interpolation vars, runtime paths, and value sources; supports `--format json`. Sensitive-looking interpolation values are redacted unless `--show-values` is passed. |
| `hpc-compose validate --strict-env` | Fail when interpolation fell back to defaults | Detects when `${VAR:-...}` or `${VAR-...}` consumed fallback values because `VAR` was missing, following resolved `extends` and only fields the typed loader actually interpolates. |
| `hpc-compose lint` | Run opinionated authoring checks | Builds on validation and planning, then reports stable finding codes for risky dependencies, declared resource requests, thread settings, memory, and shared-write patterns. Use `--verbose` or `--format json` for analysis limitations. Auto-fixable findings can be applied with `--fix` (preview with `--fix --dry-run`). See [Lint rules](#lint-rules). |
| `hpc-compose schema` | Print the checked-in JSON Schema | Useful for editor integration and authoring tools. Defaults to the compose schema; pass `--kind settings` for the `settings.toml` schema or `--output <NAME>` for any command output JSON Schema. Rust validation remains the semantic source of truth. |

`RUST_LOG` is honored by the internal tracing subscriber and takes precedence over the default filters selected by `-v`/`--debug`. User-facing warnings are still written through hpc-compose's diagnostic notice channel; when a command writes machine-readable JSON to stdout, warnings on stderr are emitted as one JSON object per line using the checked-in `diagnostic-notice` output schema. A failing command under `--format json` writes one JSON error object to stderr (`level: "error"`, a stable `code`, `message`, `remediation`, and `exit_code`); see [JSON output](json-output-stability.md#errors-and-notices-on-stderr).

In text mode, a failure prints `error: <message>` followed by one indented `caused by: ...` line per underlying cause. Spec errors keep the full diagnostic with the source location and a `help:` line. When a command already printed its own report (lint findings, a preflight or `doctor` report with blockers), the final error is a single summary line.

## Plan and run

| Command | Use it for | Notes |
| --- | --- | --- |
| `plan` | Validate and preview the static runtime plan | Recommended before every first run. `--show-script` prints the generated launcher to stdout without writing a file (add `--annotate` to interleave provenance comments mapping script lines back to spec fields); `--tree` prints the service dependency tree; `--explain` adds actionable cache, resume, preflight, and next-command hints; `--strict-env` fails when interpolation falls back to defaults. |
| `validate` | Check YAML shape and field validation | Add `--strict-env` when interpolation fallbacks should fail. |
| `lint` | Run stricter opinionated static checks | Flags risky-but-valid specs such as weak dependency readiness, unusual memory/CPU ratios, ignored services that can write shared paths, node-local cache or volume paths, and implicit `depends_on` conditions. Warnings fail by default; add `--allow-warnings` to make warning-only results successful. Auto-fixable findings are marked `[fixable]`, and text output ends with a totals line such as `lint: 2 warnings (1 fixable with --fix)`. Pass `--fix` to apply them in place; `--fix --dry-run` prints a unified diff (`--- a/compose.yaml` / `+++ b/compose.yaml`, paths relative to the current directory) that applies with `git apply`. |
| `config` | Show the fully interpolated effective config | Use `--format json` when you need stable machine-readable snapshots or resume diffs. `config --variables` reports only interpolation variables referenced by the compose file and redacts sensitive-looking names unless `--show-values` is passed. |
| `schema` | Print the checked-in JSON Schema | Use it for editor integration and authoring tools. Defaults to the compose schema; pass `--kind settings` for the `settings.toml` authoring schema or `--output <NAME>` for a command output schema. The compose and output schemas are also published with the docs site. |
| `inspect` | View the normalized runtime plan | `--verbose` shows resolved argv and final mount mappings with secret values redacted. Add `--tree` for a dependency tree or `--dependencies` for a service DAG in text, DOT, or JSON form. |
| `preflight` | Check static findings, host and cluster prerequisites | Can query Slurm, create the cache directory and write a temporary test file. Includes shared static checks and recognized `SBATCH_*` resource overrides. Use `--strict` to stop on warnings. Analysis limitations do not fail the command. Adding `--fs-probes` submits a filesystem test job, tracked by ID and canceled through `scancel` if the client deadline expires. The report on stdout gives a verdict, blockers, warnings, checks expected to fail on this node and the passed count. `--verbose` lists passed checks and repeats the verdict. Launch commands print this report on stderr. |
| `doctor` | Check this host for Slurm, container runtimes, the cache directory, and shell completions | Read-only: it never creates the cache directory, only reports whether it could. Enroot+Pyxis, Apptainer, and Singularity are treated as alternatives, so a missing backend is a blocker only when the compose file (`-f`) selects it. Exits `3` when it finds blockers and ends with a `Next:` command. |
| `doctor cluster-report` | Generate, refresh, or diff a cluster capability profile | Writes `.hpc-compose/cluster.toml` by default while preserving human-maintained site policy sections (`--replace-policy` overrides). Use `--out -` to print TOML, `--diff` / `--check` (`--against`, `--include-volatile`) to inspect capability drift without writing, or `--remote[=<HOST>]` to probe a remote login node over SSH. |
| `doctor readiness` | Explain or run one service readiness probe from the current host | Does not start services or submit jobs. Use `--run` only against an already reachable endpoint, tracked log, tunnel, or login-node-visible service. |
| `doctor mpi-smoke` | Render or run a small MPI probe for one service | Reports requested/advertised MPI types, MPI profile metadata, discovered MPI installs, host MPI binds/env, and rendered `srun`; add `--submit` to consume a Slurm allocation. |
| `doctor fabric-smoke` | Render or run MPI/NCCL/UCX/OFI smoke probes for one MPI service | Use `--checks auto` or a comma-separated list such as `mpi,nccl`; render-only by default, `--submit` consumes a Slurm allocation. |
| `doctor phases` | Test `slurm.phases` log triggers offline against a saved log file | Use `--log-file <PATH>` (and optional `--service <NAME>` or `--format json`) to verify phase entry/exit regexes without submitting a job. |
| `prepare` | Import images and build prepared runtime artifacts | Use `--force-rebuild` when the base image or prepare inputs changed. |
| `render` | Write the generated launcher script without submitting | Good for reviewing the final batch script. `--annotate` interleaves provenance comments (`# <- slurm.mem`) mapping script lines back to spec fields; annotations are preview-only and never appear in submitted scripts. |
| `explain` | Map spec fields to generated script lines and back | Static-safe. `--field slurm.time` lists the script lines a field produced (prefix matching allowed), `--line N` names the field behind a line, bare `explain` prints the full provenance map. When multi-file `-f` overlays are active, each entry also reports the winning `source_file`. Line numbers match the `render` / `plan --show-script` preview, not a submitted `.sbatch`; echoed lines are secret-redacted. |
| `up` | Run the one-command launch/watch/logs workflow | Preferred normal run on a real cluster. Uses a spec-scoped `.hpc-compose/locks/*.up.lock` to prevent concurrent `up` races. Once a watched run completes or fails, the final watch summary is followed by the summary run receipt (what ran, what it cost, how much was measured) and the `stats --receipt` command for the full one; `--no-receipt` or `--quiet` leaves it out, and `--detach` / `--format json` output never carries it. |
| `test` | Smoke-test a finite spec end to end | Requires explicit `--local`, `--submit`, or `--preemption`; every service must start, pass configured readiness, and complete successfully. |
| `dev` | Run local hot-reload mode | Watches bind-mounted source directories and restarts affected services through the local supervisor. |
| `alloc` | Open an interactive Slurm allocation for iterative service runs | Uses top-level `slurm` allocation settings, exports `HPC_COMPOSE_*`, and lets `run SERVICE -- CMD` reuse the active allocation. |
| `run` | Launch a one-off command | Service mode uses an existing compose service. Image mode uses `--image IMAGE -- CMD` and builds an ephemeral one-service plan. |
| `shell` | Open an interactive container or sibling shell | Standalone `--image <IMAGE>` launches a fresh `srun --pty --container-image` shell; `--service <SERVICE>` (with optional `--remote`) opens a sibling `srun --overlap --pty` step inside an active tracked job. |
| `notebook` | Launch a tracked JupyterLab, Marimo, RStudio, or VS Code server | Submits a single-service Slurm job (or `--local`, or `--backend host` without a container image), waits for readiness, and prints the connection URL plus an SSH tunnel hint for HTTP presets (`jupyter`, `marimo`, `rstudio`). `--format json` emits `{url, tunnel_hint, compute_node, login_host, job_id, next_commands}` as a single object. Set `login_host` in settings so the tunnel names your real SSH login host. Stop with `hpc-compose cancel`. |

### Check a file offline

Validate the file, check for risky settings and inspect the service order
without submitting a job or starting any services.

```bash
hpc-compose --offline validate -f compose.yaml
hpc-compose --offline lint -f compose.yaml
hpc-compose --offline plan -f compose.yaml --tree --quiet
```

| Question | Command or option |
| --- | --- |
| What does the plan assume? | `plan --explain` shows cache and runtime hints. |
| Which settings did the CLI read? | `config` prints the effective YAML. `config --variables` lists the interpolation inputs. |
| Which service depends on which? | `inspect --dependencies` shows the graph. Add `--dependencies-format dot` for Graphviz or use `inspect --verbose` for commands and mounts. |
| Which line came from this field? | `explain --field slurm.time` traces the time limit. `explain --line 42` looks up a preview line. `explain --format json` returns the full map. |
| Which warnings can I fix? | `lint --format json` lists findings. [Preview fixes](#auto-fixable-findings) before editing the file. |

**Full scripts can contain secrets.** Inspect them only in a private
terminal. `plan --show-script` prints the preview below the plan.
Add `--annotate` to trace its lines back to YAML. To print just the
annotated script, use the following command.

```bash
hpc-compose --offline render -f compose.yaml --annotate
```

### Check the login node and service readiness

Preflight may query Slurm, create the cache directory and write a temporary
file. This check uses no allocation.

```bash
hpc-compose preflight -f compose.yaml
```

Replace `api` with a service that defines `readiness`. Inspect the check
without running it.

```bash
hpc-compose doctor readiness -f compose.yaml --service api
```

To run the check from this host, first confirm that the endpoint is reachable
here. For a log check, add `--log-file .hpc-compose/<job-id>/logs/api.log`
with the actual job ID and log path.

```bash
hpc-compose doctor readiness -f compose.yaml --service api --run
```

### Write files or prepare images

Each action below writes files without submitting a job. Choose the output
path before running a command.

Save the editor schema. The shell replaces any file at the chosen path.

```bash
hpc-compose schema > hpc-compose.schema.json
```

Generate or refresh [the cluster profile](cluster-profiles.md) on the login
node. The default destination is `.hpc-compose/cluster.toml`.

```bash
hpc-compose doctor cluster-report
```

Save the private script preview. Keep this file out of version control.

```bash
hpc-compose render -f compose.yaml --output job.sbatch
```

Prepare the images. This can download large files, run the preparation
commands in your spec and populate the shared cache.

```bash
hpc-compose prepare -f compose.yaml
```

### Submit a diagnostic job

**Each command submits one job and can use compute quota.** Choose the
check you need on a Slurm login node. For MPI and fabric tests, replace
`trainer` with your service. To inspect the scripts before submitting,
use the [MPI](cluster-profiles.md#mpi-smoke-probe) or
[fabric](cluster-profiles.md#fabric-smoke-probe) preview.

Check whether compute nodes see the shared storage.

```bash
hpc-compose preflight -f compose.yaml --fs-probes
```

Check the MPI rank count.

```bash
hpc-compose doctor mpi-smoke -f compose.yaml --service trainer --submit
```

Test MPI and NCCL together.

```bash
hpc-compose doctor fabric-smoke -f compose.yaml --service trainer \
  --checks mpi,nccl --submit
```

### Submit your application

**Running `up` submits the job and can use compute quota.** Pick the
options you need before submitting. Running the command again requests
another job.

| Goal | Add to `up` |
| --- | --- |
| Keep the final watch screen open | `--hold-on-exit always` |
| Show the queue and warn after 15 minutes | `--watch-queue --queue-warn-after 15m` |
| Return the submission result immediately | `--detach --format json` |
| Include service endpoints in that result | `--detach --format json --print-endpoints` |

```bash
hpc-compose up -f compose.yaml
```

For other launch modes see [local development and smoke tests](#development-workflow),
[one-off commands and shells](#run-and-shell) or [notebook sessions](notebook.md).

### Lint rules

`hpc-compose lint` emits stable `HPC` finding codes after validation and planning succeed. Warning-level findings fail the command by default; pass `--allow-warnings` to downgrade them to advisory so a warning-only run still succeeds. [Lint rules](lint-rules.md) lists every rule (`HPC001`–`HPC022` and `HPC900`) with its trigger, recommendation, and the commands that report it.

#### What static resource checks establish

These checks compare declarations, not measured utilization, physical cores,
Slurm enforcement, or predicted performance. A request mismatch does not prove
that processes ran at the same time or oversubscribed a node. The analysis
follows the generated service launch order: start and health dependencies leave
the upstream potentially active; a successful-completion dependency removes the
completed upstream before the dependent launches. Unrelated services remain
potentially active. Restarts do not add another simultaneous copy to this model.

Allocation and service requests have separate scopes. CPU comparisons need
known task counts and an explicit CPU-per-task request at each relevant scope.
GPU comparisons require a supported, unambiguous numeric request. Explicit
placement can support a per-node comparison; a total request alone is not
divided evenly among nodes. Total and per-node comparisons are independent.
Resolved resource-profile defaults count as declarations; a cluster profile's
hardware capacity does not fill in an omitted allocation request.
For example, `nodes: 2`, `ntasks: 3`, and `ntasks_per_node: 2` fit the declared
per-node maximum, but do not establish a fixed per-node task distribution.

Missing resource requests, inherited scheduler values, unsupported GPU forms,
raw options whose effects are unknown, and unresolved thread settings produce
analysis limitations where a comparison cannot be established. Omitted requests
are not counted as zero. OpenMP lists such as `4,2` are not treated as scalar
thread counts. Arbitrary commands, hooks, and application-created threads are
outside this static model.

Text output summarizes limitations; use `hpc-compose -v lint -f compose.yaml`
or `lint --format json` for details. Lint JSON always includes a `limitations`
array alongside `findings`. Preflight exposes structured static findings in
`static_findings`. Both reports retain the compact `limitations` summaries and
add `limitation_details` when a comparison is unresolved. Each detail identifies
the affected rule, service (when applicable), field, comparison scope, stable
reason code, and recommendation. Preflight arrays may be omitted when empty;
use `preflight --verbose` for the detailed text report. Limitations
neither fail lint or strict preflight nor count as passed checks. An empty
`findings` array can therefore coexist with unresolved analysis.

For example, a service with inherited tasks can report:

```json
{
  "code": "inherited_task_count",
  "rule": "HPC010",
  "service": "worker",
  "field": "services.worker.slurm.ntasks",
  "scope": "total",
  "message": "Service 'worker': The total task count is missing or inherited from Slurm, so total demand cannot be established.",
  "recommendation": "Declare ntasks if the workflow has a fixed task count; otherwise inspect the effective launch on the cluster."
}
```

The scope is `total`, `per_node`, `total_and_per_node`, or `injected_threads`.
A node-local unknown does not invalidate a known allocation-total comparison.
Reason codes distinguish missing CPU/GPU requests, inherited tasks, unresolved
node selection/distribution, mixed or unsupported GPU requests, unsupported
CPUs per GPU, opaque Slurm options, arithmetic overflow and unresolved OpenMP
settings. These details request information rather than suggesting automatic
configuration changes. Optional missing values do not become editor warnings.

`HPC014` checks a bounded allowlist of documented `sbatch` input variables for
GPU/GRES requests, memory, binding/distribution, related resource options, and
the account, partition, QOS, time limit and reservation. Time limits compare as
durations, so `60` matches `01:00:00`.
It does not treat every `SBATCH_*` variable as a resource override or read
`SLURM_*` job output variables as proof of allocation capacity. Matching declared
values do not produce a warning. Host-independent lint and editor diagnostics
do not inspect this submission environment.

`HPC015` warns when multi-node metrics fan-out approaches Slurm's `MaxStepCount` (`40,000`). `HPC016` warns when a `type: log` phase trigger targets a non-Python service that may block-buffer stdout under `srun`; use `stdbuf -oL`, flushing, or `type: marker` (`$HPC_COMPOSE_PHASE_FILE`), and dry-run with `hpc-compose doctor phases --log-file`. `HPC017` warns when plaintext credentials, high-confidence tokens, private keys, or inline URL passwords are written literally into the compose file rather than interpolated from `secrets:` or `.env`.

See the [static checks example](examples.md#static-checks-example) for a small
spec with explicit CPU requests and a completion dependency.

#### Auto-fixable findings

`hpc-compose lint --fix` applies every fixable finding directly to the compose file. Today only leaf-local `HPC006` findings (implicit `depends_on` conditions) are auto-fixable, because the rewrite is deterministic and semantics-preserving: the implicit `service_started` default is written out verbatim. Each proposed rewrite and the combined result are resolved in memory before preview or writing; dependency names and conditions must remain unchanged. Inherited `HPC006` findings remain advisory and have no `fix` metadata in JSON output; change their source file directly. A leaf list is also advisory when converting it to mapping form would drop merged dependencies or restore dependencies from an inherited mapping that the list currently overrides.

Preview the diff without modifying `compose.yaml`.

```bash
hpc-compose lint -f compose.yaml --fix --dry-run
```

After reviewing the diff, apply the changes **in place**.

```bash
hpc-compose lint -f compose.yaml --fix
```

The rewriter edits only the located `depends_on` block; comments, blank lines, and author formatting elsewhere are preserved byte-for-byte. A safety gate re-parses and re-plans the file after each run; if anything fails to reload the original file is restored. Path findings (`HPC004`, `HPC005`) are intentionally not auto-fixed because the correct replacement is cluster-specific. Image-pinning, resource, thread, readiness, secret, buffering, and submission-environment findings (`HPC007`–`HPC019`) also have no automatic fix because changing those declarations requires a workload-specific decision.

#### Migrating v1 specs to v2 (`lint --migrate`)

`hpc-compose lint --migrate` upgrades legacy v1 compose specs (`version: "1"`, `x-slurm`, `x-env`, `x-runtime.prepare`, `x-enroot.prepare`, `healthcheck`, `after_job`, `notify.email`, `*_seconds`) to spec v2 in place while preserving comments wherever possible and verifying byte-identical `.sbatch` output before writing. Preview the diff first with `--dry-run`:

```bash
hpc-compose lint -f compose.yaml --migrate --dry-run
```

Then apply the migration in place:

```bash
hpc-compose lint -f compose.yaml --migrate
```

### Editor schema

The checked-in schema is draft-07 JSON Schema and is published with the docs site at `/schema/hpc-compose.schema.json`. SchemaStore should associate it only with hpc-compose-specific filenames: `hpc-compose.yaml`, `hpc-compose.yml`, `*.hpc-compose.yaml`, and `*.hpc-compose.yml`. Generic `compose.yaml` remains a supported input file, but it is intentionally not claimed for zero-config editor association.

### `up` options

Useful workflow flags:

- `--local` runs a Pyxis/Enroot or Apptainer plan on the current Linux host instead of calling `sbatch`.
- `--dry-run` reports static findings and an `Allocation:` summary (partition, nodes, GPUs, memory, time, runtime backend, and services), then renders the submission-script preview next to the compose file as `hpc-compose.sbatch` (owner-only permissions; combine with `--script-out` to pick the path) without host probes, preparation, SSH, Slurm, launch, or tracking. A real Slurm submission prints the same summary on stderr right before `sbatch` unless `--quiet` or `--format json` is set.
- `--no-preflight` skips host and cluster prerequisite checks while keeping static findings and submission-environment advisories visible.
- `--detach` returns after submission and the attempt to save tracking metadata. In JSON, check both `submitted` and `tracking_persisted`. An accepted job can run even if the tracking directory could not be written.
- `--format text|json` is accepted with `--detach` or `--dry-run`.
- `--print-endpoints` includes readiness-derived service endpoints (host/port/url) and suggested next commands in the JSON output (with `--detach` or `--dry-run`).
- `--watch-queue` waits in line-oriented queue output until the Slurm job reaches `RUNNING`, then opens the normal watch view.
- `--queue-warn-after <DURATION>` warns once when `--watch-queue` stays `PENDING` longer than the threshold; the default is `10m`, and `0` disables the warning.
- `--watch-mode auto|tui|line` selects the live output mode.
- `--notify[=auto|osc|bell|off]` (or `HPC_COMPOSE_NOTIFY`) sends terminal notifications (OSC 777/9 or bell) on job state transitions without a background daemon.
- `--hold-on-exit never|failure|always` controls whether the TUI stays open after the job reaches a terminal scheduler state.
- `--allow-resume-changes` acknowledges an intentional change to resume-coupled config between tracked runs.
- `--resume-diff-only` prints the resume-sensitive config diff without submitting.
- `--parent-job <job-id>` and `--relation resume|rerun|derived` (default `rerun`) explicitly link the new submission's lineage edge to a predecessor job (`jobs list --lineage`); resume-aware submissions automatically link to the prior tracked job sharing the same `slurm.resume` directory.
- `--script-out <PATH>` keeps a copy of the rendered batch script.
- `--remote[=<DEST>]` delegates submission to a login node over SSH; without `<DEST>` it uses `login_host` from settings. `<DEST>` may be a host, an `~/.ssh/config` alias, or `user@host`. Without an inline `user@`, the SSH user is taken from `HPC_COMPOSE_REMOTE_USER`, then settings `login_user` (profile over defaults), then your `~/.ssh/config`. It cannot be combined with `--local`, `--watch-queue`, `--script-out`, or non-detached `--watch-mode tui`. See [Submit from a laptop](runbook.md#5b-submit-from-your-laptop-with-up---remote).
- `--remote-install <auto|never|force>` controls installation into `~/.local/bin`
  on the login node. The default `auto` installs if the CLI is missing or
  older than your local version. `force` always reinstalls. `never` only
  probes and reports a manual install command if needed. The environment
  override is `HPC_COMPOSE_REMOTE_INSTALL`. The installer requests the
  matching local release, or the latest release for a dirty development
  build. Check the
  [remote submission guide](remote-submission.md) before syncing any files.
- `--force-rebuild` refreshes imported and prepared artifacts before launch.
- `--prepare-verbose` streams the raw image-prepare tool output (enroot/apptainer) live instead of summarized phase lines; with `--remote` it enables verbose prepare on the login node.
- `--metrics-interval <SECONDS>` enables runtime metrics sampling and overrides `slurm.metrics.interval` for this run; `--no-metrics` disables metrics sampling for this run.
- `--wrap <[SERVICE=]ARGV>` (repeatable, also accepted by `render`, `plan`, `inspect`, `run`, and `test`) wraps all services or one named `SERVICE` with a profiler/launcher argv (e.g. `--wrap "nsys profile --trace=cuda,nvtx"` or `--wrap "train=perf stat --"`), overriding YAML `services.<svc>.wrap` without duplicating base commands.
- `--skip-prepare` reuses an already-prepared image cache and builds nothing. On a first run (or after cache eviction) the image is not prepared yet, so preflight reports it as not-yet-prepared; run `up`/`prepare` once without `--skip-prepare` first. See [Troubleshoot a run](troubleshooting.md#common-symptoms).
- `--keep-failed-prep` leaves the failed Enroot rootfs behind for inspection.
- Array jobs (`slurm.array`) require `--detach` because live watch/log fan-out is not array-aware yet.
- Scheduler dependencies from `slurm.dependency` are passed as `sbatch --dependency=...`.

#### Tool overrides

Commands that interact with Slurm or container runtimes accept `--<tool>-bin <PATH>` flags to point at non-default executables. This is useful when tools live outside `PATH` or when testing against fake binaries.

| Flag | Default | Accepted by |
| --- | --- | --- |
| `--sbatch-bin` | `sbatch` | `up`, `test`, `run`, `notebook`, `preflight`, `debug`, `doctor` |
| `--srun-bin` | `srun` | `up`, `alloc`, `test`, `run`, `notebook`, `shell`, `preflight`, `debug`, `doctor` |
| `--squeue-bin` | `squeue` | `up`, `test`, `run`, `notebook`, `shell`, `watch`, `status`, `stats`, `ps`, `diff`, `reach`, `debug`, `restart`, `jobs list` |
| `--sacct-bin` | `sacct` | `up`, `test`, `run`, `notebook`, `shell`, `watch`, `status`, `stats`, `ps`, `diff`, `reach`, `debug`, `restart`, `jobs list` |
| `--salloc-bin` | `salloc` | `alloc` |
| `--scontrol-bin` | `scontrol` | `alloc`, `test`, `preflight`, `debug`, `doctor` |
| `--scancel-bin` | `scancel` | `test`, `cancel`, `down`, `preflight` |
| `--sstat-bin` | `sstat` | `stats` |
| `--enroot-bin` | `enroot` | `up`, `alloc`, `test`, `dev`, `run`, `notebook`, `prepare`, `preflight`, `debug`, `doctor` |
| `--apptainer-bin` | `apptainer` | `up`, `alloc`, `test`, `dev`, `run`, `notebook`, `shell`, `prepare`, `preflight`, `debug`, `doctor` |
| `--singularity-bin` | `singularity` | `up`, `alloc`, `test`, `dev`, `run`, `notebook`, `shell`, `prepare`, `preflight`, `debug`, `doctor` |
| `--huggingface-cli-bin` | `huggingface-cli` | `up`, `alloc`, `test`, `dev`, `run`, `notebook`, `prepare` |
| `--tmux-bin` | `tmux` | `logs` |
| `--ws-find-bin` | `ws_find` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-allocate-bin` | `ws_allocate` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-extend-bin` | `ws_extend` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-release-bin` | `ws_release` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-list-bin` | `ws_list` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |

> **Note:** `doctor` accepts its `--*-bin` overrides before or after a subcommand, so `hpc-compose doctor mpi-smoke --sbatch-bin /opt/slurm/bin/sbatch` and `hpc-compose doctor --sbatch-bin /opt/slurm/bin/sbatch mpi-smoke` are equivalent.

Settings profiles can also configure these via `[defaults.binaries]` or `[profiles.<name>.binaries]` (see [Submit a job](runbook.md)).

### `up --local`

`up --local` launches a Pyxis/Enroot or Apptainer plan on the current Linux host instead of calling `sbatch`. It is useful for local authoring and script inspection, not for distributed Slurm execution.

```bash
hpc-compose up --local --dry-run -f compose.yaml
```

`up --dry-run` is a static preview path: it reports static spec findings, renders
the submission script, and skips host probes, runtime preparation, Slurm
submission, job tracking, and local launch. `up --remote --dry-run` follows the same local static preview path; it
does not SSH, rsync, probe/install a remote binary, or delegate to the login
node. Passing `--script-out` still writes the rendered preview to that explicit
path.

Current constraints:

- Linux hosts only
- `runtime.backend: pyxis` or `runtime.backend: apptainer`
- single-host specs only
- no distributed or partitioned placement
- no `services.<name>.slurm.extra_srun_args`
- no `services.<name>.slurm.mpi`
- no `slurm.array`
- no scheduler dependencies from `slurm.dependency`
- `slurm.reservation`, `slurm.licenses`, and reservation-related `slurm.submit_args` are ignored
- `slurm.error` is ignored, and local batch stderr is written into the tracked local batch log

`up --local` follows the tracked local launch immediately, just like `up` does for a submitted job. Add `--detach` when you want to launch and return.

In local mode the batch script also exports `HPC_COMPOSE_BACKEND_OVERRIDE=local`, `HPC_COMPOSE_LOCAL_ENROOT_BIN` pointing to the resolved `enroot` binary for Pyxis launches, and `HPC_COMPOSE_LOCAL_BIN_DIR` containing a generated `srun` shim. These variables are internal to `hpc-compose` and not intended for direct use in compose specs.

### Development workflow

`test` and `dev` are intentionally small workflows layered over the same render/prepare/tracking machinery as `up`. See [Develop locally](development-workflow.md) for the smoke-test guide, hot-reload behavior, and local-mode constraints.

Use `test` for a job that exits on its own. Choose **one** execution mode.

**Local Linux host.** Run the workload on this machine with Pyxis/Enroot
or Apptainer.

```bash
hpc-compose test --local -f compose.yaml
```

**Slurm login node.** Submit one job that uses compute quota. Add
`--format json` for machine-readable results.

```bash
hpc-compose test --submit --time 00:01:00 --timeout 180s -f compose.yaml
```

**Local Slurm cluster.** From a source checkout, use the
[containerized scheduler](local-slurm-dev-cluster.md) and a host-runtime
example. This starts containers and submits to their local scheduler.

```bash
hpc-compose test --submit --dev-cluster -f dev-cluster/specs/_extra/test-pass.yaml
```

**Preemption drill.** This submits, signals and requeues a Slurm job.
Check the resume requirements below and allow quota for both attempts.

```bash
hpc-compose test --preemption --preemption-grace 10s -f compose.yaml
```

Success means all tracked services appear in runtime state, launched at least once, passed readiness when `readiness` is configured, and completed successfully. Long-running application specs should use a smoke-test variant of the command or service entrypoint that exits after proving the workflow.

`test --preemption` is a scheduler-backed resume drill. It requires `slurm.resume`, `slurm.requeue: true`, `slurm.signal`, and at least one service `assert`. The command submits the finite smoke spec to Slurm, waits until services have launched and readiness has passed, sends the configured signal with `scancel --signal` (using `--batch` when `slurm.signal.shell: batch` is configured), waits the preemption grace period, runs `scontrol requeue <job-id>`, observes the resumed attempt, and then evaluates the normal service assertions. It passes only when the latest runtime state reports attempt 2 or later, `is_resume=true`, a resume directory, successful service completion, and passing assertions.

Useful `test` options:

| Option | Use it for |
| --- | --- |
| `--local` | Run the finite smoke spec through the local supervisor. |
| `--submit` | Submit the finite smoke spec to Slurm for an ordinary test. The separate `--preemption` mode also submits a job. |
| `--dev-cluster` | With `--submit`, run the smoke test on the login node of the checked-in three-node local Slurm dev cluster (requires `runtime.backend: host`). |
| `--preemption` | Run the synthetic preemption drill through Slurm; it submits, signals, requeues, and verifies resume behavior. |
| `--time <TIME>` | Override Slurm wall time for `--submit` and `--preemption`; defaults to `00:01:00`. |
| `--timeout <DURATION>` | Stop waiting and best-effort cancel/cleanup after the timeout; defaults to `180s`. |
| `--preemption-grace <DURATION>` | Time to wait between the synthetic signal and `scontrol requeue`; defaults to `10s`. |
| `--format json` | Emit phase status, job id, script path, per-service results, and failure reason for automation. |

`dev` runs the workload on the current Linux host and watches directories
from service `volumes`. For the source checkout example, use the following
command.

```bash
hpc-compose dev -f examples/dev-python-app.yaml
```

For your own file, replace the example path with `compose.yaml`. Add
`--watch-paths ./src --debounce-ms 500` to watch a source directory
explicitly and group changes within half a second.

Directory bind mounts are mapped back to affected services. File mounts, missing paths, container-only paths, cache paths, and non-directory paths are ignored. `--watch-paths` adds an explicit directory and restarts all services when it changes. By default, leaving `dev` stops the local supervisor; use `--keep-running` when you want the tracked local job to continue.

Useful `dev` options:

| Option | Use it for |
| --- | --- |
| `--watch-paths <PATH>` (alias `--watch-path`) | Add an explicit watch root when mounted source directories cannot be inferred. |
| `--debounce-ms <N>` | Coalesce rapid file changes before requesting a restart. |
| `--keep-running` | Leave the local supervisor alive when the watch loop exits. |
| `--tui` | Open the live watch TUI while file-watching restarts services in the background. |
| `--script-out <PATH>` | Keep a copy of the generated local launcher script. |

### `run` and `shell`

`run` usually submits a new job and uses quota. Pick a service from your
spec or supply an image directly.

**Service mode.** Run the `smoke_test` Python module in the environment
of `app`. Use an existing service and a module available in that service.

```bash
hpc-compose run -f compose.yaml app -- python -m smoke_test
```

In service mode the `--` separator is required: hpc-compose flags go before `SERVICE`, and everything after `--` is the command, so a flag typed after the service name is reported instead of being forwarded to the container. Unlike `up`, `run` watches in line mode by default so a short command's output stays in the terminal scrollback; pass `--watch-mode auto|tui|line` to choose another view. `--hold-on-exit never|failure|always` keeps the final TUI open as it does for `up`, and given without `--watch-mode` it selects `auto`.

Service mode reuses the named service's image, environment, mounts, working directory, and prepare rules, clears `depends_on`, and submits a fresh tracked run job. When launched inside `hpc-compose alloc`, service mode detects `HPC_COMPOSE_ALLOCATION=1` and `SLURM_JOB_ID`, prints the active allocation id, runs the one-service launcher inside the allocation with `srun`, and records the latest run metadata against the allocation job id. Image mode creates an ephemeral one-service plan from CLI flags, then follows the normal render/prepare/submit path. `--resources` refers to `[resource_profiles.<name>]` in settings; it is not the global `--profile` selector.

**Image mode.** Submit a separate job to print the Python version. This
example assumes a `cpu-small` resource profile in settings.

```bash
hpc-compose run --image docker://python:3.12 --resources cpu-small -- python -V
```

Use `--time`, `--mem`, `--cpus-per-task`, `--gpus`, `--partition`, `--env KEY=VALUE`, `--wrap <[SERVICE=]ARGV>`, and `--script-out <PATH>` to set individual options before `--`. Adding `--local`
runs the workload on this Linux host. Two other options require `--image`.

- `--dataset <PATH>` binds an existing shared-filesystem path read-only into the container and exposes its in-container location as `HPC_COMPOSE_DATASET_DIR`. The path is filesystem-based only; remote or registry schemes such as `hf://` are rejected, and a non-existent path fails before any submission. Copy datasets onto the shared filesystem first.
- `--output <DIR>` turns on artifact export: the in-container path exposed as `HPC_COMPOSE_OUTPUT_DIR` is collected after the job and exported into `<DIR>` (recorded as the run's `artifact_export_dir`). Have the in-job command write its results under `$HPC_COMPOSE_OUTPUT_DIR`.

For batch inference, submit one job with the data and export paths below.
Use an image containing `infer.py` in its working directory. Set
`INFERENCE_IMAGE` to its image reference and adjust both paths.

```bash
hpc-compose run --image "${INFERENCE_IMAGE:?Set INFERENCE_IMAGE first}" \
  --dataset /scratch/data --output ./results -- python infer.py
```

**Interactive allocation.** `alloc` requests resources through `salloc`.
The allocation consumes quota while the shell is open, even when idle.

```bash
hpc-compose alloc -f compose.yaml
```

To run tests instead of opening a shell, request an allocation with a
command. The inner `run` reuses that allocation.

```bash
hpc-compose alloc -f compose.yaml -- \
  bash -lc 'hpc-compose run -f compose.yaml app -- python -m pytest'
```

It runs preflight and image preparation by default, accepts the matching `up` preparation flags (`--no-preflight`, `--skip-prepare`, `--force-rebuild`, and `--keep-failed-prep`), rejects `slurm.array`, and exports allocation metadata such as `HPC_COMPOSE_COMPOSE_FILE`, `HPC_COMPOSE_CACHE_DIR`, `HPC_COMPOSE_NODELIST_FILE`, and `HPC_COMPOSE_PRIMARY_NODE`.

**Standalone shell.** Request an interactive Pyxis step with a new image.
This can consume allocation quota. Supply resources with `--resources` or
the individual options `--time`, `--mem`, `--cpus-per-task`, `--gpus` and
`--partition`.

```bash
hpc-compose shell --image docker://ubuntu:24.04
```

**Shell alongside a running service.** Open a step inside the allocation
of `app`. Use `--job-id` to select a specific job. Both shell modes accept
`--env KEY=VALUE` and an optional command after `--`.

```bash
hpc-compose shell --service app -f compose.yaml
```

With `--image`, it calls `srun --pty` directly with Pyxis `--container-image` and defaults to `bash -l` without creating tracked job metadata. With `--service`, it launches an interactive **sibling** `srun --jobid=<ID> --overlap --pty` step inside the tracked job's running allocation on the service's compute node, reusing the service's prepared runtime image, active attempt directory mount (`/hpc-compose/job`), `/hpc-compose/resume`, `volumes`, environment, and working directory across Pyxis/Enroot, Apptainer, Singularity, and Host backends, and checking for structural config drift against the submitted snapshot (`--allow-drift` overrides). Pass `--remote[=<HOST>]` with `--service` to delegate interactively over the active SSH ControlMaster socket (`ssh -t` with `RemoteCommand=none`, zero second OTP). It prints a clear notice that it is a sibling step and does not attach to the live service process namespace.

### Notebook options

Use [the notebook guide](notebook.md#quickstart) to start **one** server.
The default submits to Slurm and uses compute quota. Keep the printed URL
private, including when you request `--format json`.

| Goal | Options for `hpc-compose notebook` |
| --- | --- |
| Choose a server | `--kind jupyter` (default), `--kind marimo` (`--image IMAGE` or `--backend host`), `--kind rstudio` (default `rocker/rstudio:latest`), or `--kind vscode` with `--image IMAGE` |
| Select runtime backend | `--backend pyxis` (default), `apptainer`, `singularity`, or `host` (no container image) |
| Configure access | `--port N` (defaults: `8888` Jupyter, `2718` Marimo, `8787` RStudio) and `--token TOKEN` (token/password), or `--tunnel-name NAME` for VS Code |
| Mount a project | Repeat `--volume HOST:CONTAINER` as needed and set `--working-dir PATH` |
| Request resources | `--resources NAME`, `--time T`, `--mem M`, `--cpus-per-task N`, `--gpus N`, `--partition P` |
| Pass server settings | `--env KEY=VALUE` and extra server arguments after `--` |
| Control startup and logs | `--timeout DURATION` and `--follow` |
| Preview or run locally | `--dry-run` writes a private launcher. `--local` starts a server on this Linux host. |

It synthesizes a one-service compose job from the preset, runs the normal preflight/prepare/render path, submits (or launches locally with `--local`), waits for readiness (log pattern for Jupyter/Marimo/VS Code, TCP probe for RStudio Server), then prints the connection URL — a localhost URL plus an SSH tunnel hint for Jupyter, Marimo, or RStudio on Slurm, or the scraped `vscode.dev` link for VS Code. The session is a tracked job of kind `notebook` (see [Start a notebook or IDE](notebook.md)); stop it with `hpc-compose cancel`. `--kind vscode` requires `--image`, and `--kind marimo` requires `--image` on container backends (or `--backend host`), because no universal default image is shipped for them.

`notebook promote` converts a tracked notebook session plus an `.ipynb` into a
batch compose spec that executes the notebook with Papermill:

```bash
hpc-compose notebook promote notebooks/train.ipynb \
  --requirements requirements.txt \
  --param SEED=1 \
  --output train-batch.yaml
```

Promotion is static authoring: it reads `.hpc-compose/latest-notebook.json` (or
`--record PATH`), writes a compose file (pass `--force` to overwrite an existing
output file), and does not contact Slurm, SSH, run
preflight/prepare, or execute the notebook. Use `--requirements` or repeated
`--prepare-command` flags to declare packages needed by the batch run; they are
rendered under `prepare.commands`. Existing notebook records without a
submit-time config snapshot are promoted from persisted record fields plus
explicit overrides such as `--image`, `--volume`, and `--working-dir`, and the
command prints a warning so the generated spec can be reviewed before launch.

## Accessible and Automation-Friendly Output

Use plain terminal output for a plan and suppress extra progress labels
when validating a file.

```bash
hpc-compose --color never plan -f compose.yaml
hpc-compose --quiet validate -f compose.yaml
```

For a live job, follow updates in the terminal scrollback.

```bash
hpc-compose watch -f compose.yaml --watch-mode line
```

To follow one service, replace `app` with its name. Logs may contain
sensitive data. For a finite search, replace `--follow` with
`--grep 'error|oom' --since 30m`. The time filter uses file modification
times.

```bash
hpc-compose logs -f compose.yaml --service app --follow
```

For a single machine-readable status snapshot, request JSON.

```bash
hpc-compose status -f compose.yaml --format json
```

**Submits a Slurm job.** For scripts, request JSON and read the `job_id`
field. In text mode, `--quiet up --detach` prints just the ID.

```bash
hpc-compose up --detach --format json -f compose.yaml
```

Command results go to stdout while progress, warnings, notices
and the raw `sbatch` reply go to stderr. See the [color settings](#color-environment-variables)
for how to suppress escape codes. Status glyphs fall back to ASCII
(`+`, `x`, `!`, `*`) when the locale is not UTF-8 or `TERM=dumb`.
Tables are never truncated when stdout is piped.

`context` and `config --variables` intentionally scope interpolation variables to names referenced by the effective compose file, including inherited fields after `extends` merges and overrides. Values whose names look secret-bearing are shown as `<redacted>` by default; add `--show-values` only in trusted local diagnostics. A name triggers redaction when, after upper-casing, it **contains** any of these case-insensitive substrings: `SECRET`, `TOKEN`, `PASSWORD`, `PASSWD`, `API_KEY`, `ACCESS_KEY`, `PRIVATE_KEY`, `CREDENTIAL`, `AUTH`, `COOKIE`, `SESSION`, `BEARER`. Because the test is a substring match, names such as `SESSION_DIR` or `AUTH_MODE` also match.

## Tracked runtime

If you interrupt `up`, `run` or `notebook` during submission, check the last
message before retrying. When Slurm has already returned an ID, the CLI attempts
to save it and exits with code 130 on interruption. Check `squeue -j JOB_ID`
or cancel with `scancel JOB_ID` if you no longer want the job. Without an ID,
check `squeue --me` before resubmitting. A tracking failure leaves the job with
Slurm. Interactive commands cannot attach without a saved record.

Status and statistics use a public record that omits the effective configuration
snapshot and command overrides. Use `diff --against-spec` for configuration
drift. Update the CLI on both hosts before using remote spec comparison.
[Use secrets](secrets.md) describes the public fields and export omissions.

| Command | Use it for | Notes |
| --- | --- | --- |
| `debug` | Diagnose the latest tracked run | Starts with a likely cause, a fix and the next command, then shows service state, batch and service log tails and missing-log hints. A run that succeeded gets one line and a next command; `-v`, `--service` or `--lines` shows the rest. Logs can reveal sensitive values. Adding `--preflight` reruns prerequisite checks and can write to the cache. |
| `status` | Summarize scheduler state, per-service outcomes, failure-policy state, and the log files | Add `-v` for full file paths and the script hash. Prefer `--format json` for automation. Add `--array` to include merged `squeue --array` and `sacct --array` task rows, and the indices of tasks that did not complete as a `slurm.array` value for rerunning only those (`rerun_array` in JSON). Add `--verify` to cross-check scheduler state, tracked runtime files, logs, checkpoint history, and artifact metadata for contradictions; it reports findings and suggested next commands but does not repair state. |
| `ps` | Show a stable per-service runtime snapshot | Useful when you want a point-in-time view instead of the live TUI. Like `status`, it adds the likely cause, fix, and next command when the job failed or is pending for a known reason. |
| `watch` | Reconnect to the live view of a job, or replay an archived run | See [`watch` options](#watch-options) for replay, screencasts, notifications and the end-of-run receipt. |
| `events` | Print the structured lifecycle event stream for a tracked or archived job | Reads `events.jsonl` (never starts services). Filter with `--since <SEQ_OR_DURATION>`, `--service <NAME>`, `--kind <KIND>`, `--attempt <N>`, and `--limit <N>`. Supports `--job-id`, `--remote[=<HOST>]`, `--archive-root <DIR>`, and `--format text\|json\|jsonl`. |
| `prompt` | Print a fast, local-only shell prompt segment (Starship, zsh, fish, tmux) | Reads only local `.hpc-compose/` tracking files and/or `hpc-compose-bar`'s cached `snapshot.json` (never forks `squeue`/`sacct` or opens SSH). Exits 0 with empty stdout when idle (`--show-completed` includes finished runs). Supports `--format text\|starship\|tmux\|json`, `--source auto\|local\|bar`, `--bar-state-dir <DIR>` (`HPC_COMPOSE_BAR_STATE_DIR`), `--ascii`, and `--max-age-seconds <N>`. |
| `reach` | Print the SSH tunnel or `~/.ssh/config` block to reach a tracked service from a laptop | Resolves the compute node from tracked status and the port from the service's TCP/HTTP readiness, then prints an `ssh -L` command (with `ControlMaster` multiplexing so an OTP login node prompts once), prints a copy-pasteable OpenSSH `~/.ssh/config` `Host` block with `ProxyJump` and `LocalForward` when `--ssh-config` is set (never writes to `~/.ssh/config`), or runs the tunnel in the foreground with `--open`, printing the local URL to open first. Add `--remote[=<HOST>]` to resolve the compute node on the login node and build or open the tunnel (or emit `--ssh-config`) directly on your laptop (preserving `HPC_COMPOSE_REMOTE_SSH_OPTS` and `ControlMaster`). Warns if the service's readiness check targets loopback (`127.0.0.1`/`localhost`) since login-node forwarding requires listening on `0.0.0.0` or the compute node interface. Pass `--port` for services without TCP/HTTP readiness; `--format json` emits `{service, job_id, compute_node, login_host, local_port, remote_port, url, ssh_command, loopback_warning?}`. |
| `logs` | Print tracked service logs or open a tmux dashboard | Add `--lines <N>`, `--follow`, `--grep <pattern>`, or coarse `--since <duration>` as needed; use `--tmux` (with optional `--session <NAME>`, `--no-attach`, `--tmux-bin <PATH>`, and `--service <SERVICE>`) to tail tracked service logs in local tmux panes, each titled with its service and job on the pane border (at most six panes per window; more services open windows `logs-2`, `logs-3`, ...). Session targets use tmux exact matching (`=NAME`), and inside an existing tmux client the dashboard is opened with `switch-client` instead of a nested attach. An existing session is reused only when hpc-compose opened it for the same job, services, and `--lines` with every pane still open; otherwise the command refuses and leaves it untouched. `--no-attach` prints the session name plus attach, detach, and kill commands. |
| `stats` | Report tracked runtime metrics, step stats, optional accounting, and run-level summaries | A finished job shows its summary and requested vs used resources; `-v` adds the host, the collectors, the last samples and the Slurm steps. Supports `--accounting`, `--summary` (time-weighted CPU/GPU utilization rollups, GPU energy totals, phase timings, telemetry uptime, and always-on `host.json` facts; totals carry their evidence class, `≥` for a lower bound), `--by-phase` (per-phase table with telemetry uptime, idle GPU time, energy, and a conservation check), `--window <start_unix>..<end_unix>` (clip the summary to a time window), `--include-annotations` (overlay recorded run annotations), `--html <FILE>` / `--svg <FILE>` (offline HTML report and SVG figure, see [offline HTML/SVG reports](runtime-observability.md#n-way-comparison-matrix--offline-htmlsvg-reports)), `--open` (render to `--html` or a private temp file and open in the default browser; `HPC_COMPOSE_BROWSER_BIN` overrides the launcher), `--receipt` / `--receipt-svg <FILE>` (terminal or thermal-printer SVG run receipt grouped as what ran, what it cost, how much was measured, and requested vs. used, with optional opt-in `--co2-g-per-kwh <G>`; `--receipt-layout <full\|summary>` chooses whether requested-vs-used, utilization details, and app metrics follow, default `full`, and `--receipt-backdrop <tinted\|transparent>` chooses what the SVG card sits on, default `tinted`), `--badge <FILE>` (Shields-style offline SVG summary badge), `--archive-root <DIR>`, `--format json`, `--format jsonl`, `--format csv`, and `--format markdown` (GitHub-Flavored Markdown run receipt for PRs and issues). |
| `diff` | Compare two tracked job submissions, an N-way matrix of several runs, or the current spec against a past run | Pairwise: two positional job ids, compact text by default, `--format json` for full detail, or `--format markdown` for GitHub-Flavored Markdown tables. N-way matrix: `--jobs a,b,c` compares an explicit list, showing one column per run, one row per differing config/resource/outcome field, plus measured telemetry rows (`metrics` section: `queue_wait_s`, `time_to_ready_s`, `wall_s`, `gpu_util_mean_pct`, `gpu_mem_peak_mib`, `idle_gpu_s`, `gpu_energy_j`, `gpu_energy_wh`, `observed_s`, `uncovered_s`) when telemetry is present; pick `--format text\|csv\|json\|markdown` (CSV emits `section,field,<job_id>...` for spreadsheets; matrix-only). With `--jobs`, `--by-phase` adds phase-aligned rows, `--factor <PATH>` names the setting under study, `--html <FILE>` / `--svg <FILE>` write the comparison report and figure, and `--open` launches the offline comparison report in the default browser; the verdict gives a 95 % confidence interval from 3 counted runs per level (the observed range with 2). Pre-submit: `--against-spec` compares the current compose file's effective config (interpolated and profile-merged) against the snapshot recorded on a tracked run (`--job-id <ID>`, default: the latest tracked run) in `text`, `json`, or `markdown`; `--fail-on-change` exits non-zero when anything differs. Supports `--archive-root <DIR>` for read-only offline replay. |
| `artifacts` | Export or verify tracked artifact bundles after a run | Use `--bundle <name>`, `--tarball`, `--sign` (`--sign-key`), `--verify <DIR>` (`--verify-key` / `--allowed-signers`), and `--remote[=<HOST>]` when needed. `--sign` writes detached OpenSSH `SSHSIG` signatures (`_hpc-compose/bundles/<name>.sigs/01-author-<fp16>.sshsig`, namespace `hpc-compose:artifact:v1`). |
| `pull` | Print the `rsync` command to copy a tracked job's artifacts to a laptop | Resolves the artifact payload directory (or the populated `export_dir` including tarballs and `.sha256` sidecars with `--exported`) from tracked state and prints an `rsync` line (with `ControlMaster` multiplexing so an OTP login node prompts once); `--into <DIR>` sets the local destination, `--remote[=<HOST>]` preserves the laptop's SSH destination and effective `HPC_COMPOSE_REMOTE_SSH_OPTS`/`ControlMaster` options, and `--format json` emits `{job_id, exported?, bundles, login_host, cluster_path, into, files, bytes, suggested_command, ssh_multiplex_hint}`. Read-only: copies nothing and opens no connection (other than resolving metadata over SSH when `--remote` is passed). |
| `cancel` | Stop the latest tracked job or an explicit job ID | Keeps metadata, logs and the runtime directory. With `--graceful`, the supervisor receives `<job>/control/stop.request` so it can finish cleanup, artifact collection and stage-out. Otherwise a Slurm cancellation calls `scancel`. [Check the version and job first](#stop-a-job-or-remove-tracked-state). |
| `restart` | Restart one or more running services inside an active allocation | Non-TUI counterpart to `watch`'s `r restart`: writes a file-based restart request under `<job>/control/restart/` (zero login-node daemon) so the in-allocation supervisor stops and relaunches the named `SERVICE`s (or `--all`). Pass `--wait` (with optional `--timeout`, default `30s`) to wait for the supervisor's acknowledgement file, or `--remote[=<HOST>]` to delegate over ControlMaster SSH. |
| `down` | Stop a tracked job, export artifacts, and remove tracked state | Destructive: deletes tracked metadata, logs, and the runtime root after exporting artifacts (skip with `--no-export`). Add `--graceful` to request file-based in-allocation shutdown (`stop.request`) and wait for supervisor `cleanup()` / artifact collection before auto-exporting and reaping metadata. Use `--purge-cache` for [verified generated images](files-and-directories.md#cleanup-scope) when the tracked snapshot identifies them. The prompt lists what will be deleted and its size. |
| `jobs` / `jobs list` | Scan the current repo tree or remote profiles for tracked runs | Start here when you need to rediscover an older run. Bare `jobs` is the same as `jobs list`. Pass `--lineage` to display parent-child resume/rerun edges, `--disk-usage` to include per-job tracked storage sizes, `--limit <N>` (default `20` in text output), `--all` (disable truncation), `--active` (non-terminal jobs only), `--archive-root <DIR>` (read archived runs offline), `--remote[=<HOST>]` to inspect one remote cluster, or `--all-profiles` to query every configured remote profile in `.hpc-compose/settings.toml` with explicit per-profile `ok` / `unreachable` / `version_skew` status. `--with-status` probes the scheduler once for all listed jobs and adds `attention`, `freshness`, and compact telemetry and per-service briefs (see [lifecycle events](json-output-stability.md#lifecycle-events-attention-and-2fa-polling)); `--mux-only` fails closed instead of opening a new SSH connection. |
| `jobs export` | Package finished runs into a folder or tarball you can share and replay offline | See [`jobs export` contents and options](#jobs-export-contents-and-options). |
| `jobs trends` | Plot a local chronological experiment ledger with sparklines and config deltas | Strictly local and read-only (never calls Slurm or SSH; works under `--offline`). Scans recent tracked runs (or `--archive-root <DIR>`) for wall time, GPU/CPU telemetry (with honest `≥` lower-bound energy indicators), `slurm.extract` / `$HPC_COMPOSE_APP_METRICS_FILE` application metrics, git commit SHAs, and redacted config deltas vs. the immediately preceding run. Supports `--since <DURATION\|DATE>` (e.g. `30d`, `2w`, `2026-12-01`), `--totals` (period totals for runs, allocated vs. used GPU-hours, and measured GPU energy with coverage), `--limit <N>` (default `12`), repeatable `--metric <NAME>`, `--all-kinds`, `--archive-root <DIR>`, and `--format text\|json\|csv\|markdown`. |
| `clean` | Remove old tracked job directories for one compose context | Use `--dry-run` first when you are unsure. Pass `--all` to remove all finished tracked jobs for the context regardless of age, or `--age <DAYS>` to limit by age. Add `--deep` to also report/reap orphaned per-job enroot runtime dirs under the active cache. |

Without `--job-id`, live `status`, `ps`, `stats` and single-run reports select the latest main submission for the first Compose file. `cancel` and `down` select its newest submission of any kind, including notebooks and one-off runs. An explicit job ID can select any kind. The confirmation prompt and action use the same job. If the identity of a running local supervisor cannot be verified, cancellation stops and keeps its tracked state.

Add `--remote[=<HOST>]` to `status`, `ps`, `stats`, `logs`, `events`, `diff`, `artifacts`, `pull`, `reach`, `restart`, `shell --service`, `watch`, `debug`, `cancel`, `down`, `jobs list`, `jobs export`, or `doctor cluster-report` to operate on the login node over SSH. With no value it uses the configured `login_host` from the active `--profile` or `[defaults]` (respecting per-profile `remote_dir` and `ssh_opts`); pass `user@host` to override. `diff --remote --against-spec` fetches the remote run's redacted config snapshot read-only over SSH (never rsyncing or clobbering the stage) and compares it against your local laptop edits. `reach --remote` resolves the compute node remotely and prints or opens the foreground `ssh -L` tunnel locally on your laptop. `shell --service --remote` allocates an interactive PTY (`ssh -t`) over the active ControlMaster socket. `pull --remote` forwards your laptop's SSH destination and `HPC_COMPOSE_REMOTE_SSH_OPTS` so the emitted `rsync` command works verbatim over the active single-OTP ControlMaster. `watch --remote` defaults to line mode over SSH; pass `--watch-mode tui` on an interactive terminal to open the alternate-screen TUI over an SSH PTY (`ssh -t`, preserving laptop-local command hints and glyph/color preferences). `cancel --remote` and `down --remote` ask for confirmation on your laptop, then forward `--yes`. `HPC_COMPOSE_PROFILE` and `HPC_COMPOSE_SETTINGS_FILE` do not cross SSH, so they are forwarded as `--profile` and `--settings-file`.

`logs` also takes the service positionally (`hpc-compose logs app --follow` is the same as `--service app`). In `hpc-compose`, `-f` always selects the compose file; use `--follow` to stream logs. `reach --local-port <PORT>` binds a different laptop-side port when the service port is already in use locally.

Pass `--archive-root <DIR>` to the read-only inspection commands (`status`, `ps`, `stats`, `logs`, `events`, `debug`, `watch`, `diff`, `jobs list`, `jobs trends`) to replay a moved or archived run directory offline without writing to disk or requiring live Slurm tools (`--offline --archive-root <DIR>` is supported); `jobs export --archive-root <DIR>` reads its source job records from such a directory. Mutating commands (`up`, `down`, `cancel`, `clean`, `artifacts`) intentionally do not accept `--archive-root`.

### `watch` options

On a non-interactive terminal, `watch` prints plain lines instead of the full-screen view.
[Watch services and logs](watch.md) is the walkthrough.

| Option | What it does |
| --- | --- |
| `--readonly` | Turns off the shortcuts that restart services or cancel the job. |
| `--glyphs <auto\|utf8\|ascii>` | Chooses the box-drawing characters. |
| `--notify[=auto\|osc\|bell\|off]` | Sends a terminal notification (OSC 777/9 or bell) when the job changes state. Also available as `up --notify` and through `HPC_COMPOSE_NOTIFY`. |
| `--archive-root <DIR> --replay` | Plays back a recorded run like a video recorder ([DVR](glossary.md#dvr)): `Space` plays or pauses, `←`/`→` or `[`/`]` step, `+`/`-` change the speed. |
| `--archive-root <DIR> --export-cast <FILE.cast>` | Writes the replay as an asciinema v2 screencast, without SSH or Slurm. The same input always gives the same bytes. Adjust it with `--cast-speed`, `--cast-cols` and `--cast-rows`. |
| `--no-receipt` | Leaves out the run receipt at the end (`--quiet` does too). |

The final summary names the failed service, the likely cause and a fix. Once the
job has completed or failed, a short run receipt follows, with the
`stats --receipt` command for the full one.

### `jobs export` contents and options

Choose the runs with `--job-id` or `--jobs a,b` and the destination with
`--out <DIR>`. The command checks that the finished bundle can be replayed with
`--archive-root`. [Export results](export-results.md) covers your own output files.

**Included:**

- the redacted job record, `host.json`, `state.json`, `events.jsonl` and `metrics/`
- `bundle-receipt.json` and `redaction-report.json`, which state what was packed and what was removed
- `provenance-statement.json`, a [provenance statement](glossary.md#provenance-statement) (in-toto Statement v1 / SLSA Provenance v1)
- `SHA256SUMS`, the checksums of the bundle's files

**Left out**, because they can contain private data:

- the submitted scripts (`bundle-receipt.json` keeps only the recorded `script_sha256`) and notebook logs, see [comparing and sharing runs](secrets.md#comparing-and-sharing-runs)
- `metrics/diagnostics/**`, `gpu_processes.jsonl`, `phases/`, `control/` and `.env`
- service logs, artifacts and `annotations.jsonl`, unless you add `--include-logs`, `--include-artifacts` or `--include-annotations` (notebook logs always stay out)

**Optional extras:**

| Option | What it adds |
| --- | --- |
| `--report` | `report.html`, with a Provenance & Chain of Custody panel |
| `--badge` | `badge.svg`, a summary badge |
| `--ro-crate` | [RO-Crate](glossary.md#ro-crate) metadata (Workflow Run RO-Crate 0.5) |
| `--tarball` | A `.tar.gz` copy of the bundle |
| `--sign` | [SSHSIG](glossary.md#sshsig) signatures in `SIGNATURES/` (`hpc-compose:bundle:v1`), and `<out>.tar.gz.sha256.sshsig` for a tarball (`hpc-compose:tarball:v1`) |

`--sign` uses the key from `--sign-key`. Without it, the command looks for a key in
`[defaults.trust].signing_key`, `HPC_COMPOSE_SIGNING_KEY`, `git config user.signingkey`,
`ssh-agent` and `~/.ssh/id_ed25519`.

**Verify a bundle** offline with `--verify <DIR_OR_TARBALL>`; `--out` is not needed.
Add `--verify-key <PUB>` or `--allowed-signers <FILE>` to check who signed it. The
check then fails unless the signature matches. Without either option, existing
signatures are reported as `PRESENT BUT UNVERIFIED`.

### Find and inspect a run

Find the job ID and check the scheduler and service states. These snapshots
can query Slurm. Use `--job-id` to inspect a particular job.

```bash
hpc-compose jobs list
hpc-compose status -f compose.yaml --format json
hpc-compose ps -f compose.yaml
```

| What you need | Command or options |
| --- | --- |
| Array tasks | `status --array` or `status --job-id 12345_7 --array` |
| An ongoing view | `watch --watch-mode line` for text or `watch --hold-on-exit always` to keep the final screen open |
| Lifecycle events | `events --since 0 --format json` |
| Log lines containing errors | `logs --grep 'error\|oom' --since 30m` |
| Raw metrics or accounting | `stats --format jsonl` or `stats --accounting --format csv` |
| Two runs or a matrix | `diff 12345 12346` or `diff --jobs 12345,12346,12347 --format json` |
| Changes to your current file | `diff --against-spec --job-id 12345` |
| Scheduler status for listed jobs | `jobs list --with-status --format json` |

Use your job IDs in place of these examples. For full walkthroughs, see
[watch a job](watch.md) and [compare runs](compare-runs.md).

**Remote profiles.** This contacts the configured clusters using existing
SSH connections. `--mux-only` prevents opening a new connection.

```bash
hpc-compose jobs list --all-profiles --with-status --mux-only --format json
```

**Diagnostics can include sensitive log lines.** Start with the tracked
run and scheduler state.

```bash
hpc-compose debug -f compose.yaml
```

To repeat the prerequisite checks too, add `--preflight`. This can create
the cache directory and write a temporary test file. It submits no job.

```bash
hpc-compose debug -f compose.yaml --preflight
```

Read the events and diagnostics from an
[exported bundle](artifacts-and-resume.md#provenance-lineage-and-publish-safe-run-bundles)
offline. Review log excerpts before sharing them.

```bash
hpc-compose --offline events --archive-root ./bundle --format json
hpc-compose --offline debug --archive-root ./bundle --format json
```

**Writes an artifact archive.** Export the latest job's `checkpoints`
bundle as a tarball. See [export results](export-results.md) for how
to find and verify it.

```bash
hpc-compose artifacts --tarball \
  --bundle checkpoints \
  -f compose.yaml
```

**Check for changes before a CI submission.** This check alone submits
nothing. `--fail-on-change` exits nonzero if the effective configuration
differs from the latest tracked run.

```bash
hpc-compose diff --against-spec --fail-on-change -f compose.yaml
```

If your CI workflow should [submit the job](#submit-your-application), run
`up` in a separate step only after this check succeeds. Use the same file
and profile for both steps.

### Stop a job or remove tracked state

`cancel` keeps logs and job records; `down` deletes them. See
[Stop a job: `cancel` or `down`](runbook.md#cancel-or-down) for the full comparison,
and confirm which job you intend to stop.

**Stop and keep records.** Request a graceful stop and allow up to 60
seconds for teardown.

```bash
hpc-compose cancel --graceful \
  --timeout 60s -f compose.yaml
```

**Stops the job and deletes its tracked state.** After the graceful stop, `down`
exports configured artifacts and removes the job's record, logs, and runtime
directory:

```bash
hpc-compose down --graceful \
  --timeout 60s -f compose.yaml
```

Without `--job-id`, `cancel` and `down` name the latest tracked job and ask
before acting. A tracked `--job-id` can skip the prompt. Remote
stops, unknown IDs and `down --purge-cache` still require confirmation.

**Preview cleanup.** Check which records and per-job directories are older
than seven days. Omit `--deep` to leave orphaned runtime directories out
of the selection.

```bash
hpc-compose clean --dry-run --deep \
  --age 7 --disk-usage \
  -f compose.yaml
```

**Delete the selected records and directories.** Review the preview first.

```bash
hpc-compose clean --deep --age 7 \
  -f compose.yaml
```

`clean` lists what it deletes and asks for confirmation. Use `--yes` in a
non-interactive shell only after reviewing the same selection.

## Remote ControlMaster sessions

Manage the local SSH ControlMaster session reused by `--remote` without unexpected 2FA prompts:

| Command | Purpose | Notes |
| --- | --- | --- |
| `remote status` | Zero-packet local socket check | `--remote=<host>` / `--all-profiles`, `--format json`; reports `authenticated` or `auth_required`. |
| `remote login` | Open/reuse `ssh -MNf` master | Removes stale socket files so one OTP prompt authenticates cleanly. |
| `remote logout` | Close master (`ssh -O exit`) | `--remote=<host>` / `--all-profiles`; idempotent when closed. |

## Cache maintenance

> **Preview before pruning.** `cache prune --dry-run` lists the exact
> entries and total size without deleting anything. Omitting the flag
> requests deletion.

| Command | Use it for | Notes |
| --- | --- | --- |
| `cache list` | Inspect cached image artifacts and staged dataset/model entries | Works without a compose file. |
| `cache inspect` | Show cache reuse expectations for the current plan | Supports `--service <name>` for one service. |
| `cache prune` | Remove old or unused cache entries | Covers image artifacts and staged dataset/model entries; `--age` and `--all-unused` are mutually exclusive. `--dry-run` previews the exact entries and total size without deleting; the confirmation prompt shows the same preview. |
| `cache sign` | Sign a `.sqsh` or `.sif` container image with a detached `SSHSIG` sidecar | Writes `<image>.sshsig` in namespace `hpc-compose:container:v1` using `--sign-key` or smart SSH key discovery so `runtime.verify` can verify the image offline. |

Inspect the configured cache. Replace `app` with your service name.

```bash
hpc-compose cache list
hpc-compose cache inspect -f compose.yaml --service app
```

Set `CACHE_DIR` to the shared cache you want to inspect. Preview the
selection without deleting files.

```bash
hpc-compose cache prune --dry-run \
  --age 7 \
  --cache-dir "${CACHE_DIR:?Set CACHE_DIR to your shared cache}"
```

**Deletes cache entries** older than 7 days from that directory, after the same
preview and a confirmation prompt:

```bash
hpc-compose cache prune --age 7 \
  --cache-dir "${CACHE_DIR:?Set CACHE_DIR to your shared cache}"
```

**Deletes cache entries the current plan does not reference**, including
entries other projects may still use in a shared cache:

```bash
hpc-compose cache prune \
  --all-unused -f compose.yaml
```

In a non-interactive shell `cache prune` refuses without `--yes`; add it only
to a command whose `--dry-run` output you reviewed.

## Workspace lifecycle

Drive the site's hpc-workspace (`ws_*`) tools for the workspace configured in settings; see [Cluster workspaces](workspaces.md) for the settings block and state file.

| Command | Use it for | Notes |
| --- | --- | --- |
| `workspace status` | Show the configured workspace's path, remaining lifetime, and available extensions | Read-only; refreshes `.hpc-compose/workspace-state.toml`. |
| `workspace allocate` | Create the workspace when it does not exist yet | Idempotent: an existing workspace is reported as already allocated. `--duration-days <DAYS>` overrides the settings `duration_days` (default 30). |
| `workspace extend` | Renew the workspace's lifetime | `--days <DAYS>` overrides the settings `duration_days` (default 30). |
| `workspace release` | Free the workspace and everything inside it | Destructive: prompts unless `--yes`; refuses while tracked jobs keep cache or runtime state under the workspace. |

The `ws_*` executables resolve from `PATH` and can be overridden per invocation with `--ws-find-bin`, `--ws-allocate-bin`, `--ws-extend-bin`, `--ws-release-bin`, and `--ws-list-bin`.

Read the workspace state (changes nothing on the site):

```bash
hpc-compose workspace status --format json
```

**Creates an expiring directory** for 60 days when the workspace does not exist
yet:

```bash
hpc-compose workspace allocate \
  --duration-days 60
```

**Uses one of the site's limited extensions** to renew the workspace for 30
days:

```bash
hpc-compose workspace extend \
  --days 30
```

**Frees the workspace and everything stored in it.** `release` names the
workspace and path and asks first; in a non-interactive shell it refuses without
`--yes`:

```bash
hpc-compose workspace release
```

## Related Docs

- [YAML fields](spec-reference.md)
- [Glossary](glossary.md)
- [Full example files](example-source.md)
- [Roadmap](roadmap.md)
- [Submit a job](runbook.md)
