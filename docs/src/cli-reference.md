# CLI Reference

This page maps the public `hpc-compose` CLI by workflow. Use [Quickstart](quickstart.md) for the shortest install-and-run path, [Runbook](runbook.md) for real-cluster operations, and [Spec Reference](spec-reference.md) for YAML field behavior.

## Command Index

Jump to the section that documents each command group:

| Commands | Section |
| --- | --- |
| `new` / `init`, `examples`, `docs`, `evolve`, `setup`, `context`, `lsp`, `completions` | [Authoring and Setup](#authoring-and-setup) |
| `--profile`, `--settings-file`, `setup`, `context`, `validate --strict-env`, `lint`, `lsp`, `schema`, `feedback` | [Settings-aware commands](#settings-aware-commands) |
| `plan`, `validate`, `lint`, `lsp`, `config`, `schema`, `inspect`, `preflight`, `doctor`, `weather`, `prepare`, `render`, `explain`, `up`, `test`, `dev`, `tmux`, `germinate`, `sweep`, `when`, `alloc`, `run`, `shell`, `notebook` | [Plan and Run](#plan-and-run) |
| `lint` finding codes (`AP-*`, legacy `HPC001`-`HPC900`) | [Lint Rules](lint-rules.md) |
| `debug`, `status`, `ps`, `watch`, `replay`, `checkpoints`, `logs`, `inspect --rightsize`, `stats`, `score`, `diff`, `artifacts`, `reach`, `pull`, `experiment`, `cancel`, `down`, `jobs`, `clean`, `rendezvous` | [Tracked Runtime](#tracked-runtime) |
| `cache list`, `cache inspect`, `cache prune` | [Cache Maintenance](#cache-maintenance) |
| `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` | [Workspace Lifecycle](#workspace-lifecycle) |
| `--<tool>-bin` overrides | [Tool overrides](#tool-overrides) |

## Manual Pages

Every command also ships a Unix man page, generated from the same definitions as this reference:

```bash
man hpc-compose
man hpc-compose-up
man hpc-compose-checkpoints
man hpc-compose-sweep-submit
```

Release archives install them under `share/man/man1/`. From a source checkout, regenerate them with `cargo run --features manpage-bin --bin gen-manpages`.

## Common Flags

| Flag | Use it for | Notes |
| --- | --- | --- |
| `--profile <NAME>` | Select a profile from the project-local settings file | Applies to every command. |
| `--settings-file <PATH>` | Use an explicit settings file | Bypasses upward discovery of `.hpc-compose/settings.toml`. |
| `-f`, `--file <FILE>` | Select the compose file on compose-aware commands | When omitted, `hpc-compose` uses the active context compose file or falls back to `compose.yaml`. |
| `--color auto\|always\|never` | Control ANSI color output | Use `--color never` for logs, CI captures, or assistive tooling that should receive plain text. |
| `--quiet` | Suppress non-essential progress labels | Useful when a wrapper only needs command output and errors. |
| `--offline` | Forbid SSH, remote delegation, Slurm scheduler contact, submissions, allocations, and cancels | Static authoring commands still work. External/scheduler paths fail before tool invocation; explicit dry-run previews such as `up --dry-run`, `up --remote --dry-run`, `notebook --dry-run`, `germinate --dry-run`, and `sweep submit --dry-run` remain local previews. |
| `--format json` | Machine-readable output | Preferred on non-streaming commands. |

Use `--color auto|always|never` to select color behavior explicitly.

### Color environment variables

When `--color auto` (the default) is in effect, `hpc-compose` honors the
`NO_COLOR` and [CLICOLORS](https://bixense.com/clicolors/) conventions.
`--color always` or `--color never` always wins over every
environment variable below. The `auto` policy resolves in this precedence order
(highest first):

| # | Signal | Effect |
| --- | --- | --- |
| 1 | `NO_COLOR` set (any value) | Color off. Wins over `CLICOLOR_FORCE`: a color-off signal dominates a color-on one. |
| 2 | `CLICOLOR_FORCE` set to a value other than `0` | Color on, even when the stream is not a terminal and even under `TERM=dumb`. |
| 3 | `TERM=dumb` | Color off. |
| 4 | Stream is not a terminal | Color off. |
| 5 | `CLICOLOR=0` | Color off on a terminal. |
| 6 | Otherwise (a terminal; `CLICOLOR` unset or non-zero) | Color on. |

The CLICOLORS spec predates `NO_COLOR` and does not itself mention it; letting
`NO_COLOR` win the `NO_COLOR` vs `CLICOLOR_FORCE` conflict follows no-color.org
and common practice.

## Authoring and Setup

| Command | Use it for | Notes |
| --- | --- | --- |
| `new` (alias: `init`) | Generate a starter compose file from a built-in template | Use `--list-templates` and `--describe-template <name>` to inspect templates before writing a file. `--cache-dir` is optional and writes an explicit `x-slurm.cache_dir`. |
| `examples` | Search and recommend shipped examples and starter templates | Use `examples recommend` for a no-Slurm starting-point chooser, `examples list` or `examples search` to browse, and `examples coverage` to generate the docs coverage table. |
| `docs` | Search the bundled manual offline | Static-safe lookup for SSH login nodes and agent workflows. Searches the shipped mdBook pages without resolving settings, opening a browser, contacting the network, or touching Slurm. Use `--format json` for machine-readable ranked matches. |
| `evolve` | Learn spec features through a progressive valid-spec tutorial | Use `--list-lessons`, `--describe-lesson <id>`, and `--until <step>` to inspect or stop at a lesson step. `--format json` requires `--yes`. |
| `setup` | Create or update the project-local settings file | Records compose path, env files, env vars, binary overrides, and an optional profile cache default. |
| `context` | Print the resolved execution context | Shows the selected profile, binaries, interpolation vars, runtime paths, and value sources. |
| `lsp` | Run the diagnostics-only stdio Language Server | Static-safe semantic diagnostics for editor or agent authoring loops. It accepts full-document `file://` YAML buffers, reuses parser/validator/planner/lint semantics, and publishes `Diagnostic.data.field` plus `Diagnostic.data.recommendation`. |
| `completions` | Generate shell completion scripts | Bash, Zsh, and Fish include live local values for service names, resource profiles, partitions/QOS, tracked job ids, sweep ids, tags, and artifact bundles. PowerShell and Elvish use static command/flag completions from Clap. |

```bash
hpc-compose new --list-templates
hpc-compose new --describe-template minimal-batch
hpc-compose new --template minimal-batch --name my-app --output compose.yaml
hpc-compose new --template minimal-batch --name my-app --cache-dir '<shared-cache-dir>' --output compose.yaml
hpc-compose examples list
hpc-compose examples list --tag mpi --format json
hpc-compose examples search 'vllm worker'
hpc-compose examples recommend 'multi-node training' --tag gpu
hpc-compose examples recommend --format json
hpc-compose examples coverage --format markdown
hpc-compose docs cache dir
hpc-compose docs 'readiness never passes'
hpc-compose docs x-slurm.cache_dir --format json
hpc-compose evolve --list-lessons
hpc-compose evolve --describe-lesson progressive-complexity
hpc-compose evolve --output compose.yaml --name my-app
hpc-compose evolve --yes --until readiness --format json
hpc-compose setup
hpc-compose setup --profile-name dev --cache-dir '<shared-cache-dir>' --default-profile dev --non-interactive
hpc-compose context --format json
hpc-compose context --show-values --format json
hpc-compose lsp
hpc-compose lsp --strict-env
hpc-compose completions zsh
```

### `evolve` Options

`evolve` is authoring-only: it validates and writes candidate specs but does not prepare images, run preflight, or submit jobs. The default lesson is `progressive-complexity`, with steps `minimal`, `second-service`, `readiness`, `failure-policy`, and `multi-node-placement`.

- `--list-lessons` prints shipped lessons.
- `--describe-lesson <LESSON>` prints lesson steps and concepts.
- `--lesson <LESSON>` selects the lesson to run.
- `--until <STEP>` stops after a step id such as `readiness`.
- `--yes` accepts steps noninteractively.
- `--format json` is available for list/describe and for `--yes` runs.
- `--force` allows overwriting the output file.

## Settings-aware commands

Use these commands and global flags when you want the project-local settings file (`.hpc-compose/settings.toml`) to remember compose path, env files, env vars, and binary overrides. The YAML these commands operate on is documented in [Spec Reference](spec-reference.md).

| Command or flag | Purpose | Notes |
| --- | --- | --- |
| `-v`, `--verbose` | Increase diagnostic verbosity | Global flag; repeat as `-vv` for debug-level logs unless `RUST_LOG` is set. Existing `plan --verbose` and `inspect --verbose` usage continues to work through this global flag. |
| `--debug` | Enable debug diagnostics | Global flag; shorthand for debug-level logging. `RUST_LOG` wins when present. |
| `--profile <NAME>` | Select the profile from settings | Global flag; applies to every subcommand. |
| `--settings-file <PATH>` | Use an explicit settings file | Global flag; bypasses upward auto-discovery of `.hpc-compose/settings.toml`. |
| `hpc-compose setup` | Create or update the project-local settings file | Interactive by default; supports `--non-interactive` with `--profile-name`, `--compose-file`, `--env-file`, `--env`, `--binary`, `--cache-dir`, and `--default-profile`. `--login-host <host>` and `--login-user <user>` persist the `up --remote` SSH destination onto the selected profile (`[profiles.<name>]`). |
| `hpc-compose context` | Print fully resolved execution context | Shows selected settings/profile, compose path, binaries, referenced interpolation vars, runtime paths, and value sources; supports `--format json`. Sensitive-looking interpolation values are redacted unless `--show-values` is passed. |
| `hpc-compose feedback` | Prepare a local feedback report | Prints version, OS/arch, build metadata, selected feedback kind, and a GitHub issue URL. It does not send telemetry, open a browser, contact GitHub, or perform a version ping. |
| `hpc-compose validate --strict-env` | Fail when interpolation fell back to defaults | Detects when `${VAR:-...}` or `${VAR-...}` consumed fallback values because `VAR` was missing, following resolved `extends` and only fields the typed loader actually interpolates. |
| `hpc-compose lint` | Run opinionated authoring checks | Builds on validation and planning, then reports stable finding codes for risky dependencies, declared resource requests, thread settings, memory, and shared-write patterns. Use `--verbose` or `--format json` for analysis limitations. Auto-fixable findings can be applied with `--fix` (preview with `--fix --dry-run`). See [Lint rules](#lint-rules). |
| `hpc-compose lsp` | Serve semantic authoring diagnostics over stdio | Uses the same settings/profile resolution as static commands and diagnoses open editor buffers without saving first. Add `--strict-env` to match `validate --strict-env`. |
| `hpc-compose schema` | Print the checked-in JSON Schema | Useful for editor integration and authoring tools. Defaults to the compose schema; pass `--kind settings` to print the `settings.toml` authoring schema. Rust validation and `hpc-compose lsp` remain the semantic source of truth. |

### `lsp` Agent Usage

Agents can run `hpc-compose lsp` as a stdio JSON-RPC process. The transcript
below omits `Content-Length` headers and most `initialize` fields for brevity:

```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"capabilities":{}}}
{"jsonrpc":"2.0","method":"textDocument/didOpen","params":{"textDocument":{"uri":"file:///work/compose.yaml","languageId":"yaml","version":1,"text":"services:\n  app:\n    image: alpine:3.20\n    ports: []\n"}}}
{"jsonrpc":"2.0","method":"textDocument/publishDiagnostics","params":{"uri":"file:///work/compose.yaml","diagnostics":[{"source":"hpc-compose","code":"hpc_compose::spec::unsupported_key","message":"service 'app' uses unsupported key 'ports'","data":{"field":"services.app.ports","recommendation":"ports are not supported; use host-network semantics and explicit readiness checks"}}]}}
{"jsonrpc":"2.0","id":2,"method":"shutdown","params":null}
```

`RUST_LOG` is honored by the internal tracing subscriber and takes precedence over the default filters selected by `-v`/`--debug`. User-facing warnings are still written through hpc-compose's diagnostic notice channel; when a command writes machine-readable JSON to stdout, warnings on stderr are emitted as one JSON object per line using the checked-in `diagnostic-notice` output schema.

Editor diagnostics include the underlying parser reason and available recovery
guidance in their visible message. Agents can also read the unchanged
`Diagnostic.data.field` and `Diagnostic.data.recommendation` fields. Ranges use
LSP's default UTF-16 positions, including lines containing emoji.

## Plan and Run

| Command | Use it for | Notes |
| --- | --- | --- |
| `plan` | Validate and preview the static runtime plan | Recommended before every first run. `--show-script` prints the generated launcher to stdout without writing a file (add `--annotate` to interleave provenance comments mapping script lines back to spec fields); `--explain` adds actionable cache, resume, preflight, and next-command hints. |
| `validate` | Check YAML shape and field validation | Add `--strict-env` when interpolation fallbacks should fail. |
| `lint` | Run stricter opinionated static checks | Flags risky-but-valid specs such as weak dependency readiness, unusual memory/CPU ratios, ignored services that can write shared paths, node-local cache or volume paths, and implicit `depends_on` conditions. Warnings fail by default; add `--allow-warnings` to make warning-only results successful. Pass `--fix` to apply auto-fixable findings in place (preview with `--fix --dry-run`). |
| `scan` | Check plain Slurm scripts for catalog anti-patterns | Reads batch scripts (with `#SBATCH` lines) or driver scripts that submit and watch jobs, and reports catalog findings with their line (`--kind auto\|batch\|driver`). The scripts are read, never run. Specs do not need it: `lint` runs the same analysis over their command, setup, hook and prepare text. JSON gives every checked rule's outcome per script: `detected`, `not_detected`, or `undetermined` when the script runs code the scan does not read (a sourced file other than an environment activation, `eval`, a wrapper script, a command in a variable, or, for rules about the launched program, an interpreted program such as `python train.py`) that could hold what the rule looks for or bring in the problem. Script templates (placeholders such as `<%= %>`, `{{ }}`) leave their directive rules undetermined. `--select`/`--ignore` work as in `lint`. |
| `lsp` | Publish editor/agent diagnostics over stdio | Diagnostics-only Language Server. It advertises full-document text sync, handles open/change/save/close, and clears diagnostics when documents are valid or closed. No hover, completion, code actions, editor extension, Slurm, SSH, network, prepare, or render side effects. |
| `config` | Show the fully interpolated effective config | Use `--format json` when you need stable machine-readable snapshots or resume diffs. `config --variables` reports only interpolation variables referenced by the compose file and redacts sensitive-looking names unless `--show-values` is passed. |
| `schema` | Print the checked-in JSON Schema | Use it for editor integration and authoring tools. Defaults to the compose schema; pass `--kind settings` for the `settings.toml` authoring schema. The compose schema is also published with the docs site for YAML Language Server and SchemaStore consumption. JSON Schema remains useful for shape and key completion; `hpc-compose lsp` provides real semantic diagnostics from Rust validation, planning, lint rules, and cluster-profile warnings. |
| `inspect` | View the normalized runtime plan | `--verbose` shows resolved argv and final mount mappings with secret values redacted. Add `--dependencies` for a service DAG in text, DOT, or JSON form. |
| `preflight` | Check static findings, host and cluster prerequisites | Includes the shared static checks and recognized `SBATCH_*` resource overrides from the submission environment. Use `--strict` when warnings should block a later run; analysis limitations do not fail the command. Add `--fs-probes` on a Slurm login node to submit a tiny active shared-filesystem probe; accepted probes are tracked by job ID and canceled through `scancel` if the client deadline expires. |
| `doctor cluster-report` | Generate a best-effort cluster capability profile | Writes `.hpc-compose/cluster.toml` by default; use `--out -` to print the TOML profile. |
| `doctor readiness` | Explain or run one service readiness probe from the current host | Does not start services or submit jobs. Use `--run` only against an already reachable endpoint, tracked log, tunnel, or login-node-visible service. |
| `doctor mpi-smoke` | Render or run a small MPI probe for one service | Reports requested/advertised MPI types, MPI profile metadata, discovered MPI installs, host MPI binds/env, and rendered `srun`; add `--submit` to consume a Slurm allocation. |
| `doctor fabric-smoke` | Render or run MPI/NCCL/UCX/OFI smoke probes for one MPI service | Use `--checks auto` or a comma-separated list such as `mpi,nccl`; render-only by default, `--submit` consumes a Slurm allocation. |
| `weather` | Show advisory live cluster conditions | One-shot dashboard from `sinfo`, `squeue`, optional `sshare`, and optional `sprio`; does not reserve resources or change submission behavior. |
| `prepare` | Import images and build prepared runtime artifacts | Use `--force-rebuild` when the base image or prepare inputs changed. |
| `render` | Write the generated launcher script without submitting | Good for reviewing the final batch script. `--annotate` interleaves provenance comments (`# <- x-slurm.mem`) mapping script lines back to spec fields; annotations are preview-only and never appear in submitted scripts. |
| `explain` | Map spec fields to generated script lines and back | Static-safe. `--field x-slurm.time` lists the script lines a field produced (prefix matching allowed), `--line N` names the field behind a line, bare `explain` prints the full provenance map. Line numbers match the `render` / `plan --show-script` preview, not a submitted `.sbatch`; echoed lines are secret-redacted. |
| `up` | Run the one-command launch/watch/logs workflow | Preferred normal run on a real cluster. Uses a spec-scoped `.hpc-compose/locks/*.up.lock` to prevent concurrent `up` races. |
| `test` | Smoke-test a finite spec end to end | Requires explicit `--local` or `--submit`; every service must start, pass configured readiness, and complete successfully. |
| `dev` | Run local hot-reload mode | Watches bind-mounted source directories and restarts affected services through the local supervisor. |
| `tmux` | Open a multi-pane local service log dashboard | Tails one tracked local service log per pane; tmux does not own service processes. |
| `germinate` | Submit a short canary (default one minute) and recommend resource settings | Writes `latest-canary.json`, keeps normal `latest.json` untouched, and prints a manual YAML patch. |
| `sweep submit` | Submit many independent trials from a top-level `sweep` block | Each trial is a tracked Slurm allocation. Use `--dry-run` first and `--max-trials` for intentional fanout above 100. |
| `when` | Submit after cluster conditions are met | Prepares and renders now, then monitors typed conditions such as idle nodes, prior job completion, or a local time window before calling `sbatch`. |
| `alloc` | Open an interactive Slurm allocation for iterative service runs | Uses top-level `x-slurm` allocation settings, exports `HPC_COMPOSE_*`, and lets `run SERVICE -- CMD` reuse the active allocation. |
| `run` | Launch a one-off command | Service mode uses an existing compose service. Image mode uses `--image IMAGE -- CMD` and builds an ephemeral one-service plan. |
| `shell` | Open an interactive Pyxis shell | Thin wrapper around `srun --pty --container-image=<image> bash -l`. |
| `notebook` | Launch a tracked JupyterLab or VS Code notebook server | Submits a single-service Slurm job (or `--local`), waits for readiness, and prints the connection URL plus an SSH tunnel hint for Jupyter. `--format json` emits `{url, tunnel_hint, compute_node, login_host, job_id, next_commands}` as a single object. Set `login_host` in settings so the tunnel names your real SSH login host. Stop with `hpc-compose cancel`. |

```bash
hpc-compose plan -f compose.yaml
hpc-compose plan --explain -f compose.yaml
hpc-compose plan --show-script -f compose.yaml
hpc-compose plan --show-script --annotate -f compose.yaml
hpc-compose validate -f compose.yaml
hpc-compose lint -f compose.yaml
hpc-compose lint -f compose.yaml --allow-warnings
hpc-compose lint -f compose.yaml --fix
hpc-compose lint -f compose.yaml --fix --dry-run
hpc-compose lint -f compose.yaml --format json
hpc-compose lsp
hpc-compose lsp --strict-env
hpc-compose config -f compose.yaml
hpc-compose config -f compose.yaml --variables
hpc-compose schema > hpc-compose.schema.json
hpc-compose inspect --verbose -f compose.yaml
hpc-compose inspect --dependencies -f compose.yaml
hpc-compose inspect --dependencies --dependencies-format dot -f compose.yaml
hpc-compose preflight -f compose.yaml
hpc-compose preflight -f compose.yaml --fs-probes
hpc-compose doctor cluster-report
hpc-compose doctor readiness -f compose.yaml --service api
hpc-compose doctor readiness -f compose.yaml --service api --run
hpc-compose doctor readiness -f compose.yaml --service api --run --log-file .hpc-compose/<job-id>/logs/api.log
hpc-compose doctor mpi-smoke -f compose.yaml --service trainer --script-out mpi-smoke.sbatch
hpc-compose doctor mpi-smoke -f compose.yaml --service trainer --submit
hpc-compose doctor fabric-smoke -f compose.yaml --service trainer --checks auto --script-out fabric-smoke.sbatch
hpc-compose doctor fabric-smoke -f compose.yaml --service trainer --checks mpi,nccl --submit
hpc-compose weather
hpc-compose weather --format json
hpc-compose prepare -f compose.yaml
hpc-compose render -f compose.yaml --output job.sbatch
hpc-compose render -f compose.yaml --annotate
hpc-compose explain -f compose.yaml
hpc-compose explain -f compose.yaml --field x-slurm.time
hpc-compose explain -f compose.yaml --line 42
hpc-compose explain -f compose.yaml --format json
hpc-compose up -f compose.yaml
hpc-compose up --hold-on-exit always -f compose.yaml
hpc-compose up --watch-queue --queue-warn-after 15m -f compose.yaml
hpc-compose up --detach --format json -f compose.yaml
hpc-compose up --detach --format json --print-endpoints -f compose.yaml
hpc-compose test --local -f compose.yaml
hpc-compose test --submit --time 00:01:00 -f compose.yaml
hpc-compose dev -f examples/dev-python-app.yaml
hpc-compose tmux -f examples/dev-python-app.yaml --no-attach
hpc-compose germinate -f compose.yaml
hpc-compose germinate -f compose.yaml --format json
hpc-compose germinate -f compose.yaml --dry-run --script-out canary.sbatch
hpc-compose sweep submit -f compose.yaml --dry-run
hpc-compose sweep submit -f compose.yaml --max-trials 200
hpc-compose sweep submit -f compose.yaml --resume
hpc-compose sweep submit -f compose.yaml --resume --sweep-id sweep-1700000000-1234 --dry-run
hpc-compose sweep results -f compose.yaml --format csv > runs.csv
hpc-compose sweep results -f compose.yaml --include score,energy --format json
hpc-compose score --sweep sweep-1700000000-1234 -f compose.yaml --format json
hpc-compose stats --sweep sweep-1700000000-1234 -f compose.yaml --format json
hpc-compose sweep status -f compose.yaml --format json
hpc-compose sweep list -f compose.yaml
hpc-compose when -f compose.yaml --partition gpu8 --free-nodes 4
hpc-compose when -f compose.yaml --after-job 12345
hpc-compose when -f compose.yaml --between 22:00-06:00
hpc-compose when --detach --format json -f compose.yaml --partition gpu8 --free-nodes 4
hpc-compose alloc -f compose.yaml
hpc-compose run app -- python -m smoke_test
hpc-compose run --image docker://python:3.12 --resources cpu-small -- python -V
hpc-compose shell --image docker://ubuntu:24.04
hpc-compose notebook --kind jupyter --gpus 1 --volume ./project:/workspace
hpc-compose notebook --kind vscode --image ghcr.io/example/code:1 --gpus 1
hpc-compose notebook --local --kind jupyter
hpc-compose notebook --kind jupyter --format json
```

### Lint rules

`hpc-compose lint` emits stable finding codes after validation and planning succeed. Warning-level findings fail the command by default; pass `--allow-warnings` to downgrade them to advisory so a warning-only run still succeeds.

Finding codes are entries of the Slurm job-script anti-pattern catalog, for
example `AP-F25`; the earlier `HPC` codes remain valid as aliases. Each finding
names its catalog entry, failure mechanism, consequences, best practice and
benign cases. [Lint Rules](lint-rules.md) lists every rule with its trigger,
recommendation, and the commands that report it.

#### Rule selection

Select rules ruff-style in the `[lint]` table of `.hpc-compose/settings.toml`
or with `lint --select`/`--ignore` (comma-separated). A selector names a catalog
entry (`AP-C03`), a mechanism node (`M1`, `M1.2`, `M1.2.4`), a script element
(`AP-B`), a consequence (`F1`–`F8`), a detectability tier (`T1`–`T5`), a legacy
code (`HPC009`) or `ALL`. The most specific matching selector decides; on a tie,
an ignore wins. `--select` replaces `select`, and `--ignore` adds to `ignore`.
The language server, `preflight`, and the static notices that launch and
submit commands print apply the same settings. A finding raised to `error`
blocks preflight, and with it the launch.

```toml
[lint]
select = ["ALL"]                 # the default
ignore = ["AP-C03", "M6.2"]
extend_select = []

[lint.severity]
"AP-B06" = "error"

[lint.per_service_ignores]
sidecar = ["AP-D29"]
```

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
  "rule": "AP-D22",
  "service": "worker",
  "field": "services.worker.x-slurm.ntasks",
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

See the [static checks example](examples.md#static-checks-example) for a small
spec with explicit CPU requests and a completion dependency.

#### Auto-fixable findings

`hpc-compose lint --fix` applies every fixable finding directly to the compose file. Today only leaf-local `HPC006` findings (implicit `depends_on` conditions) are auto-fixable, because the rewrite is deterministic and semantics-preserving: the implicit `service_started` default is written out verbatim. Each proposed rewrite and the combined result are resolved in memory before preview or writing; dependency names and conditions must remain unchanged. Inherited `HPC006` findings remain advisory and have no `fix` metadata in JSON output; change their source file directly. A leaf list is also advisory when converting it to mapping form would drop merged dependencies or restore dependencies from an inherited mapping that the list currently overrides.

```bash
hpc-compose lint -f compose.yaml --fix --dry-run   # preview the diff
hpc-compose lint -f compose.yaml --fix              # apply in place
```

The rewriter edits only the located `depends_on` block; comments, blank lines, and author formatting elsewhere are preserved byte-for-byte. A safety gate re-parses and re-plans the file after each run; if anything fails to reload the original file is restored. Path findings (`HPC004`, `HPC005`) are intentionally not auto-fixed because the correct replacement is cluster-specific. Resource, thread, readiness, and submission-environment findings (`HPC008`, `HPC010`–`HPC014`) also have no automatic fix: changing these declarations requires a workload-specific decision.

### Editor Schema

The checked-in schema is draft-07 JSON Schema and is published with the docs site at `/schema/hpc-compose.schema.json`. SchemaStore should associate it only with hpc-compose-specific filenames: `hpc-compose.yaml`, `hpc-compose.yml`, `*.hpc-compose.yaml`, and `*.hpc-compose.yml`. Generic `compose.yaml` remains a supported input file, but it is intentionally not claimed for zero-config editor association.

### `up` Options

Useful workflow flags:

- `--local` runs a Pyxis/Enroot or Apptainer plan on the current Linux host instead of calling `sbatch`.
- `--dry-run` reports static findings and renders the submission-script preview to `./hpc-compose.sbatch` (owner-only permissions; combine with `--script-out` to pick the path) without host probes, preparation, SSH, Slurm, launch, or tracking.
- `--no-preflight` skips host and cluster prerequisite checks while keeping static findings and submission-environment advisories visible.
- `--detach` submits or launches and returns after tracking metadata is written.
- `--format text|json` is accepted with `--detach` or `--dry-run`.
- `--print-endpoints` includes readiness-derived service endpoints (host/port/url) and suggested next commands in the JSON output (with `--detach` or `--dry-run`).
- `--watch-queue` waits in line-oriented queue output until the Slurm job reaches `RUNNING`, then opens the normal watch view.
- `--queue-warn-after <DURATION>` warns once when `--watch-queue` stays `PENDING` longer than the threshold; the default is `10m`, and `0` disables the warning.
- `--watch-mode auto|tui|line` selects the live output mode.
- `--hold-on-exit never|failure|always` controls whether the TUI stays open after the job reaches a terminal scheduler state.
- `--allow-resume-changes` acknowledges an intentional change to resume-coupled config between tracked runs.
- `--resume-diff-only` prints the resume-sensitive config diff without submitting.
- `--script-out <PATH>` keeps a copy of the rendered batch script.
- `--remote[=<DEST>]` delegates submission to a login node over SSH; without `<DEST>` it uses `login_host` from settings. `<DEST>` may be a host, an `~/.ssh/config` alias, or `user@host`. Without an inline `user@`, the SSH user is taken from `HPC_COMPOSE_REMOTE_USER`, then settings `login_user` (profile over defaults), then your `~/.ssh/config`. It cannot be combined with `--local`, `--watch-queue`, `--script-out`, or non-detached `--watch-mode tui`. See [Submit From Your Laptop With `up --remote`](runbook.md#5b-submit-from-your-laptop-with-up---remote).
- `--remote-install <auto|never|force>` (default `auto`; env `HPC_COMPOSE_REMOTE_INSTALL`) controls remote auto-install. `up --remote` probes the login node for `hpc-compose` and, under `auto`, installs the newest release into `~/.local/bin` when it is missing or older than your local version. `force` always reinstalls before delegating; `never` only probes and fails with the manual install command when the binary is missing or old (use on locked-down or air-gapped login nodes).
- `--force-rebuild` refreshes imported and prepared artifacts before launch.
- `--prepare-verbose` streams the raw image-prepare tool output (enroot/apptainer) live instead of summarized phase lines; with `--remote` it enables verbose prepare on the login node.
- `--metrics-interval <SECONDS>` enables runtime metrics sampling and overrides `x-slurm.metrics.interval_seconds` for this run; `--no-metrics` disables metrics sampling for this run.
- `--skip-prepare` reuses an already-prepared image cache and builds nothing. On a first run (or after cache eviction) the image is not prepared yet, so preflight reports it as not-yet-prepared; run `up`/`prepare` once without `--skip-prepare` first. See [Troubleshooting](troubleshooting.md#common-symptoms).
- `--keep-failed-prep` leaves the failed Enroot rootfs behind for inspection.
- Array jobs (`x-slurm.array`) require `--detach` because live watch/log fan-out is not array-aware yet.
- Scheduler dependencies from `x-slurm.after_job` and `x-slurm.dependency` are passed as `sbatch --dependency=...`.
- `stats --sweep <ID>` and `score --sweep <ID>` require a real sweep id from `sweep list`; `latest` is not a special sentinel for those options.

#### Tool overrides

Commands that interact with Slurm or container runtimes accept `--<tool>-bin <PATH>` flags to point at non-default executables. This is useful when tools live outside `PATH` or when testing against fake binaries.

| Flag | Default | Accepted by |
| --- | --- | --- |
| `--sbatch-bin` | `sbatch` | `up`, `when`, `germinate`, `test`, `run`, `notebook`, `sweep submit`, `preflight`, `debug`, `doctor` |
| `--srun-bin` | `srun` | `up`, `when`, `alloc`, `germinate`, `test`, `run`, `notebook`, `shell`, `sweep submit`, `preflight`, `debug`, `doctor` |
| `--squeue-bin` | `squeue` | `up`, `when`, `germinate`, `test`, `run`, `notebook`, `watch`, `status`, `stats`, `ps`, `inspect`, `score`, `diff`, `reach`, `experiment show`, `sweep status`, `sweep observe`, `sweep stop`, `sweep results`, `debug`, `weather` |
| `--sacct-bin` | `sacct` | `up`, `when`, `germinate`, `test`, `run`, `notebook`, `watch`, `status`, `stats`, `ps`, `inspect`, `score`, `diff`, `reach`, `experiment show`, `sweep status`, `sweep observe`, `sweep stop`, `sweep results`, `debug` |
| `--salloc-bin` | `salloc` | `alloc` |
| `--scontrol-bin` | `scontrol` | `alloc`, `test`, `sweep submit`, `preflight`, `debug`, `doctor` |
| `--sinfo-bin` | `sinfo` | `when`, `weather` |
| `--scancel-bin` | `scancel` | `test`, `cancel`, `down`, `preflight`, `sweep observe`, `sweep stop` |
| `--sstat-bin` | `sstat` | `germinate`, `stats`, `inspect`, `score`, `experiment show`, `sweep results` |
| `--sshare-bin` | `sshare` | `weather` |
| `--sprio-bin` | `sprio` | `weather` |
| `--enroot-bin` | `enroot` | `up`, `when`, `alloc`, `germinate`, `test`, `dev`, `tmux`, `run`, `notebook`, `sweep submit`, `prepare`, `preflight`, `debug`, `doctor` |
| `--apptainer-bin` | `apptainer` | `up`, `when`, `alloc`, `germinate`, `test`, `dev`, `tmux`, `run`, `notebook`, `sweep submit`, `prepare`, `preflight`, `debug`, `doctor` |
| `--singularity-bin` | `singularity` | `up`, `when`, `alloc`, `germinate`, `test`, `dev`, `tmux`, `run`, `notebook`, `sweep submit`, `prepare`, `preflight`, `debug`, `doctor` |
| `--huggingface-cli-bin` | `huggingface-cli` | `up`, `when`, `alloc`, `germinate`, `test`, `dev`, `tmux`, `run`, `notebook`, `sweep submit`, `prepare` |
| `--tmux-bin` | `tmux` | `tmux` |
| `--ws-find-bin` | `ws_find` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-allocate-bin` | `ws_allocate` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-extend-bin` | `ws_extend` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-release-bin` | `ws_release` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |
| `--ws-list-bin` | `ws_list` | `workspace status`, `workspace allocate`, `workspace extend`, `workspace release` |

> **Note:** `doctor` accepts the `--*-bin` overrides only through its deprecated top-level flag form, not the recommended `doctor <subcommand>` forms (`doctor cluster-report`, `doctor readiness`, `doctor mpi-smoke`, `doctor fabric-smoke`), which reject them with an "unexpected argument" error.

Settings profiles can also configure these via `[defaults.binaries]` or `[profiles.<name>.binaries]` (see [Runbook](runbook.md)).

### `germinate` Canary Runs

`germinate` is the conservative right-sizing workflow:

```bash
hpc-compose germinate -f compose.yaml
hpc-compose germinate -f compose.yaml --canary-time 00:01:00 --metrics-interval 5
hpc-compose germinate -f compose.yaml --timeout 30m --format json
```

Useful options:

- `--canary-time <TIME>` defaults to `00:01:00`.
- `--metrics-interval <SECONDS>` defaults to `5` and is forced on in the canary plan.
- `--timeout <DURATION>` defaults to `30m`.
- `--min-cpus <CPUS>`, `--min-mem <MEM>`, and `--min-gpus <GPUS>` set canary floors.
- `--dry-run` renders the canary script without calling `sbatch`.
- `--skip-prepare`, `--force-rebuild`, `--keep-failed-prep`, `--no-preflight`, and `--script-out` match the normal preparation flags.

The command rejects `x-slurm.array` and never rewrites your compose file automatically.
Reduction candidates require successful final accounting and sufficient
resource-attributed measurements. Running, failed or insufficiently observed
canaries return observations and reasons without a resource patch; successful
canary candidates remain low confidence and never reduce walltime.
GPU reductions also require timestamps spanning at least 80% of the allocation,
with start, end and internal gaps bounded by two sampling intervals and 20% of
the run (a one-second floor handles timestamp resolution). Unresolved timing
retains observations at low confidence and withholds GPU reductions. Reports
include the measured span, longest gap and applicable limits; accounting queries
request UTC timestamps to match the sampler.
See [Right-Size With Canary Runs](canary-runs.md).

### `sweep` Hyperparameter Sweeps

`sweep` expands the top-level `sweep` block in a compose file. Each generated trial is rendered and submitted as an independent tracked Slurm job; `sweep status` and `sweep list` read the persisted manifest under `.hpc-compose/sweeps/`.

When the sweep sets `replicates: N`, each parameter config fans out into N seeded trials (`t000r0`, `t000r1`, …). `sweep status`, `sweep observe`, and `sweep results` then add a per-config mean±std(n) rollup (text and a `groups` array in JSON), `sweep results --format csv` gains `config_key` and `replicate` columns, and `best_trial` ranks on the per-config group mean rather than the single best replicate.

```bash
hpc-compose sweep submit -f train.yaml --dry-run
hpc-compose sweep submit -f train.yaml --max-trials 200
hpc-compose sweep submit -f train.yaml --format json
hpc-compose sweep status -f train.yaml
hpc-compose sweep status -f train.yaml --sweep-id sweep-123 --format json
hpc-compose sweep list -f train.yaml --format json
```

`sweep submit` options:

| Option | Use it for |
| --- | --- |
| `-f`, `--file <FILE>` | Select the compose file containing the embedded `sweep` block. |
| `--dry-run` | Expand and validate all trials without writing manifests, scripts, or job records. |
| `--max-trials <N>` | Permit real submissions above the default 100-trial fanout guard. |
| `--skip-prepare` | Reuse existing prepared artifacts and skip image preparation. |
| `--force-rebuild` | Refresh imported/prepared artifacts for each submitted trial. |
| `--no-preflight` | Skip preflight checks before trial submission. |
| `--format text\|json` | Print human-readable or machine-readable trial output. |

`sweep status` options:

| Option | Use it for |
| --- | --- |
| `-f`, `--file <FILE>` | Select the compose file whose sweep manifests should be read. |
| `--sweep-id <ID>` | Inspect a specific sweep instead of `.hpc-compose/sweeps/latest.json`. |
| `--format text\|json` | Print aggregate counts and per-trial state for automation. |

`sweep list` options:

| Option | Use it for |
| --- | --- |
| `-f`, `--file <FILE>` | Select the compose file whose sweep directory should be scanned. |
| `--format text\|json` | Print persisted sweep manifests without querying Slurm. |

`sweep observe` options:

| Option | Use it for |
| --- | --- |
| `-f`, `--file <FILE>` | Select the compose file whose sweep manifest should be observed. |
| `--sweep-id <ID>` | Observe a specific sweep instead of the latest. |
| `--watch`, `--stop-when <EXPR>` | Poll until a terminal trial satisfies the objective threshold, then stop the sweep. |
| `--poll-interval <DURATION>`, `--timeout <DURATION>` | Tune the `--watch` polling cadence and deadline. |
| `--scaling` | Print a read-only post-hoc scaling report (objective vs `objective.scaling_axis`: log-log slope plus speedup/efficiency over terminal trials). When efficiency drops below 70%, the report names the knee: the largest axis value still at 70% or more (`knee_axis` in JSON). |
| `--format text\|json` | Print the ranked table or a machine-readable payload (the `scaling` block appears only with `--scaling`). |

`sweep stop` options:

| Option | Use it for |
| --- | --- |
| `-f`, `--file <FILE>` | Select the compose file whose sweep manifest should be stopped. |
| `--sweep-id <ID>` | Stop a specific sweep instead of the latest. |
| `--reason <REASON>` | Record a free-form stop reason on the manifest. |
| `--yes` | Skip the interactive confirmation prompt. |
| `--format text\|json` | Print human-readable or machine-readable stop output. |

`sweep stop` cancels every still-running or pending trial of a sweep with `scancel` and records the stop on the manifest. Use it after `sweep observe` to realize early termination once an objective threshold is met.

See [Hyperparameter Sweeps](sweeps.md) for the `sweep` spec shape, interpolation rules, status categories, and current limitations.

### `when` Conditional Submission

`when` is a foreground monitor for constrained partitions and off-hour workflows. It runs the normal pre-submit work first, then polls until every supplied condition is true:

```bash
hpc-compose when -f compose.yaml --partition gpu8 --free-nodes 4
hpc-compose when -f compose.yaml --after-job 12345 --after-job-condition afterok
hpc-compose when -f compose.yaml --between 22:00-06:00
```

All conditions must hold (logical AND). `--free-nodes` counts only `idle` rows from `sinfo -h -p <partition> -o "%T|%D"` and requires `--partition` to match `x-slurm.partition`. `--after-job` polls `squeue` first and then `sacct`; `afterok` and `afternotok` fail immediately when the prior job reaches a terminal state that can never satisfy the requested condition. `--between` uses local login-node wall-clock time and supports wraparound windows such as `22:00-06:00`.

Useful options:

- `--poll-interval <DURATION>` defaults to `60s`; the minimum is `5s`.
- `--timeout <DURATION>` gives up if conditions are not met; `0s` performs one check.
- `--detach` returns after submission and tracking metadata are written.
- `--format json` is accepted with `--detach` and returns the condition summaries plus normal submission metadata.
- `--skip-prepare`, `--force-rebuild`, `--keep-failed-prep`, `--no-preflight`, and `--script-out` match the corresponding `up` preparation flags.

Example JSON automation:

```bash
hpc-compose when --detach --format json -f compose.yaml --partition gpu8 --free-nodes 4
```

There is no `x-when` YAML field. Conditional submission is intentionally a CLI workflow layered over the normal compose spec.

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
- no `services.<name>.x-slurm.extra_srun_args`
- no `services.<name>.x-slurm.mpi`
- no `x-slurm.array`
- no scheduler dependencies from `x-slurm.after_job` or `x-slurm.dependency`
- `x-slurm.reservation`, `x-slurm.licenses`, and reservation-related `x-slurm.submit_args` are ignored
- `x-slurm.error` is ignored, and local batch stderr is written into the tracked local batch log

`up --local` follows the tracked local launch immediately, just like `up` does for a submitted job. Add `--detach` when you want to launch and return.

In local mode the batch script also exports `HPC_COMPOSE_BACKEND_OVERRIDE=local`, `HPC_COMPOSE_LOCAL_ENROOT_BIN` pointing to the resolved `enroot` binary for Pyxis launches, and `HPC_COMPOSE_LOCAL_BIN_DIR` containing a generated `srun` shim. These variables are internal to `hpc-compose` and not intended for direct use in compose specs.

### Development Workflow

`test`, `dev`, and `tmux` are intentionally small workflows layered over the same render/prepare/tracking machinery as `up`. See [Development Workflow](development-workflow.md) for the smoke-test guide, hot-reload behavior, and local-mode constraints.

`test` is for finite smoke specs:

```bash
hpc-compose test --local -f compose.yaml
hpc-compose test --submit --time 00:01:00 --timeout 180s -f compose.yaml
hpc-compose test --submit --dev-cluster -f compose.yaml
hpc-compose test --preemption --preemption-grace 10s -f compose.yaml
hpc-compose test --submit --format json -f compose.yaml
```

Success means all tracked services appear in runtime state, launched at least once, passed readiness when `readiness` is configured, and completed successfully. Long-running application specs should use a smoke-test variant of the command or service entrypoint that exits after proving the workflow.

`test --preemption` is a scheduler-backed resume drill. It requires `x-slurm.resume`, `x-slurm.requeue: true`, `x-slurm.signal`, and at least one service `assert`. The command submits the finite smoke spec to Slurm, waits until services have launched and readiness has passed, sends the configured signal with `scancel --signal` (using `--batch` when `x-slurm.signal.shell: batch` is configured), waits the preemption grace period, runs `scontrol requeue <job-id>`, observes the resumed attempt, and then evaluates the normal service assertions. It passes only when the latest runtime state reports attempt 2 or later, `is_resume=true`, a resume directory, successful service completion, and passing assertions.

Useful `test` options:

| Option | Use it for |
| --- | --- |
| `--local` | Run the finite smoke spec through the local supervisor. |
| `--submit` | Submit the finite smoke spec to Slurm; required before any scheduler submission happens. |
| `--dev-cluster` | With `--submit`, run the smoke test inside the checked-in local Slurm dev-cluster container. |
| `--preemption` | Run the synthetic preemption drill through Slurm; it submits, signals, requeues, and verifies resume behavior. |
| `--time <TIME>` | Override Slurm wall time for `--submit` and `--preemption`; defaults to `00:01:00`. |
| `--timeout <DURATION>` | Stop waiting and best-effort cancel/cleanup after the timeout; defaults to `180s`. |
| `--preemption-grace <DURATION>` | Time to wait between the synthetic signal and `scontrol requeue`; defaults to `10s`. |
| `--format json` | Emit phase status, job id, script path, per-service results, and failure reason for automation. |

`dev` is local-only and watches host directories from service `volumes`:

```bash
hpc-compose dev -f examples/dev-python-app.yaml
hpc-compose dev -f compose.yaml --watch-paths ./src --debounce-ms 500
```

Directory bind mounts are mapped back to affected services. File mounts, missing paths, container-only paths, cache paths, and non-directory paths are ignored. `--watch-paths` adds an explicit directory and restarts all services when it changes. By default, leaving `dev` stops the local supervisor; use `--keep-running` when you want the tracked local job to continue.

Useful `dev` options:

| Option | Use it for |
| --- | --- |
| `--watch-paths <PATH>` | Add an explicit watch root when mounted source directories cannot be inferred. |
| `--debounce-ms <N>` | Coalesce rapid file changes before requesting a restart. |
| `--keep-running` | Leave the local supervisor alive when the watch loop exits. |
| `--tui` | Open the live watch TUI while file-watching restarts services in the background. |

`tmux` opens a log dashboard for local runs:

```bash
hpc-compose tmux -f compose.yaml
hpc-compose tmux -f compose.yaml --job-id local-123
hpc-compose tmux -f compose.yaml --session demo --no-attach
```

When `--job-id` is omitted, `tmux` launches a new local run first. Each pane runs `tail -F` against one tracked service log and uses the service name as the pane title.

Useful `tmux` options:

| Option | Use it for |
| --- | --- |
| `--job-id <ID>` | Attach the dashboard to an existing tracked local run. |
| `--session <NAME>` | Choose the tmux session name instead of `hpc-compose-<job-id>`. |
| `--no-attach` | Create/update the dashboard without requiring an interactive terminal. |
| `--lines <N>` | Set the initial `tail -n` history for each pane. |

### `run` and `shell`

`run` has two forms:

```bash
hpc-compose run [-f compose.yaml] SERVICE -- CMD [ARGS...]
hpc-compose run --image IMAGE [--resources NAME] [--time T] [--mem M] [--cpus-per-task N] [--gpus N] [--partition P] [--env K=V] [--dataset PATH] [--output DIR] [--local] -- CMD [ARGS...]
```

Service mode reuses the named service's image, environment, mounts, working directory, and prepare rules, clears `depends_on`, and submits a fresh tracked run job. When launched inside `hpc-compose alloc`, service mode detects `HPC_COMPOSE_ALLOCATION=1` and `SLURM_JOB_ID`, prints the active allocation id, runs the one-service launcher inside the allocation with `srun`, and records the latest run metadata against the allocation job id. Image mode creates an ephemeral one-service plan from CLI flags, then follows the normal render/prepare/submit path. `--resources` refers to `[resource_profiles.<name>]` in settings; it is not the global `--profile` selector.

Image mode also accepts two batch-inference flags (both image-mode-only; using either without `--image` is an error):

- `--dataset <PATH>` binds an existing shared-filesystem path read-only into the container and exposes its in-container location as `HPC_COMPOSE_DATASET_DIR`. The path is filesystem-based only; remote or registry schemes such as `hf://` are rejected, and a non-existent path fails before any submission. Copy datasets onto the shared filesystem first.
- `--output <DIR>` turns on artifact export: the in-container path exposed as `HPC_COMPOSE_OUTPUT_DIR` is collected after the job and exported into `<DIR>` (recorded as the run's `artifact_export_dir`). Have the in-job command write its results under `$HPC_COMPOSE_OUTPUT_DIR`.

```bash
hpc-compose run --image docker://python:3.12 --dataset /scratch/data --output ./results -- python infer.py
```

`alloc` requests an interactive allocation through `salloc`:

```bash
hpc-compose alloc -f compose.yaml
hpc-compose alloc -f compose.yaml -- bash -lc 'hpc-compose run app -- python -m pytest'
```

It runs preflight and image preparation by default, accepts the matching `up` preparation flags (`--no-preflight`, `--skip-prepare`, `--force-rebuild`, and `--keep-failed-prep`), rejects `x-slurm.array`, and exports allocation metadata such as `HPC_COMPOSE_COMPOSE_FILE`, `HPC_COMPOSE_CACHE_DIR`, `HPC_COMPOSE_NODELIST_FILE`, and `HPC_COMPOSE_PRIMARY_NODE`.

`shell` is intentionally thinner:

```bash
hpc-compose shell --image IMAGE [--resources NAME] [--time T] [--mem M] [--cpus-per-task N] [--gpus N] [--partition P] [--env K=V]
```

It calls `srun --pty` directly with Pyxis `--container-image` and defaults to `bash -l`. It does not render an sbatch script or create tracked job metadata.

`notebook` launches a tracked interactive server:

```bash
hpc-compose notebook [--kind jupyter|vscode] [--image IMAGE] [--port N] [--token TOKEN]
                     [--volume HOST:CONTAINER]... [--working-dir PATH] [--tunnel-name NAME]
                     [--timeout DURATION] [--follow] [--dry-run] [--local] [-- ARGS...]
                     [--resources NAME] [--time T] [--mem M] [--cpus-per-task N] [--gpus N]
                     [--partition P] [--env K=V]
```

It synthesizes a one-service compose job from the preset, runs the normal preflight/prepare/render path, submits (or launches locally with `--local`), waits for a log readiness signal, then prints the connection URL — a localhost Jupyter URL plus an SSH tunnel hint for Jupyter on Slurm, or the scraped `vscode.dev` link for VS Code. The session is a tracked job of kind `notebook` (see [Notebook Sessions](notebook.md)); stop it with `hpc-compose cancel`. `--kind vscode` requires `--image` because no universal default `code` image is shipped.

`notebook promote` converts a tracked notebook session plus an `.ipynb` into a
batch compose spec that executes the notebook with Papermill:

```bash
hpc-compose notebook promote notebooks/train.ipynb \
  --requirements requirements.txt \
  --param SEED=1 \
  --output train-batch.yaml
```

Promotion is static authoring: it reads `.hpc-compose/latest-notebook.json` (or
`--record PATH`), writes a compose file, and does not contact Slurm, SSH, run
preflight/prepare, or execute the notebook. Use `--requirements` or repeated
`--prepare-command` flags to declare packages needed by the batch run; they are
rendered under `x-runtime.prepare.commands`. Existing notebook records without a
submit-time config snapshot are promoted from persisted record fields plus
explicit overrides such as `--image`, `--volume`, and `--working-dir`, and the
command prints a warning so the generated spec can be reviewed before launch.

## Accessible and Automation-Friendly Output

Use plain or structured output when terminal styling, progress labels, or alternate-screen interfaces make automation or assistive tooling harder:

```bash
hpc-compose --color never plan -f compose.yaml
hpc-compose --quiet validate -f compose.yaml
hpc-compose watch -f compose.yaml --watch-mode line
hpc-compose logs -f compose.yaml --service app --follow
hpc-compose logs -f compose.yaml --grep 'error|oom' --since 30m
hpc-compose status -f compose.yaml --format json
```

`context` and `config --variables` intentionally scope interpolation variables to names referenced by the effective compose file, including inherited fields after `extends` merges and overrides. Values whose names look secret-bearing are shown as `<redacted>` by default; add `--show-values` only in trusted local diagnostics. A name triggers redaction when, after upper-casing, it **contains** any of these case-insensitive substrings: `SECRET`, `TOKEN`, `PASSWORD`, `PASSWD`, `API_KEY`, `ACCESS_KEY`, `PRIVATE_KEY`, `CREDENTIAL`, `AUTH`, `COOKIE`, `SESSION`, `BEARER`. Because the test is a substring match, names such as `SESSION_DIR` or `AUTH_MODE` also match.

## Tracked Runtime

| Command | Use it for | Notes |
| --- | --- | --- |
| `debug` | Diagnose the latest tracked run | Shows scheduler state, per-service state, batch and service log tails, missing-log hints, and a recommended next command. Add `--preflight` to rerun prerequisite checks. |
| `status` | Summarize scheduler state, the top-level batch log, per-service outcomes, and failure-policy state | Prefer `--format json` for automation. Add `--array` to include merged `squeue --array` and `sacct --array` task rows, and the indices of tasks that did not complete as an `x-slurm.array` value for rerunning only those (`rerun_array` in JSON). Add `--verify` to cross-check scheduler state, tracked runtime files, logs, checkpoint history, and artifact metadata for contradictions; it reports findings and suggested next commands but does not repair state. |
| `ps` | Show a stable per-service runtime snapshot | Useful when you want a point-in-time view instead of the live TUI. |
| `watch` | Reconnect to the live watch UI | Falls back to line-oriented output on non-interactive terminals. |
| `reach` | Print the SSH tunnel to reach a tracked service from a laptop | Resolves the compute node from tracked status and the port from the service's TCP/HTTP readiness, then prints an `ssh -L` command (with `ControlMaster` multiplexing so an OTP login node prompts once) or runs it in the foreground with `--open`. Pass `--port` for services without TCP/HTTP readiness; `--format json` emits `{service, job_id, compute_node, login_host, local_port, remote_port, url, ssh_command}`. |
| `experiment` | Track one run: aggregate, bundle, tag, and annotate | Parent command; `experiment show` aggregates a single run into one object, `experiment bundle` writes a local evidence bundle, and `experiment tag`/`experiment note` attach labels and observations to its tracked record. |
| `experiment show` | Aggregate one tracked run into a single read-only object | Combines scheduler status, the post-run efficiency score, the artifact manifest, and submit-time provenance into one object. `--format json` emits `{job_id, name, state, services[], provenance, results, efficiency, tags, notes, next_commands}` (`tags`/`notes` omitted when empty); each service carries `{name, nodelist, status, tunnel_hint}` with an `ssh -L` `ControlMaster` hint for TCP/HTTP readiness. Defaults to the latest tracked run; energy flags (`--pue`, `--gpu-tdp-w`, `--cpu-watts-per-core`) tune the embedded efficiency report. Static-safe: contacts the scheduler only as much as `status`/`score` do, writes nothing, and opens no connection. Example: `hpc-compose experiment show 12345 --format json`. |
| `experiment bundle` | Write a local reproducibility bundle for one tracked run | Creates `<into>/hpc-compose-bundle-<job-id>/` with `manifest.json`, `README.md`, `methods.md`, `run/experiment-show.json`, `run/submission-record.json`, `run/checkpoint-history.json`, and, when available, `run/effective-config.yaml`, `run/submitted.sbatch`, `provenance/provenance.json`, and `artifacts/manifest.json`. Add `--tarball` for `<into>/hpc-compose-bundle-<job-id>.tar.gz`. Artifact payload is metadata-only by default; add `--include-artifacts` and optional repeatable `--bundle <NAME>` filters to copy selected payload under `artifacts/payload/`. The bundle does not copy the current compose file as submit-time source; prefer the recorded config snapshot, submitted script, provenance, and source hash when present. `--format json` emits the same object written to bundle `manifest.json`: `{schema_version, job_id, created_at_unix, bundle_root, tarball_path, artifact_payload_included, selected_bundles, files[], warnings[]}`. Example: `hpc-compose experiment bundle 12345 --into ./bundles --tarball`. |
| `experiment tag` | Add or remove short labels on a tracked run | Positional tags are added; repeatable `--remove <TAG>` removes. Tags are a sorted set (`[A-Za-z0-9._-]`, max 64 chars, 32 per record); adding an existing tag or removing an absent one is a no-op. Defaults to the latest tracked run; `--job-id` targets an older one without ever repointing the "latest" record. Filter with `jobs list --tag`. `--format json` emits `{schema_version, job_id, tags}`. Contacts no scheduler. Example: `hpc-compose experiment tag baseline --job-id 12345`. |
| `experiment note` | Append a timestamped note to a tracked run | Appends one trimmed, non-empty observation (max 4096 chars) to the tracked record; notes are append-only and shown by `experiment show`. Defaults to the latest tracked run; `--job-id` targets an older one. `--format json` emits `{schema_version, job_id, notes[]}` where each note is `{text, created_at}`. Contacts no scheduler. Example: `hpc-compose experiment note 'diverged after epoch 3' --job-id 12345`. |
| `replay` | Reanimate a tracked job timeline from existing artifacts | Best-effort DVR view built from final state, service-exit markers, metrics JSONL, and logs. Use `--speed` or `--format json` as needed. |
| `checkpoints` | Show attempt and requeue history from tracked state | Reads LOCAL tracked state only: the per-attempt `state.json` files written under `.hpc-compose/<job>/attempts/<n>/` when `x-slurm.resume` is configured (each requeue is a new attempt), or the single latest `state.json` otherwise (reported as one attempt, zero requeues). Reports per-attempt start/finish/duration and exit code. Contacts no scheduler and reads nothing from the cluster filesystem; missing or unreadable state degrades into `degraded[]` notes instead of failing. `--format json` emits `{job_id, compose_file, submitted_at, resume_configured, attempts, requeues, current_attempt, is_resume, resume_dir, entries[], degraded[]}`. Not to be confused with the `artifacts --bundle checkpoints` model-checkpoint export. |
| `logs` | Print tracked service logs | Add `--follow`, `--grep <pattern>`, or coarse `--since <duration>` as needed. |
| `inspect --rightsize` | Suggest resource request changes after a tracked run | Reductions need a successfully completed run; multi-task and multi-service jobs get a memory reduction only from a per-node upper bound (each service's task peak times its tasks per node). Increases are proposed after `OUT_OF_MEMORY` or `TIMEOUT` (not for canaries, which ran under reduced limits), and when a completed run used 90% or more of its memory or time. Uses tracked `sacct`, `sstat`, and sampler evidence; supports `--job-id` and `--format json`. |
| `stats` | Report tracked runtime metrics, step stats, and optional accounting | Supports `--accounting`, `--format json`, `--format jsonl`, and `--format csv`. |
| `score` | Score post-run resource efficiency | Supports positional job ids, `--format json`, `--pue`, `--gpu-tdp-w`, and `--cpu-watts-per-core`. |
| `diff` | Compare two tracked job submissions, an N-way matrix of several runs, or the current spec against a past run | Pairwise: two positional job ids, compact text by default, `--format json` for full detail. N-way matrix: `--across <SWEEP_ID>` compares every submitted trial of a sweep, or `--jobs a,b,c` compares an explicit list. The matrix shows one column per run and one row per field that differs in at least one run (fields identical across all runs are collapsed); pick `--matrix-format text\|csv\|json` (CSV emits `section,field,<job_id>...` for spreadsheets). Pre-submit: `--against-spec` compares the current compose file's effective config (interpolated and profile-merged, so an env-var change shows up even when the file is untouched) against the snapshot recorded on a tracked run (`--job-id <ID>`, default: the latest tracked run); `--fail-on-change` exits non-zero when anything differs, for scripted gates. Secret values are redacted on both sides, so a changed secret does not appear as a change. |
| `artifacts` | Export tracked artifact bundles after a run | Use `--bundle <name>` and `--tarball` when needed. |
| `pull` | Print the `rsync` command to copy a tracked job's artifacts to a laptop | Resolves the artifact payload directory from tracked state and prints an `rsync` line (with `ControlMaster` multiplexing so an OTP login node prompts once); `--into <DIR>` sets the local destination, `--format json` emits `{job_id, bundles, login_host, cluster_path, into, files, bytes, suggested_command, ssh_multiplex_hint}` (`login_host` omitted when not set). Read-only: copies nothing and opens no connection. |
| `cancel` | Cancel the latest tracked job or an explicit job id | Uses tracked metadata instead of making you retype paths. |
| `down` | Cancel a tracked job and clean tracked state | Supports `--purge-cache` when the tracked snapshot names concrete cache artifacts. |
| `jobs list` | Scan the current repo tree for tracked runs | Start here when you need to rediscover an older run. Repeatable `--tag <TAG>` keeps only jobs carrying every given tag (see `experiment tag`); rows show `tags=` and JSON entries carry `tags`/`note_count` when set. |
| `clean` | Remove old tracked job directories for one compose context | Use `--dry-run` first when you are unsure. Add `--deep` to also report/reap expired rendezvous records and orphaned per-job enroot runtime dirs under the active cache. |
| `rendezvous list` | List live shared-cache service records | Defaults to the resolved cache dir; `--cache-dir` inspects a specific cache. |
| `rendezvous resolve NAME` | Resolve one provider record | Prints endpoint fields or JSON for automation. |
| `rendezvous register NAME` | Manually register a provider record | Intended for debugging and custom workflows; declarative specs usually register providers. |
| `rendezvous prune` | Remove expired provider records | Cleans stale latest and historical rendezvous JSON files. |

Add `--remote[=<HOST>]` to `status`, `ps`, `stats`, `score`, `logs`, or `pull` to run that command on the login node's staged checkout from a prior `up --remote`, over SSH, streaming output back. With no value it uses the configured `login_host`; pass `user@host` to override.

```bash
hpc-compose debug -f compose.yaml
hpc-compose debug -f compose.yaml --preflight
hpc-compose jobs list
hpc-compose status -f compose.yaml --format json
hpc-compose status -f compose.yaml --array
hpc-compose status -f compose.yaml --job-id 12345_7 --array
hpc-compose ps -f compose.yaml
hpc-compose watch -f compose.yaml --watch-mode line
hpc-compose watch -f compose.yaml --hold-on-exit always
hpc-compose replay -f compose.yaml
hpc-compose replay -f compose.yaml --speed 10
hpc-compose replay -f compose.yaml --job-id 12345 --service app
hpc-compose replay -f compose.yaml --format json
hpc-compose checkpoints -f compose.yaml
hpc-compose checkpoints --job-id 12345 --format json
hpc-compose logs -f compose.yaml --service app --follow
hpc-compose logs -f compose.yaml --grep 'error|oom' --since 30m
hpc-compose inspect -f compose.yaml --rightsize
hpc-compose stats -f compose.yaml --format jsonl
hpc-compose stats -f compose.yaml --accounting --format csv
hpc-compose score 12345
hpc-compose diff 12345 12346 -f compose.yaml
hpc-compose diff --jobs 12345,12346,12347 --matrix-format json
hpc-compose diff --across sweep-1700000000-1234 --matrix-format csv
hpc-compose diff --against-spec --job-id 12345 -f compose.yaml
hpc-compose diff --against-spec --fail-on-change && hpc-compose up
hpc-compose artifacts -f compose.yaml --bundle checkpoints --tarball
hpc-compose down -f compose.yaml --yes
hpc-compose cancel -f compose.yaml --yes
hpc-compose clean -f compose.yaml --age 7 --dry-run
hpc-compose clean -f compose.yaml --age 7 --deep --dry-run --disk-usage
hpc-compose clean -f compose.yaml --age 7 --deep --yes
hpc-compose rendezvous list
hpc-compose rendezvous resolve model-server
hpc-compose rendezvous register model-server --host node01 --port 8000 --job-id 12345
hpc-compose rendezvous prune
```

## Cache Maintenance

| Command | Use it for | Notes |
| --- | --- | --- |
| `cache list` | Inspect cached image artifacts and staged dataset/model entries | Works without a compose file. |
| `cache inspect` | Show cache reuse expectations for the current plan | Supports `--service <name>` for one service. |
| `cache prune` | Remove old or unused cache entries | Covers image artifacts and staged dataset/model entries; `--age` and `--all-unused` are mutually exclusive. |

```bash
hpc-compose cache list
hpc-compose cache inspect -f compose.yaml --service app
hpc-compose cache prune --age 7 --cache-dir '<shared-cache-dir>' --yes
hpc-compose cache prune --all-unused -f compose.yaml --yes
```

## Workspace Lifecycle

Drive the site's hpc-workspace (`ws_*`) tools for the workspace configured in settings; see [Manage Cluster Workspaces](workspaces.md) for the settings block and state file.

| Command | Use it for | Notes |
| --- | --- | --- |
| `workspace status` | Show the configured workspace's path, remaining lifetime, and available extensions | Read-only; refreshes `.hpc-compose/workspace-state.toml`. |
| `workspace allocate` | Create the workspace when it does not exist yet | Idempotent: an existing workspace is reported as already allocated. `--duration-days <DAYS>` overrides the settings `duration_days` (default 30). |
| `workspace extend` | Renew the workspace's lifetime | `--days <DAYS>` overrides the settings `duration_days` (default 30). |
| `workspace release` | Free the workspace and everything inside it | Destructive: prompts unless `--yes`; refuses while tracked jobs keep cache or runtime state under the workspace. |

The `ws_*` executables resolve from `PATH` and can be overridden per invocation with `--ws-find-bin`, `--ws-allocate-bin`, `--ws-extend-bin`, `--ws-release-bin`, and `--ws-list-bin`.

```bash
hpc-compose workspace status --format json
hpc-compose workspace allocate --duration-days 60
hpc-compose workspace extend --days 30
hpc-compose workspace release --yes
```

## Related Docs

- [Spec Reference](spec-reference.md)
- [Glossary](glossary.md)
- [Full Example Specs](example-source.md)
- [Roadmap and Non-Goals](roadmap.md)
- [Runbook](runbook.md)
