# Changelog

All notable changes to `hpc-compose` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `hpc-compose scan` checks plain Slurm batch scripts (with `#SBATCH` lines)
  and submission driver scripts for the job-script anti-pattern catalog,
  without running them: directive rules (inert or malformed `#SBATCH` lines,
  missing time, memory or layout, array throttles and log names, `--export`
  lists), launch and thread rules (no `srun`, serial programs on many tasks,
  unsized concurrent steps, hard-coded rank counts, `OMP_NUM_THREADS` against
  `--cpus-per-task`), control-flow rules (background steps without `wait`,
  masked step failures, `nohup`, missing cleanup traps), submission rules
  (`sbatch` loops and bursts, tight `squeue` polling, fragile job-ID capture,
  self-resubmission without a cap, nested `sbatch`) and environment, storage
  and hygiene rules (unpinned or `--user` installs, builds in the job,
  `docker run`, unguarded `rm -rf $VAR`, `curl | sh`, servers bound to every
  interface). JSON output gives each checked rule's outcome per script
  (`detected`, `not_detected`, or `undetermined` when the script runs code the
  scan cannot read, such as a sourced file, `eval`, a wrapper script or an
  interpreted program, with the reason).
- Lint runs the same shell analysis over a spec's shell text: string-form and
  `sh -c` commands, `script:`, `x-slurm.setup`, prologue, epilogue and event
  hooks, and `x-runtime.prepare.commands`, with the allocation each runs in and
  the shell options the generated script gives it (`sh -ec`, and strict mode
  for setup and hooks). Findings the scan leaves undetermined are not reported.

- Rule selection in a `[lint]` table of `.hpc-compose/settings.toml`
  (`select`, `extend_select`, `ignore`, `severity`, `per_service_ignores`) and
  with `lint --select`/`--ignore`. Selectors name a catalog entry, a mechanism
  node (`M1.2`), a script element (`AP-B`), a consequence (`F1`), a
  detectability tier (`T2`), a legacy `HPC` code or `ALL`; the most specific
  one decides. The language server, `preflight` and the static notices of
  launch commands apply the project settings; a finding graded `error` blocks
  submission and local launch also under `--no-preflight`.
- Static checks for: a missing `x-slurm.time` (`AP-C03`) and `MM:SS` limits
  (`AP-C06`); service time budgets beyond the allocation (`AP-C07`); runs of a
  day or more without `x-slurm.resume` (`AP-C12`); requeue without resume
  (`AP-C15`) and resume without a pre-timeout signal (`AP-F08`); GPU use
  without a GPU request (`AP-B03`); service GPU or CPU requests the allocation
  cannot hold (`AP-A12`); Apptainer/Singularity with GPU passthrough disabled
  (`AP-H43`); `mem: 0` without exclusive nodes (`AP-B06`); cleaned-up scratch
  without stage-out (`AP-I09`); shell syntax in directive values (`AP-A04`);
  `#SBATCH`-style lines in setup or service scripts (`AP-A01`/`AP-A09`);
  large arrays without a throttle, shared array logs and tasks that ignore the
  array index (`AP-G06`, `AP-G08`, `AP-G05`); allocated nodes that run no
  service (`AP-D01`); and service environment entries that set Slurm options
  (`AP-A11`), fix GPU indices (`AP-E22`, `AP-E24`), replace search paths
  (`AP-H09`), preload libraries (`AP-H53`), bootstrap MPI over SSH (`AP-D07`),
  share MPS directories (`AP-E28`), or set thread counts the CPU request does
  not cover (`AP-D27`, `AP-D29`).
- Static checks for launch shape and GPU mapping: `gpus_per_task` without a
  task count (`AP-E21`); several tasks of a program that shows no MPI,
  launcher or rank awareness, inherited (`AP-D13`) or explicit (`AP-D35`);
  framework launchers in more than one task per node (`AP-D47`) and multi-node
  launchers with a fixed or missing rendezvous point (`AP-D46`); GPU steps
  with fewer CPU cores than GPUs (`AP-B32`), more ranks than GPUs without MPS
  (`AP-E26`), fewer ranks than GPUs (`AP-D36`) or no per-rank GPU assignment
  (`AP-E18`); concurrent services that inherit all of the job's GPUs
  (`AP-D24`) or share its memory with no step limit (`AP-D23`).
- `lint` and the language server warn about credentials written literally
  into `environment` or `x-env.env` instead of `secrets:` (`AP-J29`).
- Static checks for raw options: `--begin` clock times without a date
  (`AP-A08`), `--export` variable lists without `ALL` (`AP-A34`), `--switches` without a maximum wait and enforced GPU binding
  (`AP-E34`), literal node lists (`AP-E35`), `--time-min` without a signal
  (`AP-C10`), mail without a recipient (`AP-A32`), `--oversubscribe`
  (`AP-E30`), short accounting intervals (`AP-A41`), `--overcommit` with
  per-node task counts (`AP-D16`), `--exclusive` for a one-CPU job (`AP-B15`)
  and differing `--power-cap` values on concurrent steps (`AP-A39`).
- Static checks for the software environment and data paths: module loads
  without purge, in the wrong Cray PE order, conflicting or unversioned
  (`AP-H02`, `AP-H05`, `AP-H06`, `AP-H13`); Spack install prefixes (`AP-J17`);
  system paths and writable shared data in volumes (`AP-H39`, `AP-H40`);
  environment keys that collide with generated variables (`AP-J10`); model
  and model caches left in `$HOME` (`AP-I05`).
- Static checks for layout, binding and storage: misplaced filename patterns
  (`AP-A06`), unusual characters in names and paths (`AP-J20`), fixed ports
  on shared nodes (`AP-J32`), shared log files and concurrent writable mounts
  (`AP-I33`), shared scratch for temporary files (`AP-I03`), downloads inside the allocation (`AP-I14`), OpenMP affinity
  (`AP-E10`, `AP-E11`), GPU binding under GPU-aware MPI (`AP-E19`), literal CPU
  maps and forced memory binding (`AP-E12`, `AP-E16`), ambiguous constraint
  expressions (`AP-A07`), missing or uneven task layouts (`AP-B02`, `AP-D11`),
  per-node rank counts declared as job totals (`AP-B04`), GPU allocations held
  idle by a CPU stage (`AP-G35`), node-local memory scratch without a memory
  request (`AP-I10`), `afterok` dependencies without a failure path (`AP-G11`),
  and array or dependent jobs that read project files that may change before
  they start (`AP-A36`, lint only).
- Static checks for a pre-timeout signal with no declared checkpoint
  (`AP-F09`) and runs of 8 hours or more without metrics or a watchdog
  (`AP-F22`).

### Changed

- `inspect --rightsize` proposes increases: after a run that ended
  `OUT_OF_MEMORY` or `TIMEOUT`, and after a completed run that used 90% or
  more of its memory or time. Multi-task and multi-service jobs can now get a
  memory reduction from a per-node upper bound (each service's per-task peak
  times its tasks per node). A canary, which ran under reduced limits, gets no
  increase, and `mem: 0` gets no margin advice. GPU reductions use the
  sampler's own rows: an idle device counts as idle when every busy device
  runs one of the job's processes. Failure hints point to `inspect --rightsize`
  again.
- `up` warns when a configuration of four or more nodes or eight or more GPUs
  has never completed and never had a canary, and when the last run of the
  unchanged configuration failed.
- `status --array` lists the tasks that did not complete as an
  `x-slurm.array` value (`rerun_array`), and `sweep observe --scaling` names
  the efficiency knee (`knee_axis`).
- The batch output starts with the allocation (job ID, nodes, CPUs, GPUs) and
  ends with each service's wall time and exit code.

- Generated service steps get three defaults, each overridden by a value the
  spec or the cluster profile's distributed environment sets for the same name: `OMP_NUM_THREADS` equal to the step's
  `cpus_per_task` when it is above 1 (not for torchrun, deepspeed, accelerate
  or horovodrun, which size their workers' threads), `PYTHONUNBUFFERED=1` so
  logs follow the program, and `TMPDIR` pointing at the job scratch directory
  when `x-slurm.scratch` is configured. Set the variable in `environment` to
  keep the old behaviour (for example `PYTHONUNBUFFERED: ""`).
- A raw `--export` in `submit_args` that exports less than `ALL` no longer
  reaches the generated steps: the script sets `SLURM_EXPORT_ENV=ALL` before
  launching them, so they keep the environment the script builds.
- Apptainer and Singularity image preparation keeps its layer cache under
  `x-slurm.cache_dir/apptainer-cache` and builds in the resolved temporary
  directory instead of `$HOME` and `/tmp`, unless `APPTAINER_CACHEDIR`,
  `APPTAINER_TMPDIR` or their `SINGULARITY_*` forms are already set.

- Lint, preflight, `up` and editor findings are coded by the Slurm job-script
  anti-pattern catalog entry they detect (for example `AP-F25`) and carry the
  catalog's name, failure mechanism, consequences, best practice and benign
  cases (`catalog` in JSON). Text output shows the earlier code next to the
  new one (`AP-F25 (HPC001)`), and JSON findings keep it in `legacy_code`.
  **Breaking:** `lint --format json` is now `schema_version` 2, because `code`
  changed meaning; consumers that match on `code` should switch to the catalog
  codes or read `legacy_code`. Cluster-profile warnings, previously all `HPC900`, now name
  their own catalog entries. `HPC003` and `HPC006` keep their codes.
- Validation now rejects inputs that Slurm would ignore or misread:
  `submit_args` entries with no option (empty or only a comment, such as a
  pasted `#SBATCH --exclusive`); abbreviated long options in `submit_args` and
  `extra_srun_args` (`--exclus`), which bypassed the planner-owned option
  checks; `--dependency`/`-d` in `extra_srun_args`, which `srun` ignores inside
  an allocation; `hint` combined with `cpu_bind` in one scope (other than
  `verbose`/`quiet`); and an exec-form command whose first argument starts with
  `-`, which `srun` parsed as its own option.
- Validation also rejects: memory sizes Slurm does not accept (`1.5G`, `4X`)
  in `mem` and `mem_per_gpu`; GPU `gres` entries with a zero or malformed
  count; `gpus_per_node` with a GPU `gres`; raw options that contradict a
  typed field of the same scope (`--mem-per-cpu` with `mem` or `mem_per_gpu`,
  `--ntasks-per-gpu` with `gpus_per_task` or `ntasks_per_node`, core and
  thread layout options with `hint`); and job-time variables such as
  `${SLURM_PROCID}` or `${CUDA_VISIBLE_DEVICES}` in `environment`, `x-env.env`
  or exec-form command items, which were interpolated on the submission host.
- Preflight no longer prints its own "does not reference generated
  distributed rendezvous env" warning; the coded `AP-D46` and `AP-D35`
  findings replace it.

### Fixed

- `x-slurm.signal` with `shell: batch` now reaches the service step: the
  forwarding trap signalled the launch subshell, which died, orphaned `srun`
  and failed the job instead of letting it checkpoint. Teardown now also stops
  `srun` itself.
- A line break in the top-level `name` or `x-slurm.runtime_root` is rejected; it
  could inject arbitrary `#SBATCH` lines into the batch header.
- Top-level `x-slurm.cpu_bind` is exported as `SLURM_CPU_BIND` for the service
  steps instead of rendering `#SBATCH --cpu-bind` (and `salloc --cpu-bind`),
  which neither command accepts.
- A top-level `x-slurm.cpus_per_task` now reaches service steps without their
  own value on every Slurm version: Slurm 22.05–23.02 stopped passing it to
  `srun`, so those steps ran on one CPU.
- `HPC002` divides the per-node `x-slurm.mem` by the CPUs requested per node
  instead of by the whole allocation, and skips `mem: 0`. `inspect --rightsize`
  and `score` read a bare `x-slurm.mem` as megabytes, as Slurm does.
- OOM and timeout summaries name `x-slurm.mem`/`x-slurm.time` and point to
  `stats --accounting`; `inspect --rightsize` gives no advice for failed runs.
- `HPC010`/`HPC011` messages say that generated `--overlap` steps share CPUs and
  GPUs instead of claiming Slurm serializes them.
- `HPC014` also reports `SBATCH_ACCOUNT`, `SBATCH_PARTITION`, `SBATCH_QOS`,
  `SBATCH_TIMELIMIT` and `SBATCH_RESERVATION` overrides.

## [0.2.4] - 2026-08-30

### Changed

- Reworked terminal onboarding and help around a safer preview-first workflow:
  templates are grouped and recover from invalid selections, generated commands
  preserve the selected file path, and real submission is clearly distinguished
  from `up --dry-run`.
- Made watch and replay adapt their layout and available-action help to terminal
  size, backend, and live-versus-replay mode. Line mode is now explicitly
  documented for piping, recording, and assistive tools.
- Refined internal planner, runtime, tracked-job, configuration, diagnostics,
  command, and output ownership into focused modules, with corresponding
  contributor architecture documentation and no intended behavior change.

### Fixed

- Restored raw mode, alternate-screen, cursor, mouse, and signal semantics after
  normal quit, setup failure, panic, SIGINT, SIGTERM, and SIGHUP. Slow scheduler
  probes now complete before terminal takeover instead of leaving a blank UI.
- Made `up --dry-run` render-only apart from its requested preview script, without
  staging provenance into the shared cache, and made JSON bootstrap commands
  reject interactive or incomplete invocations before prompting or writing.
- Corrected semantic usage exit codes, quiet validation, closed-pipe completion
  output, explicit color and locale handling, watch-setting validation, and
  terminal-cell layout for wide and combining Unicode text.

## [0.2.3] - 2026-07-17

### Changed

- Consolidated integration coverage into nine explicit test binaries backed by
  shared harnesses, while retaining isolated targets for timeout-sensitive and
  process-global suites. A release-metadata guard now requires every top-level
  integration-test source to be registered exactly once within that budget.
- Comprehensive local and CI gates now use workspace-aware Cargo commands with
  incremental compilation disabled, while focused development commands keep
  incremental builds. Local artifact maintenance adds a required `cargo-sweep`
  preview and a default 8 GB cache budget.
- Refreshed contributor and architecture guidance for the shared test harnesses,
  build artifact policy, repository structure, and supported allocation scope.

### Fixed

- Kept `AGENTS.md` typo and link checks consistent between the local
  documentation gate and pull-request CI.
- Restored Linux release verification by isolating watchdog status coverage
  from temporary-cache preflight checks and making diagnostic assertions
  insensitive to renderer line wrapping. CI now surfaces per-test failure
  details as check annotations.

## [0.2.2] - 2026-07-11

### Added

- Added an additive, local-first run-evidence protocol for new tracked jobs:
  immutable run manifests and input locks, typed append-only annotation events,
  and an atomically rebuilt view under `.hpc-compose/evidence/<job-id>/`.
  `experiment bundle` is the first read-only consumer and includes only
  evidence that validates; comparison, generalized results, lineage, workspace,
  sweep-control, and other product features remain deferred.
- Added a bounded lifecycle for opt-in shared-filesystem probes, including a
  configurable `scancel` binary and `HPC_COMPOSE_FS_PROBE_TIMEOUT_MS`. The probe
  now records the parsable Slurm job id, cancels accepted work after client-side
  failure or timeout, and retains bounded diagnostics.

### Fixed

- Hardened tracked-job persistence and cleanup against unsafe job ids, corrupt
  or symlinked metadata, stale cleanup inventories, concurrent annotations and
  latest-pointer updates, scheduler-id reuse, and caller-supplied deletion
  paths. Cleanup now derives destructive paths from a locked, validated
  canonical record.
- Made image preparation and pruning transactional at the artifact boundary:
  builders publish through unique staging files under a strict per-artifact
  lock, manifests act as commit markers and self-heal after a successful
  rebuild, local image content participates in cache identity, and prepare
  diagnostics remain byte-bounded even for newline-free output.
- Historical experiment views now reconstruct from the persisted effective
  configuration without consulting changed interpolation inputs or requiring
  the original compose file, and rank-count arithmetic reports overflow instead
  of panicking.
- Hardened remote SSH/rsync operand validation, made watch/replay tests
  explicitly non-interactive, preserved bounded subprocess output on failures,
  and made release/formula automation reject stale releases and safely update
  an existing refresh branch.
- CI now captures bounded, redacted dev-cluster evidence before teardown, while
  release metadata tracks the latest actually published GitHub release instead
  of assuming the crate version already has downloadable assets.

## [0.2.1] - 2026-07-11

### Added

- Added `sweep submit --resume [--sweep-id <ID>]` to re-drive a partial sweep
  manifest after a failed submission. Resume submits only the trials that never
  got a job (those with a `submit_error` or a missing `job_id`) and leaves
  already-submitted trials untouched, keeping the sweep's id and `submitted_at`.
  Before resubmitting, it re-expands the current compose file with the stored
  sweep id (so `matrix: random` samples and per-replicate seeds reproduce) and
  refuses to continue if the sweep block drifted since the original submission.
  Spec edits outside the sweep block (a changed service `command:` or `image:`)
  are not covered by that hard guard, so resume also records the compose file's
  content hash at submit time and warns on stderr when the file changed since,
  since the resumed trials render from the current file and may diverge from
  already-submitted siblings.
  `--resume` composes with `--dry-run` (preview the resume set without
  submitting), `--max-trials`, `--skip-prepare`, `--force-rebuild`,
  `--no-preflight`, and `--format`. The `sweep-submit` JSON output gains
  additive `resumed`, `resubmitted`, and `skipped_already_submitted` fields (no
  `schema_version` bump).
- Added run tagging and notes on tracked job records: `experiment tag` attaches
  short set-semantic labels ("baseline", "lr-bug") and `experiment note` appends
  timestamped observations, both defaulting to the latest tracked run and
  targetable with `--job-id`. Tags and notes surface in `experiment show` and in
  `jobs list` (`tags`/`note_count`), and a repeatable `jobs list --tag <TAG>`
  filter keeps only jobs carrying every given tag. Tagging an older run never
  repoints the tracked "latest" record. Both commands support `--format json`
  with published schemas (`experiment-tag`, `experiment-note`); the record
  fields are additive, so existing records and schemas stay compatible.
- Added `render --annotate` and `plan --show-script --annotate`: the rendered
  preview script interleaves provenance comments (`# <- x-slurm.mem` field
  markers and `# --- artifact helpers (x-slurm.artifacts) ---` section banners)
  mapping generated lines back to the compose spec fields that produced them.
  Annotations are preview-only: submission paths never enable them, and without
  the flag the rendered script is byte-identical to previous releases.
- Added the static-safe `explain` command mapping spec fields to generated
  script lines and back: `explain --field x-slurm.time` lists the script lines
  a field produced (prefix matching allowed), `explain --line N` names the
  field behind one script line, and bare `explain` prints the full provenance
  map. `--format json` is a registered output schema (`schema --output
  explain`). Line numbers match the `render` / `plan --show-script` preview;
  echoed script fragments are secret-redacted.
- Added `diff --against-spec`: a pre-submit "what changed since job X" check
  that compares the current compose file's effective config against the config
  snapshot recorded on a tracked run (`--job-id <ID>`, default: the latest
  tracked run). Both sides are effective configs — interpolated and
  profile-merged — so an environment-variable change shows up even when the
  file is untouched; secret values are redacted on both sides, so a changed
  secret does not appear as a change. `--fail-on-change` exits non-zero when
  any change is found, for scripted pre-submit gates
  (`hpc-compose diff --against-spec --fail-on-change && hpc-compose up`).
  Sweep-trial records have their swept variables re-applied to the current
  side, so the sweep overlay itself does not read as drift. `--format json`
  output is pinned by the new `diff-spec` output schema.
- Added a `workspace` command group (`status`, `allocate`, `extend`,
  `release`) that drives the site's hpc-workspace tools (`ws_find`,
  `ws_allocate`, `ws_extend`, `ws_release`, `ws_list`) for the workspace named
  in the new settings `workspace` block (`[defaults.workspace]` /
  `[profiles.<name>.workspace]`). Allocation is idempotent and guarded by
  `ws_find`; `status` computes expiry from `ws_list`'s remaining time with a
  version-tolerant parser; `release` prompts for confirmation and refuses
  while tracked jobs keep cache or runtime state under the workspace. Resolved
  facts persist per profile in `.hpc-compose/workspace-state.toml`, and all
  four commands support `--format json` with pinned output schemas. Phase 1
  runs the tools locally (on the login node); submit-time integration
  (auto-allocate/auto-extend, expiry warnings) is planned, and its settings
  (`auto_allocate`, `auto_extend`, `warn_days_left`, `queue_buffer_days`) are
  already part of the settings surface.

### Changed

- Semantic planning failures (an undefined `depends_on` target, a service
  without an `image`, an empty `services:` map, unsatisfiable allocation
  geometry) now exit `2` like every other invalid-spec failure, instead of the
  generic `1`. This makes `validate`'s documented exit-code contract hold for
  the whole validation surface, so CI gates that branch on `2` classify these
  correctly.
- The inline preflight gate in `up`, `alloc`, `run`, `shell`, `notebook`,
  `germinate`, `dev`, `when`, `debug`, and `sweep submit` now exits `3`
  (environment not ready), matching the standalone `preflight` command instead
  of the generic `1`.
- Spec type mismatches now name the exact offending field
  (`failed to deserialize spec at compose.yaml (field 'x-slurm.nodes')`)
  instead of only the file.
- Preflight helper-mount findings are now site-neutral ("site Pyxis helper
  path ...") instead of naming HAICORE on every cluster.
- `new` now includes `hpc-compose validate` in its printed next-step commands,
  matching the quickstart's validate-first flow.
- Lint finding `HPC002` now interprets a unit-less `x-slurm.mem` value as
  megabytes — the same reading Slurm applies and `HPC009` warns about —
  instead of bytes, so its per-CPU figure is no longer misleading.

### Fixed

- `prepare --help` and the `hpc-compose-prepare(1)` man page showed an example
  using a nonexistent `--force` flag; the example now uses `--force-rebuild`.
- `new --list-templates` omitted the `jupyter` template because its
  `interactive` category was missing from the text listing's category order;
  the listing now derives categories from the catalog so no template can be
  silently dropped.

## [0.2.0] - 2026-07-04

### Added

- Added a versioned JSON output-schema contract for `--format json`. Every JSON
  command output is now backed by a `schemars`-pinned schema, and a new `schema`
  subcommand prints a command's output schema (`schema --output <command>`, e.g.
  `schema --output status`) so downstream tooling can validate hpc-compose
  output against a stable, checked-in contract.
- Added sampled CPU utilization to the metrics pipeline. `stats`, `watch`, and
  the metrics JSONL now carry per-sample CPU usage alongside the existing GPU and
  memory samples.
- Added per-service GPU attribution to the metrics pipeline. The in-job sampler
  records raw attribution facts (per-PID cgroup and Slurm rank environment, plus
  a live step-id to step-name map in `steps.jsonl`), and `stats` resolves them
  cgroup -> Slurm step -> service, attributing a GPU device to a service only
  when every process on that GPU resolves unanimously to one service. `stats`
  text output shows `service=` on GPU device and process lines; JSON output
  fills the already-nullable `service`/`rank`/`local_rank` fields (strictly
  additive, no `schema_version` bump). Shared GPUs, MIG, unrecognized cgroup
  layouts, and dead PIDs stay `null` rather than guessing, and all sampler
  probes are best-effort and can never affect the job.
- Honor the CLICOLORS convention (`CLICOLOR` / `CLICOLOR_FORCE`) alongside the
  existing `NO_COLOR` / `--color` / `TERM=dumb` logic under the `--color auto`
  policy. Precedence, highest first: `NO_COLOR` > `CLICOLOR_FORCE` > `TERM=dumb`
  > not-a-tty > `CLICOLOR=0`. Documented in the CLI reference.
- Added an opt-in real-GPU end-to-end recipe (`just remote-gpu-e2e`, backed by
  `scripts/remote_gpu_e2e.sh`) that exercises the remote-submit path against a
  real GPU cluster from a laptop, documented in `dev-cluster/README.md`.
- Added examples for arrays, mail notifications, healthcheck sugar, and secrets.
- Reject per-service `x-slurm.partition`, `.qos`, and `.account` with a teaching
  error. A single hpc-compose allocation runs in one partition/account/qos, so
  these cannot be routed per service. Instead of serde's opaque "unknown field",
  the validator now points at the top-level `x-slurm` fields and the roadmap's new
  [Heterogeneous Jobs](docs/src/roadmap.md) section, which describes the planned
  hetjob mechanism for routing components to different partitions.
- Added first-class `x-slurm.requeue` and `x-slurm.signal`. `requeue: true`/`false`
  renders `#SBATCH --requeue`/`--no-requeue` to control whether Slurm re-queues the
  whole job after node failure or preemption. `signal: { name, at_seconds, shell? }`
  renders `#SBATCH --signal=[B:]<name>@<sec>`, delivering an early-warning signal
  before the time limit so a job can checkpoint. `name` accepts a name (`USR1`) or
  numeric alias (`10`) from the `HUP`/`INT`/`QUIT`/`USR1`/`USR2`/`TERM` whitelist;
  `at_seconds` must be `1..=65535`. The default `shell: step` delivers straight to
  each service's job step (no trap needed); `shell: batch` (`B:`) delivers only to
  the batch shell and installs a non-exiting forwarding trap that relays the signal
  to the running services. Both fields flow through validation and resume-diff, are
  rejected alongside conflicting raw `--requeue`/`--no-requeue`/`--signal` in
  `x-slurm.submit_args`, and compose with `x-slurm.resume` through
  `SLURM_RESTART_COUNT` with no extra config. Ships the `preemptible-checkpoint`
  example.
- Added per-service `env_file:` (docker-compose compatibility). A string or list
  of dotenv-style files is read on the submit host, relative to the compose
  file's directory, and folded into the service `environment` at spec-load time.
  Merge precedence is lowest-to-highest: `env_file` entries in list order, then
  inline `environment:`. File contents are literal (no `${...}` expansion) while
  the paths are interpolated. A missing file or malformed line surfaces as a
  `SpecError::EnvFileNotFound` / `SpecError::EnvFileMalformedLine` miette
  diagnostic. env_file entries redact the same as inline `environment:` (by
  sensitive key name and declared `secrets:` values). Ships the `env-file`
  example with `.env` fixtures.
- Added `${VAR:?message}` / `${VAR?message}` required-variable interpolation.
  `${VAR:?message}` fails at spec-load time when `VAR` is unset or empty, and
  `${VAR?message}` fails only when `VAR` is unset; the message is interpolated
  and an empty message falls back to a generic diagnostic. Unsatisfied required
  variables surface as a `SpecError::RequiredVariableUnset` miette diagnostic
  with `export`/`.env` help. The `secrets-hf-token` example now guards its token
  with this form.
- Added first-class `x-slurm.reservation` and `x-slurm.licenses` fields that
  render `#SBATCH --reservation` / `--licenses` directives, feed the interactive
  `alloc`/`shell` option builder, and keep validation, interpolation, redaction,
  and resume-diff on the values. Setting either field alongside a conflicting raw
  `--reservation`/`--licenses` (`-L`) entry in `x-slurm.submit_args` is rejected.
- Extended `x-slurm.notify.email.on` with the richer Slurm mail-type events
  `time_limit`, `time_limit_90`, `time_limit_80`, `time_limit_50`, `requeue`,
  `invalid_depend`, `stage_out`, and `array_tasks`. Events now render in a stable
  canonical (`man sbatch`) order, `all` still collapses to `ALL` while keeping an
  explicit `array_tasks` modifier, and using `array_tasks` without `x-slurm.array`
  is rejected.

### Changed

- **BREAKING:** every per-command "give up after this long" flag is now spelled
  `--timeout` and takes a DURATION string (`30s`, `5m`, `1h`, or a bare number
  of seconds). The old spellings are removed outright (no hidden aliases), and
  each command's default is unchanged:

  | Command | Before | After | Default |
  | --- | --- | --- | --- |
  | `test` | `--wait-timeout <DURATION>` (alias `--timeout`) | `--timeout <DURATION>` | `180s` |
  | `notebook` | `--ready-timeout <DURATION>` | `--timeout <DURATION>` | `10m` |
  | `germinate` | `--pending-timeout <DURATION>` | `--timeout <DURATION>` | `30m` |
  | `when` | `--timeout <DURATION>` | unchanged | none |
  | `sweep observe` | `--timeout <DURATION>` | unchanged | none |
  | `doctor mpi-smoke` / `fabric-smoke` / `readiness` | `--timeout-seconds <SECONDS>` | `--timeout <DURATION>` | `5m` (was `300` seconds; same duration) |

  `doctor --timeout` still accepts a bare number of seconds, so
  `--timeout-seconds 300` migrates to `--timeout 300` (or `--timeout 5m`).

- **Spec validation is now enforced at the planner chokepoint and covers more
  cases.** The full validator runs before any plan/render/submit, and it now
  guards Slurm time formats, `volumes:` short syntax (`host:container[:ro|rw]`),
  conflicting `gpus:`/`x-slurm.gres` GPU requests, memory-unit strings, and
  overlaps between first-class fields and raw `x-slurm.submit_args`. **Behavior
  change:** specs that earlier slipped through (invalid durations, malformed
  volume/memory strings, or a GPU count declared both ways) are now rejected with
  a miette diagnostic instead of being accepted and rendered incorrectly. Review
  specs
  that previously validated only by luck.
- `sweep stop` now routes through the shared destructive-action confirmation
  prompt, matching `down`/`cancel`, so stopping a running sweep asks before
  cancelling its trials (bypass with the standard non-interactive/force path).
- Scheduler probes for `sweep` and `diff` are batched and redundant `sacct`
  calls are gated, reducing the number and latency of scheduler queries on those
  paths.
- The `watch` TUI moves its scheduler probes onto a background worker thread, so
  the UI keeps repainting and stays responsive while probes are in flight.
- Documented and pinned the precedence of global versus per-service `x-slurm`
  settings so the resolution order is unambiguous and regression-tested.

### Removed

- **BREAKING:** the hidden deprecated `prepare --force` alias for
  `prepare --force-rebuild` is gone; `prepare --force` is now an unknown-flag
  error. `--force` now means only "overwrite the output file" (`new`/`evolve`)
  everywhere in the CLI. Use `prepare --force-rebuild`.

### Fixed

- `when --after-job` now treats `LAUNCH_FAILED` and `RECONFIG_FAIL` as terminal
  states, matching the job tracker's `JobState::is_terminal`. Previously the
  dependency resolver used a narrower terminal-state list that omitted these two,
  so a dependency job that ended in either state was classified as still pending
  and the `when` monitor polled forever (or exited with a timeout error) instead
  of resolving the condition. Now `afterany`/`afternotok` are satisfied and
  `afterok` fails fast with a "can never satisfy" error, as they already did for
  every other failed terminal state.
- Restore the terminal on `SIGTERM`/`SIGHUP` while the `watch` TUI is in the
  alternate screen, so an interrupted watch no longer leaves the shell in a
  broken state.
- Warn instead of silently ignoring corrupt state files and truncated scheduler
  output, so partial/damaged runtime state surfaces a diagnostic rather than
  being dropped.
- Flush a final metrics sample at job end and degrade GPU fanout gracefully when
  a device query fails, so end-of-run metrics are complete and a single failing
  GPU probe no longer aborts collection.
- Populate `gpu_count` from device samples and aggregate the `watch` GPU line so
  multi-GPU utilization is reported correctly.

### Security

- Redact secret values in `plan` output paths. Secret values (by sensitive key
  name and declared `secrets:` values) are now masked in `plan` text and
  `--format json` output the same way they are elsewhere, closing a path that
  could echo secrets into logs or captured command output.

## [0.1.52] - 2026-06-30

### Fixed

- Preserved existing user-managed file permission semantics for atomic rewrites
  by rejecting read-only regular destinations before replacing them.

## [0.1.51] - 2026-06-29

### Added

- Added a `plan_render` benchmark for tracking plan construction and render
  throughput against the development Python example.

### Changed

- Scheduler-backed probes now run through a shared timeout-aware command runner
  so unavailable or hanging Slurm commands surface quickly in stats, accounting,
  and queue diagnostics.
- `stats`, `logs`, and `watch` now read large JSONL metrics and log files from
  the needed suffix instead of loading full files for each refresh.

## [0.1.50] - 2026-06-28

### Changed

- Refined setup, runtime, cache, cleanup, schema, and observability docs so the
  examples match the current CLI behavior and generated command surfaces.
- Aligned HAICORE full-GPU examples and the bundled agent skill with the
  `normal` partition GRES syntax (`gpu:N`, for example `gpu:1`).

### Fixed

- Corrected the shipped pre-commit hook metadata and documentation so the
  default hooks only claim `compose.yaml`; `compose.yml` users now get an
  explicit override snippet that points both hooks at the staged filename.

## [0.1.49] - 2026-06-27

### Added

- Dev-cluster safe dry-runs are now a first-class, asserted capability: the
  in-container UC1 harness proves `up --dry-run` renders a valid sbatch while
  submitting nothing (queue and accounting unchanged, text and `--format json`),
  and the UC2 remote harness proves `up --remote --dry-run` stages-but-doesn't-
  submit on the login node.
- Real-scheduler e2e coverage for read-side affordances that were previously only
  fake-tool tested: `weather` (live node/queue signals, text + JSON), N-way `diff`
  of two real runs, `when` (evaluates live conditions and declines to submit when
  unmet), and the interactive `watch` TUI driven under a pseudo-terminal
  (`dev-cluster/pty-run.py`) — asserting it enters **and** restores the alternate
  screen so it never leaves the terminal in a bad state.
- New `dev-cluster-otp-e2e` harness (`scripts/devcluster_otp_e2e.sh`,
  `just dev-cluster-otp-e2e`) and an `otp-sim` toggle baked into the dev-cluster
  image (`dev-cluster/otp-sim.sh`): the SSH login-node stand-in can now require an
  OTP/2FA-style second factor, and the harness proves a multi-command laptop
  session (`up --remote`, `up --remote --dry-run`, a `pull`-style transfer)
  authenticates **exactly once** via SSH ControlMaster multiplexing. Wired into
  the CI `dev-cluster-e2e` job as UC3.

### Changed

- `notebook`'s Jupyter SSH tunnel hint now carries the same connection-
  multiplexing options (and OTP note) as `reach`/`pull`/`experiment`, so a login
  node that requires an OTP/2FA prompts only once per session instead of charging
  a fresh prompt for the notebook tunnel.

## [0.1.48] - 2026-06-22

### Added

- Local Slurm dev-cluster support, including single-node and multi-service
  examples plus an end-to-end dev-cluster CI path.
- New workflow inspection and retrieval commands: `experiment show`,
  `checkpoints`, N-way `diff`, `pull`, and `reach`.
- Sweep workflow upgrades: `sweep results`, sweep-aware `score`/`stats`,
  replicate rollups, and `objective.scaling_axis`.
- `hf://` model and dataset `stage_in` support with content-addressed cache
  reuse and immutable revision validation.
- Submit-time provenance now records tool, git, and image details, with
  `.hpcignore` support for content-addressed source snapshots.
- `run --dataset` / `--output`, notebook `login_host` and JSON output, and
  `x-slurm.parallelism` GPU cross-check metadata.

### Changed

- CLI help, validation, preflight, and prepare paths now share generated
  command-group metadata and provide more direct next-step hints.
- Runtime jobs expose `HPC_COMPOSE_JOB_DIR` for portable host-backend scripts and
  surface readiness-derived endpoints/next commands after startup.
- Manpages and CLI reference docs were regenerated for the new commands and
  flags.

### Fixed

- Hardened `hf://` staging against shell injection and partial downloads.
- Fixed sweep scoring/JSON edge cases, zero-baseline scaling, and
  `--huggingface-cli-bin` propagation.
- Stopped requesting unsupported `AllocTRES` fields from `sstat`.
- Repaired stale `up` lock reclamation and dev-cluster shellcheck
  compatibility.
- Fixed notebook JSON output, sweep trial scoring, and CLI reference markdown
  lint.

## [0.1.47] - 2026-06-20

### Added

- `x-slurm.runtime_root`: optional override for the per-job runtime-state
  directory (`<runtime_root>/<job-id>/{logs,metrics,state.json,artifacts}`),
  defaulting to `<submit_dir>/.hpc-compose`. Resolved to an absolute path at
  submit time and rejected by `preflight` when it points at node-local storage.
- `x-slurm.cleanup.runtime_cache` (`never` | `on_success` | `always`, default
  `never`): controls whether the batch teardown trap removes the per-job enroot
  runtime cache.
- New "Files and Directories" documentation page describing the metadata,
  runtime, and cache directory layouts, the path-affecting environment
  variables, and the cleanup scope of each command.

### Changed

- The rendered `JOB_ROOT` is now baked as a resolved absolute path at submit
  time instead of relying on `${SLURM_SUBMIT_DIR:-$PWD}` at job runtime, so a
  job's runtime state no longer depends on `$SLURM_SUBMIT_DIR` being set and
  shared-visible. Dry-run previews keep the portable form.
- The default batch-log location moved from `slurm-%j.out` in the submit
  directory to `<runtime_root>/logs/hpc-compose-%j.out` (created host-side
  before submission). Set `x-slurm.output` to override.
- `x-slurm.output` / `x-slurm.error` now reject parent-directory (`..`)
  traversal and whitespace-only patterns in addition to the existing
  line-break / null-byte checks.
- `jobs clean` and `down` now also reap the hpc-compose-managed default batch
  log, the per-job enroot runtime cache (`<cache_dir>/runtime/<job-id>`), and
  the rendezvous records the job owns; `cache prune` removes now-empty parent
  directories (never the cache root).
- Concurrent cache-manifest updates are serialized with a best-effort advisory
  lock, closing a lost-update window on shared filesystems.

### Fixed

- `jobs` latest-pointer repair now also repairs the tracked notebook pointer.
- The prepare-time enroot environment now exports `ENROOT_TEMP_PATH` so scratch
  lands on the cache filesystem instead of the node's default `/tmp`.
- GPU metric samples reuse a stable per-node directory instead of accumulating
  one directory per sampling interval.

## [0.1.46] - 2026-06-19

### Added

- macOS authoring guidance surfaced in `doctor`, `preflight`, and `up` so authors
  understand which commands are runtime-supported versus authoring-only.
- A minimum supported Rust version (`rust-version = "1.88"`) is declared so older
  toolchains fail with a clear error instead of an obscure edition-2024 build error.
- A CI `msrv` job that builds against the pinned `1.88` toolchain.

### Changed

- The install one-liner now leads with a zero-edit "latest release" command; the
  pinned-tag form is presented as the reproducible / cluster-recommended variant.
- Governance and supply-chain documentation: added `CHANGELOG.md`, `CODEOWNERS`,
  and `GOVERNANCE.md`, and clarified the `SECURITY.md` reporting channel to prefer
  GitHub private vulnerability reporting.
- Documentation now lists the full case-insensitive substring set that triggers
  name-based redaction, and documents the `test` command's canonical
  `--wait-timeout` flag (alias `--timeout`).
- Breaking CLI history is now explicit: the former top-level submit workflow is
  documented as the canonical `up` command (`submit` -> `up`) so release notes do
  not hide the rename.
- Release automation pushes the Homebrew formula refresh branch with
  `--force-with-lease` instead of `--force`.

### Fixed

- Install one-liner no longer requires manual version substitution to work on a
  literal copy/paste.
- Corrected `lint` documentation: warnings fail by default and `--allow-warnings`
  downgrades them to advisory; the non-existent `lint --strict` flag was removed.
- CI-integration snippets use `vX.Y.Z` / `${HPC_COMPOSE_VERSION}` placeholders so
  they no longer silently rot against a fixed release tag.

### Security

- Rendered scripts and persisted job state containing resolved secrets are now
  written owner-only (mode `0600`); documentation advises keeping secret-bearing
  specs and state in non-group-readable directories.
- Removed a stale advisory ignore (`RUSTSEC-2025-0119`) from `deny.toml` that no
  longer matched any crate in the dependency tree.
- Release binaries are stripped of symbols (`strip = "symbols"`) in the release
  profile.
