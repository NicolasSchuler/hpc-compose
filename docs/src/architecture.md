# Architecture

For the concise 1-page architectural contract (module DAG, extension axes, non-extension boundaries, and core invariants), see `ARCHITECTURE.md` at the repository root.

The library crate owns the core staged pipeline. The binary entrypoint only collects arguments, handles the hidden completion endpoint, invokes the library CLI parser and dispatcher, renders terminal errors, and selects the process exit code. `src/cli/` defines the Clap command tree, `src/commands/` owns dispatch and command orchestration, and crate-private presentation lives under `src/output/`. Reusable parsing, planning, runtime-plan derivation, prepare, render, tracking, cache, and context logic stay in library modules.

## Module map

### Core authoring, planning, and validation

- `cli` defines six typed command families. Clap exposes their commands at the top level. `Invocation` captures the original operating system arguments up to the workload boundary, expands clustered file flags and keeps the remaining payload separate. Early color handling, explicit overrides and remote delegation all use this boundary.
- `spec`: thin public facade over an acyclic submodule DAG: layer-0 leaves (`validation`, `interpolate`, `raw_options`), domain modules (`env`, `healthcheck`, `storage`, `observability`, `mpi`, `slurm`, `service`, `compose`), and top-level loaders/projections (`parse`, `load`, `effective`). `spec` owns YAML schema shape, authoring `extends` resolution, interpolation, single-scope semantic validation, and idempotent service normalization (`ComposeSpec::validate`)
- `planner`: thin public facade over an acyclic submodule DAG (`model` → `normalize`, `placement`, `deps`); applies settings resource-profile defaults (`slurm.resources`), re-runs `ComposeSpec::validate` as an enforcement chokepoint, resolves mounts and home/cache paths once through `PlanOptions::home_dir`, checks backend compatibility, computes multi-service placement geometry, and orders service dependencies into a deterministic `Plan`
- `lint`: layered acyclic submodule DAG (`dependencies`, `hostname`, `observability`, `resource_checks`, `script_limits`, `secrets`, `storage_paths`) running opinionated static checks over validated plans
- `lint_fix`: layered acyclic submodule DAG (`yaml_scan` → `complete_on`, `depends_on`, `migrate`) performing comment-preserving `lint --fix` and `lint --migrate` rewrites
- `context`: layered acyclic submodule DAG (`binaries` → `settings` → `resolve`) resolving `.hpc-compose/settings.toml`, profiles, env files, interpolation variables, and binary overrides
- `redaction`: layered acyclic submodule DAG (`hostlist`, `secrets` → `patterns` → `publish`) centralizing structural and heuristic secret redaction across CLI output, snapshots, and reports
- `cluster`: layered acyclic submodule DAG (`model` → `io`, `compat`, `diff`, `probe`) that strictly discovers/loads the nearest upward cluster profile for authoring and runtime callers (a malformed nearest profile blocks ancestor fallback), checks plan compatibility, diffs probed vs checked-in profiles while preserving site-maintained policy (`cluster::diff`), and generates best-effort capability profiles from `doctor cluster-report`, while completion lookup fails quietly
- `domain`: privately own small pure shared policies for service identity, mounts, safe ASCII identifiers, artifact filename tokens, registries, human scheduler IDs, sensitive env-name detection, and Hugging Face / staged-input vocabulary
- `findings`: privately own pure finding, limitation, and static-analysis result models shared across linting and diagnostic reports
- `dotenv`: privately own the path-free dotenv grammar shared by context and spec interpolation
- `memory`: privately own shared memory parsing and binary-byte display policies
- `path_util`: privately own path defaults, lexical repository-root lookup, normalization helpers, and shared-storage diagnostics
- `shell_quote`: privately own byte-stable executable and display shell-quoting policies
- `diagnostics`: own flat and grouped diagnostic reports, contextual-warning classification, and compatibility-stable notice types without depending on `lint`, `cluster`, or `preflight`
- `diagnostics::presentation`: privately own report text styling, generic CLI error adaptation, per-thread notice formatting and stderr emission, and tracing setup

### Host probing, preparation, and script rendering

- `preflight`: layered acyclic submodule DAG (layer-0 `mpi`, `policy`, `registry`, `shared_fs_probe` → `options` → `tools` → `storage`) checking login-node prerequisites and cluster policy issues without pulling in `lint` or `submission_environment`
- `preflight::shared_fs_probe`: privately own active shared-filesystem target selection, Slurm submission/cancellation, probe scripts, deadlines, and result parsing
- `process_probe::PipeReader` captures probe and SSH output while the child runs. A timeout gives stdout and stderr one shared drain deadline. A descendant holding a pipe open cannot make the caller wait for EOF. Bytes already captured remain available for recovery.
- `readiness_analysis`: privately own pure readiness locality classification, effective probe defaults, and static TCP/HTTP endpoint derivation
- `readiness_util`: own host-side readiness probe description and execution
- `runtime_plan`: resolve prepared-local content fingerprints through an explicit `build_runtime_plan_with_fingerprinter` adapter, then derive the runtime-ready service model, per-service configured-scratch eligibility, and deterministic cache artifact paths with pure service logic
- `prepare`: layered acyclic submodules unifying Pyxis/Enroot and SIF preparation through the `ContainerPrepareBackend` strategy, isolated transaction staging/locking, and explicit `PrepareOptions::{verbose, gpu_hook}` overrides
- `prepare::stream`: privately own prepare-specific subprocess draining, bounded lossy output decoding and stderr tails, shared `run_container_command` dispatch, and streamed failure classification
- `render`: layered acyclic submodules generating structured `RenderedScript` sections (`shebang`, `header_comments`, `sbatch_directives`, `body`, `spans`) and target-specific script serialization (`RenderTarget::Sbatch`, `RenderTarget::ActiveAllocation`); `render::local` embeds `RenderedScript::to_embedded_body()` into the local launcher wrapper

### Tracked jobs, storage, and workspaces

- The `job` facade groups application imports under `repository`, `observations`, `measurements`, `diagnosis`, `lifecycle` and `archives`. Its implementation modules use direct sibling imports. Flat exports remain available to library callers.
- `job::model` separates the persisted `SubmissionRecord` from `PublicSubmission`. Adding a field to a private record cannot automatically add it to a status response or schema.
- `job::record` owns primary-file and submission-kind selection, explicit job lookup and inventory. Workspace release and cache purge require a complete scan of the project. The job layer supplies protected image paths and `cache::prune` decides which approved artifacts still qualify for deletion.
- `job::observation` associates runtime state and events with one observation time and an optional canonical archive boundary. Open archived jobs use the latest recorded evidence for elapsed time. This cutoff does not establish a completion.
- `job::measurement` builds a `MeasuredRun` from parsed collector rows and that observation. Full-history consumers share the rows, skipped-row diagnostics and time window. A combined HTML and SVG request builds the run or comparison once and shares the archive digest.
- `job::polling` reads each fleet metrics stream once per refresh, expanding a 64 KiB tail in at most four reads up to 4 MiB per file. Status, history, watchdog and service attribution share those tails. A missing sample stays unknown.
- `job::cleanup`: unify tracked-job and deep shared-cache cleanup planning/execution without back-edges into `job::record`
- `job::config_snapshot`: privately own redacted effective-config YAML serialization persisted for resume and diff comparisons
- `job::analytics`: privately own dependency-leaf TRES parsing and pure primitives shared by accounting, stats, and watchdog analysis
- `job::batch_log`: privately own submitted batch-log path expansion and discovery used by record persistence
- `job::file_digest`: privately own ordinary SHA-256 reader/file derivation used by artifact export
- `job::telemetry`: own shared `StepStats`, JSONL parsing with archive path checks, collector status/coverage models, and record metrics-directory/node-count helpers consumed downward by sampler parsing, watchdog, status, and stats
- `job::sampler_protocol`: privately own persisted sampler JSON/JSONL row shapes, step-row conversion, and metadata coverage summary loading on top of `job::telemetry`
- `job::scheduler_command`: privately own bounded scheduler subprocess execution and unavailable/error classification shared by scheduler, accounting, and stats
- `job::status`: assemble `StatusSnapshot` and hold the `StatusVerificationReport` / `StatusVerificationCheck` DTOs cleanly separated from scheduler probing, stats, and `job::verify`
- `job::logs`: own tracked-log selection, streaming, and the bounded lossy tail reader shared with `watch_ui`
- `job::metadata_io`: privately own ordinary tracked-metadata JSON persistence
- `tracked_paths`: centralize the `.hpc-compose/` layout used by render and job tracking
- `time_util`: centralize equivalent crate-internal current Unix seconds, milliseconds, and full-nanoseconds reads, system-time conversion, and shared duration constants; secure-I/O subsecond temp names and the notebook token's distinct error fallback remain protocol-local
- `cache`: layered acyclic facade re-exporting sidecar manifest operations (`cache::manifest`), scanning/pruning (`cache::prune`), content-addressed staged inputs (`cache::dataset`), source snapshots (`cache::source`), and read-only cache observation (`cache::observation`)
- `cache::observation`: explain artifact presence and reuse, calling only `cache::manifest` within the cache layer to check committed images
- `cache::dataset::manifest`: privately own rebuildable staged-input tracking sidecars and their kind/suffix layout policy
- `cache::dataset::store`: privately own mutable login-node staged-input CAS publication, completion records, and legacy migration
- `workspace`: privately own `hpc-workspace` (`ws_*`) lifecycle integration and persisted per-profile state
- `schema`: own the checked-in Compose/settings JSON Schema flow
- `manpages`: own generated section-1 manpage rendering and checks

### Command orchestration, watch UI, reports, and presentation

- `commands::load`: provide `LoadRequest`, single-pass `load_submission_inputs`, `prepare_options`, and compose-parent cluster-profile discovery shared across command families
- `commands/spec`: own spec-rooted schema, validation, planning, rendering, explanation, inspection, config/context, prepare, and preflight handlers
- `commands/runtime`: submission, tracked-run, and local-development commands (`up`, `run`, `alloc`, `shell`, `restart`, `debug`, `status`, `ps`, `watch`, `events`, `stats`, `logs`, `diff`, `jobs`, `prompt`, `remote`, `artifacts`, `down`, `cancel`, `clean`, `dev`, `test`, `notebook`, `notebook_promote`, `pull`, `reach`) organized into focused submodules including `local`, `lock`, `smoke_test`, and `tmux`
- `commands/cache`: cache inspection and pruning; private `commands::cache::inspect_report` owns fallible cache-inspect filesystem queries and report assembly
- `commands/doctor`, `commands/workspace`: the `doctor` and `workspace` command families
- `commands/completions`: dynamic and static shell completion generation
- `commands/mod.rs` applies output and offline policy before routing to `authoring`, `submission`, `observation`, `reports`, `lifecycle` or `access`. Each family handles its own context requirements, option conflicts and confirmation order.
- `commands/runtime/submission.rs` stages a private launcher, invokes `sbatch`, identifies acceptance and attempts to persist the record even after an interrupt. This handoff is shared by `up`, `run` and `notebook`.
- `commands/runtime/run_receipt.rs` prints the summary [run receipt](run-receipt.md) after a watched `up` or `watch` reaches a terminal state. It reads the same redacted dataset as `stats --receipt` and never changes the command's result.
- `commands/runtime/remote/` coordinates a remote submission (`up`, `followup`, `session`, `export`, `spec_diff`). Under `remote/`, `transport` owns SSH options, deadlines and control sockets, `install` and `probe_cache` own version discovery, `staging` maps project paths and `sync` builds the preview and live rsync arguments. `command` constructs forwarded arguments. `relay`, `capture`, `followup` and `session` handle output, bounded requests, existing stages and explicit login sessions.
- `watch_ui::app` runs the watch loop. `terminal` owns restoration and signal handling, `input` supplies events and `worker` sends observations. `session`, `selection` and `actions` apply state transitions. `frame` and the individual panes render a frame model. Logs and incremental sampler state have separate readers.
- `insight`: pure derivations over a tracked job that the `watch` TUI, the offline HTML report, and `jobs list` share (`files`, `patterns`, `run_telemetry`, `service_graph`); it reads job records, config snapshots, and tracked files and returns plain data, leaving rendering to the presentation modules
- `insight::run_telemetry`: own the one derivation of what a recorded run's telemetry supports (time bounds, coverage windows, the time-aligned fleet series, fleet capacity, sampling density, per-device utilization, declared phase intervals, and the heuristic pattern findings); the HTML report, the SVG figure, the comparison report, and the `watch` TUI all take their numbers from it, so two surfaces never state different values for the same run
- `report`: deterministic offline HTML reports and SVG figures for `stats --html/--svg`, `diff --html/--svg`, and `jobs export --report` (`html`, `svg`, `comparison`, `series`, with the vendored chart library under `vendor/`)
- `design_tokens`: visual design tokens (colors checked for contrast and color-vision deficiency) shared by the `watch` TUI, the SVG writer, the HTML report, and the companions
- `runtime_control`: privately own atomic local-supervisor control-message publication shared by dev watch and the watch TUI
- `output`: crate-private text, JSON, CSV, and JSONL presentation; `output::contract` registers schema envelopes, while presentation DTO families live in `output::{cache,doctor,runtime,spec,workspace}`
- `output::common`: own shared output-format default and legacy-JSON selection policy
- `output::spec`: own spec-family presentation models and exact dry-run diff rendering
- `output::contract`: own versioned command-output envelopes plus checked-in output-schema registration and generation

## Known retained boundaries

- `tests/architecture_contracts.rs` enforces the acyclic top-level dependency graph and internal graphs for 22 subsystems (`redaction`, `spec`, `planner`, `context`, `cluster`, `lint`, `lint_fix`, `preflight`, `render`, `prepare`, `cache`, `job`, `job/bundle`, `remote`, `signing`, `insight`, `cli`, `output`, `report`, `commands/doctor`, `commands/runtime`, and `watch_ui`). Command families cannot route through one another. The insight layer stays independent of presentation.
- `output` still contains three compatibility-sensitive seams beyond pure formatting: inspect time-limit advisories, watch outcome-to-result handling, and failed-service state observation. Commands such as `workspace` also retain presentation where exact writer fixtures or neutral result models are absent. Move these one characterized family at a time rather than relocating untyped filesystem reads, error ordering, ranking, or CSV policy mechanically.
- The public job groups and the crate-private runtime facade group related entry points. Implementation code inside `job` imports the module that owns a behavior directly. This lets the dependency tests detect cycles across implementations.
- Remote spec comparison uses a private, explicit request. Both hosts project effective configuration using the same routine. Private values are compared by digest and appear as redacted changes in output. The comparison input can reveal equality and stays off the normal status and report paths.

## Execution flow

A spec-rooted submission follows this order. Other workflows can finish after routing or context resolution.

1. `main` handles the hidden completion endpoint. The CLI captures one invocation, parses the command and selects a family after applying global policy.
2. `context::resolve_with_compose_files` resolves settings, profiles, binary overrides and environment inputs. It captures the ordered files as an in-memory `spec::ComposeInput`, with original bytes, parsed YAML and provenance. The context output omits this private input.
3. `commands::load::LoadRequest` validates the structure and resolves interpolation with its variable usage. The effective request applies runtime overrides to a copy. The authored input remains available for comparison. Rewrites and deleting remote syncs check that the original bytes still match.
4. The planner applies resource profile defaults before checking allocation geometry, resolves paths and normalizes dependencies, commands and prepare blocks. Static commands can stop here without reading image contents.
5. `runtime_plan::build_runtime_plan` fingerprints each prepared local image immediately before pure service and cache-path derivation, then computes concrete cache artifact locations.
6. Submission-oriented handlers call `preflight::run_with_fs_probe_reporter` to check login-node prerequisites and cluster policy before mutation.
7. `prepare::prepare_runtime_plan` imports or rebuilds artifacts when needed.
8. `render::render_script` combines the plan with embedded Bash functions in `src/render/shell/`. A shared registration layout connects generated service data to the supervisor. The runtime submits, adapts or runs the resulting script according to the execution target.
9. `job` persists tracked metadata under `.hpc-compose/` and powers `status`, `ps`, `watch`, `stats`, `logs`, `cancel`, and artifact export.
10. `output` renders text, JSON, CSV or JSONL. The binary maps handler failures to stable exit codes and reports each failure once.

## Error Taxonomy

The library returns `anyhow::Error` with typed error carriers down-cast by `exit::exit_code_for` at the single process-exit boundary in `main`:

- `spec_error::SpecError` / `spec_error::SpecValidationError` → exit `2` (usage / spec validation), preserving structured `miette::Diagnostic` metadata rendered via `report_cli_error`
- `exit::UsageError` → exit `2` (semantic CLI flag/argument misuse discovered after Clap parsing)
- `exit::EnvironmentError` → exit `3` (preflight blockers, failed readiness probes, missing container/runtime prepare binaries in `prepare`, and unreachable `--remote` targets)
- `exit::LintFindingsError` → exit `4` (opinionated lint findings failing the configured gate)
- `interrupt::InterruptedError` → exit `130` (clean Ctrl-C / `SIGINT` stop with cleanup and phase report)
- `exit::ExitCodeError` → verbatim child exit status pass-through for direct-execution commands (`run`, `alloc`, `shell`, `notebook`, `reach`)
- Uncategorized `anyhow::Error` → exit `1` (generic I/O or external tool failure)

## Tracked Runtime Layout

`tracked_paths` is the single source of truth for the tracked-job layout shared by `render` and `job`.

- Compose-level metadata lives under `.hpc-compose/` next to the compose file.
- Per-job runtime state lives under `<runtime-root>/<job-id>/`, where `<runtime-root>` defaults to `<submit-dir>/.hpc-compose` and can be overridden with `slurm.runtime_root`. The renderer resolves this to an absolute path at submit time and bakes it into `JOB_ROOT`, so a running job does not depend on `$SLURM_SUBMIT_DIR`. Records persist an explicit override so later lookups address the same directory.
- Root-level `logs/`, `metrics/`, `artifacts/`, and `state.json` are the latest-view paths used by status and export commands.
- Resume-aware runs still write attempt-specific state under `attempts/<attempt>/...`.
- The batch script updates root-level latest symlinks so contributor-facing tooling can read the most recent attempt without reconstructing shell logic independently.

## Contributor commands

See [CONTRIBUTING.md](https://github.com/NicolasSchuler/hpc-compose/blob/main/CONTRIBUTING.md) for the full quality-gate workflow (`just check`, `just companions-check`, `just docs-check`, `just examples-check`, `just ci`). Focused raw commands:

```bash
just check
cargo test --locked --test cli_runtime cli_runtime::
cargo test --locked --test project_contracts release_metadata::
cargo test --locked --test cli_authoring cli_spec::
cargo doc --no-deps
mdbook build docs
cargo run --locked --features manpage-bin --bin gen-manpages -- --check
```

Local tests need Python 3.11+ (for `tomllib`) and Node.js: the browser-parity tests run the HTML report's JavaScript in Node and compare its numbers with the CLI's (CI installs Node 20). Without Node those tests fail with a message naming `HPC_COMPOSE_SKIP_NODE_TESTS=1`, which skips them and prints one line per skipped test; `just test-linux` sets it because its toolchain image has no Node.

The full suite uses three explicit integration-test binaries defined in `tests/harnesses/`: `cli_authoring` (offline authoring, spec validation, init, and context suites), `cli_runtime` (submission, state, cache, and fake-scheduler execution suites), and `project_contracts` (binary-free documentation, schema, architecture, public-API, and release-metadata contracts).

## Coverage Notes

- Prefer adding behavior-first tests in `tests/cli_spec.rs` or `src/spec/tests/` alongside changes to the focused `src/spec/` submodules so parser and semantic-validation contracts stay locked down across edits.
- Render changes should keep generated-script assertions close to the responsible `src/render/` submodules (`src/render/tests.rs`). `just examples-check` shellchecks rendered batch scripts, while local launchers and active-allocation scripts are produced through `RenderedScript` / `RenderTarget` and covered by dedicated byte-stream contract tests.
- The core coverage gate measures the command dispatcher, typed families, job model and watch modules. The whole-crate gate additionally covers runtime command handlers, remote execution and presentation. It excludes only the Clap declaration file and binary entry point. Keep the two gates in `justfile` and CI synchronized with `tests/release_metadata.rs`.
- Local fixtures exercise scheduler interrupts before and after acceptance, failed tracking writes, remote argument ordering, deletion previews, terminal restoration, replay and report reads. `companions/tests/verify_cli_contracts.py` drives the compiled CLI and companion processes against synthetic records.
- Router changes require characterization of validation, diagnostic, fallback, confirmation, and destructive short-circuit order before moving a boundary; a compile-only dependency cleanup is not evidence that these runtime contracts are interchangeable.

## Documentation split

- Use this mdBook for user-facing workflows, examples, and reference material.
- Use rustdoc for contributor-facing internals and the library module map.
- Keep README short and point readers into the book instead of duplicating long-form guidance.

## Related Docs

- [How it works](execution-model.md)
- [YAML fields](spec-reference.md)
- [Roadmap](roadmap.md)
- [Feature status and backlog](backlog.md)
