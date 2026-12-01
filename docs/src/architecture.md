# Architecture for Contributors

The library crate owns the core staged pipeline. The binary entrypoint only collects arguments, handles the hidden completion endpoint, invokes the library CLI parser and dispatcher, renders terminal errors, and selects the process exit code. `src/cli/` defines the Clap command tree, `src/commands/` owns dispatch and command orchestration, and crate-private presentation lives under `src/output/`. Reusable parsing, planning, runtime-plan derivation, prepare, render, tracking, cache, context, and template logic stay in library modules.

## Module map

- `cli`: define and parse the Clap command tree and its typed arguments
- `spec`: thin public facade over an acyclic submodule DAG: layer-0 leaves (`validation`, `interpolate`, `raw_options`, `sweep`), domain modules (`env`, `healthcheck`, `storage`, `observability`, `rendezvous`, `mpi`, `slurm`, `service`, `compose`), and top-level loaders/projections (`parse`, `load`, `effective`). `spec` owns YAML schema shape, authoring `extends` resolution, interpolation, single-scope semantic validation, and idempotent service normalization (`ComposeSpec::validate`)
- `planner`: applies settings resource-profile defaults (`x-slurm.resources`), re-runs `ComposeSpec::validate` as an enforcement chokepoint, and resolves project-relative paths, backend compatibility, multi-service placement geometry, and dependency order into a deterministic `Plan`
- `lint`: run opinionated static checks over validated plans
- `authoring_diagnostics`: diagnose one in-memory YAML document for editor and agent authoring loops
- `lsp`: diagnostics-only stdio Language Server adapter over `authoring_diagnostics`
- `context`: resolve `.hpc-compose/settings.toml`, profiles, env files, interpolation variables, and binary overrides
- `cluster`: strictly discover/load the nearest upward cluster profile for authoring and runtime callers (a malformed nearest profile blocks ancestor fallback), and generate/apply best-effort capability profiles from `doctor cluster-report`; weather deliberately warns and continues on an invalid discovered profile, while completion lookup fails quietly
- `domain`: privately own small pure shared policies for service identity, mounts, safe ASCII identifiers, artifact filename tokens, registries, rendezvous names, human scheduler IDs, sensitive env-name detection, and Hugging Face / staged-input vocabulary
- `findings`: privately own pure finding, limitation, rule-info, and static-analysis result models shared across linting, static analysis, rule selection, and diagnostic reports
- `dotenv`: privately own the path-free dotenv grammar shared by context and spec interpolation
- `memory`: privately own shared memory parsing and binary-byte display policies
- `path_util`: privately own path defaults, lexical repository-root lookup, normalization helpers, and shared-storage diagnostics
- `shell_quote`: privately own byte-stable executable and display shell-quoting policies
- `diagnostics`: own flat and grouped diagnostic reports, contextual-warning classification, and compatibility-stable notice types without depending on `lint`, `cluster`, or `preflight`
- `diagnostics::presentation`: privately own report text styling, generic CLI error adaptation, per-thread notice formatting and stderr emission, and tracing setup
- `preflight`: check login-node prerequisites and cluster policy issues; re-export the shared report model for compatibility without pulling in `lint`, `rules`, `static_analysis`, or `submission_environment`
- `preflight::shared_fs_probe`: privately own active shared-filesystem target selection, Slurm submission/cancellation, probe scripts, deadlines, and result parsing
- `readiness_analysis`: privately own pure readiness locality classification, effective probe defaults, and static TCP/HTTP endpoint derivation
- `readiness_util`: own host-side readiness probe description and execution
- `planner`: normalize Compose services, resolve mounts, placements, and home/cache paths once through `PlanOptions::home_dir`
- `runtime_plan`: resolve prepared-local content fingerprints through an explicit `build_runtime_plan_with_fingerprinter` adapter, then derive the runtime-ready service model, per-service configured-scratch eligibility, and deterministic cache artifact paths with pure service logic
- `prepare`: layered acyclic submodules unifying Pyxis/Enroot and SIF preparation through the `ContainerPrepareBackend` strategy, isolated transaction staging/locking, and explicit `PrepareOptions::{verbose, gpu_hook}` overrides
- `prepare::stream`: privately own prepare-specific subprocess draining, bounded lossy output decoding and stderr tails, shared `run_container_command` dispatch, and streamed failure classification
- `render`: layered acyclic submodules generating structured `RenderedScript` sections (`shebang`, `header_comments`, `sbatch_directives`, `body`, `spans`) and target-specific script serialization (`RenderTarget::Sbatch`, `RenderTarget::ActiveAllocation`); `render::local` embeds `RenderedScript::to_embedded_body()` into the local launcher wrapper
- `job`: layered acyclic submodule DAG tracking submissions, status, logs, metrics, replay, verification, right-sizing, cleanup, and artifact export (layer-0 leaves → `model`/`record`/`runtime_state`/`telemetry` → `scheduler`/`sampler_protocol`/`cleanup` → `watchdog` → `status`/`stats`/`ps` → top-level reports/consumers)
- `job::cleanup`: unify tracked-job and deep shared-cache cleanup planning/execution without back-edges into `job::record`
- `job::config_snapshot`: privately own redacted effective-config YAML serialization persisted for resume and diff comparisons
- `job::analytics`: privately own dependency-leaf TRES parsing and pure primitives shared by accounting, scoring, right-sizing, stats, and watchdog analysis
- `job::annotation_policy`: privately own tag/note limits and validation shared by record and evidence persistence
- `job::batch_log`: privately own submitted batch-log path expansion and discovery used by record persistence
- `job::file_digest`: privately own ordinary SHA-256 reader/file derivation shared by artifact export, experiment bundles, and sweep compose identity
- `job::telemetry`: own shared `StepStats`, collector status/coverage models, and record metrics-directory/node-count helpers consumed downward by sampler parsing, watchdog, status, stats, right-sizing, and scoring
- `job::sampler_protocol`: privately own persisted sampler JSON/JSONL row shapes, step-row conversion, and metadata coverage summary loading on top of `job::telemetry`
- `job::scheduler_command`: privately own bounded scheduler subprocess execution and unavailable/error classification shared by scheduler, accounting, and stats
- `job::status`: assemble `StatusSnapshot` and hold the `StatusVerificationReport` / `StatusVerificationCheck` DTOs cleanly separated from scheduler probing, stats, and `job::verify`
- `job::logs`: own tracked-log selection, streaming, and the bounded lossy tail reader shared with `watch_ui`
- `job::metadata_io`: privately own ordinary tracked-metadata JSON persistence; run-evidence and experiment-bundle formats remain with their protocol modules
- `job::evidence`: persist the additive immutable manifest/input lock, typed
  append-only annotation events, and rebuildable materialized run view
- `tracked_paths`: centralize the `.hpc-compose/` layout used by render and job tracking
- `time_util`: centralize equivalent crate-internal current Unix seconds, milliseconds, and full-nanoseconds reads, system-time conversion, and shared duration constants; secure-I/O subsecond temp names and the notebook token's distinct error fallback remain protocol-local
- `cache`: layered acyclic facade re-exporting sidecar manifest operations (`cache::manifest`), scanning/pruning (`cache::prune`), content-addressed staged inputs (`cache::dataset`), source snapshots (`cache::source`), and read-only cache observation (`cache::observation`)
- `cache::observation`: privately own read-only artifact-presence, reuse-expectation, and rebuild-reason vocabulary
- `cache::dataset::manifest`: privately own rebuildable staged-input tracking sidecars and their kind/suffix layout policy
- `cache::dataset::store`: privately own mutable login-node staged-input CAS publication, completion records, and legacy migration
- `docs_search`: privately own static offline search over the bundled mdBook index
- `workspace`: privately own `hpc-workspace` (`ws_*`) lifecycle integration and persisted per-profile state
- `init`: expose the shipped example templates for `hpc-compose new` plus the legacy `init` alias
- `schema`: own the checked-in Compose/settings JSON Schema flow
- `manpages`: own generated section-1 manpage rendering and checks
- `commands::load`: provide `LoadRequest`, single-pass `load_submission_inputs`, `prepare_options`, and compose-parent cluster-profile discovery shared across command families
- `commands/spec`: own spec-rooted schema, validation, planning, rendering, explanation, inspection, config/context, prepare, and preflight handlers
- `commands/runtime`: submission, tracked-run, and local-development commands such as `up`, `when`, `run`, `alloc`, `debug`, `status`, `ps`, `watch`, `replay`, `stats`, `logs`, `artifacts`, `down`, `cancel`, `clean`, `dev`, `tmux`, `test`, `sweep`, `experiment`, `notebook`, `pull`, `reach`, `germinate`, and rendezvous operations
- `commands/cache`: cache inspection and pruning; private `commands::cache::inspect_report` owns fallible cache-inspect filesystem queries and report assembly
- `commands/doctor`, `commands/evolve`, `commands/examples`, `commands/weather`: the `doctor`, `evolve`, `examples`, and `weather` command families
- `commands/docs`, `commands/feedback`, `commands/workspace`: documentation search, feedback reporting, and workspace lifecycle command families
- `commands/init`: `new` / `init`, `setup`, and completions
- `commands` (`mod.rs`): intentionally centralize global output-mode detection, offline policy, raw explicit-flag handling, context/binary resolution, destructive confirmation, and routing to handler modules
- `watch_ui`: terminal UI controller and renderer for `up`, `watch`, and replay playback
- `runtime_control`: privately own atomic local-supervisor control-message publication shared by dev watch and the watch TUI
- `output`: crate-private text, JSON, CSV, and JSONL presentation; `output::contract` registers schema envelopes, while presentation-only DTO families live in `output::{runtime,spec,evolve,doctor,sweep,examples,feedback,workspace}`
- `output::common`: own shared output-format default and legacy-JSON selection policy
- `output::docs`: own exact offline documentation-search text presentation through an injected writer
- `output::spec`: own spec-family presentation models and exact dry-run diff rendering
- `output::contract`: own versioned command-output envelopes plus checked-in output-schema registration and generation

## Known retained boundaries

- `tests/architecture_contracts.rs` (wired into `project_contracts`) enforces the top-level module DAG so only the `commands`/`output` cycle remains, core/leaf modules stay quarantined from temporary analysis modules (`shell_scan`, `rules`, `static_analysis`), `spec`/`planner`/`diagnostics`/`context`/`preflight` layering does not regress, and `src/spec/`, `src/render/`, `src/prepare/`, `src/cache/`, and `src/job/` submodules each form strict internal acyclic DAGs without facade back-edges.
- Seven schema-registered execution/result models remain command-owned: sweep status, observe, results, and score; doctor MPI and fabric smoke; and runtime smoke-test output. Their fields still drive scheduling, rollups, or command failure. Moving only their declarations would put execution policy in presentation; split a neutral result model first if a future behavior-backed refactor justifies it.
- `output` still contains three compatibility-sensitive seams beyond pure formatting: inspect time-limit advisories, watch outcome-to-result handling, and failed-service state observation. Commands such as examples, weather, workspace, and sweep also retain presentation where exact writer fixtures or neutral result models are absent. Move these one characterized family at a time rather than relocating untyped filesystem reads, error ordering, ranking, or CSV policy mechanically.
- Parent-module compatibility reexports are not treated as implementation-policy ownership. Public `job` reexports preserve the library API, `commands::runtime` remains the crate-private family facade used by the centralized router and sibling handlers, and the CLI command catalog imports its cohesive help-text catalog. Dependency reviews should distinguish these facade edges from nominal-type and call edges before proposing a cycle break.
- The root command router retains workflows whose validation, context resolution, environment reads, raw-argument checks, and confirmation order are observable. Family routers move only when the root can pass resolved values without handing down global options or resolver callbacks.

## Execution flow

A typical spec-rooted submission follows this order; commands that do not need a Compose file short-circuit after routing or context resolution.

1. `main` handles the hidden completion endpoint, then `cli` parses a typed command and the centralized `commands` router applies global output, offline, confirmation, and raw-flag policy.
2. The router resolves the command's `context`: settings/profile selection, Compose and project paths, environment inputs, secrets, and binary overrides. Family handlers discover an optional cluster profile from the resolved Compose parent when their workflow needs one.
3. `ComposeSpec::load` parses YAML, resolves authoring `extends`, validates supported keys, interpolates variables, and applies semantic validation.
4. `planner::build_plan` resolves paths, command shapes, dependencies, and prepare blocks into a normalized plan.
5. `runtime_plan::build_runtime_plan` fingerprints each prepared local image immediately before pure service and cache-path derivation, then computes concrete cache artifact locations.
6. Submission-oriented handlers call `preflight::run` to check login-node prerequisites and cluster policy before mutation.
7. `prepare::prepare_runtime_plan` imports or rebuilds artifacts when needed.
8. `render::render_script` emits the batch script consumed by `sbatch`; runtime handlers submit it or adapt the rendered body for an already active or local execution environment.
9. `job` persists tracked metadata under `.hpc-compose/` and powers `status`, `ps`, `watch`, `replay`, `stats`, `logs`, `cancel`, and artifact export. New submissions also initialize additive run evidence under `.hpc-compose/evidence/<job-id>/`; explicit note and tag mutations append evidence events, while scheduler observation commands remain read-only. During the additive migration, the legacy record remains the commit boundary: evidence failures emit `run_evidence_degraded` and retry on a later write instead of misreporting an already-tracked operation as failed. `job::replay` reconstructs a best-effort timeline from existing state, service-exit, metrics, and log artifacts while reusing the watch renderer for playback.
10. Crate-private `output` renders the selected text, JSON, CSV, or JSONL presentation; `main` is the only process-exit site and maps typed failures to the stable exit-code catalog.

`authoring_diagnostics` is an alternate static path rather than a submission step: it overlays the open root YAML buffer, resolves the same spec/plan/runtime-plan core, and reports blocking errors or lint/cluster-profile warnings without prepare, render, Slurm, SSH, or network access.

## Error Taxonomy

The library returns `anyhow::Error` with typed error carriers down-cast by `exit::exit_code_for` at the single process-exit boundary in `main`:

- `spec_error::SpecError` / `spec_error::SpecValidationError` → exit `2` (usage / spec validation), preserving structured `miette::Diagnostic` metadata rendered via `cli_error_report`
- `exit::UsageError` → exit `2` (semantic CLI flag/argument misuse discovered after Clap parsing)
- `exit::EnvironmentError` → exit `3` (preflight blockers, failed readiness probes, missing container/runtime prepare binaries in `prepare`, and unreachable `--remote` targets)
- `exit::LintFindingsError` → exit `4` (opinionated lint findings failing the configured gate)
- `exit::ExitCodeError` → verbatim child exit status pass-through for direct-execution commands (`run`, `alloc`, `shell`, `notebook`, `reach`, `exec`)
- Uncategorized `anyhow::Error` → exit `1` (generic I/O or external tool failure)

## Tracked Runtime Layout

`tracked_paths` is the single source of truth for the tracked-job layout shared by `render` and `job`.

- Compose-level metadata lives under `.hpc-compose/` next to the compose file.
- Additive run evidence lives under `.hpc-compose/evidence/<job-id>/`. Its
  immutable manifest and input lock are authoritative protocol inputs;
  `events.jsonl` is append-only under `events.lock`, and `view.json` is an
  atomically published, rebuildable projection. See
  [Run Evidence Architecture](run-evidence.md) for the identity, migration,
  concurrency, and privacy contracts.
- Per-job runtime state lives under `<runtime-root>/<job-id>/`, where `<runtime-root>` defaults to `<submit-dir>/.hpc-compose` and can be overridden with `x-slurm.runtime_root`. The renderer resolves this to an absolute path at submit time and bakes it into `JOB_ROOT`, so a running job does not depend on `$SLURM_SUBMIT_DIR`. Records persist an explicit override so later lookups address the same directory.
- Root-level `logs/`, `metrics/`, `artifacts/`, and `state.json` are the latest-view paths used by status and export commands.
- Resume-aware runs still write attempt-specific state under `attempts/<attempt>/...`.
- The batch script updates root-level latest symlinks so contributor-facing tooling can read the most recent attempt without reconstructing shell logic independently.

## Contributor commands

```bash
cargo nextest run --workspace --locked
cargo test --test cli_runtime cli_runtime::
cargo test --test project_contracts release_metadata::
cargo test --test cli_authoring cli_spec::
cargo doc --no-deps
mdbook build docs
cargo run --features manpage-bin --bin gen-manpages -- --check
```

The full suite uses three explicit integration-test binaries defined in `tests/harnesses/`: `cli_authoring` (offline authoring, spec validation, init, context, and LSP suites), `cli_runtime` (submission, state, cache, sweep, and fake-scheduler execution suites), and `project_contracts` (binary-free documentation, schema, architecture, public-API, and release-metadata contracts).

## Coverage Notes

- Prefer adding behavior-first tests in `tests/cli_spec.rs` or `src/spec/tests.rs` alongside changes to the focused `src/spec/` submodules so parser and semantic-validation contracts stay locked down across edits.
- Render changes should keep generated-script assertions close to the responsible `src/render/` submodules (`src/render/tests.rs`). `just examples-check` shellchecks rendered batch scripts, while local launchers and active-allocation scripts are produced through `RenderedScript` / `RenderTarget` and covered by dedicated byte-stream contract tests.
- Runtime command refactors should start with pure helpers that have deterministic unit tests and existing CLI integration filters. Submission, tracking, watching, and process orchestration should stay together until a narrower harness makes a larger move low risk.
- Router changes require characterization of validation, diagnostic, fallback, confirmation, and destructive short-circuit order before moving a boundary; a compile-only dependency cleanup is not evidence that these runtime contracts are interchangeable.
- Run-evidence changes must preserve immutable-document publication,
  monotonically sequenced locked appends, deterministic view rebuilding, and
  legacy-record fallback. Add filesystem-level regression coverage; an
  in-memory fold alone does not verify the crash and concurrency contract.

## Documentation split

- Use this mdBook for user-facing workflows, examples, and reference material.
- Use rustdoc for contributor-facing internals and the library module map.
- Keep README short and point readers into the book instead of duplicating long-form guidance.

## Related Docs

- [Execution Model](execution-model.md)
- [Run Evidence Architecture](run-evidence.md)
- [Spec Reference](spec-reference.md)
- [Roadmap](roadmap.md)
