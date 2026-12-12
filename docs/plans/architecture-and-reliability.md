# Architecture and reliability implementation plan

This plan covers the architecture review of commit `2fb5a08`. Its first goal is to
protect running jobs and experiment outputs. Its second is to make the decisions
behind those protections consistent across the CLI, generated scripts, archives,
reports and companions. Keep the existing Rust crate, separate companion processes,
single Slurm allocation and acyclic module structure.

## Delivery order

1. Protect outputs, resource ownership, job selection and credentials. These
   corrections take precedence over moving code. Independent changes can land
   separately when they include their regression tests.
2. Before collecting or publishing performance results, fix preparation identity,
   distributed execution, measurement, reporting and archive replay. Re-evaluate
   affected historical results from raw observations where available.
3. Consolidate the decisions exposed by these fixes. Start with resolved inputs,
   job observation and scheduler acknowledgement. Migrate one caller at a time.
4. Split command dispatch, remote execution, the supervisor and the monitoring UI
   along the resulting boundaries. Extend coverage and cross-process checks as
   each responsibility moves.

Each checkbox covers the behavior and its acceptance check. A partial fix stays
open. Record bounded verification separately from Linux, cluster and GUI checks.

## Implementation progress

All 38 original items and the additional probe deadline fix have passed
their local acceptance checks. The first pass completed 19 items and the
second completed the remainder. The second pass includes authorized
compatibility changes. Live Slurm, Linux-only execution, GPU workloads,
remote SSH and interactive GUI validation remain outstanding.

### Operational limits

- The purge preview pins a set of generated images. Execution rechecks the
  project inventory, cache root, sidecars and file digests. It cannot see jobs
  tracked outside the project or reserve an image for a concurrent submission
  that has yet to write its record. Old records with uncertain ownership
  protect the images. Local cancellation needs an exact launcher match and
  checks process start time where available.
- Records created inside a container (such as `dev-cluster` runs whose recorded
  path starts with `/workspace`) belong to the container's path layout, so host
  inventory warns about them and an incomplete protection scan blocks host-side
  workspace release and image purge until those records are cleaned up or
  inspected inside their original path layout.
- Prepared images use new keys and rebuild once. Old images remain in place.
  Older manifests may retain sensitive values on disk until refreshed. Separate
  temporary directories prevent prepares from deleting one another's files.
  Interrupted prepares can leave temporary directories behind.
- The readiness cursor ignores earlier launches and handles observed log
  truncation. A truncate and rewrite past the old offset entirely between
  polls can still hide new evidence.
- Bar verifies the original file order and profile before a rerun. Upgrade the
  app and poller together. Reapply older acknowledgements and snoozes whose
  host identity was ambiguous.

### Changes for callers

- Resolve settings through `context` when constructing a `ResolvedContext`.
  It now holds private input state. Rust callers constructing CLI enums
  need to select the corresponding command family. The top-level command
  spellings remain the same.
- Consume the checked public output schemas. A private submission record can
  retain a redacted effective configuration for comparison. Status, statistics,
  debug and report projections omit the snapshot and execution arguments.
  Coordinate CLI upgrades across hosts for `diff --remote --against-spec`.
  The comparison protocol can reveal equality of private values and is
  intended only for the two participating clients.
- Treat notebook connection output as private. Exports omit all launchers
  and notebook logs. The receipt records the omissions. Opt-in artifacts,
  annotations and other application output may contain values the program
  cannot recognize as credentials. Review those files before publication.
- Config comparisons preserve the paths of private changes and show only
  public resource fields and selected numeric performance settings. Archive
  analysis uses the exported subset. Regenerate reports from original data
  when evaluating a change in measurement semantics.
- Recheck custom generated paths after moving a cache, runtime directory
  or launcher. Add abandoned locations to `.hpcignore` where needed. A
  conflicting normalized mount now fails preparation of the launch.
- A submission ID is evidence of scheduler acceptance even if saving its
  record fails. Inspect `tracking_persisted` before automating follow-up
  commands. Use the reported ID to check Slurm before retrying.

### Ownership after the changes

| Decision | Owner | Regression evidence |
| --- | --- | --- |
| Which files, defaults and overrides make up this run | `spec::ComposeInput`, `commands::load` and the planner | Ordered overlays, inherited geometry, override history and resume |
| Which paths can be staged, mounted or cleaned up | Cache and render modules, generated supervisor fragments | Dual scratch roots, conflicting mounts, restart, cancellation and stage-out failure |
| Whether Slurm accepted the submission | `commands::runtime::submission` | Interrupts on either side of acknowledgement and failed persistence |
| Which record, boundary and instant to observe | Job repository, `JobObservation` and `MeasuredRun` | Relocation, symlink escape, malformed rows, sparse history and retry ordering |
| What callers and exports may see | Public output projections, the bundle writer and companion adapters | Rotated secrets, re-export, checked schemas and compiled cross-process fixtures |
| How commands and watch sessions run | Typed command families, remote adapters and the watch event loop | Argument replay, local SSH doubles, terminal restoration and worker errors |

## Protect output and resource ownership

- [x] **Stage-out failure propagation.** In `render/stage.rs`, explicitly check
  directory creation and copies, attempt all applicable destinations and retain
  the first failure. In `render/supervisor.rs`, preserve an earlier workload
  failure, record a failed export and retain scratch even under automatic
  cleanup. Run generated Bash with failures first and last, conditional skips,
  shared storage and per-node staging. Assert exit code, terminal state and files.
- [x] **Per-job paths.** Preserve literal path text and expand only the supported
  job-ID token in scratch and staging paths. Exercise two job IDs, spaces, quotes,
  shell metacharacters and repeated tokens. Replace assertions that reward the
  literal placeholder with assertions on actual destinations.
- [x] **Cleanup targets.** Capture immutable job-owned Enroot and scratch targets
  at creation. Keep configurable service environment values separate. Exercise
  environment and setup overrides with a recording removal command, including
  cleanup disabled, success and failure. Ensure node-local cleanup uses the same
  owned target on each node.
- [x] **Cache purge.** Let `cache` decide which generated artifacts can be removed.
  Record managed images separately from local input images. Check committed
  metadata, canonical location, locks and references from remaining jobs before
  deletion. Skip ambiguous legacy entries and explain why. Keep teardown
  recoverable on failure. Test user images inside the cache, symlinks, shared
  images, a concurrent change after preview and a failed purge followed by retry.
- [x] **Workspace release.** Use the job module's effective runtime path for both
  default and explicit roots. With a cache elsewhere and an active job under
  the workspace, assert that the fake release tool is never called.
- [x] **Local supervision.** Verify the launcher and process identity before
  signalling. Refuse uncertain ownership and retain tracking for recovery.
  Exercise missing process inspection, PID reuse, identical basenames in
  different directories, a valid launcher, a dead process and a terminal job.

## Resolve each job once

- [x] **Selection.** Give `job/record.rs` explicit lookup operations for a primary
  Compose file, submission kind, explicit ID and repository inventory. Keep
  directory-wide metadata compatible. Validate latest pointers, recover from
  stale pointers within scope and preserve explicit-ID disambiguation. Use a
  typed missing-record result. Test sibling specifications, overlays, multiple
  kinds, no match, concurrent submission during confirmation and repair after
  deletion. Check the actual fake scheduler arguments.
- [x] **Consistent consumers.** Pass the same resolved record through preview,
  action, status, statistics and report creation. Choose the documented default
  kind for each command. Test identical job IDs in text, JSON, HTML and SVG
  after a notebook or one-off run. Keep inventory and cleanup scopes explicit.
- [x] **Companion actions.** Preserve and display the selected specification
  stack, profile and remote target through Bar discovery and handoff. Disable
  ambiguous reruns. Verify the actual arguments with a non-default file, an
  overlay and a different default workload. Keep lineage separate from input
  selection.
- [x] **Companion identity.** Include host and profile in persisted Rust and
  Swift job identity. Handle older keys without applying ambiguous acknowledgements.
  Test equal job IDs and profile names on different hosts, independent snoozes
  and acknowledgements, and the core's local job IDs in both companions.

## Keep execution secrets private

- [x] **Submission metadata.** Keep notebook tokens and sensitive execution
  arguments out of durable diagnostic records. Preserve the private execution
  path and the intentional connection handoff. Test generated and supplied
  tokens for both local and scheduler submissions.
- [x] **Cache metadata.** Store safe preparation metadata without interpolated
  values or command text that may contain credentials. Sanitize old sidecars on
  inspection and refresh. Test a synthetic secret under an ordinary key in the
  file, cache list, inspect and prune output.
- [x] **Public projections.** Replace direct serialization of private records
  at status, statistics, remote, report and MCP boundaries with explicit safe
  views. Preserve documented fields where safe. Test old records and actual
  JSON payloads with log access disabled, including MCP text and structured
  responses. Check the generated schemas and command registry against Clap.
- [x] **Publish-safe exports.** Construct a sanitized script from known inputs
  at submission or omit it with a recorded reason when safe reconstruction is
  impossible. Keep private launch material separate. Rotate a secret under an
  innocuous name, then export and re-export a relocated raw archive. Search all
  emitted files for the canary, including reports and receipts.

## Resolve inputs and prepare reproducible workloads

- [x] **Interpolation.** Use UTF-8 byte boundaries for diagnostics and collect
  referenced variables and defaults during typed interpolation. Test malformed
  input following a multibyte character, nested defaults, and shell-only setup,
  hooks and preparation commands with `config --variables`.
- [x] **Resolved specification.** Read the ordered overlay stack consistently.
  Perform structural validation first and geometry validation after profile
  defaults. Compare explicit and inherited two-node configurations and reject
  genuinely invalid parallelism. Avoid hashing local images for commands that
  only need the normalized plan.
- [x] **Effective execution request.** Apply walltime, metrics and other runtime
  overrides once. Derive the executable plan and recorded effective settings
  from that request while preserving authored input for comparison. Check
  history, diff and resume for runs with different overrides. Make `context`
  use the shared runtime-root resolver for relative and absolute roots.
- [x] **Prepared-image identity.** Encode source, backend, commands, mounts,
  fingerprints, environment and root mode with unambiguous section boundaries.
  Ensure changed symlink content invalidates reuse or forces rebuilding.
  Distinguish a second command `MODE=fast` from an environment assignment.
  Expect a one-time rebuild for changed keys and leave old artifacts intact.
- [x] **Cache readiness.** Use one committed-artifact check for preparation,
  inspection and skip-prepare preflight. Keep direct local inputs distinct.
  Exercise a failed forced rebuild, stale files, missing or mismatched
  manifests, invalid file types and successful recovery with fake tools.
- [x] **Source capture and temporary storage.** Exclude resolved generated roots
  from source enumeration in Git and fallback walks. Verify unchanged repeated
  snapshots with an in-tree cache. Allocate exclusive preparation scratch and
  test overlapping prepares on shared storage.

## Make the generated supervisor testable

- [x] **Backend path visibility.** Resolve wrapper, allocation and advertised
  file paths for host and container execution in one place. Execute the
  distributed host path from `examples/flux-nested.yaml` through fake `srun`.
  Assert that each wrapper can be opened and keep container mount tests.
- [x] **Staging and mounts.** Download model inputs once into shared storage and
  fan out to all participating node-local scratch directories. Resolve mount
  conflicts by normalized destination. Test two distinct scratch roots and
  equivalent explicit and automatic mount destinations.
- [x] **Readiness.** Associate log evidence with the current launch. Restart a
  service with an old ready line, first without new evidence and then with a
  new ready line. Include log truncation.
- [x] **Generated interfaces.** Extract stable shell functions into testable
  embedded fragments. Define registration fields once instead of maintaining
  two positional lists. Make lifecycle transitions and exit propagation
  explicit. Execute generated scripts and read their events, logs and final
  state with the production Rust readers for startup, retry, cancellation,
  export failure and normal completion.

## Preserve measurement and archive semantics

- [x] **Accounting.** Keep allocated CPU time separate from consumed `TotalCPU`.
  Preserve unknown consumption and step GPU counts. Test 480 allocated versus
  60 consumed CPU-seconds, absent fields and mixed CPU-only and GPU steps
  against fake scheduler output.
- [x] **Coverage.** Decide inclusion from full-precision observed and uncovered
  seconds. Round only for display. Exercise 94.6%, 95% and 99.8%, partial
  nodes, missing observations and lower bounds across comparison formats.
- [x] **Display reduction.** Compute peaks and totals before aggregation. Keep
  bucket intervals and missing spans through Rust and browser alignment.
  Independently check continuous five-second traces with 50,000, 50,001 and
  60,000 samples, a narrow spike and a genuine gap. Require the expected values
  as well as Rust and JavaScript agreement.
- [x] **Telemetry reader.** Give the job layer one parsed observation with
  per-collector coverage, skipped-row diagnostics and full or windowed views.
  Keep live tails incremental. Check valid rows surrounding invalid UTF-8,
  CPU-only watch uptime, truncated samples and consistency across finished
  watch, statistics, insight and reports.
- [x] **Observation and replay.** Carry the canonical archive boundary and
  observation time together through state, attempts, verification, watchdog,
  logs and reports. Reuse bounded reads. Test relocation, links outside the
  archive and identical replay at different dates, including overlapping
  services and restart windows.
- [x] **Diagnosis.** Select the earliest relevant failure chronologically in
  status, statistics, diff and matrix. Specify retry handling and deterministic
  tie-breaking. Test reverse-alphabetical failures and successful retries.
- [x] **Bounded reads.** Enforce the documented fleet polling budget at the
  reader, including watchdog evaluation. Compute the archive digest and report
  model once per request and render both formats from them. Measure bytes read,
  file opens and archive traversals on synthetic long histories. Verify matching
  evidence and digests before claiming performance gains.

## Consolidate application interfaces

The safety and measurement fixes above establish the policies. Extract the
interfaces after their tests pass, keeping existing callers functional during
migration.

- [x] **Job facade.** Group internal operations by submission repository,
  observation, measurement, diagnosis, lifecycle and archive handling. Retain
  compatibility re-exports while migrating callers. Keep parsing, planning
  and insight independent of presentation.
- [x] **Scheduler submission.** Share script staging, invocation, acknowledgement,
  interruption, record persistence and recovery guidance across `up`, `run`
  and notebooks. Distinguish an unacknowledged failure from an acknowledged
  job whose record could not be saved. Test fake scheduler interrupts before
  and after acknowledgement and failed persistence for each entry point.
- [x] **CLI and errors.** Parse global and workload argument boundaries once.
  Pass the captured invocation to remote forwarding. Preserve repeated file
  order, offline checks and confirmation timing. Use typed usage and lookup
  outcomes where callers branch. Check workload `--format json`, explicit
  separators, zero metrics interval, missing jobs and stable process exits.
- [x] **Dispatch and remote execution.** Split authoring, submission, lifecycle,
  observation, reports and remote handlers. Keep the entry point responsible
  for shared policy and final error reporting. Separate remote transport,
  installation, command construction, staging and synchronization. Test fake
  SSH arguments, preview consistency and failure recovery without real hosts.
- [x] **Monitoring UI.** Separate terminal lifecycle, worker messages, event
  input, session transitions and frame rendering around the existing
  `WatchWorkerMsg`, `WatchEventSource`, `WatchSession` and `WatchFrameModel`.
  Feed the UI prepared observations. Test terminal restoration, worker failure,
  navigation and actions independently of scheduler access.
- [x] **Companion conformance.** Run real CLI fixtures through Rust, Swift and
  MCP. Cover missing fields, malformed responses, action targets, percentages
  and evidence qualifiers. Reject `0.68%` for a ratio of 0.68 and unqualified
  low-coverage phase claims. Benchmark GPU changes using actual comparison
  fields with equal, changed and missing GPUs. Validate the proposed phase
  document itself, including duplicate names, before reporting verification.
- [x] **Architecture and coverage.** Retain dependency checks and add behavioral
  contracts at each boundary above. Move executable logic into measured modules
  and remove outdated dispatch exclusions from CI and `justfile` together.
  Check release-metadata tests and measure the resulting coverage without
  lowering thresholds. Update contributor architecture and user documentation
  alongside changed contracts.

### Additional finding during integrated verification

A local run of `probe_timeout_returns_promptly` took 30.008 seconds after
the fixture signalled readiness despite a 50 ms probe timeout. The Unix
timeout path unconditionally joined reader threads after killing the process
group. An inherited pipe can stay open beyond that point.

- [x] **Probe deadline.** Give both readers a shared, bounded drain deadline.
  Keep bytes already read, including scheduler acknowledgements, along with
  their truncation flags. Share the deadline handling with remote capture.
  Exercise a reader that deliberately withholds EOF, partial read errors and
  the existing real child-process timeout without loosening its assertions.

## Verification and rollout

For each change, reproduce the failure with a small deterministic fixture, run
the affected tests and inspect diagnostics. Use temporary directories, fake
schedulers, synthetic credentials and recording cleanup commands. Keep existing
user files, cached workloads and jobs out of tests.

Run `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets -- -D warnings`
and `cargo test --workspace --locked` for integrated Rust changes. Run
`just examples-check` for generated scripts and the relevant documentation,
schema and companion checks for their interfaces. Before release, run the
remaining repository gates, Linux and dev-cluster suites, then validate the
real archived GPU workload and companion interactions in their target
environments. Record any unavailable checks explicitly.

Keep legacy records readable where their ownership can be established and
document changes to public fields, eligibility or cache reuse. Do not silently
rewrite historical results. Corrected outputs should identify the inputs and
measurement semantics used to regenerate them.

### Final local verification

The macOS workspace suite passed 2,431 tests in each of two runs, one
ordinary and one instrumented. Both used the locked dependencies and
32 property cases. The ordinary run used six test threads. The only ignored
test writes schemas into the source tree. The schema comparisons ran and
passed. The suite includes Rust and Node report parity, local subprocess
fixtures, headless watch transitions and generated Bash with fake tools.

- `cargo fmt --all -- --check`, workspace Clippy with warnings denied,
  Rust documentation with warnings denied, actionlint and
  `git diff --check` passed.
- `just examples-check` validated and rendered 48 examples and ran ShellCheck
  on the results and repository scripts. The updated root manpage passes the
  generated-file check.
- Bar passed 115 tests and MCP passed 28. Their formatting and Clippy checks,
  the Swift build and self-test, MCP benchmark and real CLI contract fixtures
  passed. The Swift linker reported nonfatal search-path warnings.
- Site and agent assets, skill packaging, 23 Python tests, mdBook, Markdown
  lint, spelling and link checks passed. The headless accessibility run passed
  all 43 pages with one browser task at a time after a parallel run had
  browser timeouts. The final architecture page was checked again.
- Dependency policy passed for all three manifests using the local advisory
  database in offline mode.

The local coverage run used `cargo-llvm-cov` 0.9.4 and the repository's
exclusion lists. The case counts and percentages below describe this macOS
checkout. CI pins a different tool version and measures on Linux.

| Gate | Lines | Regions | Functions | Required lines / regions / functions |
| --- | ---: | ---: | ---: | --- |
| Core | 93.97% | 92.64% | 92.10% | 92% / 91% / 88% |
| Whole crate with two exclusions | 91.89% | 90.38% | 90.41% | 87% / 87% / 85% |

Both gates measure the dispatcher, all 25 watch modules and the job model.
The second also measures runtime handlers, including all ten remote modules.
Only the Clap declaration file and binary entry point are excluded there.

### Bounded measurement checks

- The sparse fleet fixture checks one open per observed stream and at most
  4 MiB read per file, including watchdog evaluation. It checks the resulting
  coverage, cursor and service attribution as well as the read counts.
- With two synthetic jobs and 2,049 timestamps per job, emitting both report
  formats took one dataset traversal and 24 digest opens. The single-run
  request opened four collector histories and read 1,172,022 bytes. The
  comparison opened eight and read 2,344,044 bytes. These counters cover
  hashing and collector parsing. They exclude small metadata and log reads.
  The tests independently calculate the expected digest and compare evidence.
  These measurements establish read counts only.
- The probe regression withholds EOF after delivering an acknowledgement.
  Timeout cleanup now gives the two streams one shared 200 ms drain window.
  The original child-process timeout test and the new partial-output test
  passed in both workspace runs.
