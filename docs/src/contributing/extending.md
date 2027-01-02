# Extending hpc-compose

These checklists name the files to change for the most common additions. Use
them while you work and again when you review. Paths are relative to the
repository root.

Read [Architecture](../architecture.md) first for how the modules fit together.
For setup and quality gates, see
[CONTRIBUTING.md](https://github.com/NicolasSchuler/hpc-compose/blob/main/CONTRIBUTING.md).

| You want to add | Size | What catches a missed step |
| --- | --- | --- |
| [A CLI command](#add-a-cli-command) | About 10 files | Tests compare help, policy, schemas and docs with the real command list |
| [A spec field](#add-a-spec-field) | 6–10 files | Tests compare the schema with the Rust types. Two steps have no test. |
| [A lint rule](#add-a-lint-rule) | 3–4 files | A test compares the rule catalog with the docs table |
| [A report format](#add-a-report-format) | About 6 files | Manual page check |
| [A metrics collector](#add-a-metrics-collector) | About 20 files | Partly covered. Follow the list closely. |
| [A runtime backend](#add-a-runtime-backend) | About 30 files | Exhaustive `match` arms, where they are used |

## Rules for every change

- **Keep dependencies pointing down.** `tests/architecture_contracts.rs` lists every
  top-level module and its layer in the `LAYERS` table. A module may only use
  modules in its own layer or below, and cycles fail. A new top-level module needs
  an entry there and in `ARCHITECTURE.md`. Do not add to `ALLOWED_EXCEPTIONS` to
  get a build through.
- **Keep JSON output compatible.** `schema/outputs/released/` holds the output schemas of
  the released contract. Because these schemas describe producer outputs read by existing
  consumers, compatibility is covariant: the test
  `output_schemas_are_backward_compatible_with_released_baseline` fails if you remove a
  property, drop a `required` field, widen a field's type (such as `string` to
  `string | null` or `integer` to `number`), remove a string enum variant, or break or
  widen a `oneOf`/`anyOf`/`allOf` branch. Additive optional fields, additive string enum
  variants, newly guaranteed `required` fields, and type narrowings (such as `string | null`
  to `string`) remain compatible without bumping `schema_version`.
- **Regenerate, don't edit, generated files.** The commands are under
  [Regenerate and check](#regenerate-and-check).
- **Test what a user sees.** Prefer command-line tests with the fake Slurm tools in
  `tests/support/`. Register a new test file in one harness in `tests/harnesses/`.

## Add a CLI command

1. `src/cli/commands/`: add the variant to the family enum it belongs to
   (`AuthoringCommand`, `SubmissionCommand`, `ObservationCommand`, `ReportsCommand`,
   `LifecycleCommand` or `AccessCommand`), with help text.
2. `src/cli/help.rs`: list a new top-level command in exactly one `WORKFLOW_GROUPS` entry.
3. `src/commands/<family>.rs`: dispatch it. Families never call each other.
4. `src/commands/runtime/<file>.rs`, or the matching file in `src/commands/`: write the handler.
5. `src/commands/mod.rs`: decide in `offline_rejection_reason` whether it works with `--offline`.
6. `src/output/`: add the text output in the module for its topic, such as `status/`, `jobs/` or `stats/`.
7. `src/output/contract.rs`: for `--format json`, add the envelope and an `output_schemas!`
   entry, then regenerate the schemas.
8. `agent-command-policy.toml`: classify its effects and authorization tier, then
   regenerate the agent files.
9. `docs/src/cli-reference.md`: describe it. If it has `--*-bin` options, add it to the tool override table.
10. Regenerate the manual pages and add a command-line test.

Tests in `src/cli/help.rs`, `src/output/contract.rs`, `tests/agent_policy.rs` and
`tests/docs_examples.rs` fail if steps 2, 7, 8 or 9 are missing.

## Add a spec field

This covers `slurm.*` and `services.<name>.*`.

1. `src/spec/slurm/`, `src/spec/service.rs` or the file for its topic: add the typed field.
   Prefer an enum or a validated type over a plain string.
2. `src/spec/validation.rs`: a new top-level or service key also goes in `ROOT_ALLOWED_KEYS`
   or `SERVICE_ALLOWED_KEYS`. Add checks for its value here or in the type's `validate`.
3. If the value ends up in an `#SBATCH` line, call `validate_sbatch_safe_string`.
   It rejects line breaks. **No test reminds you.**
4. `src/spec/raw_options/`: reject the same option in `submit_args` or `extra_srun_args`.
5. `src/spec/effective.rs`: include it in the effective configuration that `config` prints.
6. `src/planner/`: only if the value needs normalizing or depends on other fields.
7. `src/render/sbatch.rs` for a job directive, or `src/render/command.rs` for an `srun` argument.
8. `src/job/model.rs`: comparisons hide a setting's value unless `public_config_value` allows it.
   Add the field to `RESOURCE_FIELDS` or `SERVICE_RESOURCE_FIELDS` only if its value is never
   private. If it can hold a secret, check `src/redaction/` too. **No test reminds you.**
9. `schema/hpc-compose.schema.json`: edit by hand.
10. `docs/src/spec-reference.md`, and an example if it helps.

`tests/release_metadata.rs` and `tests/cli_spec.rs` compare the schema's keys and
enum values with the Rust types.

## Add a lint rule

1. `src/findings.rs`: add a `RULE_HPC…` constant with the next free code, its level and
   a title, and add it to `LINT_RULES`. Never reuse a retired code.
2. `src/lint/mod.rs`: write the check and call it from `analyze_plan_with_raw_spec`.
   Create findings with `LintFinding::from_rule`. Checks that compare resource requests
   belong in `src/lint/resource_checks/`, which `preflight` and `up` also run.
3. `docs/src/lint-rules.md`: add one table row that starts with the code. The test in
   `src/findings.rs` compares this table with `LINT_RULES`.
4. `src/lint_fix/`: only if the fix is certain and keeps the meaning of the file.
   Add a `SuggestedFix` variant and use `LintFinding::from_rule_with_fix`.
5. Test one spec that triggers the rule and one close case that must not.

## Add a report format

1. `src/report/<format>.rs`: write the renderer. Use the redacted model that
   `src/report/mod.rs` already builds. Do not read job files again.
2. `src/report/mod.rs`: declare the module, add a field to `SingleRunArtifactOutputs`
   and handle it in `write_single_run_artifacts`. Comparison reports use `ReportOutputs`
   and `write_comparison`.
3. `src/cli/commands/`: add the option to `Stats`, and to `Diff` if it can compare runs.
4. `src/commands/reports.rs`, `src/commands/runtime/stats.rs`, and `src/commands/runtime/diff.rs`: pass the option through.
5. `docs/src/runtime-observability.md` and `docs/src/cli-reference.md`: document it, then
   regenerate the manual pages.
6. `tests/report_single_run.rs` or `tests/report_comparison.rs`: check the content, that
   repeated runs give the same bytes, and that private values stay out.

The HTML report's scripts and styles live in `src/report/assets/` (`assets/app/*.js`,
`assets/ports/*.js`, and `assets/report.css`). Render visual changes and look at the result
before you submit them.

## Add a metrics collector

A second vendor for an existing signal is a small change: AMD GPUs, for example, write the
same `gpu.jsonl` rows as NVIDIA GPUs. A new kind of signal touches every step below.

**Collect it in the job:**

1. `src/spec/observability.rs`: add a `MetricsCollector` variant.
2. `src/spec/slurm/`: decide in `metrics_collectors` and `effective_metrics_collectors`
   whether it is on by default. `src/commands/runtime/mod.rs` has a default list as well.
3. `src/tracked_paths.rs`: add a `MetricsFile` variant and include it in `MetricsFile::ALL`.
   Use it everywhere instead of writing the file name again.
4. `src/render/shell/metrics_<name>.bash`: write the sampler. Bound every external command
   with a timeout and record missed samples in `coverage.jsonl`. Include the file in
   `src/render/metrics.rs` and set its variables in `src/render/runtime_env.rs`.
5. `src/preflight/tools.rs`: check that the tool it needs exists.
6. `src/lint/mod.rs`: if it starts an `srun` step on multi-node jobs, count it in the
   `HPC015` step budget.

**Read and show it:**

1. `src/job/sampler_protocol/`: define the row type. Readers in `src/job/telemetry.rs`,
   `src/job/telemetry_summary/` and `src/job/stats/` use it.
2. `src/insight/run_telemetry/` and `src/insight/files.rs`: calculate totals once, here,
   so that `watch`, `stats` and reports agree.
3. `src/watch_ui/`: update `sampler/`, `telemetry/` and `charts/`.
4. `src/report/`: update `series/`, `svg/`, `html.rs` and `assets/`.
5. `src/output/stats/`: add text, CSV and JSON Lines output, then regenerate the schemas.

**Share it safely:**

1. `src/job/bundle/allowlist/`: exports leave out a metrics file until you add it to
   `ALLOWLISTED_METRIC_FILES`.
2. `src/job/bundle/export/`: replace node names, user names and device IDs with pseudonyms.
3. `schema/hpc-compose.schema.json` and `docs/src/telemetry-methodology.md`: add the
   collector name and explain how the value is measured and what a gap means.

## Add a runtime backend

This is the largest change. Agree on the design in an issue first.

1. `src/spec/compose.rs`: add the `RuntimeBackend` variant and answer each capability method,
   such as `is_containerized`, `uses_sif`, `supports_bind_mounts` and `supports_image_prepare`.
   Elsewhere, ask these methods instead of comparing with a variant.
2. `src/context/`: add the tool to `ResolvedBinaries`, the settings and the defaults.
   `src/cli/commands/` needs the matching `--<tool>-bin` option on each command that uses it.
3. `src/prepare/backend.rs`: implement `ContainerPrepareBackend`, or reuse the SIF
   implementation. Select it in `src/prepare.rs` and pass its options through `src/prepare/options.rs`.
4. `src/runtime_plan.rs` and `src/planner/`: set the image format and cache paths.
5. `src/render/command.rs`: build the launch command. Check `service.rs`, `local.rs` and
   `options.rs` in the same folder.
6. `src/preflight/`: check that the tool is installed and usable.
7. `src/commands/`: pass the binary option through. `commands/doctor/checks.rs` and
   `commands/runtime/local.rs` have backend-specific code.
8. `src/cache/observation.rs` and `src/cluster/`: recognize its images, and detect it in cluster profiles.
9. `schema/hpc-compose.schema.json`, `docs/src/runtime-backends.md`, `docs/src/support-matrix.md`
   and an example.
10. Add render tests and a command-line test with a fake binary. State clearly in the support
    matrix what was tested on a real cluster.

`SubmissionBackend` in `src/job/model.rs` is something else: it records whether a job went to
Slurm or ran locally. Use its methods (`is_local`, `observes_scheduler`,
`uses_slurm_accounting`, `default_state_source_label`) when behavior depends on that.

## What not to add

Some boundaries are fixed on purpose: one Slurm allocation per application, no other
scheduler, and no daemon, HTTP client or language model in the core program. Put new
notification channels in the [menu bar companion](../menu-bar-companion.md). It runs as a
separate program and uses only the CLI's JSON output.

## Regenerate and check

| What changed | Command |
| --- | --- |
| Commands, options or help text | `cargo run --locked --features manpage-bin --bin gen-manpages` |
| JSON output types | `cargo test --locked bless_output_schemas -- --ignored` |
| `agent-command-policy.toml` | `python3 scripts/generate_agent_assets.py` |

Then run `just check`, plus `just docs-check` for documentation and `just examples-check`
for examples or generated scripts.

## Related Docs

- [Architecture](../architecture.md)
- [Lint rules](../lint-rules.md)
- [JSON output](../json-output-stability.md)
- [YAML fields](../spec-reference.md)
- [Roadmap](../roadmap.md)
