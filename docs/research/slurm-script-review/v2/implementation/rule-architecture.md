# Proposal: a catalog-coded rule architecture for hpc-compose, mining and an agent skill (draft, 2026-10-07)

Status: draft for discussion with the user, written after the step 1 assessment ([check-candidates.md](check-candidates.md)). Nothing here is implemented.

## Goal

One rule vocabulary, taken from the catalog, used in three places:

1. **hpc-compose checks** at every stage: validation, lint, preflight (with a profile or live), and runtime advice.
2. **The raw-script analyzer** used for repository mining (`scripts/static_analysis_pilot.py` and its successor).
3. **A general agent skill** that reviews and fixes Slurm job scripts or specs in a coding-agent harness.

Findings should be interpretable without the source code: each one names the catalog entry, its failure mechanism, its consequences, the best practice and the benign cases. Users select and configure rules the way ruff users do.

## What exists today

- Lint findings carry a stable `code` (`HPC001`–`HPC014`, `HPC900`), level, message, service, field, recommendation and optional fix (`src/lint.rs:46-67`). Only `HPC006` is auto-fixable (`src/lint_fix.rs`).
- Validation errors and preflight items have **no codes**; preflight items are `level/message/remediation` (`src/preflight.rs`).
- Lint-only rules **do not run in `up` or `preflight`**. The P/L verification confirmed this: `mem: '4'` gives HPC009 in `lint` but nothing in `up --dry-run`.
- The settings file (`schema/hpc-compose-settings.schema.json`) has `version`, `default_profile`, `defaults`, `profiles`, `resource_profiles` and `watch`, but no lint section.
- `hpc-compose explain` already means field-to-script-line provenance, so rule documentation needs another verb.

## Identifiers: findings are coded by catalog entry

**Proposal: the finding code is the catalog ID** (`AP-C03`). A *check* is an implementation unit; it can emit findings for several entries, and one entry can be reached by several checks or stages. For example, `option-conflicts` emits `AP-A15` (memory options), `AP-E21` (gpus_per_task without a task count) and `AP-E05` (hint with cpu_bind).

The catalog ID is the right anchor for three reasons:

- **Stable.** The 25 hierarchy categories may still move after H3; AP IDs do not.
- **Interpretable.** The letter is the script element (A directives, B sizing, C time, D launch, E placement, F lifecycle, G workflow, H environment, I storage, J hygiene).
- **Complete.** Every catalog field (mechanism group, consequences, best practice, benign cases) attaches to the finding without extra data.

The existing codes stay as **aliases**: `HPC009` becomes `AP-B05`, `HPC012` becomes `AP-D27`/`AP-E02`, `HPC007` becomes `AP-H14`, `HPC014` becomes `AP-A11`, and so on. hpc-compose-internal rules with no catalog entry keep an `HPC` code in a separate namespace, for example `HPC006` (implicit depends_on condition) and the new header-injection guard.

Example human output, modelled on ruff:

```text
warning[AP-C03] no explicit time limit; the partition default applies  (M1.2.1 silent defaults · F5 F1 F4)
  --> compose.yaml:4  x-slurm
  = practice: set x-slurm.time to the expected runtime plus a margin, within the partition limit
  = benign: a long default is fine for short jobs
  = profile: partition 'gpu' DefaultTime=2-00:00:00, MaxTime=7-00:00:00
  help: add `time: "02:00:00"` under x-slurm  (hpc-compose rule AP-C03)
```

JSON output keeps `code` for compatibility and adds `rule` (the AP ID), `legacy_code`, `mechanism` (root, category, group), `consequences`, `practice` and `docs_url`. LSP diagnostics carry the same code with a link.

## Rule registry

One static table, `src/rules/registry.rs`, with one row per rule:

- `code` and `slug`;
- `catalog`: element, hierarchy group, consequences, tier, `conflict`, `scope`;
- `class` from the assessment (prevented, definite, strong, profile, raw-only, runtime);
- default `severity` and `stages` (validate, lint, preflight, runtime);
- `fix` (`safe`, `unsafe`, `suggestion` or none);
- short text: summary, practice and benign cases.

Default severity follows the assessability class:

| Class | Default severity |
| --- | --- |
| definite | error |
| strong | warning |
| strong with `conflict: true` | info |
| profile | warning, only when a profile or live data is available |
| runtime | advice in `inspect`, `rightsize` and `score` |

The text fields are generated from `synthesis/antipatterns.json` for the entries that have checks (about 150), so docs and messages cannot drift from the catalog. A test checks the registry against the catalog: every code exists, the hierarchy and consequences match, and every `now` check in `checks.json` has a registry row. A second test checks every alias.

## Selection and configuration, ruff-style

The configuration lives in a new `[lint]` table of the settings file. The same keys are also accepted as CLI flags (`--select`, `--ignore`):

```toml
[lint]
select = ["ALL"]                        # default: all rules whose class is definite or strong
ignore = ["AP-C03", "M6.2"]             # by AP id or hierarchy node
extend-select = ["info"]                # also show info-level (conflict) rules

[lint.severity]                         # per-rule or per-node overrides
"AP-B06" = "error"
"M3.4" = "info"

[lint.per-service-ignores]
sidecar = ["AP-D13", "AP-D35"]
```

Selectors resolve, from most to least specific, as:

1. an AP id (`AP-B06`);
2. a group (`M1.2.4`), then a category (`M1.2`), then a root (`M1`);
3. an element (`AP-B`);
4. a consequence (`F4`);
5. a tier (`T1`);
6. a stage (`preflight`);
7. `ALL`, or a legacy code.

Ignore beats select at equal specificity, as in ruff. Spec-local suppression uses `x-hpc-compose: {lint: {ignore: [...]}}` at the top level or per service; it is visible to the schema and survives formatting. Every suppression must name a rule code.

## One diagnostics pipeline across stages

| Stage | Today | Proposal |
| --- | --- | --- |
| validate | errors without codes | definite rules emit coded errors (blocking) |
| lint | HPC codes, `lint` only | runs inside `up`, `preflight`, `test` and `germinate` as non-blocking warnings, unless `--no-lint` |
| preflight | uncoded items | profile and live rules emit coded findings; `sbatch --test-only` and `bash -n` become live rules |
| runtime | free-text hints | `rightsize`, `score` and terminal-state hints cite the AP code (for example `AP-B09` after an OOM) |

## Sharing with mining and the skill

- **Export.** `hpc-compose rules --format json` prints the registry. `hpc-compose rule AP-C03` prints one rule with the catalog text, as `ruff rule` does.
- **Raw-script analyzer (mining).** Rules are coded by the same AP IDs, so mining results join with the catalog and with hpc-compose findings, and the paper can report per entry: prevented, detected in specs, detected in raw scripts.
- **Agent skill.** A generated reference, `references/slurm-anti-patterns.md`, is built from the catalog plus `assessment.json`. For every entry it gives:
  - what to look for (symptom);
  - how to decide, by tier: T1 read, T2 Slurm semantics, T3 site facts, T4 measure, T5 ask;
  - what hpc-compose already checks (rule code, stage, fix);
  - the best practice and the benign cases.

  The skill workflow is:
  1. If the user has a spec, run `hpc-compose lint` or `preflight --format json` and explain the findings by rule code.
  2. If the user has a raw script, run the analyzer and review the script against the reference.
  3. For site facts, run read-only `sinfo`, `scontrol` or `sacctmgr`.
  4. For measurements, use `sacct`, `seff` or `hpc-compose stats`.
  5. For intent, ask the user.
  6. Offer migration to hpc-compose where an entry is prevented there.

The agent-skill view in [check-candidates.md](check-candidates.md) counts these modes per category: 100 entries are T1 (read), 88 T2, 99 T3, 84 T4 and 28 T5; 247 are tool-backed.

## Order of work

1. **Registry and aliases.** Map HPC001–HPC014 to AP IDs, add `rule`, `mechanism` and `consequences` to JSON output, add `hpc-compose rule` and `rules`. No behaviour change.
2. **Selection.** Add the `[lint]` settings, CLI flags and spec-local ignores.
3. **Pipeline.** Run lint in `up`, `preflight`, `test` and `germinate` as non-blocking findings, and code the preflight items.
4. **New rules.** Implement the `now` checks on the registry, so each is one module plus registry rows.
5. **Exports.** Export the registry and generate the skill reference (add both to `just docs-check`).

## Decisions for the user

1. **Code format.** `AP-C03` (recommended), compact `C03`, or a hierarchy-based code such as `M121-03` (less stable while H3 is open).
2. **Lint in `up` and `preflight`.** Should lint findings appear there by default, as non-blocking output?
3. **Skill packaging.** Extend `skills/hpc-compose/`, or ship a separate general skill (for example `skills/slurm-job-review/`) that works without hpc-compose and delegates to it when present.
4. **Spec-local suppression.** A typed `x-hpc-compose.lint.ignore` key (recommended) or YAML comments such as `# hpc-compose: ignore[AP-D13]`.
