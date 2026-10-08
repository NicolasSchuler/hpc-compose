# Repository mining and correction: protocol (draft, 2026-10-06)

This protocol covers paper parts 2 and 3: mining public Slurm job scripts for the catalog's anti-patterns, and correcting them with hpc-compose. It builds on the frozen v2 catalog (`synthesis/antipatterns.json`, 399 entries), the hpc-compose coverage mapping (`synthesis/coverage/*.jsonl`) and the review protocol's §12 outline. Status: **draft for the user's review (gate H-M0)**.

## 1. Contribution and research questions

The tool is the instrument, not the contribution. The contribution is a measurement nobody has made, plus an architecture result: which defect classes a specification layer prevents, which it detects, and which escape it.

- **RQ-M1 Prevalence.** How often do the catalog's script-visible anti-patterns occur in public Slurm job scripts, per element and theme, and how do they co-occur? Do AI/ML scripts differ from traditional HPC scripts?
- **RQ-M2 Detection.** How accurately can a raw-script analyzer decide them (precision, recall, decision coverage), and how do existing Slurm linters compare on the same ground truth?
- **RQ-M3 Prevention layers.** When affected scripts are re-expressed as hpc-compose specifications, which anti-pattern instances become unrepresentable (P), which are flagged (L, or a new S check), and which escape through pass-through text (R/N)? Does the observed outcome match the predicted coverage class?
- **RQ-M4 Corpus-observed patterns.** Which recurring problems appear in real scripts that the literature-derived catalog lacks (provenance C)?

## 2. Rule selection (gate H-M1)

Source: `mining/rule-candidates.json`, generated from the catalog and the coverage mapping.

- **Eligible:** detectability tier T1 (script text) or T2 (resolved values and in-script data flow), `scope: in`, coverage class not M or N. That gives **178 entries** across all ten elements (A 18, B 10, C 6, D 31, E 19, F 19, G 22, H 22, I 8, J 23). T3 entries need a site description and T4 entries need runtime data, so both are out of scope for prevalence; this is reported as a limitation.
- **Evidence:** 103 eligible entries have three or more independent source families, 61 have five or more. 45 are covered by at least one baseline linter rule (slurm-lint 35, hpclint 10, easchmann/slurm-lint 4).
- **hpc-compose coverage after detection waves 1 and 2 and the safe-check batch (2026-10-07).** `rule-candidates.json` keeps the S13 class in `coverage` and adds the current class in `coverage_now`. Of the 178 eligible entries, 110 are now prevented or detected at spec level (P 20, L 90; at S13: P 17, L 20), 13 remain feasible spec checks (S) and 55 are raw-script only (R). Of the 61 entries with five or more families, 37 are P/L now. For RQ-M3 this means most selected rules have a concrete predicted outcome (a named rule or validation error) instead of a proposal.
- **Selection for the detector (about 30–40 rules):**
  1. every eligible entry with five or more source families whose predicate is decidable from a single script file;
  2. every eligible entry that a baseline linter also covers, so that the comparison has a shared denominator;
  3. at least two rules per element, to keep the measurement representative of the catalog;
  4. entries whose symptom is submission behavior across jobs (for example AP-G01, AP-G02, AP-G19) only when they are visible in a driver script in the same repository (a loop around `sbatch`, polling `squeue`).
- **Proposed ranking (2026-10-07, for H-M1):** [`mining/rule-list.md`](mining/rule-list.md), also recorded as `rank` and `selection` in `rule-candidates.json`. It takes criterion 2 together with criterion 1 first (20 entries with five or more families and baseline coverage), then the remaining entries with five or more families by family count up to 36 rules, then tops up to two rules per element (criterion 3): 38 rules, predicted classes L 27, S 3, R 6, P 2. Four G entries need a driver script (criterion 4) and are marked. Criterion 1's single-file decidability is not yet checked per entry; it is part of the H-M1 review and the rule specification below.
- **Rule specification:** each selected rule gets a record in the template of `../analyzability.md` (inputs, predicate, legitimate cases, undetermined conditions, output) before it is implemented. Conflict-flagged entries (`conflict: true`) carry their site conditions into the "legitimate cases" field. Paired entries such as AP-A18 (partition given vs. omitted) are measured as observations ("partition omitted"), not as defects.

## 3. Sampling frame and corpus

**Unit of analysis.** A *job script*: a file with at least one `#SBATCH` line. Secondary units: *driver scripts* (files that call `sbatch`), *repositories*, and *near-duplicate clusters*. Results are always reported with their unit.

**Sources.**

- **GitHub code search** through the existing bounded, read-only collector (`scripts/repository_mining.py`, schema 1; no downloaded code runs). The code search API returns at most 1,000 results per query, so queries are partitioned by file extension (`.sh`, `.slurm`, `.sbatch`, `.bash`, `.job`, none) and file-size bands until each partition is below the cap. The search date, query, partition and reported totals go to `mining/collection-log.jsonl`.
- **Reproducibility snapshot.** Every collected file is recorded with repository, commit SHA, path and blob SHA. The Software Heritage ID (SWHID) is added where the archive has the commit, so that the corpus can be re-materialized. A pinned dataset such as The Stack v2 is used as a cross-check of coverage (share of its `#SBATCH` files that the GitHub frame also found), not as a second frame, because of its licensing and cut-off date.

**Exclusions.**

- Forks, mirrors and vendored copies; the hpc-compose repository; linter repositories and their test fixtures, whose positive examples would inflate prevalence.
- Unrendered templates (Jinja `{{ }}`, `${{ }}`, `@VAR@`, cookiecutter). These are counted and reported separately, because a generator, not a user, writes them.
- Documentation snippets in `.md`/`.rst`. These are a different population, already sampled as grey literature (G1/G5).
- Files above 1 MB or binary files.

**Deduplication.** Exact duplicates by normalized content hash (whitespace, comments other than `#SBATCH`, and user-specific paths normalized). Near duplicates by MinHash over token 5-shingles with Jaccard ≥ 0.8, clustered. Prevalence is reported per unique script and per cluster (one representative per cluster).

**Strata.** AI/ML vs. traditional HPC, from lexical cues (torch, tensorflow, jax, deepspeed, accelerate, vllm, transformers, `torchrun`, `--gres=gpu`) checked on a labeled subsample. Organization vs. personal account. Repository activity (last commit year). Template-derived (cluster size ≥ 5) vs. bespoke.

**Size.** Collect until the frame is exhausted or until 50,000 unique scripts, whichever comes first. Size and stopping point are recorded.

**Privacy and licensing.**

- Only aggregates and short synthetic examples are published. The released artifact contains identifiers (repository, commit, path, SWHID) and labels, not file contents.
- Personal data (user names in paths, e-mail addresses in `--mail-user`, account and project IDs) is redacted in every stored excerpt.
- The analysis reads files lexically and never executes them.

## 4. Detector

**Design (settled 2026-10-07: Rust analyzer inside hpc-compose, replacing the standalone Python detector drafted here).** `hpc-compose scan` (`src/shell_scan/`) reads each script lexically and never executes it. It has three layers:

1. **Directive layer:** Slurm's own scanning rules. Directives are read until the first executable line, short options and unique abbreviations are normalized, and lines that look like directives but are not read (`# SBATCH`) are reported.
2. **Command model:** a bounded bash lexer (words, separators, background `&`, `&&`/`||`, loop and condition nesting, redirections, nested `$(...)`, heredocs skipped, continuations joined) with literal `export`/assignment tracking.
3. **Rules:** 89 catalog codes, each tied to the script kinds it applies to (batch, driver, and the spec fragments service, setup, prepare). The same rules run in `lint` over a spec's shell text, so paper parts 2 and 3 use one implementation.

Coverage of the proposed rule list (`mining/rule-list.md`, `scan` column in `rule-candidates.json`): 35 of 38 rules, and 84 of the 178 eligible entries. Not covered: AP-D30 (needs node core counts), AP-J02 and AP-A36 (not visible in a script). For double-blind review, the artifact ships the analyzer with neutral naming.

**Output per rule and script:** detected, not detected (within the checked scope), or undetermined with a reason. Undetermined reasons include computed values, sourced files, unknown wrappers, site-dependent defaults and an unsupported launcher. Undetermined results are never counted as negatives. **Implemented (2026-10-08):** `scan --format json` gives each checked rule's outcome per script (`detected`, `not_detected`, `undetermined` with reasons). Rules that report an absence (no `wait`, no environment setup, no rank handling, ...) are undetermined, whether or not they fired, when the script holds unread code that could supply the mitigation or bring in the problem: a sourced file (environment activation excepted), `eval`, a wrapper script, a command held in a variable, an interpreter program for rules that claim something about the program, or a conda module for AP-H04. Rules about what the file itself states stay decided. A development trial on 157 scripts (`mining/scan-trial.md`) left 7.2% of rule × script outcomes undetermined; its repositories (`mining/dev-trial-repositories.json`) are excluded from the evaluation corpus. Script templates (`<%`, `{{`, `{%`, `$<<` placeholders) make the directive rules undetermined, and their missing-directive findings are withdrawn. Directive values from the `sbatch` command line or `SBATCH_*` variables are outside the file and not modeled.

**Implementation.** Rust, in `src/shell_scan/` (see above); rule IDs are the catalog codes, as in lint.

**Baselines.**

- dorukozturk/slurm-lint (71 rules), hpclint (30 rules), easchmann/slurm-lint, each at its pinned commit from G4.
- ShellCheck, for the hygiene element J.

Each baseline rule is mapped to catalog entries using the existing G4 tool-rule instances. Known baseline errors found in the review are reported: the claim that `%j` makes array logs overwrite each other, the nonexistent `srun --bkill-on-exit`, and the nonexistent `TORCH_DIST_TIMEOUT_SEC` (`checks.md`, K4, K5, K7).

## 5. Ground truth and evaluation (gate H-M2)

**Samples.**

- **Development sample:** 100 scripts, random and stratified, used only to build and debug rules.
- **Held-out evaluation sample:** about 300 scripts, drawn after the rules are frozen.
  - Two-thirds are a stratified random sample over strata and clusters.
  - One-third is drawn per rule from detector-positive, detector-negative and undetermined cases, so that rare rules get enough positives.
  - The rule-enriched part carries inverse-probability weights, so that the evaluation is not built only from tool positives.

**Labeling.**

- **Labelers:** an Opus agent labels every held-out script against the selected rules, blind to detector and baseline output. The agent sees the catalog entry, its conditions and benign cases, and the script.
- **User adjudication:** the user labels a random 20% blind and adjudicates every Opus–detector disagreement. Agreement between the user and Opus (κ) is reported per rule group. AI–AI agreement is not presented as human agreement.
- **Label values:** present, absent, or cannot tell from the file. "Cannot tell" is kept, not forced into a binary label.

**Metrics.**

- **Per rule:** precision, recall, decision coverage (decided ÷ eligible) and the distribution of undetermined reasons, each with Wilson 95% confidence intervals and explicit denominators. The same metrics are computed for each baseline on the rules it covers.
- **Per element:** macro averages, plus a matrix of which tool decides which entry.

**Development discipline.** Rules are frozen (commit hash recorded) before the held-out sample is drawn. Changes made after evaluation are reported as such.

## 6. Prevalence and co-occurrence (RQ-M1, RQ-M4)

- **Unbiased prevalence:** estimated from the weighted held-out labels, per rule, per element and per stratum, with confidence intervals.
- **Corpus scale:** the detector is run on the full corpus. Its raw detection rates are reported next to rates adjusted for measured precision and recall (Rogan–Gladen style), and the undetermined share is reported for each rule. When adjusted and sample-based estimates disagree, the sample-based one is primary.
- **Co-occurrence:** themes co-detected in the same script (φ or lift with confidence intervals), and the number of distinct anti-patterns per script.
- **Stratum comparisons:** AI/ML vs. traditional, organization vs. personal, template vs. bespoke and by activity year, as odds ratios with confidence intervals. No significance testing across all rules without correction (Holm).
- **Corpus-observed stream (C):** open coding of the held-out sample for problems not in the catalog. Recurring ones (two or more independent repositories) become candidate catalog entries with provenance C. They are listed separately and not merged into the literature-derived catalog without the user's review.

## 7. Correction with hpc-compose (RQ-M3, paper part 3)

**Sample.** 50 affected scripts from the held-out sample, stratified by element and by predicted coverage class. Each must contain at least one confirmed anti-pattern.

**Translation.** Each script is re-expressed as an hpc-compose specification:

- The candidate agent skill (catalog-driven review and migration, `skills/hpc-compose/`) produces a first translation.
- Opus reviews it and the user spot-checks.
- Translations follow the script's evident intent. Where intent is unclear, the translation keeps the original behavior and records the ambiguity.

**Outcome per confirmed anti-pattern instance:**

- **P:** unrepresentable in the spec, or rendered correctly.
- **L:** flagged by an existing lint, validation or preflight rule.
- **S:** flagged by a new spec-level check implemented in part 3.
- **Escapes:** survives through pass-through text (commands, hooks, raw options); the boundary is recorded.
- **Not applicable:** the practice has no counterpart in the spec.

Observed outcomes are compared with the predicted coverage class from `synthesis/coverage/*.jsonl` (agreement and confusion matrix). This is the empirical test of the prevention-layer mapping.

**Semantic preservation.** For every translation, the effective allocation and launch are compared between the original script and the rendered script: parsed directives, step geometry, environment and order. A subset of 10–15 runs on the local Slurm dev cluster (`scripts/devcluster*.sh`) or a real cluster checks that both versions complete with the same outputs.

**New checks.** Detection waves 1 and 2 and the safe-check batch (2026-10-07, before mining; see `implementation/checks.json` and `implementation/rule-map.json`) implemented the defect fixes and the wave 2 checks, so 29 of the 38 proposed rules already have an L or P prediction. The S checks still open after mining are chosen by measured prevalence × consequence severity × predicate simplicity, from the S proposals in the coverage files and waves 3–4 of `implementation/check-candidates.md`. Each new rule gets tests in the repository's existing style. Because the checks predate the corpus, the correction experiment tests them on unseen scripts rather than on the scripts they were tuned to.

**Known defects.** The defects found during coverage mapping (the HPC002 ratio, `#SBATCH --cpu-bind`, step `cpus_per_task` inheritance, bare memory values read as bytes in `rightsize` and `score`, signal forwarding, header injection and others; `handoff-detection.md`) were fixed in wave 1, each with a regression test. Wave 2 also showed that four of hpc-compose's own multi-node examples leave one CPU core for four GPUs (AP-B32); whether to fix them is open in `STATE.md`.

**Agent skill.** Evaluated on the same labeled sample:

- review mode: precision and recall of its findings against the ground truth;
- migration mode: translation success, semantic-preservation failures, and anti-patterns removed or introduced.

## 8. AI use and reporting

- **Models:** Sonnet does collection triage, the stratum heuristics' checks and code exploration. Opus does labeling, translation review and adjudication preparation. Every AI decision is logged with model, prompt file and date (RAISE).
- **Human role:** the user is the single human validator (gates H-M0, H-M1, H-M2 and the correction spot-checks). This is a limitation stated in the paper.
- **Artifact:** collector, detector, rule specifications, identifiers, labels, weights, analysis scripts and the hpc-compose changes, with frozen commits.

## 9. Threats to validity

- **Construct.**
  - A detected pattern is a risk, not a demonstrated failure.
  - Benign cases and site conditions from the catalog are encoded as legitimate cases, but some intent remains unknowable (T5).
- **Internal.**
  - Opus labels can share the detector author's reading of the catalog; blind labeling, user adjudication and κ reporting address this.
  - Rule freezing before evaluation is required.
- **External.**
  - Public GitHub scripts are not the scripts that centers run. Private, institutional and generated scripts are under-represented.
  - The G1 sample excludes non-English centers.
  - T3 and T4 anti-patterns are not measured.
- **Reliability.** Code search results change over time. The commit and blob pins, SWHIDs and the collection log make the corpus reproducible.

## 10. Schedule (abstract 2026-11-09, paper 2026-11-16)

| Week | Dates | Work | Gate |
| --- | --- | --- | --- |
| 1 | 10-07 to 10-13 | Protocol review; rule selection and specifications; scale the collector; collect and deduplicate | H-M0 (this draft), H-M1 (rule list) |
| 2 | 10-14 to 10-20 | Detector for the selected rules on the development sample; run the baselines; label the development sample | |
| 3 | 10-21 to 10-27 | Freeze rules; draw and label the held-out sample; user adjudication; accuracy | H-M2 (adjudication, about 6–8 hours of user time) |
| 4 | 10-28 to 11-03 | Prevalence at scale; correction study; implement top S checks and defect fixes in hpc-compose | |
| 5 | 11-04 to 11-09 | Write-up; abstract | |
| 6 | 11-10 to 11-16 | Paper | |

Fallback if week 3 slips: reduce to the rules with five or more source families plus the baseline-shared rules, and report the others as specified but not evaluated.

## 11. Open decisions for the user

1. **Rule count:** 30–40 rules (proposed) or fewer, deeper rules.
2. **Corpus cap:** 50,000 unique scripts, or stop at frame exhaustion.
3. **Detector placement:** decided 2026-10-07: Rust analyzer in hpc-compose (`hpc-compose scan`), anonymized in the artifact.
4. **Your labeling budget:** 20% blind subset plus disagreements (proposed), or more.
5. **Correction sample size:** 50 (proposed), and whether real-cluster runs are possible beyond the dev cluster.
