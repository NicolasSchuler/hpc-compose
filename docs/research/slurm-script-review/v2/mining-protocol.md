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
- **Selection for the detector (about 30–40 rules):**
  1. every eligible entry with five or more source families whose predicate is decidable from a single script file;
  2. every eligible entry that a baseline linter also covers, so that the comparison has a shared denominator;
  3. at least two rules per element, to keep the measurement representative of the catalog;
  4. entries whose symptom is submission behavior across jobs (for example AP-G01, AP-G02, AP-G19) only when they are visible in a driver script in the same repository (a loop around `sbatch`, polling `squeue`).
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

**Design.** A standalone raw-script analyzer with a neutral name, for double-blind review. It parses with tree-sitter-bash (fallback: a lexical directive scanner) and applies three layers:

1. **Directive layer:** Slurm's own scanning rules. Directives are read until the first executable line, values are literal, and the precedence of command line, environment and script is applied.
2. **Bounded value resolution:** literal assignments and `export` statements, `SLURM_*` variables with known semantics, and launcher arguments (`srun`, `mpirun`/`mpiexec`, `torchrun`, `accelerate launch`).
3. **Bounded control flow:** background launches, `wait`, `trap`, exit paths and loops around `sbatch`/`squeue`.

**Output per rule and script:** detected, not detected (within the checked scope), or undetermined with a reason. Undetermined reasons include computed values, sourced files, unknown wrappers, site-dependent defaults and an unsupported launcher. Undetermined results are never counted as negatives.

**Implementation.** Python in the review artifact, with hpc-compose's existing static-analysis vocabulary reused for rule IDs where they overlap. Rules that hpc-compose can also check at spec level (class S) are ported into the Rust lint layer only in part 3 (§7).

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

**New checks.** The S checks implemented in part 3 are chosen by measured prevalence × consequence severity × predicate simplicity, from the S proposals in the coverage files. Each new rule gets tests in the repository's existing style.

**Known defects.** Defects found during coverage mapping are fixed in part 3, each with a regression test. The list is in `STATE.md`: the HPC002 ratio, `#SBATCH --cpu-bind`, step `cpus_per_task` inheritance, bare memory values read as bytes in `rightsize` and `score`, and others.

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
3. **Detector placement:** standalone in the artifact (proposed, simpler for double-blind review) or as an hpc-compose subcommand.
4. **Your labeling budget:** 20% blind subset plus disagreements (proposed), or more.
5. **Correction sample size:** 50 (proposed), and whether real-cluster runs are possible beyond the dev cluster.
