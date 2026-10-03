# ICPE 2027 direction: performance anti-patterns in Slurm job scripts

- **Date:** 2026-09-28
- **Status:** chosen direction; replaces every earlier `icpe-2027-*` plan (those are stale and
  should not be used for decisions)
- **Target:** ICPE 2027 Research Track — abstract **Mon, Nov 9, 2026**, paper **Mon, Nov 16,
  2026** (AoE), 10 pages excl. references, double-anonymous. Paper type: *Empirical /
  Experience / Reproduction / Case Study (EERCS)* or regular research paper
  ([important dates](https://icpe2027.spec.org/important-dates/),
  [research track](https://icpe2027.spec.org/tracks-and-submissions/research-paper-track/))

**Follow-up evidence (2026-10-03):** the [SLR report](../research/slurm-script-review/report.md)
qualifies the initial novelty, prevalence and cost hypotheses below. The
[automatic analyzability assessment](../research/slurm-script-review/analyzability.md)
supersedes the draft catalog's detectability and precision assumptions with a scoped pilot,
current implementation boundaries and requirements for validation.

## 1. Thesis in one paragraph

Hundreds of thousands of Slurm job scripts are public, and every HPC center warns its users about
the same handful of mistakes — missing binding, thread oversubscription, ignored `#SBATCH` lines,
`sleep`-based synchronization, mismatched launcher and resource requests. Nobody has catalogued
these anti-patterns systematically, measured how common they are, determined which of them can be
detected statically, or measured what each one costs. This paper does all four, and maps every
anti-pattern to the architectural layer at which it can be prevented: unrepresentable in a
declarative specification, detectable by a linter, detectable only with a site description, or
observable only at runtime.

**The paper is about job scripts, not about hpc-compose.** hpc-compose appears only as an existence
proof for the "unrepresentable by construction" layer, referred to in the third person or not
named at all.

## 2. Why this is a gap (verified 2026-09-28)

| Neighbour | What it covers | Why it is not this paper |
| --- | --- | --- |
| Bash, Dockerfile, IaC, GitHub Actions smell studies ([DRIVE](https://arxiv.org/pdf/2212.05648), [GLITCH](https://arxiv.org/pdf/2205.14371), [GHA workflows](https://arxiv.org/pdf/2507.18062)) | Mining + smell catalogs for neighbouring script types | No Slurm/batch job scripts; no performance cost |
| [HPC performance bugs, MSR'23](https://foyzulhassan.github.io/files/MSR23_HPC.pdf) | Performance bugs in HPC *application code* | Not job scripts / launch configuration |
| [HPC Wiki job classification](https://hpc-wiki.info/hpc/Job_Classification) | Inefficiency patterns with detection rules | Runtime telemetry only; not a static catalog; no prevalence |
| [Perlmutter utilization study](https://arxiv.org/pdf/2301.05145) | >15% of GPU-hours with idle GPUs | Site-side telemetry; no attribution to script causes |
| [hpclint](https://github.com/vaniwalvekar/hpclint) | Early Slurm-script linter (config-driven limits, `$HOME` I/O, core overflow) | 0 stars, TestPyPI only, no evaluation; usable as a baseline detector |
| ShellCheck, `sbatch --test-only` | Shell errors; request vs site limits | ShellCheck ignores `#SBATCH`; `--test-only` sees no anti-patterns |
| Site docs (NERSC, LUMI, OSC, Princeton, Pitt, Yale, HPC Wiki, …) | Individual warnings | Scattered, unquantified, unmeasured cost |
| Isolated cost measurements ([CP2K binding +9.5%](https://arxiv.org/pdf/2109.04536), [CARAML GPU affinity](https://arxiv.org/pdf/2409.12994)) | One anti-pattern, one application | No catalog, no prevalence |

No study mining Slurm job scripts was found in three independent searches. **Still to do:** a
targeted check of PEARC, HUST, SC workshops and Google Scholar ("batch job scripts", "HPC job
scripts", "PBS/Slurm" + "smells"/"lint") before the abstract deadline.

## 3. Data availability (measured 2026-09-28, GitHub code search via `gh api search/code`)

| Query | Files |
| --- | --- |
| `#SBATCH` (all files) | ~1,302,000 |
| … `extension:sh` / `.slurm` / `.sbatch` | ~825,000 / ~239,000 / ~118,000 |
| `"#SBATCH --cpus-per-task"` | ~652,000 |
| `"#SBATCH --gres"` / `"#SBATCH --gpus"` | ~304,000 / ~111,000 |
| `OMP_NUM_THREADS` + `#SBATCH` | ~136,000 |
| `singularity` / `apptainer` / `enroot` + `#SBATCH` | ~58,000 / ~40,000 / ~2,600 |
| `torchrun` / `vllm` + `#SBATCH` | ~27,000 / ~17,000 |
| `"cpu-bind"` + `#SBATCH` | ~15,000 |
| `#PBS` (for comparison) | ~264,000 |

Caveats:

- Counts are token matches and include documentation (the top 30 hits were mostly `README.md`) and
  near-duplicate templates. The deduplicated script population is estimated at a few hundred
  thousand. That is ample.
- The search API returns ≤1,000 results per query at ~10 queries/min. Full harvesting needs query
  partitioning (size/extension/filename), repository cloning, or a snapshot dataset.
- Early signal: ~304k files request GRES but only ~15k mention CPU binding at all. Indicative only.

## 4. Research questions

| RQ | Question | Method | Output |
| --- | --- | --- | --- |
| **RQ1 Catalog** | Which performance anti-patterns in Slurm job scripts do HPC centers document, and how widely? | Multivocal (grey-literature) review of 30–50 HPC center documentation sites + Slurm docs | Catalog with source provenance, number of sites mentioning each item, claimed consequence |
| **RQ2 Detectability** | Which anti-patterns are statically detectable, at what precision and recall, and at which layer? | Tier classification (§5); detector implementation; hand-labelled sample as ground truth | Per-pattern tier, precision/recall, "undetermined" rate |
| **RQ3 Prevalence** | How common is each detectable anti-pattern in public job scripts? | Detector over a sampled, deduplicated corpus; stratify by domain (AI vs traditional), container use | Prevalence with confidence intervals; co-occurrence |
| **RQ4 Cost** | What does each anti-pattern cost when present? | Inject each anti-pattern into reference workloads on a real cluster; compare with the corrected variant | Slowdown, wasted core-/GPU-hours, failure rate per anti-pattern |
| **RQ5 Origin** *(stretch)* | Do anti-patterns propagate from HPC center documentation and tutorial templates? | Near-duplicate lineage between the script corpus and the docs/README corpus | Share of anti-pattern instances traceable to a documented template |

Combining RQ3 and RQ4 gives **prevalence × cost**: an estimate of which anti-patterns matter in
practice, which is the finding a performance-engineering audience cares about.

## 5. Draft catalog and detectability tiers (to be replaced by the RQ1 output)

About 25 candidates were assembled from site documentation and the Slurm docs
([sbatch](https://slurm.schedmd.com/sbatch.html),
[CPU management](https://slurm.schedmd.com/cpu_management.html),
[LUMI binding](https://docs.lumi-supercomputer.eu/runjobs/scheduled-jobs/distribution-binding/),
[OSC threads](https://www.osc.edu/supercomputing/knowledge-base/thread_usage_best_practices),
[NERSC affinity](https://docs.nersc.gov/jobs/affinity/),
[Yale common failures](https://docs.ycrc.yale.edu/clusters-at-yale/job-scheduling/common-job-failures/),
[HPC Wiki job efficiency](https://hpc-wiki.info/hpc/Job_efficiency)).

| Tier | Needs | Candidate anti-patterns | Lintable? |
| --- | --- | --- | --- |
| **S — syntax** | Script text only | `#SBATCH` after the first command (silently ignored); `# SBATCH` / case typos (ignored); conflicting or duplicate directives (`--mem` + `--mem-per-cpu`, two `--time`); `-t 10` meant as hours; `srun … &` without `wait`; concurrent steps without `--exact`; `sleep N` used as synchronization or readiness; `srun mpirun` nesting; `--nodes>1` with a single launched process | Yes, high precision (~9) |
| **S+D — syntax + data flow** | Resolving variables and literal values | `OMP_NUM_THREADS` unset or ≠ `--cpus-per-task`; ranks × threads > allocated CPUs; MPI job without `MKL/OPENBLAS/OMP_NUM_THREADS=1` (hidden library threading); `torchrun --nproc_per_node` ≠ GPUs requested; serial program with many cores requested (heuristic) | Partly; "undetermined" when values are computed or sourced (~7) |
| **S+Site — syntax + site description** | Cores, GPUs, NUMA layout, default binding, filesystem layout | Missing CPU/GPU binding (harmful only if the site does not bind by default); request shape not matching node shape; heavy I/O on `$HOME` instead of scratch/local; hyperthread vs core confusion; unnecessary `--exclusive` | Only with a site description; partition/module names often identify the site (~5) |
| **D — runtime** | `sacct` / telemetry | Over-requested memory/time; idle GPUs; small-file I/O storms; dataloader starvation; memory leaks | No (~5) |

**Design tension to confront, not hide:** the best-documented *large* waste (idle GPUs,
over-requesting) sits in tier D. RQ4 must show whether the lintable anti-patterns are expensive,
and the paper should report what fraction of known waste is statically preventable at all. Either
answer is a first measurement.

## 6. Prevention-layer mapping (the architecture contribution)

Map every catalog entry to the earliest layer that can prevent it:

1. **Prevented by construction** — the specification and generated execution logic rule it out
   within an explicit scope. For hpc-compose, candidate examples are ordering the generated
   `#SBATCH` directives before commands and tracking and waiting for generated service launches.
   These guarantees do not cover arbitrary commands inside user scripts; verify each candidate
   against the implementation before assigning it to this layer.
2. **Compile/lint time** — detectable from the script alone (tiers S, S+D).
3. **Site-aware check** — detectable with a machine-readable site description (tier S+Site).
4. **Runtime monitor** — only observable during or after execution (tier D).

Configurable safe choices do not establish construction guarantees. hpc-compose accepts
sleep-based readiness and preserves user-supplied `OMP_NUM_THREADS` independently of CPU
requests, so those anti-patterns remain representable. Deriving thread counts from CPU requests
or requiring an active readiness probe would be proposed language restrictions, not properties
of the current implementation. Use accepted counterexamples to check each prevention claim.

The resulting matrix (anti-pattern × layer × cost) is the paper's structural result and connects
the empirical study to software architecture: where in the toolchain each defect class should be
eliminated.

## 7. Method details

**Corpus construction.**

- Primary: a reproducible snapshot source (BigQuery `github_repos.contents`, or The Stack /
  Software Heritage) plus a fresh GitHub sample harvested with partitioned code-search queries.
  Record snapshot dates and query strings.
- Separate corpora: *scripts* (`.sh`, `.slurm`, `.sbatch`, extensionless with `#SBATCH`) and
  *documentation* (Markdown, docs sites) — the latter feeds RQ5, not prevalence.
- Deduplicate: exact hash, then near-duplicate clustering (MinHash). Report prevalence both per
  unique script and per cluster.
- Sample size: 5–10k deduplicated scripts give roughly ±1% intervals on prevalence.
- Redact personal data before storing or publishing (`--mail-user` addresses, usernames in paths,
  account names).

**Detector.**

- Standalone analyzer, separate from hpc-compose (neutrality and anonymization). Parse with
  tree-sitter-bash; extract `#SBATCH` directives with Slurm's own precedence rules; resolve literal
  variable values; emit *detected / not detected / undetermined* per rule.
- Ground truth: two raters hand-label a stratified sample (~300 scripts); report precision,
  recall, and inter-rater agreement.
- Baselines: hpclint and ShellCheck on the same sample.

**Cost measurement (RQ4).**

- Reference workloads: one OpenMP/MPI CPU code, one hybrid code, one PyTorch multi-GPU training
  job, one LLM inference job, one multi-step pipeline.
- For each anti-pattern: correct variant vs injected variant, ≥5 repetitions across *separate
  allocations* (the allocation is the experimental unit; do not repeat inside one job).
- Metrics: wall time, CPU/GPU utilization, wasted core-/GPU-hours, failure/timeout rate.
- Cluster: HAICORE/HoreKa (single node, up to 4 GPUs on `normal`; multi-node via `advanced` on
  request). Report which anti-patterns depend on site defaults (e.g., default task binding).

## 8. Contributions (as they would appear in the paper)

1. The first systematic catalog of performance anti-patterns in Slurm job scripts, derived from
   HPC center documentation.
2. A detectability classification and an evaluated static detector (precision/recall, undetermined
   rate).
3. The first prevalence measurement over a large public corpus of job scripts.
4. Measured cost of each anti-pattern on a production cluster, yielding prevalence × cost.
5. A prevention-layer mapping that shows which defect classes a declarative specification
   eliminates by construction and which require site knowledge or runtime monitoring.
6. (Stretch) Evidence on whether anti-patterns propagate from official documentation templates.

## 9. Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| Lintable anti-patterns turn out cheap | Report it: "statically preventable waste is small; the large waste is dynamic" is a first measurement and redirects tooling effort |
| Public GitHub scripts are not representative of production use (students, tutorials) | Stratify by repository signals (stars, activity, organisation vs personal); stretch: sites can store submitted scripts in slurmdbd (`AccountingStoreFlags=job_script`) — ask KIT SCC for an anonymized production sample as a validation set |
| Harm depends on site defaults | Tier S+Site exists for exactly this; state the site configuration used in RQ4 |
| Reads as an MSR paper at a performance venue | Keep RQ4 (cost) central; lead with prevalence × cost, not with mining |
| Missed prior work | Targeted search of PEARC/HUST/SC workshops before Nov 9 |
| Double-anonymous review | Detector and data in an anonymized repository; hpc-compose referenced in the third person or omitted |
| Seven weeks is tight | RQ5 is a stretch goal; the RQ1 catalog and pilot gate the investment in week 1 |

## 10. Schedule to Nov 16

| Week | Dates | Work | Gate |
| --- | --- | --- | --- |
| 1 | Sep 28 – Oct 4 | RQ1 grey-literature review (parallel research agents, 30–50 sites); pilot harvest of ~2k scripts; hand-label 150–200 | **Go/no-go:** catalog has ≥15 well-sourced items and pilot shows non-trivial rates |
| 2 | Oct 5 – 11 | Corpus harvest and deduplication; detector for tiers S and S+D; prior-art check | Detector runs on the full sample |
| 3 | Oct 12 – 18 | Ground-truth labelling, precision/recall; prevalence numbers; start RQ4 injections | RQ2 and RQ3 numbers exist |
| 4 | Oct 19 – 25 | RQ4 cost runs on the cluster | Cost per anti-pattern with intervals |
| 5 | Oct 26 – Nov 1 | Analysis, prevalence × cost, layer mapping, figures; RQ5 if time permits | All figures from frozen data |
| 6 | Nov 2 – 8 | Writing | **Abstract Nov 9** |
| 7 | Nov 9 – 16 | Polish, anonymized artifact, submit | **Paper Nov 16** |

## 11. Immediate next steps

1. Run the RQ1 grey-literature review: for each anti-pattern record source URL, site, claimed
   consequence, and tentative tier.
2. Write the pilot harvesting script and collect ~2k scripts.
3. Do the targeted prior-art check (PEARC, HUST, SC workshops, Scholar).
4. File the HAICORE `advanced` partition request now if multi-node cost measurements are wanted.
