# Slurm job-script anti-patterns: multivocal review protocol v2

**Prepared:** 2026-10-06. **Status:** draft for user approval; freeze after the batch-0 pilot. **Relation to run 1:** this protocol adapts and extends the [run-1 protocol](../protocol.md) and its [evidence review](../report.md). Run-1 records stay as they are and are reassessed under these rules (Section 9). The [SLR game plan](../../../plans/icpe-2027-slr-game-plan.md) remains the methodological reference for templates and AI-validation reasoning.

The review is the evidence base for the ICPE 2027 paper. It is not the paper's main contribution. The paper combines (1) this review's anti-pattern catalog, (2) repository mining with measured prevalence and detector accuracy, and (3) prevention and correction using hpc-compose. Section 12 sketches the mining step; it gets its own protocol after the catalog is frozen.

## 1. What changes from run 1, and why

| Run-1 property | Problem against SE review standards or the paper's goal | v2 correction |
| --- | --- | --- |
| Discovery used ad-hoc web queries per topic lane, with no finite query set, result depth or stopping rule. The run-1 protocol already says the result is not a systematic search. | It cannot be reported as an SLR. There is no identification denominator, no PRISMA flow and no search validation (Kitchenham–Charters §6; PRISMA-S). | A hybrid search: one reproducible database (OpenAlex), arXiv and DBLP, then backward and forward snowballing (Mourão et al. 2020; Wohlin 2014). The string is validated against a quasi-gold standard (Zhang et al. 2011). Every query, date and count is logged. |
| The corpus mixes 48 Direct, 61 Supporting and 32 Transferable-method papers. Many Direct papers are 2002–2007 scheduler-simulation studies. | The primary-study count is inflated by papers that say nothing about job-script practice. The transfer papers (Docker, IaC, GitHub Actions) are related work, not primary studies. | Inclusion is defined by a **user-controlled job-script practice** (Section 6). Transfer papers move to a separate related-work set that does not count toward the primary-study total. |
| Output is nine "overlapping diagnostic domains" with heavy hedging and few concrete patterns. | The paper needs named, operational anti-patterns that a detector can implement and a reviewer can recognize. Saying harm is conditional is a property of each entry, not a reason to avoid naming patterns. | Each catalog entry is a concrete anti-pattern with symptom, conditions, benign cases, consequence, evidence and detectability (Section 5). Run-1's conditional insight is kept as mandatory *conditions* and *benign cases* fields. |
| No consequence dimension. | The user's question is *in which way* each anti-pattern fails. | Two-axis classification: script element (where) × consequence category (what fails). Detectability tier and hpc-compose coverage are added on top. |
| Grey literature was one page from each of 14 purposively chosen centers. | For this topic, operational documentation is the main source of anti-pattern knowledge. Garousi et al. require a systematic grey search and source appraisal. | Five grey streams with defined frames and stopping rules (Section 4.2): center docs, official Slurm docs, practitioner Q&A, existing checker tools and training material. |
| Inference beyond the sources was prohibited. | Some real anti-patterns are not published anywhere. They can be derived from Slurm semantics or seen in practice. | Two extra provenance streams, **semantics-derived (D)** and **corpus-observed (C)**, kept separate from literature-backed entries and never counted as literature support. |
| No human validation; extensive AI meta-review prose (about 120k words). | Too much to validate by hand. Agreement figures are missing. | Compact structured records (JSONL plus short cards), verbatim quotes checked by script, AI–AI agreement statistics, and a bounded human validation by the user (Section 10). |
| Figures inspected visually from PDFs. | Expensive in tokens and not needed for most claims. | Text-only reading of anydoc-converted Markdown. If a claim depends on a figure, the card marks it `figure-dependent`. The user or a targeted check resolves these only when the claim enters the catalog. |

## 2. Review type

This is a **multivocal literature review** (Garousi, Felderer & Mäntylä 2019). It has a systematic white-literature arm and a systematic grey-literature arm, synthesized together but counted separately. The two non-literature streams (D and C) feed the same catalog with explicit provenance labels. Reporting follows SEGRESS (Kitchenham et al. 2023) and PRISMA 2020 plus PRISMA-S for flow and search documentation. AI use is disclosed following the RAISE principles endorsed by Cochrane, Campbell, JBI and CEE (2025), plus GUEST (preliminary) and the Baltes et al. LLM guidelines.

## 3. Research questions

| ID | Question | Product |
| --- | --- | --- |
| RQ1 | Which anti-patterns in Slurm job scripts and their submission configuration are reported in scholarly and grey literature? Which further ones follow from Slurm semantics? | Catalog of named anti-patterns with provenance (L/G/D, later C) |
| RQ2 | How does each anti-pattern fail: which consequence categories, under which conditions, and with what strength of evidence? | Element × consequence matrix; evidence profile per entry |
| RQ3 | What information is needed to detect each anti-pattern? Which does hpc-compose prevent or detect today, and which could it check with new rules? | Detectability tier and coverage status per entry, each backed by a code reference or test |
| RQ4 | Which tools and studies already detect, measure or prevent job-script anti-patterns, and how were they evaluated? | Prior-art and baseline table (tools also feed the catalog) |

Downstream paper questions, kept here for traceability: **RQ5** asks how prevalent the statically detectable anti-patterns are in public job scripts, and how accurately they are detected. **RQ6** asks how many detected instances hpc-compose prevents, flags or corrects, with semantics preserved.

## 4. Sources and search

### 4.1 White literature (hybrid search)

**Database search.** The main source is OpenAlex (`title_and_abstract.search`, Boolean), with arXiv API and DBLP title search alongside. If the user supplies Scopus, ACM DL or IEEE Xplore exports through institutional access, they are added and logged as separate sources. Google Scholar is used only for quasi-gold-standard spot checks, not for identification, because it is not reproducible. Language is English, with no lower year bound and a cutoff at the execution date.

Draft string, to be tuned against the quasi-gold standard in the pilot:

```text
A: slurm OR sbatch OR srun OR "batch job(s)" OR "job script(s)" OR "batch script(s)"
   OR "submission script(s)" OR jobscript OR "resource request(s)" OR "requested resources"
   OR "job submission" OR "runtime estimate(s)" OR walltime
B: "anti-pattern(s)" OR antipattern OR smell(s) OR misconfiguration(s) OR "bad/best practice(s)"
   OR mistake(s) OR misuse OR inefficiency OR inefficient OR waste(d) OR overestimation
   OR "over-request" OR underutilization OR idle OR lint OR linter OR "static analysis"
   OR "job failure(s)" OR "failed jobs" OR "user error(s)" OR accuracy OR inaccurate
C: HPC OR "high(-)performance computing" OR supercomputer(s) OR supercomputing OR cluster(s)
Query: A AND B AND C   (OpenAlex counts on 2026-10-06: A = 7,440; A∧B = 841; A∧B∧C = 378)
```

**Quasi-gold standard (QGS).** The QGS is frozen before tuning the string. It combines (a) run-1 papers that would be tier A under Section 6, chosen by title and abstract only, and (b) a manual title scan of PEARC (2017–2026), CUG proceedings (2015–2026), the HPCSYSPROS, HUST and WORKS workshops at SC (2015–2025), and JSSPP (2015–2025). The string is iterated until quasi-sensitivity is at least 80%, or until the misses are explained as out-of-vocabulary. Every iteration is logged.

**Snowballing.** Backward and forward snowballing uses OpenAlex `referenced_works` and `cited_by` on every included tier-A and tier-B paper. At least one complete iteration is required. Snowballing continues while an iteration adds new inclusions and the schedule allows. The stopping reason and the per-iteration yield are recorded.

### 4.2 Grey literature

| Stream | Frame and procedure | Stopping rule |
| --- | --- | --- |
| G1 HPC center documentation | Frame: academic and governmental operators of Slurm systems in the TOP500 (June 2026), EuroHPC hosting entities, ACCESS-CI resource providers and the 14 run-1 producers. Deduplicate by organization and keep those with public English user documentation. Stratify by region and type (leadership, national, university). For each center, run a fixed site-search query set: *best practices, common mistakes / job failures, efficiency, affinity / binding, GPU jobs, job arrays, I/O / filesystem, conda / containers*. Read up to three of the most relevant pages in full. | Saturation: stop when 10 consecutive centers add no new anti-pattern *and* every stratum has at least 3 centers. Report the frame size, centers visited and the saturation curve. Target 40–60 centers. |
| G2 Official Slurm documentation | SchedMD `sbatch`, `srun`, `salloc` man pages; CPU management, multi-core support, GRES, job-array, heterogeneous-job and FAQ pages; Slurm User Group talks with user-facing guidance. | Fixed list; the pages are read completely. |
| G3 Practitioner Q&A | StackExchange API: Stack Overflow, Unix & Linux, Server Fault and Super User questions tagged `slurm`, `sbatch` or `srun` (Stack Overflow `slurm` alone has 1,928 questions as of 2026-10-06), plus ask.cyberinfrastructure.org. Include a question with score ≥ 3 and an accepted answer or an answer with score ≥ 2. | Fixed filter; all qualifying threads are screened. This stream shows that practitioners run into the pattern. It is not evidence of how large the consequence is. |
| G4 Checker tools | Linters, advisors and site checks: hpclint, ShellCheck (for shell-level rules), ARCHER2 checkScript, Jobstats alerts, seff/reportseff, LLview job reports, XDMoD/SUPReMM, the NERSC job script generator, published `job_submit` Lua plugins. Discovery uses GitHub/PyPI search terms logged like the database queries. | Every tool with documented rules is read. Their rules are **operationalized anti-patterns** and also serve as evaluation baselines for RQ5. |
| G5 Training material | HPC Carpentry, HPC-Wiki, EuroCC/ENCCS/PRACE Slurm courses. | Fixed list of curricula. |

Grey-source appraisal uses Garousi et al.'s criteria (authority of producer, methodology, objectivity, date, outlet type), recorded as tier 1/2/3 with reasons. It is not a summed score.

### 4.3 Non-literature streams

- **D: semantics-derived.** A systematic walk of the G2 man pages for options with silent, implied or surprising semantics: directive scanning boundary, units, precedence, implied `--exact`, mutually exclusive options and environment-variable overrides. It also includes hpc-compose renderer knowledge. Every D entry quotes the manual passage it is derived from. It stays labeled D until a literature, grey or corpus source corroborates it.
- **C: corpus-observed.** This is added during the mining pilot. A random sample of about 100 mined scripts is open-coded for problems not yet in the catalog. It is listed here so that catalog provenance stays uniform.

## 5. Catalog structure

**Definition.** A *job-script anti-pattern* is a recurring construct or omission in a batch job script or its submission configuration that, under stated conditions, causes or risks negative consequences, and for which a better alternative exists. This follows Koenig's and Brown et al.'s anti-pattern definition. Script elements include directives, launcher calls, environment setup, control flow and data handling. A single occurrence is not evidence of a recurring pattern; a pattern needs at least one source or derivation that describes it as general.

**Units.** A *source* is a paper, page, Q&A thread or tool doc. An *instance* is one passage-level claim about a practice, with a verbatim quote and a locator. An *anti-pattern* is a normalized catalog entry built from one or more instances. These units are counted separately.

**Dimension 1, script element (where).** These elements adapt the nine run-1 domains and add one new element:

| Code | Element | Run-1 domain |
| --- | --- | --- |
| A | Directives and effective submission semantics | Effective submission semantics |
| B | Resource-request sizing (CPU, memory, GPU, nodes) | Capacity and scaling |
| C | Time request and checkpoint/restart | Time requests |
| D | Launch and concurrency (launchers, ranks × threads) | Effective concurrency |
| E | Placement, binding and device visibility | Placement and visibility |
| F | Lifecycle and control flow (background steps, wait, readiness, traps, exit codes, cleanup) | Steps and lifecycle |
| G | Workflow structure and scheduler load (arrays, `sbatch` loops, dependencies, polling) | Task granularity and scheduler load |
| H | Software environment and preparation (modules, conda/pip, containers, compiling in jobs) | Preparation and runtime environment |
| I | Storage and data movement | Storage and staging |
| J | Script robustness and hygiene (error handling, hard-coded paths/accounts, secrets, output files) | *new* |

**Dimension 2, consequence (what fails).** Codes are seeded as listed and refined inductively during synthesis. Multiple codes per entry are allowed.

| Code | Consequence |
| --- | --- |
| F1 | Job failure or incorrect execution (crash, kill, silent misconfiguration, wrong results) |
| F2 | Performance degradation (longer time-to-solution) |
| F3 | Resource waste (allocated but unused core, GPU or memory time; billing) |
| F4 | Harm to shared infrastructure (scheduler load, filesystem metadata storms, login-node abuse) |
| F5 | Turnaround penalty (avoidable queue wait from request shape) |
| F6 | Reproducibility or portability loss |
| F7 | Robustness or maintainability loss |
| F8 | Security, privacy or policy violation |

**Detectability tier.** T1 script text only · T2 resolved values and control/data flow within the script · T3 needs a site/cluster description · T4 needs runtime or accounting data · T5 needs user intent (not automatable).

**hpc-compose coverage.** **P** prevented by construction (verified against renderer code and a test) · **L** detected by an existing rule (rule ID, e.g. `HPC012`) · **S** feasible as a new spec-level rule · **R** feasible only for a raw-script analyzer · **M** runtime advice (rightsize/stats) · **N** out of scope.

**Evidence strength** (per instance, aggregated per entry): measured (controlled comparison) · observational field data · mechanism or official semantics · practitioner advice · practitioner problem report · tool rule · semantics-derived · corpus-observed. Each entry reports the number of **independent source families**; copied guidance and repeated studies collapse to one family, as in run 1's [study families](../study-families.md).

**Catalog entry fields:** ID, name, element, consequence(s), symptom (what is visible in the script), conditions, benign cases / exceptions, mechanism, remedy, evidence instances (IDs), strength profile, independent families, provenance (L/G/D/C), detectability tier, hpc-compose coverage plus code reference, and existing tools that detect it.

## 6. Eligibility

**White literature.**

Include if all of the following hold:

- **I1:** The source identifies, describes, measures, detects or prevents a specific **user-controlled practice in batch job scripts or submission configuration**. This covers Slurm and other batch systems when the practice transfers to Slurm. It also covers measured consequences or prevalence of such a practice: request over- or under-sizing, walltime over-estimation, binding or launch effects tied to launch options, idle allocations attributed to job configuration, and failures caused by scripts.
- **I2:** The source is a peer-reviewed paper, technical report, thesis or preprint with substantive content.
- **I3:** The English full text is obtainable.

Exclude if any of the following apply:

- **E1:** Scheduler-algorithm design with no evidence about user practice.
- **E2:** Application-code performance with no job-configuration mediation.
- **E3:** Site administration only (`slurm.conf`, plugins) with no user-script implication.
- **E4:** General HPC usage descriptions with no practice-level finding.
- **E5:** An earlier or shorter version of an included report (the most complete version is kept and the variants are linked).
- **E6:** No full text after logged access attempts (recorded in the access list).
- **E7:** A method or transfer study on other artifacts (Docker, IaC, CI). These go to the related-work set.

**Grey literature.** Include if the producer is identifiable and the item gives advice, a warning, a problem report or a checker rule about a job-script practice. Administrative instructions with no practice implication are excluded.

**Relevance tier after full text.**

- **A:** Names or describes concrete anti-patterns or detection rules.
- **B:** Gives consequence, prevalence or mechanism evidence for a practice.
- **C:** Context only; may be cited, does not enter synthesis.
- **X:** Exclude, with the criterion.

The ≥150 target counts tiers A and B across white and grey literature that were **read in full**. White and grey are reported separately. The target is effort guidance, not a quota. If the eligible population is smaller, the smaller number is reported.

## 7. AI-assisted pipeline

Model IDs are `claude-sonnet-5-5` and `claude-opus-5-5`. Prompts are stored in `prompts/` and raw outputs are kept. Every agent receives text only. Full texts are converted once with `anydoc` (PDF) or `pandoc` (HTML) and cached outside the repository in `~/icpe-slr-corpus/v2/`. The run-1 PDFs were copied there from the volatile `/private/tmp` on 2026-10-06.

| Stage | Executor | Input → output | Check |
| --- | --- | --- | --- |
| S0 Search and deduplication | Scripts (no LLM) | API queries → `search/log.jsonl`, `search/records.jsonl` (deduplicated by DOI, then by normalized title) | Counts reconcile; QGS quasi-sensitivity |
| S1 Title/abstract screening | Sonnet, about 150 records per agent | Records → include / exclude / uncertain with criterion code; *uncertain means retain* | Opus blind-screens a stratified sample of 100 records (50 Sonnet-include, 50 exclude); the user blind-screens the same 100. Report confusion matrices, κ and recall. |
| S2 Retrieval and conversion | Scripts | OpenAlex OA URLs, arXiv, Unpaywall, a read-only copy of the Zotero library, the run-1 cache → Markdown; failures → `access-requests.md` for the user | Conversion exit codes; empty or OCR-required files flagged |
| S3 Full-text triage | Sonnet, 5–8 papers per agent | Complete Markdown → triage card (JSON): eligibility, tier, a summary of at most 120 words, candidate instances with **verbatim quote plus section locator**, element, consequence and evidence type | Script checks that every quote occurs verbatim in the source; malformed cards are re-run |
| S4 Deep assessment | Opus, tier A and contested B, 3–5 papers per agent | Full text plus card → verified and completed instances (conditions, benign cases, remedy), omission check, appraisal | Second, independent Opus pass on a 15% sample; instance-level agreement reported |
| S5 Run-1 reconciliation | Sonnet, then Opus on disagreements | Run-1 record plus full text → v2 tier and instances | Run-1 versus v2 agreement on eligibility and classification, reported as a validation of run 1 |
| S6 Grey extraction | Sonnet; Opus verifies a 20% sample | Page text → instances (G1–G5) and appraisal tier | Verbatim-quote check; saturation log |
| S7 Synthesis | Main Opus session; a second Opus agent independently codes a 20% instance sample | Instances → anti-patterns (card sorting and thematic synthesis, Cruzes–Dybå) → `antipatterns.json` → `catalog.md` | Coding agreement (κ) on element and consequence |
| S8 hpc-compose mapping | Main session against code | Each entry → P/L/S/R/M/N with a code reference or test | Every **P** claim has a counterexample check |

Token discipline: each full text is read once by Sonnet. Opus sees only tier-A or contested papers. Run-1 papers are not re-read by Opus unless they are tier A or disputed. Agent outputs are JSON, not prose.

## 8. Synthesis and reporting

Thematic synthesis (Cruzes–Dybå) turns instances into anti-patterns, and the anti-patterns go into the two-dimensional taxonomy. Contradictions and benign cases are kept as entry fields, not resolved by vote counting. There is no pooled effect size. Evidence profiles stay narrative.

Separate PRISMA 2020 flows are reported for white literature (identification → screening → retrieval → eligibility → included) and for each grey stream. AI-made judgments are disclosed per RAISE, with stage-level agreement statistics. A SEGRESS coverage table goes in the artifact.

## 9. Reuse of run 1

- All 146 run-1 inventory records enter S5 with their existing full texts.
- Records that run 1 found by ad-hoc search but that the v2 search misses are kept as *supplementary-route* records, so PRISMA shows how they entered.
- The 32 transfer-method papers move to the related-work set.
- The 17 center documents enter G1 and are re-extracted to the instance schema.
- The nine run-1 domains become element codes A–I (Section 5).
- The [analyzability assessment](../analyzability.md) and the implemented rules `HPC001`–`HPC014` seed S8.

## 10. Human validation (user)

| Gate | What the user checks | When |
| --- | --- | --- |
| H1 | This protocol and the QGS | Before batch 1 |
| H2 | Blind screening of 100 records (shared with the S1 Opus sample) | After S1 |
| H3 | Every catalog entry (accept / modify / reject), with linked quotes | After S7. This is the main human gate. |
| H4 | 10% of instances against their source passages (verbatim quotes make this fast) | With H3 |
| H5 | The grey frame and the saturation log | After G1 |

The design is AI-executed with a single human validator. That is reported as a limitation. AI–AI agreement is never presented as human agreement.

## 11. Layout

All of this lives in `docs/research/slurm-script-review/v2/`: `protocol.md`, `prompts/`, `search/` (`queries.md`, `log.jsonl`, `records.jsonl`, `qgs.json`), `screening/`, `cards/`, `grey/`, `instances.jsonl`, `antipatterns.json`, `catalog.md`, `prisma.md`, `validation.md`, `run1-reconciliation.md`, `access-requests.md`. Full texts stay outside the repository for licensing reasons.

## 12. Downstream outline: mining and correction

These steps get their own protocol after the catalog is frozen.

- **Sampling frame.** GitHub code search partitioned by file size and extension, for reach. A pinned snapshot source (The Stack v2 / Software Heritage), for reproducibility. The existing [collector](../repository-mining.md) is extended rather than replaced.
- **Corpus preparation.** Exact and near-duplicate removal (MinHash); stratification by AI/ML vs. traditional and by organization vs. personal repositories; redaction of personal data.
- **Detector.** A raw-script analyzer for T1/T2 entries (directive scanner plus bounded value and control-flow resolution), emitting detected / not detected / undetermined. Its placement — an hpc-compose subcommand or a neutral standalone tool — is decided with the anonymization constraints in mind.
- **Ground truth.** Ground truth is a stratified sample of about 300–400 scripts, labeled by the user and Opus with adjudication. The evaluation reports per-rule precision, recall, decision coverage and undetermined reasons. hpclint and ShellCheck serve as baselines.
- **Prevalence and corpus-observed patterns.** Prevalence is reported per unique script and per near-duplicate cluster, with confidence intervals and co-occurrence. Open coding of the sample yields the corpus-observed stream (C).
- **Correction.** Translate a sample of affected scripts into hpc-compose specifications. Measure which anti-patterns become unrepresentable (P), which are flagged (L) and which remain. Check semantic preservation with render diffs, and with cluster runs for a subset. A candidate agent skill (catalog-driven review and migration) is evaluated on the same labeled sample.

## 13. Batches and schedule

The abstract is due 2026-11-09 and the paper 2026-11-16. The review must therefore close by about 2026-10-17.

| Batch | Dates | Work | Exit gate |
| --- | --- | --- | --- |
| 0 | Oct 6–7 | Protocol, QGS, search scripts, string tuning; pilot of S1/S3/S4 on 10 known papers | H1 |
| 1 | Oct 7–9 | White search plus S1 screening; G1 frame; G2/G3/G4 harvest | H2 sample ready |
| 2 | Oct 9–12 | S2 retrieval; S3 triage of new papers; S5 run-1 reconciliation | Access list to user |
| 3 | Oct 11–14 | S4 Opus deep reads; S6 grey extraction; one snowballing iteration | Instance DB complete |
| 4 | Oct 14–17 | S7 synthesis, S8 mapping, D stream, PRISMA, validation stats | H3/H4 |
| Mining | Oct 17–31 | Section 12 | — |
| Writing | Nov 1–16 | — | Abstract, then paper |

## 14. Amendment log

| Date | Change | Reason |
| --- | --- | --- |
| 2026-10-06 | v2 drafted | Run-1 assessment (Section 1); user direction: re-execute and validate, add grey literature, Sonnet pre-screening with Opus deep reading, text-only, small batches, user validation afterwards |
| 2026-10-06, H1 | Protocol approved by the user; no Scopus/ACM export available | OpenAlex is the representative database. arXiv, DBLP and Crossref were unreachable during string development; OpenAlex indexes arXiv. |
| 2026-10-06, batch 0 | Final string v5 = AS3 ∨ (AG3 ∧ C1) ∨ (AP5 ∧ C2), replacing the draft A ∧ B ∧ C | The draft's problem-term facet found only 4/18 core QGS papers. v5 finds 19/23 (83%). See [`search/queries.md`](search/queries.md). |
| 2026-10-06, batch 0 | QGS frozen (23 core, 25 extended) before measuring v5 | Built from run-1 papers (found through independent routes) and a venue scan of PEARC, SC and SFI. Six run-1 papers are not indexed in OpenAlex and are reported as a coverage limit. |
| 2026-10-06, batch 0 | `consequence_basis` (stated/inferred) added to every instance; S3 prompt tightened | Pilot: Sonnet over-coded consequences, reversed a condition and missed counterexamples ([validation](validation.md)) |
| 2026-10-06, batch 0 | S4 Opus mandatory for every tier-A source; catalog entries cite only S4-verified instances | Pilot: 55% of Sonnet instances were modified and 23% missed, including some invented details |
| 2026-10-06, batch 1 | Deterministic pre-screen exclusions by OpenAlex type (software, dataset, supplementary material, peer-review, editorial, paratext, erratum) and non-English language | 1,914 records excluded by script, each logged with its reason. Software and code artifacts are covered by G4 instead. |
| 2026-10-06, batch 1 | Run-1 re-reads limited to predicted tiers A/B (67); the 31 uncertain-C records get no full re-read unless they are needed later | Token budget. C sources do not enter synthesis, and run 1 already recorded full readings for them. |
| 2026-10-06, batch 1 | New stage S2.5: full-text *eligibility* decided on digests (abstract, opening, closing, keyword snippets); eligible and unsure sources are read in full at S3 | Standard two-step full-text screening; roughly a 4× token saving on retrieved texts that turn out ineligible. Included sources are still read completely. |
| 2026-10-06, batch 1 | G2 frame: 11 SchedMD pages; `salloc` excluded | `salloc` duplicates `sbatch` option semantics, and interactive allocation is outside the batch-script scope |
| 2026-10-06, batch 1 | G3 frame executed: 6 Stack Exchange sites × tags `slurm`/`sbatch`/`srun`, question score ≥ 3, accepted answer or answer score ≥ 2 | 452 questions, 375 threads kept ([log](search/log.jsonl)) |
| 2026-10-06, batch 2 | Slide decks and tutorials found through OpenAlex/Zenodo move from the white arm to grey G5 | They fail white I2 (not a paper, report, thesis or preprint). The include decision stands. Recorded in `synthesis/source-overrides.json`. |
| 2026-10-06, batch 2 | Study-family merges (for example Mirage, LLload, Jobstats and NAIC WP9 versions) | Versions and companion reports of one study count once (protocol §5) |
| 2026-10-06, batch 3 | Snowballing iteration 1: backward and forward via OpenAlex from 137 resolvable tier-A/B seeds. Forward citations capped at 400 per seed (one seed capped: 726 → 400). 7 seeds are not in OpenAlex (CUG papers and preprints) | 2,719 new candidates; S1 kept 169; 91 retrieved; S2.5 sent 37 to S3. Only one iteration was run, for schedule reasons. The low yield (about 1.4% of candidates eligible) is consistent with diminishing returns. |
| 2026-10-06, batch 3 | G1 frame: 286 sites (TOP500 2026-06, ACCESS-CI, EuroHPC, run-1 producers). The classifier marked 148 eligible, merged into 108 operators. Stratified random sample of 32 new operators (seed 20261006) plus the 14 run-1 producers | Saturation is checked after synthesis: new catalog entries per added center. If the last 10 centers still add entries, the sample is extended. |
| 2026-10-06, batch 3 | Non-English official documentation is accepted for G1 (CALMIP: French; TRUBA: Turkish). Quotes stay in the original language | The sampled operators publish only in those languages. Excluding them would bias the sample regionally. Their quotes are flagged for the H4 check. |
| 2026-10-06, batch 3 | Bot-protected or JavaScript-rendered pages (Princeton, Alliance Canada) are retrieved with a headless browser. The Pawsey page uses run-1's cached text (2026-10-03) | Retrieval route is recorded per item |
| 2026-10-06, batch 3 | G4 frame: logged GitHub repository searches plus tools named in included sources. 11 tools (Jobstats, Job Defense Shield, NAIC Jobanalyzer, hpclint, 3 small Slurm linters, reportseff, a CPU/GPU-ratio `job_submit.lua`, Slurm JobMaker, SchedMD `seff` and `job_submit.lua`). slurmise unavailable (repository 404) | Rules are extracted from pinned commits; each rule is a `tool-rule` instance |
| 2026-10-06, batch 3 | S8: Opus verifies all G2 instances, D-provenance claims in particular | 12% of D claims were rejected vs. 4% of G claims ([validation](validation.md)) |
| 2026-10-06, synthesis | S11 stage 1 ran one Opus agent per element; B was split into B1/B2 by instance count | One agent could not hold all of B's instances with full fields |
| 2026-10-06, synthesis | S12 split into S12a (one global agent: merges, elements, themes, IDs, drops, reassigned placement) and S12b (one agent per element: text of merged entries). A two-level catalog: themes (3–10 per element, the paper's main table) over detector-level entries | Stage 1 produced about 550 candidates, too many for one agent to merge and rewrite. Themes give a reportable level without merging distinct practices. Application-level practices controlled through the script are kept with `scope: borderline` for the user to decide. |
| 2026-10-06, synthesis | S13 preceded by S13a: one capability inventory of hpc-compose (render, plan, validation, lint, preflight, raw pass-through, runtime, opaque inputs) with code and test references | Per-element coverage agents share one verified inventory instead of each re-reading the codebase; P and L claims must still be checked in code |
| 2026-10-06, synthesis | **English-only sources** (user direction). New exclusion criterion E-lang applies to every stream. White literature was already English-only (S1 script exclusion). 16 non-English G1 pages are excluded after synthesis: CALMIP, ROMEO (French), LNCC/SDumont (Portuguese), PSNC (Polish), TRUBA (Turkish), ENEA CRESCO8 (Italian; ENEA's English pages stay). This replaces the batch-3 amendment that accepted non-English center documentation | Their 100 instances are dropped downstream (`synthesis/exclusions.json`, applied by `assemble`, agreement scoring and saturation) so that instance ids stay stable. One entry lost all its members and is withdrawn (AP-J19). Text that relied on the excluded sources is revised (S15, `prompts/s15-lang-revision.md`). The G1 sample shrinks to 39 centers (14 run-1, 25 sampled); this is reported as a regional-coverage limitation. |
| 2026-10-07, synthesis | S16: a mechanism hierarchy over the final catalog (7 root classes, 25 categories, 89 groups after the S16 model review; `synthesis/hierarchy/tree.json`, rendered to `hierarchy.md` and `figures/hierarchy.tex` by `tools/hierarchy.py`). Written by reasoning in the main session, without subagents or lexical clustering | 399 entries in 66 element-bound themes are hard to reason about, and the element axis (where) separates practices with one mechanism (why). Entries are grouped only, not merged or edited, so evidence profiles, agreement statistics and coverage are unchanged. The tree is a judgement and is reviewed with H3. |
