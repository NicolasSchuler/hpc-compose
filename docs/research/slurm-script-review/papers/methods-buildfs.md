# A Model for Detecting Faults in Build Specifications

## Identity and relevance

- Authors, year, venue/publication status: Thodoris Sotiropoulos, Stefanos Chaliasos, Dimitris Mitropoulos, Diomidis Spinellis; PACMPL 4(OOPSLA), article 144, 2020.
- DOI/arXiv and primary source URL: [10.1145/3428212](https://doi.org/10.1145/3428212); [author-deposited preprint](https://zenodo.org/records/4064035), deposit DOI 10.5281/zenodo.4064035.
- Exact edition, retrieval date, local source path: 29-page September 2020 preprint, placeholder publication DOI; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/buildfs.pdf`. Both author-site URL variants returned 404; [Zenodo PDF](https://zenodo.org/records/4064035/files/SCMS20.pdf) succeeds. Publisher’s 30-page edition not compared.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Task-specific declared inputs/outputs and observed file effects support checks for stale preparation artifacts, missed cache updates and unsafe parallel steps.
- Related reports/shared dataset or study family: BuildFS; related authors and trace-to-specification strategy to the Puppet fault study. Uses mkcheck as comparator; these papers do not independently validate one Slurm corpus.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 29 PDF pages, 1–5, 6–10, 11–15, 16–20, 21–25, 26–29, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction; Make/Gradle background; model, semantics and correctness definitions; instrumentation; explicit false-positive/negative cases; implementation; all five evaluation questions; related work; conclusion; acknowledgments; entire author-date bibliography on pp. 27–29; Tables 1–3 and Figures 1–16. No bound appendix.
- Visual inspection performed and extraction gaps resolved: pp. 20, 22 and 24 inspected for fault denominators, confirmation breakdown and timing/ordered speedup curve. Formal definitions were read, not independently proven.
- Supplementary material read; unavailable/unread items and their consequence: [implementation](https://github.com/theosotr/buildfs) README inspected for discovery; [evaluation repository](https://github.com/theosotr/buildfs-eval) and code not audited or executed.
- Full/partial status and reason: **full_read** of author-deposited preprint. Publisher comparison is optional edition reconciliation, not a missing-main-text gap.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

BuildFS checks missing inputs, missing outputs and ordering violations by comparing a task’s declared specification with actual file operations (§3–4, pp. 6–19). Unlike process-level inference, tasks can share one JVM process. Instrumentation emits task boundaries and input/output/dependency declarations from the execution engine; tracing attributes intervening file operations to those tasks. The model tracks descriptors, relative paths, working directories, symbolic links and process creation. File subsumption permits directory declarations and transitive dependencies; happens-before relationships constrain conflicting accesses. Make declares arbitrary outputs in this model, so missing-output detection applies only to Gradle.

The study selects 600 popular Java/Kotlin/Groovy Gradle repositories, of which 312 build and can be analyzed; 300 Make projects come from GitHub and popular Debian packages (§5.1, p. 20). Builds run sequentially in Docker on an eight-core 3.6-GHz i7 with 16 GB RAM. To validate incremental faults, authors change implicated files and check whether required tasks rerun; ordering faults are checked by executing conflicting tasks in the problematic order. Selected faults receive manually constructed patches and developer feedback. Make results and timing are compared with mkcheck; Gradle comparison is abandoned because that baseline’s process model is unsuitable. This is observed-execution testing, not proof over all environments.

## Extracted evidence

**Synthesis use.** Use task-attributed effects and separately tested input/output and ordering contracts as preparation/lifecycle validation methods. Corpus counts, developer-confirmed patches and checker timing remain distinct outcomes; one repair example and one trace cannot establish general Slurm speedups or complete environment coverage. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Attribute effects to tasks rather than processes | §3.1–3.2, pp. 6–10, Fig. 3; §4.1, pp. 14–16 | Runtime task boundaries prevent unrelated inputs/outputs from merging merely because one process performs several tasks. | Requires build-system instrumentation; declared values are obtained after dynamic evaluation. | Analysis design | Steps and lifecycle | Method; Qualification: task attribution requires runtime-engine instrumentation |
| Keep resource use separate from ordering | §3.4, pp. 11–13 | A task can have correct input/output declarations yet conflict with an unordered task; two writers or a producer/consumer pair may matter. | Definitions concern modeled file effects and observed tasks, not arbitrary network or memory interactions. | Formalized properties | Steps and lifecycle | Method; Qualification: correct file declarations and safe order are distinct properties |
| Execution-backed checks find multiple fault types | §5.2, pp. 20–21, Table 1 | Faults occur in 73/312 analyzed Gradle and 251/300 Make projects. Gradle has 122 missing-input, 35 missing-output and 80 ordering reports; Make has 15,740 target rules with missing inputs and 14 ordering reports. | Popular/buildable sample and repeated rules share causes; no population prevalence or complete recall oracle. | Corpus plus reproduction checks | Preparation and runtime environment (preparation location and repetition); Steps and lifecycle | Method; Qualification: executed build-fault checks use selected buildable projects and dependent rules |
| Developer confirmation is a selected subset | §5.3, pp. 21–22, Table 2 | Body/table report 237 confirmed-and-fixed issues in 47 of 71 projects receiving patches: 193 missing inputs, eight missing outputs, 36 ordering issues. | Abstract says 247 instead. Pending patches are not rejections; repairs require substantial manual work. | Developer outcomes and edition inconsistency | Not assigned | Method; Qualification: selected developer outcomes have an abstract/body count discrepancy |
| Measure checker cost separately from repair benefit | §5.4–5.6, pp. 23–25, Table 3/Fig. 16 | Overall Make checking is reported 74× faster on average, median 39×, than mkcheck; mean times 22.08 versus 3,390 seconds. A particular junit-reporter repair makes builds eight times faster. | Checker acceleration is not build acceleration. Repair case lacks broad timing controls; repeated-run variance is unreported. | Comparison and individual repair example | Preparation and runtime environment (preparation location and repetition) | Method; Qualification: distinguish analyzer acceleration from an individual repeated-build repair benefit |
| One trace leaves conditional behavior uncovered | §4.3, pp. 17–18 | Locale-dependent inputs can be missed; descriptor passing through sockets is unsupported; identical-content writers can cause spurious ordering warnings. | Authors also identify an existing-file read/modify case missed without data-block tracking. Claims of no missing-input/output false positives remain model-relative. | Explicit limitations | Steps and lifecycle | Method; Qualification: trace coverage and identical-content writes limit ordering conclusions |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Substantial mixed ecosystem sample, but almost half of attempted Gradle projects fail setup/build. | Preserve analyzed-versus-attempted denominator; do not infer general prevalence. |
| Measurement and comparison | File perturbations, order changes and developer fixes strengthen validity. Make-only matched comparison avoids an unsuitable JVM baseline. | Coverage is limited to exercised task paths; confirmed patches are not all reports. |
| Dependence and uncertainty | One missing header declaration can affect many rules. Single-run configuration and unreported timing repetitions limit uncertainty assessment. | Treat project/rule/fault counts separately and avoid pooling as independent events. |
| Transparency and reproducibility | Model, instrumentation, code and evaluation links are supplied; abstract/body confirmation totals differ. | Use Table 2’s 237 for this edition and retain the conflict. |
| Context and transferability | Strong step-effect and order analogy for Slurm; site/distributed effects exceed local filesystem model. | Requires trace coverage, task identity and site assumptions; identical writes need semantic qualification. |

## Implication for the Slurm review

- Supported contribution: combine resolved declarations with task-attributed effects; test incremental/cache behavior and ordering separately; reproduce warnings with perturbation or altered task order.
- What this paper does not establish: Slurm smell prevalence, complete cross-environment correctness, safe automatic repair, or a general eightfold performance benefit.
- Tentative information requirement: **task boundaries, declared and actual inputs/outputs, ordering constraints, path context and environment variants**.
- Conflicting or qualifying evidence: mkcheck avoids tool-specific specification extraction but pays repeated-build cost; BuildFS reduces that cost while requiring instrumentation. Rehearsal reasons over modeled states but lacks arbitrary-shell effects.
- Relevant follow-up references: *Monadic Composition for Deterministic, Parallel Batch Processing* and build-refactoring studies; discovery only.
- Final inclusion decision and remaining checks: include for task-level validation and measurement separation; artifact reproduction, optional final-edition comparison and human validation pending.
