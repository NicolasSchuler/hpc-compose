# Zotero papers: completed reading and classification

All **16 previously missing papers** were found in the user's Zotero library, read completely and incorporated into the review on 2026-10-03. The additions comprise **7 Direct**, **4 Supporting HPC evidence** and **5 Transferable analysis method** papers, totaling **137 PDF pages**. Every paper has a completed extraction with evidence locators, appraisal, catalog implications and a full-reading receipt covering references, included appendices and all substantive figures/tables.

The review now contains **122 fully read papers: 44 Direct, 52 Supporting HPC evidence and 26 Transferable analysis method**, totaling **1,496 supplied PDF pages**. These are distinct reports, not 122 independent experiments. The separate center stream remains 17 documents from 14 producers. All 16 named main-text access requests are resolved; one partially read thesis, 17 unread candidates and six exclusions remain separately recorded in [the corpus](../corpus.md). This recovery does not establish exhaustive literature coverage.

## Direct evidence and closely related tools

Direct means batch-script/submission configuration or concrete detection and measurement of its problems. It includes related batch systems where the transfer to Slurm is qualified.

| Paper and completed extraction | Pages | Classification rationale and catalog use |
| --- | ---: | --- |
| [NERSC Job Script Generator](../papers/batch-shao-2022-job-script-generator.md) | 3 | Site-aware Slurm generation: resource/QOS constraints, rank/thread binding, concurrent/sequential and MPMD jobs. Close prior art; the extension's thorough testing and deployment remained future work in this edition. |
| [Scaling Podman on Perlmutter](../papers/batch-stephey-2022-podman.md) | 11 | Slurm container launch modes, shared-storage behavior, runtime dependencies and cleanup failures. Measured rankings change with workload and scale; historical repaired failures are not asserted to persist. |
| [Jobstats](../papers/resources-jobstats.md) | 7 | Slurm runtime-informed resource/time advice and configurable alerts. The tool paper establishes mechanisms and attribution limits, without alert-accuracy or intervention-effect measurements. |
| [Understanding Application and System Performance Through System-wide Monitoring](../papers/resources-tacc-system-monitoring.md) | 9 | Production observations of idle allocated nodes and resource-configuration alerts. The WRF I/O diagnosis is application evidence; historical local observations are not a validated Slurm-script defect rate. |
| [HPC Jobs Classification and Resource Prediction to Minimize Job Failures](../papers/resources-job-failure-prediction.md) | 7 | Grid Engine submission checking, rejection and proposed request rewriting. Slurm integration is future work; reporting gaps prevent using its headline metrics as established repair effectiveness. |
| [REMORA](../papers/resources-remora.md) | 8 | Runtime diagnosis supports concrete MPI-task-density and affinity changes; also examines NUMA, phase behavior and I/O. Selected cases provide mechanisms and intervention examples, not general prevalence or expected savings. |
| [On the User–Scheduler Dialogue](../papers/walltime-user-dialogue.md) | 12 | Distinguishes termination limits, expected runtime and user time/cost preferences. Repeats an already-read runtime survey and adds a separate exploratory utility survey. |

TACC monitoring and REMORA are classified Direct after reading because their concrete submission/configuration diagnoses satisfy the protocol, rather than relying only on their general monitoring titles. Individual supporting application examples within those papers retain their narrower meaning.

## Supporting HPC evidence

| Paper and completed extraction | Pages | Classification rationale and catalog use |
| --- | ---: | --- |
| [Analyzing HPC Monitoring Data With a View Towards Efficient Resource Utilization](../papers/resources-juwels-utilization.md) | 12 | JUWELS resource-use evidence and qualifications for capacity diagnosis. Half of logical CPU capacity can be a plausible one-thread-per-physical-core operating point; measured headroom is not demonstrated waste. |
| [GPU Utilization Trends on Keeneland](../papers/resources-keeneland-gpu.md) | 6 | Historical GPU-request/use monitoring with explicit alternatives to script blame: development workloads, limited scaling and collection failures. Sampling and attribution limit the observations. |
| [Achieving Transparency Mapping Parallel Applications](../papers/placement-memory-hierarchy-mapping.md) | 5 | KNL bandwidth experiment combining affinity with HBM-first allocation. Supports placement/memory-context requirements; it does not isolate binding or measure whole-application speedup. |
| [Process Placement and Oversubscription](../papers/placement-oversubscription-wende.md) | 6 | Placement, SMT and deliberate co-execution experiments. Sharing sibling contexts differs from competing on one hardware thread; useful node-time or paired-completion gains can coexist with longer individual runtimes. |

## Transferable software-engineering methods

These papers inform how to study configuration artifacts. Their occurrence rates and Docker-specific storage mechanisms are not evidence of the same problems in Slurm.

| Paper and completed extraction | Pages | Method to transfer |
| --- | ---: | --- |
| [Temporary File Smell: Empirical Case Study](../papers/methods-temporary-file-study.md) | 10 | Establish the mechanism, resolve resource identity/lifetime, preserve unknown intent, and measure analysis overhead. Its detector test contains only known-positive files. |
| [Temporary File Smell: Dynamic and Static Detection](../papers/methods-temporary-file-detection.md) | 6 | Compare what source analysis and runtime traces can establish. Reuses the companion paper's corpus and positive-only evaluation. |
| [Docker Container Ecosystem on GitHub](../papers/methods-docker-ecosystem.md) | 11 | Combine structured repository/history analysis with a separate execution sample; retain build attempts, cache conditions and distinct outcome denominators. |
| [Occurrence of Dockerfile Smells](../papers/methods-docker-smell-occurrence.md) | 13 | Separate warning-positive projects, warning instances and unique affected instructions; report effect sizes and class-specific exceptions. |
| [Refactorings and Technical Debt in Docker Projects](../papers/methods-docker-refactoring.md) | 11 | Adjudicate mined changes, retain context and cross-file relationships, and distinguish intended benefits from measured behavior/performance. |

## What changes in the research plan

The nine existing [catalog families](../catalog.md) remain a useful organization. This batch strengthens their evidence and qualifications rather than establishing a new universally detectable anti-pattern.

- **The closest tool comparison is more concrete.** NERSC generation and Jobstats alerts already address several intended diagnoses. A useful ICPE contribution can evaluate applicability, accuracy, benign cases or performance effects of such ideas without claiming a first-ever checker or mechanism.
- **Placement and resource diagnoses need precise comparisons.** Fixed rank count on fewer nodes, a faster single job, and faster completion of two jobs are different outcomes. Binding and memory placement can change together. The plan should hold useful work and the stated objective explicit.
- **Monitoring is part of the evidence, with its own limitations.** REMORA shows why coarse samples can miss a short failure, while Jobstats and Keeneland document attribution/collection limits. Missing or low measurements require diagnosis before a script is labeled defective.
- **Repair effectiveness requires successful useful work.** A classifier can reduce recorded failures by refusing submissions. A refactoring can have a plausible rationale without a measured benefit. Later evaluation should separate warning correctness, acceptance/rejection, successful execution, runtime and resource-time.
- **Study dependence must remain explicit.** The two temporary-file papers share their corpus and detector test. The two Blue Horizon reports share the runtime survey. NERSC, Jobstats, mpibind and TACC reports also have documented tool or study lineages. [Family reconciliation](../study-families.md) prevents counting these as independent confirmations.

## Source checks and remaining boundaries

Five fresh AI readers and the parent completed the readings; the parent reviewed all 16 extraction records before integration. A reader then independently checked selected claims in five other records, using the original PDFs. That [bounded audit](audit.md) found one ambiguous formula paraphrase, now corrected, and no unresolved material finding in its checked claims. It was not a second full reading of all 16 papers. **Independent human validation remains pending.**

Identity qualifications are retained: the NERSC PDF prints “Kruth” while the previous metadata says “Kurth”; the Wende paper's DOI remains unknown; Keeneland's DOI association comes from supplied metadata rather than a printed DOI; and the refactoring PDF contains two DOI imprints whose equivalence was not independently checked. These do not leave main-text access gaps. Exact editions, Zotero keys and source paths are recorded in [the source register](zotero-sources.json), with details in each extraction.

Zotero was used read-only. The classification is saved in this review's records and canonical indexes. External code, raw data and separately hosted supplements remain uninspected where stated, and no implementation or performance experiment was reproduced. The updated [report](../report.md), [access record](../access-requests.md) and [validation record](../validation.md) carry these limits.
