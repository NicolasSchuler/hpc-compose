# Detecting Incorrect Build Rules

## Identity and relevance

- Authors, year, venue/publication status: Nándor Licker and Andrew Rice; ICSE 2019, pp. 1234–1244.
- DOI/arXiv and primary source URL: [10.1109/ICSE.2019.00125](https://doi.org/10.1109/ICSE.2019.00125); [author PDF](https://www.cl.cam.ac.uk/~acr31/pubs/licker-buildrules.pdf); [conference entry](https://2019.icse-conferences.org/details/icse-2019-Technical-Papers/82/Detecting-Incorrect-Build-Rules).
- Exact edition, retrieval date, local source path: 11-page author-hosted paper, PDF metadata dated 2019-02-06; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/incorrect-build-rules.pdf`. This copy says 30 affected projects in its abstract; conference/repository abstracts say 31. Editions are not pooled.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Dynamic file-dependency inference and controlled input changes provide an operational oracle for preparation dependencies, stale cached outputs and unsafe parallel job steps.
- Related reports/shared dataset or study family: mkcheck/build fuzzing; comparator reused by later VeriBuild and BuildFS studies, which are not independent replications of its original sample.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 11 PDF pages, 1–4, 5–8, 9–11, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction; build-system and inference background; syscall tracing, dependency graph, fuzzing and race algorithms; evaluation; bug classes; severity/performance; alternative methods; conclusion; all 25 references; Algorithms 1–3, Figures 1–4 and Tables I–IV. No bound appendix.
- Visual inspection performed and extraction gaps resolved: pp. 7–8 inspected for Algorithm 3, dependency illustration, build support matrix and all project tables. A malformed conditional in Algorithm 3 is present in the PDF, not merely extraction corruption.
- Supplementary material read; unavailable/unread items and their consequence: [artifact](https://doi.org/10.17863/CAM.35270) and [implementation](https://github.com/nandor/mkcheck) are linked; no execution or independent dataset audit performed.
- Full/partial status and reason: **full_read** of this author-hosted edition. Optional publisher-version comparison remains; main text is available.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The method checks whether observed incremental rebuilding agrees with dependencies inferred from a successful clean build, without parsing build definitions (§III, pp. 3–7). Linux `ptrace` records file reads/writes, processes, pipes, descriptor inheritance, renames and temporary files. The graph collapses processes into file dependencies; every output of one process is conservatively connected to all its inputs. Build fuzzing touches each selected input in turn and compares changed output timestamps with graph-reachable outputs. Content-hash systems need content perturbation instead. A second analysis infers potential races when removing missing edges allows an output to be scheduled earlier than its inferred predecessors permit.

Evaluation searches roughly 500 GitHub projects with handwritten Makefiles or custom CMake/SCons commands, then selects projects with root build definitions, limited bundled dependencies and successful builds with minimal adjustment (§IV.B, pp. 7–9). CMake/SCons C/C++ sources and several configuration inputs are excluded as presumed correctly handled by built-in rules; SCons is modified to use timestamps. Authors inspect reported rules, repair feasible cases and rerun, or introduce breaking changes to demonstrate stale successful builds. The selected analysis therefore targets custom dependency definitions, not arbitrary project correctness or a representative prevalence denominator.

## Extracted evidence

**Synthesis use.** Use observed dependencies plus controlled input changes to evaluate stale preparation and ordering claims. Operational retests are stronger than graph matches, but filesystem-only coverage, tracer perturbation and selected successful builds limit transfer. No project counts or timings establish Slurm occurrence or application speedup. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Test effects of changes, not merely graph syntax | §III.C, p. 6, Algorithm 2 | Compare output changes after perturbing one input with outputs expected from the observed dependency graph. | Assumes correct clean build and correct underlying actions; inference can be both over- and underconstrained. | Method | Preparation and runtime environment (preparation location and repetition) | Method; Qualification: perturb inputs to test whether repeated preparation refreshes required outputs |
| Hidden inputs cross command boundaries | §III.B, pp. 4–6; §IV.C, p. 9 | Pipes and temporary files connect dependencies; generator scripts may import additional scripts; tools themselves can be dependencies. | Parent-to-child arguments/environment and build-file dependencies are omitted to avoid cycles. | Mechanism and observed examples | Steps and lifecycle | Method; Qualification: files, pipes, tools and imports reveal some cross-command prerequisites |
| Confirm detections operationally | §IV.B, pp. 8–9, Tables II–IV | Authors report fixing ten projects and eliminating reported issues on retest; unfixed stale-build cases receive breaking-input checks. | Not a developer-acceptance count. Tables contain 32 projects with problems or false positives; abstract/conclusion say 30, while external abstract says 31. No clean prevalence estimate extracted. | Repair/retest and source inconsistency | Not assigned | Method; Qualification: repair/retest evidence has selected projects and inconsistent reported totals |
| File access is an imperfect dependency oracle | §III.B, pp. 5–6; §IV.B, p. 9 | Multi-output processes cause spurious dependencies; a minute-based generated Linux header creates unexpected rebuilding because time is unmodeled. | Failed syscalls, file addition/deletion, some environment flows and changing remote resources are outside scope. | False-positive analysis and limitations | Steps and lifecycle | Method; Qualification: observed file access can overstate or omit actual prerequisites |
| Analysis can perturb the system studied | §IV.A, p. 7, Table I | Maven’s in-process compiler overconstrains the graph; serialized tracing deadlocks the tested Bazel execution. | Successful graph extraction for other tools is distinct from full empirical fuzzing, which covers three build families. | Compatibility evaluation | Not assigned | Method; Qualification: tracer behavior and process granularity can prevent valid analysis |
| Total checking cost depends on repeated builds | §IV.E, p. 10 | Tracing slows clean builds by about twofold in reported four-thread measurements; each tested input then requires an incremental build. | Hardware, variance and full per-project campaign cost are not supplied. Suggested 10% overhead with other tracers is prospective. | Limited cost measurement | Not assigned | Method; Qualification: include tracing and all incremental-check executions in cost |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Deliberate custom-rule sample with successful-build filtering and input exclusions. | Study identifies mechanisms, not ecosystem prevalence. |
| Measurement and comparison | Repair/retest and breaking-input demonstrations strengthen particular findings; no complete false-negative oracle or matched detector benchmark. | Avoid interpreting all warnings as independently verified defects. |
| Dependence and uncertainty | Inputs share projects and transitive outputs; paper mixes affected-project counts across passages/versions. | Preserve project/file units and the count discrepancy. |
| Transparency and reproducibility | Algorithms and named examples are explicit; artifact available, not rerun. Hardware and aggregate testing denominator incomplete. | Reproducibility is supported by materials, not verified by this reading. |
| Context and transferability | Strong transfer to files, preparation and ordering; assumptions omit important runtime inputs. | Slurm adaptation needs environment, distributed storage, network and initial-state coverage. |

## Implication for the Slurm review

- Supported contribution: combine declared dependencies with observed command effects and controlled perturbations; validate stale outputs and lost parallelism as separate outcomes.
- What this paper does not establish: Slurm-script prevalence, arbitrary shell semantic correctness, end-to-end application speedup, or sound dependency recovery for every command.
- Tentative information requirement: **command-level file effects, tools and transitive imports, effective environment, initial state and input-change experiments**.
- Conflicting or qualifying evidence: tracing handles opaque commands but process granularity loses internal dependence detail; later task-aware methods address this tradeoff rather than validate the original detector universally.
- Relevant follow-up references: *Escaping Dependency Hell* and *A Model for Detecting Faults in Build Specifications* are queued distinct methods; their comparisons must retain corpus and cost differences.
- Final inclusion decision and remaining checks: include for execution-backed dependency validation; artifact reproduction, edition-count reconciliation and human validation pending.
