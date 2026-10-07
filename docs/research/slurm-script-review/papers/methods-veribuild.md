# Escaping Dependency Hell: Finding Build Dependency Errors with the Unified Dependency Graph

## Identity and relevance

- Authors, year, venue/publication status: Gang Fan, Chengpeng Wang, Rongxin Wu, Xiao Xiao, Qingkai Shi, Charles Zhang; ISSTA 2020, pp. 463–474.
- DOI/arXiv and primary source URL: [10.1145/3395363.3397388](https://doi.org/10.1145/3395363.3397388); [author-hosted proceedings PDF](https://chengpeng-wang.github.io/publications/issta20.pdf).
- Exact edition, retrieval date, local source path: 12-page proceedings copy, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/veribuild.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Aligns declared dependencies, actual inputs and produced files to detect missing dependencies, unnecessary ordering and parallel conflicts.
- Related reports/shared dataset or study family: compares against mkcheck and reuses some projects from its original study; overlapping examples and corpora are not independent prevalence replications.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 12 PDF pages, 1–4, 5–8, 9–12, untruncated; printed pp. 463–474.
- Main sections, appendices, references, tables and figures covered: introduction; definitions/examples; graph construction and Algorithms 1–3; four analyses; implementation; evaluation; related work; conclusion; acknowledgments and all 44 references; Figures 1–9 and Tables 1–2. No bound appendix or dedicated threats section.
- Visual inspection performed and extraction gaps resolved: PDF pp. 6, 8 and 10 checked for Algorithm 3, detection counts/denominators and timing columns. The apparent reversal in Algorithm 3 is printed in the source.
- Supplementary material read; unavailable/unread items and their consequence: paper refers to project website and additional reports but gives no main-text URL in the retrieved copy; artifact/implementation not inspected. Algorithm-to-code correspondence remains unresolved.
- Full/partial status and reason: **full_read** of proceedings paper; implementation and supplementary results unread.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

VeriBuild asks whether combining static and dynamic dependencies can detect build errors more efficiently than repeated incremental-build fuzzing (§3–5, PDF pp. 4–11). It exports dependencies after the build tool has evaluated macros and implicit rules. Targets and files remain different node types. Declared prerequisite edges, known input files, actual file reads and observed outputs are combined in one graph, including outputs whose filenames differ from target names. Instrumented execution follows topological order and traces each recipe separately. Graph queries detect missing and redundant prerequisites, inconsistent target/output names and unordered accesses with at least one writer.

The evaluation uses 42 selected projects: 28 Make, 12 CMake and two Ninja (§5.2, p. 7). Only default build targets are analyzed in timing comparisons. A 40-core Xeon E5-2698 v4 system with 256 GB RAM runs Ubuntu 16.04. Reports are validated through developer responses, automated reproduction of missing dependencies, or independent inspection and consensus by two authors for redundant dependencies. Reports considered intentional or unlikely to be fixed count as false positives. This differs materially from studies that validate only whether a smell rule matches. The baseline completes on 38 projects; results are normalized from file and target reports into dependency edges for comparison.

## Extracted evidence

**Synthesis use.** Use native resolution of declarations, task/file effects and distinct validation levels as dependency-analysis methods. Intentional order-only edges qualify lifecycle rules; selected incremental-build and race experiments show how to test consequences, without transferring their outcomes to Slurm. The printed redundancy algorithm remains unverified against implementation. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Analyze resolved declarations and observed effects together | §3.1, pp. 4–5 | Build-tool evaluation supplies declared prerequisites; tracing supplies actual inputs and outputs, including implicit output filenames. | Assumes a successful clean build and separate processes for recipes; Java builds that invoke compilers as libraries are unsupported. | Method and explicit boundary | Effective submission semantics (resolution mechanism); Steps and lifecycle | Method; Qualification: native-engine resolution and observed task effects have explicit process-model limits |
| Separate validation levels | §5.3.1, pp. 8–9, Table 1 | Of 2,488 reports, 2,217 are classified true: 1,935/2,051 missing and 282/437 redundant. Of 703 selected submissions, 398 receive developer confirmation; others remain unconfirmed. | Submissions favor severe cases and projects with manageable report counts. Introduction says 2,498, inconsistent with table/results sum. | Mixed developer, reproduction and manual oracle | Not assigned | Method; Qualification: separate reproduction, inspection and selected developer confirmations |
| Unused file dependencies may encode intent | §5.3.1, p. 9, Fig. 8 | Reconfiguration marker files and order-only prerequisites can be intentional despite lacking observed file consumption. Conditional file operations also produce false missing-dependency reports. | Observed access does not by itself establish necessary unconditional dependence. | False-positive analysis | Steps and lifecycle | Method; Qualification: observed file consumption does not capture every intentional ordering constraint |
| Avoid repeated execution when declarations are available | §5.3.2, pp. 9–10, Table 2 | Reported average total speedup over mkcheck is 26.5×; 58.2× is the overhead comparison. OpenCV totals are 193,156.94 versus 3,794.32 seconds. | Baseline fails on four projects; Table 2 includes a baseline race-detection phase. Aggregation and repetitions/variance are not explained sufficiently for independent statistical interpretation. | Comparative timing | Not assigned | Method; Qualification: checker cost comparison has baseline attrition and unequal phases |
| Check operational consequences of particular fixes | §5.3.3, pp. 10–11 | Correcting three MPC target/output mismatches reduces the reported incremental build from 21 to 0.03 seconds. A libco race fails 4/100 four-job builds and 100/100 with more than five jobs. | Specific cases, not aggregate repair effectiveness or Slurm application speedup. | Before/after and repeated execution | Preparation and runtime environment (preparation location and repetition); Steps and lifecycle | Method; Qualification: particular incremental-build repairs and races motivate consequence tests, not Slurm effect estimates |
| Printed pseudocode needs checking against implementation | §3.2.2, p. 6, Algorithm 3 | Prose defines redundancy by removal preserving actual-file coverage; pseudocode adds a prerequisite when it uniquely supplies an accessed file (`M[f] == 1`). | Reviewer-observed contradiction, not proof that the executed implementation is wrong; implementation audit pending. | Source consistency check | Not assigned | Method; Unresolved: printed redundancy condition conflicts with prose; implementation audit pending |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Selected mature and personal projects, some reused from mkcheck; no random ecosystem sample. | Mechanism and comparison evidence, not prevalence. |
| Measurement and comparison | Heterogeneous but explicit validation; file/target reports normalized; baseline attrition and phase differences remain. | Preserve confirmation subset and avoid treating timing ratios as universal costs. |
| Dependence and uncertainty | Many reports share targets/projects; developer submissions are pre-screened. No complete recall oracle. | Reports and responses are not independent deployments or exhaustive ground truth. |
| Transparency and reproducibility | Graph definitions, algorithms, hardware and per-project tables are provided; count and pseudocode discrepancies remain. | Use table-supported results and qualify algorithm claims until code is checked. |
| Context and transferability | Job-step dependencies also combine declared order and runtime effects, but distributed state and non-file effects exceed this model. | Slurm adaptation needs explicit ordering semantics and unsupported-effect tracking. |

## Implication for the Slurm review

- Supported contribution: resolve configuration through the native engine; join declared relationships with observed task effects; retain intentional ordering separately from data dependencies; test detected consequences.
- What this paper does not establish: Slurm prevalence, whole-workflow semantic soundness, or safety of automatically deleting every apparently redundant dependency.
- Tentative information requirement: **resolved task graph, command/file attribution, actual outputs, ordering intent and repeatable execution context**.
- Conflicting or qualifying evidence: mkcheck trades repeated execution for independence from build parsers; VeriBuild reduces that cost while requiring tool-specific export and recipe instrumentation. Neither covers all runtime inputs.
- Relevant follow-up references: *An Empirical Study of Unspecified Dependencies in Make-Based Build Systems* and *Build Code Analysis with Symbolic Evaluation*; discovery only.
- Final inclusion decision and remaining checks: include for combined dependency analysis and evaluation design; pseudocode/implementation reconciliation, supplementary artifact and human validation pending.
