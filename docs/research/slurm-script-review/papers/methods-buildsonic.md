# BuildSonic: Detecting and Repairing Performance-Related Configuration Smells for Continuous Integration Builds

## Identity and relevance

- Authors, year, venue/publication status: Chen Zhang, Bihuan Chen, Junhao Hu, Xin Peng, Wenyun Zhao; ASE 2022, proceedings paper.
- DOI/arXiv and primary source URL: [10.1145/3551349.3556923](https://doi.org/10.1145/3551349.3556923); [author-hosted paper](https://chenbihuan.github.io/paper/ase22-zhang-buildsonic.pdf).
- Exact edition, retrieval date, local source path: 13-page author-hosted proceedings copy; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/buildsonic.pdf`.
- Reader and lane: `/root/review_configuration_methods`, AI reader; configuration-analysis methods.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Version-dependent defaults, linked configuration/shell files, developer intent and measured repair outcomes provide a concrete model for qualifying Slurm performance warnings.
- Related reports/shared dataset or study family: BuildSonic; prior Travis/GitLab configuration-lint studies motivate the catalog but are not independent replications of its measurements.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 13 PDF pages, 1–4, 5–8 and 9–13, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction; CI/build-tool background; catalog construction; all 20 rule rationales, detection and repair limitations; five evaluation questions; threats; related work; conclusion; acknowledgments; all 79 references; Tables 1–3 and Figures 1–3. No bound appendix.
- Visual inspection performed and extraction gaps resolved: pp. 2–3 checked for configuration examples whose extracted text repeated some fragments; pp. 9–10 checked for explicit/implicit counts, feedback denominators and successful/failed repair outcomes.
- Supplementary material read; unavailable/unread items and their consequence: [project site](https://buildsonic.github.io/) discovered; implementation, datasets and individual pull requests not audited or executed.
- Full/partial status and reason: **full_read** of main proceedings paper; artifact validation remains separate.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The study asks which performance-related configuration smells occur in Java CI builds, how accurately they can be detected/repaired, whether developers accept changes, and whether builds become faster (§3–4, pp. 3–10). Two authors independently code Travis CI, Maven and Gradle documentation, with third-author reconciliation, deriving 20 smell types. BuildSonic implements detection for 15: ten have automatic repairs and five require developer choices. Heavy jobs, inappropriate repositories, unused dependencies, unnecessary tests and small heap sizes are excluded because the proposed lightweight analysis cannot adequately establish them.

Analysis combines YAML, XML, Groovy, property files and shell-command parsing. It distinguishes explicit settings from implicit defaults, checks tool versions where defaults change, and applies conditions such as multiple modules before suggesting parallel builds. Kotlin Gradle files are excluded. This is primarily configuration rule matching, not workload profiling or dependency proof.

The corpus filters GitHub Java projects as of 2020-06-05 by non-fork status, more than 25 stars and more than 50 Travis builds, then available configuration and supported build tools: 4,140 projects, comprising 2,547 Maven and 1,593 Gradle (§4.1, p. 8). Precision uses stratified samples by smell/tool/explicitness; recall uses 200 randomly selected projects. Two authors label results independently, with a third resolving disagreements. Separate experiments submit proposed fixes and compare CI runs before/after repairs. Repeated timing runs, random execution order, uncertainty intervals and detailed CI hardware controls are not reported.

## Extracted evidence

**Synthesis use.** Use versioned defaults and separate rule-match, repair, developer-response and execution endpoints as performance-evaluation methods. Default resolution and intent-dependent parallelism, retries and daemons qualify effective settings, lifecycle and repeated preparation. Selected CI timing improvements, regressions and introduced failures establish no Slurm prevalence or universal benefit. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Defaults materially change a warning census | §3.2, pp. 4–8; §4.2, p. 8; Table 2, p. 9 | 20,318 smell counts comprise 484 explicit and 19,834 implicit cases; 99.0% of projects have at least one. | Counting unit is one project per smell type, not every occurrence. Absence of an optimization is not demonstrated harm. Defaults depend on tool version. | Static corpus measurement | Effective submission semantics (valid resolution context) | Method; Qualification: implicit versioned defaults and absent optimizations do not establish harm |
| High detector agreement does not establish harmful configuration | §4.3, pp. 8–9 | Of 1,171 sampled warnings, two are false positives; reported precision is 0.998. In 200 projects, 974 of 983 manually identified smells are found, recall 0.991. | Authors judge their own rule definitions. Parsing `-T1`, dynamically written options and mixed build tools explain errors. | Manual rule-matching validation | Not assigned | Method; Qualification: high agreement with rule definitions does not validate adverse consequences |
| Repair accuracy uses two different endpoints | §4.3, p. 9 | All 669 automatic repairs are judged correct; for 500 semi-automatic cases, the tool correctly identifies options requiring intervention. | Textual correctness/location is not execution success or semantic equivalence. Human choices contribute to submitted fixes. | Author inspection | Not assigned | Method; Qualification: textual repair correctness and intervention location are not execution success |
| Acceptance depends on denominator and intent | §4.4, pp. 9–10, Table 2 | Of 1,138 submitted pull requests, 246 merge and 11 are accepted; 600 remain pending. Reported positive feedback is 63.3%. | That percentage uses 538 responses minus 132 rejections attributed to external factors, denominator 406. There are also 104 negative rejections and 45 closures without feedback. | Developer feedback | Not assigned | Method; Qualification: preserve response, acceptance and exclusion denominators |
| Runtime evaluation exposes repair harm as well as benefit | §4.5, p. 10, Table 3 | Of 297 reported before-build survivors, 288 succeed after repair and nine fail from test dependencies. Among the 288, 282 improve by mean 12.8%, six regress by mean 8.8%; overall mean improvement is 12.4%. | Original failures are reported as 840/1,138, which leaves 298 rather than 297: one-case accounting discrepancy. Failed repairs are outside the speedup average; selection is substantial. | Before/after executions | Steps and lifecycle | Method; Qualification: selected before/after CI runs include dependency failures and regressions, not Slurm effects |
| Individual options need workload context | §4.4 and §4.7, pp. 9–10 | Developers require full history for analysis, retries for unstable commands, reports for diagnosis, and sequential execution for dependent tests; infrequent builds can make daemons unattractive. | Authors explicitly state that a detected smell need not be bad and that option interactions are not analyzed. | Rejection explanations and stated limitations | Steps and lifecycle; Preparation and runtime environment (preparation location and repetition) | Method; Qualification: dependent tests, intentional retries and infrequent preparation can justify reported settings |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Active/popular Java Travis projects, supported syntax and runnable-before filters select different populations at each stage. | Preserve each denominator; do not generalize 99% warnings or 12.4% speedup to all configurations. |
| Measurement and comparison | Separate matching, repair, developer and execution endpoints are valuable; author labels and successful-build timing do not prove preserved behavior. | Keep precision distinct from beneficial or safe repairs. Nine introduced failures are material evidence. |
| Dependence and uncertainty | Several smell types can coexist in a project; timing variance, cache conditions and repetitions are unreported. | Avoid independent-count assumptions or precise causal speedup claims. |
| Transparency and reproducibility | Detailed rules, version defaults and tables support inspection; artifact not audited and one benefit-stage count is inconsistent. | Retain the discrepancy and avoid reconstructing an undocumented exclusion. |
| Context and transferability | Missing defaults, parallelism and retries are directly analogous to job configuration, but have workload-specific purposes. | A Slurm rule needs site/version context and intent; elapsed completion latency must be separated from resource consumption. |

## Implication for the Slurm review

- Supported contribution: derive bounded rules from authoritative documentation; resolve versioned defaults and cross-file settings; validate rule matches, developer utility, successful execution and performance separately.
- What this paper does not establish: Slurm prevalence, safe automatic parallelization, semantic preservation, or a universal runtime benefit. Its slow-finish change marks the build complete while allowed-failure jobs continue, so earlier feedback does not itself prove less resource use. Retry/wait reductions also need equivalent-work checks.
- Tentative information requirement: **script text, resolved cross-file configuration, software/site defaults, task dependencies, workload intent and repeated runtime measurements**.
- Conflicting or qualifying evidence: excellent matching accuracy coexists with intentional settings, declined repairs, slower executions and new failures; these are distinct outcomes, not contradictory measurements.
- Relevant follow-up references: *An Empirical Study of the Use and Misuse of Travis CI*; *Configuration Smells in Continuous Delivery Pipelines: A Linter and a Six-Month Study on GitLab*; discovery candidates only.
- Final inclusion decision and remaining checks: include for performance-rule validation and context-sensitive repair assessment; artifact reproduction and human validation pending.
