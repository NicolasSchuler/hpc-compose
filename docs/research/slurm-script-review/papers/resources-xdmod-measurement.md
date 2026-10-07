# Comprehensive Job Level Resource Usage Measurement and Analysis for XSEDE HPC Systems

## Identity and relevance

- Authors, year, venue/publication status: Charng-Da Lu, James Browne, Robert L. DeLeon, John Hammond, William Barth, Thomas R. Furlani, Steven M. Gallo, Matthew D. Jones, Abani K. Patra; XSEDE 2013 proceedings, article 50.
- DOI/arXiv and primary source URL: [10.1145/2484762.2484781](https://doi.org/10.1145/2484762.2484781); [NSF repository PDF](https://par.nsf.gov/servlets/purl/10404074).
- Exact edition, retrieval date, local source path: eight-page proceedings article, printed pp. 1–8, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/xdmod-measurement-2013.pdf`.
- Reader and lane: `/root/review_resource_waste` (AI), resource use and waste.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Empirically connects partial-core use and application identity with allocated resources; explains information needed to recognize inefficient job configurations.
- Related reports/shared dataset or study family: TACC_Stats/SUPReMM/XDMoD; Ranger and Lonestar4 production telemetry overlaps the broader program reported in subsequent papers. This is an early measurement study, not an independent replication of every later case.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all eight pages, sequential pp. 1–3, 4–6, 7–8, with untruncated outputs.
- Main sections, appendices, references, tables and figures covered: introduction, resource measurement, usage analysis including duration/size, CPU/memory/NUMA, application, metric and science-field comparisons; related work, discussion/future work, acknowledgment, all 17 references. No appendix. All 26 figures covered.
- Visual inspection performed and extraction gaps resolved: original rendered pp. 3–7, Figures 1–26. Checked density plots versus frequencies, application bars and dual node-hour axes, metric-ratio radar charts and size/time thresholds.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement supplied. Linked TACC_Stats code and underlying raw job database were not independently executed or audited.
- Full/partial status and reason: **full**, complete paper text and all figures read.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The paper develops job-level resource measurement for system planning and user support, then applies it retrospectively to two TACC clusters. Ranger contributes 521,010 jobs from June 2011–January 2013; Lonestar4 contributes 337,011 from November 2011–January 2013. Both cohorts omit jobs shorter than the default ten-minute measurement interval and include non-XSEDE allocations. Ranger has 16-core, 32-GB nodes; Lonestar4 has 12-core, 24-GB nodes.

TACC_Stats samples OS and hardware counters at job boundaries and periodically, associates observations with job IDs, and combines them with accounting records. Seven metrics are selected after examining correlations, although full selection criteria are not supplied. Analyses use density distributions and aggregate comparisons by application, job size/duration and science field. The `ibrun` launcher captures binary path, checksum and dynamic libraries; application labels are inferred through path regular expressions. Most jobs run user code that cannot be identified this way. There is no randomized intervention, optimized-request baseline, repeated benchmark protocol or reported confidence interval. The paper describes future investigation of underperformance rather than claiming all observed inefficiency has already been corrected.

## Extracted evidence

**Synthesis use.** Retain as observational resource-use and measurement-design evidence, including partial-core signatures and purposeful checkpoint-bounded time use. Installed-capacity observations, cache-inclusive memory and counter differences do not establish request errors, causal software rankings or measured benefits from intervention. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Runtime counters expose partial-core execution | §3.2 p. 3, Figures 5–6 p. 4 | CPU-use distributions have secondary structure at fractions corresponding to subsets of physical cores; the main mass is near high CPU use. | User CPU time is not useful-work efficiency. The paper does not determine which low-use jobs were mistaken requests versus intentional configurations. | Measurement/interpretation | Effective concurrency; Capacity and scaling | Support; Qualification: partial-core observation without an adjudicated request mistake |
| Requested walltime may be a work budget | §3.1 pp. 2–3, Figures 1–2 | Duration peaks align with 24/48-hour policies; authors explain some jobs compute until the budget ends and restart from checkpoints. | Explanation is not an individually validated label for all jobs at the peaks. Such jobs cannot automatically be treated as failed or inaccurate requests. | Observation and author explanation | Time requests | Qualification: a duration limit can be a purposeful work budget |
| Memory-use definitions differ from application demand | §3 pp. 2–4, Figures 7–8, 11–12 | Reported peak memory is the maximum across sampled nodes/times and includes OS buffers/cache. Many jobs use less than installed memory. | Ten-minute sampling may miss shorter peaks; cache can overestimate application memory. Low installed-capacity use is not a quantified overrequest. | Measurement definition | Capacity and scaling | Method; Qualification: sampled cache-inclusive installed-capacity metric, not requested-memory waste |
| Application context changes aggregate interpretation | §3.3 pp. 4–5 | Top applications by node-hours generally have high CPU use, while named exceptions have lower use; identity comes from launch-time records. | Most user-written binaries remain unclassified. Unmatched algorithms, inputs and hardware prevent causal software rankings. | Observational comparison | Capacity and scaling | Method; Qualification: application attribution changes interpretation of descriptive use |
| Counters are not automatically portable | §3.4 pp. 5–6, Figure 13 | FLOP rates are omitted from the cross-machine comparison because AMD and Intel counters represent different events; a few I/O-heavy jobs influence an aggregate size comparison. | Ratio charts summarize heterogeneous workloads; a value different from one does not prove an architectural defect. | Author measurement qualification | Not assigned | Method; Qualification: architecture-specific counters cannot support naive cross-machine comparisons |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Large historical production cohorts, but short jobs excluded and named-application mapping incomplete. | Evidence supports measurement needs; percentages cannot represent all submitted jobs or modern Slurm users. |
| Measurement and comparison | Counter definitions, scheduler association and visual distributions are clear; CPU activity, peak sampled memory and installed capacity have different meanings. | Preserve denominators and avoid converting idle capacity directly into script-caused waste. |
| Dependence and uncertainty | Users, repeated applications, architecture and queue policy confound comparisons; no uncertainty interval or causal design. | Treat application/field comparisons as descriptive rather than optimization evidence. |
| Transparency and reproducibility | Open collector identified; preprocessing and database implementation described. Exact raw data and analysis pipeline are not supplied in this article. | Reproduction requires site records and architecture-specific counter validation. |
| Context and transferability | Linux cluster monitoring and launcher metadata transfer conceptually; historical hardware and policies differ. | Use the information model, not old workload proportions as present-day prevalence. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: pair allocation and script/launcher intent with runtime metrics; distinguish subset-core execution, memory capacity, checkpoint-bounded workloads and counter semantics.
- What this paper does not establish: a catalog of script errors, safe automated request changes, or measured gains from its proposed user intervention.
- Tentative information requirement: resolved launch data, site configuration, workload intent and runtime evidence. Script text alone is insufficient for resource-demand judgments.
- Conflicting or qualifying evidence to preserve: most high-node-hour applications exhibit high CPU use, and some apparent time-limit behavior is purposeful. Cache-inclusive memory and platform-specific counters restrict comparisons.
- Relevant follow-up references (discovery candidates, not already-read evidence): Del Vento et al., system-level floating-point monitoring (SC 2011); PerfExpert (SC 2010). Affinity-specific material should remain in the placement lane.
- Final inclusion decision and remaining checks: include as supporting HPC measurement evidence; human validation pending. Deduplicate study-family claims with later TACC_Stats and XDMoD reports.
