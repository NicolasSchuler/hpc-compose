# An Analysis of Node Sharing on HPC Clusters using XDMoD/TACC_Stats

## Identity and relevance

- Authors, year, venue/publication status: Joseph P. White, Robert L. DeLeon, Thomas R. Furlani, Steven M. Gallo, Matthew D. Jones, Amin Ghadersohi, Cynthia D. Cornelius, Abani K. Patra, James C. Browne, William L. Barth, and John Hammond; XSEDE 2014 proceedings.
- DOI/arXiv and primary source URL: [10.1145/2616498.2616533](https://doi.org/10.1145/2616498.2616533); [NSF primary repository PDF](https://par.nsf.gov/servlets/purl/10404011).
- Exact edition, retrieval date, local source path: eight-page proceedings text, printed pp. 1–8, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/node-sharing-2014.pdf`.
- Reader and lane: `/root/review_resource_waste` (AI), resource use and waste.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Relates user core requests, exclusive allocation, measured use and script exit reporting; establishes limits on diagnosing waste from allocation statistics.
- Related reports/shared dataset or study family: XDMoD/SUPReMM/TACC_Stats family, including the 2013 job-measurement and 2014 TACC_Stats papers. These are not independent platform replications.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all eight pages, sequential text pp. 1–3, 4–6, 7–8; a truncated first attempt at pp. 7–8 was discarded and repeated untruncated.
- Main sections, appendices, references, tables and figures covered: introduction; XDMoD and TACC_Stats architecture; node-sharing analysis of memory, exit status, I/O, network and CPU; related work; discussion/future work; acknowledgment and all 14 references. Figures 1–14 covered; no appendix or separate tables.
- Visual inspection performed and extraction gaps resolved: rendered original pp. 2–7, covering all figures. Checked histogram axes, shared/exclusive ordering, truncated zero bins and CPU-use distributions. Figure 14 aggregates node activity, not isolated per-job consumption.
- Supplementary material read; unavailable/unread items and their consequence: no supplement supplied; linked tool code and other papers were not treated as read artifacts. Raw measurement data not reproduced here.
- Full/partial status and reason: **full**, all paper content and relevant visuals read.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The paper asks whether node sharing harms production jobs and whether whole-node policies leave resources unused. It retrospectively compares January–February 2014 measurements from CCR Rush, TACC Stampede and Lonestar4. Rush shares by default unless exclusive use is requested; the TACC systems allocate whole nodes irrespective of requested core count. Rush is heterogeneous, with 8–32 cores per node, whereas Stampede and Lonestar4 have 16 and 12 cores respectively. Rush uses Slurm cgroup CPU/memory confinement; a footnote notes that SSH execution can escape this configuration.

About two thirds of Rush jobs shared nodes; shared means temporal overlap with another job, not an explicit submission flag. Most shared jobs occupied one node. TACC_Stats collects OS, filesystem and hardware-counter data and joins scheduler records. Analyses compare distributions, not randomized or matched reruns. Exact total cohort size and confidence intervals are not reported. Many metrics are time/node averages, with co-resident activity inseparable. The discussion explicitly states that these measures cannot establish runtime impact of sharing; identical controlled jobs are proposed for later work.

## Extracted evidence

**Synthesis use.** Retain as capacity-use context and a warning about attribution, exit-status labels and observational sharing comparisons. Whole-node policy and co-resident activity shape the measurements; the paper does not establish safe request reductions or causal runtime benefits from sharing. The exit-propagation passage qualifies application-success measurement. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Allocation policy contributes to low CPU use | §3.5 p. 6, Figure 13 | 18% of Stampede jobs and 15% of Lonestar4 jobs used a single node with mean CPU use below 50%. | These are reported job fractions under whole-node policies, not demonstrated avoidable CPU-hour fractions or malformed scripts. | Measurement | Capacity and scaling; Effective submission semantics (valid resolution context) | Support; Qualification: observed CPU use under whole-node policy, not avoidable CPU-hours |
| Memory attribution is essential | §3.1 p. 3, footnote 3, Figures 2–6 | Memory excludes slab/page cache in one metric and is divided by all physical cores; shared-node values include concurrent jobs. | The same job can acquire a higher reported metric solely because another job shares its node. Including page cache can approach capacity without proving memory pressure. | Measurement definition and author explanation | Capacity and scaling | Method; Qualification: shared-node and cache attribution alter the metric |
| Exit success can conceal application failure | §3.2 p. 5, Figure 8 | The authors warn that errors not propagated to the scheduler are omitted from their failure analysis. | Exit status identifies the job script outcome; it is not an independently validated application-success label. Longer exclusive jobs also have more opportunities to hit time limits. | Observation/measurement limitation | Steps and lifecycle | Qualification: script exit success does not independently establish application success |
| Low average traffic does not establish absence of interference | §§3.1, 3.3–3.4 pp. 4–6, Figures 7, 9–12 | Most measured memory and network traffic is well below nominal bandwidth; average filesystem writes are low. | LLC misses only bound main-memory reads; some network peaks are background traffic. Time averaging can hide short contention. Zero-frequency bins are truncated in selected figures. | Measurement | Capacity and scaling; Storage and staging | Method; Qualification: averaged traffic can conceal contention and include background activity |
| Sharing appears feasible for this workload | §5 pp. 7–8 | Shared/exclusive distributions show broadly similar behavior, motivating sharing and better per-job instrumentation. | Workload composition, hardware and concurrency are uncontrolled; no job-runtime slowdown comparison is provided. Statistical distribution differences coexist with qualitative similarity. | Author interpretation | Capacity and scaling | Advice; Qualification: sharing interpretation from uncontrolled distributions, without measured runtime effects |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Relevant production jobs at three centers/systems over two months; the sharing comparison is mainly Rush and its small-job workload. | Do not generalize its favorable sharing judgment to all applications or present-day GPU jobs. |
| Measurement and comparison | Explicit metric formulas and caveats; node aggregates contaminate individual shared-job attribution. Cache, background traffic and shell-status propagation affect interpretation. | Use to design defensible diagnostics; do not equate a low metric with a request fault. |
| Dependence and uncertainty | Repeated users/applications and common nodes; one user's numerous system-heavy jobs materially shape CPU distributions (p. 7). No paired experiment or uncertainty interval. | Job counts are not independent performance trials; sharing causality remains unresolved. |
| Transparency and reproducibility | Open tools referenced and figures/definitions available; exact analyzed dataset and full analysis workflow not released within the paper. | Reproduction requires site telemetry and mappings. Small numerical inconsistencies in illustrative CPU fractions should not be propagated. |
| Context and transferability | Slurm confinement and whole-node policies are directly relevant; hardware and 2014 workload mix are historical. | Transfer the attribution and policy qualifications, not historical percentages as current prevalence. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: distinguish requested cores, allocated cores, node policy and measured CPU use; include failure to propagate application exit status as an evidence-backed measurement hazard.
- What this paper does not establish: prevalence of erroneous Slurm scripts, safe automatic request reduction, or a causal performance benefit from sharing.
- Tentative information requirement: script text and resolved launch flow for exit propagation; site configuration, workload intent and runtime evidence for allocation/utilization diagnosis.
- Conflicting or qualifying evidence to preserve: favorable aggregate sharing observations cannot exclude contention; idle CPU capacity may follow whole-node policy or memory needs. Shared-node metrics include other jobs.
- Relevant follow-up references (discovery candidates, not already-read evidence): Breslow et al., fair pricing/node sharing (SC 2013); Browne et al., data-driven system management (SC 2013). Original Slurm is owned by the batch lane.
- Final inclusion decision and remaining checks: include as supporting empirical/context evidence; human validation pending. Do not count related XDMoD papers as independent studies of the same configuration outcome.
