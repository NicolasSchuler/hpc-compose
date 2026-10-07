# Towards Understanding HPC Users and Systems: A NERSC Case Study

## Identity and relevance

- Authors, year, venue/status: Gonzalo P. Rodrigo, P.-O. Östberg, Erik Elmroth, Katie Antypas, Richard Gerber, and Lavanya Ramakrishnan; Journal of Parallel and Distributed Computing 111 (January 2018), 206–221, peer-reviewed journal article.
- DOI: [10.1016/j.jpdc.2017.09.002](https://doi.org/10.1016/j.jpdc.2017.09.002); [OSTI author manuscript](https://www.osti.gov/servlets/purl/1439236). Publication metadata verified through the DOI's Crossref record; the read text is the author manuscript, not the typeset 16-page journal edition.
- Exact edition/retrieval: 19-page manuscript dated 18 August 2017, with line numbers and Elsevier manuscript-license notice; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/nersc-users-2018.pdf`.
- Reader/lane: `/root/review_resource_waste`, AI; resource use and waste.
- Relevance: **Supporting HPC evidence**. Explicit requested-versus-used walltime, core allocations, queue selection and site policy show how submission configuration relates to observed waiting and allocated utilization. Retained for that empirical connection, not generic scheduler optimization.
- Family: combines/extends *HPC System Lifetime Story* (HPDC 2015) and *Towards Understanding Job Heterogeneity in HPC* (CCGrid 2016), references 4 and 3. Their underlying NERSC data must not count as independent replication. Neither predecessor is counted here as another paper.

## Full-reading receipt

- All 19 pages read sequentially in untruncated chunks: 1–3, 4–6, 7–9, 10–12, 13–15, 16–17, 18–19. Covered Sections 1–10, all 40 references, Tables 1–7 and Figures 1–14, including Figure 3's algorithm. No appendix appears.
- Visually inspected pp.3, 5–7, 9–11, 13–16 and 18: every table/figure. Figure 2 confirms the walltime-ratio pattern; Figure 7 labels Hopper premium homogeneity 40%, inconsistent with the nearby prose's 27%; Figure 13 shows ratio distributions across years. Section 3.1 distinguishes Torque submission and Moab execution queues; Section 6.1 distinguishes availability denominators; Section 8 discusses limits of cross-system extrapolation.
- No raw logs, database, analysis code or external reports were independently read/reproduced. Publisher edition remains an optional edition-consistency check; complete main text is available and read.
- Status: **full_read**, author manuscript. Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

The paper characterizes workload geometry, request accuracy, queue composition and waiting across Hopper, Edison and Carver, then examines change over system lifetimes. Torque/Moab job-summary logs cover one year/1,357,366 jobs for Edison and 4.5 years/4,326,870 and 9,508,054 jobs for Hopper and Carver respectively (§3.2). Detailed analyses concern 2014; the trend interval is described as January 2010–June 2014. These totals are not three independent user samples. Invalid entries and minor/maintenance queues are filtered, without counts by exclusion reason.

The hardware differs across Cray XE6/XC30 and IBM iDataPlex. Shared nodes are confined to serial queues; other jobs allocate nodes exclusively. Site rules control admissible cores/time, priority, resource pools and per-user eligibility. Edison moved to Slurm only after the studied period. CDFs and queue/geometry median heatmaps are descriptive comparisons. Requested cores measure allocation, expressly not actual CPU use. Accuracy is actual duration divided by requested limit, with slight overrun possible from termination and scheduler timing. Whitened actual-runtime/core tuples are clustered using repeated k-means searches, a coefficient-of-variation threshold of 1.1 and ten initializations; the authors acknowledge no global-minimum guarantee. No confidence intervals, adjusted causal models or queue-reconfiguration experiment are reported.

## Extracted evidence

**Synthesis use.** Retain as descriptive request-duration and queue-policy evidence, with allocated occupancy distinguished from useful CPU work. Historical Torque/Moab queue mappings, repeated workloads and temporal changes constrain transfer to Slurm. Ratios and waiting-time associations do not establish faulty scripts or causal benefits from shorter requests; conflicting source values remain excluded as recorded. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions and uncertainty | Kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Requests commonly exceed observed duration | §4.2, p.8; Figure 2b, p.7 | About 60% of Edison and 66% of Hopper jobs run for at most half their requested time. Ratios slightly above one occur in roughly 11%/10%. | Job fractions, not wasted core-hours. Completed useful work, failure reasons and deliberate safety margins are not separated. Overrun includes delayed termination. | Measurement | Time requests | Support; Qualification: observed duration/request ratios are not wasted core-hours or diagnosed error counts |
| Queue constraints shape submission choices | §§3.1.3–3.1.4, pp.4–5; Table 2 | User-facing queues map to scheduler execution classes; time/core limits, priority and per-user eligibility determine admission/order. Serial and large-memory pools have distinct sharing/access policies. | Configuration changed during the trace; table represents common settings. A request cannot be interpreted without its effective queue mapping. | Site description | Effective submission semantics (valid resolution context); Time requests; Capacity and scaling | Background: queue mappings and admission rules condition the effective request |
| Waiting is conditional on policy and workload | §6.2, pp.11–13; Figures 6–7 | Within queues, larger allocations generally wait longer; same-size jobs in higher-priority queues generally wait less, with substantial exceptions. Resource-pool contention and duration differ by queue. | Observational medians; no matched intervention establishes the effect of changing one user's request or proves heterogeneity causes the discontinuities. | Measurement; author explanations | Capacity and scaling; Time requests | Support; Qualification: policy-dependent waiting associations, without a matched request intervention |
| Allocated utilization is not CPU efficiency | §4.1, p.7; §6.1, p.11, Table 5 | Availability-adjusted utilization is 0.91/0.90 for Edison/Hopper; denominator assuming full nominal capacity gives 0.87/0.80. | Maintenance information changes the denominator. These accounting measures do not establish that allocated cores performed useful work. | Measurement/method | Capacity and scaling | Method; Qualification: availability-adjusted allocated occupancy is not CPU efficiency |
| Historical estimates require temporal context | §7.4, p.16; Figure 13 | Walltime-ratio medians remain below 0.4; Carver ratios fall, while Hopper lacks a monotonic improvement. | Changing users, queues and hardware confound explanations; not evidence that the same individuals fail to learn. | Measurement | Time requests | Support; Qualification: historical ratio trends have changing users, queues and hardware |

## Appraisal

| Domain | Judgment and supporting reason | Consequence |
| --- | --- | --- |
| Sampling and relevance | Large operational traces, three systems at one institution, explicit submission rules. Applications/input identities and user-intent classifications absent. | Supports request and queue context, not universal script-error rates. |
| Measurement and comparison | Several manuscript inconsistencies: Carver ≤half-limit fraction is 92% in Figure 2 caption, 93% in §4.2 and 95% in §8.1; overrun is 2% versus 8%. Table 3's Carver ≤one-core-hour 77% conflicts with §4.1's 99%. | Do not resolve by silently choosing a favorable number. Only consistent Edison/Hopper ratio estimates are extracted above. |
| Dependence and uncertainty | Repeated jobs/users, differing hardware and queues; no controls or uncertainty for causal comparisons. Figure 7/table/prose disagree on premium homogeneity and priority. | Queue behavior is descriptive; subdivision is a proposed remedy, not evaluated improvement. |
| Transparency and reproducibility | Log-processing pipeline and clustering pseudocode disclosed, but no directly supplied replication package; raw-data filtering lacks counts. | Independent calculation and correction of discrepancies remain pending. |
| Context and transferability | Torque/Moab history, with Slurm migration outside the trace; serial queues substantially alter job-count distributions. | Transfer the measurement principles, not historical queue thresholds. Report job and core-hour weighting separately. |

Additional caution: §8.1 says Carver has the longest waits, while Figure 2c/§4.2 show a larger fraction starting within three hours than Hopper. Figure 1/Table 3/runtime prose also disagree in exact short-job percentages. These are source-reporting conflicts, not evidence of scientific misconduct; exact affected comparisons should await publisher-edition/raw-data validation.

## Implication for the Slurm review

- Supported contribution: pair requests with actual duration and effective queue rules; distinguish allocated occupancy from busy/useful CPU time; stratify by job size, time, policy and resource pool.
- Not established: benefit from correcting a particular script, optimal safety margins, failure causes, or causal waiting-time gains from more accurate estimates/queue subdivision.
- Information requirement: **submitted requests, site configuration and runtime/accounting evidence**; workload intent is additionally needed to label a request problematic.
- Qualifications: overestimation and underestimation have different consequences; allocation ratios alone omit useful progress and shutdown latency. Preserve edition-specific discrepancies.
- Follow-ups: predecessor studies belong to this shared family. Tsafrir/Lee runtime-estimate references are assigned to the parent walltime lane; not counted again here. Application-level NERSC Hopper report (reference 14) is a discovery lead, unread here.
- Final decision: include as supporting HPC evidence. All human checks remain pending; publisher-edition comparison is useful but is not a missing-main-text case.
