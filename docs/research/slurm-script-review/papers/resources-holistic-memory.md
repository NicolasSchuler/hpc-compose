# A Holistic View of Memory Utilization on HPC Systems: Current and Future Trends

## Identity and relevance

- Authors, year, venue/publication status: Ivy B. Peng, Ian Karlin, Maya B. Gokhale, Kathleen Shoga, Matthew Legendre, Todd Gamblin; MemSys'21 manuscript (2021 conference; later proceedings DOI).
- DOI/arXiv and primary source URL: DOI10.1145/3488423.3519336; [OSTI manuscript](https://www.osti.gov/servlets/purl/1830495).
- Exact edition, retrieval date, local source path: LLNL-CONF-821258, cover dated April 8, 2021, MemSys'21 headers; 13-page repository PDF with two cover/disclaimer pages and 11 paper pages, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/holistic-memory-2021.pdf`. Locators below use PDF pages.
- Reader and lane: `/root/review_resource_waste`, AI reader; resource requests/use.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Relates user job geometry and fixed allocations to temporal/spatial memory peaks and gives counterevidence to equating unused capacity with script errors.
- Related reports/shared dataset or study family: LLNL Sonar/Quartz/Lassen family; Peng/Pearce/Gokhale2020 studied Quartz and other LLNL clusters. Exact overlap is unresolved; these reports are not assumed independent observations.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 13 PDF pages, consecutive untruncated text ranges 1–5, 6–8, 9–11, 12–13, including front matter.
- Main sections, appendices, references, tables and figures covered: all nine sections, acknowledgments, 31 references, Figures 1–15 and Equations 1–5. No tables or appendices appear.
- Visual inspection performed and extraction gaps resolved: rendered pp.4–11 inspected, covering infrastructure diagram, every plot and formula. Confirmed job-count versus node-hour bars, one-node-versus-many-node examples, and temporal/spatial correlation matrices.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement identified; raw Sonar records, analysis code and classified Jade logs were not read. Procurement modeling details are not supplied sufficiently to reproduce the forecast.
- Full/partial status and reason: **Full manuscript read**. Methods reconstruct node/time samples into jobs (§2.3 p.5); the job-weighting contrast appears on p.7, while workload differences and procurement tradeoffs appear in §7 pp.11–12.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

This observational study asks how memory demand varies across systems, jobs, time and nodes, and how that should inform system design. Sonar samples production-node metrics each second and joins them to scheduler job lists/times. Quartz is an Intel CPU-only Slurm system with 128 GB/node; Lassen is an IBM Power9/V100 system with 256 GB host memory and 64 GB aggregate GPU memory, treated as 320 GB addressable capacity. The Lassen scheduler is described inconsistently as “LSM” in prose versus LSF in the architecture diagram. Treat the paper's capacity normalization explicitly rather than assuming its percentages measure host DRAM alone.

Quartz data span 2019–2021 and Lassen 2020–2021; detailed cross-system comparisons use 2021 Q1. Debug nodes and jobs shorter than one minute are excluded for the production analysis. The paper nevertheless displays debug-node behavior in its system-node plot, so exclusion should not be assumed identical for every figure. Total/free memory includes OS usage. Data checks remove invalid/redundant samples; one-minute intervals retain each node's sampled maximum. Exact retained job totals, missingness and user-level dependence are not reported.

Temporal imbalance is one minus mean/peak memory on a node; a job uses its most temporally imbalanced node. Spatial imbalance compares each node's peak with the maximum peak in the job. Fixed thresholds define temporal constant/phased/dynamic/sporadic and spatial batched/grouped/centralized categories. Example traces illustrate these patterns; they do not establish that the thresholds diagnose harmful behavior. Distributions and reported Pearson correlations characterize associations; no controlled script intervention or performance trial accompanies the monitoring study.

## Extracted evidence

**Synthesis use.** Retain as supporting memory-measurement evidence: job/node-hour weighting, temporal peaks, node asymmetry and evolving workloads constrain capacity judgments. Proposed explanations and procurement modeling remain distinct from measured intervention benefits; installed/addressable capacity is not explicit requested memory, and low use does not identify a script defect. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/figure | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Resource-use conclusions depend on job versus resource weighting | §4 p.7, Figs.4–5 | About 10% of Quartz jobs are memory intensive but account for about 35% of node-hours; low-memory jobs dominate counts. | Categories use peak node memory relative to capacity; values are approximate reported shares. | Observation | Capacity and scaling | Method; Qualification: job and node-hour weighting answer different resource-use questions |
| Workloads evolve | §3 p.6, Fig.2 | Quartz's reported 90th-percentile node usage rises from 30 GB in2019 to41 GB in2020 and110 GB in2021. | Observational annual datasets; changes are not attributed causally to specific configuration practices. | Observation | Capacity and scaling | Support; Qualification: observed workload change, without attribution to a configuration practice |
| Short peaks cannot be replaced by averages | §5 pp.8–9, Eq.2, Fig.8 | Real examples include staged usage and short high-memory spikes; fixed allocations must accommodate peaks. | One-second measurements and one-minute peak bins still cannot prove every instantaneous peak was observed. | Measurement and interpretation | Capacity and scaling | Support; Qualification: peaks constrain capacity, subject to sampling limits |
| Node asymmetry matters | §6 pp.10–11, Figs.12–14 | A centralized example has one node near70 GB while others stay below10 GB; first-node work such as coordination/I/O is proposed as an explanation. | Rank-zero cause is an author hypothesis, not traced causality; homogeneous capacity creates excess elsewhere. | Observation and explanation | Capacity and scaling | Support; Qualification: observed node asymmetry with an unverified coordination/I/O explanation |
| Low host-memory use can accompany GPU-conscious choices | §4 p.7; §7.1 p.12 | Lassen has a hotspot near60 GB; the authors connect this with64 GB aggregate GPU capacity and user accounts of avoiding inefficient staging. | Anecdotes plus observational hotspot, not a verified explanation for every job. | Observation and author explanation | Capacity and scaling | Qualification: GPU-conscious workload choices can explain low host-memory use |
| Memory reduction has performance/reliability tradeoffs | §7.1 p.12 | Procurement discussion trades lower memory capacity/reliability or DIMM ranks against additional compute nodes, with modeled per-node performance loss. | Forecast/model and decision narrative, not measured postdeployment savings; detailed model unavailable. | Design implication | Capacity and scaling | Qualification: modeled capacity/performance/reliability tradeoffs, not measured deployment savings |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Production nodes and explicit allocation link; only two principal systems at one facility. | Supports mechanisms and context, not generic misconfiguration frequency. |
| Measurement and comparison | Sampled peak reconstruction improves on maximum-task extrapolation; denominator differs for Lassen and Quartz. Equation1's printed denominator sums products rather than the standard product of sums for Pearson correlation, and prose overstates what a signed correlation guarantees. | Do not reproduce the printed formula or treat correlations as causal; code is needed to distinguish typesetting from implementation. |
| Dependence and uncertainty | Repeated workloads and absent retained counts/intervals; category thresholds chosen by authors. | No independent-job or precise prevalence inference. |
| Transparency and reproducibility | Metrics and examples detailed, raw traces/code absent; exclusion/debug and scheduler-name ambiguities remain. | Useful operational measurement design; limited exact reproducibility. |
| Context and transferability | §7 explicitly says workload mix, not merely hardware, drives differences; Jade differs despite matching Quartz architecture. | Site/workload-specific baselines are necessary. |

## Implication for the Slurm review

- Supported contribution: distinguish explicit requested memory, installed node capacity, sampled maxima, temporal slack and asymmetric node needs. Node-hour weighting can materially change conclusions.
- What this paper does not establish: invalid Slurm directives, safely shrinkable allocations or achieved runtime/resource savings from linting.
- Tentative information requirement: **site configuration, workload intent and per-node time-series runtime evidence**, in addition to resolved requests.
- Conflicting or qualifying evidence: short peaks and specialized node roles justify apparent excess; workload demand changes across years; smaller memory can harm bandwidth/reliability/performance.
- Relevant follow-up references: Panwar2019 memory study; Zivanovic2017 *Main Memory in HPC*; related LLNL2020, ARCHER and Titan papers already tracked separately.
- Final inclusion decision and remaining checks: include as supporting memory-measurement evidence, not a defect-frequency source; family overlap, formula/denominator issues and human validation remain pending.
