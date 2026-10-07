# Analyzing GPU Utilization in HPC Workloads: Insights from Large-Scale Systems

## Identity and relevance

- Authors, year, venue/publication status: Efe Sencan, Dhruva Kulkarni, Ayse Coskun, Kadidia Konate; PEARC 2025, July 20–24, Columbus; eight-page proceedings article, CC BY 4.0.
- DOI/arXiv and primary source URL: [10.1145/3708035.3736010](https://doi.org/10.1145/3708035.3736010); [Boston University author PDF](https://www.bu.edu/peaclab/files/2025/07/GPU_Utilization_Analysis_PEARC25.pdf).
- Exact edition, retrieval date, local source path: eight-page author-hosted ACM proceedings edition, PDF metadata dated 2025-06-28, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/gpu-utilization-pearc2025.pdf`.
- Reader and lane: `/root/review_resource_waste` (AI), resource use and waste.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Joins Slurm allocations to per-GPU telemetry and identifies idle allocations, while distinguishing possible misconfiguration from application requirements.
- Related reports/shared dataset or study family: NERSC Perlmutter utilization research; July 2024 cohort differs from Li et al.'s November 2022 cohort. Same facility is not an independent site replication. Jobstats2026 cites this study.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all eight pages, sequential pp. 1–3, 4–6, 7–8, untruncated.
- Main sections, appendices, references, tables and figures covered: introduction/related work; dataset, metrics and feature extraction; dataset characteristics; resource use; temporal/spatial imbalance and correlations; conclusion/limitations, acknowledgments and all 25 references. Tables 1–3, Figures 1–4 and equations 1–12 covered; no appendix.
- Visual inspection performed and extraction gaps resolved: original pp. 4–7, all tables/plots and imbalance formulas. Visual equation 4 includes an absolute slope, which text extraction lost. Figure 1 separates a zero bin from the (0,15] bin. Figure 4 exposes a correlation-description mismatch noted below.
- Supplementary material read; unavailable/unread items and their consequence: no linked analysis implementation or exact raw cohort supplied; TSFRESH/DCGM references not separately audited.
- Full/partial status and reason: **full**, entire paper including original visuals read.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

This retrospective workload study characterizes GPU resource use and imbalance on Perlmutter during July 2024. It retains 118,276 regular-QoS GPU jobs, a subset of all facility workloads. The described configuration has 1,536 GPU nodes, each with four 40-GB A100s. Ten-second DCGM samples are associated with Slurm job times, nodes and status. Each physical GPU is represented separately; early-terminated jobs contribute telemetry only until termination.

TSFRESH produces 17 features for each metric, 408 columns overall. Peak metrics summarize use; memory capacity is explicitly `fb_used/(fb_used+fb_free)`, distinct from memory activity. Temporal imbalance combines min-max-scaled coefficient of variation, mean absolute change and absolute trend, weighted 0.4/0.4/0.2. Per-job maxima across GPUs emphasize the most variable device. Spatial measures combine normalized range and variance, within and across nodes. Comparisons are descriptive distributions and correlations, with no scheduling intervention, measured scientific throughput change or performance-impact model. The conclusion explicitly leaves quantification of imbalance's performance effect to future work.

## Extracted evidence

**Synthesis use.** Retain as recent descriptive GPU-use evidence and a candidate-diagnostic method. Preserve regular-QoS sampling, separate zero/nonzero bins, job versus GPU-node-hour weighting, and peak versus sustained activity. Constructed imbalance scores and correlations have no validated defect labels or demonstrated performance effect, so placement/request remedies remain proposals. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Zero GPU activity is relevant but denominator-sensitive | §5 p. 3, Figure 1a p. 5 | 14.11% of retained jobs have reported zero peak GPU utilization, accounting for 3.06% of GPU node-hours. | Regular-QoS cohort only; possible misconfiguration and application characteristics are explanations, not validated causes. Zero telemetry is not independently adjudicated as a script defect. | Measurement and tentative explanation | Capacity and scaling | Support; Qualification: observed zero activity has different job and resource-time shares, causes unvalidated |
| Low GPU-memory use is common in this cohort | §5 p. 3, Figure 1b | The (0,15]% peak-memory bin contains 37.12% of jobs and 37.03% of node-hours; zero memory is a separate 8.85% of jobs and 0.32% of node-hours. | Preserve the bins: the nonzero-bin proportion excludes the zero group. Installed memory capacity is not an explicit memory request, and headroom does not establish safe consolidation. | Measurement | Capacity and scaling | Support; Qualification: distinct memory-capacity bins do not establish safe consolidation |
| Peaks are not sustained efficiency | §4 p. 3, Table 2 p. 4 | The reported mean GPU utilization of 71.77% summarizes job peak utilization; the bins use maximum observed use during execution. | It must not be quoted as average time-integrated busy time or useful GPU computation. | Measurement definition | Capacity and scaling | Method; Qualification: mean of job peaks is not time-integrated efficiency |
| Job and node-hour weighting change importance | Table 3 p. 4 | The (0,1]-hour group contributes 78.30% of jobs but 12.24% of GPU node-hours; (12,24] contributes 2.60% of jobs and 27.14% of node-hours. | These groups include the one-hour boundary explicitly; no inference about all QoS classes. | Measurement | Capacity and scaling | Method; Qualification: job and node-hour weights change exposure |
| Imbalance metrics provide candidate diagnostics | §6 pp. 4–7, Figures 2–3 | Most temporal scores are small; spatial distributions include pronounced modes and tails, with greater within-node GPU imbalance in the authors' interpretation. | Scores are constructed indicators, without ground-truth misconfiguration labels or demonstrated performance effects. Low imbalance may coexist with uniformly low use. | Descriptive analysis | Capacity and scaling; Placement and visibility | Method; Qualification: temporal/spatial indicators are candidate diagnostics, not validated placement or request defects |
| Correlation does not establish a corrective action | §6.3 p. 6, Figure 4 p. 7 | Memory temporal imbalance and maximum GPU use correlate negatively; authors propose possible scheduling/placement applications. | Workloads and job sizes are uncontrolled; changing a correlated feature is not shown to improve throughput. | Association and proposal | Capacity and scaling; Placement and visibility | Method; Advice; Qualification: observational correlation motivates proposed actions without causal evaluation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Large recent Slurm GPU cohort with explicit regular-QoS restriction, one site and month. | Strong allocation/use context; no all-system or all-user prevalence claim. |
| Measurement and comparison | Original plots/formulas clarify peaks, bins and absolute trend. Missing-data/zero-denominator handling, feature normalization details and single-node handling in inter-node analyses are incompletely specified. | Require analysis code before implementing the exact scores or comparing thresholds across cohorts. |
| Dependence and uncertainty | Repeated jobs/users and devices; no independent-job adjustment or confidence intervals. Figure4's GPU-versus-memory inter-node correlation is 0.38, while text associates 0.55 with inter-node correlation; 0.55 instead appears between intra-/inter-node memory imbalance. | Do not propagate the ambiguous correlation prose. Association cannot establish a causal request optimization. |
| Transparency and reproducibility | Dataset period, metrics, formulas and tool package identified, but raw data and analysis implementation unavailable in this reading. | Reproduction and score sensitivity remain open; reporting gaps do not establish erroneous underlying analysis. |
| Context and transferability | Modern GPU job telemetry is directly relevant; fixed node/GPU granularity and NVIDIA-specific metrics matter. | Transfer diagnostic information needs, not safe resource reduction percentages. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: unused GPU allocations and uneven activity merit runtime-informed investigation. Report both job and GPU-node-hour denominators, and separate memory capacity from activity.
- What this paper does not establish: faulty-script prevalence, root causes for idle devices, causal energy waste, validated imbalance thresholds or benefit from a request/placement change.
- Tentative information requirement: resolved GPU/node allocation, site configuration, workload intent and runtime evidence; script-only diagnosis is insufficient.
- Conflicting or qualifying evidence to preserve: many jobs achieve high peak GPU use, most temporal scores are low, and idle jobs have a smaller node-hour share than job share. Uniform inactivity can also appear balanced.
- Relevant follow-up references (discovery candidates, not already-read evidence): Chu et al., generic/ML job failures (ICPADS2024); Patel et al., long-term job characteristics (SC2020). Generic scheduling papers are not automatically eligible.
- Final inclusion decision and remaining checks: include as supporting empirical evidence; human validation pending, especially score reproducibility and correlation wording.
