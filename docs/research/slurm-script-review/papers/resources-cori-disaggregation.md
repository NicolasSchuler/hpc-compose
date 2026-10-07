# A Case For Intra-rack Resource Disaggregation in HPC

## Identity and relevance

- Authors, year, venue/publication status: George Michelogiannakis, Benjamin Klenk, Brandon Cook, Min Yee Teh, Madeleine Glick, Larry Dennison, Keren Bergman, and John Shalf; 2022; ACM Transactions on Architecture and Code Optimization 19(2), Article 29, peer-reviewed journal article.
- DOI and primary source: [10.1145/3514245](https://doi.org/10.1145/3514245); [Columbia author-hosted published PDF](https://lightwave.ee.columbia.edu/sites/lightwave.ee.columbia.edu/files/content/publications/2022/Michelogiannakis%20et%20al.%20-%202022%20-%20A%20Case%20For%20Intra-rack%20Resource%20Disaggregation%20in%20H.pdf).
- Exact edition/retrieval: March 2022 ACM edition, numbered 29:1–29:26; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/cori-disaggregation-2022.pdf`.
- Reader/lane: `/root/review_resource_waste`, AI; resource use and waste.
- Relevance: **Supporting HPC evidence**. Empirical resource use is explicitly connected to Slurm node-count/type requests and whole-node provisioning. Architectural disaggregation itself is outside the script-defect catalog.
- Family: paper explicitly says it is not a conference extension. Related NERSC utilization studies share facility expertise, not the same machine/time cohort as the Perlmutter papers. It cites the independently recorded Peng memory study and the NERSC user-preparation paper; these citations are not new observations.

## Full-reading receipt

- All 26 pages read sequentially in untruncated chunks: 1–3, 4–6, 7–9, 10–12, 13–15, 16–18, 19–21, 22–24, 25–26. Coverage includes Sections 1–7, all 85 reference entries, publication history, Tables 1–2 and Figures 1–14. No appendix appears.
- Visually inspected PDF pp.6–14 and 17–20: both tables and every figure. This confirmed the SMT discontinuities in Figure 4, batch sizes/scales in Figures 12–13, and that Table 2 concerns maximum **average rack** use. Section 3.2 sets the sampling windows; Section 4.1.2 specifies filtering; Section 6.1 explicitly rejects performance-impact claims.
- No linked scripts, raw traces, executable/input files, or MLPerf containers were executed or independently inspected. The authors themselves lack application/input identities for the production trace. This limits reproduction and causal attribution, not coverage of the supplied article.
- Status: **full_read**. Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

The study asks how much resource pooling HPC workloads might need, using Cori production telemetry plus controlled ML workloads. Cori has 2,388 Haswell and 9,688 KNL nodes, Slurm 20.02.6 and Cray OS 7.0.UP01. Users request node type, node count and duration; they do not declare expected memory or CPU use, although high-memory/shared queues exist (§3.1). LDMS samples each second during April 1–20, 2021; memory occupancy and NIC bandwidth use April 5–19. Some analyses use shorter windows. Most CDFs pool node-time samples, including idle nodes; a comparison subset selects jobs using at least four nodes and lasting at least two hours. Job identifiers support separate job-level analyses. Exact distinct-job/sample totals are not supplied.

Memory is total minus available memory from proc; CPU idle averages hardware-thread idle fractions. Haswell memory bandwidth uses LLC counters; KNL memory bandwidth is unavailable. NIC traffic includes filesystem access. Calibration uses known workloads, literature and alternative counters. Subsecond peaks are not captured. MLPerf 0.7 Transformer, BERT, ResNet50 and DLRM run in official containers on DGX1 V100 systems, up to 16 nodes. Profiles cover shortened runs; compute means exclude utilization ≤5%, bandwidth excludes zero and outliers outside 1.5 IQR. Repetitions, elapsed profile lengths and confidence intervals are not reported. These are utilization experiments, without training-convergence or equal-quality speedup evaluation.

## Extracted evidence

**Synthesis use.** Retain as observational capacity-use evidence under whole-node Slurm provisioning and as a qualification of utilization-based sizing. SMT, temporal bursts and legitimate strong-scaling/phase choices affect interpretation. Ideal rack-level disaggregation calculations and shortened ML profiles do not establish safe per-job reductions, unchanged performance or realized script savings. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact locator | Source-supported finding | Conditions and uncertainty | Kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Allocations bundle unused resources | §§3.1, 3.4, pp.5–8; Table 1 | Mean memory occupancy is 14.97% for Haswell and 34.27% for KNL in the node-wide dataset. The authors relate overprovisioning to static nodes and capacity for infrequent demanding phases. | Node-time capacity fractions, not explicit requested-memory errors or percentages of defective jobs. | Measurement; author explanation | Capacity and scaling; Effective submission semantics (valid resolution context) | Support; Qualification: node-time headroom under static-node provisioning, not requested-memory errors |
| CPU idle needs an SMT denominator | §3.6, p.9, Figure 4 | Hardware-thread idle distributions have strong steps around one used thread per physical core: Haswell has two threads/core and KNL four. | Idle hardware threads do not establish proportionate physical-core waste or useful-work loss. Other partial-core jobs also exist. | Measurement; explanation | Effective concurrency; Capacity and scaling | Qualification: logical-thread idle fractions require the SMT denominator |
| Different resources have different temporal behavior | §§3.8–3.12, pp.10–14, Figures 5–10 | Memory occupancy is more stable than memory/NIC bandwidth; the latter exhibit bursts. | Sampling misses faster phases. First reaching 80% of lifetime mean (Figure 9) is not validated prediction of a future peak or safe memory limit. | Measurement | Capacity and scaling | Support; Qualification: temporal resource behavior and sampling constrain peak prediction |
| Underutilization can accompany legitimate scale choices | §§4.2–4.4, pp.16–18, Figures 12–13 | CPU/GPU balance changes between training and inference; strong scaling reduces per-GPU compute/memory use while increasing communication demand. | Different global/sub-batch sizes and filtered short profiles; no converged training-time comparison. | Measurement; explanation | Capacity and scaling | Qualification: workload phase and strong scaling can legitimately lower per-device use |
| Architectural savings are conditional calculations | §5.1, pp.18–20, Figure 14, Table 2 | Ideal fine-grained pooling gives estimated reductions of 39.95% Haswell and 5.36% KNL memory capacity while satisfying the worst-case average rack use in a four-day subset. | Randomized placement and ideal hardware assumptions; expressly neither zero overflow nor unchanged application performance. Not achieved savings from job-script edits. | Trace-derived model | Capacity and scaling | Background; Qualification: ideal trace-derived architecture calculation, not achieved savings |

## Appraisal

| Domain | Judgment and supporting reason | Consequence |
| --- | --- | --- |
| Sampling and relevance | Concrete production Slurm context; one facility and roughly three weeks, with different windows by metric. | Strong local context, no universal prevalence estimate. |
| Measurement and comparison | Explicit metrics, calibration and subsecond limitation. Some labels conflict: Table 1 describes 41%/21% of nodes while §3.3 says jobs; Figure 2 caption calls a node-wide CDF a percentage of jobs; Figure 3 legend reverses the subset's node/hour numbers. | Retain the declared node-time unit; do not use those ambiguous subset percentages. Figure 2 maximum-across-nodes aggregation needs implementation confirmation before reuse. |
| Dependence and uncertainty | Repeated node/job samples are dependent. Placement uses 210 timestamps and 16 random experiments each, reporting maxima, not confidence bounds. | Do not treat millions of samples or model trials as independent workload replications. |
| Transparency and reproducibility | Hardware, versions, counter approach and ML filtering reported; raw trace/code deposit and production application identities absent. | Cannot reconstruct all aggregation or replay observed jobs. |
| Context and transferability | Authors explicitly distinguish utilization from performance (§6.1); bandwidth bottlenecks and full-run learning outcomes were not tested. | Supports conditional diagnostics and study design, not automatic resource reduction. |

## Implication for the Slurm review

- Supported contribution: classify capacity headroom separately from incorrect resource requests; record SMT, node allocation policy, temporal peaks and workload phase before interpreting utilization.
- Not established: script-error prevalence, safe per-job reductions, detector accuracy, disaggregation speedup or measured resource savings.
- Information requirement: **site configuration, workload intent and runtime evidence**, alongside submitted node/type/duration requests. Script text alone cannot decide these cases.
- Qualifications: fewer used resources can be intentional for strong scaling; low means can coexist with essential peaks. Treat the article's ideal architectural model separately from production observations.
- Follow-up discovery: NERSC-10 Workload Analysis (reference 3), and Zivanovic et al., *Main Memory in HPC: Do We Need More or Could We Live with Less?* (reference 85); not read or counted through these citations.
- Final decision: include as supporting empirical evidence. Human checks and aggregation clarification remain pending; no extra paper is counted for companion sources.
