# A survey of application memory usage on a national supercomputer: an analysis of memory requirements on ARCHER

## Identity and relevance

- Authors/year/venue: **Andy Turner** and Simon McIntosh-Smith; PMBS 2017 workshop manuscript, subsequently associated with the 2018 Springer chapter. The downloaded author manuscript names Andy, not Adrian.
- DOI/primary source: [10.1007/978-3-319-72971-8_13](https://doi.org/10.1007/978-3-319-72971-8_13); [workshop-hosted manuscript](https://www.dcs.warwick.ac.uk/pmbs/pmbs17/PMBS/papers/paper7.pdf).
- Edition/retrieval/path: ten-page workshop manuscript, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/archer-memory-pmbs2017.pdf`. Locators are PDF/printed pages 1-10; publisher edition not compared.
- Reader/lane: `/root/review_resource_waste` (AI); Resource use and waste.
- Relevance: **Supporting HPC evidence.** Measured per-job memory requirements inform allocation sizing and warn against inferring node demand from a single process peak. Architectural capacity planning is not itself evidence of a bad user request.
- Family: ARCHER RUR/SAFE survey and its expanded ARCHER white paper are the same underlying study, not independent corpus counts. Zivanovic et al.'s benchmark study is a comparison source with different sampling.

## Full-reading receipt

- **10 pages completely read**, sequential chunks **1-4, 5-8, 9-10**, all sections 1-4 and six references; no appendix.
- Tables 1-5 and Figures 1-5 visually checked on pages 4-9. Heat-map memory intervals, node bins and exceptional classes were recovered from figures.
- Unread material: the paper explicitly points to an expanded report with omitted application plots and underlying numerical data, *Memory usage on the UK national supercomputer, ARCHER: analysis of all jobs and leading applications*, via `http://www.archer.ac.uk/documentation/white-papers/` (reference 5). It has not been acquired/read here. This limits completeness of the broader study, but all material in the ten-page paper was read.
- Status: **full read of this paper edition; companion report unresolved**. Human validation **pending; AI-produced record**. Parent claim review pending.
- Specific observations: pp. 2-3 join RUR with SAFE, identify applications by executable regular expressions, and state the symmetric-process assumption; pp. 4-6 compare production CP2K behavior with a benchmark case; pp. 7-8 find asynchronous I/O ranks responsible for a misleading climate-model signature; pp. 9-10 explicitly plan a method refinement and further user investigation.

## Research question, design, and context

The authors ask whether contemporary HPC applications fit smaller, faster memory technologies. They survey all ARCHER jobs from 1 July 2016 through 30 June 2017, then group the ten most-used applications into electronic structure, atomistic N-body, climate and CFD classes. Those applications account for more than half of usage. The full job count and repetitions per application are not reported. Executable-name matching identifies around 75% of total usage; unidentified jobs still enter the overall analysis.

ARCHER is a 4,920-node Cray XC30 with two 12-core Ivy Bridge E5-2697 v2 CPUs per node. Most nodes have 64 GiB; 376 have 128 GiB. RUR yields maximum memory over processes in a job; SAFE adds process-per-node and application metadata. The study estimates maximum per-node memory by multiplying the maximum process value by processes per node. This is an approximation, explicitly likely to overestimate asymmetric applications. No requested-memory field, request-reduction intervention, scheduler/version comparison or performance rerun is evaluated.

Results are reported as percentages of “usage,” with node-hours explicitly discussed for one exceptional class (p. 7), rather than a count-based mistake prevalence. The paper does not supply a formal weighting equation; preserve its terminology. Baseline comparison is to selected PRACE benchmarks in previous literature. There are no confidence intervals, replicated measurements or learned models. The expanded report is said to include numerical data but remains unread.

## Extracted evidence

**Synthesis use.** Retain as supporting memory-use evidence and a concrete warning about extrapolating per-process maxima to node demand. Usage weighting, asymmetric I/O ranks and production-input differences prevent a universal sizing rule. The unusual-memory cause and companion report remain unresolved; proposed high-bandwidth-memory benefits were not measured. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Locator | Source-supported finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Many observed jobs do not need installed memory capacity | 3.1, p. 4, Table 1 | The first two memory bins account for 61.0% and 18.6% of all reported usage, both below 24 GiB/node. | Usage denominator, not job-error count; node estimates rely on process symmetry. Installed memory is 64/128 GiB; explicit requested memory is not measured. | Measurement | Capacity and scaling | Support; Qualification: reported usage share and estimated installed-capacity headroom, not request-error prevalence |
| Job size alone is an unreliable memory rule | 3.1-3.5, pp. 4-9, Tables 1-5 | Overall memory use tends to rise with node count, but application classes and within-class modes differ. | Selection/physical problem size and process roles are not experimentally controlled. | Observation | Capacity and scaling | Qualification: application/input differences prevent sizing from node count alone |
| Per-process maxima can overstate per-node demand | 2, p. 3; 3.4, p. 7; 4, p. 9 | Some large Met Office UM jobs have a small number of high-memory asynchronous I/O servers; multiplying that process peak across every rank inflates the node estimate. | Not all climate jobs or memory records share this architecture. Authors propose improving aggregation. | Investigated mechanism / stated limitation | Capacity and scaling | Method; Qualification: investigated asymmetric-rank aggregation can overstate node demand |
| Benchmark demand can differ from production workload demand | 3.2, p. 5 | Authors contrast a small CP2K benchmark around 6 GiB/core with small ARCHER CP2K jobs generally below 0.5 GiB/core. | Different input/problem sizes; no paired comparison establishes an application-wide bound. | Cross-study comparison / author explanation | Capacity and scaling | Qualification: unmatched benchmark and production inputs give different demand |
| Unusual memory classes deserve investigation | 3.3, pp. 6-7, Fig. 3 | A larger-memory N-body class appears in production; authors plan to ask users about its cause. | Cause is unresolved, not evidence of misuse. The class is reported as only 0.5% of total ARCHER node-hours. | Observation / future work | Capacity and scaling | Unresolved: observed unusual-memory class has no established cause and is not evidence of misuse |
| Smaller high-bandwidth memory is a proposal, not measured improvement | 4, pp. 9-10 | Authors discuss replacing or complementing main memory with limited-capacity HBM-like technologies. | Performance benefits are projected; this paper does not benchmark a reduced-memory replacement. | Design implication | Capacity and scaling | Advice; Qualification: architectural capacity proposal without a measured performance comparison |

## Appraisal

| Domain | Judgment and reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Year-long production survey is stronger than a few selected benchmark inputs; one national service and workload mix. | Useful contextual allocation evidence, limited transfer of thresholds. |
| Measurement/comparison | Maximum-process extrapolation is transparent and its concrete failure mode is demonstrated. | Cannot equate estimates to measured node peaks; preserve asymmetry. |
| Dependence/uncertainty | Repeated jobs/application concentration and unknown counts; no uncertainty analysis. | No independent-job inference or universal sizing rule. |
| Transparency/reproducibility | Hardware, dates and bins supplied; formal usage weighting and full data are absent from this edition, and expanded report unread. | Broader study completeness and exact reanalysis remain pending. |
| Context/transferability | Application/input/process roles dominate memory demand; lower capacity is not automatically better performance. | Require workload and runtime context before changing Slurm requests. |

## Implication for the Slurm review

- Contribution: the catalog should separate **allocation/use headroom** from **incorrect peak aggregation** and preserve legitimate high-memory ranks.
- Does not establish: over-request prevalence, safe `--mem` values, savings from reduced nodes, or that any recorded application was misconfigured.
- Information requirement: **per-process/per-node runtime peaks + process topology + workload role + site memory capacities**.
- Qualifications: asymmetric I/O ranks; selected benchmarks disagree with production input sizes; unidentified application usage; companion data unread.
- Follow-up references, not read here: Zivanovic et al. (2017), *Main Memory in HPC: Do We Need More or Could We Live with Less?*; Booth (CUG 2014), SAFE analysis; expanded ARCHER white paper (same study).
- Decision: **include as supporting evidence, one full-read paper**. Human validation, parent claim check and companion-report retrieval remain pending.
