# Quantifying Memory Underutilization in HPC Systems and Using it to Improve Performance via Architecture Support

## Identity and relevance

- Authors, year, venue/publication status: Gagandeep Panwar, Da Zhang, Yihan Pang, Mai Dahshan, Nathan DeBardeleben, Binoy Ravindran, Xun Jian; MICRO-52, October 2019.
- DOI/arXiv and primary source URL: [10.1145/3352460.3358267](https://doi.org/10.1145/3352460.3358267); [Virginia Tech author PDF](https://www.ssrg.ece.vt.edu/papers/micro19.pdf).
- Exact edition, retrieval date, local source path: fifteen-page author-hosted proceedings edition, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/resources/quantifying-memory-2019.pdf`.
- Reader and lane: `/root/review_resource_waste` (AI), resource use and waste.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. The empirical component establishes unused memory during active Slurm allocations and explains why user core demand, peak problem size and isolation policy restrict simple request reduction. The architecture proposal is contextual, not a script-analysis method.
- Related reports/shared dataset or study family: LANL/Virginia Tech memory-utilization study; LDMS is also used in Sandia work, but these are different sites/cohorts. No verified overlap with other lane datasets should be assumed.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all fifteen pages in consecutive chunks 1–3, 4–6, 7–9, 10–12, 13–15; no truncated paper output.
- Main sections, appendices, references, tables and figures covered: empirical utilization, OS/architecture interface, replication design including mapping proof and electrical discussion, simulation methodology/results, sensitivity and emulation, generality, related work, conclusion, acknowledgments and all 80 references. Tables 1–2 and Figures 1–17 covered; no appendix.
- Visual inspection performed and extraction gaps resolved: original pp. 2–4, 6, 8–12, covering all figures/tables. Confirmed active-node hourly maxima, cross-node quantiles, architecture flow, baseline table, performance and energy normalization, and emulation differences. Figure16's Badger bar is higher than the nearby prose's stated job-fraction range, so that range is not reused.
- Supplementary material read; unavailable/unread items and their consequence: LANL data link (LA-UR-19-28211) is supplied but dataset not independently inspected; simulation checkpoints offered on request were not requested. No contact or reproduction run performed.
- Full/partial status and reason: **full**, entire paper and relevant visuals read.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The paper first measures system-level memory use, then proposes hardware that exploits unused capacity without changing user programs. Four months of ten-second LDMS samples cover Grizzly, Badger and Snow at LANL and Cascade at Virginia Tech: 1,490, 660, 368 and 190 nodes, respectively, each with 128 GB RAM and two 18-core E5 processors. All use Slurm. The reported scale is seven million machine-hours and about three billion measurements. Used memory is physical capacity minus MemFree, including OS and file-cache consumption. Hourly observations use the maximum within each hour and exclude hours in which a node ran no job. Exact calendar dates, workload identities and user request fields are not reported.

The proposed free-memory interface exposes a contiguous region to hardware, with hourly compaction and rapid shrinking for software allocations. Memory replication then hides DRAM state-dependent latency. Evaluation uses Gem5/Ramulator, 35 benchmarks across five suites, a tuned baseline and nonblocking-refresh/Duplicon comparisons. A single representative checkpoint is selected from three by median memory bandwidth; after warmup, performance is measured over ten milliseconds. CPU/DRAM energy is modeled. A separate six-core desktop frequency-scaling experiment emulates reduced latency, rather than implementing the complete hardware. No production request-remediation trial is performed.

## Extracted evidence

**Synthesis use.** Retain as production physical-capacity evidence qualified by peak demand, CPU occupancy and isolation policy. Keep the architecture simulation and partial desktop emulation separate from the telemetry and from script remedies. Neither modeled node-level speedups nor pooling possibilities establish safely reclaimable allocations or achieved request-correction savings. This is AI recoding of the existing extraction, not a new full-source reading; human validation is pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Active allocations leave substantial physical memory unused | §2 pp. 2–3, Figures 1–2 | Mean active-node utilization is reported as 18%, 17%, 34% and 26% for the four systems; Grizzly's hourly maximum is at most 32 GB in 79% of active node-hours. | These are node/time statistics including OS/cache, not job fractions, explicit requested-memory error or avoidable resource waste. | Production measurement | Capacity and scaling | Support; Qualification: active-node/time capacity headroom, not requested-memory error or job prevalence |
| Common-case use and worst-case capacity differ | §2 p. 3, Figure 2 | Per-node maxima across the study substantially exceed common-case quantiles. Authors argue that reducing installed capacity can reduce solvable problem size. | No per-job safe request bound is inferred; rare high-demand workloads remain relevant. | Measurement and author explanation | Capacity and scaling | Qualification: rare peak demand can justify installed capacity |
| Colocation has constraints unrelated to memory headroom | §§1–2 pp. 2–3 | Authors explain that parallel jobs may already occupy cores and that shared-resource variation conflicts with isolation policies. | Broad statements about all national-lab policies are not independently validated here; sharing feasibility is workload/site-dependent. | Author explanation | Capacity and scaling | Qualification: core occupancy and isolation constrain sharing despite memory headroom |
| Architecture benefit is a simulated alternative | §§5–6 pp. 8–10, Figures 7–11 | Replication yields 13.7% mean performance gain with equal suite weights, or 12.2% with equal benchmark weights; the paper combines these into its headline 13%. | Depends on full replication of in-use memory and selected simulation points. This is not measured recovery from correcting job requests. | Simulation | Capacity and scaling | Background; Qualification: simulated architecture alternative, not measured request correction |
| Emulation is partial validation | §6.3 pp. 11–12, Figures 16–17 | Compaction throughput is measured separately; desktop frequency scaling tests latency effects on a subset of benchmarks. Mean effects are close but individual mismatches are substantial. | Does not implement replication/controller changes; `pr_kron` reports 17% simulated versus 2% emulated improvement. | Measurement/emulation | Not assigned | Method; Qualification: partial architectural emulation does not validate a complete implementation |
| Cluster-level benefits require further assumptions | §6 p. 10 | Authors acknowledge node speedup need not directly become distributed-job speedup, then discuss fewer-node/throughput possibilities. | No multi-node scaling or Slurm scheduling experiment validates the proposed percentage of nodes saved. | Qualification and extrapolation | Capacity and scaling | Qualification: node-level speedup does not establish distributed-job or scheduler savings |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Four production systems and explicit active-hour filtering; related hardware, four-month window and unidentified jobs limit diversity. | Strong physical-capacity evidence, weak direct evidence about user request errors. |
| Measurement and comparison | Ten-second samples and hourly maxima defined; memory includes all uses. Simulation is short-window, single-node; CPU/DRAM energy modeled. | Preserve measurement levels and avoid pooling telemetry with architectural speedups. |
| Dependence and uncertainty | Billions of samples repeat nodes/jobs; no confidence intervals or cluster sampling model. Benchmarks share suites and optimization choices. | Raw measurement count is not independent sample size; averages depend on weighting. |
| Transparency and reproducibility | Public telemetry reference, simulator configuration and mapping proof; checkpoints not retrieved and code not reproduced. Figure16/text range and LLC-latency description/table warrant reconciliation for replication. | Use verified empirical definitions; avoid disputed numerical details or implying a full hardware validation. |
| Context and transferability | Slurm active allocations directly inform waste terminology, while replication is an architecture change. | Include as supporting constraint/context evidence, not a proposed script checker or resource-request fix. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: distinguish physical-capacity headroom from excessive requests and from safely reclaimable resources; combine CPU demand, memory peaks and isolation policy.
- What this paper does not establish: wrong `--mem` prevalence, unused capacity attributable to scripts, safe node reduction or production benefits from request correction.
- Tentative information requirement: site configuration, workload intent and runtime evidence. Architectural mitigation itself is not applicable to script-only detection.
- Conflicting or qualifying evidence to preserve: peak workloads need capacity; memory headroom may coexist with full CPU occupancy. Modeled architecture improvements cannot be relabeled script savings.
- Relevant follow-up references (discovery candidates, not already-read evidence): Zivanovic et al., “Main Memory in HPC: Do We Need More or Could We Live with Less?” (DOI 10.1145/3023362); LANL raw memory dataset. No generic cloud-colocation papers added solely from citations.
- Final inclusion decision and remaining checks: include only as supporting HPC measurement/constraint evidence; human validation pending; retain scope boundary from the architecture contribution.
