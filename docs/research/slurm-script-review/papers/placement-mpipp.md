# MPIPP: An Automatic Profile-guided Parallel Process Placement Toolset for SMP Clusters and Multiclusters

## Identity and relevance

- Authors, year, venue/publication status: Hu Chen, Wenguang Chen, Jian Huang, Bob Robert H. Kuhn (name as printed); ICS 2006, pp. 353-360.
- DOI/arXiv and primary source URL: DOI [10.1145/1183401.1183451](https://doi.org/10.1145/1183401.1183451); [author-hosted PDF](https://pacman.cs.tsinghua.edu.cn/~cwg/papers_cwg/mpipp.pdf).
- Exact edition, retrieval date, local source path: eight-page proceedings paper, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/mpipp-2006.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; generated process-to-processor mappings change subsequent MPI launches, illustrating workload/topology information needed for placement advice (questions 1, 3, 4).
- Related reports/shared dataset or study family: predecessor used by later TreeMatch and collective-I/O comparisons. Later evaluations of MPIPP are not extra independent evidence for this original experiment.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **8 PDF pages**, complete untruncated **1-3, 4-6, 7-8** (printed 353-360).
- Main sections, appendices, references, tables and figures covered: sections 1-7, all 28 references, Appendix A's full mapping pseudocode, Figures 1-6 and Tables 1-4.
- Visual inspection performed and extraction gaps resolved: PDF pp. 1, 3-4, 6-8; title-page author line, graph equations/workflow, tables, performance plots and appendix. Page 4's two-column extraction interleaved figure text; the original page resolved it.
- Supplementary material read; unavailable/unread items and their consequence: no supplement supplied; implementation, traces and application input decks not obtained. No claim of reproducing the tool.
- Full/partial status and reason: **full_read**, complete supplied paper and appendix.
- Human validation: pending; AI-produced record; parent checking pending.

Section 4.1 (p. 356) chooses message count versus volume using a measured threshold; 4.2 excludes the slowest 10% of topology probe values. Section 5.1 (p. 358) acknowledges a CHARMM slowdown. Section 5.2 (p. 359) measures mapping only through 64 processes; its 1,000-process cost is extrapolation. Appendix A makes the repeated greedy exchange and rollback procedure explicit.

## Research question, design, and context

The tool seeks mappings that reduce point-to-point communication cost without manually supplied application/topology knowledge. Intel Trace Collector supplies application communication graphs; concurrent MPI ping-pong probes estimate the system graph. A heuristic minimizes weighted communication cost, with random starting mappings and optional multiple starts. It assumes one process per modeled processor and ignores load imbalance. The output directs a subsequent Intel MPI execution; this is runtime mapping optimization, not scheduler queue allocation or a script validator.

Five NAS kernels (LU, BT, SP, MG, CG), ZEUSMP, COMBUSTION and WRF are evaluated on eight dual-processor Itanium2 nodes or eight dual-Xeon nodes. Xeon hyperthreading allows four processes/node; Itanium tests use two. RHEL3, Intel MPI 1.0, icc8.1 and ITC5.0 are specified. Two-tier networks use gigabit Ethernet; a three-tier arrangement joins two node groups through gigabit Ethernet on Itanium or a 100-Mbps link on Xeon. Baselines are round-robin default placement and METIS graph partitioning; Xeon tables omit METIS. Runtime or MFLOP/s is reported depending on application. Whole-run repetitions, uncertainty, random-seed counts, complete inputs and trace/probe costs are not reported. Mapping computation is separately timed on a Pentium4 desktop, not included in application speedup.

## Extracted evidence

**Synthesis use.** Profile-guided mappings provide established placement-method evidence and conditional runtime contrasts on small hierarchical networks. Negligible gains, competitor wins and a reported slowdown are retained, while mapping-only timings and extrapolated scaling exclude profiling cost and cannot establish total-cost benefit or a universal default-placement fault.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Placement requires application and network information | §§3-4, pp. 355-357; Fig. 2 | Profile-derived messages and measured topology jointly determine a mapping used for the next run. | Assumes profiled behavior remains relevant; only point-to-point traffic modeled. | Implemented method | Placement and visibility | Method; Qualification: topology and reusable point-to-point profiles jointly determine mapping |
| Gains depend on interconnect hierarchy | Table 2, p. 358 | Three-tier Itanium COMBUSTION changes from 1,498 s default to 277 s mapped, reported 5.41×. | Deliberately structured small multicluster, not modern system-wide average. | Measurement | Placement and visibility | Support; Qualification: deliberately structured small interconnect hierarchy |
| Some applications gain essentially nothing | Table 1, p. 358 | Two-tier Itanium WRF changes from 583.71 to 582.99 s; reported speedup rounds to 1.00. | No uncertainty to separate the small difference from noise. | Measurement | Placement and visibility | Qualification: negligible selected gain without uncertainty |
| Mapping is not always better than partitioning | Tables 1-2, p. 358 | LU two-tier: METIS 189.59 versus mapper 180.83 MFLOP/s; CG three-tier: 16.93 versus 16.11. | Both can still improve over round-robin; contradicts an unqualified dominance reading. | Measurement | Placement and visibility | Qualification: competing partitioning policies win in retained cases |
| A workload can regress | §5.1, p. 358 | Authors observed slight slowdown in a point-to-point CHARMM version and introduced an improvement threshold. | No magnitude, threshold or full result table is supplied; heavy asymmetric communication is the stated favorable condition. | Reported negative observation | Placement and visibility | Qualification: reported slowdown lacks magnitude and full case results |
| Optimization itself has scaling cost | §5.2; Table 4, p. 359 | Mapping 64-process profiles costs 0.326-0.380 s; approximately 1,000 s for 1,000 processes is an estimate from cubic complexity. | Does not include profiling/topology probes or demonstrate large-scale overhead. | Measurement / extrapolation | Placement and visibility; Preparation and runtime environment (preparation location and repetition) | Method; Qualification: measured mapping cost excludes profiling; large-scale cost extrapolated |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Several explicit mappings and point-to-point workloads; eight-node experimental systems. | Mechanism evidence, not prevalence or universal modern benefit. |
| Measurement and comparison | Artificial network bottlenecks and SMT configuration are described; optimization overhead excluded. | Keep application gains separate from end-to-end tuning cost. |
| Dependence and uncertainty | Randomized heuristic but seed/repetition counts absent; figures repeat table results. | Do not pool graphics as independent observations. |
| Transparency and reproducibility | Hardware/software and algorithm provided; traces, inputs and full launch interface missing. | Algorithm-level description exceeds reproducibility of numerical results. |
| Context and transferability | Collectives, memory pressure and load balance omitted explicitly. | Communication-aware mapping can fail when other costs dominate. |

Table 2's ZEUSMP speedup is printed as 3.27, but its times 5,308/1,573 imply approximately 3.37. This record retains raw timing scope and does not use that inconsistent ratio. The prose's broad superiority claim is qualified by the METIS counterexamples above. Excluding the slowest 10% of probe values is a stated modeling choice; its sensitivity is not evaluated.

## Implication for the Slurm review

- Supported contribution: mapping order can matter; missing topology or communication intent limits static performance advice; prior profiling and placement automation are established approaches.
- What this paper does not establish: a Slurm defect, a universal round-robin failure, automatic detection without execution, or a total-cost gain after profiling.
- Tentative information requirement: resolved mapping, site interconnect, application communication profile and representative runtime measurements.
- Conflicting or qualifying evidence to preserve: negligible WRF gain, CHARMM slowdown and METIS wins despite average improvements.
- Relevant follow-up references: [22] MPICH-VMI and [25] MPI/SX topology mapping; discovery only.
- Final inclusion decision and remaining checks: include supporting configuration evidence; artifact verification and human validation pending.
