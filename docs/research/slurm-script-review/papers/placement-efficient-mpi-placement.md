# Towards an Efficient Process Placement Policy for MPI Applications in Multicore Environments

## Identity and relevance

- Authors, year, venue/publication status: Guillaume Mercier and Jérôme Clet-Ortega; EuroPVM/MPI 2009, pp. 104-115.
- DOI/arXiv and primary source URL: DOI [10.1007/978-3-642-03770-2_17](https://doi.org/10.1007/978-3-642-03770-2_17); [HAL inria-00392581v2](https://inria.hal.science/inria-00392581v2).
- Exact edition, retrieval date, local source path: HAL v2 submitted 2009-11-26, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/efficient-mpi-2009.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; explicitly generates application-specific numactl launch commands and compares process binding with grouping (questions 1, 3, 4).
- Related reports/shared dataset or study family: predecessor to hwloc's placement illustration and later TreeMatch work. Some placement timings recur in hwloc, although its comparison baselines differ; do not treat those as independent replication.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **13 PDF pages** (HAL cover plus 12-page manuscript), complete untruncated **1-4, 5-8, 9-13**.
- Main sections, appendices, references, tables and figures covered: sections 1-5, acknowledgments, all 15 references, Figures 1-7, Tables 1-3; no appendix.
- Visual inspection performed and extraction gaps resolved: PDF pp. 4-10, all figures/tables including hardware matrices, core mapping and five-policy plot legends.
- Supplementary material read; unavailable/unread items and their consequence: no supplement supplied; modified MPI implementation, launch scripts and raw measurements not obtained.
- Full/partial status and reason: **full_read**, complete supplied cover/manuscript.
- Human validation: pending; AI-produced record; parent checking pending.

Section 2.1 (PDF p. 3) restricts the method to static, nonthreaded MPI on dedicated cores. Section 2.4 (p. 6) connects graph mappings to numactl commands. Section 3.3 (pp. 9-10) introduces controls separating node grouping from pinning. Sections 4-5 (pp. 10-12) acknowledge inaccessible prior runs, unknown optimality, limited NUMA effects and absent temporal phases.

## Research question, design, and context

The method combines a hardware graph from PM2 topology discovery with communication-volume graphs from a modified MPI implementation, including collective user data. Scotch computes a mapping, then generated commands bind each rank to a dedicated core. Hardware weights encode relative sharing/NUMA proximity, rather than measured bandwidth; network/I/O details are not discovered. Dynamic MPI processes, OpenMP and oversubscription are excluded.

The case study uses the Borderline Grid'5000 cluster: ten available nodes, eight cores/node, four dual-core Opteron dies, 32 GB/node, private 1-MB L2 caches and Myrinet10G; Linux2.6.22.1. Reported experiments use 64 ranks on eight nodes. NAS BT, CG, LU, MG and SP classes C/D were selected after a preliminary trace because they have substantial, irregular communication. Two implementations are compared: MPICH2-Nemesis with MX support from version1.1 and Myricom MPICH2-MX. Baselines include unbound round-robin, bound round-robin, regrouped/unbound, full placement and regrouped placement deliberately reversing favorable die locality. Timings and intranode-byte ratios are reported; repetitions, uncertainty, run ordering, complete compiler settings, mapping cost and profiling cost are not.

## Extracted evidence

**Synthesis use.** The method and selected NAS comparisons separate process grouping, pinning and die locality while requiring a representative communication profile. Combined grouping/pinning gains, weak additional NUMA effects and static dedicated-MPI restrictions qualify the placement contribution; reused hwloc demonstrations are not independent replication or a script-defect rate.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Mapping becomes a launch configuration | §2.4, PDF p. 6; Table 1 | Scotch rank/core mapping is translated into a tailored command line using numactl for each process. | Requires prior application run and stable number of entities; no script-only inference demonstrated. | Implemented method | Placement and visibility | Method: prior-profile mapping is translated into executable per-process bindings |
| Combined placement improves selected benchmarks | §3.2, pp. 7-8; Table 2 | Nemesis CG-C runtime changes from 23.9 to 15.6 s; CG-D from 1,177.5 to 848.4 s. | Combined grouping/pinning relative to OS-selected intranode placement, not isolated NUMA gain. | Measurement | Placement and visibility | Support; Qualification: grouping and pinning change together |
| More local traffic is not sufficient | §3.3, pp. 9-10; Table 3/Fig. 7 | CG intranode traffic rises from 0% to 78%; regrouping without pinning can nevertheless remain near the original runtime, whereas pinning improves it. | Volume ratio is not cache reuse or execution time; no hardware-counter causal measurement supplied. | Measurement / explanation | Placement and visibility | Support; Qualification: more intranode traffic alone need not lower runtime |
| Pinning and die locality are distinct | §3.3, Fig. 7 | Bound round-robin and pinned reversed-die policies often approach full placement; reversing die locality has limited additional cost here. | Private L2 and weak observed NUMA effects limit discrimination among sophisticated mappings. | Measurement | Placement and visibility | Qualification: simple pinning approaches the full mapping on this topology |
| Generality has explicit constraints | §§2.1, 4-5, pp. 3, 11-12 | Requires dedicated static nonthreaded MPI; obtaining a representative prior run may be impossible. Temporal phase remapping and hybrid support are future work. | The method's stated applicability is narrower than broad claims about arbitrary MPI applications. | Limitation | Placement and visibility | Qualification; Method: static dedicated MPI and representative prior profiles required |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Selection intentionally favors irregular, communication-heavy NAS cases. | Useful placement mechanisms; no representative average benefit. |
| Measurement and comparison | Five policies help distinguish grouping from binding; two MPI implementations. | Better controls than a single before/after result, but cache explanation remains inferential. |
| Dependence and uncertainty | Same workloads/configurations across plots and tables; no repetitions/intervals reported. | Do not treat repeated presentation or different kernels as independent application populations. |
| Transparency and reproducibility | Core mapping, topology matrix, commands and environment explained; no full artifact/raw data. | Conceptual reproduction supported, exact numerical repeatability unresolved. |
| Context and transferability | Small dedicated cluster with private L2 and relatively weak NUMA effects. | Cannot extrapolate the modest reverse-die penalty to modern shared-cache or GPU systems. |

The authors explicitly cannot assess distance from the optimum and describe the sophisticated policy's gains as limited. Scotch's ability to represent very large graphs is presented as scalability support, but this experiment does not measure mapping overhead at those scales. Aggregate improvements of roughly 25%/34% lack an averaging definition; use workload-specific timing pairs instead.

## Implication for the Slurm review

- Supported contribution: separate process-to-node distribution from core pinning; both topology and communication patterns can be required for sensible launch recommendations.
- What this paper does not establish: missing binding is always defective, NUMA-local mapping always dominates simpler pinning, Slurm-specific behavior or end-to-end tuning cost.
- Tentative information requirement: resolved process/core mapping, hardware topology, MPI implementation and representative communication/runtime evidence.
- Conflicting or qualifying evidence to preserve: grouping alone can disappoint; simple binding approaches the full mapper; NUMA effects are limited on the tested machine.
- Relevant follow-up references: [12] MPI process topology implementation and [15] hybrid MPI/OpenMP study, the latter a related family to the queued CUG paper.
- Final inclusion decision and remaining checks: include supporting HPC evidence, with shared-study dependency and human validation pending.
