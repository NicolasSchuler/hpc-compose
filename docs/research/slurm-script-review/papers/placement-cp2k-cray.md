# CP2K Performance from Cray XT3 to XC30

## Identity and relevance

- Authors, year, venue/publication status: Iain Bethune, Fiona Reid, Alfio Lazzaro; Cray User Group 2014 proceedings paper.
- DOI/arXiv and primary source URL: no DOI verified; [CUG proceedings PDF](https://cug.org/proceedings/cug2014_proceedings/includes/files/pap127.pdf).
- Exact edition, retrieval date, local source path: 11-page CUG manuscript, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/cp2k-cray-2014.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; explicitly aims to guide users' MPI-process/OpenMP-thread choices and measures configurations by workload and machine (questions 1, 3, 4).
- Related reports/shared dataset or study family: historical CP2K/HECToR reports and DBCSR accelerator studies supply earlier developments/data. Do not count their repeated measurements as independent corroboration. Different workloads, systems and dates from the 2021 CP2K affinity pilot.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **11 PDF pages**, complete untruncated chunks **1-4, 5-8, 9-11**.
- Main sections, appendices, references, tables and figures covered: sections I-VII, acknowledgments, all 20 references, Figures 1-12 and Tables I-IV; no appendices.
- Visual inspection performed and extraction gaps resolved: pp. 4-10 inspected, restoring plot legends, thread-count annotations, CPU/GPU denominators and blank memory-infeasible cases.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement supplied. Input locations in the CP2K tree are given; historical source revisions, full rank/thread timing grids and raw runs were not obtained.
- Full/partial status and reason: **full_read**, complete supplied manuscript.
- Human validation: pending; AI-produced record; parent checking pending.

Section IV (p. 4) explicitly acknowledges inseparable code/hardware changes because old systems are decommissioned. Section V (p. 5) defines an MPI/thread sweep restricted to one NUMA region and reports only the best configuration at each node count. Section V-C (pp. 6-7) links thread counts to integral storage and memory feasibility. Section VI (pp. 8-9) compares N CPU+GPU nodes against 2N CPU-only nodes, rather than a same-node-count speedup.

## Research question, design, and context

The paper combines nine years of historical water benchmarks across seven Cray architecture generations with a contemporary five-workload XE6/XC30 comparison and three DBCSR GPU workloads. Earlier results are snapshots of evolving hardware and CP2K code, not a controlled hardware-only experiment. Relevant systems include HECToR Phase 3 (32 Interlagos cores, 32 GB/node), ARCHER (24 Ivy Bridge cores, 64 GB/node), and GPU-equipped Tödi/Piz Daint with K20X devices.

Section V tests all rank/thread combinations for each fixed core count **subject to keeping a process's threads inside one NUMA region**. Full nodes are always used because node-based charging motivates that constraint. It publishes the fastest combination, with thread annotations, for H2O-64, Fayalite-FIST, LiH-HFX, H2O-DFT-LS and H2O-64-RI-MP2. Timed work differs: short molecular-dynamics runs versus single-point energies. Repetition counts, uncertainty, randomization, complete software versions and exact binding commands are not reported. NUMA-spanning configurations were excluded, so their asserted poor performance is not a published controlled comparison.

GPU trials use two threads/rank and four or eight ranks/node for CPU-only runs; eight threads/rank and one or two ranks/node for CPU+GPU runs. These were chosen for best performance. AMORPH, H2O-DFT-LS and TiO2 differ in matrix block sizes and communication pressure. Total runtime and DBCSR FLOPs are distinct metrics; GPU FLOP share is not occupancy or end-to-end speedup.

## Extracted evidence

**Synthesis use.** The CP2K comparisons support workload-, scale- and memory-dependent rank/thread choices and distinguish accelerator memory infeasibility from slow execution. Best-of-sweep selection, changing historical code/hardware and unequal CPU/GPU node configurations prevent isolated affinity or same-resource accelerator effect claims; small or reversed benefits remain explicit.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| MPI/thread balance changes with node architecture | IV, p. 5; Fig. 3 | For H2O-64 on four-core XT4 nodes, pure MPI wins through 256 cores; four threads/rank extends useful scaling to 512. On 24-core XT6 nodes, pure MPI scales poorly and hybrid execution mitigates communication pressure. | Historical snapshots; authors attribute behavior to message injection pressure. | Measurement / author explanation | Capacity and scaling | Support; Qualification: historical code/hardware snapshots and communication explanation |
| The same application's best mixture changes with scale | V-A, pp. 5-6; Fig. 4 | H2O-64 prefers pure MPI at smaller node counts, with threads becoming useful above eight HECToR or 32 ARCHER nodes in the reported comparison. | Fastest tested configuration only, restricted NUMA-local sweep; no distribution or full sweep results. | Measurement | Capacity and scaling | Support; Qualification: fastest configurations from a NUMA-restricted sweep |
| Choosing fewer ranks can resolve memory pressure | V-C, pp. 6-7; Fig. 6 | LiH-HFX performs best with at least two threads/rank; fewer ranks leave more memory per rank for stored integrals. HECToR lacks 64/128-node results due to insufficient memory. | Algorithm stores integral data; ARCHER also has twice the memory/node. Do not isolate all difference as threading. | Measurement / mechanism | Capacity and scaling | Support; Qualification: rank replication and differing node memory both matter |
| Configuration sensitivity need not be large | V-B, p. 6; Fig. 5 | Fayalite's best/worst rank/thread runtime difference on ARCHER is typically 1-4%, reaching a reported 15% disadvantage for pure MPI at 64 nodes. | One relatively small classical workload; statistical significance unreported. | Measurement | Capacity and scaling | Qualification: rank/thread sensitivity can be small |
| GPU gains depend on workload granularity and baseline | VI, pp. 8-9; Fig. 11 | TiO2 achieves 1.65× at 256 Piz Daint CPU+GPU nodes against 512 CPU-only nodes; AMORPH and H2O-DFT-LS ratios approach 1.03 at 512 GPU nodes. | Same total CPU/GPU socket count, different node count, rank/thread settings and implementation. Not a same-node GPU speedup. | Measurement | Capacity and scaling | Support; Qualification: unequal node counts, rank/thread settings and implementations |
| Accelerators introduce capacity failures | VI, p. 9; Figs. 9-12 | H2O-DFT-LS and TiO2 cannot run on 64 GPU nodes because of 6-GB/device memory limits. | Hardware/workload-specific infeasibility; CPU memory and GPU memory are distinct. | Observation | Capacity and scaling | Support: accelerator memory limits make selected configurations infeasible |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Multiple explicit launch mixtures and calculation types; one application family. | Supports conditional configuration advice, not population prevalence. |
| Measurement and comparison | Best-of-configuration results and hardware/code evolution confound broad comparisons. | Do not attribute cross-generation gains solely to a launch setting. |
| Dependence and uncertainty | Repetition counts/intervals absent; historical data can recur in predecessor reports. | Descriptive results; retain shared-study links. |
| Transparency and reproducibility | Hardware, scientific inputs and tested-mixture constraints supplied; no raw complete sweep or source revision list. | Input-level reproduction feasible, historical exact reproduction unresolved. |
| Context and transferability | Memory replication, network injection, GPU blocks and charging assumptions determine useful mixtures. | A fixed ranks/threads prescription cannot cover all CP2K jobs. |

Reporting qualification: Figure 4 calls its values an ARCHER/HECToR runtime ratio, but values above one are described as ARCHER being faster; the intended speedup denominator is reversed relative to that label. This record uses configuration findings and explicit CPU/GPU ratio definitions rather than propagating the ambiguous label.

## Implication for the Slurm review

- Supported contribution: rank/thread tuning depends on scale, memory replication, NUMA boundaries and GPU work granularity; resource insufficiency can be application-structure dependent.
- What this paper does not establish: all NUMA-spanning jobs are slow, a universal hybrid advantage, Slurm defaults, or bad-script prevalence/detection.
- Tentative information requirement: resolved rank/thread layout, node memory and topology, scientific method/problem size, charging policy and measured scaling.
- Conflicting or qualifying evidence to preserve: pure MPI wins at small scale, some mixture effects are small, GPU benefits shrink with scale, and unavailable-memory cases are not slow timings.
- Relevant follow-up references: [8]/[11]/[13] CP2K HECToR reports and [15] GPU DBCSR study; discovery only, likely shared evidence requires deduplication.
- Final inclusion decision and remaining checks: include as supporting HPC evidence; parent/human validation pending.
