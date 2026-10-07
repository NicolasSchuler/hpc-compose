# Near-Optimal Placement of MPI Processes on Hierarchical NUMA Architectures

## Identity and relevance

- Authors, year, venue/publication status: Emmanuel Jeannot and Guillaume Mercier; Euro-Par 2010 paper, author manuscript.
- DOI/arXiv and primary source URL: DOI [10.1007/978-3-642-15291-7_20](https://doi.org/10.1007/978-3-642-15291-7_20); [author PDF](https://www.labri.fr/perso/ejeannot/publications/europar10.pdf).
- Exact edition, retrieval date, local source path: 12-page author manuscript retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/near-optimal-2010.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; compares enforceable rank/core placement policies using MPICH2 Hydra/hwloc, including negative configurations (questions 1, 3, 4).
- Related reports/shared dataset or study family: TreeMatch follows Mercier/Clet-Ortega 2009 and hwloc, and precedes Jeannot/Mercier/Tessier's later placement paper. Distinct algorithm/experiments, but overlapping authors, NAS inputs and mechanisms are not independent replication.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **12 PDF pages**, complete untruncated **1-4, 5-8, 9-12**.
- Main sections, appendices, references, tables and figures covered: sections 1-6, all 11 references, Figures 1-5 and complete algorithm/function pseudocode. No appendices or separately numbered tables.
- Visual inspection performed and extraction gaps resolved: pp. 4-7, 9-11. Figures 3-5 produce heavily interleaved extracted labels; original plots were read to recover row/column ratio directions, ranges, medians and experiment types.
- Supplementary material read; unavailable/unread items and their consequence: no supplement supplied; implementation, trace matrices, raw timings and synthetic generator not obtained.
- Full/partial status and reason: **full_read**, complete supplied manuscript.
- Human validation: pending; AI-produced record; parent checking pending.

Section 3.2 (p. 3) requires a prior profile and often reprofiling when inputs or rank counts change. Section 4 (pp. 4-7) limits optimality to suitable hierarchical patterns on balanced symmetric topology trees. Section 5.3 (pp. 9-10) reports at least four runs and weak whole-application effects; section 5.4 deliberately removes computation to expose communication effects.

## Research question, design, and context

TreeMatch groups communicating processes bottom-up in a tree representing hardware sharing. Hwloc supplies topology; modified MPICH2 captures total interprocess data, including collectives. Artificial zero-communication groups allow unused leaves rather than forcing packed allocation. The tree must be balanced/symmetric; application communication is aggregated across execution and omits phase changes. The method optimizes the mapping given available computing elements, not batch scheduling.

Evaluation has three distinct components: simulated mapping comparisons using NAS profiles and 14 synthetic hierarchical communication matrices with six topology structures; actual NAS execution; and an MPI_Alltoallv-based replay of communication without computation. NAS uses eight kernels, process counts16/32/36/64 and several A-D classes. Real execution uses a 96-core Dunnington machine with four NUMA nodes, four six-core sockets/node, paired L2 and socket-shared L3, with MPICH2/Hydra affinity. All real-machine communication is shared memory. Baselines are packed, round-robin and a reimplementation of MPIPP with one or five random initializations. Whole-NAS ratios average at least four runs; uncertainty intervals, run order, exact versions and full input lists are absent. Plotted ratios above one favor the row algorithm over the column algorithm; they are not runtime-reduction percentages.

## Extracted evidence

**Synthesis use.** The TreeMatch extracts contribute topology/profile-based placement methods and measured negative cases, including near ties and mappings that lose. Simulation, communication replay and whole-program outcomes remain distinct; favorable hierarchical assumptions and shared study ancestry prevent universal optimality or independent broad-benefit claims.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Physical core numbering is not topology | §§1, 4-5, pp. 1, 4, 7-9; Fig. 1 | Packing/topology-aware mapping can differ from numerical rank-to-core assignment because OS/BIOS numbering is nonsequential by locality. | A particular machine's numbering cannot be assumed elsewhere. | Method / example | Placement and visibility | Method; Background: numerical identifiers do not encode hardware locality |
| Prior profiles are configuration-dependent | §3.2, p. 3 | A different input or process count often requires another profiling run before mapping. | Compiler/static information alone is not demonstrated sufficient. | Author-stated requirement | Placement and visibility | Method; Qualification: mapping requires input- and rank-specific prior profiles |
| Simulation gain need not equal application gain | §5.2/5.3; Figs. 3a/4a, pp. 9-10 | Against round-robin, simulated NAS median ratio is 1.113; actual whole-NAS median is 1.002 and mean 1.006. | Different modeled/runtime quantities; not a predictor-validation error estimate. | Simulation / measurement | Placement and visibility | Qualification; Method: modeled mapping gains do not establish application gains |
| Sophisticated mapping can lose | §5.3; Fig. 4a, p. 10 | Whole-NAS TreeMatch/round-robin comparison ranges from 0.778 to 1.276 in the paper's favorable-above-one ratio convention. | Authors associate small 16-process cases with round-robin advantage; lower ratio means TreeMatch is slower. | Measurement | Placement and visibility | Qualification: measured mapping losses and near ties retained |
| Removing computation amplifies visible effects | §5.4; Fig. 5, p. 11 | Communication replay gives larger gains than whole programs; at 64 ranks, TreeMatch versus round-robin median ratio is 1.078. | Alltoallv replay changes temporal structure and omits computation; not an application speedup. | Measurement / modeling | Placement and visibility | Method; Qualification: communication-only replay is not whole-application speedup |
| Optimality is conditional | §4, p. 7; §6, p. 12 | Hierarchical communication that fits the topology can yield an optimal mapping; synthetic cases are constructed with such hierarchy. | No general optimality guarantee for arbitrary traffic or end-to-end runtime. | Algorithm argument | Placement and visibility | Method; Qualification: optimality depends on suitable hierarchy and objective |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Explicit affinity policies, one real NUMA machine, NAS plus favorable hierarchical synthetics. | Useful mechanism/negative cases; limited application/topology coverage. |
| Measurement and comparison | Simulation, whole applications and replay are kept distinct; at least four whole-NAS runs. | Whole-program benefit is much weaker than modeled communication quality. |
| Dependence and uncertainty | Many sizes/classes from eight kernels; no uncertainty intervals; MPIPP seed budget differs. | Cases are related and optimization-time comparison depends on search budget. |
| Transparency and reproducibility | Algorithm and ratio summaries provided, exact artifacts/versions absent. | Reimplementation possible in principle, reported values not independently verified. |
| Context and transferability | Shared-memory topology and aggregate communication; no network congestion or phase-aware mapping. | Do not infer universal MPI placement or cluster-wide benefits. |

The manuscript contains worked-example errors: p. 5 prints an incorrect binomial count, p. 6 repeats process5 in allegedly disjoint groups, and Algorithm1's divisibility expression is reversed relative to its prose example. These are reporting/reimplementation concerns, not evidence that experiments executed those literal mistakes. The broad claim that TreeMatch is best is an aggregate interpretation; Figures3-5 contain losses and near ties. A ratio0.9 corresponds to roughly11% longer runtime, not exactly10%, so the record preserves ratios rather than the prose's percentage conversion.

## Implication for the Slurm review

- Supported contribution: core numbering, affinity and communication intent jointly matter; unnecessary sophisticated placement and regressions are relevant negative cases.
- What this paper does not establish: static defect detection, universal superiority of locality-driven mapping or application-wide gains equal to simulation/replay improvements.
- Tentative information requirement: resolved rank/core placement, topology, input-specific communication profile and whole-application timing.
- Conflicting or qualifying evidence to preserve: unused topology leaves can be intentional; small jobs can prefer round-robin; most application ratios are near one.
- Relevant follow-up references: [11] FACT communication-trace collection; later TreeMatch report/article, discovery candidates rather than extra independent evidence.
- Final inclusion decision and remaining checks: include supporting HPC evidence; algorithm reporting issues and human validation remain unresolved.
