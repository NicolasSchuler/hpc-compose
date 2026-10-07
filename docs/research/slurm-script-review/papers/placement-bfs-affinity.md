# Breadth First Search Vectorization on the Intel Xeon Phi

## Identity and relevance

- Authors, year, venue/publication status: Mireya Paredes, Graham Riley, Mikel Luján; 2016 preprint of a Computing Frontiers paper.
- DOI/arXiv and primary source URL: [arXiv:1604.02844v1](https://arxiv.org/abs/1604.02844v1); published DOI [10.1145/2903150.2903180](https://doi.org/10.1145/2903150.2903180), verified through the University of Manchester's manuscript record.
- Exact edition, retrieval date, local source path: arXiv v1, submitted 2016-04-11, retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/placement-bfs-affinity.pdf`. The v1 retains placeholder ACM venue/DOI text; these are not its publication identifiers. The published edition was not compared.
- Reader and lane: AI `/root/remaining_placement`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; concrete OpenMP thread-count and affinity experiments contribute to questions 1, 3 and 4. SIMD algorithm improvements are separate from launch-configuration evidence.
- Related reports/shared dataset or study family: later hybrid-BFS work by the same authors is a discovery lead, not a second read or independent replication. No exact shared measurement with the existing CP2K or TreeMatch records was identified.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **10 PDF pages**, complete untruncated chunks **1-2, 3-4, 5-6, 7-8, 9-10**.
- Main sections, appendices, references, tables and figures covered: sections 1-9, both tables, Figures 1-10, Listing 1 and all 28 reference entries; no appendix.
- Visual inspection performed and extraction gaps resolved: original PDF pp. 7-9, including Figure 9's implementation legend, Table 2 and all Figure 10 panels. Restored plot axes and separated fixed-thread placement from the total-thread sweep.
- Supplementary material read; unavailable/unread items and their consequence: no supplement supplied; source code is offered on request and was not obtained. Raw Graph500 output and exact affinity strings are unavailable.
- Full/partial status and reason: **full_read**, complete supplied preprint; PDF xref repair warnings did not prevent text extraction or original-page rendering.
- Human validation: pending; this record was produced by an AI reader.

Section 4.2 (pp. 6-7) discusses bitmap repair, alignment, prefetch and affinity separately. Section 5.3 (p. 8) defines 64 randomly rooted BFS executions and its harmonic-mean reporting. Section 6.2 (pp. 8-9) distinguishes local sharing effects from increasing aggregate concurrency and explicitly describes the operating-system-reserved core.

## Research question, design, and context

The study vectorizes a top-down BFS and examines its scaling on one 60-core Intel Xeon Phi with four hardware contexts/core and 8 GB memory. Native Linux/OpenMP execution uses Intel C++ 14.0.0, optimization level O2 and explicit SIMD intrinsics. Graph500-generated R-MAT/Kronecker graphs use scales 18-20, edge factor 16 and the benchmark's standard initiator probabilities. Each setting comprises 64 traversals from different random starting vertices; these are not 64 independent workloads or machines.

Comparisons include nonvectorized and successively optimized vectorized implementations, total thread counts, and manual placement of a fixed 48-thread team onto 48, 24, 16 or 12 physical cores. Compact/scatter/balanced policies are discussed; balanced is said to be generally best and used for plotted results, without a complete policy timing grid. Metrics are elapsed time and traversed edges/second (TEPS), summarized with a harmonic mean. Run randomization, uncertainty intervals, repeated graph realizations and raw timings are not reported. BFS validation is deliberately a limited consistency check.

## Extracted evidence

**Synthesis use.** The BFS extracts distinguish fixed-team placement from total-thread scaling and show that spare operating-system capacity can be intentional. More hardware-context sharing loses in the fixed-team comparison yet wins at a larger total team; combined core coverage, historical hardware and unresolved metric/reporting details rule out a universal SMT or binding prescription.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Spreading a fixed team changes sharing and core coverage | §6.2, p. 8; Table 2 | At 48 threads, 1/2/3/4 threads per core yield 4.69/2.67/1.89/1.42 × 10⁸ TEPS on 48/24/16/12 cores. | Active physical cores and threads sharing each core change together; not an isolated SMT or oversubscription experiment. | Measurement | Placement and visibility | Support; Qualification: active-core coverage and per-core sharing change together |
| More sharing need not mean fewer total threads are best | §6.2, pp. 8-9; Fig. 10 | Throughput continues increasing despite smaller slopes near 60/120/180 threads; the text identifies 236 threads on 59 cores as fastest. | All four contexts of those 59 cores are used; the settings list omits 236 although results discuss it. | Measurement / reporting qualification | Effective concurrency; Capacity and scaling | Support; Qualification: total-thread sweep differs from the fixed-team comparison |
| A reserved core changes the endpoint | §6.2, pp. 8-9; Fig. 10 | Performance falls sharply at 240 threads, attributed to placing work on the last core reserved for the operating system. | Particular native Xeon Phi system; no general instruction to leave a core unused on other systems. | Measurement / author explanation | Effective concurrency; Placement and visibility; Capacity and scaling | Support; Qualification: operating-system core reservation is site specific |
| Affinity choice is workload dependent | §4.2, p. 7 | Balanced placement is reported generally better for this BFS implementation. | No complete affinity-policy comparison or uncertainty estimate; sharing benefits and bandwidth competition can conflict. | Author-reported comparison | Placement and visibility | Advice; Qualification: author comparison lacks a complete policy timing grid |
| Kernel and launch effects must remain separate | §§4.2, 6.1; Figs. 9-10, pp. 7-9 | SIMD, alignment/masking and prefetch improve the implementation's throughput. | Does not quantify the effect of editing a job script while keeping the executable fixed. | Measurement | Not assigned | Method; Qualification: executable optimization is not a measured script-edit effect |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | One accelerator, one BFS family, three synthetic graph sizes. | Mechanism evidence, not prevalence or a representative mean benefit. |
| Measurement and comparison | Fixed-team and total-concurrency comparisons answer different questions. | Avoid inferring a universal one-thread-per-core optimum. |
| Dependence and uncertainty | Related graph sizes/root traversals; no confidence intervals or independent-system replications. | Descriptive comparisons only. |
| Transparency and reproducibility | Hardware/compiler/graph parameters supplied, exact launch strings and raw data absent. | Cannot independently verify the affinity comparison or TEPS aggregation. |
| Context and transferability | Native Xeon Phi, bandwidth-sensitive BFS and a reserved OS core. | Recommendations require the actual processor, runtime and workload. |

The harmonic-mean explanation in §5.3 says zero-TEPS traversals produce a mean larger than the maximum TEPS. An ordinary harmonic mean of nonnegative values cannot exceed their maximum; handling of disconnected roots and the implemented metric remain unresolved. The thread-count list/result discrepancy is also retained. Neither reporting gap proves a particular numerical correction or misconduct.

## Implication for the Slurm review

- Supported contribution: distinguish total software threads, active physical cores, hardware contexts/core and binding policy when assessing a launch configuration.
- What this paper does not establish: Slurm-specific behavior, bad-script prevalence, a validated checker, or a universal benefit from disabling SMT.
- Tentative information requirement: resolved thread count and affinity, processor topology/reserved resources, executable behavior and runtime evidence.
- Conflicting or qualifying evidence to preserve: spreading a fixed team wins here, yet the highest reported throughput fills all four contexts on 59 cores.
- Relevant follow-up references: [22] Xeon Phi thread-affinity study and the authors' later hybrid BFS paper; discovery only, not independently read evidence.
- Final inclusion decision and remaining checks: include supporting HPC evidence; metric/reporting gaps, publisher-edition comparison and human validation remain pending.
