# Optimized Process Placement for Collective I/O Operations

## Identity and relevance

- Authors, year, venue/publication status: Vishwanath Venkatesan, Rakhi Anand, Edgar Gabriel, and Jaspal Subhlok; EuroMPI 2013 conference paper.
- DOI/arXiv and primary source URL: DOI not verified; [author/project PDF](https://www.open-mpi.org/papers/euro-mpi-2013-iopp/euro-mpi-2013-iopp.pdf).
- Exact edition, retrieval date, local source path: six-page EuroMPI 2013 manuscript hosted by Open MPI; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/collective-io-2013.pdf`.
- Reader and lane: AI `/root/review_placement_threading`; placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. Explicit rank mapping and processes-per-node choices change communication, I/O, and total runtime; a launcher mapping component supplies a configuration method (questions 1-4).
- Related reports/shared dataset or study family: builds on MPIPP, TreeMatch, and OMPIO. Different algorithms and their cited papers are not independent evidence from this experiment. No duplicate edition counted.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **6 pages**, sequential local-text chunks **1-3 and 4-6**, untruncated.
- Main sections, appendices, references, tables and figures covered: abstract; sections 1-6 and all subsections; Algorithm 1; Figures 1-5; Table 1; acknowledgments and all 13 references. No appendix.
- Visual inspection performed and extraction gaps resolved: rendered all pages and inspected pages 3-6, checking pseudocode, plot axes/legends, restricted-byslot comparison, and every Table 1 row. No numeric values were inferred from unlabeled bars.
- Supplementary material read; unavailable/unread items and their consequence: no supplement supplied. The authors say the component is freely downloadable; its source and raw measurements were not retrieved or tested. Reproduction remains unverified.
- Full/partial status and reason: **full_read**, complete supplied paper including references.
- Human validation: pending; AI-produced record. Parent AI review pending.

Reading observations: Section 3.1 (p. 2) requires a prior run to obtain arbitrary file-view patterns, while regular Cartesian patterns admit a shortcut. Section 3.3 (p. 3) supplies a new Open MPI `rmaps` component with an input file. Section 4.1 (pp. 4-5) deliberately allocates more nodes than the minimum core count and explains why a 32-process cap changes the comparison with default 48-core filling. Section 4.2 (p. 5) reorders a communicator to break the regular-pattern shortcut. Section 5 (p. 6) leaves applications without file views and broader platforms for future work.

## Research question, design, and context

The paper tests whether using I/O communication patterns to place MPI ranks improves collective I/O. SetMatch groups communicating processes and hardware resources, then maps the groups. A generalized version records file views; a simplified version assumes regular Cartesian topology. Architecture bandwidths come from OSU ping-pong measurements. The implementation is an OMPIO/Open MPI mapping component, not a Slurm script checker.

Experiments use the 16-node University of Houston crill cluster: four 12-core AMD Opteron processors, 64 GB RAM, and two dual-port InfiniBand HCAs per node. PVFS2 2.8.2 has 15 servers and a 1 MB stripe; a prerelease Open MPI 1.7 is used. Scheduler details are not reported. Comparators are byslot, bynode, MPIPP, generalized MPIPP, SetMatch, and generalized SetMatch. Tile I/O uses 128 ranks on four nodes and 256 on eight, with two tile settings and both two-phase and dynamic-segmentation algorithms; a modified case changes rank order. BT-I/O class D adds application-level timings.

Tile tests run three times; bandwidth is the maximum of those runs, whereas communication time is averaged, with variance described as negligible but not numerically reported. Table 1 reports average BT-I/O times; its repetition count and dispersion are not separately stated. Run order, isolation, and uncertainty intervals are not reported. These gaps limit precise inference but do not erase the observed configuration contrasts.

## Extracted evidence

**Synthesis use.** The rank-mapping and I/O experiments support workload-aware placement and distinguish local contention, communication time, storage bandwidth and whole-application time. Intentional lower rank density, cached-write semantics and mapping preparation costs qualify any blanket filling or staging prescription; these are selected benchmark contrasts, not observed Slurm script defects.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Filling nodes can trade locality for pressure | 4.1, pp. 4-5; Figs. 3-4 | Default byslot fills 48 cores per node; capping it at 32 reverses its poor communication-time comparison with bynode. | The authors attribute the default's penalty to memory pressure; direct pressure-counter evidence is not shown. Same cluster and two-phase Tile I/O. | Measurement plus author explanation | Placement and visibility; Capacity and scaling | Support; Qualification: fewer ranks per node can relieve attributed memory pressure |
| Rank ordering requires application knowledge | 4.2, p. 5; Fig. 5 | For the deliberately reordered communicator, the regular-topology shortcuts fail while generalized SetMatch retains low communication time. | Need actual file-view/rank relationships, not merely rank count or a Cartesian declaration. | Measurement | Placement and visibility | Support; Method: actual rank/file-view relationships are required |
| Mapping can affect whole application time | 4.3, pp. 5-6; Table 1 | At 256 ranks, generalized SetMatch gives total/I/O times of 458.42/134.98 s versus bynode's 549.27/193.58 s, approximately 16.5%/30.3% reductions. | Derived percentages use bynode as denominator; Table 1 averages, dispersion absent. Not an across-workload mean. | Measurement; explicit arithmetic | Placement and visibility; Storage and staging | Support; Qualification: selected application-level timing contrast |
| Communication savings need not increase storage bandwidth | 4.1, p. 5 | Two-phase I/O shows communication improvements but no significant bandwidth difference; throughput is near the file-system limit. | Source attributes this to the particular PVFS2 system and synchronization. | Measurement plus author explanation | Placement and visibility; Storage and staging | Qualification: lower communication time does not raise saturated filesystem bandwidth |
| Cached results can overstate durable-write benefits | 4.1, p. 5 | Removing the added MPI file synchronization produces up-to-45% bandwidth improvement, attributed mainly to server caching. | This is a benchmark-semantics qualification, not a universal instruction to add synchronization to scripts. | Measurement and author explanation | Storage and staging | Method; Qualification: cached-write timing differs from durable-write semantics |
| Placement preparation has a cost | 3.2, p. 2; 4.1, p. 4 | MPIPP can take about 90 minutes at 256 ranks with two passes, whereas SetMatch is reported near 100 ms. | Different algorithms/quality limits; runtime of the placement procedure, not job speedup. | Reported measurement | Placement and visibility; Preparation and runtime environment (preparation location and repetition) | Qualification; Method: mapping preparation time is distinct from job speedup |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Controlled benchmarks including an intentionally irregular case, one cluster/file system. | Strong mechanism examples; no production prevalence or site-general effects. |
| Measurement and comparison | Distinguishes communication, bandwidth, and total time; holds aggregator count per node setting. Bandwidth selects best of three. | Preserve metric and selection rule; do not generalize best-run bandwidth to expected runtime. |
| Dependence and uncertainty | Repetitions limited and dispersion incompletely quantified. | Numerical effects are contextual descriptive comparisons. |
| Transparency and reproducibility | Algorithm, topology, versions, configurations, and table supplied; code/data not verified. | Useful replication blueprint, not independently reproduced result. |
| Context and transferability | Mapping input can be launcher-controlled but depends on runtime file access and allocated topology. | Static scripts cannot determine the best policy alone. |

## Implication for the Slurm review

- Supported contribution: catalog rank-placement and local resource contention as conditional practices; distinguish allocation size, process count, rank order, and effective packing. Include application runtime as the outcome alongside subsystem metrics.
- What this paper does not establish: that unused cores imply waste, byslot/bynode is universally bad, a Slurm-specific bug, or a script-only detector with validated accuracy.
- Tentative information requirement: launch configuration and site topology plus workload I/O pattern and runtime observations.
- Conflicting or qualifying evidence to preserve: fewer active cores per node can help; a better communication phase can leave overall I/O bandwidth unchanged; cached-write effects change benchmark meaning.
- Relevant follow-up references: [4] MPIPP; [7] Hoefler and Snir, *Generic Topology Mapping Strategies for Large-scale Parallel Architectures* (ICS 2011); [8] TreeMatch; [11] Träff, *Implementing the MPI Process Topology Mechanism* (2002). They are discovery leads, not additional completed reads here.
- Final inclusion decision and remaining checks: include as supporting HPC evidence; parent/human validation and report-family reconciliation pending.
