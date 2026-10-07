# mpibind: A Memory-Centric Affinity Algorithm for Hybrid Applications

## Identity and relevance

- Authors, year, venue/publication status: Edgar A. León, 2017, MEMSYS 2017 conference paper; LLNL-CONF-728223 author manuscript.
- DOI/arXiv and primary source URL: [10.1145/3132402.3132415](https://doi.org/10.1145/3132402.3132415); [institutional PDF](https://www.osti.gov/servlets/purl/1404834).
- Exact edition, retrieval date, local source path: OSTI manuscript with March 30, 2017 cover and three-page conference article; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/mpibind-2017.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**, principally a proposed configuration method (questions 2 and 4). It coordinates process, thread, and device assignments that users otherwise have to configure separately.
- Related reports/shared dataset or study family: mpibind family; the 2018 *Achieving Transparency Mapping Parallel Applications* paper is queued separately. There is no experimental dataset in this short 2017 paper; it must not be counted as an independent performance replication of the later study.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **5 PDF pages, pages 1-5**, in one untruncated local output; two institutional cover/disclaimer pages plus three article pages.
- Main sections, appendices, references, tables and figures covered: Abstract; sections 1-5; subsections 2.1-2.3, 3.1-3.2, 4.1-4.2; acknowledgments; all 11 references. Figure 1 covered; no tables or appendices.
- Visual inspection performed and extraction gaps resolved: rendered article pages 3-5 and inspected PDF page 4, including the topology tree, labels, and worker-count equations. The figure distinguishes memory vertices from attached CPU/GPU/NIC resources.
- Supplementary material read; unavailable/unread items and their consequence: none supplied. Repositories and cited implementations were not evaluated; no measured performance artifact is provided by this paper.
- Full/partial status and reason: **full_read**, complete institutional manuscript including front matter and references.
- Human validation: pending; this record was produced by an AI reader. Parent AI checking of this record is pending.

Specific reading observations: Section 2 (PDF pp. 3-4) distinguishes API-level fine-grained binding from environment/launcher mechanisms that affect the whole program. Section 3.1 (pp. 4-5) derives a thread count from cores/processes when the user does not supply one. Section 4.2 (p. 5) explicitly concedes that maximizing per-worker cache/memory availability need not be optimal for every application. Section 5 (p. 5) places quantitative cross-architecture evaluation in future work.

## Research question, design, and context

This is an algorithm/design paper asking how to map a hybrid application to a heterogeneous node with little user input. It describes shortcomings of independently configured OpenMP, MPI, and device affinity, then proposes a memory-first mapping. The introduction uses a dual-Power8+ node with four Pascal GPUs and SMT-8 as an architectural example, alongside prospective CORAL hardware; these are not an evaluated workload sample.

The algorithm takes process count and whether the application is threaded, optionally a supplied thread count. It constructs a memory hierarchy, chooses a level with enough vertices for workers, maps workers through those vertices to processing units, then assigns local devices. Topology discovery can use hwloc and device-specific tools; binding can use taskset, numactl, and OpenMP. Resource-manager integration is described conditionally. No scheduler implementation/version, workload benchmark, baseline comparison, repetitions, metrics, uncertainty estimates, or measured speedup is reported. Section 5 says implementation and empirical evaluation are ongoing.

## Extracted evidence

**Synthesis use.** This design paper contributes a method for coordinating process, thread, memory and device placement and identifying the context needed to resolve defaults. Its mechanism discussion and explicit optimality/scope limits provide no empirical performance effect, deployed Slurm default, or observed script-defect rate.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Independent affinity controls can conflict | 2.1, PDF p. 4 | MPI process placement and OpenMP thread policies lack shared awareness, leaving congruent configuration to users. | A diagnosed design limitation, without observed failure prevalence or measured penalty in this paper. | Author explanation | Placement and visibility | Support; Background: design-level coordination limitation without measured incidents |
| CPU-only affinity omits relevant device locality | 2.3 and 3, p. 4 | The design includes GPU/NIC assignments coordinated with memory and CPU placement. | Device-specific enforcement is still required; no GPU benchmark evaluates the proposed policy here. | Method/design | Placement and visibility | Method: proposed coordination of CPU, memory and device placement |
| Count defaults need application and topology context | 3.1, pp. 4-5 | The method accepts explicit threads or derives them from cores and process count before assigning workers. | The text does not fully specify irregular divisibility, every hierarchy shape, or changing thread counts; avoid treating it as a complete executable specification. | Method/design; review qualification | Effective concurrency; Effective submission semantics (valid resolution context) | Method; Qualification: contextual thread-count derivation is incompletely specified |
| Memory-first mapping is a heuristic, not a universal optimum | 4 and 4.2, p. 5 | The author explicitly allows suboptimal application performance despite the aim of transparent, portable mapping. | Application behavior may favor different sharing/locality trade-offs. | Author-stated limitation | Placement and visibility | Qualification: proposed heuristic need not be optimal |
| Whole-program binding has a scope limitation | 2, p. 3; 4.1, p. 5 | Environment/launcher mechanisms operate coarsely, while APIs allow finer control; proposed integration needs no application changes. | Dynamic phases and thread heterogeneity require separate consideration. | Classification and proposed capability | Placement and visibility | Background; Qualification: whole-program controls have limited phase granularity |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Directly relevant mapping design; no sampled jobs or applications. | Use for conceptual requirements, not frequency or benefit estimates. |
| Measurement and comparison | Not applicable: no empirical evaluation. | Do not cite claimed efficiency/reproducibility as demonstrated outcomes. |
| Dependence and uncertainty | Not applicable to measurements; optimality is explicitly unclaimed. | Keep algorithmic expectations separate from results. |
| Transparency and reproducibility | High-level algorithm and implementation building blocks given; no evaluated configuration or artifact receipt. | Enough to identify required inputs, insufficient to reproduce a performance result. |
| Context and transferability | Supports integrated process/thread/device reasoning across architectures. | Slurm-specific behavior and current implementation capabilities require other evidence. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: a detector must consider the joint effective process/thread/device mapping, and may need a topology-aware execution component. This paper supplies a design precedent for coordinating those controls.
- What this paper does not establish: actual speedup, reduced variance, deployed Slurm defaults, misconfiguration prevalence, or detector accuracy. Architecture and algorithm descriptions are not evaluations.
- Tentative information requirement: script text and resolved settings, site topology, application threading information, and effective runtime placement.
- Conflicting or qualifying evidence to preserve: automatic mapping can be useful yet suboptimal; hiding topology from users does not remove its importance to the tool.
- Relevant follow-up references (discovery candidates, not already-read evidence): [6] Goglin, *Managing the Topology of Heterogeneous Cluster Nodes with Hardware Locality* (2014); [7] Goglin, *Exposing the Locality of Heterogeneous Memory Architectures to HPC Applications* (2016); [11] Wende, Steinke, and Reinefeld, *The Impact of Process Placement and Oversubscription on Application Performance: A Case Study for Exascale Computing* (2015). Already queued references include hwloc, QUO, and Mercier/Clet-Ortega.
- Final inclusion decision and remaining checks: include as a relevant proposed placement method, with **no empirical effect extracted**. Parent and human validation pending; reconcile the mpibind study family during synthesis.
