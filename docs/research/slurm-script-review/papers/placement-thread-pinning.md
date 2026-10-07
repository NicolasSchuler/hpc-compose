# Performance Evaluation and Analysis of Thread Pinning Strategies on Multi-Core Platforms: Case Study of SPEC OMP Applications on Intel Architectures

## Identity and relevance

- Authors, year, venue/publication status: Abdelhafid Mazouz, Sid-Ahmed-Ali Touati, Denis Barthou; HPCS 2011, pp. 273-279, conference paper.
- DOI/arXiv and primary source URL: [10.1109/HPCSim.2011.5999834](https://doi.org/10.1109/HPCSim.2011.5999834); [author-hosted HAL manuscript](https://www.labri.fr/perso/barthou/ps/inria-00636845.pdf).
- Exact edition, retrieval date, local source path: HAL inria-00636845, submitted 9 February 2012; one cover plus seven article pages; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/thread-pinning-2011.pdf`.
- Reader and lane: AI `/root/review_placement_threading`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; experiments compare launch-time static thread pinning, compact/scatter policies, and OS placement, with performance/stability consequences (questions 1, 3, 4).
- Related reports/shared dataset or study family: same authors' *Analysing the Variability of OpenMP Programs Performances on Multicore Architectures* (2011) precedes this study; possible shared experiments must be checked before treating effects as independent.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **8 PDF pages**, consecutive untruncated chunks **1-4 and 5-8**, including HAL cover.
- Main sections, appendices, references, tables and figures covered: abstract; sections 1-6 with all subsections; Tables 1-3; acknowledgments; all 16 references. No figures or appendices.
- Visual inspection performed and extraction gaps resolved: all pages rendered; PDF pages 7-8 inspected to verify table columns, aggregation labels, input datasets, thread counts, and variances.
- Supplementary material read; unavailable/unread items and their consequence: none supplied; raw timing samples, instrumentation code, and Speedup-Test companion report not retrieved. Statistical reanalysis remains unavailable.
- Full/partial status and reason: **full_read**, complete supplied manuscript.
- Human validation: pending; AI-produced record; parent checking pending.

Specific observations: Section 2.2 (PDF p. 4) controls exclusive use, ASLR and frequency scaling, and executes 35 complete runs back-to-back. Section 3.2 (pp. 4-5) derives application-sensitive pinning from Pin memory traces and cache-line accesses, rather than source-only analysis. Section 4 (pp. 5-6) distinguishes eight-core from 96-core results and questions whether static profile-guided methods justify their cost. Section 6 (p. 7) proposes per-region migration as future work. Tables 1-3 (pp. 7-8) summarize different input sets rather than one common pooled experiment.

## Research question, design, and context

The study compares nine strategies including an unbound baseline: four application-independent choices (OS placement, random static placement, Intel compact, Intel scatter) and five families using profiled cache sharing and graph grouping. Workloads are SPEC OMP2001 with train/ref inputs; tested thread counts are 4/6/8 on two eight-core machines and 16/96 on a 96-core shared-memory system. The published tables report train for the small machines and ref for the large machine.

Systems are dual-socket Xeon E5345 Core2, dual-socket Xeon X5570 Nehalem, and a four-node IBM X3950M2 ccNUMA system with sixteen six-core X7460 sockets. The authors test three compilers but report Intel 11.1 results because it performs best overall; Linux is described as x86-64 2.6 with perfmon 2.81. Exact minor OS versions and a batch scheduler are not reported. Environments are exclusive; ASLR and dynamic voltage scaling are disabled. This improves control but differs from many production jobs.

Each configuration is run 35 times. Mean/median timing and min/max observed variances are summarized; one-sided Student and Wilcoxon-Mann-Whitney tests are described through the cited Speedup-Test protocol. Per-comparison p-values, confidence intervals, raw samples, configuration randomization, and the exact aggregation formula for table-wide speedups are absent. Back-to-back execution can retain time/order dependence; that is an unresolved reporting issue, not demonstrated bias.

## Extracted evidence

**Synthesis use.** The repeated benchmark runs support topology- and thread-count-dependent placement effects while retaining mean slowdowns, near ties and stability gains without speed gains. Profile-guided and phase-adaptive policies remain qualified by overhead and evaluation gaps; no universal compact/scatter choice or harmful-absence-of-binding rule follows.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Binding does not guarantee a mean runtime improvement | 4, pp. 5-6; Table 1, p. 7 | On Core2, compact's reported overall mean speedup is 0.952 versus OS placement; scatter is 1.013. Nehalem effects are also near one. | Aggregate SPEC OMP train results across 4/6/8 threads, not every application's effect. | Measurement | Placement and visibility | Qualification: binding can have negligible or negative aggregate mean benefit |
| Binding can help substantially on a larger NUMA machine | Table 3, p. 8 | At 96 threads, reported overall mean speedups are 1.557 for Intel compact and 1.426 for scatter against unbound placement. | SPEC OMP ref, this 96-core architecture and historical OS; not universal NUMA effects. | Measurement | Placement and visibility | Support; Qualification: selected historical NUMA architecture and input set |
| The best policy changes with thread/resource configuration | Tables 2-3, pp. 7-8 | At 16 threads, scatter's overall mean speedup (1.159) exceeds compact's (1.025); at 96 the ordering reverses. | Different thread-count conditions; workload-level results and weighting are not shown. | Measurement | Placement and visibility | Support; Qualification: policy ordering reverses with thread count |
| Stable placement and fast placement are different outcomes | Table 1, p. 7; 4, p. 6 | Fixed policies greatly lower the reported maximum variance on Core2 despite little or negative aggregate mean benefit; random placement varies between runs. | Variances are unnormalized min/max across experiments; do not turn them into one universal percentage reduction. | Measurement | Placement and visibility | Method; Qualification: runtime stability and mean speed are separate outcomes |
| Profile-guided static placement need not justify its cost | 4, p. 6; Tables 1-3 | Complex policies are often close to compact/scatter; the authors find no major overall advantage justifying profiling. | Some table entries differ; this is not a formal equivalence test. Profiling overhead is not quantitatively assessed. | Measurement and author interpretation | Placement and visibility | Qualification: no major overall gain or quantified profiling-cost comparison |
| Application phases qualify fixed-policy advice | 4 and 6, pp. 6-7 | A single static mapping may not fit every phase; per-region pinning/migration is proposed. | A hypothesis/future direction, not evaluated dynamic migration. | Author explanation | Placement and visibility | Qualification; Method: per-region adaptation is proposed, not evaluated |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Full benchmark suite and multiple machines/thread counts; limited to old Intel platforms and selected published input subsets. | Supports heterogeneity of effects, not modern-site prevalence. |
| Measurement and comparison | 35 complete repetitions and substantial environmental control are strengths. Aggregated tables hide individual outcomes and reporting differs by input set. | Preserve exact table population and avoid claims about every benchmark. |
| Dependence and uncertainty | Tests described but p-values/intervals and aggregation details absent; back-to-back order not randomized in description. | Treat table effects as reported descriptive results, not independently verified inference. |
| Transparency and reproducibility | Hardware, policy definitions and key controls specified; raw data not obtained. | Reproduction design useful; actual results not rerun. |
| Context and transferability | Direct affinity setting consequences; intended compact/scatter outcomes depend on actual topology/runtime. | Missing binding cannot automatically be classified as harmful. |

## Implication for the Slurm review

- Supported contribution: distinguish performance from reproducibility; qualify binding warnings by topology, thread count, and workload. Repeated complete jobs are a stronger replication unit than within-run events.
- What this paper does not establish: every unbound job is inefficient, one universal compact/scatter choice, prevalence of bad submissions, or a script detector.
- Tentative information requirement: resolved affinity/thread settings, site topology/runtime, and workload/runtime measurements.
- Conflicting or qualifying evidence to preserve: small-machine slowdowns, thread-count-dependent policy ordering, and useful stability gains without speed gains.
- Relevant follow-up references: [10] *autopin* (2008); [12] *Data and Thread Affinity in OpenMP Programs* (2008); [13] *Analytical Modeling and Optimization for Affinity Based Thread Scheduling on Multicore Systems* (2009). Discovery only.
- Final inclusion decision and remaining checks: include as supporting HPC evidence; parent/human validation and overlap check with the earlier variability study pending.
