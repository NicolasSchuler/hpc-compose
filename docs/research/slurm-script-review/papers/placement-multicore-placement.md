# Process Placement in Multicore Clusters: Algorithmic Issues and Practical Techniques

## Identity and relevance

- Authors, year, venue/publication status: Emmanuel Jeannot, Guillaume Mercier and François Tessier; Inria research report RR-8269, 2013; related 2014 IEEE TPDS article, 25(4):993-1002.
- DOI/arXiv and primary source URL: report HAL `hal-00803548`, submitted 2013-03-22; [author-supplied complete report](https://www.francoistessier.info/documents/RR-8269.pdf); article DOI [10.1109/TPDS.2013.104](https://doi.org/10.1109/TPDS.2013.104).
- Exact edition, retrieval date, local source path: full RR-8269 report retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/placement/placement-multicore-placement.pdf`. Actual PDF has 37 pages despite cover metadata saying 32 pages and title-page metadata saying 33. Canonical year 2014 identifies the publication family; the read edition is the 2013 report, not a second counted article.
- Reader and lane: AI `/root/remaining_placement`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; enforceable rank/core placement, communicator reordering and configuration-dependent profiling contribute to questions 1, 3 and 4.
- Related reports/shared dataset or study family: extends the TreeMatch algorithm in [2010 Near-Optimal Placement](placement-near-optimal-numa.md), following [2009 efficient MPI placement](placement-efficient-mpi-placement.md). Authors, NAS benchmark families, profiling and topology mechanisms overlap; current PlaFRIM experiments differ from the earlier Dunnington/Borderline platforms. Treat as a linked research family, not independent replications of one universal claim. Report and 2014 article count once; publisher article not compared.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **37 PDF pages**, complete untruncated **1-7, 8-12, 13-17, 18-22, 23-24, 25-27, 28-32, 33-37**. Initial combined-output truncation for the middle portion was resolved by these smaller consecutive rereads.
- Main sections, appendices, references, tables and figures covered: HAL/report covers, English/French abstracts, sections 1-6, all reference entries, Table 1, Figures 1-16, algorithm/function pseudocode, Appendix A's C/Fortran integration examples, Appendix B's bandwidth comparison, contents and back cover. Printed body page = PDF page − 3; covers/front matter are separate.
- Visual inspection performed and extraction gaps resolved: PDF pp. 7, 9, 11, 14, 17-18, 23-28 and 35. Inspected Table 1, topology/mapping examples, network comparison, all result plots (Figures 8-15) and Appendix B's Figure 16; recovered legends, ratio directions and uncertainty displays. Other illustrations' accompanying explanations and all pseudocode were read in text.
- Supplementary material read; unavailable/unread items and their consequence: report appendices included; modified MPI/runtime implementations, raw timing/profile matrices and full configuration list not obtained. No optional journal edition comparison.
- Full/partial status and reason: **full_read**, complete supplied report; appendix/front-matter page-count differences retained explicitly.
- Human validation: pending; this record was produced by an AI reader.

Section 2.1 (printed pp. 6-7/PDF 9-10) requires a preliminary application profile and often reprofiling after inputs/process counts change. Section 2.3 (printed pp. 7-9/PDF 10-12) separates binding from communicator rank reordering. Sections 5.2.2-5.2.4 (printed pp. 20-25/PDF 23-28) contain application results and exceptions, while appendices document real code integration and nonlinear bandwidth behavior.

## Research question, design, and context

TreeMatch combines an aggregated communication matrix with a hardware topology tree, recursively grouping ranks by communication. It assumes a balanced/symmetric representation of a homogeneous machine, uses structural sharing rather than calibrated quantitative link costs, and allows artificial zero-communication groups to leave topology leaves unused. Profiling instruments MPICH2/Open MPI communication. Placement is enforced by launch-time process binding or by reordering a new communicator before application data distribution; reordering still requires initial runtime binding. The stated model excludes oversubscribed computing units and omits temporal communication phases. Partially distributed reordering lacks global information for reducing internode communication.

The PlaFRIM evaluation uses nodes with two quad-core Xeon X5550 Nehalem processors, 24 GB DDR3/node and QDR InfiniBand, reserving 16 nodes on each of two switches. Open MPI 1.5.4/hwloc 1.4.1 are used, plus MVAPICH2 1.8 for reordering experiments. NAS CG/FT/LU classes C/D and ZEUS-MP/2's mhd-blast case are tested with 64/128/256 processes. Communication metrics count messages, total bytes or average message size. Comparators include Scotch/weighted Scotch, ParMETIS, Chaco, MPIPP with differing initialization budgets, Packed and round-robin; the latter names describe machine-specific logical/physical numbering. Average application timings use ten runs. NAS boxplots summarize ratios across configurations, not confidence intervals over repetitions. Mapping-only timing uses dense synthetic graphs of 64-16,384 vertices with ten runs, excludes I/O/profiling, and does not execute a 16,384-rank application.

## Extracted evidence

**Synthesis use.** The linked TreeMatch report contributes measured placement contrasts and methods for profile-based binding or communicator reordering. Short-run variability increases, near ties/losses, local-reordering limits and excluded profiling costs qualify the gains; related cases and component timings do not establish independent replication, universal superiority or total tuning benefit.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Binding does not always reduce variability | §2.3, printed p. 8/PDF 11; Table 1 | For ten 64-process ZEUS runs, standard deviation at 1,000 iterations rises 0.077→0.089 with binding; at 50,000 it falls 1.095→0.463. | Most listed cases improve; the short-case exception contradicts a universal reduction. Units are not specified in the table. | Measurement | Placement and visibility | Qualification: binding increases variability in the retained short-run case |
| Mapping needs workload evidence and runtime enforcement | §§2.1-2.3, printed pp. 6-9/PDF 9-12; Appendix A | Prior profiles depend on input/rank count; binding or pre-data communicator reordering enforces the result. | Neither arbitrary CPU IDs nor script text alone establishes a good communication mapping. | Implemented method / requirement | Placement and visibility | Method; Qualification: input-specific profiles and runtime enforcement required |
| Aggregate advantage hides near ties/losses | §5.2.2, printed pp. 20-24/PDF 23-27; Figs. 9-13 | CG gains are larger; FT is often near one. Some ratios are below one; average-message-size mappings fare worse and are omitted from later projections. | Ratios are comparator runtime / TreeMatch runtime; case distributions are related, not independent populations. | Measurement | Placement and visibility | Qualification; Support: aggregate advantage coexists with mapping losses and near ties |
| A conditional application improvement is concrete | §5.2.3, printed p. 23/PDF 26; Fig. 14/PDF 28 | At 256 processes and 3,000 ZEUS iterations, message-count TreeMatch runs 285.62 s versus round-robin 388.61 s: about 26.5% less time. | Specific workload, profile, platform and mapping; ten-run means, no stated confidence interval. | Measurement | Placement and visibility | Support; Qualification: selected ten-run application mean with no stated interval |
| Local reordering has different limits | §5.2.4, printed pp. 23-25/PDF 26-28; Fig. 15 | Centralized reordering outperforms local reordering in the 64-rank MVAPICH2 case; reported longer runs compare 59 s against 67 s round-robin. | Local mapping depends on initial rank distribution and only reorganizes within nodes. | Measurement / explanation | Placement and visibility | Support; Qualification: local reordering is constrained by initial rank distribution |
| Mapping overhead is separate from job runtime | §5.2.1, printed p. 20/PDF 23; Fig. 8 | At 128 graph vertices Scotch takes 10 ms versus TreeMatch 957 ms; TreeMatch is faster at larger tested sizes from 2,048 upward. | Mapping-only computation, excluding profiling/I/O; does not prove end-to-end tuning pays off. | Measurement | Placement and visibility; Preparation and runtime environment (preparation location and repetition) | Method; Qualification: mapping preparation excludes profiling and I/O costs |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Three NAS kernels and one CFD case, one cluster; synthetics address algorithm cost. | Concrete placement evidence with limited application/system diversity. |
| Measurement and comparison | Multiple policies/metrics, ten-run means, component and application timings separated. | Better policy coverage, but cost/benefit must include omitted profiling and preprocessing. |
| Dependence and uncertainty | Configuration projections reuse the same cases; error-bar definition/interval inference is limited. | Boxplot case distributions are not statistical confidence in individual speedups. |
| Transparency and reproducibility | Extensive algorithm and code appendices; missing full case list/raw artifacts. | Conceptual reproduction supported; exact case counts and numerical replication unresolved. |
| Context and transferability | Fixed profiles, homogeneous topology abstraction, no oversubscription/phase adaptation. | Preserve initial placement, topology and workload dependencies. |

Section 5.1 lists three process counts, but §5.2.2 claims a Cartesian product `3×3×2×4=72` cases; the listed factors imply 54. No missing fourth process count is invented. Figure 16's caption names a ZEUS configuration, while Appendix B describes NetPIPE bandwidth measurements; that identification inconsistency is retained without importing it as an application timing result. The small two-switch network comparison in Figure 7 does not establish general immunity to network allocation effects.

## Implication for the Slurm review

- Supported contribution: separate rank-to-node distribution, core binding and communicator reordering; topology and communication profiles can be required for a recommendation.
- What this paper does not establish: universal mapping superiority, harmful unused cores, arbitrary oversubscription behavior, Slurm defect prevalence or a validated static checker.
- Tentative information requirement: resolved rank/core binding, initial rank distribution, topology, workload/input-specific communication profile and application runtime.
- Conflicting or qualifying evidence to preserve: some mapping cases lose or tie, short-case binding variability increases, profile metrics differ, and faster mapper computation does not guarantee lower total tuning cost.
- Relevant follow-up references: report references on partially distributed mapping, FACT/tracing and hybrid MPI/OpenMP placement; citation leads only. Earlier TreeMatch and MPI-placement papers are already-read linked family members.
- Final inclusion decision and remaining checks: include supporting HPC evidence as one report/article family; case-count/reporting gaps, optional publisher comparison and human validation pending.
