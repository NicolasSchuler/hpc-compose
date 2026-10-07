# The Design of OpenMP Thread Affinity

## Identity and relevance

- Authors, year, venue/publication status: Alexandre E. Eichenberger, Christian Terboven, Michael Wong and Dieter an Mey; IWOMP 2012, LNCS 7312, printed pp. 15-28.
- DOI/arXiv and primary source URL: [10.1007/978-3-642-30961-8_2](https://doi.org/10.1007/978-3-642-30961-8_2); [official Springer chapter PDF](https://link.springer.com/content/pdf/10.1007/978-3-642-30961-8_2.pdf).
- Exact edition, retrieval date, local source path: Springer-formatted publisher chapter, retrieved 2026-10-03 by AI `/root/remaining_batch` using the public official PDF URL; `/private/tmp/icpe-slr-corpus/placement/openmp-affinity-author.pdf`. Despite that temporary filename, the final source is the publisher download. Initial author-uploaded ResearchGate text was replaced by this complete local edition for the final reading receipt.
- Reader and lane: AI `/root/remaining_placement`, placement/threading.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**; affinity semantics, nested parallelism and per-MPI-process resource restriction contribute to questions 1, 3 and 4.
- Related reports/shared dataset or study family: cites the already-reviewed hwloc work; distinct model/reference implementation, not a replicated application-placement experiment. Earlier data/thread-affinity and nested-OpenMP papers remain discovery candidates.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **14 PDF pages**, complete untruncated local publisher chunks **1-4, 5-8, 9-11, 12-14**; printed page = PDF page + 14.
- Main sections, appendices, references, tables and figures covered: sections 1-7, acknowledgments, all five figures, 12 references and final IBM legal notices; no appendix or separately numbered table.
- Visual inspection performed and extraction gaps resolved: PDF pp. 4, 6, 8-11, printed pp. 18, 20, 22-25. All five original diagrams, historical place-list grammar and formal policy expressions inspected; diagram structure absent from extraction was restored.
- Supplementary material read; unavailable/unread items and their consequence: none supplied; experimental runtime source, benchmark names and raw overhead measurements were not obtained. Initial direct ResearchGate downloads returned HTTP403 and the browser reached a device-check gate; no bypass was attempted. Successful official PDF retrieval resolves the main-text/figure gap.
- Full/partial status and reason: **full_read**, complete exact publisher chapter and meaningful figures.
- Human validation: pending; this record was produced by an AI reader.

Section 3.4 (printed pp. 20-21) limits the model to a static place list. Section 5.1 (p. 26) reports implementation overhead without application timings. Section 6 (pp. 26-27) explicitly leaves excessive thread requests and other policy details open; its future-work wording persists in the publisher edition.

## Research question, design, and context

This is a standards-design proposal, with worked scenarios and an experimental IBM POWER runtime on AIX/Linux. It separates an ordered hardware-place list from per-region thread policies. Scenarios address changing concurrency, nested sharing and partitioned hybrid MPI/OpenMP use. It is not a sampled job study or an application benchmark comparison. Runtime region-creation overhead is reported below 1%; hardware model, benchmark, repetitions and uncertainty are not reported. No artifact was retrieved.

## Extracted evidence

**Synthesis use.** This historical standards-design record contributes placement semantics, nested-region and per-process reasoning, and unresolved capacity edge cases. Its worked examples and narrow runtime-overhead statement are method/background evidence rather than measured application benefit, current portable defaults or empirical configuration-defect frequency.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Placement needs resource semantics | §§3.1-3.4, printed pp. 18-21; Figs. 1-2 | Places group execution resources; ordering affects mapping; migration is limited within a place. | Coarse places trade locality control for runtime flexibility. | Proposed semantics | Placement and visibility | Method; Background; Qualification: proposed place semantics trade control for flexibility |
| Affinity can differ by nested region | §4.2, pp. 22-24; Figs. 4-5 | Spread partitions resources; compact co-locates threads, supporting different outer/inner policies. | Worked use cases, not measured application benefits. | Proposal / illustration | Placement and visibility | Method: illustrated nested-region policy without measured application benefit |
| Hybrid restrictions need per-process resolution | §5, pp. 25-26 | Distinct place lists can restrict each MPI process's OpenMP threads. | Requires actual topology/runtime semantics; no Slurm experiment. | Proposed usage | Placement and visibility; Effective submission semantics (valid resolution context) | Method; Background: proposed per-process resolution of place lists |
| Low overhead is a narrow claim | §5.1, p. 26 | Reported parallel-region overhead impact is below 1%. | No named workload, repetitions, timing table or application speedup. | Author-reported measurement | Not assigned | Method; Qualification: unnamed region-overhead measurement is not application speedup |
| Capacity edge cases remain unresolved | §6, pp. 26-27 | Requests exceeding partition capacity are implementation-defined in this proposal. | Future options are discussed, not implemented or evaluated capabilities. | Limitation | Effective concurrency; Effective submission semantics (valid resolution context) | Qualification; Unresolved: excess requests are implementation-defined in the proposal |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Semantic examples and one experimental runtime; no sampled jobs. | Supports information requirements, not practice prevalence. |
| Measurement and comparison | Only a brief overhead statement; no policy performance grid. | Cannot rank spread/compact by application speed. |
| Dependence and uncertainty | No repetitions, variance or independent implementation evaluation reported. | Implementation feasibility remains narrowly documented. |
| Transparency and reproducibility | Detailed proposal and diagrams, no source/measurement artifact. | Formal implementation and numerical overhead are unverified. |
| Context and transferability | Historical 2012 proposal, including draft grammar and policy names. | Do not use as current compiler defaults or portable command syntax. |

Printed p. 24 uses `P mod T` for extra threads when distributing `T` threads over `P` places, and describes `P` partitions of length floor(`P/T`) in the fewer-thread case. These expressions conflict with the accompanying worked partition example. The record preserves semantic intent without treating those formulas as a validated implementation. This reporting concern is distinct from evidence about the actual experimental runtime.

## Implication for the Slurm review

- Supported contribution: assess affinity jointly with place definitions, rank restrictions and nested parallel structure.
- What this paper does not establish: an application benefit, universal harmful oversubscription, Slurm defaults or static defect detection.
- Tentative information requirement: resolved environment, site/runtime interpretation, hardware topology and workload parallel structure.
- Conflicting or qualifying evidence to preserve: resource spreading and locality favor different situations; the illustrative overcommit case is not a measured benefit.
- Relevant follow-up references: [3] Data and Thread Affinity in OpenMP Programs and [4] Binding Nested OpenMP Programs on Hierarchical Memory Architectures; discovery only.
- Final inclusion decision and remaining checks: include supporting HPC evidence for semantics/design, with current-standard comparison outside this historical extraction and human validation pending.
