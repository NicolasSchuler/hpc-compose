# Remaining-candidate continuation

The continuation assessed all **18 queued records** from the preceding 122-paper review: 17 unread candidates and one partially read thesis. **17 were completely read and retained; the DeepOps guide was completely read and excluded under the existing eligibility criteria.** The current corpus therefore contains **139 eligible full readings: 48 Direct, 61 Supporting HPC evidence and 30 Transferable analysis method**, covering **1,947 supplied PDF pages**. Human validation remains pending.

This closes the existing reading queue, rather than establishing an exhaustive search or a publication-ready SLR. The canonical register still contains **146 records: 139 eligible full readings and seven exclusions**, with no remaining candidate, partial or unavailable record in that register. The complementary center stream retains 17 documents from 14 producers. Unread citation/author-page leads, external artifacts and optional publisher-edition comparisons remain outside those full-reading claims.

## Completed assessment

| Assignment | Newly eligible reports | Primary relevance | Supplied eligible PDF pages |
| --- | ---: | --- | ---: |
| Batch configuration | 1 | Direct | 94 |
| Configuration-analysis methods | 4 | Transferable analysis method | 115 |
| Placement and threading | 4 | Supporting HPC evidence | 83 |
| Walltime | 2 | Direct | 66 |
| Workflow execution | 6 | 1 Direct, 5 Supporting HPC evidence | 93 |
| Total | 17 | 4 Direct, 9 Supporting HPC evidence, 4 Transferable analysis method | 451 |

The [DeepOps exclusion](../papers/batch-majee-2024-deepops-excluded.md) adds 32 completely screened pages, giving **483 pages read in this continuation**. Those pages do not enter the eligible-paper total. The prior PAP screening is preserved as a [historical partial receipt](../papers/batch-jakobsche-2020-pap-partial.md), superseded by the new complete 94-page record. This counts the thesis once.

Five fresh specialist AI readers used the [existing protocol](../protocol.md) and [paper template](../paper-template.md). The result files ([batch](batch-results.json), [methods](methods-results.json), [placement](placement-results.json), [walltime](walltime-results.json), [workflows](workflows-results.json)) update existing canonical identities. Their corresponding `*-search.jsonl` files record actual discovery, retrieval and reading events; they are not exhaustive raw search-hit exports. The [corpus](../corpus.md) provides each paper, final disposition, extraction and exact source edition.

## What changed in the synthesis

**Generation has additional direct prior art.** The [PAP thesis](../papers/batch-jakobsche-2020-pap.md) exposes editable Slurm generation and associates scripts with application/configuration profiles. It supplies no evaluated checker, error-prevention benefit or controlled performance improvement. Rendered figures resolve the swapped generator/extraction illustrations. Keep generation, detection and measured prevention separate in the comparison.

**Better occupancy can worsen the outcome users value.** [Trailing-task execution](../papers/workflows-trailing-tasks.md) saves CPU-hours in one measured configuration while queue reacquisition more than doubles completion time. The [ensemble assessment](../papers/workflows-insitu-ensemble-assessment.md) can report higher efficiency when interference slows analyses, and retains a memory-failed configuration. Useful completion, resource-time and failure outcomes belong alongside utilization. Its molecular/DIMES experiments differ from the existing genome/Decaf record.

**Thread arithmetic needs the executable and topology.** The [BFS study](../papers/placement-bfs-affinity.md) separates packing a fixed thread team from increasing total threads; its best reported setting occupies four hardware contexts on 59 cores. The [CP2K white paper](../papers/placement-cp2k-xeon-phi.md) changes scientific workload, code and libraries alongside launch mixtures. [TreeMatch](../papers/placement-multicore-placement.md) needs workload-specific communication profiles and shows exceptions to uniform binding benefits. The [OpenMP design chapter](../papers/placement-openmp-affinity-design.md) contributes historical semantics, not current defaults or application speedup evidence.

**Prediction and repair need distinct validation endpoints.** The [walltime modeling](../papers/walltime-modeling.md) and [prediction](../papers/walltime-predictions.md) papers preserve queue-specific modes, temporal history, unchanged user kill limits and reservation-delay tradeoffs. [Convergence testing](../papers/methods-convergence.md) adds interrupted-state checks. [Dockerfile repairs](../papers/methods-fixing-docker-smells.md) distinguish disappearance, preserving repair, acceptance and later failure. [Workflow compliance](../papers/methods-gha-compliance.md) and [failed execution logs](../papers/methods-gha-failures.md) require defaults, delegated behavior and correct exposure denominators. These method papers do not establish Slurm occurrence rates.

The [catalog](../catalog.md), [report](../report.md), [study families](../study-families.md) and [analyzability assessment](../analyzability.md) now incorporate these qualifications. The nine catalog families and the proposed three-group diagnostic pilot remain intact; the added evidence refines their scope and evaluation.

## Access and dependence

The OpenMP chapter's initial download/figure gap was resolved by a normal GET from the official Springer PDF route. The final reader checked the complete publisher chapter and all five diagrams. Read-only Zotero searches found no copy; no library record was changed. All 18 supplied main documents now have complete reading/screening receipts, with no new main-text access request.

Some final publisher editions and external artifacts remain unverified: examples include the accepted GitHub Actions failure paper's final issue metadata, the in-situ manuscript's Wiley edition and the two walltime author manuscripts. Complete reading of a stated author edition is distinguished from verifying its equivalence to a publisher edition. No benchmark, software artifact or center example was reproduced.

Shared evidence is reconciled rather than counted as independent replication: Swift repeats Falkon application timings; the trailing-task report reuses DOCK5; task bundling repeats METAQ's operational incident; mpi_jm adds GPU-specific Sierra evidence within that lineage; the ensemble manuscript explicitly extends its 2021 predecessor; the Docker repair study selects an existing World of Code frame; and the three walltime reports reuse historical archive families. [Study families](../study-families.md) retains cohort differences and unresolved overlap. Newly noted follow-up leads, such as *On the Reruns of GitHub Actions Workflows*, remain unread and contribute no result or count.

## Checking and remaining gate

The parent read all 18 completed assessment records before integration. One fresh [independent AI audit](audit.md) checked selected original-source claims in five other readers' records and reviewed the integrated synthesis. It tightened the in-situ optimum to the configurations minimizing makespan and clarified that a preservation violation does not itself prove nonconvergence. The parent also corrected the earlier [backfilling record](../papers/walltime-dynamics.md): cooldown excludes jobs **terminating**, rather than arriving, after the final arrival (§II, original PDF p. 3).

Structural, page-count, local-link, Markdown and spelling verification and their precise outcomes are recorded in [validation](../validation.md). These checks do not estimate extraction correctness, completeness or AI accuracy. The scoped audit does not independently reread all 18 additions or the earlier 122 sources.

The next gate is the prepared [human-validation handoff](../human-validation.md): actual eligibility adjudication, full-source omission checks and conditional coding must be recorded before making stronger review claims. A later detector needs its own independently labeled reference sample and accuracy/coverage evaluation; performance harm needs separate matched experiments.
