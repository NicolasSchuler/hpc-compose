# Princeton Research Computing Scaling Analysis

## Source and full reading

- Source: [Scaling Analysis](https://researchcomputing.princeton.edu/support/knowledge-base/scaling-analysis), read 2026-10-03. Official Princeton Research Computing page about choosing Slurm resources; no content-specific update date established.
- Discovery query: `site:researchcomputing.princeton.edu Slurm job efficiency`. The focused scaling page was selected over separate jobstats and training materials; those remain unread in this center record.
- Direct curl retrieval returned HTTP 403. The web reader returned the complete article, lines 196–302 of its 363-line page, including all code/tables; navigation was also visible. No saved local HTML copy was obtained. The source URL is the durable retrieval route.
- Parent Codex AI read the complete article in an untruncated response. The single linked queue/execution-time illustration was opened and visually inspected in the browser: three schematic curves, without empirical axes or data. No substantive expandable content was identified.
- Status: full read of this webpage, not of linked guides. Human eligibility, claim verification and completeness checking: pending.

## Passage records

**Synthesis use.** Resource-selection and measurement guidance; illustrative scaling tables and queue-time qualifications do not supply empirical effect sizes.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Request size and useful scaling; Time to Solution | Measure scaling before choosing resources; explanation and schematic | Queue delay varies and is not estimated by the scaling tables | A queue-time claim needs separate evidence | Scaling Analysis | Capacity and scaling | Advice; Method |
| Parallelism must exist; Serial / Multithreaded Codes | Extra CPUs do not speed genuinely serial work; match allocation to execution model | Threaded libraries change what counts as serial | Requires application behavior, not filename inference | Scaling Analysis | Effective concurrency; Capacity and scaling | Advice; Qualification |
| Diminishing returns; Multithreaded / MPI / GPU tables | Illustrative tables show that larger allocations can provide little benefit or worsen runtime | Tables are examples without named workload or replication | They are not reusable measured effect sizes | Scaling Analysis | Capacity and scaling | Qualification: illustrative scaling examples, not measured effect estimates |
| Hybrid allocation; Hybrid Multithreaded, Multinode | Coordinate tasks and CPUs per task with node resources | Full-node example; site core semantics matter | Combine resolved directives with topology and intent | Scaling Analysis | Effective concurrency | Advice; Qualification |
| GPU provisioning; GPU Codes | Establish useful single-GPU behavior before scaling; CPU feeding work also matters | CPU requirements can remain important in GPU programs | GPU occupancy alone cannot determine an appropriate CPU request | Scaling Analysis | Capacity and scaling | Advice; Qualification |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Supported: official research-computing advice | Documents the center's recommended procedure |
| Context and currency | Concern: no pinned revision or application versions | Avoid universal numerical cutoffs |
| Basis of assertions | Pedagogical examples and explanations | No causal performance estimates extracted |
| Completeness | Separates queue delay, execution time and execution models | Useful for measurement design |
| Dependence and interests | No external originating measurement established | Not independent empirical corroboration |
| Empirical credibility | Example provenance/repetitions absent | Do not pool sample timings with research experiments |

Include as guidance. Reviewer qualification: speedup-based parallel efficiency and CPU busy-time efficiency are different metrics even though the page loosely relates them. Preserve their distinction in the later study. This source supports testing resource scaling, not selecting a universal optimum or declaring all low occupancy erroneous.
