# LUMI batch jobs and partitions

## Source and full reading

- Sources: [Batch jobs](https://docs.lumi-supercomputer.eu/runjobs/scheduled-jobs/batch-job/) and [Partitions](https://docs.lumi-supercomputer.eu/runjobs/scheduled-jobs/partitions/), retrieved/read 2026-10-03. Official LUMI documentation.
- Discovery: first query `site:docs.lumi-supercomputer.eu Slurm performance best practices jobs` returned no useful result; `site:docs.lumi-supercomputer.eu runjobs Slurm` located the sources. Related quickstart, arrays, distribution, accounting and interactive pages remain unread.
- Saved stems: `/private/tmp/icpe-slr-corpus/centers/lumi-batch` and `lumi-partitions` (`.html`, `.txt`, `.structure.json`). Parent Codex AI read all 164/137 lines, 1,079/799 words respectively, including scripts, tables and notes. No substantive images or expandable bodies.
- Status: two full documents, one producer; include. Human eligibility, completeness and claim checks pending.

## Passage records

**Synthesis use.** Separate batch-script warnings from partition-sizing advice. Reserved cores and RAM-backed temporary files affect feasible requests; environment-supplied defaults are benign context.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Unavailable cores; Batch jobs | LUMI-G reserves cores for low-noise operation | Requesting all physical cores exceeds the available allocation | Hardware count and allocatable count differ | Batch jobs | Capacity and scaling; Effective submission semantics (resolution mechanism) | Advice; Qualification |
| Restart output and state; requeue | Automatic restart can repeat a job and truncate output | Choose restart, append and requeue behavior deliberately | Need idempotence and checkpoint semantics | Batch jobs | Steps and lifecycle | Advice |
| RAM-backed temporary storage; memory | Temporary files consume the job's memory allowance | Include them in sizing or use appropriate storage | A path named tmp does not identify its storage medium | Batch jobs | Storage and staging; Capacity and scaling | Advice; Qualification |
| Allocation granularity; Partitions | Small and whole-node partitions offer different sharing and billing | Serial preparation or a single GPU may suit shared partitions | Request adequacy depends on available partitions | Partitions | Capacity and scaling | Advice; Qualification |
| Defaults and intent; batch parameters | Required account information can come from environment | A missing directive is not necessarily missing effective configuration | Resolve submission environment | Batch jobs | Effective submission semantics (valid resolution context) | Qualification |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Official operator guide | Local advice established |
| Context and currency | LUMI CPU/GPU distinctions explicit | Do not generalize numeric limits |
| Basis of assertions | Policy, explanations and examples | Conditional candidates only |
| Completeness | Requeue, memory and partition exceptions included | Useful failure and false-positive cases |
| Dependence and interests | Same producer for both pages | One dissemination unit |
| Empirical credibility | No controlled effects or population sample | No performance magnitude/prevalence |

Include. Debug partition restrictions are operational policy, not evidence that a short production job is computationally inefficient.
