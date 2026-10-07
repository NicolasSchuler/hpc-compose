# Pawsey job scheduling and GPU allocation changes

## Source and full reading

- Sources: [Job Scheduling](https://pawsey.atlassian.net/wiki/spaces/US/pages/51925964) and [Slurm 25.11.7 changes](https://pawsey.atlassian.net/wiki/spaces/US/pages/1965031425), retrieved/read 2026-10-03. Official Pawsey documentation by Cristian Di Pietrantonio and Craig Meyer respectively. The upgrade page describes an upcoming September 2026 maintenance; that wording does not independently establish deployment on the retrieval date.
- Discovery: `site:pawsey.atlassian.net Slurm job best practices`. Old upgrade notices, linked CPU/GPU examples, Setonix-Q guide and workflows remain unread.
- Saved stems: `/private/tmp/icpe-slr-corpus/centers/pawsey-jobs` and `pawsey-upgrade` (`.html`, `.txt`, `.structure.json`). **The static Job Scheduling HTML was incomplete:** its contents listed sections beyond the returned body. Parent Codex AI then read the hydrated browser page through External links, all six expanded tables/examples, all code and the architecture diagram. The saved static copy alone is not a complete archive. The upgrade page was fully read: all 139 extracted lines (2,855 words), including before/after scripts and exceptions; no substantive figures.
- Status: two full documents read, one producer; include. Human completeness checking should specifically repeat the hydrated-page check. Other human eligibility and claim checks pending.

## Passage records

**Synthesis use.** Separate general scheduling guidance from version-specific GPU request interpretation. Unit normalization and provenance requirements qualify script-only diagnoses.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Allocation versus launch semantics; upgrade Recommendations | Pawsey's CLI filter interprets allocation tasks as GPU-connected CPU chiplets | GPU packs and chiplets must match in the described release; srun retains ordinary task semantics | Comparing header and launch task counts literally can be wrong | Slurm 25.11.7 changes | Effective submission semantics (resolution mechanism) | Advice; Qualification |
| Version-specific request failures; upgrade examples | Previously valid requests may allocate insufficient CPU resources | Single-GPU default and explicit exclusive requests are exceptions | Rules need version, partition and plugin metadata | Slurm 25.11.7 changes | Effective submission semantics (interpretation fault) | Advice; Qualification |
| Effective environment; Batch jobs / Job provenance | Site defaults affect export precedence; login environment setup is prescribed | Header text can be overridden by environment or CLI | Resolve effective settings rather than require a string | Job Scheduling | Preparation and runtime environment (runtime compatibility); Effective submission semantics (resolution mechanism) | Advice; Qualification |
| Resource/time selection; Submitting / Launching | Time margins and thread/resource matching help scheduling and execution | Different parallel models and shared versus exclusive nodes | No universal optimal resource count | Job Scheduling | Time requests; Effective concurrency; Capacity and scaling | Advice; Qualification |
| Idle interactive allocations; Interactive jobs | Users must exit to release resources | Interactive debugging is legitimate | Duration and activity need runtime evidence | Job Scheduling | Steps and lifecycle | Advice; Qualification |
| Accounting units; Project accounting | SMT can change interpretation of reported core counts | Job, step and hardware-thread units differ | Normalize units before labeling underuse | Job Scheduling | Capacity and scaling; Effective submission semantics (resolution mechanism) | Qualification |
| Reproducibility; Job provenance | Record software, environment, location and execution timing | Scripts alone omit externally supplied configuration | Useful requirements for a future empirical dataset | Job Scheduling | Preparation and runtime environment (runtime compatibility); Effective submission semantics (resolution mechanism) | Method |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Named official operator authors | Strong local implementation context |
| Context and currency | Exact upgrade versions and exceptions | Planned-versus-deployed state remains unverified |
| Basis of assertions | Operational failure descriptions and examples | Supports conditional failure mechanisms |
| Completeness | Main-page hydration repaired; relevant expanders read | Static extraction alone would have been insufficient |
| Dependence and interests | Both sources same producer | One dissemination unit |
| Empirical credibility | No controlled timings, repetitions or population rates | No magnitude/prevalence estimate |

The upgrade prose contains a GPU-resource separator typo while the scripts use the colon form. The general page also uses a different environment-variable name in its export explanation from standard Slurm terminology. These source details require deployment verification; this review neither silently fixes them nor executes the examples. Administrative limits and debug-partition restrictions are policy context, not measured performance defects.
