# Juelich Supercomputing Centre JUSUF Processor Affinity

## Source and full reading

- Source: [Processor Affinity](https://apps.fz-juelich.de/jsc/hps/jusuf/affinity.html), retrieved/read 2026-10-03. Official JSC guide; JUSUF, two 64-core CPUs, SMT and ParTec psslurm. Defaults are dated July 2024; the stated Slurm version is documentation context, not a live system check.
- Discovery: `site:apps.fz-juelich.de jsc Slurm job performance affinity`. JURECA examples are referenced because of matching architecture; linked pages/tools were not separately read.
- Source: `/private/tmp/icpe-slr-corpus/centers/jsc-affinity.html`, `.txt`, `.structure.json`. Parent Codex AI read all 476 lines (3,512 words), including tables and examples. The sole topology/mask figure was opened and visually read in the browser; it distinguishes physical and SMT threads across eight NUMA domains. No expandable bodies.
- Status: full read; include. Human eligibility, completeness and claim checks pending.

## Passage records

**Synthesis use.** Plugin-specific affinity and request-interpretation advice, qualified by SMT, mask inheritance and legitimate overlap; no universal flag rule or measured effect.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Plugin-specific binding; introduction/defaults | Standard Slurm options can behave differently with psslurm; operator explanation | Bind at launch; test actual masks | Require plugin/version and topology context | JUSUF Processor Affinity | Placement and visibility; Effective submission semantics (resolution mechanism) | Advice; Qualification |
| CPUs per task; examples | Explicit setting can imply exact step allocation | Explicit one CPU can differ from an implicit default | Literal equality does not establish equivalent semantics | JUSUF Processor Affinity | Effective submission semantics (valid resolution context) | Background; Qualification |
| Hint conflicts; Slurm options | JSC discourages hint combinations after observing unexpected pinning | This contrasts with ARCHER2's recommended hint setting | Preserve disagreement as a site condition | JUSUF Processor Affinity | Placement and visibility; Effective submission semantics (interpretation fault) | Advice; Qualification |
| SMT availability; multithreading | Allocation must allow the requested hardware threads | A launch-only change may not suffice | Compare effective allocation and step together | JUSUF Processor Affinity | Effective concurrency; Effective submission semantics (resolution mechanism) | Advice |
| OpenMP migration; threaded applications | A rank mask does not itself pin every thread | OpenMP placement controls are runtime-specific | Matching thread counts is insufficient to establish affinity | JUSUF Processor Affinity | Placement and visibility | Advice; Qualification |
| Socket/mask overlap; advanced binding | Masks and socket binding can overlap or need special allocation conditions | Explicit overcommit/overlap can be deliberate | Do not infer misuse from a flag alone | JUSUF Processor Affinity | Placement and visibility; Steps and lifecycle; Effective submission semantics (valid resolution context) | Advice: Placement and visibility; Qualification: Steps and lifecycle; Qualification: Effective submission semantics (valid resolution context) |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Named operator and implementation context | Relevant to JUSUF |
| Context and currency | Dated defaults; living page | Deployment recheck needed |
| Basis of assertions | Operational explanations and diagnostic examples | Mechanisms, not measured effect sizes |
| Completeness | Exceptions, topology table and diagnostic tools | Useful for test-case design |
| Dependence and interests | Reuses JURECA examples | Count one producer, not separate corroboration |
| Empirical credibility | No controlled performance study on page | No prevalence or speedup claim |

Include for conditions and counterexamples. The named affinity tools are existing diagnostics; no scholarly tool paper or detector-accuracy evaluation is established by this page.
