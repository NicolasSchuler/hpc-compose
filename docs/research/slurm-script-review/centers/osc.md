# Ohio Supercomputer Center Thread Usage Best Practices

## Source and full reading

- Source: [Thread Usage Best Practices](https://www.osc.edu/supercomputing/knowledge-base/thread_usage_best_practices), retrieved/read 2026-10-03; no content revision established. Official OSC knowledge base, Slurm with OpenMP/MKL examples.
- Discovery: known-item pilot during prerequisites preparation. Source boundary is the entire article from its introduction through uncommon misuse cases; navigation links to OOM/XDMoD are outside that boundary.
- Saved HTML/text: `/private/tmp/icpe-slr-readings/prerequisites-osc-threads.html` and `.txt`.
- Parent Codex AI fully read all 585 extracted words, the variable table, both corrective scripts, example and exceptions; reread without truncation in this execution. No substantive figures or collapsed article content identified. Status: full read, include.
- Human eligibility, claim verification and full-source completeness checking: pending.

## Passage records

**Synthesis use.** Operator warnings and mechanisms for hidden or conflicting CPU concurrency, with exceptions for deliberate tuning and application-specific controls; no measured incidence or slowdown.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Hidden nested threading; Common Thread Misuse Patterns / Implicit Threading | MPI ranks can each activate library threads and oversubscribe assigned CPUs; illustrative example and operator explanation | Check actual library/backend behavior, including implicit NumPy threading; use explicit limits when appropriate | Rank count alone does not reveal runnable threads | Thread Usage Best Practices | Effective concurrency | Advice; Support |
| Conflicting thread controls; Key Environment Variables / Best Practice | MKL's setting overrides the general OpenMP setting for its routines; prescription | Tuning can justify threaded MKL; hybrid jobs should match CPU allocation and intended OpenMP threads | Requires resolved environment, libraries and workload intent | Thread Usage Best Practices | Effective concurrency | Advice; Qualification |
| Programs ignoring standard controls; Uncommon Thread Misuse Cases | Some software derives concurrency from host CPU information instead of environment/cgroup limits; operator observation | Application-specific flags may be necessary | Detecting a variable assignment is not proof of effective thread control | Thread Usage Best Practices | Effective concurrency | Advice; Qualification |

The eight-rank example illustrates possible oversubscription; it is not a sampled incidence or a measured slowdown. The recommendation to set library threads to one has an explicit tuning exception. The article's arithmetic should be interpreted with the site's CPU/core semantics and actual concurrent execution, not applied blindly to every threaded process.

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Supported: official operator knowledge base | Evidence of OSC advice |
| Context and currency | Unclear library/runtime versions and date | Defaults require local verification |
| Basis of assertions | Mechanism, examples and experience; no experiment reported | No numerical performance estimate |
| Completeness | Explicit precedence, implicit-library and override exceptions | Suitable conditional extraction |
| Dependence and interests | No originating dataset or copied-source family established | Do not count as independent measured support |
| Empirical credibility | Not applicable to an experiment | Later tests need effective thread observations |

Include as guidance for a conditional concurrency check. The document does not justify requiring `OMP_NUM_THREADS=1` in all scripts or diagnosing missing variables without application and site information.
