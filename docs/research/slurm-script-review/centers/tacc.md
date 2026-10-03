# Texas Advanced Computing Center Stampede3 Job Management

## Source and full reading

- Source: [Job Management](https://docs.tacc.utexas.edu/hpc/3stampede/jobmanagement/), retrieved/read 2026-10-03. Official TACC Stampede3 documentation; no pinned revision established.
- Discovery query: `site:tacc.utexas.edu Slurm job performance resource best practices`. Selected the main job-management page; other system and tuning resources remain unread.
- Saved files: `/private/tmp/icpe-slr-corpus/centers/tacc-jobmanagement.html`, `.txt`, `.structure.json`.
- Parent Codex AI read all 123 article lines (1,417 words), including command outputs, Tables 10–11, warning, dependencies and accounting sections. The named Figure 2 is textual command output. No substantive images or expandable content identified.
- Status: full read, include mainly as contextual/contrary operational guidance. Human eligibility, claim verification and completeness checking: pending.

## Passage records

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed |
| --- | --- | --- | --- |
| Idle nodes can be intentional; opening Important box | Scheduler may drain nodes to admit a larger job; explanation | Fair-share and local scheduling policy matter | Idle hardware is not by itself evidence of user waste |
| Site-specific accounting; showq / sinfo sections | Node charging and displayed fields have local meanings | Generic Slurm field interpretations can mislead | Need site accounting and actual configuration |
| Different phases need different resources; Dependent Jobs | Dependency chains can separate preparation, computation and postprocessing allocations; example | Its example sizes illustrate phases, not optimal values | Later static analysis should account for phase structure |
| Submission location and limits; Dependent Jobs warning | The page restricts resource changes and submission from compute nodes | Treat these as TACC operational statements | Do not generalize to every Slurm deployment |
| Pending does not mean defective; pending-reason table | Policy, reservation, priority and dependencies can delay eligible jobs | Start estimates are described as rough | Queue-state classification needs runtime and policy evidence |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Supported official guide | Establishes published local advice |
| Context and currency | Concern: Stampede3 page contains a Lonestar reference in qlimits text | Do not reuse specific defaults without verification |
| Basis of assertions | Policy/mechanism and examples | No performance effect estimate |
| Completeness | Good state/dependency qualifications; no workload measurements | Context for interpreting diagnostics |
| Dependence and interests | Slurm-derived commands; source family not independently traced | No independent empirical corroboration |
| Empirical credibility | Not applicable to an experiment | Not evidence of script prevalence |

Include as contextual guidance; it adds counterexamples to simplistic idle-node or pending-job rules. No additional performance warnings elsewhere at TACC are ruled out by this bounded reading.
