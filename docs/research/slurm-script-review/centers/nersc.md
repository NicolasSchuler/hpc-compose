# NERSC Best Practices for Jobs

## Source and full reading

- Source: [Best Practices for Jobs](https://docs.nersc.gov/jobs/best-practices/), retrieved and read 2026-10-03; no page-specific revision was established. Official NERSC guidance, chiefly Perlmutter with Cray-specific mechanisms.
- Discovery: known-item pilot during prerequisites preparation; retained in the center frame. Linked examples, manuals and workflow pages are separate unread documents.
- Boundary: entire named webpage, including all code, notes, huge-page exceptions and task-packing conclusion. Saved HTML/text: `/private/tmp/icpe-slr-readings/prerequisites-nersc-best-practices.html` and `.txt`.
- Reader: parent Codex AI. Full article was read during preparation and reread here without truncation. All tables/code and substantive expandable examples covered; no substantive image was present in the extracted article. The full NERSC documentation website was not read.
- Status: full read, include as official guidance. Human eligibility, claim verification and full-source completeness checking remain pending.

## Passage records

**Synthesis use.** Conditional operator advice on storage, startup, requests and task organization; core specialization and runtime tuning retain workload-specific exceptions. No measured loss or prevalence is inferred.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Production I/O location; opening section | Prefer scratch to home/CFS for production runs; storage-role explanation | Separate durable source/software storage from temporary high-throughput data; scratch can be purged | Requires resolved paths, site filesystem roles and I/O behavior | Best Practices | Storage and staging | Advice |
| Walltime and chaining; Time Limits / Long Running Jobs | Shorter feasible jobs and checkpointed chains can improve throughput; scheduling explanation | Restart support and useful work between checkpoints are prerequisites | No universally correct walltime can be inferred from text | Best Practices | Time requests; Steps and lifecycle | Advice; Qualification |
| Scheduler query load; Limit Your Queries | Aggregate query traffic can overload Slurm and trigger response delays; operator prescription | The stated aggregate rate is NERSC-specific and includes concurrent jobs | Count/rate requires control-flow and cross-job runtime context | Best Practices | Task granularity and scheduler load | Advice |
| Preparation inside allocation; Improve Efficiency | Prepare lightweight environments/input before consuming compute allocations; prescription | Guidance names compilation, setup and small preprocessing, not unrestricted production work on login nodes | Distinguish optional preparation from work requiring compute resources | Best Practices | Preparation and runtime environment (preparation location and repetition) | Advice; Qualification |
| Software startup I/O; Performance at Scale | Containers, broadcasting, or suitable shared storage reduce startup pressure; operator advice | Small versus complex software stacks, dependent libraries and linker rpath affect the proposed route | Absence of broadcasting is not automatically an error | Best Practices | Storage and staging | Advice; Qualification |
| Temporary broadcast paths; Slurm sbcast | Use unique destinations and copy needed libraries; example and explanation | Existing paths, permissions and library resolution matter | Needs path/data-flow and effective library search semantics | Best Practices | Storage and staging; Preparation and runtime environment (runtime compatibility) | Advice |
| Read-only cached input; Read Your Data | Repeated unchanged reads may benefit from a read-only DVS mount; explanation | Cache delay makes actively changing data unsuitable | Requires mutability and filesystem context | Best Practices | Storage and staging | Advice; Qualification |
| Filesystem availability; File System Licenses | Explicit dependencies can avoid failure or conservative holds; site mechanism | NERSC's automatic fallback and named licenses apply | This is conditional execution/queue evidence, not measured speedup | Best Practices | Storage and staging; Steps and lifecycle; Effective submission semantics (resolution mechanism) | Advice; Qualification |
| System-noise isolation; Core Specialization | Recommends reserving a small number of cores; prescription | Site wrappers and batch versus interactive behavior qualify flags | Intentional idle cores must not be labeled waste by arithmetic alone | Best Practices | Placement and visibility; Capacity and scaling; Effective submission semantics (valid resolution context) | Advice: Placement and visibility; Qualification: Capacity and scaling; Background: Effective submission semantics (valid resolution context) |
| Communication-aware placement; Process Placement | Placement can matter for communication patterns; examples | Rank ordering and grid tools depend on workload and Cray MPI | Effective topology and communication structure are needed | Best Practices | Placement and visibility | Advice; Qualification |
| Huge pages; Hugepages including avoid/THP subsections | May help translation/network behavior but can cause allocation problems or slowdown; mechanism and exceptions | Fragmentation, steering processes, memory behavior and module/runtime settings matter | Preserve beneficial and adverse cases; no blanket missing-module warning | Best Practices | Preparation and runtime environment (runtime policy tuning) | Advice; Qualification |
| Small-task organization; Task Packing | Shared QOS, workflow bundling and arrays are alternatives; prescription | Packing discussion explicitly concerns independent serial tasks | Task independence, allocation size and scheduler context are needed | Best Practices | Task granularity and scheduler load | Advice; Qualification |

The account-selection paragraph is administrative guidance and was not normalized as a performance warning. Source superlatives about container or broadcast performance are retained as operator advice, not adopted as application-independent measured facts.

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Supported: official operator documentation | Supports what NERSC advises |
| Context and currency | Concern: living page, mixed system-specific commands, no pinned revision | Recheck before implementation or publication |
| Basis of assertions | Mostly explanations and prescriptions, without controlled datasets | No quantitative causal effect extracted |
| Completeness | Useful explicit exceptions for huge pages, caching, rpath and scratch | Keep those exceptions in catalog rules |
| Dependence and interests | Operator advice builds on vendor features; originating studies not traced | Not independent experimental corroboration |
| Empirical credibility | Not applicable to a controlled estimate; no such estimate supplied | Use to define candidate practices, not prevalence or savings |

Include with these limits. Contrast login-node preparation with guidance against heavy login-node computation, and core specialization with studies finding benefits from occupying all cores; these can be different contexts rather than contradictions.
