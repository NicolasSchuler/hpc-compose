# CSCS Slurm and shared-resource guidance

## Source and full reading

- Sources: [Slurm](https://docs.cscs.ch/running/slurm/) and [Fair Usage of Shared Resources](https://docs.cscs.ch/policies/shared/), retrieved/read 2026-10-03. Official CSCS documentation for Alps vClusters, including GH200 and Eiger nodes.
- Discovery: `site:docs.cscs.ch Slurm best practices performance`. Node/application-specific pages and linked tools were not separately read.
- Saved stems: `/private/tmp/icpe-slr-corpus/centers/cscs-slurm` and `cscs-shared` (`.html`, `.txt`, `.structure.json`). Parent Codex AI read all 718 lines (6,938 words) of Slurm, including six details bodies, all scripts and output; the Eiger topology figure was visually read in the browser. Initial tool-output truncation was repaired by rereading lines 330–718. The shared-resource page was read entirely: 41 lines, 476 words, no substantive figures/expanders.
- Status: two full documents, one producer; include. Human eligibility, completeness and claim checks pending.

## Passage records

**Synthesis use.** Separate Slurm launch/runtime advice from shared-service policy; retain GPU-sharing tradeoffs, valid defaults and experimental tuning limits.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| MPI plugin mismatch; MPI plugins | An incompatible PMI plugin can fail or silently start independent rank-zero processes | Defaults differ by cluster; environment can supply the setting | Resolve linked MPI runtime, defaults and launch options | Slurm | Preparation and runtime environment (runtime compatibility); Effective submission semantics (valid resolution context) | Advice: Preparation and runtime environment (runtime compatibility); Qualification: Effective submission semantics (valid resolution context) |
| CPU/GPU affinity; GH200 | Multiple ranks may unintentionally choose one GPU | Deliberate sharing can benefit from MPS; application choice matters | GPU visibility alone does not prove actual device use | Slurm | Placement and visibility; Capacity and scaling | Advice: Placement and visibility; Qualification: Capacity and scaling |
| NUMA and thread placement; AMD/OpenMP | Mapping affects locality; fewer ranks can benefit threaded codes | No universally optimal mapping; non-OpenMP runtimes differ | Need topology, runtime and workload | Slurm | Placement and visibility; Capacity and scaling | Advice: Placement and visibility; Qualification: Capacity and scaling |
| Concurrent steps; node sharing | Step resource reservations can serialize intended concurrency | Subdivide resources, background and wait; whole-node policy differs by cluster | Allocation exclusivity and step exclusivity have different roles | Slurm | Steps and lifecycle; Effective submission semantics (resolution mechanism) | Advice; Qualification |
| GPU sharing; multiple steps per GPU | MPS sharing may improve throughput while slowing individual tasks | Current example assumes similar task requirements and durations | Separate throughput from task latency | Slurm | Capacity and scaling; Preparation and runtime environment (runtime policy tuning) | Advice; Qualification |
| Power and page policies; Slurm features | CPU/GPU power competition and transparent huge pages can affect performance | Power caps are experimental on named systems; page coalescing can hurt latency | Tuning advice needs deployment and workload evidence | Slurm | Preparation and runtime environment (runtime policy tuning) | Advice; Qualification |
| Shared services; Fair Usage | Bursts of submissions and heavy login-node activity disrupt shared services | Limits and permissible setup work are site-specific | Do not invent a universal query-rate threshold | Fair Usage of Shared Resources | Task granularity and scheduler load; Preparation and runtime environment (preparation location and repetition) | Advice; Qualification |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Official site guide and policy | Credible report of local configuration |
| Context and currency | Explicit experimental and under-construction sections | Distinguish deployed, planned and example behavior |
| Basis of assertions | Operational observations and command demonstrations | No controlled timing estimates extracted |
| Completeness | Exceptions and diagnostics are detailed | Strong support for conditional interpretation |
| Dependence and interests | Vendor definitions quoted, site configuration added | Do not count vendor explanations as independent tests |
| Empirical credibility | No sampling or repetitions for performance assertions | Does not estimate script prevalence |

The flag table incorrectly describes tasks-per-node as a node count; surrounding examples disambiguate it. One wrapper explanation also describes GPU visibility differently from the actual MPS environment code. Treat examples as source material requiring verification, not executable reference implementations. This review ran none of them.
