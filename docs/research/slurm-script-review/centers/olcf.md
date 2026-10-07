# Oak Ridge Leadership Computing Facility PyTorch on Frontier

## Source and full reading

- Source: [PyTorch on Frontier](https://docs.olcf.ornl.gov/software/analytics/pytorch_frontier.html), retrieved/read 2026-10-03. Official OLCF documentation. The examples name PyTorch 2.10.0, ROCm 7.1.1 and CPE 26.03; these are the page's environment, not independently tested recommendations.
- Discovery query: `site:olcf.ornl.gov Frontier user guide job best practices srun`. Chosen because it directly documents efficient Slurm/GPU launch configuration. The much broader Frontier User Guide and linked sbcast/vendor guides remain unread here.
- Source files: `/private/tmp/icpe-slr-corpus/centers/olcf-pytorch.html`, `.txt`, `.structure.json`.
- Parent Codex AI read the whole named page in consecutive text ranges 1–300 and 301–594 (4,062 words), including full Python/batch/build examples, troubleshooting and resources. All three HTML `details` bodies were included; no substantive images were present. Code was read, not executed.
- Status: full read, include as application/site-specific guidance. Human eligibility, claim verification and completeness checking: pending.

## Passage records

**Synthesis use.** Site-specific launcher, storage and runtime advice. Single-core confinement supports both concurrency and placement; device remapping and harmless warnings remain qualifications.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Launcher affinity conflicts; Torchrun and Other Distributed Launchers | OLCF reports poor placement with certain distributed launchers and recommends srun; diagnostic examples | The nested-launch example binds processes to one core; correct alternatives can depend on application integration | Diagnose effective allocation/masks, not merely the word `torchrun` | PyTorch on Frontier | Effective concurrency; Placement and visibility | Advice; Support |
| Local versus physical GPU identifiers; Example Usage / NUMA discussion | One assigned GPU can appear as device zero; NUMA suggestions are diagnostic | Suggested physical GPU IDs must not be blindly passed to device selection | Needs visibility remapping and actual process affinity | PyTorch on Frontier | Placement and visibility | Advice; Qualification |
| Environment startup location; Environment Location | Node-local environment staging is recommended over network storage at scale | Broadcasting has overhead; persistence and purge behavior differ | Need scale, file traffic and storage context | PyTorch on Frontier | Storage and staging; Preparation and runtime environment (preparation location and repetition) | Advice; Qualification |
| Distributed transport; RCCL Network Plugin | Correct network plugin enables the high-speed interconnect | Initialization, library paths and single-node behavior matter | Missing environment variables can be supplied by modules | PyTorch on Frontier | Preparation and runtime environment (runtime compatibility) | Advice; Qualification |
| Tuning can harm another communication path; Alternative Rendezvous | Alternative protocol targets RCCL and may impair MPI | Both allocation flag and runtime setting are required in this configuration | Preserve workload-specific tradeoff | PyTorch on Frontier | Preparation and runtime environment (runtime policy tuning) | Advice; Qualification |
| Network/interface/cache choices; manual plugin configuration | Certain monitor/interface choices can cause hangs/deadlocks | Advice is tied to the stated Frontier software stack | Site/version context required | PyTorch on Frontier | Preparation and runtime environment (runtime compatibility) | Advice |
| Library initialization order; MPICH mpi4py Errors | Import order can affect reported affinity errors | Advice assumes core mapping is already correct | Error text alone does not identify a script resource error | PyTorch on Frontier | Preparation and runtime environment (runtime compatibility) | Advice; Qualification |
| Harmless warnings and mutable storage; c10d Socket Warnings / Dataset Cache | Some socket warnings are benign; cache placement trades quota against purge exposure | Backend and actual fallback behavior matter | Preserve negative cases and data-lifetime constraints | PyTorch on Frontier | Storage and staging; Preparation and runtime environment (runtime compatibility) | Qualification |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Supported official operator guide | Evidence of Frontier advice |
| Context and currency | Versions and topology context are explicit, but page is mutable | Pin/recheck before implementing checks |
| Basis of assertions | Examples, operational reports and preliminary timing claims | Do not promote illustrative timings to controlled effect estimates |
| Completeness | Useful launcher, protocol, plugin and warning exceptions | Conditional catalog entries are possible |
| Dependence and interests | Some recommendations attributed to HPE/AMD; tutorials adapted | Not independent replications of vendor claims |
| Empirical credibility | Timing claims lack workload/repetition detail and raw results | No general slowdown magnitude extracted |

Include. The important transfer is that nested launchers, modules, resource visibility and topology jointly determine execution. Universal bans on a launcher, or mandatory explicit environment assignments already supplied by modules, would overstate this source.
