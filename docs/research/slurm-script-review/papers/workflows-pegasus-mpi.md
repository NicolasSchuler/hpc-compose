# Enabling Large-scale Scientific Workflows on Petascale Resources Using MPI Master/Worker

## Identity and relevance

- Authors/year/status: Mats Rynge, Gideon Juve, Karan Vahi, Scott Callaghan, Gaurang Mehta, Philip J. Maechling, Ewa Deelman; XSEDE 2012 conference paper.
- DOI/source: [10.1145/2335755.2335846](https://doi.org/10.1145/2335755.2335846); [author manuscript](https://scitech.group/files/publications/rynge2012pmc.pdf).
- Edition/retrieval/path: unversioned eight-page author PDF, retrieved 2026-10-03 at `/private/tmp/icpe-slr-corpus/workflows/pegasus-mpi.pdf`; publisher edition not compared. The manuscript's copyright line contains template text; the verified DOI above comes from bibliographic discovery, not that line.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence**, describing explicit graph grouping, cores per node and MPI launch choices that enable a fine-grained workflow under queue/network constraints (questions 1, 3, 4).
- Family: Pegasus clustering/PMC and CyberShake; earlier Montage experiments are a different workload but related method. References to earlier CyberShake metrics are not independent measurements made here.

## Full-reading receipt

- **8 pages**, verified with `pdfinfo`; complete sequential untruncated reads **1-4, 5-8**.
- Sections 1-7, all six figures and all 25 references covered. No tables, appendices or designated supplement. Figure 5's hazard map illustrates the science, not a runtime benchmark.
- Visual inspection: p. **7**, checking the detailed workflow-to-80-job mapping and the memory-driven eight-of-twelve-core choice. Other figures and task/edge format were clear in extracted text and accompanying prose.
- No linked implementation artifact audited or experiment rerun. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: §3.3 p. 4 requires a shared filesystem and process forking; §3.6 p. 5 flushes a rescue log after each successful task; §5 p. 8 explicitly says core count and walltime are still chosen manually by experience/trial and error.

## Research question, design, and context

The paper asks how existing serial scientific programs can run as large workflows on petascale machines with limited compute-node networking and policies favoring large MPI jobs. Pegasus partitions a task DAG into subgraphs and wraps each in a self-contained MPI master/worker job (PMC). Rank zero dispatches executable processes to workers; workers fork tasks and report success/failure. Pegasus can select horizontal, runtime-based horizontal or user-label grouping; grouping and execution mechanism are separate choices. Previous sequential clustering reduces queue overhead but removes available internal parallelism. PMC retains subgraph dependencies and executes ready tasks concurrently without external TCP connections.

Evidence is a system/design and deployment case study, not a controlled performance experiment. On NICS Kraken's Cray XT5 environment, scripts run on service nodes and `aprun` launches through ALPS. The paper reports user limits of five running and five ready jobs, and priority for jobs above 32,000 cores. These are historical site conditions, not general HPC rules. CyberShake's first phase uses two large wave-propagation MPI jobs; its second requires roughly 840,000 task executions for a location, partitioned here into 78 seismogram workflows with over 10,000 tasks each. Each post-processing partition becomes one 40-core PMC allocation spanning five 12-core nodes, using eight cores per node for memory requirements. There are no runtime distributions, speedups, repeated trials, utilization measurements or matched alternative runs reported in this paper.

## Extracted evidence

**Synthesis use.** This design/deployment record establishes methods for dependency-preserving grouping, task recovery and launch compatibility, with memory-driven unused cores as a concrete benign case. It reports feasibility and configuration rather than measured efficiency or speedup; manual resource/walltime estimation and unevaluated recovery remain explicit limits.

| Claim/practice | Locator | Source-supported finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Partition grouping changes batch-visible job count | §§3.7-4 pp. 5-7, Fig. 6 | The configured CyberShake execution appears as 80 MPI jobs: two wave-propagation jobs plus 78 PMC jobs for seismogram partitions. | The text distinguishes 78 PMC instances from the figure caption's looser wording that all 80 are PMC jobs. No measured scheduling-speed ratio. | Deployment observation | Task granularity and scheduler load | Method; Background: configured grouping reduces batch-visible jobs without measured speedup |
| Leaving cores unused can be intentional | §4 p. 7 | Each five-node post-processing job uses 40 cores, eight of twelve cores per node, to obtain the application's required memory per core. | No exact memory requirement is supplied. This directly qualifies rules that classify every unused core as an error. | Configuration observation | Capacity and scaling | Qualification: unused cores intentionally supply sufficient memory per active worker |
| Launch mechanism must fit site networking and process capabilities | §§1, 3.3 pp. 2, 4 | MPI communication avoids the external TCP connections required by their earlier Glidein approach; PMC still requires shared executable/data storage and permitted child-process creation. | Describes this implementation and Kraken environment, not an inherent limitation of every pilot system. | Design and deployment observation | Preparation and runtime environment (runtime compatibility); Storage and staging | Method; Background; Qualification: launch design requires storage and process capabilities |
| Grouping and parallel execution are distinct settings | §§3.2, 3.7 pp. 3-5 | Users separately choose how tasks are clustered and whether the resulting cluster runs sequentially or through PMC, which preserves a DAG's internal parallelism. | Dependencies and allocated worker count bound realizable concurrency; no quantitative comparison here. | Implementation capability | Task granularity and scheduler load; Steps and lifecycle | Method; Background: grouping and dependency-aware parallel execution are distinct capabilities |
| Walltime/resource estimation remains necessary | §5 pp. 7-8 | Core count, walltime and partition boundaries are manually selected by application developers; automatic partition/resource estimation is future work. | Authors state performance/utilization sensitivity but do not quantify an optimum. | Explicit limitation | Capacity and scaling; Time requests; Task granularity and scheduler load | Qualification; Method: manual partition/resource estimates remain necessary |
| Grouped jobs need task-level recovery | §3.6 pp. 4-5 | Successful tasks are logged/flushed; failed tasks retry, permanent failures block descendants, and restart skips successful tasks using a rescue file. | Defined behavior, not evaluated fault-injection reliability or I/O cost. | Design | Steps and lifecycle | Method; Background; Qualification: specified task-level recovery without reliability evaluation |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | One selected production application/platform, with concrete resource configuration. | Valuable configuration counterexample; no prevalence inference. |
| Measurement/comparison | Feasibility and task mapping reported; quantitative efficiency claim is unsupported by measured timings here. | Do not extract a performance effect size or call it a benchmark. |
| Dependence/uncertainty | Same developers/application, no repetitions or uncertainty. | Deployment observation only. |
| Transparency/reproducibility | DAG format, algorithm, recovery behavior and allocation geometry described; software versions and exact task inputs not packaged. | Reproduction remains limited. |
| Context/transferability | Historical Cray networking/queue policy; memory-per-core logic generalizes conditionally. | Slurm transfer needs site and workload information. |

## Implication for the Slurm review

- Contribution: supports checks of grouping versus available DAG parallelism and a required exception for deliberately reduced ranks per node to meet memory needs; establishes longstanding prior art for multi-step execution inside one batch allocation.
- Does not establish: speedup, optimal resource size, Slurm-specific semantics or universal incompatibility of pilots with restricted networks.
- Information requirement: resolved workflow dependencies, per-task memory/parallelism, requested node/rank layout, walltime estimates and site execution capabilities.
- Qualifications: allocation underfilling may be justified; a grouped job can fail or run out of walltime, making recoverability material; task grouping does not automatically exploit parallelism.
- Follow-ups, unread unless separately recorded: *Metrics for Heterogeneous Scientific Workflows* (CyberShake); *Experiences with Resource Provisioning for Scientific Workflows Using Corral*; workflow clustering study in this lane.
- Decision: **Include, Supporting HPC evidence, full_read**, as design/deployment evidence without quantitative performance effect; human validation pending.
