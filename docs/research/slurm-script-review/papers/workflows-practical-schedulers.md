# Three Practical Workflow Schedulers for Easy Maximum Parallelism

## Identity and relevance

- Authors, year, venue/publication status: David M. Rogers; read 2021 preprint. ArXiv lists the later Software: Practice and Experience 53(1), 99-114 (2023) article; that edition was not compared.
- DOI/arXiv and primary source URL: [arXiv:2110.11461v1](https://arxiv.org/abs/2110.11461v1); related DOI [10.1002/spe.3047](https://doi.org/10.1002/spe.3047).
- Exact edition, retrieval date, local source path: v1, 21 October 2021; retrieved 2026-10-03 at `/private/tmp/icpe-slr-corpus/workflows/practical-schedulers.pdf`.
- Reader and lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance class and connection: **Supporting HPC evidence**. Measures how job-step launches, task-server dispatch, static work assignment and startup costs constrain useful task granularity inside batch allocations (questions 1, 3, 4).
- Related reports/study family: pmake/dwork/mpi-list; the cited Task Bench supplies the minimum-effective-granularity concept and external comparisons, not another experiment conducted here. Chemical/docking production uses motivate the tools but are not the controlled benchmark. Preprint and journal article count once.

## Full-reading receipt

- Total and consecutive ranges: **11 pages**, verified by `pdfinfo`; complete untruncated sequential reads **1-4, 5-8, 9-11**.
- Coverage: introduction/comparison pp. 1-3; designs and examples pp. 3-6; evaluation pp. 6-7; results pp. 7-9; discussion pp. 9-10; conclusions, availability and acknowledgements pp. 10-11; all 32 references p. 11. All four tables, five figures (including listings/pseudocode) read. No appendices.
- Visual inspection: pp. **8-9**, resolving Figure 4 efficiency axes, Table 4 bold per-task costs, Figure 5 pie-chart breakdowns and contradictory text on p. 9. Listings and design diagrams were legible in extracted text.
- Supplementary items: software and workflow-timing repositories are linked on p. 10; code/data and journal edition were not audited or rerun. No separately designated supplement identified.
- Status: **full_read** of v1. Human validation: **pending; produced by an AI reader**.

Reading observations: p. 6 defines the 50% work/overhead crossover rather than a universal acceptable efficiency; p. 7 makes the central-server capacity depend on worker count; p. 8 explicitly excludes one-time startup from the efficiency plot; p. 10 says data lifecycle management remains unresolved.

## Research question, design, and context

The paper asks how three deliberately small workflow implementations differ in overhead and minimum useful task size. `pmake` launches shell/MPI job steps with file-based dependencies; `dwork` serves a task list to already-running clients; `mpi-list` uses static distributed lists and bulk synchronization. Their interfaces serve different workloads, so this is a mechanism comparison rather than interchangeable feature-equivalent products.

Synthetic weak-scaling tests run on Summit nodes with two POWER9 sockets, six V100 GPUs and 42 usable CPU cores. One MPI rank runs per GPU. Matrix multiplications use single-precision square tiles of size 256-8192, with 1,024 kernel executions per rank. pmake/dwork group 256 iterations per task; mpi-list executes local loops. pmake repeatedly incurs step/GPU-allocation startup; the other tools amortize it. Communication needed by a hypothetical full scientific matrix problem is omitted. Software versions and two commits appear in Table 3: CUDA/blaspp versus Python 3.7.10, mpi4py 3.0.3, CuPy 8.5.0 and different CUDA versions. Baseline single-GPU timings normalize those call-path differences.

Results reach 6,912 ranks/1,152 nodes (with intermediate 6, 60 and 864-rank measurements). The metric is ideal single-GPU compute time divided by actual per-task time; minimum effective task granularity is the task size at 50% efficiency. One-time startup is separate. Repetition counts, randomization and uncertainty intervals are not reported; constant overhead entries are averaged across runs. Production-use descriptions do not extend this controlled benchmark to full-machine realistic workflows.

## Extracted evidence

**Synthesis use.** The synthetic comparisons contribute methods and conditional measurements for separating per-task launch, dispatch, synchronization and one-time startup costs. Grouping, libraries and workflow semantics differ; startup exclusions, idle-tail tradeoffs and historical Summit execution prevent a portable Slurm threshold or universal batching choice.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| A fresh job-step/program launch can dominate fine tasks | §§3-4 pp. 6-8; Table 4, Fig. 5 | pmake repeatedly pays `jsrun` and GPU allocation costs. Table 4 gives launch times 0.987 s at six ranks and 3.823 s at 6,912; GPU allocation is listed as 1.81 s. | Historical Summit/jsrun and this program; not a Slurm `srun` latency bound. Step size and startup amortization are part of the configuration. | Measurement | Task granularity and scheduler load | Support; Qualification: historical job-step and GPU-allocation costs depend on grouping |
| Central task-server throughput sets a size-dependent granularity limit | §§3-5 pp. 7-9 | dwork reports roughly 23 microseconds per task interaction and a finite server dispatch rate; minimum useful task size increases with concurrent workers. | Two-level forwarding tree still reaches one server. The 44,000-worker/one-second example on p. 9 is a capacity illustration, not a benchmark at that size. | Measurement plus analytical explanation | Task granularity and scheduler load | Support; Method; Qualification: server capacity depends on worker count |
| Static work assignment shifts overhead to tail synchronization | §§3-4 pp. 6-8; Table 4 | mpi-list's overhead is the spread between fast and slow ranks; table synchronization times increase from 0.09 to 0.47 s per 1,024 tasks across six to 6,912 ranks. | In-memory map/reduce-style work and balanced assigned counts; not arbitrary dynamic DAGs. | Measurement/mechanism | Task granularity and scheduler load; Steps and lifecycle | Support; Qualification: static assignment shifts costs to tail synchronization |
| Startup must be included when evaluating short allocations | Fig. 4/Table 4 p. 8; §5 p. 9 | Efficiency plot excludes one-time startup. Python imports rise from 1.05 s (six ranks) to 26.65 s (6,912). | Author suspects filesystem contention and suggests Spindle; that cause/remedy is not tested here. | Measurement; author hypothesis | Task granularity and scheduler load; Storage and staging; Preparation and runtime environment (preparation location and repetition) | Support; Qualification: startup measured separately; filesystem cause/remedy untested |
| Granularity selection trades overhead against idle tails | §3 p. 6; §6 p. 10 | Tasks larger than the crossover amortize overhead, while the final task may leave other allocated workers idle; scheduling architecture changes the crossover's dependence on scale. | Crossover at 50% is a characterization, not a recommended efficiency target or universal batching size. | Method and interpretation | Task granularity and scheduler load; Capacity and scaling | Method; Qualification: crossover and idle-tail costs do not define a universal target |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Controlled kernels isolate launch/dispatch costs relevant to pilot configuration; one machine and no full workflow communication. | Transfer mechanisms, not end-to-end science speedups. |
| Measurement/comparison | Per-tool baselines and cost breakdowns are useful; grouping, libraries and semantics differ. | Compare deployment patterns, not a pure language/runtime effect. |
| Dependence/uncertainty | No repetition count or error bars; single author's systems and platform. | Do not treat precise table values as stable portable constants. |
| Transparency/reproducibility | Versions, commits and reproduction-script link supplied, but not inspected here. | Independent replication remains pending. |
| Context/transferability | Batch-inside-MPI execution is relevant; data management and general task graphs are intentionally limited. | Workload structure, rank count and runtime evidence are necessary for rules. |

Reporting caveats: p. 7 labels a condition “846 ranks” while plots/table use 864. More materially, p. 9 first gives mpi-list about 0.3 ms and then calls its granularity the largest, 1-5 seconds, inconsistent with the preceding results that assign multi-second overhead to pmake. The conclusion also uses a 23-millisecond loaded latency, distinct from the 23-microsecond primitive. Preserve these context/label issues; use the explicit measured components above rather than silently repairing the text.

## Implication for the Slurm review

- Contribution: a measurement design for deciding whether task launch/initialization is large relative to useful work; separate per-task, per-workflow and synchronization costs. Supports conditional grouping/amortization advice.
- Does not establish: an exact Slurm launch threshold, universal optimum batch size, superiority for heterogeneous workflows, or algorithm correctness from performance data.
- Information requirement: launch pattern and resource/task grouping from scripts; intended task dependencies/data lifetime; runtime launch, initialization, duration and tail distributions at the relevant scale.
- Qualifications: larger groups can increase idle tails; persistent workers need compatible workflow semantics; startup omitted from plotted efficiency; reporting inconsistencies above.
- Follow-up references (unread): [2] Task Bench; [29] Massively Parallel Loading; [11] Using Pilot Systems; [15] FireWorks only if concrete configuration evidence is found.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation and publisher-edition comparison pending.
