# RADICAL-Pilot and Parsl: Executing Heterogeneous Workflows on HPC Platforms

## Identity and relevance

- Authors/year/status: Aymen Alsaadi, Logan Ward, Andre Merzky, Kyle Chard, Ian Foster, Shantenu Jha, Matteo Turilli; read revised 2022 preprint, originally deposited 2021.
- Source/edition: [arXiv:2105.13185v2](https://arxiv.org/abs/2105.13185v2), 30 August 2022; retrieved 2026-10-03 at `/private/tmp/icpe-slr-corpus/workflows/radical-parsl.pdf`. Publisher edition/DOI not verified for this record.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence**, connecting per-task resource specifications, MPI launcher behavior and persistent function execution with measured scaling (questions 1, 3, 4).
- Family: RADICAL-Pilot/Parsl/RPEX; Colmena and IWP examples. Earlier RP leadership-system and Summit measurements are related reports, not independent replications. The Colmena HTEX comparison reuses a prior publication rather than a matched baseline here.

## Full-reading receipt

- **8 pages**, verified with `pdfinfo`; complete sequential untruncated reads **1-4, 5-8**.
- Sections I-VI, acknowledgements and all 26 references; Tables I-III and Figures 1-6, no appendix or designated supplement.
- Visual checks pp. **5-6 and 8**, verifying scaling values, axis/task/node labels and the large launch-wait region in Figure 6. Other diagrams and chart captions read in text.
- No code/data artifact audited or experiments reproduced. **full_read**; human validation **pending; AI-produced**.

Beyond-abstract observations: §IV.D requires an API extension for task cores/threads/GPUs; §V distinguishes busy processing time from elapsed workflow time; §VI proposes bulk submission as future work rather than claiming it was tested.

## Research question, design, and context

The paper integrates Parsl's dependency-aware workflow interface with RP's heterogeneous task runtime, using RPEX to translate task objects and a separate RP MPI-function executor. The executor launches MPI once, loads mpi4py once, and assigns private intra-communicators to incoming functions. This is distinct from per-task MPI executable launch. Explicit CPU/GPU/process metadata is added to the user interface because RP needs resource requirements per task.

Experiment 1 runs no-op MPI Python functions on Expanse (128 CPU cores/node) and Frontera (56 cores/node), each function spanning two nodes with respectively 256 or 112 ranks. Strong-scaling task sets are 32,000 and 512,000; weak-scaling plots reach 32 and 512 nodes. Metrics are total processing time (TPT, excluding idle/wait but including infrastructure/communication overhead) and tasks/TPT. Experiment 2 runs a synthetic Colmena-like sequence of single-core Python pre/post-processing and approximately 100-second full-node MPI simulations through TACC `ibrun`, on 32-256 Frontera nodes. IWP performs CPU tiling and GPU inference using MPI functions, with two GPUs/eight CPU cores per task; Table III evaluates 2-16 GPU nodes (Frontera RTX nodes have 16 cores/four GPUs).

Experiment 2's elapsed time includes idle/wait; RP overhead is contained within RPEX overhead and must not be added again. Means and plus/minus values are reported, but the uncertainty statistic, repetition count and exact software versions are not defined. Colmena is a performance surrogate, not an evaluation of scientific ML accuracy or search quality.

## Extracted evidence

**Synthesis use.** The integration record contributes task-resource and persistent-function execution methods plus launcher/granularity measurements. No-op functions, synthetic workflows and different timing boundaries constrain the effects; launch stalls are site specific, and proposed batching or communicator reuse are not demonstrated remedies or defect-frequency evidence.

| Claim/practice | Locator | Finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Heterogeneous tasks need explicit resource requirements | §IV.C-D pp. 3-4 | Integration extends Parsl task interfaces to specify CPU/GPU cores, threads and process requirements before RP schedules them. | Capability/design evidence, not measured frequency of incorrect declarations. | Implementation | Effective concurrency; Capacity and scaling; Steps and lifecycle | Method; Background: explicit heterogeneous-task resource interfaces, not incorrect-declaration counts |
| Launch cost can dominate at larger allocation size | §V.B pp. 6-8, Table III, Fig. 6 | Colmena weak-scaling elapsed time is 636.5 ±0.6 s at 128 nodes and 1,891.8 ±61.6 s at 256. At 256 nodes the measured launch-wait region dominates, with average launching time about 1,791.2 s. | Same synthetic task pattern, greater concurrent scale; attributed to `ibrun` waits. No alternative launcher is tested in this paper. | Measurement/attribution | Task granularity and scheduler load | Support; Qualification: scale-dependent launcher waits without an alternative-launcher test |
| Overhead components must retain their boundaries | §V pp. 4, 6 | TPT excludes idle/wait; elapsed time includes it. RPEX overhead is Parsl plus RP overhead, while launch stalls are visible in resource/event timelines. | These measures are not interchangeable resource efficiency or additive independent costs. | Method | Not assigned | Method; Qualification: processing, elapsed and nested overheads have distinct boundaries |
| Communicator setup is a granularity cost | §V.A pp. 5-6, Table II | Frontera weak-scaling TPT rises from 231.3 ±6.1 s at eight nodes to 303.7 ±17.5 at 512; throughput grows from 34.6 to 1,696.7 tasks/s. | No-op functions and fixed two-node task shape. Reusing/caching communicators for homogeneous short functions is suggested, not benchmarked. | Measurement; proposed remedy | Task granularity and scheduler load | Support; Qualification: no-op communicator overhead; caching remedy untested |
| MPI function execution supports a different resource shape | §V.B.2 p. 7, Table III | IWP strong-scaling elapsed time for 256 total tasks falls from 10,620.3 ±34.0 s at two nodes to 1,344.6 ±51 at sixteen; RPEX overhead remains about 5-7 s. | No independent alternative-runtime baseline; task population and evaluated node range matter. | Measurement | Task granularity and scheduler load; Capacity and scaling | Support; Qualification: selected task-shape scaling without an independent runtime baseline |
| Per-task streaming may require batching at scale | §VI p. 8 | Current RPEX submits tasks one by one; bulk submission is under development to reduce short-task overhead. | Author proposal, not a demonstrated gain. | Limitation/future work | Task granularity and scheduler load | Method; Qualification: bulk submission is proposed, not evaluated |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Two HPC sites, no-op stress tests, one synthetic and one image-processing case. | Useful task-shape/launch mechanism evidence; no workload prevalence claim. |
| Measurement/comparison | Explicit task geometry and phase accounting; prior-work HTEX comparison differs in supported task type. | Do not infer matched superiority over Parsl alone. |
| Dependence/uncertainty | Plus/minus values lack defined statistic/repeat count; same ecosystem. | Do not treat these as confidence intervals or independent corroboration. |
| Transparency/reproducibility | Architecture and table values provided; exact versioned reproduction package absent. | Replication pending. |
| Context/transferability | Launcher-specific limit on historical Frontera; private communicators support heterogeneous functions. | Configuration choice needs task duration and site/runtime evidence. |

Reporting concerns: Table I's combined application node/GPU ranges do not match IWP's 2-16-node Table III; IWP prose discusses a 128-node threshold unsupported by its reported range. The statement of 256 concurrent IWP tasks appears to conflate total tasks with concurrency and cannot be accepted from the listed GPU geometry. The weak-scaling discussion treats overlapping error bars as evidence of low statistical significance without defining the bars or a test; some tabulated intervals plainly do not overlap. Use explicit Table III ranges and descriptive comparisons, not those generalized claims. Terms such as “exponential” scaling are also not fitted models.

## Implication for the Slurm review

- Contribution: task-level CPU/GPU/process declarations, launch-mode selection and concurrency can affect elapsed time; measure launch waits separately from useful work and middleware bookkeeping.
- Does not establish: a universal 128-node threshold, a tested bulk-submission or communicator-cache improvement, or performance equivalence for all heterogeneous workflows.
- Information requirement: task type/parallelism, per-task resources, chosen launcher and concurrency, plus runtime phase evidence and site environment.
- Qualifications: persistent MPI functions differ from standalone executables; changing launch mechanisms may require application support; old benchmark values are not current site limits.
- Follow-ups, unread unless separately recorded: Colmena 2021; *Lightweight Function Monitors for Fine-Grained Management in Large Scale Python Applications*; RP leadership and Summit studies.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation and publisher identity check pending.
