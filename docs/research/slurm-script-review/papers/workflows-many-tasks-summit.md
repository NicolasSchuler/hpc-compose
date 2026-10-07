# Characterizing the Performance of Executing Many-tasks on Summit

## Identity and relevance

- Authors/year/status: Matteo Turilli, Andre Merzky, Thomas Naughton, Wael Elwasif, Shantenu Jha; 2019 preprint. The PDF retains an ACM conference template with a placeholder DOI, which is not a valid publication identifier.
- Source: [arXiv:1909.03057v1](https://arxiv.org/abs/1909.03057v1), 8 September 2019; retrieved 2026-10-03, `/private/tmp/icpe-slr-corpus/workflows/many-tasks-summit.pdf`.
- Reader/lane: AI `/root/review_workflow_execution`; Workflow execution.
- Relevance: **Supporting HPC evidence** for task-launch rate, placement of executor processes, file-descriptor limits and persistent-runtime configuration (questions 1, 3, 4).
- Family: RADICAL-Pilot/PRRTE performance studies; earlier Blue Waters/ORTE and later leadership-system reports are related, not independent replications. This paper's experiments use Summit/LSF, not Slurm.

## Full-reading receipt

- **9 pages**, verified by `pdfinfo`; complete sequential untruncated reads **1-3, 4-6, 7-9**.
- Covered introduction/design pp. 1-3, all four experiments and resource analysis pp. 3-7, related work/conclusions pp. 7-8, acknowledgements and all 27 references pp. 8-9; Table 1 and Figures 1-8. No appendix or designated supplement.
- Visual check: p. **7**, Table 1 and Figure 8, including conflicting node labels. Other plots' axes/captions and values were readable in extraction. Linked experimental code/data were not audited or rerun.
- **full_read** of v1; human validation **pending; produced by an AI reader**.

Beyond-abstract observations: p. 2 excludes delays before PRRTE receives/initializes a launch from its internal timing; p. 5 ties the roughly thousand-task limit to open files rather than workload computation; p. 7 reports failed executions when an ingestion delay is simply removed.

## Research question, design, and context

The study characterizes RADICAL-Pilot (RP) with either Summit's JSM/jsrun or PRRTE persistent distributed virtual machine, identifies bottlenecks, then changes runtime deployment. Summit has POWER9 CPUs, six V100 GPUs per node and 42 usable CPU cores. RP's default executor runs on a batch node; alternative executors run on compute nodes. Software is JSM/jsrun 10.03.00 with PMIx 3.1.3rc1, PRRTE 1.0.0 plus two patches with PMIx 3.1.3, and RADICAL-Cybertools 0.70.3.

Experiments use homogeneous `stress` tasks, each one core for 900 seconds, scaling from two to 16,384 tasks. Simultaneous readiness deliberately pressures scheduling/launch concurrency. No I/O or actual scientific executable is used. Experiments 1-2 measure RP and backend overheads; experiment 3 changes executor placement/file limits to scale PRRTE; experiment 4 changes communication topology, transport, launch delay and executor concurrency together. Metrics include total execution time (TTX), individual and aggregated overhead, and allocated-resource time consumed/blocked/idle. Overlapping aggregated stage durations must not be added as if sequential. Data/code are linked; plotted means/variability reflect multiple runs, but the eight no-delay runs are the only explicit count extracted for that intervention.

## Extracted evidence

**Synthesis use.** The runtime stress tests support conditional launch pacing, descriptor-limit and executor-configuration mechanisms with measured failures and resource-time costs. Bundled interventions, synthetic CPU tasks, differing timing boundaries and inconsistent node labels prevent isolated setting effects, Slurm-specific thresholds or a general defect-frequency claim.

| Claim/practice | Locator | Source-supported finding | Conditions/uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Too-fast task submission can cause runtime failures | §3.2 p. 4; §3.6 p. 7 | RP initially inserts 0.1 s per task to keep PRRTE stable at ten tasks/s. Removing the delay produced 3-10% task failures and two total execution failures in eight runs. | Version/site-specific empirical tuning. Faster is not automatically better; recovery also costs resource time. | Measurement/observation | Task granularity and scheduler load; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: removing pacing causes failures in the tested runtime |
| Descriptor limits can impose concurrency ceilings | §§3.3-3.4 p. 5 | At a batch-node open-file limit of 4,096, both backends successfully launch up to 967 tasks; remaining tasks fail. Moving RP executors to compute nodes and increasing the limit to 65,536 permits larger PRRTE workloads. | Each task uses at least stdin/stdout/stderr descriptors. Authors could not apply the remedy successfully to JSM; exact limit depends on other open files. | Observation/intervention | Task granularity and scheduler load; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: executor location and descriptor-limit changes are combined |
| Aggregate overhead can be large despite short individual operations | §3.4 pp. 5-6, Fig. 7 | Mean PRRTE launch-message interval is 0.034 s (SD 0.047); under paced ingestion, non-overlapping intervals sum to about 570 s for 16,384 tasks. | Internal timing excludes pre-PRRTE initialization; does not measure all end-to-end per-task launch costs. | Measurement | Task granularity and scheduler load | Support; Method; Qualification: internal launch timing excludes earlier initialization |
| Runtime configuration can improve allocation efficiency | §3.6 p. 7, Table 1, Fig. 8 | Flat communication hierarchy, SSH, 0.01 s pacing and four RP subagents reduce mean TTX from 3,236 to 1,296 s for 16,384 tasks. Reported workload resource-time share rises from 25.596% to 63.557%. | Bundled changes, not isolated causal effects. Numeric node labels conflict across prose/table/plot; do not present the optimized geometry as exact. | Configuration experiment | Task granularity and scheduler load; Preparation and runtime environment (runtime policy tuning) | Support; Qualification: bundled runtime settings and uncertain geometry |
| Launch pacing creates both startup and completion tails | §3.5 p. 6; Table 1 p. 7 | Baseline largest run spends 28.779% of resource time preparing execution and 32.752% draining; optimized values are 2.345% and 11.526%. | Resource-time categories differ from summed latency; GPU resources remain unused by this CPU workload. | Measurement | Task granularity and scheduler load; Capacity and scaling | Support; Qualification: resource-time tails differ from summed latency; GPUs unused |
| Deployment overhead and scaling limits remain | §§3.4, 3.6 pp. 5, 7 | Larger baseline PRRTE attempt (32,768 tasks) crashes; optimized deployment increases RP/PRRTE resource costs while reducing blocking time. Multi-DVM partitioning is proposed/prototyped, not the demonstrated optimization. | Suspected excessive channels is an author explanation, not confirmed root cause. | Observation/limitation | Task granularity and scheduler load; Preparation and runtime environment (runtime policy tuning) | Qualification; Unresolved: deployment costs persist and larger-run crash cause is suspected |

## Appraisal

| Domain | Judgment/reason | Consequence |
| --- | --- | --- |
| Sampling/relevance | Synthetic homogeneous 15-minute tasks isolate launch behavior; extreme simultaneous readiness. | Useful configuration mechanism evidence, not representative workflow prevalence. |
| Measurement/comparison | Explicit individual versus aggregate and resource-time accounting; backend observability differs. | Avoid adding overlapping overheads or treating internal timings as complete startup. |
| Dependence/uncertainty | Repeated runs and an eight-run failure test; common project/platform, bundled optimizations. | Cannot attribute improvement to a single setting or claim independent replication. |
| Transparency/reproducibility | Exact software and analysis repository supplied; artifact not examined. | Reproduction pending. |
| Context/transferability | Historical LSF/JSM/PRRTE setup; I/O and heterogeneous tasks deferred. | Requires current site/runtime and workload verification for Slurm advice. |

Reporting inconsistencies: optimized geometry appears as 410 nodes in Table 1, 404 in caption/conclusion, and 395 in the Figure 8 plot; baseline prose also uses 401 once. Conclusions say 987 concurrent tasks where methods report 967. Preserve the table's clearly measured timing/resource shares while treating exact geometry and the summary ceiling as uncertain. The statement of roughly 200,000 failure-free tasks applies to supported configurations, not the explicitly reported failing stress tests.

## Implication for the Slurm review

- Contribution: launch-rate controls, executor placement and per-process limits can change both correctness and allocation efficiency; collect stage and resource-time evidence before tuning.
- Does not establish: a Slurm task-rate limit, generic PRRTE superiority, all-workload applicability, or an isolated effect of SSH/subagent count.
- Information requirement: script launch structure, site limits, runtime/backend versions and task-duration/concurrency evidence.
- Qualifications: conservative pacing avoids failures but wastes allocated time; retries and deployment workers have costs; heterogeneous and I/O-heavy workloads remain untested.
- Follow-ups, unread unless separately recorded: *Using Pilot Systems to Execute Many Task Workloads on Supercomputers*; *Executing Dynamic Heterogeneous Workloads on Blue Waters with RADICAL-Pilot*; related Flux and mpi_jm studies.
- Decision: **Include, Supporting HPC evidence, full_read**; human validation and publication-edition identification pending.
