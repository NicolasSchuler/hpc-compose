# Supporting Task-level Fault-Tolerance in HPC Workflows by Launching MPI Jobs inside MPI Jobs

## Identity and relevance

- Authors, year, venue/publication status: Matthieu Dorier, Justin M. Wozniak, Robert Ross; WORKS 2017 conference paper.
- DOI/arXiv and primary source URL: DOI `10.1145/3150994.3151001`; [author manuscript](https://www.mcs.anl.gov/~wozniak/papers/Launch_2017.pdf).
- Exact edition, retrieval date, local source path: 12-page author manuscript bearing the WORKS 2017 citation; retrieved 2026-10-03; `/private/tmp/icpe-slr-corpus/workflows/mpi-fault-tolerance.pdf`.
- Reader and lane: `/root/review_workflow_execution`; workflow execution.
- Relevance class and specific connection to a review question: **Supporting HPC evidence**. MPI task-launch and worker-reservation choices determine failure containment, restart work, and throughput. No Slurm-specific experiment.
- Related reports/shared dataset or study family: Swift/T–ADLB, CODES-ESW, and proposed Cram integration; related to the Swift/Falkon family, but this is a distinct MPI-launch/failure experiment. Do not count its two experiments as two papers.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: 12; PDF pages 1–3, 4–6, 7–9, 10–12, sequentially without truncated output.
- Main sections, appendices, references, tables and figures covered: §§1–7, acknowledgments, 19 references, Tables 1–2, Figures 1–7, Listings 1–4. No appendix.
- Visual inspection performed and extraction gaps resolved: rendered pages 9–11 inspected. Figure 2 uses medians over five runs with minimum/maximum bars; Figure 4 conflicts with its prose endpoint (below). Figure 7 is the one-second mixed-task experiment despite the prose referring to Figure 6.
- Supplementary material read; unavailable/unread items and their consequence: no separate supplement identified. Linked prototype and CODES-ESW repositories were not inspected or executed; implementation reproducibility remains unverified.
- Full/partial status and reason: **Full main-paper reading**, including references; no missing main-text pages.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

The paper asks whether an MPI parent can launch isolated MPI tasks on its already assigned workers, regain those workers when tasks exit, and retry software failures without aborting the whole workflow. Its proposed `MPI_Comm_launch` blocks the calling parent processes, supplies an independent child communicator/address space, and returns a consistent exit status (§3, pp4–5). The evaluated prototype gathers host names, invokes `mpiexec` through `system`, and broadcasts status. Direct process-manager integration is future work: the proposed resource semantics should not be confused with a demonstrated constant operating-system process count or an existing MPI standard capability.

The application experiment (§5.1–5.3, pp7–9) runs 1,152 CODES-ESW network simulations on 25 Grid’5000 parasilo nodes: one ADLB master and 24 task nodes, each with 16 cores, 128 GB RAM, and 10 GbE. A library/function-based Swift/T baseline is compared with isolated MPI executable tasks. Random injected ROSS failures use five settings (four exponent parameters plus no failures), with five runs per setting and different seeds. Timing spans the first to last CODES task, excluding preparation/cleanup and queueing. Hardware/node failures are outside the failure model (§2.1, p2).

The separate launch benchmark (§5.4, pp8–11) uses Argonne Blues: 16-core Sandy Bridge nodes, 64 GB RAM, QDR InfiniBand, one ADLB master and up to 256 worker nodes. Fixed tasks initialize/finalize MPI with one or four processes; mixed tasks use powers-of-two sizes and either zero or one second of sleep. Task counts and size distributions change with worker count. The metric is tasks divided by total makespan, including tails; repeated-run counts and uncertainty for these launch curves are not reported.

## Extracted evidence

**Synthesis use.** The nested-MPI experiments support explicit worker accounting and task-level failure containment, while distinguishing retry exposure from the number of injected-fault opportunities. Baseline code paths also change, hardware failures are excluded, and synthetic launch curves contain a reporting conflict; proposed APIs and integration observations do not establish current MPI/Slurm guarantees.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Reserve the workers used by a nested parallel launch | §4.2, pp6–7; Listing 2 | Swift/T’s parallel-task mechanism supplies a communicator containing the workers required by the child. Merely invoking a launcher from an ordinary scalar task would not provide this worker accounting. | Runtime mechanism; no Slurm submission syntax or static checker evaluated. | Implementation explanation | Effective concurrency; Steps and lifecycle | Method; Support: nested launch requires runtime worker reservation |
| Launch topology changes retry scope | §5.3, pp8–9; Figures 1–3 | Isolated MPI tasks allow only a failed task to restart; function tasks share failure scope and abort other in-flight work. The isolated approach has lower median workflow duration in all plotted failure settings. | Five-run medians/min–max; injected software faults only. It is also faster without injected faults, so all gains cannot be attributed solely to failure containment. | Measurement | Steps and lifecycle | Support; Qualification: isolated retries improve the tested software-failure cases; baseline also differs |
| Failure counts are endogenous to retry behavior | §5.3, p8; Figure 3 | Whole-workflow retries increase exposure to further injected failures, explaining higher observed failures in some baseline runs. | Equal injection parameters do not produce an equal realized number of failures across implementations. | Author explanation and measurement | Steps and lifecycle | Method; Qualification: retries alter realized failure exposure |
| Small MPI tasks can be dispatched through reserved workers | §5.4, pp9–10; Figures 4–5 | Prose reports 2,865 one-process tasks/s and 815 four-process tasks/s at 256 nodes. | **Figure 4’s endpoint is visually near 3,850 tasks/s, inconsistent with the 2,865 prose value. Preserve this unresolved discrepancy; do not use either as a verified exact endpoint.** Figure 5 is consistent with roughly 815. Synthetic startup/exit tasks, not application throughput. | Measurement with reporting conflict | Task granularity and scheduler load | Support; Qualification; Unresolved: synthetic dispatch endpoint conflicts between prose and figure |
| Mixed task geometry limits dispatch throughput | §5.4, pp10–11; Figures 6–7 | At 192 nodes, prose reports about 28 tasks/s for zero-second mixed tasks and 8 tasks/s for one-second tasks; largest tasks occupy 64 nodes. | Task sizes/counts increase with system size. These are neither fixed-work strong scaling nor a controlled comparison with the fixed-size curves. | Measurement | Task granularity and scheduler load | Support; Qualification: task shapes and counts change with scale |
| Isolation changes integration requirements | §§5.1–5.2, pp7–8 | Library integration required changes around MPI global state, persistent state, memory behavior, and a Python interpreter; authors report roughly three weeks versus one hour for executable launching. | One development experience, not a controlled productivity study. | Author observation | Preparation and runtime environment (runtime compatibility); Steps and lifecycle | Background; Qualification: one integration experience does not establish a productivity effect |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete MPI launch/resource accounting and application retry behavior; one application plus synthetic tasks. | Useful mechanism evidence, not prevalence of problematic scripts. |
| Measurement and comparison | End-to-end simulation interval and injected failures are explicit; baseline code path and isolation both change. Figure 4/prose conflict unresolved. | Do not ascribe the complete performance difference to one mechanism or reuse the conflicting endpoint. |
| Dependence and uncertainty | Five fault-injection runs with min–max bars; failures and retries are dependent. No launch-curve uncertainty reported. | Preserve experiment-level dependence and avoid treating task counts as independent observations. |
| Transparency and reproducibility | Launch pseudocode, scripts, platform, task counts, and repositories supplied. Repositories untested. | Reading is complete; independent reproduction is pending. |
| Context and transferability | 2017 MPI implementations; software failures only; direct process-manager implementation and broader portability proposed. | Current Slurm/MPI behavior requires separate validation. Cram integration is discussed, not independently benchmarked. |

## Implication for the Slurm review

- Supported contribution: launch configuration must be assessed with worker accounting and failure boundaries. A lower launch-overhead path may introduce shared failure scope; retries can dominate useful execution.
- What this paper does not establish: any universal Slurm directive rule, current MPI standard behavior, node-failure resilience, production failure prevalence, or a measured Cram replacement.
- Tentative information requirement: **resolved launch commands, workload intent, MPI/runtime/site configuration, and runtime failure evidence**. A nested launcher string alone cannot establish oversubscription or waste.
- Conflicting or qualifying evidence to preserve: Figure 4 versus prose endpoint; differing fault-free baseline performance; mixed-task scaling changes the workload; process-manager integration remains future work.
- Relevant follow-up references: *Enabling High Job Throughput for Uncertainty Quantification on BG/Q* (Cram, 2014) and MPI process-manager integration reports, discovery only.
- Final inclusion decision and remaining checks: **Include as Supporting HPC evidence**. Human appraisal, artifact verification, and resolution of the throughput discrepancy remain pending.
