# Balancing Workload Performance and Slurm Stress: Four Nextflow Deployment Strategies

## Identity and relevance

- Authors, year, venue/publication status: Nil Tianchen Mu, William Dizon, Glen Otero, Torey Battelle; 2026 arXiv preprint. No acceptance of this exact paper is asserted.
- DOI/arXiv and primary source URL: [arXiv:2608.13824v2](https://arxiv.org/abs/2608.13824v2); [PDF](https://arxiv.org/pdf/2608.13824v2).
- Exact edition, retrieval date, local source path: v2, 19 August 2026; retrieved 2026-10-03 at `/private/tmp/icpe-slr-corpus/workflows/nextflow-deployment.pdf`.
- Reader and lane: AI `/root/review_workflow_execution`, Workflow execution.
- Relevance class and specific connection to a review question: **Direct**. Measures Nextflow submission, array and nested-scheduler configurations against workflow completion and attributed Slurm request traffic; provides a concrete evaluation method for questions 1-4.
- Related reports/shared dataset or study family: ASU make_lastz_chains/Phoenix studies, especially references [32]-[34] (2025 case study, 2026 refactoring practices, 2026 tuning presentation). Earlier native/array findings are reused as context; this paper claims a new four-strategy campaign and measurement method. Do not count the cited reports as independent evidence without checking overlap.

## Full-reading receipt

- Total pages and consecutive ranges actually read: **8**, confirmed by `pdfinfo`; sequential complete untruncated reads **1-4, 5-8**.
- Coverage: introduction/background pp. 1-2; measurement method p. 2; experiment and metric definitions pp. 2-5; results pp. 5-7; operational interpretation pp. 5-6; discussion/conclusion pp. 7-8; artifact statement, acknowledgements and all 35 references p. 8. Tables I-III and Figures 1-4 covered; no appendices.
- Visual inspection: pp. **4, 6, 7**, resolving the measurement timeline, dense configuration table, two-line RPC totals/normalization, result plots and replicate ranges. Poppler warned about a font type mismatch; rendered text/plots were readable and the values used below were checked against the images.
- Supplements/artifacts: paper links [Slurm-Stress-SC26](https://github.com/NilaBlueshirt/Slurm-Stress-SC26) with configuration, raw records and analysis. Repository and linked prior author manuscript were not read or rerun; artifact contents and semantic validator implementation remain unverified. Main text is complete; no separate designated supplement missing.
- Status: **full_read**. Human validation: **pending; produced by an AI reader**.

Specific observations: p. 4 ends walltime at the scientific milestone but RPC counting after teardown and a settle interval; p. 5 treats a run, not a telemetry sample, as the experimental unit; p. 2 discloses Flux's unsupported per-process memory directive; p. 7 explicitly excludes generalizing rankings to larger input cardinalities or persistent services.

## Research question, design, and context

The paper asks how a site's Nextflow deployment choice trades turnaround against demand on Slurm's controller. Four strategies run the same stage-limited make_lastz_chains input: individual Slurm jobs, arrays, HQ worker allocations, and Flux in an enclosing allocation. The workload has 4,823 LASTZ tasks, 91 terminal CAT_PSL tasks, DAG depth four, one CPU/4 GB per task and a 15-minute base limit (Table II, p. 4). Normalized RPC metrics use **91 terminal tasks**, not 4,823 fan-out tasks.

There are three independent clean-start replicates per strategy/site, 24 accepted runs, in randomized sequential backend order. Dev is four nodes with 128 CPUs/512 GB each and Slurm 26.05.1, with no co-tenants; Phoenix is a shared production partition of 300 nodes with 28 CPUs/250 GB each and Slurm 25.11.3. Both have nondefault backfill settings. Nextflow 26.04.0, HQ 0.26.2, Flux 0.88.0 and Apptainer 1.4.5 are reported. Native/array queue sizes are 600/10,000 and array groups 100/500 on Dev/Phoenix. Flux reserves four Dev nodes or 32 Phoenix nodes (896 CPU slots); HQ's worker ceilings and native reach differ. Resource geometry is deliberately part of each treatment, not matched concurrency.

Dedicated user/account/QOS, zeroed starting RawUsage, clean services, common input and completion gate are controlled. A separate privileged observer takes per-user `sdiag` boundary snapshots plus 300-second samples, excluding its requests from benchmark-user counts; a 30-second RPC-free tail closes each run. Walltime includes startup/acquisition until the milestone; request count includes validation/release. Controller processing time and cluster-wide state are secondary context. Medians and observed minima/maxima are descriptive, without population confidence intervals. Failed/invalid campaigns are archived/rerun; their frequency is not reported.

## Extracted evidence

**Synthesis use.** The two-site strategy comparison directly supports separating Slurm request demand from workflow completion and resolving backend admission semantics. Unequal allocation/concurrency geometry, three-run ranges and shared-site variation are part of the findings; lower traffic is not established harm reduction or universally faster execution, and Flux memory fidelity remains a disclosed limit.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Aggregate short-task submissions reduce attributable Slurm traffic | V, pp. 5-6; Table III | Phoenix median total requests: native 5,114, arrays 440, HQ 415, Flux 127. Every non-native run had fewer requests than its paired native run on both sites. | One workload/cardinality; different allocation geometries. Requests measure demand, not proven harm to other users. | Measurement | Task granularity and scheduler load | Support; Qualification: lower request demand under unequal geometries is not measured harm to others |
| Lower request count does not ensure faster completion | Table III p. 6; Fig. 4 p. 7 | Dev HQ took median 3.82 h [3.68-3.84] versus native 1.01 h [0.99-2.18], despite 78 versus 5,120 median requests. Arrays and Flux each had 0.81 h medians. | HQ has at most three simultaneous exclusive workers while its driver is active; strategy-level result, not equal-capacity executor benchmark. | Measurement | Task granularity and scheduler load | Qualification: fewer requests coexist with slower completion and lower available concurrency |
| Shared-site rankings vary across runs | Table III; V-A p. 5 | Phoenix walltime medians: HQ 0.32 h [0.32-0.97], arrays 0.41 [0.32-0.49], Flux 0.65 [0.64-0.68], native 1.03 [1.03-1.04]. HQ's lead over arrays was inconsistent. | N=3, unmatched co-tenant background; no statistically universal winner. | Measurement | Task granularity and scheduler load | Qualification: shared-site backend rankings vary across three runs |
| Controller cost metrics answer different questions | V-A/C pp. 5-6 | On Dev HQ issues fewer requests than Flux, but Flux has lower observed processing time. | Controller processing time depends on locks/contention; global scheduler variation cannot be attributed solely to the tested workflow. | Measurement/interpretation | Task granularity and scheduler load | Method; Qualification: request counts and controller-processing costs answer different questions |
| Aggregation changes control and admission semantics | II/IV-A p. 2; Table I p. 3 | Arrays retain Slurm element-level control; pilot backends expose enclosing allocations. Flux executor does not enforce the common per-process memory request. | Flux reserves all node memory externally; internal task admission differs. Memory fidelity is a disclosed limit, not evidence of a measured memory failure. | Configuration observation | Capacity and scaling; Effective submission semantics (valid resolution context) | Background; Qualification: enclosing allocation and task-memory enforcement differ; no measured memory failure |
| Startup and prior state can bias comparisons | III-IV, pp. 2-5; Fig. 2 | Common clock begins before services/allocation requests; separate identity avoids monitoring contamination; matching/resetting Fairshare is required. | Needs site privileges or suitable blocking/matching alternative. Fresh services only; persistent services may behave differently. | Evaluated measurement method | Not assigned | Method: clean-start timing, attribution and prior-state controls support comparisons |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Very direct configuration comparison; one wide fan-out pipeline and smaller input than motivating production cases. | Strong scoped prior art; no prevalence or broad DAG coverage. |
| Measurement and comparison | Explicit timing/attribution boundaries and correctness gate; concurrency, placement and memory admission intentionally differ. | Valid strategy comparison; cannot isolate executor effect at equal resources or resource waste. |
| Dependence and uncertainty | Independent run unit and ranges reported; three repetitions and varying Phoenix background. | Descriptive rankings only; avoid treating telemetry samples as replications. |
| Transparency and reproducibility | Versions, policies, scripts/data link and invalidation rules reported; artifacts not audited here, processor models not specified. | Reusable protocol with independent reproduction pending. |
| Context and transferability | Two contrasting ASU sites, both specially configured; fresh Fairshare state and privileges differ from ordinary user history. | Site/workload conditions must accompany every recommendation. |

## Implication for the Slurm review

- Contribution: direct evidence for evaluating per-task submission versus arrays/pilots, with separate user turnaround and controller-demand objectives. It is close prior art for any proposed submission-efficiency experiment.
- Does not establish: a universal optimal backend, a measured cluster-wide responsiveness penalty, reserved-capacity efficiency, or effects at production-scale 200,000-task cardinalities. Idle capacity/fragmentation are explicitly outside scope (p. 1).
- Information requirement: submission/backend configuration; workload cardinality/geometry; site policy and capacities; runtime acquisition/execution/controller counters; consistent timing and validation boundaries.
- Qualifiers: lower traffic can accompany slower completion; Flux's memory/control limitations; unequal capacities; uncontrolled shared-site background; persistent deployments untested.
- Follow-up references (unread): [32] Ten Practices for Refactoring Scientific Pipelines to nf-core DSL2 on Shared Slurm HPC; [33] Optimizing Nextflow-based Software on Shared HPC Resources; [34] Tuning Workflow Management Systems for Shared HPC Resources; [5] HyperQueue: Efficient and Ergonomic Task Graphs on HPC Clusters.
- Final decision: **Include, Direct, full_read**. Human validation, artifact verification and related-study deduplication remain pending.
