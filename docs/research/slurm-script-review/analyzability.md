# Automatic analysis of Slurm job script anti-patterns

Assessment date: 2026-10-03; implementation update: 2026-10-04. Status: bounded static checks and an offline diagnostic pilot are implemented; independent detector accuracy and performance effects remain unevaluated.

The strongest initial scope is **effective submission errors, explicit resource and launcher inconsistencies, and workflow lifecycle errors within supported control flow**. The other families in the [evidence catalog](catalog.md) support narrower checks, conditional warnings or runtime diagnosis. Analyzability belongs to a precisely stated condition within a family: detecting that condition does not by itself establish a performance problem.

This assessment connects the [SLR report](report.md) to the [ICPE publication plan](../../plans/icpe-2027-job-script-antipatterns.md). It refines the plan's draft detectability tiers and replaces assumptions of high precision with requirements to evaluate both accuracy and coverage. The contribution can be useful empirical knowledge about existing mechanisms; it does not require a fundamentally new analysis technique.

## Tooling boundaries

Three analysis surfaces have different information available:

- **Structured hpc-compose specifications, implemented today.** The loader and planner resolve declared services, resources, placements and dependencies. Validation and linting operate on that model. Commands inside services and hooks remain executable strings, so their internal process behavior is not generally analyzed.
- **Ordinary Slurm shell scripts, proposed work.** The publication plan proposes a standalone parser, directive scanner and limited value/control-flow analysis. That analyzer is not currently implemented in this repository. Public scripts may omit submission arguments, sourced files, environment values and site configuration.
- **Tracked executions and site information, partly implemented today.** Profiles, preflight checks, accounting and optional telemetry add context. Their observations support particular diagnoses, subject to coverage and attribution limits; they do not reconstruct every application requirement or scheduler decision.

The hpc-compose scope remains one Slurm allocation, with supported service steps and declared node placement. This proposal does not require general shell execution, dynamic scheduling, bin packing or cluster administration. See the [capability scope](../../src/slurm-capability-scope.md), [planner](../../../src/planner.rs), [command renderer](../../../src/render/command.rs) and [standalone analyzer proposal](../../plans/icpe-2027-job-script-antipatterns.md#7-method-details).

The [bounded public-repository collector](repository-mining.md) supports constructing an independent input sample with pinned files, companion context and recorded selection limits. It does not implement the proposed shell analyzer or establish script eligibility, defects or detector accuracy; its provisional classifications require human review.

## Assessment of the nine families

The middle column states the bounded observation or condition that automation could establish. The final column distinguishes current implementation from proposed extensions and stronger claims requiring more evidence.

| Catalog family | Automatically analyzable condition | Current support and boundary |
| --- | --- | --- |
| Effective submission semantics | Ignored directives, recognized option conflicts and discrepancies between explicit requests and launches. Distinguish an interpretation fault from valid resolution context and the mechanism that resolves an option. | Generated directives precede executable statements. [Raw option validation](../../../src/spec/raw_options.rs) checks bounded, quote-aware directive lines and literal launcher arguments for recognized conflicts and managed-launch detachment. [Submission checks](../../../src/submission_environment.rs) report allowlisted resource environment overrides. Valid site options remain supported but can make comparisons unresolved; effective site/plugin behavior and arbitrary scripts remain outside the model. |
| CPU and process concurrency | Explicit service demand exceeds declared capacity, or expected ranks disagree with resolved launch geometry. Thread comparisons are possible when application and launcher semantics are known. | The [planner](../../../src/planner.rs) checks per-service fit and expected MPI ranks. [Static analysis](../../../src/static_analysis.rs) compares potentially simultaneous declared CPU/GPU requests with known total and per-node allocation requests and checks explicit scalar OpenMP threads using the renderer's environment precedence. Completion waits remove upstream demand; started/healthy edges retain it. Hidden library threads, arbitrary commands and actual utilization remain unresolved. |
| Dependencies, readiness and termination | Undefined dependencies, cycles and a declared healthy dependency without a readiness check. Restricted shell analysis could identify paths lacking a recognized join for a background launch. | The [planner](../../../src/planner.rs) checks the dependency graph; the [renderer](../../../src/render.rs) tracks generated launches and emits dependency gates and cleanup. Static checks warn about start-only assumptions and healthy dependencies backed only by fixed sleep. Internal shell children, undeclared dependencies and actual application readiness remain outside that guarantee. |
| Placement and GPU visibility | Node selectors outside the allocation, forbidden overlap under the declared placement policy, or particular explicit GPU/process inconsistencies. | Placement checks exist in the [planner](../../../src/planner.rs); [preflight](../../../src/preflight.rs) compares selected explicit process-count environment hints with GPUs per node. Topology, actual masks, physical GPU assignment and workload communication are needed to diagnose harmful placement. |
| Storage and staging | Known local paths used where shared visibility is required, inaccessible paths, and failures of optional filesystem probes. | [Linting](../../../src/lint.rs) and [preflight](../../../src/preflight.rs) provide path heuristics and checks. Path spelling is not a filesystem performance model. Metadata pressure, application access patterns, staging benefit and intended output lifetime require more evidence. |
| Preparation and runtime environment | Missing required tools and conflicts with declared backend, MPI or site capabilities. Separate preparation location and repetition, runtime compatibility, and runtime policy tuning. | [Preflight](../../../src/preflight.rs) and [cluster profiles](../../../src/cluster.rs) provide partial checks. Actual loaded-library compatibility, communication fallback and preparation cost or location are not generally inferred. Huge-page, power and communication-policy choices require workload and site evidence; a missing tuning setting is not a general defect. |
| Resource sizing and scaling | Observed CPU/GPU activity and memory use relative to requests. | [Right-sizing](../../../src/job/rightsize.rs) and [statistics](../../../src/job/stats.rs) provide observations and advice. A safe smaller allocation requires workload, memory, bandwidth, phase and scaling evidence. Low activity alone does not establish excess allocation. |
| Walltime | Invalid time syntax, a request above a known partition maximum, and elapsed time relative to the request. | [Specification validation](../../../src/spec/mod.rs), [profile validation](../../../src/cluster.rs) and [right-sizing](../../../src/job/rightsize.rs) cover these conditions. A defensible shorter limit needs representative successful runs and variability estimates; scheduling benefit needs a scheduling evaluation. |
| Task granularity and scheduler pressure | Recognizable repeated submissions or launches, with counts where loops are resolvable. | This is a proposed script-analysis extension. Current tooling has no detector that establishes excessive scheduler traffic or launch overhead. Task duration, useful work, submission rates and site load are needed to assess harm. |

Existing lint warnings are not a labelled reference dataset. For example, the unusual-memory-per-CPU warning uses fixed thresholds, the path warnings use known prefixes, and the dependency warning can flag an intentional `service_started` edge. Their presence establishes implemented checks, not measured diagnostic precision. See the rule implementations in [lint.rs](../../../src/lint.rs).

## Proposed standalone script detector

For ordinary Slurm shell scripts, start with three groups, retaining a limited, explicit model of the inputs. This standalone analyzer remains proposed. The structured-specification checks above implement related conditions without claiming arbitrary shell analysis or validated diagnostic accuracy.

**Directive interpretation.** Identify recognized directives after the point at which Slurm stops reading them, shell-variable expressions in numeric directive values, and incompatible options after resolving the supported precedence rules. Report the precise condition. A duplicate option, a suspicious comment or an unusual unit is not automatically an authoring error; intent and the effective value may remain unknown.

**Explicit launch and resource consistency.** Resolve literal assignments and supported launcher arguments, then compare declared ranks, threads, GPUs and step resources in consistent units. Distinguish sequential from simultaneous launches. An explicit expectation that contradicts the resolved launch is stronger evidence than unequal numbers without such an expectation. Unknown wrappers, computed values, sourced settings, implicit library threads or unresolved sharing semantics require an undetermined result. Launcher support should be introduced and evaluated separately for each recognized interface.

**Bounded lifecycle analysis.** Track recognized background launches, their completion handling and the control-flow paths that can reach exit. Retain valid final waits, conditional paths, traps and intentional asynchronous behavior as test cases. A fixed delay is a readiness strategy to inspect, not proof that a race occurred. In structured specifications, graph contradictions can be checked directly; for shell scripts, an unrecognized function or sourced helper can prevent a decision.

The continuation's [convergence study](papers/methods-convergence.md) adds interrupted preparation and conflicting cleanup/completion guards as evaluation cases. Its tests observe partial states and resource interactions; an ordinary successful rerun is insufficient. This is a transferable dynamic test design, not an implemented hpc-compose guarantee or a static rule that can decide arbitrary restart behavior. The [workflow-compliance study](papers/methods-gha-compliance.md) likewise reinforces resolving defaults and delegated behavior before interpreting an omitted declaration.

Site-aware comparisons can extend this pilot when the required profile is supplied. Workload sizing, affinity optimization, scheduler-pressure diagnosis and application I/O diagnosis should remain separate extensions until their required observations are available.

## Slurm semantics that constrain the rules

The following official manual passages were checked during this assessment. They are semantic references, not additional fully read SLR papers. Implemented rules must identify the Slurm versions and option subset they support.

- Slurm reads `#SBATCH` values literally and stops scanning directives at the first executable line. Submission environment options override script options, and command-line options override the environment. Thus an ignored directive is a definite parsing observation, while its effect on the actual allocation may remain unknown. With both `--ntasks` and `--ntasks-per-node`, the latter is a maximum per node; `nodes × tasks_per_node != tasks` is not inherently invalid. The existing task-geometry lint warning, `HPC008`, must remain advisory. [Slurm sbatch manual](https://slurm.schedmd.com/sbatch.html)
- In the current manual, explicit `srun --cpus-per-task` implies `--exact`. Missing literal `--exact` therefore cannot establish an incorrect step allocation. Missing `--cpu-bind` also cannot establish absent binding: configured defaults and automatic binding may apply. Sharing and asynchronous launch modes require explicit treatment in the supported model. [Slurm srun manual](https://slurm.schedmd.com/srun.html)

Construction claims also need boundaries. Generated service commands include `--exact --overlap`; shared static checks flag known concurrent declared demand above declared requests, without proving actual overlap, physical resource use or scheduler enforcement. Sleep readiness remains accepted with an advisory for healthy dependencies. Explicit OpenMP thread counts are compared with explicit CPU requests but are never changed. Missing information is reported by rule, service, field and comparison scope in `limitation_details`, separate from warnings and passes. See the [rule reference](../../src/cli-reference.md#lint-rules), [generated launch flags](../../../src/render/command.rs) and the [plan's prevention boundaries](../../plans/icpe-2027-job-script-antipatterns.md#6-prevention-layer-mapping-the-architecture-contribution).

## Limits of current runtime evidence

Current right-sizing analyzes a single tracked job. Reduction candidates now require successful final allocation and named-service accounting, including configured assertions when present. Failed, cancelled, running or insufficiently observed runs retain observations and explanatory notes without reductions. GPU candidates require job attribution, known samples and explicit coverage; memory reductions are limited to final single-service/task/node evidence. Successful canary candidates remain low confidence and never reduce walltime. For ordinary successful jobs, walltime candidates still use observed elapsed time with fixed headroom and rounding, and CPU candidates still use accounting averages rather than peak runnable-thread demand. These remain single-run advice mechanisms, not validated workload minima or variability estimates. See [rightsize.rs](../../../src/job/rightsize.rs) and the [user-facing safeguards](../../src/canary-runs.md).

The [CPU sampler](../../../src/render/metrics.rs) reads whole-node `/proc/stat`, so other jobs on shared nodes can affect it. Right-sizing now reuses GPU service-attribution helpers from [stats.rs](../../../src/job/stats.rs), but this does not certify every other analytics path. Runtime observations must retain their source, attribution and missing-data status. Neither utilization nor a right-sizing recommendation should serve directly as the study's ground truth.

## Rule specification template

Complete one record for each candidate rule before implementing or evaluating it. Keep a supported configuration condition separate from a proposed explanation of harm.

| Field | Required content |
| --- | --- |
| Rule name and catalog family | A descriptive name and the smallest condition being checked. |
| Evidence | Catalog passage, exact semantic reference and relevant implementation entry point, if any. |
| Inputs and scope | Script or specification fields; required files/environment/profile; supported shell, Slurm and launcher semantics. |
| Detection condition | The precise predicate, units and precedence/control-flow assumptions. |
| Legitimate cases | Concrete counterexamples and cases where the observation is intentional. |
| Undetermined conditions | Missing values, unsupported constructs, conflicting context or unavailable runtime attribution. |
| Output | Detected, not detected within the checked scope, or undetermined, with an evidence location and explanation. State whether this is a configuration contradiction or a candidate risk. |
| Validation | Positive and benign examples, unresolved examples, independent labelling procedure, and any separate experiment needed to establish harm. |

For example, **a directive after executable code** takes a directly submitted script as input. Its predicate is a recognized directive beyond the scanning boundary. The finding is that the directive is ignored. A companion claim that the job receives too few CPUs remains unresolved if submission overrides are unavailable. A generated template that is transformed before submission needs its final script analyzed instead.

## Evaluation and reporting

The [game plan](../../plans/icpe-2027-slr-game-plan.md) and [catalog coding guide](catalog.md) supply the methodological boundaries. Apply them to the detector as follows:

1. **Build an independent reference sample.** Include ordinary scripts, confirmed examples, benign lookalikes and unsupported cases. Human reviewers should adjudicate labels with the necessary context; sampling only tool-positive cases misses shared omissions. Preserve unresolved human judgements and separate the development sample from held-out evaluation.
2. **Report accuracy and decision coverage per rule.** Show precision, recall and uncertainty against adjudicated labels, with explicit denominators. Decision coverage is the number of eligible cases receiving detected/not-detected divided by all eligible cases. Report undetermined reasons separately; do not count them as clean negatives. Where a human-positive case receives an abstention, show that lost detection explicitly rather than hiding it in decided-case recall. Distinguish inapplicable inputs from missing required context.
3. **Evaluate performance consequences separately.** Use matched workload variants, legitimate controls and repeated independent runs. Record useful completion/output, elapsed time, allocated resource-time and failures. Include preparation, transfer or restart costs when affected. A smaller request or successful exit alone does not establish an improvement.
4. **Preserve the unit of analysis.** Distinguish warning instances, affected scripts, repositories and executed jobs. Public-script occurrence and benchmark effects should be reported separately unless a defensible model connects their populations. Report what remains outside the supported analyzer scope.

The useful ICPE result is an evaluated account of which conditions can be diagnosed with available information, how often the analyzer can decide, which exceptions matter, and what selected confirmed conditions cost. A negative or limited-coverage result can still be informative when the study is sound.

## Verification boundary

The initial assessment used the evidence synthesis, source inspection and selected official Slurm manual passages. The subsequent implementation adds tested structured-specification checks and a reproducible [offline diagnostic pilot](static-analysis-pilot.md) using repository workflows and separate constructed calibration cases. Regression expectations are development checks, not independent human labels. No standalone shell detector, independently measured detector accuracy or performance experiment is claimed. Real-Slurm pilot execution and human validation of the SLR and diagnostic labels remain pending.
