# Automatic analysis of Slurm job script anti-patterns

Assessment date: 2026-10-03. Status: implementation assessment and proposed diagnostic pilot; detector accuracy and performance effects remain unevaluated.

The strongest initial scope is **effective submission errors, explicit resource and launcher inconsistencies, and workflow lifecycle errors within supported control flow**. The other families in the [evidence catalog](catalog.md) support narrower checks, conditional warnings or runtime diagnosis. Analyzability belongs to a precisely stated condition within a family: detecting that condition does not by itself establish a performance problem.

This assessment connects the [SLR report](report.md) to the [ICPE publication plan](../../plans/icpe-2027-job-script-antipatterns.md). It refines the plan's draft detectability tiers and replaces assumptions of high precision with requirements to evaluate both accuracy and coverage. The contribution can be useful empirical knowledge about existing mechanisms; it does not require a fundamentally new analysis technique.

## Tooling boundaries

Three analysis surfaces have different information available:

- **Structured hpc-compose specifications, implemented today.** The loader and planner resolve declared services, resources, placements and dependencies. Validation and linting operate on that model. Commands inside services and hooks remain executable strings, so their internal process behavior is not generally analyzed.
- **Ordinary Slurm shell scripts, proposed work.** The publication plan proposes a standalone parser, directive scanner and limited value/control-flow analysis. That analyzer is not currently implemented in this repository. Public scripts may omit submission arguments, sourced files, environment values and site configuration.
- **Tracked executions and site information, partly implemented today.** Profiles, preflight checks, accounting and optional telemetry add context. Their observations support particular diagnoses, subject to coverage and attribution limits; they do not reconstruct every application requirement or scheduler decision.

The hpc-compose scope remains one Slurm allocation, with supported service steps and declared node placement. This proposal does not require general shell execution, dynamic scheduling, bin packing or cluster administration. See the [capability scope](../../src/slurm-capability-scope.md), [planner](../../../src/planner.rs), [command renderer](../../../src/render/command.rs) and [standalone analyzer proposal](../../plans/icpe-2027-job-script-antipatterns.md#7-method-details).

## Assessment of the nine families

The middle column states the bounded observation or condition that automation could establish. The final column distinguishes current implementation from proposed extensions and stronger claims requiring more evidence.

| Catalog family | Automatically analyzable condition | Current support and boundary |
| --- | --- | --- |
| Effective submission options | Ignored directives, recognized option conflicts and discrepancies between explicit requests and launches. | Generated directives precede executable statements. Validation rejects recognized modeled flags at the start of raw argument entries; it is not a complete option parser. Arbitrary scripts need the proposed scanner; submission overrides, unmodeled flags and site plugins can leave effective resources unresolved. See `validate_submit_arg_conflicts` and `raw_arg_has_flag` in [specification validation](../../../src/spec/mod.rs) and the [renderer](../../../src/render.rs). |
| CPU and process concurrency | Explicit service demand exceeds declared capacity, or expected ranks disagree with resolved launch geometry. Thread comparisons are possible when application and launcher semantics are known. | `validate_service_resource_fit` and `validate_mpi_expected_ranks` in the [planner](../../../src/planner.rs) implement declared comparisons. They do not infer hidden library threads, inspect arbitrary launch commands or sum simultaneous service demands. No current general `OMP_NUM_THREADS` consistency rule exists. |
| Dependencies, readiness and termination | Undefined dependencies, cycles and a declared healthy dependency without a readiness check. Restricted shell analysis could identify paths lacking a recognized join for a background launch. | The [planner](../../../src/planner.rs) checks the dependency graph; the [renderer](../../../src/render.rs) tracks generated launches and emits dependency gates and cleanup. Internal shell children, undeclared dependencies and application readiness remain outside that guarantee. |
| Placement and GPU visibility | Node selectors outside the allocation, forbidden overlap under the declared placement policy, or particular explicit GPU/process inconsistencies. | Placement checks exist in the [planner](../../../src/planner.rs); [preflight](../../../src/preflight.rs) compares selected explicit process-count environment hints with GPUs per node. Topology, actual masks, physical GPU assignment and workload communication are needed to diagnose harmful placement. |
| Storage and staging | Known local paths used where shared visibility is required, inaccessible paths, and failures of optional filesystem probes. | [Linting](../../../src/lint.rs) and [preflight](../../../src/preflight.rs) provide path heuristics and checks. Path spelling is not a filesystem performance model. Metadata pressure, application access patterns, staging benefit and intended output lifetime require more evidence. |
| Preparation and runtime dependencies | Missing required tools and conflicts with declared backend, MPI or site capabilities. | [Preflight](../../../src/preflight.rs) and [cluster profiles](../../../src/cluster.rs) provide partial checks. Actual loaded-library compatibility, communication fallback and the cost or proper location of preparation are not generally inferred. |
| Resource sizing and scaling | Observed CPU/GPU activity and memory use relative to requests. | [Right-sizing](../../../src/job/rightsize.rs) and [statistics](../../../src/job/stats.rs) provide observations and advice. A safe smaller allocation requires workload, memory, bandwidth, phase and scaling evidence. Low activity alone does not establish excess allocation. |
| Walltime | Invalid time syntax, a request above a known partition maximum, and elapsed time relative to the request. | [Specification validation](../../../src/spec/mod.rs), [profile validation](../../../src/cluster.rs) and [right-sizing](../../../src/job/rightsize.rs) cover these conditions. A defensible shorter limit needs representative successful runs and variability estimates; scheduling benefit needs a scheduling evaluation. |
| Task granularity and scheduler pressure | Recognizable repeated submissions or launches, with counts where loops are resolvable. | This is a proposed script-analysis extension. Current tooling has no detector that establishes excessive scheduler traffic or launch overhead. Task duration, useful work, submission rates and site load are needed to assess harm. |

Existing lint warnings are not a labelled reference dataset. For example, the unusual-memory-per-CPU warning uses fixed thresholds, the path warnings use known prefixes, and the dependency warning can flag an intentional `service_started` edge. Their presence establishes implemented checks, not measured diagnostic precision. See the rule implementations in [lint.rs](../../../src/lint.rs).

## Proposed first detector

Start with three groups, retaining a limited, explicit model of the inputs. These are development candidates, not implemented or validated rules.

**Directive interpretation.** Identify recognized directives after the point at which Slurm stops reading them, shell-variable expressions in numeric directive values, and incompatible options after resolving the supported precedence rules. Report the precise condition. A duplicate option, a suspicious comment or an unusual unit is not automatically an authoring error; intent and the effective value may remain unknown.

**Explicit launch and resource consistency.** Resolve literal assignments and supported launcher arguments, then compare declared ranks, threads, GPUs and step resources in consistent units. Distinguish sequential from simultaneous launches. An explicit expectation that contradicts the resolved launch is stronger evidence than unequal numbers without such an expectation. Unknown wrappers, computed values, sourced settings, implicit library threads or unresolved sharing semantics require an undetermined result. Launcher support should be introduced and evaluated separately for each recognized interface.

**Bounded lifecycle analysis.** Track recognized background launches, their completion handling and the control-flow paths that can reach exit. Retain valid final waits, conditional paths, traps and intentional asynchronous behavior as test cases. A fixed delay is a readiness strategy to inspect, not proof that a race occurred. In structured specifications, graph contradictions can be checked directly; for shell scripts, an unrecognized function or sourced helper can prevent a decision.

Site-aware comparisons can extend this pilot when the required profile is supplied. Workload sizing, affinity optimization, scheduler-pressure diagnosis and application I/O diagnosis should remain separate extensions until their required observations are available.

## Slurm semantics that constrain the rules

The following official manual passages were checked during this assessment. They are semantic references, not additional fully read SLR papers. Implemented rules must identify the Slurm versions and option subset they support.

- Slurm reads `#SBATCH` values literally and stops scanning directives at the first executable line. Submission environment options override script options, and command-line options override the environment. Thus an ignored directive is a definite parsing observation, while its effect on the actual allocation may remain unknown. With both `--ntasks` and `--ntasks-per-node`, the latter is a maximum per node; `nodes × tasks_per_node != tasks` is not inherently invalid. The existing task-geometry lint warning, `HPC008`, must remain advisory. [Slurm sbatch manual](https://slurm.schedmd.com/sbatch.html)
- In the current manual, explicit `srun --cpus-per-task` implies `--exact`. Missing literal `--exact` therefore cannot establish an incorrect step allocation. Missing `--cpu-bind` also cannot establish absent binding: configured defaults and automatic binding may apply. Sharing and asynchronous launch modes require explicit treatment in the supported model. [Slurm srun manual](https://slurm.schedmd.com/srun.html)

Construction claims also need boundaries. Generated service commands currently include `--exact --overlap`; the planner checks selected declared overlaps and per-service limits, but does not prove that simultaneous CPU/GPU demand fits. Sleep readiness is accepted, and user-supplied `OMP_NUM_THREADS` remains independent of CPU requests. Deriving thread counts or requiring active probes would be proposed restrictions. See [generated launch flags](../../../src/render/command.rs), [placement validation](../../../src/planner.rs), [readiness definitions](../../../src/spec/mod.rs) and the [plan's prevention boundaries](../../plans/icpe-2027-job-script-antipatterns.md#6-prevention-layer-mapping-the-architecture-contribution).

## Limits of current runtime evidence

Current right-sizing analyzes a single tracked job. Nonterminal suggestions are marked provisional, but terminal failed or cancelled jobs are not automatically excluded. Walltime suggestions use observed elapsed time with fixed headroom and rounding; CPU suggestions use accounting averages rather than peak runnable-thread demand. These are implemented advice mechanisms, not validated successful-run predictions. See `build_rightsize_report`, `add_cpu_rightsize` and `add_time_rightsize` in [rightsize.rs](../../../src/job/rightsize.rs).

The [CPU sampler](../../../src/render/metrics.rs) reads whole-node `/proc/stat`, so other jobs on shared nodes can affect it. GPU attribution and coverage also need checking for the particular consuming report; the service attribution in [stats.rs](../../../src/job/stats.rs) is not a guarantee that every analytics path uses the same filter. Runtime observations should retain their source, attribution and missing-data status. Neither utilization nor a right-sizing recommendation should serve directly as the study's ground truth.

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

This assessment uses the completed evidence synthesis, current source inspection and selected official Slurm manual passages. Separate static and runtime inspections were reconciled against the implementation. No standalone detector was built, no detector accuracy was measured, and no cluster experiment was run. Existing tests were inspected as supporting implementation evidence; they were not rerun for this documentation task. Human validation of the SLR and future diagnostic labels remains pending.
