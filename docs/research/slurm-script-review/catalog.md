# Conditional catalog and coding guide

This is an evidence-based candidate catalog for the ICPE study, not a validated detector rule set. The unit of coding is a source passage about a practice, with its conditions and exceptions. A paper, warning, tool report, script and executed job are different units. Each linked extraction identifies the original source and passage. Human eligibility, interpretation and omission checks remain pending.

The [automatic analyzability assessment](analyzability.md) maps these families to implemented tooling, proposed detector rules, required context and validation needs. It preserves the distinction between detecting a condition and establishing performance harm.

## How to code evidence

Retain the source's force: measured result, operational observation, mechanism, recommendation, policy or our inference. Code the smallest proposition that preserves its conditions. A passage may support more than one family, but must retain one passage identity so it is not counted twice as independent evidence. A counterexample is retained alongside support. Absence of a flag, a low utilization percentage or a pending job state is not enough to code a confirmed defect.

For a later script corpus, separate **candidate symptom**, **context-supported problem**, **benign case** and **unresolved**. Unknown application intent or site defaults produce unresolved cases; they do not automatically become positives or negatives. Examples below are proposed coding illustrations, not executed tests or prevalence observations. A document-by-producer mapping appears in [the center matrix](center-matrix.md); it measures dissemination of advice within the selected documents, not problem incidence.

The information categories are script syntax, resolved values and control/data flow, effective submission/site configuration, workload intent, and runtime evidence. They form dependencies rather than a simple ranking: a runtime trace can still be ambiguous without intent or site policy.

### Passage assignments and synthesis roles

The two rightmost columns of each extraction table record **Family assignment** and **Evidence role**. The descriptive claim label, original source locator and extraction path identify one proposition; assigning several families does not create several independent observations. Preserve the original evidence kind and conditions alongside these assignments. When different families have different roles, identify that distinction in the role cell. A family assignment identifies the subject of a proposition, not a confirmed defect.

| Evidence role | Meaning and permitted use |
| --- | --- |
| Support | A conditional mechanism, observation or comparison supports a family. Its original evidence kind determines whether this is measured, explanatory or illustrative; the label alone does not establish a script fault or benefit. |
| Advice | The source gives an explicit warning or performance/execution prescription. Only this role can generate a W in the center matrix, for the family actually addressed by the advice. |
| Qualification | An exception, contrary result, tradeoff or evidential limitation restricts an inference. It does not generate a positive warning count on its own. |
| Method | A measurement, analysis, validation or study-design contribution. Transfer from another artifact is not evidence of Slurm occurrence or performance harm. |
| Background | Architectural or operational context without a claim of an adverse practice. Valid defaults and ordinary configuration resolution can belong here. |
| Unresolved | The available extraction does not support an adjudicated assignment or interpretation. State what is missing; do not convert uncertainty into a positive or negative observation. |

Multiple roles are allowed. Use **Not assigned** when a proposition contributes a general method or background without a defensible family-specific connection; give the reason in its role or source-level synthesis-use statement. The **Synthesis use** paragraph in every included paper records its contribution even when it supplies only methods, qualifications or background. The passage tables are the coding authority; older free-text category summaries in candidate indexes are navigation aids, not additional evidence items.

This coding pass maps the propositions already present in the AI extractions. It does not establish that those extractions contain every relevant passage in the primary sources. Independent human eligibility, interpretation and full-source omission checks remain pending.

### Boundaries between the nine domains

These are overlapping diagnostic domains, not a mutually exclusive classification of scripts or a list of universally harmful settings. Use the following questions to decide each passage's assignment.

| Family assignment | Inclusion boundary and contrast |
| --- | --- |
| Effective concurrency | Does simultaneously runnable CPU demand conflict with effectively assigned CPU capacity? Sequential launches do not add; one-core confinement can also receive a placement code. |
| Placement and visibility | Where do ranks, threads and memory run, and which devices can they access? Distinguish mapping from the quantity or usefulness of allocated resources. |
| Capacity and scaling | Is the quantity of resources justified by useful work, workload scaling or legitimate capacity needs? Idle CPUs and low activity alone do not establish an excessive request. |
| Time requests | How is a duration used as a termination limit, prediction or scheduling input? Preserve these roles instead of treating every difference from elapsed time as inaccuracy. |
| Task granularity and scheduler load | Is control work large relative to useful task work, or does aggregate traffic burden shared scheduling services? Distinguish per-task overhead from shared-controller pressure. |
| Steps and lifecycle | Do dependencies, readiness, resource partitioning, completion and cleanup implement the intended temporal behavior? A valid concurrent smaller step is a qualification, not underuse. |
| Storage and staging | Does storage behavior fit access pattern, scale, mutability and data lifetime? Startup may also involve environment preparation; retain combined interventions. |
| Preparation and runtime environment | Identify **preparation location and repetition**, **runtime compatibility**, or **runtime policy tuning** as a subcode. A compatible stack can still have workload-dependent tuning tradeoffs. |
| Effective submission semantics | Identify an **interpretation fault**, **valid resolution context**, or **resolution mechanism**. Ordinary overrides, defaults and request transformations supply context to other families; their existence alone is not a fault. |

Write subcodes in parentheses after the full family name. For example, `Preparation and runtime environment (runtime compatibility)` distinguishes an incompatible PMI plugin from repeated compilation. `Effective submission semantics (valid resolution context)` describes a deliberate command-line override without calling it a problem. A directive beyond Slurm's scanning boundary is an interpretation observation; its allocation consequence can remain unresolved.

## Effective concurrency exceeds, or cannot use, the assigned CPU capacity

**Definition and inclusion.** Concurrent ranks, explicit threads, implicit library threads and child processes jointly require a different CPU allocation from the one effectively assigned to their step. Include nested threading, launcher-induced single-core confinement and application-specific thread controls. Count simultaneous runnable work, not every launch statement in a file.

**Evidence.** [ZeroSum, §4 case study](papers/resources-zerosum.md) diagnoses an eight-rank miniQMC example whose seven OpenMP threads per rank initially share one assigned core; the reported run changes from 63.67 to 27.33 seconds after requesting seven CPUs per task. Additional spread/core settings do not improve that case. [OSC, implicit-threading and variable-precedence passages](centers/osc.md) explain hidden library parallelism and why an OpenMP assignment can be insufficient. [Command Lines vs. Requested Resources](papers/batch-fulton-2024-command-lines-requested-resources.md) supplies measured launch/request comparisons while explicitly retaining inherited defaults and other benign explanations.

**Safe and borderline cases.** Two sequential launches do not sum their CPU demands. A two-CPU request with one worker can deliberately reserve a memory-bandwidth or operating-system resource. An application can ignore standard thread variables. Library threads set to one can be appropriate under MPI but need not be optimal for hybrid execution. These cases prevent a universal arithmetic equality rule.

The recovered [process-placement and oversubscription study](papers/placement-oversubscription-wende.md) distinguishes ranks on separate sibling hardware threads from ranks competing on the same hardware thread. Hardware-thread sharing and deliberate co-execution sometimes improve the completion of a fixed amount of work, while cache-sensitive cases lose that benefit. Its half-node, fixed-rank comparisons concern node-time as well as elapsed time; they are not evidence that doubling ranks on fixed nodes makes a single job faster.

**Mechanism, remedy and tradeoff.** Excess runnable threads can compete for a constrained mask; insufficient application parallelism can leave an allocation unused. Matching the effective concurrency to the step, or changing the parallelization, is a candidate remedy. Larger requests can increase queue delay and cost; reducing threads can slow useful computation. The mechanism is supported; effects outside the named cases require measurement.

**Detection and future harm test.** Resolve environment precedence, application options, nested launchers, concurrent steps, CPU/core/SMT units and effective masks. Compare matched runs with useful work held fixed, recording runnable threads, affinity, elapsed time, CPU time and allocated core-seconds. Include benign underpopulation and nested-library negatives.

**Confidence and boundary.** Strong conditional mechanism, specific measured examples; no general defect frequency, slowdown or universally correct thread count. Excluding policy-only guidance leaves measured case evidence, not a population estimate.

## Placement or visibility conflicts with the workload's locality and communication

**Definition and inclusion.** The placement of ranks, threads, memory or GPU visibility conflicts with the topology and communication behavior required by the workload. Include unwanted shared CPU masks, accidental concentration on one GPU, nonlocal memory and rank ordering. Distinguish allocation size from placement within that allocation.

**Evidence.** [CP2K affinity](papers/placement-cp2k-affinity.md) reports configuration-dependent runtime/bandwidth changes but includes ambiguous rank and hardware descriptions. [System Noise Revisited, application experiments](papers/placement-system-noise-smt.md) shows that enabling SMT while leaving sibling contexts available to the operating system can help at scale; filling siblings is better for some applications. [OLCF's launcher/GPU discussion](centers/olcf.md), [CSCS's GPU binding/MPS discussion](centers/cscs.md), and [JUSUF processor affinity](centers/jsc.md) specify different concrete launch environments.

**Safe and borderline cases.** A GPU visible locally as zero may be the correctly assigned physical GPU. Multiple ranks per GPU can be deliberate MPS sharing. Unbound execution can be a documented workaround. Unoccupied hardware threads can isolate system noise. ARCHER2 recommends a no-multithreading hint while JUSUF warns against applying hints in its stated plugin configuration; these are contextual differences, not votes for one universal flag.

The recovered [memory-hierarchy mapping experiment](papers/placement-memory-hierarchy-mapping.md) adds a concrete qualification: its KNL STREAM bandwidth gains combine process/thread mapping with HBM-first memory allocation, and depend on hardware mode and working-set size. They cannot be attributed to binding alone or converted directly into whole-application speedup. It extends the earlier mpibind design paper rather than independently replicating it.

The [BFS affinity experiment](papers/placement-bfs-affinity.md) separates a fixed-team spreading comparison from a sweep of total thread counts; the latter can favor multiple hardware contexts per core. [Multicore process placement](papers/placement-multicore-placement.md) uses measured communication profiles and retains unfavorable mappings and greater short-run variability. The [CP2K Xeon Phi report](papers/placement-cp2k-xeon-phi.md) changes application code, libraries, layout and scientific workload together, so its gains cannot be isolated as affinity effects. The [OpenMP affinity design chapter](papers/placement-openmp-affinity-design.md) clarifies historical nested-place semantics but evaluates neither application speedup nor current runtime defaults.

**Mechanism, remedy and tradeoff.** Locality, contention and communication paths explain why mappings matter, but their relative importance varies. A new mapping, explicit binding or removal of binding can be a remedy. The catalog does not prescribe “bind everything” or “use all cores.”

**Detection and future harm test.** Record node topology, configured plugins, step masks, actual process/thread placement, visible-to-physical GPU mapping and workload decomposition. Compare feasible alternative mappings in randomized or interleaved runs at fixed work and resources. Report distributions and outliers; repeated timesteps inside one run are not independent jobs.

**Confidence and boundary.** Repeated conditional effects across workloads support studying placement. The sign and magnitude do not transfer unchanged between machines. Older architecture results support mechanisms; a current-site recommendation still needs current configuration verification.

## Resource requests are unsupported by workload scaling or legitimate capacity needs

**Definition and inclusion.** A request is larger or smaller than useful execution requires after accounting for memory, accelerators, bandwidth, interference, billing granularity and site minima. Include memory failure risks, scale-dependent inefficiency and misleading utilization denominators. Code an observation of low utilization separately from a confirmed excessive request.

**Evidence.** [Perlmutter utilization](papers/resources-perlmutter-utilization.md) reports resource headroom using node-hour weighting and installed capacity; its sample excludes short jobs and its CPU interpretation must retain SMT semantics. It does not directly establish oversized user requests. [ZeroSum](papers/resources-zerosum.md) supplies a controlled diagnostic example, while [Princeton scaling guidance](centers/princeton.md) calls for workload scaling measurements rather than inferring a useful allocation from busy time.

**Safe and borderline cases.** Memory or bandwidth can justify idle CPU cores. Whole-node charging, SURF's documented minimum allocation and LUMI's reserved CPU cores can prevent a smaller request. Allocated GPU jobs need CPU feeding work. A sequential phase can coexist with a later parallel phase. Drained nodes and pending jobs may reflect valid scheduling policy.

[JUWELS monitoring](papers/resources-juwels-utilization.md) strengthens these exceptions. With two logical threads per physical core, the CPU module's concentration near half of logical CPU capacity is interpreted as a plausible operating point, not automatically unused useful capacity. Its GPU, memory and network curves have different weighting and sampling semantics; minute-scale averages can hide bursts. Proposed sharing policies were not evaluated as realized savings.

The original [Jobstats tool paper](papers/resources-jobstats.md) establishes existing runtime-informed advice for serial execution on multiple CPUs, excess memory/time and low utilization, without evaluating alert precision or achieved savings. Its shared-node metrics and GPU-attribution limits matter before assigning an alert to one job. [TACC system-wide monitoring](papers/resources-tacc-system-monitoring.md) reports entirely idle allocated nodes attributed to submission/parallel-execution mistakes, but supplies no independently adjudicated script-defect rate; its selected WRF diagnosis concerns application I/O code rather than a proven script fault.

[REMORA](papers/resources-remora.md) gives a more concrete configuration case: finer monitoring exposed memory growth in a short failing OpenMX run, and reducing MPI tasks per node enabled that workload to run on regular-memory nodes. The suitable density was workload-specific; no matched runtime, queue or resource-hour saving was reported. [Keeneland](papers/resources-keeneland-gpu.md) reinforces the need to retain development intent and collection failure as alternatives to a faulty GPU request.

[Trailing-task execution](papers/workflows-trailing-tasks.md) provides a measured tradeoff: cancelling an idle allocation tail and reacquiring fewer resources lowers consumed CPU-hours in one validation, but queue waiting more than doubles completion time. Its simulations also find that longest-first ordering can remove the benefit of chopping. The [in-situ ensemble study](papers/workflows-insitu-ensemble-assessment.md) separately shows apparent efficiency improving when interference slows analyses, and a denser placement failing from memory exhaustion. These cases require task/runtime knowledge and user objectives; they do not justify automatic cancellation or right-sizing from occupancy alone.

**Mechanism, remedy and tradeoff.** Excess allocation can consume capacity without proportionate throughput; too little memory can kill work. Right-sizing, splitting phases or suitable sharing are candidate remedies, with interference, queue and reliability costs. Lower elapsed time, lower resource-time, higher throughput and lower energy are separate objectives.

**Detection and future harm test.** Join requested, allocated, enforced, measured and billed resources, preserving each unit. Require representative runtime histories and scaling or capacity evidence; separate failed, cancelled and completed jobs. Measure useful work, elapsed time, resource-time, peak memory and system throughput. Never treat CPU busy-time efficiency as measured parallel speedup efficiency.

**Confidence and boundary.** Substantial descriptive evidence identifies questions worth investigating. It does not supply a general waste fraction or identify culpable scripts. The [2026 Jobstats intervention report](papers/resources-jobstats-gpu-interventions.md) adds operational threshold rollback and legitimate application exclusions; its savings estimate is counterfactual, not a measured controlled gain. Removing descriptive utilization studies leaves narrower intervention evidence and site qualifications.

The recovered [Grid Engine failure-prediction paper](papers/resources-job-failure-prediction.md) is submission-checking prior art with substantial reporting gaps. Its reported reduction mixes rejection of predicted failures with request rewriting and does not establish a matched useful-completion improvement. A generic signal-kill label is not validated as proof of an undersized request. Neither its headline accuracy nor its failure-reduction figure enters this catalog as an established effect size.

## A time request is inconsistent with its role as limit, prediction or scheduling input

**Definition and inclusion.** A walltime setting is insufficient for successful work or unnecessarily restricts scheduling opportunities, under the scheduler's actual use of the value. Distinguish a hard termination limit, user duration estimate, soft scheduler prediction, queue-routing condition and administrative maximum.

**Evidence.** [Are User Runtime Estimates Inherently Inaccurate?](papers/walltime-inherently-inaccurate.md) elicited a separate, nonbinding estimate from a small self-selected group; this changes the interpretation of submitted limits. [PBS soft walltimes](papers/walltime-pbs-soft-limits.md) separates soft predictions from user hard limits. [The Impact of More Accurate Requested Runtimes](papers/walltime-impact.md) finds effects dependent on the reservation/priority policy and uses oracle-like improvements. [The Dynamics of Backfilling](papers/walltime-dynamics.md) shows that some artificial inaccuracies can improve an average while delaying other jobs. None justifies a universal “closer is always better” claim.

**Safe and borderline cases.** A generous hard limit may protect against legitimate variability or allow checkpointing. Runtime equal to the limit can mean termination rather than accurate prediction. Shorter limits can route to another queue, exclude a successful completion, or repeatedly restart work. A missing literal time flag can be supplied at submission or by policy.

The recovered [User–Scheduler Dialogue](papers/walltime-user-dialogue.md) repeats the earlier runtime survey and adds an exploratory time/cost-preference survey. Selected users express flat or deadline-like preferences, so a faster response need not have the same value for every job. The utility curves are hypothetical and selectively constructed; they motivate recording workload intent without providing a population rate or a measured scheduler benefit.

[Runtime-estimate modeling](papers/walltime-modeling.md) identifies site-specific rounded modes and temporal user sessions that a simple accuracy ratio or marginal distribution loses. [System-generated predictions](papers/walltime-predictions.md) separates adaptive scheduling predictions from unchanged user kill limits. Its reported average performance gains combine prediction, correction and policy changes; reservation analyses use a different predictor and retain late-start tradeoffs. Neither supplies a safe rule for replacing a script's hard limit with recent mean runtime. The shared historical trace families are recorded in [study families](study-families.md).

**Mechanism, remedy and tradeoff.** Scheduler reservation opportunities and kill behavior depend on time values. History-based estimates, separate soft limits or checkpointed chains may help under specified policies. Their tradeoff includes failed work and requeue cost; an omniscient runtime baseline is not an achieved predictor.

**Detection and future harm test.** Require limit semantics, workload/input history, completion state, variability and site policy. Evaluate chronological held-out prediction and whole-workload scheduling with both completed work and waiting-time tails. Include failed/restarted computation in cost. Avoid leakage from final runtime measurements into “submission-time” predictions.

**Confidence and boundary.** Strong evidence that the distinction matters; heterogeneous, often historical scheduling effects. [Correcting Job Walltime](papers/walltime-correction.md) has unreconciled waiting-time/slowdown values and contributes mechanism and tradeoffs, not its headline improvement. [Underestimation prediction](papers/walltime-underestimation-ml.md) does not establish a validated submission-time warning system.

## Task granularity and scheduler traffic overwhelm useful task execution

**Definition and inclusion.** Per-task submission, launch, polling or teardown work is large relative to useful task work, or puts avoidable pressure on a shared scheduler. Include unnecessary repeated queries, independently submitted tiny tasks, and unsuitable bundling granularity. Task similarity and independence must be explicit.

**Evidence.** [Four Nextflow deployment strategies](papers/workflows-nextflow-deployment.md) compares native Slurm, arrays, HyperQueue and Flux on two sites. Lower scheduler request counts do not imply faster workflows: HyperQueue's runtime ranking reverses across the two sites. [Balsam real-time workflows](papers/workflows-balsam-realtime.md) compares native scheduling with pilots and examines transfer batch size, but combines execution and transfer changes. [NERSC](centers/nersc.md) and [Yale](centers/yale.md) give bounded operational advice about query rates, packing and arrays.

**Safe and borderline cases.** Long tasks may not benefit from a pilot. A tightly bundled failure can repeat unrelated work. Dissimilar dependencies or memory requirements can make arrays/packing unsuitable. An array reduces submission management without guaranteeing identical execution overhead. Idle reserved capacity may be the price of low latency.

**Mechanism, remedy and tradeoff.** Arrays, persistent workers, pilot allocations, batching and aggregated queries can amortize control work. They can also hold idle capacity, change fairness, lose per-task accounting or alter resource limits. Report these effects separately.

**Detection and future harm test.** Script loops provide candidates; actual task durations, arrival patterns, rate across concurrent jobs, resource requirements and scheduler measurements establish applicability. Hold capacity/admission conditions comparable where possible, or identify them as part of the treatment. Measure whole-workflow completion, scheduler RPCs, failures, queue-inclusive latency and resource-time. Do not use an internal baseline as a measured Slurm comparison.

**Confidence and boundary.** Strong evidence that execution organization matters, weak grounds for one universally best backend or granularity. No effect is pooled across the varied workflow studies. Removing related pilot-runtime reports still leaves distinct systems and the two-site contrast, but not representative center-wide impact.

## Concurrent steps, readiness and termination do not implement the intended workflow

**Definition and inclusion.** Missing or inappropriate synchronization, resource partitioning, exit handling or cleanup causes dependent work to race, deadlock, disappear or retain resources. Include startup readiness, background jobs without sufficient waiting, overlapping step-resource requirements, and phase-specific needs.

**Evidence.** [Slurm architecture, Figure 1 and §2](papers/batch-jette-2023-slurm-architecture.md) explicitly illustrates two smaller concurrent steps within one allocation; step dependency management belongs to the script. [Sarus Suite, §4.2](papers/batch-madonna-2026-sarus-suite.md) coordinates image provisioning, per-node helpers and namespace attachment. [Balsam](papers/workflows-balsam-realtime.md) and [RADICAL-Pilot](papers/workflows-radical-leadership.md) describe runtime recovery under selected failures. [ARCHER2](centers/archer2.md) documents concurrent step sizing and waiting.

**Safe and borderline cases.** A step smaller than its allocation can be correct because another step runs concurrently. Backgrounding with an appropriate final wait is intentional. Overlap can avoid a nested interactive deadlock, whereas uncontrolled overlap can be harmful elsewhere. A readiness sleep can be a heuristic but is not proof that a race occurred.

The [NERSC Job Script Generator](papers/batch-shao-2022-job-script-generator.md) explicitly supports sequential, simultaneous and MPMD job types in its described extension. These are legitimate construction cases, although thorough testing and production deployment remained future work in the read edition. [Podman on Perlmutter](papers/batch-stephey-2022-podman.md) adds a historical cleanup failure in runtime/Slurm integration that was reported repaired; it must not be attributed automatically to a user's script or asserted to persist in current versions.

**Mechanism, remedy and tradeoff.** Explicit dependencies, readiness checks, scoped resources, propagation of exit status and deliberate teardown can support the intended lifecycle. Runtime orchestrators can reduce scripting burden but add control processes and failure modes. Architecture claims do not demonstrate a particular detector's precision.

**Detection and future harm test.** Resolve process and step lifetimes, dependency conditions, signals and exit propagation, including sourced scripts. Test actual execution with bounded synthetic services and controlled delays/failures; check useful output as well as scheduler exit code. Separate syntax validity, submission acceptance, completion and scientific correctness.

**Confidence and boundary.** Clear architectural basis and specific operational examples; no measured population frequency for missing waits or readiness bugs follows. This family supports an evaluation design, not an implementation mandate for this review.

## Storage and staging conflict with access pattern, scale or data lifetime

**Definition and inclusion.** Workload I/O or software startup uses a storage path unsuitable for its access pattern, scale, mutability or persistence requirements. Include metadata-heavy shared startup, production I/O on a constrained home filesystem, and unsafe assumptions about local temporary space.

**Evidence.** [NERSC](centers/nersc.md), [OLCF](centers/olcf.md), [KAUST](centers/kaust.md), [LUMI](centers/lumi.md) and [SURF](centers/surf.md) document differing storage roles and staging practices. [Sarus Suite, Pynamic experiment](papers/batch-madonna-2026-sarus-suite.md) evaluates startup-related metadata behavior with explicit cache conditions. [RADICAL-Pilot leadership experiments](papers/workflows-radical-leadership.md) reports failures attributed to concurrent runtime filesystem access; its proposed node-local remedy is not evaluated there.

**Safe and borderline cases.** A shared working directory can be suitable for small jobs. Read-only caching is inappropriate for frequently changing data. LUMI's temporary space can consume charged memory, while another site's temporary disk behaves differently. Staging cost may dominate a short run; scratch can be purged. A missing stage command is not proof of inefficient I/O.

[Podman on Perlmutter](papers/batch-stephey-2022-podman.md) supplies both a shared-configuration-file failure at scale and a negative metadata-startup result: the preferred container mode changes across applications and concurrency. Its Python import measurements and first/second executions require separate interpretation from full setup-to-result time. Containerization or local staging is therefore a testable remedy under stated conditions, not an automatic improvement.

[Data diffusion](papers/workflows-data-diffusion.md) measures substantial shared-filesystem overhead for a small-task wrapper's directory/symlink/cleanup operations, with little relative overhead for large tasks. Its cache benefits depend on immutable reused inputs, and warm-cache timings exclude prepopulation. Compression costs more computation on one processor while reducing saturated shared-storage traffic at scale. This supports measuring task size, reuse and cold preparation before prescribing staging or compression; dynamic provisioning benefits are outside that paper's evaluation.

In a selected [REMORA I/O case](papers/resources-remora.md), the authors report 15-fold lower I/O load and 22% shorter execution after developer code changes. The unspecified change and limited before/after controls prevent attributing that effect to a generic script rewrite. This is evidence that a diagnosed access pattern can matter, with the repair located in application code in that case.

**Mechanism, remedy and tradeoff.** Fewer metadata operations, broadcasting, images or local caching can reduce shared pressure. They introduce transfer, preparation, capacity and persistence costs. Do not generalize warm-image startup results to cold retrieval and conversion.

**Detection and future harm test.** Resolve paths through variables and mounts, identify filesystem roles and expected access/mutability, and record file counts and concurrency. Measure cold and warm end-to-end execution separately, including transfer, preparation, output persistence and failure recovery.

**Confidence and boundary.** Recurrent advice and system-specific studies support the family; universal path-name bans or a general speedup are unsupported. Collapsing copied NERSC/ARCHER2 guidance reduces apparent dissemination without changing the conditional mechanism.

## Preparation and runtime dependencies are inappropriate for the execution environment

**Definition and inclusion.** Preparation consumes a scarce allocation unnecessarily, heavy work is misplaced on shared access nodes, application/library/runtime choices are incompatible with the target resources, or runtime policies have workload-dependent costs. Include effective MPI/GPU/network dependencies, environment initialization that differs between setup and execution, and specific tuning choices with their tradeoffs.

Keep preparation location and repetition, runtime compatibility, and runtime policy tuning as separate subcodes. Huge-page, power and communication-policy settings can change performance without making dependencies incompatible. The [NERSC huge-page qualification](centers/nersc.md#passage-records) and [CSCS power/page-policy advice](centers/cscs.md#passage-records) belong to runtime policy tuning; they do not justify a blanket missing-setting warning.

**Evidence.** [Full-stack HPC testing](papers/batch-elahi-2024-full-stack-testing.md) reports defects and workaround behavior across scheduler, platform and application layers. [XALT](papers/batch-agrawal-2014-xalt.md) distinguishes link-time from runtime dependencies and documents interception gaps. [Sarus Suite](papers/batch-madonna-2026-sarus-suite.md) resolves host capabilities through site configuration; [OLCF](centers/olcf.md) describes stack-specific transport and initialization conditions.

**Safe and borderline cases.** RPATH can resolve a dependency without an explicit module load. A site image or wrapper can supply settings absent from the script. Compilation/preprocessing can legitimately require compute resources. NERSC's lightweight preallocation setup advice and Yale/Pawsey's restrictions on heavy login work concern different workloads.

**Mechanism, remedy and tradeoff.** Suitable environment preparation and compatible host/container integrations can prevent slow fallback or failure. Prebuilding can reduce repeated work but stale artifacts or mismatched host libraries can break it. Loading more modules is not automatically safer.

**Detection and future harm test.** Combine resolved environment and executable provenance with site/runtime versions and actual loaded libraries. Compare end-to-end setup plus execution, including first-use and repeated-use conditions. Test failure behavior and useful output, not just whether a launcher returned zero.

**Confidence and boundary.** Direct architecture and operational failure evidence; general frequencies and remedy benefits remain unmeasured. Historical alpha-XALT limitations are not assertions about its current implementation.

## Literal script options differ from the effective request and enforcement

**Definition and inclusion.** A literal directive is ignored, overridden or transformed, or its units/meaning differ from the effective allocation and enforcement. Include directive placement, submission overrides, site defaults/plugins, memory-induced CPU changes and different meanings at allocation versus step scope.

This domain includes both faults and the context required to interpret every other family. Use the interpretation-fault subcode only for an evidenced ignored, conflicting or misinterpreted setting. Deliberate overrides and valid defaults receive valid-resolution-context coding; specified precedence or plugin behavior can receive resolution-mechanism coding. The original source and evidence role determine whether a passage supports a warning, supplies a benign case, or merely explains semantics.

**Evidence.** [Slurm architecture, §§2, 4, 11](papers/batch-jette-2023-slurm-architecture.md) documents submission plugins that inspect or rewrite requests. [Command Lines vs. Requested Resources](papers/batch-fulton-2024-command-lines-requested-resources.md) qualifies apparent mismatches with defaults and execution context. [Full-stack testing](papers/batch-elahi-2024-full-stack-testing.md) separates request, reported memory and billing behavior. [Yale](centers/yale.md), [DelftBlue](centers/delft.md), [JUSUF](centers/jsc.md) and [Pawsey](centers/pawsey.md) provide concrete local semantics and version qualifications.

**Safe and borderline cases.** Omitted flags can be valid defaults; additional command-line arguments can override a file. A custom GPU option can name devices rather than MPI ranks. An exclusive step and an exclusive allocation are not identical. A request accepted by the scheduler can still execute inefficiently; a warning or pending status need not mean failure.

**Mechanism, remedy and tradeoff.** Resolve the effective request before comparing it to launches or workload intent. Expose provenance and unknown inputs rather than silently guessing. Configuration-specific analysis is more precise but depends on a maintained site/version model.

**Detection and future harm test.** Syntax checks can identify candidate ignored directives, but effective allocation claims require actual submission arguments, environment, plugins, partitions, QOS and enforcement state. Build labelled cases with real submission outcomes and adversarial valid examples. [Anvil](papers/batch-rotundo-2026-anvil.md) illustrates executable checking and reports correcting an earlier wrong benchmark topology that rejected valid canonical configurations. This is an oracle-validation lesson, not evidence that the corrected version still has that fault; its task-specific oracle still requires independent checking before reuse.

**Confidence and boundary.** Strong architectural support for contextual interpretation. The proposed rule set must be validated separately. Removing unreviewed Anvil evidence leaves existing Slurm validation mechanisms and measured field diagnostics; it mainly removes a recent comparison target.

## Methods that support evaluating the catalog

Configuration-analysis papers contribute analysis and study-design methods, not additional observations of Slurm problems. Docker storage/image-layer semantics and declarative configuration-management guarantees need their own transfer justification before becoming batch-script rules.

| Design requirement | Source and consequence |
| --- | --- |
| Separate artifacts, warnings, executions and outcomes | [Docker ecosystem](papers/methods-docker-ecosystem.md) combines structured repository/history analysis with repeated builds. A warning can coexist with a successful build, and a failed build can have another cause. Its inconsistent build denominators remain unresolved rather than becoming a precise failure-rate benchmark. |
| Preserve the denominator of every occurrence claim | [Docker smell occurrence](papers/methods-docker-smell-occurrence.md) distinguishes projects and warning instances. Warnings per instruction is not the fraction of unique instructions affected when one instruction can trigger several warnings. |
| Resolve state and include negatives in detector validation | [Temporary-file mechanism study](papers/methods-temporary-file-study.md) and [dynamic/static detection](papers/methods-temporary-file-detection.md) model path identity, working directory, variable state and storage lifetime. They reuse the same corpus and positive-only test, which cannot establish general precision or independent replication. |
| Separate a change's rationale from its correctness and measured benefit | [Docker refactoring](papers/methods-docker-refactoring.md) mines real changes and cross-file relationships. Opposing remedies can be justified by context; the paper measures neither semantic preservation nor before/after performance. A Slurm study needs those endpoints separately. |
| Test interrupted preparation and state interactions | [Reliable convergence](papers/methods-convergence.md) tests partial execution and interactions between configuration actions. Repetition of a successful complete run can miss a restart fault. Its preservation theorem is sufficient under its formal model; finite state observations do not establish all-state correctness or a static guarantee for shell scripts. |
| Distinguish explicit declarations from effective defaults and delegated work | [GitHub Actions compliance](papers/methods-gha-compliance.md) retains justifiability and applicable-rule denominators, but uses static declarations. Missing a timeout declaration is not an unbounded execution when the platform supplies a default; missing a visible test step need not mean a build tool or called workflow runs no tests. No runtime-waste estimate transfers to Slurm. |
| Verify repairs beyond immediate warning removal | [Fixing Dockerfile smells](papers/methods-fixing-docker-smells.md) separates disappearance, functionality-preserving repair, intent and developer response. Context can justify declining a patch, and one accepted version-pinning patch later failed when its dependency became unavailable. Acceptance and immediate buildability are separate from durable correctness and measured performance. |
| Sample executions with an appropriate failure denominator | [GitHub Actions failures](papers/methods-gha-failures.md) classifies selected failed logs and triangulates with practitioner reports. A failed test can enforce its intended quality gate; the distribution within failures does not estimate failure incidence, component reliability or resource waste across all executions. |
| Define rule boundaries and distinguish agreement from accuracy | The [GLITCH extension](papers/methods-glitch-demo-companion.md) adds adapters and rules, but its directional warning overlap is not precision or recall. Reused corpora and repeated security results remain dependent on the earlier report. |
| Separate catalog construction, checker evaluation and execution failures | The [IaC taxonomy-to-checker study](papers/methods-security-taxonomy.md) supplies a concrete construction procedure. Its positive-only oracle, confounded curation comparison and non-executable rules cannot establish representative accuracy or a causal benefit of human curation. |

## Overlap, confidence and sensitivity decisions

Concurrency concerns demand versus assigned CPUs; placement concerns where that demand runs. Capacity concerns whether resources are justified by useful work. Effective-option resolution supplies inputs to all three. A nested launcher may receive both concurrency and placement codes, but it remains one incident. Lifecycle concerns causality and termination; task grouping concerns amortization and shared scheduler load. Storage and environment can overlap at software startup; preserve the source's actual intervention rather than attributing a combined effect to either alone.

No scalar quality score or vote-counted effect is used. “Strong mechanism” means a concrete specification or conditional observation supports the causal path; it does not mean high-certainty population benefit. Each record preserves its appraisal.

| Sensitivity restriction actually considered | Consequence for this synthesis |
| --- | --- |
| Collapse explicitly copied center guidance | ARCHER2's NERSC-derived passage cannot be a second independent origin. Other current ARCHER2 details still supply local context. No universal recommendation changes. |
| Collapse related software/report families | XALT/predecessors, CSCS container evolution, RP/Parsl, Balsam, Pegasus, GLITCH, the repeated Blue Horizon runtime survey and the two temporary-file reports stop looking like independent replications. Family dependence weakens breadth claims but preserves specific mechanisms and counterexamples. |
| Use measured evidence only | Removes most center advice and several architecture/prescription papers. Concurrency, placement, resource use, time requests and workflow execution retain conditional empirical examples; many precise checker rules remain unevaluated. |
| Remove unreviewed recent preprints | Removes some closest new tools and current execution comparisons. Older mechanisms remain; claims about latest prior art require a clearly labelled preprint boundary. |
| Require verified current deployment/version | Most live guidance has no frozen deployment verification; old hardware studies remain historical. No implementation-ready cross-site rule set survives without site checks. |
| Exclude disputed quantitative interpretations | Walltime-correction headline slowdown gains, conflicting request-match percentages and inconsistent in-situ workflow speedup prose are not used as effect estimates. Qualitative findings do not depend on silently repairing them. |
| Separate center regions and document purposes | US and European producer groups are small and purposive; Australian and Saudi groups each have one producer. Generic job guides and application-specific tuning pages have different opportunities to mention a pattern. No regional ranking or absence claim is warranted. |

These are narrative robustness checks of the conclusions, not recalculated meta-analysis estimates. No pooled effect or statistical center-frequency comparison was performed.

## Coding decisions and revision boundary

The nine families were formed during this execution from the extracted evidence; they were not fixed in advance. “Low utilization” was retained as an observation rather than normalized to “waste.” “Inaccurate walltime” was separated into limit/prediction roles. Concurrent smaller steps and intentional unused cores were added as negative cases. Runtime environment and effective submission semantics were kept distinct because provenance and request rewriting require different evidence.

The subsequent adversarial review retained the nine domains, identified an OLCF concurrency omission in the center matrix, and prompted explicit assignments and synthesis roles for the existing extraction rows. Environment subcodes and the distinction between interpretation faults and valid resolution context make the boundaries inspectable. This is AI recoding of the extracted propositions, not independent blind recoding of the original sources. A later human pass must challenge omitted warnings, test family overlap, adjudicate ambiguous mappings and record any recoding rationale. The catalog is ready to support that work, not to stand in for it.
