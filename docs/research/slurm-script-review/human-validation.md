# Human validation handoff

The review contains AI-produced eligibility decisions, full-reading receipts and source-linked interpretations. They are ready for human assessment; no entry below records that assessment as completed. The [execution protocol](protocol.md), [AI disclosure](ai-use.md) and [validation record](validation.md) define the actual work and its limits.

## Coverage and responsibility

Assign real reviewers and record whether each decision is independent or checked after seeing the AI extraction. Two AI readers do not supply two human judgments. Review all retained-candidate dispositions in [the corpus](corpus.md), including exclusions and unresolved retrievals. For every included source, read the complete stated edition and compare it with the extraction to find omitted warnings, conditions, exceptions and contrary passages. A priority list determines order, not permission to skip the remaining sources.

Preserve the initial human judgment before discussion or exposure to AI suggestions when independence is intended. Keep disagreements and their resolution. If staffing only permits one human reviewer or sampled checking, amend the protocol before using that procedure and report its actual coverage and limitation. Do not retrospectively describe sampled checking as complete verification.

## Consequential claims to check first

| Claim or decision | Source-linked starting point | What needs checking |
| --- | --- | --- |
| A narrow launch/resource contradiction can be diagnosed, while a missing flag may be valid | [Request/launch comparison](papers/batch-fulton-2024-command-lines-requested-resources.md), [Slurm architecture](papers/batch-jette-2023-slurm-architecture.md), [analyzability assessment](analyzability.md) | Separate literal, effective and observed values; retain defaults, overrides, concurrent steps and the request-match reporting inconsistency. Verify version-specific semantics before making a detector label. |
| Giving threads their intended CPUs improved a particular workload | [ZeroSum](papers/resources-zerosum.md) | Verify the original timing table, allocation, thread mask and fixed-work comparison. Preserve the additional-binding negative result and avoid a universal thread-count rule. |
| Placement and unused CPU contexts can have legitimate benefits | [Oversubscription study](papers/placement-oversubscription-wende.md), [system noise and SMT](papers/placement-system-noise-smt.md), [memory-hierarchy mapping](papers/placement-memory-hierarchy-mapping.md) | Distinguish physical cores from hardware threads, fixed ranks from fixed nodes, and affinity from simultaneous memory-policy changes. |
| Utilization headroom does not establish reclaimable waste | [Perlmutter](papers/resources-perlmutter-utilization.md), [JUWELS](papers/resources-juwels-utilization.md), [Jobstats interventions](papers/resources-jobstats-gpu-interventions.md) | Check duration filters, resource-time weights, SMT normalization, attribution, legitimate exclusions and the counterfactual savings assumption. |
| A termination limit and a duration prediction have different roles | [Runtime-estimate survey](papers/walltime-inherently-inaccurate.md), [user dialogue](papers/walltime-user-dialogue.md), [PBS soft limits](papers/walltime-pbs-soft-limits.md) | Check the repeated Blue Horizon experiment, self-selection, hard/soft semantics and whether claimed scheduling benefits were measured. |
| A disputed walltime effect cannot enter quantitative synthesis | [Walltime correction](papers/walltime-correction.md), [original audit](audit.md) | Resolve populations, units and the reported waiting-time/slowdown summaries from the original text or retain the quantitative claim as unusable. Do not silently repair it. |
| Fewer scheduler requests need not reduce completion time | [Nextflow comparison](papers/workflows-nextflow-deployment.md), [Balsam](papers/workflows-balsam-realtime.md) | Check site-specific rankings, capacity/admission differences, transfer changes, queue inclusion and the unit of repetition. |
| A repair or rejected submission is not an established performance improvement | [BuildSonic](papers/methods-buildsonic.md), [failure prediction](papers/resources-job-failure-prediction.md), [Anvil](papers/batch-rotundo-2026-anvil.md) | Separate recognition, rejection, useful completion, semantic preservation and measured cost. Preserve the author-reported Anvil oracle correction rather than treating it as a persistent fault. |
| Distinct reports can reuse one experiment or dataset | [Study-family reconciliation](study-families.md) | Inspect the linked original descriptions. Do not infer independence from different titles, years or tools; record unresolved overlap. |
| Advice dissemination counts depend on coding and source origin | [Center matrix](center-matrix.md), [ARCHER2](centers/archer2.md), [TACC](centers/tacc.md) | Check every positive cell against the warning/prescription definition; retain benign context separately and the explicit NERSC-to-ARCHER2 reuse. |
| Family overlap preserves one incident rather than creating independent evidence | [OLCF](centers/olcf.md), [ZeroSum](papers/resources-zerosum.md), [coding boundaries](catalog.md#boundaries-between-the-nine-domains) | Independently code confinement as concurrency and placement where supported. Check that capacity, environment tuning and valid option resolution are not automatically treated as faults. |
| A companion or adjacent-security paper can contribute an eligible method | [GLITCH extension](papers/methods-glitch-demo-companion.md), [taxonomy-to-checker study](papers/methods-security-taxonomy.md) | Check the superseded exclusions against the protocol, substantive method contribution and shared data. Preserve Method/Qualification roles without importing Slurm prevalence or checker-accuracy claims. |

The [continuation record](continuation/README.md) identifies the later queue decisions and new claims requiring the same checks. The subsequent adversarial review and AI passage-coding pass do not supply independent human recoding. Compare family assignments, evidence roles and source synthesis-use statements with complete sources, including passages omitted from the existing tables. Existing AI source spot checks help locate consequential passages; they do not discharge the human full-document obligation. Human validation of retained sources also cannot establish search completeness; the confirmatory search boundary in the [protocol](protocol.md#search-design) remains unexecuted.

## Record one source decision

```text
Source identifier, exact edition, original location and reading date:
Human reader and checker; independent or exposed to AI extraction:
Complete coverage: main text, tables, figures, notes, appendices, references;
  decision-relevant supplements read or explicitly unresolved:
Initial eligibility decision and protocol criterion:
Initial relevance class and reason:
Initial passage codes and conditions, before adjudication:
Consequential claims checked; locators and quantitative denominators:
Omitted warnings, exceptions or contrary evidence found; corrections:
Unsupported additions or changed qualifiers found; corrections:
Shared reports/data and remaining uncertainty:
Disagreement, resolution and affected catalog/matrix entries:
Final decision owner/date; unresolved work:
```

Keep the initial assessment and final adjudication distinguishable. Where evidence is insufficient, record unresolved rather than choosing the more convenient label. Recheck affected records when the codebook changes. Matching document page counts is an identity/coverage check, not a correctness judgment.

## Complete the review gate

The gate requires reconciled human eligibility decisions, source-completeness checks for every included document, adjudicated consequential claims and conditional codes, and an explicit disposition for unresolved evidence. Perform the deliberately omitted-warning challenge from the [game plan](../../plans/icpe-2027-slr-game-plan.md#7-use-ai-with-task-specific-checks); record its outcome separately from naturally occurring extraction errors. Report the actual review coverage and amendments.

Human validation of this literature package does not validate a detector. A later diagnostic pilot still needs independently adjudicated script labels, benign and unresolved examples, accuracy and decision-coverage denominators, and separate experiments for performance harm. See [the analyzability assessment](analyzability.md#evaluation-and-reporting).
