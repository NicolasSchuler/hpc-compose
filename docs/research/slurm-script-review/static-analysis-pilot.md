# Offline static-analysis validation pilot

The expanded local pilot completed on 2026-10-04 with **23 cases across three separately reported tracks**: 12 static-advisory cases, six raw-option validation controls, and five controlled submission-environment cases. **Missing CPU declarations still prevented a complete CPU decision in all five unchanged repository workflows.** Four explicitly declared context bundles exercised CPU and scalar OpenMP comparisons: one positive, two benign, and one unknown for each rule. The raw-option track rejected four invalid controls and accepted two benign controls; the submission-environment track warned on two overrides and stayed silent for three benign controls. These are observations about configuration predicates, not evidence of failed jobs or performance improvement.

Independent human labels and real Slurm executions remain **pending**. This is a small development pilot of the implemented structured-specification rules, not an independent accuracy study or a general shell-script detector. It follows the distinctions in the [analyzability assessment](analyzability.md#evaluation-and-reporting) and the [human-validation handoff](human-validation.md).

## Inputs and procedure

The [case list](../../../tests/fixtures/static-analysis-pilot/cases.json) names every input and gives a provisional, AI-authored applicability reason for each rule. The five existing examples were chosen to cover a single batch application, a database/ETL dependency, multi-node MPI, distributed GPU training, and completion-ordered stages. They are existing workflow specifications, not an independently sampled corpus of production jobs. No application command was executed.

| Group | Inputs | Role |
| --- | --- | --- |
| Existing repository workflows | `examples/minimal-batch.yaml`, `examples/postgres-etl.yaml`, `examples/multi-node-mpi.yaml`, `examples/multi-node-torchrun.yaml`, `examples/pipeline-dag.yaml` | Exercise ordinary repository inputs without supplying expected detections. |
| Constructed positive | [positive.yaml](../../../tests/fixtures/static-analysis-pilot/positive.yaml) | Concurrent declared CPU/GPU excess, explicit scalar thread excess, and fixed-delay readiness. |
| Constructed benign | [benign.yaml](../../../tests/fixtures/static-analysis-pilot/benign.yaml) | Concurrent requests fit, thread count matches, and readiness uses a TCP probe. |
| Constructed unknown | [unknown.yaml](../../../tests/fixtures/static-analysis-pilot/unknown.yaml) | Opaque site-specific launch option and a nested OpenMP thread list; unrelated TCP readiness stays decidable. |
| Constructed context bundles | `contexts/profile-positive`, `contexts/env-file-benign`, `contexts/scalar-unknown`, `contexts/software-override` under the [fixture directory](../../../tests/fixtures/static-analysis-pilot/) | Explicit `extends`, `env_file`, and cluster-profile inputs; resolved CPU requests and injected scalar OpenMP values. |
| Raw-option calibration | Six specifications under [raw-options](../../../tests/fixtures/static-analysis-pilot/raw-options/) | Planner-owned and launcher-bypassing options are rejected; quoted, multi-option metadata and compatible launch options are accepted. |
| Submission-environment calibration | Five controlled environments applied to [submission.yaml](../../../tests/fixtures/static-analysis-pilot/submission.yaml) | `up --dry-run` notices for changed, matching, undeclared, unrelated, and absent `SBATCH_*` inputs. |

The constructed inputs use `/bin/true` as a placeholder and are unsuitable for runtime validation: their server commands do not implement the readiness probes. They test declared predicates only. Their expected outcomes are developer calibration assertions, authored with AI assistance and knowledge of the checker. Matching them is not independent precision, recall, or evidence of harm. The original workflows, self-contained controls, contextual controls, raw-option controls, and submission-environment controls remain separate report groups. The contextual controls are newly constructed examples; they do not repair, replace, or enlarge the sample of five existing workflows.

The standard-library [runner](../../../scripts/static_analysis_pilot.py) copies each selected source byte-for-byte into a temporary directory. A context bundle declares its repository-relative root and every file to copy in `cases.json`; directories are never copied recursively. Absolute paths, parent traversal, symlink path components, missing files, duplicate files, `.env`, and settings-file inputs are rejected. The supplied bundles use local relative `extends` and `env_file` references and a declared `.hpc-compose/cluster.toml`. Undeclared neighbors are not copied. These reviewed fixtures are development inputs; the runner does not implement a general YAML-reference parser or a security sandbox for arbitrary specifications.

The static and raw-option tracks invoke `--offline --settings-file /dev/null lint --format json --allow-warnings`. The submission track invokes `up --dry-run --format json` with an explicit temporary script output. Every invocation uses a fresh home/config directory, a controlled locale, and a tool-only `PATH` containing inert scheduler/runtime tripwires. Only explicitly declared `SBATCH_*` values enter the submission process; ambient process variables are discarded. A neutral, empty local cluster profile prevents upward discovery of ambient profiles when a bundle has no declared profile. It supplies no observed site capabilities.

The runner checks that copied inputs, configuration, and temporary state are unchanged; the sole permitted child-created artifact is the submission track's temporary rendered script. Every selected source is also compared byte-for-byte after execution. A tripwire invocation or an unexpected write fails the case. The dry-run JSON must confirm no launch, submission, job ID, or persisted tracking. There is no preparation, image pull, application execution, scheduler submission, source fix, or user-configuration write. Temporary files are removed automatically. Controlled environment names are reported, while unrelated variable values are omitted and checked for non-disclosure in the integration test.

From the repository root:

```sh
cargo build --locked --bin hpc-compose
python3 scripts/static_analysis_pilot.py --binary target/debug/hpc-compose > /tmp/hpc-compose-static-pilot.json
```

`just static-analysis-pilot` builds the binary and runs the same pilot, printing its JSON report.

The runner emits one JSON document to standard output; child diagnostics are retained inside that report. Exit `0` means all calls produced recognized analysis/validation outcomes and the constructed expectations matched, `1` means at least one calibration mismatch, and `2` means invalid runner inputs or an execution/JSON/side-effect error. `--help` displays ordinary help. The default timeout is 30 seconds per invocation. A failed invocation is `execution_failed` for every eligible rule; it remains in the denominator and is separate from an analysis that completed but returned `unknown`. The runner does not build the binary; rebuild before comparing changes.

## Decisions and denominators

The unit is **one declared case per rule**; a submission case includes its controlled environment. The `tracks` section counts cases, invalid configurations, and execution failures separately for static analysis, raw-option validation, and submission-environment diagnostics. Warning-instance counts are separate, so two warnings in one specification do not become two successfully classified specifications. Every case/rule pair is explicitly eligible or inapplicable in the case list. Missing required CPU/GPU context remains eligible and unknown. The four GPU exclusions are selected-case annotations based on their CPU-only command content: printing a greeting, database operations, printing MPI metadata, and text-file stages. Missing GPU keys alone do not establish inapplicability; a workflow with potentially relevant GPU demand remains eligible even when it omits requests. A rule about injected OpenMP settings is inapplicable where no such setting is declared; a rule about a healthy dependency is inapplicable without that dependency. These narrow exclusions do not assert that an application has no internal threads or readiness risk.

For eligible inputs, a finding gives `detected`. Without a finding, a matching `limitation_details.rule` gives `unknown`; otherwise the result is `not_detected` within the checked scope. A detection can coexist with unresolved comparisons elsewhere in the same specification. The report retains those details and counts `detected_with_limitations`; specification-level coverage must not be read as complete service-, launch-, or node-level coverage. Legacy JSON containing only unattributed limitation strings conservatively makes undecided eligible rules unknown, which may cause a calibration mismatch until the binary is rebuilt.

Static/submission decision coverage is `(detected + not_detected) / eligible`. A recognized exit-2 specification diagnostic gives `invalid_configuration` for an advisory rule, never a clean negative or an execution failure. In the raw-option track, outcomes are `accepted` or `rejected`, and coverage is `(accepted + rejected) / eligible`; an expected rejection must also match its declared diagnostic code, field, and message fragment. Unknowns, invalid configurations, and execution failures stay in their track's eligible denominator; inapplicable pairs are explicitly excluded. Expected raw-option rejections do not enter the advisory denominators. A zero eligible denominator produces JSON `null`, not 100% coverage. Unknown-reason counts are per affected specification and may overlap, so their sum can exceed the number of unknown specifications.

## Observed local results

The local run used the rebuilt debug binary, completed all 23 cases without an execution or side-effect error, and matched all 39 constructed case/rule expectations (including eight explicit inapplicability expectations). The three tracks contain 12 static cases, six raw-option cases, and five submission-environment cases. Four recognized invalid raw configurations were successfully rejected and are reported separately from failures. No independent human label file was supplied; every `independent_accuracy` field was `null`.

| Existing workflows: rule | Eligible | Detected | Not detected | Unknown | Inapplicable | Decision coverage |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `HPC010`: concurrent CPU requests | 5 | 0 | 0 | 5 | 0 | 0/5 |
| `HPC011`: concurrent GPU requests | 1 | 0 | 1 | 0 | 4 | 1/1 |
| `HPC012`: injected OpenMP threads | 0 | 0 | 0 | 0 | 5 | Not defined |
| `HPC013`: fixed-delay readiness dependency | 2 | 1 | 1 | 0 | 3 | 2/2 |

CPU unknown reasons affected four specifications with missing CPU requests, two with inherited task counts, two with unresolved node distribution, and three with unresolved node selection. These categories overlap. This result motivates explicit context capture before a larger CPU evaluation; it does not justify filling omitted requests with zero or treating missing flags as faults. The five existing examples provide no eligible test of the injected-thread rule.

| Constructed controls: rule | Eligible | Detected | Not detected | Unknown | Decision coverage |
| --- | ---: | ---: | ---: | ---: | ---: |
| `HPC010`: concurrent CPU requests | 3 | 1 | 1 | 1 | 2/3 |
| `HPC011`: concurrent GPU requests | 3 | 1 | 1 | 1 | 2/3 |
| `HPC012`: injected OpenMP threads | 3 | 1 | 1 | 1 | 2/3 |
| `HPC013`: fixed-delay readiness dependency | 3 | 1 | 2 | 0 | 3/3 |

| Constructed context bundles: rule | Eligible | Detected | Not detected | Unknown | Inapplicable | Decision coverage |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `HPC010`: concurrent CPU requests | 4 | 1 | 2 | 1 | 0 | 3/4 |
| `HPC011`: concurrent GPU requests | 0 | 0 | 0 | 0 | 4 | Not defined |
| `HPC012`: injected OpenMP threads | 4 | 1 | 2 | 1 | 0 | 3/4 |
| `HPC013`: fixed-delay readiness dependency | 0 | 0 | 0 | 0 | 4 | Not defined |

The positive context uses two explicitly overlapping, two-node services whose combined declared CPU requests exceed the allocation; its profile supplies an excessive scalar OpenMP count to one service. The benign `env_file` case resolves inherited environment and CPU declarations and overrides a larger profile thread value. The software-override case exercises service `x-env` over global `x-env`, inline environment, `env_file`, and profile values. The unknown context has a scalar thread value but no declared service CPUs per task. Its CPU and OpenMP decisions remain unknown; merely providing more context files does not make the necessary request known.

| Raw-option validation calibration | Cases | Accepted | Rejected | Execution failures | Decision coverage |
| --- | ---: | ---: | ---: | ---: | ---: |
| Planner-owned long/compact CPU options, managed export, and batch-script bypass | 4 | 0 | 4 | 0 | 4/4 |
| Quoted multi-option metadata and compatible launch arguments | 2 | 2 | 0 | 0 | 2/2 |

The four rejections carry the expected `invalid_raw_slurm_option` diagnostic and the correct input field. Rejections are validation results, not warning detections, harmless configurations, or infrastructure failures. Benign cases include a quoted option-looking comment value and `--exact`/`--overlap`; accepting them is not a scheduler execution test.

| Controlled submission-environment calibration | Cases | Detected | Not detected | Unknown | Execution failures |
| --- | ---: | ---: | ---: | ---: | ---: |
| Changed `SBATCH_GPUS` and undeclared `SBATCH_MEM_PER_CPU` | 2 | 2 | 0 | 0 | 0 |
| Matching GPU value, unrelated/undocumented input names, and empty override environment | 3 | 0 | 3 | 0 | 0 |

Submission coverage is 5/5. `SBATCH_JOB_NAME`, `SBATCH_CPUS_PER_TASK`, and `SBATCH_NTASKS` produced no resource-override warning; their sentinel values did not appear in the report. The resource rule uses its documented input allowlist, not every variable with an `SBATCH_` prefix. These controlled `HPC014` notices concern what a submission environment could override; no scheduler interpreted the variables.

The self-contained positive fixture produced one finding per advisory rule, the existing MPI example produced one fixed-delay finding, the positive context produced one CPU and one OpenMP finding, and the submission track produced two override findings. These nine findings do not establish nine harmful configurations. A fixed delay can be intentional, and the resource rule compares potentially concurrent declared requests rather than observing how Slurm schedules the steps.

## Independent labels and accuracy

The checked-in [label template](../../../tests/fixtures/static-analysis-pilot/labels-template.json) is deliberately empty and keeps human validation pending. Real reviewers should preserve initial judgments before seeing tool output or calibration expectations, document disagreements and their resolution, and supply evidence for each final label. They must judge the narrow configuration predicate separately from any claim of performance harm. This convenience sample is already development material; a held-out study needs fresh cases and an explicit sampling procedure.

The optional label file uses this shape. The placeholders below illustrate the format; they are not completed judgments:

```json
{
  "reference": {
    "kind": "independent_human_adjudication",
    "reviewers": ["Actual independent reviewer names"],
    "adjudicator": "Actual decision owner",
    "date": "YYYY-MM-DD",
    "independent_of_tool_output": true,
    "independent_of_calibration_expectations": true,
    "procedure": "Describe initial judgments, context inspected, and disagreement resolution."
  },
  "labels": [
    {
      "case": "multi-node-mpi",
      "rule": "HPC013",
      "label": "unresolved",
      "evidence": "Replace with the human assessment and evidence location."
    }
  ]
}
```

Allowed labels are `positive`, `negative`, `unresolved`, and `inapplicable`. For `raw_options`, a positive label means the configuration should be rejected, and a negative label means it should be accepted; rejected/accepted outcomes map to detected/not-detected only inside that track's optional accuracy calculation. `HPC014` labels concern the controlled submission override predicate. Track-specific labels cannot be supplied for a case belonging to another track. An independent `inapplicable` label excludes the pair and is retained beside the provisional applicability record. If a reviewer considers a provisionally inapplicable pair eligible, revise the case's applicability and reason before scoring. Unknown case/rule identifiers, duplicate pairs, missing evidence, and missing independence/adjudication metadata are rejected. The runner validates these declarations; it cannot certify that the named people actually performed independent review. Do not relabel AI judgments as human evidence.

```sh
python3 scripts/static_analysis_pilot.py --labels /path/to/human-labels.json > /tmp/hpc-compose-static-pilot-labelled.json
```

Only supplied independent, resolved labels enter accuracy counts. Precision is true positives divided by human-resolved detections; recall is true positives divided by **all human-positive eligible cases**, including positives for which the checker abstained. The report exposes `positive_unknown` alongside decided false negatives, and separately shows positive/negative execution failures and invalid configurations, negative unknowns, unresolved/unlabelled cases, resolved-label coverage, and detections lacking a resolved label. Undefined ratios are `null`. Partial labelling cannot be represented as a fully adjudicated sample. With so few convenience-sampled cases, these conditional ratios would still not estimate field prevalence or general accuracy; this pilot reports counts rather than inferential confidence intervals.

## Bounded real-Slurm follow-up — not executed

No host `sbatch` is available in this session. The local Docker daemon and configured Podman machine were also unavailable during the parent task's read-only checks. No VM was started, no cluster image was built, and no Slurm workload was submitted. A local container running real Slurm could validate scheduler behavior, unlike fake-tool tests; it would not establish production-site behavior or a performance benefit.

A later, explicitly authorized site run can start with **one node, at most two Slurm CPU units, no GPUs, and a one-minute walltime per allocation**. Set an initial ceiling of three paired repetitions for each of two comparisons: injected OpenMP count versus requested CPU units, and fixed delay versus an actual readiness probe. This is at most 12 allocations and 24 allocated CPU-minutes at the requested ceiling, excluding separately recorded setup costs. Confirm these limits and the available CPU units with the site before submitting; stop at the ceiling rather than extending a noisy pilot.

Before execution, replace the calibration placeholders with a real fixed-work CPU kernel and a local server/client that records readiness and verifies its output. For the thread comparison, keep useful work, requested resources, affinity, environment, and executable constant while varying only the injected thread count. For the readiness comparison, use a server with a controlled startup delay and compare a short fixed wait with a readiness probe; retain an intentionally sufficient-delay case as a benign control within the same bounded allocation where possible. Record exact Slurm version, supported options, submission overrides, task/CPU requests, CPU masks, thread setting, launch order, and the independent human predicate label. Do not launch the deliberately opaque site-option fixture unchanged.

Randomize pair order, preserve every attempt, and require verified useful output rather than exit status alone. Record submission and start timestamps, queue and execution duration separately, elapsed time, allocated CPU-time, readiness timing, and failures/cancellations. Do not turn failed or cancelled runs into right-sizing recommendations. Stop on unexpected allocation growth, site errors, or unexplained output differences. Report failed attempts and unknown measurements; three pairs support procedure checking, not a converged performance claim. CPU/GPU concurrency and site-specific serialization require a separate approved experiment with an explicit step timeout; the offline warnings do not predict either its outcome or savings.

## Local verification

All 16 focused Python tests passed. They cover missing binaries, invalid arguments and JSON, subprocess failure/timeout, declared context copying, symlink/path rejection, isolation from ambient variables, raw rejection evidence, track-specific input validation, configuration/state side effects, inert tool tripwires, explicit denominators, partial detections, legacy limitations, label independence, and positive abstentions in recall. The Rust project-contract test runs the actual built binary over the complete pilot and checks all track counts, context decisions, validation outcomes, dry-run guarantees, unrelated-variable non-disclosure, and the absence of independent accuracy claims. Both are included in existing test entry points:

```sh
python3 -m unittest discover -s scripts/tests -p test_static_analysis_pilot.py -v
cargo test --locked --test project_contracts static_analysis_pilot -- --nocapture
```

These checks validate the runner and the selected local structured-specification behavior. They do not complete human adjudication, cluster execution, performance validation, external-workflow sampling, or arbitrary shell analysis.
