# ICPE 2027 positioning analysis

- **Date:** 2026-08-13
- **Code baseline:** commit `9a7302f`, `Cargo.toml` version 0.2.3
- **Method:** read-only repository analysis (six subsystem inventory agents, 156 mechanisms
  catalogued), four proposal lenses producing 24 candidate contributions, three independent
  adversarial reviews (novelty, feasibility, ICPE program committee), lead synthesis and
  hand-verification of load-bearing claims
- **Relationship to the existing package:** this document does not replace
  [the meta-draft](icpe-2027-meta-draft.md), [the review](icpe-2027-review-results.md),
  [the meta-review](icpe-2027-review-meta-review.md), or
  [the improvement ledger](icpe-2027-open-improvement-ledger.md). It addresses a question none
  of them asked: whether what survives their narrowing is enough for an ICPE paper, and what
  in this repository could make it more.

## 1. Diagnosis

**The currently planned paper is not publishable at the ICPE Research Track as designed.**

Three independent grounds, each sufficient on its own:

1. **RQ1 is a self-oracle.** "Supported input semantics are lowered correctly" is checked
   against handwritten reference scripts and a declarative semantic oracle — both authored by
   the tool's author, both after the tool existed. `git ls-files '*.sbatch'` returns nothing;
   rendered scripts are gitignored. The reference corpus does not exist yet, and when it does
   it will have been written by the person whose lowering it validates.
2. **RQ2 is a null result by construction.** Non-inferiority against a hand-written script is
   the price of admission, not a contribution. ICPE reviewers evaluate performance-engineering
   *consequences*.
3. **Novelty-by-conjunction is the stated position.** The two literature passes correctly
   established direct prior art for every ingredient. The package's response was to narrow the
   claim until it became a conjunction of known parts, which is the standard rejection trigger
   at systems venues.

### Why the prior package reached this point

**It optimizes defensibility, not contribution.** Review simulation, adversarial review,
meta-review, and a 3,334-line ledger are all processes for *removing attackable claims*.
Iterating them converges on the smallest defensible claim, which is by construction the least
interesting one. The package states the problem in its own voice:

> "Do not claim reduced wasted allocation time, improved productivity, or improved
> reproducibility unless the corresponding study actually measures it."
> — [meta-draft](icpe-2027-meta-draft.md), Evaluation safeguards

That instruction is correct. The conclusion drawn from it was wrong. The right response to "you
may not claim reduced wasted allocation time" is not "then do not claim it" — it is "then design
the study that measures it." The package never made that turn.

**It was written top-down from the thesis and never inventoried the code.** Grep across all ten
`icpe-2027-*` planning files returns zero occurrences of `germinate`, `rightsize`, `watchdog`,
`kWh`, `HPC00`, `ProvenanceSpan`, or `metrics-probe`. The only "canary" hits refer to secret
canaries in export testing. The repository contains a fully implemented, integration-tested,
schema-pinned measure-to-recommend loop the 6.7k-line planning corpus never mentions. Its schema
count (65) is also stale: `ls schema/outputs/*.schema.json | wc -l` returns **77**.

## 2. What the repository actually contains that the package missed

All verified by direct code reading at `9a7302f`.

| Mechanism | Evidence | Why it matters |
| --- | --- | --- |
| **Compiler-derived probe runs** | `src/commands/runtime/germinate.rs:309-363` `minimized_canary_plan` clones the `RuntimePlan` and caps `time`, `cpus_per_task`, `mem`, and GPU requests | The probe and the production run are **the same compiled artifact modulo a named transformation**. No historical-usage predictor can claim this. |
| **Right-sizing engine** | `src/job/rightsize.rs` (1,134 lines); recommendations carry `target_path` naming the exact spec field (`x-slurm.mem`, `x-slurm.time`, per-service CPU/GPU paths) plus a confidence class | The loop closes back into the source specification's own namespace. |
| **Efficiency and energy scoring** | `src/job/score.rs` (1,532 lines); weighted GPU/memory/compute-time/energy score, kWh estimates with PUE, GPU TDP, CPU watts-per-core, explicit `energy_basis` | ICPE scope explicitly includes "benchmarking energy efficiency". |
| **Per-service attribution chain** | `src/domain.rs:167` names every step `hpc-compose:<service>` → `src/render.rs:748` writes a runtime step map to `steps.jsonl` → `src/job/stats.rs:1192` attributes samples to services, nulling what it cannot attribute (`stats.rs:1718`) | Complete, and enabled by compiling to one allocation with stable named steps. |
| **Measurement self-awareness** | `CollectorCoverageScope::{Allocation, BatchNode, Unknown}`, `CollectorCoverage {scope, expected_nodes, observed_nodes, degraded, reason}`, `src/job/stats.rs:133-247` | The instrument reports the scope and degradation of its own measurements. This is a genuine instrumentation property and it is schema-pinned. |
| **Idle-resource watchdog** | `src/job/watchdog.rs`, `WatchdogStatus` / `WatchdogAction` | In-allocation detection of requested-but-idle resources. |
| **77 pinned output schemas** | `schema/outputs/`, registry at `src/output/contract.rs:181-282`, CI drift gate | The strongest artifact-evaluation asset in the repository. |

## 3. Positioning recommendation

### Thesis

> A declarative allocation-scoped specification can compile itself into a minimized probe run of
> the same application. We characterize, per resource axis, what such a probe can and cannot
> observe about the production run, and quantify the requested-but-unused allocation-seconds
> recovered by acting only on the axes where probe fidelity holds.

This names a measurement question rather than an abstraction claim; it contains an explicit
negative half, so it produces a result whichever way the data lands; its delta is denominated in
a currency that costs money; and its enabling property — probe and production run are the same
artifact modulo a named transformation — is the one thing the compilation model buys that
`seff`, `reportseff`, Sizey, Ponder, KS+, Kubernetes VPA and AWS Compute Optimizer structurally
cannot.

### Contributions, in order

1. **Per-axis probe fidelity** for compiler-derived resource probes (memory, `cpus_per_task`,
   walltime, GPU count): what a minimized run of the same spec observes relative to a full-size
   run, and in which direction it is wrong.
2. **The allocation-seconds delta** from acting only on faithful axes, correctness-guarded by
   in-job assertions (`src/render.rs:1604-1700`), against two real practices as baselines.
3. **Measurement-validity metadata as a versioned output contract** — coverage, confidence and
   energy basis, schema-pinned — together with the defects found in our own instrument and the
   measured effect of fixing them.
4. **Effective-configuration drift detection** as the reproducibility leg.

Everything else — the compilation model, the supervisor, provenance spans, the assurance ladder
— appears once in a System section as enabling mechanism, and is claimed for nothing.

### What to cut

| Currently planned | Verdict | Reason |
| --- | --- | --- |
| RQ1 conformance as headline | Demote to one subsection | Self-oracle. Keep only external oracles: shellcheck over rendered examples, the dev-cluster expectation registry, and a new `sbatch --test-only` harness. |
| RQ2 non-inferiority as headline | Demote to two paragraphs of absolute overhead | Null result. Never use non-inferiority language. |
| RQ3 public Compose corpus | Cut | No such corpus exists; the claim would be a population rate over 51 self-authored files. |
| RQ4 two-site portability | Cut or mark "not evaluated" | One site. |
| RQ6 assurance ladder | Cut as an RQ | Needs a fault taxonomy and a neutral baseline; both unaffordable. Worse, the interesting fault classes are ones the abstraction itself manufactures. |
| "Exact script preview" | Correct or delete | False as written: preview paths pass `runtime_root: None` (`src/commands/spec.rs:356,440,631`), submission paths pass `Some(...)`. Say "identical except two enumerated lines," and prove it. |

### Track

Target the **Research Track**, with Artifact Evaluation in parallel. ICPE 2027 detailed track
pages were still TBA on 2026-08-09 — re-read the CFP the week it lands.

Contingency: if probe fidelity comes back uniformly negative, the material is still real but
becomes an instrument-plus-dataset contribution; route it to whatever ICPE 2027 calls its data
or emerging-results track, framed as a negative characterization.

## 4. Venue compliance — not addressed anywhere in the existing package

1. **ICPE uses double-anonymous review.** Author names must be omitted and prior work referenced
   in the third person. `CITATION.cff` carries the author name and KIT affiliation, the
   repository is public under a personal GitHub account, and the documentation site is live.
   Decide the submission identity deliberately: anonymize the tool name for review and prepare
   an anonymized artifact mirror.
2. **The artifact track requires an archival DOI.** ICPE states plainly that "GitHub are not
   archival services"; Zenodo or equivalent is required by camera-ready. No DOI exists in the
   repository today.
3. **Ten pages excluding references** (2026 rules, provisional for 2027) against a fourteen-section
   plan. The compression advice in the existing review is not optional.
4. **Release drift breaks the documented install path.** `.github/latest-published-release` reads
   `v0.1.52` while `Cargo.toml` and the git tags read `0.2.3`. A reviewer following the documented
   install path gets a different tool than the paper describes.

## 5. Access envelope — corrected

The adversarial round concluded that a single-node, single-GPU ceiling kills most multi-resource
work. **That conclusion is too pessimistic**, and the correction changes the plan. Per this
repository's own site guide ([haicore-guide.md:54-64](../src/haicore-guide.md)):

- Partition `normal`: up to **1 node, 72 hours, and 4 full GPUs per job** — not one GPU.
- MIG profiles are offered: `gpu:1g.5gb`, `gpu:2g.10gb`, `gpu:4g.20gb`.
- Partition `advanced`: **up to 10 nodes**, available by request through site support.

Consequences: multi-GPU co-residency, per-service GPU attribution across up to four devices on
one node, and controlled isolation contrasts via MIG are all potentially in reach, and the
multi-node ceiling is a support request rather than a hard wall. These limits are *documented*,
not observed — confirm with `scontrol show partition` in week one, and open the `advanced`
request immediately since it has a lead time you do not control.

## 6. Concrete work items

**HARVEST — the mechanism exists, only the study is missing. This is the cheapest path to a paper.**

| # | Item | Buys | Effort |
| --- | --- | --- | --- |
| H1 | **Probe fidelity + sizing delta study.** 12–20 specs with `assert` blocks; three arms: authored request / full-run post-hoc sizing / probe-derived sizing via `germinate`. | The entire positive delta and the entire negative result | M |
| H2 | **Effective-config drift vs file hash.** 20 injected drift cases, half YAML edits, half environment/profile-only. Fully offline. | A direct differentiator against BioCodex 2026, which cannot see a change that leaves the YAML byte-identical | S |
| H3 | **External-oracle conformance.** Wire `sbatch --test-only`; report shellcheck-over-rendered-output and the dev-cluster expectation registry. | The one-sentence rebuttal to "RQ1 checks your own tool" | S |
| H4 | **Workload characterization figure.** Escape-hatch usage, spec-to-script expansion, readiness-mode distribution over the example corpus. | Owns the "is a 1000-line generated script inspectable?" objection before a reviewer weaponizes it | S |

**BUILD — new mechanism required.**

| # | Item | Buys | Effort |
| --- | --- | --- | --- |
| B5 | **Cross-compile/deploy path to the login node.** Login-node Rust is 1.75; the crate needs 1.88 / edition 2024. `cargo-zigbuild` or static musl. | **Unblocks every cluster experiment.** Currently unowned and on the critical path — do this first. | S–M |
| B1 | **Observation-ceiling threading + terminal-state guard.** | Prerequisite for H1. Verified bug: `wait_for_canary_terminal` (`germinate.rs:406-430`) returns `Ok` on *any* terminal state, so an OOM-killed or TIMEOUT canary feeds truncated usage into a high-confidence recommendation. | S |
| B2 | **Deadline-scheduled sampler.** Replace the drifting `sleep $INTERVAL; sample` loop (`src/render/metrics.rs:643-648`) with an absolute-deadline tick; measure drift before and after. | Prerequisite for every duration-weighted number, including the energy integral at `src/job/score.rs:786-800` | S |
| B3 | **Coverage/confidence symmetry.** Only the GPU axis is coverage-gated (`src/job/rightsize.rs:444`); memory, CPU and time emit high confidence unconditionally. | Makes "coverage-gated recommendations" a claim the paper may actually make | S |
| B4 | **Per-attempt metrics scoping.** `start_metrics_sampler` truncates all five JSONL files at start (`src/render/metrics.rs:656-660`), so a requeued attempt destroys the prior attempt's telemetry. | Prerequisite for any multi-attempt measurement | S |
| B6 | **TRES-second accounting helper.** `requested − used` per axis from `src/job/accounting.rs:207-268`. | The unit converter through which every delta in the paper is denominated | S |

Note on effort: every renderer change must survive shellcheck over the rendered example corpus,
the tests that execute the generated supervisor under real bash, ~4,500 lines of render
assertions, and the 77-schema CI drift gate. "S" in this codebase is another project's "M."

## 7. Research questions

Four RQs, all single-node executable, conditional only on B5.

| RQ | Claim | Baseline | Metric | Falsifier |
| --- | --- | --- | --- | --- |
| **RQ1** | A compiler-derived probe produces a sufficient production request at a net allocation saving | (A) authored request; (B) post-hoc sizing from one full run — the `seff`/`reportseff` practice | Sufficiency = COMPLETED **and** all in-job assertions pass; savings = requested-minus-used TRES-seconds; cost = probe node-minutes plus queue wait | Arm C sufficiency materially below arm B on the claimed axes |
| **RQ2** | Per axis, a minimized probe observes the production envelope | The same spec's full-size run (arm B — no extra jobs) | Signed relative error plus a failure-mode class per axis: *faithful* / *saturated* / *terminated* / *unrelated* | All axes faithful → RQ2 folds into RQ1. All axes terminated/unrelated → the headline inverts to a negative characterization, which is still a citable result |
| **RQ3** | The instrument's own metadata changes the conclusions it licenses | Shipped sampler behaviour; current asymmetric confidence gating | (a) sampling drift and its bias on the energy integral; (b) recommendations changing confidence class under symmetric gating; (c) evidence survival under SIGKILL, requeue and concurrent writers | Bias below noise floor → report the null, keep the fix |
| **RQ4** | Resolved-configuration comparison detects drift that content hashing cannot | SHA-256 of the compose file (the BioCodex mechanism) | 2×2 detection table over 20 injected cases, 10 of them environment-only | Env-only drift undetectable because the snapshot redacts the changed field |

RQ2 costs no extra cluster time — it reuses RQ1's arm B runs. RQ4 and RQ3(c) are fully offline.

## 8. Presentation

| Figure | Shows |
| --- | --- |
| F1 | *From specification to probe* — the IR chain with `minimized_canary_plan` as the single IR→IR transformation, and the arrow back from `target_path` into the source spec. The paper's only architecture figure. |
| F2 | *Per-axis probe fidelity* — observed-probe vs observed-full, one panel per axis, points coloured by failure-mode class. **The key figure.** |
| F3 | *Requested vs used* — paired per spec, three arms, sufficiency marked. The positive-delta figure. |
| F4 | *Amortization* — cumulative allocation-seconds against rerun count, with the crossing points. Answers "is the probe worth it?" |
| F5 | *The instrument corrects itself* — sampling interval distribution before/after, and the induced change in integrated energy. |
| T1 | The RQ4 drift-detection 2×2. |

**Running workload:** a single-node LLM inference server plus client (the `vllm-openai` /
`llama-app` shape). It fits the access envelope, has large memory dynamics on exactly the axis
where probe fidelity is most in doubt, has substantial warm-up so probe/full divergence is
visible, uses an **HTTP** readiness gate rather than a `sleep` that carries no information, and
is instantly legible to an ICPE audience. Carry one CPU-bound contrast workload so the paper is
not an ML paper.

**Claim-language traps.** Ban by name: "reduced wasted node-hours" (counterfactual — say
"requested-but-unused TRES-seconds fell from X to Y"); "X% of realistic specifications"
(population claim over self-authored files — say "on our N-specification workload set");
"the previewed script is the submitted script" (false); "deterministic" (no script digest exists
anywhere; `SubmissionRecord` carries `script_path` only); "coverage-gated recommendations" (true
of one axis in four until B3); "not slower than a hand-written script" (the null being escaped);
energy without its declared basis, and never a carbon claim; and **"right-sizing"** as the
paper's noun — it invites comparison with `seff`/Ponder/Sizey/VPA on their terms. Use **"probe
fidelity"** and **"probe-derived request."**

## 9. Artifact evaluation

Three labelled tiers, each stating what it can and cannot establish.

- **Tier 0 — no cluster, ~15 minutes.** Test suite; validate/render/shellcheck the example
  corpus; every static command; the **complete RQ4 harness**; the **complete RQ3(c) harness**;
  and regeneration of F2, F3, F4 and T1 from frozen JSON. This tier reproduces the paper's
  figures and one of four RQs end to end with no allocation. Make it the headline.
- **Tier 1 — Docker/Podman, ~1 hour.** The dev-cluster suite with real `sbatch`/`slurmd`/`sacct`.
  **State explicitly that it produces ordering, state and exit-code evidence and no timing
  evidence**, and give the reason (`TaskPlugin=task/none`, all `Constrain*=no`,
  `JobAcctGatherFrequency=10`). Saying this yourself is worth more than a reviewer finding it.
- **Tier 2 — real cluster plus interactive OTP.** RQ1 and RQ2. Not automatable; ship submission
  scripts, raw per-run JSON with `schema_version`, analysis notebooks, and a figure-to-run manifest.

Freeze before submission: a published release matching the paper (resolve the v0.1.52/v0.2.3
drift); a Zenodo DOI in `CITATION.cff`; the 77 output schemas; the workload specs **including
their assert blocks** (they are the correctness oracle, so freezing them freezes the validity
condition); and raw per-run JSON. Consider `cargo vendor` — no vendored tree exists, so an
air-gapped build is currently impossible.

## 10. Sequenced plan

**Month 1 is entirely kill tests**, because the adversarial round showed that months of work were
about to be spent on directions falsifiable in an afternoon.

| Kill test | Scale | Decides |
| --- | --- | --- |
| `scontrol show partition` for every reachable partition; open the `advanced` request | minutes + a ticket | Whether multi-node exists. Documented as 10 nodes on request — start the lead time now |
| Submit `gpu:full:2` and `gpu:full:4`, and a MIG profile | 3 jobs | Whether multi-GPU co-residency and per-service attribution are in reach |
| **Cross-compile and deploy an unreleased build to the login node** | 1–2 days | **The critical-path blocker.** No deploy path, no cluster arm |
| `sbatch --test-only` against bad time/partition/QOS/GRES | 7 invocations | What H3's external oracle can see |
| Two oversubscribing `--exact --overlap` steps on one node | 1 job | Whether concurrent steps block or run |
| **Probe-fidelity pilot: 6 specs at min caps vs full request** | ~12 jobs | **The headline's go/no-go.** Pre-register the threshold |

**Gate 1 (end of month 1).** If the deploy path is unsolvable, pivot to the offline material
(RQ3c + RQ4 + H4) as a data/tool submission. If the pilot shows no axis faithful or saturated,
invert the paper to the negative result now, not in month 7.

- **Month 2** — B1, B2, B3, B4, B6. Fix the `preflight` policy divergence (it declares read-only
  but calls `fs::create_dir_all` plus a write probe, `src/preflight.rs:683-700`).
- **Month 3** — RQ4 end to end, RQ3(c) at N=hundreds locally, H4, H3. **Gate 2:** two of four RQs
  finished, not started.
- **Months 4–5** — Author the workload set with assertions. Run arm B first: it is both RQ1's
  baseline and RQ2's ground truth. Draft F2 immediately. **Gate 3:** F2 exists with real data —
  the last cheap moment to change the paper's shape.
- **Months 6–7** — Arm C reruns, sufficiency adjudication, F3 and F4. **Gate 4:** numbers with
  intervals.
- **Months 8–9** — Draft, freeze, mint the DOI, package the tiers, regenerate every figure from
  frozen JSON. Reserve two weeks for threats to validity; with this access envelope it decides
  the review.
- **Month 10** — Slack. OTP-gated shared-account access does not schedule linearly.

## 11. Open questions for the author

1. **Does any reachable partition have `MaxNodes > 1`, and are `gpu:full:4` and MIG profiles
   grantable?** Documented yes for 4 GPUs and MIG; `advanced` gives 10 nodes on request. Confirm,
   and file the request in week one — it is the single constraint that most changes this plan.
2. **What is the realistic job budget** — quota and shared-account etiquette — for 300–500 short
   jobs over six months? Arm B is expensive and cannot be skipped.
3. **Can an unreleased build reach the login node?** Nine work items inherit this blocker.
4. **Is there any route to specifications the author did not write?** Even 20 third-party specs
   would convert every "X% of specs" statement from unlicensed to genuine — the cheapest possible
   upgrade to the paper's empirical standing.
5. **Are you willing to publish the negative half as the headline?** RQ2 produces a result either
   way, but only if framed as a question from the start. As a threat-to-validity the same data
   reads as an excuse; as a question, "cheap probes do not sample the production envelope, and
   here is the per-axis mechanism" is a finding the workflow-sizing and cloud-autosizing
   communities would cite.
6. **What identity does the submission use** under double-anonymous review, and when is the
   Zenodo DOI minted?

## 12. Closing adjudication

The three adversarial reviewers disagreed most sharply on probe-derived sizing: the feasibility
reviewer called it the strongest proposal in the set; the program-committee reviewer killed it on
mechanism. Both are right, and the resolution is the paper.

The committee reviewer is correct that capping a resource does not reliably produce a
right-censored observation — it produces a crash, a slower run, or a different computation,
depending on the axis. The feasibility reviewer is correct that this is the only proposal whose
measurement fits the access envelope: intra-node, short-job, single-site, no participants, no
third-party corpus, denominated in a currency that costs money.

**The mechanism question is the empirical question, and nobody has answered it.** The literature
assumes probes are either sound (canary-sizing folklore) or unnecessary (learn online from
production runs you had to make anyway — Ponder, Sizey, KS+, VPA). Measuring, per axis, what a
compiler-minimized probe of the *same specification* actually observes — and showing the answer
differs by axis in a predictable, mechanistic way — is neither a conformance check of your own
tool nor a claim that your abstraction is free. It is the one direction that is simultaneously
novel enough to defend, positive enough to matter, and small enough to actually run.
