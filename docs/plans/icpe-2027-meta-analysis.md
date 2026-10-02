# ICPE 2027 meta-analysis: state of the plan, verified facts, and concrete suggestions

- **Date:** 2026-08-15
- **Code baseline:** commit `9a7302f` (same as the positioning analysis)
- **Relation to the package:** this document sits *on top of* the ten-file planning
  package. It (1) maps what each document contributes and where they conflict, (2) verifies
  the load-bearing claims of the newest document — [the positioning analysis](icpe-2027-positioning-analysis.md) —
  against the code, (3) makes the strategic judgment explicit, and (4) adds concrete
  suggestions the package does not contain: an inter-rater evaluation arm, an energy leg,
  a profitability decision rule, an optional apply-with-provenance mechanism, and a
  double-anonymous submission identity plan.

---

## 1. Executive summary

The planning package has converged, in its newest document, on the right answer to the
question "what is publishable at ICPE 2027 from this repository?" — **the compiler-derived
probe-fidelity thesis** (a minimized run of the *same* compiled specification, per-axis
fidelity characterization, allocation-seconds delta, measurement-validity metadata as a
versioned output contract). I independently verified every load-bearing claim of that
document against the code at `9a7302f`; all check out (Section 3). The pivot is correct,
and the closing adjudication of the positioning analysis — "the mechanism question is the
empirical question, and nobody has answered it" — is the strongest argument in the package.

What this analysis adds is five concrete upgrades to the plan, in descending value:

1. **An inter-rater arm for the authored baseline (H1's arm A).** The one remaining
   self-oracle in the new design is not the tool's correctness but the *baseline requests*:
   if the author writes both the "expert" requests and the probe-derived requests, the
   comparison is loaded. Have 1–2 colleagues author arm-A specs from workload descriptions,
   blind to the probe results. This is the cheapest validity upgrade in the whole plan.
2. **A profitability decision rule, not just a figure.** F4 (amortization) becomes a
   contribution if it is a rule: probe cost = probe node-minutes + queue wait; breakeven at
   rerun count *N*; validated empirically. Reviewers reward decision rules.
3. **An energy leg.** `score.rs` already computes kWh with a declared basis; ICPE explicitly
   lists energy-efficiency benchmarking. Report the delta in kWh on GPU axes alongside
   TRES-seconds. Requires the sampler fix (B2) first.
4. **The watchdog as a verification mechanism, not a System-section mention.** The
   mechanism triangle — *probe proposes, watchdog verifies, assertions certify* — is the
   paper's mechanism story and it is already implemented (watchdog consumes the same
   metrics the canary enables). Elevate it.
5. **An optional apply-with-provenance mechanism (B7).** `rightsize` reports recommend
   `target_path` edits but nothing writes them back. A `--apply` path that edits the spec
   at the named field, with diff preview and a recorded before/after, would be a mechanism
   no neighbor has (VPA applies in-cluster; cloud autoscalers apply to deployments; none
   write back to a versioned declarative spec with provenance). Optional: the paper can
   describe the transformation without shipping it.

The plan does **not** need new user-facing features. The needed work is four correctness/
measurement fixes (B1–B4), one accounting helper (B6), and the study harnesses (H1–H4).
Everything else in the repository (weather, LSP, notebook, workspaces, sweeps, rendezvous)
should stay explicitly outside the paper's claim space.

---

## 2. Map of the planning package

| Document | Role | Status vs. the pivot |
| --- | --- | --- |
| `icpe-2027-meta-draft.md` (416 lines) | Full paper draft under the "safe conjunction" thesis | **Superseded as thesis**; still the best source for terminology, requirements, section reasoning |
| `icpe-2027-related-work-report.md` (+ second pass, 919 lines) | Two literature passes; direct prior art for every ingredient; closest-neighbor matrices | Valid; the pivot's "no prior art for same-artifact probes" claim should be re-checked against it |
| `icpe-2027-review-results.md` (527 lines) | Seven-persona adversarial review of the meta-draft | Valid for the old thesis; verdict "READY_WITH_TARGETED_REVISIONS" |
| `icpe-2027-review-meta-review.md` (421 lines) | Meta-review; 7-section manuscript + 3-RQ shape | Still the best structural guidance for the *paper*, needs re-mapping onto the probe thesis |
| `icpe-2027-open-improvement-ledger.md` (3,334 lines, 34 items) | Itemized work ledger with phases A–E | Valid; needs a re-baseline against the pivot (several items become conditional) |
| `icpe-2027-positioning-analysis.md` (311 lines) | **The pivot**; diagnosis, thesis, contributions, work items, kill tests, RQs, figures, artifact tiers, sequenced plan | The operative document; verified below |
| `icpe-2027-review-prompt.md`, `icpe-2027-literature-prompt.md`, reference `.bib` files | Process scaffolding | Reusable for the re-review cycle |

**Conflicts to resolve (the package contradicts itself):**

- *Thesis:* meta-draft says "safe conjunction"; positioning says "probe fidelity". The
  review-meta-review's proposed thesis ("compiles ... into one inspectable Slurm job whose
  generated batch supervisor coordinates native job steps, without deploying a separate
  cluster daemon") is a *description of the system*, not a research claim — it survives only
  as the System section. **Decision: the positioning thesis wins; the meta-draft's thesis is
  demoted to system description.**
- *RQ count:* meta-review recommends 3 RQs (conformance, cost, boundary); positioning
  proposes 4 (probe sufficiency, per-axis fidelity, instrument self-metadata, drift). These
  are different cuts over different claims. **Decision: adopt the positioning's 4 RQs**;
  the old "cost of abstraction" RQ survives only as a two-paragraph absolute-overhead report
  (see E-A in Section 6), and the old conformance RQ survives only as the negative-corpus
  rejection-quality proposal in Section 4.3 plus the external oracles (H3).
- *Ledger scope:* several ledger items (I04, I05, I09–I11, E05, E06, E11) are explicitly
  conditional; the pivot makes more of them conditional. Re-baseline the ledger with the
  positioning analysis as the reference.

---

## 3. Verification ledger (claims checked against code at `9a7302f`)

Every load-bearing claim of the positioning analysis that I could check mechanically is
**confirmed**. Nuances are noted where the claim needed precision.

| # | Claim (positioning analysis) | Evidence | Verdict |
| --- | --- | --- | --- |
| V1 | `minimized_canary_plan` clones the `RuntimePlan` and caps time/cpus/mem/GPUs | `src/commands/runtime/germinate.rs:309-363`; also renames to `{name}-canary`, enables GPU/Slurm/CPU collectors, caps per-service GPU fields and GRES | Confirmed — the "same artifact modulo a named transformation" property is real |
| V2 | `wait_for_canary_terminal` returns `Ok` on *any* terminal state | `germinate.rs:406-430` — `if snapshot.scheduler.terminal { return Ok(()) }`; no exit-code check | Confirmed — an OOM-killed or TIMEOUT canary feeds truncated usage into recommendations; B1 is real |
| V3 | Only the GPU axis is coverage-gated; memory/CPU/time emit high confidence unconditionally | `src/job/rightsize.rs:444-491` (GPU: `allocation_complete` → confidence, else Low); `:306-345` memory: High whenever MaxRSS exists; `:531-552` time: High whenever sacct elapsed exists | Confirmed — B3 is real |
| V4 | Sampler is a drifting `sleep` loop; all five JSONL files truncated at start | `src/render/metrics.rs:643-648` (`sleep "$METRICS_INTERVAL_SECONDS"`), `:656-660` (`: >` on GPU/processes/Slurm/CPU/step-map files) | Confirmed — B2 and B4 are real; a requeued attempt destroys prior-attempt telemetry |
| V5 | Preflight declares read-only but writes | `src/preflight.rs:683-700` (`fs::create_dir_all` + write probe); policy table `docs/src/agent-command-safety.md:90` tiers `preflight` as `automatic-read-only` with `--fs-probes` adding `local-write` | Confirmed, with nuance: the divergence is that the *base* path writes while the *documented* write tier is `--fs-probes`. Fix must move the cache-dir probe behind the flag or re-tier the policy |
| V6 | "Exact script preview" is false as written; preview passes `runtime_root: None` | `src/commands/spec.rs:356, 440, 631` (preview/render paths) with comment at `:621` explaining the print path has no annotation comments; submission paths pass `Some(...)` | Confirmed — preview differs by `runtime_root` and annotation comments; the positioning's correction ("identical except two enumerated lines, and prove it") is right |
| V7 | 77 pinned output schemas with registry and CI drift gate | `ls schema/outputs/*.schema.json | wc -l` = 77; registry `src/output/contract.rs:181-282` | Confirmed |
| V8 | Per-service attribution chain: `hpc-compose:<service>` step names → `steps.jsonl` → stats nulling un-attributable samples | `src/domain.rs:167`; `src/render.rs:748` (STEP_MAP_FILE); `src/job/stats.rs:1192` (step-map load), `:1718` (cgroup parse test nulls `job_123` without step component) | Confirmed |
| V9 | Energy scoring with kWh, PUE, declared `energy_basis` | `src/job/score.rs:101, 293`; integration at `:786-800` (trapezoid over sample durations — hence B2 prerequisite) | Confirmed |
| V10 | Watchdog exists with status/action classification and history | `src/job/watchdog.rs` (965 lines), `build_watchdog_snapshot`, `classify_watchdog_for_record` | Confirmed |
| V11 | No `.sbatch` files in git; rendered scripts gitignored | `git ls-files '*.sbatch'` = 0; `.gitignore` has `/*.sbatch` | Confirmed |
| V12 | Release drift: install path reads v0.1.52, code is 0.2.3 | `.github/latest-published-release` = `v0.1.52`; `Cargo.toml` = `0.2.3` | Confirmed |
| V13 | HoreKa envelope: `normal` = 1 node / 72 h / 4 GPUs; `advanced` = 10 nodes on request; MIG profiles offered | `docs/src/haicore-guide.md:52-64` | Confirmed (documented, not observed — the kill test stands) |
| V14 | Test substrate: fake-tool integration tests, harnesses, dev-cluster with real Slurm | 22 `tests/cli_*.rs` files + 4 harnesses + `tests/support/`; `dev-cluster/` runs real `slurmctld`/`slurmd` in a container | Confirmed |
| V15 | No `sbatch --test-only` support anywhere (H3 is new work) | `grep -rn "test-only" src/` = no matches | Confirmed |

**Claims I could not verify from the repo alone** (they need external confirmation, all
already flagged in the positioning analysis): the actual HoreKa partition limits
(`scontrol show partition`), the login-node Rust version (1.75), the author's other
publications for the double-anonymous check, and whether any third-party specs exist.

---

## 4. Strategic judgment

### 4.1 The pivot is right — and here is the sharpest formulation

The meta-draft's thesis is a *system description*; the positioning analysis's thesis is a
*measurement question with a negative half*. ICPE's Research Track asks for "novel research
contributions ... with a compelling evaluation" and explicitly covers measurement,
instrumentation, energy efficiency, and workload characterization. A per-axis empirical
characterization of what a compiler-derived minimized probe observes — denominated in
TRES-seconds and kWh, with a falsifier either way — fits the venue's letter and spirit
better than any abstraction claim this repository can defend, because the literature
(verified by the two passes) has direct prior art for every *abstraction* ingredient but
none for the *same-artifact probe* mechanism.

### 4.2 The mechanism triangle (the paper's mechanism story)

Three implemented mechanisms, one story:

```mermaid
flowchart LR
    P["compiler-derived probe<br/>(germinate: minimized_canary_plan)"] -->|"same artifact, capped axes"| R["probe-derived request<br/>(rightsize: target_path)"]
    R -->|"re-run, asserted"| A["in-job assertions<br/>(render: assert blocks)"]
    W["idle-resource watchdog<br/>(watchdog.rs)"] -->|"verifies no idle resources<br/>in the minimized run"| A
    A -->|"sufficiency oracle"| D["TRES-second delta<br/>(B6 accounting helper)"]
```

- The **probe** proposes (compiler-derived minimization, the property no historical-usage
  predictor has).
- The **watchdog** verifies (in-job detection of requested-but-idle resources in the
  minimized run — mechanically feasible today because the canary enables exactly the
  collectors the watchdog consumes; must be validated in the pilot).
- The **assertions** certify (exit codes, artifact patterns, max durations — the sufficiency
  oracle for "the probe-derived request was enough").

This triangle is the difference between "a tool that suggests smaller requests" (prior art:
`seff`, reportseff, Ponder, Sizey, KS+, VPA) and "a closed loop from specification to
minimized probe to verified smaller request" (not in the literature).

### 4.3 What I would change in the positioning analysis's plan

| Change | Why | Effort |
| --- | --- | --- |
| **Inter-rater arm A** (colleagues author baseline requests blind to probe results) | Kills the last self-oracle: the *baseline*, not the tool | S — but has a lead time; recruit now |
| **Energy leg** (kWh delta on GPU axes, basis declared) | ICPE lists energy benchmarking; `score.rs` already computes it; idle-GPU power is the largest waste in the delta | S (after B2) |
| **Profitability rule** (breakeven rerun count *N* per spec, validated) | Turns F4 into a contribution: "when is probing worth it" | S (analysis, not code) |
| **Watchdog elevated to verification mechanism** | Currently demoted to "appears once in a System section"; it is half the closed loop | S (one figure + one paragraph) |
| **B7: apply-with-provenance** (`rightsize --apply` writing the `target_path` field, diff preview, recorded before/after) | The only mechanism that would be *new as a feature*, not just as a study; no neighbor writes back into a versioned declarative spec | M — optional, decide after Gate 1 |
| **Absolute-overhead table** (plan/render time, script size, supervisor boot vs native `srun`) | The old "cost of abstraction" RQ survives as two paragraphs of absolute numbers; cheap and answers a predictable reviewer question | S |
| **Negative-corpus rejection quality** (unsupported keys → rejection class + source location) | The only survivable part of the old RQ1 besides external oracles | S (corpus exists in tests; needs a table) |

---

## 5. Mechanisms: build / fix / explicitly decline

### 5.1 Fix (prerequisites for any measurement claim — B1–B4, B6 from the positioning analysis)

1. **B1 — terminal-state guard.** `wait_for_canary_terminal` must distinguish COMPLETED from
   OOM/TIMEOUT/FAILED before a canary's usage may feed a recommendation. *Correctness
   prerequisite for H1.*
2. **B2 — deadline-scheduled sampler.** Replace `sleep $INTERVAL; sample` with an
   absolute-deadline tick; measure drift before/after. *Prerequisite for every
   duration-weighted number, including the energy integral (score.rs:786-800).*
3. **B3 — coverage/confidence symmetry.** Extend coverage gating to memory/CPU/time axes so
   "coverage-gated recommendations" becomes a true statement about the tool, not one axis.
4. **B4 — per-attempt metrics scoping.** Stop truncating all five JSONL files at sampler
   start so requeue attempts keep their telemetry. *Prerequisite for multi-attempt
   measurement and for RQ3(c).*
5. **B6 — TRES-second accounting helper.** `requested − used` per axis
   (`src/job/accounting.rs:207-268`). The unit converter for every delta in the paper.
6. **Preflight policy divergence** (V5): move the cache-dir write probe behind `--fs-probes`
   or re-tier the documented policy. Small, but it is exactly the class of "documented
   boundary vs. actual behavior" discrepancy the paper's reproducibility leg is about —
   and a reviewer reading the policy docs will find it.

### 5.2 Build (only if the study needs them)

- **H3 external oracles:** `sbatch --test-only` harness, shellcheck over rendered corpus,
  dev-cluster expectation registry. The one-sentence rebuttal to "you validate your own
  tool."
- **B7 (optional):** apply-with-provenance as described above. Gate on Gate 1.
- **RQ4 drift harness** and **RQ3(c) evidence-survival harness** — fully offline, cheap,
  and they give the paper two RQs that need no cluster.

### 5.3 Explicitly decline (do not build for this paper)

- Weather-based submission scheduling (queue-aware placement of probes): interesting but a
  second study; keep `weather` out of the claim space (one sentence in System section max).
- Auto-scaling/elasticity inside the allocation: out of scope by the repo's own non-goals
  and the paper's scope; mentioning it invites comparison with VPA/cloud autoscalers on
  their terms.
- LSP, notebook, workspaces, evolve, rendezvous: DX features; a reviewer seeing them in the
  paper will read scope sprawl (the meta-draft's own rejection risk #4).
- User study / task study (ledger E08): deferred P3; not needed for this paper.

---

## 6. Evaluation set (ordered by cost, gated by kill tests)

| ID | Study | Baseline / control | Metric | Falsifier | Offline? | Effort |
| --- | --- | --- | --- | --- | --- | --- |
| H1 | Probe fidelity + sizing delta (12–20 specs with assert blocks) | Arm A: authored request (ideally inter-rater); arm B: post-hoc sizing from one full run (`seff` practice); arm C: probe-derived via `germinate` | Sufficiency = COMPLETED + all assertions pass; delta = TRES-seconds (+ kWh on GPU axes); cost = probe node-minutes + queue wait | Arm C sufficiency materially below arm B on claimed axes | No | M |
| H2 | Effective-config drift vs. content hash | SHA-256 of compose file (BioCodex mechanism) | 2×2 detection table over 20 injected cases, 10 env-only | Env-only drift undetectable because snapshot redacts the field | **Yes** | S |
| H3 | External-oracle conformance | `sbatch --test-only`, shellcheck, dev-cluster expectation registry | Rejection/acceptance agreement on a seeded corpus | Oracle disagreements above threshold | Mostly | S |
| H4 | Workload characterization | Example corpus + spec-to-script expansion stats | Escape-hatch usage, expansion ratios, readiness-mode distribution | — (descriptive) | **Yes** | S |
| RQ2's arm B reuse | Per-axis probe fidelity | Same spec's full-size run | Signed relative error + failure-mode class per axis (faithful/saturated/terminated/unrelated) | All axes faithful → RQ2 folds into RQ1 (still fine); all terminated → invert headline | No | free (reuses H1) |
| E-A | Absolute overhead | Native `srun` baseline | Plan/render time, script size, supervisor boot-to-first-step | Overhead above declared margin | No (dev-cluster OK for state, not timing) | S |
| E-B | Inter-rater arm A | 1–2 colleague-authored requests, blinded | Agreement rate with author-authored requests; delta re-computed on their arm | Inter-rater variance swamps the delta | No | S + lead time |
| E-C | Instrument self-metadata (RQ3) | Shipped sampler behavior vs. fixed | (a) sampling drift bias on energy integral; (b) confidence-class changes under symmetric gating; (c) evidence survival under SIGKILL/requeue/concurrent writers | Bias below noise floor → report null, keep fix | (c) fully; (a) needs cluster | S |
| E-D | Drift (RQ4) | — | 2×2 over injected cases | See H2 | **Yes** | S |

**Statistical discipline (pre-register before any run):** paired per-spec comparisons;
sign test or bootstrap CIs on the delta; thresholds for "faithful" declared before data;
repetitions ≥ 5 for duration-sensitive arms; report absolute values plus ratios.

---

## 7. Presentation

### 7.1 Titles (anonymized submission must not name the tool)

- Default: **"Compiler-Derived Resource Probes: What a Minimized Run of the Same Slurm
  Specification Can Observe"**
- Negative-result-ready: **"Probing the Probe: Per-Axis Fidelity of Compiler-Derived
  Minimized Runs for Slurm Allocations"**
- Delta-forward: **"From One Run to the Next: Recovering Requested-but-Unused Allocation
  Time with Compiler-Derived Probes"**

### 7.2 Abstract skeleton (4 sentences)

1. Problem: resource requests on batch systems are authored once and rarely revisited;
   existing sizing tools use history from full runs you had to make anyway.
2. Mechanism: a declarative specification can compile itself into a minimized probe run of
   the same application — same artifact, capped resource axes.
3. Study: per-axis fidelity of probes vs. full runs across N specs; delta in TRES-seconds
   and kWh from acting only on faithful axes; correctness guarded by in-job assertions and
   verified by the idle-resource watchdog.
4. Result-shaped: faithful axes recover X; saturated/terminated axes are characterized with
   their failure-mode classes; instrument metadata (coverage, confidence, energy basis) is
   published as a versioned output contract.

### 7.3 Figures (positioning analysis F1–F5 + T1, plus)

- F6: the mechanism-triangle timeline (probe → request → watchdog-verified minimized run →
  asserted sufficiency) — one compact sequence diagram replacing several prose paragraphs.
- F4 upgraded: breakeven rerun count with the decision rule overlaid.

### 7.4 Claim-language and terminology contract (extend the positioning's ban list)

- Ban: "right-sizing" as the paper's noun; "canary" as the mechanism's name in the
  headline (reserved meaning in production-verification folklore — use **"minimized probe"**);
  "deterministic" (no script digest exists); "coverage-gated recommendations" until B3;
  "reduced wasted node-hours" (counterfactual — say "requested-but-unused TRES-seconds fell
  from X to Y"); energy without declared basis; carbon claims; "X% of realistic
  specifications" (population claim over self-authored files).
- Use: "probe fidelity", "probe-derived request", "same-artifact probe", "coverage-gated"
  (after B3), "effective-configuration drift".

### 7.5 Double-anonymous identity plan (not addressed in the package)

ICPE 2026 uses double-anonymous review; 2027 is expected to follow. The repository is
public under a personal GitHub account with a live docs site — the tool name "hpc-compose"
is unique and searchable, so naming the tool in the anonymized PDF is a deanonymization
vector. Concrete plan:

1. Use a **neutral placeholder name** (or no name) in the anonymized submission; reveal the
   real name at camera-ready.
2. No URLs to the repo, docs site, or any identifying resource in the anonymized PDF.
3. All prior work in third person; check whether the author's other publications (KIT
   affiliation) could be linked via distinctive phrasing.
4. Artifact: submit at artifact-review time (post-acceptance for research-paper artifacts),
   so the artifact itself can be public then; the paper must not reference it earlier.
5. Decide the "who is a co-author" question early — it affects the anonymization checklist.

---

## 8. Venue compliance checklist (ICPE 2026 rules, provisional for 2027)

| Item | Requirement | State | Action |
| --- | --- | --- | --- |
| Format | ACM double-column, **10 pages excl. references/appendices** | meta-draft is 14 sections | Adopt the 7–8 section shape (meta-review §7) with the probe spine; appendices won't be published — keep the paper self-contained |
| Track fit | Regular research papers need "compelling evaluation"; EERCS is the fallback | Probe study qualifies as regular | Keep EERCS as the escape hatch if the pilot dies |
| Anonymity | Double-anonymous; third-person prior work | Not planned anywhere | Section 7.5 plan; decide submission identity now |
| Artifact | Research-paper artifact → badges (Available / Evaluated-Functional / Reusable); **archival DOI (Zenodo) by camera-ready — "GitHub are not archival services"** | No DOI exists | Mint DOI before camera-ready; prepare tiered artifact (positioning §9); note SPEC RG fast-track for Reusable badges |
| Open access | ACM Open from 2026; APC waived for participating institutions | KIT likely participates | Verify KIT ACM Open coverage early; budget $250–350 if not |
| Downstream | Research-track papers invited to **TOMPECS special issue** | Not planned | The extended-version path for multi-site/energy follow-ups — mention in the plan |
| Release drift | Reviewer following documented install path gets v0.1.52, paper describes 0.2.3 | Broken | Fix `.github/latest-published-release` or the docs; freeze the exact release for the paper |
| Dates | ICPE 2027 CFP not yet announced; re-read when it lands | — | The 2026 page says "provisional" everywhere — re-check page limits, anonymity, and deadlines |

---

## 9. Sequencing (delta over the positioning analysis's plan)

The positioning analysis's kill-test-first sequencing is right. Changes:

- **Add to Month 1:** recruit the inter-rater baseline authors (lead time); check the
  author-publication/anonymity question; verify KIT ACM Open.
- **Month 2:** add B3/B4 to the same fix batch as B1/B2 (they share the metrics/render
  surface); fix the preflight policy divergence (V5) in the same pass.
- **Month 3:** run E-C(c) and E-D (both offline) in parallel with H2/H4; draft F5/T1.
- **Months 4–5:** author the workload set; run arm B first; draft F2 immediately (Gate 3).
- **Month 6–7:** arm C reruns; energy leg (after B2); profitability rule; F3/F4.
- **Months 8–9:** draft, freeze, DOI, artifact tiers; regenerate figures from frozen JSON;
  two weeks for threats to validity.
- **Contingency (unchanged):** if the deploy path (B5) is unsolvable → offline material
  (RQ3c + RQ4 + H4) as data/emerging-results submission; if the pilot shows no faithful or
  saturated axis → invert to the negative characterization as the headline.

---

## 10. Risk register

| Risk | Likelihood | Impact | Mitigation |
| --- | --- | --- | --- |
| Login-node deploy path unsolvable (B5) | Medium | Critical (no cluster arm) | Kill test in week 1; cargo-zigbuild/musl; contingency pivot to offline RQs |
| Probe fidelity uniformly negative | Medium | High (headline inverts) | The thesis is falsifier-first by design; negative characterization is citable; pre-registered threshold |
| Arm A inter-rater variance swamps the delta | Low–Med | High (delta credibility) | Recruit early, blind, protocol the workload descriptions |
| HoreKa envelope narrower than documented | Low | High (multi-GPU/MIG plans) | `scontrol show partition` in week 1; `advanced` request filed immediately |
| Queue wait makes 300–500 jobs socially infeasible | Medium | Medium (H1 arm C cost) | Shared-account etiquette plan; short jobs; amortization analysis justifies reruns |
| Sampler fixes change measurements mid-study | Medium | Medium | Freeze the tool before arm B starts; B1–B4 land before Month 4 |
| Reviewer compares against seff/VPA on their terms | High | Medium | Claim-language bans; "probe fidelity" framing; mechanism triangle figure |
| 10-page budget busts with 4 RQs + 6 figures | Medium | Medium | 7–8 section shape; appendices for extended matrices (not published — keep core self-contained) |

---

## 11. Decisions needed from the author (in priority order)

1. **Adopt the probe-fidelity thesis as the paper's spine?** (Recommended: yes; demote the
   meta-draft thesis to System-section description.)
2. **Who are the co-authors, and what submission identity/anonymization strategy?**
   (Needed before any prose; affects naming and URLs.)
3. **Can the inter-rater arm be recruited?** (Two colleagues, blind, protocol written by
   the author — the cheapest validity upgrade in the plan.)
4. **Is `rightsize --apply` (B7) in scope?** (Optional mechanism; decide after Gate 1; the
   paper can describe the transformation without shipping it.)
5. **Which workload set?** (Positioning: single-node LLM inference server + HTTP client as
   the running workload, one CPU-bound contrast. Confirm the image availability on HoreKa.)
6. **Energy leg in or out?** (Recommended: in, on GPU axes only, basis declared.)
7. **Job budget and shared-account etiquette** for the study (300–500 short jobs).
8. **Third-party specs**: any route to even 20 specs the author did not write? (Converts
   "on our N-spec workload set" from a liability to a strength.)
9. **Freeze policy:** exact release + commit for the paper; fix the v0.1.52/v0.2.3 drift;
   mint the DOI at camera-ready; `cargo vendor` for air-gapped builds (none exists).
10. **Commit the planning package** (including this document and the positioning analysis —
    currently untracked) so the plan is versioned with the code it describes.
