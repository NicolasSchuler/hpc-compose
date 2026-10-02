# ICPE 2027 reconsideration: the calendar, and a stronger thesis

- **Date:** 2026-08-15
- **Supersedes:** the operative recommendation of
  [the meta-analysis](icpe-2027-meta-analysis.md) (sections 1, 4–6, 9) and, before it,
  [the positioning analysis](icpe-2027-positioning-analysis.md) (sections 1–6, 10). Their
  *verification* content remains valid; their *strategy* does not survive this document.
- **Why:** two independent defects — the plan's calendar does not exist, and its thesis is
  self-referential even after the pivot.

---

## 1. The calendar defect (fatal, and checkable)

ICPE 2026's verified dates (from `icpe2026.spec.org/important-dates/`):

| Milestone | ICPE 2026 (verified) | ICPE 2027 (pattern, unannounced) | Distance from today |
| --- | --- | --- | --- |
| Research-track abstract | Nov 3, 2025 | ~Nov 2026 | ~11 weeks |
| Research-track paper | **Nov 17, 2025** | **~mid-Nov 2026** | **~13 weeks** |
| Research-track notification | Jan 19, 2026 | ~Jan 2027 | — |
| Camera-ready | Feb 20, 2026 | ~Feb 2027 | — |
| Emerging-research paper | Jan 23, 2026 | ~late Jan 2027 | ~23 weeks |
| Artifact submission | Jan 29, 2026 | ~late Jan 2027 | ~24 weeks |

The whole planning package runs on a ten-month horizon (Aug 2026 → Jun 2027) built for a
submission that does not exist. Concretely: the positioning analysis's Gate 3 ("the last
cheap moment to change the paper's shape") lands at months 4–5 = **Dec 2026–Jan 2027, after
submission**; its draft months (8–9) land after notification; its slack month (10) after the
conference. No amount of thesis polishing fixes a plan that cannot submit.

**Consequence:** the operative question is not "which thesis" but "which calendar lane."
Every plan below is derived from the real deadlines.

## 2. The substance defect

The probe-fidelity pivot was a real improvement, but it repeats the package's original
error one level up: it narrows the claim until it is small enough to defend — and the
package's own diagnosis applies to the result. A study of *whether our canary feature
produces good requests* is:

1. **self-referential** — the object of study is a feature of the authors' own tool, and
   the baseline (arm A) is authored by the same person (inter-rater helps, does not cure);
2. **null-plausible** — minimized runs cannot observe what they do not exercise; the
   literature-community answer to "does a 1-minute probe predict a 4-hour run's peak
   memory?" is likely "no, obviously", which makes even the honest negative result feel
   foregone;
3. **thin in its best case** — "here is a per-axis characterization of our feature" is a
   modest contribution that ICPE reviewers will read as a tool-study unless it produces a
   *method or model others can adopt*.

## 3. The stronger thesis hiding in the repository

**Multi-service applications on batch schedulers waste allocation time in three
mechanically distinct components, and this repository is uniquely instrumented to measure
and recover all three.**

| Waste component | Definition | Measured by (existing) | Recovered by (existing) |
| --- | --- | --- | --- |
| **C1 — over-requested axes** | requested − peak-used per axis | `rightsize` observations (sacct MaxRSS/elapsed + GPU sampler), coverage metadata | probe-derived requests (`germinate` minimized plan + in-job assertions) |
| **C2 — lifetime mismatch** | (allocation lifetime − service lifetime) × service resources | `sacct` per-step elapsed + `steps.jsonl` step map (needs one small aggregation helper, B8) | lifetime-aware grouping of services into allocations (new; evaluable by simulation) |
| **C3 — idle gaps** | requested-but-idle windows: readiness, warm-up, drain | `watchdog` idle-window classification | readiness-coupled shared lifetime (the tool's core model) + watchdog-verified minimization |
| **C4 — energy** | kWh per component, basis declared | `score.rs` integration with PUE/TDP basis | same mechanisms, denominated in kWh on GPU axes |

Why this is more convincing than probe fidelity:

1. **Positive either way.** The decomposition always exists; the finding is the *relative
   sizes* across workload classes (e.g., for LLM serving, warm-up gaps may dominate; for
   batch training, C1 may dominate). There is no null to fear.
2. **Venue fit.** Capacity management, resource scheduling, instrumentation, and energy
   efficiency are ICPE's core scope — the CFP lists them by name.
3. **A reusable method.** Per-service attribution *with declared coverage* inside a shared
   batch allocation is the enabler that no prior work in our two literature passes has
   (seff/reportseff are per-job; cloud telemetry is per-container but not denominated in
   scheduler cost units with coverage metadata). The method is the contribution others
   adopt; the tool is the vehicle.
4. **The probe study becomes a chapter, not the spine.** C1's recovery is the probe
   mechanism; the fidelity characterization is the evaluation of that recovery path. All
   the package's verified findings (B1–B6 fixes, claim bans, artifact tiers) still apply.

Honest caveats: the C2 recovery algorithm (lifetime-aware grouping) is not deeply novel as
an optimization; the novelty profile is *instrumentation method + first empirical
decomposition + recovery mechanisms*. That is a realistic, defensible ICPE profile. If a
reviewer asks "isn't the waste obvious?", the answer is the measurement: nobody has the
sizes, and the sizes decide which mechanism to build.

## 4. Three calendar lanes (the real decision)

| Lane | Target & date | Content | Feasibility | Verdict |
| --- | --- | --- | --- | --- |
| **L1 — Research track, ~Nov 17, 2026** | Full paper, 10 pages | Waste decomposition + C1 recovery study: 8–10 specs × 3–5 runs ≈ 30–60 jobs | Requires B5 deploy path to work within 2 weeks *and* ~6 weeks of cluster runs before a mid-Oct draft freeze. No margin. | Gamble; acceptable only if B5 verified in week 1 and the author accepts a thin paper |
| **L2 — Emerging track (~Jan 23, 2027) + Artifact track (~Jan 29, 2027)** | 6-page WIP/position paper (double-anonymized) + 4-page tool artifact | WIP: the decomposition model, preliminary C1/C3 numbers if cluster works, offline C4/energy and drift material regardless. Artifact: tiered artifact, DOI, badges (SPEC RG fast-track eligible) | Both deadlines ~5 months out; WIP explicitly welcomes preliminary and negative results; the artifact is nearly ready today | **Recommended** |
| **L3 — Research track 2028** | Full paper with the completed study | The package's ten-month program, re-based on the decomposition thesis: full workload set, inter-rater arm, energy leg, C2 algorithm + simulation, second site if reachable | The ten-month plan finally fits a real calendar | **Recommended** |

L2 and L3 compose: the WIP and the artifact start the community conversation and secure
badges/DOI infrastructure in 2027; the research paper lands the complete study in 2028
(and can be invited to TOMPECS as an extended version, per the 2026 rules). L1 is only
worth taking if the author prefers a thin 2027 research paper over a WIP — the WIP has
essentially the same content risk profile with a later deadline.

## 5. Revised plan (for whichever lane is chosen)

**Week 1 (kill tests, unchanged from the positioning analysis, now genuinely critical):**
(a) B5: cross-compile and deploy an unreleased build to the HoreKa login node — this
single fact decides L1 vs L2; (b) `scontrol show partition` + file the `advanced` request;
(c) commit the planning package (meta-draft, reviews, ledger, positioning analysis,
meta-analysis, this document — all currently untracked or unversioned).

**If L1 (only if B5 passes in week 1):** freeze the tool after B1/B2 (terminal-state guard,
deadline sampler) in September; author 8–10 specs with assert blocks; run arm B then arm C
October–early November; draft freeze mid-October. Cut: inter-rater arm, energy leg if
unready, C2 entirely (one paragraph of future work).

**If L2:** months 1–2 fix B1–B4/B6 + B8 (step-lifetime aggregation) and run the offline
studies (drift 2×2, evidence survival, workload characterization); month 3 attempt the
bounded cluster pilot (if B5 works by then, C1/C3 preliminary numbers; if not, the WIP is
the model + offline results + the explicit open questions — which is what the track asks
for); month 4 write the 6-pager and the 4-page artifact paper; month 5 submit both, mint
the DOI.

**If L3 (always, in parallel):** the L2 work is the first three months of the ten-month
program re-based on the decomposition thesis; add the inter-rater arm, energy leg, C2
algorithm + simulation evaluation, and the full workload set.

## 6. What this changes in the existing package

| Item | Before | Now |
| --- | --- | --- |
| Thesis | Probe fidelity (feature study) | Waste decomposition + recovery (method + characterization + mechanisms) |
| Paper spine | RQ1–RQ4 probe RQs | C1–C4 decomposition as the model; probe fidelity is C1's evaluation |
| Timeline | 10 months to a nonexistent deadline | Lanes derived from verified 2026 dates |
| 2027 outcome | One research paper (unachievable as planned) | WIP (6 pp.) + tool artifact (4 pp.) + badges + DOI; research paper 2028 |
| Probe-fidelity material | The whole paper | C1 recovery mechanism + (optionally) an emerging-track WIP on its own |
| Cluster dependency | 300–500 jobs, mandatory | 30–60 jobs (L1/L2 pilot) or zero (offline core) |
| Primary risk | "Our feature study" | "Obvious waste" — answered by the measurement, which is the point |

The verification content of the earlier documents stands: the 15 confirmed claims, the
B1–B6 fix list, the claim-language bans, the artifact tiers, and the double-anonymous
identity plan all carry over unchanged.
