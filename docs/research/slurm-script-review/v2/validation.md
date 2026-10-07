# v2 validation record

This file records the agreement and error data for each stage (protocol §7 and §10). AI–AI agreement is reported as such. Human validation results (H2–H5) are added when the user completes them.

## Batch-0 pilot (2026-10-06)

### S3 triage (Sonnet) on 8 run-1 papers

| Source | Tier | Instances | Lines read |
| --- | --- | ---: | --- |
| Alnasir 2021, *Fifteen quick tips* | A | 17 | 160/160 |
| Fulton 2024, *Command lines vs. requested resources* | A | 13 | 197/197 |
| Jobstats 2023 | A | 9 | 214/214 |
| ZeroSum 2023 | A | 12 | 243/243 |
| Walltime correction 2020 | B | 7 | 288/288 |
| Backfilling dynamics 2006 | B | 9 | 445/445 |
| NERSC Job Script Generator 2022 (2-page abstract) | C | 4 | 71/71 |
| hwloc 2010 | X (E2) | 0 | 225/225 |

All 71 quotes passed the verbatim check. The anydoc conversion garbled Fulton's Tables II–IV and parts of hwloc §§II-B–IV; the affected claims are flagged in the cards.

### S4 deep assessment (Opus) on the 4 tier-A cards

| Source | S3 instances | Accepted | Modified | Rejected | Added by Opus | Tier changed |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| ZeroSum | 12 | 6 | 6 | 0 | 2 | no |
| Fulton | 13 | 4 | 9 | 0 | 3 | no |
| Alnasir | 17 | 7 | 9 | 1 | 9 | no |
| Jobstats | 9 | 5 | 4 | 0 | 1 | no |
| **Total** | **51** | **22 (43%)** | **28 (55%)** | **1 (2%)** | **15** | 0 of 4 |

Instances whose only change was adding the new `consequence_basis` field count as accepted. Of the 65 final instances, Sonnet missed 15 (23%); 3 of them are counterexamples. Alnasir accounts for 9 misses: it is an advice paper with many short tips, and Sonnet skipped several of them.

**Invented details inside otherwise valid instances.** No instance was wholly fabricated: the one rejection, Alnasir i04, is a real passage that is not a script practice. Sonnet did, however, add details the source does not state:

- Jobstats i04 and i07: detection criteria that the paper does not give.
- Alnasir i07: the phrase "login resources".
- Alnasir i16: an attribution that was really Sonnet's own cross-reference.
- ZeroSum i06: a remedy the source does not give.

Verbatim quotes do not protect against this, because the invented content sits in the descriptive fields, not in the quote. Field corrections, by frequency: conditions (8), magnitude (6), benign cases (4), consequences (2), practice wording (2), evidence type (2), element, stance and remedy (1 each).

Error types found:

- **Reversed or dropped condition.** Fulton i07 turned "cores go unused *if* users run multiple jobs or nodes" into an unconditional claim.
- **Overstated magnitude.** Fulton i11 reported request statistics as if they measured over-requesting. ZeroSum i02 called a slightly slower bound run "no difference".
- **Consequence over-coding.** ZeroSum i01 got F3 although the source states only runtime and contention.
- **Interpretation added by the reviewer.** ZeroSum i06 attributed a `--threads-per-core=1` remedy that the source does not give.
- **Missed counterexamples and benign cases.** Fulton: many small jobs are fine under user-exclusive nodes, and not using all 128 cores is plausible. ZeroSum: no measurable helper-thread effect at one thread per core.

Opus also recorded credibility concerns about the Fulton paper. Table IV, as extracted, gives about 93.6% matches, while the text says ">99%". The dataset sizes in the text and in Table II differ.

### Consequences for the pipeline

1. The S3 prompt was tightened on 2026-10-06, after this pilot. It now asks the reader to search actively for counterexamples, preserve the direction of conditions, restrict `magnitude` to effects of the practice itself, mark inferred consequences, and keep benign cases separate from explanations. The pilot cards were produced with the earlier prompt.
2. **The S4 Opus pass is mandatory for every tier-A source.** Sonnet cards are reliable for triage (tier, eligibility and verbatim quotes; no tier changed in 4 of 4). They are not reliable enough for catalog-level qualifiers: 55% of instances were modified, with some invented details, and 23% of instances were missed. Tier-B sources get S4 when they contribute a measured effect or a counterexample to a catalog entry. Catalog entries cite only S4-verified instances.
3. This pilot does not estimate Sonnet accuracy in general: n = 4 papers, all dense tier-A. The planned 15% second S4 pass and the H4 check provide the reportable figures.

### S1 screening

- **QGS venue scan.** 1,157 records were screened: 5 included, 24 uncertain, 1,128 excluded. All outputs matched their inputs one to one.
- **Main screening, all 10 parts (2026-10-06).** 2,916 records were screened: 69 included, 203 uncertain, 2,644 excluded. Exclusions by criterion: E4 1,606, E1 564, E2 271, E3 191, E7 12. All outputs matched their inputs one to one. Uncertain records go to full-text triage.
- **Retained for full text.** 301 records: main screening plus the venue scan, deduplicated.
- **Agreement sample.** 100 records, seed 20261006, stratified 50 Sonnet-kept and 50 Sonnet-excluded, order shuffled. The blind Opus screen writes `screening/agreement-sample.opus.jsonl`. The blind user form is `screening/agreement-sample-human.csv`. The key with Sonnet's decisions, `screening/agreement-sample.key.jsonl`, must not be opened before the blind screens are complete.
- **Sonnet vs. blind Opus (AI–AI, 2026-10-06).** Positive means *retain*, i.e. include or uncertain. With Opus as the reference: TP 47, FN 1, FP 3, TN 49. That gives Sonnet recall 0.98, precision 0.94, raw agreement 0.96, Cohen's κ 0.92. In the excluded stratum Opus retained 1 of 50, and only as uncertain; none would be includes. The point estimate scales to about 53 of 2,644 Sonnet exclusions, but 1/50 has a 95% Clopper–Pearson interval of 0.05%–10.6%, which is roughly 1–280 records. This is AI–AI agreement, not validated accuracy. The user's blind screen of the same 100 records (gate H2) is the human reference.

## Batch 2: S4 Opus vs. S3 Sonnet, all tier-A sources (2026-10-06)

This covers 39 S4 cards: the 4 pilot sources plus every tier-A source from waves 1–4. Across them, Opus reviewed 458 S3 instances:

| Verdict | Instances | Share |
| --- | ---: | ---: |
| Accepted | 229 | 50% |
| Modified | 219 | 48% |
| Rejected | 10 | 2% |
| Added by Opus | 98 | — |

The added instances are 18% of the final instances on these sources. Tier changed for 1 of 39 sources (walltime-impact, A → B). Eligibility changed for 0.

Recurring S3 error patterns, beyond those listed for the pilot:

- Application-level or build-level problems coded as job-script practice. Examples are compiler flags, makefile variables and application file-open loops; most of the rejections are this kind.
- Source qualifiers dropped ("for our setup", "at times", "seems to").
- Counterexamples and benign cases missed.
- Statistics re-attributed. For example, 81 never-schedulable jobs were credited to one rule when the source spreads them over two.
- Practice/stance mismatches: a harmful practice coded as a counterexample.

Opus also recorded **source-level problems** in the appraisals: internal numeric inconsistencies in 12 or more sources, single-run measurements, and confounded comparisons. Some sources also misstate Slurm semantics, for example "resources held until the time limit" and "default distribution is round robin". Opus wrote its notes on how each claim transfers to Slurm from model knowledge, without network access; each is checked against the G2 Slurm documentation before a catalog entry relies on it.

Consequence: catalog entries rely on S4-verified instances for tier-A sources. Tier-B instances get a targeted S4 check when they are the sole support for an entry or carry a measured effect.

## Batch 3: S8 Opus verification of G2 instances (2026-10-06)

All 199 Sonnet instances from the 11 SchedMD pages were reviewed against the full page text:

| Provenance | Reviewed | Accept | Modify | Reject | Duplicate |
| --- | ---: | ---: | ---: | ---: | ---: |
| D (derived by us from documented semantics) | 114 | 62 (54%) | 32 (28%) | 14 (12%) | 6 (5%) |
| G (the manual warns or recommends) | 85 | 63 (74%) | 18 (21%) | 3 (4%) | 1 (1%) |

Opus also added 10 instances. Among them are the manual's explicit warning against calling `srun` or other Slurm commands from shell loops, and `SLURM_JOB_CPUS_PER_NODE` treated as a plain number.

D rejections fall into three groups: misreadings of default or precedence semantics, derivations that need an unlikely user action, and interactive-only or administrator-only content. Rejected and duplicate instances are kept in `synthesis/rejected.jsonl` with the reason.

Several S8 reviews also corrected D claims that were wrong in substance, not just in wording. For example, the claim that job steps share GPUs by default is false; steps receive exclusive GRES unless `--overlap` is given. This supports the protocol rule that semantics-derived claims (stream D) enter the catalog only after verification.

Two items stay open. Cross-page duplicates among G2 pages are merged at synthesis, because all G2 pages form one source family. An FAQ claim about `InactiveLimit` is flagged as possibly stale and needs checking against `slurm.conf(5)`.

The `InactiveLimit` claim was later checked: the current `slurm.conf(5)` says the limit has no effect upon batch jobs, so the FAQ text is outdated ([checks](checks.md), K6).

## Synthesis: second-coder agreement (S14, 2026-10-06)

A blind 20% sample of the usable instances (652 of 3,265 before the E-lang exclusion, stratified by element, seed 20261006) was coded again by independent Opus agents (7 batches). They saw the extracted practice, a verbatim quote, the stance, conditions and remedy, and the final catalog list (ID, name, symptom), but not the first coding. The first coding is the S3/S4 card for element and consequences, and the final catalog (S11/S12) for the anti-pattern and role. Instances that stage 1 left unassigned count as "none".

| Decision | Agreement | Cohen's κ |
| --- | ---: | ---: |
| Element (10 classes) | 0.84 | 0.82 |
| Consequences, per code F1–F8, all 652 instances (macro mean) | 0.92–0.99 | 0.81 (range 0.77–0.85) |
| Consequences, supporting instances only (n = 586) | 0.92–0.99 | 0.81 (range 0.77–0.87) |
| Anti-pattern (400 entries plus none) | 0.89 | 0.89 |
| Theme (66 themes plus none) | 0.91 | 0.91 |
| Role (member or counterexample), where both chose the same entry | 1.00 | 0.98 |

Of the 70 anti-pattern disagreements, 29 are between entries of the same element (13 of them in the same theme), 22 cross elements, and 19 are "none" on one side (10 where the first coding left the instance unassigned, 9 where the second coder found no fitting entry). They are listed in `synthesis/agreement/disagreements.json` for the H3 review.

After the E-lang exclusion (English-only sources), 17 sampled instances from excluded sources drop out; on the remaining 635 the figures are unchanged at two decimals except element (κ 0.82, agreement 0.84), consequences (macro κ 0.81; supporting instances 0.82), anti-pattern (κ 0.89) and theme (κ 0.91).

Limitations. This is AI–AI agreement and is not reported as human agreement. Both coders read the same extracted practice text, so the anti-pattern agreement measures whether the catalog's entries are distinct and recognizable from an instance, not whether independent extraction would find the same practices. The coders treated consequences of counterexamples differently (the consequence the claim is about, or none); the supporting-instance figure removes that effect.
