# v2 batch log

All counts are taken from the files in `search/`, `screening/`, `grey/` and `cards/`.

## Batch 0: protocol, QGS, string, pilot (2026-10-06)

- **Protocol v2** was approved by the user (gate H1).
- **QGS** was frozen at 23 core and 25 extended papers.
- **Final search string v5** finds 19 of the 23 core QGS papers (83%). See [queries](search/queries.md).
- **Pilot:** Sonnet triaged 8 papers, and Opus deep-read the 4 tier-A ones. See [validation](validation.md).

## Batch 1: search, screening, retrieval, grey extraction (2026-10-06)

### White literature (OpenAlex)

| Step | Records |
| --- | ---: |
| Identified by v5 (unique OpenAlex works) | 4,993 |
| Excluded by script: non-paper type (software 1,357; dataset 491; other 59) | 1,907 |
| Excluded by script: non-English | 106 |
| Already in the run-1 inventory (they enter through S5) | 32 |
| Decision reused from the venue scan | 32 |
| Screened on title/abstract by Sonnet (S1) | 2,916 |
| — S1 include / uncertain / exclude | 69 / 203 / 2,644 |
| Venue-scan records retained (PEARC, SC, SFI) | 29 |
| **Retained for full text** (deduplicated) | **301** |
| Full text retrieved | 151 |
| Not retrieved and uncertain, re-screened on the full abstract (S1b): include / uncertain / exclude | 18 / 27 / 68 |
| **Access requests to the user** (Priority 1: 55, Priority 2: 27) | **82** |
| S2.5 eligibility on digests (151 retrieved): eligible / unsure / exclude | 37 / 41 / 73 |
| QGS-core overrides (exclude → full read) | 1 |
| Deferred very long low-priority texts | 2 |
| **New records queued for a full read (S3)** | **77** |

S1 agreement (AI–AI): Sonnet compared with a blind Opus screen gave κ = 0.92 and recall 0.98 (see [validation](validation.md)). The user's blind screen is pending.

### Run-1 reconciliation (S5)

- Run 1 has 146 records: 141 full reads and 5 exclusions.
- The 32 transfer-method papers move to the related-work set (E7).
- Pre-classification (S5a) of the remaining 109 papers gave 15 A, 52 B, 40 C and 2 X.
- The 67 A/B papers are queued for a full re-read under the v2 prompt; 6 of them already have pilot S3 cards.

### Grey literature

| Stream | Frame | Items | Relevant | Instances |
| --- | --- | ---: | ---: | ---: |
| G2 Slurm docs | 11 SchedMD pages | 11 | 11 | 199 (85 documented G, 114 semantics-derived D) |
| G3 Stack Exchange | 6 sites × 3 tags, score ≥ 3, answered | 375 | 159 | 333 |
| G1 center docs | TOP500 2026-06 frame parsed (256 unique sites) | — | — | Batch 3 |
| G4 checker tools | — | — | — | Batch 3 |
| G5 training material | Some OpenAlex/Zenodo hits (JURECA, NeSI slides) are in the white-literature queue | — | — | Batch 3 |

Every grey instance passed the verbatim-quote check. Sonnet extracted them; they are unverified until they reach catalog synthesis.

## Batch 2: full reading (2026-10-06)

| Step | Count |
| --- | ---: |
| Additional full texts from the user's Zotero library (from 82 access requests) | 50 |
| — S2.5 on those 50: eligible / unsure / exclude | 16 / 22 / 12 |
| Access requests still unobtainable (E6): 6 software/data artifacts → G4, 9 web guides → G5, 17 none | 32 |
| **S3 full reads by Sonnet (cards), including the 8 pilot cards** | **183** |
| — tier A / B / C / X | 39 / 111 / 19 / 14 |
| **S4 deep reads by Opus** (every tier-A source) | **39** |
| Usable white-literature sources (tier A/B, included) | 145, in 140 study families |
| Slide decks and tutorials moved to grey G5 (they fail white I2) | 6 |
| Usable instances (all streams) | 1,909 (546 S4-verified) |

Run-1 reconciliation: [run1-reconciliation.md](run1-reconciliation.md). Only 57 of run 1's 141 eligible full reads (40%) remain tier A/B.

## Batch 2 (original plan): full reading

- **S3 full reads by Sonnet:** 138 papers (about 964k words) across 29 agents. This covers 61 run-1 A/B re-reads not yet carded and 77 new papers.
- **S4 deep reads by Opus:** every tier-A paper, and any tier-B paper that contributes a measured effect or counterexample.
- **S4 second pass:** a 15% sample for the agreement figure.

## Batch 3: grey literature, snowballing, completion (2026-10-06)

| Step | Count |
| --- | ---: |
| Snowballing iteration 1 (OpenAlex): seeds resolved / candidates screened | 137 / 2,719 |
| — S1 include / uncertain / exclude | 21 / 148 / 2,550 |
| — retrieved / S2.5 eligible / unsure / excluded / S3 full reads | 91 / 17 / 20 / 54 / 37 |
| G1 frame: sites / eligible / operators / sampled new (plus 14 run-1) | 286 / 148 / 108 / 32 |
| G1 producers with pages: 14 run-1 + 30 sampled (2 sampled operators are non-Slurm) | 44 (104 pages, 916 instances) |
| G4 checker tools: relevant / rules | 8 of 11 / 162 |
| G5 training pages: relevant / instances | 12 / 121 (including 5 slide decks moved from white) |
| S8 Opus verification of G2: reviewed / rejected / duplicate / added | 199 / 17 / 7 / 10 |
| S4 Opus deep reads, cumulative (every tier-A source) | 50 |
| **Final evidence base: usable instances** (Opus-verified) | **3,265** (827) |
| White-literature usable sources / families | 178 / 170 |

Synthesis stage 1 (S11) was started per element. See `STATE.md`.

## Synthesis (2026-10-06)

| Step | Count |
| --- | ---: |
| S11 stage-1 candidates (11 element files) / reassigned instances | 567 / 65 |
| S12 final entries / themes / merged groups / dropped | 400 / 66 / 109 / 0 |
| Claim checks against primary documentation (checks.md) / catalog corrections | 7 / 5 entries |
| E-lang exclusion (user direction): G1 pages / producers fully removed / instances | 16 / 5 / 100 |
| — entries that lost instances / withdrawn (no members left) | 59 / 1 (AP-J19) |
| **Catalog after exclusion** | **399 entries in 66 themes** |
| G1 centers after exclusion (14 run-1 + 25 sampled) | 39 |
| S14 agreement sample after exclusion (of 652) | 635 |
