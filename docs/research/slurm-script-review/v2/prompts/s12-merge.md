# S12a synthesis stage 2: global merge structure (Opus)

Stage 1 produced anti-pattern candidates per script element (`synthesis/stage1/*.json`; element B was split into B1 and B2). Your task is to decide the **final catalog structure**. You do not write merged text; per-element agents do that afterwards (S12b). Read `prompts/criteria.md`, protocol Section 5 ("Catalog structure") and `prompts/s11-synthesis.md` first.

Input: `synthesis/stage2-input.json`, holding:

- `candidates`: every stage-1 candidate with key, element, name, symptom, best practice, consequences, tier, member count and counterexample count. If a key occurred in two files, the second carries a file prefix (for example `B2:B-...`).
- `reassign`: instances that stage 1 proposed to move to another element, with the proposed anti-pattern name and the instance's compact fields.
- `similar_pairs`: a lexical shortlist of possible duplicates (TF-IDF cosine ≥ 0.3 over name, symptom and best practice). The shortlist is neither complete nor a decision: high scores can be distinct practices that share vocabulary, and some duplicates use different words.

Open a candidate's full stage-1 entry in `synthesis/stage1/<source_file>.json` whenever the short fields are not enough to decide.

## Tasks

1. **Merge duplicates** across files and elements: the B1/B2 halves, and the same practice coded under two elements (for example "threads exceed `--cpus-per-task`" under B and D). Merge if practice and mechanism are the same, including site-specific variants of one practice (site specifics become conditions). Keep candidates separate if a detector would need different evidence. Stage-1 notes flag likely merges; the list is in `STATE.md` under "Flags from stage-1 agents".
2. **Pick the element** where the practice is primarily visible in the script. Cross-element overlaps go to one element only.
3. **Group into themes.** Within each element, group the final entries into 3–10 themes (for example, for G: "submission volume", "array constructs", "dependencies and job IDs", "polling and drivers", "granularity", "bundling inside one allocation"). Themes are the level the paper's main table reports, and entries are the detector-level rows. A theme is a grouping of distinct practices, not a merged anti-pattern. Every entry belongs to exactly one theme.
4. **Assign final IDs.** The format is `AP-<element><two digits>` (for example `AP-D03`). Number by theme, then within a theme from general to specific. Theme IDs are `TH-<element><digit>`.
5. **Place reassigned instances** into a final entry, as members or counterexamples, or mark them `unassigned` with a reason.
6. **Drop weak candidates only for scope.** A candidate whose members are all site policy with no user mistake, or that is not a job-script or submission practice at all (pure application code, administrator configuration), gets `drop` with a reason. Don't drop a candidate because its evidence is thin; thin evidence is reported, not hidden. Application-level practices that the job script or launch environment controls (for example I/O patterns, checkpoint interval) stay in, marked `scope: "borderline"` so the user can decide.
7. **Flag conflicts.** Where sources give opposite advice (stage-1 notes record many), keep the entry and set `conflict: true`. Paired entries that are each other's inverse (for example "partition specified" vs. "partition omitted") are merged into one entry whose conditions describe the site dependence.

## Output

Write `synthesis/stage2-structure.json`:

```json
{
  "themes": [{"id": "TH-A1", "element": "A", "name": "directive placement and syntax", "description": "one sentence"}],
  "final": [
    {"id": "AP-A01", "element": "A", "theme": "TH-A1", "merged_keys": ["A-..."], "working_name": "short name",
     "scope": "in|borderline", "conflict": false, "merge_note": "for merged groups: what the merged entry covers; else null"}
  ],
  "dropped": [{"key": "...", "reason": "..."}],
  "reassigned": [{"id": "I0123", "final_id": "AP-D02", "role": "member|counterexample"}],
  "reassigned_unassigned": [{"id": "I0456", "reason": "..."}]
}
```

Every stage-1 key must appear exactly once, either in `final[].merged_keys` or in `dropped`. Every reassign id must appear exactly once. Every `final[].theme` must exist in `themes`. Validate this with a short Python check. Reply with: `final N, themes N, merged groups N, dropped N, borderline N, conflict N, reassigned placed N`.
