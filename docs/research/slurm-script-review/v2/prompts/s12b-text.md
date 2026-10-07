# S12b synthesis stage 2: merged text per element (Opus)

S12a decided the final catalog structure in `synthesis/stage2-structure.json`. Your task is to write the text of every **merged** entry (more than one key in `merged_keys`) for one element. Read `prompts/s11-synthesis.md` for the meaning of the text fields.

For each assigned final entry, read the full stage-1 entries of its `merged_keys` from `synthesis/stage1/*.json` (the `source_file` is given in `synthesis/stage2-input.json`; a key prefix such as `B2:` names the file). Then write the merged text fields:

`name`, `symptom`, `description`, `conditions`, `benign_cases`, `mechanism`, `best_practice`, `consequences`, `detectability_tier`, `detectability_rationale`, `notes`.

Rules:

- **Faithfulness.** Combine only what the stage-1 texts say. Do not introduce new claims, thresholds or mechanisms. Effect sizes and magnitudes are left out.
- **Conditions.** Site-specific variants become conditions, naming the site.
- **Conflicts.** Where the merged candidates disagree, state both positions in `conditions` or `benign_cases`, and record the conflict in `notes`.
- **`consequences`** is the union of the merged candidates' codes.
- **`detectability_tier`** is the lowest tier at which the main symptom is detectable. If variants differ, say so in `detectability_rationale`.
- **`best_practice`** is one instruction. If stage 1 marked a best practice as derived only as the inverse of the anti-pattern, keep that note.
- **`notes`** keeps the reviewer flags of the merged candidates, shortened.

Write `synthesis/stage2-text/<element>.json` as `{"<final id>": {<text fields>}}`. Every merged final entry of the element must be present. Validate with a short Python check. Reply with: `element X, merged entries N`.
