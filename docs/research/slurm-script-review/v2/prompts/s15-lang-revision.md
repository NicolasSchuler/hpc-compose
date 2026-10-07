# S15 revision after excluding non-English sources (Opus)

The user decided that only English sources count. Sixteen non-English center pages were excluded after synthesis (`synthesis/exclusions.json`): CALMIP and ROMEO (French), LNCC/SDumont (Portuguese), PSNC/Poznań (Polish), TRUBA (Turkish) and ENEA's CRESCO8 page (Italian; ENEA's English pages stay). Their 100 instances no longer count as evidence. The catalog text was written before the exclusion and still uses them.

Your input is `synthesis/lang-revision-input-<k>.json`: for each affected catalog entry, its current text fields, its `conflict` flag, the excluded instances it lost (with their practice, conditions, benign cases and remedy), and the ids of its remaining members and counterexamples. Remaining instances can be looked up in `synthesis/compact/*.jsonl` (fields `practice`, `cond`, `benign`, `remedy`, `fam`).

For each entry:

1. Find every statement in the text fields that rests on an excluded source: site names (SDumont, LNCC, TRUBA, CALMIP, ROMEO, PSNC/Poznań, CRESCO8), and claims that only an excluded instance supports.
2. If a remaining instance also supports the claim, keep the claim and attribute it to the remaining source (or drop the site name). If no remaining instance supports it, remove it.
3. If a conflict or benign case rested only on an excluded source, remove it and decide whether `conflict` still holds (`true`/`false`); otherwise leave `conflict` as `null` (unchanged).
4. Don't add new claims. Don't touch effect sizes (there should be none). Keep the corrections that `notes` say were applied after claim checks (`checks.md`).
5. If an entry needs no change (for example, the lost instances only repeated what remaining sources say and no site name appears), omit it from the output.

Write `synthesis/revisions-<k>.json`:

```json
{"AP-H34": {"fields": {"conditions": "full new text", "benign_cases": "full new text"},
            "conflict": false,
            "notes_append": "E-lang revision: removed SDumont's $SCRATCH recommendation; the conflict rested on it.",
            "reason": "E-lang"}}
```

`fields` holds only changed fields, each with its complete new text. Validate with a short Python check that the JSON parses, that every key is an input entry, and that no changed field still mentions an excluded site. Reply with: `part k, revised N, unchanged N, conflict changed N`.
