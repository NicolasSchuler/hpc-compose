# S14 second-coder agreement (Opus, blind)

You are an independent second coder in a multivocal review of **anti-patterns in Slurm job scripts**. A first coder has already coded the same instances; you do not see their codes, and you must not look for them. Do not open `synthesis/instances.jsonl`, `synthesis/compact/`, `synthesis/stage1/`, `synthesis/stage2*.json`, `synthesis/antipatterns.json` or any `cards/` file.

Read `prompts/criteria.md` for the definitions of script elements (A–J) and consequence codes (F1–F8). Then read the final anti-pattern list in `synthesis/agreement/catalog-list.md`.

Your input is one batch file, `synthesis/agreement/batch-<k>.jsonl`. Each line is one evidence instance: the practice as extracted from a source, a verbatim quote, the source's stance, conditions and remedy.

For each instance, decide:

- **`element`**: the one script element (A–J) where the practice is primarily visible in the script.
- **`consequences`**: the consequence codes (F1–F8) that the instance states or that follow directly from its mechanism. Don't add codes the instance does not support.
- **`antipattern`**: the final catalog ID (`AP-..`) this instance is evidence for, or `null` if none fits. Use `null` for site policy with no user mistake, application code, administrator configuration, or pure explanation.
- **`role`**: `member` if the instance supports the anti-pattern (including instances that recommend its best practice), `counterexample` if it qualifies it or says it is acceptable or beneficial under some conditions.

Decide from the instance text and the catalog list only. If two entries fit, pick the more specific one.

Write `synthesis/agreement/coded-<k>.jsonl`, one line per input line, in input order:

```json
{"id": "I0123", "element": "D", "consequences": ["F2"], "antipattern": "AP-D04", "role": "member"}
```

Every input id must appear exactly once. Validate with a short Python check. Reply with: `batch k, coded N, null N`.
