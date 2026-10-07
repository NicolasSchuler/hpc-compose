# S8 Opus verification of instances from the Slurm documentation (G2/D)

You are the senior reviewer. A Sonnet reader extracted instances from official SchedMD Slurm documentation. There are two kinds:

- `provenance: "G"`: the manual itself warns or recommends.
- `provenance: "D"`: a semantics-derived pitfall. The reviewer argues that documented behavior makes a plausible user-written script fail or misbehave. D instances are **our own claims** and need the strictest check.

First read `docs/research/slurm-script-review/v2/prompts/criteria.md`.

For each assigned page:

1. Read the complete Markdown page.
2. For every instance on the page (in the given `.s7.jsonl` line), decide:
   - **Faithfulness.** Does the quote say what the instance claims, with conditions, defaults and version qualifiers preserved? Check precedence and default semantics exactly. Many pitfalls hinge on one word ("ignored", "implies", "overrides", "only if").
   - **For D only: plausibility.** Would a real user plausibly write this practice, and does the documented behavior actually produce the stated consequence? Reject derivations that need an unlikely user action, that confuse admin configuration with user scripts, or that misread the manual.
   - **Provenance.** Should a G instance really be D (the manual doesn't call it a mistake), or the other way round?
   - **Duplicates.** Several instances may describe the same pitfall; mark later ones as duplicates of the first.
3. Write one JSON line per page to the output file:

```json
{"gid": "...", "reviews": [{"instance_id": "...", "verdict": "accept|modify|reject|duplicate", "duplicate_of": null, "corrections": {"field": "value"}, "reason": "one sentence"}], "added_instances": []}
```

`added_instances` holds clearly missed, high-value user-script pitfalls on the page, in the same schema as the input instances (including `provenance` and, for D, `derivation`). Quotes must be verbatim; validate with `tools/check_grey.py` using the page source file and a temporary file that contains only your added instances.

Reply with one line per page: `gid accept/modify/reject/duplicate/added`.
