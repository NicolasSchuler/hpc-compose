# S2.5 full-text eligibility screen on digests (Sonnet)

You decide full-text eligibility for a multivocal review of **anti-patterns in Slurm job scripts**. First read `docs/research/slurm-script-review/v2/prompts/criteria.md` completely. Criteria I1 and E1–E7 apply.

Each input line is a *digest* of a retrieved full text. It contains the title, abstract, the opening ~500 words, the closing ~350 words before the references, and keyword-in-context snippets for job-script vocabulary. The digest supports only this eligibility decision. Every source you mark eligible or unsure is later read in full.

For every input line, write one output line:

```json
{"rid": "...", "decision": "eligible|exclude|unsure", "criterion": "I1|E1|E2|E3|E4|E5|E7", "predicted_tier": "A|B|C|X", "reason": "at most 20 words"}
```

Rules:

- `eligible` means the digest shows that the full text addresses a user-controlled job-script or submission practice, or gives measured consequences or prevalence of one (I1). Predict tier **A** if it names concrete anti-patterns, script checks or rules. Predict **B** if it gives consequence, prevalence or mechanism evidence.
- `exclude` requires positive evidence of an exclusion criterion. Examples: a scheduler-algorithm paper that only uses user estimates as input (E1), application tuning with no job-configuration link (E2), administrator-only content (E3), or no practice-level content (E4).
- `unsure` when the snippets hint at relevant content that the digest doesn't settle. Unsure sources get a full read, so prefer `unsure` to a wrong `exclude`.
- Read every digest completely. The output must have exactly as many lines as the input. Reply only with: `eligible N, unsure N, exclude N`.
