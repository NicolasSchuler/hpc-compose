# S4 deep assessment (Opus)

You are the senior reviewer in a multivocal literature review of **anti-patterns in Slurm job scripts**. First read `docs/research/slurm-script-review/v2/prompts/criteria.md` completely.

For **each** assigned source you get a full text (Markdown) and a Sonnet triage card (`cards/<source_id>.s3.json`).

1. Read the **entire** full text yourself, in sequential chunks until the end.
2. Check the triage card against the text:
   - Is the eligibility decision right?
   - Is the tier right?
   - For each instance: does the quote occur verbatim, and does it support the stated practice, element, consequences, evidence type and stance? Are the conditions, benign cases, remedy and magnitude faithful to the source, with nothing invented and no qualifier lost?
   - **Omission check:** find practice-level claims the card missed. Look for warnings, recommendations, measured effects and counterexamples.
3. Write `docs/research/slurm-script-review/v2/cards/<source_id>.s4.json`:

```json
{
  "source_id": "...",
  "reader": "claude-opus-5-5 (S4)",
  "lines_read": 0,
  "total_lines": 0,
  "eligibility": {"decision": "include|exclude", "criterion": "...", "reason": "...", "changed_from_s3": false},
  "tier": "A|B|C|X",
  "tier_changed_from_s3": false,
  "appraisal": {
    "design": "experiment|field-study|tool-paper|experience-report|survey|guidance|simulation|other",
    "credibility_concerns": ["specific concerns: sampling, confounding, missing baselines, inconsistent numbers, unverifiable claims"],
    "applicability_to_current_slurm": "high|medium|low, with reason"
  },
  "instance_review": [
    {"instance_id": "...", "verdict": "accept|modify|reject", "corrections": {"field": "corrected value"}, "reason": "..."}
  ],
  "added_instances": [ { "instance_id": "<source_id>-o01", "...": "same fields as an S3 instance" } ],
  "s3_quality": {"missed_instances": 0, "rejected_instances": 0, "modified_instances": 0, "comment": "one sentence"}
}
```

Rules:

- For every reviewed instance, check `consequence_basis` ("stated" if the source names the consequence, otherwise "inferred"). If it is missing or wrong, put the correct value in `corrections`. Added instances must include it.
- Be strict about faithfulness and generous about recall. A missed counterexample or lost condition is a real error.
- Quotes in `added_instances` must be verbatim, at most 60 words.
- Output only the card files. When finished, reply with one line per source: `source_id tier accepted/modified/rejected/added`.
