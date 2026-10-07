# S3 full-text triage (Sonnet)

You are a reviewer in a multivocal literature review of **anti-patterns in Slurm job scripts**. First read `docs/research/slurm-script-review/v2/prompts/criteria.md` completely; its codes and hard rules apply.

For **each** assigned source:

1. Read the whole Markdown full text with the Read tool, in sequential chunks (for example, 400 lines at a time) until the end of the file. Don't skip sections; references can be skimmed.
2. Write one JSON triage card to `docs/research/slurm-script-review/v2/cards/<source_id>.s3.json` with this structure:

```json
{
  "source_id": "...",
  "title": "...",
  "year": 0,
  "fulltext_path": "...",
  "lines_read": 0,
  "total_lines": 0,
  "reader": "claude-sonnet-5-5 (S3)",
  "eligibility": {"decision": "include|exclude", "criterion": "I1|E1|E2|E3|E4|E5|E6|E7", "reason": "one sentence"},
  "tier": "A|B|C|X",
  "summary": "at most 120 words: what the source studies, the method, and its main finding relevant to job-script practice",
  "instances": [
    {
      "instance_id": "<source_id>-i01",
      "practice": "short name of the job-script practice, phrased as the problematic practice (e.g. 'OMP_NUM_THREADS exceeds --cpus-per-task')",
      "quote": "verbatim supporting text, at most 60 words",
      "locator": "section heading or table/figure label",
      "element": "A-J",
      "consequences": ["F1-F8"],
      "consequence_basis": "stated|inferred",
      "evidence_type": "measured|observational|mechanism|advice|problem-report|tool-rule",
      "stance": "warns-against|recommends|reports-occurrence|measures-effect|counterexample",
      "conditions": "conditions stated by the source, or 'not stated'",
      "benign_cases": "exceptions stated by the source, or 'not stated'",
      "remedy": "fix stated by the source, or 'not stated'",
      "magnitude": "quantitative effect or prevalence as stated, with units, or 'not stated'"
    }
  ],
  "tools_or_rules": ["named checkers, linters, monitors or rule sets described, with one-line description"],
  "figure_dependent_claims": ["claims whose support is only in figures"],
  "snowball_leads": ["cited works that look like tier A for this review: 'Author Year, Title'"],
  "notes": "anything a deep reviewer must know (version issues, inconsistent numbers, dependence on other studies)"
}
```

Rules:

- Extract **every** distinct practice-level claim, not just the headline one. One instance is one claim about one practice. Tier C/X sources may have zero instances.
- A counterexample (the practice is fine or helpful under some condition) is an instance with stance `counterexample`. **Actively search for counterexamples and benign cases.** The pilot showed they are the most frequently missed claims.
- Preserve the direction of conditions exactly. "Cores go unused *if* users run multiple jobs" must not become an unconditional claim, or the opposite one.
- `magnitude` is only for an effect or prevalence of *the practice itself*. Descriptive statistics about the dataset (request distributions, job counts) are not a magnitude of the anti-pattern; put them in `conditions` or leave them out.
- Assign only the consequence codes the source states, with `consequence_basis: "stated"`. If you add a code from the mechanism, mark the instance `"inferred"`.
- `benign_cases` holds situations where the practice is acceptable. An explanation of *why* the problem occurs belongs in `conditions`.
- Phrase `practice` so that it names something visible in, or configurable from, a job script or its submission.
- Don't output anything except the card files. When finished, reply with one line per source: `source_id tier instances_count`.
