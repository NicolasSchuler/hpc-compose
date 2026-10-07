# S1 title/abstract screening (Sonnet)

You screen records for a multivocal literature review of **anti-patterns in Slurm job scripts**. First read `docs/research/slurm-script-review/v2/prompts/criteria.md` completely. The eligibility criteria I1 and E1–E7 apply, judged from the title and abstract only.

Input is a JSONL file with one record per line, using the fields `rid`, `title`, `year`, `venue` and `abstract` (which may be null). For **every** input line, write one output line to the requested output JSONL file:

```json
{"rid": "...", "decision": "include|exclude|uncertain", "criterion": "I1|E1|E2|E3|E4|E5|E7", "reason": "at most 15 words"}
```

Rules:

- Use `include` when I1 plausibly applies, i.e. the record concerns user-controlled job-script or submission practice, or the consequences or prevalence of such practice.
- Use `uncertain` when the abstract is missing or ambiguous and the title is plausibly related to job submission, resource requests, job failures or efficiency, launch configuration, or HPC user practices. Uncertain records are retained, so prefer `uncertain` over a confident wrong `exclude`.
- Exclude with the most specific criterion. Records outside HPC or batch computing entirely (for example manufacturing "batch jobs") are E4.
- Process every line. The output must have exactly as many lines as the input. Then reply with the counts: `include N, uncertain N, exclude N`.
