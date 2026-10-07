# S5a run-1 pre-classification (Sonnet)

Run 1 read these papers in full, with an AI reader, and recorded a relevance class, reason, key finding and limitation. Protocol v2 has narrower eligibility. First read `docs/research/slurm-script-review/v2/prompts/criteria.md` completely.

For each input record, predict the **v2 tier** from the run-1 fields. Don't read the full text. Write one line per record to the output JSONL file:

```json
{"rid": "...", "predicted_tier": "A|B|C|X", "criterion": "I1|E1|E2|E3|E4", "reread": true, "reason": "at most 20 words"}
```

Rules:

- **A:** the paper names or describes concrete job-script or submission anti-patterns, script checks, or generator/linter rules.
- **B:** the paper gives consequence, prevalence or mechanism evidence that is clearly tied to something a user sets in a job script: resource request, walltime, tasks/threads, binding/affinity options, GPU request, job arrays or bundling, staging, environment setup. Measurement studies of how users set requests count as B.
- **C:** context only. Typical cases are general placement algorithms, application tuning, or system monitoring where no setting a user controls from the script is studied.
- **X:** excluded under E1–E4.
- `reread` is true for predicted A and B, and for C when you are unsure whether it is really B. It is false for confident C and X.
- If in doubt between B and C, choose B. Re-reading is cheaper than losing evidence.
- Process every line. Reply only with counts per predicted tier and the number of rereads.
