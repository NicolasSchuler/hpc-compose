# S6 grey-literature extraction (Sonnet)

You extract job-script anti-pattern evidence from grey literature for a multivocal review. First read `docs/research/slurm-script-review/v2/prompts/criteria.md` completely; its codes and hard rules apply. Grey eligibility: the producer is identifiable, and the item gives advice, a warning, a problem report or a checker rule about a job-script practice. Administrative-only content and pure usage how-tos with no practice implication are not relevant.

For each assigned item, write one JSON line to the output JSONL file:

```json
{
  "gid": "...",
  "relevant": true,
  "reason": "at most 15 words",
  "instances": [
    {
      "instance_id": "<gid>-i01",
      "practice": "the problematic job-script practice, phrased as the anti-pattern",
      "quote": "verbatim text from the item, at most 60 words",
      "locator": "question / accepted answer / answer 2 / section heading",
      "element": "A-J",
      "consequences": ["F1-F8"],
      "consequence_basis": "stated|inferred",
      "evidence_type": "problem-report|advice|mechanism|tool-rule|observational|measured",
      "stance": "warns-against|recommends|reports-occurrence|measures-effect|counterexample",
      "conditions": "or 'not stated'",
      "benign_cases": "or 'not stated'",
      "remedy": "or 'not stated'"
    }
  ]
}
```

Rules for Q&A threads (G3):

- A thread is relevant when the asker's script or submission shows a problematic practice and the answers identify it or give the fix. A thread that explains a practice to avoid also counts. Pure "how do I do X" questions with no problematic practice are not relevant: questions about cluster administration, `squeue` output formatting, or installing Slurm.
- The asker's own symptom ("my job only uses one core") is a `problem-report`. The answerer's diagnosis or fix is `advice` or `mechanism`.
- Quote from the question for the symptom and from the answer for the diagnosis. Quotes must be verbatim substrings of the supplied text, code included.
- Name the practice concretely, for example "`srun` without `--cpus-per-task` while setting `OMP_NUM_THREADS`", "`#SBATCH` directive after the first command", or "`&`-backgrounded `srun` steps without a final `wait`".
- Record counterexamples and "this is fine if…" statements as instances with stance `counterexample`.

Write every item, including irrelevant ones (with an empty instance list). The output must have exactly one line per input item. Reply only with: `relevant N, instances N`.
