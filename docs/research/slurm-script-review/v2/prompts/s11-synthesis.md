# S11 synthesis stage 1: card sorting into anti-patterns, per element (Opus)

You are the lead analyst synthesizing a multivocal review of **anti-patterns in Slurm job scripts**. First read `docs/research/slurm-script-review/v2/prompts/criteria.md` and protocol Section 5 (`docs/research/slurm-script-review/v2/protocol.md`, "Catalog structure").

## Input

A compact JSONL file holds every usable evidence instance currently coded to one **script element**. Fields per line:

- `id`, `src` (stream: W = white literature; G1 center docs, G2 Slurm docs, G3 Stack Exchange, G4 checker tools, G5 training material), `fam` (source family)
- `prov` (L literature, G grey, D derived by us from Slurm semantics), `ver` (Opus-verified?)
- `practice`, `stance`, `cons` (consequence codes) with `basis` (stated or inferred), `ev` (evidence type)
- `cond` (conditions), `benign`, `remedy`; all truncated

## Task

Group the instances into **anti-patterns, each paired with the best practice that replaces it**, by thematic synthesis (Cruzes–Dybå). The goal is a catalog of anti-patterns and best practices. Effect sizes and numeric details don't matter here; do not report magnitudes. An anti-pattern is a recurring construct or omission in a job script or its submission that, under stated conditions, causes or risks negative consequences, and for which a better alternative exists.

- **Granularity.** One anti-pattern is one recognizable practice, roughly the size of one checker rule or one piece of advice. Examples: "`#SBATCH` directive after the first executable command", "`OMP_NUM_THREADS` unset or larger than `--cpus-per-task`", "backgrounded `srun` steps without a final `wait`", "job array whose index is unused", "requesting all node memory (`--mem=0`) by default". Do not create umbrella categories such as "resource problems".
- **When to split, when to merge.** Split when the practice, the mechanism or the detection evidence differs, even if the consequence is the same. Merge pure rewordings and site-specific variants of the same practice; site specifics go into `conditions`.
- **Instances that recommend the inverse.** "Use `--cpus-per-task` with threads" supports the anti-pattern "threads without `--cpus-per-task`".
- **Counterexamples** (stance `counterexample`) attach to the anti-pattern they qualify, in `counterexample_instances`, and inform `benign_cases`.
- **Instances that are not job-script anti-patterns.** Site policy with no user mistake, application code, administrator configuration, or pure explanation go to `unassigned` with a reason. If an instance clearly belongs to another element, put it in `reassign` with the target element and a proposed anti-pattern name.
- **Derived instances.** An instance with `prov` D that no L or G instance supports may still form an anti-pattern. Its provenance is then D, which the script computes later.
- **Faithfulness.** Write descriptions only from what the member instances say. Do not invent thresholds, mechanisms or consequences. Where instances disagree (for example, binding helps on one system and hurts on another), say so in `conditions`/`benign_cases`.

## Output

Write a single JSON object to the given output path:

```json
{
  "element": "A",
  "antipatterns": [
    {
      "key": "A-short-kebab-name",
      "name": "short noun phrase naming the problematic practice",
      "symptom": "what is observable in the script or submission (operational, detector-oriented)",
      "description": "2-4 sentences: the practice and why it is a problem",
      "conditions": "when it is harmful; site or version specifics",
      "benign_cases": "when it is acceptable (from counterexamples and benign fields)",
      "mechanism": "why it causes the consequence, as stated by the members",
      "best_practice": "the recommended alternative practice, phrased as an instruction (e.g. 'set OMP_NUM_THREADS from SLURM_CPUS_PER_TASK')",
      "consequences": ["F1"],
      "detectability_tier": "T1|T2|T3|T4|T5",
      "detectability_rationale": "one sentence: what information a detector needs",
      "member_instances": ["ids"],
      "counterexample_instances": ["ids"],
      "notes": "conflicts, weak evidence, things the human reviewer should check"
    }
  ],
  "unassigned": [{"id": "...", "reason": "..."}],
  "reassign": [{"id": "...", "to_element": "D", "proposed_antipattern": "..."}]
}
```

Detectability tiers:

- **T1:** the script text alone.
- **T2:** resolved values and control/data flow within the script.
- **T3:** needs a site or cluster description (partitions, node shapes, defaults, filesystems).
- **T4:** needs runtime or accounting data.
- **T5:** needs user intent (not automatable).

Every input id must appear exactly once across `member_instances`, `counterexample_instances`, `unassigned` and `reassign`. Validate this before finishing, for example with a short python check. Reply with: `antipatterns N, members N, counterexamples N, unassigned N, reassigned N`.
