# S7 official Slurm documentation: warnings and semantics-derived anti-patterns (Sonnet)

Follow `prompts/s6-grey.md` (and therefore `prompts/criteria.md`) with these additions for official SchedMD documentation (stream G2 and stream D).

Each input item is one complete manual page. Read it **completely**, in sequential chunks. For each page, extract instances of two kinds and add a `provenance` field to every instance:

- **`"G"`: documented warning or recommendation.** The manual itself says a usage is wrong, ignored, discouraged, dangerous or inefficient, or recommends a specific alternative. Examples: options that conflict or are mutually exclusive, values that "will be ignored", "should not" statements, notes and warnings.
- **`"D"`: semantics-derived pitfall.** The manual documents a behavior that makes a plausible user-written script fail or behave unexpectedly, though the manual does not call it a mistake. Examples: a default that silently changes meaning, precedence between command line, environment and directives, implied options, unit conventions, scanning rules for `#SBATCH`, inheritance between `sbatch`/`salloc` and `srun`, and differences in what a quantity means at job versus step level. Phrase the practice as the user mistake it enables. Put your reasoning in a `derivation` field (at most 50 words): what a user plausibly writes, and what Slurm actually does according to the quoted passage. The quote must be the manual passage establishing the behavior.

Additional rules:

- Record only user-controllable practices: things written in a job script or on the `sbatch`/`srun`/`salloc` command line, or set in the submission environment. Skip administrator configuration unless it changes what a user's script means; that case belongs in `conditions`.
- Use `evidence_type` `"mechanism"` for D instances and for G instances that explain behavior; use `"advice"` for G recommendations.
- Prefer one instance per distinct pitfall. Don't create an instance for every option.
- Mark version-specific behavior in `conditions` (for example "since 23.11").
- Validate with `tools/check_grey.py SOURCE OUTPUT`. Every quote must be verbatim.

Reply only with: `G N, D N`.
