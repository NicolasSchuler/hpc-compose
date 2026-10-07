# S10 checker tools: rule extraction (G4, Sonnet)

You extract the **rules** implemented or documented by existing Slurm job checkers, linters, monitors and submit filters. Each rule is an operationalized anti-pattern. First read `docs/research/slurm-script-review/v2/prompts/s6-grey.md` (and through it `prompts/criteria.md`). Use the S6 output format, with these specifics:

- Each source item is one tool. Its text is a concatenation of repository files, each starting with `=== FILE: <path> ===`. Read the tool's Markdown page completely.
- Create one instance **per distinct rule or check** the tool implements or documents. Examples: "flags jobs whose CPU utilization is below N%", "rejects scripts with `#SBATCH` after the first command", "warns when `--mem` exceeds the node memory", "Cpuhogs: …".
- `practice` is the user practice the rule targets, phrased as the anti-pattern.
- `evidence_type` is `tool-rule`. Use `stance` `warns-against` for rules that flag, and `counterexample` for documented exemptions or false-positive notes.
- `quote` is verbatim from the file: the rule's message, description, docstring, README text or code line. Put the file path and the rule's identifier, if any, in `locator`.
- `conditions` holds the threshold or parameters, whether the rule is static (script text, T1/T2), needs site configuration (T3), or needs runtime or accounting data (T4), and whether it is enabled by default.
- `remedy` is the tool's suggested fix, if the tool gives one.
- Test files can show what a rule considers positive or negative. Use them to understand a rule, but quote from rule definitions or docs where possible.
- A tool may have no job-script-relevant rules. For example, a pure efficiency reporter may only report metrics. Then set `relevant: false` and explain why. Report-only metrics that the docs explicitly interpret as user problems ("low efficiency means you requested too many cores") still count.

Validate with `tools/check_grey.py <part source file> <part output file>`. Reply only with: `relevant N, rules N`.
