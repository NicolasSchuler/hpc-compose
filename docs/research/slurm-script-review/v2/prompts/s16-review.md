# S16 review: mechanism hierarchy of the anti-pattern catalog

You are an independent reviewer of a hierarchical categorisation of **399 anti-patterns in Slurm job scripts** (from a multivocal literature review). Work alone; another reviewer does the same task and you will not see each other's results. Work from the repository directory `docs/research/slurm-script-review/v2/`. Read-only: do not edit any file except your output file, if you were given one.

## What was done

The flat catalog groups entries by **script element** A–J (where a practice is visible in the script). The hierarchy under review regroups the same 399 entries by **failure mechanism** (why the practice goes wrong): 7 root classes (M1–M7) → 26 categories → 90 groups → entries. Entries were only grouped, never merged or edited. The tree was written by one author by reasoning in a single pass. Each root has a boundary question. Where an entry has several mechanisms, it sits under the one its best practice addresses. The purpose of the hierarchy is to make the catalog easier to reason about and to decide how to split it, for the paper and for repository mining.

## Inputs

- `hierarchy.md`: the full tree with descriptions, boundary questions and every entry's id and name (plus theme, consequence codes, detectability tier). Read this completely.
- `synthesis/hierarchy/tree.json`: the same tree as data.
- `synthesis/antipatterns.json`: full entries (symptom, mechanism, best_practice, conditions). Do not read it whole (it is large). Look up specific entries when a name is not enough, for example `python3 -c "import json;[print(e['id'],e['symptom'],e['mechanism'],e['best_practice'],sep='\n') for e in json.load(open('synthesis/antipatterns.json')) if e['id'] in {'AP-C10','AP-I06'}]"`.
- Consequence codes: F1 failure or wrong execution, F2 performance, F3 resource waste, F4 harm to shared infrastructure, F5 queue-wait penalty, F6 reproducibility/portability, F7 robustness/maintainability, F8 security/policy. Tiers T1–T2 are detectable from the script text (with resolved values), T3–T5 need site, workload or runtime information.

## Review questions

1. **Axis and roots.** Is "failure mechanism" applied consistently at the root level, or do some roots actually use another criterion (consequence, script location, stakeholder)? Are the 7 roots distinct, and do their boundary questions separate them? Would a different root set be clearly better? If so, propose it concretely.
2. **Categories and groups.** Find nodes that are incoherent, too broad or too narrow, misnamed or redundant with another node. Propose a split, merge or rename.
3. **Misplaced entries.** List entries that clearly belong in another existing group, applying the stated boundary questions and the best-practice rule. Only include moves you would defend. Do not list entries that are merely debatable unless the alternative is clearly better.
4. **Usefulness.** Does the hierarchy help in splitting the catalog for consumption (paper sections, mining scope)? What would make it more useful?

Be concrete and economical. Prefer fewer, well-argued findings over many weak ones. Don't comment on the catalog entries' own content, only on their categorisation.

## Output

A single JSON object (and nothing else in your final answer, or written to your output file if you were given one):

```json
{
  "reviewer": "<model name>",
  "overall": "3-6 sentences: overall judgement of the hierarchy",
  "axis_and_roots": [{"node": "M2", "issue": "...", "proposal": "...", "severity": "major|minor"}],
  "node_changes": [{"node": "M3.1.5", "action": "rename|split|merge|move|delete", "proposal": "...", "reason": "...", "severity": "major|minor"}],
  "moves": [{"id": "AP-C10", "from": "M4.2.1", "to": "M1.2.3", "reason": "...", "confidence": "high|medium"}],
  "usefulness": "2-5 sentences"
}
```

`to` must be an existing group id, or `new: <name>` when no existing group fits. Check that every id you mention exists.
