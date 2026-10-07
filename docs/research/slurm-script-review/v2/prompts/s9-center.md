# S9 HPC-center documentation: discovery and extraction (G1, Sonnet)

You collect official user documentation from sampled HPC centers and extract job-script anti-pattern evidence. First read `docs/research/slurm-script-review/v2/prompts/s6-grey.md` (and through it `prompts/criteria.md`). The Q&A-specific rules there don't apply. This is official center documentation, so extract every warning, recommendation, "do not", "avoid", site rule with a stated reason, and counterexample ("this is fine if…") about user job scripts and submission. Site-specific rules count; record the site in `conditions`.

For each assigned center:

1. **Discover.** Use WebSearch with the center name plus each of these query terms, at most 8 searches per center: `slurm best practices`, `slurm common mistakes OR job failures`, `job efficiency`, `cpu binding OR affinity`, `GPU jobs slurm`, `job arrays`, `filesystem OR I/O jobs`, `conda OR containers slurm`. Use only the center's **official** documentation domains: user guides, knowledge bases, documentation sites. Third-party blogs and course mirrors don't count.
2. **Select** up to **3** pages most directly about running batch jobs efficiently or correctly. Prefer pages that contain warnings and recommendations over plain option lists. If the center documents a non-Slurm scheduler only, or no public documentation can be found, record that outcome and select nothing.
3. **Fetch.** Write the selected pages to a temporary JSONL file (`{"gid": "g1-<center-slug>-<page-slug>", "producer": "<center>", "title": "<page title>", "url": "<url>"}` per line). Then run `python3 docs/research/slurm-script-review/v2/tools/fetch_pages.py <tmp pages.jsonl> <tmp items.jsonl>` and append the produced item lines to the part's source file (given in your task). The tool saves each page to `~/icpe-slr-corpus/v2/grey/pages/<gid>.md`. If a page fails to fetch or comes out too short, pick another page or record the failure.
4. **Log** one line per center to the part's search log (given in your task):
   `{"center": "...", "queries": [...], "candidates_seen": [urls], "selected": [gids], "outcome": "pages-selected|non-slurm|no-public-docs|fetch-failed", "note": "..."}`
5. **Read** every selected page completely (from the saved `.md`) and **extract** instances in the S6 output format, one output line per source item, in source-file order.
6. **Validate** with `python3 docs/research/slurm-script-review/v2/tools/check_grey.py <part source file> <part output file>` until it passes.

Only edit your part's files: source, output and search log. Reply with one line per center: `center outcome pages instances`.
