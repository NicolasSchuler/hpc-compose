# Bounded public Slurm repository collection

This collector builds an inspectable corpus of public repository files for a later Slurm script study. It records how files were found, pins their contents, retains limited companion context and exposes provisional classifications for review. It does not execute collected code, diagnose script defects or measure their performance consequences. It is independent of the hpc-compose examples and the [offline diagnostic pilot](static-analysis-pilot.md).

This protocol defines the implemented collection procedure. Earlier repository-search sketches and counts in the [publication plan](../../plans/icpe-2027-job-script-antipatterns.md) are historical context, not this run's sample or denominator. The [evidence review](report.md), [conditional catalog](catalog.md) and [analyzability assessment](analyzability.md) retain their own evidence and validation boundaries. A live run must be assessed from its saved outputs; no repository count, prevalence estimate or detector-accuracy result is established by this document.

## Run a bounded collection

Run from the repository root with Python 3 on Linux or macOS. The collector uses the Python standard library and the GitHub REST API with API version `2026-03-10`. Authentication uses `gh auth token --hostname github.com`; the token is neither printed nor saved in study artifacts. GitHub's code-search documentation requires authentication, and network or API limits can also block collection. Use `just repository-mining --help` for command options.

This small check allows at most five repositories and 25 file occurrences, divided into at most 20 candidates and five additional context-only files:

```sh
just repository-mining collect \
  --output target/repository-mining/pilot \
  --max-repositories 5 \
  --max-candidates 20 \
  --max-context-files 5 \
  --max-total-files 25 \
  --search-pages 1 --per-page 10 \
  --max-api-requests 100 --max-download-bytes 8388608
```

To restrict discovery to repositories chosen in advance, repeat `--repo OWNER/NAME`. A full 40-character lowercase hexadecimal commit can be supplied as `--repo OWNER/NAME@COMMIT`; otherwise the repository's current default-branch commit is resolved and saved. Supplying repositories suppresses default search. Supplying `--query` as well enables only those explicit queries alongside the named repositories. Quote multiword queries:

```sh
just repository-mining collect \
  --output target/repository-mining/scoped \
  --repo OWNER/NAME \
  --query 'sbatch in:file repo:OWNER/NAME' \
  --max-repositories 5 \
  --max-candidates 20 \
  --max-context-files 5 \
  --max-total-files 25
```

Replace `OWNER/NAME` before running that example. Explicit repositories are purposive inputs and remain identifiable as such in the discovery record.

Resume an interrupted or retryable run using its saved settings, or regenerate the derived reports without network access:

```sh
just repository-mining resume --output target/repository-mining/pilot
just repository-mining report --output target/repository-mining/pilot
```

`resume` does not accept changes to study settings, queries, repository selection or caps. Use a new output directory for a differently configured study. Saved blobs and completed discovery are reused, and original metadata and pinned references are preserved. Resuming unfinished content retrieval rechecks public visibility before downloading more content; resuming an already completed run requires no network access. Permanent failures remain recorded rather than becoming silent exclusions. A run that exhausted its saved budget cannot acquire a larger budget through `resume`. Missing or modified cached downloads fail verification; resume and report do not silently replace them with new downloads.

An advisory lock rejects concurrent writers to the same output directory. Output roots that are symbolic links are rejected.

Progress and diagnostics go to stderr. Each command writes one machine-readable JSON result to stdout; the `just` recipe suppresses command echoing. The collector exits with `0` for completed collection, `2` for partial results, `1` for a failed or invalid invocation, and `130` for interruption. Partial includes reached caps, incomplete discovery, failed work or pending work; inspect the saved reasons instead of treating exit status `2` as an empty result.

## Discovery and deterministic selection

The default queries are:

```text
SBATCH in:file
sbatch in:file
sbatch in:file extension:slurm
sbatch in:file extension:sbatch
sbatch in:file extension:sh
sbatch in:file extension:bash
```

These use the **legacy REST code-search syntax**. Search is case-insensitive and ignores punctuation such as `#`, so the first two queries overlap and neither isolates literal `#SBATCH` directives. Directives, submission commands and textual mentions can share the same index signal. The collector separately examines downloaded content for provisional classification; a search hit establishes neither a directive nor a submission wrapper. Extension queries still require the `sbatch` term; an extension alone does not establish Slurm use. Search indexing also limits eligible branches, file sizes, repository activity and forks. Those restrictions are discovery biases, not evidence that excluded repositories contain no Slurm scripts. [GitHub legacy code-search documentation](https://docs.github.com/en/search-github/searching-on-github/searching-code)

The collector records each requested query and page, returned results, retrieval time, reported total and incomplete status. It uses GitHub's default best-match order. GitHub permits at most 100 results per page and 1,000 per search; this collector's default is only two pages per query. Reported search totals are neither downloaded-file counts nor a complete sampling frame. [GitHub REST search documentation](https://docs.github.com/en/rest/search/search#search-code)

After recording the bounded discovery results, the collector:

1. Places explicit repositories first and orders remaining repository names lexically, subject to the repository cap.
2. Checks that repository metadata identifies a public repository before retrieving its content, resolves a commit and records its tree identity.
3. Ranks regular-file paths by search hit, Slurm filename, shell or extensionless path, other source/documentation path, then remaining regular files. Paths within a rank have a deterministic order.
4. Selects candidates round-robin across repositories while enforcing the per-repository and run-wide caps.
5. Retrieves selected files by the saved Git object identity and retains a search-hit blob mismatch if the search index and pinned tree differ.

No defect detector, warning count or presumed bad practice influences selection. There is no random seed because selection is deterministic for the recorded discovery and trees. A fresh run can differ as GitHub's index, ranking and default branches change; preserving the original run is the reproducibility mechanism.

This remains a **ranked convenience sample**. Explicit repository choice, search visibility, result order, path priority, caps and access failures all affect inclusion. Round-robin selection limits dominance by large repositories but does not make the sample representative. A cap or truncated response is retained as a limitation, not interpreted as completed enumeration. GitHub separately truncates oversized recursive tree responses; the collector's default tree-entry cap is lower. [GitHub Git-tree documentation](https://docs.github.com/en/rest/git/trees#get-a-tree)

## Companion context and content boundaries

Context collection is limited to one hop from a candidate: relevant literal references and nearby README or workflow documentation in the same pinned repository. It is constrained by the per-candidate, context and total-file budgets. A file can serve both candidate and context roles, which are retained in the inventory.

Relative references are evidence to inspect, not a resolved execution graph. Submission working directories, shell variables, wrappers, generated files and site settings can make a literal path ambiguous or unavailable. Unresolved and omitted context remain limitations. The collector does not recursively chase dependencies, execute shells, run installers or workloads, follow symlinks or submodules, or fetch external URLs mentioned inside collected files. It does not reconstruct the user's effective submission environment.

## Bounds and API behavior

All limits are recorded at collection start. Flags use the spellings below; byte counts are bytes and time values are seconds.

| Flag | Default | Bound |
| --- | ---: | --- |
| `--max-repositories` | 100 | Repositories selected for collection |
| `--max-candidates` | 2,000 | Selected candidate occurrences, including failed or oversized files |
| `--max-context-files` | 500 | Newly selected context-only occurrences |
| `--max-total-files` | 2,500 | Total selected repository/path occurrences |
| `--max-candidates-per-repository` | 100 | Selected candidate occurrences from one repository |
| `--max-context-per-candidate` | 3 | Companion files for one candidate |
| `--max-file-bytes` | 262,144 | Individual raw file size, 256 KiB |
| `--max-download-bytes` | 67,108,864 | All received HTTP response bodies, 64 MiB |
| `--max-response-bytes` | 8,388,608 | One HTTP response body, 8 MiB |
| `--max-api-requests` | 4,000 | Request attempts, including retries |
| `--max-tree-entries` | 10,000 | Tree entries considered per repository |
| `--search-pages` | 2 | Pages requested per query |
| `--per-page` | 100 | Search results requested per page |
| `--retries` | 2 | Lifetime retry allowance per request key, after its first attempt |
| `--max-retry-wait` | 30 | Maximum permitted retry wait |
| `--timeout` | 30 | HTTP request timeout |

File limits count occurrences, not unique blobs or successful downloads. Selecting a candidate consumes its slot even when it later proves oversized or fails retrieval. Reusing an existing candidate as companion context adds the context role without consuming another context-only or total-file slot; the per-candidate context limit still applies.

The download budget includes metadata, tree and search responses, unsuccessful response bodies and retries, not just saved source bytes. The request budget counts attempts. Before an in-flight request completes, the checkpoint conservatively reserves the maximum body it could receive. After an abrupt interruption, the reservation remains charged when actual consumption cannot be established; resuming can therefore stop before the nominal amount of source content has been downloaded. This avoids treating an interrupted response as free work.

API limits are separate from these study bounds. GitHub documents a code-search limit of ten requests per minute and authentication requirements. For rate-limited responses, its guidance is to respect `Retry-After` or the reset time; a secondary limit without either requires at least a minute before retrying. A required delay beyond the saved retry-wait bound leaves work pending rather than shortening the server's delay. The run can resume after the saved gate expires. Failures and retry attempts remain in the run record; resume does not reset exhausted retry allowances or permanent failures. [GitHub search limits](https://docs.github.com/en/rest/search/search#rate-limit), [GitHub rate-limit handling](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#exceeding-the-rate-limit)

## Saved artifacts and review

`run.json` is the authoritative, atomically replaced checkpoint. It preserves the saved configuration and discovery, sanitized repository metadata, pinned identities, request attempts and budget usage, artifact and context records, and completion or limitation reasons. It includes repository license information when provided and fork/parent information when available. Missing license information is explicitly unknown; public accessibility is not evidence of a license grant.

Derived outputs can be rebuilt with `report`:

| Output | Purpose |
| --- | --- |
| `inventory.jsonl` | One artifact record with repository, commit, path, source URL, discovery routes, roles, collection status and provisional classification |
| `files/<git-blob-sha>.blob` | Immutable raw file content identified by its Git blob identity |
| `summary.json` | Overall totals, statuses and limitations, plus separate `per_repository` download/content counts, fork/parent and license information |
| `summary.md` | Readable collection summary without source excerpts, personal filesystem paths or email addresses |
| `review.csv` | Provisional classifications and evidence, with blank `manual_label` and `manual_notes` fields and spreadsheet formula prefixes escaped |

Keep human annotations in a separate copy of `review.csv`. Report regeneration replaces the derived CSV from the checkpoint and resets its manual fields.

Exact duplicate groups use SHA-256 of raw contents. Every repository/path occurrence remains in the inventory, even when several occurrences share the same stored blob or exact-content group. There is no near-duplicate detection. Fork relationships and exact duplicates do not establish independent observations; report occurrence counts and distinct-content counts separately.

Raw public source can contain personal paths, email addresses or other sensitive text. Keeping summaries free of excerpts does not sanitize those raw blobs. Review content and licensing before redistributing the corpus. The collector stores only the metadata needed for the study rather than whole API repository or commit payloads.

## Provisional classification and evidence locations

The `classification` object on a downloaded artifact records overlapping lexical labels. A failed, pending or oversized file can instead have a null classification. The labels are collection aids:

| Label | Meaning |
| --- | --- |
| `candidate_batch_script` | Content or a retained literal submission-target relation suggests a batch script |
| `submission_wrapper` | Recognized submission syntax suggests a wrapper around `sbatch` |
| `template_or_generator` | Retained template or generation signals suggest produced script content |
| `documentation_tutorial_snippet` | Slurm content appears in documentation or a tutorial/example context |
| `other_or_uncertain` | Content does not support another lexical category, or cannot be safely characterized as text |

Non-UTF-8 bytes, binary/control-character content and text without recognized signals receive `other_or_uncertain`; downloading them does not make them eligible scripts. A later literal submission-target relation can add a candidate label while retaining the original classification and uncertainty. A filename, label or plausible shell header does not prove that a file is runnable, submitted, active or correct.

Inspect these fields in `inventory.jsonl` or the corresponding artifact in `run.json`:

| Field | Evidence and boundary |
| --- | --- |
| `classification.provisional` and `classification.classifications` | The provisional marker and all overlapping labels |
| `classification.evidence` | Observation kind and, where available, one-based line and recognized token; continued commands refer to their first physical line |
| `classification.facts` | Extension and byte size; textual, plausible top-level, embedded and late directive locations; submission/here-document locations; launcher and container references |
| `classification.provenance` | Tutorial/documentation and generated-content hints from paths or markers, not verified authorship or usage history |
| `classification.dependencies` | Bounded literal-reference observations with line locations and explicit uncertainty |
| `context_relationships` | Suggested matching tree paths, resolution status, retained artifact links and uncertainty; proximity or a path match does not prove execution |
| `classification.truncation` and `classification.limitations` | Omitted observations and unsupported analysis; lexical extraction records when its list or reference bounds truncate output |

The lexical pass distinguishes textual `#SBATCH` occurrences from plausible top-level directives, embedded/generated text and directives found after executable content. It does not evaluate a shell AST, expansion, effective submission arguments or site defaults. The reference resolver considers repository-root and script-directory interpretations, retaining ambiguity, missing references, path-search uncertainty and computed or external references.

Evidence and observation lists are limited to 200 entries and reference text to 512 characters. A logical shell command is limited to 8,192 characters and 32 physical lines, including unfinished quotations and continuations. Crossing that limit stops further shell parsing for the file, records the cutoff and omitted lines, and leaves later directive contexts uncertain. These fixed heuristic bounds prevent malformed public input from causing repeated parsing of an ever-growing command.

Human reviewers must determine script eligibility, whether a file is an example, template or operational script, and whether the retained context supports an interpretation. Apply the [catalog's distinctions](catalog.md#how-to-code-evidence) between candidate symptom, context-supported problem, benign case and unresolved case in a separate diagnostic review. Collection success is not a defect label, a valid-submission guarantee or a performance result.

Preserve the denominator at each stage: search results, selected repositories, inventoried artifacts, successfully retrieved candidates, context files, exact-content groups and human-adjudicated eligible scripts are different units. Unavailable, oversized, truncated, capped, undecodable or unresolved artifacts must not be silently converted into clean scripts. Any later occurrence estimate applies to its explicitly stated collected and adjudicated population; it does not estimate submitted-job prevalence.

## Verification boundary

The focused offline suite exercises collection and reporting with controlled responses:

```sh
python3 -m unittest discover -s scripts/tests -p 'test_repository_mining*.py' -v
```

Use the small command above for an authorized live API check, then inspect its JSON status and saved outputs. Authentication or network failure is a blocked live check, and a cap-limited run remains partial even when all selected downloads succeeded. Offline tests do not establish current GitHub access, search coverage, human classification agreement or detector accuracy. GitHub's primary API and legacy-search documentation linked above was checked on 2026-10-04.

### Live smoke verification on 2026-10-04

Two small frames used five repository metadata selections in total and downloaded 19 occurrences from three confirmed public repositories, with 19 unique contents. No default-sized collection was run. Their ignored local outputs are `target/repository-mining/smoke-2026-10-04/` and `target/repository-mining/search-smoke-2026-10-04/`; each `run.json` contains the exact settings, queries, timestamps and pinned revisions.

| Frame | Public repositories pinned | Candidate / additional context occurrences downloaded | API attempts | HTTP body bytes |
| --- | ---: | ---: | ---: | ---: |
| Explicit repository inputs plus scoped search | 1 | 6 / 0 | 12 | 68,720 |
| Two extension-supplemented content searches | 2 | 12 / 1 | 21 | 154,014 |

The first frame recorded one repository redirect, one 404, an incomplete scoped search and a per-repository candidate cap. It downloaded six files from `osc/bc_osc_jupyter`, all provisionally other/uncertain. The collector deliberately does not follow API redirects; a renamed repository requires a separately specified input in a new study.

The second frame requested five results on one page for each of `sbatch in:file extension:slurm` and `sbatch in:file extension:sh`, selected two repository names from those returned hits, and capped candidates at six per repository. It pinned `bethgelab/sober-reasoning` and `chunjie-sam-liu/useful-scripts`. The inventory includes extensionless and `.sh` submission wrappers, here-document generation, `.slurm` candidates, and nearby documentation. Provisional categories overlap: three candidate batch scripts, two submission wrappers, three templates/generators and seven other/uncertain occurrences. Computed, missing and redirected-input context remains unresolved. These labels received a bounded output inspection, not independent human adjudication.

Both frames correctly report **partial** (exit 2) because of their recorded caps or failures. Resume and offline reporting were exercised with outbound HTTP configured to fail: request and byte counters, saved discovery and commits stayed unchanged, and all four derived inventory/report files were byte-identical. The successful checks establish collection mechanics within these frames, not population coverage or Slurm execution validity.
