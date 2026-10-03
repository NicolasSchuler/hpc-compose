# DelftBlue Submit Batch Jobs

## Source and full reading

- Source: [Submit Batch Jobs](https://doc.dhpc.tudelft.nl/delftblue/Slurm-scheduler/), retrieved/read 2026-10-03. Official DelftBlue documentation; examples use 2026 modules and multiple node generations.
- Discovery: `site:doc.dhpc.tudelft.nl slurm performance best practices`, then `DelftBlue Slurm best practices running jobs`. Linked Bern parallelism guide, detailed accounting and vendor tools remain unread.
- Source stem: `/private/tmp/icpe-slr-corpus/centers/delft-jobs` (`.html`, `.txt`, `.structure.json`). Parent Codex AI read all 206 lines (2,045 words), including all scripts, output and one details body; opening lines were reread after combined-tool truncation. No substantive images.
- Status: full read; include. Human eligibility, completeness and claim checks pending.

## Passage records

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed |
| --- | --- | --- | --- |
| Resource requests and scaling; MPI/serial examples | Request resources the application can use; defaults are deliberately small | Shared nodes permit single-core requests; scaling varies | Requires application parallelism and partition context |
| Thread request consistency; OpenMP/hybrid examples | OpenMP threads are tied to CPUs per task | Library/runtime settings can override or add threads | Resolve effective environment |
| Binding failures; MPI examples | Disabling binding may help a suspected OpenMPI stall | Diagnostic advice for a particular stack, not a universal optimum | A blanket no-binding warning would miss this negative case |
| Memory-driven core requests; high-memory example | Memory per CPU can require several cores for a large-memory job | Source encourages threading but memory demand may constrain downsizing | Unused cores need a feasibility analysis |
| GPU MPI configuration; GPU example | A specific error can require a PMIx launch option | MPI stack and plugins must match | Error text is not a complete diagnosis |
| Output buffering; output filenames | Immediate output adds CPU/network/storage overhead | Interactive diagnostics may justify it | Preserve observability versus throughput tradeoff |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Official site guide | Local advice established |
| Context and currency | Node generations and modules explicit | Rules need partition context |
| Basis of assertions | Advice, scripts and illustrative diagnostics | No population or measured effects |
| Completeness | Useful resource and binding exceptions | Conditional candidates possible |
| Dependence and interests | Parallelism explanation attributed to Bern | Do not count linked but unread material |
| Empirical credibility | No controlled benchmark | No general effect estimate |

The Intel MPI prose requests a library environment variable that its example does not actually show. Preserve this source inconsistency; none of the scripts was executed or treated as a validated baseline.
