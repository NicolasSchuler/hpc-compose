# SURF Snellius example job scripts

## Source and full reading

- Source: [Example job scripts](https://servicedesk.surf.nl/wiki/spaces/WIKI/pages/30660234/Example%2Bjob%2Bscripts), retrieved/read 2026-10-03. Official SURF knowledge base for Snellius; examples contain 2021 modules and should not be assumed current in every detail.
- Discovery: `site:docs.surf.nl Snellius Slurm best practices job` gave no useful result; `SURF Snellius Slurm efficient jobs documentation` located the knowledge base. Related partition/accounting pages remain unread.
- Source stem: `/private/tmp/icpe-slr-corpus/centers/surf-examples` (`.html`, `.txt`, `.structure.json`). Parent Codex AI read all 273 lines (2,086 words), including every serial, threaded, MPI, GPU, pipeline and array script. No substantive images or expandable content.
- Status: full read; include. Human eligibility, completeness and claim checks pending.

## Passage records

**Synthesis use.** Storage and independent-task organization advice, with minimum-allocation and example-correctness qualifications; examples are not executed-job evidence.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Minimum allocation; serial/threaded examples | A serial job receives a quarter-node minimum | Multi-node allocations are exclusive regardless of requested subset | Request/use mismatch can reflect scheduler granularity | Example job scripts | Capacity and scaling; Effective submission semantics (valid resolution context) | Qualification |
| Shared-storage traffic; concurrent programs | Repeated reads from home are avoided by staging to scratch | Copy-back and lifetime matter | Need storage identity and repeated-access evidence | Example job scripts | Storage and staging | Advice |
| Independent task packing; concurrent programs/pipelines | Independent instances may run concurrently with a final wait | Sequential stages within each instance remain ordered | Distinguish task independence from arbitrary parallelization | Example job scripts | Task granularity and scheduler load; Steps and lifecycle | Advice; Qualification |
| Array identity; final section | Array-task identifiers distinguish work and output | The actual input selection and naming must use the identifier | Merely declaring an array is not evidence of distinct work | Example job scripts | Steps and lifecycle | Advice; Qualification |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Official operator examples | Local design intent established |
| Context and currency | Older modules and changing partitions | Revalidate exact scripts before use |
| Basis of assertions | Examples and explanations | No performance measurements |
| Completeness | Allocation granularity and concurrency discussed | Important false-positive cases |
| Dependence and interests | One producer | No independent replication implied |
| Empirical credibility | No workload sample, controls or repetitions | No prevalence/effect estimate |

Some examples need implementation checking: the serial loop uses a literal `output_i`, and GPU step resource inheritance is not fully explained. These are analyst observations, not tested defects or prevalence findings. This review extracts the stated advice without endorsing the examples as correct executables.
