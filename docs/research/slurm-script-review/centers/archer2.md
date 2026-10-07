# ARCHER2 Running Jobs

## Source and full reading

- Source: [Running Jobs](https://docs.archer2.ac.uk/user-guide/scheduler/), official ARCHER2 documentation, retrieved/read 2026-10-03. EPYC nodes, 128 physical cores and site-specific Slurm configuration; the living page mixes current notices with older examples.
- Discovery: `site:docs.archer2.ac.uk user guide Slurm performance best practice`. Linked bolt, checkScript, vendor and application pages were discovered but not read as additional documents here.
- Source: `/private/tmp/icpe-slr-corpus/centers/archer2-jobs.html`, `.txt`, `.structure.json`. Parent Codex AI read all 2,100 extracted lines (16,932 words), consecutively: 1–420, 421–900, 901–1330, 1331–1750, 1751–2100. All tables, scripts, command outputs and notes were read. No substantive images or HTML details elements. Literal omitted output in examples is an omission in the source.
- Status: full read; include. Human eligibility, completeness and claim checks pending.

## Passage records

**Synthesis use.** Conditional launch, lifecycle, storage and runtime-tuning advice, with explicit valid underpopulation and overlap examples. Copied NERSC advice retains its shared origin.

| Warning name and locator | Source proposition and support kind | Conditions, exceptions and remedy | Analyst interpretation and information needed | Document | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Controller polling; monitoring | Frequent watch/scheduler queries burden the controller; operator advice | ARCHER2 recommends at least 60 seconds between watch queries | Aggregate callers and site policy matter; not a universal threshold | Running Jobs | Task granularity and scheduler load | Advice |
| Thread and task configuration; MPI/OpenMP examples | Allocation, launch and thread settings must agree; examples | Explicit propagation of CPUs per task; topology-specific distribution and binding | Resolve environments and launchers before comparing counts | Running Jobs | Effective concurrency; Placement and visibility; Effective submission semantics (resolution mechanism) | Advice |
| Intentional unused cores; underpopulation | Fewer processes can gain memory capacity or bandwidth per process; explanation | Exclusive nodes and memory-sensitive workloads | Low core occupancy alone is not an error | Running Jobs | Capacity and scaling; Placement and visibility | Advice: Placement and visibility; Qualification: Capacity and scaling |
| Step resource contention; multiple jobs per allocation | Concurrent steps need appropriate resource subdivision and completion waiting; examples | Node/task/memory limits, step exclusivity and explicit placement where needed | A background marker alone does not establish safe concurrency | Running Jobs | Steps and lifecycle; Effective concurrency; Effective submission semantics (resolution mechanism) | Advice: Steps and lifecycle; Advice: Effective submission semantics (resolution mechanism); Background: Effective concurrency |
| Necessary overlap; interactive example | Nested interactive launch can require overlap/oversubscription to make progress; explanation | Outer step already holds resources | Universal bans on these flags would reject a documented valid case | Running Jobs | Steps and lifecycle; Effective concurrency; Effective submission semantics (valid resolution context) | Qualification |
| Time requests and checkpointing; Best Practices | Shorter requests can aid backfill; chaining requires restart support | Checkpoint overhead and stop conditions matter | Time optimization needs runtime evidence and failure semantics | Running Jobs | Time requests; Steps and lifecycle | Advice; Qualification |
| Launch and filesystem scaling; Best Practices | Large launches and shared executable/library traffic can be expensive | Broadcasting costs memory and setup time; advice depends on scale | Need file traffic, node count and storage identity | Running Jobs | Task granularity and scheduler load; Storage and staging | Advice; Qualification |
| Mapping and huge pages; Best Practices | Topology and page size can affect performance | Communication versus bandwidth tradeoffs; huge pages can be unsuitable | Benchmark candidates, not categorical defects | Running Jobs | Placement and visibility; Preparation and runtime environment (runtime policy tuning) | Advice; Qualification |
| Existing validation; checking scripts | The page documents checkScript and the bolt generator | Warnings are not exhaustive; sbatch test-only estimates differ from application validation | Both are necessary prior-tool comparisons | Running Jobs | Effective submission semantics (resolution mechanism) | Method; Qualification |
| Environment and dependencies; examples | Clean job environments and correct chaining improve predictability | Dependency success versus completion semantics depend on intent | External environment and workflow context are necessary | Running Jobs | Preparation and runtime environment (runtime compatibility); Steps and lifecycle | Advice; Qualification |

## Appraisal and use

| Domain | Judgment, evidence and reason | Consequence |
| --- | --- | --- |
| Responsibility and expertise | Official operator documentation | Strong evidence of this site's guidance |
| Context and currency | Site topology explicit; some examples appear inherited | Do not treat examples as current verified runtime behavior |
| Basis of assertions | Operational advice, explanations and examples | Supports conditional hypotheses, not effect magnitudes |
| Completeness | Substantial exceptions and diagnostic tools provided | Useful negative cases for a detector |
| Dependence and interests | Best Practices explicitly adapted from NERSC | Two disseminating centers are not two independent empirical sources |
| Empirical credibility | No controlled application experiment reported on this page | No causal savings or prevalence estimate |

The early description models Slurm sockets as four-core cache groups, while a later mapping example uses a sixteen-core NUMA description. Preserve this inconsistency and verify the actual deployment before adopting its exact mapping. This review did not execute any example or run a cluster experiment.
