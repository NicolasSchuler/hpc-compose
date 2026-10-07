# NERSC Job Script Generator

## Identity and relevance

- Authors, year, venue/publication status: Robin Shao, Thorsten Kurth, Zhengji Zhao; 2022 IEEE/ACM International Workshop on HPC User Support Tools (HUST), printed pp. 41-43. The supplied PDF visibly spells the second author **Thorsten Kruth**; the existing bibliographic record uses **Thorsten Kurth**, consistent with the email `tkurth` and the related Cori report. Retain this source variant rather than silently claiming the spellings agree; no Zotero metadata was changed.
- DOI/arXiv and primary source URL: [10.1109/HUST56722.2022.00010](https://doi.org/10.1109/HUST56722.2022.00010), verified on PDF p. 1; [SC22 presentation metadata](https://sc22.supercomputing.org/session/index-34.htm?p=3480&post_type=page&sess=sess464).
- Exact edition, retrieval date, local source path: three-page IEEE proceedings PDF, retrieved from the user's Zotero on 2026-10-03; `/private/tmp/icpe-slr-corpus/zotero-recovery/batch-shao-2022-job-script-generator.pdf`. Original attachment: `/Users/nicolas/Zotero/storage/WYHL6MGJ/Shao et al. - 2022 - NERSC Job Script Generator.pdf`; item `E5R5VETZ`, attachment `WYHL6MGJ`. Title, year, DOI and pagination match the requested paper; author spelling differs as noted.
- Reader and lane: `/root/zotero_tools` (AI), recovery of the batch-job configuration candidate.
- Relevance class and specific connection to a review question: **Direct**. Site-aware Slurm script generation, input checking, binding and multi-program execution are concrete prior art for review questions 1, 2 and 4.
- Related reports/shared dataset or study family: NERSC generator, first deployed in 2016, already described in [Preparing NERSC users for Cori](placement-cori-users.md), CUG 2017. This is a later tool-extension report, not an independent evaluation of the generator or a replication of the Cori application results.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: **3 PDF pages, 1-3**, in one untruncated reading-order text chunk; printed pp. 41-43.
- Main sections, appendices, references, tables and figures covered: abstract, Sections I-IV, acknowledgment, all seven references, Figure 1. No tables or appendix.
- Visual inspection performed and extraction gaps resolved: original PDF pp. 1-2 rendered and inspected. Page 1 confirms the printed author variant; Figure 1 on p. 2 exposes the machine/job-type/QOS choices and rank/thread inputs absent from the text extraction. The generated script itself is expressly not shown.
- Supplementary material read; unavailable/unread items and their consequence: one main-paper PDF supplied in the recovery inventory. Live generator, development deployment, source files and linked documentation were not inspected or run. No separate textual supplement was supplied; tool behavior beyond the article remains unverified.
- Full/partial status and reason: **full_read** of the supplied proceedings edition; this is reading, not execution or source-code validation.
- Human validation: pending; this record was produced by an AI reader.

Section II (p. 41) identifies two PHP/JavaScript source files totaling approximately 1,500 lines. Section III (pp. 41-42) describes dependent QOS choices and new job types. Section IV (p. 42) says thorough testing and production deployment of the extension are future work; application-scaling-based smart scripts are also planned, not evaluated results.

## Research question, design, and context

This short tool report asks how a web interface can help users construct appropriate Slurm scripts across NERSC architectures and queue policies. It describes Cori Haswell/KNL and Perlmutter CPU/GPU support, QOS-dependent limits and process/thread binding. NERSC uses QOSs where many sites expose partitions. The original generator served hybrid MPI+OpenMP jobs; the extension adds sequential and simultaneous parallel jobs, MPMD jobs, and variable-time checkpoint/restart scripts.

The design is an implementation/experience description with one UI illustration. The center's more than 8,000 scientists and 700 projects describe its constituency, not a participant sample or generator-use denominator. No evaluated script corpus, user study, benchmark, comparison baseline, repetition count, error frequency, prevented failure count, overhead, correctness rate or uncertainty estimate is reported. Claims of optimal binding or easy adaptation are the authors' design goals and experience, not measured optimization guarantees. The current production generator and the not-yet-deployed extension must remain distinct.

## Extracted evidence

**Synthesis use.** The generator contributes site-aware construction methods for resource choices, affinity, multiple steps and checkpoint/restart workflows. These are legitimate supported use cases and prior-art requirements, not measured adverse-practice frequencies; resource optimization and thorough extension testing remain prospective. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Valid choices depend on architecture and site policy | III, p. 41; Figure 1, p. 42 | Machine/node type and job type determine available QOS choices; QOS selection updates resource-limit instructions and additional controls. | NERSC policy, not portable hard-coded limits. No exhaustive rule listing or input-check coverage test. | Implemented-tool description | Effective submission semantics (valid resolution context) | Method; Qualification — site-aware generation requires policy context without validated checking coverage |
| Rank/thread binding is a supported script-generation concern | I and III, p. 41; Figure 1 | The tool began with MPI+OpenMP affinity on Cori and exposes processes/node, threads/process and two binding modes. | Screenshot uses a particular Cori configuration; neither an emitted script nor measured binding speedup appears. | Design/experience | Effective concurrency; Placement and visibility | Method — interface and generation design rather than measured affinity benefit |
| Concurrent and sequential jobs are legitimate supported cases | III-IV, p. 42 | The extension adds simultaneous parallel jobs, sequential parallel jobs and MPMD execution. | The paper supplies no synchronization/resource-partition implementation or correctness experiment. Multiple launches cannot be presumed erroneous. | Implemented-feature description / qualifying case | Steps and lifecycle | Method; Qualification — multi-launch construction is intentional, with correctness unevaluated |
| Time limits may participate in checkpoint/restart workflows | III, p. 41; IV, p. 42 | Selecting the flex QOS exposes a variable-time script option for automatic checkpoint/restart until completion. | Described workflow support, not evidence that long limits or intentional timeouts are defects. | Tool description | Time requests; Steps and lifecycle | Method; Qualification — checkpointed variable-time execution is an intended workflow |
| Workload-informed resource optimization remains future work | IV, p. 42 | Using parallel-scaling data for applications such as VASP to generate smart scripts is planned. The extension still needs thorough testing and production deployment. | No validated resource recommender or achieved performance gain in this edition. | Explicit limitation / planned capability | Capacity and scaling | Method; Qualification — proposed recommender and deployment are not validated results |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Direct Slurm generation prior art; no sampled jobs/users or comparative evaluation. | Establishes a tool/design precedent, not prevalence or effectiveness. |
| Measurement and comparison | Architecture and UI described; optimality, ease of use and error checking are not quantitatively assessed. | Do not attribute the Cori report's application gains to this generator. |
| Dependence and uncertainty | Same NERSC generator family as the 2017 Cori report; no confidence estimates or independent replication. | Count one additional paper, not one additional independent efficacy study. |
| Transparency and reproducibility | Source-file roles and deployment links given, but complete rules and generated examples absent from the article. | A future comparison needs an archived version and executed cases. |
| Context and transferability | Hardware/QOS limits and binding meanings are site-specific; deployment state is explicitly incomplete. | Transfer the site-model approach while checking current policies separately. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: maps to **Effective concurrency exceeds, or cannot use, the assigned CPU capacity**, **Placement or visibility conflicts with the workload's locality and communication**, **Concurrent steps, readiness and termination do not implement the intended workflow**, and **Literal script options differ from the effective request and enforcement**. These are supported as generation/context requirements, not measured adverse-practice frequencies. Relative to the 2017 Cori record, the contribution is documented Perlmutter and multi-job/MPMD support with an explicit development boundary.
- What this paper does not establish: a validated general static checker, optimal resource choices, fewer user errors, better usability or measured performance improvement.
- Tentative information requirement: script/resolved launch values, site topology and QOS configuration, and workload intent; runtime scaling evidence for the proposed smart features.
- Conflicting or qualifying evidence to preserve: multiple parallel launches and checkpointed variable-time execution can be intentional; an input being accepted is not evidence of optimality.
- Relevant follow-up references (discovery candidates, not already-read evidence): references 3 and 6 are production/development generator artifacts; references 5 and 7 are documentation, not additional scholarly papers. No new discovery was performed in this recovery.
- Final inclusion decision and remaining checks: **include, Direct, full_read**. Useful prior-art comparison supports an ICPE empirical evaluation or evaluated improvement without requiring a first-ever mechanism. Human validation, author-spelling resolution and artifact testing remain pending.
