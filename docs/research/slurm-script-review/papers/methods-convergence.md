# Asserting Reliable Convergence for Configuration Management Scripts

## Identity and relevance

- Authors, year, venue/publication status: Oliver Hanappi, Waldemar Hummer, Schahram Dustdar; OOPSLA 2016, proceedings pp. 328-343.
- DOI/arXiv and primary source URL: [10.1145/2983990.2984000](https://doi.org/10.1145/2983990.2984000); [institutional author PDF](https://www.infosys.tuwien.ac.at/team/sd/papers/OOPSLA_2016_O_Hanappi.pdf).
- Exact edition, retrieval date, local source path: 16-page author-hosted proceedings copy with ACM identifier and original pagination; retrieved and read 2026-10-03; `/private/tmp/icpe-slr-corpus/methods/convergence.pdf`. DOI resolver browsing failed; the supplied PDF itself verifies title, authors, venue, DOI and pagination.
- Reader and lane: `/root/remaining_methods`, AI reader; configuration-analysis methods continuation.
- Relevance class and specific connection to a review question: **Transferable analysis method**. Partial-execution and state-interaction testing can inform validation of job preparation, cleanup and restart behavior (review questions 2 and 4).
- Related reports/shared dataset or study family: citac/Puppet convergence-testing family, building on Hummer et al.'s *Testing Idempotence for Infrastructure as Code* (2013). One known Chef timezone example is translated to Puppet. Rehearsal and Puppet fault-detection records address related properties with different approaches; exact corpus overlap is unverified. The known example is not new independent evidence.

## Full-reading receipt

- Total pages and all consecutive page ranges actually read: all 16 PDF pages, sequentially 1-4, 5-8, 9-12, 13-16, without truncation (printed pp. 328-343).
- Main sections, appendices, references, tables and figures covered: motivating Glassfish example; related work; actions, resources and execution-order model; preservation theorem and proof; state-transition test generation; implementation; evaluation and issue examples; conclusion; all 34 references; Appendix A.1-A.3; Tables 1-5, Figures 1-6, Listings 1-3.
- Visual inspection performed and extraction gaps resolved: PDF p. 12 rendered and inspected for Table 5, Figure 5's logarithmic axis and Figure 6's cause/issue hierarchy. Other graph/table structure was available in text and surrounding definitions; no exact graphical estimate is used.
- Supplementary material read; unavailable/unread items and their consequence: citac source and online evaluation pages are linked in the paper, but were not audited or executed. No extra appendix outside the supplied PDF was read.
- Full/partial status and reason: **full_read** of the stated author-hosted proceedings edition.
- Human validation: pending; this record was produced by an AI reader.

## Research question, design, and context

The paper asks how to test reliable convergence of partially ordered configuration resources without enumerating every valid order. Its deterministic, atomic-action model distinguishes idempotence of an entire sequence from convergence that leaves every intermediate state unchanged on re-execution. Pairwise preservation of ancestors and unrelated resources is a sufficient condition for convergence, proved in Section 5; Appendix A shows it is not necessary. Dynamic resource declarations are outside the implemented model.

The Ruby citac prototype patches Puppet's resource scheduler, generates tests from a reduced state-transition graph, executes them in clean Docker environments, and checks persistent and selected transient state. Filesystem snapshots and strace associate changes with actions; transient checks cover interfaces, routes, listening sockets, mounts and processes. This is execution-based testing, not static analysis of arbitrary shell.

Section 8.1 (PDF p. 11) reports 101 **manually selected** Puppet Forge modules, selected for downloads, resource count, custom shell commands and Docker compatibility, plus 11 known-bug configurations (five real, six constructed). Six virtual machines have 2 GB RAM and 40 GB disk each; 250,805 test steps require 9.15 days of net execution, excluding management overhead. Hardware processor, OS/Puppet version, repeated independent timing runs and confidence intervals are not reported. Table 5 gives step-level averages and standard deviations; there is no matched comparison with another detector or exhaustive unseen-fault oracle.

## Extracted evidence

**Synthesis use.** Use interrupted-preparation states, pairwise state preservation and explicit observation coverage to design restart tests. Cleanup/guard conflicts provide conditional preparation, storage and lifecycle analogies; the sufficient formal condition and finite Puppet tests are not a static Slurm guarantee or a resource-saving estimate. This is AI coding of the existing extraction; human validation remains pending, and no additional full primary-source reading is claimed.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| A successful ordinary rerun can miss restart faults | Section 2, PDF p. 2; Section 8.3.2, p. 13 | Glassfish extraction can fail when restarted after extraction but before installation; an interactive overwrite prompt becomes an error. | A specific Puppet example/version; failure-free full runs can skip the problematic action. | Observed example and mechanism | Preparation and runtime environment (preparation location and repetition); Steps and lifecycle | Method; Qualification: partial preparation can fail on restart despite successful complete reruns |
| Test interactions as well as individual repetition | Sections 5.2-5.3, pp. 6-7; Appendix A, pp. 15-16 | Idempotent resources that preserve ancestors and unrelated resources imply convergent configurations under the formal model. | Preservation is sufficient, not necessary; sampled execution checks do not prove all-state preservation. | Formal result | Steps and lifecycle | Method; Qualification: preservation is sufficient within the formal model, not necessary or proven by finite tests |
| State observation defines coverage | Sections 7.2.1-7.2.2, pp. 10-11 | Snapshot/tracing and selected transient-state comparisons detect changes caused by resource actions. | Additional state aspects may need explicit instrumentation; observed equivalence is not complete system equivalence. | Implemented method | Not assigned | Method; Qualification: observed state dimensions define the test coverage |
| Evaluation detects known and new issues | Section 8.3, pp. 12-14 | Authors report detecting all issues in their 11 known-bug configurations and five previously unknown issues in the selected scripts. | Known cases are enriched and include constructed bugs; no general recall or prevalence denominator follows. | Detector evaluation | Not assigned | Method; Qualification: enriched known cases and selected new issues do not establish general recall |
| Cleanup and installation guards can conflict | Sections 8.3.2-8.3.3, pp. 13-14 | Named cases repeatedly download/reinstall or restore temporary files after cleanup; one known rewrite triggers service restarts. | Repeated-compilation/download and downtime mechanisms are described, without quantified workload-performance effects. | Observed examples / author explanation | Preparation and runtime environment (preparation location and repetition); Storage and staging; Steps and lifecycle | Method; Qualification: cleanup and completion guards can trigger repeated setup or service restarts |
| Dynamic checking has material cost | Section 8.2, p. 12, Table 5 | Assertion steps average 2.9 seconds (SD 6.1); execution steps average 3.4 seconds (SD 25.9). | Dependent heterogeneous steps; total campaign excludes management overhead. | Timing measurement | Not assigned | Method; Qualification: heterogeneous assertion/execution costs exclude campaign management |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Targeted manual selection despite the abstract's description of a random sample; Docker-compatible modules and shell-heavy cases are favored. | Useful fault mechanisms; no representative Puppet or Slurm rate. |
| Measurement and comparison | Explicit formal conditions and change tracking; finite tests start from a clean state, and observation covers selected state dimensions. | Separate model theorem, tested paths and practical detection coverage. |
| Dependence and uncertainty | Assertions reuse resources and states; known examples include synthetic and prior-work cases. No independent holdout recall estimate. | Do not treat each step or known example as independent efficacy replication. |
| Transparency and reproducibility | Architecture, generation equations, source/evaluation links and timing table are supplied; artifacts unexamined. Section 8.1 reports mean 9.7 resources and total 858 resources for the described modules without clarifying their differing denominator. | Preserve the unresolved arithmetic rather than reconstructing a sample count. |
| Context and transferability | Preparation guards, partial downloads and cleanup are plausible batch-script analogues; declarative Puppet semantics and container state differ from Slurm execution. | Transfer test design conditionally; require workload intent and relevant runtime/site state. |

## Implication for the Slurm review

- Supported contribution to the catalog, detectability, measurement design, or prior-art comparison: test restart from partial preparation states, ensure cleanup does not defeat completion guards, and check whether independently ordered steps preserve each other's prerequisites and results.
- What this paper does not establish: Slurm occurrence rates, static detection soundness for shell, complete failure-injection coverage, or measured job-resource savings.
- Tentative information requirement: **resolved data flow, workload intent and runtime evidence**; a script-text warning alone cannot establish convergence.
- Conflicting or qualifying evidence to preserve: repeatedly changing-state examples were constructed, not encountered in the real scripts; a preservation violation does not by itself prove nonconvergence (Appendix A.3).
- Relevant follow-up references (discovery candidates, not already-read evidence): *Testing Idempotence for Infrastructure as Code*; *On Observed Reproducibility in Network Configuration Management*; citac evaluation artifacts. No follow-up paper was read here.
- Final inclusion decision and remaining checks: include as a transferable analysis method; artifact verification, exact overlap with earlier citac work and human validation remain pending.
