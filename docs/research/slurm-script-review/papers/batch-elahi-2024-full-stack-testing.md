# Full-stack Approach to HPC testing

## Identity and relevance

- Pascal Jahan Elahi and Craig Meyer; Cray User Group 2024 proceedings paper. PDF carries a preprint label but no filled DOI; no DOI inferred.
- [Primary proceedings PDF](https://www.cug.org/proceedings/cug2024_proceedings/includes/files/pap104s2-file1.pdf), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/cug-2024-full-stack-testing.pdf`.
- Reader/lane: review_batch_configuration (AI), batch-job configuration.
- **Direct:** controlled request variants expose differences among requested, reported, enforced and billed Slurm resources; operational failures show why user scripts alone cannot establish culpability.
- Same Pawsey test-suite study covers scheduler, MPI, GPU and module tests. Its repository and figures are not independent studies. ReFrame itself is a separate prior-art work.

## Full-reading receipt

- Read all **9 pages** sequentially in untruncated ranges **1–3, 4–6, 7–9**, including sections I–V, acknowledgements and all fourteen references. No appendices.
- All three figures visually inspected on rendered pp.4, 7 and 8; no tables. Read footnotes identifying hardware/software and all conditional test descriptions.
- Specific coverage: accepted jobs could report the correct memory despite erroneous admission behavior (p.5); GPU resource strings changed while nodes remained active (p.6); a missing dependency module could be harmless with RPATH yet break a Python dependency (p.7).
- Linked public tests and profiling library were not audited or executed; no raw-results supplement was read. Full main-paper coverage, with independent reproduction and human validation **pending**. This is an AI-produced record.

## Research question, design, and context

The paper reports an engineering case study motivated by production failures missed by existing acceptance tests. New ReFrame tests reproduce communication patterns, vary Slurm resource requests, query effective state/accounting and inspect module installations. Detailed memory, affinity, timing and kernel/node logs help distinguish application-level symptoms from infrastructure causes. Tests are added after failures emerge; this is not a randomized comparison of test suites or an unbiased sample of user mistakes.

The main system is Pawsey's HPE Cray EX Setonix, initially 512 dual-AMD-Milan nodes, later expanded with 1,024 CPU nodes and 192 GPU nodes with AMD Trento CPUs and four MI250x devices. Joey is a twelve-node development system. Early deployments use older Cray MPICH/libfabric and Mellanox NICs; scaling comparisons include Magnus and LUMI with different network/software configurations. Slurm versions during test development are reported as 22.02.x and 22.05.2–22.05.11 (p.3). The vendor-provided scheduler restricts local modification. GPU comparisons vary CPE 23.03/23.09 and ROCm 5.2.3/5.5.3/5.7.1. Sample counts, repeated-run distributions and comprehensive defect denominators are not provided. Figure 1's extrema concern MPI processes, not confidence intervals over independent trials.

## Extracted evidence

**Synthesis use.** The full-stack tests contribute operational cases in request admission, affinity, billing, GPU configuration and runtime compatibility, alongside methods for checking effective behavior. Infrastructure defects and unresolved causes remain distinct from user-script faults; benign RPATH resolution and topology-specific affinity limit blanket rules. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Successful submission is an incomplete check | §II.D, p.2; §IV.B, p.5 | Tests inspect environment, limits, billing and affinity, because jobs can appear to run normally despite incorrect configuration. | Operational motivation, not measured sensitivity relative to a complete oracle. | Method/observation | Effective submission semantics (resolution mechanism) | Method — effective-state testing extends beyond acceptance without establishing complete sensitivity |
| Implicit resource defaults can encounter scheduler bugs | §IV.B.1, p.5 | On nodes allowing 128 CPUs, requests without explicit memory submitted only through 66 CPUs. Explicitly providing the expected memory permitted larger requests. | Accepted jobs reported correct memory; cause remained unresolved after updates. Local advice to always request memory was a workaround. | Operational observation | Effective submission semantics (interpretation fault); Capacity and scaling | Support; Unresolved — an admission discrepancy is reported, but its infrastructure cause remains unresolved |
| Affinity depends on allocation mode | §IV.B.2, p.5 | Exclusive access consistently produced the site's desired spread across L3 regions; shared access with simultaneous jobs did not. | Optimality is defined by the authors' Milan topology/policy. OpenMP variables still changed affinity as expected; arbitrary workload superiority is not shown. | Operational observation | Placement and visibility; Effective submission semantics (valid resolution context) | Support; Qualification — allocation mode changes observed placement under the site's topology and policy |
| Billing errors require policy-aware checking | §IV.B.3, p.5 | A hyperthreaded case was undercharged when explicit memory implied more CPUs than the explicit CPU request; one-thread-per-core cases behaved consistently. | Pawsey bills by its configured CPU/memory equivalence. This is a site-policy defect, not a universal charging rule. | Operational observation | Effective submission semantics (interpretation fault); Capacity and scaling | Support; Qualification — a reported billing defect depends on the site's CPU/memory policy |
| Effective GPU configuration can drift | §IV.B.4, p.6 | The reported gres value changed from `8(S:0-7)` to `8`, disrupting GPU/CPU associations, allocations, affinity and billing. | Nodes changed in groups during operation; root cause and frequency are not quantified. Tests required repeated checks and manual correction. | Operational observation | Placement and visibility; Effective submission semantics (interpretation fault) | Support; Unresolved — administrative configuration drift affected effective associations; root cause is unquantified |
| Runtime errors can originate below the script | §III.A–IV.A, pp.3–5 | Tests exposed libfabric-related memory leakage, persistent reduced free memory and communication scaling problems; kernel logs also identified a network-configuration error. | Some causes remained uncertain; disabling on-demand connection initialization was a workaround, not proof of a universal tuning benefit. | Observation/diagnosis | Preparation and runtime environment (runtime compatibility); Preparation and runtime environment (runtime policy tuning) | Support; Qualification — platform/library failures and a local workaround do not establish a universal tuning rule |
| Missing modules are conditional failures | §IV.D, pp.6–7; Fig.3, p.8 | Installation checks distinguish concretization, module existence, loading and basic execution/library resolution. Missing dependency modules sometimes remain benign through RPATH. | Help/version checks do not guarantee software correctness or performance. | Method and qualifying observation | Preparation and runtime environment (runtime compatibility) | Method; Qualification — staged installation checks retain benign RPATH resolution |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete production-origin failures with targeted reproducing tests. Selection follows observed problems. | Strong conditional cases; no estimate of their prevalence. |
| Measurement and comparison | Request variants and effective-state queries isolate important differences, but exact root causes are unresolved for several Slurm issues. | Treat diagnosed bugs, observed behavior and hypotheses separately. |
| Dependence and uncertainty | One operational deployment family, repeated variants and correlated software updates; no uncertainty estimates. | Avoid comparative test-suite accuracy or causal speedup claims. |
| Transparency and reproducibility | Open test repository, configuration/version context and diagnostic design; raw runs and exact variant matrix absent from paper. | Useful reproducible-method candidate, not independently reproduced evidence. |
| Context and transferability | Site billing policy, Milan topology, vendor constraints and library versions matter. | Generalize testing principles, not default settings or universal affinity rules. |

## Implication for the Slurm review

- Supports separate catalog concepts for **requested**, **reported**, **enforced** and **billed** resources. A valid script can trigger a scheduler defect, and a completed job can still receive unintended resources.
- Does not prove bad-script frequency, that explicit memory is always necessary, or that a static checker can diagnose the observed infrastructure failures. Administrative configuration drift belongs in context, not automatically in the user's defect count.
- Information requirements: script/request variants, site billing/default rules, hardware topology, runtime affinity/state/accounting and system logs.
- Preserve alternatives: missing modules can be benign; shared-node affinity may differ legitimately; memory rejection can contradict the scheduler's reported amount. Figure 2's missing series indicate failed configurations, not zero execution time.
- Follow-up references: ReFrame and the Pawsey test repository for validation design, Spack/module-management work for environment checks. No cited source is counted as read here.
- Include as **Direct empirical operational evidence and validation method**. Human review and execution-based verification remain pending.
