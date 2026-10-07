# Sarus: Highly Scalable Docker Containers for HPC Systems

## Identity and relevance

- Lucas Benedicic, Felipe A. Cruz, Alberto Madonna and Kean Mariotti; ISC High Performance 2019 Workshops, LNCS 11887, pp.46–60. DOI [10.1007/978-3-030-34356-9_5](https://doi.org/10.1007/978-3-030-34356-9_5).
- [Publisher PDF](https://link.springer.com/content/pdf/10.1007/978-3-030-34356-9_5.pdf), corrected open-access edition dated 2020; correction concerns license/copyright. Retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/benedicic-2019-sarus.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- **Direct:** runtime hooks synchronize Slurm tasks, respect allocated GPUs and resolve container/host MPI dependencies. Performance comparisons qualify the conditions under which this setup works.
- Same CSCS container-development family as Shifter adaptations, later EDF and Sarus Suite. Shared developers/site reduce independence; the later systems are not extra replications of this evaluation.

## Full-reading receipt

- All **15 PDF pages** covered: publisher PDF text **1–8** returned consecutively by web retrieval, followed by complete local extraction **9–12, 13–15**. Main publisher HTML was also inspected; its incomplete reference return was not counted as a complete read.
- Sections 1–6, both footnotes, all 43 references and license notice read. No appendices or tables. All four figures visually inspected on PDF pp.4, 10 and 11 (printed pp.49, 55–56).
- Specific observations: image variables override duplicate host values (printed p.51); the synchronization hook uses Slurm task counts/identifiers (p.53); benchmark repetition differs by workload, and COSMO bars are minima/maxima rather than standard deviations (pp.53–57).
- No separate raw-results supplement identified. Complete referenced COSMO setup and container build artifacts were not independently inspected. Complete main-paper read; **human validation pending; AI-produced record**.

## Research question, design, and context

Sarus combines Docker-compatible images, SquashFS storage, OCI runtime configuration and independent hooks to fit HPC execution. The paper assesses whether selected containerized applications preserve native performance at scale on Piz Daint, a shared Cray XC50/XC40 system. GPU nodes have a Xeon E5-2690v3, 64 GB RAM and one Tesla P100; the reported environment uses CLE 6.0.UP07, CUDA 9.1, Cray MPT 7.7.2 and Lustre.

Three selected applications compare native and container deployments. Matching compiler/library builds is a best effort; identical binaries are explicitly not guaranteed. For each scale, both variants use the same allocated nodes. GROMACS 2018.3 uses a 3.3-million-atom PRACE case, one MPI rank and 12 OpenMP threads per node, 4–256 nodes and 40 repeats. TensorFlow 1.7.0/Horovod 0.15.1 uses ResNet-50, synthetic data, batch size 64 and 2–512 nodes; the general 50-repeat rule applies. It measures throughput, not model convergence or accuracy. COSMO 5.0 uses five repeats for weak scaling to 2,336 nodes and strong scaling to 2,888. Native execution is the baseline; there is no controlled hook ablation or sampled job-error study.

## Extracted evidence

**Synthesis use.** The source explains effective runtime composition, ABI-aware MPI integration, scheduler-aware GPU visibility and a readiness barrier for distributed containers. Selected native/container comparisons qualify broad overhead claims, while differing uncertainty summaries and the absence of hook-specific incident measurements limit causal and reliability inferences. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Resolve runtime context, not just image contents | §3.2, printed pp.50–51 | OCI configuration combines image, command and execution context; image variables win duplicate names, while some variables are adapted for extensions. | Host identity is retained regardless of the image user. Effective configuration differs from literal image settings. | Implemented mechanism | Preparation and runtime environment (runtime compatibility); Effective submission semantics (resolution mechanism) | Background — implemented precedence and context composition define effective execution |
| Native MPI replacement requires compatibility | §4.1, p.52 | An OCI hook substitutes a host MPICH-compatible implementation to access the system interconnect. | ABI compatibility is an explicit prerequisite; generic library substitution is not guaranteed. | Mechanism and condition | Preparation and runtime environment (runtime compatibility) | Support; Qualification — ABI compatibility is a stated prerequisite for host replacement |
| GPU visibility follows scheduler allocation | §4.2, p.52 | The NVIDIA hook adapts environment/device exposure, including partial or reordered GPU sets supplied by the workload manager. | No user action is necessary when the manager provides the required context. No exhaustive isolation tests are reported. | Mechanism | Placement and visibility; Effective submission semantics (valid resolution context) | Background; Qualification — scheduler-provided context can make explicit user setup unnecessary |
| Container availability can require a launch barrier | §4.4, p.53 | A hook waits for Slurm tasks before applications connect to other containers, avoiding premature SSH attempts against unavailable peers. | This is a described failure mechanism and preventive design, without measured frequency or before/after incident counts. | Author explanation and mechanism | Steps and lifecycle | Support; Qualification — a concrete readiness mechanism without an incident-rate or intervention study |
| Native-like performance is workload-conditional | §5.1, pp.54–57; Figures 2–4 | Reported differences reach 2.7% for GROMACS, 6.2% for TensorFlow/Horovod and 2.1% for COSMO strong scaling. | The authors attribute differences to shared-system variability; background interference is not experimentally isolated. | Repeated performance comparison | Preparation and runtime environment (runtime compatibility) | Qualification — selected comparisons do not establish universal equivalence or isolate background interference |
| Uncertainty summaries differ | §5, pp.53–57 | GROMACS/TensorFlow show averages and standard deviations; COSMO reports averages with minimum/maximum across five runs. | These bars are not confidence intervals, and five repeats do not establish general equivalence. | Measurement design | Not assigned | Method; Qualification — workload-specific dispersion summaries limit statistical interpretation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Three scientific applications on one production site, selected by developers. | Relevant conditional execution evidence, not a representative deployment population. |
| Measurement and comparison | Same allocated nodes improve comparability; compilation is not identical and no hook ablation is supplied. | Near-native outcomes cannot uniquely identify each mechanism's contribution. |
| Dependence and uncertainty | Repetitions and dispersion are described, but run order/background workload are not controlled in the report. | Preserve shared-system qualification and distinguish spread from statistical equivalence. |
| Transparency and reproducibility | Hardware, major versions, workloads and repeat counts given; some COSMO setup delegated to another paper. | Main design is inspectable; exact reproduction needs external artifacts and omitted details. |
| Context and transferability | MPICH ABI, Cray libraries, GPU hooks and site filesystem setup are central. | Portable images do not imply performance portability without host integration. |

## Implication for the Slurm review

- Supports launch-readiness hazards, scheduler-aware device exposure and host/container environment resolution as concrete configuration concerns and existing mechanisms.
- Does not establish configuration-error prevalence, validator accuracy, measured benefits of the synchronization hook or strict zero overhead for arbitrary applications.
- Information requirements: image metadata, host environment, Slurm task/rank and device allocation, ABI/library provenance, configured hooks and observed readiness.
- Preserve qualifications: automatic hooks can make apparently missing setup benign; direct SSH can be part of an intended distributed application; the conclusion's broad no-degradation wording is stronger than a literal claim of identical numerical performance.
- Follow-up references: Jacobsen/Canon's 2015 Shifter paper, Charliecloud 2017 and MPICH ABI documentation. They remain discovery pointers here.
- Include as **Direct runtime-configuration mechanism with conditional performance evidence**. Human validation and independent reproduction remain pending.
