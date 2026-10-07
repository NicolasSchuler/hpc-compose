# Evaluating Integration and Performance of Containerized Climate Applications on a HPE Cray System

## Identity and relevance

- Subil Abraham, Ryan Prout, Thomas Robinson, Chris Blanton, Luis Sal-bey and Matthew Davis; Cray User Group 2022 proceedings paper. DOI not found.
- [Primary proceedings PDF](https://cug.org/proceedings/cug2022_proceedings/includes/files/pap114s2-file1.pdf), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/cug-2022-container-integration.pdf`.
- Reader/lane: review_batch_configuration (AI), batch-job configuration.
- **Direct:** concrete Slurm environment-export and heterogeneous-launch interactions, container MPI library resolution and their measured consequences.
- One study of OSU collectives, aquaplanet and ESM4. Cited container studies are separate, unread evidence here; repeated workload/configuration results are not independent studies.

## Full-reading receipt

- Read all **8 pages** sequentially in untruncated ranges **1–3, 4–6, 7–8**: sections I–VIII, acknowledgements and all 21 references. No appendices.
- All four figures and five tables inspected in text and rendered pp.4–6. Small/large-scale labels, table units and model configurations were checked visually.
- Beyond-abstract observations: OSU large-scale measurements have only one repetition (p.4); Table V averages two to three runs (p.6); the discussion distinguishes allocation from step heterogeneity and reports an environment-export hang (p.7).
- No standalone supplement or reproducible script/data archive is identified. Referenced application/runtime projects were not separately audited or executed. Main-paper reading is complete; exact site scripts and the Slurm update remain unavailable in this source.
- Human validation: **pending; AI-produced record**.

## Research question, design, and context

The study evaluates whether containerized MPI climate applications can preserve native performance on GAEA and describes the integration needed. It contrasts MPI retained inside the container (hybrid) with ABI-compatible, optimized host MPI libraries mounted into the container (bind), alongside native execution. Table I specifies three container stacks, host compiler versions and Cray MPICH 7.7.11; container compiler/netCDF versions differ from native ones, so comparisons are not a pure runtime-isolation experiment.

Small OSU allgather runs use 16 nodes × 32 ranks on a 20-node Haswell test system, reporting medians of five repetitions. Large runs use 450 nodes × 32 ranks on the 2,656-node Broadwell C4 system, with only one repetition owing to time limits. Both use Aries/Dragonfly networking and Lustre storage. Aquaplanet and ESM4 simulate January 1–31, measuring the simulation's main loop rather than initialization/finalization. ESM4 couples separate atmosphere/land and ocean/ice rank groups, with OpenMP only for atmosphere, across 30–105 nodes; timings average two or three runs. Aquaplanet repetition counts and numerical run-to-run variation are not supplied. Launch failures are troubleshooting observations without occurrence denominators.

## Extracted evidence

**Synthesis use.** This source provides configuration-specific measurements and troubleshooting evidence for host/container MPI compatibility, effective library selection and allocation/step interactions. It also preserves successful hybrid cases, unresolved hang causes, censored comparisons and differing stacks, so it supports conditional checks without a universal MPI or environment-export rule. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Host MPI selection changes observed performance | §V.A–B, pp.4–5, Figs.1–3, Table III | Bind configurations generally approach native timings; at 1,728 aquaplanet cores, native/hybrid/bind main-loop times are 283.91/572.44/302.46 seconds. | Workload, stack and message-size dependent; Fig.4 contains message sizes where Intel hybrid wins. | Measurement | Preparation and runtime environment (runtime compatibility) | Support; Qualification — measured configuration effects vary with stack, workload and message size |
| Large-scale failure censors comparison | §V.A, p.4 | GNU hybrid and GNU-container/host-Intel-bind runs complete only through 512-byte messages before timeout. | Setup overhead is hypothesized, not diagnosed; one large-scale repetition. | Observation/author hypothesis | Preparation and runtime environment (runtime compatibility) | Support; Unresolved — timeout is observed, but the proposed setup-overhead cause is not diagnosed |
| Required bindings exceed libmpi | §VI, pp.6–7 | Cray MPI dependencies also need mounting; manual discovery and compatible modules were necessary. | e4s-cl's discovery depended on unavailable wrapper names in this setting. | Operational observation | Preparation and runtime environment (runtime compatibility) | Support — operational evidence for transitive MPI dependencies |
| Heterogeneous launch semantics interact with MPI/version | §VI, p.7 | Host MPI hangs at MPI_Init under heterogeneous allocation but works with heterogeneous steps; an update on a similar test system resolves that host-MPI hang. GNU-container MPICH works only with the reported hetjob allocation; Intel MPI mishandles task distribution. | Exact Slurm versions/update and reproducer are not provided. A configuration pattern alone does not identify the faulty component. | Operational observation | Steps and lifecycle; Preparation and runtime environment (runtime compatibility); Effective submission semantics (valid resolution context) | Support; Qualification — allocation/step and version interactions do not identify a faulty user script |
| Environment isolation has a functional exception | §VI, p.7 | The site's usual export=NONE policy caused simple heterogeneous tests and ESM4 to hang; needed login-environment variables were unresolved. | A clean environment is a local reproducibility practice, not intrinsically erroneous. The report does not identify a minimal variable set. | Observation and unresolved cause | Preparation and runtime environment (runtime compatibility) | Support; Qualification; Unresolved — the local hang is reported, but the required variable set is unidentified |
| Search-path settings may not select the intended MPI | §VI, p.7 | Embedded RPATH prevented LD_LIBRARY_PATH from replacing the container MPI. Rebuilding with RUNPATH, preloading or direct dynamic-linker invocation worked in tested cases. | Each has scope/rebuild/fallback drawbacks; per-executable preload requires an appropriate dynamic linker version. | Operational observation | Preparation and runtime environment (runtime compatibility) | Support; Qualification — effective library precedence and workarounds have stated constraints |
| ESM4 bind execution is close to native | §V.C, p.6, Table V | Across the selected configurations, averaged main-loop timings are broadly similar. | Claimed natural variation is not quantified; hybrid ESM4 is excluded because it cannot run. | Measurement with qualification | Preparation and runtime environment (runtime compatibility) | Qualification — successful bind comparisons exclude failed hybrid execution and lack quantified variability |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Real climate codes and concrete Slurm issues, selected for GAEA requirements. | Strong conditional examples, no user-script defect prevalence. |
| Measurement and comparison | Native/hybrid/bind comparisons are informative but stacks differ; failed combinations and timing exclusions are explicit. | Attribute outcomes to full configurations, not containerization alone. |
| Dependence and uncertainty | Five small-run repetitions, one large run, two–three ESM4 runs; no dispersion intervals. | Do not generalize small performance differences or claimed scaling improvement from one outlier. |
| Transparency and reproducibility | Hardware/software and model configurations are described; exact scripts, Slurm versions and raw timings are missing. | Mechanisms are traceable, exact launch-failure reproduction remains incomplete. |
| Context and transferability | Cray MPI/PMI, heterogeneous jobs and ABI compatibility are central. | Transfer requires site/library/version evidence; not a blanket rule against environment isolation or hybrid MPI. |

## Implication for the Slurm review

- Supports cataloging effective MPI binding, transitive library dependencies, RPATH precedence, environment propagation and allocation/step semantics as conditional checks.
- Does not establish that all hybrid containers are slow, that export=NONE is wrong, or that script-only analysis can diagnose these hangs. A scheduler update changes one failure without a user-script correction.
- Information requirements: script plus resolved launch/environment settings, binary/library metadata, site/runtime versions, workload topology and execution evidence.
- Preserve counterexamples: some hybrid collective points outperform bind/native; some container runs outperform native; unquantified variability limits equivalence claims. The prose's small-run percentage descriptions should not replace the original timing tables.
- Follow-up references: Younge et al. 2017, Torrez et al. 2019 and e4s-cl for runtime integration; these are candidates, not completed reads.
- Include as **Direct empirical and troubleshooting evidence**; exact failure reproducers and human validation remain pending.
