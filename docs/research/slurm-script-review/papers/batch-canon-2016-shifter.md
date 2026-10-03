# Shifter: Containers for HPC

## Identity and relevance

- Richard Shane Canon and Doug Jacobsen; Cray User Group 2016 proceedings paper. No DOI found.
- [Primary proceedings PDF](https://cug.org/proceedings/cug2016_proceedings.orig/includes/files/pap103.pdf), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/canon-2016-shifter.pdf`.
- Reader: review_batch_configuration (AI), batch-job configuration lane.
- **Direct runtime/configuration mechanism evidence:** Slurm/workload-manager integration, user/site environment merging, mounts, writable scratch and site-dependent MPI libraries.
- Evolves the 2015 *Contain This, Unleashing Docker for HPC* prototype. Historical prototype and later implementations are one tool family; measurements should be attributed to the reported version.

## Full-reading receipt

- All **8 pages** read in untruncated consecutive ranges **1–3, 4–6, 7–8**: sections I–VI, acknowledgements, all nine references, three figures and two tables. No appendix.
- Rendered pp.2–3 and 5–6 to inspect architecture diagrams and benchmarks. Figure 3's title says **4,800 MPI ranks**, while its adjacent prose says 4,800 nodes; that discrepancy is retained below.
- Specific observations: resource enforcement is delegated to the workload manager (p.3); private namespaces allow different images within one batch job (p.4); system-library volume mounts trade image self-containment for easier upgrades (p.7).
- Linked Pynamic scripts and source were not audited, and no benchmarks were rerun. Main manuscript coverage is complete; supplementary implementation/data verification and human validation are **pending**. AI-produced record.

## Research question, design, and context

The paper describes a production container runtime tailored to shared HPC systems and illustrates selected startup/storage benefits. An image gateway converts registry/local images to shared-filesystem formats; the runtime constructs a filesystem view combining user images and site policy. Workload-manager integration prepares a shared per-node image, while process launch can create a private image when necessary. Unlike a self-contained scheduler, Shifter leaves resource limits to Slurm/other workload managers.

Performance illustrations use Pynamic and small-write dd workloads. Pynamic is compared on Lustre scratch, GPFS accessed through DVS, DataWarp, RAM-backed storage and Shifter across NERSC's Edison and first-phase Cori. Table I specifies 495 shared objects, 215 utility files and additional code-generation parameters. Figure 3 reports medians but provides no repetition count or dispersion; node/rank wording conflicts. The dd experiment writes 10,485,760 blocks of 512 bytes, approximately 5.4 GB, with node/thread combinations from 1/1 to 20/80. Table II reports average bandwidth without a repetition count. Production examples include PSANA, LHC software, LSST simulations and Spark; their productivity statements are anecdotes, not controlled user studies. Exact runtime and scheduler revisions are not supplied.

## Extracted evidence

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind |
| --- | --- | --- | --- | --- |
| Runtime merges site and image configuration | §III.D, pp.3–4 | Site files/mounts and user mounts form the execution filesystem; launch combines external, image and site environment settings. Resource limits remain with the workload manager. | Image contents alone do not fully specify execution. Mechanism, not measured configuration accuracy. | Architecture |
| Multiple images can be legitimate in one job | §III.D, p.4 | A private namespace is created when a shared image is missing or mismatches the requested one. | Shared prepared images can reduce repeated setup; the paper does not quantify the tradeoff. | Mechanism |
| Library lookup and storage shape startup cost | §IV.A, pp.4–5, Fig.3 | Shifter's mounted image and loader cache improve the displayed Pynamic startup/import/visit timings relative to several storage configurations. | Several optimizations change together; no isolated cache ablation. Figure reports 4,800 ranks, whereas prose says nodes. | Measurement/author explanation |
| Writable scratch can improve small-write behavior | §IV.B, pp.5–6, Table II | For the 1-node/1-thread dd case, bandwidth is 83 MB/s on Lustre and 594 MB/s with Shifter; other shown pairs also favor Shifter. | Selected tiny-write workload, averages without uncertainty; not general application or durable-I/O throughput. | Measurement |
| Node-local alternatives consume resources | §IV.B, p.5 | RAM-backed scratch avoids some remote-filesystem behavior but consumes memory unavailable to the application and needs staging. | Configuration choice depends on workload and capacity; no universal storage rule. | Explanation |
| Host-library binding trades portability and provenance | §V.B, pp.6–7 | System-specific dependencies can be placed in rebuilt images, inherited from maintained base images, or mounted at runtime. | Volume mounting avoids some rebuilds but moves effective environment details outside the image; base-image obsolescence detection is not implemented here. | Design alternatives/limitations |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Runtime integration is direct; benchmark and application examples are selected. | Prior-art and conditional performance evidence, not defect prevalence. |
| Measurement and comparison | Useful storage alternatives, but cache, packaging and filesystem behavior are bundled; rank/node description conflicts. | Do not isolate a causal speedup for any one script setting or repeat the 4,800-node claim. |
| Dependence and uncertainty | Repetition counts/dispersion are absent; medians and averages are used for different experiments. | Avoid statistical equivalence or robust general speedup claims. |
| Transparency and reproducibility | Architecture, dd command and Pynamic parameters/scripts are supplied; exact software versions and raw runs absent. | Partially reproducible design, not verified by this review. |
| Context and transferability | Diskless Cray systems, Lustre metadata behavior and site integration are central. | Applies conditionally; historical Docker security descriptions are not contemporary universal facts. |

## Implication for the Slurm review

- Supports separating container image selection from effective environment, mounts, scheduler enforcement and storage behavior. It is established prior art for scheduler-integrated container execution and per-job configuration.
- Does not establish a script validator, resource waste prevalence, general performance superiority or a complete security proof. Productivity and large-image use cases lack systematic evaluation.
- Information requirements: script and runtime settings, site mount/environment policy, image contents and external library versions, plus workload/storage measurements.
- Preserve qualifications: runtime-mounted libraries weaken image-only provenance; RAM scratch consumes allocation memory; multi-image jobs can be intentional. Figure 3's ranks/nodes discrepancy needs clarification before quantitative scale reuse.
- Follow-up discovery: 2015 predecessor and PSANA software paper; benchmark repository for a possible replication. These are not counted as read here.
- Include as **Direct runtime prior art with limited empirical performance evidence**. Human validation and exact benchmark-scale reconciliation remain pending.
