# Containers-first user environments on HPE Cray EX

## Identity and relevance

- Felipe A. Cruz and Alberto Madonna; Cray User Group 2024 proceedings paper. DOI not found.
- [Primary proceedings PDF](https://cug.org/proceedings/cug2024_proceedings/includes/files/pap107s2-file1.pdf), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/cug-2024-containers-first.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- **Direct:** declarative environment definitions integrate with Slurm through modified Pyxis/Enroot, including composition, site defaults and runtime hooks.
- Pathfinding implementation in the CSCS container-engine/Sarus family. It explicitly builds on Pyxis, Enroot and Sarus hooks; later family papers must not be treated as independent proof of the same claims.

## Full-reading receipt

- All **11 pages** read sequentially as **1–3, 4–6, 7–9, 10–11**, without truncation: sections I–VI, acknowledgements and all 31 references. No appendices.
- Figure 1 inspected visually on p.3. All nine code listings read; p.8 rendered to verify example syntax and inheritance layout. Listing 4 visibly includes an extra dollar sign after the SCRATCH expansion; examples were not executed, so their correctness is not certified.
- Specific observations: an EDF can be incomplete until composed with a base (p.9); sbatch-level selection constrains every subsequent step to that environment (p.5); a fuse-overlayfs version change addresses observed symlink hangs (p.7).
- Referenced tools and source modifications were not independently audited; no separate raw-results supplement is presented. Complete main-paper read; human validation **pending; AI-produced record**.

## Research question, design, and context

The work proposes and implements a container-centered user environment at CSCS, aiming to retain familiar scheduler commands while centralizing environment configuration. The Environment Definition File (EDF), encoded in TOML, specifies images, optional build recipes, inheritance, mounts, working directory, environment changes and annotations controlling hooks. A modified Slurm SPANK plugin translates EDF settings to an extended Enroot runtime. Site hooks provide network, GPU, MPI, PMIx, scheduler and SSH capabilities.

This is an architecture/deployment paper with examples from early-access users and staff, not a comparative evaluation. The reported HPE Cray EX setting uses Slingshot 11 and a ClusterStor Lustre filesystem. Specific choices include squashfuse_ll 0.5.1 and fuse-overlayfs 1.13 instead of problematic 1.1.0. No node count, user cohort, job sample, usability protocol, timed baseline, repetition count or uncertainty estimate is supplied. Use cases cover FourCastNet training, remote VS Code debugging, system defaults and on-cluster image customization. These show configuration expressiveness, not measured productivity, reproducibility or failure reduction.

## Extracted evidence

**Synthesis use.** This architecture supplies mechanisms for resolving composed environments, batch/step execution context and host/container compatibility, with one reported runtime-version hang. Intentional shared temporary paths and integrated image preparation qualify simplistic script checks; the design examples do not measure performance, usability or defect reduction. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Declarative composition replaces repeated launch options | §III.A, p.4, Listing 1 | EDFs support ordered base-environment imports, paths, variable expansion, image/build choices, mounts, working directory and hooks. | Listing 1 is explicitly illustrative, not a real use case. A partial definition can be valid only after composition. | Mechanism | Effective submission semantics (resolution mechanism); Preparation and runtime environment (runtime compatibility) | Background; Qualification — composition is configuration architecture, and partial definitions can be valid |
| Resolve environment identity in context | §III.B–C, pp.4–5 | Slurm commands accept an environment option resolved through user and system search paths. | Same short name can depend on search paths and site definitions; no conflict/error study is reported. | Mechanism; review information inference | Effective submission semantics (resolution mechanism); Preparation and runtime environment (runtime compatibility) | Support; Qualification — search paths determine identity without an evaluated conflict rate |
| Batch-level selection changes execution context | §III.C, p.5, Listing 2 | Selecting an EDF through sbatch puts the entire script in the container, requiring Slurm commands inside it. | This implementation cannot switch environments for later steps in that mode; per-srun selection is the documented alternative. | Mechanism/limitation | Steps and lifecycle; Preparation and runtime environment (runtime compatibility); Effective submission semantics (valid resolution context) | Support; Qualification — documented batch/step mode constraints require contextual interpretation |
| Hooks mediate host/container compatibility | §III.D, pp.5–6 | Hooks expose Slurm, Slingshot libfabric, GPU support, CUDA-matched NCCL plugins, MPI replacement and PMIx state. | MPI replacement requires ABI compatibility; transparent execution still depends on site-maintained interfaces. | Mechanism | Preparation and runtime environment (runtime compatibility) | Support; Qualification — site hooks supply capabilities subject to interface and ABI constraints |
| Runtime version can explain hangs | §IV, p.7 | The authors report that fuse-overlayfs 1.1.0 hung on particular symlink patterns and deploy 1.13 instead. | Pattern, reproducer and incident frequency are not given; not evidence of a script defect. | Operational observation | Preparation and runtime environment (runtime compatibility) | Support; Qualification — a historical runtime hang is reported without a script-defect denominator |
| Shared temporary paths can be intentional | §V.C, pp.8–9, Listings 6–7 | A system EDF mounts host /tmp so concurrent or successive containerized steps on a node can see consistent temporary contents. | Site-specific semantics and isolation policy; absence/presence alone does not prove incorrectness. | Mechanism/rationale | Storage and staging; Steps and lifecycle | Background; Qualification — shared temporary contents implement an intentional step-lifecycle choice |
| Image preparation is integrated with launch | §V.D, pp.9–10, Listings 8–9 | If a configured filesystem image is absent, its recipe is built and imported; Podman integration avoids an intermediate archive/extraction. | No invalidation policy or benchmark is established; missing-image build behavior is narrower than automatic rebuild on recipe change. | Mechanism | Preparation and runtime environment (preparation location and repetition) | Background; Qualification — missing-image preparation is described without invalidation or timing validation |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Strongly relevant Slurm/declarative mechanism; selected examples only. | Close prior art, no population-level claims. |
| Measurement and comparison | Benefits are argued through design and demonstrations, without quantitative comparison. | Do not call reduced startup time, learning effort or improved stability measured results. |
| Dependence and uncertainty | Use cases share one implementation/site; no repetitions or intervals. | Examples are not independent validation experiments. |
| Transparency and reproducibility | Detailed format, listings and tool versions; modifications and full evaluated deployment not independently inspected. | Sufficient for mechanism comparison, incomplete for exact reproduction. |
| Context and transferability | Slingshot/CUDA/site hooks, EDF search paths and inherited defaults matter. | Portable image does not imply identical effective runtime on every site. |

## Implication for the Slurm review

- Supports direct prior art for declarative Slurm container environments, composition, variable/path resolution, image building and site hooks. These features alone cannot ground a novelty claim for another configuration tool.
- Does not establish validator accuracy, defect prevalence, measurable usability gain or invariance across arbitrary system upgrades. The stability/reproducibility rhetoric exceeds the evaluated evidence.
- Information requirements: resolved EDF inheritance/search paths, script-level environment placement, image/build state, host ABI and hook configuration. The final execution context spans several artifacts.
- Preserve qualifications: an incomplete EDF may intentionally supply defaults; whole-batch containerization requires scheduler tools; per-step environment changes need the alternative invocation mode; mutable host dependencies remain explicit.
- Follow-up references: Sarus 2019, Slurm 2003 and the 2015 Shifter predecessor; Pyxis/Enroot documentation for version-specific behavior. Referenced sources are discovery pointers only here.
- Include as **Direct declarative-configuration prior art**, with one limited operational observation. Human and implementation validation remain pending.
