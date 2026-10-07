# Sarus Suite: Cloud-native Containers for HPC

## Identity and relevance

- Alberto Madonna, Matteo Chesi, Gwangmu Lee, Michele Brambilla, Fawzi Roberto Mohamed and Felipe A. Cruz; **arXiv preprint 2604.17064v1, 18 April 2026**. No separate publisher edition verified.
- [Primary versioned PDF](https://arxiv.org/pdf/2604.17064v1), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/madonna-2026-sarus-suite.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- **Direct:** declarative runtime definitions, shared interactive/batch validation, Slurm lifecycle integration, container-readiness coordination and runtime failure checks. Closely relevant tool prior art, with performance evaluation.
- Extends CSCS EDF/Sarus work. Enroot+Pyxis baseline includes the extensions from Cruz/Madonna (2024); these papers are a shared development family, not independent replications.

## Full-reading receipt

- All **26 pages** read consecutively **1–4, 5–8, 9–12, 13–16, 17–20, 21–23, 24–26**, without truncation: sections 1–9, acknowledgments, AI-assistance disclosure and all references. No appendices.
- All three listings, six figures and two tables covered. Figures/tables visually inspected on pp.4, 9 and 14–18, including Table 2's stage definitions and standard deviations.
- Specific observations: reserved annotations are consumed before Podman sees the configuration (p.10); cold acquisition is deliberately excluded from the startup experiment (p.19); the Ray pod example uses sarusctl rather than Skybox (p.21).
- [Configuration/build/script artifact repository](https://github.com/sarus-suite/cug26-artifacts) is referenced but not independently read or executed. No separate textual supplement is identified. Full main-paper read; **human validation pending; AI-produced record**.

## Research question, design, and context

The authors test whether an unchanged upstream Podman engine can support HPC when scheduler execution, image storage and host integration are separate components. EDFs express runtime intent; sarusctl and the Skybox SPANK plugin share parsing/configuration; Parallax prepares shared SquashFS images; CDI descriptions and OCI hooks inject site capabilities.

Experiments use Alps GH200 nodes, four GPUs/processes per node, Slingshot 11, CrayOS 24.8.0/Linux 5.14, HDD-backed Lustre, Podman 5.7.1 and Enroot 4.0.0/Pyxis 0.20.0. Host libfabric 1.22.0 and AWS OFI NCCL 1.17.2 provide network integration. The main baseline is the site's enhanced Enroot+Pyxis, not native execution. A deliberately unoptimized Podman variant retains minimum Sarus functionality needed to run; its repetitions are reduced at larger scale and treated as qualitative.

PyFR strong-scales a fixed Taylor–Green problem over 32–1,024 GPUs; SPH-EXA uses a fixed 2,144,660,433-particle problem, 25 steps and 64 OpenMP threads per rank over 8–256 GPUs. Megatron-LM benchmarks Llama 3 8B with mock data, global batch size 16 times GPU count and 25 iterations; throughput averages the final 20, excluding five warmups. Evaluation/checkpointing are disabled: this tests throughput, not convergence or model quality. Pynamic stresses 495 files over 8–512 nodes.

Main runtime comparisons use ten repeats, means and standard deviations. Distributed variants are interleaved on the same allocation; Pynamic instead uses distinct allocations and cache-dropping epilogs. Startup compares four prepared images on one node with ten repeats. No user-error sample, checker-accuracy study or controlled maintenance-cost study appears.

## Extracted evidence

**Synthesis use.** Sarus Suite supplies configuration-validation methods, explicit readiness and host-compatibility mechanisms, and scoped runtime/startup comparisons. The evidence preserves integration costs, combined treatments and prepared-image timing boundaries; its separate multi-container demonstration does not establish Slurm orchestration correctness or checker accuracy. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Exact section/page/table | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Share validated runtime definitions | §§4.1–4.2, pp.6–8; Listings 1–2 | EDF declares image, mounts, environment and requested integrations; sarusctl and Skybox share parsing/configuration logic. Expanded EDF is serialized into the job environment. | Site configuration resolves capabilities. Shorter configuration is demonstrated by listings, not a user-study outcome. | Direct declarative/validation prior art | Preparation and runtime environment (runtime compatibility); Effective submission semantics (resolution mechanism) | Method; Background — shared parsing and resolved definitions are validation architecture |
| Make startup readiness explicit | §4.2.1, pp.8–11; Figure 2 | Global task zero can provision the image; local task zero starts a helper container; other ranks wait and join namespaces before Slurm launches applications. | One-image/one-container-per-node model; detailed synchronization corner cases deferred to source. | Implemented mechanism | Steps and lifecycle; Preparation and runtime environment (preparation location and repetition) | Support; Qualification — described provisioning/barrier mechanism under a constrained container model |
| Detect runtime preparation failures | §4.2.1, pp.10–11 | Checks cover invalid/missing EDFs, site configuration, acquisition/migration, startup and namespace attachment. | No injected-fault benchmark or accuracy/coverage measurement. | Described validation mechanism | Steps and lifecycle; Preparation and runtime environment (preparation location and repetition); Preparation and runtime environment (runtime compatibility) | Method — described checks without an injected-fault or coverage evaluation |
| Resolve host capabilities at launch | §§4.3–4.4, pp.11–13 | Hooks modify mounts/environment and perform ABI-aware library replacement; image ownership is remapped only in the mounted view. | Effective execution includes host libraries and policies; rootless execution deliberately shares several host namespaces. | Mechanism, not security evaluation | Preparation and runtime environment (runtime compatibility) | Support; Qualification — site hooks and ABI-aware replacement depend on host policies and interfaces |
| Match selected production-runtime performance | §§5.2–5.5, pp.15–17; Figures 3–6 | Main runtimes closely track one another for the selected HPC, training-throughput and metadata workloads. | Unoptimized Podman lacks SPH-EXA results because initialization stalled without direct Slingshot access. Differences between variants combine multiple mechanisms. | Repeated comparison and failure observation | Preparation and runtime environment (runtime compatibility); Storage and staging | Support; Qualification — scoped comparisons and an initialization failure combine multiple mechanisms |
| Startup advantage is scoped to prepared images | §6, pp.18–20; Table 2 | Mean total per-node startup is 1.032 versus 2.544 seconds for Ubuntu and 9.739 versus 11.338 for Megatron-LM, Sarus versus Enroot. Reported ratios range 1.16–2.47. | Single-node, warm image store; excludes registry transfer/conversion and multi-node contention. SDs, not confidence intervals. | Measurement | Preparation and runtime environment (preparation location and repetition); Storage and staging | Support; Qualification — measured warm-store startup excludes cold acquisition and multi-node contention |
| Integration has a real cost | §6, pp.19–20; Table 2 | PyFR startup rises from 1.750 seconds without extensions to 5.170 with GPU/network integrations. | Script-versus-compiled implementation is proposed as a possible cause of runtime differences, explicitly not isolated. | Measurement and qualified explanation | Preparation and runtime environment (runtime compatibility) | Support; Qualification — measured integration overhead does not isolate its proposed implementation cause |
| Multi-container demo has a separate launch path | §7, pp.20–22; Listing 3 | A Kubernetes-style Ray pod uses initialization, shared ephemeral storage and persistent output through sarusctl/podman kube. | Listing is a conceptual sketch; it is explicitly not launched through Slurm-integrated Skybox. No performance evaluation of this demo. | Capability demonstration | Steps and lifecycle; Storage and staging | Background; Qualification — an unevaluated conceptual demo uses a separate non-Skybox path |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Strongly relevant mechanisms; four selected workloads on one hardware class. Other deployments are mentioned without equivalent evaluation. | Direct prior art and conditional performance evidence, not broad production reliability. |
| Measurement and comparison | Matched production baseline and explicit warm/cold boundary. Unoptimized variant changes multiple features and has fewer repeats. | No clean attribution to each hook/storage/scheduler component; no native equivalence test here. |
| Dependence and uncertainty | Repeats/interleaving/cache policy explained; standard deviations shown. Same allocations induce dependence. | Preserve pairing and cache conditions; do not turn mean similarity into formal equivalence. |
| Transparency and reproducibility | Versions, workloads, phase timing and public artifacts given; source/artifacts not independently audited. | Good reproduction starting point; result verification remains pending. |
| Context and transferability | Rootless namespace choices, site hooks, shared storage and prepared artifacts are central. | Do not assume full isolation, cold-start advantage or identical behavior across sites. |

## Implication for the Slurm review

- Supports direct prior art for reusable runtime specifications, shared preflight/batch semantics, readiness coordination and explicit failure checks. A new tool needs a narrower claim than declarative Slurm execution or validation alone.
- Does not establish fewer user errors, checker precision, end-to-end cold launch gains, trained-model quality or evaluated Slurm orchestration of the Ray pod example.
- Information requirements: rendered EDF, reserved/site annotations, image-store state, host ABI/device/network configuration, namespaces, Slurm task identity and runtime readiness.
- Preserve qualifications: prepared-image startup and cold filesystem access are different experimental conditions; fewer repeated Podman measurements limit comparison; the multi-container demonstration follows a separate launch interface.
- Follow-up: Stephey et al. (2022), *Scaling Podman on Perlmutter*, DOI 10.1109/CANOPIE-HPC56864.2022.00008; listed artifact repository. Discovery pointers only here.
- Include as **Direct configuration/validation prior art with scoped performance evidence**. Preprint status, human validation and independent reproduction remain explicit.
