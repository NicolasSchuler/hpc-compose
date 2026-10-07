# Containers Everywhere: Towards a Fully Containerized HPC Platform

## Identity and relevance

- Dan Fulton, Laurie Stephey, R. Shane Canon, Brandon Cook and Adam Lavely; Cray User Group 2023 proceedings paper. No DOI found.
- [Primary proceedings PDF](https://cug.org/proceedings/cug2023_proceedings/includes/files/pap145s2-file1.pdf), retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/fulton-2023-containers-everywhere.pdf`.
- Reader/lane: review_batch_configuration (AI), batch-job configuration.
- **Direct design/requirements evidence:** scheduler commands from containerized environments, batch-environment inheritance, multi-container debugging and explicit runtime configuration.
- The indexed presentation title differs from the PDF's title above; the PDF governs this record. Companion slides are not a separate study. Shifter and Podman-HPC are related implementation families, not independent confirmation of this proposed architecture.

## Full-reading receipt

- All **10 pages** read consecutively in untruncated ranges **1–3, 4–6, 7–8, 9–10**: sections I–V, seventeen use cases, acknowledgements and all eighteen references. No appendices.
- Both architecture figures and both roadmap tables visually inspected on rendered pp.4, 6, 7 and 10. All command examples read. A filename-padding error briefly interrupted image loading; the correct images were then opened.
- Specific observations: minimal functionality and later aspirations are separated in Table II (p.10); scheduler access depends on the authentication perimeter (p.6); attaching a separate tracing container needs namespace/capability configuration beyond tracing a child inside one container (p.8).
- Companion slides, code repositories and command examples were not independently executed or audited. Full main-paper reading complete. Human validation **pending; AI-produced record**.

## Research question, design, and context

The paper proposes a fully containerized HPC experience while preserving existing user workflows. It identifies four stakeholder roles, seventeen use cases and staged milestones from minimum functionality to a broader service ecosystem. The implementation discussion mixes existing components, command demonstrations, operational observations and proposed services. It is explicitly a roadmap and set of thought experiments, not an implemented-system benchmark or empirical user study.

NERSC provides the operational context: Shifter and Podman-HPC, containerized infrastructure on Perlmutter, and potential Slurm/container orchestration integration. The one usage count reports 857 unique Shifter users among 5,292 users running batch jobs in 2022 (p.2); extraction details and other container usage are not given. Initial Slurm 23.02 testing is acknowledged (p.9), but no systematic test matrix or measured outcomes are supplied. Proposed sessions encompass image choice, mounts, network access, environment variables and injected libraries. Repetitions, performance metrics, uncertainty and controlled baselines are not applicable to most claims. Existing bare-metal workflows are the qualitative functional-parity reference.

## Extracted evidence

**Synthesis use.** The roadmap contributes container-session requirements and historical integration observations, with qualifications about authentication, namespace access and collaboration. Adoption counts and proposed inheritance/automation remain background; tracing examples inform evaluation setup without demonstrating a deployed universal environment or a defect-prevention benefit. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Container adoption is already material at one site | §II.B, p.2 | The authors report 857 Shifter users among 5,292 batch users in 2022. | User-level count, not jobs or defective scripts; excludes unreported container mechanisms and gives no sampling method. | Descriptive observation | Not assigned | Background — a site-level adoption count without job or defect incidence |
| Effective sessions require more than an image | §III.B–C, p.5 | Proposed session definitions include volumes, network access, environment and accelerator/interconnect libraries; defaults could come from site templates. | Architecture proposal, not an evaluated declarative checker or deployed service. | Design proposal | Preparation and runtime environment (runtime compatibility) | Background — proposed session architecture rather than evaluated configuration accuracy |
| Scheduler access from containers is a separate integration concern | §III.F, p.6 | At that time NERSC Shifter/Podman-HPC users could not directly use Slurm commands because the required Munge authentication context was absent; a proxy sidecar was a workaround. | Site/runtime/version-specific. Early Slurm container support has stated multi-process/multi-container limits. | Operational observation/proposed alternatives | Preparation and runtime environment (runtime compatibility) | Support; Qualification — a historical authentication-context limitation depends on site and runtime |
| Login and batch contexts need explicit continuity | §III.F, pp.6–7 | The roadmap proposes inheriting the current session image when no batch image is specified. | This is a desired behavior, not a present guarantee or observed default. | Proposal | Preparation and runtime environment (runtime compatibility) | Background — proposed inheritance is not an observed scheduler default |
| Tracing scope changes required setup | §III.I, p.8 | In-container tracing of its application is illustrated without extra configuration for two runtimes; tracing from another container requires PID/network namespace sharing and additional capabilities in the example. | Commands are demonstrations, not a systematic compatibility/security evaluation. | Example/technical explanation | Preparation and runtime environment (runtime compatibility) | Method; Qualification — diagnostic demonstrations require different namespace/capability context |
| Isolation can obstruct legitimate collaboration | §IV.B, p.9 | User namespaces can obscure other users/groups and complicate shared-filesystem access; a solution remains to be developed. | Unresolved design issue, not a quantified incident rate. | Author limitation | Storage and staging; Preparation and runtime environment (runtime compatibility) | Support; Qualification — namespace isolation has a stated access tradeoff, without incident counts |
| Mature automation is future work | §IV–V, pp.9–10, Table II | Session proxying, composable-image tools, user-friendly debugging and Slurm/Kubernetes integration remain gaps or staged goals. | Roadmap labels must not be converted into implemented capabilities. | Proposal/limitation | Not assigned | Background; Qualification — roadmap gaps cannot serve as implemented capability evidence |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Concrete HPC configuration requirements but stakeholder/use-case selection is author-defined. | Useful prior-art requirements, not validated user-needs prevalence. |
| Measurement and comparison | One adoption count and illustrative commands; no controlled assessment of the full vision. | Do not claim productivity, security or reliability improvements were demonstrated. |
| Dependence and uncertainty | One institutional context; components and use cases overlap. No uncertainty estimates. | No quantitative effect synthesis. |
| Transparency and reproducibility | Explicit commands, diagrams, roadmap and linked projects; the complete proposed platform does not yet exist. | Reproducible illustrations are possible; full-system replication is not established. |
| Context and transferability | Authentication, rootless containers, libraries and namespace policy vary by runtime/site/version. | Preserve conditions when deriving catalog candidates. |

## Implication for the Slurm review

- Supports prior art for separating image construction, session definition and scheduler execution, and for treating authentication, namespace access, debugging and library injection as configuration dependencies.
- Does not establish a working universal platform, static-checker capability, configuration-error prevalence or measured benefit from declarative configuration. Proposed inherit-current-image behavior is not a Slurm rule.
- Information requirements: script and container-launch options, resolved image/session defaults, site authentication/mount policy, runtime namespace state and library compatibility.
- Preserve qualifying evidence: expert-friendly mechanisms exist before novice-friendly automation; isolation has collaboration costs; advanced scheduler/orchestrator integration is unresolved. Historical limitations require current version checks before reuse as facts.
- Follow-up references: *Scaling Podman on Perlmutter* (2022), original Shifter work and *HPC Container Runtimes have Minimal or No Performance Impact* (2019). Cited performance claims were not independently read through this paper.
- Include as **Direct requirements/design evidence**, separated from empirical configuration studies. Human validation and implementation-specific verification remain pending.
