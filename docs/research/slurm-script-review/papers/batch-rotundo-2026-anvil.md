# Anvil: executable verification of LLM-generated HPC operational artifacts

## Identity and relevance

- Author, year, status: Antonio Rotundo, 2026; unpublished author-hosted preliminary manuscript dated 20 September 2026. The repository describes the manuscript as not posted elsewhere. This is substantive grey literature, not peer-reviewed evidence.
- Primary source: [author PDF](https://github.com/antoniorotundo2/anvil/blob/07cf8a4d89e25a0ffa7a0cb13e1324c52c7949b3/paper/anvil.pdf); no DOI/arXiv identifier found.
- Edition: PDF at commit `07cf8a4d89e25a0ffa7a0cb13e1324c52c7949b3`, retrieved 3 October 2026; `/private/tmp/icpe-slr-corpus/batch/anvil.pdf`.
- Reader/lane: review_batch_configuration, AI; batch-job configuration.
- Relevance: **Direct**. Checks Slurm script syntax, submission, effective resources and execution, with a benchmark of generated and repaired scripts.
- Study family: repository manuscript, benchmark and leaderboard are one study; do not count them separately.

## Full-reading receipt

- Read all **8 pages**, consecutively in untruncated ranges **1–3, 4–6, 7–8**, including sections 1–8, all ten references, three tables and two figures. No appendix is present.
- Rendered and inspected pages 4–6, covering every result table and figure. Text extraction preserved the remaining prose/code sufficiently for reading.
- Beyond-abstract observations: the verifier resolves omitted directives against scheduler defaults (p.3); executor-sensitive tasks reveal memory-limit effects absent from the main benchmark (pp.5–6); the measurement-fault section reports previously permissive walltime and memory checks (p.7).
- Read the repository publication-status description, but did not inspect the full implementation, per-sample records or linked benchmark artifacts. No experiments were reproduced. Main-paper reading is complete; artifact validation is not.
- Human validation: **pending**; this record was produced by an AI reader.

## Research question, design, and context

The study asks how to evaluate LLM-generated HPC operational scripts with executable, task-specific checks. Eight authored generation tasks are accompanied by machine-readable specifications. Forty-four repair tasks are produced by mechanically injecting seven fault types into canonical scripts; only variants that fail verification are retained (pp.2–3). These are constructed tasks, not a random sample of production scripts.

Five locally run models from three families, approximately 1.5–12B parameters, are evaluated with three seeds and five samples per task; most runs use four-bit quantization on an RTX 3060. A separate 1.5B full-precision comparison is provided. Tables report pass@1 and half the seed range, explicitly not confidence intervals. The reference scheduler has a declared four-node, 16-core, one-GPU-per-node topology inside a container with a running Slurm controller (pp.3–4). Bash execution and submission through Slurm are compared using the same generated artifacts. A second, deliberately execution-sensitive set contains two generation and ten repair tasks. Retrieval ablations and a GNU/uutils probe examine additional influences. Exact generalization to physical multi-node applications is not established.

## Extracted evidence

**Synthesis use.** Anvil contributes executable-validation methods and oracle-audit lessons, including effective defaults, memory enforcement and time/resource checks. Its constructed tasks and repaired verifier faults inform evaluation design; they do not measure production script-defect occurrence, and the main-set and execution-sensitive results retain their different scopes. These assignments recode the existing extraction; human validation remains pending.

| Claim/practice | Locator | Source-supported finding | Conditions, exceptions, uncertainty | Evidence kind | Family assignment | Evidence role |
| --- | --- | --- | --- | --- | --- | --- |
| Layered checking | §4, pp.2–3 | The verifier separates shell syntax/directive placement, submission, execution, resource fit and destructive-pattern checks; strict success requires the designated levels. | Scheduler-capability skips and unjudgeable artifacts have different handling; this is a task-specific oracle, not a complete safety proof. | Method | Effective submission semantics (resolution mechanism) | Method — task-specific layered verification rather than an occurrence study |
| Resolve defaults | §4, p.3 | An earlier requirement for an explicit node directive falsely rejected a serial script whose effective node count was one. | Default values depend on scheduler/site configuration; absence alone is not a defect. | Author-reported correction | Effective submission semantics (valid resolution context) | Method; Qualification — a corrected oracle rejection illustrates a valid omitted directive |
| Syntax does not determine suitability | Table 1, p.4 | Qwen2.5-Coder-7B has generation syntax pass@1 of 1.000, but strict pass@1 of .667 in both executor rows. | Eight authored generation tasks; the displayed uncertainty is the half-range of three seeds. | Measurement | Not assigned | Method; Qualification — separates syntax from task-specific strict success |
| Execution can be decisive | §5.2, pp.4–6, Table 3 | In the execution-sensitive set, 288/900 artifact comparisons changed verdict; 356/394 stopped jobs were classified as out-of-memory. For one model's 30 generation samples, functional success was 29/30 under Bash and 0/30 under Slurm. | The tasks deliberately require payload execution and memory enforcement. These denominators describe different comparisons; neither estimates production prevalence. Boundary-sensitive classifications varied on reruns. | Measurement | Capacity and scaling; Effective submission semantics (valid resolution context) | Method; Qualification — constructed enforcement-sensitive tasks test the evaluation environment |
| Main-set executor differences are smaller | §5.2, pp.4–5 | Four models together had one changed strict verdict in 3,120 comparisons; the fifth had six in 3,900. | Thirty-two functional outcomes for the fifth model changed, but not all became strict successes. Main and execution-sensitive sets must remain separate. | Measurement | Not assigned | Method; Qualification — executor effects depend on the authored task set |
| Verifier faults alter scores | §6, p.7 | A wrong physical topology rejected three of eight canonical tasks. An overly permissive walltime check affected 123/2,421 previously passing artifacts; a memory check affected 30/2,298. | Counts come from successive corrected benchmark states, not independent populations. Audits are author-reported and unreplicated. | Observation | Time requests; Capacity and scaling; Effective submission semantics (resolution mechanism) | Method; Qualification — corrected benchmark-oracle faults are not current script faults |
| Toolchain probes need end-to-end interpretation | §5.4, p.6 | GNU/uutils agreed on 91/101 probes, but all 45 generated samples in the downstream exercise failed earlier. | The experiment does not demonstrate that a model's task success depends on those toolchain differences. | Measurement and qualification | Preparation and runtime environment (runtime compatibility) | Method; Qualification — probe differences were not shown to cause downstream task failure |

## Appraisal

| Domain | Judgment and supporting reason | Consequence for use |
| --- | --- | --- |
| Sampling and relevance | Directly relevant artifact and checks, but only eight authored generation tasks and mechanically related repairs. | Useful benchmark precedent; no estimate of ordinary user mistakes. |
| Measurement and comparison | Same-artifact executor comparison is informative; several oracle corrections and remaining memory-boundary variability are disclosed. | Preserve corrected values and audit history; do not treat the verifier as ground truth without independent checks. |
| Dependence and uncertainty | Samples share prompts, canonical scripts, models and one reference cluster; three-seed ranges are not inferential intervals. | Small score differences cannot support robust model rankings. |
| Transparency and reproducibility | Code, canonical artifacts, task specifications, manifests and outputs are linked; manuscript version is identifiable. They were not audited here. | Reproduction is possible in principle, not verified by this review. |
| Context and transferability | One authored English prompt style, one synthetic topology, limited quantization comparison; author notes runtime races and disables one model's default reasoning for budget reasons. | Transfer to production sites, larger models and arbitrary workflows remains uncertain. |

## Implication for the Slurm review

- **Supported contribution:** a close prior-art executable validator and concrete oracle-design lessons: evaluate effective requests, enforce lower and upper requirements where task intent demands equality, and test the scheduler environment with canonical canaries.
- **Not established:** a universal static checker, complete safety, defect prevalence, performance waste, or validated superiority over existing script generators/checkers. The paper's broad novelty language is not adopted.
- **Information requirement:** script text plus resolved defaults, site capabilities, explicit workload intent and runtime evidence. The paper's wording about directives without defaults must not become a universal Slurm rule.
- **Qualifications:** syntax, submission, functional execution and strict success are distinct; missing directives may be valid; most main-set executor comparisons did not change strict outcomes.
- **Follow-up discovery:** Shao, Kurth and Zhao, *NERSC Job Script Generator*, DOI `10.1109/HUST56722.2022.00010`; HPC user-support studies cited in references 1, 6 and 10 may contain generated-script evaluation. These references have not been read through this paper.
- **Decision:** include as Direct, clearly labelled an unreviewed manuscript. Independent artifact checking and human validation remain pending.
