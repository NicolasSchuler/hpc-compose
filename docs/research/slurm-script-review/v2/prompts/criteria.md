# Shared criteria for all v2 review agents

Source of truth: `docs/research/slurm-script-review/v2/protocol.md`, Sections 5–6. This file is a compact restatement for agents.

## Scope

A **job-script anti-pattern** is a recurring construct or omission in a batch job script or its submission configuration that, under stated conditions, causes or risks negative consequences, and for which a better alternative exists. A job script consists of directives (`#SBATCH`, `#PBS`), resource requests, launcher calls (`srun`, `mpirun`, `torchrun`), environment setup, control flow and data handling. The submission configuration covers command-line options and `SBATCH_*` environment variables.

## White-literature eligibility

**Include (I1)** when the source identifies, describes, measures, detects or prevents a specific **user-controlled practice in batch job scripts or submission configuration**. Other batch systems count when the practice transfers to Slurm. Measured consequences or prevalence of such a practice also count: request over- or under-sizing, walltime over-estimation, binding or launch effects tied to launch options, idle allocations attributed to job configuration, failures caused by scripts. I2 requires a substantive paper, report, thesis or preprint. I3 requires an English full text.

**Exclude:**

- **E1:** scheduler-algorithm design with no evidence about user practice. A paper that only uses user estimates as an input to a new scheduler is E1. A paper that reports *how users set* requests, or what those settings cost, is not.
- **E2:** application-code performance with no link to job configuration.
- **E3:** site administration only (`slurm.conf`, plugins) with no implication for user scripts.
- **E4:** general HPC usage or system descriptions with no practice-level finding.
- **E5:** a shorter or earlier version of another included report.
- **E6:** no obtainable full text.
- **E7:** a method or transfer study on other artifacts (Docker, IaC, CI, build scripts). These go to related work, not the primary set.

## Codes

**Element (where):**

- **A:** directives and effective submission semantics
- **B:** resource-request sizing
- **C:** time request and checkpoint/restart
- **D:** launch and concurrency (ranks × threads, launchers)
- **E:** placement, binding and device visibility
- **F:** lifecycle and control flow (background steps, wait, readiness, traps, exit codes, cleanup)
- **G:** workflow structure and scheduler load (arrays, `sbatch` loops, dependencies, polling)
- **H:** software environment and preparation (modules, conda/pip, containers, compiling in jobs)
- **I:** storage and data movement
- **J:** script robustness and hygiene

**Consequence (what fails):**

- **F1:** job failure or incorrect or silently misconfigured execution
- **F2:** performance degradation
- **F3:** resource waste
- **F4:** harm to shared infrastructure
- **F5:** turnaround (queue) penalty
- **F6:** reproducibility or portability loss
- **F7:** robustness or maintainability loss
- **F8:** security, privacy or policy violation

**Evidence type:**

- `measured`: controlled comparison
- `observational`: field or production data
- `mechanism`: an explanation or official semantics
- `advice`: a recommendation without data
- `problem-report`: a user or operator reports it happening
- `tool-rule`: a checker implements it

**Stance:**

- `warns-against`
- `recommends` (the inverse practice)
- `reports-occurrence`
- `measures-effect`
- `counterexample`: the practice is fine or beneficial under some condition

## Relevance tier (full text)

- **A:** names or describes concrete script anti-patterns or detection rules.
- **B:** gives consequence, prevalence or mechanism evidence for a script practice.
- **C:** context only.
- **X:** exclude.

## Hard rules

- Quotes must be **verbatim** substrings of the supplied text, at most 60 words, and must not be paraphrased. A script checks them.
- Don't invent conditions, numbers or mechanisms that the source doesn't state. Write `"not stated"`.
- Every instance records `consequence_basis`. Use `"stated"` when the source itself names the consequence. Use `"inferred"` when you assigned the consequence code(s) from the described mechanism. Inferred codes are allowed but must be marked.
- Read the **entire** supplied file in sequential chunks before deciding. Record the number of lines read.
- Figures are not available, only text. If a claim depends on a figure, put it in `figure_dependent_claims`.
- Output JSON only, in the requested file. No prose reports.
