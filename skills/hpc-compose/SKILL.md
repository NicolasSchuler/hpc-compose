---
name: hpc-compose
description: Set up, author, migrate, validate, operate, and recover hpc-compose workflows for Slurm with Pyxis/Enroot, Apptainer, Singularity, or host runtimes. Use when an agent needs to inspect a repository, choose a shipped example, create or repair an hpc-compose spec, configure a cluster or shared cache, migrate Docker Compose or sbatch workflows, diagnose a tracked run, or prepare a safe first cluster submission without crossing authorization boundaries.
---

# hpc-compose

Build an evidence-backed, version-matched workflow and stop at the applicable authorization boundary.

## 1. Establish version and execution context

Before relying on command names or fields:

```bash
command -v hpc-compose
hpc-compose --version
uname -sm
pwd
```

Compare this skill's `VERSION` file with the installed CLI version. When they differ, use the installed binary's help and schemas for supported commands and fields. Check for a release-matched skill or policy before acting. Do not download or install anything without authorization.

Classify the current machine as one of: authoring workstation, Slurm login/submission host, active allocation, local Linux runtime host, or checked-in dev cluster. Then inspect the redacted context:

```bash
hpc-compose --offline context --format json
```

## 2. Apply the safety gate

Read [command-safety.md](references/command-safety.md) before invoking hpc-compose commands. It is generated from the versioned command policy.

- Tier 1 may run automatically only when the independent sensitive-output guard is satisfied.
- Tier 2 requires an explicitly scoped local write, unless the user's request already names that write.
- Tiers 3–5 always require explicit authorization for runtime/external mutation, quota, or destruction.
- Never treat `--yes`, a prior submission, or access to credentials as authorization.
- Never echo or ingest unredacted scripts, values, logs, or debug output.

## 3. Load only the applicable reference

- Read [authoring-migration.md](references/authoring-migration.md) for new specs, repository adaptation, Docker Compose/sbatch migration, topology, readiness, and the static repair loop.
- Read [cluster-setup.md](references/cluster-setup.md) for installation, execution context, site facts, profiles, shared storage, workspace provisioning, runtime backends, or remote submission.
- Read [operations-recovery.md](references/operations-recovery.md) for a tracked failure, observation, live restarts, artifacts, resume, preemption, publish-safe bundles, or cleanup.

For site-specific facts, check the published `/raw/*.md` site guides on the docs site; they reflect the latest published `main` snapshot, so always cross-check command syntax against the installed binary's `--help` and `--offline schema` if versions differ.

## 4. Gather repository evidence

Run the bounded evidence-only probe bundled with this skill when adapting an existing repository. Resolve `<skill-dir>` to this installed skill directory; do not expect the target repository to contain the probe:

```bash
python3 <skill-dir>/scripts/hpc_compose_repo_probe.py /path/to/repository
```

The JSON output contains confidence-labelled signals, evidence paths, scan limits and derived `workload_phrases`. It omits snippets and secret-file contents. Confirm material signals against the named files and match examples by entrypoints, topology and prerequisites.

The skill archive omits the example files. Use the `examples/` directory in an hpc-compose checkout or the published [examples guide](https://nicolasschuler.github.io/hpc-compose/raw/examples.md) and [full YAML files](https://nicolasschuler.github.io/hpc-compose/raw/example-source.md). The user's repository may have its own unrelated examples. If you cannot open the published examples, ask for a suitable file.

Preserve existing Docker Compose, sbatch, CI, and user files unless replacement is explicitly requested. Prefer a separate `compose.hpc.yaml` for migration.

## 5. Use machine-readable, redacted interfaces

Inspect a command's output schema before depending on fields:

```bash
hpc-compose --offline schema --output validate
hpc-compose --offline schema --output lint
hpc-compose --offline schema --output plan
hpc-compose --offline schema --output spec-inspect
```

Iterate on the smallest coherent spec change:

```bash
hpc-compose --offline validate -f compose.hpc.yaml --format json
hpc-compose --offline lint -f compose.hpc.yaml --format json
hpc-compose --offline plan -f compose.hpc.yaml --format json
hpc-compose --offline inspect -f compose.hpc.yaml --format json
hpc-compose --offline explain -f compose.hpc.yaml --format json
```

Do not use `plan --show-script`, `render` to stdout, `--show-values`, verbose planning, logs, or debug output in an agent context. If the user explicitly requests a script file, authorize the scoped write, create it owner-only, and do not read it back.

## 6. Stop and hand off

Check the exact flags against the policy before proceeding beyond static authoring. Stop when the required authorization is missing.

- `preflight` and `debug --preflight` can create the selected cache directory and write a temporary file. Obtain scoped permission for that path. All debug output remains sensitive.
- `debug --preflight --remote` can write on the login host and requires explicit approval for that external change. Even read-only `--remote` commands open SSH. Confirm before connecting to sites that use one-time passwords or two-factor authentication.
- `preflight --fs-probes` submits work and requires explicit quota approval. Check preparation, workload execution, workspace changes, submissions, cancellations and cleanup separately.

Report:

- observations and evidence paths;
- files changed and static JSON checks run;
- cluster facts still unverified;
- the next command and its authorization tier;
- whether no runtime, SSH, scheduler mutation, or destructive action was performed.
