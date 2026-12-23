# Commands by task

Start with the question you need answered. Commands in adjacent families often
look similar because they examine the same spec, but they produce different
evidence.

## Which command answers my question?

| Your question | Command | Evidence produced | What it does not prove |
| --- | --- | --- | --- |
| Is this legal hpc-compose YAML? | `validate` | Parser and semantic validation result | That the request is wise for this site |
| Is it valid but operationally risky? | `lint` | Stable `HPC...` findings and optional reviewed fixes | That login/compute nodes provide the environment |
| What values will the spec use? | `config` / `config --variables` | Effective YAML / referenced interpolation variables and their sources | That referenced host paths exist |
| Which settings and paths were selected? | `context` | Settings file, profile, resolved paths, and value sources | That the submission environment is ready |
| What execution would be planned? | `plan` | Service order, allocation shape, runtime plan, optional safe hints | That runtime tools or paths exist |
| What are the normalized topology and mounts? | `inspect` | Normalized services, placement, mounts, argv, and dependency views | Post-run utilization or scheduler status |
| Where did this generated script line come from? | `render --annotate` / `explain` | Script preview and field-to-line provenance | That the script was submitted or succeeded |
| Is the environment ready? | `preflight` / `doctor` (`cluster-report`, `readiness`, `phases`, `mpi-smoke`, `fabric-smoke`) | Backend, Slurm, storage, profile, readiness, phase regex, MPI, or fabric evidence | Application correctness; active probes may need an allocation |
| Does the finite workflow work end to end? | `test --local` / `test --submit` | Service start, readiness, completion, and assertion result | Long-run performance or convergence |
| Why did the tracked run fail? | `debug` | Scheduler, batch log, service state, log tails, and next-command evidence | A generic classification of arbitrary application logs |
| What changed between runs or across recent experiments? | `diff` (`--jobs`, `--against-spec`) / `jobs trends` | Pairwise/matrix diffs or chronological trend ledger with sparklines and config deltas | Live cluster state beyond tracked snapshots |
| How do I package a run for publication or offline replay? | `jobs export` / `--archive-root` | Publish-safe pseudonymized bundle + `SHA256SUMS` + offline replay | Live Slurm execution |
| How do I manage remote SSH sessions or sign cached images? | `remote login`/`status`/`logout` / `cache sign` | ControlMaster session state or detached container image signatures | Submitting jobs or modifying Slurm state |

## Static authoring

`validate`, `lint`, `plan`, ordinary `inspect`, `config`, `schema`, `render`,
and `explain` can answer authoring questions before submission. Add global
`--offline` when an automation or agent must fail rather than contact SSH or
Slurm.

The progression is intentional:

```text
YAML shape ─► policy risk ─► execution plan ─► normalized details ─► script provenance
 validate       lint            plan              inspect            render/explain
```

Use JSON output for automation and inspect the corresponding output schema
before depending on fields. Avoid unredacted `--show-values`, `plan --verbose`,
or full scripts in shared logs and conversations.

`plan --explain` adds operational hints to the plan. The separate `explain`
command answers a different question: which YAML field produced a script line.
`config` shows effective YAML, while `inspect --verbose` shows the derived
execution model, including argument boundaries and resolved mounts.

## Environment readiness

`preflight` checks the selected spec against the current submission host and an
optional advisory cluster profile. Ordinary strict preflight does not allocate
compute resources. `preflight --fs-probes`, `doctor mpi-smoke --submit`, and
`doctor fabric-smoke --submit` do submit work and consume quota; the render-only
doctor forms do not.

`doctor cluster-report` records a best-effort capability snapshot (and `--diff` / `--check` compare live capabilities against a checked-in profile without writing). It does not grant access, provision storage, load modules, or guarantee that a volatile partition remains unchanged.

## Execution and finite tests

- `up` is the normal prepare, render, submit, track, and watch path.
- `test --submit` spends a finite Slurm allocation to check behavior.
- `test --preemption` additionally signals and requeues a deliberately prepared
  resume contract.
- `alloc`, `run`, `shell` (both standalone `--image` and sibling `--service [--remote]`), and `notebook` are interactive or one-off runtime paths with their own quota lifetime. `notebook promote` statically turns a tracked notebook session into a batch compose spec without submitting anything.

Dry-run and offline behavior do not authorize the corresponding real command.
Read [CLI commands](cli-reference.md) for exact flags and the generated
agent command-safety page for authorization tiers.

## Tracked operations and recovery

After submission, use the least expensive evidence first:

1. `status` (or `jobs list --lineage` and `prompt` for a local shell status segment) for scheduler, lineage, and service summary.
2. `logs --lines <N>` for a bounded tail, or `events` for the structured lifecycle timeline.
3. `status --verify` for contradictions across tracked evidence.
4. `debug` for a joined failure report and next command.
5. `stats --summary`, `diff`, `jobs trends`, `reach`, `pull`, `artifacts`, and `jobs export --out <DIR>` (plus `--archive-root <DIR>` for read-only offline replay) when telemetry, tunnels, transfers, or publish-safe bundles are needed.

`restart`, `cancel` (including `--graceful`), `down` (including `--graceful`), `clean`, cache pruning, and workspace release mutate, signal, or delete state. Their read-only previews or list commands are separate decisions from executing the mutation.

## Related Docs

- [CLI commands](cli-reference.md)
- [Your first cluster job](quickstart.md)
- [How it works](execution-model.md)
- [Production checklist](production-readiness.md)
- [Monitoring and reports](runtime-observability.md)
