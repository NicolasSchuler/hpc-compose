# Exit Codes

`hpc-compose` maps its failures onto a small, stable set of process exit codes so that scripts and CI can branch on *what* failed — an invalid spec, an unreachable cluster, or lint findings — without scraping stderr. The set is deliberately minimal: **every code is a contract and will not be repurposed.**

## The catalog

| Code | Meaning | Emitted when |
| --- | --- | --- |
| `0` | Success | The command completed successfully. |
| `1` | Generic failure | An unexpected error, local I/O failure, or an external tool reporting an error, with no more specific category. Also a few deliberate "check failed" results and a declined confirmation prompt; see [Code 1](#code-1--deliberate-gates). |
| `2` | Usage or validation error | An invalid flag or argument combination, or an invalid spec. |
| `3` | Preflight / environment not ready | `preflight` or `doctor` found blockers, a readiness check failed, or the cluster is unreachable. |
| `4` | Lint findings present | `lint` found findings that failed the gate. |
| `130` | Interrupted | You pressed Ctrl-C during a long-running phase. |
| *child* | Propagated child status | A direct-execution command's child process exited nonzero. |

Under `--format json`, a failing command also writes the exit code into a final JSON error object on stderr; see [JSON Output Stability](json-output-stability.md#errors-and-notices-on-stderr).

Codes `1`–`4` are what `hpc-compose` emits for its *own* failures; `130` follows the shell convention for a process stopped by Ctrl-C (`128 + SIGINT`). Direct-execution commands instead surface the status of a child process they ran on your behalf (see [Child process status](#child-process-status)).

## Which command produces which code

### Code 1 — deliberate gates

Most `1` exits are unexpected failures, but a few commands use it as a deliberate, scriptable "check failed" signal:

- `diff --against-spec --fail-on-change` exits `1` when the current compose file's effective config differs from the tracked run's recorded snapshot, and `0` when there is no drift — so `hpc-compose diff --against-spec --fail-on-change && hpc-compose up` submits only an unchanged spec.
- `doctor cluster-report --check` exits `1` when live cluster capabilities have drifted from the baseline cluster profile, and `0` when there is no non-volatile drift.
- `up` exits `1` when resume config drift is detected without `--allow-resume-changes`.
- Declining an interactive confirmation prompt exits `1`. When `cancel`, `down`, `clean`, `cache prune`, `workspace release`, or `up` (remote sync deletions) asks `Continue? [y/N]` and you answer anything other than `y` or `yes`, the command prints one `aborted: ...` line and changes nothing. A missing `--yes` in a non-interactive shell is different: it is a usage error and exits `2`.
- `explain --field <PATH>` exits `1` when no rendered script line maps to that spec field (the error lists the fields that do, with a closest-match suggestion). `explain --line <N>` exits `1` when the line is out of range or not mapped to a field.

### Code 2 — usage and validation

- Parse-level usage errors — an unknown flag, a missing argument — are reported by the argument parser, which exits `2` before any command runs.
- Command-level usage errors — semantic flag or argument combinations that must be checked after parsing, missing interactive confirmation without `--yes`, and `--offline` refusals of network/scheduler/SSH operations — also exit `2`.
- `validate`, and any command that loads a malformed `compose.yaml`, exits `2`. This covers semantic planning failures too — an undefined `depends_on` target, a service without an `image`, or an unsatisfiable allocation geometry all exit `2`.

### Code 3 — preflight and environment

- `preflight` exits `3` when it finds errors, or warnings under `--strict`.
- The inline preflight gate that `up`, `alloc`, `run`, `test`, `notebook`, `dev`, and `debug --preflight` run before launching also exits `3` on errors, matching the standalone command (`shell` does not run inline preflight).
- `prepare` (and the prepare step inside `up`/`run`/`notebook`/`alloc`/`dev`/`test`) exits `3` when the selected container runtime binary (`enroot`, `apptainer`, or `singularity`) is missing.
- `doctor` exits `3` when its host checks find blockers, for example a missing `sbatch`/`srun`, no usable container runtime, the backend the compose file selects being unavailable, or a cache directory that cannot be written. The JSON report is still printed in full on stdout. It also exits `3` when a smoke or readiness probe fails.
- `up --remote`, remote follow-up commands, and `remote login` / `remote logout` exit `3` when the login node is unreachable or the SSH ControlMaster connection fails (`ssh`, `rsync`, or version probe).

### Code 4 — lint findings

`lint` exits `4` when findings fail the gate: any error-level finding, or a warning-level finding without `--allow-warnings`. Pass `--allow-warnings` to treat warnings as advisory, which exits `0` when there are no error-level findings.

### Code 130 — interrupted

`up`, `prepare`, `watch`, `test --submit`/`--preemption`, `preflight --fs-probes`, and `doctor` smoke probes stop cleanly on Ctrl-C: build locks are released, staging files are removed, and the command exits `130` with one line naming the phase it stopped in. What happens to cluster work depends on the phase:

- Before `sbatch` runs (preflight, prepare, render), no job was submitted.
- During the queue wait or `watch`, the job keeps running; `hpc-compose` prints the `watch`, `logs`, and `cancel` commands for it.
- `test --submit`/`--preemption`, `preflight --fs-probes`, and `doctor` smoke probes cancel their own short-lived job and say so.

A second Ctrl-C terminates immediately without cleanup.

### Child process status

Direct-execution and delegated commands — `run`, `alloc`, `shell`, `notebook`, `reach`, `--remote` delegations, and `test --dev-cluster` — execute a child or remote process on your behalf and propagate its exit status verbatim (for example, `255` from `ssh`), so a test runner's `2` stays distinguishable from its `5`. A propagated status can coincide with a reserved code above; that is expected, and matches how `env(1)`, `timeout(1)`, and shells behave. A child that "failed" while reporting `0` is surfaced as `1`, so a failure never exits `0`.

## Branch on the code in CI

Inspect `$?` immediately after the command:

```bash
hpc-compose validate -f compose.yaml
case "$?" in
  0) echo "spec is valid" ;;
  2) echo "spec is invalid — fix compose.yaml" >&2; exit 2 ;;
  *) echo "hpc-compose failed for another reason" >&2; exit 1 ;;
esac
```

A common gate runs `validate` then `lint` and treats them differently — a broken spec stops the pipeline, while lint findings are reported on their own code:

```bash
hpc-compose validate -f compose.yaml || exit   # exit 2 on an invalid spec
hpc-compose lint -f compose.yaml                # exit 4 on findings, 0 when clean
```

## Related Docs

- [Continuous integration](ci-integration.md)
- [CLI commands](cli-reference.md)
- [Troubleshoot a run](troubleshooting.md)
