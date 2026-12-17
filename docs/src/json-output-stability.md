# JSON Output Stability

Every hpc-compose command that supports `--format json` emits a
**versioned, documented contract** rather than an incidental serialization of an
internal struct. Scripts and CI can depend on these outputs across releases
under the policy below.

## The `schema_version` field

Each top-level JSON object carries a `schema_version` integer:

```json
{
  "schema_version": 1,
  "job_id": "1234567",
  "...": "..."
}
```

`schema_version` describes the **output contract**, and is independent of any
`schema_version` nested deeper in the payload (for example the one under a
`record` object, which versions the on-disk job-metadata format). Read the
top-level `schema_version` to branch on contract changes; read a nested one only
if you consume that nested object directly.

### Versioning policy

* **Additive changes do not bump `schema_version`.** New fields may be added to
  any output at any time. Consumers must ignore unknown fields.
* **A removed or renamed field bumps `schema_version`** for that command.
* A field that is present is stable: its name and meaning do not change without a
  version bump.

Because additions are always allowed, pin your parsing to the fields you read and
tolerate extras.

> **Pre-1.0 schema notes (`v0.3.0`, `v0.4.0`, and `v0.5.0`):** While
> `OUTPUT_SCHEMA_VERSION` remained `1`:
>
> * `v0.3.0` removed deprecated fields tied to removed commands
>   (`context.binaries.sprio`, `context.binaries.sshare`, `tags` / `note_count`
>   on `jobs-list` and `clean`, and `sweep` on `spec-config` and tracked
>   records).
> * `v0.4.0` replaced raw private record serialization on public `record`
>   observations (`status`, `stats`, `debug`, and embedded reports) with the
>   redacted `PublicSubmission` / `PublicProvenance` / `PublicGit` projections
>   described in [Secrets](secrets.md#secrets-at-rest), omitting
>   `command_override`, `config_snapshot_yaml`, `cached_artifacts`,
>   `artifact_export_dir`, `resume_dir`, `provenance.image_refs`,
>   `provenance.staged_inputs`, and `provenance.git.branch` from public JSON
>   outputs without rewriting on-disk records.
> * `v0.5.0` simplified the compose YAML surface to spec v2 (`slurm`, flat
>   `prepare`, `modules`, `spack`, unified `dependency`, flattened `notify`, and
>   human-readable `SpecDuration` fields). Because `config` (`spec-config`),
>   `inspect` (`spec-inspect`), and `plan` (`plan`) directly mirror the compose
>   spec structs, those three spec-mirroring schemas were updated to v2 field
>   names while all other command output schemas remained strictly additive
>   under `schema_version = 1`.
>
> After `v0.5.0`, any further field removal or rename bumps `schema_version`.

## Published schemas

The JSON Schema for a command's output is served by the CLI and checked into the
repository under `schema/outputs/<command>.schema.json`:

```text
hpc-compose schema --output status
hpc-compose schema --output jobs-list
```

Passing an unknown name lists the commands that have a published schema. Each
output schema carries a canonical `$id` URI under
`https://nicolasschuler.github.io/hpc-compose/schema/outputs/<command>.schema.json`,
is generated from the same Rust types that produce the output, and is guarded
by an automated drift check in CI. Use the published schema for the selected
command; similarly named commands can expose different structures.

Where a CLI command or flag selects a schema name that differs from the bare
command name:

| Command / mode | Output schema name |
| --- | --- |
| `down` | `cancel` |
| `config` | `spec-config` |
| `config --variables` | `vars` |
| `inspect` | `spec-inspect` |
| `inspect --dependencies` | `dependencies` |
| `diff <id1> <id2>` | `diff` |
| `diff --jobs a,b,...` | `diff-matrix` |
| `diff --against-spec` | `diff-spec` |
| `notebook --dry-run` | `notebook-dry-run` |
| `jobs export` / `jobs export --verify` | `jobs-export` |
| `jobs trends` | `jobs-trends` |
| `prompt` | `prompt` |
| `doctor cluster-report` / `mpi-smoke` / `fabric-smoke` / `readiness` / `phases` | `doctor-cluster-report` / `doctor-mpi-smoke` / `doctor-fabric-smoke` / `doctor-readiness` / `doctor-phases` |
| stderr warnings & errors (`--format json`) | `diagnostic-notice` |

Other nested subcommands join the two names with a hyphen: `cache list` is
`cache-list`, `jobs list` is `jobs-list`, `remote status` is `remote-status`,
and `workspace allocate` is `workspace-allocate`.

`metrics-probe` is the one published schema without a visible command. It
describes the report of a hidden maintainer diagnostic command of the same
name, which checks whether a compute node allows Linux performance
counters (`perf_event_open`), NVIDIA's management library (NVML), and kernel
tracepoints, and then recommends a metrics collection strategy
(`perf_only`, `perf_nvml_polling`, `admin_required_for_ebpf`, or
`not_viable`). It is not part of the normal workflow and is kept out of
`--help`; ordinary users do not need it.

On-disk tracked state (such as `.hpc-compose/jobs/<job-id>.json`, `state.json`,
`host.json`, and `artifacts/manifest.json`) evolves under additive
backward-compatible fields independently from CLI output `schema_version`
envelopes. Persisted records written by older `0.x` releases remain readable by
newer builds, and `schema/hpc-compose.schema.json`,
`schema/hpc-compose-settings.schema.json`, and `schema/annotations.schema.json`
are gated against their backing Rust structs in CI.

## CSV and JSON Lines outputs

Some commands can also print CSV (comma-separated values for spreadsheets) or
JSON Lines (one JSON object per line). These outputs carry no
`schema_version` field and have no JSON Schema. They follow the same additive
policy: new columns are appended at the end and new `record_type` values may
appear, so read columns by header name and skip record types you do not know.
Every CSV field is quoted with double quotes, and an empty field means the
value was not available.

### `stats --format csv`

The columns depend on the flags.

Default (one row per Slurm job step):

```text
job_id,scheduler_state,scheduler_source,stats_source,step_id,ntasks,ave_cpu,ave_rss,max_rss,alloc_tres,tres_usage_in_ave,gpu_count,gpu_util,gpu_mem,alloc_tres_map,usage_tres_in_ave_map
```

With `--accounting` (one row for the job):

```text
job_id,accounting_available,accounting_reason,allocated_cpu_hours,total_cpu_hours,allocated_gpu_hours,allocated_memory_byte_seconds,memory_basis,max_rss_bytes
```

With `--by-phase` (one row per declared phase, when `--accounting` is not set):

```text
job_id,phase,track,kind,iterations,duration_seconds,observed_seconds,uncovered_seconds,coverage_ratio,gpu_util_mean_pct,gpu_util_p95_pct,cpu_util_mean_pct,peak_gpu_memory_mib,idle_gpu_seconds,declared_idle_gpu_seconds,undeclared_idle_gpu_seconds,gpu_energy_wh,gpu_power_mean_w,sub_interval,overrun,too_short
```

### `stats --format jsonl`

Each line is a JSON object with a `record_type` and the `job_id`. The first
line is always `summary`. Depending on the flags and on which telemetry
exists, it is followed by `accounting_summary`, `accounting_row`,
`host_facts`, `telemetry_summary`, `phase`, `phase_conservation`, `note`,
`watchdog`, `watchdog_observation`, `collector`, `gpu_device`, `gpu_process`,
`cpu_node`, `cpu_summary`, and one `step` line per Slurm job step. Nested
objects use the same field names as the `stats` JSON schema
(`hpc-compose schema --output stats`).

### `diff --jobs a,b,c --format csv`

One column per run, one row per field that differs:

```text
section,field,<job_id_a>,<job_id_b>,<job_id_c>
```

`section` is one of `outcome`, `provenance`, `host`, `resources`, `config`,
`evidence`, `metrics`, or (with `--by-phase`) `phases`. `field` is the dotted
path of the value, for example `slurm.time` or `gpu_util_mean_pct`. CSV is
available only for `--jobs` matrices, not for pairwise `diff` or
`--against-spec`.

### `jobs trends --format csv`

One row per run, oldest first:

```text
job_id,submitted_at,state,git_sha,wall_s,telemetry_uptime_pct,gpu_util_mean_pct,peak_gpu_memory_mib,gpu_energy_wh,gpu_energy_evidence,app:<metric>...,changes_vs_prev
```

`submitted_at` is a Unix timestamp. `gpu_energy_evidence` is `complete`,
`lower_bound`, or `partial_node_scope`. There is one `app:<metric>` column per
selected application metric (`--metric`, or the four most common metrics by
default) holding its last value. `changes_vs_prev` lists configuration changes
since the previous run, separated by a semicolon and space (`;`).

## A few outputs are intentionally unwrapped

A handful of commands emit a bare JSON array, a record that already carries its
own version, or a mirror of the compose spec surface, so a top-level
`schema_version` cannot be added without a breaking reshape. These keep their
exact current output and are versioned only through their published schema
(and, where present, the record's own field):

* `cache list` — bare JSON array.
* `config` and `inspect` — retain their existing configuration and runtime-plan
  structures (see below), without a top-level `schema_version` field.

## Configuration and runtime-plan outputs

`config --format json` prints the effective compose configuration, including a
`services` mapping and `slurm` settings. Its schema is `spec-config`:
`hpc-compose schema --output spec-config`. The fields follow the
[Spec Reference](spec-reference.md), with defaults and overrides resolved.

`inspect --format json` prints the normalized runtime plan. Its `ordered_services`
array follows launch order and includes resolved arguments, mounts, and runtime
image paths; allocation settings are under `slurm`. Its schema is `spec-inspect`:
`hpc-compose schema --output spec-inspect`. Use this output to inspect execution,
and `config` to inspect effective YAML values. Both redact secret values before
printing.

## Errors and notices on stderr

With `--format json`, stdout carries only the command's JSON result. Anything
addressed to a person goes to stderr as newline-delimited JSON: one object per
line, so a wrapper can read stderr line by line.

Warnings and other notices use the `diagnostic-notice` schema
(`hpc-compose schema --output diagnostic-notice`). `level` is `"warning"` for
warnings and `"notice"` for informational notices:

```json
{"schema_version":1,"level":"warning","code":null,"message":"...","remediation":"..."}
```

A destructive command that stops because `--yes` is missing (stdin or stderr
is not a terminal) first lists what it would have done, one notice per item
with `code` `"destructive_action_preview"`, and then prints the usage error
object.

When the command fails, the last stderr line is one error object with the same
fields plus the process exit code:

```json
{"schema_version":1,"level":"error","code":"hpc_compose::spec::unsupported_version","message":"unsupported hpc-compose spec version '3'; this build supports version '2'","remediation":"Top-level `version` is the hpc-compose schema version, not a Docker Compose version. Use `version: \"2\"` or omit `version` after migrating; see https://nicolasschuler.github.io/hpc-compose/docker-compose-migration.html","exit_code":2}
```

* `level` is always `"error"`.
* `code` is the spec diagnostic code (`hpc_compose::spec::...`) for an invalid
  compose file. Otherwise it names the [exit-code](exit-codes.md) category:
  `hpc_compose::usage` (2), `hpc_compose::environment` (3),
  `hpc_compose::lint` (4), `hpc_compose::interrupted` (130), or
  `hpc_compose::error` (1).
* `remediation` is the suggested fix, or `null` when there is none.
* `causes` lists the underlying errors, outermost first. It is omitted when
  there are none.
* `exit_code` equals the process exit status.

A command that runs a child process on your behalf (`run`, `alloc`, `shell`,
`notebook`, `reach`) passes the child's exit status through and writes no
error object for it. The same additive versioning policy applies: new fields
may appear, so ignore fields you do not read.

## Lifecycle events, attention, and 2FA polling

<a name="lifecycle-events-attention-and-2fa-polling"></a>

These machine-readable contracts back `hpc-compose events`, `status --format json`, `jobs list --with-status --format json`, `hpc-compose-bar`, and `hpc-compose-mcp`:

* **Append-only `events.jsonl` (`hpc-compose events`):** Only the in-allocation supervisor appends to `<job-root>/events.jsonl` (symlinked to `attempts/<n>/events.jsonl` on resume-enabled jobs). Every line carries a monotonic `seq`, `ts_unix`, `attempt`, and `kind` across three canonical namespaces — `job.*` (`job.started`, `job.requeued`, `job.graceful_stop_requested`, `job.complete_on_triggered`, `job.signal_forwarded`, `job.signal_received`, `job.stage_out_failed`, `job.finished`), `service.*` (`service.started`, `service.ready`, `service.readiness_failed`, `service.restart_requested`, `service.backoff`, `service.restarted`, `service.exited`), and `phase.*` (`phase.entered`, `phase.exited`, `phase.overrun`, `phase.too_short`) — plus `log_offset` byte cursors without raw log text. `jobs export` pseudonymizes node names, scrubs string fields, and seals `events_sha256` into `bundle-receipt.json`.
* **Orthogonal `attention` and `freshness` objects:** `status --format json` and `jobs list --with-status --format json` emit two independent summaries under `schema_version: 1`:
  * `attention` (`ok` | `running` | `completed` | `degraded` | `action_required` | `failed`, with priority-sorted `reasons` and chronological `first_failure`) reflects observed job facts only.
  * `freshness` (`live` | `stale` | `auth_required` | `offline`, with `observed_at_unix`, `state_age_seconds`, and `cursor`) reflects observer transport state only. Expired 2FA or stale transport never upgrades `attention` to `failed`, and terminal jobs never go `stale`.
  * A running job with ≥ 90% wall time elapsed adds a `walltime_imminent` reason (`walltime 92% elapsed (5m remaining)`, `walltime limit of 2h reached`, or `walltime limit of 2h reached 2m ago`), counted from `job_started_at_unix` (never submission time).
* **First service failure (`first_failure`):** `status`, `stats`, and `diff` record the earliest service failure in the selected attempt (preserved even if a later retry succeeded). For older records without an explicit field, nonzero non-supervisor exits are ordered by finish time (ties broken by service name).
* **`jobs list --with-status` telemetry and service briefs:** Each entry includes compact `telemetry` and `services` briefs read from the tail of local metrics files (capped at 4 MiB per file per poll; finished jobs stop after the newest complete tick). The telemetry brief carries latest readings (`gpu_util_pct`, `cpu_util_pct`, `power_w`, `vram_used_mib`, `observed_nodes`/`expected_nodes`, `telemetry_uptime_pct`, physical `gpu_count`), up to 30-slot `gpu_util_history` / `cpu_util_history` arrays (`null` means missing, not `0%`), and up to 6 `pattern_findings` (`short_summary` ≤ 40 chars) for running jobs. Service briefs include per-service `gpu_util_pct`/`gpu_count` when attributed and `waiting_on` for services not yet started. All brief fields are additive.
* **Fail-closed zero-packet 2FA/OTP polling (`remote status` and `--mux-only`):** `remote status` and `jobs list --mux-only` (or `HPC_COMPOSE_REMOTE_MUX_ONLY=1`) run local `ssh -O check` first and inject `-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=false -o ConnectTimeout=5` so expired SSH ControlMaster sessions return `reason_kind: "auth_required"` while sending **zero network packets** to `sshd`.

## Related Docs

* [CLI commands](cli-reference.md)
* [Monitoring and reports](runtime-observability.md)
* [Telemetry methodology](telemetry-methodology.md)
* [Continuous integration](ci-integration.md)
* [YAML fields](spec-reference.md)
