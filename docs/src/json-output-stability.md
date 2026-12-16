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
| `doctor cluster-report` / `mpi-smoke` / `fabric-smoke` / `readiness` | `doctor-cluster-report` / `doctor-mpi-smoke` / `doctor-fabric-smoke` / `doctor-readiness` |
| stderr warnings & errors (`--format json`) | `diagnostic-notice` |

Non-JSON tabular/streaming outputs (`stats --format csv`, `stats --format jsonl`,
`diff --jobs --format csv`, and `jobs trends --format csv`) do not carry a `schema_version` envelope or JSON
Schema; their columns/fields are documented in [Monitor a Run](runtime-observability.md)
and evolve additively (new columns or fields may be appended).

On-disk tracked state (such as `.hpc-compose/jobs/<job-id>.json`, `state.json`,
`host.json`, and `artifacts/manifest.json`) evolves under additive
backward-compatible fields independently from CLI output `schema_version`
envelopes. Persisted records written by older `0.x` releases remain readable by
newer builds, and `schema/hpc-compose.schema.json` and
`schema/hpc-compose-settings.schema.json` are both gated against their backing
Rust structs in CI.

## A few outputs are intentionally unwrapped

A handful of commands emit a bare JSON array, a record that already carries its
own version, or a mirror of the compose spec surface, so a top-level
`schema_version` cannot be added without a breaking reshape. These keep their
exact current output and are versioned only through their published schema
(and, where present, the record's own field):

* `cache list` — bare arrays.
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
{"schema_version":1,"level":"error","code":"hpc_compose::spec::unsupported_version","message":"unsupported hpc-compose spec version '2'; this build supports version '1'","remediation":"hpc-compose supports schema version 1 only. ...","exit_code":2}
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

## Related Docs

* [CLI Reference](cli-reference.md)
* [Wire Up CI](ci-integration.md)
* [Spec Reference](spec-reference.md)
