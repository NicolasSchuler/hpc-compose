# Spec Grammar and Validation Pipeline

This page is for maintainers, tool authors, and anyone who needs the exact
rules behind the [Spec Reference](spec-reference.md). You do not need it to
write a working spec. Everything here is also enforced by the code, so when
this page and `hpc-compose validate` disagree, the command wins and this page
has a bug.

The structural schema of spec `version: "2"` is machine-readable: run
`hpc-compose schema` to print it (Draft-07 JSON Schema, also stored as
`schema/hpc-compose.schema.json`). This page adds what a JSON Schema cannot
express: the string short forms, when variables are expanded, how files are
merged, and the order of the processing steps.

<a name="merge-rules"></a>

## Merge rules for `extends` and `-f` overlays

`extends` and a stack of `-f` files (`-f base.yaml -f site.yaml`) use the
same merge engine. Each file's short forms are expanded first, then the files
are merged with these rules:

| Value kind | Rule |
| --- | --- |
| Mapping | Merged key by key, recursively. |
| Scalar (string, number, boolean) | The later (child or overlay) value replaces the earlier one. |
| Deduplicated append lists (`modules.load`, `services.<name>.modules.load`, `slurm.setup`, `slurm.submit_args`, `env_file`) | Appended, base entries first, with duplicate entries removed. |
| Other append lists (`prepare.commands`, `prepare.mounts`, `slurm.stage_in`, `slurm.stage_out`, `slurm.phases`, `slurm.extract`, `slurm.hooks`, `slurm.extra_srun_args`, `slurm.burst_buffer.directives`, `slurm.artifacts.paths`) | Appended, base entries first, preserving order and duplicate entries. |
| `command`, `entrypoint`, `wrap`, `slurm.complete_on`, `slurm.metrics.collectors` | Replaced as a whole list. |
| `environment`, `prepare.env`, `depends_on` | List and mapping forms are normalized to a mapping first, then merged by key. A child mapping overrides matching keys without dropping the base's other entries. |
| `volumes` | Merged by container path. A child mount for `/data` replaces the base mount for `/data`; other base mounts are kept. Paths are compared after normalizing `.`, `..`, repeated and trailing slashes. |
| `readiness`, `slurm.phases[*].enter` / `exit`, `slurm.placement`, `slurm.failure_policy` | Variant-aware: if both sides use the same variant (for example both `type: http`), they merge field by field. If the variant or selector changes (for example `tcp` to `http`, or `node_range` to `share_with`), the child block replaces the base block entirely, so stale fields from the old variant cannot leak through. |

Two YAML tags change the default behaviour for a single key:

- `!reset` deletes the inherited key, for example `readiness: !reset`.
- `!override` replaces a mapping or list wholesale instead of merging or
  appending, for example `command: !override ["python", "eval.py"]`.

Relative host paths in the final plan resolve against the directory of the
**first** `-f` file (the leaf file of an `extends` chain, or the base file of a
multi-file stack).

Review the merged result with `hpc-compose config -f child.yaml` before
running it.

<a name="interpolation"></a>

## When variables are expanded

`${VAR}` interpolation happens once, on the machine where you run
`hpc-compose`, while the spec is loaded. It applies to typed string fields:
`image`, `volumes`, `working_dir`, `env_file` paths, `environment`, `modules`,
`spack`, `slurm.*`, `prepare.mounts`, `prepare.env`, `wrap`, exec-form
`command` and `entrypoint` list items, `assert.artifacts_contain`,
`readiness.url`, `readiness.host`, `slurm.notify.to`, and
`slurm.dependency.id`.

These fields are **never** interpolated and stay literal:

- `services.<name>.script`, single-line string-form `services.<name>.command`,
  and `services.<name>.prepare.commands`. Shell variables in them expand when
  the container or preparation step runs. Lint rule `HPC018` warns when
  `$$VAR` appears inside `script:`.
- Regular expressions: `readiness.pattern` (`type: log`), phase `log`
  trigger patterns, and `slurm.extract[*].pattern`. This keeps a `$`
  end-of-line anchor from being read as a variable.
- `slurm.setup`, `slurm.burst_buffer.directives`, and the `script` bodies of
  service hooks.

Variable values are looked up in this order: the process environment, then the
compose-adjacent `.env` file, then declared `secrets:`.

<a name="ebnf"></a>

## Short-form grammar (EBNF)

The [Spec Reference](spec-reference.md#short-forms-at-a-glance) shows each
short form next to its field. This is the complete grammar.

```ebnf
(* Identifiers *)
service_name    = ALPHA_NUM , { ALPHA_NUM | "_" | "." | "-" } ;
env_name        = ( ALPHA | "_" ) , { ALPHA | DIGIT | "_" } ;

(* Duration: non-negative integer seconds OR strictly descending h/m/s components *)
spec_duration   = uint64_yaml_int
                | dur_hours , [ dur_minutes ] , [ dur_seconds ]
                | dur_minutes , [ dur_seconds ]
                | dur_seconds ;
dur_hours       = uint , "h" ;
dur_minutes     = uint , "m" ;
dur_seconds     = uint , "s" ;

(* Readiness shorthand: bare port int, host:port, tcp://, http(s)://, sleep:, log: *)
readiness_short = port_int
                | "http://" , uri_rest
                | "https://" , uri_rest
                | "tcp://" , host , ":" , port_uint
                | "tcp:" , port_uint
                | host_no_scheme , ":" , port_uint
                | "sleep:" , ( uint | spec_duration )
                | "log:" , ere_pattern ;

(* depends_on condition shorthand (mapping value) *)
depends_short   = "started" | "healthy" | "completed_successfully" ;

(* Phase trigger shorthand *)
phase_trigger   = "marker"
                | service_name , ":marker"
                | service_name , ":" , ( "started" | "healthy" | "ready" | "exited" )
                | service_name , ":log:" , ere_pattern ;

(* Slurm signal shorthand: [B:]<NAME>@<DURATION> *)
signal_short    = [ "B:" ] , signal_name , "@" , ( uint | spec_duration ) ;
signal_name     = "HUP" | "INT" | "QUIT" | "USR1" | "USR2" | "TERM"   (* case-insensitive *)
                | "1" | "2" | "3" | "10" | "12" | "15" ;           (* numeric aliases *)

(* Slurm dependency shorthand *)
dep_short       = "singleton"
                | dep_job , [ "+singleton" ]
                | "singleton+" , dep_job ;
dep_job         = slurm_job_id                         (* condition defaults to afterok *)
                | ( "afterok" | "afterany" | "afternotok" ) , ":" , slurm_job_id ;
slurm_job_id    = pos_uint , [ "_" , uint ] ;

(* Service placement shorthand *)
placement_short = nonneg_int                           (* single node_range *)
                | "nodes:" , node_range_expr
                | "node:" , node_range_expr
                | "count:" , pos_uint
                | pos_uint , "%"
                | "share:" , service_name
                | node_range_expr ;

(* Service failure_policy shorthand *)
failure_short   = "fail_job" | "abort" | "ignore" | "restart" | "restart_on_failure"
                | "restart:" , pos_uint ;              (* sets max_restarts *)

(* Submit-host variable interpolation *)
interp_expr     = "$$"                                 (* literal "$" *)
                | "$" , env_name
                | "${" , env_name , "}"
                | "${" , env_name , ":-" , interp_val , "}"
                | "${" , env_name , "-"  , interp_val , "}"
                | "${" , env_name , ":?" , err_msg , "}"
                | "${" , env_name , "?"  , err_msg , "}" ;
```

Other scalar short forms expand to a single field of their mapping:
`modules: [a, b]` to `{ load: [a, b] }`; `prepare: "cmd"` or a list to
`{ commands: [...] }`; `slurm.mpi: pmix` to `{ type: pmix }`;
`slurm.scratch: false` (service level) to `{ enabled: false }`;
`slurm.metrics: true | false | <duration>` to `{ enabled: true | false, interval: ... }`;
`slurm.watchdog: true | false | <action>`; `slurm.complete_on: svc` to `[svc]`;
`slurm.resume: /path` to `{ path: /path }`; `slurm.notify: addr` to
`{ to: addr }`; `slurm.burst_buffer: "#BB ..."` or a list to
`{ directives: [...] }`; an artifact bundle given as a list to
`{ paths: [...] }`; and `runtime.verify: <policy>` to `{ policy: <policy> }`.

<a name="phase-log-patterns"></a>

## Phase log patterns

A phase `log` trigger (`enter: { type: log, service, pattern }`) is checked
two ways: by the in-job supervisor with `grep -E`, and by the read-side tools
with the Rust `regex` crate. To behave the same in both, `pattern` must lie in
the intersection of POSIX extended regular expressions and Rust's linear-time
`regex` syntax. That excludes:

- the class shortcuts `\d`, `\w`, `\s`, and the word boundary `\b` (write
  `[0-9]`, `[A-Za-z0-9_]`, `[[:space:]]` instead);
- inline groups and flags `(?...)`;
- lazy quantifiers `*?`, `+?`;
- back-references `\1` to `\9`.

The log is scanned incrementally from the last byte offset, carriage returns
are treated as line ends (so progress bars still match), and a trigger stops
scanning once it has fired. Test a pattern against a saved log with
`hpc-compose doctor phases --log-file <PATH>`.

<a name="phase-idle-accounting"></a>

## Phase idle accounting

`expect_idle: [gpu]` or `[cpu]` on a phase declares that the resource is
expected to sit idle during that phase (for example, while a model loads from
disk). While such a phase is active on any track:

- watchdog idle warnings for that resource are suppressed;
- idle GPU time is split into `declared_idle_gpu_seconds` (idle time inside
  phases that declared it) and `undeclared_idle_gpu_seconds` (all other idle
  time), so `stats --by-phase` separates expected idleness from waste.

A per-phase `watchdog: { gpu, cpu }` block overrides the global thresholds,
and its sample window is clipped so it never looks at samples taken before
the phase started (`ts >= phase.entered_at`).

<a name="pipeline"></a>

## Processing pipeline

Every command that reads a spec (`validate`, `lint`, `config`, `plan`,
`inspect`, `render`, `preflight`, `up`, `run`, `test`) runs the same eight
steps in the same order:

1. **Parse YAML and keep tags.** Each compose file is parsed into a generic
   YAML value (`serde_norway::Value`). `!reset` and `!override` tags are kept;
   a file whose root is not a mapping is rejected.
2. **Expand short forms per file.** Before any merge, every short form in each
   file is expanded into a minimal mapping that contains only the fields the
   author wrote. Defaults are not filled in yet, so an overlay cannot
   accidentally reset a base field to its default. An integer `version: 2`
   becomes `"2"`.
3. **Resolve `extends`.** Top-level and service `extends` chains are resolved
   depth-first (cycles are rejected) and merged parent to child with the
   [merge rules](#merge-rules).
4. **Merge `-f` overlays.** Multi-file stacks are merged left to right with
   the same merge rules.
5. **Resolve secrets and interpolate.** Top-level `secrets:` are read from
   their `file:` or `env:` sources into the variable map, tagged so they are
   redacted later. Eligible string fields are then
   [interpolated](#interpolation), and the positions of secret values are
   recorded for redaction.
6. **Strict typed decoding.** Top-level and service keys are checked against
   the allowed lists (with hints for keys from the legacy v1 format), then
   decoded into typed structures that reject unknown fields (Rust
   `#[serde(deny_unknown_fields)]`).
7. **Semantic validation and lowering.** Cross-field rules are enforced (for
   example `gpus` vs. a GPU `gres`, `parallelism` geometry, `complete_on` vs.
   `assert.exit_code`, duration bounds, the service-name pattern, portable
   phase regexes), and `script:` is lowered to
   `["/bin/sh", "-lc", <body>]`.
8. **Apply settings defaults.** Defaults from `.hpc-compose/settings.toml`
   (`[resource_profiles.<name>]`, `cache_dir`, `runtime_root`) are applied
   only where the spec left a field unset.

A command reads each compose document once and uses that single read for
secret declarations, interpolation, variable diagnostics, and planning. After
writing a fix, `lint --fix` reads the updated file again to verify it.

## Related Docs

- [Spec Reference](spec-reference.md)
- [CLI Reference](cli-reference.md)
- [Lint Rules](lint-rules.md)
