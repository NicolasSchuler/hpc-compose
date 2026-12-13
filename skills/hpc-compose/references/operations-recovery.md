# Operations and recovery

Read this reference for tracked failures, observation, artifacts, resume, preemption, or cleanup.

## Observe without leaking data

Inspect output schemas before consuming JSON. Prefer bounded, non-following machine-readable commands where available:

- `status` for scheduler plus tracked state;
- `ps` for per-service state;
- `stats` for metrics and accounting.

Logs, debug reports, generated scripts, verbose diagnostics, connection hints, tokens, paths, and provenance output can be sensitive. Do not paste or ingest them wholesale. Ask for the smallest redacted evidence needed, such as a bounded error class or a user-provided sanitized excerpt.

Polling remains an effect even when it is read-only. Avoid tight scheduler loops and use bounded timeouts.

## Evidence ladder

At each stage record symptom, evidence, interpretation, fix, and expected next signal:

1. Invalid spec: use `validate` JSON and fix the exact field or invariant.
2. For a host or site mismatch, use existing preflight evidence first. Repeating `preflight` or `debug --preflight` requires permission to write in the cache. Adding `--remote` to `debug --preflight` requires explicit approval for a remote write. The separate `preflight --fs-probes` check requires quota approval.
3. Pending job: use status and queue evidence; observations are advisory, not capacity guarantees.
4. Runtime/readiness failure: use service state and the smallest sanitized log evidence; inspect readiness dependencies and timeouts.
5. Recovery: export configured artifacts to an authorized local destination before destructive cleanup.

Do not skip directly from a symptom to a speculative refactor. Preserve the failed run until the evidence and recovery artifacts are sufficient.

## Artifacts and resume

`artifacts` writes local output and requires a scoped destination. Exported files and paths can reflect job inputs; do not ingest sensitive contents unredacted.

Before resuming, compare the current effective config with the tracked snapshot. Treat checkpoint path, image, entrypoint, world size/topology, model/optimizer layout, and resume hooks as sensitive invariants. Use one canonical checkpoint path shared by attempts and export it before cleanup.

`test --preemption` is destructive: it submits, signals, and requeues a job. It is a production-readiness drill only after explicit authorization and with bounded walltime, checkpoint grace, and artifact verification.

## Telemetry

Display partial observations as partial. Before accepting watchdog or idle-resource conclusions, check collector coverage and confidence. Unknown or degraded multi-node evidence must not justify allocation-wide idle conclusions.

## Cleanup boundary

`down`, `cancel`, `clean`, `cache prune`, and `workspace release` are never implied by a request to inspect, debug, recover, or finish documentation. `--yes` only suppresses a prompt; it does not grant authorization.

Before any destructive action, name the exact job/cache/workspace/path scope, state what will be retained or exported, and obtain explicit authorization for that invocation.
