# Tracked-State Compatibility Corpus

Frozen, scrubbed `.hpc-compose/` state trees representing real tracked-job
layouts from past minor releases (`v0.4/` and `v0.5/`).

`tests/cli_compat.rs` replays `status`, `ps`, `jobs list`, `stats`,
`watch --export-cast`, and `diff` offline (`--offline --archive-root`) against
every version directory here to ensure schema and snapshot migrations never
break existing user runs.

When cutting a new minor release, freeze a scrubbed `.hpc-compose/` fixture
under `vX.Y/` here.
