# Companions

This directory contains two optional companion binaries built on top of `hpc-compose`'s public CLI and JSON contracts (both live outside the core CLI and require Rust 1.100.1+ to build from source):

| Directory | Binary | Purpose | User guide |
| --- | --- | --- | --- |
| `hpc-compose-bar/` | `hpc-compose-bar` (+ macOS `HpcComposeBar.app`) | Menu bar app, Linux system tray, and tmux/SwiftBar/Waybar status line for tracked jobs | [Menu bar and status line](../docs/src/menu-bar-companion.md) |
| `hpc-compose-mcp/` | `hpc-compose-mcp` | Read-only Model Context Protocol (MCP) server for AI assistants | [Use an AI assistant](../docs/src/ai-agent-setup.md#optional-read-only-mcp-server-hpc-compose-mcp) |

Quick local build from the repository root:

```sh
cargo install --locked --path companions/hpc-compose-bar
cargo install --locked --path companions/hpc-compose-mcp
```

## Shared contract behavior

The Bar poller and the MCP server accept Slurm job IDs, Slurm array tasks such
as `501_2`, and local IDs such as `local-1730000000-26501`.

## Bar

Job cards, notifications, acknowledgements and snoozes use the exact settings
profile, remote host and job ID. This keeps jobs separate when two hosts share
a profile. In snapshots, `job_card_key` is `profile|remote/job_id`. Missing
components are empty, so a job with no profile or remote has key `|/501`.
Upgrade the poller and macOS app together. Older acknowledgements and snoozes
without a host separator are ignored because their target may be ambiguous.
You may need to acknowledge or snooze those jobs again.

Tracked projects are identified by project root, Compose file, profile and
remote host, never by alias. A project that cannot be polled carries forward
only the cards it produced, and the cards of all projects are merged into one
per job (profile, remote, job ID) before anything is counted or written, so a
failed fetch, a sign-in gap or a keepalive pause never adds or drops a card.
`jobs list` reports every job of a repository whatever `-f` names, so when
several projects list one job the most specific match owns its card (its own
Compose file, then its directory, then the project root). A job two projects
claim equally gets `target_ambiguous` and no job-changing action. A repeated
alias is reported on stderr and in `projects[].duplicate_alias`.

Each card lists the actions it allows in `actions`, primary first. Actions
that change a job need a live card and an unambiguous target; a queued job
offers `cancel-queued` (plain `cancel`) instead of `cancel-graceful`, and
`shell` is offered for Slurm jobs only. `snapshot.json` also says what
monitoring can tell as a whole (`monitoring_state`), how each project fared
(`projects[]` with `state` and `last_success_unix`), whether it holds
example data (`demo`), and when each telemetry collector last measured
(`telemetry.gpu_sampled_at_unix`, `telemetry.cpu_sampled_at_unix`).

Acknowledgements are refused for a job that is still running and lapse when
a job is observed running again, so a requeued job's next failure alerts
again. `poll --demo` sets the real snapshot aside as
`snapshot.before-demo.json`; the next ordinary poll compares against it and
removes it.

Supply both flags for a project configured with a profile and a remote host.
Omit any flag the project does not use.

```sh
hpc-compose-bar ack --job 501 --profile gpu --remote user@login.example
hpc-compose-bar snooze --job 501 --profile gpu --remote user@login.example \
  --job-root /path/to/job-root --minutes 30
```

Rerun submits the **current contents** of the original Compose file and its
overlays in their recorded order. The macOS app previews the command for
confirmation. To inspect the same command from a shell, supply the local project
directory and the selected job's local primary file.

```sh
hpc-compose-bar open --action rerun --dry-run --job 501 \
  --project-root /path/to/project --compose-file /path/to/project/train.yaml \
  --profile gpu --remote user@login.example
```

Add `--json` to the preview to read the command, its target and any warning
about the target as one JSON object.

Even a preview reads the tracked submission through `hpc-compose status`.
Remote lookups require an existing SSH session. Rerun is limited to tracked
applications with matching job ID, backend, profile and files inside the local
project. If the mapping cannot be verified, inspect the submission and launch
the desired files explicitly with `hpc-compose up`.

## MCP

Status and statistics tools expose selected submission metadata. They omit
launch arguments and configuration snapshots even when an older CLI returns
them. The comparison and drift tools also hide execution values and staged
input URIs. The server rejects malformed responses and mismatched job IDs
before recording a receipt. Run the CLI locally to inspect private errors.
Keep notebook connection URLs and private launch files confidential.

When citing a ratio, use the stored fraction or scale it to a percentage.
For example, cite `0.68` as `0.68` or `68%`. Incomplete coverage cannot be
rounded up to `100%`. Qualify partial phase energy and idle totals as lower
bounds.

## Checking the interfaces

Run `just companions-check` at the repository root. The offline checks generate
a tracked local job, feed the real CLI responses into the Bar poller and MCP,
and verify the exact rerun preview without launching the job. On macOS with
Swift installed, the native decoder also reads that snapshot. The comparison
fixtures cover changed, identical and unavailable GPU models.

The standalone MCP benchmark checks phase names and log matches locally.
To verify a draft against the CLI too, provide the binary path when running
the benchmark from the repository root.

```sh
companions/hpc-compose-mcp/target/debug/hpc-compose-mcp benchmark \
  --hpc-compose-bin "$PWD/target/debug/hpc-compose" --json
```

The benchmark passes the generated `slurm.phases` overlay to
`doctor phases` after the base specification. The overlay uses `!override`
so pre-existing phases cannot satisfy the proposed checks. Look for
`doctor_phases_ok=true` to confirm that the CLI observed the proposed
transitions in order.
