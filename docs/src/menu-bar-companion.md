# Menu Bar and Status Line Companion

`hpc-compose-bar` keeps an eye on tracked jobs while you work elsewhere. It
polls the projects you register, writes one `snapshot.json`, and shows it as a
macOS menu bar app, a Linux tray icon, or a status line in tmux, SwiftBar, or
Waybar. Every action it offers launches or copies an ordinary `hpc-compose`
command, so the CLI stays the source of truth.

The companion ships in the source tree under `companions/hpc-compose-bar/`; it
is not part of the release installers.

## Supported Platforms

| Surface | Platform | How it runs |
| --- | --- | --- |
| Menu bar app (`HpcComposeBar.app`) | macOS with Swift | Native popover with job cards and notification banners; calls the `hpc-compose-bar` CLI. |
| Tray icon (`hpc-compose-bar tray`) | Linux with a StatusNotifierItem host | D-Bus tray adapter. |
| Status line (`hpc-compose-bar render tmux\|swiftbar\|waybar`) | Any host with the CLI | Renders the last snapshot; never touches the network. A Waybar style is in `contrib/waybar.css`. |

## Set Up

Build the CLI from a source checkout and put it on `PATH`:

```bash
cargo install --locked --path companions/hpc-compose-bar
```

On macOS, build the menu bar app as well. The script writes
`HpcComposeBar.app` to `companions/hpc-compose-bar/macos/.build/bundle/`:

```bash
companions/hpc-compose-bar/macos/scripts/bundle-app.sh
```

Register each project in `~/.config/hpc-compose-bar/projects.toml`. Use the
same `profile` and `remote` values as your `hpc-compose` commands, and omit the
ones the project does not use:

```toml
[[projects]]
alias = "train"
project_root = "/Users/me/projects/train"
compose_file = "compose.yaml"
profile = "gpu"
remote = "me@login.example"
```

A project is identified by its directory, Compose file, profile, and remote
host; the alias is only its name in menus. Two benchmark Compose files in one
repository can be two projects: each job is listed once, under the project of
the Compose file it was submitted with.

Poll once by hand and read the result. Polling reads job state and may post
notifications; it changes no job. For remote projects it reuses an existing SSH
session and never opens a login prompt:

```bash
hpc-compose-bar poll --manual --json
```

The macOS app keeps polling on its own (every 30 seconds by default,
`poll_interval_seconds` in `~/.config/hpc-compose-bar/config.toml`). The Linux
tray and the status lines only display the last snapshot, so run
`hpc-compose-bar poll` periodically for them, for example from a user timer.

## Try It Without a Cluster

`poll --demo` shows fabricated example jobs. It sends no alert, records
nothing as delivered, and offers no command for an example job: `ack`,
`snooze`, `open`, and `copy` refuse them. It sets your real snapshot aside;
the next ordinary `hpc-compose-bar poll` compares against that real snapshot,
so a job that failed in the meantime is still alerted, and replaces the
example data.

```bash
hpc-compose-bar poll --demo
hpc-compose-bar render tmux
hpc-compose-bar poll
```

The macOS app polls on its own and would replace the example data within
seconds. To look at the demo there, use a throwaway state directory and start
the app's executable from the same shell so it inherits the variable:

```bash
export HPC_COMPOSE_BAR_STATE_DIR="$(mktemp -d)"
hpc-compose-bar poll --demo
```

The executable is
`companions/hpc-compose-bar/macos/.build/bundle/HpcComposeBar.app/Contents/MacOS/hpc-compose-bar-app`.
Close that shell, or unset the variable, to return to real data.

## What the Actions Do

Each card action hands an `hpc-compose` command to your terminal or clipboard
for the exact job, profile, and remote host of that card, run in the card's
project directory. Which actions a card offers depends on the job's state and
backend and on whether its data is current: a queued job can be withdrawn, a
running Slurm job offers a shell, and actions that change a job are left out
while the card shows old data or while more than one tracked project lists
the job.

| Command handed off | What it does | Changes the job? |
| --- | --- | --- |
| `watch`, `status`, `logs`, `debug` | Show the job | No |
| `shell --service <name>` | Opens an interactive step next to the service of a running Slurm job | No, but runs inside the allocation |
| `remote login` | One SSH login so polling can resume, run in the directory of a project on that cluster | No |
| `restart` | Stops and relaunches services in the running job | Yes |
| `cancel --graceful` (Request graceful stop) | Stops a running job's services and keeps its records | Yes |
| `cancel` (Withdraw queued job) | Removes a job that has not started yet and keeps its records | Yes |
| `up` (rerun) | Submits the current contents of the original Compose files as a new job; the app previews the command first | Yes, submits a new job |
| `down --graceful` | Stops the job and deletes its tracked state | Yes |

The companion never adds `--yes`, which preserves CLI confirmation whenever
`hpc-compose` requires it (such as all `--remote` `cancel` and `down` actions).
Local or on-cluster `cancel` and `down` commands targeting an explicit tracked
`--job-id` (without `--purge-cache`), `restart`, and CLI
`hpc-compose-bar open --action rerun` run immediately once handed to the
terminal; the macOS menu bar app adds its own confirmation dialog before
handing off stop, withdraw, or rerun actions.
`hpc-compose-bar open --dry-run --json` prints the command with its target
(job, profile, remote host, project directory, Compose files) and any warning
about the target, without running it. `hpc-compose-bar copy` exits with
status 1 and prints the command when no clipboard program accepts it.

`hpc-compose-bar ack` and `hpc-compose-bar snooze` only mark a card as seen or
mute it for a while; they send nothing to Slurm. An acknowledgement covers the
outcome of one finished attempt: it is refused while the job still runs, and
it lapses when the job runs again (requeued or restarted), so a later failure
alerts again.

## Recover

The menu and tooltips say what monitoring can tell as a whole and name each
project that is not being updated, with the time of its last successful poll.
Status glyphs keep their shapes as data ages; a short word after them says
how old the data is (`5m old`) or that nothing could be read (`offline`).

| Menu, card, or icon shows | Meaning | Do this |
| --- | --- | --- |
| Sign-in needed | The SSH session for that host expired; polling stopped without prompting. Alerts for its jobs wait until you sign in. Slurm mail, if configured, is not checked by the companion. | Use **Sign in**, or run `hpc-compose remote login --remote=<host>`, then poll again. |
| Cannot reach hpc-compose | The poll could not run `hpc-compose` or reach the host. | Check the network or VPN and `hpc_compose_bin`, then run `hpc-compose-bar poll --manual`. |
| Unreadable job records | `hpc-compose` answered with output this companion cannot read. | Upgrade `hpc-compose` and `hpc-compose-bar` together. |
| Invalid `projects.toml` entry | A profile or remote host is not accepted, so nothing was contacted. | Fix the entry named in the menu. |
| Paused · refresh manually | The keepalive policy stopped automatic polling of that cluster. New jobs appear only after a manual poll. | Run `hpc-compose-bar poll --manual`. |
| Alias used twice | Two projects in `projects.toml` share an alias. Their jobs stay apart, but the menu cannot tell them apart by name. | Give each project its own alias. |
| No projects tracked | `projects.toml` lists no project. | Add one (see [Set Up](#set-up)). |
| "hpc-compose-bar CLI not found" (macOS app) | The app cannot find the CLI. | Install it on `PATH` (`~/.cargo/bin`, `/opt/homebrew/bin`, and `/usr/local/bin` are searched) or set `HPC_COMPOSE_BAR_BIN`. |
| Waiting for the first poll | Nothing has been polled into this state directory. | Run `hpc-compose-bar poll --manual`, or try `poll --demo`. |

`companions/README.md` in the repository describes card keys,
acknowledgement, and rerun checks in detail.

## Related Docs

- [Monitor a Run](runtime-observability.md)
- [Operate a Real Cluster Run](runbook.md)
- [CLI Reference](cli-reference.md#remote-controlmaster-sessions)
