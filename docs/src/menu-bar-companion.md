# Menu bar and status line

`hpc-compose-bar` keeps an eye on tracked jobs while you work elsewhere. It
polls the projects you register, writes one `snapshot.json`, and shows it as a
macOS menu bar app, a Linux tray icon, or a status line in tmux, SwiftBar, or
Waybar. Every action it offers launches or copies an ordinary `hpc-compose`
command, so the CLI stays the source of truth.

> **Build note:** `hpc-compose-bar` ships in the repository under `companions/hpc-compose-bar/` and is built from a Rust source checkout (plus Swift on macOS); it is not yet bundled in the release installers.

## Supported platforms

| Surface | Platform | How it runs |
| --- | --- | --- |
| Menu bar app (`HpcComposeBar.app`) | macOS (Swift) | Native popover with job cards and notifications; calls `hpc-compose-bar`. |
| System tray icon (`hpc-compose-bar tray`) | Linux desktop (tray-enabled panel) | System tray icon via D-Bus (`StatusNotifierItem`). |
| Status line (`hpc-compose-bar render tmux\|swiftbar\|waybar`) | Linux or macOS | Prints a one-line status string from the last snapshot without touching the network. |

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

The macOS app polls automatically (every 30 seconds by default). You can customize polling or enable the Batch lynx icon in `~/.config/hpc-compose-bar/config.toml`:

```toml
poll_interval_seconds = 30
pet_enabled = false
```

On Linux, the tray and status lines display the last saved snapshot, so run `hpc-compose-bar poll` periodically (for example with a `systemd --user` timer or `cron`), and display it in `~/.tmux.conf` with:

```text
set -g status-right '#(hpc-compose-bar render tmux)'
```

*(If you just want a quick shell prompt segment for Starship, Zsh, Fish, or tmux without building `hpc-compose-bar`, `hpc-compose prompt` is built into the main CLI.)*

## Choose Batch the lynx

On **macOS**, open the menu bar popover, click **Options** (⋯) and choose
**Menu bar icon → Batch the lynx**. Select **GPU waveform** to switch back.
**Show Batch in popover** controls the small companion beside Refresh
independently of the menu bar icon.

On **Linux**, run `hpc-compose-bar tray --pet`. Add `--light` for a light
panel. For a **status line**, try `hpc-compose-bar render tmux --pet`
or substitute `swiftbar` or `waybar` for `tmux`. To keep Batch enabled in
the tray and status lines, set `pet_enabled = true` at the top level of
`~/.config/hpc-compose-bar/config.toml`.

### Read the face

**The eyes show the most urgent job state.** Closed eyes mean idle,
one open eye means progressing and two open eyes mean healthy. One wide
eye signals degradation. Two wide eyes call for action. Smiling eyes
mean completion. Batch carries a ticket only for a live completion.

[![Six job states shown with live, delayed, offline and sign-in icons](brand/batch-states.svg)](brand/batch-states.svg)

**The outline tells you how current the observation is.** A solid face
means live. An outline means the information is delayed. A slash across
one cheek means offline. A key means a cluster needs you to sign in.
In the last three cases, the eyes show the last known state.

On a text panel, `(o.o)` means healthy and `(^.^)` means completed.
A question mark replaces the nose for delayed or offline data. A key
or an ASCII `K` means sign-in is needed.

<details>
<summary>Compare the Linux tray and macOS menu bar</summary>

The Linux tray supplies transparent 24 and 48 pixel icons.

[![The Linux tray uses the same expressions, slash and sign-in key on a dark panel](brand/batch-linux.svg)](brand/batch-linux.svg)

The native macOS sheets show the GPU waveform first, then Batch. In each
group, rows show live, delayed, offline and sign-in data. Columns show
idle, healthy, progressing, degraded, action required and completed.
The final rows show poses and a blink.

<div class="batch-gallery">
  <div><a href="brand/macos-light.png"><img src="brand/macos-light.png" alt="All native icons on a light menu bar" width="300" loading="lazy"></a></div>
  <div><a href="brand/macos-dark.png"><img src="brand/macos-dark.png" alt="All native icons on a dark menu bar" width="300" loading="lazy"></a></div>
</div>

</details>

### Poses and blinks

Batch rests in the menu bar and perks up on hover. A change in the most
urgent state can trigger one short blink. In the popover, Batch looks
left and right while working, flattens both ears for an alert, hops on
completion and sleeps when idle. Reduce Motion and Low Power Mode
suppress animation.

[![Seven poses from rest through sleep, followed by three 30 millisecond blink frames](brand/batch-poses.svg)](brand/batch-poses.svg)

<details>
<summary>See Batch in the macOS popover with example jobs</summary>

<div class="batch-gallery">
  <div><a href="brand/popover-running.png"><img src="brand/popover-running.png" alt="A running example job with Batch looking left" width="350" loading="lazy"></a></div>
  <div><a href="brand/popover-completed.png"><img src="brand/popover-completed.png" alt="A completed example job with Batch carrying the ticket" width="350" loading="lazy"></a></div>
</div>

</details>

### Export a transparent icon

The `icon` command works offline. This example writes a completed
job icon to `batch.svg`. Choose a new filename to keep an existing file.

```bash
hpc-compose-bar icon --pet --state completed > batch.svg
```

For an offline job, use `--pet --state degraded --freshness offline`.
Choose a pose with `--pose hover-perk` or a blink frame with
`--pet --blink-frame 2` (frames 1 to 3). Run `hpc-compose-bar icon --help`
for all options.

See [Brand assets](brand-assets.md) for the full-color artwork and
ready-to-use transparent icons.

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
```

**Resume live polling** only when you want to check your configured
projects. This can contact remote clusters and send job notifications.

```bash
hpc-compose-bar poll
```

The macOS app polls on its own and would replace the example data within
seconds. To look at the demo there, use a throwaway state directory and start
the app's executable from the same shell so it inherits the variable:

```bash
HPC_COMPOSE_BAR_STATE_DIR="$(mktemp -d)" &&
  export HPC_COMPOSE_BAR_STATE_DIR &&
  hpc-compose-bar poll --demo
```

The executable is
`companions/hpc-compose-bar/macos/.build/bundle/HpcComposeBar.app/Contents/MacOS/hpc-compose-bar-app`.
Close that shell, or unset the variable, to return to real data.

## What the Actions Do

Use the companion with a CLI of the same version. `cancel` stops a job and
keeps its logs; `down` stops it and deletes its records. See
[`cancel` or `down`?](runbook.md#cancel-or-down)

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
| `shell --service <name>` | Opens an interactive [job step](glossary.md#job-step) next to the service of a running Slurm job | No, but runs inside the allocation |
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

See [`companions/README.md`](https://github.com/NicolasSchuler/hpc-compose/blob/main/companions/README.md) in the repository for card keys, acknowledgement rules, and rerun checks in detail.

## Related Docs

- [Brand assets](brand-assets.md)
- [Watch services and logs](watch.md)
- [Monitoring and reports](runtime-observability.md)
- [Submit a job](runbook.md)
- [CLI commands](cli-reference.md#remote-controlmaster-sessions)
