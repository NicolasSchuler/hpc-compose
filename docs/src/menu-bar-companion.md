# Menu bar and status line

`hpc-compose-bar` keeps an eye on tracked jobs while you work elsewhere. It
polls the projects you register, writes one `snapshot.json`, and shows it as a
macOS menu bar app, a Linux tray icon, or a status line in tmux, SwiftBar, or
Waybar. Every action it offers launches or copies an ordinary `hpc-compose`
command, so the CLI stays the source of truth.

<div class="batch-gallery">
  <div><picture class="diagram" style="margin: 0">
    <source media="(prefers-color-scheme: dark)" srcset="brand/popover-fleet-dark.png">
    <img src="brand/popover-fleet-light.png" alt="The macOS popover listing nine jobs from three clusters, most urgent first: one out of memory, one that needs action, one with 17 minutes left, one degraded, then healthy ones. Counts sit above the list, and the footer offers to sign in to a disconnected cluster." width="350">
  </picture></div>
  <div><a href="brand/popover-oom-dark.png"><img src="brand/popover-oom-dark.png" alt="An expanded card for a job that ran out of memory. It names the service and node, shows the evidence and the order of events, reports that the records check passed with one warning, and suggests raising slurm.mem or reducing the batch size." width="350"></a></div>
</div>

*What you get: your jobs across clusters, their live state, failure post-mortem with a `Try:` suggestion, and one-click actions in the menu bar.* The pictures show example jobs.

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

Register each project with `hpc-compose-bar add [PATH]` (pass `--dry-run` to
preview the entry first):

```bash
hpc-compose-bar add . --alias train --profile gpu --remote me@login.example
```

You can also edit `~/.config/hpc-compose-bar/projects.toml` directly. Use the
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

The macOS app polls automatically (every 30 seconds by default). On Linux, the
tray displays the last saved snapshot, so run `hpc-compose-bar poll`
periodically, for example with a `systemd --user` timer or `cron`.

Next, choose [how you are notified](#notifications-and-quiet-hours) or add a
[status line](#status-line-integrations-tmux-swiftbar-waybar).

*(If you just want a quick shell prompt segment for Starship, Zsh, Fish, or tmux without building `hpc-compose-bar`, `hpc-compose prompt` is built into the main CLI.)*

## Notifications and quiet hours

Alerts are sent while polling, by the computer that runs `hpc-compose-bar`
(your laptop or a login node), never by a compute node. If nothing polls,
nothing is sent. Turn on the channels you want under `[notifications]` in
`~/.config/hpc-compose-bar/config.toml`:

| Channel | Setting | Good to know |
| --- | --- | --- |
| macOS menu bar app | none | The app posts banners to Notification Center itself. |
| macOS without the app (SwiftBar, tmux) | `macos = true` | Uses `terminal-notifier` if installed, otherwise `osascript`. |
| Linux desktop | `linux_notify = true` | Off by default. Needs `notify-send`, and `poll` must run inside your desktop session. |
| tmux message | `terminal = true` | Shows the alert with `tmux display-message`. |
| Phone push | `ntfy_url = "https://…"` | One `https://` URL that ends in your [ntfy](https://ntfy.sh/) topic. Needs `curl`. |
| Your own program | `shell_hook = ["/path/to/program", "arg"]` | Receives each alert as JSON on standard input. |

On GNOME, the tray icon needs the AppIndicator extension. `notify-send`
alerts work without it.

**Quiet hours are on by default, from 22:00 to 07:00 local time.** Failures and
jobs that need action still alert immediately. Completions, degradations,
recoveries and sign-in notices wait, and the first poll after quiet hours sends
those that still apply. Set `enabled = false` under `[quiet_hours]` to get
everything at once.

**Treat an ntfy topic like a password.** Anyone who knows the URL can read your
alerts, which contain job names, job IDs and login hosts. Pick a topic that is
hard to guess, or use your own server. There is no setting for an access token.

**The hook runs directly, without a shell**, so `~`, `$VAR` and pipes in
`shell_hook` are not expanded. The JSON has `kind` (such as `job.failed`,
`job.needs_action` or `job.completed`), `title`, `body`, `urgent`, `job_id` and
`profile`. A hook that takes longer than 15 seconds is stopped.

### Polling and other settings

| Setting | What it controls |
| --- | --- |
| `poll_interval_seconds` | How often the macOS app polls, and when a status line starts to call its data old. Timers, SwiftBar and Waybar keep their own interval. |
| `[keepalive_policy]` | When remote clusters are polled automatically. By default that stops once no job is active; run `hpc-compose-bar poll --manual` to pick up jobs you submitted since. |
| `glance_mode` | How much a status line shows: all `counts`, only the `worst` state, or a single `icon`. |
| `terminal` | The terminal program that opens job commands. If unset, `$TERMINAL` is used, then the system default. |
| `hpc_compose_bin`, `ssh_bin` | Name or full path of each program. Use a full path if the companion cannot find it. |

### Full `config.toml`

Every setting is optional. This is the output of
`hpc-compose-bar config --print-defaults` for this version:

```toml
# hpc-compose-bar configuration (~/.config/hpc-compose-bar/config.toml)
# Every key shown below matches the built-in defaults unless commented out.

# Seconds between automatic background polls while at least one job is active.
poll_interval_seconds = 30

# Status-line density for `render tmux|swiftbar|waybar`: "counts", "worst", or "icon".
glance_mode = "counts"

# Show Batch the lynx instead of the GPU waveform in status lines and Linux tray.
pet_enabled = false

# Executable name or absolute path of the core `hpc-compose` CLI.
hpc_compose_bin = "hpc-compose"

# Executable name or absolute path of OpenSSH (`ssh -O check` 0-packet guard).
ssh_bin = "ssh"

# Optional terminal program for `hpc-compose-bar open` hand-offs.
# Examples: "Terminal.app", "iTerm2", "ghostty", "kitty", "wezterm", "alacritty".
# terminal = "Terminal.app"

# Controls automatic polling of remote SSH clusters (never prompts for 2FA):
#   mode = "while_jobs_active"  - poll remote clusters only while a job is active (default)
#   mode = "manual"             - never poll remote clusters automatically (`poll --manual` only)
#   mode = "cap_hours"          - poll for up to `cap_hours` after an SSH session opens
[keepalive_policy]
mode = "while_jobs_active"
# cap_hours = 8

# Local wall-clock quiet hours (24-hour HH:MM). Non-urgent alerts (completions,
# degradations, recoveries, sign-in notices) wait until quiet hours end; urgent
# failures always alert immediately.
[quiet_hours]
enabled = true
start = "22:00"
end = "07:00"

# Outbound notification sinks for alert transitions.
# Note: the macOS menu bar app posts native banners from snapshot.json directly
# and runs polls with `--no-desktop-notify` so desktop banners never duplicate.
[notifications]
# macOS desktop notifications via `terminal-notifier` / `osascript` for CLI polls.
macos = false
# Terminal multiplexer message via `tmux display-message`.
terminal = false
# Linux desktop notifications via `notify-send` (off by default).
linux_notify = false
# Optional https:// ntfy push endpoint (sent via `curl --config -`, never in argv).
# ntfy_url = "https://ntfy.sh/your-private-topic"
# Optional argv-only local command receiving alert JSON on stdin (never `sh -c`).
# shell_hook = ["/usr/local/bin/my-alert-hook", "--source", "hpc-compose-bar"]
```

An unknown key is an error, not a silent default: `poll_interval` stops with
`did you mean 'poll_interval_seconds'?`. After an edit, run
`hpc-compose-bar config` to check the file and see the settings in effect.

## Status-line integrations (tmux, SwiftBar, Waybar)

`render` prints the last saved snapshot and never uses the network; `poll`
updates that snapshot. SwiftBar and Waybar below do both. An automatic poll only
reuses an SSH session you already opened, so it cannot trigger a login or 2FA
prompt.

### tmux

Add this to `~/.tmux.conf`:

```text
set -g status-right '#(hpc-compose-bar render tmux)'
```

If your font lacks some of the symbols, use letters instead:

```text
set -g status-right '#(hpc-compose-bar render tmux --ascii)'
```

This only displays the snapshot. Keep it fresh with the macOS app, or run
`hpc-compose-bar poll` from a `systemd --user` timer or `cron`.

The line shows a count after each symbol, such as `✗3 ▲1 ◐1 ●3 ✓1 ⚿1`:

| Symbol | `--ascii` | Meaning |
| --- | --- | --- |
| `✗` | `x` | Jobs that need attention |
| `▲` | `!` | Degraded jobs |
| `◐` | `~` | Jobs that are queued or starting |
| `●` | `*` | Healthy jobs |
| `✓` | `+` | Completed jobs you have not acknowledged |
| `⚿` | `K` | Clusters that need you to sign in |
| `·` | `-` | Nothing to report |

A word at the end, such as `5m old` or `offline`, means the data is not
current. `hpc?` means there is no readable snapshot yet; run
`hpc-compose-bar poll`.

### SwiftBar

Save this as `hpc.30s.sh` in your SwiftBar plugin folder, for example
`~/Library/Application Support/SwiftBar/Plugins/`. The `30s` in the name makes
SwiftBar run it every 30 seconds.

```bash
#!/bin/bash
# SwiftBar starts plugins with a short PATH, so add the usual install locations.
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

hpc-compose-bar poll >/dev/null
hpc-compose-bar render swiftbar
```

Make it executable:

```bash
chmod +x ~/Library/Application\ Support/SwiftBar/Plugins/hpc.30s.sh
```

For plain ASCII symbols, change the last line to
`hpc-compose-bar render swiftbar --ascii`. If you also run the macOS app,
remove the `poll` line, because the app already polls.

### Waybar

Add the module to `~/.config/waybar/config.jsonc` and list
`"custom/hpc-compose"` in `modules-left`, `modules-center` or `modules-right`:

```jsonc
"custom/hpc-compose": {
  "exec": "hpc-compose-bar poll >/dev/null; hpc-compose-bar render waybar",
  "return-type": "json",
  "interval": 30,
  "tooltip": true,
  // Click to poll now, even when automatic polling is paused.
  "on-click": "hpc-compose-bar poll --manual"
}
```

For plain ASCII symbols, use `hpc-compose-bar render waybar --ascii` in `exec`.
If Waybar cannot find the program, write its full path, such as
`$HOME/.cargo/bin/hpc-compose-bar`.

For matching colors, copy
[`companions/hpc-compose-bar/contrib/waybar.css`](https://github.com/NicolasSchuler/hpc-compose/blob/main/companions/hpc-compose-bar/contrib/waybar.css)
to `~/.config/waybar/hpc-compose.css` and add
`@import "hpc-compose.css";` at the top of `~/.config/waybar/style.css`.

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
left and right while working, flattens both ears for an alert, hops
once when a job completes and sleeps when idle.

In a long list, healthy and starting running rows draw a ring around the
job's dot showing how much of its time limit is used. The ring turns amber at
75 % and orange at 90 %; once a walltime warning triggers, the row switches to
the warning clock icon instead. A service that has just become ready glows for
two seconds while the popover is open.

Reduce Motion and Low Power Mode suppress the hop, the glow and the blink.

[![Seven poses from rest through sleep, followed by three 30 millisecond blink frames](brand/batch-poses.svg)](brand/batch-poses.svg)

<details>
<summary>See Batch in the macOS popover with example jobs</summary>

<div class="batch-gallery">
  <div><a href="brand/popover-running.png"><img src="brand/popover-running.png" alt="A healthy example job with its progress, CPU use, two services and action buttons, with Batch beside Refresh" width="350" loading="lazy"></a></div>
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

In the macOS app, open **Options** (⋯) and choose **Show example data** to
browse example jobs without touching your real `snapshot.json`, polling, or
alerts; click **Leave** or press `Esc` to return to your own jobs. To load
`poll --demo` from the CLI into the app without its background poller replacing
the snapshot, use a throwaway state directory and start the app's executable
from the same shell so it inherits the variable:

```bash
HPC_COMPOSE_BAR_STATE_DIR="$(mktemp -d)" &&
  export HPC_COMPOSE_BAR_STATE_DIR &&
  hpc-compose-bar poll --demo
```

The executable is
`companions/hpc-compose-bar/macos/.build/bundle/HpcComposeBar.app/Contents/MacOS/hpc-compose-bar-app`.
Close that shell, or unset the variable, to return to real data.

## Use the macOS Popover

The five counts at the top are also the filters. Click one to list exactly
those jobs, and click it again to list all jobs. **Waiting** means queued or
starting. A ring instead of a dot means that the state of at least one of
these jobs is only last known.

A card says what is wrong, what to try, and offers the one action that helps
most. The drawer (**Details** on failures, **`N` services** when a job has
services, or **More** otherwise) holds the evidence, services, and further
actions. Right-click a job for every action.

| Key | Action |
| --- | --- |
| `↑` `↓` | Select a job |
| `⌘1` to `⌘9` | Select the first to ninth job |
| `Space` | Open or close the selected job |
| `Return` | Run the main action of the selected job, such as **Watch** |
| `⌘L` | Open the logs of the selected job |
| `⌘C` | Copy the ID of the selected job |
| `Esc` | Clear the search, the selection, then the filter; then leave example data (if open) or close |
| `⌘R` | Poll now |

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
| `cancel --graceful` (**Stop…** in the app) | Stops a running job's services and keeps its records | Yes |
| `cancel` (**Withdraw…** in the app) | Removes a job that has not started yet and keeps its records | Yes |
| `up` (rerun) | Submits the current contents of the original Compose files as a new job; the app previews the command first | Yes, submits a new job |
| `down --graceful` | Stops the job and deletes its tracked state | Yes |

The companion never adds `--yes`, which preserves CLI confirmation whenever
`hpc-compose` requires it: for every `down`, and for every `--remote` `cancel`.
A local or on-cluster `cancel` of a tracked `--job-id`, `restart`, and
`hpc-compose-bar open --action rerun` run as soon as they reach the terminal.
The macOS app asks first in its own dialog, which says whether the terminal
will ask again.
`hpc-compose-bar open --dry-run --json` prints the command with its target
(job, profile, remote host, project directory, Compose files) and any warning
about the target, without running it. `hpc-compose-bar copy` exits with
status 1 and prints the command when no clipboard program accepts it.

`hpc-compose-bar ack` and `hpc-compose-bar snooze` only mark a card as seen or
mute it for a while; they send nothing to Slurm. An acknowledgement covers the
outcome of one finished attempt: it is refused while the job still runs, and
it lapses when the job runs again (requeued or restarted), so a later failure
alerts again. A snooze never mutes a failure.

In the macOS app the same two are **Mark as Seen** and **Snooze 1 Hour**: in an
open card, in its right-click menu, and on the notification itself.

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
