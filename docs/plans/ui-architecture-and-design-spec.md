# `hpc-compose` UI Architecture, Visual Design System, `watch` TUI Redesign & Offline HTML Dashboard Spec

> **Comprehensive UI Engineering Blueprint** — Synthesized from two primary-source external design audit passes (170+ repo reads and 170+ live web searches/fetches across macOS/Linux menu-bar apps, Slurm monitors, elite TUIs, trace viewers, and ML/HPC dashboards), verified directly against the repository.
> **Date:** December 9, 2026
> **Related docs:** [icpe2027-consolidated-assessment.md](icpe2027-consolidated-assessment.md) · [icpe2027-ideas-and-improvements.md](icpe2027-ideas-and-improvements.md) · [icpe2027-artifact-plan.md](icpe2027-artifact-plan.md)

---

## 0. Executive Summary & Key Verified Corrections

**Core architectural verdict across all three UI surfaces:**

1. **Ambient bar (`hpc-compose-bar`, separate repo):** Build **one small Rust CLI ("One Brain, Many Faces")** with zero resident daemon, zero HTTP client, and zero Apple Developer ID notarization needed, letting existing hosts draw it — **`tmux` first, SwiftBar second, Waybar third** (2-day MVP). Add thin native edge shells (macOS Swift `MenuBarExtra`/macOS 27 session API + Linux `ksni` D-Bus tray) only after ICPE submission. **Reject Tauri v2, pure-Rust GUI tray frameworks, and loopback HTTP servers.**
2. **Terminal UI (`src/watch_ui.rs`):** Keep the existing **hand-rolled `crossterm` pure-function row renderer** (`render_watch_frame` + `FrameRenderer`, zero third-party TUI framework dependency). Land **~1.5 days of high-ROI pre-freeze fixes** (dedicated never-truncated attention row, `y`-only confirmation modal for `r`, overlay/profile-preserving command hints, `STOP` label, fleet watts, terminal summary hold frame), then add PTY-backed `watch --remote`, evidence/cancel modals, phase strip, and wide-mode telemetry band.
3. **Interactive offline dashboard (`stats --html`, `diff --html`, `jobs export --report`):** Single-file, **zero-CDN**, browser-enforced `Content-Security-Policy: default-src 'none'` HTML report inlining **uPlot** (47.9 KB minified Canvas 2D) for smooth 100k-point synchronized timelines + **one Rust SVG writer** for crisp `@media print` and **"Export Paper Figure (SVG)"**, plus a self-verifying JS-vs-Rust trust check and multi-run `HostFacts` confounder detection.
4. **Unified framing across all three surfaces:** One single **evidence-completeness & colorblind-safe visual contract** (one JSON token file) rendered consistently in the TUI attention row, the ambient bar, the offline report's trust strip, the multi-run comparison guardrails, and ICPE Figure 2.

### Critical Repository Corrections Caught During Verification

- **`src/watch_ui.rs` is a pure hand-rolled `crossterm` renderer (no widget-framework crate):** It uses `crossterm = "0.29"` (`Cargo.toml:55`) with a pure `render_watch_frame(model, w, h) -> Vec<String>` renderer (`L3524`) diffed by `FrameRenderer` (`L5402–5481`), ideal for golden-frame tests and ASCII twins.
- **`collector_coverage_summaries(..., 1)` (`watch_ui.rs:1429`) is NOT a live defect:** `effective_collector_coverage` (`src/job/telemetry.rs:383–412`) takes `max(stored, passed)`. What actually hides multi-node degradation is `header_gauge_row` (`L3853–3855`) appending warnings after 90+ gauge cells where `truncate_cell` slices them off silently with no ellipsis.
- **Unconfirmed `r` restart hazard:** Pressing `r` in `watch` immediately calls `request_service_restart` (`watch_ui.rs:2811–2824`) with zero confirmation — right next to `R` (refresh) and `e` (error jump), risking accidental invalidation of a measurement run.
- **`Tab` focus cycling already exists** (`watch_ui.rs:3380, 2648–2653`); **`SubmissionRecord` already stores `overlay_files` and `cluster_profile`** (`src/job/model.rs:24, 76`), so fixing dropped overlays/profiles in copied hints requires no new schema fields.
- **`src/job/diff.rs` (`JobMatrixReport`) never reads `HostFacts` (`host.json`)**, leaving GPU-model confounders (`A100-80G` vs `H100-80G`) invisible in multi-run comparisons today.
- **Zero-core-change 2FA fetch guard works TODAY:** `HPC_COMPOSE_REMOTE_SSH_OPTS` (`src/commands/runtime/remote.rs:38, 881–893`) has highest SSH first-value-wins precedence, so `hpc-compose-bar` can inject `-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=/usr/bin/false -o ConnectTimeout=5` immediately after local `ssh -O check`.

---

## 1. Prior-Art Software & Design Element Research

> **Contemporaneous Prior-Art Perspective & Code Reuse:** Nearly all close ambient prior art (`SlurmHUD`, `SlurmBar`, `CodexBar`, `Codex pets`, `Claude /buddy`) is very recent (2025–2026). That validates real researcher demand for calm, glanceable visibility, while none of the Slurm menu bars provides declarative multi-service specs, semantic phases, coverage-aware telemetry/energy, watchdog diagnostics, or sealed RO-Crate provenance — confirming `hpc-compose` operates at a much deeper systems layer. When implementing Stages 4–5, we can directly draw from and adapt relevant open-source code/patterns in compatible-licensed prior-art repos (`SlurmHUD`, `SlurmBar`, `CodexBar`, `uPlot`, `ksni`, `turm`, `nvitop`, etc.) with proper license verification and attribution.

### 1.1 Ambient Status Bars, Slurm Monitors & Pets

| Prior Art | Adopt | Reject | Maps To |
| :--- | :--- | :--- | :--- |
| [SlurmHUD](https://github.com/sunfly04/slurm-hud) | `ssh -O check` before every refresh + `ProxyCommand=/usr/bin/false`; `"AUTH REQUIRED"` state; network backoff to 15m; explicit `N/A` / `STALE` instead of zeros; pauses when locked. *(Note: no phases, coverage, energy, or provenance — our differentiation!)* | Default `directLogin: true` (one live auth attempt) | Verbatim socket-only fetch guard |
| [SlurmBar](https://github.com/yuchengwang-stat/slurmbar) | `"Connect in Terminal"` button; array fold into 1 row + 1 alert; zero activity when locked/asleep; command audit log; window fallback when notch hides icon | `ControlPersist=12h` silently extended indefinitely by polling | Array roll-up, audit log, explicit keepalive cap |
| [CodexBar](https://github.com/steipete/CodexBar) ([UI doc](https://github.com/steipete/CodexBar/blob/main/docs/ui.md)) | 18×18pt template icon; failed refresh dims icon & turns bars neutral; en-dash `—` for missing values; tabular numerals for numbers only; hard continuous-duration ceiling on loading animations; background paths fail/skip instead of requesting auth | One status item per provider; 116-provider sprawl | Neutral stale state, `—` nulls, animation cap |
| [Tailscale](https://tailscale.com/blog/macos-notch-escape) | Second entry point outside menu bar; expiry countdown prominent near expiry | Fragile notch-occlusion detection (false positives & broken on macOS 27) | Session ledger countdown + `tmux`/CLI fallback |
| [OrbStack](https://docs.orbstack.dev/menu-bar) | Compose project grouping → services; per-row `"Open logs & terminal"`, copy ID | Running mutating verbs straight from menu | Job → services grouping; mutating verbs hand off to terminal |
| [Raycast Menu Bar](https://developers.raycast.com/api-reference/menu-bar-commands) | Run-to-completion commands restored from cached snapshot (no resident daemon) | Long bar titles | Run-to-completion `hpc-compose-bar` CLI + `snapshot.json` |
| [Stats](https://github.com/exelban/stats) & [iStat Menus 7](https://bjango.com/help/istatmenus7/hiddenitems/) | Disclosing module CPU cost; single combined item with user-selectable glance mode | Always-on live graphs in menu bar; multiple status items | Single status item; 3 glance modes (`icon` / `worst` / `counts`) |
| [SwiftBar](https://github.com/swiftbar/SwiftBar), [Waybar](https://github.com/Alexays/Waybar/wiki/Module:-Custom), [tmux](https://man.openbsd.org/tmux), [SNI](https://wiki.freedesktop.org/Specifications/StatusNotifierItem/StatusNotifierItem/) | `color=light,dark` & `OS_LAST_WAKE_TIME` (SwiftBar); multi-class CSS array (Waybar); non-blocking `#()` cached render (tmux); `Status` + `OverlayIconName` (SNI) | SwiftBar `sfconfig`/cold-launch URL crashes (2.1.2-beta-5); assuming GNOME tray exists | 2-day host renderers (`tmux`, SwiftBar, Waybar) + Linux `ksni` |
| [RunCat](https://www.ctrl.blog/entry/macos-runcat/), Codex pets, [Claude `/buddy`](https://claudefa.st/blog/guide/mechanics/claude-buddy) | Pure state-readout skin; 3-frame cap; ASCII parity; Core Animation if anything ever pulses | Perpetual per-frame image swaps (7–8% CPU; 55–58% WindowServer bug on macOS 27.0); pets with needs/moods/gamification | Opt-in 18×18pt static template pet with one-shot 3-frame transitions |
| [Vibe Notch](https://github.com/farouqaldori/vibe-notch) / [Vibe Island](https://vibeisland.app/) | — | Approving mutating actions from an ambient overlay | Mutating actions always hand off to terminal confirmation |

### 1.2 Elite TUIs, Trace Viewers & ML/HPC Dashboards

| Prior Art | Adopt | Reject | Applies To |
| :--- | :--- | :--- | :--- |
| [k9s](https://github.com/derailed/k9s) & [gh-dash](https://www.gh-dash.dev/getting-started/usage/) | Confirm modal on destructive actions; `--readonly` mode; context-sensitive footer + `?` help overlay | Single-key unconfirmed kills (`ctrl-k`, today's `r`); `:` command language for ~35 actions | `watch` TUI |
| [nvitop](https://github.com/XuehaiPan/nvitop), [btop](https://github.com/aristocratos/btop), [lazydocker](https://raw.githubusercontent.com/jesseduffield/lazydocker/master/docs/keybindings/Keybindings_en.md) | Responsive auto layout by terminal size + manual toggle; 8-level block ramp + guaranteed ASCII fallback (not braille); `1`–`9` panel/row selection | Assuming UTF-8/braille fonts over SSH; cutting the highest-priority warning first | `watch` TUI |
| [turm](https://github.com/kabouzeid/turm) & [tmux Clipboard](https://github.com/tmux/tmux/wiki/Clipboard) | Poll shared FS & read only appended bytes (no `inotify` on NFS); treat OSC-52 clipboard over SSH as best-effort | Re-parsing whole metrics files every tick; asserting `"copied"` when tmux `set-clipboard external` drops it | `watch` TUI |
| [Perfetto UI](https://perfetto.dev/docs/visualization/perfetto-ui) | Drag area selection defining synchronized analysis window across tracks + "Current Selection" inspector drawer | Presenting browser-computed window numbers as authoritative reported figures | Offline HTML report |
| [ClusterCockpit](https://clustercockpit.org/docs/webinterface/views/job/) & [Grafana](https://grafana.com/docs/grafana/latest/visualizations/panels-visualizations/visualizations/state-timeline/) | Missing metrics/nodes as first-class UI elements; `"Never"` connect null values (visible gaps); per-node min/max/avg | Bridging telemetry gaps or drawing absent samples as `0` | Both TUI & HTML |
| [W&B](https://docs.wandb.ai/models/app/features/panels/run-comparer), [MLflow](https://docs.gcp.databricks.com/en/mlflow/runs.html), [ClearML](https://clear.ml/docs/latest/docs/webapp/webapp_exp_comparing/), [Aim](https://aimstack.readthedocs.io/en/latest/ui/pages/explorers.html) | Show-only-differences factor matrix; aligning x-axis by semantic event/phase rather than absolute wall clock | Silently averaging runs with uncontrolled confounders or partial coverage | HTML comparison UI |
| [uPlot](https://github.com/leeoniya/uPlot) & [inferno](https://github.com/jonhoo/inferno) | Tiny zero-CDN artifacts (uPlot 47.9 KB minified Canvas 2D: 166k pts in 25 ms, built-in cursor sync & zoom); self-contained vector SVG | CDN loaders; megabyte JS bundles (Plotly 3.6 MB, ECharts 1 MB, Vega-Lite 700–780 KB) | Offline HTML report |

---

## 2. `hpc-compose-bar` Stack Decision & Architecture

### 2.1 Why Hybrid Rust CLI ("One Brain, Many Faces") Wins

| Criterion | Native Swift | Tauri v2 | Pure-Rust GUI (`iced`/`egui`/`gpui`/`slint`) | Script-First Rust CLI | Local Web UI (`127.0.0.1`) | **Hybrid (Recommended)** |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Binary / Idle RAM** | 3–8 MB / ~35 MB | 3–15 MB / 30–100 MB | 5–20 MB / 20–80 MB (9/10 poll tray on 50–100 ms timer) | Low single-digit MB / **0 MB resident** | ~10–20 MB + tab | **0 MB now**; ~35 MB optional shell later |
| **macOS 27 exposure** | Medium (`MenuBarExtra` / new session API) | **High** (left-click broke until `tray-icon 0.25.1` / Tauri 2.12; no hover) | **High** (`egui` can't start hidden; `iced` no tray; `gpui` can't anchor popups; `Slint 1.17` menu-only) | **Low** (text/menu hosts) | Low | **Low now** |
| **Linux / Wayland** | None | **Tray clicks unsupported** | Menu-only / no popup anchoring | Waybar, Polybar, `tmux` | Any browser | Waybar/`tmux` now + `ksni` D-Bus tray later |
| **Notification actions** | Full | **Mobile-only (missing on desktop!)** | Linux-only | Click-through now; `terminal-notifier 3 -action` / `notify-send -A` | None practical | Click-through now; full native later |
| **Packaging / Notarization** | Requires paid Apple Developer ID for Homebrew Cask (closed to un-notarized `.app` since 2026-09-01) | Same + Linux packages | Same | **Homebrew formula / tarball — zero notarization!** | Same | **Zero notarization now** |
| **Security & Actuator Surface** | Clean | Clean | Clean | Clean (argv-only subprocess) | **Rejected** (HTTP-triggerable terminal actuator; localhost/DNS-rebinding risk) | Clean |
| **Build Effort** | 8–12 days | 10–14 days | 12–18 days | **2 days** | 4–6 days | **2 days MVP + 2 weeks post-ICPE** |

### 2.2 Process & Security Boundaries

- **Share the JSON Schema contract, not Rust internals:** `hpc-compose-bar` lives in a separate repo, invokes `hpc-compose ... --format json` as a subprocess from the project root, checks `schema_version == 1`, and tests fixtures against `hpc-compose schema --output <cmd>`.
- **Fail-closed 2FA fetch guard (zero packets on expired sessions):**
  1. Local routing-table/DNS check only for `offline` (never probe port 22 — pre-auth TCP closes can trigger strict ban rules).
  2. Local `ssh -O check` against `~/.ssh/cm-%r@%h:%p` (`src/commands/runtime/ssh_hint.rs:13`) → missing socket immediately yields `auth_required` with **0 packets**.
  3. Inject `HPC_COMPOSE_REMOTE_SSH_OPTS="-o BatchMode=yes -o ControlMaster=no -o ProxyCommand=/usr/bin/false -o ConnectTimeout=5"` → if master vanishes mid-poll, SSH fails locally on the laptop instead of knocking on `sshd`.
  4. **Explicit keepalive policy** (`manual | while_jobs_active | cap_hours = N`) because any poll `< 10m` resets OpenSSH's `ControlPersist=10m` timer.
  5. **Acceptance test in `scripts/devcluster_otp_e2e.sh`:** With no master socket, a bar poll MUST add **0 lines** to `sshd`'s auth log.
- **Safe terminal hand-off:** Build commands strictly as argument arrays; validate job IDs against `^[0-9]+(_[0-9]+)?$`; never interpolate remote-supplied job names or error text; never pass `--yes` on mutating verbs; support clipboard baseline + Terminal.app, iTerm2, Ghostty ≥1.3, kitty (`kitten @ launch`), WezTerm (`wezterm cli spawn`), and `$TERMINAL -e`.
- **Verified host/implementation caveats to respect:**
  - `tmux` inserts the **last** line of `#()` output (not the first); `●` lives in `src/term.rs:464` while the other 5 glyphs live in `src/watch_ui.rs:3562-3580` (with ASCII fallbacks at `L3582`).
  - Measure whether `ssh -O check` alone resets OpenSSH's `ControlPersist=10m` idle timer before finalizing the keepalive UI copy.
  - `Formula/hpc-compose.rb:5` is currently pinned at `0.1.52` until `v0.4.0` is tagged and its automated Homebrew PR merges.
  - `macOS 27` `MenuBarAgent` behavior and SwiftBar 2.1.2-beta-5 workarounds come from third-party reports and must be spot-checked on target hardware before Week 1 native-shell work.
- **Two-Day MVP vs. Two-Week Post-ICPE Roadmap:**
  - *Day 1:* Config + `projects.toml`, fail-closed fetch guard, provisional `scheduler.*`-based attention×freshness reducer, atomic `snapshot.json`, `tmux` + Waybar renderers, schema-checked fixtures, `--demo` mode.
  - *Day 2:* SwiftBar text-glyph renderer (dodging SwiftBar `sfconfig`/image bugs on macOS 26+), ledger-first notifications (`terminal-notifier 3` / `notify-send -A` / `swiftbar://notify`), terminal `open` hand-off, wake detection, audit log.
  - *Weeks 1–2 (post-Feb 4):* Thin native macOS Swift shell reading `snapshot.json` (plus macOS 27 `NSStatusItemExpandedInterfaceSession`), Linux `ksni` D-Bus tray adapter, array roll-ups, keepalive UI, and optional pet skin.

---

## 3. Unified Visual Design System (Single JSON Token Source)

Store all tokens in one JSON file feeding `hpc-compose-bar`, the offline HTML report stylesheet, and ICPE Figure 2 plotting scripts (`watch` TUI shares the same token names/mappings constrained to ANSI-16 per `src/term.rs:342`).

### 3.1 Six Hard Visual Rules

1. **Shape carries state** — color only reinforces (`✗` / `▲` / `●` / `◐` / `✓` + key glyph `⚿`).
2. **Color fills glyphs and gauges, never prose** — body copy stays neutral.
3. **Filled means observed live; hollow means last known / stale.**
4. **One hue = one meaning everywhere:** Green = healthy/compute · Amber = degraded/undeclared idle · Vermilion = action required · **Blue = sign-in/2FA session** *(safest hue against vermilion across protanopia, deuteranopia, and tritanopia!)* · Purple = power/energy · Grey/45° hatch = not observed.
5. **Vermilion never appears in telemetry; amber is never darkened** *(darkening amber to `#C77700` collapses CIE76 distance from vermilion under deuteranopia to ~2 — use a 1 pt `#7A4B00` keyline in Light mode instead!)*.
6. **Mandatory 45° hatching for `not observed`** *(under deuteranopia both greens turn grey; only hatching separates `declared idle` from `not observed`)*.

### 3.2 Typography & Numeric Discipline

- **Fonts:** macOS `SF Pro` + `SF Mono`; Linux `Inter, "Noto Sans", system-ui` + `"JetBrains Mono", "DejaVu Sans Mono"`. Scale: `15/20` metric value (`tabular-nums`), `13/16` headline/body, `12/15` secondary, `11/14` label/mono job ID, `10/13` timestamp (`tabular-nums`, Apple's stated minimum).
- **Anti-jitter numeric rules:** Nothing ticks in the menu bar; `tabular-nums` on every live number; integers for `%` (4-char field) and `W`; 3 sig figs for `Wh` (switching to `kWh` at 1000 Wh); `2h 14m` countdown switching to `1:42` under 2m; **`—` (en-dash) for null/unobserved, never `0`**; figure space `U+2007` on text surfaces; **job IDs are never truncated**.

### 3.3 Color Tokens (WCAG 2.1 AA, CIELAB & Machado-2009 Verified)

| Group | Token / Role | Light & Print | Dark | Notes / Text Fallback |
| :--- | :--- | :--- | :--- | :--- |
| **Neutrals** | `surface.base` / `card` / `inset` | `#F5F5F7` / `#FFFFFF` / `#EBEBF0` | `#1C1C1E` / `#2A2A2D` / `#141416` | Hairline `#E2E2E7` / `#3A3A3F`; control border `#8A8A8F` / `#7C7C82` |
| | `text.primary` / `secondary` / `muted` | `#1D1D1F` / `#515154` / `#6E6E73` | `#F5F5F7` / `#C7C7CC` / `#98989D` | All ≥ 4.66:1 WCAG AA on `base`/`card`; **forbid `text.muted` prose on Light `surface.inset`** (`4.27:1` — use `text.secondary` `6.66:1` for prose; `text.muted` on `inset` is valid for non-text 45° hatch ≥ 3:1 only) |
| **Attention** | `action_required` (`✗`) | fill `#D55E00`, label `#B34E00` | fill `#D55E00`, label `#FF7A33` | Banner tint `#FAECE0` / `#453226` (Light label on tint `4.53:1`) |
| | `degraded` (`▲`) | fill `#E69F00` + **1 pt `#7A4B00` keyline** | fill `#E69F00` (no keyline) | Banner tint `#FCF3E0` / `#483D26` |
| | `healthy` (`●`) | `#007A59` | `#2FC99F` | Banner tint `#E0EFEB` / `#2B433F` (Light label on tint `4.51:1`) |
| | `progressing` (`◐`) / `completed` (`✓`) | `text.primary` / `text.secondary` | `text.primary` / `text.secondary` | Neutral tint |
| **Freshness** | `auth_required` (`⚿`) | glyph/card `#0072B2`, **banner label `#00669E`** | `#56B4E9` | Cluster jobs go hollow; tint `#E0EEF6` / `#31404B` (`#00669E` on `#E0EEF6` = `5.22:1` WCAG AA; `#0072B2` alone on `#E0EEF6` is `4.38:1` — glyph-only inside banner!) |
| | `stale` / `offline` | `text.muted` (hollow glyph) | `text.muted` (hollow glyph) | `"as of 14:32"` / `"offline · VPN?"` |
| **Telemetry** | `useful_compute` | `#007A59` (`L* 45`) | `#2FC99F` (`L* 73`) | `█` — print greyscale step 1 |
| | `declared_idle` | `#A8DCCB` (`L* 84`) | `#33876F` (`L* 51`) | `▒` — print greyscale step 3 |
| | `undeclared_idle` | `#E69F00` (`L* 71`) | `#E69F00` | `▓` — print greyscale step 2 |
| | `not_observed` | `surface.inset` + **45° 1 pt hatch @ 4 pt pitch** | Same | `╱` (ASCII `/`) |
| | `power_energy` | `#AA3377` | `#D98BBB` | Magenta; plot on separate panel in Figure 2, never dual y-axis |

### 3.4 Geometry, Menu-Bar Notch Budget & Optional Pet

- **Menu bar (14" MacBook Pro notch leaves ~664 pt total):** `18×18 pt` (`36×36 px @2×`, 16×16 live area, ≥1.5 pt strokes) template icon — default `Icon` mode `≤ 28 pt`, `Worst` (`✗1`) `≤ 46 pt`, `Counts` (`✗1 ▲1 ●2 ⚿1`, `9+` cap) `≤ 92 pt`. Zero custom views or embedded buttons (macOS 27 `MenuBarAgent` compatibility).
- **Popover:** `380 pt` wide (`360–420`), dynamic `200–540 pt` height, sticky `44 pt` header + sticky `28 pt/row` (max 3 rows) Session Ledger footer, `8 pt` grid (`4 pt` half-steps), `52 pt` collapsed card, ≥`28 pt` hit targets, full keyboard control (`↑/↓`, `Space`, `Enter`, `⌘L`, `⌘C`, `⌘R`, `⌘1–9`, `Tab`, `Esc`).
- **Default icon:** Three stacked rounded bars (`12×3 pt`, services in one allocation) + `7×7 pt` bottom-right attention gem; freshness turns stack to 1 pt outline (and replaces middle bar with a key for `auth_required`) — 18 static template images total.
- **Optional pet (off by default, WCAG 2.2.2 compliant):** 18-unit rounded-rect silhouette + ear tufts + eye cut-outs (`asleep` / `half-open` / `open` / `one eye wide` / `both wide + ✗` / `arc eyes`), ASCII parity `(-.-)` `(o.-)` `(o.o)` `(O.o)` `(O.O)` `(^.^)`, **static when idle (0 timers)**, 3-frame 90 ms one-shot blink on state change (≤ once/10s), opt-in Core Animation pulse disabled on battery, reduced motion, and macOS 27 until WindowServer cost is verified.
- **Edge cases:** 15+ jobs → top 6 cards + `"+9 more healthy"`; 50-task array → 1 row from `array.state_counts` + `rerun_array`; long job names use **middle ellipsis** keeping the seed/tail (`llama-eval…seed-42`); partial coverage hides allocation-wide idle totals (`docs/src/runbook.md:184–186`).

---

## 4. Deep Redesign of the `watch` TUI (`src/watch_ui.rs`)

### 4.1 Prioritized Bug & Gap Inventory

- **High (Fix before freeze — ~1.5 days total):**
  1. **Dedicated attention row + `fit_segments` helper (0.5d):** Remove warnings from the end of `header_gauge_row` (`L3853–3855`) where `truncate_cell` slices them off silently; never drop the attention row above 9 rows (below 9 rows show alert count in title); replace false `"all N services healthy"` (`L3963–3974`) with factual state counts (`2 ready · 1 running · 1 done`) + priority-ordered long/short warning forms + `v evidence`.
  2. **Hint correctness & honest clipboard wording (0.25d):** Extract shared `HintContext { remote, files, profile }` + `followup_command(...)` used by both `command_hint_for_key` (`L5325`) and `remote_followup_hints` (`remote.rs:2706`) reading `record.compose_files()` & `record.cluster_profile`; fix `y` (`L2688–2702`) to populate `command_hint` for exit fallback and phrase notice honestly as `"sent to clipboard (OSC 52)"`.
  3. **Confirmation modal for `r` (0.25d):** Add `InputMode::Confirm` (`L320–326`) requiring **`y` only** (`Enter` intentionally does nothing; `Ctrl-C` still quits; any other key dismisses) so accidental `r` never ruins a live run.
  4. **Quick polish (0.25d):** Render `stopped` as info-tone `STOP` (`L5071–5095`, matching `term.rs:573–582`); print already-computed fleet `W` in GPU gauge (`L1541–1542` vs `L3822–3843`); priority-order footer segments at 80 cols ending in `…`; make walltime ≥90% and probe errors attention items (fixing `footer_status` L4026–4063 hiding probe errors for 4s behind key notices); make `term.rs:573–582` `service_status` exit-code-aware.
  5. **Terminal summary on hold frame (0.25d):** Run one `summary: true` snapshot when the job transitions to terminal (zero per-tick re-parsing cost) so final `kWh`, `idle`, and `coverage` appear on the held frame. *(Live per-tick energy/idle requires refactoring `build_run_telemetry_summary_bounded` into a shared fold accumulator post-freeze so MIG deduplication at `telemetry_summary.rs:230–255` never drifts.)*
- **Medium (Post-freeze / Wave 2):**
  1. **PTY-backed `watch --remote --watch-mode tui` (~1d):** Generalize `force_line_watch` in `FollowupAdjustments` (`remote.rs:617–631`) with `tty: true` (`ssh -t`, never `-tt`), pass hidden `--hint-remote`, `--hint-file`, `--hint-profile`, `--glyphs utf8|ascii`, and forward `--color never` when local `NO_COLOR` is set (gating flags on `probe_remote_binary`'s already-returned `RemoteBinary.version` at `remote.rs:1991–1996, 2166–2179`). Keep explicit `--watch-mode tui` without a TTY as a usage error (parity with local); keep `auto` as line initially until remote `pty-run.py` dev-cluster test is green.
  2. **New non-conflicting keys (~1d):** `v` evidence modal (`CollectorCoverage` + `watchdog` + `supports_allocation_conclusions`), `c` graceful cancel modal (calling `runtime_control::write_graceful_stop_request`, non-blocking; a running job is never sent `scancel`, while a queued job, which has no supervisor to read the request, is withdrawn with `scancel --state=PENDING`; lift `graceful_cleanup_already_finished` from `lifecycle.rs:139` into `runtime_control` to preserve acyclic DAG contracts in `tests/architecture_contracts.rs`), `shell --service <svc>` in the `y` copy menu (later an in-place shell suspending the terminal like the pager), `1`–`9` visible service quick-select (reusing existing 2-cell gutter — 0 width cost!), `P` toggle phase/metrics band (`auto | on | off`).
  3. **Phase strip + two-source freshness (0.5–1d):** Show canonical built-in phases (`queue ▸ boot_to_ready ▸ active_run ▸ teardown`) from existing `PsServiceRow.ready_at` (`scheduler.rs:86`, `status.rs:260`) & `derive_phase_timings`, and separate scheduler vs. metrics freshness badges in the title row.
  4. **Wide (`width ≥ 160`, `height ≥ 40`) 9-row telemetry band (1–1.5d):** Sits between header and body so logs keep full width; uses 8-level block ramp `▁▂▃▄▅▆▇█` (ASCII space plus `.:-=+*#`, never braille!) + heat shades `░▒▓█`, with **column-aligned `╱` (`/` ASCII) vertical stripes** for missing sample buckets and worst-covered nodes listed first (`≥` prefix on partial-node fleet totals). First version uses an in-memory tick ring (`history since attach`); later backfills via byte-offset tailing and a shared telemetry fold accumulator.
  5. **`watch --archive-root <DIR> --job-id <ID>` (after HTML report):** One-shot hold frame (`[ARCHIVE · COMPLETED]`) disabling the mutating keys `r` and `c`.

### 4.2 Responsive Layout Breakpoints

- **`< 20×7`:** Existing minimal fallback (`L3661–3683`).
- **Short (`7–11` rows):** Title + attention row from 9 rows (alert count chip in title below 9) — never drops warnings!
- **Narrow (`80×24`, `< 90` cols):** Stacked services + logs; identity, gauges (dropping RSS → kWh → idle → GPU bar → W → CPU; `WALL` always stays), dedicated attention row, phase strip from 16 rows.
- **Standard (`120×36`, `≥ 90` cols):** Split layout (`42–48` cell left pane with services + per-node GPU list showing `╱ no samples` for unobserved nodes; right pane logs).
- **Wide (`width ≥ 160` and `height ≥ 40`; mockup at `160×45`):** Adds 9-row synchronized `PHASE / GPU % / VRAM / POWER / CPU % / per-node heat / COVER` band above the split body.

---

## 5. Offline Single-File Interactive HTML Report & Multi-Run Comparison UI

### 5.1 Architecture & Zero-Network Contract

- **CLI surface (preserves 37-command ceiling — no new top-level command):**
  - `[Proposed] hpc-compose stats --archive-root <dir> --job-id <id> --html <FILE>`
  - `[Proposed] hpc-compose diff --jobs a,b,c --archive-root <dir> --html <FILE>`
  - `[Proposed] hpc-compose jobs export ... --report` (writes `report.html` before sealing so `SHA256SUMS` covers it)
- **Rendering stack:** Inline **uPlot** (47.9 KB minified Canvas 2D; 166k pts in 25 ms; built-in synchronized cursor & zoom; custom draw hook for hatched outages) + **one Rust SVG writer** embedded directly in the page so **`@media print`** and **"Export Paper Figure (SVG)"** deliver publication-grade vector SVGs carrying CLI command, tool version, and bundle digest in `<metadata>`, Okabe-Ito colors, distinct dash styles, and SVG `<pattern>` hatching.
- **Hard offline security & integrity invariants:**
  - Browser-enforced `<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'sha256-…'; style-src 'sha256-…'; img-src data: blob:; base-uri 'none'; form-action 'none'">` *(verify during prototype whether `uPlot` mutates inline `style` attributes; if so, relax only `style-src` while keeping `default-src 'none'` network-blocking intact)*.
  - Data embedded in `<script type="application/json">` (works over `file://` with `<` escaped as `\u003c`; untrusted text inserted via `textContent` only).
  - Always reads from an exported bundle (inherits redaction allowlist); deterministic output (no wall-clock generation timestamp); pre-buckets to min/mean/max above ~50k ticks per lane (disclosed in trust strip).
  - **Self-verifying browser check:** Embedded `stats` / `matrix` JSON equals CLI `--format json` verbatim. On load, JS recomputes whole-run energy, idle, and coverage and compares against Rust values — turning the trust tile **red** on any mismatch!

### 5.2 Single-Run & Multi-Run Comparison Views

- **Single-Run View:**
  - **KPI Strip:** Verbatim `RunTelemetrySummary` tiles with 3 explicit states: *full*, *partial* (amber, `≥`, `"lower bound"`), or *not measured* (`—`, never `0`).
  - **Trust Strip:** Coverage %, per-collector scope, gap ticks, interval, `N rows parsed · M skipped` (requires returning skipped line count from `read_jsonl` in `telemetry_summary.rs:206–219`), and `browser = Rust integrator ✓`.
  - **Two-Track Synchronized Timeline:** Fixed deterministic upper track (phase bands, service state lanes, GPU %, VRAM, Power W, CPU %, coverage bar with full-height `▨` hatched gap bands) above a hard dashed rule hiding the opt-in lower application-metrics track until `events.jsonl` lands.
  - **Perfetto-Style Brush Window:** Dragging selects an exploratory browser-computed window (`GPU mean`, `energy`, `idle`, `coverage`) clearly labeled **`exploratory, browser-computed`** alongside **`[Copy CLI for this window]`** (`[Proposed] stats --window <start>..<end>`) and log-offset jump when `--include-logs` was exported.
  - **Accessibility & Keyboard:** `←`/`→` cursor step, `[`/`]` phase jump, `g` next coverage gap, `0` reset zoom, URL-fragment view state, and table view for every chart.
- **Multi-Run Comparison View (Requires Adding `host` & `evidence` Sections to `JobMatrixReport` in `src/job/diff.rs`):**
  - **Factor-Isolation Matrix:** Built on diff-only `JobMatrixReport` + new `host` rows from `host.json` (GPU name, driver, VRAM, MIG, kernel, Slurm/runtime version) + `evidence` rows (coverage ratio, scope, degraded ticks). Pre-selects a single differing config/resource field as the factor (or requires `--factor <path>`); flags every uncontrolled difference (e.g., `A100-80G` vs `H100-80G`) in **amber**; marks expected nodelist variation neutrally.
  - **Reliability & Statistical Guardrails:** Default aggregate inclusion requires coverage ≥ 95%, `allocation` scope on multi-node jobs, and non-failed terminal state. Excluded runs remain visible as thin dashed lines with an `[include]` toggle (which relabels aggregates `"modified inclusion set, exploratory"`). Rust computes `mean ± t(0.975, n-1)·s/√n` 95% CIs **only for `n ≥ 3`** (`n = 2` shows range only; individual runs always plotted); every aggregate states `n = k of m runs`; unequal-coverage metrics display `"not comparable"`.
  - **Phase-Aligned Overlay:** Aligns all runs at `t = 0` of phase start (or all-services-ready), resampling to the coarsest interval among included runs (disclosed explicitly).

### 5.3 ICPE 2027 Artifact Tie-In

- **One-minute zero-install reviewer entry point:** Including a sealed `report.html` inside the Zenodo artifact bundle lets time-pressed AEC reviewers open interactive phase/coverage/comparison views immediately in any browser with zero install and zero network — *before* running `jobs export --verify`, `--archive-root` CLI replay, and the live 3-node Slurm `dev-cluster`.
- **Single figure renderer:** Because the Rust SVG writer powers both the HTML report's `"Export Paper Figure (SVG)"` and CLI regeneration, paper Figure 2 and the interactive artifact share one deterministic code path.
