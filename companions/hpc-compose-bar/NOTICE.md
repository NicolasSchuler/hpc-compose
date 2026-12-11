# Third-Party Attributions & Prior-Art Notice (`hpc-compose-bar`)

`hpc-compose-bar` is MIT-licensed and adapts architectural and UX patterns from
compatible-licensed open-source prior art (never linking GPL/copyleft code):

- **SlurmHUD** (MIT License): Fail-closed `ssh -O check` before refresh +
  `ProxyCommand=/usr/bin/false` 0-packet guard on expired 2FA sessions,
  explicit `auth_required` / `stale` states rather than zero-filled values.
- **SlurmBar** (MIT License): Array job roll-up into one card, `"Connect in
  Terminal"` hand-off, command audit log (`audit.jsonl`), and explicit
  keepalive cap preventing silent indefinite `ControlPersist` extension.
- **CodexBar** (MIT License): 18x18pt monochrome template icon discipline,
  neutral dimmed stale state, en-dash `—` null placeholder, tabular numerals,
  and strict duration cap on state-transition indicators.
- **ksni** (Unlicense): Pure-Rust `zbus`-backed Linux D-Bus
  StatusNotifierItem tray protocol library (`#[cfg(target_os = "linux")]`).
