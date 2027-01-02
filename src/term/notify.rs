//! Terminal desktop notification formatting (`OSC 777` / `OSC 9`, `tmux`
//! DCS passthrough, and ASCII bell) and edge-triggered job-transition tracking.

use std::io::{self, IsTerminal};

/// Environment variable toggling terminal transition notifications (`1`, `auto`, `osc`, `bell`, `off`).
const NOTIFY_ENV: &str = "HPC_COMPOSE_NOTIFY";
/// Test-only / headless override allowing terminal notification escape sequences
/// to be written to stderr even when stderr is not a TTY.
const FORCE_NOTIFY_ENV: &str = "HPC_COMPOSE_FORCE_NOTIFY";

/// Terminal notification transport used by `up --notify` and `watch --notify`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Default, clap::ValueEnum)]
pub enum TerminalNotificationMode {
    /// Emit `OSC 777` or `OSC 9` (with `tmux` passthrough when nested) plus BEL on a TTY.
    Auto,
    /// Emit `OSC 777` / `OSC 9` desktop notification sequences only (requires TTY).
    Osc,
    /// Emit only an ASCII terminal bell (`\x07`) on a TTY.
    Bell,
    /// Disable terminal notifications.
    #[default]
    Off,
}

impl TerminalNotificationMode {
    /// Resolves an explicit CLI mode or falls back to `HPC_COMPOSE_NOTIFY`.
    #[must_use]
    pub fn resolve(cli_mode: Option<Self>) -> Self {
        if let Some(mode) = cli_mode {
            return mode;
        }
        Self::from_env_str(std::env::var(NOTIFY_ENV).ok().as_deref())
    }

    /// Parses an environment variable value (`1`/`true`/`auto`, `osc`, `bell`, `0`/`false`/`off`).
    #[must_use]
    pub fn from_env_str(raw: Option<&str>) -> Self {
        match raw.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
            Some("1" | "true" | "yes" | "on" | "auto") => Self::Auto,
            Some("osc" | "osc9" | "osc777") => Self::Osc,
            Some("bell" | "bel") => Self::Bell,
            _ => Self::Off,
        }
    }

    /// Returns `true` when notifications are enabled.
    #[must_use]
    pub const fn is_enabled(self) -> bool {
        !matches!(self, Self::Off)
    }

    /// CLI flag spelling for remote command forwarding.
    #[must_use]
    pub const fn as_cli_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Osc => "osc",
            Self::Bell => "bell",
            Self::Off => "off",
        }
    }
}

/// Terminal protocol dialect for OSC desktop notifications.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum OscDialect {
    /// `OSC 777;notify;<title>;<body>\x07` (VTE, Kitty, WezTerm, Ghostty, Foot, rxvt).
    Osc777,
    /// `OSC 9;<title>: <body>\x07` (iTerm2, ConEmu, Windows Terminal, Ghostty).
    Osc9,
}

const MAX_NOTIFICATION_TEXT_CHARS: usize = 256;
const NOTIFY_DIALECT_ENV: &str = "HPC_COMPOSE_NOTIFY_DIALECT";
const NOTIFY_TMUX_ENV: &str = "HPC_COMPOSE_NOTIFY_TMUX";

fn is_truthy_env_value(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn is_notify_forced() -> bool {
    std::env::var(FORCE_NOTIFY_ENV)
        .ok()
        .is_some_and(|v| is_truthy_env_value(&v))
}

fn resolve_local_osc_dialect() -> OscDialect {
    if let Ok(raw) = std::env::var(NOTIFY_DIALECT_ENV) {
        match raw.trim().to_ascii_lowercase().as_str() {
            "osc777" | "777" => return OscDialect::Osc777,
            "osc9" | "9" => return OscDialect::Osc9,
            _ => {}
        }
    }
    detect_osc_dialect_from_env(OscEnvHints {
        term_program: std::env::var("TERM_PROGRAM").ok().as_deref(),
        kitty: std::env::var_os("KITTY_WINDOW_ID").is_some(),
        vte: std::env::var_os("VTE_VERSION").is_some(),
        wezterm: std::env::var_os("WEZTERM_EXECUTABLE").is_some(),
        ghostty: std::env::var_os("GHOSTTY_RESOURCES_DIR").is_some(),
        wt_session: std::env::var_os("WT_SESSION").is_some(),
    })
}

fn resolve_local_in_tmux() -> bool {
    if let Ok(raw) = std::env::var(NOTIFY_TMUX_ENV) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return is_truthy_env_value(trimmed);
        }
    }
    std::env::var_os("TMUX").is_some_and(|v| !v.is_empty())
}

/// Returns a POSIX env-var assignment prefix forwarding local notification
/// capability, OSC dialect, and `tmux` passthrough hints over SSH when
/// notifications are enabled and the local `stderr` is an interactive TTY
/// (or forced via `HPC_COMPOSE_FORCE_NOTIFY=1`).
#[must_use]
pub(crate) fn remote_notify_env_prefix(mode: TerminalNotificationMode) -> Option<String> {
    if !mode.is_enabled() {
        return None;
    }
    if !is_notify_forced() && !io::stderr().is_terminal() {
        return None;
    }
    let dialect = match resolve_local_osc_dialect() {
        OscDialect::Osc777 => "osc777",
        OscDialect::Osc9 => "osc9",
    };
    let in_tmux = u8::from(resolve_local_in_tmux());
    Some(format!(
        "env {FORCE_NOTIFY_ENV}=1 {NOTIFY_DIALECT_ENV}={dialect} {NOTIFY_TMUX_ENV}={in_tmux}"
    ))
}

/// Strips ASCII C0/C1 control characters, DEL, and OSC delimiter semicolons
/// from untrusted job/service text before formatting a terminal notification,
/// capping length for strict terminal emulators.
#[must_use]
pub(super) fn sanitize_notification_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(MAX_NOTIFICATION_TEXT_CHARS));
    let mut count = 0usize;
    for ch in raw.chars() {
        if count >= MAX_NOTIFICATION_TEXT_CHARS {
            break;
        }
        if ch.is_control() {
            if matches!(ch, '\n' | '\r' | '\t') && !out.ends_with(' ') && !out.is_empty() {
                out.push(' ');
                count += 1;
            }
            continue;
        }
        if ch == ';' {
            out.push(',');
            count += 1;
            continue;
        }
        out.push(ch);
        count += 1;
    }
    out.trim().to_string()
}

/// Terminal environment hints used to select an OSC notification dialect.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct OscEnvHints<'a> {
    pub(super) term_program: Option<&'a str>,
    pub(super) kitty: bool,
    pub(super) vte: bool,
    pub(super) wezterm: bool,
    pub(super) ghostty: bool,
    pub(super) wt_session: bool,
}

/// Selects the best OSC notification dialect from terminal environment hints.
#[must_use]
pub(super) fn detect_osc_dialect_from_env(hints: OscEnvHints<'_>) -> OscDialect {
    if hints.kitty || hints.vte || hints.wezterm || hints.ghostty {
        return OscDialect::Osc777;
    }
    if hints.wt_session {
        return OscDialect::Osc9;
    }
    if let Some(prog) = hints.term_program {
        let lower = prog.to_ascii_lowercase();
        if lower.contains("iterm") || lower.contains("apple_terminal") {
            return OscDialect::Osc9;
        }
        if lower.contains("ghostty") || lower.contains("wezterm") || lower.contains("kitty") {
            return OscDialect::Osc777;
        }
    }
    OscDialect::Osc9
}

/// Formats a sanitized terminal notification escape sequence (optionally
/// wrapped in a `tmux` DCS passthrough envelope).
#[must_use]
pub(super) fn format_terminal_notification(
    title: &str,
    body: &str,
    mode: TerminalNotificationMode,
    dialect: OscDialect,
    in_tmux: bool,
) -> Option<String> {
    if !mode.is_enabled() {
        return None;
    }
    if mode == TerminalNotificationMode::Bell {
        return Some("\x07".to_string());
    }
    let clean_title = sanitize_notification_text(title);
    let clean_body = sanitize_notification_text(body);
    let raw_osc = match dialect {
        OscDialect::Osc777 => format!("\x1b]777;notify;{clean_title};{clean_body}\x07"),
        OscDialect::Osc9 => {
            if clean_body.is_empty() {
                format!("\x1b]9;{clean_title}\x07")
            } else {
                format!("\x1b]9;{clean_title}: {clean_body}\x07")
            }
        }
    };
    let sequence = if in_tmux {
        let doubled = raw_osc.replace('\x1b', "\x1b\x1b");
        format!("\x1bPtmux;{doubled}\x1b\\")
    } else {
        raw_osc
    };
    if mode == TerminalNotificationMode::Auto {
        Some(format!("{sequence}\x07"))
    } else {
        Some(sequence)
    }
}

/// Emits a sanitized terminal notification to stderr when `mode` is enabled
/// and stderr is attached to an interactive TTY (never polluting redirected stderr).
fn emit_terminal_notification(title: &str, body: &str, mode: TerminalNotificationMode) {
    if !mode.is_enabled() {
        return;
    }
    if !is_notify_forced() && !io::stderr().is_terminal() {
        return;
    }
    let dialect = resolve_local_osc_dialect();
    let in_tmux = resolve_local_in_tmux();
    if let Some(seq) = format_terminal_notification(title, body, mode, dialect, in_tmux) {
        use std::io::Write;
        let mut stderr = io::stderr().lock();
        let _ = stderr.write_all(seq.as_bytes());
        let _ = stderr.flush();
    }
}

/// Edge-triggered job-lifecycle transition detector for zero-daemon terminal
/// notifications (`up --notify`, `watch --notify`).
#[derive(Debug, Clone)]
pub(crate) struct JobTransitionNotifier {
    mode: TerminalNotificationMode,
    job_id: String,
    initialized: bool,
    last_state: String,
    last_all_ready: bool,
    last_terminal: bool,
    last_attention_alert: bool,
}

impl JobTransitionNotifier {
    /// Creates a new notifier bound to `job_id`.
    #[must_use]
    pub(crate) fn new(mode: TerminalNotificationMode, job_id: impl Into<String>) -> Self {
        Self {
            mode,
            job_id: job_id.into(),
            initialized: false,
            last_state: String::new(),
            last_all_ready: false,
            last_terminal: false,
            last_attention_alert: false,
        }
    }

    /// Creates a notifier pre-seeded as a freshly submitted `PENDING` job so
    /// fast jobs that finish before the first poll still fire a completion or
    /// failure notification (`up --notify`).
    #[must_use]
    pub(crate) fn for_new_submission(
        mode: TerminalNotificationMode,
        job_id: impl Into<String>,
    ) -> Self {
        Self {
            mode,
            job_id: job_id.into(),
            initialized: true,
            last_state: "PENDING".to_string(),
            last_all_ready: false,
            last_terminal: false,
            last_attention_alert: false,
        }
    }

    /// Evaluates the latest observed job state and returns any newly crossed
    /// edge notification `(title, body)` without re-firing on steady polls.
    pub(crate) fn observe(
        &mut self,
        scheduler_state: &str,
        terminal: bool,
        failed: bool,
        all_ready: bool,
        attention_alert: Option<&str>,
    ) -> Option<(String, String)> {
        let state_upper = scheduler_state.trim().to_ascii_uppercase();
        let has_alert = attention_alert.is_some();
        if !self.initialized {
            self.initialized = true;
            self.last_state = state_upper;
            self.last_all_ready = all_ready;
            self.last_terminal = terminal;
            self.last_attention_alert = has_alert;
            return None;
        }
        let is_queued = |s: &str| matches!(s, "PENDING" | "PD" | "CONFIGURING" | "CF" | "RESIZING");
        let is_running = |s: &str| matches!(s, "RUNNING" | "R");
        let mut out = None;
        if terminal && !self.last_terminal {
            let label = if failed { "failed" } else { "completed" };
            out = Some((
                format!("hpc-compose · Job {} {label}", self.job_id),
                format!("Final scheduler state: {state_upper}"),
            ));
        } else if !terminal && is_running(&state_upper) && is_queued(&self.last_state) {
            out = Some((
                format!("hpc-compose · Job {} running", self.job_id),
                "Allocation started (left PENDING queue)".to_string(),
            ));
        } else if !terminal && all_ready && !self.last_all_ready {
            out = Some((
                format!("hpc-compose · Job {} ready", self.job_id),
                "All probed services passed readiness".to_string(),
            ));
        } else if !terminal && has_alert && !self.last_attention_alert {
            let detail = attention_alert.unwrap_or("attention required");
            out = Some((
                format!("hpc-compose · Job {} needs attention", self.job_id),
                detail.to_string(),
            ));
        }
        self.last_state = state_upper;
        self.last_all_ready = all_ready;
        self.last_terminal = terminal;
        self.last_attention_alert = has_alert;
        out
    }

    /// Evaluates the latest state and emits a terminal notification if an edge fired.
    pub(crate) fn notify_on_change(
        &mut self,
        scheduler_state: &str,
        terminal: bool,
        failed: bool,
        all_ready: bool,
        attention_alert: Option<&str>,
    ) {
        if !self.mode.is_enabled() {
            return;
        }
        if let Some((title, body)) = self.observe(
            scheduler_state,
            terminal,
            failed,
            all_ready,
            attention_alert,
        ) {
            emit_terminal_notification(&title, &body, self.mode);
        }
    }
}
