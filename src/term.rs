//! Terminal presentation primitives: color policy, stream-bound styling, and
//! glyph selection.
//!
//! This module is a Layer-4 presentation leaf shared across `cli`, `output`,
//! `progress`, `watch_ui`, and `commands`. Helpers here classify plain strings
//! rather than domain types so terminal styling stays decoupled from runtime
//! and job orchestration.
//!
//! Styling is bound to the stream it is written to: [`StyleContext::stdout`]
//! and [`StyleContext::stderr`] resolve color independently, so piping stdout
//! into a file never strips color from interactive stderr diagnostics (or the
//! reverse). Glyph selection (UTF-8 versus ASCII) is decided separately from
//! color: `NO_COLOR` removes color but keeps the UTF-8 glyphs a UTF-8 locale can
//! display, while `TERM=dumb` or a non-UTF-8 locale falls back to ASCII.

use std::io::{self, IsTerminal};
use std::sync::atomic::{AtomicU8, Ordering};

use crate::design_tokens::design_tokens;
use owo_colors::OwoColorize;

static COLOR_POLICY: AtomicU8 = AtomicU8::new(ColorPolicy::Auto as u8);

/// Controls when styled terminal output should be emitted.
#[repr(u8)]
#[derive(Debug, Clone, Copy, Eq, PartialEq, clap::ValueEnum)]
pub enum ColorPolicy {
    /// Enable color only when the destination stream is a terminal.
    Auto,
    /// Always emit ANSI styling sequences.
    Always,
    /// Never emit ANSI styling sequences.
    Never,
}

/// Environment variable toggling terminal transition notifications (`1`, `auto`, `osc`, `bell`, `off`).
pub(crate) const NOTIFY_ENV: &str = "HPC_COMPOSE_NOTIFY";
/// Test-only / headless override allowing terminal notification escape sequences
/// to be written to stderr even when stderr is not a TTY.
pub(crate) const FORCE_NOTIFY_ENV: &str = "HPC_COMPOSE_FORCE_NOTIFY";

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
pub(crate) enum OscDialect {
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
pub(crate) fn sanitize_notification_text(raw: &str) -> String {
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
pub(crate) struct OscEnvHints<'a> {
    pub(crate) term_program: Option<&'a str>,
    pub(crate) kitty: bool,
    pub(crate) vte: bool,
    pub(crate) wezterm: bool,
    pub(crate) ghostty: bool,
    pub(crate) wt_session: bool,
}

/// Selects the best OSC notification dialect from terminal environment hints.
#[must_use]
pub(crate) fn detect_osc_dialect_from_env(hints: OscEnvHints<'_>) -> OscDialect {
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
pub(crate) fn format_terminal_notification(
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
pub(crate) fn emit_terminal_notification(title: &str, body: &str, mode: TerminalNotificationMode) {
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

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum OutputStream {
    Stdout,
    Stderr,
}

pub(crate) fn init_color(policy: ColorPolicy) {
    COLOR_POLICY.store(policy as u8, Ordering::Relaxed);
}

pub(crate) fn current_color_policy() -> ColorPolicy {
    match COLOR_POLICY.load(Ordering::Relaxed) {
        value if value == ColorPolicy::Always as u8 => ColorPolicy::Always,
        value if value == ColorPolicy::Never as u8 => ColorPolicy::Never,
        _ => ColorPolicy::Auto,
    }
}

#[cfg(test)]
pub(crate) fn with_test_color_policy<T>(policy: ColorPolicy, action: impl FnOnce() -> T) -> T {
    use std::sync::{Mutex, OnceLock};

    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let _guard = LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let previous = current_color_policy();
    init_color(policy);
    let result = action();
    init_color(previous);
    result
}

fn colors_enabled_for(stream: OutputStream) -> bool {
    match current_color_policy() {
        ColorPolicy::Always => true,
        ColorPolicy::Never => false,
        ColorPolicy::Auto => auto_detect_color(stream),
    }
}

/// Environment and TTY signals consulted by [`auto_detect_color_with_terminal_state`].
#[derive(Debug, Clone, Copy, Default)]
struct ColorEnvProbe<'a> {
    no_color: bool,
    clicolor_force: bool,
    clicolor_off: bool,
    term: Option<&'a str>,
    stdout_is_terminal: bool,
    stderr_is_terminal: bool,
}

fn auto_detect_color(stream: OutputStream) -> bool {
    let term = std::env::var("TERM").ok();
    auto_detect_color_with_terminal_state(
        stream,
        ColorEnvProbe {
            no_color: no_color_requested(std::env::var_os("NO_COLOR")),
            clicolor_force: clicolor_force_active(std::env::var_os("CLICOLOR_FORCE")),
            clicolor_off: clicolor_disabled(std::env::var_os("CLICOLOR")),
            term: term.as_deref(),
            stdout_is_terminal: io::stdout().is_terminal(),
            stderr_is_terminal: io::stderr().is_terminal(),
        },
    )
}

/// `NO_COLOR` disables color only when it is present *and* non-empty, per
/// <https://no-color.org/>.
fn no_color_requested(value: Option<std::ffi::OsString>) -> bool {
    value.is_some_and(|value| !value.is_empty())
}

/// `CLICOLOR_FORCE` is "active" when it is set to any value other than `0`,
/// per the CLICOLORS informal spec (<https://bixense.com/clicolors/>).
fn clicolor_force_active(value: Option<std::ffi::OsString>) -> bool {
    matches!(value, Some(v) if v != "0")
}

/// `CLICOLOR=0` explicitly disables color. Any other value (or unset) leaves
/// the auto/tty behavior intact, per the CLICOLORS informal spec.
fn clicolor_disabled(value: Option<std::ffi::OsString>) -> bool {
    matches!(value, Some(v) if v == "0")
}

/// Resolve color for the `auto` policy, honoring `NO_COLOR`, the CLICOLORS
/// spec (`CLICOLOR` / `CLICOLOR_FORCE`), `TERM=dumb`, and tty state.
///
/// Precedence (highest first). `--color always|never` is resolved by the
/// caller before this function is reached, so the explicit flag always wins:
/// 1. `NO_COLOR` set to a non-empty value -> disabled. We let `NO_COLOR` win
///    over `CLICOLOR_FORCE`: the CLICOLORS spec itself is silent on `NO_COLOR`
///    (it predates it), and the no-color.org convention plus most
///    implementations treat a color-*off* signal as dominant when it conflicts
///    with a color-*on* one.
/// 2. `CLICOLOR_FORCE` != 0 -> forced on, even when not a tty and even under
///    `TERM=dumb`.
/// 3. `TERM=dumb` -> disabled.
/// 4. Not a terminal -> disabled.
/// 5. `CLICOLOR=0` -> disabled.
/// 6. Otherwise (a tty, `CLICOLOR` unset or non-zero) -> enabled.
fn auto_detect_color_with_terminal_state(stream: OutputStream, probe: ColorEnvProbe<'_>) -> bool {
    if probe.no_color {
        return false;
    }
    if probe.clicolor_force {
        return true;
    }
    if probe.term == Some("dumb") {
        return false;
    }
    let is_terminal = match stream {
        OutputStream::Stdout => probe.stdout_is_terminal,
        OutputStream::Stderr => probe.stderr_is_terminal,
    };
    if !is_terminal {
        return false;
    }
    !probe.clicolor_off
}

/// True when the active locale can display UTF-8 glyphs. Independent of color.
pub(crate) fn unicode_allowed_raw() -> bool {
    unicode_allowed_for_locales(
        std::env::var("LC_ALL").ok().as_deref(),
        std::env::var("LC_CTYPE").ok().as_deref(),
        std::env::var("LANG").ok().as_deref(),
    )
}

/// True when UTF-8 glyphs should be drawn: a UTF-8 locale on a terminal that is
/// not `TERM=dumb`. Deliberately independent of `NO_COLOR` and the color
/// policy — removing color must not degrade glyphs to ASCII.
pub(crate) fn unicode_for_terminal() -> bool {
    unicode_for_terminal_state(unicode_allowed_raw(), std::env::var("TERM").ok().as_deref())
}

fn unicode_for_terminal_state(utf8_locale: bool, term: Option<&str>) -> bool {
    utf8_locale && term != Some("dumb")
}

fn unicode_allowed_for_locales(
    lc_all: Option<&str>,
    lc_ctype: Option<&str>,
    lang: Option<&str>,
) -> bool {
    // POSIX locale precedence is LC_ALL, then the category-specific LC_CTYPE,
    // then LANG. Empty values do not override the next fallback.
    [lc_all, lc_ctype, lang]
        .into_iter()
        .flatten()
        .find(|value| !value.is_empty())
        .is_some_and(|value| {
            let normalized = value.to_ascii_lowercase();
            normalized.contains("utf-8") || normalized.contains("utf8")
        })
}

/// Where a [`StyleContext`] should look up the available display width.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum WidthSource {
    /// Never constrain width (tests; production contexts measure a stream).
    #[cfg(test)]
    Unbounded,
    /// Use the terminal width when the given stream is a terminal.
    Terminal(OutputStream),
    /// A fixed width, used by headless virtual-terminal renders and tests.
    Fixed(usize),
}

/// Semantic classification of a Slurm scheduler state, used for both color
/// and the verdict glyph. Classification keys on the leading state token so
/// decorated values such as `CANCELLED by 1234` still classify correctly.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum SchedulerTone {
    /// The job is executing.
    Running,
    /// The job finished successfully.
    Completed,
    /// The job is queued or in a transitional scheduler phase.
    Waiting,
    /// The job stopped without failing on its own (cancelled, preempted).
    Interrupted,
    /// The job failed.
    Failed,
    /// Unknown or hpc-compose-local pseudo states; left unstyled.
    Other,
}

/// Classifies a Slurm scheduler state string case-insensitively by its leading
/// token. Kept in lockstep with `JobState` predicates across every documented
/// Slurm state.
pub(crate) fn classify_scheduler_state(state: &str) -> SchedulerTone {
    // The state may follow its one-character status symbol (e.g. `● RUNNING`, `+ COMPLETED`, `x FAILED`).
    let mut parts = state.split_whitespace();
    let first = parts.next().unwrap_or_default();
    let raw = if is_leading_state_symbol(first) {
        parts.next().unwrap_or(first)
    } else {
        first
    };
    let token = raw.trim_end_matches('+').to_ascii_uppercase();
    match token.as_str() {
        "RUNNING" => SchedulerTone::Running,
        "COMPLETED" => SchedulerTone::Completed,
        "PENDING" | "CONFIGURING" | "COMPLETING" | "SUSPENDED" | "REQUEUED" | "REQUEUE_HOLD"
        | "REQUEUE_FED" | "RESV_DEL_HOLD" | "RESIZING" | "SIGNALING" | "SPECIAL_EXIT"
        | "STAGE_OUT" | "STOPPED" => SchedulerTone::Waiting,
        "CANCELLED" | "PREEMPTED" => SchedulerTone::Interrupted,
        "FAILED" | "TIMEOUT" | "OUT_OF_MEMORY" | "OOM" | "NODE_FAIL" | "BOOT_FAIL" | "DEADLINE"
        | "LAUNCH_FAILED" | "RECONFIG_FAIL" | "REVOKED" => SchedulerTone::Failed,
        _ => SchedulerTone::Other,
    }
}

fn is_leading_state_symbol(token: &str) -> bool {
    let glyphs = &design_tokens().glyphs;
    [
        &glyphs.healthy,
        &glyphs.completed,
        &glyphs.degraded,
        &glyphs.action_required,
    ]
    .into_iter()
    .any(|pair| {
        token == pair.unicode
            || token == pair.ascii
            || pair.hollow.as_deref() == Some(token)
            || pair.hollow_ascii.as_deref() == Some(token)
    })
}

/// Stream-bound styling and glyph selection.
///
/// Build one per output stream (`stdout()` for command results, `stderr()` for
/// progress and diagnostics) and pass it to renderers. Renderers that accept a
/// `StyleContext` are deterministic under test via `StyleContext::plain` or
/// `StyleContext::for_test`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) struct StyleContext {
    color: bool,
    unicode: bool,
    width: WidthSource,
}

impl StyleContext {
    /// Styling for content written to stdout.
    #[must_use]
    pub(crate) fn stdout() -> Self {
        Self {
            color: colors_enabled_for(OutputStream::Stdout),
            unicode: unicode_for_terminal(),
            width: WidthSource::Terminal(OutputStream::Stdout),
        }
    }

    /// Styling for content written to stderr.
    #[must_use]
    pub(crate) fn stderr() -> Self {
        Self {
            color: colors_enabled_for(OutputStream::Stderr),
            unicode: unicode_for_terminal(),
            width: WidthSource::Terminal(OutputStream::Stderr),
        }
    }

    /// Deterministic context for headless virtual terminal exports such as
    /// asciinema v2 `.cast` files, independent of whether stdout is a TTY.
    #[must_use]
    pub(crate) fn for_virtual_terminal(color: bool, unicode: bool, width: usize) -> Self {
        Self {
            color,
            unicode,
            width: WidthSource::Fixed(width),
        }
    }

    /// No color, ASCII glyphs, unbounded width (tests).
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn plain() -> Self {
        Self {
            color: false,
            unicode: false,
            width: WidthSource::Unbounded,
        }
    }

    /// Deterministic context for tests.
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn for_test(color: bool, unicode: bool) -> Self {
        Self {
            color,
            unicode,
            width: WidthSource::Unbounded,
        }
    }

    /// Returns a copy constrained to a fixed display width (tests only).
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_fixed_width(mut self, width: usize) -> Self {
        self.width = WidthSource::Fixed(width);
        self
    }

    /// Whether ANSI styling is emitted.
    #[must_use]
    pub(crate) const fn color(&self) -> bool {
        self.color
    }

    /// The display width available on a terminal, or `None` when output is
    /// piped or redirected (never truncate machine-consumed text).
    #[must_use]
    pub(crate) fn max_width(&self) -> Option<usize> {
        match self.width {
            #[cfg(test)]
            WidthSource::Unbounded => None,
            WidthSource::Fixed(width) => Some(width),
            WidthSource::Terminal(stream) => {
                let is_terminal = match stream {
                    OutputStream::Stdout => io::stdout().is_terminal(),
                    OutputStream::Stderr => io::stderr().is_terminal(),
                };
                if !is_terminal {
                    return None;
                }
                crossterm::terminal::size()
                    .ok()
                    .map(|(columns, _)| usize::from(columns))
                    .filter(|columns| *columns > 0)
            }
        }
    }

    fn paint(&self, text: &str, style: impl FnOnce(&str) -> String) -> String {
        if self.color && !text.is_empty() {
            style(text)
        } else {
            text.to_string()
        }
    }

    // --- semantic tokens (ANSI-16 only) ---------------------------------

    /// Headings and section titles (bold).
    #[must_use]
    pub(crate) fn heading(&self, text: &str) -> String {
        self.paint(text, |t| t.bold().to_string())
    }

    /// Secondary detail such as keys, paths, and placeholders (faint).
    #[must_use]
    pub(crate) fn muted(&self, text: &str) -> String {
        self.paint(text, |t| t.dimmed().to_string())
    }

    /// Success (green).
    #[must_use]
    pub(crate) fn success(&self, text: &str) -> String {
        self.paint(text, |t| t.green().to_string())
    }

    /// Neutral information or finished-and-fine (cyan).
    #[must_use]
    pub(crate) fn info(&self, text: &str) -> String {
        self.paint(text, |t| t.cyan().to_string())
    }

    /// Attention needed (yellow).
    #[must_use]
    pub(crate) fn warning(&self, text: &str) -> String {
        self.paint(text, |t| t.yellow().to_string())
    }

    /// Failure (red).
    #[must_use]
    pub(crate) fn danger(&self, text: &str) -> String {
        self.paint(text, |t| t.red().to_string())
    }

    // --- metric series tokens (the HTML report's hue per series) ---------

    /// GPU utilization series (green).
    #[must_use]
    pub(crate) fn metric_gpu(&self, text: &str) -> String {
        self.paint(text, |t| t.green().to_string())
    }

    /// GPU memory series (blue).
    #[must_use]
    pub(crate) fn metric_vram(&self, text: &str) -> String {
        self.paint(text, |t| t.blue().to_string())
    }

    /// GPU power series (magenta).
    #[must_use]
    pub(crate) fn metric_power(&self, text: &str) -> String {
        self.paint(text, |t| t.magenta().to_string())
    }

    /// Host CPU series (faint default foreground): context for the GPU
    /// series, so it never competes with them.
    #[must_use]
    pub(crate) fn metric_cpu(&self, text: &str) -> String {
        self.muted(text)
    }

    /// Search-match emphasis (reverse video).
    #[must_use]
    pub(crate) fn highlight(&self, text: &str) -> String {
        // Dimmed text ends with a full reset, which would end the reverse
        // video in the middle: turn it on again after each one.
        self.paint(text, |t| {
            t.replace("\u{1b}[0m", "\u{1b}[0m\u{1b}[7m")
                .replace("\u{1b}[m", "\u{1b}[m\u{1b}[7m")
                .reversed()
                .to_string()
        })
    }

    // --- badges (bold) ---------------------------------------------------

    fn glyph_badge(&self, glyph: &str, label: &str) -> String {
        if self.unicode {
            format!("{glyph} {label}")
        } else {
            label.to_string()
        }
    }

    /// Artifact already present.
    #[must_use]
    pub(crate) fn badge_ok(&self) -> String {
        let text = self.glyph_badge(self.glyph_ok(), "OK");
        self.paint(&text, |t| t.green().bold().to_string())
    }

    /// Artifact was built.
    #[must_use]
    pub(crate) fn badge_build(&self) -> String {
        let text = self.glyph_badge(self.glyph_active(), "BUILD");
        self.paint(&text, |t| t.yellow().bold().to_string())
    }

    /// Artifact was reused from the cache.
    #[must_use]
    pub(crate) fn badge_reuse(&self) -> String {
        let text = self.glyph_badge(self.glyph_cached(), "REUSE");
        self.paint(&text, |t| t.cyan().bold().to_string())
    }

    /// Progress step finished.
    #[must_use]
    pub(crate) fn badge_done(&self) -> String {
        self.paint("done", |t| t.green().bold().to_string())
    }

    /// Progress step started.
    #[must_use]
    pub(crate) fn badge_run(&self) -> String {
        self.paint("run", |t| t.yellow().bold().to_string())
    }

    /// Progress step failed.
    #[must_use]
    pub(crate) fn badge_fail(&self) -> String {
        self.paint("fail", |t| t.red().bold().to_string())
    }

    /// Progress check passed.
    #[must_use]
    pub(crate) fn badge_checked(&self) -> String {
        self.paint("checked", |t| t.cyan().bold().to_string())
    }

    // --- glyphs (equal display width in UTF-8 and ASCII) -----------------

    /// Success mark (sourced from `design_tokens().glyphs.completed`).
    #[must_use]
    pub(crate) fn glyph_ok(&self) -> &'static str {
        design_tokens().glyphs.completed.select(self.unicode)
    }

    /// Failure mark (sourced from `design_tokens().glyphs.action_required`).
    #[must_use]
    pub(crate) fn glyph_fail(&self) -> &'static str {
        design_tokens().glyphs.action_required.select(self.unicode)
    }

    /// Warning / degraded mark (sourced from `design_tokens().glyphs.degraded`).
    #[must_use]
    pub(crate) fn glyph_warn(&self) -> &'static str {
        design_tokens().glyphs.degraded.select(self.unicode)
    }

    /// Active or selected item (sourced from `design_tokens().glyphs.healthy`).
    #[must_use]
    pub(crate) fn glyph_active(&self) -> &'static str {
        design_tokens().glyphs.healthy.select(self.unicode)
    }

    /// Waiting or idle item (sourced from `design_tokens().glyphs.healthy` hollow form).
    #[must_use]
    pub(crate) fn glyph_waiting(&self) -> &'static str {
        design_tokens().glyphs.healthy.select_hollow(self.unicode)
    }

    /// One cell of a horizontal rule.
    #[must_use]
    pub(crate) const fn glyph_rule(&self) -> &'static str {
        if self.unicode { "\u{2500}" } else { "-" }
    }

    /// Tree connector for a non-final child.
    #[must_use]
    pub(crate) const fn glyph_tree_branch(&self) -> &'static str {
        if self.unicode {
            "\u{251c}\u{2500}"
        } else {
            "|-"
        }
    }

    /// Tree connector for the final child.
    #[must_use]
    pub(crate) const fn glyph_tree_last(&self) -> &'static str {
        if self.unicode {
            "\u{2514}\u{2500}"
        } else {
            "\\-"
        }
    }

    /// Tree continuation line.
    #[must_use]
    pub(crate) const fn glyph_tree_pipe(&self) -> &'static str {
        if self.unicode { "\u{2502}" } else { "|" }
    }

    /// Truncation marker.
    #[must_use]
    pub(crate) const fn glyph_ellipsis(&self) -> &'static str {
        if self.unicode { "\u{2026}" } else { "..." }
    }

    /// Reused-from-cache / progressing mark (sourced from `design_tokens().glyphs.progressing`).
    #[must_use]
    pub(crate) fn glyph_cached(&self) -> &'static str {
        design_tokens().glyphs.progressing.select(self.unicode)
    }

    /// Inline separator between compact status fields.
    #[must_use]
    pub(crate) const fn glyph_separator(&self) -> &'static str {
        if self.unicode { "\u{00b7}" } else { "-" }
    }

    /// Dash joining a headline to its explanation or marking an absent value
    /// (sourced from `design_tokens().typography.null_placeholder` in UTF-8).
    #[must_use]
    pub(crate) fn glyph_dash(&self) -> &'static str {
        if self.unicode {
            design_tokens().typography.null_placeholder.as_str()
        } else {
            "-"
        }
    }

    /// Filled cell for useful compute in telemetry tracks.
    #[must_use]
    pub(crate) fn glyph_useful_compute(&self) -> &'static str {
        design_tokens()
            .telemetry_glyphs
            .useful_compute
            .select(self.unicode)
    }

    /// Shaded cell for declared-idle or partial telemetry coverage.
    #[must_use]
    pub(crate) fn glyph_declared_idle(&self) -> &'static str {
        design_tokens()
            .telemetry_glyphs
            .declared_idle
            .select(self.unicode)
    }

    /// Hatched cell for unobserved telemetry intervals.
    #[must_use]
    pub(crate) fn glyph_not_observed(&self) -> &'static str {
        design_tokens()
            .telemetry_glyphs
            .not_observed
            .select(self.unicode)
    }

    /// Lower-bound prefix (`≥` / `>=`) for partial-coverage totals.
    #[must_use]
    pub(crate) fn glyph_lower_bound(&self) -> &'static str {
        design_tokens()
            .telemetry_glyphs
            .lower_bound_prefix
            .select(self.unicode)
    }

    /// Flow arrow between pipeline steps. Unlike the other glyphs the ASCII
    /// fallback (`->`) is wider, so never use it inside fixed-width columns.
    #[must_use]
    pub(crate) const fn glyph_arrow(&self) -> &'static str {
        if self.unicode { "\u{2192}" } else { "->" }
    }

    /// Whether UTF-8 glyphs are drawn (as opposed to ASCII fallbacks).
    #[must_use]
    pub(crate) const fn unicode(&self) -> bool {
        self.unicode
    }

    /// Returns a copy of this style context with an explicit UTF-8/ASCII glyph override.
    #[must_use]
    pub(crate) const fn with_unicode(mut self, unicode: bool) -> Self {
        self.unicode = unicode;
        self
    }

    // --- domain-free state styling ----------------------------------------

    /// Colors a Slurm scheduler state by its leading token. Unknown states are
    /// returned unchanged.
    #[must_use]
    pub(crate) fn scheduler_state(&self, state: &str) -> String {
        match classify_scheduler_state(state) {
            SchedulerTone::Running => self.success(state),
            SchedulerTone::Completed => self.info(state),
            SchedulerTone::Waiting | SchedulerTone::Interrupted => self.warning(state),
            SchedulerTone::Failed => self.danger(state),
            SchedulerTone::Other => state.to_string(),
        }
    }

    /// The colored verdict glyph for a scheduler state, or `None` for states
    /// that carry no verdict (unknown or local pseudo states).
    #[must_use]
    pub(crate) fn scheduler_state_glyph(&self, state: &str) -> Option<String> {
        let symbol = self.scheduler_state_symbol(state)?;
        Some(match classify_scheduler_state(state) {
            SchedulerTone::Running => self.success(symbol),
            SchedulerTone::Completed => self.info(symbol),
            SchedulerTone::Waiting | SchedulerTone::Interrupted => self.warning(symbol),
            SchedulerTone::Failed => self.danger(symbol),
            SchedulerTone::Other => symbol.to_string(),
        })
    }

    /// The verdict glyph for a scheduler state without its color.
    #[must_use]
    pub(crate) fn scheduler_state_symbol(&self, state: &str) -> Option<&'static str> {
        match classify_scheduler_state(state) {
            SchedulerTone::Running => Some(self.glyph_active()),
            SchedulerTone::Completed => Some(self.glyph_ok()),
            SchedulerTone::Waiting => Some(self.glyph_waiting()),
            SchedulerTone::Interrupted => Some(self.glyph_warn()),
            SchedulerTone::Failed => Some(self.glyph_fail()),
            SchedulerTone::Other => None,
        }
    }

    /// Colors a per-service runtime status.
    #[must_use]
    pub(crate) fn service_status(&self, status: &str) -> String {
        match status {
            "ready" | "running" | "passed" => self.success(status),
            "completed" | "stopped" | "exited" => self.info(status),
            "starting" | "restarting" | "pending" | "queued" => self.warning(status),
            "failed" => self.danger(status),
            "unknown" => self.muted(status),
            _ => status.to_string(),
        }
    }

    /// A stable per-service `[name]` log prefix for callers that know only the
    /// name. Two services can hash to one hue; views that show several
    /// services use [`Self::service_log_prefix_indexed`].
    #[must_use]
    pub(crate) fn service_log_prefix(&self, service: &str) -> String {
        self.service_log_prefix_indexed(service, simple_hash(service) as usize)
    }

    /// The `[name]` log prefix of the service at `index` in its job's service
    /// order: any six consecutive services get distinct styles. Hues are drawn
    /// from a palette that deliberately excludes the status colors
    /// (green/yellow/red) so a service name never reads as a health signal.
    #[must_use]
    pub(crate) fn service_log_prefix_indexed(&self, service: &str, index: usize) -> String {
        if !self.color {
            return format!("[{service}]");
        }
        let name = match index % 6 {
            0 => service.cyan().to_string(),
            1 => service.magenta().to_string(),
            2 => service.bright_blue().to_string(),
            3 => service.bright_cyan().to_string(),
            4 => service.bright_magenta().to_string(),
            _ => service.bold().to_string(),
        };
        format!("[{name}]")
    }
}

fn simple_hash(s: &str) -> u32 {
    let mut hash: u32 = 5381;
    for byte in s.bytes() {
        hash = hash.wrapping_mul(33).wrapping_add(byte as u32);
    }
    hash
}

// --- stdout/stderr convenience helpers -----------------------------------
//
// Thin delegates kept for call sites that have not been migrated to an
// explicit `StyleContext`. Stdout helpers resolve color against stdout and
// `*_stderr` helpers against stderr.

pub(crate) fn styled_success(text: &str) -> String {
    StyleContext::stdout().success(text)
}

pub(crate) fn styled_warning(text: &str) -> String {
    StyleContext::stdout().warning(text)
}

pub(crate) fn styled_error(text: &str) -> String {
    StyleContext::stdout().danger(text)
}

pub(crate) fn styled_dim(text: &str) -> String {
    StyleContext::stdout().muted(text)
}

pub(crate) fn styled_bold(text: &str) -> String {
    StyleContext::stdout().heading(text)
}

pub(crate) fn styled_label(label: &str, value: &str) -> String {
    format!("{}: {}", StyleContext::stdout().heading(label), value)
}

pub(crate) fn styled_action_ok() -> String {
    StyleContext::stdout().badge_ok()
}

pub(crate) fn styled_action_build() -> String {
    StyleContext::stdout().badge_build()
}

pub(crate) fn styled_action_reuse() -> String {
    StyleContext::stdout().badge_reuse()
}

pub(crate) fn styled_section_header(text: &str) -> String {
    StyleContext::stdout().heading(text)
}

pub(crate) fn styled_note(text: &str) -> String {
    StyleContext::stdout().muted(text)
}

/// Wrap width for Miette diagnostics written to a non-terminal stderr.
const PIPED_DIAGNOSTIC_WIDTH: usize = 120;

/// Installs the Miette renderer before any CLI error is captured so explicit
/// color and limited-Unicode policies also govern runtime diagnostics.
pub(crate) fn install_miette_handler() {
    let _ = miette::set_hook(Box::new(|_| {
        // Resolve presentation when a report is created, after `run_cli` has
        // applied Clap's authoritative global color value. This matters for
        // trailing child argv accepted without an explicit `--`: the early
        // help/error scanner cannot fully parse that command boundary.
        // Miette's box drawing keeps its locale-only Unicode decision (it is
        // not part of the command-output glyph set); color follows stderr.
        // Piped stderr (CI logs) has no terminal width; wrap at 120 columns
        // there instead of Miette's 80-column default.
        let mut options = miette::MietteHandlerOpts::new()
            .color(StyleContext::stderr().color())
            .unicode(unicode_allowed_raw())
            // Never break a file name or an option at its hyphen.
            .word_splitter(textwrap::WordSplitter::NoHyphenation);
        if !io::stderr().is_terminal() {
            options = options.width(PIPED_DIAGNOSTIC_WIDTH);
        }
        Box::new(options.build())
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    const ESC: &str = "\u{1b}[";

    fn with_color_policy<T>(policy: ColorPolicy, action: impl FnOnce() -> T) -> T {
        with_test_color_policy(policy, action)
    }

    /// Convenience wrapper for the common case in these tests: no `NO_COLOR`,
    /// no CLICOLOR overrides.
    fn detect(
        stream: OutputStream,
        term: Option<&str>,
        stdout_tty: bool,
        stderr_tty: bool,
    ) -> bool {
        auto_detect_color_with_terminal_state(
            stream,
            ColorEnvProbe {
                term,
                stdout_is_terminal: stdout_tty,
                stderr_is_terminal: stderr_tty,
                ..ColorEnvProbe::default()
            },
        )
    }

    #[test]
    fn unrecognized_color_policy_values_decode_to_auto() {
        // The process-wide default (and any corrupt value) must defer to tty
        // detection rather than forcing ANSI into pipes before the CLI applies
        // `--color`.
        with_color_policy(ColorPolicy::Never, || {
            COLOR_POLICY.store(u8::MAX, Ordering::Relaxed);
            assert_eq!(current_color_policy(), ColorPolicy::Auto);
        });
    }

    #[test]
    fn unicode_locale_resolution_honors_posix_precedence() {
        assert!(!unicode_allowed_for_locales(
            Some("C"),
            Some("en_US.UTF-8"),
            Some("en_US.UTF-8")
        ));
        assert!(!unicode_allowed_for_locales(
            None,
            Some("C"),
            Some("en_US.UTF-8")
        ));
        assert!(unicode_allowed_for_locales(
            Some("C.UTF-8"),
            Some("C"),
            Some("C")
        ));
        assert!(unicode_allowed_for_locales(
            Some(""),
            Some(""),
            Some("en_US.Utf-8")
        ));
        assert!(!unicode_allowed_for_locales(None, None, None));
    }

    #[test]
    fn glyph_selection_depends_on_locale_and_term_not_on_no_color() {
        // UTF-8 locale on a capable terminal draws glyphs...
        assert!(unicode_for_terminal_state(true, Some("xterm-256color")));
        assert!(unicode_for_terminal_state(true, None));
        // ...TERM=dumb or a non-UTF-8 locale falls back to ASCII...
        assert!(!unicode_for_terminal_state(true, Some("dumb")));
        assert!(!unicode_for_terminal_state(false, Some("xterm-256color")));
        // ...and color being off (NO_COLOR, --color never) changes nothing:
        // the glyph decision takes no color input at all, and a colorless
        // context still renders UTF-8 glyphs.
        let colorless_unicode = StyleContext::for_test(false, true);
        assert_eq!(colorless_unicode.glyph_ok(), "\u{2713}");
        assert_eq!(colorless_unicode.badge_ok(), "\u{2713} OK");
        assert!(!colorless_unicode.badge_ok().contains(ESC));
        let colored_ascii = StyleContext::for_test(true, false);
        assert_eq!(colored_ascii.glyph_ok(), "+");
        assert!(colored_ascii.badge_ok().contains(ESC));
    }

    #[test]
    fn ascii_and_unicode_glyphs_have_equal_display_width() {
        use unicode_width::UnicodeWidthStr;
        let unicode = StyleContext::for_test(false, true);
        let ascii = StyleContext::for_test(false, false);
        let pairs = [
            (unicode.glyph_ok(), ascii.glyph_ok()),
            (unicode.glyph_fail(), ascii.glyph_fail()),
            (unicode.glyph_warn(), ascii.glyph_warn()),
            (unicode.glyph_active(), ascii.glyph_active()),
            (unicode.glyph_waiting(), ascii.glyph_waiting()),
            (unicode.glyph_rule(), ascii.glyph_rule()),
            (unicode.glyph_tree_branch(), ascii.glyph_tree_branch()),
            (unicode.glyph_tree_last(), ascii.glyph_tree_last()),
            (unicode.glyph_tree_pipe(), ascii.glyph_tree_pipe()),
            (unicode.glyph_cached(), ascii.glyph_cached()),
            (unicode.glyph_separator(), ascii.glyph_separator()),
            (unicode.glyph_dash(), ascii.glyph_dash()),
        ];
        for (wide, narrow) in pairs {
            assert_eq!(wide.width(), narrow.width(), "{wide:?} vs {narrow:?}");
        }
    }

    #[test]
    fn no_color_requires_a_non_empty_value() {
        assert!(!no_color_requested(None));
        assert!(!no_color_requested(Some("".into())));
        assert!(no_color_requested(Some("1".into())));
        assert!(no_color_requested(Some("0".into())));
    }

    #[test]
    fn auto_color_detection_tracks_each_stream_independently() {
        assert!(detect(
            OutputStream::Stdout,
            Some("xterm-256color"),
            true,
            false,
        ));
        assert!(!detect(
            OutputStream::Stdout,
            Some("xterm-256color"),
            false,
            true,
        ));
        assert!(detect(
            OutputStream::Stderr,
            Some("xterm-256color"),
            false,
            true,
        ));
        assert!(!detect(
            OutputStream::Stderr,
            Some("xterm-256color"),
            true,
            false,
        ));
    }

    #[test]
    fn stdout_and_stderr_contexts_resolve_independently() {
        // With an explicit policy both streams agree; under `auto` each stream
        // consults only its own tty state (pinned above). The contexts must
        // also never share a width source.
        with_color_policy(ColorPolicy::Always, || {
            assert!(StyleContext::stdout().color());
            assert!(StyleContext::stderr().color());
        });
        with_color_policy(ColorPolicy::Never, || {
            assert!(!StyleContext::stdout().color());
            assert!(!StyleContext::stderr().color());
        });
        assert_ne!(
            StyleContext::stdout().width,
            StyleContext::stderr().width,
            "each context must measure its own stream"
        );
        assert_eq!(StyleContext::plain().max_width(), None);
        assert_eq!(
            StyleContext::for_test(false, false)
                .with_fixed_width(40)
                .max_width(),
            Some(40)
        );
    }

    #[test]
    fn auto_color_detection_respects_no_color_and_dumb_term() {
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                no_color: true,
                term: Some("xterm-256color"),
                stdout_is_terminal: true,
                stderr_is_terminal: true,
                ..ColorEnvProbe::default()
            },
        ));
        assert!(!detect(OutputStream::Stderr, Some("dumb"), true, true,));
    }

    #[test]
    fn clicolor_env_parsing_follows_spec() {
        // CLICOLOR_FORCE active for any non-"0" value; inactive when unset or "0".
        assert!(clicolor_force_active(Some("1".into())));
        assert!(clicolor_force_active(Some("yes".into())));
        assert!(!clicolor_force_active(Some("0".into())));
        assert!(!clicolor_force_active(None));

        // CLICOLOR disables only for the exact value "0".
        assert!(clicolor_disabled(Some("0".into())));
        assert!(!clicolor_disabled(Some("1".into())));
        assert!(!clicolor_disabled(None));
    }

    #[test]
    fn clicolor_force_enables_color_when_not_a_tty() {
        // CLICOLOR_FORCE forces color on even without a terminal...
        assert!(auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                clicolor_force: true,
                term: Some("xterm-256color"),
                ..ColorEnvProbe::default()
            },
        ));
        // ...and even under TERM=dumb.
        assert!(auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                clicolor_force: true,
                term: Some("dumb"),
                ..ColorEnvProbe::default()
            },
        ));
    }

    #[test]
    fn clicolor_zero_disables_color_on_a_tty() {
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                clicolor_off: true,
                term: Some("xterm-256color"),
                stdout_is_terminal: true,
                stderr_is_terminal: true,
                ..ColorEnvProbe::default()
            },
        ));
    }

    /// Pins the full precedence order documented on
    /// `auto_detect_color_with_terminal_state`.
    #[test]
    fn color_precedence_order_is_pinned() {
        // 1. NO_COLOR wins over CLICOLOR_FORCE.
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                no_color: true,
                clicolor_force: true,
                term: Some("xterm-256color"),
                stdout_is_terminal: true,
                stderr_is_terminal: true,
                ..ColorEnvProbe::default()
            },
        ));
        // 2. CLICOLOR_FORCE wins over TERM=dumb, not-a-tty, and CLICOLOR=0.
        assert!(auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                clicolor_force: true,
                clicolor_off: true,
                term: Some("dumb"),
                ..ColorEnvProbe::default()
            },
        ));
        // 3. TERM=dumb wins over a live tty and CLICOLOR (non-force).
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                term: Some("dumb"),
                stdout_is_terminal: true,
                stderr_is_terminal: true,
                ..ColorEnvProbe::default()
            },
        ));
        // 4. not-a-tty wins over CLICOLOR=0 being absent (still off).
        assert!(!detect(
            OutputStream::Stdout,
            Some("xterm-256color"),
            false, // not a tty
            false,
        ));
        // 5. CLICOLOR=0 disables an otherwise-colorable tty.
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            ColorEnvProbe {
                clicolor_off: true,
                term: Some("xterm-256color"),
                stdout_is_terminal: true,
                stderr_is_terminal: true,
                ..ColorEnvProbe::default()
            },
        ));
        // 6. Default: tty with no overrides -> color on.
        assert!(detect(
            OutputStream::Stdout,
            Some("xterm-256color"),
            true,
            true,
        ));
    }

    #[test]
    fn osc_dialect_detection_respects_terminal_env_hints() {
        assert_eq!(
            detect_osc_dialect_from_env(OscEnvHints {
                kitty: true,
                ..OscEnvHints::default()
            }),
            OscDialect::Osc777
        );
        assert_eq!(
            detect_osc_dialect_from_env(OscEnvHints {
                wt_session: true,
                ..OscEnvHints::default()
            }),
            OscDialect::Osc9
        );
        assert_eq!(
            detect_osc_dialect_from_env(OscEnvHints {
                term_program: Some("iTerm.app"),
                ..OscEnvHints::default()
            }),
            OscDialect::Osc9
        );
        assert_eq!(
            detect_osc_dialect_from_env(OscEnvHints {
                term_program: Some("WezTerm"),
                ..OscEnvHints::default()
            }),
            OscDialect::Osc777
        );
        assert_eq!(
            detect_osc_dialect_from_env(OscEnvHints::default()),
            OscDialect::Osc9
        );
    }

    #[test]
    fn semantic_tokens_emit_ansi_only_when_color_is_enabled() {
        let colored = StyleContext::for_test(true, false);
        let plain = StyleContext::for_test(false, false);
        let tokens: [fn(&StyleContext, &str) -> String; 11] = [
            StyleContext::heading,
            StyleContext::muted,
            StyleContext::success,
            StyleContext::info,
            StyleContext::warning,
            StyleContext::danger,
            StyleContext::highlight,
            StyleContext::metric_gpu,
            StyleContext::metric_vram,
            StyleContext::metric_power,
            StyleContext::metric_cpu,
        ];
        for token in tokens {
            assert!(token(&colored, "x").contains(ESC));
            assert_eq!(token(&plain, "x"), "x");
            // Empty text never produces dangling escape sequences.
            assert_eq!(token(&colored, ""), "");
        }
        assert_eq!(colored.success("ok"), "\u{1b}[32mok\u{1b}[39m");
        assert_eq!(colored.heading("H"), "\u{1b}[1mH\u{1b}[0m");
        assert_eq!(colored.muted("m"), "\u{1b}[2mm\u{1b}[0m");
        // One hue per telemetry series, matching the HTML report.
        assert!(colored.metric_gpu("x").starts_with("\u{1b}[32m"));
        assert!(colored.metric_vram("x").starts_with("\u{1b}[34m"));
        assert!(colored.metric_power("x").starts_with("\u{1b}[35m"));
        assert!(colored.metric_cpu("x").starts_with("\u{1b}[2m"));
    }

    #[test]
    fn badges_keep_their_progress_words_and_action_glyphs() {
        let ascii = StyleContext::for_test(false, false);
        assert_eq!(ascii.badge_done(), "done");
        assert_eq!(ascii.badge_run(), "run");
        assert_eq!(ascii.badge_fail(), "fail");
        assert_eq!(ascii.badge_checked(), "checked");
        assert_eq!(ascii.badge_ok(), "OK");
        assert_eq!(ascii.badge_build(), "BUILD");
        assert_eq!(ascii.badge_reuse(), "REUSE");
        let unicode = StyleContext::for_test(false, true);
        assert_eq!(unicode.badge_build(), "\u{25cf} BUILD");
        assert_eq!(unicode.badge_reuse(), "\u{25d0} REUSE");
        let colored = StyleContext::for_test(true, false);
        for badge in [
            colored.badge_done(),
            colored.badge_run(),
            colored.badge_fail(),
            colored.badge_checked(),
            colored.badge_ok(),
            colored.badge_build(),
            colored.badge_reuse(),
        ] {
            assert!(badge.contains("\u{1b}[1m"), "badges are bold: {badge:?}");
        }
    }

    #[test]
    fn scheduler_states_classify_the_full_slurm_vocabulary() {
        let colored = StyleContext::for_test(true, false);
        let green = "\u{1b}[32m";
        let cyan = "\u{1b}[36m";
        let yellow = "\u{1b}[33m";
        let red = "\u{1b}[31m";
        for (state, color) in [
            ("RUNNING", green),
            ("COMPLETED", cyan),
            ("PENDING", yellow),
            ("CONFIGURING", yellow),
            ("COMPLETING", yellow),
            ("SUSPENDED", yellow),
            ("CANCELLED", yellow),
            ("CANCELLED by 1234", yellow),
            ("PREEMPTED", yellow),
            ("FAILED", red),
            ("TIMEOUT", red),
            ("OUT_OF_MEMORY", red),
            ("OOM", red),
            ("NODE_FAIL", red),
            ("BOOT_FAIL", red),
            ("DEADLINE", red),
            ("LAUNCH_FAILED", red),
            ("RECONFIG_FAIL", red),
            ("REVOKED", red),
            ("running", green),
        ] {
            let styled = colored.scheduler_state(state);
            assert!(
                styled.starts_with(color),
                "{state} should be styled with {color:?}, got {styled:?}"
            );
            assert!(styled.contains(state));
        }
        // Unknown and local pseudo states stay unstyled and carry no verdict.
        for state in ["STAGING", "WAITING_FOR_ACCOUNTING", "unknown", ""] {
            assert_eq!(colored.scheduler_state(state), state);
            assert_eq!(colored.scheduler_state_glyph(state), None);
        }
        assert_eq!(
            classify_scheduler_state("CANCELLED+"),
            SchedulerTone::Interrupted
        );
        let unicode = StyleContext::for_test(false, true);
        assert_eq!(
            unicode.scheduler_state_glyph("RUNNING").as_deref(),
            Some("\u{25cf}")
        );
        assert_eq!(
            unicode.scheduler_state_glyph("COMPLETED").as_deref(),
            Some("\u{2713}")
        );
        assert_eq!(
            unicode.scheduler_state_glyph("PENDING").as_deref(),
            Some("\u{25cb}")
        );
        assert_eq!(
            unicode.scheduler_state_glyph("PREEMPTED").as_deref(),
            Some("\u{25b2}")
        );
        assert_eq!(
            unicode.scheduler_state_glyph("OUT_OF_MEMORY").as_deref(),
            Some("\u{2717}")
        );
    }

    #[test]
    fn service_status_and_log_prefixes_use_distinct_palettes() {
        let colored = StyleContext::for_test(true, false);
        assert!(colored.service_status("ready").starts_with("\u{1b}[32m"));
        assert!(colored.service_status("passed").starts_with("\u{1b}[32m"));
        assert!(
            colored
                .service_status("completed")
                .starts_with("\u{1b}[36m")
        );
        assert!(colored.service_status("queued").starts_with("\u{1b}[33m"));
        assert!(
            colored
                .service_status("restarting")
                .starts_with("\u{1b}[33m")
        );
        assert!(colored.service_status("exited").starts_with("\u{1b}[36m"));
        assert!(colored.service_status("failed").starts_with("\u{1b}[31m"));
        assert!(colored.service_status("unknown").starts_with("\u{1b}[2m"));
        assert_eq!(colored.service_status("custom"), "custom");

        // Log prefixes never use the green/yellow/red status hues.
        for service in ["api", "db", "worker", "trainer", "redis", "x", "svc/name"] {
            let prefix = colored.service_log_prefix(service);
            for status_hue in ["\u{1b}[32m", "\u{1b}[33m", "\u{1b}[31m"] {
                assert!(!prefix.contains(status_hue), "{service}: {prefix:?}");
            }
            assert!(prefix.starts_with('[') && prefix.ends_with(']'));
        }
        assert_eq!(
            StyleContext::for_test(false, true).service_log_prefix("api"),
            "[api]"
        );
    }

    #[test]
    fn the_first_six_services_get_distinct_log_prefix_styles() {
        let colored = StyleContext::for_test(true, false);
        // `client` and `server` hash to the same hue.
        let escape = |prefix: String, name: &str| prefix.replace(name, "");
        assert_eq!(
            escape(colored.service_log_prefix("client"), "client"),
            escape(colored.service_log_prefix("server"), "server"),
        );
        assert_ne!(
            escape(colored.service_log_prefix_indexed("server", 0), "server"),
            escape(colored.service_log_prefix_indexed("client", 1), "client"),
        );
        let styles = (0..6)
            .map(|index| colored.service_log_prefix_indexed("svc", index))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(styles.len(), 6, "{styles:?}");
        for prefix in &styles {
            for status_hue in ["\u{1b}[32m", "\u{1b}[33m", "\u{1b}[31m"] {
                assert!(!prefix.contains(status_hue), "{prefix:?}");
            }
        }
        assert_eq!(
            colored.service_log_prefix_indexed("svc", 6),
            colored.service_log_prefix_indexed("svc", 0)
        );
        assert_eq!(
            StyleContext::for_test(false, true).service_log_prefix_indexed("api", 3),
            "[api]"
        );
    }

    #[test]
    fn legacy_helpers_delegate_to_the_stream_bound_context() {
        with_color_policy(ColorPolicy::Always, || {
            assert!(styled_success("ok").contains(ESC));
            assert!(styled_warning("warn").contains(ESC));
            assert!(styled_error("err").contains(ESC));
            assert!(styled_dim("dim").contains(ESC));
            assert!(styled_bold("bold").contains(ESC));
            assert!(styled_label("key", "value").contains(ESC));
            assert!(styled_action_ok().contains(ESC));
            assert!(styled_action_build().contains(ESC));
            assert!(styled_action_reuse().contains(ESC));
            assert!(styled_section_header("Header").contains(ESC));
            assert!(styled_note("note").contains(ESC));
        });

        with_color_policy(ColorPolicy::Never, || {
            assert_eq!(styled_success("ok"), "ok");
            assert_eq!(styled_warning("warn"), "warn");
            assert_eq!(styled_error("err"), "err");
            assert_eq!(styled_dim("dim"), "dim");
            assert_eq!(styled_bold("bold"), "bold");
            assert_eq!(styled_label("key", "value"), "key: value");
            assert_eq!(styled_section_header("Header"), "Header");
            assert_eq!(styled_note("note"), "note");
            // Action badges keep the locale-selected glyph without color.
            assert!(styled_action_ok().ends_with("OK"));
            assert!(!styled_action_ok().contains(ESC));
        });
    }

    #[test]
    fn terminal_notifications_sanitize_control_chars_support_tmux_and_deduplicate_edges() {
        assert_eq!(
            TerminalNotificationMode::from_env_str(Some("1")),
            TerminalNotificationMode::Auto
        );
        assert_eq!(
            TerminalNotificationMode::from_env_str(Some("osc")),
            TerminalNotificationMode::Osc
        );
        assert_eq!(
            TerminalNotificationMode::from_env_str(Some("bell")),
            TerminalNotificationMode::Bell
        );
        assert_eq!(
            TerminalNotificationMode::from_env_str(Some("off")),
            TerminalNotificationMode::Off
        );

        let osc777 = format_terminal_notification(
            "Job\x1b]0;evil;14",
            "ok\x07\nline2",
            TerminalNotificationMode::Osc,
            OscDialect::Osc777,
            false,
        )
        .expect("osc777");
        assert_eq!(osc777, "\x1b]777;notify;Job]0,evil,14;ok line2\x07");

        let tmux_osc9 = format_terminal_notification(
            "Job 14",
            "COMPLETED",
            TerminalNotificationMode::Osc,
            OscDialect::Osc9,
            true,
        )
        .expect("tmux osc9");
        assert!(tmux_osc9.starts_with("\x1bPtmux;\x1b\x1b]9;Job 14: COMPLETED\x07\x1b\\"));

        assert_eq!(
            format_terminal_notification(
                "Job 14",
                "x",
                TerminalNotificationMode::Bell,
                OscDialect::Osc9,
                false,
            )
            .as_deref(),
            Some("\x07")
        );
        assert!(
            format_terminal_notification(
                "Job 14",
                "x",
                TerminalNotificationMode::Off,
                OscDialect::Osc9,
                false,
            )
            .is_none()
        );

        let mut notifier = JobTransitionNotifier::new(TerminalNotificationMode::Auto, "14");
        assert!(
            notifier
                .observe("PENDING", false, false, false, None)
                .is_none()
        );
        assert!(
            notifier
                .observe("PENDING", false, false, false, None)
                .is_none()
        );
        let running = notifier
            .observe("RUNNING", false, false, false, None)
            .expect("PENDING -> RUNNING edge");
        assert!(running.0.contains("running"));
        assert!(
            notifier
                .observe("RUNNING", false, false, false, None)
                .is_none()
        );
        let ready = notifier
            .observe("RUNNING", false, false, true, None)
            .expect("ready edge");
        assert!(ready.0.contains("ready"));
        let alert = notifier
            .observe("RUNNING", false, false, true, Some("GPU idle 10m"))
            .expect("attention edge");
        assert!(alert.1.contains("GPU idle"));
        assert!(
            notifier
                .observe("RUNNING", false, false, true, Some("GPU idle 10m"))
                .is_none()
        );
        let done = notifier
            .observe("COMPLETED", true, false, true, None)
            .expect("terminal edge");
        assert!(done.0.contains("completed"));
        assert!(
            notifier
                .observe("COMPLETED", true, false, true, None)
                .is_none()
        );

        // Fresh submission notifier fires even if the job is already RUNNING or COMPLETED on poll 1.
        let mut fast_done =
            JobTransitionNotifier::for_new_submission(TerminalNotificationMode::Auto, "15");
        let done_fast = fast_done
            .observe("COMPLETED", true, false, false, None)
            .expect("fast completion on first poll must notify");
        assert!(done_fast.0.contains("completed"));

        // PENDING -> CONFIGURING -> RUNNING still triggers the allocation-started edge once.
        let mut cfg_notifier =
            JobTransitionNotifier::for_new_submission(TerminalNotificationMode::Auto, "16");
        assert!(
            cfg_notifier
                .observe("CONFIGURING", false, false, false, None)
                .is_none()
        );
        let started = cfg_notifier
            .observe("RUNNING", false, false, false, None)
            .expect("CONFIGURING -> RUNNING must notify");
        assert!(started.0.contains("running"));
        assert!(
            cfg_notifier
                .observe("RUNNING", false, false, false, None)
                .is_none()
        );

        // Long payloads are capped at 256 chars.
        let huge = "a".repeat(400);
        assert_eq!(sanitize_notification_text(&huge).chars().count(), 256);
    }

    #[test]
    fn a_highlight_survives_dimmed_text_inside_it() {
        let style = StyleContext::for_test(true, true);
        let row = style.highlight(&format!("a {} b", style.muted("dim")));
        let after = row.split("dim").nth(1).expect("text after the dimmed part");
        assert!(after.starts_with("\u{1b}[0m\u{1b}[7m b"), "{row:?}");
        let short_reset = style.highlight("a \u{1b}[m b");
        assert!(
            short_reset.contains("\u{1b}[m\u{1b}[7m b"),
            "{short_reset:?}"
        );
    }

    #[test]
    fn classify_scheduler_state_accepts_status_symbols_and_rejects_arbitrary_prefixes() {
        let unicode = StyleContext::for_test(false, true);
        let ascii = StyleContext::for_test(false, false);
        for (state, tone) in [
            ("RUNNING", SchedulerTone::Running),
            ("COMPLETED", SchedulerTone::Completed),
            ("PENDING", SchedulerTone::Waiting),
            ("CANCELLED", SchedulerTone::Interrupted),
            ("FAILED", SchedulerTone::Failed),
        ] {
            assert_eq!(classify_scheduler_state(state), tone);
            let uni_sym = unicode
                .scheduler_state_symbol(state)
                .expect("unicode symbol");
            assert_eq!(
                classify_scheduler_state(&format!("{uni_sym} {state}")),
                tone
            );
            let asc_sym = ascii.scheduler_state_symbol(state).expect("ascii symbol");
            assert_eq!(
                classify_scheduler_state(&format!("{asc_sym} {state}")),
                tone
            );
        }
        assert_eq!(classify_scheduler_state("a FAILED"), SchedulerTone::Other);
    }

    #[test]
    fn status_and_telemetry_glyphs_match_design_tokens() {
        let tokens = design_tokens();
        let unicode = StyleContext::for_test(false, true);
        let ascii = StyleContext::for_test(false, false);

        assert_eq!(unicode.glyph_ok(), tokens.glyphs.completed.unicode);
        assert_eq!(ascii.glyph_ok(), tokens.glyphs.completed.ascii);
        assert_eq!(unicode.glyph_fail(), tokens.glyphs.action_required.unicode);
        assert_eq!(ascii.glyph_fail(), tokens.glyphs.action_required.ascii);
        assert_eq!(unicode.glyph_warn(), tokens.glyphs.degraded.unicode);
        assert_eq!(ascii.glyph_warn(), tokens.glyphs.degraded.ascii);
        assert_eq!(unicode.glyph_active(), tokens.glyphs.healthy.unicode);
        assert_eq!(ascii.glyph_active(), tokens.glyphs.healthy.ascii);
        assert_eq!(
            unicode.glyph_waiting(),
            tokens.glyphs.healthy.select_hollow(true)
        );
        assert_eq!(
            ascii.glyph_waiting(),
            tokens.glyphs.healthy.select_hollow(false)
        );
        assert_eq!(unicode.glyph_cached(), tokens.glyphs.progressing.unicode);
        assert_eq!(ascii.glyph_cached(), tokens.glyphs.progressing.ascii);
        assert_eq!(unicode.glyph_dash(), tokens.typography.null_placeholder);
        assert_eq!(ascii.glyph_dash(), "-");

        assert_eq!(
            unicode.glyph_useful_compute(),
            tokens.telemetry_glyphs.useful_compute.unicode
        );
        assert_eq!(
            ascii.glyph_useful_compute(),
            tokens.telemetry_glyphs.useful_compute.ascii
        );
        assert_eq!(
            unicode.glyph_declared_idle(),
            tokens.telemetry_glyphs.declared_idle.unicode
        );
        assert_eq!(
            ascii.glyph_declared_idle(),
            tokens.telemetry_glyphs.declared_idle.ascii
        );
        assert_eq!(
            unicode.glyph_not_observed(),
            tokens.telemetry_glyphs.not_observed.unicode
        );
        assert_eq!(
            ascii.glyph_not_observed(),
            tokens.telemetry_glyphs.not_observed.ascii
        );
        assert_eq!(
            unicode.glyph_lower_bound(),
            tokens.telemetry_glyphs.lower_bound_prefix.unicode
        );
        assert_eq!(
            ascii.glyph_lower_bound(),
            tokens.telemetry_glyphs.lower_bound_prefix.ascii
        );
    }
}
