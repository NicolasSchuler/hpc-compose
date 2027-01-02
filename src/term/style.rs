//! Stream-bound terminal styling, color policy resolution, Unicode/ASCII glyph
//! selection, and domain-free scheduler/service state tone helpers.

use std::io::{self, IsTerminal};
use std::sync::atomic::{AtomicU8, Ordering};

use crate::design_tokens::design_tokens;
use owo_colors::OwoColorize;

pub(super) static COLOR_POLICY: AtomicU8 = AtomicU8::new(ColorPolicy::Auto as u8);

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

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum OutputStream {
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
pub(super) struct ColorEnvProbe<'a> {
    pub(super) no_color: bool,
    pub(super) clicolor_force: bool,
    pub(super) clicolor_off: bool,
    pub(super) term: Option<&'a str>,
    pub(super) stdout_is_terminal: bool,
    pub(super) stderr_is_terminal: bool,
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
pub(super) fn no_color_requested(value: Option<std::ffi::OsString>) -> bool {
    value.is_some_and(|value| !value.is_empty())
}

/// `CLICOLOR_FORCE` is "active" when it is set to any value other than `0`,
/// per the CLICOLORS informal spec (<https://bixense.com/clicolors/>).
pub(super) fn clicolor_force_active(value: Option<std::ffi::OsString>) -> bool {
    matches!(value, Some(v) if v != "0")
}

/// `CLICOLOR=0` explicitly disables color. Any other value (or unset) leaves
/// the auto/tty behavior intact, per the CLICOLORS informal spec.
pub(super) fn clicolor_disabled(value: Option<std::ffi::OsString>) -> bool {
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
pub(super) fn auto_detect_color_with_terminal_state(
    stream: OutputStream,
    probe: ColorEnvProbe<'_>,
) -> bool {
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
pub(super) fn unicode_allowed_raw() -> bool {
    unicode_allowed_for_locales(
        std::env::var("LC_ALL").ok().as_deref(),
        std::env::var("LC_CTYPE").ok().as_deref(),
        std::env::var("LANG").ok().as_deref(),
    )
}

/// True when UTF-8 glyphs should be drawn: a UTF-8 locale on a terminal that is
/// not `TERM=dumb`. Deliberately independent of `NO_COLOR` and the color
/// policy — removing color must not degrade glyphs to ASCII.
fn unicode_for_terminal() -> bool {
    unicode_for_terminal_state(unicode_allowed_raw(), std::env::var("TERM").ok().as_deref())
}

pub(super) fn unicode_for_terminal_state(utf8_locale: bool, term: Option<&str>) -> bool {
    utf8_locale && term != Some("dumb")
}

pub(super) fn unicode_allowed_for_locales(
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
pub(super) enum WidthSource {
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
    pub(super) width: WidthSource,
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
    pub(super) fn badge_ok(&self) -> String {
        let text = self.glyph_badge(self.glyph_ok(), "OK");
        self.paint(&text, |t| t.green().bold().to_string())
    }

    /// Artifact was built.
    #[must_use]
    pub(super) fn badge_build(&self) -> String {
        let text = self.glyph_badge(self.glyph_active(), "BUILD");
        self.paint(&text, |t| t.yellow().bold().to_string())
    }

    /// Artifact was reused from the cache.
    #[must_use]
    pub(super) fn badge_reuse(&self) -> String {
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
