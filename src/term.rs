//! Terminal presentation primitives: color policy, stream-bound styling, and
//! glyph selection.
//!
//! This module is a pure presentation leaf. It must not depend on job,
//! scheduler, or output modules (`job::logs` imports it), so every helper here
//! classifies plain strings rather than domain types.
//!
//! Styling is bound to the stream it is written to: [`StyleContext::stdout`]
//! and [`StyleContext::stderr`] resolve color independently, so piping stdout
//! into a file never strips color from interactive stderr diagnostics (or the
//! reverse). Glyph selection (UTF-8 versus ASCII) is decided separately from
//! color: `NO_COLOR` removes color but keeps the UTF-8 glyphs a UTF-8 locale can
//! display, while `TERM=dumb` or a non-UTF-8 locale falls back to ASCII.

use std::io::{self, IsTerminal};
use std::sync::atomic::{AtomicU8, Ordering};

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

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum OutputStream {
    Stdout,
    Stderr,
}

pub(crate) fn init_color(policy: ColorPolicy) {
    COLOR_POLICY.store(policy as u8, Ordering::Relaxed);
}

fn current_color_policy() -> ColorPolicy {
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

fn auto_detect_color(stream: OutputStream) -> bool {
    auto_detect_color_with_terminal_state(
        stream,
        no_color_requested(std::env::var_os("NO_COLOR")),
        clicolor_force_active(std::env::var_os("CLICOLOR_FORCE")),
        clicolor_disabled(std::env::var_os("CLICOLOR")),
        std::env::var("TERM").ok().as_deref(),
        io::stdout().is_terminal(),
        io::stderr().is_terminal(),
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
fn auto_detect_color_with_terminal_state(
    stream: OutputStream,
    no_color: bool,
    clicolor_force: bool,
    clicolor_off: bool,
    term: Option<&str>,
    stdout_is_terminal: bool,
    stderr_is_terminal: bool,
) -> bool {
    if no_color {
        return false;
    }
    if clicolor_force {
        return true;
    }
    if term == Some("dumb") {
        return false;
    }
    let is_terminal = match stream {
        OutputStream::Stdout => stdout_is_terminal,
        OutputStream::Stderr => stderr_is_terminal,
    };
    if !is_terminal {
        return false;
    }
    !clicolor_off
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
    /// A fixed width, used by tests to exercise truncation.
    #[cfg(test)]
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
/// token.
pub(crate) fn classify_scheduler_state(state: &str) -> SchedulerTone {
    let token = state
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .trim_end_matches('+')
        .to_ascii_uppercase();
    match token.as_str() {
        "RUNNING" => SchedulerTone::Running,
        "COMPLETED" => SchedulerTone::Completed,
        "PENDING" | "CONFIGURING" | "COMPLETING" | "SUSPENDED" => SchedulerTone::Waiting,
        "CANCELLED" | "PREEMPTED" => SchedulerTone::Interrupted,
        "FAILED" | "TIMEOUT" | "OUT_OF_MEMORY" | "OOM" | "NODE_FAIL" | "BOOT_FAIL" | "DEADLINE"
        | "LAUNCH_FAILED" | "RECONFIG_FAIL" | "REVOKED" => SchedulerTone::Failed,
        _ => SchedulerTone::Other,
    }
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
            #[cfg(test)]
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

    /// Search-match emphasis (reverse video).
    #[must_use]
    pub(crate) fn highlight(&self, text: &str) -> String {
        self.paint(text, |t| t.reversed().to_string())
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
        let text = self.glyph_badge("\u{2713}", "OK");
        self.paint(&text, |t| t.green().bold().to_string())
    }

    /// Artifact was built.
    #[must_use]
    pub(crate) fn badge_build(&self) -> String {
        let text = self.glyph_badge("\u{25cf}", "BUILD");
        self.paint(&text, |t| t.yellow().bold().to_string())
    }

    /// Artifact was reused from the cache.
    #[must_use]
    pub(crate) fn badge_reuse(&self) -> String {
        let text = self.glyph_badge("\u{25d0}", "REUSE");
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

    /// Success mark.
    #[must_use]
    pub(crate) const fn glyph_ok(&self) -> &'static str {
        if self.unicode { "\u{2713}" } else { "+" }
    }

    /// Failure mark.
    #[must_use]
    pub(crate) const fn glyph_fail(&self) -> &'static str {
        if self.unicode { "\u{2717}" } else { "x" }
    }

    /// Warning mark.
    #[must_use]
    pub(crate) const fn glyph_warn(&self) -> &'static str {
        "!"
    }

    /// Active or selected item.
    #[must_use]
    pub(crate) const fn glyph_active(&self) -> &'static str {
        if self.unicode { "\u{25cf}" } else { "*" }
    }

    /// Waiting or idle item.
    #[must_use]
    pub(crate) const fn glyph_waiting(&self) -> &'static str {
        if self.unicode { "\u{25cb}" } else { "o" }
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

    /// Reused-from-cache mark (matches the `REUSE` badge glyph).
    #[must_use]
    pub(crate) const fn glyph_cached(&self) -> &'static str {
        if self.unicode { "\u{25d0}" } else { "~" }
    }

    /// Inline separator between compact status fields.
    #[must_use]
    pub(crate) const fn glyph_separator(&self) -> &'static str {
        if self.unicode { "\u{00b7}" } else { "-" }
    }

    /// Dash joining a headline to its explanation.
    #[must_use]
    pub(crate) const fn glyph_dash(&self) -> &'static str {
        if self.unicode { "\u{2014}" } else { "-" }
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
        match classify_scheduler_state(state) {
            SchedulerTone::Running => Some(self.success(self.glyph_active())),
            SchedulerTone::Completed => Some(self.info(self.glyph_ok())),
            SchedulerTone::Waiting => Some(self.warning(self.glyph_waiting())),
            SchedulerTone::Interrupted => Some(self.warning(self.glyph_warn())),
            SchedulerTone::Failed => Some(self.danger(self.glyph_fail())),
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

    /// A stable per-service `[name]` log prefix. Hues are drawn from a palette
    /// that deliberately excludes the status colors (green/yellow/red) so a
    /// service name never reads as a health signal.
    #[must_use]
    pub(crate) fn service_log_prefix(&self, service: &str) -> String {
        if !self.color {
            return format!("[{service}]");
        }
        let name = match simple_hash(service) as usize % 6 {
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
            stream, false, false, false, term, stdout_tty, stderr_tty,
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
            true,
            false,
            false,
            Some("xterm-256color"),
            true,
            true,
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
            false,
            true, // CLICOLOR_FORCE
            false,
            Some("xterm-256color"),
            false, // not a tty
            false,
        ));
        // ...and even under TERM=dumb.
        assert!(auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            false,
            true,
            false,
            Some("dumb"),
            false,
            false,
        ));
    }

    #[test]
    fn clicolor_zero_disables_color_on_a_tty() {
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            false,
            false,
            true, // CLICOLOR=0
            Some("xterm-256color"),
            true, // is a tty
            true,
        ));
    }

    /// Pins the full precedence order documented on
    /// `auto_detect_color_with_terminal_state`.
    #[test]
    fn color_precedence_order_is_pinned() {
        // 1. NO_COLOR wins over CLICOLOR_FORCE.
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            true, // NO_COLOR
            true, // CLICOLOR_FORCE
            false,
            Some("xterm-256color"),
            true,
            true,
        ));
        // 2. CLICOLOR_FORCE wins over TERM=dumb, not-a-tty, and CLICOLOR=0.
        assert!(auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            false,
            true, // CLICOLOR_FORCE
            true, // CLICOLOR=0 (ignored under force)
            Some("dumb"),
            false, // not a tty
            false,
        ));
        // 3. TERM=dumb wins over a live tty and CLICOLOR (non-force).
        assert!(!auto_detect_color_with_terminal_state(
            OutputStream::Stdout,
            false,
            false,
            false,
            Some("dumb"),
            true, // tty, but dumb
            true,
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
            false,
            false,
            true, // CLICOLOR=0
            Some("xterm-256color"),
            true,
            true,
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
    fn semantic_tokens_emit_ansi_only_when_color_is_enabled() {
        let colored = StyleContext::for_test(true, false);
        let plain = StyleContext::for_test(false, false);
        let tokens: [fn(&StyleContext, &str) -> String; 7] = [
            StyleContext::heading,
            StyleContext::muted,
            StyleContext::success,
            StyleContext::info,
            StyleContext::warning,
            StyleContext::danger,
            StyleContext::highlight,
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
            Some("!")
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
}
