//! Terminal presentation primitives: color policy, stream-bound styling,
//! glyph selection, and desktop notifications.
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

mod notify;
mod style;
#[cfg(test)]
mod tests;

pub use notify::TerminalNotificationMode;
pub(crate) use notify::{JobTransitionNotifier, remote_notify_env_prefix};
pub use style::ColorPolicy;
#[cfg(test)]
pub(crate) use style::with_test_color_policy;
pub(crate) use style::{
    SchedulerTone, StyleContext, classify_scheduler_state, current_color_policy, init_color,
};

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
            .unicode(style::unicode_allowed_raw())
            // Never break a file name or an option at its hyphen.
            .word_splitter(textwrap::WordSplitter::NoHyphenation);
        if !io::stderr().is_terminal() {
            options = options.width(PIPED_DIAGNOSTIC_WIDTH);
        }
        Box::new(options.build())
    }));
}
