//! Confirmation modal overlay for mutating restart, stop, and withdrawal actions.

use super::overlay_centered_box;
use crate::watch_ui::input::ConfirmAction;
use crate::watch_ui::model::WatchFrameModel;
use crate::watch_ui::text::{fit_line, pad_line, sanitize_plain_text, visible_width, wrap_words};
use crate::watch_ui::widgets::{Glyphs, OVERLAY_FRAME_INSET_X};

/// A confirmation's lines wrapped to one width: the sentence naming the
/// action and its whole target, the keys (both required), and the
/// explanation that goes first when rows are short.
struct ConfirmLines {
    target: Vec<String>,
    keys: Vec<String>,
    explanation: Vec<String>,
}

impl ConfirmLines {
    fn required_rows(&self) -> usize {
        self.target.len() + self.keys.len()
    }
}

/// The lines of a confirmation wrapped to `inner` cells. The sentence names
/// the action, the service and job, and the cluster profile when the record
/// has one. Nothing is cut: a long name wraps by cells.
fn confirm_lines(m: &WatchFrameModel<'_>, action: ConfirmAction, inner: usize) -> ConfirmLines {
    let style = &m.style;
    let inner = inner.max(1);
    let job_id = sanitize_plain_text(&m.snapshot.record.job_id);
    let (mut target, explanation, keys) = match action {
        ConfirmAction::RestartService => {
            let service = sanitize_plain_text(m.overlays.pending_confirm_service.unwrap_or(""));
            (
                format!("Restart {service} in job {job_id}"),
                "The other services and the job keep running.",
                "y restart  n/Esc keep",
            )
        }
        ConfirmAction::GracefulCancel => (
            format!("Stop job {job_id}"),
            "Services get SIGTERM, then artifacts are saved.",
            "y stop  n/Esc keep",
        ),
        ConfirmAction::WithdrawQueued => (
            format!("Withdraw queued job {job_id}"),
            "It leaves the queue before anything runs.",
            "y withdraw  n/Esc keep",
        ),
    };
    if let Some(profile) = m.hint_context.profile.as_deref() {
        target.push_str(&format!(
            " on cluster profile {}",
            sanitize_plain_text(profile)
        ));
    }
    let keys = if visible_width(keys) <= inner {
        vec![keys.to_string()]
    } else {
        wrap_words(keys, inner)
    };
    ConfirmLines {
        target: wrap_words(&target, inner),
        keys: keys.iter().map(|line| style.warning(line)).collect(),
        explanation: wrap_words(explanation, inner)
            .iter()
            .map(|line| style.muted(line))
            .collect(),
    }
}

/// Draws the restart or graceful-stop confirmation over the body and says
/// whether it is fully readable: the action, the complete target and the
/// keys. The box is centered when it fits, else the lines take the whole
/// body without a frame. When even that cannot show the target, the body
/// says to enlarge the terminal and the result is `false`, so the session
/// dismisses the request instead of accepting a blind `y`.
pub(in crate::watch_ui) fn overlay_confirm(
    mut body: Vec<String>,
    m: &WatchFrameModel<'_>,
    action: ConfirmAction,
    g: &Glyphs,
    width: usize,
) -> (Vec<String>, bool) {
    let style = &m.style;
    let height = body.len();
    let title = match action {
        ConfirmAction::RestartService => " Confirm restart ",
        ConfirmAction::GracefulCancel => " Confirm stop ",
        ConfirmAction::WithdrawQueued => " Confirm withdrawal ",
    };
    if action == ConfirmAction::RestartService && m.overlays.pending_confirm_service.is_none() {
        return (body, false);
    }
    // A framed box: borders and one cell of padding on each side.
    let framed_inner = width.saturating_sub(OVERLAY_FRAME_INSET_X).min(60);
    if width >= 28 && framed_inner >= 16 {
        let lines = confirm_lines(m, action, framed_inner);
        if lines.required_rows() + 2 <= height {
            let room = height - 2 - lines.required_rows();
            let mut content = lines.target;
            // The explanation and a spacer sit above the keys when they fit.
            if room > lines.explanation.len() {
                content.extend(lines.explanation);
                content.push(String::new());
            }
            content.extend(lines.keys);
            let inner = content
                .iter()
                .map(|line| visible_width(line))
                .max()
                .unwrap_or(0)
                .max(visible_width(title) + 2)
                .min(framed_inner);
            let content = content
                .into_iter()
                .map(|line| pad_line(&line, inner))
                .collect();
            return (
                overlay_centered_box(body, title, content, g, style, width),
                true,
            );
        }
    }
    // No frame: the whole width and height for the required lines.
    let lines = confirm_lines(m, action, width);
    let content = (lines.required_rows() <= height).then(|| {
        lines
            .target
            .into_iter()
            .chain(lines.keys)
            .collect::<Vec<_>>()
    });
    if let Some(content) = content {
        let top = (height - content.len()) / 2;
        for row in body.iter_mut() {
            *row = pad_line("", width);
        }
        for (offset, line) in content.into_iter().enumerate() {
            body[top + offset] = fit_line(&line, width);
        }
        return (body, true);
    }
    let message = wrap_words("Too small to show the target. Enlarge the terminal.", width);
    for (index, row) in body.iter_mut().enumerate() {
        let line = message.get(index).map_or("", String::as_str);
        *row = fit_line(&style.warning(line), width);
    }
    (body, false)
}
