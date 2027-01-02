//! Canonical lifecycle stage trail and declared-phase header strip.

use super::attention::header_attention_row;
use crate::insight::service_graph::service_was_launched;
use crate::job::measurements::{LivePhaseStripItem, LivePhaseStripItemState};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;
use crate::watch_ui::input::BandMode;
use crate::watch_ui::model::{WatchFrameModel, job_is_queued};
use crate::watch_ui::text::{sanitize_plain_text, visible_width};
use crate::watch_ui::widgets::{Glyphs, compose_left_right, fit_segments};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CanonicalPhase {
    Queue,
    BootToReady,
    ActiveRun,
    Teardown,
    Done,
}

/// The canonical phase a failed job ended in, from what its services did:
/// still queued when nothing launched and no start is known; booting when a
/// service never launched or a configured readiness probe never passed;
/// otherwise the run itself. Later phases were never reached.
fn failed_in_phase(m: &WatchFrameModel<'_>) -> CanonicalPhase {
    let services = &m.snapshot.services;
    if m.snapshot.job_started_at_unix.is_none() && !services.iter().any(service_was_launched) {
        return CanonicalPhase::Queue;
    }
    let never_ready = services.iter().any(|service| {
        !service_was_launched(service)
            || (service.readiness_configured == Some(true)
                && service.ready_at.is_none()
                && service.healthy != Some(true))
    });
    if never_ready {
        CanonicalPhase::BootToReady
    } else {
        CanonicalPhase::ActiveRun
    }
}

fn current_canonical_phase(m: &WatchFrameModel<'_>) -> CanonicalPhase {
    if m.snapshot.scheduler.terminal {
        return CanonicalPhase::Done;
    }
    if job_is_queued(&m.snapshot.scheduler) {
        return CanonicalPhase::Queue;
    }
    let services = &m.snapshot.services;
    let any_stopped = services
        .iter()
        .any(|s| s.status.as_deref() == Some("stopped"));
    if any_stopped {
        return CanonicalPhase::Teardown;
    }
    let any_readiness_pending = services
        .iter()
        .any(|s| s.status.as_deref() == Some("starting"));
    if any_readiness_pending {
        return CanonicalPhase::BootToReady;
    }
    CanonicalPhase::ActiveRun
}

/// How much of a declared phase's timing its chip states. The strip
/// shortens chips step by step until it fits its row, completed phases
/// first, and never cuts a number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PhaseChipDetail {
    /// Elapsed time and limit: `train 4h 15m / 5h`.
    Full,
    /// Completed phases drop their limit: `stage_weights 3m 58s`.
    CompletedElapsed,
    /// Completed phases drop their timing: `stage_weights`.
    CompletedName,
}

/// Plain text of one declared-phase chip at `detail`.
fn phase_chip_text(item: &LivePhaseStripItem, detail: PhaseChipDetail, g: &Glyphs) -> String {
    use LivePhaseStripItemState as State;
    let completed = matches!(item.state, State::Completed | State::CompletedOverrun);
    let mut label = sanitize_plain_text(&item.name).into_owned();
    if let Some(exp_count) = item.expected_count {
        label.push_str(&format!(" {}/{exp_count}", item.iteration));
    } else if item.iteration > 1 {
        label.push_str(&format!(" {}{}", g.times, item.iteration));
    }
    let show_elapsed = !(completed && detail >= PhaseChipDetail::CompletedName);
    let show_limit = !(completed && detail >= PhaseChipDetail::CompletedElapsed);
    if let Some(elapsed) = item.elapsed_seconds.filter(|_| show_elapsed) {
        label.push_str(&format!(" {}", format_duration_human(elapsed)));
        if let Some(limit) = item.expect_seconds.filter(|_| show_limit) {
            label.push_str(&format!(" / {}", format_duration_human(limit)));
        }
    }
    let glyph = match item.state {
        State::Completed => g.ok,
        State::Active => g.active,
        State::Overrun | State::CompletedOverrun => g.warn,
        State::Pending => g.dot,
    };
    let mut text = format!("{glyph} {label}");
    if matches!(item.state, State::Overrun | State::CompletedOverrun)
        && show_limit
        && let Some(warn) = item.warn_after_seconds
    {
        text.push_str(&format!(" (warn after {})", format_duration_human(warn)));
    }
    text
}

/// Colours a chip's leading state glyph; the label stays plain.
fn styled_phase_chip(style: &StyleContext, state: LivePhaseStripItemState, text: &str) -> String {
    use LivePhaseStripItemState as State;
    let (glyph, rest) = text.split_once(' ').unwrap_or((text, ""));
    let glyph = match state {
        State::Completed => style.success(glyph),
        State::Active => style.info(glyph),
        State::Overrun | State::CompletedOverrun => style.warning(glyph),
        State::Pending => style.muted(glyph),
    };
    if matches!(state, State::Pending) {
        format!("{glyph} {}", style.muted(rest))
    } else {
        format!("{glyph} {rest}")
    }
}

/// Whether the job has declared phases or active phase overlays to show in the
/// dedicated `PHASE` strip.
fn has_declared_phases(m: &WatchFrameModel<'_>) -> bool {
    m.snapshot
        .phase_strip
        .as_ref()
        .is_some_and(|strip| !strip.main_phases.is_empty() || !strip.active_overlays.is_empty())
}

/// `PHASE ✓ stage_weights 3m 58s ▸ ● train 4h 15m / 5h`: the declared
/// phases, fitted to `width` cells; `None` when the job declares none.
pub(in crate::watch_ui) fn render_phase_strip(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Option<String> {
    if !has_declared_phases(m) {
        return None;
    }
    let style = &m.style;
    let strip = m.snapshot.phase_strip.as_ref()?;
    let overlays = strip
        .active_overlays
        .iter()
        .map(|ov| {
            let tag = format!(
                "[{}:{} {}]",
                sanitize_plain_text(&ov.track),
                sanitize_plain_text(&ov.name),
                format_duration_human(ov.elapsed_seconds)
            );
            if ov.overrun {
                format!("{} {tag}", style.warning(g.warn))
            } else {
                tag
            }
        })
        .collect::<Vec<_>>();
    let arrow = format!(" {} ", style.muted(g.select));
    let lead = style.muted("PHASE");
    let build = |detail: PhaseChipDetail| {
        let chips = strip
            .main_phases
            .iter()
            .map(|item| styled_phase_chip(style, item.state, &phase_chip_text(item, detail, g)))
            .collect::<Vec<_>>();
        let mut line = if chips.is_empty() {
            lead.clone()
        } else {
            format!("{lead} {}", chips.join(&arrow))
        };
        for overlay in &overlays {
            line.push(' ');
            line.push_str(overlay);
        }
        line
    };
    for detail in [
        PhaseChipDetail::Full,
        PhaseChipDetail::CompletedElapsed,
        PhaseChipDetail::CompletedName,
    ] {
        let line = build(detail);
        if visible_width(&line) <= width {
            return Some(line);
        }
    }
    // Still too wide: count the completed phases instead of naming them,
    // then keep whole chips from the active phase on.
    let chips = strip
        .main_phases
        .iter()
        .map(|item| {
            styled_phase_chip(
                style,
                item.state,
                &phase_chip_text(item, PhaseChipDetail::CompletedName, g),
            )
        })
        .collect::<Vec<_>>();
    let done = strip
        .main_phases
        .iter()
        .take_while(|item| {
            matches!(
                item.state,
                LivePhaseStripItemState::Completed | LivePhaseStripItemState::CompletedOverrun
            )
        })
        .count()
        .min(chips.len().saturating_sub(1));
    let earlier = if done > 0 {
        format!("{} {done} done{arrow}", style.success(g.ok))
    } else {
        String::new()
    };
    let room = width.saturating_sub(visible_width(&lead) + 1 + visible_width(&earlier));
    let mut line = format!(
        "{lead} {earlier}{}",
        fit_segments(&chips[done..], &arrow, room, g, style)
    );
    for overlay in &overlays {
        if visible_width(&line) + 1 + visible_width(overlay) <= width {
            line.push(' ');
            line.push_str(overlay);
        }
    }
    Some(line)
}

/// `✓ queue ▸ ✓ start ▸ ● run ▸ · stop`: where a job without declared
/// phases stands, or where it failed.
fn stage_trail(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let style = &m.style;
    let current = current_canonical_phase(m);
    let stages = [
        (CanonicalPhase::Queue, "queue"),
        (CanonicalPhase::BootToReady, "start"),
        (CanonicalPhase::ActiveRun, "run"),
        (CanonicalPhase::Teardown, "stop"),
    ];
    let rank = |phase: CanonicalPhase| match phase {
        CanonicalPhase::Queue => 0u8,
        CanonicalPhase::BootToReady => 1,
        CanonicalPhase::ActiveRun => 2,
        CanonicalPhase::Teardown => 3,
        CanonicalPhase::Done => 4,
    };
    let cur_rank = rank(current);
    // A failed run marks the phase it failed in and leaves later phases
    // unreached instead of checking all of them.
    let failed_rank = (m.snapshot.scheduler.terminal && m.snapshot.scheduler.failed)
        .then(|| rank(failed_in_phase(m)));
    let mut parts = Vec::with_capacity(stages.len());
    for (phase, label) in stages {
        let r = rank(phase);
        if let Some(failed_rank) = failed_rank {
            parts.push(match r.cmp(&failed_rank) {
                std::cmp::Ordering::Less => format!("{} {label}", style.success(g.ok)),
                std::cmp::Ordering::Equal => format!("{} {label}", style.danger(g.fail)),
                std::cmp::Ordering::Greater => style.muted(&format!("{} {label}", g.dot)),
            });
            continue;
        }
        // Done and current stages tint their glyph; the label stays plain.
        let item = if r < cur_rank {
            format!("{} {label}", style.success(g.ok))
        } else if r == cur_rank {
            format!("{} {label}", style.info(g.active))
        } else {
            style.muted(&format!("{} {label}", g.dot))
        };
        parts.push(item);
    }
    let arrow = format!(" {} ", style.muted(g.select));
    parts.join(&arrow)
}

/// The status row, with the stage trail at its right end where a job
/// without declared phases leaves room for it.
pub(in crate::watch_ui) fn header_status_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> String {
    let status = header_attention_row(m, g, width, true);
    let declared = has_declared_phases(m);
    // A run that ended well passed every stage.
    let done = m.snapshot.scheduler.terminal && !m.snapshot.scheduler.failed;
    if declared || done || m.overlays.band_mode == BandMode::Off {
        return status;
    }
    let trail = stage_trail(m, g);
    if visible_width(&status) + 3 + visible_width(&trail) > width {
        return status;
    }
    compose_left_right(&status, &trail, width)
}
