//! Choose the layout, compose panels and apply modal overlays.

use super::charts::{render_telemetry_digest, render_telemetry_panel};
use super::footer::footer_rows;
use super::graph::render_dag_view;
use super::header::{
    attention_row_shows_error, failure_advice_rows, header_attention_row, header_gauge_row,
    header_status_row, header_title_row, render_jobs_strip, render_phase_strip,
};
use super::input::{ActiveOverlay, BandMode, BodyView, InputMode, PaneFocus};
use super::log_pane::{LogPaneOpts, render_logs_pane};
#[cfg(test)]
use super::model::WatchModel;
use super::model::{
    COMPACT_ATTENTION_MIN_HEIGHT, LogViewport, MIN_USABLE_HEIGHT, MIN_USABLE_WIDTH, RenderedFrame,
    STOPS_JOB_HINT, WatchFrameModel, frame_is_usable, live_telemetry_view,
};
use super::overlays::{
    overlay_confirm, overlay_copy_menu, overlay_evidence, overlay_files_drawer, overlay_help,
    overlay_job_picker,
};
use super::preferences::QuitAction;
use super::selection::effective_services;
use super::services::{
    ServicePaneOpts, left_pane_width, render_service_detail, render_services_column,
};
use super::text::{fit_line, pad_line, sanitize_plain_text, sanitize_rendered_row, visible_width};
use super::widgets::{
    Glyphs, PANEL_FRAME_INSET_X, PaneSize, PanelChrome, RenderStyle, framed_panel,
};
use crate::job::observations::PsServiceRow;
use std::borrow::Cow;

/// Below this height the header and footer collapse to one row each.
const FULL_CHROME_MIN_HEIGHT: usize = 12;

/// With `P` on auto, the telemetry panel needs this much room.
const TELEMETRY_PANEL_MIN_WIDTH: usize = 100;
const TELEMETRY_PANEL_MIN_HEIGHT: usize = 30;
/// Terminal heights from which each telemetry chart gets two and three rows.
const TWO_ROW_CHARTS_MIN_HEIGHT: usize = 36;
const THREE_ROW_CHARTS_MIN_HEIGHT: usize = 50;
/// With `P` forced on, the telemetry panel still needs this much room.
const TELEMETRY_PANEL_FORCED_MIN_WIDTH: usize = 60;
const TELEMETRY_PANEL_FORCED_MIN_HEIGHT: usize = 20;
const PHASE_STRIP_MIN_HEIGHT: usize = 16;
/// Header rows at most on a terminal too short for the telemetry panel; the
/// advice of a failed job may add one.
const SMALL_HEADER_ROWS: usize = 4;
/// The jobs strip appears from this height when two or more jobs exist.
const JOBS_STRIP_MIN_HEIGHT: usize = 14;

#[cfg(test)]
pub(super) fn render_watch_frame(model: &WatchModel, width: usize, height: usize) -> String {
    render_watch_frame_model(&WatchFrameModel::from(model), width, height).text
}

pub(super) fn render_watch_frame_model(
    m: &WatchFrameModel<'_>,
    width: usize,
    height: usize,
) -> RenderedFrame {
    let live = live_telemetry_view(m);
    let live_model;
    let m = match &live {
        Some(telemetry) => {
            let mut cloned = m.clone();
            cloned.telemetry.current = Some(telemetry);
            live_model = cloned;
            &live_model
        }
        None => m,
    };
    let width = width.max(1);
    let height = height.max(1);
    if !frame_is_usable(width, height) {
        return RenderedFrame {
            text: render_too_small_watch_frame(m, width, height),
            log_view: None,
            confirm_shown: false,
            overlay_scroll: None,
        };
    }
    let g = Glyphs::for_style(&m.style);
    let effective = effective_services(&m.snapshot.services, m.filter, m.sort_mode);
    let selected = effective.get(m.selected_index).copied();
    let full_chrome = height >= FULL_CHROME_MIN_HEIGHT;

    let mut rows = vec![fit_line(&header_title_row(m, &g, width, height), width)];
    // Whether the attention row (which states a refresh error) is drawn.
    let mut attention_rendered = false;
    // Bucket width of the charts on screen, for the quality overlay.
    let mut chart_seconds_per_column = None;
    // The keybinding help is modal: it takes the whole body so it never
    // has to cut a binding to fit beside the telemetry panel.
    if full_chrome && !m.overlays.help_open {
        rows.push(fit_line(&header_gauge_row(m, &g, width), width));
        rows.push(fit_line(&header_status_row(m, &g, width), width));
        attention_rendered = true;
        let small = height < TELEMETRY_PANEL_MIN_HEIGHT;
        rows.extend(
            failure_advice_rows(m, &g, width, if small { 1 } else { 2 })
                .iter()
                .map(|row| fit_line(row, width)),
        );
        // On a small terminal the panes come first: what the header may still
        // add takes one row in all, and none under the advice of a failure.
        let mut extra_rows = if small {
            SMALL_HEADER_ROWS.saturating_sub(rows.len())
        } else {
            usize::MAX
        };
        let show_phase = match m.overlays.band_mode {
            BandMode::Off => false,
            BandMode::On => height >= FULL_CHROME_MIN_HEIGHT,
            BandMode::Auto => height >= PHASE_STRIP_MIN_HEIGHT,
        };
        let show_panel = show_telemetry_panel(m, width, height);
        // The phases sit directly above the charts, `PHASE` in line with the
        // chart labels inside the panel's border.
        let indent = if show_panel { 2 } else { 0 };
        let phases = (show_phase && extra_rows > 0)
            .then(|| render_phase_strip(m, &g, width.saturating_sub(indent)))
            .flatten();
        extra_rows = extra_rows.saturating_sub(usize::from(phases.is_some()));
        if m.jobs.jobs.len() >= 2 && height >= JOBS_STRIP_MIN_HEIGHT && extra_rows > 0 {
            rows.push(fit_line(&render_jobs_strip(m, &g, width), width));
            extra_rows -= 1;
        }
        if let Some(strip) = phases {
            rows.push(fit_line(&format!("{}{strip}", " ".repeat(indent)), width));
        }
        if show_panel {
            let panel =
                render_telemetry_panel(m, &g, width, live.is_some(), telemetry_chart_rows(height));
            chart_seconds_per_column = Some(panel.seconds_per_column);
            rows.extend(panel.rows);
        } else if extra_rows > 0 && show_telemetry_digest(m, width, height) {
            rows.push(fit_line(&render_telemetry_digest(m, &g, width), width));
        }
    } else if height >= COMPACT_ATTENTION_MIN_HEIGHT && !m.overlays.help_open {
        rows.push(fit_line(&header_attention_row(m, &g, width, false), width));
        attention_rendered = true;
    }
    let footer = footer_rows(
        m,
        &g,
        width,
        full_chrome,
        attention_rendered && attention_row_shows_error(m),
    );
    let body_height = height.saturating_sub(rows.len() + footer.len());

    let (mut body, log_view) = match m.overlays.body_view {
        BodyView::Dag => (render_dag_view(m, selected, &g, width, body_height), None),
        BodyView::ServiceDetail => match selected {
            Some(service) => {
                let detail = if full_chrome {
                    let inner = width.saturating_sub(PANEL_FRAME_INSET_X);
                    let title = format!(
                        "Service {} {}",
                        g.dot,
                        sanitize_plain_text(&service.service_name)
                    );
                    framed_panel(
                        PanelChrome {
                            title: &title,
                            right: "",
                            focused: true,
                        },
                        render_service_detail(m, service, inner, body_height),
                        PaneSize::new(width, body_height),
                        RenderStyle::new(&g, &m.style),
                    )
                } else {
                    render_service_detail(m, service, width, body_height)
                };
                (detail, None)
            }
            None => render_body(
                m,
                &effective,
                selected,
                &g,
                PaneSize::new(width, body_height),
                full_chrome,
            ),
        },
        BodyView::Panes => render_body(
            m,
            &effective,
            selected,
            &g,
            PaneSize::new(width, body_height),
            full_chrome,
        ),
    };
    body.resize_with(body_height, || pad_line("", width));
    let mut overlay_scroll = None;
    match m.overlays.active_overlay {
        ActiveOverlay::Files => {
            let scroll;
            (body, scroll) = overlay_files_drawer(body, m, &g, width);
            overlay_scroll = Some(scroll);
        }
        ActiveOverlay::Evidence => {
            let scroll;
            (body, scroll) = overlay_evidence(body, m, &g, width, chart_seconds_per_column);
            overlay_scroll = Some(scroll);
        }
        ActiveOverlay::None => {}
    }
    if m.overlays.help_open {
        let scroll;
        (body, scroll) = overlay_help(body, m, &g, width);
        overlay_scroll = Some(scroll);
    }
    let mut confirm_shown = false;
    match m.overlays.input_mode {
        InputMode::Confirm(action) => {
            (body, confirm_shown) = overlay_confirm(body, m, action, &g, width);
        }
        InputMode::CopyMenu => body = overlay_copy_menu(body, m, selected, &g, width),
        InputMode::JobPicker => body = overlay_job_picker(body, m, &g, width),
        InputMode::Normal | InputMode::Search | InputMode::LogSearch => {}
    }
    rows.extend(body);
    rows.extend(footer);
    let safe_rows: Vec<Cow<'_, str>> = rows.iter().map(|row| sanitize_rendered_row(row)).collect();
    RenderedFrame {
        text: safe_rows.join("\n"),
        log_view,
        confirm_shown,
        overlay_scroll,
    }
}

/// Whether the framed telemetry panel fits: `P` cycles auto (wide and tall
/// terminals), on, and off. It needs telemetry to show.
fn show_telemetry_panel(m: &WatchFrameModel<'_>, width: usize, height: usize) -> bool {
    let has_data = !m.telemetry.history.is_empty() || m.telemetry.current.is_some();
    has_data
        && match m.overlays.band_mode {
            BandMode::Off => false,
            BandMode::On => {
                width >= TELEMETRY_PANEL_FORCED_MIN_WIDTH
                    && height >= TELEMETRY_PANEL_FORCED_MIN_HEIGHT
            }
            BandMode::Auto => {
                width >= TELEMETRY_PANEL_MIN_WIDTH && height >= TELEMETRY_PANEL_MIN_HEIGHT
            }
        }
}

/// Rows of each telemetry chart: taller terminals resolve more levels.
const fn telemetry_chart_rows(height: usize) -> usize {
    if height >= THREE_ROW_CHARTS_MIN_HEIGHT {
        3
    } else if height >= TWO_ROW_CHARTS_MIN_HEIGHT {
        2
    } else {
        1
    }
}

/// Whether one telemetry row stands in for the panel: on auto, where the
/// panel would fit only if forced on (`P`), so the log keeps the room.
fn show_telemetry_digest(m: &WatchFrameModel<'_>, width: usize, height: usize) -> bool {
    let has_data = !m.telemetry.history.is_empty() || m.telemetry.current.is_some();
    has_data
        && m.overlays.band_mode == BandMode::Auto
        && width >= TELEMETRY_PANEL_FORCED_MIN_WIDTH
        && height >= TELEMETRY_PANEL_FORCED_MIN_HEIGHT
}

/// The keys the resize view offers in the current input mode, consequence
/// first: what `q` does to the job is never cut for the word `resize`. A
/// text prompt types `q` and a menu closes on it, so they offer `Esc`.
fn too_small_hint(m: &WatchFrameModel<'_>) -> &'static str {
    match m.overlays.input_mode {
        InputMode::Search | InputMode::LogSearch => "Esc cancel",
        InputMode::CopyMenu | InputMode::JobPicker => "Esc close",
        InputMode::Confirm(_) => "n/Esc cancel",
        InputMode::Normal if m.archive_mode || m.hold_state.is_some() => "q exit",
        InputMode::Normal => match m.quit_action {
            QuitAction::Detach => "q detach",
            QuitAction::StopJob => STOPS_JOB_HINT,
        },
    }
}

fn render_too_small_watch_frame(m: &WatchFrameModel<'_>, width: usize, height: usize) -> String {
    let need = format!("need {MIN_USABLE_WIDTH}x{MIN_USABLE_HEIGHT}");
    let have = format!("have {width}x{height}");
    let mut info = vec![
        "hpc-compose watch".to_string(),
        "terminal too small".to_string(),
    ];
    let combined = format!("{need}, {have}");
    if visible_width(&combined) <= width {
        info.push(combined);
    } else {
        info.push(need);
        info.push(have);
    }
    // A notice (such as a dismissed prompt) outranks the title.
    let spare = height.saturating_sub(1);
    if let Some(notice) = m.status.notice {
        if info.len() + 1 > spare {
            info.remove(0);
        }
        info.push(sanitize_plain_text(notice).into_owned());
    }
    // The recovery hint always keeps the last row; blank rows fill the
    // rest so the frame covers the whole terminal.
    let mut lines = info
        .into_iter()
        .take(spare)
        .map(|line| fit_line(&line, width))
        .collect::<Vec<_>>();
    lines.resize_with(spare, || pad_line("", width));
    let mut hint = too_small_hint(m);
    if hint == STOPS_JOB_HINT && visible_width(hint) > width {
        // Too narrow to say that `q` stops the job: `q` is held back.
        hint = "resize";
    }
    let with_resize = format!("{hint} | resize");
    lines.push(fit_line(
        if visible_width(&with_resize) <= width {
            &with_resize
        } else {
            hint
        },
        width,
    ));
    lines.join("\n")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyLayout {
    Split,
    Stacked,
    ZoomServices,
    ZoomLogs,
}

fn body_layout(m: &WatchFrameModel<'_>, width: usize) -> BodyLayout {
    match (m.overlays.zoomed, m.overlays.focus) {
        (true, PaneFocus::Logs) => BodyLayout::ZoomLogs,
        (true, PaneFocus::Services) => BodyLayout::ZoomServices,
        _ if width >= SPLIT_LAYOUT_MIN_WIDTH => BodyLayout::Split,
        _ => BodyLayout::Stacked,
    }
}

/// Renders the services and logs panes; `framed` draws rounded panel
/// borders (full chrome) instead of plain title rows (compact terminals).
fn render_body(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    size: PaneSize,
    framed: bool,
) -> (Vec<String>, Option<LogViewport>) {
    let PaneSize { width, height } = size;
    if height == 0 {
        return (Vec::new(), None);
    }
    match body_layout(m, width) {
        BodyLayout::Split => {
            let left_width = left_pane_width(m, effective, width, framed);
            let gap = if framed { 1 } else { 3 };
            let log_width = width.saturating_sub(left_width + gap);
            let left = render_services_column(
                m,
                effective,
                selected,
                g,
                ServicePaneOpts {
                    size: PaneSize::new(left_width, height),
                    with_details: true,
                    framed,
                },
            );
            let (right, view) = render_logs_pane(
                m,
                selected,
                g,
                LogPaneOpts {
                    size: PaneSize::new(log_width, height),
                    rail: true,
                    framed,
                },
            );
            let separator = if framed {
                " ".to_string()
            } else {
                format!(" {} ", m.style.muted(g.vbar))
            };
            let rows = left
                .into_iter()
                .zip(right)
                .map(|(left, right)| format!("{left}{separator}{right}"))
                .collect();
            (rows, Some(view))
        }
        BodyLayout::Stacked => {
            let service_rows = stacked_service_rows(effective.len(), height, framed);
            let mut rows = render_services_column(
                m,
                effective,
                selected,
                g,
                ServicePaneOpts {
                    size: PaneSize::new(width, service_rows),
                    with_details: false,
                    framed,
                },
            );
            let (logs, view) = render_logs_pane(
                m,
                selected,
                g,
                LogPaneOpts {
                    size: PaneSize::new(width, height - service_rows),
                    rail: true,
                    framed,
                },
            );
            rows.extend(logs);
            (rows, Some(view))
        }
        BodyLayout::ZoomServices => (
            render_services_column(
                m,
                effective,
                selected,
                g,
                ServicePaneOpts {
                    size,
                    with_details: true,
                    framed,
                },
            ),
            None,
        ),
        BodyLayout::ZoomLogs => {
            let (rows, view) = render_logs_pane(
                m,
                selected,
                g,
                LogPaneOpts {
                    size,
                    rail: false,
                    framed,
                },
            );
            (rows, Some(view))
        }
    }
}

/// Rows given to the service table when panes are stacked: enough for the
/// list (plus borders when framed), but never more than about a third of
/// the body.
fn stacked_service_rows(count: usize, height: usize, framed: bool) -> usize {
    if height < 4 {
        return 1.min(height);
    }
    if framed && height >= 9 {
        // Borders and the column header, then one row per service.
        let needed = 3 + count.max(1);
        let cap = (height * 2 / 5).max(5);
        return needed.min(cap).min(height - 3);
    }
    let header = if height >= 9 { 2 } else { 0 };
    let needed = header + count.max(1);
    let cap = (height / 3).max(header + 1);
    needed.min(cap).min(height - 2)
}

/// At or above this width services and logs sit side by side.
const SPLIT_LAYOUT_MIN_WIDTH: usize = 90;
