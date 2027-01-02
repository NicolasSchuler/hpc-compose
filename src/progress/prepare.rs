//! Live per-service progress display for the runtime artifact prepare step.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::time::{Duration, Instant};

use indicatif::{MultiProgress, ProgressBar, ProgressStyle};

use super::layout::{
    MAX_IDLE_ROWS, service_bar_message, service_message_budget, service_name_column, truncate_line,
};
use super::{
    Heartbeat, Outcome, ProgressMode, StepIndex, completion_line, detect_progress_mode,
    format_elapsed, format_elapsed_compact, make_multi_progress, spinner_style, step_prefix,
    step_style, tick_interval, write_plain_start, write_stderr_line,
};
use crate::memory::format_binary_bytes;
use crate::planner::ImageSource;
use crate::prepare::{ArtifactAction, PrepareReporter, PrepareSummary};
use crate::runtime_plan::RuntimePlan;
use crate::spec::RuntimeBackend;
use crate::term::StyleContext;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ServiceState {
    Waiting,
    Active,
    Built,
    Cached,
    Failed,
}

pub(super) struct ServiceProgress {
    pub(super) name: String,
    pub(super) bar: Option<ProgressBar>,
    pub(super) phase: String,
    pub(super) line: String,
    pub(super) bytes: u64,
    pub(super) started: Option<Instant>,
    pub(super) ended: Option<Instant>,
    pub(super) state: ServiceState,
    pub(super) heartbeat: Heartbeat,
}

impl ServiceProgress {
    fn elapsed(&self) -> Option<Duration> {
        let started = self.started?;
        Some(
            self.ended
                .unwrap_or_else(Instant::now)
                .saturating_duration_since(started),
        )
    }
}

/// Whether a service needs image work (and therefore a progress row): remote
/// images are imported and prepared images are built; local images and the host
/// backend need nothing.
fn service_needs_image_work(plan: &RuntimePlan, index: usize) -> bool {
    let service = &plan.ordered_services[index];
    plan.runtime.backend != RuntimeBackend::Host
        && (service.prepare.is_some() || matches!(service.source, ImageSource::Remote(_)))
}

/// Number of services whose images the prepare step imports or builds.
#[must_use]
pub(crate) fn image_work_count(plan: &RuntimePlan) -> usize {
    (0..plan.ordered_services.len())
        .filter(|index| service_needs_image_work(plan, *index))
        .count()
}

/// Live per-service progress for the prepare step. Owns the whole prepare
/// display (header line plus one row per image) and is the [`PrepareReporter`]
/// the library streams sub-progress into. Finished services leave a persistent
/// `✓ name built (elapsed)` / `◐ name cached` line; plain mode prints the same
/// facts as `[done]`/`[cached]` lines plus heartbeats during long phases.
pub(crate) struct PrepareProgress {
    pub(super) mode: ProgressMode,
    pub(super) step: Option<StepIndex>,
    pub(super) style: StyleContext,
    pub(super) multi: Option<MultiProgress>,
    pub(super) header: Option<ProgressBar>,
    pub(super) services: RefCell<Vec<ServiceProgress>>,
    pub(super) active: Cell<Option<usize>>,
    pub(super) notices: RefCell<HashSet<String>>,
}

impl PrepareProgress {
    pub(crate) fn new(plan: &RuntimePlan, enabled: bool, verbose: bool) -> Self {
        Self::new_with_step(plan, enabled, None, verbose)
    }

    pub(crate) fn new_with_step(
        plan: &RuntimePlan,
        enabled: bool,
        step: Option<StepIndex>,
        verbose: bool,
    ) -> Self {
        let mut mode = detect_progress_mode(enabled);
        // In verbose mode the library streams raw tool output straight through, so
        // demote the spinner to plain phase lines to avoid fighting that output.
        if mode == ProgressMode::Spinner && verbose {
            mode = ProgressMode::Plain;
        }
        let style = StyleContext::stderr();
        let services = (0..plan.ordered_services.len())
            .filter(|index| service_needs_image_work(plan, *index))
            .map(|index| ServiceProgress {
                name: plan.ordered_services[index].name.clone(),
                bar: None,
                phase: String::new(),
                line: String::new(),
                bytes: 0,
                started: None,
                ended: None,
                state: ServiceState::Waiting,
                heartbeat: Heartbeat::new(),
            })
            .collect::<Vec<_>>();
        let mut progress = Self {
            mode,
            step,
            style,
            multi: None,
            header: None,
            services: RefCell::new(services),
            active: Cell::new(None),
            notices: RefCell::new(HashSet::new()),
        };
        if mode == ProgressMode::Spinner && !progress.attach_spinners() {
            progress.mode = ProgressMode::Plain;
        }
        progress
    }

    /// Creates the header and one idle row per image. Returns `false` when the
    /// draw target is hidden so the caller can fall back to plain lines.
    fn attach_spinners(&mut self) -> bool {
        let multi = make_multi_progress();
        if multi.is_hidden() {
            return false;
        }
        let total = self.services.borrow().len() as u64;
        let header = multi.add(ProgressBar::new(total));
        header.set_style(if total > 0 {
            spinner_style(
                &self.style,
                "{spinner:.cyan} {prefix:.dim}{wide_msg} {pos}/{len} images {elapsed_compact:.dim}",
                "{spinner} {prefix}{wide_msg} {pos}/{len} images {elapsed_compact}",
            )
        } else {
            step_style(&self.style)
        });
        header.set_prefix(step_prefix(self.step));
        if header.is_hidden() {
            return false;
        }
        let idle = spinner_style(
            &self.style,
            "    {prefix:<14.bold} {wide_msg}",
            "    {prefix:<14} {wide_msg}",
        );
        if total as usize <= MAX_IDLE_ROWS {
            for service in self.services.borrow_mut().iter_mut() {
                let bar = multi.add(ProgressBar::new_spinner());
                bar.set_style(idle.clone());
                bar.set_prefix(service_name_column(&self.style, &service.name));
                bar.set_message(self.style.muted("waiting"));
                service.bar = Some(bar);
            }
        }
        self.multi = Some(multi);
        self.header = Some(header);
        true
    }

    fn active_row_style(&self) -> ProgressStyle {
        spinner_style(
            &self.style,
            "    {prefix:<14.bold} {wide_msg} {elapsed_compact:>6.dim}",
            "    {prefix:<14} {wide_msg} {elapsed_compact:>6}",
        )
    }

    fn message_budget(&self) -> Option<usize> {
        self.style.max_width().map(service_message_budget)
    }

    fn index_of(&self, service: &str) -> Option<usize> {
        self.services
            .borrow()
            .iter()
            .position(|progress| progress.name == service)
    }

    fn render_row(&self, index: usize) {
        let services = self.services.borrow();
        let service = &services[index];
        if let Some(bar) = &service.bar {
            bar.set_message(service_bar_message(
                &self.style,
                &service.phase,
                &service.line,
                service.bytes,
                self.message_budget(),
            ));
        }
    }

    /// The persistent line for a finished service, or `None` while it runs.
    fn finished_line(
        style: &StyleContext,
        mode: ProgressMode,
        service: &ServiceProgress,
    ) -> Option<String> {
        let elapsed = service
            .elapsed()
            .map(|elapsed| format!(" ({})", format_elapsed(elapsed)))
            .unwrap_or_default();
        let line = match (mode, service.state) {
            (ProgressMode::Spinner, ServiceState::Built) => format!(
                "    {} {} built{}",
                style.success(style.glyph_ok()),
                service.name,
                style.muted(&elapsed)
            ),
            (ProgressMode::Spinner, ServiceState::Cached) => format!(
                "    {} {} cached",
                style.info(style.glyph_cached()),
                service.name
            ),
            (ProgressMode::Spinner, ServiceState::Failed) => format!(
                "    {} {} failed{}",
                style.danger(style.glyph_fail()),
                service.name,
                style.muted(&elapsed)
            ),
            (_, ServiceState::Built) => {
                format!(
                    "    [{}] {} built{elapsed}",
                    style.badge_done(),
                    service.name
                )
            }
            (_, ServiceState::Cached) => {
                format!("    [{}] {}", style.info("cached"), service.name)
            }
            (_, ServiceState::Failed) => {
                format!(
                    "    [{}] {} failed{elapsed}",
                    style.badge_fail(),
                    service.name
                )
            }
            (_, ServiceState::Waiting | ServiceState::Active) => return None,
        };
        Some(line)
    }

    /// Marks service `index` finished in `state`, printing its persistent line
    /// above the live rows (spinner) or as a plain line. A finished service is
    /// never the active one, so a later failure is not attributed to it.
    fn finish_service(&self, index: usize, state: ServiceState) {
        if self.active.get() == Some(index) {
            self.active.set(None);
        }
        let line = {
            let mut services = self.services.borrow_mut();
            let service = &mut services[index];
            if matches!(
                service.state,
                ServiceState::Built | ServiceState::Cached | ServiceState::Failed
            ) {
                return;
            }
            service.state = state;
            if service.started.is_some() && service.ended.is_none() {
                service.ended = Some(Instant::now());
            }
            if let Some(bar) = service.bar.take() {
                bar.finish_and_clear();
                if let Some(multi) = &self.multi {
                    multi.remove(&bar);
                }
            }
            Self::finished_line(&self.style, self.mode, service)
        };
        if let Some(header) = &self.header {
            header.inc(1);
        }
        if let Some(line) = line {
            self.print_line(&line);
        }
    }

    fn print_line(&self, line: &str) {
        match (&self.mode, &self.multi) {
            (ProgressMode::Hidden, _) => {}
            (ProgressMode::Spinner, Some(multi)) => {
                let _ = multi.println(line);
            }
            _ => write_stderr_line(line),
        }
    }

    /// A new service started work: any previously active service is done.
    fn switch_active(&self, index: usize) {
        if let Some(previous) = self.active.get()
            && previous != index
        {
            self.finish_service(previous, ServiceState::Built);
        }
        self.active.set(Some(index));
    }

    /// Runs the prepare operation, owning the surrounding `[run]`/`[done]`
    /// timing line and the per-service summary lines.
    pub(crate) fn run(
        &self,
        message: impl AsRef<str>,
        operation: impl FnOnce() -> anyhow::Result<PrepareSummary>,
    ) -> anyhow::Result<PrepareSummary> {
        let message = message.as_ref();
        let started = Instant::now();
        match self.mode {
            ProgressMode::Hidden => {}
            ProgressMode::Plain => write_plain_start(&self.style, message),
            ProgressMode::Spinner => {
                if let Some(header) = &self.header {
                    header.set_message(message.to_string());
                    header.enable_steady_tick(tick_interval(&self.style));
                }
            }
        }
        let result = operation();
        match &result {
            Ok(summary) => self.finish_from_summary(summary),
            Err(_) => {
                if let Some(active) = self.active.get() {
                    self.finish_service(active, ServiceState::Failed);
                }
            }
        }
        self.clear_live_rows();
        if self.mode != ProgressMode::Hidden {
            let outcome = if result.is_ok() {
                Outcome::Done
            } else {
                Outcome::Failed
            };
            write_stderr_line(&completion_line(
                &self.style,
                self.mode,
                outcome,
                self.step,
                message,
                started.elapsed(),
            ));
        }
        result
    }

    /// Settles every service from the authoritative summary: built images get
    /// a `built` line, cache hits a `cached` line, untouched local images none.
    fn finish_from_summary(&self, summary: &PrepareSummary) {
        for result in &summary.services {
            let Some(index) = self.index_of(&result.service_name) else {
                continue;
            };
            match result.runtime_image.action {
                ArtifactAction::Built => self.finish_service(index, ServiceState::Built),
                ArtifactAction::Reused => self.finish_service(index, ServiceState::Cached),
                ArtifactAction::Present => {}
            }
        }
    }

    /// Clears the header and any rows still drawn so the raw completion line is
    /// never appended onto a live bar (which corrupts indicatif's accounting).
    pub(super) fn clear_live_rows(&self) {
        for service in self.services.borrow_mut().iter_mut() {
            if let Some(bar) = service.bar.take() {
                bar.finish_and_clear();
            }
        }
        if let Some(header) = &self.header {
            header.finish_and_clear();
        }
        if let Some(multi) = &self.multi {
            let _ = multi.clear();
        }
    }

    /// Plain-mode heartbeat for the active service during a long phase.
    fn plain_heartbeat(&self) {
        if self.mode != ProgressMode::Plain {
            return;
        }
        let Some(index) = self.active.get() else {
            return;
        };
        let line = {
            let mut services = self.services.borrow_mut();
            let service = &mut services[index];
            let Some(elapsed) = service.heartbeat.due(Instant::now()) else {
                return;
            };
            let mut detail = format_elapsed_compact(elapsed);
            if service.bytes > 0 {
                detail.push_str(&format!(", {} written", format_binary_bytes(service.bytes)));
            }
            format!("    {}: still {} ({detail})", service.name, service.phase)
        };
        write_stderr_line(&line);
    }
}

impl Drop for PrepareProgress {
    fn drop(&mut self) {
        if self.mode == ProgressMode::Spinner {
            self.clear_live_rows();
        }
    }
}

impl PrepareReporter for PrepareProgress {
    fn step_started(&self, service: &str, phase: &str) {
        let Some(index) = self.index_of(service) else {
            if self.mode == ProgressMode::Plain {
                write_stderr_line(&format!("    {service}: {phase}"));
            }
            return;
        };
        self.switch_active(index);
        {
            let mut services = self.services.borrow_mut();
            let progress = &mut services[index];
            progress.state = ServiceState::Active;
            progress.phase = phase.to_string();
            progress.line.clear();
            progress.bytes = 0;
            progress.started.get_or_insert_with(Instant::now);
            progress.heartbeat = Heartbeat::new();
            // With many images only the active service gets a row, added now.
            if progress.bar.is_none()
                && self.mode == ProgressMode::Spinner
                && let Some(multi) = &self.multi
            {
                let bar = multi.add(ProgressBar::new_spinner());
                bar.set_prefix(service_name_column(&self.style, &progress.name));
                progress.bar = Some(bar);
            }
            if let Some(bar) = &progress.bar {
                bar.set_style(self.active_row_style());
                bar.reset_elapsed();
                bar.enable_steady_tick(tick_interval(&self.style));
            }
        }
        match self.mode {
            ProgressMode::Spinner => self.render_row(index),
            ProgressMode::Plain => write_stderr_line(&format!("    {service}: {phase}")),
            ProgressMode::Hidden => {}
        }
    }

    fn step_output(&self, service: &str, line: &str) {
        let Some(index) = self.index_of(service) else {
            return;
        };
        self.services.borrow_mut()[index].line = truncate_line(&self.style, line);
        if self.mode == ProgressMode::Spinner {
            self.render_row(index);
        } else {
            self.plain_heartbeat();
        }
    }

    fn step_bytes(&self, service: &str, bytes: u64) {
        let Some(index) = self.index_of(service) else {
            return;
        };
        self.services.borrow_mut()[index].bytes = bytes;
        if self.mode == ProgressMode::Spinner {
            self.render_row(index);
        } else {
            self.plain_heartbeat();
        }
    }

    fn step_completed(&self, service: &str) {
        if let Some(index) = self.index_of(service) {
            self.finish_service(index, ServiceState::Built);
        }
    }

    fn step_reused(&self, service: &str) {
        if let Some(index) = self.index_of(service) {
            self.finish_service(index, ServiceState::Cached);
        }
    }

    fn step_notice(&self, _service: &str, message: &str) {
        if self.mode == ProgressMode::Hidden
            || !self.notices.borrow_mut().insert(message.to_string())
        {
            return;
        }
        let line = format!("    note: {message}");
        let line = if self.mode == ProgressMode::Spinner {
            self.style.muted(&line)
        } else {
            line
        };
        self.print_line(&line);
    }

    fn tick(&self) {
        self.plain_heartbeat();
    }
}
