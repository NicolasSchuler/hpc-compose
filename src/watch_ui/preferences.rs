//! Display preferences and refresh intervals.

use crate::job::observations::{JobState, SchedulerStatus};
use crate::job::repository::SubmissionRecord;
use crate::output::HintContext;
use crate::term::{StyleContext, TerminalNotificationMode};
use hpc_compose::cli::WatchGlyphMode;
use std::ffi::OsStr;
use std::path::PathBuf;
use std::time::Duration;

const LOCAL_STATE_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
const SCHEDULER_RUNNING_INTERVAL: Duration = Duration::from_secs(5);
const SCHEDULER_PENDING_INTERVAL: Duration = Duration::from_secs(15);
const SCHEDULER_PENDING_SLOW_INTERVAL: Duration = Duration::from_secs(30);
/// How long a job may stay pending before scheduler polling slows further.
const PENDING_SLOWDOWN_AFTER: Duration = Duration::from_secs(120);

pub(super) const METRICS_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const DATA_REFRESH_ENV: &str = "HPC_COMPOSE_WATCH_REFRESH_MS";
const METRICS_REFRESH_ENV: &str = "HPC_COMPOSE_WATCH_METRICS_REFRESH_MS";

const WATCH_MOUSE_ENV: &str = "HPC_COMPOSE_WATCH_MOUSE";

/// Resolves an explicit refresh interval with precedence env override >
/// settings value, or `None` when neither is configured. Values are clamped to
/// `[min_ms, max_ms]`.
fn resolve_interval_opt(
    env_name: &str,
    settings_ms: Option<u64>,
    min_ms: u64,
    max_ms: u64,
) -> Option<Duration> {
    env_refresh_interval_opt(std::env::var(env_name).ok().as_deref(), min_ms, max_ms)
        .or_else(|| settings_ms.map(|ms| Duration::from_millis(ms.clamp(min_ms, max_ms))))
}

/// Parses a clamped interval from a raw env value, or `None` when unset/invalid.
pub(super) fn env_refresh_interval_opt(
    value: Option<&str>,
    min_ms: u64,
    max_ms: u64,
) -> Option<Duration> {
    value
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(|ms| Duration::from_millis(ms.clamp(min_ms, max_ms)))
}

/// Reads a boolean env toggle (`Some(false)` only for `"0"`).
fn env_bool(name: &str) -> Option<bool> {
    std::env::var_os(name).map(|value| value != OsStr::new("0"))
}

/// What `q` does, so the footer can say it honestly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuitAction {
    /// Leave the view; the tracked job keeps running.
    Detach,
    /// The caller stops the job after the view closes (`dev --tui`).
    StopJob,
}

/// Resolved watch display preferences threaded into the loop.
#[derive(Debug, Clone)]
pub(crate) struct WatchPrefs {
    pub(super) sort: ServiceSort,
    pub(super) wrap: bool,
    /// Explicit scheduler and runtime-state refresh cadence from the
    /// environment or settings. `None` selects the adaptive defaults
    /// (state every second; scheduler every 5 s running, 15–30 s pending).
    pub(super) data_refresh: Option<Duration>,
    pub(super) metrics_refresh: Duration,
    pub(super) mouse: bool,
    pub(super) sstat_bin: String,
    /// `scancel` for withdrawing a job that is still queued.
    pub(super) scancel_bin: String,
    pub(crate) quit_action: QuitAction,
    /// Disable mutating TUI actions (`r` restart, `c` stop or withdraw).
    pub(crate) readonly: bool,
    /// Offline archive replay mode (`watch --archive-root`).
    pub(crate) archive_mode: bool,
    /// Start DVR-style playback automatically from `t = 0` in archive mode (`watch --archive-root --replay`).
    pub(crate) archive_replay: bool,
    /// Terminal transition notification transport (`--notify`, `HPC_COMPOSE_NOTIFY`).
    pub(crate) notify: TerminalNotificationMode,
    /// `true` when attached immediately after `up` submission so fast-finishing
    /// jobs still trigger a completion/failure notification on the first poll.
    pub(crate) assume_new_submission: bool,
    /// Glyph mode (`auto`, `utf8`, `ascii`).
    pub(crate) glyphs: WatchGlyphMode,
    /// Optional command-hint overrides (`--hint-remote`, `--hint-file`, `--hint-profile`, `--archive-root`).
    pub(crate) hint_remote: Option<String>,
    pub(crate) hint_files: Vec<String>,
    pub(crate) hint_profile: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
}

impl Default for WatchPrefs {
    fn default() -> Self {
        Self {
            sort: ServiceSort::Spec,
            wrap: false,
            data_refresh: None,
            metrics_refresh: METRICS_REFRESH_INTERVAL,
            mouse: false,
            sstat_bin: "sstat".to_string(),
            scancel_bin: "scancel".to_string(),
            quit_action: QuitAction::Detach,
            readonly: false,
            archive_mode: false,
            archive_replay: false,
            notify: TerminalNotificationMode::Off,
            assume_new_submission: false,
            glyphs: WatchGlyphMode::Auto,
            hint_remote: None,
            hint_files: Vec::new(),
            hint_profile: None,
            archive_root: None,
        }
    }
}

impl WatchPrefs {
    /// Resolves prefs from settings, with env vars taking precedence.
    pub(super) fn resolve(settings: &hpc_compose::context::WatchSettings) -> Self {
        Self {
            sort: match settings.sort.as_deref() {
                Some("triage") => ServiceSort::Triage,
                _ => ServiceSort::Spec,
            },
            wrap: settings.wrap.unwrap_or(false),
            data_refresh: resolve_interval_opt(DATA_REFRESH_ENV, settings.refresh_ms, 100, 60_000),
            metrics_refresh: resolve_interval_opt(
                METRICS_REFRESH_ENV,
                settings.metrics_refresh_ms,
                500,
                600_000,
            )
            .unwrap_or(METRICS_REFRESH_INTERVAL),
            mouse: env_bool(WATCH_MOUSE_ENV)
                .or(settings.mouse)
                .unwrap_or(false),
            sstat_bin: "sstat".to_string(),
            scancel_bin: "scancel".to_string(),
            quit_action: QuitAction::Detach,
            readonly: false,
            archive_mode: false,
            archive_replay: false,
            notify: TerminalNotificationMode::resolve(None),
            assume_new_submission: false,
            glyphs: WatchGlyphMode::Auto,
            hint_remote: None,
            hint_files: Vec::new(),
            hint_profile: None,
            archive_root: None,
        }
    }

    /// Resolves prefs from a full [`ResolvedContext`](hpc_compose::context::ResolvedContext),
    /// threading its configured `sstat` and `scancel` binary overrides into the
    /// background metrics probe and the withdrawal of a queued job.
    pub(crate) fn from_context(context: &hpc_compose::context::ResolvedContext) -> Self {
        let mut prefs = Self::resolve(&context.watch);
        prefs.sstat_bin = context.binaries.sstat.value.clone();
        prefs.scancel_bin = context.binaries.scancel.value.clone();
        prefs
    }

    pub(super) fn resolved_style(&self, base: StyleContext) -> StyleContext {
        match self.glyphs {
            WatchGlyphMode::Auto => base,
            WatchGlyphMode::Utf8 => base.with_unicode(true),
            WatchGlyphMode::Ascii => base.with_unicode(false),
        }
    }

    pub(super) fn hint_context_for(&self, record: &SubmissionRecord) -> HintContext {
        let mut ctx = HintContext::from_record(record);
        ctx.apply_overrides(
            self.hint_remote.clone(),
            &self.hint_files,
            self.hint_profile.clone(),
            self.archive_root.as_deref(),
        );
        ctx
    }
}

/// Probe cadences derived from [`WatchPrefs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RefreshCadence {
    pub(super) local_state: Duration,
    scheduler_running: Duration,
    scheduler_pending: Duration,
    scheduler_pending_slow: Duration,
}

impl RefreshCadence {
    pub(super) fn from_prefs(prefs: &WatchPrefs) -> Self {
        match prefs.data_refresh {
            Some(explicit) => Self {
                local_state: explicit,
                scheduler_running: explicit,
                scheduler_pending: explicit,
                scheduler_pending_slow: explicit,
            },
            None => Self {
                local_state: LOCAL_STATE_REFRESH_INTERVAL,
                scheduler_running: SCHEDULER_RUNNING_INTERVAL,
                scheduler_pending: SCHEDULER_PENDING_INTERVAL,
                scheduler_pending_slow: SCHEDULER_PENDING_SLOW_INTERVAL,
            },
        }
    }

    /// Scheduler poll interval for the current state: queued jobs change
    /// slowly and every probe costs a scheduler RPC, so they back off.
    pub(super) fn scheduler_interval(
        &self,
        status: &SchedulerStatus,
        pending_for: Option<Duration>,
    ) -> Duration {
        if JobState::parse(&status.state) == JobState::Pending {
            if pending_for.is_some_and(|waited| waited >= PENDING_SLOWDOWN_AFTER) {
                self.scheduler_pending_slow
            } else {
                self.scheduler_pending
            }
        } else {
            self.scheduler_running
        }
    }
}

/// Ordering applied to the service table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ServiceSort {
    /// Declaration order from the compose spec (default).
    Spec,
    /// Surface problems first: failed, then unhealthy, then the rest.
    Triage,
}
