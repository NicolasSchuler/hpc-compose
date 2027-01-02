//! Keyboard and mouse events for each watch input mode.

use super::telemetry::TELEMETRY_RECENT_SECONDS;
use super::terminal::read_terminal_event;
use anyhow::Result;
use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEventKind};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WatchKey {
    Up,
    Down,
    PageUp,
    PageDown,
    First,
    Last,
    Home,
    End,
    FocusNext,
    TogglePause,
    ToggleAllLogs,
    /// `d`: copy the debug command of a failed job.
    CopyDebug,
    /// A key that no longer acts; the notice says what does.
    Moved(&'static str),
    Quit,
    /// Ctrl-C: always leaves, even where `q` waits for a larger terminal.
    Interrupt,
    Help,
    Search,
    LogSearch,
    ToggleWrap,
    CycleSort,
    Restart,
    GracefulCancel,
    ToggleEvidence,
    SelectNumber(u8),
    CycleBandMode,
    ShowDetail,
    Yank,
    Zoom,
    ToggleMouse,
    MatchOlder,
    MatchNewer,
    ErrorOlder,
    ErrorNewer,
    OpenPager,
    /// Ctrl-L: redraw the screen and read the job state again.
    Redraw,
    Escape,
    ScrollUp,
    ScrollDown,
    /// `<`: watch the previous job of the jobs strip.
    PrevJob,
    /// `>`: watch the next job of the jobs strip.
    NextJob,
    /// `J`: open the job picker.
    JobPicker,
    /// `D`: full-screen service DAG and lifecycle timeline.
    ToggleDag,
    /// `F`: files, artifacts, and logs drawer.
    ToggleFiles,
    /// `t`: cycle the telemetry charts through whole run, last 15 minutes,
    /// and last 5 minutes.
    CycleTelemetryWindow,
    /// `←` / `[`: step archive DVR replay cursor backward one tick.
    ReplayBack,
    /// `→` / `]`: step archive DVR replay cursor forward one tick.
    ReplayForward,
    /// `+` / `=`: increase archive DVR replay playback speed.
    ReplayFaster,
    /// `-`: decrease archive DVR replay playback speed.
    ReplaySlower,
}

/// Time span the telemetry charts show; `t` cycles through them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum TelemetryWindow {
    /// The whole run, from the merged history.
    #[default]
    WholeRun,
    /// The last 15 minutes at sampler resolution.
    Last15Min,
    /// The last 5 minutes at sampler resolution.
    Last5Min,
}

impl TelemetryWindow {
    /// The window `t` switches to.
    pub(super) fn next(self) -> Self {
        match self {
            Self::WholeRun => Self::Last15Min,
            Self::Last15Min => Self::Last5Min,
            Self::Last5Min => Self::WholeRun,
        }
    }

    /// Name shown in the panel title and the notice.
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::WholeRun => "whole run",
            Self::Last15Min => "last 15 min",
            Self::Last5Min => "last 5 min",
        }
    }

    /// Seconds the window spans; `None` for the whole run.
    pub(super) fn span_seconds(self) -> Option<u64> {
        match self {
            Self::WholeRun => None,
            Self::Last15Min => Some(TELEMETRY_RECENT_SECONDS),
            Self::Last5Min => Some(5 * 60),
        }
    }
}

/// Second key of the `y` copy menu.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CopyKey {
    Logs,
    Artifacts,
    Pull,
    Stats,
    Debug,
    Shell,
    Export,
    /// The log line under the cursor (else the newest line).
    LogLine,
    Cancel,
}

/// Keys of the job picker overlay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PickerKey {
    Up,
    Down,
    Select,
    Close,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConfirmAction {
    RestartService,
    GracefulCancel,
    /// Take a job that is still queued out of the queue.
    WithdrawQueued,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BandMode {
    Auto,
    On,
    Off,
}

/// Mutually exclusive full-body content views beneath modal drawers and help.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum BodyView {
    /// Standard split or stacked services + logs panes.
    #[default]
    Panes,
    /// Full-body detail panel for the selected service (`Enter`).
    ServiceDetail,
    /// Full-body service dependency graph and lifecycle timeline (`D`).
    Dag,
}

/// Mutually exclusive scrollable modal drawers stacked over the body view.
/// Help (`?`) stays independently stackable above both the body and drawers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum ActiveOverlay {
    /// No drawer open.
    #[default]
    None,
    /// Telemetry evidence and pattern quality drawer (`v`).
    Evidence,
    /// Job files, artifacts, and logs drawer (`F`).
    Files,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum InputMode {
    Normal,
    /// Typing a service-name filter.
    Search,
    /// Typing a query to find within log content.
    LogSearch,
    /// Awaiting explicit `y`-only confirmation for a mutating action.
    Confirm(ConfirmAction),
    /// `y` copy menu: the next key picks what to copy.
    CopyMenu,
    /// `J` job picker: arrows move, Enter switches, Esc closes.
    JobPicker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConfirmKey {
    Yes,
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LogViewMode {
    Selected,
    All,
}

/// Shown for the keys that copied one command before the copy menu existed.
pub(super) const COPY_MOVED: &str = "copying moved to y";

/// Which pane receives navigation keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PaneFocus {
    Services,
    Logs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WatchHoldState {
    pub(super) failed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WatchInput {
    Normal(WatchKey),
    Search(SearchKey),
    Confirm(ConfirmKey),
    Copy(CopyKey),
    Picker(PickerKey),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SearchKey {
    Char(char),
    Backspace,
    Clear,
    Submit,
    Cancel,
}

/// Moves the service selection for a navigation key.
pub(super) fn apply_watch_key(selected_index: usize, service_count: usize, key: WatchKey) -> usize {
    if service_count == 0 {
        return 0;
    }
    match key {
        WatchKey::Up => selected_index.saturating_sub(1),
        WatchKey::Down => (selected_index + 1).min(service_count - 1),
        WatchKey::First => 0,
        WatchKey::Last => service_count - 1,
        _ => selected_index.min(service_count - 1),
    }
}

/// Source of user input for the watch loop.
///
/// Production code polls the real terminal through crossterm. Tests inject a
/// scripted source so the loop's state transitions (navigation, search,
/// scrolling) can be exercised deterministically without a TTY.
pub(super) trait WatchEventSource {
    /// Returns the next input event, waiting up to `timeout` for one.
    ///
    /// `Ok(None)` means no event arrived within the timeout, which lets the
    /// loop tick its time-based refreshes.
    fn poll_event(&mut self, timeout: Duration, mode: InputMode) -> Result<Option<WatchInput>>;

    /// Polls briefly for an explicit user interrupt (Ctrl-C) while a bounded
    /// background action is running. Returns `Ok(true)` when Ctrl-C arrived.
    fn poll_interrupt(&mut self, timeout: Duration) -> Result<bool> {
        let _ = timeout;
        Ok(false)
    }
}

/// Live terminal event source backed by crossterm.
pub(super) struct TerminalEventSource;

impl WatchEventSource for TerminalEventSource {
    fn poll_event(&mut self, timeout: Duration, mode: InputMode) -> Result<Option<WatchInput>> {
        read_watch_event(timeout, mode)
    }

    fn poll_interrupt(&mut self, timeout: Duration) -> Result<bool> {
        Ok(matches!(
            read_watch_event(timeout, InputMode::Normal)?,
            Some(WatchInput::Normal(WatchKey::Interrupt))
        ))
    }
}

fn read_watch_event(timeout: Duration, mode: InputMode) -> Result<Option<WatchInput>> {
    match read_terminal_event(timeout)? {
        None => Ok(None),
        Some(event) => map_terminal_event(event, mode),
    }
}

fn map_terminal_event(event: Event, mode: InputMode) -> Result<Option<WatchInput>> {
    match event {
        Event::Key(key) => Ok(map_key_event(key, mode)),
        Event::Mouse(mouse) => Ok(map_mouse_event(mouse.kind)),
        _ => Ok(None),
    }
}

/// Maps a mouse event to a watch action. Only the wheel is wired (to the log
/// pane, three rows per step). Mouse events only arrive while capture is on.
pub(super) fn map_mouse_event(kind: MouseEventKind) -> Option<WatchInput> {
    match kind {
        MouseEventKind::ScrollUp => Some(WatchInput::Normal(WatchKey::ScrollUp)),
        MouseEventKind::ScrollDown => Some(WatchInput::Normal(WatchKey::ScrollDown)),
        _ => None,
    }
}

pub(super) fn map_key_event(key: KeyEvent, mode: InputMode) -> Option<WatchInput> {
    if key.kind == KeyEventKind::Release {
        return None;
    }
    // Control chords never fall through to their plain letters: Ctrl-R does
    // not restart a service.
    if key.modifiers.contains(KeyModifiers::CONTROL) {
        return match key.code {
            KeyCode::Char('c') => Some(WatchInput::Normal(WatchKey::Interrupt)),
            KeyCode::Char('l') => Some(WatchInput::Normal(WatchKey::Redraw)),
            KeyCode::Char('u') if matches!(mode, InputMode::Search | InputMode::LogSearch) => {
                Some(WatchInput::Search(SearchKey::Clear))
            }
            _ => None,
        };
    }
    let alt = key.modifiers.contains(KeyModifiers::ALT);

    // Confirmation modal requires explicit lowercase `y` only.
    // `Enter` intentionally does nothing so reflex `r`+`Enter` never triggers.
    if matches!(mode, InputMode::Confirm(_)) {
        return match key.code {
            KeyCode::Char('y') if !alt => Some(WatchInput::Confirm(ConfirmKey::Yes)),
            KeyCode::Enter => None,
            _ => Some(WatchInput::Confirm(ConfirmKey::Cancel)),
        };
    }

    // Copy menu: one key picks what to copy; any other key cancels.
    if mode == InputMode::CopyMenu {
        let pick = match key.code {
            KeyCode::Char('l') if !alt => CopyKey::Logs,
            KeyCode::Char('a') if !alt => CopyKey::Artifacts,
            KeyCode::Char('p') if !alt => CopyKey::Pull,
            KeyCode::Char('s') if !alt => CopyKey::Stats,
            KeyCode::Char('d') if !alt => CopyKey::Debug,
            KeyCode::Char('h') if !alt => CopyKey::Shell,
            KeyCode::Char('x') if !alt => CopyKey::Export,
            KeyCode::Char('y') if !alt => CopyKey::LogLine,
            _ => CopyKey::Cancel,
        };
        return Some(WatchInput::Copy(pick));
    }

    if mode == InputMode::JobPicker {
        return match key.code {
            KeyCode::Char('k') | KeyCode::Up => Some(WatchInput::Picker(PickerKey::Up)),
            KeyCode::Char('j') | KeyCode::Down => Some(WatchInput::Picker(PickerKey::Down)),
            KeyCode::Enter => Some(WatchInput::Picker(PickerKey::Select)),
            KeyCode::Esc | KeyCode::Char('J') | KeyCode::Char('q') => {
                Some(WatchInput::Picker(PickerKey::Close))
            }
            _ => None,
        };
    }

    // In text-entry modes every printable key is query text; only a few keys
    // act as controls. This lets a query contain action letters like `q`.
    if mode != InputMode::Normal {
        return match key.code {
            KeyCode::Enter => Some(WatchInput::Search(SearchKey::Submit)),
            KeyCode::Esc => Some(WatchInput::Search(SearchKey::Cancel)),
            KeyCode::Backspace => Some(WatchInput::Search(SearchKey::Backspace)),
            KeyCode::Char(ch) if !alt => Some(WatchInput::Search(SearchKey::Char(ch))),
            _ => None,
        };
    }
    if alt {
        return None;
    }

    let action = match key.code {
        KeyCode::Char('q') => WatchKey::Quit,
        KeyCode::Char('j') | KeyCode::Down => WatchKey::Down,
        KeyCode::Char('k') | KeyCode::Up => WatchKey::Up,
        KeyCode::Char('g') => WatchKey::First,
        KeyCode::Char('G') => WatchKey::Last,
        KeyCode::Home => WatchKey::Home,
        KeyCode::End => WatchKey::End,
        KeyCode::Tab | KeyCode::BackTab => WatchKey::FocusNext,
        KeyCode::PageUp => WatchKey::PageUp,
        KeyCode::PageDown => WatchKey::PageDown,
        KeyCode::Char(' ') => WatchKey::TogglePause,
        KeyCode::Char('p') => WatchKey::Moved("pause: press Space"),
        KeyCode::Char('P') => WatchKey::CycleBandMode,
        KeyCode::Char('t') => WatchKey::CycleTelemetryWindow,
        KeyCode::Char('a') => WatchKey::ToggleAllLogs,
        KeyCode::Char('d') => WatchKey::CopyDebug,
        KeyCode::Char('l' | 's' | 'x' | 'X') => WatchKey::Moved(COPY_MOVED),
        KeyCode::Char('L') => WatchKey::OpenPager,
        KeyCode::Char('v') => WatchKey::ToggleEvidence,
        KeyCode::Char('c') => WatchKey::GracefulCancel,
        KeyCode::Char('f') => WatchKey::LogSearch,
        KeyCode::Char('/') => WatchKey::Search,
        KeyCode::Char('n') => WatchKey::MatchOlder,
        KeyCode::Char('N') => WatchKey::MatchNewer,
        KeyCode::Char('e') => WatchKey::ErrorOlder,
        KeyCode::Char('E') => WatchKey::ErrorNewer,
        KeyCode::Char('w') => WatchKey::ToggleWrap,
        KeyCode::Char('o') => WatchKey::CycleSort,
        KeyCode::Char('r') => WatchKey::Restart,
        KeyCode::Char('R') => WatchKey::Moved("refresh: press Ctrl-L"),
        KeyCode::Char('y') => WatchKey::Yank,
        KeyCode::Char('z') => WatchKey::Zoom,
        KeyCode::Char('m') => WatchKey::ToggleMouse,
        KeyCode::Char('?') => WatchKey::Help,
        KeyCode::Char('<') => WatchKey::PrevJob,
        KeyCode::Char('>') => WatchKey::NextJob,
        KeyCode::Char('J') => WatchKey::JobPicker,
        KeyCode::Char('D') => WatchKey::ToggleDag,
        KeyCode::Char('F') => WatchKey::ToggleFiles,
        KeyCode::Left | KeyCode::Char('[') => WatchKey::ReplayBack,
        KeyCode::Right | KeyCode::Char(']') => WatchKey::ReplayForward,
        KeyCode::Char('+') | KeyCode::Char('=') => WatchKey::ReplayFaster,
        KeyCode::Char('-') => WatchKey::ReplaySlower,
        KeyCode::Char(digit @ '1'..='9') => WatchKey::SelectNumber((digit as u8) - b'0'),
        KeyCode::Enter => WatchKey::ShowDetail,
        KeyCode::Esc => WatchKey::Escape,
        _ => return None,
    };
    Some(WatchInput::Normal(action))
}
