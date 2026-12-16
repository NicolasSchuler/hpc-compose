//! Live alternate-screen watch UI ("mission control") for tracked jobs.
//!
//! Architecture:
//! - The UI thread owns the terminal. It polls input (~100 ms), tails the
//!   selected service log (and, only while the merged view is open, every
//!   service log) every 250 ms, and repaints only the rows that changed inside
//!   one synchronized terminal update per frame.
//! - A background probe worker refreshes runtime state (`state.json`, every
//!   second), scheduler state (`squeue`/`sacct`: every 5 s while running and
//!   15 s, then 30 s, while pending; it stops once a terminal state is
//!   confirmed), and telemetry (sampler files at the metrics cadence, never
//!   attempting `sstat` more often than every 30 s, even when it fails or `R`
//!   forces a refresh). A slow scheduler therefore never freezes keystrokes
//!   or live logs. The worker pauses while the pager owns the terminal.
//! - Probe and log-read failures are non-fatal: the last good state stays on
//!   screen with an error banner and a liveness badge in the header. Only
//!   terminal I/O errors end the event loop.

mod actions;
mod app;
mod cast;
mod charts;
mod display;
mod footer;
mod frame;
mod graph;
mod header;
mod input;
mod jobs;
mod liveness;
mod log_pane;
mod logs;
mod model;
mod overlays;
mod preferences;
mod replay;
mod sampler;
mod selection;
mod services;
mod session;
mod telemetry;
mod terminal;
mod text;
mod widgets;
mod worker;

pub(crate) use app::{run_watch_archive_ui, run_watch_ui};
pub(crate) use cast::{CastExportOptions, export_watch_archive_cast};
pub(crate) use preferences::{QuitAction, WatchPrefs};
pub(crate) use terminal::{
    WatchTerminatedBySignal, can_use_watch_ui, exit_for_terminal_signal, is_post_entry_watch_error,
    watch_ui_disabled,
};

#[cfg(test)]
mod tests;
