//! Deterministic, offline asciinema v2 `.cast` exporter for archived runs
//! (`hpc-compose watch --archive-root <DIR> --export-cast <FILE.cast>`).
//!
//! Synthesizes an asciinema v2 NDJSON recording directly from the archived run's
//! recorded telemetry, events, services, and (when included) scrubbed logs using
//! the exact same [`render_watch_frame_model`] renderer as the interactive TUI.
//! Works completely offline (even if the user's SSH connection dropped mid-run)
//! and produces byte-identical output for the same archive and options.

use std::fmt::Write as _;
use std::path::Path;

use anyhow::{Context, Result};
use hpc_compose::cli::{ColorPolicy, HoldOnExit, WatchGlyphMode};
use hpc_compose::job::observations::{SchedulerOptions, ServiceRuntimeStateFile};
use hpc_compose::job::repository::SubmissionRecord;

use super::frame::render_watch_frame_model;
use super::jobs::{WatchObservation, discover_job_list, watch_service_graph};
use super::liveness::{LivenessBadge, LivenessState};
use super::preferences::WatchPrefs;
use super::session::{WatchLoopConfig, WatchSession};
use crate::job::observations::walltime_progress;
use crate::term::{StyleContext, current_color_policy};

/// Upper bound on keyframes emitted into one `.cast` recording so even long
/// multi-hour runs stay compact and responsive in terminal/web players.
const MAX_CAST_FRAMES: usize = 240;
/// Minimum allowed `--cast-speed` multiplier.
const MIN_CAST_SPEED: f64 = 0.05;
/// Maximum allowed `--cast-speed` multiplier.
const MAX_CAST_SPEED: f64 = 1000.0;
/// Minimum playback step (seconds) between consecutive frames.
const MIN_FRAME_DELTA_SECONDS: f64 = 0.05;
/// Extra seconds to hold the final finished-run summary screen at the end.
const FINAL_HOLD_SECONDS: f64 = 2.5;

/// Options controlling [`export_watch_archive_cast`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct CastExportOptions {
    /// Playback speed multiplier relative to recorded wall time (e.g. `15.0` = `15x`).
    pub(crate) speed: f64,
    /// Recorded virtual terminal width in columns.
    pub(crate) cols: u16,
    /// Recorded virtual terminal height in rows.
    pub(crate) rows: u16,
}

impl Default for CastExportOptions {
    fn default() -> Self {
        Self {
            speed: 15.0,
            cols: 120,
            rows: 30,
        }
    }
}

impl CastExportOptions {
    /// Validates speed multiplier and virtual terminal dimensions before writing a cast.
    pub(crate) fn validate(&self) -> Result<()> {
        if !self.speed.is_finite() || !(MIN_CAST_SPEED..=MAX_CAST_SPEED).contains(&self.speed) {
            return Err(crate::exit::UsageError::new(format!(
                "invalid --cast-speed '{}'; expected a finite multiplier between {MIN_CAST_SPEED} and {MAX_CAST_SPEED} (for example, 15)",
                self.speed
            ))
            .into());
        }
        if !(40..=300).contains(&self.cols) {
            return Err(crate::exit::UsageError::new(format!(
                "invalid --cast-cols '{}'; expected a terminal width between 40 and 300 columns",
                self.cols
            ))
            .into());
        }
        if !(12..=120).contains(&self.rows) {
            return Err(crate::exit::UsageError::new(format!(
                "invalid --cast-rows '{}'; expected a terminal height between 12 and 120 rows",
                self.rows
            ))
            .into());
        }
        Ok(())
    }
}

/// Summary returned after writing a `.cast` file.
#[derive(Debug, Clone)]
pub(crate) struct CastExportSummary {
    pub(crate) frames: usize,
    pub(crate) duration_seconds: f64,
    pub(crate) cols: u16,
    pub(crate) rows: u16,
    pub(crate) speed: f64,
    pub(crate) bytes: usize,
}

impl CastExportSummary {
    /// Compact playback speed label (e.g. `15` or `1.5`).
    #[must_use]
    pub(crate) fn speed_label(&self) -> String {
        format_speed_label(self.speed)
    }
}

/// Renders an archived run into deterministic asciinema v2 NDJSON bytes.
pub(crate) fn render_watch_archive_cast(
    record: SubmissionRecord,
    initial_service: Option<&str>,
    lines: usize,
    mut prefs: WatchPrefs,
    cast: CastExportOptions,
) -> Result<(Vec<u8>, CastExportSummary)> {
    cast.validate()?;
    prefs.archive_mode = true;
    prefs.archive_replay = true;
    prefs.readonly = true;

    let color = match current_color_policy() {
        ColorPolicy::Never => false,
        ColorPolicy::Always => true,
        ColorPolicy::Auto => std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty()),
    };
    let unicode = match prefs.glyphs {
        WatchGlyphMode::Ascii => false,
        WatchGlyphMode::Utf8 | WatchGlyphMode::Auto => true,
    };
    let style = StyleContext::for_virtual_terminal(color, unicode, cast.cols as usize);

    let options = SchedulerOptions::default();
    let muted = ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
    let initial = WatchObservation::load(&record, &prefs, &options)?;
    let service_graph = Some(watch_service_graph(&record, &initial.snapshot));
    let (jobs, jobs_total) = prefs
        .archive_root
        .as_deref()
        .map(|root| discover_job_list(&record, Some(root)))
        .unwrap_or_default();
    let _ = muted.take_read_failure();
    drop(muted);

    let mut session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial,
            initial_service,
            lines,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style,
            service_graph,
            jobs,
            jobs_total,
        },
    )?;

    let cols = cast.cols as usize;
    let rows = cast.rows as usize;
    session.note_terminal_size(cols, rows);

    let (t0_unix, t_end_unix) = session.replay_bounds().unwrap_or_else(|| {
        let recorded = session.archive_time().unwrap_or(record.submitted_at);
        (record.submitted_at.min(recorded), recorded)
    });
    let keyframes = session.replay_keyframe_timestamps(MAX_CAST_FRAMES);

    let title = format!(
        "hpc-compose job {} ({}x offline replay)",
        record.job_id,
        format_speed_label(cast.speed)
    );
    let header = serde_json::json!({
        "version": 2,
        "width": cast.cols,
        "height": cast.rows,
        "timestamp": t0_unix,
        "title": title,
        "env": {
            "TERM": "xterm-256color",
            "SHELL": "/bin/bash"
        }
    });

    let mut ndjson = String::with_capacity(64 * 1024);
    ndjson.push_str(&serde_json::to_string(&header)?);
    ndjson.push('\n');

    let static_badge = LivenessBadge {
        label: "archive",
        state: LivenessState::Ok { age_seconds: 0 },
        data_age_seconds: Some(0),
    };
    let mut frames_emitted = 0usize;
    let mut last_cast_t = -MIN_FRAME_DELTA_SECONDS;
    let mut prev_rows: Option<Vec<String>> = None;

    if keyframes.len() >= 2 {
        for (idx, &ts) in keyframes.iter().enumerate() {
            session.seek_replay_to_unix(ts, cast.speed);
            let now = session.archive_time().unwrap_or(ts);
            let walltime = walltime_progress(
                &session.snapshot.record,
                &session.snapshot.scheduler,
                session.snapshot.queue_diagnostics.as_ref(),
                session.snapshot.job_started_at_unix,
                now,
            );
            let model = session.frame_model(now, walltime.as_ref(), &static_badge);
            let rendered = render_watch_frame_model(&model, cols, rows);

            let raw_t = (ts.saturating_sub(t0_unix) as f64) / cast.speed;
            let cast_t = if idx == 0 {
                0.0
            } else {
                raw_t.max(last_cast_t + MIN_FRAME_DELTA_SECONDS)
            };
            last_cast_t = cast_t;
            let (payload, next_rows) =
                format_terminal_frame_diff(&rendered.text, prev_rows.as_deref());
            prev_rows = Some(next_rows);
            append_cast_event(&mut ndjson, cast_t, &payload)?;
            frames_emitted += 1;
        }
    }

    // Closing frame: switch to the full finished-run summary screen so viewers
    // see the complete outcome and telemetry rollups cleanly.
    session.finish_replay_to_final_summary();
    let final_now = t_end_unix.max(session.archive_time().unwrap_or(t_end_unix));
    let final_walltime = walltime_progress(
        &session.snapshot.record,
        &session.snapshot.scheduler,
        session.snapshot.queue_diagnostics.as_ref(),
        session.snapshot.job_started_at_unix,
        final_now,
    );
    let final_model = session.frame_model(final_now, final_walltime.as_ref(), &static_badge);
    let final_rendered = render_watch_frame_model(&final_model, cols, rows);
    let final_t = if frames_emitted == 0 {
        0.0
    } else {
        (last_cast_t + 0.35).max((t_end_unix.saturating_sub(t0_unix) as f64) / cast.speed + 0.25)
    };
    let (final_payload, _) = format_terminal_frame_diff(&final_rendered.text, prev_rows.as_deref());
    append_cast_event(&mut ndjson, final_t, &final_payload)?;
    frames_emitted += 1;

    // Hold the closing summary screen briefly and restore cursor visibility.
    let end_t = final_t + FINAL_HOLD_SECONDS;
    append_cast_event(&mut ndjson, end_t, "\x1b[?25h")?;

    let bytes = ndjson.into_bytes();
    let summary = CastExportSummary {
        frames: frames_emitted,
        duration_seconds: round3(end_t),
        cols: cast.cols,
        rows: cast.rows,
        speed: cast.speed,
        bytes: bytes.len(),
    };
    Ok((bytes, summary))
}

/// Writes a deterministic asciinema v2 `.cast` recording of an archived run to `out_path`.
pub(crate) fn export_watch_archive_cast(
    record: SubmissionRecord,
    initial_service: Option<&str>,
    lines: usize,
    prefs: WatchPrefs,
    cast: CastExportOptions,
    out_path: &Path,
) -> Result<CastExportSummary> {
    let (bytes, summary) = render_watch_archive_cast(record, initial_service, lines, prefs, cast)?;
    if let Some(parent) = out_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    crate::secure_io::write_atomic(out_path, &bytes, false)
        .with_context(|| format!("failed to write asciinema cast to {}", out_path.display()))?;
    Ok(summary)
}

fn format_speed_label(speed: f64) -> String {
    if (speed - speed.round()).abs() < 1e-6 {
        format!("{}", speed.round() as u64)
    } else if speed < 1.0 {
        let s = format!("{speed:.2}");
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        format!("{speed:.1}")
    }
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn format_terminal_frame_diff(
    frame_text: &str,
    previous_rows: Option<&[String]>,
) -> (String, Vec<String>) {
    let rows: Vec<String> = frame_text.split('\n').map(str::to_string).collect();
    let mut out = String::with_capacity(frame_text.len() / 2 + 64);
    match previous_rows {
        None => {
            // Initial frame: hide cursor, clear screen, home cursor, draw all rows.
            // Clear each line *before* writing row text (never emit `\x1b[K` or
            // `\x1b[J` after a full-width row, which erases the last column in
            // terminals with pending-wrap semantics).
            out.push_str("\x1b[?25l\x1b[2J\x1b[H");
            for (idx, line) in rows.iter().enumerate() {
                if idx > 0 {
                    out.push_str("\r\n");
                }
                out.push_str("\x1b[0m\x1b[K");
                out.push_str(line);
                out.push_str("\x1b[0m");
            }
        }
        Some(prev) => {
            // Subsequent frames: emit only rows whose ANSI content changed via
            // 1-indexed CSI CUP (`\x1b[row;1H`), clearing to EOL *before* writing
            // row text so full-width rows preserve their rightmost column.
            for (idx, line) in rows.iter().enumerate() {
                if prev.get(idx).map(String::as_str) == Some(line.as_str()) {
                    continue;
                }
                let _ = write!(out, "\x1b[{};1H\x1b[0m\x1b[K{}\x1b[0m", idx + 1, line);
            }
            if rows.len() < prev.len() {
                let _ = write!(out, "\x1b[{};1H\x1b[0m\x1b[J", rows.len() + 1);
            }
        }
    }
    (out, rows)
}

fn append_cast_event(out: &mut String, time_seconds: f64, data: &str) -> Result<()> {
    anyhow::ensure!(
        time_seconds.is_finite(),
        "non-finite asciinema cast event timestamp"
    );
    let t = round3(time_seconds.max(0.0));
    anyhow::ensure!(t.is_finite(), "non-finite asciinema cast event timestamp");
    let encoded_data = serde_json::to_string(data)?;
    let _ = writeln!(out, "[{t:.3},\"o\",{encoded_data}]");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::test_fixtures::{FixtureRun, write_tracked_job};

    #[test]
    fn archive_cast_export_is_valid_asciinema_v2_and_byte_deterministic() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut run = FixtureRun::new("99201");
        run.gpus = 2;
        write_tracked_job(tmp.path(), &run);
        let canonical = std::fs::canonicalize(tmp.path()).expect("canon");
        let record = hpc_compose::job::repository::load_submission_record_from_archive_root(
            &canonical,
            Some("99201"),
        )
        .expect("record");

        let prefs = WatchPrefs {
            archive_root: Some(canonical),
            glyphs: WatchGlyphMode::Utf8,
            ..WatchPrefs::default()
        };
        let opts = CastExportOptions {
            speed: 15.0,
            cols: 120,
            rows: 30,
        };

        let (bytes_a, summary_a) =
            render_watch_archive_cast(record.clone(), None, 50, prefs.clone(), opts)
                .expect("render cast a");
        let (bytes_b, summary_b) =
            render_watch_archive_cast(record, None, 50, prefs, opts).expect("render cast b");

        assert_eq!(bytes_a, bytes_b, "cast output must be byte-deterministic");
        assert!(
            summary_a.frames >= 3,
            "expected replay frames: {summary_a:?}"
        );
        assert_eq!(summary_a.bytes, summary_b.bytes);

        let text = String::from_utf8(bytes_a).expect("utf-8 ndjson");
        let mut lines = text.lines();
        let header: serde_json::Value =
            serde_json::from_str(lines.next().expect("header line")).expect("valid header json");
        assert_eq!(header["version"], 2);
        assert_eq!(header["width"], 120);
        assert_eq!(header["height"], 30);
        assert!(header["title"].as_str().expect("title").contains("99201"));

        let mut prev_t = -1.0_f64;
        let mut saw_replay = false;
        let mut count = 0usize;
        for line in lines {
            let ev: serde_json::Value = serde_json::from_str(line).expect("valid event json");
            let arr = ev.as_array().expect("event tuple");
            assert_eq!(arr.len(), 3);
            let t = arr[0].as_f64().expect("timestamp");
            assert!(
                t >= prev_t,
                "timestamps must be non-decreasing: {t} < {prev_t}"
            );
            prev_t = t;
            assert_eq!(arr[1].as_str(), Some("o"));
            let chunk = arr[2].as_str().expect("output chunk");
            if chunk.contains("REPLAY") {
                saw_replay = true;
            }
            count += 1;
        }
        assert!(saw_replay, "cast should include DVR replay header frames");
        assert!(count >= 4);
    }

    #[test]
    fn cast_validate_rejects_extreme_speeds_and_non_finite_timestamps() {
        for bad_speed in [
            0.0,
            -5.0,
            1e-308,
            0.04,
            1000.1,
            1e20,
            f64::NAN,
            f64::INFINITY,
        ] {
            let opts = CastExportOptions {
                speed: bad_speed,
                ..CastExportOptions::default()
            };
            assert!(
                opts.validate().is_err(),
                "expected --cast-speed {bad_speed} to be rejected"
            );
        }
        assert!(
            CastExportOptions {
                speed: 0.05,
                ..CastExportOptions::default()
            }
            .validate()
            .is_ok()
        );
        assert!(
            CastExportOptions {
                speed: 1000.0,
                ..CastExportOptions::default()
            }
            .validate()
            .is_ok()
        );

        let mut buf = String::new();
        assert!(append_cast_event(&mut buf, f64::INFINITY, "x").is_err());
        assert!(append_cast_event(&mut buf, f64::NAN, "x").is_err());
    }

    fn run_receipts_fixture_root() -> std::path::PathBuf {
        std::fs::canonicalize(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts"),
        )
        .expect("canonical run-receipts fixture")
    }

    #[test]
    fn export_cast_job_205_replays_live_lifecycle_and_ascii_mode_is_pure_ascii() {
        let root = run_receipts_fixture_root();
        let record = hpc_compose::job::repository::load_submission_record_from_archive_root(
            &root,
            Some("205"),
        )
        .expect("job 205 fixture record");

        // 1. UTF-8 cast: first replay frame shows live RUNNING + vllm starting +
        //    client waiting + model_load active (never final COMPLETED/DONE/STOP).
        let utf8_prefs = WatchPrefs {
            archive_root: Some(root.clone()),
            glyphs: WatchGlyphMode::Utf8,
            ..WatchPrefs::default()
        };
        let opts = CastExportOptions {
            speed: 10.0,
            cols: 120,
            rows: 40,
        };
        let (utf8_bytes, summary) =
            render_watch_archive_cast(record.clone(), None, 50, utf8_prefs, opts)
                .expect("render job 205 cast");
        assert!(summary.frames >= 10, "expected rich keyframes: {summary:?}");
        let utf8_text = String::from_utf8(utf8_bytes).expect("utf-8 cast");
        let events: Vec<serde_json::Value> = utf8_text
            .lines()
            .skip(1)
            .map(|line| serde_json::from_str(line).expect("event json"))
            .collect();
        let first_payload = events[0][2].as_str().expect("first frame payload");
        let first_plain = super::super::text::strip_ansi(first_payload);
        assert!(
            first_plain.contains("[RUNNING"),
            "first frame must show live RUNNING state, not COMPLETED:\n{first_plain}"
        );
        assert!(
            !first_plain.contains("[COMPLETED]") && !first_plain.contains("all services finished"),
            "first frame must not show completed job state:\n{first_plain}"
        );
        assert!(
            first_plain.contains("START") && first_plain.contains("WAIT"),
            "first frame must show vllm START and client WAIT:\n{first_plain}"
        );
        assert!(
            !first_plain.contains("STOP") && !first_plain.contains("DONE"),
            "first frame must not show final STOP/DONE states:\n{first_plain}"
        );
        assert!(
            first_plain.contains("model_load"),
            "first frame must show active model_load phase:\n{first_plain}"
        );

        let all_plain: String = events
            .iter()
            .filter_map(|ev| ev[2].as_str())
            .map(super::super::text::strip_ansi)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            all_plain.contains("READY") && all_plain.contains("RUN"),
            "mid-replay frames must transition through vllm READY and client RUN"
        );
        assert!(
            all_plain.contains("[COMPLETED]")
                && all_plain.contains("STOP")
                && all_plain.contains("DONE"),
            "closing cast frames must show final COMPLETED, STOP, and DONE states"
        );

        // 2. ASCII glyph mode on both job 205 and job 194 (which has telemetry
        //    gaps + findings) must emit strictly pure ASCII bytes (zero U+00B7
        //    middle dots or any other non-ASCII byte).
        for job_id in ["205", "194"] {
            let rec = hpc_compose::job::repository::load_submission_record_from_archive_root(
                &root,
                Some(job_id),
            )
            .expect("fixture record");
            let ascii_prefs = WatchPrefs {
                archive_root: Some(root.clone()),
                glyphs: WatchGlyphMode::Ascii,
                ..WatchPrefs::default()
            };
            let (ascii_bytes, _) = render_watch_archive_cast(rec, None, 50, ascii_prefs, opts)
                .expect("render ascii cast");
            let ascii_text = String::from_utf8(ascii_bytes).expect("valid utf-8");
            if let Some((idx, ch)) = ascii_text.char_indices().find(|&(_, ch)| !ch.is_ascii()) {
                let start = idx.saturating_sub(30);
                let end = (idx + 30).min(ascii_text.len());
                panic!(
                    "job {job_id} --glyphs ascii emitted non-ASCII U+{:04X} ({ch:?}) near {:?}",
                    ch as u32,
                    &ascii_text[start..end]
                );
            }
            assert!(
                ascii_text.is_ascii(),
                "job {job_id} --glyphs ascii must emit strictly ASCII bytes"
            );
        }
    }

    #[test]
    fn format_terminal_frame_diff_clears_before_row_text_so_last_column_is_preserved() {
        let frame1 = "row-one-full-width|\nrow-two-full-width|";
        let (init, prev) = format_terminal_frame_diff(frame1, None);
        assert!(
            init.contains("\x1b[0m\x1b[Krow-one-full-width|\x1b[0m"),
            "initial frame must clear before row text: {init:?}"
        );
        assert!(
            !init.contains("row-one-full-width|\x1b[0m\x1b[K") && !init.ends_with("\x1b[J"),
            "initial frame must not emit EL/ED after full-width row text: {init:?}"
        );

        let frame2 = "row-one-full-width|\nrow-two-updated...|";
        let (diff, _) = format_terminal_frame_diff(frame2, Some(&prev));
        assert!(
            diff.contains("\x1b[2;1H\x1b[0m\x1b[Krow-two-updated...|\x1b[0m"),
            "diff frame must clear before row text: {diff:?}"
        );
        assert!(
            !diff.contains("row-two-updated...|\x1b[0m\x1b[K"),
            "diff frame must not emit EL after row text: {diff:?}"
        );
    }
}
