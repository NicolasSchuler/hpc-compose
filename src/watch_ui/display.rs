//! Buffer terminal updates and redraw changed rows.

#[cfg(test)]
use super::tests;
use super::text::{ANSI_RESET_ALL, sanitize_rendered_row};
use anyhow::{Context, Result};
use crossterm::cursor::MoveTo;
use crossterm::queue;
use crossterm::style::Print;
use crossterm::terminal::{BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate};
use std::borrow::Cow;
use std::io;
use std::io::{BufWriter, Write};

/// Incremental terminal renderer.
///
/// The watch loop repaints whenever state changes, but most rows are identical
/// between frames. This renderer keeps the previously drawn rows, queues only
/// the rows that changed into one buffered write wrapped in a synchronized
/// update (so terminals that support it swap the frame atomically), and
/// flushes once. Every frame row is padded to the full width, so overwriting a
/// row fully covers its prior content without per-row clears.
pub(super) struct FrameRenderer {
    pub(super) previous_lines: Vec<String>,
    pub(super) last_size: Option<(usize, usize)>,
    pub(super) needs_full_redraw: bool,
}

impl FrameRenderer {
    pub(super) fn new() -> Self {
        Self {
            previous_lines: Vec::new(),
            last_size: None,
            needs_full_redraw: true,
        }
    }

    /// Forces the next frame to clear the screen and repaint every row
    /// (`Ctrl-L`, returning from the pager).
    pub(super) fn invalidate(&mut self) {
        self.needs_full_redraw = true;
    }

    pub(super) fn render(&mut self, frame: &str, size: (usize, usize)) -> Result<()> {
        let lines: Vec<Cow<'_, str>> = frame.split('\n').map(sanitize_rendered_row).collect();
        #[cfg(test)]
        if tests::capture_watch_test_frame(&lines.join("\n")) {
            self.previous_lines = lines.into_iter().map(Cow::into_owned).collect();
            self.last_size = Some(size);
            self.needs_full_redraw = false;
            return Ok(());
        }

        // A resize invalidates every cached row (and the terminal may reflow).
        if self.last_size != Some(size) {
            self.needs_full_redraw = true;
            self.last_size = Some(size);
        }
        let full = self.needs_full_redraw;
        let changed = lines
            .iter()
            .enumerate()
            .filter(|(row, line)| {
                full || self.previous_lines.get(*row).map(String::as_str) != Some(line.as_ref())
            })
            .map(|(row, _)| row)
            .collect::<Vec<_>>();
        let shrank = self.previous_lines.len() > lines.len();
        if !full && changed.is_empty() && !shrank {
            return Ok(());
        }

        #[cfg(not(test))]
        let destination = io::stdout().lock();
        #[cfg(test)]
        let destination = io::sink();
        let mut out = BufWriter::with_capacity(64 * 1024, destination);
        queue!(out, BeginSynchronizedUpdate).context("failed to begin watch UI frame")?;
        if full {
            queue!(out, Clear(ClearType::All)).context("failed to clear watch UI frame")?;
        }
        for row in changed {
            let line = lines[row].as_ref();
            queue!(out, MoveTo(0, row as u16), Print(line))
                .context("failed to write watch UI row")?;
            if line.contains('\x1b') {
                queue!(out, Print(ANSI_RESET_ALL)).context("failed to reset watch UI style")?;
            }
        }
        // Wipe rows left over from a previously taller frame.
        if shrank && !full {
            queue!(
                out,
                MoveTo(0, lines.len() as u16),
                Clear(ClearType::FromCursorDown)
            )
            .context("failed to clear stale watch UI rows")?;
        }
        queue!(out, EndSynchronizedUpdate).context("failed to end watch UI frame")?;
        out.flush().context("failed to flush watch UI frame")?;
        self.previous_lines = lines.into_iter().map(Cow::into_owned).collect();
        self.needs_full_redraw = false;
        Ok(())
    }
}
