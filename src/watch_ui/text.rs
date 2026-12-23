//! Sanitize terminal text and measure display cells without splitting graphemes.

use crate::term::StyleContext;
use std::borrow::Cow;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// Visible characters kept per sanitized log line before it is cut.
pub(super) const MAX_LOG_LINE_CHARS: usize = 4096;

pub(super) const ANSI_RESET_ALL: &str = "\x1b[0m";

/// Makes one raw log line safe and readable inside the TUI.
///
/// - Carriage returns overwrite: the newest `\r` segment that still shows
///   visible text is kept, so `tqdm`/PyTorch progress bars show their latest
///   state, and a trailing erase (`\r\x1b[K` from Rich) or blank padding (a
///   `tqdm` clear) does not hide the line it cleared.
/// - Tabs expand to four spaces.
/// - SGR color sequences (`ESC [ <digits;> m`) are kept; every other escape
///   (cursor movement, screen clears, OSC 52 clipboard writes, DCS, ...) and
///   all other C0/C1 control characters are removed.
/// - Lines longer than [`MAX_LOG_LINE_CHARS`] visible characters are cut and
///   marked with `…`.
pub(super) fn sanitize_log_line(raw: &str) -> String {
    let mut blank = None;
    for part in raw.rsplit('\r').filter(|part| !part.is_empty()) {
        let segment = sanitize_log_segment(part);
        if has_visible_text(&segment) {
            return segment;
        }
        blank.get_or_insert(segment);
    }
    blank.unwrap_or_default()
}

/// Splits plain `text` into lines of at most `width` cells at spaces; a
/// word longer than a line is split by cells.
pub(super) fn wrap_words(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    for word in text.split_whitespace() {
        let word_width = UnicodeWidthStr::width(word);
        let line_width = UnicodeWidthStr::width(line.as_str());
        if !line.is_empty() && line_width + 1 + word_width <= width {
            line.push(' ');
            line.push_str(word);
            continue;
        }
        if !line.is_empty() {
            lines.push(std::mem::take(&mut line));
        }
        if word_width <= width {
            line.push_str(word);
        } else {
            let mut parts = wrap_cells(word, width.max(1));
            line = parts.pop().unwrap_or_default();
            lines.extend(parts);
        }
    }
    if !line.is_empty() || lines.is_empty() {
        lines.push(line);
    }
    lines
}

/// Whether an already-sanitized segment shows anything besides color codes
/// and whitespace.
pub(super) fn has_visible_text(sanitized: &str) -> bool {
    !strip_ansi(sanitized).trim().is_empty()
}

/// Returns `true` for any of the 12 Unicode `Bidi_Control` characters
/// (`LRE`, `RLE`, `PDF`, `LRO`, `RLO`, `LRI`, `RLI`, `FSI`, `PDI`, `LRM`,
/// `RLM`, `ALM`) that can visually reorder rendered terminal text.
fn is_bidi_control(ch: char) -> bool {
    matches!(
        ch,
        '\u{202A}'..='\u{202E}'
            | '\u{2066}'..='\u{2069}'
            | '\u{200E}'
            | '\u{200F}'
            | '\u{061C}'
    )
}

/// Sanitizes untrusted plain-text metadata (job/service names, Slurm states
/// and reasons, file paths, findings, coverage reasons, banners) before
/// interpolating it into a TUI row.
///
/// Strips ALL ANSI/ESC sequences (CSI, OSC, DCS, SOS, PM, APC, nF, 2-byte),
/// replaces `\r`/`\n`/`\t` with single spaces, drops all other C0/C1 control
/// characters, and drops all 12 Unicode `Bidi_Control` characters.
pub(super) fn sanitize_plain_text(s: &str) -> Cow<'_, str> {
    if !s
        .chars()
        .any(|ch| ch == '\x1b' || ch.is_control() || is_bidi_control(ch))
    {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            consume_escape(&mut chars, None);
            continue;
        }
        match ch {
            '\r' | '\n' | '\t' => out.push(' '),
            ch if ch.is_control() || is_bidi_control(ch) => {}
            ch => out.push(ch),
        }
    }
    Cow::Owned(out)
}

/// Sanitizes one carriage-return segment (see [`sanitize_log_line`]).
pub(super) fn sanitize_log_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len().min(MAX_LOG_LINE_CHARS + 16));
    let mut visible = 0usize;
    let mut chars = segment.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            consume_escape(&mut chars, Some(&mut out));
            continue;
        }
        if (ch != '\t' && ch.is_control()) || is_bidi_control(ch) {
            continue;
        }
        // Only visible characters count toward the cap, so a trailing color
        // reset after exactly the limit does not mark the line as cut.
        if visible >= MAX_LOG_LINE_CHARS {
            out.push('\u{2026}');
            break;
        }
        if ch == '\t' {
            out.push_str("    ");
            visible += 4;
        } else {
            out.push(ch);
            visible += 1;
        }
    }
    out
}

/// Consumes one escape sequence after `ESC`, appending it to `sgr_out` only
/// when `sgr_out` is `Some` and the sequence is a plain SGR color sequence.
fn consume_escape(
    chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
    sgr_out: Option<&mut String>,
) {
    match chars.peek().copied() {
        Some('[') => {
            chars.next();
            let mut params = String::new();
            let mut intermediates = false;
            let mut final_byte = None;
            for ch in chars.by_ref() {
                match ch {
                    '\u{30}'..='\u{3f}' if !intermediates => params.push(ch),
                    '\u{20}'..='\u{2f}' => intermediates = true,
                    '\u{40}'..='\u{7e}' => {
                        final_byte = Some(ch);
                        break;
                    }
                    // Malformed: abandon the sequence without consuming more.
                    _ => break,
                }
            }
            let is_sgr = final_byte == Some('m')
                && !intermediates
                && params
                    .chars()
                    .all(|ch| ch.is_ascii_digit() || ch == ';' || ch == ':');
            if is_sgr && let Some(out) = sgr_out {
                out.push_str("\x1b[");
                out.push_str(&params);
                out.push('m');
            }
        }
        // OSC: terminated by BEL, C1 ST, or 7-bit ST (ESC \).
        Some(']') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\u{7}' || ch == '\u{9c}' {
                    break;
                }
                if ch == '\u{1b}' {
                    if chars.peek() == Some(&'\\') {
                        chars.next();
                    }
                    break;
                }
            }
        }
        // DCS, SOS, PM, APC: string controls terminated by ST (or BEL).
        Some('P' | 'X' | '^' | '_') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\u{7}' || ch == '\u{9c}' {
                    break;
                }
                if ch == '\u{1b}' {
                    if chars.peek() == Some(&'\\') {
                        chars.next();
                    }
                    break;
                }
            }
        }
        // nF escapes (charset designation such as `ESC ( B`): intermediates
        // followed by one final byte.
        Some('\u{20}'..='\u{2f}') => {
            while chars
                .peek()
                .is_some_and(|ch| ('\u{20}'..='\u{2f}').contains(ch))
            {
                chars.next();
            }
            if chars
                .peek()
                .is_some_and(|ch| ('\u{30}'..='\u{7e}').contains(ch))
            {
                chars.next();
            }
        }
        // Two-byte escapes such as `ESC 7`, `ESC c`, `ESC =`.
        Some('\u{30}'..='\u{7e}') => {
            chars.next();
        }
        _ => {}
    }
}

/// Removes every CSI/OSC escape from an already-sanitized line.
pub(super) fn strip_ansi(value: &str) -> Cow<'_, str> {
    if !value.contains('\x1b') {
        return Cow::Borrowed(value);
    }
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut index = 0;
    while index < value.len() {
        if let Some(len) = ansi_escape_len(bytes, index) {
            index += len;
            continue;
        }
        if bytes[index] == b'\x1b' {
            // An escape form not recognized above: drop the ESC itself.
            index += 1;
            continue;
        }
        let run_end = value[index..]
            .find('\x1b')
            .map_or(value.len(), |offset| index + offset);
        out.push_str(&value[index..run_end]);
        index = run_end;
    }
    Cow::Owned(out)
}

/// Wraps each case-insensitive `query` occurrence in plain `row` with
/// reverse-video highlighting. Returns `None` when the row has no match or
/// styling is disabled (the `/` rail still marks the line).
pub(super) fn highlight_matches(row: &str, query: &str, style: &StyleContext) -> Option<String> {
    if query.is_empty() || !style.color() {
        return None;
    }
    let row_lower = row.to_ascii_lowercase();
    let query_lower = query.to_ascii_lowercase();
    if !row_lower.contains(&query_lower) {
        return None;
    }
    let mut out = String::with_capacity(row.len());
    let mut from = 0;
    while let Some(offset) = row_lower[from..].find(&query_lower) {
        let start = from + offset;
        let end = start + query_lower.len();
        out.push_str(&row[from..start]);
        out.push_str(&style.highlight(&row[start..end]));
        from = end;
    }
    out.push_str(&row[from..]);
    Some(out)
}

/// Splits plain text into rows of at most `width` cells without breaking
/// grapheme clusters (combining sequences, joined emoji).
pub(super) fn wrap_cells(line: &str, width: usize) -> Vec<String> {
    if line.is_empty() || width == 0 {
        return vec![line.to_string()];
    }
    let mut out = Vec::new();
    let mut row = String::new();
    let mut row_width = 0usize;
    for grapheme in line.graphemes(true) {
        let grapheme_width = UnicodeWidthStr::width(grapheme);
        if !row.is_empty() && row_width + grapheme_width > width {
            out.push(std::mem::take(&mut row));
            row_width = 0;
        }
        row.push_str(grapheme);
        row_width += grapheme_width;
    }
    if !row.is_empty() {
        out.push(row);
    }
    out
}

pub(super) fn wrapped_row_count(line: &str, width: usize) -> usize {
    wrap_cells(line, width).len().max(1)
}

pub(super) fn yes_no_short(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

/// Returns the byte length of a strict SGR color sequence
/// (`ESC [ <digits;:>* m`) starting at `start`, or `None` for any other escape.
fn sgr_escape_len(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'\x1b') || bytes.get(start + 1) != Some(&b'[') {
        return None;
    }
    let mut index = start + 2;
    while let Some(&byte) = bytes.get(index) {
        if byte == b'm' {
            return Some(index - start + 1);
        }
        if !(byte.is_ascii_digit() || byte == b';' || byte == b':') {
            return None;
        }
        index += 1;
    }
    None
}

/// Defense-in-depth sanitizer for one rendered terminal row: keeps only strict
/// SGR color escapes, strips all other escape forms (OSC, DCS, APC, cursor
/// moves, bare `ESC`), replaces `\r`/`\n`/`\t` with spaces, and drops remaining
/// control and Unicode `Bidi_Control` characters.
pub(super) fn sanitize_rendered_row(line: &str) -> Cow<'_, str> {
    let bytes = line.as_bytes();
    let needs_scrub = bytes
        .iter()
        .enumerate()
        .any(|(idx, &byte)| byte == b'\x1b' && sgr_escape_len(bytes, idx).is_none())
        || line
            .chars()
            .any(|ch| (ch != '\x1b' && ch.is_control()) || is_bidi_control(ch));
    if !needs_scrub {
        return Cow::Borrowed(line);
    }
    let mut out = String::with_capacity(line.len());
    let mut index = 0;
    while index < line.len() {
        if let Some(len) = sgr_escape_len(bytes, index) {
            out.push_str(&line[index..index + len]);
            index += len;
            continue;
        }
        if let Some(len) = ansi_escape_len(bytes, index) {
            index += len;
            continue;
        }
        if bytes[index] == b'\x1b' {
            index += 1;
            continue;
        }
        let ch = line[index..].chars().next().expect("valid utf-8 boundary");
        index += ch.len_utf8();
        match ch {
            '\r' | '\n' | '\t' => out.push(' '),
            ch if ch.is_control() || is_bidi_control(ch) => {}
            ch => out.push(ch),
        }
    }
    Cow::Owned(out)
}

pub(super) fn ansi_escape_len(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'\x1b') {
        return None;
    }
    match bytes.get(start + 1).copied() {
        Some(b'[') => {
            let mut index = start + 2;
            while let Some(&byte) = bytes.get(index) {
                if (0x40..=0x7e).contains(&byte) {
                    return Some(index - start + 1);
                }
                index += 1;
            }
            Some(bytes.len() - start)
        }
        Some(b']' | b'P' | b'X' | b'^' | b'_') => {
            let mut index = start + 2;
            while let Some(&byte) = bytes.get(index) {
                if byte == 0x07 {
                    return Some(index - start + 1);
                }
                if byte == b'\x1b' && bytes.get(index + 1) == Some(&b'\\') {
                    return Some(index - start + 2);
                }
                // UTF-8 C1 ST (U+009C = 0xC2 0x9C).
                if byte == 0xC2 && bytes.get(index + 1) == Some(&0x9C) {
                    return Some(index - start + 2);
                }
                index += 1;
            }
            Some(bytes.len() - start)
        }
        Some(0x20..=0x2f) => {
            let mut index = start + 2;
            while bytes
                .get(index)
                .is_some_and(|byte| (0x20..=0x2f).contains(byte))
            {
                index += 1;
            }
            if bytes
                .get(index)
                .is_some_and(|byte| (0x30..=0x7e).contains(byte))
            {
                index += 1;
            }
            Some(index - start)
        }
        Some(0x30..=0x7e) => Some(2),
        _ => None,
    }
}

pub(super) fn visible_width(value: &str) -> usize {
    let bytes = value.as_bytes();
    let mut width = 0;
    let mut index = 0;
    while index < value.len() {
        if let Some(len) = ansi_escape_len(bytes, index) {
            index += len;
            continue;
        }
        let run_end = value[index..]
            .find('\x1b')
            .map_or(value.len(), |offset| index + offset);
        if run_end == index {
            // Preserve forward progress for an escape form outside the CSI/OSC
            // sequences recognized above. ESC itself occupies no terminal cell.
            index += 1;
            continue;
        }
        width += UnicodeWidthStr::width(&value[index..run_end]);
        index = run_end;
    }
    width
}

pub(super) fn truncate_cell(value: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }

    let bytes = value.as_bytes();
    let mut out = String::new();
    let mut index = 0;
    let mut visible: usize = 0;
    let mut copied_ansi = false;
    let mut truncated = false;
    while index < value.len() {
        if let Some(len) = sgr_escape_len(bytes, index) {
            out.push_str(&value[index..index + len]);
            copied_ansi = true;
            index += len;
            continue;
        }
        if let Some(len) = ansi_escape_len(bytes, index) {
            // Drop non-SGR escapes (OSC, DCS, cursor moves, etc.) rather than
            // copying them through to the terminal.
            index += len;
            continue;
        }
        if bytes[index] == b'\x1b' {
            // Drop bare ESC rather than emitting it raw.
            index += 1;
            continue;
        }
        let run_end = value[index..]
            .find('\x1b')
            .map_or(value.len(), |offset| index + offset);
        for grapheme in value[index..run_end].graphemes(true) {
            if grapheme == "\r" || grapheme == "\n" || grapheme == "\r\n" || grapheme == "\t" {
                if visible.saturating_add(1) > width {
                    truncated = true;
                    break;
                }
                out.push(' ');
                visible = visible.saturating_add(1);
                index += grapheme.len();
                continue;
            }
            if grapheme
                .chars()
                .all(|ch| ch.is_control() || is_bidi_control(ch))
            {
                index += grapheme.len();
                continue;
            }
            let clean: Cow<'_, str> = if grapheme
                .chars()
                .any(|ch| ch.is_control() || is_bidi_control(ch))
            {
                Cow::Owned(
                    grapheme
                        .chars()
                        .filter(|ch| !ch.is_control() && !is_bidi_control(*ch))
                        .collect(),
                )
            } else {
                Cow::Borrowed(grapheme)
            };
            let grapheme_width = UnicodeWidthStr::width(clean.as_ref());
            if grapheme_width > 0 && visible.saturating_add(grapheme_width) > width {
                truncated = true;
                break;
            }
            out.push_str(&clean);
            visible = visible.saturating_add(grapheme_width);
            index += grapheme.len();
        }
        if truncated {
            break;
        }
        index = run_end;
    }
    if index < value.len() {
        truncated = true;
    }
    if truncated && copied_ansi {
        out.push_str(ANSI_RESET_ALL);
    }
    out
}

pub(super) fn fit_line(value: &str, width: usize) -> String {
    pad_line(&truncate_cell(value, width), width)
}

pub(super) fn pad_line(value: &str, width: usize) -> String {
    let fitted = truncate_cell(value, width);
    let padding = width.saturating_sub(visible_width(&fitted));
    format!("{fitted}{}", " ".repeat(padding))
}

/// Returns `value` after its first `cells` terminal cells (plain text only).
pub(super) fn skip_cells(value: &str, cells: usize) -> &str {
    if cells == 0 {
        return value;
    }
    let mut taken = 0usize;
    for (offset, grapheme) in value.grapheme_indices(true) {
        if taken >= cells {
            return &value[offset..];
        }
        taken += UnicodeWidthStr::width(grapheme);
    }
    ""
}
