//! Borderless, width-aware, ANSI-safe column writer.
//!
//! Column widths are measured on the *plain* cell text with Unicode display
//! widths, and padding is added outside the ANSI styling, so a styled row and
//! its unstyled equivalent occupy exactly the same columns. Width limits apply
//! only when the caller passes one (a terminal width); piped or redirected
//! output is never truncated.
//!
//! Cell and header text is sanitized on construction so every row stays on one
//! line: line breaks render as visible `\n`/`\r` escapes, tabs as one space,
//! and terminal control sequences other than SGR colors are dropped.

use std::borrow::Cow;
use std::io::{self, Write};

use hpc_compose::term::StyleContext;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// Gap between adjacent columns.
const COLUMN_GAP: &str = "  ";
/// Shrinkable columns never truncate below this width (or their header).
const MIN_SHRINK_WIDTH: usize = 16;

/// Horizontal alignment of a column's header and cells.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum Align {
    Left,
    Right,
}

/// How a column gives up width when the table exceeds the terminal width.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum Shrink {
    /// Never truncate.
    None,
    /// Keep the head and tail (paths): `/shared/…/logs/app.log`.
    Middle,
    /// Keep the head (free text): `scheduler is termin…`.
    End,
}

/// One table column definition.
#[derive(Debug, Clone)]
pub(crate) struct Column {
    header: String,
    align: Align,
    shrink: Shrink,
}

impl Column {
    /// A left-aligned, non-shrinking column. Headers render upper-cased.
    pub(crate) fn new(header: impl Into<String>) -> Self {
        Self {
            header: sanitize_cell_text(&header.into()),
            align: Align::Left,
            shrink: Shrink::None,
        }
    }

    /// Right-aligns the column (numbers, durations, sizes).
    #[must_use]
    pub(crate) fn right(mut self) -> Self {
        self.align = Align::Right;
        self
    }

    /// Allows the column to truncate when the table is too wide.
    #[must_use]
    pub(crate) fn shrink(mut self, shrink: Shrink) -> Self {
        self.shrink = shrink;
        self
    }
}

/// Semantic tone applied to a cell's text after layout.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum Tone {
    Plain,
    Heading,
    Muted,
    Success,
    Warning,
    Danger,
    /// Colored by Slurm scheduler state classification.
    SchedulerState,
    /// Colored by per-service runtime status.
    ServiceStatus,
}

/// One table cell: plain text plus the tone used to style it.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct Cell {
    text: String,
    tone: Tone,
}

impl Cell {
    /// A cell whose text is sanitized for single-line rendering (see the
    /// module docs).
    pub(crate) fn new(text: impl Into<String>, tone: Tone) -> Self {
        Self {
            text: sanitize_cell_text(&text.into()),
            tone,
        }
    }

    pub(crate) fn plain(text: impl Into<String>) -> Self {
        Self::new(text, Tone::Plain)
    }

    pub(crate) fn muted(text: impl Into<String>) -> Self {
        Self::new(text, Tone::Muted)
    }

    pub(crate) fn heading(text: impl Into<String>) -> Self {
        Self::new(text, Tone::Heading)
    }

    pub(crate) fn success(text: impl Into<String>) -> Self {
        Self::new(text, Tone::Success)
    }

    pub(crate) fn warning(text: impl Into<String>) -> Self {
        Self::new(text, Tone::Warning)
    }

    pub(crate) fn danger(text: impl Into<String>) -> Self {
        Self::new(text, Tone::Danger)
    }

    pub(crate) fn scheduler_state(text: impl Into<String>) -> Self {
        Self::new(text, Tone::SchedulerState)
    }

    /// A scheduler state with its symbol in front, as on the verdict line.
    pub(crate) fn marked_scheduler_state(style: &StyleContext, state: &str) -> Self {
        Self::scheduler_state(match style.scheduler_state_symbol(state) {
            Some(symbol) => format!("{symbol} {state}"),
            None => state.to_string(),
        })
    }

    pub(crate) fn service_status(text: impl Into<String>) -> Self {
        Self::new(text, Tone::ServiceStatus)
    }

    /// The display placeholder for a missing value, muted.
    pub(crate) fn placeholder() -> Self {
        Self::muted(super::layout::PLACEHOLDER)
    }

    /// `Some(text)` as a plain cell, `None` as the muted placeholder.
    pub(crate) fn optional(text: Option<impl Into<String>>) -> Self {
        text.map_or_else(Self::placeholder, Self::plain)
    }
}

impl From<String> for Cell {
    fn from(text: String) -> Self {
        Self::plain(text)
    }
}

impl From<&str> for Cell {
    fn from(text: &str) -> Self {
        Self::plain(text)
    }
}

/// A borderless table: an upper-case header row followed by aligned rows.
#[derive(Debug, Clone)]
pub(crate) struct Table {
    columns: Vec<Column>,
    rows: Vec<Vec<Cell>>,
    indent: usize,
}

impl Table {
    pub(crate) fn new(columns: Vec<Column>) -> Self {
        Self {
            columns,
            rows: Vec::new(),
            indent: 0,
        }
    }

    /// Left margin, in spaces, applied to every rendered line.
    #[must_use]
    pub(crate) fn indent(mut self, indent: usize) -> Self {
        self.indent = indent;
        self
    }

    /// Appends a row. Missing trailing cells render empty; extra cells are
    /// ignored.
    pub(crate) fn push_row(&mut self, mut cells: Vec<Cell>) {
        cells.resize_with(self.columns.len(), || Cell::plain(""));
        self.rows.push(cells);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Writes the table using the context's terminal width (if any).
    pub(crate) fn write(&self, writer: &mut impl Write, style: &StyleContext) -> io::Result<()> {
        writer.write_all(self.render(style, style.max_width()).as_bytes())
    }

    /// Renders the table. `max_width` is the terminal width; pass `None` for
    /// piped output so nothing is ever truncated. Every line ends in `\n`.
    pub(crate) fn render(&self, style: &StyleContext, max_width: Option<usize>) -> String {
        if self.columns.is_empty() {
            return String::new();
        }
        let mut widths: Vec<usize> = self
            .columns
            .iter()
            .map(|column| display_width(&column.header))
            .collect();
        for row in &self.rows {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = (*width).max(display_width(&cell.text));
            }
        }
        if let Some(limit) = max_width {
            self.fit_to(&mut widths, limit);
        }

        let mut out = String::new();
        if self.columns.iter().any(|column| !column.header.is_empty()) {
            let headers: Vec<Cell> = self
                .columns
                .iter()
                .map(|column| Cell::heading(column.header.to_uppercase()))
                .collect();
            self.render_line(&mut out, style, &widths, &headers);
        }
        for row in &self.rows {
            self.render_line(&mut out, style, &widths, row);
        }
        out
    }

    /// Narrows shrinkable columns, widest first, until the table fits `limit`
    /// or every shrinkable column reached its floor.
    fn fit_to(&self, widths: &mut [usize], limit: usize) {
        let total = self.indent
            + widths.iter().sum::<usize>()
            + COLUMN_GAP.len() * widths.len().saturating_sub(1);
        let mut overflow = total.saturating_sub(limit);
        let floors: Vec<usize> = self
            .columns
            .iter()
            .zip(widths.iter())
            .map(|(column, natural)| {
                if column.shrink == Shrink::None {
                    *natural
                } else {
                    MIN_SHRINK_WIDTH
                        .max(display_width(&column.header))
                        .min(*natural)
                }
            })
            .collect();
        while overflow > 0 {
            let Some(index) = (0..widths.len())
                .filter(|&index| widths[index] > floors[index])
                .max_by_key(|&index| widths[index])
            else {
                break;
            };
            widths[index] -= 1;
            overflow -= 1;
        }
    }

    fn render_line(
        &self,
        out: &mut String,
        style: &StyleContext,
        widths: &[usize],
        cells: &[Cell],
    ) {
        let mut line = " ".repeat(self.indent);
        let last = self.columns.len() - 1;
        for (index, ((column, width), cell)) in
            self.columns.iter().zip(widths).zip(cells).enumerate()
        {
            if index > 0 {
                line.push_str(COLUMN_GAP);
            }
            let text = truncate(&cell.text, *width, column.shrink, style.glyph_ellipsis());
            let padding = " ".repeat(width.saturating_sub(display_width(&text)));
            let styled = paint(style, cell.tone, &close_caller_colors(style, text));
            match column.align {
                Align::Left => {
                    line.push_str(&styled);
                    if index != last {
                        line.push_str(&padding);
                    }
                }
                Align::Right => {
                    line.push_str(&padding);
                    line.push_str(&styled);
                }
            }
        }
        // Padding is plain spaces outside any escape sequence, so trimming
        // never cuts styling.
        out.push_str(line.trim_end_matches(' '));
        out.push('\n');
    }
}

fn paint(style: &StyleContext, tone: Tone, text: &str) -> String {
    match tone {
        Tone::Plain => text.to_string(),
        Tone::Heading => style.heading(text),
        Tone::Muted => style.muted(text),
        Tone::Success => style.success(text),
        Tone::Warning => style.warning(text),
        Tone::Danger => style.danger(text),
        Tone::SchedulerState => style.scheduler_state(text),
        Tone::ServiceStatus => style.service_status(text),
    }
}

/// Truncates `text` to `width` display columns according to `shrink`. A
/// truncated result is never wider than `width`, even when `width` is narrower
/// than the ellipsis itself. Cutting drops any SGR colors in `text`, so a cut
/// can never split an escape sequence or leave a color open.
pub(crate) fn truncate(text: &str, width: usize, shrink: Shrink, ellipsis: &str) -> String {
    if shrink == Shrink::None || display_width(text) <= width {
        return text.to_string();
    }
    if width < ellipsis.width() {
        return take_columns(ellipsis.chars(), width);
    }
    let text = strip_sgr(text);
    let budget = width - ellipsis.width();
    match shrink {
        Shrink::None => text.to_string(),
        Shrink::End => {
            let head = take_columns(text.chars(), budget);
            format!("{head}{ellipsis}")
        }
        Shrink::Middle => {
            let head_budget = budget.div_ceil(2);
            let tail_budget = budget - head_budget;
            let head = take_columns(text.chars(), head_budget);
            let tail: String = take_columns(text.chars().rev(), tail_budget)
                .chars()
                .rev()
                .collect();
            format!("{head}{ellipsis}{tail}")
        }
    }
}

fn take_columns(chars: impl Iterator<Item = char>, budget: usize) -> String {
    let mut taken = String::new();
    let mut used = 0;
    for ch in chars {
        let width = ch.width().unwrap_or(0);
        if used + width > budget {
            break;
        }
        taken.push(ch);
        used += width;
    }
    taken
}

/// SGR reset appended after caller-supplied colors.
const SGR_RESET: &str = "\x1b[0m";

/// Makes `text` safe for one aligned table line: `\n` and `\r` become visible
/// `\\n`/`\\r` escapes, tabs become one space, SGR color sequences
/// (`ESC [ <digits;:> m`) are kept, and every other escape sequence (cursor
/// movement, screen clears, OSC titles and clipboard writes, ...) and C0/C1
/// control character is dropped.
fn sanitize_cell_text(text: &str) -> String {
    if !text.chars().any(char::is_control) {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push(' '),
            '\x1b' => keep_sgr_or_skip_escape(&mut chars, &mut out),
            ch if ch.is_control() => {}
            ch => out.push(ch),
        }
    }
    out
}

/// Consumes one escape sequence after `ESC`, appending it to `out` only when
/// it is an SGR color sequence.
fn keep_sgr_or_skip_escape(chars: &mut std::iter::Peekable<std::str::Chars<'_>>, out: &mut String) {
    match chars.peek().copied() {
        // CSI: parameter bytes, then intermediate bytes, then one final byte.
        Some('[') => {
            chars.next();
            let mut params = String::new();
            let mut sgr_params = true;
            while let Some(&ch) = chars.peek() {
                match ch {
                    '0'..='9' | ';' | ':' => params.push(ch),
                    '\u{20}'..='\u{3f}' => sgr_params = false,
                    '\u{40}'..='\u{7e}' => {
                        chars.next();
                        if sgr_params && ch == 'm' {
                            out.push_str("\x1b[");
                            out.push_str(&params);
                            out.push('m');
                        }
                        return;
                    }
                    // Malformed: drop what was read and keep the next char.
                    _ => return,
                }
                chars.next();
            }
        }
        // OSC, DCS, SOS, PM, APC: string controls ended by BEL or ST (`ESC \`).
        Some(']' | 'P' | 'X' | '^' | '_') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\x07' {
                    break;
                }
                if ch == '\x1b' {
                    if chars.peek() == Some(&'\\') {
                        chars.next();
                    }
                    break;
                }
            }
        }
        // nF escapes such as `ESC ( B`: intermediates, then one final byte.
        Some('\u{20}'..='\u{2f}') => {
            while chars
                .next_if(|ch| ('\u{20}'..='\u{2f}').contains(ch))
                .is_some()
            {}
            chars.next_if(|ch| ('\u{30}'..='\u{7e}').contains(ch));
        }
        // Two-byte escapes such as `ESC 7` or `ESC c`.
        Some('\u{30}'..='\u{7e}') => {
            chars.next();
        }
        _ => {}
    }
}

/// `text` without its SGR sequences. Only valid on sanitized text, where every
/// remaining `ESC` starts an SGR sequence ending in `m`.
fn strip_sgr(text: &str) -> Cow<'_, str> {
    if !text.contains('\x1b') {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('\x1b') {
        out.push_str(&rest[..start]);
        let sequence = &rest[start..];
        rest = sequence.find('m').map_or("", |end| &sequence[end + 1..]);
    }
    out.push_str(rest);
    Cow::Owned(out)
}

/// Display columns of sanitized text; SGR sequences occupy none.
fn display_width(text: &str) -> usize {
    strip_sgr(text).width()
}

/// Caller-supplied SGR colors survive only on color streams, and are closed
/// with a reset so they never bleed into padding or later columns.
fn close_caller_colors(style: &StyleContext, text: String) -> String {
    if !text.contains('\x1b') {
        text
    } else if style.color() {
        format!("{text}{SGR_RESET}")
    } else {
        strip_sgr(&text).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strip_ansi(text: &str) -> String {
        let mut output = String::new();
        let mut chars = text.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '\x1b' && chars.peek() == Some(&'[') {
                chars.next();
                for code in chars.by_ref() {
                    if code.is_ascii_alphabetic() {
                        break;
                    }
                }
                continue;
            }
            output.push(ch);
        }
        output
    }

    fn status_table() -> Table {
        let mut table = Table::new(vec![
            Column::new("service"),
            Column::new("status"),
            Column::new("exit").right(),
            Column::new("log").shrink(Shrink::Middle),
        ])
        .indent(2);
        table.push_row(vec![
            Cell::plain("api"),
            Cell::service_status("ready"),
            Cell::placeholder(),
            Cell::muted("/shared/runs/demo/.hpc-compose/12345/logs/api.log"),
        ]);
        table.push_row(vec![
            Cell::plain("trainer"),
            Cell::service_status("failed"),
            Cell::danger("137"),
            Cell::muted("/shared/runs/demo/.hpc-compose/12345/logs/trainer.log"),
        ]);
        table.push_row(vec![
            Cell::plain("db"),
            Cell::service_status("starting"),
            Cell::plain("0"),
            Cell::scheduler_state("RUNNING"),
        ]);
        table
    }

    #[test]
    fn colored_cells_occupy_exactly_the_columns_of_plain_cells() {
        // Regression for the comfy-table misalignment: ANSI escape bytes must
        // never count toward column width.
        let table = status_table();
        let colored = table.render(&StyleContext::for_test(true, true), None);
        let plain = table.render(&StyleContext::for_test(false, true), None);
        assert!(colored.contains('\x1b'), "colored render must carry ANSI");
        assert!(!plain.contains('\x1b'));
        assert_eq!(strip_ansi(&colored), plain);

        // Every row starts each column at the same display offset as the header.
        let lines: Vec<&str> = plain.lines().collect();
        let header = lines[0];
        let starts: Vec<usize> = ["SERVICE", "STATUS", "LOG"]
            .iter()
            .map(|label| header.find(label).expect("header label"))
            .collect();
        for line in &lines[1..] {
            for start in &starts[1..] {
                assert_eq!(
                    &line[start - 2..*start],
                    "  ",
                    "gap before column: {line:?}"
                );
                assert_ne!(
                    &line[*start..=*start],
                    " ",
                    "cell starts at column: {line:?}"
                );
            }
        }
        assert_eq!(
            plain,
            concat!(
                "  SERVICE  STATUS    EXIT  LOG\n",
                "  api      ready        -  /shared/runs/demo/.hpc-compose/12345/logs/api.log\n",
                "  trainer  failed     137  /shared/runs/demo/.hpc-compose/12345/logs/trainer.log\n",
                "  db       starting     0  RUNNING\n",
            )
        );
    }

    #[test]
    fn right_aligned_numeric_columns_pad_on_the_left() {
        let mut table = Table::new(vec![Column::new("task"), Column::new("elapsed").right()]);
        table.push_row(vec![Cell::plain("0"), Cell::plain("5s")]);
        table.push_row(vec![Cell::plain("10"), Cell::plain("1h2m")]);
        assert_eq!(
            table.render(&StyleContext::plain(), None),
            "TASK  ELAPSED\n0          5s\n10       1h2m\n"
        );
    }

    #[test]
    fn piped_output_never_truncates_and_terminal_width_truncates_paths_in_the_middle() {
        let table = status_table();
        let unbounded = table.render(&StyleContext::plain(), None);
        assert!(unbounded.contains("/shared/runs/demo/.hpc-compose/12345/logs/trainer.log"));

        let narrow = table.render(&StyleContext::plain(), Some(60));
        for line in narrow.lines() {
            assert!(line.width() <= 60, "{line:?} exceeds 60 columns");
        }
        // Head and tail of the path survive; the middle collapses.
        assert!(
            narrow.contains("/shared/runs/de...ogs/trainer.log"),
            "{narrow}"
        );
        assert!(narrow.contains("RUNNING"), "short cells are untouched");

        let unicode = table.render(&StyleContext::for_test(false, true), Some(60));
        assert!(unicode.contains('\u{2026}'), "UTF-8 ellipsis: {unicode}");
        for line in unicode.lines() {
            assert!(line.width() <= 60, "{line:?} exceeds 60 columns");
        }
        // Fixed-width contexts feed `write` the same limit.
        let mut written = Vec::new();
        table
            .write(&mut written, &StyleContext::plain())
            .expect("write table");
        assert_eq!(String::from_utf8(written).expect("utf8"), unbounded);
        let mut written = Vec::new();
        table
            .write(
                &mut written,
                &StyleContext::for_test(false, false).with_fixed_width(60),
            )
            .expect("write narrow table");
        assert_eq!(String::from_utf8(written).expect("utf8"), narrow);
    }

    #[test]
    fn shrinking_stops_at_the_floor_and_never_touches_fixed_columns() {
        let mut table = Table::new(vec![
            Column::new("id"),
            Column::new("reason").shrink(Shrink::End),
        ]);
        table.push_row(vec![
            Cell::plain("12345_7"),
            Cell::plain("scheduler is terminal but the runtime still appears active"),
        ]);
        let rendered = table.render(&StyleContext::plain(), Some(10));
        let row = rendered.lines().nth(1).expect("row");
        assert!(row.starts_with("12345_7  "), "fixed column intact: {row:?}");
        assert_eq!(
            row.trim_start_matches("12345_7  ").width(),
            MIN_SHRINK_WIDTH,
            "shrinkable column stops at its floor: {row:?}"
        );
        assert!(row.ends_with("..."));
    }

    #[test]
    fn wide_characters_align_by_display_width() {
        let mut table = Table::new(vec![Column::new("name"), Column::new("state")]);
        table.push_row(vec![Cell::plain("数据"), Cell::plain("ok")]);
        table.push_row(vec![Cell::plain("db"), Cell::plain("ok")]);
        let rendered = table.render(&StyleContext::plain(), None);
        assert_eq!(rendered, "NAME  STATE\n数据  ok\ndb    ok\n");
    }

    #[test]
    fn headerless_tables_and_short_rows_render_cleanly() {
        let mut table = Table::new(vec![Column::new(""), Column::new("")]).indent(2);
        table.push_row(vec![Cell::plain("batch"), Cell::plain("/x/slurm.out")]);
        table.push_row(vec![Cell::plain("svc")]);
        assert_eq!(
            table.render(&StyleContext::plain(), None),
            "  batch  /x/slurm.out\n  svc\n"
        );
        assert!(
            Table::new(Vec::new())
                .render(&StyleContext::plain(), None)
                .is_empty()
        );
        assert!(Table::new(vec![Column::new("x")]).is_empty());
    }

    #[test]
    fn truncate_modes_preserve_requested_ends() {
        assert_eq!(truncate("abcdefghij", 6, Shrink::End, "..."), "abc...");
        assert_eq!(truncate("abcdefghij", 7, Shrink::Middle, "..."), "ab...ij");
        assert_eq!(
            truncate("abcdefghij", 6, Shrink::Middle, "\u{2026}"),
            "abc\u{2026}ij"
        );
        assert_eq!(truncate("abc", 2, Shrink::None, "..."), "abc");
        assert_eq!(truncate("abc", 5, Shrink::End, "..."), "abc");
    }

    #[test]
    fn truncate_never_exceeds_the_requested_width_even_below_the_ellipsis_width() {
        assert_eq!(truncate("abcdef", 2, Shrink::End, "..."), "..");
        assert_eq!(truncate("abcdef", 1, Shrink::Middle, "..."), ".");
        assert_eq!(truncate("abcdef", 0, Shrink::End, "\u{2026}"), "");
        assert_eq!(
            truncate("abcdef", 1, Shrink::Middle, "\u{2026}"),
            "\u{2026}"
        );

        let texts = [
            "abcdefghijklmnopqrstuvwxyz",
            "/shared/runs/数据/日志/trainer.log",
            "数据数据数据数据数据",
            "\x1b[31mcolored value that keeps going\x1b[0m",
        ];
        for text in texts {
            let text = sanitize_cell_text(text);
            for ellipsis in ["...", "\u{2026}"] {
                for shrink in [Shrink::End, Shrink::Middle] {
                    for width in 0..=40 {
                        let cut = truncate(&text, width, shrink, ellipsis);
                        assert!(
                            display_width(&cut) <= width,
                            "{cut:?} is wider than {width} ({shrink:?}, {ellipsis:?})"
                        );
                        if display_width(&text) > width {
                            assert!(!cut.contains('\x1b'), "cut keeps an escape: {cut:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn line_breaks_tabs_and_control_sequences_never_break_row_alignment() {
        let mut table = Table::new(vec![
            Column::new("variable"),
            Column::new("value"),
            Column::new("source"),
        ]);
        table.push_row(vec![
            Cell::heading("MULTI"),
            Cell::plain("line one\nline two\r\n"),
            Cell::muted("compose .env"),
        ]);
        table.push_row(vec![
            Cell::heading("TABBED"),
            Cell::plain("a\tb"),
            Cell::muted("environment"),
        ]);
        table.push_row(vec![
            Cell::heading("HOSTILE"),
            // Screen clear, OSC 52 clipboard write, BEL, DEL, a C1 control,
            // and a charset designation: none may reach the terminal.
            Cell::plain("\x1b[2J\x1b]52;c;ZGF0YQ==\x07o\x7fk\u{9b}\x07\x1b(B"),
            Cell::muted("cli flag"),
        ]);
        let row = |variable: &str, value: &str, source: &str| {
            format!("{variable:<8}  {value:<22}  {source}\n")
        };
        let expected = [
            row("VARIABLE", "VALUE", "SOURCE"),
            row("MULTI", "line one\\nline two\\r\\n", "compose .env"),
            row("TABBED", "a b", "environment"),
            row("HOSTILE", "ok", "cli flag"),
        ]
        .concat();

        let plain = table.render(&StyleContext::plain(), None);
        assert_eq!(plain, expected);
        let colored = table.render(&StyleContext::for_test(true, true), None);
        assert_eq!(colored.lines().count(), 4, "{colored:?}");
        assert_eq!(strip_ansi(&colored), expected);
        for forbidden in ["\x1b[2J", "\x1b]", "\x07", "\x7f", "\u{9b}", "\x1b("] {
            assert!(
                !colored.contains(forbidden),
                "{forbidden:?} leaked: {colored:?}"
            );
        }
    }

    #[test]
    fn caller_colors_take_no_width_never_bleed_and_vanish_without_color() {
        let mut table = Table::new(vec![Column::new("name"), Column::new("state")]);
        table.push_row(vec![Cell::plain("\x1b[31mred"), Cell::plain("ok")]);
        table.push_row(vec![Cell::plain("green"), Cell::plain("ok")]);

        let plain = table.render(&StyleContext::plain(), None);
        assert_eq!(plain, "NAME   STATE\nred    ok\ngreen  ok\n");

        let colored = table.render(&StyleContext::for_test(true, true), None);
        assert!(
            colored.contains("\x1b[31mred\x1b[0m    ok\n"),
            "caller color is kept and closed before the padding: {colored:?}"
        );
        assert_eq!(strip_ansi(&colored), plain);
    }
}
