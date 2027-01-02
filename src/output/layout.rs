//! Shared visual layout primitives for human-readable command output.
//!
//! Every text report is built from the same few shapes so commands read
//! consistently: a one-line verdict, blank-line-separated section headings,
//! aligned `key:  value` blocks, borderless tables (see [`super::table`]), and
//! a single placeholder for missing values.

use std::borrow::Cow;
use std::fmt::Display;
use std::io::{self, Write};

use hpc_compose::term::StyleContext;
use unicode_width::UnicodeWidthStr;

/// Display placeholder for an absent value.
pub(crate) const PLACEHOLDER: &str = "-";

/// Strips ANSI CSI escape sequences (`ESC [ ... final-byte`) from `text`.
///
/// Borrows `text` without allocating when it contains no escape bytes.
pub(crate) fn strip_ansi_escapes(text: &str) -> Cow<'_, str> {
    if !text.contains('\x1b') {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    Cow::Owned(out)
}

/// Normalizes inline text to a single safe line by stripping ANSI CSI escape
/// sequences, collapsing newlines and tabs to spaces, and dropping other
/// control characters.
pub(crate) fn sanitize_inline(text: &str) -> String {
    let stripped = strip_ansi_escapes(text);
    let mut out = String::with_capacity(stripped.len());
    for ch in stripped.chars() {
        if matches!(ch, '\n' | '\r' | '\t') {
            out.push(' ');
        } else if !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

/// Magnitude-adapted decimal formatting for metrics: `>= 100` uses one decimal,
/// `>= 10` or exact zero uses two decimals, and smaller non-zero values use
/// three decimals.
pub(crate) fn format_compact_number(value: f64) -> String {
    let abs = value.abs();
    if abs >= 100.0 {
        format!("{value:.1}")
    } else if abs >= 10.0 || abs == 0.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.3}")
    }
}

/// Formats resource-hour totals or ceilings (e.g. `GPU-h`, `CPU-h`) with
/// consistent magnitude-adapted precision and non-finite/negative guards.
pub(crate) fn format_resource_hours(hours: f64, unit: &str) -> String {
    if !hours.is_finite() || hours < 0.0 {
        return PLACEHOLDER.to_string();
    }
    let abs = hours.abs();
    if abs == 0.0 {
        format!("0.0 {unit}")
    } else if abs < 0.01 {
        format!("<0.01 {unit}")
    } else if abs < 0.1 {
        format!("{abs:.2} {unit}")
    } else if abs < 100.0 {
        format!("{abs:.1} {unit}")
    } else {
        format!("{abs:.0} {unit}")
    }
}

/// Formats a single CSV cell wrapped in RFC-4180 double quotes.
pub(crate) fn csv_field_quoted(value: &str) -> String {
    let escaped = value.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

/// Formats a single CSV cell using minimal RFC-4180 quoting (quotes only when
/// commas, double quotes, or line breaks are present).
pub(crate) fn csv_field_minimal(value: &str) -> String {
    if value.contains([',', '"', '\n', '\r']) {
        csv_field_quoted(value)
    } else {
        value.to_string()
    }
}

/// Joins CSV cells using minimal RFC-4180 quoting.
pub(crate) fn csv_row_minimal(fields: &[String]) -> String {
    fields
        .iter()
        .map(|field| csv_field_minimal(field))
        .collect::<Vec<_>>()
        .join(",")
}

/// Sanitizes and escapes text for safe embedding inside a GitHub-Flavored
/// Markdown table cell: normalizes whitespace/newlines, drops control chars,
/// and escapes `\`, `|`, `<`, and `>`.
pub(crate) fn escape_md_cell(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' | '\r' | '\t' => out.push(' '),
            c if c.is_control() => {}
            '\\' => out.push_str("\\\\"),
            '|' => out.push_str("\\|"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Writes the job verdict line, e.g. `Job 12345  ✗ FAILED  (sacct)  attempt 2`.
///
/// The state is colored by its scheduler classification and preceded by the
/// matching glyph; the source and suffix are muted context.
pub(crate) fn write_verdict_line(
    writer: &mut impl Write,
    style: &StyleContext,
    job_id: &str,
    state: &str,
    source: Option<&str>,
    suffix: Option<&str>,
) -> io::Result<()> {
    let mut line = format!("{} {}  ", style.heading("Job"), style.heading(job_id));
    if let Some(glyph) = style.scheduler_state_glyph(state) {
        line.push_str(&glyph);
        line.push(' ');
    }
    line.push_str(&style.scheduler_state(if state.is_empty() { "unknown" } else { state }));
    if let Some(source) = source.filter(|source| !source.is_empty()) {
        line.push_str("  ");
        line.push_str(&style.muted(&format!("({source})")));
    }
    if let Some(suffix) = suffix.filter(|suffix| !suffix.is_empty()) {
        line.push_str("  ");
        line.push_str(&style.muted(suffix));
    }
    writeln!(writer, "{line}")
}

/// Writes a blank separator line followed by a bold `Title:` heading.
pub(crate) fn write_section(
    writer: &mut impl Write,
    style: &StyleContext,
    title: &str,
) -> io::Result<()> {
    writeln!(writer)?;
    writeln!(writer, "{}", style.heading(&format!("{title}:")))
}

/// Writes aligned `key:  value` rows. Keys are muted and the value column
/// starts two spaces after the longest `key:`. Multi-line values continue at
/// the value column.
pub(crate) fn write_kv_block<K, V>(
    writer: &mut impl Write,
    style: &StyleContext,
    indent: usize,
    pairs: &[(K, V)],
) -> io::Result<()>
where
    K: AsRef<str>,
    V: AsRef<str>,
{
    let key_width = pairs
        .iter()
        .map(|(key, _)| key.as_ref().width())
        .max()
        .unwrap_or(0);
    let continuation = " ".repeat(indent + key_width + 3);
    for (key, value) in pairs {
        let key = key.as_ref();
        let padding = " ".repeat(key_width - key.width());
        let mut lines = value.as_ref().split('\n');
        let first = lines.next().unwrap_or_default();
        let line = format!(
            "{:indent$}{}{padding}  {first}",
            "",
            style.muted(&format!("{key}:"))
        );
        writeln!(writer, "{}", line.trim_end_matches(' '))?;
        for rest in lines {
            writeln!(writer, "{continuation}{rest}")?;
        }
    }
    Ok(())
}

/// Writes a muted, lower-case empty-state sentence such as `no tracked jobs`.
pub(crate) fn write_empty_state(
    writer: &mut impl Write,
    style: &StyleContext,
    indent: usize,
    message: &str,
) -> io::Result<()> {
    writeln!(writer, "{:indent$}{}", "", style.muted(message))
}

/// `Some(value)` rendered with `Display`, otherwise [`PLACEHOLDER`].
pub(crate) fn value_or_placeholder<T: Display>(value: Option<T>) -> String {
    value.map_or_else(|| PLACEHOLDER.to_string(), |value| value.to_string())
}

/// Two-decimal fixed-point rendering for human text (`0.13`).
pub(crate) fn format_decimal(value: f64) -> String {
    format!("{value:.2}")
}

/// Relative age such as `42s ago`, `3m ago`, `2h ago`, `5d ago`.
pub(crate) fn format_age_seconds(seconds: u64) -> String {
    match seconds {
        0..=59 => format!("{seconds}s ago"),
        60..=3599 => format!("{}m ago", seconds / 60),
        3600..=86_399 => format!("{}h ago", seconds / 3600),
        _ => format!("{}d ago", seconds / 86_400),
    }
}

/// `YYYY-MM-DD HH:MM:SS UTC` for a Unix timestamp.
pub(crate) fn format_timestamp_utc(unix_secs: u64) -> String {
    let days = unix_secs / 86_400;
    let seconds_of_day = unix_secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02} UTC",
        seconds_of_day / 3600,
        (seconds_of_day % 3600) / 60,
        seconds_of_day % 60
    )
}

/// Readable timestamp with a relative age, e.g.
/// `2026-04-06 10:00:00 UTC (3h ago)`. Never shows bare Unix seconds.
pub(crate) fn format_human_timestamp(unix_secs: u64) -> String {
    format_human_timestamp_at(unix_secs, crate::time_util::unix_timestamp_now())
}

/// [`format_human_timestamp`] against an explicit "now" (for tests).
pub(crate) fn format_human_timestamp_at(unix_secs: u64, now: u64) -> String {
    let absolute = format_timestamp_utc(unix_secs);
    if now >= unix_secs {
        format!("{absolute} ({})", format_age_seconds(now - unix_secs))
    } else {
        absolute
    }
}

/// Converts days since 1970-01-01 to a proleptic Gregorian `(year, month,
/// day)` (Howard Hinnant's `civil_from_days`, restricted to non-negative day
/// counts).
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(action: impl FnOnce(&mut Vec<u8>) -> io::Result<()>) -> String {
        let mut out = Vec::new();
        action(&mut out).expect("write");
        String::from_utf8(out).expect("utf8")
    }

    #[test]
    fn verdict_line_carries_glyph_state_source_and_suffix() {
        let unicode = StyleContext::for_test(false, true);
        assert_eq!(
            render(|w| write_verdict_line(
                w,
                &unicode,
                "12345",
                "FAILED",
                Some("sacct"),
                Some("attempt 2")
            )),
            "Job 12345  \u{2717} FAILED  (sacct)  attempt 2\n"
        );
        let ascii = StyleContext::plain();
        assert_eq!(
            render(|w| write_verdict_line(w, &ascii, "7", "RUNNING", Some("squeue"), None)),
            "Job 7  * RUNNING  (squeue)\n"
        );
        // Unknown pseudo states carry no glyph and empty states read as unknown.
        assert_eq!(
            render(|w| write_verdict_line(w, &ascii, "7", "", None, Some(""))),
            "Job 7  unknown\n"
        );
        let colored = render(|w| {
            write_verdict_line(
                w,
                &StyleContext::for_test(true, true),
                "7",
                "COMPLETED",
                Some("sacct"),
                None,
            )
        });
        assert!(colored.contains("\u{1b}[36mCOMPLETED"), "{colored:?}");
    }

    #[test]
    fn kv_blocks_align_values_two_spaces_after_the_longest_key() {
        let rendered = render(|w| {
            write_kv_block(
                w,
                &StyleContext::plain(),
                2,
                &[
                    ("script", "/work/bench/hpc-compose.sbatch"),
                    ("logs", "/work/bench/.hpc-compose/12345/logs"),
                    ("note", "first\nsecond"),
                    ("empty", ""),
                ],
            )
        });
        assert_eq!(
            rendered,
            concat!(
                "  script:  /work/bench/hpc-compose.sbatch\n",
                "  logs:    /work/bench/.hpc-compose/12345/logs\n",
                "  note:    first\n",
                "           second\n",
                "  empty:\n",
            )
        );
        let colored =
            render(|w| write_kv_block(w, &StyleContext::for_test(true, false), 0, &[("k", "v")]));
        assert_eq!(colored, "\u{1b}[2mk:\u{1b}[0m  v\n");
    }

    #[test]
    fn sections_and_empty_states_are_consistent() {
        assert_eq!(
            render(|w| write_section(w, &StyleContext::plain(), "Services")),
            "\nServices:\n"
        );
        assert_eq!(
            render(|w| write_empty_state(w, &StyleContext::plain(), 2, "no tracked jobs")),
            "  no tracked jobs\n"
        );
    }

    #[test]
    fn timestamps_render_as_utc_dates_with_relative_age() {
        assert_eq!(format_timestamp_utc(0), "1970-01-01 00:00:00 UTC");
        assert_eq!(format_timestamp_utc(951_782_400), "2000-02-29 00:00:00 UTC");
        assert_eq!(
            format_timestamp_utc(1_774_000_000),
            "2026-03-20 09:46:40 UTC"
        );
        assert_eq!(
            format_timestamp_utc(4_102_444_799),
            "2099-12-31 23:59:59 UTC"
        );
        assert_eq!(
            format_human_timestamp_at(1_774_000_000, 1_774_000_000 + 7_200),
            "2026-03-20 09:46:40 UTC (2h ago)"
        );
        // Future timestamps (clock skew) omit the age rather than go negative.
        assert_eq!(
            format_human_timestamp_at(1_774_000_000, 1_000),
            "2026-03-20 09:46:40 UTC"
        );
        assert!(format_human_timestamp(0).starts_with("1970-01-01 00:00:00 UTC ("));
    }

    #[test]
    fn value_formatters_cover_placeholder_and_precision() {
        assert_eq!(value_or_placeholder(Some(3)), "3");
        assert_eq!(value_or_placeholder::<u32>(None), "-");
        assert_eq!(format_decimal(0.133_333), "0.13");
        assert_eq!(format_decimal(2.0), "2.00");
        assert_eq!(format_compact_number(120.44), "120.4");
        assert_eq!(format_compact_number(42.0), "42.00");
        assert_eq!(format_compact_number(0.0), "0.00");
        assert_eq!(format_compact_number(0.688), "0.688");
        assert_eq!(sanitize_inline("a\tb\nc\r\x07d"), "a b c d");
        assert_eq!(format_resource_hours(f64::NAN, "GPU-h"), "-");
        assert_eq!(format_resource_hours(-1.0, "GPU-h"), "-");
        assert_eq!(format_resource_hours(0.005, "GPU-h"), "<0.01 GPU-h");
        assert_eq!(format_resource_hours(0.05, "GPU-h"), "0.05 GPU-h");
        assert_eq!(format_resource_hours(1.0, "GPU-h"), "1.0 GPU-h");
        assert_eq!(format_resource_hours(92.25, "GPU-h"), "92.2 GPU-h");
        assert_eq!(format_resource_hours(120.4, "GPU-h"), "120 GPU-h");
        assert_eq!(csv_field_quoted("a\"b"), "\"a\"\"b\"");
        assert_eq!(csv_field_minimal("plain"), "plain");
        assert_eq!(csv_field_minimal("a,b"), "\"a,b\"");
        assert_eq!(
            strip_ansi_escapes("\x1b[31mred\x1b[0m \x1b[2Kplain"),
            "red plain"
        );
        assert!(matches!(
            strip_ansi_escapes("plain"),
            Cow::Borrowed("plain")
        ));
    }
}
