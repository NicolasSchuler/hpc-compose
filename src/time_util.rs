//! Shared time helpers and duration constants.

use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) const SECONDS_PER_HOUR: u64 = 60 * 60;
pub(crate) const SECONDS_PER_DAY: u64 = 24 * SECONDS_PER_HOUR;

pub(crate) fn system_time_to_unix(value: SystemTime) -> Option<u64> {
    value
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|duration| duration.as_secs())
}

pub(crate) fn unix_timestamp_now() -> u64 {
    system_time_to_unix(SystemTime::now()).unwrap_or(0)
}

pub(crate) fn unix_timestamp_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

pub(crate) fn unix_timestamp_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

/// Formats a duration for human-readable summaries with its two most
/// significant units: `45s`, `29m 18s` (`29m` on a whole minute), `1h 38m`
/// (`2h` on a whole hour; seconds are dropped from one hour on), and `2d 03h`
/// (`2d` on a whole day; minutes are dropped from one day on). When two units
/// are printed the minor one is padded to two digits (`1m 05s`, `1h 05m`,
/// `2d 03h`), as the HTML report and the menu bar companion print it; a
/// single unit is never padded (`5s`, `5m`).
pub fn format_duration_human(seconds: u64) -> String {
    if seconds < 60 {
        return format!("{seconds}s");
    }
    let (major, minor, major_unit, minor_unit) = if seconds < SECONDS_PER_HOUR {
        (seconds / 60, seconds % 60, "m", "s")
    } else if seconds < SECONDS_PER_DAY {
        (
            seconds / SECONDS_PER_HOUR,
            (seconds % SECONDS_PER_HOUR) / 60,
            "h",
            "m",
        )
    } else {
        (
            seconds / SECONDS_PER_DAY,
            (seconds % SECONDS_PER_DAY) / SECONDS_PER_HOUR,
            "d",
            "h",
        )
    };
    if minor == 0 {
        format!("{major}{major_unit}")
    } else {
        format!("{major}{major_unit} {minor:02}{minor_unit}")
    }
}

/// Formats an amount of GPU time (GPU count × seconds) in its natural unit:
/// `45 GPU-s` below one minute, `42 GPU-min` (whole minutes) below one hour,
/// and `2.5 GPU-h` from there on (one decimal, dropped when it is 0:
/// `12 GPU-h`). Values are rounded to the nearest step of the unit and move
/// up a unit when rounding reaches it (`59.6` s is `1 GPU-min`). Non-finite
/// and negative input yields `—`.
pub(crate) fn format_gpu_time(gpu_seconds: f64) -> String {
    if !gpu_seconds.is_finite() || gpu_seconds < 0.0 {
        return "—".to_string();
    }
    // Only negative zero is left with a sign; it must not print as `-0`.
    let gpu_seconds = gpu_seconds.abs();
    let seconds = gpu_seconds.round();
    if seconds < 60.0 {
        return format!("{seconds:.0} GPU-s");
    }
    let minutes = (gpu_seconds / 60.0).round().max(1.0);
    if minutes < 60.0 {
        return format!("{minutes:.0} GPU-min");
    }
    let tenths_of_an_hour = (gpu_seconds / 360.0).round();
    let hours = tenths_of_an_hour / 10.0;
    if tenths_of_an_hour % 10.0 == 0.0 {
        format!("{hours:.0} GPU-h")
    } else {
        format!("{hours:.1} GPU-h")
    }
}

fn is_leap_year(year: i64) -> bool {
    (year.rem_euclid(4) == 0 && year.rem_euclid(100) != 0) || year.rem_euclid(400) == 0
}

fn days_in_month(year: i64, month: u32) -> Option<u32> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => Some(if is_leap_year(year) { 29 } else { 28 }),
        _ => None,
    }
}

/// Parses a UTC RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SSZ` or with fractional
/// seconds) into Unix epoch seconds without external date crates.
pub(crate) fn parse_rfc3339_utc_unix(input: &str) -> Option<u64> {
    let trimmed = input.trim();
    let trimmed = trimmed.strip_suffix('Z').unwrap_or(trimmed);
    let (date_part, time_part) = trimmed
        .split_once('T')
        .or_else(|| trimmed.split_once(' '))?;
    let mut date_iter = date_part.split('-');
    let year_str = date_iter.next()?;
    let month_str = date_iter.next()?;
    let day_str = date_iter.next()?;
    if date_iter.next().is_some()
        || year_str.is_empty()
        || month_str.is_empty()
        || day_str.is_empty()
        || !year_str.bytes().all(|b| b.is_ascii_digit())
        || !month_str.bytes().all(|b| b.is_ascii_digit())
        || !day_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let year: i64 = year_str.parse().ok()?;
    let month: u32 = month_str.parse().ok()?;
    let day: u32 = day_str.parse().ok()?;
    let max_day = days_in_month(year, month)?;
    if !(1..=max_day).contains(&day) {
        return None;
    }

    let (time_no_frac, frac_opt) = match time_part.split_once('.') {
        Some((hms, frac)) => (hms, Some(frac)),
        None => (time_part, None),
    };
    if let Some(frac) = frac_opt
        && (frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let mut time_iter = time_no_frac.split(':');
    let hour_str = time_iter.next()?;
    let minute_str = time_iter.next()?;
    let second_str = time_iter.next()?;
    if time_iter.next().is_some()
        || hour_str.is_empty()
        || minute_str.is_empty()
        || second_str.is_empty()
        || !hour_str.bytes().all(|b| b.is_ascii_digit())
        || !minute_str.bytes().all(|b| b.is_ascii_digit())
        || !second_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let hour: u64 = hour_str.parse().ok()?;
    let minute: u64 = minute_str.parse().ok()?;
    let second: u64 = second_str.parse().ok()?;
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }

    // Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + u64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    if days < 0 {
        return None;
    }
    let seconds = (days as u64)
        .checked_mul(SECONDS_PER_DAY)?
        .checked_add(hour * SECONDS_PER_HOUR + minute * 60 + second)?;
    Some(seconds)
}

/// Formats Unix epoch seconds into UTC `("YYYY-MM-DD", "HH:MM:SS")` strings
/// without external date crates.
#[must_use]
pub(crate) fn utc_date_and_clock(unix_secs: u64) -> (String, String) {
    let days = (unix_secs / SECONDS_PER_DAY) as i64;
    let rem = unix_secs % SECONDS_PER_DAY;
    let hour = rem / SECONDS_PER_HOUR;
    let minute = (rem % SECONDS_PER_HOUR) / 60;
    let second = rem % 60;

    // Howard Hinnant's civil-from-days algorithm (inverse of civil-to-days).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);

    (
        format!("{year:04}-{month:02}-{day:02}"),
        format!("{hour:02}:{minute:02}:{second:02}"),
    )
}

/// Formats Unix epoch seconds as a UTC RFC 3339 timestamp
/// (`YYYY-MM-DDTHH:MM:SSZ`) without external date crates.
#[must_use]
pub(crate) fn format_unix_rfc3339_utc(unix_secs: u64) -> String {
    let (date, clock) = utc_date_and_clock(unix_secs);
    format!("{date}T{clock}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_duration_human_keeps_the_two_most_significant_units() {
        assert_eq!(format_duration_human(0), "0s");
        assert_eq!(format_duration_human(5), "5s");
        assert_eq!(format_duration_human(45), "45s");
        assert_eq!(format_duration_human(59), "59s");
        assert_eq!(format_duration_human(60), "1m");
        assert_eq!(format_duration_human(65), "1m 05s");
        assert_eq!(format_duration_human(300), "5m");
        assert_eq!(format_duration_human(372), "6m 12s");
        assert_eq!(format_duration_human(1_740), "29m");
        assert_eq!(format_duration_human(1_758), "29m 18s");
        assert_eq!(format_duration_human(3_599), "59m 59s");
        assert_eq!(format_duration_human(3_600), "1h");
        assert_eq!(format_duration_human(3_900), "1h 05m");
        assert_eq!(format_duration_human(5_916), "1h 38m");
        assert_eq!(format_duration_human(7_259), "2h");
        assert_eq!(format_duration_human(86_399), "23h 59m");
        assert_eq!(format_duration_human(86_400), "1d");
        assert_eq!(format_duration_human(183_600), "2d 03h");
        assert_eq!(format_duration_human(187_199), "2d 03h");
        assert_eq!(format_duration_human(172_859), "2d");
        assert_eq!(format_duration_human(950_400), "11d");
        assert_eq!(format_duration_human(993_600), "11d 12h");
    }

    #[test]
    fn format_duration_human_pads_the_minor_unit_only_when_two_units_are_printed() {
        for (seconds, expected) in [
            (1, "1s"),
            (9, "9s"),
            (61, "1m 01s"),
            (69, "1m 09s"),
            (70, "1m 10s"),
            (540, "9m"),
            (3_660, "1h 01m"),
            (4_140, "1h 09m"),
            (4_200, "1h 10m"),
            (32_400, "9h"),
            (90_000, "1d 01h"),
            (118_800, "1d 09h"),
            (122_400, "1d 10h"),
            (777_600, "9d"),
        ] {
            assert_eq!(format_duration_human(seconds), expected, "{seconds}s");
        }
    }

    #[test]
    fn format_gpu_time_picks_seconds_minutes_or_hours() {
        assert_eq!(format_gpu_time(0.0), "0 GPU-s");
        assert_eq!(format_gpu_time(-0.0), "0 GPU-s");
        assert_eq!(format_gpu_time(45.0), "45 GPU-s");
        assert_eq!(format_gpu_time(59.4), "59 GPU-s");
        // Rounding that reaches the next unit moves up to it.
        assert_eq!(format_gpu_time(59.6), "1 GPU-min");
        assert_eq!(format_gpu_time(60.0), "1 GPU-min");
        assert_eq!(format_gpu_time(89.0), "1 GPU-min");
        assert_eq!(format_gpu_time(2_520.0), "42 GPU-min");
        assert_eq!(format_gpu_time(3_569.0), "59 GPU-min");
        assert_eq!(format_gpu_time(3_570.0), "1 GPU-h");
        assert_eq!(format_gpu_time(3_600.0), "1 GPU-h");
        assert_eq!(format_gpu_time(9_000.0), "2.5 GPU-h");
        assert_eq!(format_gpu_time(43_200.0), "12 GPU-h");
        assert_eq!(format_gpu_time(43_300.0), "12 GPU-h");
        assert_eq!(format_gpu_time(43_560.0), "12.1 GPU-h");
        assert_eq!(format_gpu_time(1_000_000.0), "277.8 GPU-h");
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0] {
            assert_eq!(format_gpu_time(invalid), "—");
        }
    }

    #[test]
    fn parse_rfc3339_utc_unix_validates_calendar_dates_and_fractional_digits() {
        assert_eq!(parse_rfc3339_utc_unix("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_rfc3339_utc_unix("2024-02-29T12:34:56.789Z"),
            parse_rfc3339_utc_unix("2024-02-29T12:34:56Z")
        );
        assert!(parse_rfc3339_utc_unix("2000-02-29T00:00:00Z").is_some());
        assert!(parse_rfc3339_utc_unix("2026-04-10T12:34:56").is_some());

        for invalid in [
            "2026-02-29T12:00:00Z",
            "2026-02-31T12:00:00Z",
            "2100-02-29T12:00:00Z",
            "2026-04-31T12:00:00Z",
            "2026-13-01T12:00:00Z",
            "2026-00-10T12:00:00Z",
            "2026-01-00T12:00:00Z",
            "2026-04-10T12:34:56.500+02:00",
            "2026-04-10T12:34:56.500-05:00",
            "2026-04-10T12:34:56+02:00",
            "2026-04-10T12:34:56.",
            "2026-04-10T12:34:56.12.34Z",
            "2026-04-10T12:34:56ZZ",
            "2026-04-10T24:00:00Z",
            "2026-04-10T12:60:00Z",
            "1969-12-31T23:59:59Z",
        ] {
            assert_eq!(
                parse_rfc3339_utc_unix(invalid),
                None,
                "timestamp {invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn format_unix_rfc3339_utc_round_trips_with_parser() {
        for (unix, expected) in [
            (0_u64, "1970-01-01T00:00:00Z"),
            (951_782_400_u64, "2000-02-29T00:00:00Z"),
            (1_709_164_800_u64, "2024-02-29T00:00:00Z"),
            (1_765_814_400_u64, "2025-12-15T16:00:00Z"),
        ] {
            let formatted = format_unix_rfc3339_utc(unix);
            assert_eq!(formatted, expected);
            assert_eq!(parse_rfc3339_utc_unix(&formatted), Some(unix));
        }
    }

    #[test]
    fn utc_date_and_clock_formats_date_and_hms_components() {
        assert_eq!(
            utc_date_and_clock(0),
            ("1970-01-01".to_string(), "00:00:00".to_string())
        );
        assert_eq!(
            utc_date_and_clock(1_765_100_000),
            ("2025-12-07".to_string(), "09:33:20".to_string())
        );
        assert_eq!(
            utc_date_and_clock(1_709_251_199),
            ("2024-02-29".to_string(), "23:59:59".to_string())
        );
    }
}
