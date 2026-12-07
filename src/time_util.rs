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

/// Parses a UTC RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SSZ` or with fractional
/// seconds) into Unix epoch seconds without external date crates.
pub(crate) fn parse_rfc3339_utc_unix(input: &str) -> Option<u64> {
    let trimmed = input.trim();
    let trimmed = trimmed.strip_suffix('Z').unwrap_or(trimmed);
    let (date_part, time_part) = trimmed
        .split_once('T')
        .or_else(|| trimmed.split_once(' '))?;
    let mut date_iter = date_part.split('-');
    let year: i64 = date_iter.next()?.parse().ok()?;
    let month: u32 = date_iter.next()?.parse().ok()?;
    let day: u32 = date_iter.next()?.parse().ok()?;
    if date_iter.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    let time_no_frac = time_part.split('.').next()?;
    let mut time_iter = time_no_frac.split(':');
    let hour: u64 = time_iter.next()?.parse().ok()?;
    let minute: u64 = time_iter.next()?.parse().ok()?;
    let second: u64 = time_iter.next()?.parse().ok()?;
    if time_iter.next().is_some() || hour > 23 || minute > 59 || second > 60 {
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
