//! Local wall-clock minute resolution (`localtime_r`) and quiet-hours window
//! evaluation for notification deferral.

#[cfg(unix)]
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::QuietHoursConfig;

pub(super) fn parse_hhmm(s: &str) -> Option<u16> {
    let (h, m) = s.split_once(':')?;
    let hh: u16 = h.parse().ok()?;
    let mm: u16 = m.parse().ok()?;
    (hh < 24 && mm < 60).then_some(hh * 60 + mm)
}

#[cfg(all(unix, target_env = "musl"))]
type TimeT = i64;
#[cfg(all(unix, not(target_env = "musl")))]
type TimeT = std::ffi::c_long;

#[cfg(unix)]
#[repr(C)]
struct Tm {
    tm_sec: std::ffi::c_int,
    tm_min: std::ffi::c_int,
    tm_hour: std::ffi::c_int,
    tm_mday: std::ffi::c_int,
    tm_mon: std::ffi::c_int,
    tm_year: std::ffi::c_int,
    tm_wday: std::ffi::c_int,
    tm_yday: std::ffi::c_int,
    tm_isdst: std::ffi::c_int,
    tm_gmtoff: std::ffi::c_long,
    tm_zone: *const std::ffi::c_char,
    _pad: [usize; 4],
}

#[cfg(unix)]
unsafe extern "C" {
    fn localtime_r(timep: *const TimeT, result: *mut Tm) -> *mut Tm;
}

#[cfg(unix)]
pub(super) fn local_minute_of_day_at(unix_secs: i64) -> Option<u16> {
    let time_val = TimeT::try_from(unix_secs).ok()?;
    let mut out = std::mem::MaybeUninit::<Tm>::zeroed();
    // SAFETY: `time_val` points to a valid `TimeT` and `out` is a properly
    // aligned, zeroed buffer matching POSIX `struct tm` plus BSD/glibc
    // extensions with trailing slack. `localtime_r` is thread-safe and writes
    // into `out`, returning null on error.
    let ptr = unsafe { localtime_r(&time_val, out.as_mut_ptr()) };
    if ptr.is_null() {
        return None;
    }
    // SAFETY: `localtime_r` succeeded (non-null), so the `struct tm` fields
    // read below are initialized.
    let tm = unsafe { out.assume_init() };
    let hh = u16::try_from(tm.tm_hour).ok()?;
    let mm = u16::try_from(tm.tm_min).ok()?;
    (hh < 24 && mm < 60).then_some(hh * 60 + mm)
}

/// Local wall-clock minute of day (`0..1440`) resolved in-process via POSIX
/// `localtime_r` without spawning a subprocess; `None` when unavailable.
#[must_use]
pub fn local_minute_of_day() -> Option<u16> {
    #[cfg(unix)]
    {
        let secs = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
        let unix_secs = i64::try_from(secs).ok()?;
        local_minute_of_day_at(unix_secs)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// Returns the earliest Unix timestamp strictly after `now_unix` when
/// `quiet_hours` will end, or `None` if `minute_of_day` is not currently quiet.
pub(super) fn quiet_hours_end_unix(
    cfg: &QuietHoursConfig,
    minute_of_day: u16,
    now_unix: u64,
) -> Option<u64> {
    if !is_quiet_minute(cfg, minute_of_day) {
        return None;
    }
    let end = parse_hhmm(&cfg.end)?;
    let delta_minutes = if minute_of_day < end {
        u64::from(end - minute_of_day)
    } else {
        u64::from(24 * 60 - minute_of_day + end)
    };
    let current_minute_start = (now_unix / 60) * 60;
    let release = current_minute_start
        .saturating_add(delta_minutes.saturating_mul(60))
        .saturating_add(1);
    Some(release.max(now_unix.saturating_add(1)))
}

/// Evaluates whether local minute-of-day `hh * 60 + mm` falls within `quiet_hours`.
#[must_use]
pub fn is_quiet_minute(cfg: &QuietHoursConfig, minute_of_day: u16) -> bool {
    if !cfg.enabled {
        return false;
    }
    let (Some(start), Some(end)) = (parse_hhmm(&cfg.start), parse_hhmm(&cfg.end)) else {
        return false;
    };
    if start <= end {
        minute_of_day >= start && minute_of_day < end
    } else {
        minute_of_day >= start || minute_of_day < end
    }
}
