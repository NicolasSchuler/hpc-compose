//! Spec duration values, shorthand parsing, and Slurm walltime grammar checks.

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::spec_error::SpecError;

/// Regex pattern for duration shorthand strings in JSON Schema.
const SPEC_DURATION_PATTERN: &str =
    r"^(?:[0-9]+h(?:[0-9]+m)?(?:[0-9]+s)?|[0-9]+m(?:[0-9]+s)?|[0-9]+s)$";

/// Non-negative duration in seconds accepted as either an integer (`30`) or a
/// descending, non-duplicate `<n>h<n>m<n>s` string (`"30s"`, `"2m30s"`, `"1h"`).
///
/// Serializes canonically as an integer number of seconds so normalized outputs
/// and JSON consumers receive a uniform numeric value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpecDuration(pub u64);

impl SpecDuration {
    /// Returns the duration in whole seconds.
    #[must_use]
    pub const fn as_seconds(self) -> u64 {
        self.0
    }
}

impl From<u64> for SpecDuration {
    fn from(seconds: u64) -> Self {
        Self(seconds)
    }
}

impl From<SpecDuration> for u64 {
    fn from(duration: SpecDuration) -> Self {
        duration.0
    }
}

impl Serialize for SpecDuration {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawSpecDuration {
    Seconds(u64),
    String(String),
}

impl<'de> Deserialize<'de> for SpecDuration {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match RawSpecDuration::deserialize(deserializer)? {
            RawSpecDuration::Seconds(seconds) => Ok(Self(seconds)),
            RawSpecDuration::String(raw) => parse_spec_duration(&raw)
                .map(Self)
                .map_err(de::Error::custom),
        }
    }
}

impl schemars::JsonSchema for SpecDuration {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("SpecDuration")
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "Duration in seconds as a non-negative integer (e.g. 30) or descending h/m/s string (e.g. '30s', '2m30s', '1h').",
            "anyOf": [
                { "type": "integer", "minimum": 0 },
                { "type": "string", "pattern": SPEC_DURATION_PATTERN }
            ]
        })
    }
}

/// Parses a strict `SpecDuration` string (`"30s"`, `"2m30s"`, `"1h"`, or
/// descending non-duplicate combinations of `h`, `m`, `s`) into seconds using
/// checked arithmetic.
///
/// # Errors
///
/// Returns an error when the input is empty, contains whitespace or invalid
/// units, repeats or reorders units (`"30s1h"`, `"5m5m"`), or overflows `u64`.
pub fn parse_spec_duration(raw: &str) -> Result<u64> {
    if raw.is_empty() {
        bail!("duration must not be empty; use values like 30s, 2m, or 1h30m");
    }
    if raw.bytes().any(|b| b.is_ascii_whitespace()) {
        bail!("duration '{raw}' must not contain whitespace; use values like 30s, 2m, or 1h30m");
    }
    if raw.bytes().all(|b| b.is_ascii_digit()) {
        bail!(
            "duration string '{raw}' must include a unit suffix (h, m, or s) or be written as an unquoted integer"
        );
    }

    let mut total = 0_u64;
    let mut digits = String::new();
    // Strict descending unit rank: h = 3, m = 2, s = 1.
    let mut last_rank = 4_u8;

    for ch in raw.chars() {
        if ch.is_ascii_digit() {
            digits.push(ch);
            continue;
        }
        if digits.is_empty() {
            bail!(
                "invalid duration '{raw}'; expected descending non-duplicate segments like 30s, 2m30s, or 1h"
            );
        }
        let (rank, factor) = match ch {
            'h' => (3_u8, 3_600_u64),
            'm' => (2_u8, 60_u64),
            's' => (1_u8, 1_u64),
            _ => {
                bail!(
                    "unsupported duration unit '{ch}' in '{raw}'; use h, m, or s (for example 30s, 2m, 1h30m)"
                );
            }
        };
        if rank >= last_rank {
            bail!(
                "duration '{raw}' must list units in descending order without duplicates (h, then m, then s)"
            );
        }
        let value = digits
            .parse::<u64>()
            .with_context(|| format!("duration '{raw}' overflows 64-bit integer seconds"))?;
        let segment = value
            .checked_mul(factor)
            .with_context(|| format!("duration '{raw}' overflows 64-bit integer seconds"))?;
        total = total
            .checked_add(segment)
            .with_context(|| format!("duration '{raw}' overflows 64-bit integer seconds"))?;
        digits.clear();
        last_rank = rank;
    }

    if !digits.is_empty() {
        bail!("invalid duration '{raw}'; trailing digits must have a unit suffix (h, m, or s)");
    }

    Ok(total)
}

pub(in super::super) fn parse_duration_seconds(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("duration must not be empty");
    }
    if trimmed.chars().all(|ch| ch.is_ascii_digit()) {
        return trimmed
            .parse::<u64>()
            .context("duration must be a valid integer number of seconds");
    }
    parse_spec_duration(trimmed)
}

/// Validates a Slurm `--time` walltime value against Slurm's documented
/// `sbatch --time` grammar (minutes, MM:SS, HH:MM:SS, D-HH, D-HH:MM,
/// D-HH:MM:SS). Rejects convenience spellings like `1h`/`30m` that `sbatch`
/// does not accept, so they surface at `validate` time rather than dying at
/// submission.
pub(in super::super) fn validate_slurm_time_format(value: Option<&str>, field: &str) -> Result<()> {
    let Some(raw) = value else {
        return Ok(());
    };
    if raw.trim().is_empty() {
        return Err(SpecError::EmptyField {
            field: field.to_string(),
        }
        .into());
    }
    if parse_slurm_time_limit(raw).is_err() {
        return Err(SpecError::InvalidSlurmTime {
            field: field.to_string(),
            value: raw.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Parses a short duration string (`30s`, `2m`, `1h`, or a bare number of
/// seconds) into seconds. Used by CLI flags like `notebook --timeout`.
///
/// # Errors
///
/// Returns an error when the input is empty or uses an unsupported unit.
pub fn parse_short_duration(raw: &str) -> Result<u64> {
    parse_duration_seconds(raw)
}

/// Parses a Slurm-style walltime string into seconds.
///
/// Supports `MM`, `MM:SS`, `HH:MM:SS`, `D-HH`, `D-HH:MM`, and
/// `D-HH:MM:SS`.
///
/// # Errors
///
/// Returns an error when the input is empty or does not match a supported
/// Slurm walltime format.
pub fn parse_slurm_time_limit(input: &str) -> Result<u64> {
    let input = input.trim();
    if input.is_empty() {
        bail!("time limit must not be empty");
    }

    let has_days = input.contains('-');
    let (days, rest) = if let Some((days, rest)) = input.split_once('-') {
        (
            parse_walltime_component(days, "days")?,
            Some(rest.trim().to_string()),
        )
    } else {
        (0, None)
    };
    let rest = rest.as_deref().unwrap_or(input);
    let parts = rest
        .split(':')
        .map(|part| parse_walltime_component(part, "time component"))
        .collect::<Result<Vec<_>>>()?;
    validate_walltime_ranges(&parts, has_days, input)?;
    let seconds = match parts.as_slice() {
        [minutes] => minutes.saturating_mul(60),
        [minutes, seconds] => minutes.saturating_mul(60).saturating_add(*seconds),
        [hours, minutes, seconds] => hours
            .saturating_mul(3_600)
            .saturating_add(minutes.saturating_mul(60))
            .saturating_add(*seconds),
        _ => bail!("unsupported Slurm time limit format '{input}'"),
    };

    if !has_days {
        return Ok(seconds);
    }
    match parts.len() {
        1 => Ok(days
            .saturating_mul(86_400)
            .saturating_add(parts[0].saturating_mul(3_600))),
        2 => Ok(days
            .saturating_mul(86_400)
            .saturating_add(parts[0].saturating_mul(3_600))
            .saturating_add(parts[1].saturating_mul(60))),
        3 => Ok(days.saturating_mul(86_400).saturating_add(seconds)),
        _ => bail!("unsupported Slurm time limit format '{input}'"),
    }
}

fn parse_walltime_component(input: &str, label: &str) -> Result<u64> {
    input
        .parse::<u64>()
        .with_context(|| format!("invalid {label} value '{input}'"))
}

/// Validates the range of each `:`-separated time component.
///
/// The leading component (minutes for bare time-of-day forms, or hours when a
/// `D-` day prefix is present) is left unbounded to match Slurm, which only
/// allows a large value in the most-significant position. Every minutes and
/// seconds field must be 0-59, and when days are present the hours field is
/// bounded to 0-23.
fn validate_walltime_ranges(parts: &[u64], has_days: bool, input: &str) -> Result<()> {
    // Position of fields, from least to most significant, depends on length:
    //   [MM], [MM, SS], [HH, MM, SS]; a leading `D-` shifts HH out of the
    //   unbounded slot because days then carry the unbounded magnitude.
    let bad = match (parts, has_days) {
        // Bare minutes (`MM`) — leading field, unbounded.
        ([_minutes], false) => false,
        // Days plus bare hours (`D-HH`) — hours bounded, days unbounded.
        ([hours], true) => *hours > 23,
        // `MM:SS` — minutes leading and unbounded, seconds bounded.
        ([_minutes, seconds], false) => *seconds > 59,
        // `D-HH:MM` — hours and minutes bounded, days unbounded.
        ([hours, minutes], true) => *hours > 23 || *minutes > 59,
        // `HH:MM:SS` — hours leading and unbounded, minutes/seconds bounded.
        ([_hours, minutes, seconds], false) => *minutes > 59 || *seconds > 59,
        // `D-HH:MM:SS` — hours/minutes/seconds bounded, days unbounded.
        ([hours, minutes, seconds], true) => *hours > 23 || *minutes > 59 || *seconds > 59,
        _ => false,
    };
    if bad {
        bail!(
            "minutes and seconds must be 0-59 (and hours 0-23 with a day prefix) in time limit '{input}'"
        );
    }
    Ok(())
}
