//! Shared output-format defaults, canonical JSON contract version, and small
//! formatting helpers used across `output` submodules.

use hpc_compose::cli::{OutputFormat, StatsOutputFormat};

/// Canonical version stamped into every versioned CLI JSON output's
/// `schema_version` field. Bump only on a breaking (removal/rename) change;
/// see `docs/src/json-output-stability.md`.
pub(crate) const OUTPUT_SCHEMA_VERSION: u32 = 1;

pub(crate) fn resolve_output_format(format: Option<OutputFormat>) -> OutputFormat {
    format.unwrap_or(OutputFormat::Text)
}

pub(crate) fn resolve_stats_output_format(format: Option<StatsOutputFormat>) -> StatsOutputFormat {
    format.unwrap_or(StatsOutputFormat::Text)
}

pub(crate) fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}
