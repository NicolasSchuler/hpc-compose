//! Shared pretty-JSON serialization helper for `--format json` commands.

use anyhow::{Context, Result};
use serde::Serialize;

/// Serializes a command output value using the stable human-readable JSON
/// formatting shared by every `--format json` handler.
pub(crate) fn to_pretty_json<T: Serialize>(value: &T) -> Result<String> {
    serde_json::to_string_pretty(value).context("failed to serialize JSON output")
}
