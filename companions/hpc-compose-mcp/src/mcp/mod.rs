//! Policy-compiled read-only MCP JSON-RPC 2.0 `stdio` server exposing the 8
//! bounded tools (`fleet`, `status`, `stats`, `compare`, `drift`, `events`,
//! consent-gated `log_window`, and consent-gated deterministic `extract`).

mod cli_runner;
mod descriptors;
mod fs_scope;
mod log_window;
mod protocol;
mod sanitize;
mod scrub;
mod tools;

#[cfg(test)]
mod tests;

pub use crate::process::{DEFAULT_CLI_TIMEOUT, DEFAULT_CLI_TIMEOUT_SECS};
pub use tools::{McpServerConfig, run_stdio_server};
