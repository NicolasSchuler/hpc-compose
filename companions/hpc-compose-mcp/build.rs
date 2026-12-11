//! Compile-time mechanical policy compiler for `hpc-compose-mcp`.
//!
//! Verifies that EVERY `hpc-compose` CLI command path wrapped by the 8 read-only
//! MCP tools has `authorization_tier == "automatic-read-only"` in
//! `docs/src/agent-command-policy.json`. Any drift toward a mutating tier fails
//! compilation immediately.

use std::fs;
use std::path::Path;

use serde_json::Value;

const POLICY_REL: &str = "../../docs/src/agent-command-policy.json";

/// Exact CLI subcommands mapped to `fleet`, `status`, `stats`, `compare`,
/// `drift`, `events`, and local `doctor phases` verification (`log_window`
/// and `extract` read local bounded files).
const MAPPED_CLI_PATHS: &[&str] = &[
    "jobs list",
    "status",
    "stats",
    "diff",
    "events",
    "doctor phases",
];

fn main() {
    println!("cargo:rerun-if-changed={POLICY_REL}");
    let raw = fs::read_to_string(Path::new(POLICY_REL))
        .expect("failed to read ../../docs/src/agent-command-policy.json");
    let doc: Value = serde_json::from_str(&raw).expect("parse agent-command-policy.json");
    let commands = doc["commands"]
        .as_array()
        .expect("agent-command-policy.json missing commands array");

    for path in MAPPED_CLI_PATHS {
        let entry = commands
            .iter()
            .find(|c| c["path"].as_str() == Some(*path))
            .unwrap_or_else(|| {
                panic!("policy compiler: mapped command path '{path}' missing from agent-command-policy.json")
            });
        let tier = entry["authorization_tier"].as_str().unwrap_or("");
        assert_eq!(
            tier, "automatic-read-only",
            "policy compiler violation: '{path}' has authorization_tier '{tier}', expected 'automatic-read-only'"
        );
    }
}
