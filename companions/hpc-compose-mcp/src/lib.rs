//! `hpc-compose-mcp`: Policy-compiled read-only MCP server, Numbers-by-Reference
//! verifier, O(1)-token anomaly gate, declarative drafter, and offline benchmark
//! harness consuming `hpc-compose` strictly via CLI (`--format json`) and
//! `docs/src/agent-command-policy.json`.

#![warn(missing_docs, unreachable_pub)]

pub(crate) mod anomaly_gate;
pub mod benchmark;
pub(crate) mod drafter;
pub(crate) mod hex;
pub mod mcp;
pub use mcp as mcp_stdio;
pub(crate) mod numbers_by_ref;
pub mod policy;
pub(crate) mod process;
