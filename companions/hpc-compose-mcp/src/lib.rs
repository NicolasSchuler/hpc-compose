//! `hpc-compose-mcp`: Policy-compiled read-only MCP server, Numbers-by-Reference
//! verifier, O(1)-token anomaly gate, declarative drafter, and offline benchmark
//! harness consuming `hpc-compose` strictly via CLI (`--format json`) and
//! `docs/src/agent-command-policy.json`.

pub mod anomaly_gate;
pub mod benchmark;
pub mod drafter;
pub mod mcp_stdio;
pub mod numbers_by_ref;
pub mod policy;
