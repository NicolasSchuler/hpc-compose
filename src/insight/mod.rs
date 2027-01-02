//! Pure derivations over a tracked job that several presentation surfaces
//! share: the `watch` TUI, the offline HTML report, and `jobs list`.
//!
//! Everything here reads job records, config snapshots, and tracked files and
//! returns plain data. Rendering stays in the presentation modules, which is
//! why this module must never depend on `watch_ui`, `report`, `commands`, or
//! `output` (enforced by `tests/architecture_contracts.rs`).

pub(crate) mod files;
pub(crate) mod inventory_brief;
pub(crate) mod patterns;
pub(crate) mod run_telemetry;
pub(crate) mod service_graph;
