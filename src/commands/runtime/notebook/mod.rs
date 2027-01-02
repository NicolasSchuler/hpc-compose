//! Presets and launch/readiness pipeline for the `hpc-compose notebook` command.

mod launch;
mod presets;

pub(crate) use launch::{NotebookLaunchOptions, notebook};
pub(crate) use presets::{NotebookArgs, NotebookKind};
