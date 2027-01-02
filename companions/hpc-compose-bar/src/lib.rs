//! `hpc-compose-bar`: Ambient menu-bar, status-line, and notification companion
//! consuming `hpc-compose` strictly via its public CLI (`--format json`) and
//! checked-in JSON schemas (`schema/design-tokens.json`, `schema/outputs/*.json`).

#![warn(missing_docs, unreachable_pub)]

pub mod commands;
pub mod config;
pub mod fetch_guard;
pub(crate) mod fs_lock;
pub mod icons;
pub(crate) mod keys;
pub mod launcher;
pub mod notify;
pub(crate) mod process;
pub mod render_text;
pub mod sanitize;
pub(crate) mod shell;
pub mod snapshot;
#[cfg(test)]
#[path = "test_support_tests.rs"]
pub(crate) mod test_support;
pub mod tokens;
#[cfg(target_os = "linux")]
pub mod tray_linux;
pub mod tray_menu;
