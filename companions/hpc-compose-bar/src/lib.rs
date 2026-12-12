//! `hpc-compose-bar`: Ambient menu-bar, status-line, and notification companion
//! consuming `hpc-compose` strictly via its public CLI (`--format json`) and
//! checked-in JSON schemas (`schema/design-tokens.json`, `schema/outputs/*.json`).

pub mod config;
pub mod fetch_guard;
pub mod icons;
pub mod launcher;
pub mod notify;
pub mod render_text;
pub mod sanitize;
pub mod snapshot;
pub mod tokens;
#[cfg(target_os = "linux")]
pub mod tray_linux;
pub mod tray_menu;
