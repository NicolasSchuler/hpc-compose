//! Release metadata, CI/supply-chain, coverage, schema, and dev-cluster contract suites.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

use serde_json::Value as JsonValue;
use toml::Table;

use crate::support::repo_root;

#[path = "release_metadata/ci_supply_chain.rs"]
mod ci_supply_chain;
#[path = "release_metadata/coverage_contracts.rs"]
mod coverage_contracts;
#[path = "release_metadata/devcluster_scripts.rs"]
mod devcluster_scripts;
#[path = "release_metadata/output_schemas.rs"]
mod output_schemas;
#[path = "release_metadata/spec_schemas.rs"]
mod spec_schemas;
#[path = "release_metadata/version_sync.rs"]
mod version_sync;

pub(super) fn cargo_manifest() -> Table {
    fs::read_to_string(repo_root().join("Cargo.toml"))
        .expect("read Cargo.toml")
        .parse::<Table>()
        .expect("parse Cargo.toml")
}

pub(super) fn cargo_package_table() -> toml::value::Table {
    cargo_manifest()["package"]
        .as_table()
        .expect("package table")
        .clone()
}

pub(super) fn cargo_package_string(key: &str) -> String {
    cargo_package_table()[key]
        .as_str()
        .expect("package string")
        .to_string()
}

pub(super) fn git_tracks_path(path: &str) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(repo_root())
        .args(["ls-files", "--error-unmatch", path])
        .output()
        .expect("run git ls-files")
        .status
        .success()
}

pub(super) fn workflow_files() -> Vec<PathBuf> {
    let mut files = fs::read_dir(repo_root().join(".github/workflows"))
        .expect("read workflows directory")
        .map(|entry| entry.expect("workflow entry").path())
        .filter(|path| {
            matches!(
                path.extension().and_then(|ext| ext.to_str()),
                Some("yml" | "yaml")
            )
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

pub(super) fn is_sha_pinned_action_reference(reference: &str) -> bool {
    let reference = reference.split('#').next().unwrap_or(reference).trim();
    // A reusable workflow in this repository runs at the calling commit.
    if reference.starts_with("./.github/workflows/") {
        return true;
    }
    let Some((_, revision)) = reference.rsplit_once('@') else {
        return false;
    };
    revision.len() == 40 && revision.chars().all(|ch| ch.is_ascii_hexdigit())
}

pub(super) fn json_object_keys(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
    schema
        .pointer(pointer)
        .and_then(JsonValue::as_object)
        .unwrap_or_else(|| panic!("expected JSON object at {pointer}"))
        .keys()
        .cloned()
        .collect()
}
