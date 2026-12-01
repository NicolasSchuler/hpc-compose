//! Best-effort build metadata so `up --remote` can warn when it would delegate
//! an *unreleased* local build to a login node running the published release of
//! the same version (the version-collision trap: both print `--version` X.Y.Z,
//! but the remote lacks the local tree's unreleased spec fields/flags).
//!
//! Emitted as compile-time env vars consumed via `option_env!`:
//!   - `HPC_COMPOSE_BUILD_DIRTY` = "1" when the tracked working tree has
//!     uncommitted changes at build time, else "0".
//!   - `HPC_COMPOSE_BUILD_REV`   = short git rev, or "" when git is unavailable.
//!
//! Everything is best-effort: a release built from a source tarball with no
//! `.git` simply reports clean (`"0"`/`""`), so released users never see the
//! warning. Explicit `rerun-if-changed` directives scope rebuilds to `src/`,
//! `Cargo.toml`, and git index/HEAD metadata so editing integration tests,
//! scripts, or examples does not invalidate `libhpc_compose`.

use std::{fs, path::PathBuf, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn emit_git_rerun_hints() {
    let Some(git_dir_raw) = git(&["rev-parse", "--git-dir"]) else {
        return;
    };
    let git_dir = PathBuf::from(&git_dir_raw);
    let head = git_dir.join("HEAD");
    if head.exists() {
        println!("cargo:rerun-if-changed={}", head.display());
    }
    let index = git_dir.join("index");
    if index.exists() {
        println!("cargo:rerun-if-changed={}", index.display());
    }
    if let Some(common_raw) = git(&["rev-parse", "--git-common-dir"]) {
        let common_dir = PathBuf::from(common_raw);
        let packed_refs = common_dir.join("packed-refs");
        if packed_refs.exists() {
            println!("cargo:rerun-if-changed={}", packed_refs.display());
        }
        if let Ok(head_contents) = fs::read_to_string(&head)
            && let Some(ref_rel) = head_contents.trim().strip_prefix("ref: ")
        {
            let loose_ref = common_dir.join(ref_rel.trim());
            if loose_ref.exists() {
                println!("cargo:rerun-if-changed={}", loose_ref.display());
            }
        }
    }
}

fn main() {
    println!("cargo:rerun-if-changed=Cargo.toml");
    println!("cargo:rerun-if-changed=src");
    emit_git_rerun_hints();

    let rev = git(&["rev-parse", "--short", "HEAD"]).unwrap_or_default();
    // `--untracked-files=no`: only tracked modifications/staged changes count as
    // "unreleased", so a stray scratch file does not trip the warning.
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"])
        .map(|s| !s.is_empty())
        .unwrap_or(false);

    println!("cargo:rustc-env=HPC_COMPOSE_BUILD_REV={rev}");
    println!(
        "cargo:rustc-env=HPC_COMPOSE_BUILD_DIRTY={}",
        if dirty { "1" } else { "0" }
    );
}
