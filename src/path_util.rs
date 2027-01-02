//! Shared path-resolution utilities.

use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result};

/// Resolves *path* to an absolute path using *base* as the reference
/// directory. Relative paths are joined onto *base*; absolute paths are
/// returned unchanged.
pub(crate) fn absolute_path(path: &Path, base: &Path) -> PathBuf {
    if path.is_absolute() {
        normalize_path(path.to_path_buf())
    } else {
        normalize_path(base.join(path))
    }
}

/// Resolves *path* to an absolute path using the current working directory as
/// the reference directory.
pub(crate) fn absolute_path_cwd(path: &Path) -> Result<PathBuf> {
    let cwd = std::env::current_dir().context("failed to determine current directory")?;
    Ok(absolute_path(path, &cwd))
}

/// Lexically removes `.` components and resolves `..` components without
/// accessing the filesystem.
///
/// Relative paths preserve leading `..` components that cannot cancel a
/// preceding normal segment, and a non-empty relative path that collapses to
/// the current directory (such as `.`, `./.`, or `a/..`) returns `.`.
pub(crate) fn normalize_path(path: PathBuf) -> PathBuf {
    if path.as_os_str().is_empty() {
        return PathBuf::new();
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => match normalized.components().next_back() {
                Some(Component::Normal(_)) => {
                    normalized.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                Some(Component::ParentDir | Component::CurDir) | None => {
                    normalized.push(component.as_os_str());
                }
            },
            Component::Normal(part) => normalized.push(part),
        }
    }
    if normalized.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        normalized
    }
}

/// Returns an absolute, symlink-resolved spelling of `path` for prefix and
/// equality checks. The path itself is canonicalized when it exists;
/// otherwise its deepest existing ancestor is canonicalized and the missing
/// tail is appended lexically.
pub(crate) fn comparable_path(path: &Path) -> PathBuf {
    if path.as_os_str().is_empty() {
        return PathBuf::new();
    }
    if let Ok(canonical) = fs::canonicalize(path) {
        return canonical;
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(path),
            Err(_) => path.to_path_buf(),
        }
    };
    let absolute = normalize_path(absolute);
    let mut missing_tail = Vec::new();
    let mut ancestor = absolute.as_path();
    while let (Some(parent), Some(name)) = (ancestor.parent(), ancestor.file_name()) {
        missing_tail.push(name.to_os_string());
        ancestor = parent;
        if let Ok(mut resolved) = fs::canonicalize(ancestor) {
            for name in missing_tail.iter().rev() {
                resolved.push(name);
            }
            return resolved;
        }
    }
    absolute
}

/// Detects the nearest git root from `start`, or returns `start`.
#[must_use]
pub(crate) fn repo_root_or_cwd(start: &Path) -> PathBuf {
    for dir in start.ancestors() {
        let git = dir.join(".git");
        if git.exists() {
            return dir.to_path_buf();
        }
    }
    start.to_path_buf()
}

/// Formats `path` relative to `base` for compact display, returning `"."` when
/// they refer to the same directory and falling back to the full display path
/// when `path` is outside `base`.
#[must_use]
pub(crate) fn relative_display_path(path: &Path, base: &Path) -> String {
    if let Ok(rel) = path.strip_prefix(base) {
        return if rel.as_os_str().is_empty() {
            ".".to_string()
        } else {
            rel.display().to_string()
        };
    }
    let comparable_target = comparable_path(path);
    let comparable_base = comparable_path(base);
    if let Ok(rel) = comparable_target.strip_prefix(&comparable_base) {
        return if rel.as_os_str().is_empty() {
            ".".to_string()
        } else {
            rel.display().to_string()
        };
    }
    path.display().to_string()
}

/// Formats `target` relative to `base` using leading `..` segments when
/// `target` lives in an ancestor or sibling directory sharing a leading
/// component with `base`. Returns `"."` when both normalize to the same path,
/// and falls back to `target`'s display path when they share no leading
/// components.
#[must_use]
pub(crate) fn relative_path_from(target: &Path, base: &Path) -> String {
    let target_norm = normalize_path(target.to_path_buf());
    let base_norm = normalize_path(base.to_path_buf());
    let target_comps: Vec<_> = target_norm.components().collect();
    let base_comps: Vec<_> = base_norm.components().collect();
    let mut shared = 0;
    while shared < target_comps.len()
        && shared < base_comps.len()
        && target_comps[shared] == base_comps[shared]
    {
        shared += 1;
    }
    if shared == 0 {
        return target.display().to_string();
    }
    let mut rel = PathBuf::new();
    for _ in shared..base_comps.len() {
        rel.push("..");
    }
    for comp in &target_comps[shared..] {
        rel.push(comp.as_os_str());
    }
    if rel.as_os_str().is_empty() {
        ".".to_string()
    } else {
        rel.display().to_string()
    }
}

/// Builtin default cache directory used when neither the spec nor settings
/// specify one: `$HOME/.cache/hpc-compose`, falling back to
/// `./.cache/hpc-compose` when `HOME` is unset.
///
/// This is the single source of truth for the builtin default shared by the
/// context resolver and cache commands. It deliberately does NOT
/// expand a leading `~` or honor `XDG_CACHE_HOME`; callers that need
/// spec-relative resolution (or the planner's distinct `"~"` literal fallback)
/// handle that separately.
pub(crate) fn default_cache_dir() -> PathBuf {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".cache/hpc-compose")
}

/// Default path for the generated Slurm batch script, next to the compose
/// file. This is purely lexical: it does not normalize or access the path.
pub(crate) fn default_script_path(spec_path: &Path) -> PathBuf {
    let parent = spec_path.parent().unwrap_or_else(|| Path::new("."));
    parent.join("hpc-compose.sbatch")
}

/// Default path for the generated local launcher script, next to the compose
/// file. This is purely lexical: it does not normalize or access the path.
pub(crate) fn default_local_script_path(spec_path: &Path) -> PathBuf {
    let parent = spec_path.parent().unwrap_or_else(|| Path::new("."));
    parent.join("hpc-compose.local.sh")
}

/// Filesystem roots that are typically node-local and therefore unsafe for
/// data that must be visible from both the login node and compute nodes.
///
/// `lint` (authoring-time) and `preflight`/`planner` (submission-time) share
/// this single list so their advice never drifts apart.
const NODE_LOCAL_ROOTS: &[&str] = &["/tmp", "/var/tmp", "/private/tmp", "/dev/shm"];

/// Returns `true` when *path* lives under one of the [`NODE_LOCAL_ROOTS`].
pub(crate) fn is_node_local_path(path: &str) -> bool {
    let path = Path::new(path);
    NODE_LOCAL_ROOTS
        .iter()
        .any(|root| path == Path::new(root) || path.starts_with(root))
}

/// Returns a user-facing issue for cache paths that violate cluster policy.
#[must_use]
pub(crate) fn cache_path_policy_issue(path: &Path) -> Option<String> {
    if is_node_local_path(&path.to_string_lossy()) {
        return Some(format!(
            "slurm.cache_dir resolves to '{}', which is typically node-local and not shared; choose a shared filesystem path instead",
            path.display()
        ));
    }
    None
}

/// Returns a user-facing issue when a resolved `slurm.runtime_root` override
/// points at a node-local path, which would hide per-job logs and state from
/// compute nodes.
#[must_use]
pub(crate) fn runtime_root_policy_issue(path: &Path) -> Option<String> {
    if is_node_local_path(&path.to_string_lossy()) {
        return Some(format!(
            "slurm.runtime_root resolves to '{}', which is typically node-local and not shared; choose a shared filesystem path so per-job logs and state stay visible from compute nodes",
            path.display()
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absolute_path_keeps_absolute() {
        let result = absolute_path(Path::new("/foo/bar"), Path::new("/base"));
        assert_eq!(result, PathBuf::from("/foo/bar"));
    }

    #[test]
    fn absolute_path_joins_relative() {
        let result = absolute_path(Path::new("baz"), Path::new("/base"));
        assert_eq!(result, PathBuf::from("/base/baz"));
    }

    #[test]
    fn normalize_dots() {
        let result = normalize_path(PathBuf::from("/base/./foo/../bar"));
        assert_eq!(result, PathBuf::from("/base/bar"));
    }

    #[test]
    fn normalize_path_preserves_relative_parent_dirs_and_current_dir() {
        assert_eq!(normalize_path(PathBuf::new()), PathBuf::new());
        assert_eq!(normalize_path(PathBuf::from(".")), PathBuf::from("."));
        assert_eq!(normalize_path(PathBuf::from("./.")), PathBuf::from("."));
        assert_eq!(normalize_path(PathBuf::from("a/..")), PathBuf::from("."));
        assert_eq!(
            normalize_path(PathBuf::from("../shared")),
            PathBuf::from("../shared")
        );
        assert_eq!(
            normalize_path(PathBuf::from("./../shared")),
            PathBuf::from("../shared")
        );
        assert_eq!(
            normalize_path(PathBuf::from("../../a/b/..")),
            PathBuf::from("../../a")
        );
        assert_eq!(
            normalize_path(PathBuf::from("a/../../shared")),
            PathBuf::from("../shared")
        );
        assert_eq!(
            normalize_path(PathBuf::from("../a/../b")),
            PathBuf::from("../b")
        );
        assert_eq!(normalize_path(PathBuf::from("/")), PathBuf::from("/"));
        assert_eq!(normalize_path(PathBuf::from("/..")), PathBuf::from("/"));
        assert_eq!(normalize_path(PathBuf::from("/../a")), PathBuf::from("/a"));
        assert_eq!(
            normalize_path(PathBuf::from("/a/../..")),
            PathBuf::from("/")
        );
    }

    #[test]
    fn absolute_path_normalizes() {
        let result = absolute_path(Path::new("./foo/../bar"), Path::new("/base"));
        assert_eq!(result, PathBuf::from("/base/bar"));
    }

    #[test]
    fn repo_root_or_cwd_preserves_nearest_marker_and_lexical_fallback() {
        let tmp = tempfile::tempdir().expect("tmp");
        let outer = tmp.path().join("outer");
        let inner = outer.join("inner");
        let nested = inner.join("nested");
        fs::create_dir_all(outer.join(".git")).expect("outer git directory");
        fs::create_dir_all(&nested).expect("nested directory");
        fs::write(inner.join(".git"), "gitdir: ../worktree").expect("inner git file");

        assert_eq!(repo_root_or_cwd(&nested), inner);
        assert_eq!(repo_root_or_cwd(&inner), inner);

        fs::remove_file(inner.join(".git")).expect("remove inner git file");
        let segment = outer.join("segment");
        let lexical_start = segment.join("../segment/leaf");
        fs::create_dir_all(&lexical_start).expect("lexical nested directory");
        assert_eq!(repo_root_or_cwd(&lexical_start), segment.join(".."));

        let plain = tmp.path().join("plain/current");
        fs::create_dir_all(&plain).expect("plain directory");
        assert_eq!(repo_root_or_cwd(&plain), plain);

        let root = tmp.path().ancestors().last().expect("filesystem root");
        assert_eq!(repo_root_or_cwd(root), root);
    }

    #[test]
    fn generated_script_paths_preserve_absolute_bare_and_nested_parents() {
        let cases = [
            (
                "/tmp/project/compose.yaml",
                "/tmp/project/hpc-compose.sbatch",
                "/tmp/project/hpc-compose.local.sh",
            ),
            ("compose.yaml", "hpc-compose.sbatch", "hpc-compose.local.sh"),
            (
                "nested/project/compose.yaml",
                "nested/project/hpc-compose.sbatch",
                "nested/project/hpc-compose.local.sh",
            ),
            (
                "nested/../compose.yaml",
                "nested/../hpc-compose.sbatch",
                "nested/../hpc-compose.local.sh",
            ),
        ];

        for (spec, batch, local) in cases {
            assert_eq!(default_script_path(Path::new(spec)), PathBuf::from(batch));
            assert_eq!(
                default_local_script_path(Path::new(spec)),
                PathBuf::from(local)
            );
        }
    }

    #[test]
    fn default_cache_dir_reads_home_with_the_existing_fallback() {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        assert_eq!(default_cache_dir(), home.join(".cache/hpc-compose"));
    }

    #[test]
    fn node_local_policy_preserves_roots_boundaries_and_exact_messages() {
        for path in [
            "/tmp",
            "/tmp/job",
            "/var/tmp/job",
            "/private/tmp/job",
            "/dev/shm/job",
        ] {
            assert!(is_node_local_path(path), "path {path:?}");
        }
        for path in ["tmp/job", "/tmp2/job", "/var/tmp2/job", "/shared/job"] {
            assert!(!is_node_local_path(path), "path {path:?}");
        }

        assert_eq!(
            cache_path_policy_issue(Path::new("/tmp/hpc-compose")),
            Some(
                "slurm.cache_dir resolves to '/tmp/hpc-compose', which is typically node-local and not shared; choose a shared filesystem path instead"
                    .to_string()
            )
        );
        assert_eq!(
            runtime_root_policy_issue(Path::new("/tmp/runs")),
            Some(
                "slurm.runtime_root resolves to '/tmp/runs', which is typically node-local and not shared; choose a shared filesystem path so per-job logs and state stay visible from compute nodes"
                    .to_string()
            )
        );
        assert_eq!(cache_path_policy_issue(Path::new("/shared/cache")), None);
        assert_eq!(runtime_root_policy_issue(Path::new("/shared/runs")), None);
    }

    #[test]
    fn relative_display_path_formats_nested_equal_and_outside_paths() {
        let tmp = tempfile::tempdir().expect("tmp");
        let nested = tmp.path().join("project/sub");
        fs::create_dir_all(&nested).expect("nested");
        let outside = tempfile::tempdir().expect("outside");

        assert_eq!(relative_display_path(tmp.path(), tmp.path()), ".");
        assert_eq!(relative_display_path(&nested, tmp.path()), "project/sub");
        assert_eq!(
            relative_display_path(outside.path(), tmp.path()),
            outside.path().display().to_string()
        );
    }

    #[test]
    fn comparable_path_and_absolute_path_cwd_handle_empty_relative_and_missing_tails() {
        assert_eq!(comparable_path(Path::new("")), PathBuf::new());

        let cwd = std::env::current_dir().expect("cwd");
        assert_eq!(
            absolute_path_cwd(Path::new("sub/../leaf")).expect("abs cwd"),
            normalize_path(cwd.join("leaf"))
        );

        let tmp = tempfile::tempdir().expect("tmp");
        let existing = tmp.path().join("existing");
        fs::create_dir_all(&existing).expect("create existing");
        let canonical_existing = fs::canonicalize(&existing).expect("canonical existing");
        assert_eq!(comparable_path(&existing), canonical_existing);

        // Non-existent absolute path resolves deepest existing ancestor and keeps lexical tail.
        let missing = existing.join("missing/nested/file.yaml");
        assert_eq!(
            comparable_path(&missing),
            canonical_existing.join("missing/nested/file.yaml")
        );

        // Non-existent relative path joins cwd and resolves deepest existing ancestor.
        let rel_missing = Path::new("nonexistent-hpc-compose-tail/leaf.yaml");
        let expected_rel = fs::canonicalize(&cwd)
            .expect("canonical cwd")
            .join("nonexistent-hpc-compose-tail/leaf.yaml");
        assert_eq!(comparable_path(rel_missing), expected_rel);
    }

    #[cfg(unix)]
    #[test]
    fn relative_display_path_falls_back_to_comparable_paths_for_symlinks() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().expect("tmp");
        let real_base = tmp.path().join("real");
        let nested = real_base.join("sub/file.yaml");
        fs::create_dir_all(nested.parent().expect("parent")).expect("mkdir");
        fs::write(&nested, "name: demo\n").expect("write");

        let link_base = tmp.path().join("link-base");
        symlink(&real_base, &link_base).expect("symlink base");

        // Lexical strip_prefix fails across symlink vs real path; comparable_path resolves both.
        assert_eq!(relative_display_path(&link_base, &real_base), ".");
        assert_eq!(
            relative_display_path(&link_base.join("sub/file.yaml"), &real_base),
            "sub/file.yaml"
        );
    }

    #[test]
    fn default_cache_dir_falls_back_to_dot_when_home_is_unset() {
        struct HomeRestore(Option<std::ffi::OsString>);
        impl Drop for HomeRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    if let Some(val) = self.0.take() {
                        std::env::set_var("HOME", val);
                    }
                }
            }
        }

        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = HomeRestore(std::env::var_os("HOME"));
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::remove_var("HOME");
        }
        assert_eq!(default_cache_dir(), PathBuf::from("./.cache/hpc-compose"));
    }

    #[test]
    fn relative_path_from_handles_ancestors_descendants_equal_and_disjoint_paths() {
        assert_eq!(
            relative_path_from(
                Path::new("/work/project/compose.yaml"),
                Path::new("/work/project/sub/deep"),
            ),
            "../../compose.yaml"
        );
        assert_eq!(
            relative_path_from(
                Path::new("/work/project/sub/compose.yaml"),
                Path::new("/work/project"),
            ),
            "sub/compose.yaml"
        );
        assert_eq!(
            relative_path_from(Path::new("/work/project"), Path::new("/work/project/./")),
            "."
        );
        assert_eq!(
            relative_path_from(Path::new("alpha/compose.yaml"), Path::new("beta/sub")),
            "alpha/compose.yaml"
        );
    }
}
