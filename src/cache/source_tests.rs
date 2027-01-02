use super::*;

fn write(root: &Path, rel: &str, contents: &[u8]) {
    let path = root.join(rel);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("mkdir");
    }
    fs::write(path, contents).expect("write");
}

fn hash_at(root: &Path) -> String {
    hash_source(&enumerate_source(root, &[]).expect("enumerate")).expect("hash")
}

#[test]
fn hash_is_deterministic_and_content_addressed_across_dirs() {
    let a = tempfile::tempdir().expect("a");
    let b = tempfile::tempdir().expect("b");
    for root in [a.path(), b.path()] {
        write(root, "src/main.rs", b"fn main() {}");
        write(root, "README.md", b"hi");
    }
    let ha = hash_at(a.path());
    assert_eq!(ha.len(), 64, "full sha-256 hex");
    assert!(ha.chars().all(|c| c.is_ascii_hexdigit()));
    // Identical content in different directories hashes identically.
    assert_eq!(ha, hash_at(b.path()));
    // Deterministic across repeated enumeration of the same tree.
    assert_eq!(ha, hash_at(a.path()));
}

#[test]
fn hash_changes_with_content_and_path() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    write(root, "a.txt", b"one");
    let base = hash_at(root);

    write(root, "a.txt", b"two");
    let changed_content = hash_at(root);
    assert_ne!(
        base, changed_content,
        "a content change must alter the hash"
    );

    fs::remove_file(root.join("a.txt")).expect("rm");
    write(root, "b.txt", b"two");
    let changed_path = hash_at(root);
    assert_ne!(
        changed_content, changed_path,
        "a path change must alter the hash"
    );
}

#[cfg(unix)]
#[test]
fn hash_changes_with_exec_bit() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    write(root, "run.sh", b"echo hi");
    let before = hash_at(root);
    let mut perms = fs::metadata(root.join("run.sh"))
        .expect("meta")
        .permissions();
    perms.set_mode(0o755);
    fs::set_permissions(root.join("run.sh"), perms).expect("chmod");
    assert_ne!(before, hash_at(root), "the exec bit must alter the hash");
}

#[test]
fn stage_source_materializes_copies_tree_then_reuses() {
    let src = tempfile::tempdir().expect("src");
    let cache = tempfile::tempdir().expect("cache");
    write(src.path(), "src/main.rs", b"fn main() {}");
    write(src.path(), "data/note.txt", b"note");

    let first = stage_source(src.path(), cache.path()).expect("first");
    assert_eq!(first.action, StagedInputAction::Built);
    assert_eq!(first.file_count, 2);
    assert!(first.dir.starts_with(cache.path().join("source")));
    assert_eq!(
        fs::read(first.dir.join("src/main.rs")).expect("read main"),
        b"fn main() {}"
    );
    assert_eq!(
        fs::read(first.dir.join("data/note.txt")).expect("read note"),
        b"note"
    );
    // Tracked by a sidecar so `cache list`/`prune` discover it.
    let sidecar = crate::cache::dataset::sidecar_manifest_path_for_suffix(&first.dir, "source");
    assert!(sidecar.is_file(), "source sidecar manifest written");

    // Re-staging identical content reuses the same entry without copying.
    let second = stage_source(src.path(), cache.path()).expect("second");
    assert_eq!(second.action, StagedInputAction::Reused);
    assert_eq!(second.dir, first.dir);
    assert_eq!(second.content_hash, first.content_hash);
}

#[test]
fn in_tree_cache_and_generated_jobs_stay_out_of_repeated_snapshots() {
    for use_git in [false, true] {
        let tmp = tempfile::tempdir().expect("project");
        let root = tmp.path();
        let cache = root.join("output/cache[1]");
        let generated = [
            root.join("work/runs[1]"),
            root.join("work/command with spaces"),
        ];
        write(root, "work/runs1/keep.txt", b"unrelated runtime sibling");
        write(root, "work/notes", b"authored file beside the script");
        write(root, "output/cache1/keep.txt", b"unrelated sibling");
        write(root, "hpc-compose.sbatch", b"#!/bin/bash\necho authored\n");
        write(root, ".hpc-compose/settings.toml", b"version = 1\n");
        write(root, "src/main.rs", b"source");
        if use_git {
            for args in [vec!["init", "-q"], vec!["add", "-f", "."]] {
                let status = Command::new("git")
                    .arg("-C")
                    .arg(root)
                    .args(args)
                    .status()
                    .expect("test repository");
                assert!(status.success());
            }
        }
        assert_eq!(git_listed_files(root, &[]).is_some(), use_git);
        let first = stage_source_excluding(root, &cache, &generated).expect("first capture");
        assert_eq!(first.file_count, 6);
        assert!(first.dir.join("hpc-compose.sbatch").is_file());
        assert!(first.dir.join(".hpc-compose/settings.toml").is_file());
        write(root, ".hpc-compose/jobs/42.json", b"record");
        write(root, ".hpc-compose/latest.json", b"pointer");
        write(root, "app/.hpc-compose/local-42/state.json", b"runtime");
        write(
            root,
            "app/hpc-compose.sbatch",
            b"#!/bin/bash\n# Generated by hpc-compose for job example\n",
        );
        write(
            root,
            "app/hpc-compose.local.sh",
            b"#!/bin/bash\n# Local launcher generated by hpc-compose\n",
        );
        write(&cache, "base/image.sqsh", b"generated image");
        write(root, "work/runs[1]/42/state.json", b"private job state");
        write(root, "work/command with spaces", b"generated script");
        let second = stage_source_excluding(root, &cache, &generated).expect("repeated capture");
        assert_eq!(second.action, StagedInputAction::Reused);
        assert_eq!(second.dir, first.dir);
        assert_eq!(second.file_count, first.file_count);
        assert_eq!(second.content_hash, first.content_hash);
        write(root, "src/main.rs", b"edited source");
        let changed = stage_source_excluding(root, &cache, &generated).expect("source change");
        assert_ne!(changed.content_hash, first.content_hash);
        assert!(changed.dir.join("work/runs1/keep.txt").is_file());
        assert!(changed.dir.join("work/notes").is_file());
        assert!(!changed.dir.join("work/runs[1]").exists());
        assert!(!changed.dir.join("work/command with spaces").exists());
        assert!(changed.dir.join("output/cache1/keep.txt").is_file());
        assert!(!changed.dir.join("output/cache[1]").exists());
    }
}

#[cfg(unix)]
#[test]
fn cache_under_a_symlinked_parent_is_excluded_and_root_aliases_are_rejected() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path().join("project");
    write(&root, "src/lib.rs", b"source");
    let alias = tmp.path().join("alias");
    std::os::unix::fs::symlink(&root, &alias).expect("external alias");
    let cache = alias.join("nested/cache");
    let first = stage_source(&root, &cache).expect("first capture");
    let second = stage_source(&root, &cache).expect("second capture");
    assert_eq!(first.content_hash, second.content_hash);
    assert_eq!(second.file_count, 1);
    let err = stage_source(&root, &alias).expect_err("cache and source root coincide");
    assert!(
        err.to_string()
            .contains("cache directory is the source root")
    );
    let err = stage_source_excluding(&root, &cache, &[alias])
        .expect_err("runtime and source root coincide");
    assert!(
        err.to_string()
            .contains("generated output is the source root")
    );
}

#[test]
fn stage_source_distinguishes_and_retains_dirty_state() {
    let src = tempfile::tempdir().expect("src");
    let cache = tempfile::tempdir().expect("cache");
    write(src.path(), "a.txt", b"clean");
    let clean = stage_source(src.path(), cache.path()).expect("clean");

    write(src.path(), "a.txt", b"dirty");
    let dirty = stage_source(src.path(), cache.path()).expect("dirty");

    assert_ne!(clean.content_hash, dirty.content_hash);
    assert_ne!(clean.dir, dirty.dir, "distinct content => distinct CAS dir");
    // Both snapshots remain independently retrievable (recoverable history).
    assert_eq!(
        fs::read(clean.dir.join("a.txt")).expect("clean read"),
        b"clean"
    );
    assert_eq!(
        fs::read(dirty.dir.join("a.txt")).expect("dirty read"),
        b"dirty"
    );
}

#[test]
fn stage_source_retries_when_source_changes_between_hash_and_copy() {
    let src = tempfile::tempdir().expect("src");
    let cache = tempfile::tempdir().expect("cache");
    write(src.path(), "changing.txt", b"before");

    let snapshot = stage_source_with_hook(src.path(), cache.path(), &[], |attempt| {
        if attempt == 0 {
            write(src.path(), "changing.txt", b"after");
        }
    })
    .expect("capture stabilizes on retry");

    assert_eq!(
        fs::read(snapshot.dir.join("changing.txt")).expect("staged bytes"),
        b"after"
    );
    let current_entries = enumerate_source(src.path(), &[]).expect("current entries");
    let copied_hash =
        hash_materialized_entries(&current_entries, &snapshot.dir).expect("copied hash");
    assert_eq!(snapshot.content_hash, copied_hash);
    assert_eq!(
        snapshot.content_hash,
        hash_source(&current_entries).expect("live hash")
    );
}

#[cfg(unix)]
#[test]
fn stage_source_preserves_symlinks() {
    let src = tempfile::tempdir().expect("src");
    let cache = tempfile::tempdir().expect("cache");
    write(src.path(), "real.txt", b"payload");
    std::os::unix::fs::symlink("real.txt", src.path().join("link.txt")).expect("symlink");

    let snap = stage_source(src.path(), cache.path()).expect("stage");
    let link = snap.dir.join("link.txt");
    assert!(
        fs::symlink_metadata(&link)
            .expect("lstat")
            .file_type()
            .is_symlink(),
        "symlink captured as a link, not dereferenced"
    );
    assert_eq!(
        fs::read_link(&link).expect("readlink"),
        Path::new("real.txt")
    );
}

#[test]
fn walk_files_skips_git_directory() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    write(root, "keep.rs", b"x");
    write(root, "nested/mod.rs", b"y");
    write(root, ".git/config", b"[core]");
    let mut rels = walk_files(root, &[]).expect("walk");
    rels.sort();
    assert!(rels.contains(&"keep.rs".to_string()));
    assert!(rels.contains(&"nested/mod.rs".to_string()));
    assert!(
        !rels.iter().any(|rel| rel.starts_with(".git")),
        "the .git dir must never be snapshotted: {rels:?}"
    );
}

#[test]
fn fallback_walk_honors_gitignore_and_skips_generated_roots() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path();
    write(root, "src/main.rs", b"keep");
    write(root, ".gitignore", b"ignored/\n*.log\n");
    write(root, "ignored/data.bin", b"ignored");
    write(root, "notes.log", b"ignored");
    write(root, ".hpc-compose/jobs/state.json", b"state");
    write(root, "target/debug/binary", b"binary");
    write(root, "node_modules/pkg/index.js", b"package");

    let rels = walk_files(root, &[]).expect("fallback walk");
    assert!(rels.contains(&"src/main.rs".to_string()));
    assert!(rels.contains(&".gitignore".to_string()));
    for excluded in [
        "ignored/data.bin",
        "notes.log",
        ".hpc-compose/jobs/state.json",
        "target/debug/binary",
        "node_modules/pkg/index.js",
    ] {
        assert!(
            !rels.contains(&excluded.to_string()),
            "fallback should exclude {excluded}: {rels:?}"
        );
    }
}

#[test]
fn is_safe_rel_rejects_traversal_and_absolute() {
    assert!(is_safe_rel("src/main.rs"));
    assert!(is_safe_rel("./a/b"));
    assert!(!is_safe_rel("../escape"));
    assert!(!is_safe_rel("a/../../escape"));
    assert!(!is_safe_rel("/abs/path"));
    assert!(!is_safe_rel(""));
}

fn ignore_from(lines: &str) -> HpcIgnore {
    HpcIgnore {
        rules: lines.lines().filter_map(IgnoreRule::parse).collect(),
    }
}

#[test]
fn excluded_python_sources_flags_package_subtrees() {
    let excluded = vec![
        "data/raw/train.bin".to_string(),
        "src/pkg/data/__init__.py".to_string(),
        "src/pkg/data/loader.py".to_string(),
        "runs/metrics.csv".to_string(),
    ];
    let python = excluded_python_sources(&excluded);
    assert_eq!(
        python,
        vec!["src/pkg/data/__init__.py", "src/pkg/data/loader.py"]
    );

    // An artifact-only exclusion set produces no warning.
    let artifacts = vec!["data/x.bin".to_string(), "runs/y.csv".to_string()];
    assert!(excluded_python_sources(&artifacts).is_empty());
}

#[test]
fn hpcignore_matches_common_patterns() {
    // Basename glob at any depth.
    let i = ignore_from("*.log");
    assert!(i.is_ignored("a/b/c.log"));
    assert!(i.is_ignored("x.log"));
    assert!(!i.is_ignored("a/b/c.txt"));

    // Directory (slashless) at any depth.
    let i = ignore_from("build/");
    assert!(i.is_ignored("build/out.o"));
    assert!(i.is_ignored("src/build/out.o"));
    assert!(!i.is_ignored("buildx"));

    // Root-anchored (leading slash).
    let i = ignore_from("/secret.txt");
    assert!(i.is_ignored("secret.txt"));
    assert!(!i.is_ignored("sub/secret.txt"));

    // Anchored relative path (internal slash).
    let i = ignore_from("docs/api");
    assert!(i.is_ignored("docs/api/index.html"));
    assert!(!i.is_ignored("src/docs/api/x"));

    // Negation re-includes (last match wins).
    let i = ignore_from("*.log\n!keep.log");
    assert!(i.is_ignored("debug.log"));
    assert!(!i.is_ignored("keep.log"));

    // Comments / blanks are skipped; an empty file ignores nothing.
    let i = ignore_from("# comment\n\n*.tmp");
    assert!(i.is_ignored("a.tmp"));
    assert!(!ignore_from("").is_ignored("anything"));
}

#[test]
fn stage_source_honors_hpcignore() {
    let src = tempfile::tempdir().expect("src");
    let cache = tempfile::tempdir().expect("cache");
    write(src.path(), "keep.rs", b"keep");
    write(src.path(), "big/data.bin", b"excluded");
    write(src.path(), "notes.tmp", b"tmp");
    write(src.path(), ".hpcignore", b"big/\n*.tmp\n");

    let snap = stage_source(src.path(), cache.path()).expect("stage");
    assert!(snap.dir.join("keep.rs").exists());
    assert!(
        !snap.dir.join("big/data.bin").exists(),
        "an .hpcignore'd directory is excluded from the snapshot"
    );
    assert!(
        !snap.dir.join("notes.tmp").exists(),
        "an .hpcignore'd glob is excluded from the snapshot"
    );
    // The .hpcignore file itself is a tracked source file and is kept.
    assert!(snap.dir.join(".hpcignore").exists());
}

#[test]
fn is_generated_path_inspects_nested_hpc_compose_segments_after_custom_dirs() {
    assert!(!is_generated_path(
        Path::new(".hpc-compose/settings.toml"),
        &[]
    ));
    assert!(!is_generated_path(
        Path::new(".hpc-compose/custom/notes.txt"),
        &[]
    ));
    assert!(!is_generated_path(
        Path::new(".hpc-compose/custom/.hpc-compose/settings.toml"),
        &[]
    ));
    assert!(is_generated_path(
        Path::new(".hpc-compose/custom/.hpc-compose/jobs/123.json"),
        &[]
    ));
    assert!(is_generated_path(
        Path::new(".hpc-compose/.hpc-compose/jobs/456.json"),
        &[]
    ));
    assert!(is_generated_path(
        Path::new(".hpc-compose/custom/.hpc-compose/98765/state.json"),
        &[]
    ));
    assert!(is_generated_path(
        Path::new(".hpc-compose/custom/.hpc-compose/latest.json"),
        &[]
    ));
}

#[test]
fn hpcignore_handles_double_star_question_mark_empty_and_dir_only_rules() {
    assert!(IgnoreRule::parse("/").is_none());
    assert!(IgnoreRule::parse("!/").is_none());

    let anchored_dir = ignore_from("/build/");
    assert!(!anchored_dir.is_ignored("build"));
    assert!(!anchored_dir.is_ignored("/"));
    assert!(anchored_dir.is_ignored("build/out.o"));

    let glob_ignore = ignore_from("**/cache/*.bin\na/**/item?.txt\n");
    assert!(glob_ignore.is_ignored("cache/a.bin"));
    assert!(glob_ignore.is_ignored("x/y/cache/a.bin"));
    assert!(glob_ignore.is_ignored("a/item1.txt"));
    assert!(glob_ignore.is_ignored("a/deep/nested/item2.txt"));
    assert!(!glob_ignore.is_ignored("a/item12.txt"));
    assert_eq!(glob_to_regex("src/**/mod?.rs"), "^src/.*mod[^/]\\.rs$");
}

#[test]
fn warn_hpcignore_exclusions_formats_compact_and_overflow_python_samples() {
    warn_hpcignore_exclusions(&[
        "src/pkg/data/a.py".to_string(),
        "src/pkg/data/b.py".to_string(),
    ]);
    warn_hpcignore_exclusions(&[
        "src/pkg/data/a.py".to_string(),
        "src/pkg/data/b.py".to_string(),
        "src/pkg/data/c.py".to_string(),
        "src/pkg/data/d.py".to_string(),
        "src/pkg/data/e.py".to_string(),
    ]);
}

#[test]
fn staging_debug_exclusions_emit_structured_json_notice_on_stderr() {
    const CHILD_ENV: &str = "HPC_COMPOSE_TEST_DEBUG_STAGING_JSON_CHILD";
    if std::env::var_os(CHILD_ENV).is_some() {
        crate::diagnostics::set_notice_format(crate::diagnostics::NoticeFormat::Json);
        warn_hpcignore_exclusions(&[
            "build/weights.bin".to_string(),
            "data/cache.parquet".to_string(),
        ]);
        return;
    }

    let output = Command::new(std::env::current_exe().expect("test exe"))
        .env(CHILD_ENV, "1")
        .env("HPC_COMPOSE_DEBUG_STAGING", "1")
        .args([
            "--exact",
            "cache::source::tests::staging_debug_exclusions_emit_structured_json_notice_on_stderr",
            "--nocapture",
        ])
        .output()
        .expect("spawn child test");
    assert!(
        output.status.success(),
        "child test failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8(output.stderr).expect("utf8 stderr");
    let lines: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "expected exactly one JSON notice line on stderr, got: {stderr:?}"
    );
    let parsed: serde_json::Value =
        serde_json::from_str(lines[0]).expect("stderr line must be valid JSON");
    assert_eq!(parsed["schema_version"], serde_json::json!(1));
    assert_eq!(parsed["level"], serde_json::json!("notice"));
    let message = parsed["message"].as_str().expect("notice message string");
    assert!(
        message.contains(".hpcignore excluded 2 path(s) from staging:"),
        "unexpected notice message: {message}"
    );
    assert!(message.contains("build/weights.bin"), "{message}");
    assert!(message.contains("data/cache.parquet"), "{message}");
}

#[test]
fn stage_source_and_helpers_surface_clear_errors_on_bad_paths_and_unstable_trees() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let missing = tmp.path().join("no-such-root");
    let cache = tmp.path().join("cache");
    let err = stage_source(&missing, &cache).expect_err("missing source root");
    assert!(err.to_string().contains("failed to resolve source root"));

    let src = tmp.path().join("src");
    write(&src, "file.txt", b"v0");
    let blocking_file = tmp.path().join("blocking");
    fs::write(&blocking_file, b"x").expect("write blocking");

    let bad_cache = blocking_file.join("cache");
    let err = stage_source(&src, &bad_cache).expect_err("cache under file");
    assert!(err.to_string().contains("failed to create cache directory"));

    let bad_generated = blocking_file.join("generated");
    let err =
        stage_source_excluding(&src, &cache, &[bad_generated]).expect_err("generated under file");
    assert!(
        err.to_string()
            .contains("failed to resolve generated output")
    );

    // Mutating the file on every capture attempt exhausts retries and reports the failure.
    let err = stage_source_with_hook(&src, &cache, &[], |attempt| {
        write(&src, "file.txt", format!("mutated-{attempt}").as_bytes());
    })
    .expect_err("persistently changing source should fail after retries");
    assert!(
        err.to_string()
            .contains("failed to stage a stable source snapshot")
    );

    // Launcher header detection edge cases.
    assert!(!is_generated_launcher(Path::new("/")).expect("root path"));
    let missing_sbatch = tmp.path().join("hpc-compose-missing.sbatch");
    let err = is_generated_launcher(&missing_sbatch).expect_err("missing launcher");
    assert!(err.to_string().contains("failed to check script header"));

    // copy_and_hash_entries and hash_materialized_entries reject missing/unsupported entries.
    let dest = tmp.path().join("dest");
    fs::create_dir_all(&dest).expect("mkdir dest");
    let missing_entry = SourceEntry {
        rel: "ghost.txt".to_string(),
        abs: tmp.path().join("ghost.txt"),
        is_symlink: false,
        is_exec: false,
    };
    let err = copy_and_hash_entries(std::slice::from_ref(&missing_entry), &dest)
        .expect_err("missing abs");
    assert!(err.to_string().contains("failed to inspect"));

    let dir_entry = SourceEntry {
        rel: "subdir".to_string(),
        abs: src.clone(),
        is_symlink: false,
        is_exec: false,
    };
    let err = copy_and_hash_entries(&[dir_entry], &dest).expect_err("directory entry");
    assert!(err.to_string().contains("unsupported type during capture"));

    let err = hash_materialized_entries(&[missing_entry], &dest).expect_err("missing copied entry");
    assert!(
        err.to_string()
            .contains("failed to inspect copied source entry")
    );

    let copied_dir = dest.join("a-dir");
    fs::create_dir_all(&copied_dir).expect("mkdir copied dir");
    let copied_dir_entry = SourceEntry {
        rel: "a-dir".to_string(),
        abs: copied_dir,
        is_symlink: false,
        is_exec: false,
    };
    let err =
        hash_materialized_entries(&[copied_dir_entry], &dest).expect_err("directory copied entry");
    assert!(err.to_string().contains("unsupported type"));
}

#[test]
fn enumerate_source_skips_tracked_files_deleted_in_working_tree() {
    let tmp = tempfile::tempdir().expect("git repo");
    let root = tmp.path();
    write(root, "keep.txt", b"keep");
    write(root, "gone.txt", b"gone");
    for args in [vec!["init", "-q"], vec!["add", "-f", "."]] {
        let status = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .status()
            .expect("git");
        assert!(status.success());
    }
    fs::remove_file(root.join("gone.txt")).expect("delete tracked file");
    let entries = enumerate_source(root, &[]).expect("enumerate");
    assert!(entries.iter().any(|e| e.rel == "keep.txt"));
    assert!(!entries.iter().any(|e| e.rel == "gone.txt"));
}

#[cfg(unix)]
#[test]
fn git_listed_files_enforces_timeout_and_output_limit() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let slow_git = tmp.path().join("slow-git");
    crate::platform::write_test_script(&slow_git, "#!/bin/sh\nsleep 10\n");
    let started = std::time::Instant::now();
    assert!(
        git_listed_files_with(
            slow_git.to_str().expect("utf8 path"),
            tmp.path(),
            &[],
            ProbeOptions {
                timeout: Duration::from_millis(100),
                max_output_bytes: 1024,
            },
        )
        .is_none()
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "hanging git subprocess must be terminated at the probe timeout"
    );

    let verbose_git = tmp.path().join("verbose-git");
    crate::platform::write_test_script(
        &verbose_git,
        "#!/bin/sh\nprintf 'alpha.rs\\0beta.rs\\0gamma.rs\\0'\n",
    );
    assert!(
        git_listed_files_with(
            verbose_git.to_str().expect("utf8 path"),
            tmp.path(),
            &[],
            ProbeOptions {
                timeout: Duration::from_secs(5),
                max_output_bytes: 4,
            },
        )
        .is_none()
    );
    assert_eq!(
        git_listed_files_with(
            verbose_git.to_str().expect("utf8 path"),
            tmp.path(),
            &[],
            ProbeOptions {
                timeout: Duration::from_secs(5),
                max_output_bytes: 1024,
            },
        ),
        Some(vec![
            "alpha.rs".to_string(),
            "beta.rs".to_string(),
            "gamma.rs".to_string(),
        ])
    );
}

#[cfg(unix)]
#[test]
fn enumerate_source_skips_unix_sockets_and_git_non_utf8_paths() {
    use std::os::unix::net::UnixListener;

    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path();
    write(root, "keep.rs", b"fn main() {}");
    let _sock = UnixListener::bind(root.join("daemon.sock")).expect("bind unix socket");

    let entries = enumerate_source(root, &[]).expect("enumerate with socket");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].rel, "keep.rs");

    let non_utf8_git = tmp.path().join("fake-git-non-utf8");
    crate::platform::write_test_script(
        &non_utf8_git,
        "#!/bin/sh\nprintf 'ok.rs\\0bad-\\377.rs\\0next.rs\\0'\n",
    );
    let listed = git_listed_files_with(
        non_utf8_git.to_str().expect("utf8 path"),
        root,
        &[],
        ProbeOptions {
            timeout: Duration::from_secs(5),
            max_output_bytes: 1024,
        },
    )
    .expect("fake git listing");
    assert_eq!(listed, vec!["ok.rs".to_string(), "next.rs".to_string()]);
}

#[cfg(unix)]
#[test]
fn walk_files_respects_negated_gitignore_avoids_symlink_dirs_and_reports_unreadable_dirs() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("project");
    let outside = tmp.path().join("outside");
    write(&root, ".gitignore", b"*.log\n!keep.log\n");
    write(&root, "sub/keep.log", b"keep");
    write(&root, "sub/drop.log", b"drop");
    write(&outside, "secret.txt", b"do not recurse");
    std::os::unix::fs::symlink(&outside, root.join("linked_dir")).expect("symlink dir");

    let rels = walk_files(&root, &[]).expect("walk files");
    assert!(rels.contains(&"sub/keep.log".to_string()), "{rels:?}");
    assert!(!rels.contains(&"sub/drop.log".to_string()), "{rels:?}");
    assert!(rels.contains(&"linked_dir".to_string()), "{rels:?}");
    assert!(
        !rels.iter().any(|r| r.contains("secret.txt")),
        "walk_files must never recurse through symlinked directories: {rels:?}"
    );

    // SAFETY: `geteuid()` has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        let locked = root.join("locked");
        fs::create_dir_all(&locked).expect("mkdir locked");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).expect("chmod 000");
        let err = walk_files(&root, &[]).expect_err("unreadable dir must fail walk_files");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).expect("restore perms");
        assert!(err.to_string().contains("failed to read"), "{err:#}");
    }
}

#[cfg(unix)]
#[test]
fn hash_source_and_copy_entries_stream_large_exec_files_and_report_io_errors() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tempdir");
    let src = tmp.path().join("src");
    let dest = tmp.path().join("dest");
    fs::create_dir_all(&dest).expect("mkdir dest");

    // Multi-chunk (>64 KiB) executable file exercises chunked streaming and
    // executable framing (`x\0`) in both `hash_source` and `copy_and_hash_entries`.
    let big_payload = vec![b'A'; 96 * 1024 + 17];
    write(&src, "bin/runner.sh", &big_payload);
    let runner_path = src.join("bin/runner.sh");
    fs::set_permissions(&runner_path, fs::Permissions::from_mode(0o755)).expect("chmod exec");

    let entries = enumerate_source(&src, &[]).expect("enumerate large exec");
    assert_eq!(entries.len(), 1);
    assert!(entries[0].is_exec);
    let expected_hash = hash_source(&entries).expect("hash large exec");
    let copied_hash = copy_and_hash_entries(&entries, &dest).expect("copy and hash large exec");
    assert_eq!(copied_hash, expected_hash);
    assert_eq!(
        fs::read(dest.join("bin/runner.sh")).expect("read copied"),
        big_payload
    );

    // `hash_source` error paths: non-symlink marked as symlink, missing file, directory read.
    let bad_symlink_entry = SourceEntry {
        rel: "bin/runner.sh".to_string(),
        abs: runner_path.clone(),
        is_symlink: true,
        is_exec: false,
    };
    let err = hash_source(&[bad_symlink_entry]).expect_err("read_link on regular file fails");
    assert!(
        err.to_string().contains("failed to read symlink"),
        "{err:#}"
    );

    let missing_file_entry = SourceEntry {
        rel: "missing.txt".to_string(),
        abs: src.join("missing.txt"),
        is_symlink: false,
        is_exec: false,
    };
    let err = hash_source(&[missing_file_entry]).expect_err("open missing file fails");
    assert!(err.to_string().contains("failed to open"), "{err:#}");

    let dir_as_file_entry = SourceEntry {
        rel: "bin".to_string(),
        abs: src.join("bin"),
        is_symlink: false,
        is_exec: false,
    };
    let err = hash_source(&[dir_as_file_entry]).expect_err("reading a directory as a file fails");
    assert!(err.to_string().contains("failed to read"), "{err:#}");

    // `copy_and_hash_entries` error paths: blocked parent dir, symlink target collision,
    // destination file blocked by directory, and unreadable source file.
    let blocked_dest = tmp.path().join("blocked-dest");
    fs::create_dir_all(&blocked_dest).expect("mkdir blocked");
    fs::write(blocked_dest.join("bin"), b"blocker").expect("write blocker");
    let err = copy_and_hash_entries(&entries, &blocked_dest)
        .expect_err("creating parent dir over file must fail");
    assert!(err.to_string().contains("failed to create"), "{err:#}");

    let link_src = src.join("link.txt");
    std::os::unix::fs::symlink("bin/runner.sh", &link_src).expect("create symlink");
    let symlink_dest = tmp.path().join("symlink-collision-dest");
    fs::create_dir_all(&symlink_dest).expect("mkdir collision");
    fs::write(symlink_dest.join("link.txt"), b"existing").expect("pre-occupy link target");
    let symlink_entry = SourceEntry {
        rel: "link.txt".to_string(),
        abs: link_src,
        is_symlink: true,
        is_exec: false,
    };
    let err = copy_and_hash_entries(&[symlink_entry], &symlink_dest)
        .expect_err("symlink recreation over existing file must fail");
    assert!(
        err.to_string().contains("failed to recreate symlink"),
        "{err:#}"
    );

    let dir_collision_dest = tmp.path().join("dir-collision-dest");
    fs::create_dir_all(dir_collision_dest.join("bin/runner.sh")).expect("mkdir collision");
    let err = copy_and_hash_entries(&entries, &dir_collision_dest)
        .expect_err("creating file over existing directory must fail");
    assert!(err.to_string().contains("failed to create"), "{err:#}");

    // SAFETY: `geteuid()` has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        let secret = src.join("secret.txt");
        fs::write(&secret, b"hidden").expect("write secret");
        fs::set_permissions(&secret, fs::Permissions::from_mode(0o000)).expect("chmod 000");
        let secret_entry = SourceEntry {
            rel: "secret.txt".to_string(),
            abs: secret.clone(),
            is_symlink: false,
            is_exec: false,
        };
        let copy_err = copy_and_hash_entries(&[secret_entry], &dest)
            .expect_err("unreadable source file must fail copy");
        fs::set_permissions(&secret, fs::Permissions::from_mode(0o644)).expect("restore perms");
        assert!(
            copy_err.to_string().contains("failed to open"),
            "{copy_err:#}"
        );
    }
}

#[test]
fn glob_to_regex_escapes_metacharacters_and_staging_debug_env_parses_truthy_values() {
    assert_eq!(glob_to_regex("dist/**"), "^dist/.*$");
    assert_eq!(
        glob_to_regex("a+b(1)[x]{2}$^|c\\.txt"),
        "^a\\+b\\(1\\)\\[x\\]\\{2\\}\\$\\^\\|c\\\\\\.txt$"
    );

    struct EnvRestore(Option<std::ffi::OsString>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match self.0.take() {
                    Some(val) => std::env::set_var("HPC_COMPOSE_DEBUG_STAGING", val),
                    None => std::env::remove_var("HPC_COMPOSE_DEBUG_STAGING"),
                }
            }
        }
    }

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = EnvRestore(std::env::var_os("HPC_COMPOSE_DEBUG_STAGING"));

    for truthy in ["1", "true", "YES", "on"] {
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("HPC_COMPOSE_DEBUG_STAGING", truthy);
        }
        assert!(staging_debug_enabled(), "expected truthy for {truthy:?}");
    }
    for falsy in ["0", "false", ""] {
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("HPC_COMPOSE_DEBUG_STAGING", falsy);
        }
        assert!(!staging_debug_enabled(), "expected falsy for {falsy:?}");
    }
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::remove_var("HPC_COMPOSE_DEBUG_STAGING");
    }
    assert!(!staging_debug_enabled());
}
