//! Host-platform awareness helpers.
//!
//! `hpc-compose` supports authoring (`new`/`plan`/`validate`/`render`) on
//! developer machines including macOS, while real submission requires a Linux
//! Slurm host. [`is_macos`] lets commands tailor guidance (e.g. explain that
//! missing Slurm tooling is *expected* on macOS rather than a misconfiguration)
//! instead of emitting raw "install Slurm" failures on the authoring platform.

/// Returns `true` when the current host is macOS, which `hpc-compose` supports
/// for authoring only (not for runtime submission).
#[must_use]
pub(crate) fn is_macos() -> bool {
    cfg!(target_os = "macos")
}

#[cfg(test)]
pub(crate) use test_script::write_test_script;

#[cfg(test)]
mod test_script {
    use std::fs;
    use std::path::Path;

    /// Writes an executable fake script for unit tests.
    ///
    /// On macOS, executing a newly created executable file triggers per-inode
    /// code-signing/Gatekeeper verification on first `execve`, which dominates
    /// subprocess-heavy unit tests. For common shell shebangs, we instead cache
    /// a tiny `0o755` trampoline in `std::env::temp_dir()` once, write the
    /// actual script body as a non-executable `0o644` `<path>.body` sidecar,
    /// and hardlink the cached trampoline to `path` (falling back to symlink or
    /// plain write+chmod). All other platforms write the script directly.
    pub(crate) fn write_test_script(path: &Path, body: &str) {
        #[cfg(target_os = "macos")]
        {
            write_test_script_macos(path, body);
        }
        #[cfg(not(target_os = "macos"))]
        {
            write_plain_executable(path, body);
        }
    }

    fn write_plain_executable(path: &Path, body: &str) {
        let _ = fs::remove_file(path);
        fs::write(path, body).expect("write test script");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o755))
                .expect("chmod test script");
        }
    }

    #[cfg(target_os = "macos")]
    fn write_test_script_macos(path: &Path, body: &str) {
        use std::ffi::OsString;
        use std::io::{self, Write};
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt, symlink};
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicU64, Ordering};

        const TRAMPOLINE_DIR: &str = "hpc-compose-test-trampolines-v1";
        static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

        let Some((tramp_name, tramp_body)) = (match body.split('\n').next() {
            Some("#!/bin/sh") => Some(("tramp-sh", "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n")),
            Some("#!/bin/bash") => Some((
                "tramp-bin-bash",
                "#!/bin/sh\nexec /bin/bash \"$0.body\" \"$@\"\n",
            )),
            Some("#!/usr/bin/env bash") => Some((
                "tramp-env-bash",
                "#!/bin/sh\nexec /usr/bin/env bash \"$0.body\" \"$@\"\n",
            )),
            _ => None,
        }) else {
            write_plain_executable(path, body);
            return;
        };

        let mut body_os = OsString::from(path.as_os_str());
        body_os.push(".body");
        let body_path = PathBuf::from(body_os);
        fs::write(&body_path, body).expect("write test script body");
        fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644))
            .expect("chmod test script body");

        let cache_dir = std::env::temp_dir().join(TRAMPOLINE_DIR);
        let tramp_path = cache_dir.join(tramp_name);

        let ensure_trampoline = || -> io::Result<()> {
            fs::create_dir_all(&cache_dir)?;
            if tramp_path.is_file() {
                return Ok(());
            }
            let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let tmp_path =
                cache_dir.join(format!(".{tramp_name}.{}.{seq}.tmp", std::process::id()));
            {
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o755)
                    .open(&tmp_path)?;
                file.write_all(tramp_body.as_bytes())?;
                file.flush()?;
            }
            fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o755))?;
            match fs::hard_link(&tmp_path, &tramp_path) {
                Ok(()) => {
                    let _ = fs::remove_file(&tmp_path);
                    Ok(())
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    let _ = fs::remove_file(&tmp_path);
                    Ok(())
                }
                Err(_) => {
                    let res = fs::rename(&tmp_path, &tramp_path);
                    if res.is_err() {
                        let _ = fs::remove_file(&tmp_path);
                    }
                    res
                }
            }
        };

        if let (Ok(existing), Ok(cached)) = (
            fs::symlink_metadata(path),
            fs::symlink_metadata(&tramp_path),
        ) && existing.dev() == cached.dev()
            && existing.ino() == cached.ino()
        {
            return;
        }

        let _ = fs::remove_file(path);
        match fs::hard_link(&tramp_path, path) {
            Ok(()) => return,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if ensure_trampoline().is_ok() && fs::hard_link(&tramp_path, path).is_ok() {
                    return;
                }
            }
            Err(_) => {
                let _ = ensure_trampoline();
            }
        }

        if tramp_path.is_file() && symlink(&tramp_path, path).is_ok() {
            return;
        }
        write_plain_executable(path, body);
    }

    #[cfg(unix)]
    #[test]
    fn write_test_script_runs_trampolined_and_overwritten_scripts() {
        use std::process::Command;

        let dir = tempfile::tempdir().expect("tempdir");
        let sh_path = dir.path().join("tool.sh");
        write_test_script(&sh_path, "#!/bin/sh\nprintf 'sh:%s' \"$*\"\n");
        let out = Command::new(&sh_path)
            .args(["alpha", "beta"])
            .output()
            .expect("run sh");
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8(out.stdout).expect("utf8"),
            "sh:alpha beta"
        );

        write_test_script(&sh_path, "#!/bin/bash\nprintf 'bash:%s' \"$1\"\n");
        let out_bash = Command::new(&sh_path)
            .args(["hello world"])
            .output()
            .expect("run bash");
        assert!(out_bash.status.success());
        assert_eq!(
            String::from_utf8(out_bash.stdout).expect("utf8"),
            "bash:hello world"
        );

        // Overwriting the same path updates the body without corrupting the trampoline.
        write_test_script(&sh_path, "#!/usr/bin/env bash\nprintf 'v2:%s' \"${!#}\"\n");
        let out2 = Command::new(&sh_path)
            .args(["first", "last arg"])
            .output()
            .expect("run env bash");
        assert!(out2.status.success());
        assert_eq!(String::from_utf8(out2.stdout).expect("utf8"), "v2:last arg");

        // Unrecognized shebang falls back cleanly without overwriting the cached trampoline.
        write_test_script(&sh_path, "#!/bin/sh -e\nprintf 'fallback'\n");
        let out3 = Command::new(&sh_path).output().expect("run fallback");
        assert!(out3.status.success());
        assert_eq!(String::from_utf8(out3.stdout).expect("utf8"), "fallback");
    }
}
