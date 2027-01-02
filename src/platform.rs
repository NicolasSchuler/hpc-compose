//! Host-platform and filesystem mount awareness helpers.
//!
//! `hpc-compose` supports authoring (`new`/`plan`/`validate`/`render`) on
//! developer machines including macOS, while real submission requires a Linux
//! Slurm host. [`is_macos`] lets commands tailor guidance (e.g. explain that
//! missing Slurm tooling is *expected* on macOS rather than a misconfiguration)
//! instead of emitting raw "install Slurm" failures on the authoring platform.
//! [`detect_shared_fs_type`] inspects Linux `/proc/mounts` to recognize shared
//! cluster filesystems (`nfs`, `lustre`, `gpfs`, `beegfs`, etc.).

use std::path::Path;

/// Known shared cluster filesystem types reported in Linux `/proc/mounts`.
#[cfg(any(target_os = "linux", test))]
pub(crate) const SHARED_FS_TYPES: &[&str] = &[
    "nfs",
    "nfs4",
    "lustre",
    "gpfs",
    "beegfs",
    "fhgfs",
    "ceph",
    "panfs",
    "wekafs",
    "glusterfs",
    "spectrumscale",
];

/// Returns `true` when the current host is macOS, which `hpc-compose` supports
/// for authoring only (not for runtime submission).
#[must_use]
pub(crate) fn is_macos() -> bool {
    cfg!(target_os = "macos")
}

/// Normalizes a hostname for local lock-ownership comparison, rejecting empty
/// or loopback placeholders (`localhost`, `127.0.0.1`, `::1`).
#[must_use]
pub(crate) fn normalize_hostname(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('.');
    if trimmed.is_empty()
        || trimmed == "127.0.0.1"
        || trimmed == "::1"
        || trimmed.eq_ignore_ascii_case("localhost")
    {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

/// Returns the current host's normalized non-loopback hostname using
/// `gethostname(2)` on Unix with a `HOSTNAME` environment fallback.
#[must_use]
pub(crate) fn current_hostname_normalized() -> Option<String> {
    #[cfg(unix)]
    {
        let mut buffer = [0u8; 256];
        // SAFETY: `buffer` is a valid writable byte slice of `buffer.len()` bytes.
        let rc =
            unsafe { libc::gethostname(buffer.as_mut_ptr().cast::<libc::c_char>(), buffer.len()) };
        if rc == 0 {
            let len = buffer
                .iter()
                .position(|byte| *byte == 0)
                .unwrap_or(buffer.len());
            if let Ok(name) = std::str::from_utf8(&buffer[..len])
                && let Some(host) = normalize_hostname(name)
            {
                return Some(host);
            }
        }
    }

    std::env::var("HOSTNAME")
        .ok()
        .and_then(|name| normalize_hostname(&name))
}

/// Best-effort fully-qualified hostname of the current host, used as the SSH
/// jump host in tunnel hints and `reach`. Returns `None` when it cannot be
/// determined so hints degrade to a placeholder.
#[must_use]
pub(crate) fn current_fqdn_hostname() -> Option<String> {
    if let Some(name) = std::env::var_os("HOSTNAME")
        && !name.is_empty()
        && name.to_string_lossy() != "127.0.0.1"
    {
        return Some(name.to_string_lossy().into_owned());
    }
    crate::process_probe::capture("hostname", &["-f"], "hostname")
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
}

/// Detects whether `path` resides on a known cluster shared filesystem using
/// `/proc/mounts` on Linux.
#[must_use]
pub(crate) fn detect_shared_fs_type(path: &Path) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        let proc_mounts = std::fs::read_to_string("/proc/mounts").ok()?;
        detect_shared_fs_from_mounts(path, &proc_mounts).map(str::to_string)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        None
    }
}

/// Parses Linux `/proc/mounts` text and returns the canonical shared filesystem
/// type covering the deepest matching mount point for `path`, if any.
#[cfg(any(target_os = "linux", test))]
#[must_use]
pub(crate) fn detect_shared_fs_from_mounts<'a>(
    path: &Path,
    proc_mounts: &'a str,
) -> Option<&'a str> {
    let normalized = crate::path_util::normalize_path(path.to_path_buf());
    let mut best: Option<(usize, &'a str)> = None;
    for line in proc_mounts.lines() {
        let mut fields = line.split_whitespace();
        let _device = fields.next()?;
        let Some(mount_point_raw) = fields.next() else {
            continue;
        };
        let Some(fs_type) = fields.next() else {
            continue;
        };
        let mount_point = Path::new(mount_point_raw);
        if normalized.starts_with(mount_point) {
            let depth = mount_point.as_os_str().len();
            if best.is_none_or(|(best_depth, _)| depth >= best_depth) {
                best = Some((depth, fs_type));
            }
        }
    }
    best.and_then(|(_, fs_type)| {
        SHARED_FS_TYPES
            .iter()
            .copied()
            .find(|known| known.eq_ignore_ascii_case(fs_type))
    })
}

#[cfg(test)]
mod mount_tests {
    use super::*;

    #[test]
    fn detect_shared_fs_from_mounts_picks_deepest_matching_mount() {
        let mounts = concat!(
            "tmpfs /tmp tmpfs rw 0 0\n",
            "10.0.0.1:/export /home nfs4 rw 0 0\n",
            "badline\n",
            "onlytwo /fields\n",
            "10.0.0.2@o2ib:/lustre /home/scratch lustre rw 0 0\n",
            "/dev/sda1 /local ext4 rw 0 0\n",
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/home/alice/cache"), mounts),
            Some("nfs4")
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/home/scratch/alice/cache"), mounts),
            Some("lustre")
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/local/work"), mounts),
            None
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/unmatched/path"), mounts),
            None
        );
    }

    #[test]
    fn normalize_hostname_and_current_hostname_reject_loopback_and_empty() {
        assert_eq!(normalize_hostname(""), None);
        assert_eq!(normalize_hostname("   "), None);
        assert_eq!(normalize_hostname("localhost"), None);
        assert_eq!(normalize_hostname("LOCALHOST."), None);
        assert_eq!(normalize_hostname("127.0.0.1"), None);
        assert_eq!(normalize_hostname("::1"), None);
        assert_eq!(
            normalize_hostname("  Login01.Cluster.EDU. "),
            Some("login01.cluster.edu".to_string())
        );
        // On real hosts both discovery helpers execute cleanly without panicking.
        let _ = current_hostname_normalized();
        let _ = current_fqdn_hostname();
    }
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
