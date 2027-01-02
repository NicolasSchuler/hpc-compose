//! Shared unit-test script helpers (including cached macOS executable
//! trampolines to avoid per-inode `syspolicyd` scanning latency).

#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::path::Path;

/// Writes an executable fake tool script at `path`.
///
/// On macOS, executing a newly created `0o755` script triggers per-inode
/// `syspolicyd` scanning. Caching one `0o755` trampoline per shell
/// interpreter under a user-private temp directory, storing `body` in
/// `<path>.body` (`0o644`), and hardlinking (or symlinking) the cached
/// trampoline to `path` avoids that per-script latency across test runs.
#[cfg(unix)]
pub(crate) fn write_test_script(path: &Path, body: &str) {
    #[cfg(target_os = "macos")]
    {
        if try_write_macos_trampoline_script(path, body) {
            return;
        }
    }
    let _ = fs::remove_file(path);
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(target_os = "macos")]
fn try_write_macos_trampoline_script(path: &Path, body: &str) -> bool {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    let (trampoline_name, trampoline_body) = if body.starts_with("#!/bin/sh\n") {
        ("tramp-sh", "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n")
    } else if body.starts_with("#!/bin/bash\n") {
        (
            "tramp-bin-bash",
            "#!/bin/sh\nexec /bin/bash \"$0.body\" \"$@\"\n",
        )
    } else if body.starts_with("#!/usr/bin/env bash\n") {
        (
            "tramp-env-bash",
            "#!/bin/sh\nexec /usr/bin/env bash \"$0.body\" \"$@\"\n",
        )
    } else if body.starts_with("#!/usr/bin/env python3\n") {
        (
            "tramp-env-python3",
            "#!/bin/sh\nexec /usr/bin/env python3 \"$0.body\" \"$@\"\n",
        )
    } else {
        return false;
    };

    let cache_dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
    if fs::create_dir_all(&cache_dir).is_err() {
        return false;
    }
    if !fs::symlink_metadata(&cache_dir)
        .map(|meta| meta.is_dir())
        .unwrap_or(false)
    {
        return false;
    }
    if fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o700)).is_err() {
        return false;
    }

    let trampoline_path = cache_dir.join(trampoline_name);
    if fs::symlink_metadata(&trampoline_path).is_err() {
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = cache_dir.join(format!(
            ".{trampoline_name}.tmp.{}.{seq}",
            std::process::id()
        ));
        if fs::write(&tmp_path, trampoline_body).is_err()
            || fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o755)).is_err()
        {
            let _ = fs::remove_file(&tmp_path);
            return false;
        }
        match fs::hard_link(&tmp_path, &trampoline_path) {
            Ok(()) => {
                let _ = fs::remove_file(&tmp_path);
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                let _ = fs::remove_file(&tmp_path);
            }
            Err(_) => {
                if fs::rename(&tmp_path, &trampoline_path).is_err() {
                    let _ = fs::remove_file(&tmp_path);
                    return false;
                }
            }
        }
    }

    let mut body_os = path.as_os_str().to_os_string();
    body_os.push(".body");
    let body_path = PathBuf::from(body_os);
    if fs::write(&body_path, body).is_err()
        || fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644)).is_err()
    {
        let _ = fs::remove_file(&body_path);
        return false;
    }

    let _ = fs::remove_file(path);
    if fs::hard_link(&trampoline_path, path).is_ok()
        || std::os::unix::fs::symlink(&trampoline_path, path).is_ok()
    {
        return true;
    }
    let _ = fs::remove_file(&body_path);
    false
}
