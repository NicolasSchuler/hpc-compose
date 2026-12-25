//! Cache binary discovery for the lifetime of a particular ControlMaster socket.

use sha2::{Digest, Sha256};
use std::env;
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// TTL (seconds) for caching `probe_remote_binary` results keyed by a live
/// ControlMaster Unix domain socket `(dev, ino)` and client version.
const PROBE_CACHE_TTL_SECONDS: u64 = 600;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(super) struct ProbeCacheEntry {
    pub(super) path: String,
    pub(super) version: Option<(u64, u64, u64)>,
    pub(super) checked_at_unix: u64,
}

pub(super) fn probe_cache_dir_from(xdg: Option<&OsStr>, home: Option<&OsStr>) -> Option<PathBuf> {
    let base = xdg
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            home.filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".cache"))
        })?;
    Some(base.join("hpc-compose").join("probe-cache"))
}

pub(super) fn probe_cache_dir() -> Option<PathBuf> {
    let xdg = env::var_os("XDG_CACHE_HOME");
    let home = env::var_os("HOME");
    probe_cache_dir_from(xdg.as_deref(), home.as_deref())
}

#[cfg(unix)]
fn is_private_owned_dir(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    let ft = meta.file_type();
    if ft.is_symlink() || !ft.is_dir() {
        return false;
    }
    // SAFETY: `geteuid` is always safe to call and has no preconditions.
    meta.uid() == unsafe { libc::geteuid() } && (meta.mode() & 0o077) == 0
}

#[cfg(not(unix))]
fn is_private_owned_dir(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .ok()
        .is_some_and(|meta| !meta.file_type().is_symlink() && meta.file_type().is_dir())
}

#[cfg(unix)]
fn is_private_owned_file(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    let ft = meta.file_type();
    if ft.is_symlink() || !ft.is_file() {
        return false;
    }
    // SAFETY: `geteuid` is always safe to call and has no preconditions.
    meta.uid() == unsafe { libc::geteuid() } && (meta.mode() & 0o077) == 0
}

#[cfg(not(unix))]
fn is_private_owned_file(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .ok()
        .is_some_and(|meta| !meta.file_type().is_symlink() && meta.file_type().is_file())
}

pub(super) fn probe_cache_key_path_in(
    dir: &Path,
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
) -> PathBuf {
    let pref = match preference {
        ProbePreference::PathFirst => "path",
        ProbePreference::InstallDirFirst => "install",
    };
    let mut hasher = Sha256::new();
    hasher.update(ssh_bin.as_bytes());
    hasher.update(b"\0");
    hasher.update(host.as_bytes());
    hasher.update(b"\0");
    hasher.update(dev_ino.0.to_le_bytes());
    hasher.update(dev_ino.1.to_le_bytes());
    hasher.update(env!("CARGO_PKG_VERSION").as_bytes());
    hasher.update(b"\0");
    hasher.update(pref.as_bytes());
    let mut digest = String::with_capacity(64);
    for byte in hasher.finalize() {
        use std::fmt::Write as _;
        let _ = write!(digest, "{byte:02x}");
    }
    dir.join(format!("{digest}.json"))
}

pub(super) fn read_probe_cache(
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    required: (u64, u64, u64),
) -> Option<RemoteBinary> {
    let dir = probe_cache_dir()?;
    read_probe_cache_in(&dir, ssh_bin, host, dev_ino, preference, required)
}

pub(super) fn read_probe_cache_in(
    dir: &Path,
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    required: (u64, u64, u64),
) -> Option<RemoteBinary> {
    if !is_private_owned_dir(dir) {
        return None;
    }
    let path = probe_cache_key_path_in(dir, ssh_bin, host, dev_ino, preference);
    if !is_private_owned_file(&path) {
        return None;
    }
    #[cfg(unix)]
    let raw = {
        use std::io::Read;
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let mut file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .ok()?;
        let meta = file.metadata().ok()?;
        if !meta.file_type().is_file()
            || meta.uid() != unsafe { libc::geteuid() }
            || (meta.mode() & 0o077) != 0
        {
            return None;
        }
        let mut buf = String::new();
        file.read_to_string(&mut buf).ok()?;
        buf
    };
    #[cfg(not(unix))]
    let raw = fs::read_to_string(&path).ok()?;
    let entry: ProbeCacheEntry = serde_json::from_str(&raw).ok()?;
    let now = hpc_compose::time_util::unix_timestamp_now();
    if entry.checked_at_unix > now.saturating_add(60)
        || now.saturating_sub(entry.checked_at_unix) > PROBE_CACHE_TTL_SECONDS
    {
        return None;
    }
    if entry.version.is_some_and(|v| v >= required) {
        Some(RemoteBinary {
            path: entry.path,
            version: entry.version,
        })
    } else {
        None
    }
}

pub(super) fn write_probe_cache(
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    binary: &RemoteBinary,
) {
    let Some(dir) = probe_cache_dir() else {
        return;
    };
    write_probe_cache_in(&dir, ssh_bin, host, dev_ino, preference, binary);
}

pub(super) fn write_probe_cache_in(
    dir: &Path,
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
    preference: ProbePreference,
    binary: &RemoteBinary,
) {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::{MetadataExt, PermissionsExt};
                if meta.uid() != unsafe { libc::geteuid() } {
                    return;
                }
                if (meta.mode() & 0o077) != 0
                    && fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).is_err()
                {
                    return;
                }
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if fs::create_dir_all(dir).is_err() {
                return;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).is_err() {
                    return;
                }
            }
        }
        Err(_) => return,
    }
    if !is_private_owned_dir(dir) {
        return;
    }
    let path = probe_cache_key_path_in(dir, ssh_bin, host, dev_ino, preference);
    match fs::symlink_metadata(&path) {
        Ok(_) if !is_private_owned_file(&path) => return,
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return,
    }
    let entry = ProbeCacheEntry {
        path: binary.path.clone(),
        version: binary.version,
        checked_at_unix: hpc_compose::time_util::unix_timestamp_now(),
    };
    if let Ok(bytes) = serde_json::to_vec(&entry) {
        let _ = hpc_compose::secure_io::write_atomic(&path, &bytes, true);
    }
}

pub(super) fn invalidate_probe_cache_for_socket(ssh_bin: &str, host: &str, dev_ino: (u64, u64)) {
    let Some(dir) = probe_cache_dir() else {
        return;
    };
    invalidate_probe_cache_for_socket_in(&dir, ssh_bin, host, dev_ino);
}

pub(super) fn invalidate_probe_cache_for_socket_in(
    dir: &Path,
    ssh_bin: &str,
    host: &str,
    dev_ino: (u64, u64),
) {
    if !is_private_owned_dir(dir) {
        return;
    }
    for pref in [ProbePreference::PathFirst, ProbePreference::InstallDirFirst] {
        let path = probe_cache_key_path_in(dir, ssh_bin, host, dev_ino, pref);
        if is_private_owned_file(&path) {
            let _ = fs::remove_file(path);
        }
    }
}

/// The login node's resolved `hpc-compose`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RemoteBinary {
    /// Invocation path, e.g. `/home/u/.local/bin/hpc-compose`.
    pub(super) path: String,
    /// Parsed version; `None` when the printed `--version` was unrecognizable.
    pub(super) version: Option<(u64, u64, u64)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbePreference {
    PathFirst,
    InstallDirFirst,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;

    #[test]
    fn probe_cache_dir_from_prefers_xdg_then_home_then_none() {
        assert_eq!(
            probe_cache_dir_from(Some(OsStr::new("/xdg")), Some(OsStr::new("/home/u"))),
            Some(PathBuf::from("/xdg/hpc-compose/probe-cache"))
        );
        assert_eq!(
            probe_cache_dir_from(Some(OsStr::new("")), Some(OsStr::new("/home/u"))),
            Some(PathBuf::from("/home/u/.cache/hpc-compose/probe-cache"))
        );
        assert_eq!(probe_cache_dir_from(None, None), None);
    }

    #[cfg(unix)]
    #[test]
    fn probe_cache_roundtrip_auto_chmod_rejections_ttl_skew_version_and_invalidate() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let tmp = tempfile::tempdir().expect("tmpdir");
        let cache_dir = tmp.path().join("probe-cache");
        fs::create_dir_all(&cache_dir).expect("mkdir");
        // Start with overly permissive 0o755: write_probe_cache_in must auto-chmod to 0o700.
        fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o755)).expect("chmod 755");
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 5, 0)
            )
            .is_none(),
            "0o755 dir must not be trusted by read"
        );

        let bin = RemoteBinary {
            path: "/home/alice/.local/bin/hpc-compose".to_string(),
            version: Some((0, 5, 4)),
        };
        write_probe_cache_in(
            &cache_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            (1, 2),
            ProbePreference::PathFirst,
            &bin,
        );
        write_probe_cache_in(
            &cache_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            (1, 2),
            ProbePreference::InstallDirFirst,
            &bin,
        );
        let dir_mode = fs::metadata(&cache_dir).expect("meta").permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700, "write must tighten 0o755 dir to 0o700");

        // Roundtrip succeeds when version >= required.
        let hit = read_probe_cache_in(
            &cache_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            (1, 2),
            ProbePreference::PathFirst,
            (0, 5, 4),
        );
        assert_eq!(hit.as_ref(), Some(&bin));

        // Version < required returns None.
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (1, 2),
                ProbePreference::PathFirst,
                (9, 0, 0),
            )
            .is_none()
        );

        let key_path = probe_cache_key_path_in(
            &cache_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            (1, 2),
            ProbePreference::PathFirst,
        );

        // 0o644 file rejected on read and not overwritten on write.
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o644)).expect("chmod 644");
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 5, 0),
            )
            .is_none()
        );
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).expect("chmod 600");

        // Expired TTL (> 600s old) rejected.
        let now = hpc_compose::time_util::unix_timestamp_now();
        let expired_entry = ProbeCacheEntry {
            path: bin.path.clone(),
            version: bin.version,
            checked_at_unix: now.saturating_sub(PROBE_CACHE_TTL_SECONDS + 10),
        };
        fs::write(&key_path, serde_json::to_vec(&expired_entry).expect("json")).expect("write");
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 5, 0),
            )
            .is_none()
        );

        // Future clock skew (> now + 60s) rejected.
        let future_entry = ProbeCacheEntry {
            path: bin.path.clone(),
            version: bin.version,
            checked_at_unix: now.saturating_add(120),
        };
        fs::write(&key_path, serde_json::to_vec(&future_entry).expect("json")).expect("write");
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (1, 2),
                ProbePreference::PathFirst,
                (0, 5, 0),
            )
            .is_none()
        );

        // Invalidate removes both PathFirst and InstallDirFirst entries.
        invalidate_probe_cache_for_socket_in(&cache_dir, "/usr/bin/ssh", "alice@cluster", (1, 2));
        assert!(!key_path.exists());
        assert!(
            !probe_cache_key_path_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (1, 2),
                ProbePreference::InstallDirFirst,
            )
            .exists()
        );

        // Symlink dir is rejected by both read and write.
        let sym_dir = tmp.path().join("sym-cache");
        symlink(&cache_dir, &sym_dir).expect("symlink dir");
        write_probe_cache_in(
            &sym_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            (3, 4),
            ProbePreference::PathFirst,
            &bin,
        );
        assert!(
            read_probe_cache_in(
                &sym_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (3, 4),
                ProbePreference::PathFirst,
                (0, 5, 0),
            )
            .is_none()
        );

        // Symlink cache entry file is rejected on read and write.
        let target_file = tmp.path().join("real.json");
        fs::write(&target_file, b"{}").expect("real");
        fs::set_permissions(&target_file, fs::Permissions::from_mode(0o600)).expect("chmod");
        let sym_entry = probe_cache_key_path_in(
            &cache_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            (5, 6),
            ProbePreference::PathFirst,
        );
        symlink(&target_file, &sym_entry).expect("symlink entry");
        write_probe_cache_in(
            &cache_dir,
            "/usr/bin/ssh",
            "alice@cluster",
            (5, 6),
            ProbePreference::PathFirst,
            &bin,
        );
        assert!(
            read_probe_cache_in(
                &cache_dir,
                "/usr/bin/ssh",
                "alice@cluster",
                (5, 6),
                ProbePreference::PathFirst,
                (0, 5, 0),
            )
            .is_none()
        );
    }
}
