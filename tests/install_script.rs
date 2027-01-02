use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::UNIX_EPOCH;

use sha2::{Digest, Sha256};
use tempfile::tempdir;

use crate::support::{repo_root, stderr_text, write_script};

const BINARY_NAME: &str = "hpc-compose";

fn installer_path() -> PathBuf {
    repo_root().join("install.sh")
}

fn built_binary_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_hpc-compose"))
}

fn host_release_target() -> &'static str {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "x86_64-unknown-linux-musl",
        ("linux", "aarch64") => "aarch64-unknown-linux-musl",
        ("macos", "x86_64") => "x86_64-apple-darwin",
        ("macos", "aarch64") => "aarch64-apple-darwin",
        (os, arch) => panic!("unsupported test platform: {os} {arch}"),
    }
}

fn copy_file(src: &Path, dst: &Path) {
    fs::copy(src, dst).unwrap_or_else(|err| {
        panic!(
            "failed to copy {} to {}: {err}",
            src.display(),
            dst.display()
        )
    });
}

fn create_staged_tar_gz(stage_dir: &Path, archive_path: &Path) {
    let run_tar = |with_bsdtar_fast_gzip: bool| {
        let mut command = Command::new("tar");
        command.env("GZIP", "-1");
        if with_bsdtar_fast_gzip {
            command.args(["--options", "gzip:compression-level=1"]);
        }
        command
            .arg("-C")
            .arg(stage_dir)
            .arg("-czf")
            .arg(archive_path)
            .arg(BINARY_NAME)
            .arg("README.md")
            .arg("share/man/man1")
            .status()
            .expect("run tar to create staged release archive")
    };

    let status = if cfg!(target_os = "macos") {
        let fast = run_tar(true);
        if fast.success() { fast } else { run_tar(false) }
    } else {
        run_tar(false)
    };
    assert!(
        status.success(),
        "tar failed creating {}",
        archive_path.display()
    );
}

fn hash_file_stat(hasher: &mut Sha256, label: &str, path: &Path) {
    let meta =
        fs::metadata(path).unwrap_or_else(|err| panic!("failed to stat {}: {err}", path.display()));
    let mtime_nanos = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    hasher.update(label.as_bytes());
    hasher.update([0]);
    hasher.update(meta.len().to_le_bytes());
    hasher.update(mtime_nanos.to_le_bytes());
}

fn release_archive_cache_key() -> String {
    let mut hasher = Sha256::new();
    let binary = built_binary_path();
    hasher.update(host_release_target().as_bytes());
    hasher.update([0]);
    hash_file_stat(&mut hasher, &binary.to_string_lossy(), &binary);
    hash_file_stat(&mut hasher, "README.md", &repo_root().join("README.md"));

    let mut man_entries: Vec<(String, PathBuf)> = fs::read_dir(repo_root().join("man/man1"))
        .expect("read man/man1")
        .map(|entry| {
            let entry = entry.expect("manpage entry");
            (
                entry.file_name().to_string_lossy().into_owned(),
                entry.path(),
            )
        })
        .filter(|(_, path)| path.is_file())
        .collect();
    man_entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (name, path) in man_entries {
        hash_file_stat(&mut hasher, &name, &path);
    }

    let full = hex::encode(hasher.finalize());
    full[..32].to_string()
}

fn ensure_cached_release_archive() -> (PathBuf, String) {
    let cache_dir = std::env::temp_dir().join("hpc-compose-test-install-assets-v1");
    fs::create_dir_all(&cache_dir).expect("create install asset cache dir");

    let key = release_archive_cache_key();
    let archive_path = cache_dir.join(format!("{key}.tar.gz"));
    let sha_path = cache_dir.join(format!("{key}.sha256"));

    if archive_path.is_file()
        && let Ok(digest) = fs::read_to_string(&sha_path)
    {
        let digest = digest.trim();
        if digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return (archive_path, digest.to_string());
        }
    }

    let temp = tempdir().expect("create release archive staging tempdir");
    let stage_dir = temp.path().join("stage");
    fs::create_dir_all(stage_dir.join("share/man/man1")).expect("create staged manpage directory");

    let staged_binary = stage_dir.join(BINARY_NAME);
    copy_file(&built_binary_path(), &staged_binary);
    let mut perms = fs::metadata(&staged_binary)
        .expect("staged binary metadata")
        .permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&staged_binary, perms).expect("chmod staged binary");

    copy_file(&repo_root().join("README.md"), &stage_dir.join("README.md"));

    for entry in fs::read_dir(repo_root().join("man/man1")).expect("read man/man1") {
        let entry = entry.expect("manpage entry");
        let src = entry.path();
        if src.is_file() {
            copy_file(
                &src,
                &stage_dir.join("share/man/man1").join(entry.file_name()),
            );
        }
    }

    let unique = format!(
        "{}.{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let tmp_archive = cache_dir.join(format!("{key}.{unique}.tar.gz.tmp"));
    create_staged_tar_gz(&stage_dir, &tmp_archive);
    let digest = sha256_hex(&tmp_archive);
    fs::rename(&tmp_archive, &archive_path).expect("publish cached release archive");

    let tmp_sha = cache_dir.join(format!("{key}.{unique}.sha256.tmp"));
    fs::write(&tmp_sha, format!("{digest}\n")).expect("write temp cached archive sha256");
    fs::rename(&tmp_sha, &sha_path).expect("publish cached archive sha256");

    (archive_path, digest)
}

fn build_fake_release_asset(dist_dir: &Path, version: &str) -> (String, String) {
    let asset = format!("{BINARY_NAME}-{version}-{}.tar.gz", host_release_target());
    let archive_path = dist_dir.join(&asset);
    let (cached_archive, digest) = ensure_cached_release_archive();
    if fs::hard_link(&cached_archive, &archive_path).is_err() {
        copy_file(&cached_archive, &archive_path);
    }
    (asset, digest)
}

fn build_stub_release_asset(dist_dir: &Path, version: &str) -> (String, String) {
    let asset = format!("{BINARY_NAME}-{version}-{}.tar.gz", host_release_target());
    let archive_path = dist_dir.join(&asset);
    let temp = tempdir().expect("create stub release staging tempdir");
    let stage_dir = temp.path().join("stage");
    fs::create_dir_all(stage_dir.join("share/man/man1")).expect("create stub manpage dir");

    let staged_binary = stage_dir.join(BINARY_NAME);
    fs::write(&staged_binary, "#!/bin/sh\necho 'hpc-compose 0.0.0-stub'\n")
        .expect("write stub binary");
    let mut perms = fs::metadata(&staged_binary)
        .expect("stub binary metadata")
        .permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&staged_binary, perms).expect("chmod stub binary");

    copy_file(&repo_root().join("README.md"), &stage_dir.join("README.md"));
    copy_file(
        &repo_root().join("man/man1/hpc-compose.1"),
        &stage_dir.join("share/man/man1/hpc-compose.1"),
    );

    create_staged_tar_gz(&stage_dir, &archive_path);
    let digest = sha256_hex(&archive_path);
    (asset, digest)
}

fn sha256_hex(path: &Path) -> String {
    let bytes =
        fs::read(path).unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()));
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn write_checksum_file(dist_dir: &Path, asset: &str, digest: &str, include_dist_prefix: bool) {
    let listed_name = if include_dist_prefix {
        format!("dist/{asset}")
    } else {
        asset.to_string()
    };
    let checksum_content = format!("{digest}  {listed_name}\n");
    fs::write(dist_dir.join(format!("{asset}.sha256")), checksum_content)
        .expect("write checksum file");
}

fn run_installer(dist_dir: &Path, version: &str, install_dir: &Path) -> Output {
    Command::new("sh")
        .arg(installer_path())
        .env(
            "HPC_COMPOSE_BASE_URL",
            format!("file://{}", dist_dir.display()),
        )
        .env("HPC_COMPOSE_VERSION", version)
        .env("HPC_COMPOSE_INSTALL_DIR", install_dir)
        .output()
        .expect("run install.sh")
}

fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "installer failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn setup_release_fixture(
    include_dist_prefix: bool,
    use_real_binary: bool,
) -> (tempfile::TempDir, PathBuf, String) {
    let temp = tempdir().expect("create tempdir");
    let dist_dir = temp.path().join("dist");
    fs::create_dir_all(&dist_dir).expect("create dist directory");

    let version = "v0.0.0-installer-test".to_string();
    let (asset, digest) = if use_real_binary {
        build_fake_release_asset(&dist_dir, &version)
    } else {
        build_stub_release_asset(&dist_dir, &version)
    };
    write_checksum_file(&dist_dir, &asset, &digest, include_dist_prefix);

    (temp, dist_dir, version)
}

#[test]
fn installer_places_binary_in_requested_directory_and_makes_it_executable() {
    let (_temp, dist_dir, version) = setup_release_fixture(false, true);

    let install_dir = dist_dir
        .parent()
        .expect("dist parent")
        .join("install-root/bin");
    fs::create_dir_all(&install_dir).expect("create install directory");

    let output = run_installer(&dist_dir, &version, &install_dir);
    assert_success(&output);

    let installed_binary = install_dir.join(BINARY_NAME);
    assert!(
        installed_binary.exists(),
        "expected installed binary at {}",
        installed_binary.display()
    );
    let mode = fs::metadata(&installed_binary)
        .expect("installed binary metadata")
        .permissions()
        .mode();
    assert_ne!(
        mode & 0o111,
        0,
        "expected {} to be executable, mode={mode:o}",
        installed_binary.display()
    );

    let version_output = Command::new(&installed_binary)
        .arg("--version")
        .output()
        .expect("run installed binary --version");
    assert!(
        version_output.status.success(),
        "installed binary --version failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&version_output.stdout),
        String::from_utf8_lossy(&version_output.stderr)
    );

    let man_root = install_dir
        .parent()
        .expect("install root")
        .join("share/man/man1");
    assert!(
        man_root.join("hpc-compose.1").exists(),
        "expected installed manpage at {}",
        man_root.join("hpc-compose.1").display()
    );
    assert!(
        man_root.join("hpc-compose-up.1").exists(),
        "expected installed subcommand manpage at {}",
        man_root.join("hpc-compose-up.1").display()
    );
}

#[test]
fn installer_accepts_checksums_that_list_dist_prefixed_paths() {
    let (_temp, dist_dir, version) = setup_release_fixture(true, false);

    let install_dir = dist_dir
        .parent()
        .expect("dist parent")
        .join("install-root/bin");
    fs::create_dir_all(&install_dir).expect("create install directory");

    let output = run_installer(&dist_dir, &version, &install_dir);
    assert_success(&output);

    assert!(
        install_dir.join(BINARY_NAME).exists(),
        "expected installed binary at {}",
        install_dir.join(BINARY_NAME).display()
    );
}

#[test]
fn installer_rejects_invalid_version_and_repo_inputs() {
    let temp = tempdir().expect("create tempdir");
    let dist_dir = temp.path().join("dist");
    let install_dir = temp.path().join("install-root/bin");
    fs::create_dir_all(&dist_dir).expect("create dist directory");
    fs::create_dir_all(&install_dir).expect("create install directory");

    for bad_version in [
        "0.5.3",
        "latest",
        "../v0.5.3",
        "v0.5.3/../../evil",
        "v0.5.3-..",
        "v0.5.3 extra",
        "v0.5.3\nevil",
    ] {
        let output = run_installer(&dist_dir, bad_version, &install_dir);
        assert!(
            !output.status.success(),
            "expected version {bad_version:?} to be rejected"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("invalid release version"),
            "unexpected stderr for version {bad_version:?}:\n{stderr}"
        );
    }

    for bad_repo in [
        "justowner",
        "owner/repo/extra",
        "../evil",
        "owner/..",
        "./repo",
        "owner/.",
        "owner repo",
        "owner/repo\nevil",
    ] {
        let output = Command::new("sh")
            .arg(installer_path())
            .env(
                "HPC_COMPOSE_BASE_URL",
                format!("file://{}", dist_dir.display()),
            )
            .env("HPC_COMPOSE_VERSION", "v0.5.3")
            .env("HPC_COMPOSE_REPO", bad_repo)
            .env("HPC_COMPOSE_INSTALL_DIR", &install_dir)
            .output()
            .expect("run install.sh");
        assert!(
            !output.status.success(),
            "expected repo {bad_repo:?} to be rejected"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("invalid HPC_COMPOSE_REPO"),
            "unexpected stderr for repo {bad_repo:?}:\n{stderr}"
        );
    }
}

#[test]
fn installer_enforces_https_tls12_for_default_github_downloads() {
    let temp = tempdir().expect("create tempdir");
    let fake_bin = temp.path().join("bin");
    let install_dir = temp.path().join("install-root/bin");
    let curl_log = temp.path().join("curl.log");
    fs::create_dir_all(&fake_bin).expect("create fake bin");
    fs::create_dir_all(&install_dir).expect("create install dir");

    let fake_curl = fake_bin.join("curl");
    write_script(
        &fake_curl,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$FAKE_CURL_LOG\"\nexit 1\n",
    );

    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", fake_bin.display(), old_path.to_string_lossy());

    // 1. Resolving latest release tag when neither BASE_URL nor VERSION is set.
    let latest_out = Command::new("sh")
        .arg(installer_path())
        .env("PATH", &path)
        .env("FAKE_CURL_LOG", &curl_log)
        .env("HPC_COMPOSE_INSTALL_DIR", &install_dir)
        .env_remove("HPC_COMPOSE_BASE_URL")
        .env_remove("HPC_COMPOSE_VERSION")
        .output()
        .expect("run install.sh for latest");
    assert!(!latest_out.status.success());

    // 2. Downloading a pinned release asset when BASE_URL is unset.
    let pinned_out = Command::new("sh")
        .arg(installer_path())
        .env("PATH", &path)
        .env("FAKE_CURL_LOG", &curl_log)
        .env("HPC_COMPOSE_VERSION", "v0.5.3")
        .env("HPC_COMPOSE_INSTALL_DIR", &install_dir)
        .env_remove("HPC_COMPOSE_BASE_URL")
        .output()
        .expect("run install.sh for pinned version");
    assert!(!pinned_out.status.success());

    let log = fs::read_to_string(&curl_log).expect("read curl log");
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 2, "expected 2 curl invocations, got:\n{log}");
    for line in lines {
        assert!(
            line.contains("--proto =https --tlsv1.2"),
            "default GitHub curl invocation must enforce HTTPS + TLS 1.2:\n{line}"
        );
    }
}

#[test]
fn install_script_prints_export_path_completions_quickstart_and_shadow_warning() {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let dist = tmpdir.path().join("dist");
    let stage = tmpdir.path().join("stage");
    fs::create_dir_all(&dist).expect("dist");
    fs::create_dir_all(&stage).expect("stage");

    let fake_bin = stage.join("hpc-compose");
    fs::write(&fake_bin, "#!/bin/sh\necho hpc-compose 0.0.0-test\n").expect("fake bin");
    let mut perms = fs::metadata(&fake_bin).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&fake_bin, perms).expect("chmod");

    let target = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "x86_64-unknown-linux-musl",
        ("linux", "aarch64") => "aarch64-unknown-linux-musl",
        ("macos", "x86_64") => "x86_64-apple-darwin",
        ("macos", "aarch64") => "aarch64-apple-darwin",
        (os, arch) => panic!("unsupported platform: {os} {arch}"),
    };
    let version = "v0.0.0-cli33";
    let asset = format!("hpc-compose-{version}-{target}.tar.gz");
    let archive = dist.join(&asset);
    let tar_status = std::process::Command::new("tar")
        .args([
            "-C",
            stage.to_str().unwrap(),
            "-czf",
            archive.to_str().unwrap(),
            "hpc-compose",
        ])
        .status()
        .expect("tar");
    assert!(tar_status.success());
    let digest = hex::encode(Sha256::digest(fs::read(&archive).expect("read archive")));
    fs::write(
        dist.join(format!("{asset}.sha256")),
        format!("{digest}  {asset}\n"),
    )
    .expect("sha256");

    let install_dir = tmpdir.path().join("install/bin");
    fs::create_dir_all(&install_dir).expect("install_dir");
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("install.sh");

    // Case 1: install_dir not on PATH -> copy-paste export PATH, completions, quickstart.
    let out1 = std::process::Command::new("sh")
        .arg(&script)
        .env("HPC_COMPOSE_BASE_URL", format!("file://{}", dist.display()))
        .env("HPC_COMPOSE_VERSION", version)
        .env("HPC_COMPOSE_INSTALL_DIR", &install_dir)
        .env("SHELL", "/bin/zsh")
        .output()
        .expect("run install.sh");
    assert!(out1.status.success(), "{}", stderr_text(&out1));
    let err1 = stderr_text(&out1);
    assert!(
        err1.contains(&format!("export PATH=\"{}:$PATH\"", install_dir.display())),
        "{err1}"
    );
    assert!(err1.contains("hpc-compose completions zsh"), "{err1}");
    assert!(err1.contains("quickstart.html"), "{err1}");

    // Case 2: an older binary earlier on PATH triggers shadowing warning.
    let shadow_dir = tmpdir.path().join("shadow/bin");
    fs::create_dir_all(&shadow_dir).expect("shadow_dir");
    let shadow_bin = shadow_dir.join("hpc-compose");
    write_script(&shadow_bin, "#!/bin/sh\nexit 0\n");
    let path_env = format!(
        "{}:{}:{}",
        shadow_dir.display(),
        install_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let out2 = std::process::Command::new("sh")
        .arg(&script)
        .env("HPC_COMPOSE_BASE_URL", format!("file://{}", dist.display()))
        .env("HPC_COMPOSE_VERSION", version)
        .env("HPC_COMPOSE_INSTALL_DIR", &install_dir)
        .env("PATH", &path_env)
        .output()
        .expect("run install.sh shadowed");
    assert!(out2.status.success(), "{}", stderr_text(&out2));
    let err2 = stderr_text(&out2);
    assert!(
        err2.contains("warning: another hpc-compose earlier on PATH"),
        "{err2}"
    );
    assert!(err2.contains(&shadow_bin.display().to_string()), "{err2}");
}
