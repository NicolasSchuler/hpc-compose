//! OpenSSH `SSHSIG` signing, smart key auto-discovery, and file verification.
//!
//! - Unencrypted Ed25519 private keys sign in pure Rust (`ssh-key`), working
//!   offline on RHEL 8 (`OpenSSH 8.0p1`) without `ssh-keygen -Y`.
//! - Encrypted private keys, `.pub` agent handles, and FIDO2 `sk-*` keys fall
//!   back to `ssh-keygen -Y sign` with `SSH_ASKPASS_REQUIRE=never`, closed
//!   stdin, and bounded timeouts via `process_probe::run`.
//! - Verification is always 100% pure Rust (`crate::trust::verify_sshsig_prehash`).

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
#[cfg(test)]
use sha2::{Digest, Sha512};
use ssh_key::{HashAlg, LineEnding, PrivateKey, PublicKey, SshSig};

use super::backend::{
    DEFAULT_SIGNING_TIMEOUT, LoadedTrustAnchor, SignedPayload, SigningKeySource,
    ensure_regular_non_symlink, hash_file_sha256_and_sha512, read_sshsig_file_bounded,
};
use crate::process_probe::{self, ProbeOptions};
use crate::time_util::unix_timestamp_now;
use crate::trust::{
    ContainerVerificationReceipt, SignatureNamespace, VerificationBackendKind,
    VerifiedSignatureRecord, inspect_sshsig_envelope, public_key_fingerprint, short_key_id,
    verify_sshsig_prehash,
};

/// Environment variable overriding the default SSH signing key path.
pub(crate) const SIGNING_KEY_ENV: &str = "HPC_COMPOSE_SIGNING_KEY";

struct DiscoveryEnv<'a> {
    signing_key_env: Option<String>,
    home: Option<PathBuf>,
    path_override: Option<&'a std::ffi::OsStr>,
}

impl DiscoveryEnv<'_> {
    fn from_process() -> Self {
        Self {
            signing_key_env: env::var(SIGNING_KEY_ENV).ok(),
            home: env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
                .filter(|path| path.is_absolute()),
            path_override: None,
        }
    }
}

/// Smart SSH signing key auto-discovery chain (§7.1):
///
/// 1. Explicit `--sign-key <PATH>`
/// 2. `HPC_COMPOSE_SIGNING_KEY` or `[defaults.trust].signing_key` (unless `"auto"`)
/// 3. `git config user.signingkey` when `gpg.format = ssh`
/// 4. Single unambiguous identity in `ssh-agent` (`ssh-add -L`)
/// 5. `~/.ssh/id_ed25519`
pub(crate) fn discover_signing_key(
    explicit_flag: Option<&Path>,
    configured_key: Option<&str>,
    cwd: &Path,
) -> Result<SigningKeySource> {
    discover_signing_key_in_env(
        explicit_flag,
        configured_key,
        cwd,
        &DiscoveryEnv::from_process(),
    )
}

fn discover_signing_key_in_env(
    explicit_flag: Option<&Path>,
    configured_key: Option<&str>,
    cwd: &Path,
    discovery_env: &DiscoveryEnv<'_>,
) -> Result<SigningKeySource> {
    if let Some(path) = explicit_flag {
        let expanded = expand_tilde_path(path, discovery_env.home.as_deref());
        ensure_regular_non_symlink(&expanded, "--sign-key")?;
        return Ok(SigningKeySource::KeyPath(expanded));
    }

    if let Some(env_val) = discovery_env
        .signing_key_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("auto"))
    {
        let expanded = expand_tilde_path(Path::new(env_val), discovery_env.home.as_deref());
        ensure_regular_non_symlink(&expanded, SIGNING_KEY_ENV)?;
        return Ok(SigningKeySource::KeyPath(expanded));
    }

    if let Some(cfg_val) = configured_key
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("auto"))
    {
        let expanded = expand_tilde_path(Path::new(cfg_val), discovery_env.home.as_deref());
        ensure_regular_non_symlink(&expanded, "trust.signing_key")?;
        return Ok(SigningKeySource::KeyPath(expanded));
    }

    if let Some(git_key) = discover_git_ssh_signing_key(cwd, discovery_env)? {
        return Ok(git_key);
    }

    if let Some(agent_key) = discover_unambiguous_agent_key(discovery_env) {
        return Ok(agent_key);
    }

    if let Some(home) = valid_home_dir(discovery_env.home.as_deref()) {
        let default_ed25519 = home.join(".ssh").join("id_ed25519");
        if default_ed25519.is_file() {
            ensure_regular_non_symlink(&default_ed25519, "default SSH signing key")?;
            return Ok(SigningKeySource::KeyPath(default_ed25519));
        }
    }

    bail!(
        "no SSH signing key found; pass --sign-key <PATH>, set {SIGNING_KEY_ENV} or [defaults.trust].signing_key, configure `git config gpg.format ssh` + `user.signingkey`, load a single key in ssh-agent, or create ~/.ssh/id_ed25519"
    )
}

fn valid_home_dir(home: Option<&Path>) -> Option<&Path> {
    home.filter(|dir| !dir.as_os_str().is_empty() && dir.is_absolute())
}

fn expand_tilde_path(path: &Path, home: Option<&Path>) -> PathBuf {
    let raw = path.to_string_lossy();
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = valid_home_dir(home)
    {
        return home.join(rest);
    }
    path.to_path_buf()
}

fn looks_like_bare_openssh_pubkey(raw: &str) -> bool {
    let mut parts = raw.split_whitespace();
    let Some(algo) = parts.next() else {
        return false;
    };
    let Some(blob) = parts.next() else {
        return false;
    };
    !blob.is_empty()
        && (algo.starts_with("ssh-")
            || algo.starts_with("sk-ssh-")
            || algo.starts_with("ecdsa-sha2-")
            || algo.starts_with("sk-ecdsa-sha2-"))
}

fn is_pem_private_key(raw: &str) -> bool {
    raw.lines().any(|line| {
        let trimmed = line.trim();
        trimmed.starts_with("-----BEGIN ") && trimmed.ends_with("PRIVATE KEY-----")
    })
}

fn discover_git_ssh_signing_key(
    cwd: &Path,
    discovery_env: &DiscoveryEnv<'_>,
) -> Result<Option<SigningKeySource>> {
    let mut fmt_cmd = Command::new("git");
    fmt_cmd.arg("-C").arg(cwd).args(["config", "gpg.format"]);
    if let Some(path) = discovery_env.path_override {
        fmt_cmd.env("PATH", path);
    }
    let Ok(fmt_out) = process_probe::run(&mut fmt_cmd, "git config", ProbeOptions::default())
    else {
        return Ok(None);
    };
    if !fmt_out.status.success() || String::from_utf8_lossy(&fmt_out.stdout).trim() != "ssh" {
        return Ok(None);
    }

    let mut key_cmd = Command::new("git");
    key_cmd
        .arg("-C")
        .arg(cwd)
        .args(["config", "user.signingkey"]);
    if let Some(path) = discovery_env.path_override {
        key_cmd.env("PATH", path);
    }
    let Ok(key_out) = process_probe::run(&mut key_cmd, "git config", ProbeOptions::default())
    else {
        return Ok(None);
    };
    if !key_out.status.success() {
        return Ok(None);
    }
    let val = String::from_utf8_lossy(&key_out.stdout).trim().to_string();
    if val.is_empty() {
        return Ok(None);
    }
    if let Some(inline) = val.strip_prefix("key::") {
        let trimmed = inline.trim();
        if trimmed.is_empty() {
            bail!("git config user.signingkey has an empty 'key::' public key");
        }
        return Ok(Some(SigningKeySource::AgentPublicKey(trimmed.to_string())));
    }
    if looks_like_bare_openssh_pubkey(&val) {
        return Ok(Some(SigningKeySource::AgentPublicKey(val)));
    }
    if val.starts_with("~/") && valid_home_dir(discovery_env.home.as_deref()).is_none() {
        bail!(
            "git config user.signingkey '{val}' requires an absolute HOME directory to expand '~'"
        );
    }
    let expanded = expand_tilde_path(Path::new(&val), discovery_env.home.as_deref());
    let resolved = if expanded.is_absolute() {
        expanded
    } else {
        cwd.join(expanded)
    };
    ensure_regular_non_symlink(&resolved, "git config user.signingkey")?;
    Ok(Some(SigningKeySource::KeyPath(resolved)))
}

fn discover_unambiguous_agent_key(discovery_env: &DiscoveryEnv<'_>) -> Option<SigningKeySource> {
    let mut cmd = Command::new("ssh-add");
    cmd.arg("-L");
    if let Some(path) = discovery_env.path_override {
        cmd.env("PATH", path);
    }
    let out = process_probe::run(&mut cmd, "ssh-add", ProbeOptions::default()).ok()?;
    if !out.status.success() {
        return None;
    }
    let keys: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_string)
        .collect();
    if keys.len() == 1 {
        Some(SigningKeySource::AgentPublicKey(keys[0].clone()))
    } else {
        None
    }
}

/// Signs in-memory bytes with an SSH key in `namespace`.
#[cfg(test)]
pub(crate) fn sign_bytes(
    namespace: SignatureNamespace,
    message: &[u8],
    key_source: &SigningKeySource,
    ssh_keygen_bin: &str,
) -> Result<SignedPayload> {
    if let SigningKeySource::KeyPath(key_path) = key_source
        && let Some(signed) = try_sign_bytes_pure_rust(namespace, message, key_path)?
    {
        return Ok(signed);
    }
    sign_bytes_with_ssh_keygen(namespace, message, key_source, ssh_keygen_bin)
}

/// Signs a regular file on disk in `namespace` (streaming SHA-512 in pure Rust
/// for unencrypted Ed25519 keys, or invoking `ssh-keygen -Y sign` for encrypted
/// / agent / FIDO2 keys).
pub(crate) fn sign_file(
    namespace: SignatureNamespace,
    file_path: &Path,
    key_source: &SigningKeySource,
    ssh_keygen_bin: &str,
) -> Result<SignedPayload> {
    ensure_regular_non_symlink(file_path, "file to sign")?;
    if let SigningKeySource::KeyPath(key_path) = key_source
        && let Some(signed) = try_sign_file_pure_rust(namespace, file_path, key_path)?
    {
        return Ok(signed);
    }
    sign_file_with_ssh_keygen(namespace, file_path, key_source, ssh_keygen_bin)
}

#[cfg(test)]
fn try_sign_bytes_pure_rust(
    namespace: SignatureNamespace,
    message: &[u8],
    key_path: &Path,
) -> Result<Option<SignedPayload>> {
    let Some(private_key) = load_unencrypted_ed25519_key(key_path)? else {
        return Ok(None);
    };
    let digest = Sha512::digest(message);
    sign_prehash_pure_rust(namespace, digest.as_slice(), &private_key).map(Some)
}

fn try_sign_file_pure_rust(
    namespace: SignatureNamespace,
    file_path: &Path,
    key_path: &Path,
) -> Result<Option<SignedPayload>> {
    let Some(private_key) = load_unencrypted_ed25519_key(key_path)? else {
        return Ok(None);
    };
    let (_, sha512_digest, _) = hash_file_sha256_and_sha512(file_path)?;
    sign_prehash_pure_rust(namespace, &sha512_digest, &private_key).map(Some)
}

fn load_unencrypted_ed25519_key(key_path: &Path) -> Result<Option<PrivateKey>> {
    ensure_regular_non_symlink(key_path, "signing key")?;
    let raw = fs::read_to_string(key_path)
        .with_context(|| format!("failed to read signing key '{}'", key_path.display()))?;
    // A `.pub` key handle delegates to ssh-agent via `ssh-keygen -Y sign -U`.
    if !raw.contains("BEGIN OPENSSH PRIVATE KEY") {
        return Ok(None);
    }
    let key = match PrivateKey::from_openssh(&raw) {
        Ok(key) => key,
        Err(_) => return Ok(None),
    };
    if key.is_encrypted() || !key.algorithm().is_ed25519() {
        return Ok(None);
    }
    Ok(Some(key))
}

fn sign_prehash_pure_rust(
    namespace: SignatureNamespace,
    sha512_digest: &[u8],
    private_key: &PrivateKey,
) -> Result<SignedPayload> {
    let sig = SshSig::sign_prehash(
        private_key,
        namespace.as_str(),
        HashAlg::Sha512,
        sha512_digest,
    )
    .map_err(|err| anyhow::anyhow!("pure-Rust SSHSIG signing failed: {err}"))?;
    let pem = sig
        .to_pem(LineEnding::LF)
        .map_err(|err| anyhow::anyhow!("failed to encode SSHSIG PEM: {err}"))?;
    let pubkey = private_key.public_key();
    Ok(SignedPayload {
        pem,
        key_fingerprint: public_key_fingerprint(pubkey),
        short_key_id: short_key_id(pubkey),
        namespace,
    })
}

#[cfg(test)]
fn sign_bytes_with_ssh_keygen(
    namespace: SignatureNamespace,
    message: &[u8],
    key_source: &SigningKeySource,
    ssh_keygen_bin: &str,
) -> Result<SignedPayload> {
    let dir = crate::secure_io::create_private_temp_dir("hpc-compose-sign-")
        .context("failed to create private signing temp dir")?;
    let payload_path = dir.join("payload");
    let res = (|| {
        crate::secure_io::write(&payload_path, message, true)?;
        sign_file_with_ssh_keygen(namespace, &payload_path, key_source, ssh_keygen_bin)
    })();
    let _ = fs::remove_dir_all(&dir);
    res
}

fn sign_file_with_ssh_keygen(
    namespace: SignatureNamespace,
    file_path: &Path,
    key_source: &SigningKeySource,
    ssh_keygen_bin: &str,
) -> Result<SignedPayload> {
    let dir = crate::secure_io::create_private_temp_dir("hpc-compose-sign-")
        .context("failed to create private signing temp dir")?;
    let res = (|| {
        let (key_arg, use_agent) = match key_source {
            SigningKeySource::KeyPath(path) => {
                let raw = fs::read_to_string(path)
                    .with_context(|| format!("failed to read signing key '{}'", path.display()))?;
                let is_pub = !is_pem_private_key(&raw);
                (path.clone(), is_pub)
            }
            SigningKeySource::AgentPublicKey(pub_str) => {
                let pub_path = dir.join("agent.pub");
                crate::secure_io::write(&pub_path, format!("{pub_str}\n"), true)?;
                (pub_path, true)
            }
        };

        // Copy payload into our 0700 temp dir or pass it directly; `ssh-keygen -Y sign`
        // writes `<file>.sig` alongside the input file, so stage a symlink-free copy
        // in our temp dir for small files or check if we can write alongside.
        // Staging a hardlink or copy ensures we never pollute the target dir with `.sig`.
        let staged = dir.join("subject");
        if fs::hard_link(file_path, &staged).is_err() {
            fs::copy(file_path, &staged).with_context(|| {
                format!(
                    "failed to stage '{}' for ssh-keygen signing",
                    file_path.display()
                )
            })?;
        }
        let sig_out = dir.join("subject.sig");

        let mut cmd = Command::new(ssh_keygen_bin);
        cmd.env("SSH_ASKPASS_REQUIRE", "never")
            .arg("-Y")
            .arg("sign")
            .arg("-n")
            .arg(namespace.as_str())
            .arg("-f")
            .arg(&key_arg);
        if use_agent {
            cmd.arg("-U");
        }
        cmd.arg(&staged);

        let output = process_probe::run(
            &mut cmd,
            "ssh-keygen -Y sign",
            ProbeOptions {
                timeout: DEFAULT_SIGNING_TIMEOUT,
                ..ProbeOptions::default()
            },
        )
        .map_err(|err| {
            anyhow::anyhow!(
                "ssh-keygen signing failed ({}): {}; for non-interactive signing load your key in ssh-agent (`ssh-add`) or use an unencrypted Ed25519 signing key",
                key_source.display_label(),
                err.detail()
            )
        })?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
            bail!(
                "ssh-keygen -Y sign failed for '{}' ({}): {}; ensure OpenSSH >= 8.1 and load encrypted keys in ssh-agent (`ssh-add`) or pass an unencrypted Ed25519 key",
                key_source.display_label(),
                output.status,
                if stderr.is_empty() {
                    "no stderr output".to_string()
                } else {
                    stderr
                }
            );
        }
        let pem = read_sshsig_file_bounded(&sig_out)?;
        let (key_fingerprint, _) = inspect_sshsig_envelope(&pem)?;
        let sig = SshSig::from_pem(&pem)
            .map_err(|err| anyhow::anyhow!("ssh-keygen produced malformed SSHSIG: {err}"))?;
        let pubkey = PublicKey::new(sig.public_key().clone(), "");
        Ok(SignedPayload {
            pem,
            key_fingerprint,
            short_key_id: short_key_id(&pubkey),
            namespace,
        })
    })();
    let _ = fs::remove_dir_all(&dir);
    res
}

/// Verifies a detached `<image>.sshsig` sidecar for a container artifact
/// (`.sqsh` or `.sif`) in pure Rust using streaming SHA-512, returning a
/// [`ContainerVerificationReceipt`] on success.
pub(crate) fn verify_container_file_sshsig(
    image_path: &Path,
    sig_path: &Path,
    anchor: &LoadedTrustAnchor,
) -> Result<ContainerVerificationReceipt> {
    let pem = read_sshsig_file_bounded(sig_path)?;
    let (sha256_hex, sha512_digest, size_bytes) = hash_file_sha256_and_sha512(image_path)?;
    let now = unix_timestamp_now();
    let filename = sig_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("image.sshsig");
    let record: VerifiedSignatureRecord = verify_sshsig_prehash(
        filename,
        &pem,
        SignatureNamespace::ContainerV1,
        &sha512_digest,
        &anchor.signers,
        Some(now),
    )?;
    if !record.valid {
        bail!(
            "container signature verification failed for '{}': {}",
            image_path.display(),
            record
                .detail
                .unwrap_or_else(|| "invalid signature".to_string())
        );
    }
    Ok(ContainerVerificationReceipt {
        backend: VerificationBackendKind::SshSig,
        verified_artifact_sha256: sha256_hex,
        verified_artifact_size_bytes: size_bytes,
        verified_at_unix: now,
        principal: record.principal,
        key_fingerprint: record.key_fingerprint,
        namespace: record.namespace,
        trust_root_sha256: Some(anchor.trust_root_sha256.clone()),
        offline: true,
    })
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::Path;

    use ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};

    use super::*;

    #[cfg(unix)]
    fn write_executable_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;

        fs::write(path, body).expect("write script");
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod +x");
    }

    fn write_dummy_key(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create key dir");
        }
        fs::write(path, contents).expect("write key");
    }

    fn write_real_ed25519_keypair(
        dir: &Path,
        name: &str,
        seed: [u8; 32],
    ) -> (PathBuf, PathBuf, String) {
        let kp = Ed25519Keypair::from_seed(&seed);
        let priv_key = PrivateKey::new(kp.into(), "tester@cluster.example").expect("private key");
        let priv_path = dir.join(name);
        let pub_path = dir.join(format!("{name}.pub"));
        let pub_line = priv_key.public_key().to_openssh().expect("openssh pub");
        fs::write(
            &priv_path,
            priv_key.to_openssh(LineEnding::LF).expect("openssh priv"),
        )
        .expect("write priv");
        fs::write(&pub_path, format!("{pub_line}\n")).expect("write pub");
        (priv_path, pub_path, pub_line)
    }

    #[cfg(unix)]
    #[test]
    fn signing_key_discovery_follows_documented_precedence_and_agent_fallthrough() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path().join("home");
        let bin_dir = tmp.path().join("bin");
        let cwd = tmp.path().join("repo");
        fs::create_dir_all(&home).expect("home");
        fs::create_dir_all(&bin_dir).expect("bin");
        fs::create_dir_all(&cwd).expect("cwd");

        let flag_key = tmp.path().join("flag_key");
        let env_key = tmp.path().join("env_key");
        let settings_key = tmp.path().join("settings_key");
        let git_key = home.join(".ssh/git_signing_key");
        let default_key = home.join(".ssh/id_ed25519");
        for key in [&flag_key, &env_key, &settings_key, &git_key, &default_key] {
            write_dummy_key(key, "dummy-key\n");
        }

        let git_mode_file = tmp.path().join("git_mode");
        let agent_keys_file = tmp.path().join("agent_keys");

        // Fake `git` supporting `gpg.format` and `user.signingkey` controlled by `git_mode_file`.
        write_executable_script(
            &bin_dir.join("git"),
            &format!(
                r#"#!/bin/sh
mode="$(cat '{}' 2>/dev/null || echo off)"
if [ "$3" = "config" ] && [ "$4" = "gpg.format" ]; then
  case "$mode" in
    file|inline) echo "ssh"; exit 0 ;;
    openpgp) echo "openpgp"; exit 0 ;;
    *) exit 1 ;;
  esac
fi
if [ "$3" = "config" ] && [ "$4" = "user.signingkey" ]; then
  case "$mode" in
    file) echo "~/.ssh/git_signing_key"; exit 0 ;;
    inline) echo "key::ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGitInlineKey tester@git"; exit 0 ;;
    *) exit 1 ;;
  esac
fi
exit 1
"#,
                git_mode_file.display()
            ),
        );

        // Fake `ssh-add -L` controlled by `agent_keys_file`.
        write_executable_script(
            &bin_dir.join("ssh-add"),
            &format!(
                r#"#!/bin/sh
if [ "$1" = "-L" ] && [ -f '{}' ]; then
  cat '{}'
  exit 0
fi
exit 1
"#,
                agent_keys_file.display(),
                agent_keys_file.display()
            ),
        );

        let orig_path = env::var_os("PATH").unwrap_or_default();
        let mut combined_path = OsString::from(bin_dir.as_os_str());
        combined_path.push(":");
        combined_path.push(&orig_path);

        let make_env = |signing_key_env: Option<String>| DiscoveryEnv {
            signing_key_env,
            home: Some(home.clone()),
            path_override: Some(combined_path.as_os_str()),
        };

        // Seed all lower-priority layers simultaneously.
        fs::write(&git_mode_file, "file").expect("git mode");
        fs::write(
            &agent_keys_file,
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentSingleKey tester@agent\n",
        )
        .expect("agent single");

        // 1. Explicit `--sign-key` beats env, settings, git, agent, and default.
        let with_env = make_env(Some(env_key.to_string_lossy().into_owned()));
        assert_eq!(
            discover_signing_key_in_env(
                Some(&flag_key),
                Some(settings_key.to_str().unwrap()),
                &cwd,
                &with_env,
            )
            .expect("flag precedence"),
            SigningKeySource::KeyPath(flag_key.clone())
        );

        // 2. `HPC_COMPOSE_SIGNING_KEY` beats settings, git, agent, and default.
        assert_eq!(
            discover_signing_key_in_env(
                None,
                Some(settings_key.to_str().unwrap()),
                &cwd,
                &with_env,
            )
            .expect("env precedence"),
            SigningKeySource::KeyPath(env_key.clone())
        );

        // 3. `HPC_COMPOSE_SIGNING_KEY=auto` falls through to settings `trust.signing_key`.
        let auto_env = make_env(Some("auto".to_string()));
        assert_eq!(
            discover_signing_key_in_env(
                None,
                Some(settings_key.to_str().unwrap()),
                &cwd,
                &auto_env,
            )
            .expect("settings precedence"),
            SigningKeySource::KeyPath(settings_key.clone())
        );

        // 4. Settings `"auto"` (or None) falls through to `git config` (`gpg.format = ssh` + tilde expansion).
        let no_env = make_env(None);
        assert_eq!(
            discover_signing_key_in_env(None, Some("auto"), &cwd, &no_env)
                .expect("git file key precedence"),
            SigningKeySource::KeyPath(git_key.clone())
        );

        // 4b. `git config user.signingkey` with `key::` inline public key returns AgentPublicKey.
        fs::write(&git_mode_file, "inline").expect("git inline mode");
        assert_eq!(
            discover_signing_key_in_env(None, None, &cwd, &no_env).expect("git inline key"),
            SigningKeySource::AgentPublicKey(
                "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGitInlineKey tester@git".to_string()
            )
        );

        // 5. Non-ssh `gpg.format` ignores git and falls through to single unambiguous ssh-agent key.
        fs::write(&git_mode_file, "openpgp").expect("git openpgp mode");
        assert_eq!(
            discover_signing_key_in_env(None, None, &cwd, &no_env).expect("single agent key"),
            SigningKeySource::AgentPublicKey(
                "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentSingleKey tester@agent".to_string()
            )
        );

        // 6. Ambiguous ssh-agent (2 keys) MUST fall through to `~/.ssh/id_ed25519`.
        fs::write(
            &agent_keys_file,
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentKeyOne one@agent\nssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentKeyTwo two@agent\n",
        )
        .expect("agent ambiguous");
        assert_eq!(
            discover_signing_key_in_env(None, None, &cwd, &no_env)
                .expect("ambiguous agent falls through"),
            SigningKeySource::KeyPath(default_key.clone())
        );

        // 7. Empty ssh-agent and missing `~/.ssh/id_ed25519` returns a clear error.
        fs::write(&agent_keys_file, "# comment only\n\n").expect("empty agent");
        fs::remove_file(&default_key).expect("remove default key");
        let err = discover_signing_key_in_env(None, None, &cwd, &no_env).expect_err("no key");
        assert!(
            err.to_string().contains("no SSH signing key found"),
            "unexpected error: {err}"
        );

        // 8. Live `discover_signing_key` entrypoint honors explicit flag without mutating PATH/HOME.
        assert_eq!(
            discover_signing_key(Some(&flag_key), None, &cwd).expect("live flag"),
            SigningKeySource::KeyPath(flag_key)
        );
    }

    #[cfg(unix)]
    #[test]
    fn sign_file_with_ssh_keygen_invokes_binary_with_expected_flags_and_parses_sshsig() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (priv_path, pub_path, pub_line) =
            write_real_ed25519_keypair(tmp.path(), "id_ed25519", [7u8; 32]);
        let subject = tmp.path().join("artifact.tar.gz");
        fs::write(&subject, b"payload bytes for ssh-keygen fallback test").expect("write subject");

        // Pre-generate a real valid SSHSIG PEM using pure-Rust signing so the
        // fake `ssh-keygen` script writes a genuine parseable signature file.
        let reference = sign_file(
            SignatureNamespace::TarballV1,
            &subject,
            &SigningKeySource::KeyPath(priv_path),
            "unused",
        )
        .expect("generate reference sshsig");
        let fixture_sig = tmp.path().join("fixture.sshsig");
        fs::write(&fixture_sig, &reference.pem).expect("write fixture sig");

        let argv_log = tmp.path().join("ssh_keygen_argv.log");
        let fake_ssh_keygen = tmp.path().join("fake-ssh-keygen");
        write_executable_script(
            &fake_ssh_keygen,
            &format!(
                r#"#!/bin/sh
set -eu
printf 'ASKPASS=%s\nARGS=%s\n' "${{SSH_ASKPASS_REQUIRE:-}}" "$*" >> '{}'
last=""
for arg in "$@"; do
  last="$arg"
done
cp '{}' "${{last}}.sig"
"#,
                argv_log.display(),
                fixture_sig.display()
            ),
        );

        // 1. Agent public-key signing passes `-U`, writes temp `agent.pub`, and parses PEM.
        let agent_signed = sign_file(
            SignatureNamespace::TarballV1,
            &subject,
            &SigningKeySource::AgentPublicKey(pub_line),
            fake_ssh_keygen.to_str().unwrap(),
        )
        .expect("agent ssh-keygen sign");
        assert_eq!(agent_signed.key_fingerprint, reference.key_fingerprint);
        assert_eq!(agent_signed.short_key_id, reference.short_key_id);
        assert_eq!(agent_signed.namespace, SignatureNamespace::TarballV1);

        // 2. `.pub` file KeyPath delegates via ssh-keygen `-U` (pure-Rust skips `.pub`).
        let pub_signed = sign_file(
            SignatureNamespace::TarballV1,
            &subject,
            &SigningKeySource::KeyPath(pub_path.clone()),
            fake_ssh_keygen.to_str().unwrap(),
        )
        .expect("pub file ssh-keygen sign");
        assert_eq!(pub_signed.key_fingerprint, reference.key_fingerprint);

        // 3. Encrypted private key header triggers `sign_file_with_ssh_keygen` WITHOUT `-U`.
        let fake_encrypted_key = tmp.path().join("encrypted_key");
        fs::write(
            &fake_encrypted_key,
            "-----BEGIN OPENSSH PRIVATE KEY-----\nnot-an-unencrypted-key\n-----END OPENSSH PRIVATE KEY-----\n",
        )
        .expect("write fake encrypted key");
        let enc_signed = sign_file(
            SignatureNamespace::TarballV1,
            &subject,
            &SigningKeySource::KeyPath(fake_encrypted_key),
            fake_ssh_keygen.to_str().unwrap(),
        )
        .expect("encrypted key ssh-keygen sign");
        assert_eq!(enc_signed.key_fingerprint, reference.key_fingerprint);

        let log = fs::read_to_string(&argv_log).expect("read argv log");
        let arg_lines: Vec<&str> = log.lines().collect();
        assert_eq!(
            arg_lines.len(),
            6,
            "expected 3 invocations (ASKPASS + ARGS each):\n{log}"
        );
        assert_eq!(arg_lines[0], "ASKPASS=never");
        assert!(
            arg_lines[1].contains("-Y sign -n hpc-compose:tarball:v1 -f ")
                && arg_lines[1].contains("agent.pub -U "),
            "agent invocation missing -U or namespace: {}",
            arg_lines[1]
        );
        assert_eq!(arg_lines[2], "ASKPASS=never");
        assert!(
            arg_lines[3].contains("-U "),
            ".pub key path must pass -U: {}",
            arg_lines[3]
        );
        assert_eq!(arg_lines[4], "ASKPASS=never");
        assert!(
            !arg_lines[5].contains(" -U "),
            "encrypted private key path must not pass -U: {}",
            arg_lines[5]
        );

        // 4. Non-zero `ssh-keygen` failure surfaces stderr and actionable remediation.
        let failing_keygen = tmp.path().join("failing-ssh-keygen");
        write_executable_script(
            &failing_keygen,
            "#!/bin/sh\necho 'agent refused operation' >&2\nexit 2\n",
        );
        let err = sign_file(
            SignatureNamespace::TarballV1,
            &subject,
            &SigningKeySource::KeyPath(pub_path),
            failing_keygen.to_str().unwrap(),
        )
        .expect_err("failing ssh-keygen must error");
        assert!(
            err.to_string().contains("agent refused operation")
                && err.to_string().contains("ssh-keygen -Y sign failed"),
            "unexpected failure message: {err}"
        );
    }

    #[test]
    fn expand_tilde_ignores_empty_or_relative_home_and_pem_detector_matches_all_private_headers() {
        let tilde = Path::new("~/.ssh/id_ed25519");
        assert_eq!(expand_tilde_path(tilde, None), tilde);
        assert_eq!(expand_tilde_path(tilde, Some(Path::new(""))), tilde);
        assert_eq!(
            expand_tilde_path(tilde, Some(Path::new("relative/home"))),
            tilde
        );
        assert_eq!(
            expand_tilde_path(tilde, Some(Path::new("/home/alice"))),
            PathBuf::from("/home/alice/.ssh/id_ed25519")
        );

        for pem in [
            "-----BEGIN OPENSSH PRIVATE KEY-----\n...",
            "-----BEGIN PRIVATE KEY-----\n...",
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\n...",
            "-----BEGIN RSA PRIVATE KEY-----\n...",
            "-----BEGIN EC PRIVATE KEY-----\n...",
        ] {
            assert!(
                is_pem_private_key(pem),
                "expected PEM private key detection for: {pem}"
            );
        }
        for not_private in [
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest user@host",
            "-----BEGIN PUBLIC KEY-----\n...",
        ] {
            assert!(
                !is_pem_private_key(not_private),
                "public key must not be classified as private PEM: {not_private}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn git_signing_key_supports_relative_and_bare_pubkeys_and_errors_on_missing_or_symlink() {
        use std::os::unix::fs::symlink;

        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path().join("home");
        let bin_dir = tmp.path().join("bin");
        let cwd = tmp.path().join("repo");
        fs::create_dir_all(&home).expect("home");
        fs::create_dir_all(&bin_dir).expect("bin");
        fs::create_dir_all(&cwd).expect("cwd");

        // Plant both an ssh-agent key and a default `~/.ssh/id_ed25519` to prove
        // an invalid configured git `user.signingkey` fails loudly instead of
        // silently falling through.
        let default_key = home.join(".ssh/id_ed25519");
        write_dummy_key(&default_key, "default-key\n");

        let rel_key = cwd.join("keys/repo_signing_key");
        write_dummy_key(&rel_key, "repo-key\n");

        let symlink_target = tmp.path().join("outside_key");
        write_dummy_key(&symlink_target, "outside\n");
        let symlink_key = cwd.join("keys/symlink_key");
        symlink(&symlink_target, &symlink_key).expect("symlink key");

        let git_key_file = tmp.path().join("git_key_value");
        write_executable_script(
            &bin_dir.join("git"),
            &format!(
                r#"#!/bin/sh
if [ "$3" = "config" ] && [ "$4" = "gpg.format" ]; then
  echo "ssh"
  exit 0
fi
if [ "$3" = "config" ] && [ "$4" = "user.signingkey" ]; then
  cat '{}'
  exit 0
fi
exit 1
"#,
                git_key_file.display()
            ),
        );
        write_executable_script(
            &bin_dir.join("ssh-add"),
            "#!/bin/sh\necho 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFallbackAgent fallback@agent'\n",
        );

        let orig_path = env::var_os("PATH").unwrap_or_default();
        let mut combined_path = OsString::from(bin_dir.as_os_str());
        combined_path.push(":");
        combined_path.push(&orig_path);
        let disc_env = DiscoveryEnv {
            signing_key_env: None,
            home: Some(home),
            path_override: Some(combined_path.as_os_str()),
        };

        // 1. Relative `user.signingkey` resolves against `cwd`.
        fs::write(&git_key_file, "keys/repo_signing_key\n").expect("write rel");
        assert_eq!(
            discover_signing_key_in_env(None, None, &cwd, &disc_env).expect("relative git key"),
            SigningKeySource::KeyPath(rel_key)
        );

        // 2. Bare OpenSSH public keys are accepted as AgentPublicKey.
        for bare in [
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIBareEd25519 user@git",
            "sk-ssh-ed25519@openssh.com AAAAGnNrLXNzaC1lZDI1NTE5AAAAIBareSk user@git",
            "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABgQC user@git",
            "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTY= user@git",
        ] {
            fs::write(&git_key_file, format!("{bare}\n")).expect("write bare");
            assert_eq!(
                discover_signing_key_in_env(None, None, &cwd, &disc_env).expect("bare pubkey"),
                SigningKeySource::AgentPublicKey(bare.to_string())
            );
        }

        // 3. Missing configured git key returns an explicit error (no silent fallthrough).
        fs::write(&git_key_file, "keys/does_not_exist\n").expect("write missing");
        let missing_err =
            discover_signing_key_in_env(None, None, &cwd, &disc_env).expect_err("missing git key");
        assert!(
            missing_err
                .to_string()
                .contains("git config user.signingkey"),
            "unexpected missing error: {missing_err}"
        );

        // 4. Symlink configured git key is rejected (no silent fallthrough).
        fs::write(&git_key_file, "keys/symlink_key\n").expect("write symlink");
        let symlink_err =
            discover_signing_key_in_env(None, None, &cwd, &disc_env).expect_err("symlink git key");
        assert!(
            symlink_err.to_string().contains("refusing to read symlink"),
            "unexpected symlink error: {symlink_err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn rsa_and_ec_pem_private_keys_do_not_pass_agent_flag_to_ssh_keygen() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let (priv_path, _, _) = write_real_ed25519_keypair(tmp.path(), "id_ed25519", [9u8; 32]);
        let subject = tmp.path().join("payload.bin");
        fs::write(&subject, b"pem-private-key-test").expect("write subject");
        let reference = sign_file(
            SignatureNamespace::TarballV1,
            &subject,
            &SigningKeySource::KeyPath(priv_path),
            "unused",
        )
        .expect("reference sig");
        let fixture_sig = tmp.path().join("fixture.sshsig");
        fs::write(&fixture_sig, &reference.pem).expect("write fixture sig");

        let argv_log = tmp.path().join("argv.log");
        let fake_keygen = tmp.path().join("fake-ssh-keygen");
        write_executable_script(
            &fake_keygen,
            &format!(
                r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> '{}'
last=""
for arg in "$@"; do
  last="$arg"
done
cp '{}' "${{last}}.sig"
"#,
                argv_log.display(),
                fixture_sig.display()
            ),
        );

        for (name, header) in [
            (
                "rsa_key",
                "-----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY-----\n",
            ),
            (
                "ec_key",
                "-----BEGIN EC PRIVATE KEY-----\nabc\n-----END EC PRIVATE KEY-----\n",
            ),
            (
                "enc_pkcs8_key",
                "-----BEGIN ENCRYPTED PRIVATE KEY-----\nabc\n-----END ENCRYPTED PRIVATE KEY-----\n",
            ),
        ] {
            let key_path = tmp.path().join(name);
            fs::write(&key_path, header).expect("write pem key");
            sign_file(
                SignatureNamespace::TarballV1,
                &subject,
                &SigningKeySource::KeyPath(key_path),
                fake_keygen.to_str().unwrap(),
            )
            .unwrap_or_else(|err| panic!("{name} sign failed: {err}"));
        }

        let log = fs::read_to_string(&argv_log).expect("read log");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 3, "expected 3 invocations:\n{log}");
        for line in lines {
            assert!(
                !line.contains(" -U "),
                "PEM private key must not pass -U to ssh-keygen: {line}"
            );
        }
    }
}
