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

/// Smart SSH signing key auto-discovery chain:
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
#[path = "ssh_sig_tests.rs"]
mod tests;
