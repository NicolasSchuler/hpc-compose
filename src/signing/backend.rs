//! Shared types, streaming digest helpers, and trust-anchor loaders for
//! `crate::signing`. Leaf submodule inside the `signing` DAG.

use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256, Sha512};

use crate::trust::{
    AllowedSigner, MAX_SIGNATURE_FILE_BYTES, SignatureNamespace, allowed_signer_from_pubkey,
    parse_allowed_signers, sha256_hex,
};

/// Default timeout for signing/verification helper subprocesses (`ssh-keygen`,
/// `cosign`, `apptainer verify`, `ssh-add`).
pub(crate) const DEFAULT_SIGNING_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum size of a `.pub` or `allowed_signers` trust-anchor file (`1 MiB`).
const MAX_TRUST_FILE_BYTES: u64 = 1024 * 1024;

/// Resolved signing key handle chosen by auto-discovery or explicit flag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SigningKeySource {
    /// Path to an OpenSSH private key (or `.pub` key backed by `ssh-agent`).
    KeyPath(PathBuf),
    /// Public key string resolved from `ssh-agent` (`ssh-add -L`), signed via
    /// `ssh-keygen -Y sign -U` with a temporary `.pub` file.
    AgentPublicKey(String),
}

impl SigningKeySource {
    /// Human-readable description of where the key came from.
    #[must_use]
    pub(crate) fn display_label(&self) -> String {
        match self {
            Self::KeyPath(path) => path.display().to_string(),
            Self::AgentPublicKey(_) => "ssh-agent".to_string(),
        }
    }
}

/// Output of signing a payload with an SSH key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SignedPayload {
    /// PEM-encoded `SSHSIG` document.
    pub(crate) pem: String,
    /// Canonical `SHA256:...` public-key fingerprint of the signing key.
    pub(crate) key_fingerprint: String,
    /// Deterministic 16-hex short key ID for detached signature filenames.
    pub(crate) short_key_id: String,
    /// OpenSSH `SSHSIG` namespace bound into the signature.
    pub(crate) namespace: SignatureNamespace,
}

/// Loaded trust policy for verifying detached signatures.
#[derive(Debug, Clone)]
pub(crate) struct LoadedTrustAnchor {
    /// Parsed authorized signers.
    pub(crate) signers: Vec<AllowedSigner>,
    /// Lowercase hex SHA-256 of the raw trust-anchor bytes (recorded on receipts).
    pub(crate) trust_root_sha256: String,
    /// Human-readable source description for CLI output.
    pub(crate) source_label: String,
}

/// Rejects symlinks, FIFOs, sockets, and devices at `path`, returning metadata
/// only for a regular file.
pub(crate) fn ensure_regular_non_symlink(path: &Path, label: &str) -> Result<fs::Metadata> {
    let meta = fs::symlink_metadata(path)
        .with_context(|| format!("failed to inspect {label} '{}'", path.display()))?;
    if meta.file_type().is_symlink() {
        bail!(
            "refusing to read symlink at {label} '{}' (symlinks are disallowed in trust paths)",
            path.display()
        );
    }
    if !meta.file_type().is_file() {
        bail!(
            "{label} '{}' must be a regular file (found non-regular file type)",
            path.display()
        );
    }
    Ok(meta)
}

/// Reads a small regular UTF-8 trust/signature file with symlink and size guards.
pub(crate) fn read_bounded_utf8_file(path: &Path, label: &str, max_bytes: u64) -> Result<String> {
    let meta = ensure_regular_non_symlink(path, label)?;
    if meta.len() > max_bytes {
        bail!(
            "{label} '{}' exceeds maximum permitted size ({} bytes > {} bytes)",
            path.display(),
            meta.len(),
            max_bytes
        );
    }
    fs::read_to_string(path).with_context(|| format!("failed to read {label} '{}'", path.display()))
}

/// Reads a detached `.sshsig` file enforcing symlink and 64 KiB DoS guards.
pub(crate) fn read_sshsig_file_bounded(path: &Path) -> Result<String> {
    read_bounded_utf8_file(path, "signature file", MAX_SIGNATURE_FILE_BYTES)
}

/// Streams a regular non-symlink file once, computing `(sha256_hex, sha512_bytes, size_bytes)`
/// in constant memory so multi-GB `.sqsh`/`.sif` images never buffer in RAM.
pub(crate) fn hash_file_sha256_and_sha512(path: &Path) -> Result<(String, [u8; 64], u64)> {
    let meta = ensure_regular_non_symlink(path, "signed file")?;
    let mut file =
        File::open(path).with_context(|| format!("failed to open '{}'", path.display()))?;
    let mut sha256 = Sha256::new();
    let mut sha512 = Sha512::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .with_context(|| format!("failed to read '{}'", path.display()))?;
        if n == 0 {
            break;
        }
        sha256.update(&buf[..n]);
        sha512.update(&buf[..n]);
        total += n as u64;
    }
    let sha256_hex = hex::encode(sha256.finalize());
    let sha512_raw: [u8; 64] = sha512.finalize().into();
    Ok((sha256_hex, sha512_raw, total.max(meta.len())))
}

/// Loads a trust anchor from either a plain `.pub` key (file path or inline
/// OpenSSH public key string) or an OpenSSH `allowed_signers` file.
pub(crate) fn load_trust_anchor(
    verify_key: Option<&str>,
    allowed_signers: Option<&Path>,
    default_namespaces: &[SignatureNamespace],
) -> Result<Option<LoadedTrustAnchor>> {
    match (verify_key, allowed_signers) {
        (Some(_), Some(_)) => {
            bail!("--verify-key and --allowed-signers cannot be combined; pass one trust source")
        }
        (Some(raw_key), None) => {
            let trimmed = raw_key.trim();
            if trimmed.is_empty() {
                bail!("--verify-key must not be empty");
            }
            let (content, label) = if looks_like_inline_pubkey(trimmed) {
                (trimmed.to_string(), "inline public key".to_string())
            } else {
                let path = Path::new(trimmed);
                let text = read_bounded_utf8_file(path, "verify key", MAX_TRUST_FILE_BYTES)?;
                (text, path.display().to_string())
            };
            let signer = allowed_signer_from_pubkey("verify-key", &content, default_namespaces)
                .with_context(|| format!("failed to parse public key from {label}"))?;
            Ok(Some(LoadedTrustAnchor {
                trust_root_sha256: sha256_hex(content.as_bytes()),
                signers: vec![signer],
                source_label: label,
            }))
        }
        (None, Some(path)) => {
            let content = read_bounded_utf8_file(path, "allowed_signers", MAX_TRUST_FILE_BYTES)?;
            let signers = parse_allowed_signers(&content)
                .with_context(|| format!("failed to parse allowed_signers '{}'", path.display()))?;
            if signers.is_empty() {
                bail!(
                    "allowed_signers '{}' contains no signer entries",
                    path.display()
                );
            }
            Ok(Some(LoadedTrustAnchor {
                trust_root_sha256: sha256_hex(content.as_bytes()),
                signers,
                source_label: path.display().to_string(),
            }))
        }
        (None, None) => Ok(None),
    }
}

fn looks_like_inline_pubkey(raw: &str) -> bool {
    raw.starts_with("ssh-")
        || raw.starts_with("ecdsa-sha2-")
        || raw.starts_with("sk-ssh-")
        || raw.starts_with("sk-ecdsa-sha2-")
}
