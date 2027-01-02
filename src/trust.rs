//! Pure, zero-I/O cryptographic trust primitives for `hpc-compose`.
//!
//! This module lives in Layer 0b (`domain` + `ssh-key` only, zero filesystem or
//! subprocess access) and owns:
//!
//! - Canonical OpenSSH `SSHSIG` namespaces enforcing role separation across
//!   containers, run bundles, tarballs, and standalone artifact bundles.
//! - Serializable trust reports and container verification receipts kept
//!   strictly additive under `OUTPUT_SCHEMA_VERSION = 1`.
//! - Pure-Rust `SSHSIG` verification (`ssh-key`) and strict OpenSSH
//!   `allowed_signers` parsing (failing closed on unsupported directives).
//! - OCI reference canonicalization across Enroot `#` and Cosign.

use anyhow::{Context, Result, bail};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, Sha512};
use ssh_key::{HashAlg, PublicKey, SshSig};

/// Maximum permitted byte size of a single detached signature file (`64 KiB`).
pub(crate) const MAX_SIGNATURE_FILE_BYTES: u64 = 64 * 1024;

/// Maximum permitted number of signature files in one `SIGNATURES/` directory.
pub(crate) const MAX_SIGNATURES_PER_TARGET: usize = 64;

/// Canonical OpenSSH `SSHSIG` namespaces enforcing role separation.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SignatureNamespace {
    /// Container image sidecars (`<image>.sqsh.sshsig` / `<image>.sif.sshsig`).
    ContainerV1,
    /// Sealed run-evidence bundle (`<bundle>/SHA256SUMS`).
    BundleV1,
    /// Sealed run-evidence tarball checksum (`<bundle>.tar.gz.sha256`).
    TarballV1,
    /// Standalone exported artifact bundle checksum (`_hpc-compose/bundles/<name>.sha256`).
    ArtifactV1,
    /// Independent witness co-signature (reserved for future Option 3 multi-party quorum).
    WitnessV1,
}

impl SignatureNamespace {
    /// Returns the exact OpenSSH `SSHSIG` namespace string.
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::ContainerV1 => "hpc-compose:container:v1",
            Self::BundleV1 => "hpc-compose:bundle:v1",
            Self::TarballV1 => "hpc-compose:tarball:v1",
            Self::ArtifactV1 => "hpc-compose:artifact:v1",
            Self::WitnessV1 => "hpc-compose:witness:v1",
        }
    }
}

/// Cryptographic verifier mechanism recorded on a [`ContainerVerificationReceipt`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VerificationBackendKind {
    /// Digest-only pin verification (`@sha256:` without external signature check).
    DigestOnly,
    /// Detached OpenSSH `SSHSIG` sidecar (`<image>.sshsig`).
    SshSig,
    /// Native Apptainer/Singularity `.sif` embedded signature verification.
    ApptainerSif,
    /// Air-gapped keyed Cosign verification (`cosign verify --key --insecure-ignore-tlog=true`).
    CosignOffline,
    /// Keyless OIDC Cosign verification (`--certificate-identity` + `--certificate-oidc-issuer`).
    CosignKeyless,
}

/// Opt-in container verification enforcement policy.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ContainerTrustPolicy {
    /// Container verification disabled (default).
    #[default]
    Off,
    /// Verify when possible and warn on failures without blocking launch.
    Warn,
    /// Require verified base images; allow tracked `prepare` derivation from verified bases.
    BlessedBase,
    /// Require the final executed runtime image itself to be verified.
    BlessedOnly,
}

impl ContainerTrustPolicy {
    /// Returns `true` when verification failures must fail closed.
    #[must_use]
    pub const fn is_enforcing(self) -> bool {
        matches!(self, Self::BlessedBase | Self::BlessedOnly)
    }

    /// Returns `true` when any verification policy is active.
    #[must_use]
    pub const fn is_active(self) -> bool {
        !matches!(self, Self::Off)
    }

    /// Returns the canonical snake_case label for diagnostics and receipts.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Warn => "warn",
            Self::BlessedBase => "blessed_base",
            Self::BlessedOnly => "blessed_only",
        }
    }
}

/// Cryptographic receipt persisted when a container artifact is verified.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct ContainerVerificationReceipt {
    /// Verification mechanism that produced this receipt.
    pub backend: VerificationBackendKind,
    /// Lowercase hex SHA-256 of the verified `.sqsh` or `.sif` artifact on disk.
    pub verified_artifact_sha256: String,
    /// Byte length of the verified artifact on disk.
    pub verified_artifact_size_bytes: u64,
    /// Unix timestamp (seconds) when verification succeeded.
    pub verified_at_unix: u64,
    /// Signer principal or certificate identity.
    pub principal: String,
    /// Signer public-key SHA-256 fingerprint (e.g. `SHA256:...`).
    pub key_fingerprint: String,
    /// Verification namespace or trust domain (e.g. `hpc-compose:container:v1`).
    pub namespace: String,
    /// Lowercase hex SHA-256 of the trust root (public key or `allowed_signers`) used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_root_sha256: Option<String>,
    /// Whether verification completed without network access.
    pub offline: bool,
}

/// Overall detached signature status reported during verification.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SignatureStatus {
    /// No detached signatures are present.
    Unsigned,
    /// Detached signature files exist but no verification key/policy was supplied.
    PresentUnverified,
    /// Detached signature(s) verified cleanly against the supplied key/policy.
    Verified,
    /// Signature verification failed or policy was not satisfied.
    Failed,
}

/// Outcome for one detached signature file checked during verification.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct VerifiedSignatureRecord {
    /// Signature filename (e.g. `01-author-0123456789abcdef.sshsig`).
    pub filename: String,
    /// Matched signer principal from `allowed_signers` or `--verify-key`.
    pub principal: String,
    /// SHA-256 fingerprint of the signature's public key (`SHA256:...`).
    pub key_fingerprint: String,
    /// OpenSSH `SSHSIG` namespace carried inside the signature envelope.
    pub namespace: String,
    /// Whether cryptographic verification succeeded against the supplied trust anchor.
    pub valid: bool,
    /// Optional failure or status explanation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Per-service container trust check summary inside a [`BundleTrustReport`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct ServiceContainerTrustVerdict {
    /// Service name.
    pub service: String,
    /// Policy evaluated for this service.
    pub policy: ContainerTrustPolicy,
    /// Whether the recorded container verification receipt satisfied `policy`.
    pub satisfied: bool,
    /// Human-readable summary of what was checked.
    pub detail: String,
}

/// Combined cryptographic verification report for a bundle or artifact export.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct BundleTrustReport {
    /// Lowercase hex SHA-256 of the signed root checksum manifest (`SHA256SUMS` or `<name>.sha256`).
    pub bundle_root_sha256: String,
    /// Overall signature status (`unsigned`, `present_unverified`, `verified`, `failed`).
    pub signature_status: SignatureStatus,
    /// Author signature verification records (`hpc-compose:bundle:v1` / `artifact:v1` / `tarball:v1`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub author_signatures: Vec<VerifiedSignatureRecord>,
    /// Reserved witness signature verification records (`hpc-compose:witness:v1`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub witness_signatures: Vec<VerifiedSignatureRecord>,
    /// Per-service container verification verdicts when recorded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub container_chain: Vec<ServiceContainerTrustVerdict>,
    /// Whether the active verification policy was satisfied.
    pub policy_satisfied: bool,
    /// Detailed failure reasons when `policy_satisfied == false`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<String>,
}

/// Parsed entry from an OpenSSH `allowed_signers` file or plain `.pub` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AllowedSigner {
    /// Signer principal identifier (e.g. `alice@inst.edu` or `cli-verify-key`).
    pub(crate) principal: String,
    /// Permitted `SSHSIG` namespaces (`empty` means unrestricted).
    pub(crate) namespaces: Vec<String>,
    /// Optional inclusive start of key validity window (UTC Unix seconds).
    pub(crate) valid_after: Option<u64>,
    /// Optional inclusive end of key validity window (UTC Unix seconds).
    pub(crate) valid_before: Option<u64>,
    /// Parsed SSH public key.
    pub(crate) public_key: PublicKey,
    /// Canonical `SHA256:...` fingerprint of `public_key`.
    pub(crate) key_fingerprint: String,
}

impl AllowedSigner {
    /// Returns `true` when this signer permits `namespace`.
    #[must_use]
    pub(crate) fn permits_namespace(&self, namespace: &str) -> bool {
        self.namespaces.is_empty() || self.namespaces.iter().any(|ns| ns == namespace)
    }

    /// Returns `true` when `verify_time_unix` falls inside `[valid_after, valid_before]`.
    #[must_use]
    pub(crate) fn is_valid_at(&self, verify_time_unix: Option<u64>) -> bool {
        let Some(ts) = verify_time_unix else {
            return true;
        };
        if let Some(after) = self.valid_after
            && ts < after
        {
            return false;
        }
        if let Some(before) = self.valid_before
            && ts > before
        {
            return false;
        }
        true
    }
}

/// Computes the canonical OpenSSH `SHA256:...` fingerprint of a public key.
#[must_use]
pub(crate) fn public_key_fingerprint(key: &PublicKey) -> String {
    key.fingerprint(HashAlg::Sha256).to_string()
}

/// Computes a deterministic 16-hex-character short key identifier from a public
/// key's wire bytes (used for detached signature filenames such as
/// `01-author-<fp16>.sshsig`).
#[must_use]
pub(crate) fn short_key_id(key: &PublicKey) -> String {
    let mut hasher = Sha256::new();
    hasher.update(public_key_fingerprint(key).as_bytes());
    let digest = hex::encode(hasher.finalize());
    digest[..16].to_string()
}

/// Computes lowercase hex SHA-256 of raw bytes (used for `trust_root_sha256` and
/// `bundle_root_sha256`).
#[must_use]
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Builds a namespace-scoped [`AllowedSigner`] from a plain OpenSSH `.pub` key
/// string (e.g. `ssh-ed25519 AAAAC3... alice@host`).
///
/// # Errors
///
/// Returns an error if `pubkey_str` is not a valid OpenSSH public key.
pub(crate) fn allowed_signer_from_pubkey(
    default_principal: &str,
    pubkey_str: &str,
    namespaces: &[SignatureNamespace],
) -> Result<AllowedSigner> {
    let trimmed = pubkey_str.trim();
    let public_key = PublicKey::from_openssh(trimmed)
        .map_err(|err| anyhow::anyhow!("invalid OpenSSH public key: {err}"))?;
    let principal = public_key
        .comment()
        .as_str()
        .ok()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| default_principal.to_string(), str::to_string);
    let key_fingerprint = public_key_fingerprint(&public_key);
    Ok(AllowedSigner {
        principal,
        namespaces: namespaces
            .iter()
            .map(|ns| ns.as_str().to_string())
            .collect(),
        valid_after: None,
        valid_before: None,
        public_key,
        key_fingerprint,
    })
}

/// Parses an OpenSSH `allowed_signers` file strictly.
///
/// Supports `namespaces="..."`, `valid-after="..."`, and `valid-before="..."`
/// options and **fails closed** on unsupported directives (such as
/// `cert-authority`) rather than silently ignoring them.
///
/// # Errors
///
/// Returns an error on malformed lines, unsupported options, invalid
/// timestamps, or invalid public keys.
pub(crate) fn parse_allowed_signers(content: &str) -> Result<Vec<AllowedSigner>> {
    let mut signers = Vec::new();
    for (idx, raw_line) in content.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (principals_tok, rest) = split_first_ws(line)
            .ok_or_else(|| anyhow::anyhow!("allowed_signers:{line_no}: missing public key"))?;
        let principals: Vec<&str> = principals_tok
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .collect();
        if principals.is_empty() {
            bail!("allowed_signers:{line_no}: empty principal list");
        }

        let (options_str, key_rest) = split_options_and_key(rest, line_no)?;
        let (namespaces, valid_after, valid_before) = if let Some(opts) = options_str {
            parse_allowed_signers_options(opts, line_no)?
        } else {
            (Vec::new(), None, None)
        };
        let public_key = PublicKey::from_openssh(key_rest.trim()).map_err(|err| {
            anyhow::anyhow!("allowed_signers:{line_no}: invalid SSH public key: {err}")
        })?;
        let key_fingerprint = public_key_fingerprint(&public_key);
        for principal in principals {
            signers.push(AllowedSigner {
                principal: principal.to_string(),
                namespaces: namespaces.clone(),
                valid_after,
                valid_before,
                public_key: public_key.clone(),
                key_fingerprint: key_fingerprint.clone(),
            });
        }
    }
    Ok(signers)
}

fn split_first_ws(input: &str) -> Option<(&str, &str)> {
    let trimmed = input.trim_start();
    let idx = trimmed.find(char::is_whitespace)?;
    let (head, tail) = trimmed.split_at(idx);
    let tail = tail.trim_start();
    if tail.is_empty() {
        None
    } else {
        Some((head, tail))
    }
}

/// Canonical OpenSSH public-key algorithm prefixes recognized for inline
/// public keys and `allowed_signers` lines.
pub(crate) const OPENSSH_PUBLIC_KEY_PREFIXES: &[&str] =
    &["ssh-", "ecdsa-sha2-", "sk-ssh-", "sk-ecdsa-sha2-"];

/// Returns `true` when `token` begins with a recognized OpenSSH public-key
/// algorithm prefix.
#[must_use]
pub(crate) fn has_openssh_pubkey_prefix(token: &str) -> bool {
    OPENSSH_PUBLIC_KEY_PREFIXES
        .iter()
        .any(|prefix| token.starts_with(prefix))
}

fn split_options_and_key(rest: &str, line_no: usize) -> Result<(Option<&str>, &str)> {
    let trimmed = rest.trim_start();
    // Read first whitespace-delimited token respecting double quotes (options
    // never contain unquoted spaces, e.g. `namespaces="a,b",valid-after="20260101"`).
    let mut in_quotes = false;
    let mut end = trimmed.len();
    for (idx, ch) in trimmed.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            c if c.is_whitespace() && !in_quotes => {
                end = idx;
                break;
            }
            _ => {}
        }
    }
    if in_quotes {
        bail!("allowed_signers:{line_no}: unclosed quote in options");
    }
    let first = &trimmed[..end];
    if has_openssh_pubkey_prefix(first) {
        return Ok((None, trimmed));
    }
    let after = trimmed[end..].trim_start();
    if after.is_empty() {
        bail!("allowed_signers:{line_no}: missing SSH public key after options");
    }
    Ok((Some(first), after))
}

fn parse_allowed_signers_options(
    options: &str,
    line_no: usize,
) -> Result<(Vec<String>, Option<u64>, Option<u64>)> {
    let mut namespaces = Vec::new();
    let mut valid_after = None;
    let mut valid_before = None;
    let mut in_quotes = false;
    let mut start = 0usize;
    let mut parts = Vec::new();
    for (idx, ch) in options.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                parts.push(&options[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    parts.push(&options[start..]);

    for raw_part in parts {
        let part = raw_part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((key, raw_val)) = part.split_once('=') else {
            bail!(
                "allowed_signers:{line_no}: unsupported directive '{part}' (only namespaces=, valid-after=, and valid-before= are supported)"
            );
        };
        let val = raw_val
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(raw_val);
        match key {
            "namespaces" => {
                for ns in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    namespaces.push(ns.to_string());
                }
            }
            "valid-after" => {
                valid_after = Some(parse_openssh_timestamp(val).with_context(|| {
                    format!("allowed_signers:{line_no}: invalid valid-after='{val}'")
                })?);
            }
            "valid-before" => {
                valid_before = Some(parse_openssh_timestamp(val).with_context(|| {
                    format!("allowed_signers:{line_no}: invalid valid-before='{val}'")
                })?);
            }
            other => {
                bail!(
                    "allowed_signers:{line_no}: unsupported option '{other}' (only namespaces=, valid-after=, and valid-before= are supported)"
                );
            }
        }
    }
    Ok((namespaces, valid_after, valid_before))
}

/// Parses an OpenSSH `YYYYMMDD[HHMMSS][Z]` UTC timestamp into Unix seconds.
fn parse_openssh_timestamp(raw: &str) -> Result<u64> {
    let s = raw.trim().strip_suffix('Z').unwrap_or(raw.trim());
    if !(s.len() == 8 || s.len() == 14) || !s.bytes().all(|b| b.is_ascii_digit()) {
        bail!("expected YYYYMMDD or YYYYMMDDHHMMSS[Z], got '{raw}'");
    }
    let year: i64 = s[0..4].parse()?;
    let month: u32 = s[4..6].parse()?;
    let day: u32 = s[6..8].parse()?;
    let (hour, min, sec): (u32, u32, u32) = if s.len() == 14 {
        (s[8..10].parse()?, s[10..12].parse()?, s[12..14].parse()?)
    } else {
        (0, 0, 0)
    };
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 59 {
        bail!("calendar component out of range in '{raw}'");
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        bail!("timestamp '{raw}' precedes 1970-01-01");
    }
    Ok((days as u64) * 86_400 + u64::from(hour) * 3_600 + u64::from(min) * 60 + u64::from(sec))
}

/// Howard Hinnant's civil-from-days inverse (UTC days since 1970-01-01).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Inspects an `SSHSIG` PEM envelope without verifying it, returning
/// `(key_fingerprint, namespace)`.
///
/// # Errors
///
/// Returns an error if `pem` is not a well-formed `SSHSIG` PEM document.
pub(crate) fn inspect_sshsig_envelope(pem: &str) -> Result<(String, String)> {
    let sig = SshSig::from_pem(pem)
        .map_err(|err| anyhow::anyhow!("malformed SSHSIG signature: {err}"))?;
    let pubkey = PublicKey::new(sig.public_key().clone(), "");
    Ok((public_key_fingerprint(&pubkey), sig.namespace().to_string()))
}

/// Verifies an `SSHSIG` PEM signature over `message` against `allowed` signers.
///
/// # Errors
///
/// Returns an error if the PEM is malformed. Cryptographic/policy mismatches
/// return `Ok(VerifiedSignatureRecord { valid: false, detail: Some(...), .. })`
/// so callers can surface structured failure diagnostics.
pub(crate) fn verify_sshsig_bytes(
    filename: &str,
    sig_pem: &str,
    expected_namespace: SignatureNamespace,
    message: &[u8],
    allowed: &[AllowedSigner],
    verify_time_unix: Option<u64>,
) -> Result<VerifiedSignatureRecord> {
    let digest = Sha512::digest(message);
    verify_sshsig_prehash(
        filename,
        sig_pem,
        expected_namespace,
        digest.as_slice(),
        allowed,
        verify_time_unix,
    )
}

/// Verifies an `SSHSIG` PEM signature over a precomputed SHA-512 digest against
/// `allowed` signers (supports constant-memory streaming verification of large
/// `.sqsh`/`.sif` container files).
///
/// # Errors
///
/// Returns an error if `sig_pem` cannot be decoded as an `SSHSIG` PEM document.
pub(crate) fn verify_sshsig_prehash(
    filename: &str,
    sig_pem: &str,
    expected_namespace: SignatureNamespace,
    sha512_digest: &[u8],
    allowed: &[AllowedSigner],
    verify_time_unix: Option<u64>,
) -> Result<VerifiedSignatureRecord> {
    let sig = SshSig::from_pem(sig_pem)
        .map_err(|err| anyhow::anyhow!("malformed SSHSIG signature '{filename}': {err}"))?;
    let sig_pubkey = PublicKey::new(sig.public_key().clone(), "");
    let key_fingerprint = public_key_fingerprint(&sig_pubkey);
    let actual_namespace = sig.namespace().to_string();

    if actual_namespace != expected_namespace.as_str() {
        return Ok(VerifiedSignatureRecord {
            filename: filename.to_string(),
            principal: "<unmatched>".to_string(),
            key_fingerprint,
            namespace: actual_namespace.clone(),
            valid: false,
            detail: Some(format!(
                "namespace mismatch: expected '{}', got '{actual_namespace}'",
                expected_namespace.as_str()
            )),
        });
    }
    if sig.hash_alg() != HashAlg::Sha512 {
        return Ok(VerifiedSignatureRecord {
            filename: filename.to_string(),
            principal: "<unmatched>".to_string(),
            key_fingerprint,
            namespace: actual_namespace,
            valid: false,
            detail: Some(format!(
                "unsupported SSHSIG hash algorithm '{}'; expected sha512",
                sig.hash_alg()
            )),
        });
    }

    let matching_key: Vec<&AllowedSigner> = allowed
        .iter()
        .filter(|entry| entry.key_fingerprint == key_fingerprint)
        .collect();
    if matching_key.is_empty() {
        return Ok(VerifiedSignatureRecord {
            filename: filename.to_string(),
            principal: "<untrusted>".to_string(),
            key_fingerprint,
            namespace: actual_namespace,
            valid: false,
            detail: Some("signing key is not authorized in the supplied trust policy".to_string()),
        });
    }

    let mut last_policy_reason: Option<String> = None;
    for candidate in matching_key {
        if !candidate.permits_namespace(expected_namespace.as_str()) {
            last_policy_reason = Some(format!(
                "key for principal '{}' is not permitted for namespace '{}'",
                candidate.principal,
                expected_namespace.as_str()
            ));
            continue;
        }
        if !candidate.is_valid_at(verify_time_unix) {
            last_policy_reason = Some(format!(
                "key for principal '{}' is outside its valid-after/valid-before window",
                candidate.principal
            ));
            continue;
        }
        match candidate
            .public_key
            .verify_prehash(expected_namespace.as_str(), sha512_digest, &sig)
        {
            Ok(()) => {
                return Ok(VerifiedSignatureRecord {
                    filename: filename.to_string(),
                    principal: candidate.principal.clone(),
                    key_fingerprint,
                    namespace: actual_namespace,
                    valid: true,
                    detail: None,
                });
            }
            Err(err) => {
                return Ok(VerifiedSignatureRecord {
                    filename: filename.to_string(),
                    principal: candidate.principal.clone(),
                    key_fingerprint,
                    namespace: actual_namespace,
                    valid: false,
                    detail: Some(format!(
                        "cryptographic signature verification failed: {err}"
                    )),
                });
            }
        }
    }

    Ok(VerifiedSignatureRecord {
        filename: filename.to_string(),
        principal: "<unauthorized>".to_string(),
        key_fingerprint,
        namespace: actual_namespace,
        valid: false,
        detail: last_policy_reason.or_else(|| Some("no matching authorized signer".to_string())),
    })
}

/// Validates a direct filename inside `SIGNATURES/` or `<name>.sigs/` against
/// `^[a-z0-9][a-z0-9._-]{0,120}\.(sshsig|tsr|sigstore\.json)$`, rejecting
/// dotfiles, uppercase characters, path traversal (`..`), and unrecognized
/// extensions.
#[must_use]
pub(crate) fn validate_signature_filename(name: &str) -> bool {
    if name.contains("..") || name.contains('/') || name.contains('\\') {
        return false;
    }
    let stem = name
        .strip_suffix(".sshsig")
        .or_else(|| name.strip_suffix(".tsr"))
        .or_else(|| name.strip_suffix(".sigstore.json"));
    let Some(stem) = stem else {
        return false;
    };
    if stem.is_empty() || stem.len() > 121 {
        return false;
    }
    let bytes = stem.as_bytes();
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(*b, b'.' | b'_' | b'-'))
}

/// Returns `true` when `remote` ends with an explicit `@sha256:<64-hex>` OCI
/// digest pin (supporting Enroot `#` separator syntax such as
/// `docker://nvcr.io#nvidia/pytorch@sha256:...`).
#[must_use]
pub(crate) fn has_sha256_digest_pin(remote: &str) -> bool {
    let Some((_, digest)) = remote.rsplit_once("@sha256:") else {
        return false;
    };
    digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Canonicalizes an Enroot/Compose OCI reference (`docker://reg#repo:tag` or
/// `docker://reg/repo@sha256:...`) to the bare `reg/repo@sha256:...` form
/// accepted by `cosign verify`.
///
/// # Errors
///
/// Returns an error if the scheme is not `docker://` (e.g. `dockerd://` or
/// `podman://` local daemon references cannot be verified via `cosign verify`).
pub(crate) fn canonicalize_oci_ref_for_cosign(remote: &str) -> Result<String> {
    let rest = if let Some(stripped) = remote.strip_prefix("docker://") {
        stripped
    } else if remote.contains("://") {
        bail!("cosign verification requires a remote docker:// OCI reference, got '{remote}'");
    } else {
        remote
    };
    Ok(rest.replace('#', "/"))
}

#[cfg(test)]
mod tests {
    use ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};

    use super::*;

    fn test_keypair(seed: [u8; 32], comment: &str) -> PrivateKey {
        let kp = Ed25519Keypair::from_seed(&seed);
        PrivateKey::new(kp.into(), comment).expect("ed25519 private key")
    }

    #[test]
    fn sshsig_sign_verify_round_trip_and_namespace_isolation() {
        let key = test_keypair([7u8; 32], "alice@inst.edu");
        let pub_str = key.public_key().to_openssh().expect("openssh pub");
        let payload = b"deadbeef  bundle-receipt.json\n";
        let sig = key
            .sign(
                SignatureNamespace::BundleV1.as_str(),
                HashAlg::Sha512,
                payload,
            )
            .expect("sign");
        let pem = sig.to_pem(LineEnding::LF).expect("pem");

        let signer =
            allowed_signer_from_pubkey("alice@inst.edu", &pub_str, &[SignatureNamespace::BundleV1])
                .expect("signer");

        let ok = verify_sshsig_bytes(
            "01-author-test.sshsig",
            &pem,
            SignatureNamespace::BundleV1,
            payload,
            std::slice::from_ref(&signer),
            None,
        )
        .expect("verify");
        assert!(ok.valid, "{ok:?}");
        assert_eq!(ok.principal, "alice@inst.edu");

        // Tampered payload fails.
        let tampered = verify_sshsig_bytes(
            "01-author-test.sshsig",
            &pem,
            SignatureNamespace::BundleV1,
            b"tampered",
            std::slice::from_ref(&signer),
            None,
        )
        .expect("verify tampered");
        assert!(!tampered.valid);

        // Wrong namespace fails (replay protection).
        let wrong_ns = verify_sshsig_bytes(
            "01-author-test.sshsig",
            &pem,
            SignatureNamespace::ArtifactV1,
            payload,
            &[signer],
            None,
        )
        .expect("verify wrong ns");
        assert!(!wrong_ns.valid);
        assert!(
            wrong_ns
                .detail
                .as_deref()
                .is_some_and(|d| d.contains("namespace mismatch"))
        );
    }

    #[test]
    fn parse_allowed_signers_enforces_options_and_rejects_unsupported_directives() {
        let key = test_keypair([9u8; 32], "bob@inst.edu");
        let pub_str = key.public_key().to_openssh().expect("pub");
        let file = format!(
            "# comment\nbob@inst.edu namespaces=\"hpc-compose:bundle:v1,hpc-compose:tarball:v1\",valid-after=\"20260101\",valid-before=\"20270101\" {pub_str}\n"
        );
        let parsed = parse_allowed_signers(&file).expect("parse allowed_signers");
        assert_eq!(parsed.len(), 1);
        assert!(parsed[0].permits_namespace("hpc-compose:bundle:v1"));
        assert!(!parsed[0].permits_namespace("hpc-compose:container:v1"));
        assert!(parsed[0].is_valid_at(Some(parse_openssh_timestamp("20260601").unwrap())));
        assert!(!parsed[0].is_valid_at(Some(parse_openssh_timestamp("20250101").unwrap())));
        assert!(!parsed[0].is_valid_at(Some(parse_openssh_timestamp("20280101").unwrap())));

        // Unsupported directive fails closed.
        let bad = format!("bob@inst.edu cert-authority {pub_str}\n");
        let err = parse_allowed_signers(&bad).expect_err("cert-authority must fail closed");
        assert!(err.to_string().contains("unsupported directive"));
    }

    #[test]
    fn validate_signature_filename_and_oci_ref_helpers() {
        assert!(validate_signature_filename(
            "01-author-0123456789abcdef.sshsig"
        ));
        assert!(validate_signature_filename("sha256sums.tsr"));
        assert!(validate_signature_filename("sha256sums.sigstore.json"));
        assert!(!validate_signature_filename(".hidden.sshsig"));
        assert!(!validate_signature_filename("Upper.sshsig"));
        assert!(!validate_signature_filename("../evil.sshsig"));
        assert!(!validate_signature_filename("extra.txt"));

        assert!(has_sha256_digest_pin(&format!(
            "docker://nvcr.io#nvidia/pytorch@sha256:{}",
            "a".repeat(64)
        )));
        assert!(!has_sha256_digest_pin(
            "docker://nvcr.io/nvidia/pytorch:24.08"
        ));
        assert_eq!(
            canonicalize_oci_ref_for_cosign("docker://nvcr.io#nvidia/pytorch@sha256:abc").unwrap(),
            "nvcr.io/nvidia/pytorch@sha256:abc"
        );
        assert!(canonicalize_oci_ref_for_cosign("dockerd://local:latest").is_err());
    }

    #[test]
    fn verify_sshsig_prehash_covers_all_policy_and_crypto_failure_modes() {
        let alice = test_keypair([11u8; 32], "alice@inst.edu");
        let bob = test_keypair([22u8; 32], "bob@inst.edu");
        let alice_pub = alice.public_key().to_openssh().expect("alice pub");
        let bob_pub = bob.public_key().to_openssh().expect("bob pub");

        let payload = b"container-payload-bytes";
        let digest = Sha512::digest(payload);
        let sig = alice
            .sign(
                SignatureNamespace::ContainerV1.as_str(),
                HashAlg::Sha512,
                payload,
            )
            .expect("sign sha512");
        let pem = sig.to_pem(LineEnding::LF).expect("pem");

        // inspect_sshsig_envelope valid & malformed
        let (fp, ns) = inspect_sshsig_envelope(&pem).expect("inspect valid pem");
        assert_eq!(fp, public_key_fingerprint(alice.public_key()));
        assert_eq!(ns, SignatureNamespace::ContainerV1.as_str());
        assert_eq!(short_key_id(alice.public_key()).len(), 16);
        assert_eq!(sha256_hex(b"abc").len(), 64);
        let bad_inspect = inspect_sshsig_envelope("not-a-pem").expect_err("malformed pem");
        assert!(bad_inspect.to_string().contains("malformed SSHSIG"));

        // Malformed PEM in verify_sshsig_prehash returns Err.
        let malformed = verify_sshsig_prehash(
            "bad.sshsig",
            "-----BEGIN SSH SIGNATURE-----\nnot-base64\n-----END SSH SIGNATURE-----\n",
            SignatureNamespace::ContainerV1,
            digest.as_slice(),
            &[],
            None,
        )
        .expect_err("malformed pem must error");
        assert!(malformed.to_string().contains("malformed SSHSIG signature"));

        // Wrong namespace returns invalid record with namespace mismatch detail.
        let alice_unrestricted =
            allowed_signer_from_pubkey("alice@inst.edu", &alice_pub, &[]).expect("alice signer");
        let wrong_ns = verify_sshsig_prehash(
            "c.sshsig",
            &pem,
            SignatureNamespace::WitnessV1,
            digest.as_slice(),
            std::slice::from_ref(&alice_unrestricted),
            None,
        )
        .expect("wrong ns");
        assert!(!wrong_ns.valid);
        assert_eq!(wrong_ns.principal, "<unmatched>");
        assert!(
            wrong_ns
                .detail
                .as_deref()
                .unwrap()
                .contains("namespace mismatch")
        );

        // Unsupported hash algorithm (SHA-256 instead of SHA-512).
        let sha256_sig = alice
            .sign(
                SignatureNamespace::ContainerV1.as_str(),
                HashAlg::Sha256,
                payload,
            )
            .expect("sign sha256");
        let sha256_pem = sha256_sig.to_pem(LineEnding::LF).expect("sha256 pem");
        let wrong_hash = verify_sshsig_prehash(
            "sha256.sshsig",
            &sha256_pem,
            SignatureNamespace::ContainerV1,
            digest.as_slice(),
            std::slice::from_ref(&alice_unrestricted),
            None,
        )
        .expect("wrong hash alg");
        assert!(!wrong_hash.valid);
        assert!(
            wrong_hash
                .detail
                .as_deref()
                .unwrap()
                .contains("unsupported SSHSIG hash algorithm")
        );

        // Untrusted key (only Bob is allowed).
        let bob_signer = allowed_signer_from_pubkey("bob@inst.edu", &bob_pub, &[]).expect("bob");
        let untrusted = verify_sshsig_prehash(
            "c.sshsig",
            &pem,
            SignatureNamespace::ContainerV1,
            digest.as_slice(),
            &[bob_signer],
            None,
        )
        .expect("untrusted");
        assert!(!untrusted.valid);
        assert_eq!(untrusted.principal, "<untrusted>");
        assert!(
            untrusted
                .detail
                .as_deref()
                .unwrap()
                .contains("not authorized")
        );

        // Namespace-restricted signer (Alice allowed only for BundleV1, not ContainerV1).
        let ns_restricted = allowed_signer_from_pubkey(
            "alice@inst.edu",
            &alice_pub,
            &[SignatureNamespace::BundleV1],
        )
        .expect("ns restricted");
        let ns_denied = verify_sshsig_prehash(
            "c.sshsig",
            &pem,
            SignatureNamespace::ContainerV1,
            digest.as_slice(),
            &[ns_restricted],
            None,
        )
        .expect("ns denied");
        assert!(!ns_denied.valid);
        assert_eq!(ns_denied.principal, "<unauthorized>");
        assert!(
            ns_denied
                .detail
                .as_deref()
                .unwrap()
                .contains("not permitted for namespace")
        );

        // Time-windowed signer: future valid-after and expired valid-before.
        let mut windowed = alice_unrestricted.clone();
        windowed.valid_after = Some(parse_openssh_timestamp("20260101000000Z").unwrap());
        windowed.valid_before = Some(parse_openssh_timestamp("20261231235959Z").unwrap());

        let too_early = verify_sshsig_prehash(
            "c.sshsig",
            &pem,
            SignatureNamespace::ContainerV1,
            digest.as_slice(),
            std::slice::from_ref(&windowed),
            Some(parse_openssh_timestamp("20250601").unwrap()),
        )
        .expect("future valid-after");
        assert!(!too_early.valid);
        assert!(
            too_early
                .detail
                .as_deref()
                .unwrap()
                .contains("outside its valid-after/valid-before window")
        );

        let expired = verify_sshsig_prehash(
            "c.sshsig",
            &pem,
            SignatureNamespace::ContainerV1,
            digest.as_slice(),
            std::slice::from_ref(&windowed),
            Some(parse_openssh_timestamp("20270601").unwrap()),
        )
        .expect("expired valid-before");
        assert!(!expired.valid);
        assert!(
            expired
                .detail
                .as_deref()
                .unwrap()
                .contains("outside its valid-after/valid-before window")
        );

        // Tampered digest fails cryptographic verification.
        let mut bad_digest = digest.to_vec();
        bad_digest[0] ^= 0xff;
        let tampered = verify_sshsig_prehash(
            "c.sshsig",
            &pem,
            SignatureNamespace::ContainerV1,
            &bad_digest,
            std::slice::from_ref(&windowed),
            Some(parse_openssh_timestamp("20260601").unwrap()),
        )
        .expect("tampered digest");
        assert!(!tampered.valid);
        assert!(
            tampered
                .detail
                .as_deref()
                .unwrap()
                .contains("cryptographic signature verification failed")
        );

        // Valid digest inside time window succeeds.
        let ok = verify_sshsig_prehash(
            "c.sshsig",
            &pem,
            SignatureNamespace::ContainerV1,
            digest.as_slice(),
            &[windowed],
            Some(parse_openssh_timestamp("20260601").unwrap()),
        )
        .expect("valid prehash");
        assert!(ok.valid);
        assert!(ok.detail.is_none());
    }

    #[test]
    fn parse_allowed_signers_pubkey_policy_and_filename_edge_cases() {
        // Policy and namespace helper coverage.
        assert_eq!(
            SignatureNamespace::ContainerV1.as_str(),
            "hpc-compose:container:v1"
        );
        assert_eq!(
            SignatureNamespace::TarballV1.as_str(),
            "hpc-compose:tarball:v1"
        );
        assert_eq!(
            SignatureNamespace::WitnessV1.as_str(),
            "hpc-compose:witness:v1"
        );
        assert!(!ContainerTrustPolicy::Off.is_active());
        assert!(!ContainerTrustPolicy::Off.is_enforcing());
        assert!(ContainerTrustPolicy::Warn.is_active());
        assert!(!ContainerTrustPolicy::Warn.is_enforcing());
        assert!(ContainerTrustPolicy::BlessedBase.is_enforcing());
        assert!(ContainerTrustPolicy::BlessedOnly.is_enforcing());
        assert_eq!(ContainerTrustPolicy::Off.as_str(), "off");
        assert_eq!(ContainerTrustPolicy::Warn.as_str(), "warn");
        assert_eq!(ContainerTrustPolicy::BlessedBase.as_str(), "blessed_base");
        assert_eq!(ContainerTrustPolicy::BlessedOnly.as_str(), "blessed_only");

        // allowed_signer_from_pubkey: invalid key errors; empty comment falls back to default principal.
        let err = allowed_signer_from_pubkey("fallback", "not-an-ssh-key", &[])
            .expect_err("invalid pubkey must error");
        assert!(err.to_string().contains("invalid OpenSSH public key"));

        let no_comment_key = test_keypair([33u8; 32], "");
        let no_comment_pub = no_comment_key.public_key().to_openssh().expect("pub");
        let signer = allowed_signer_from_pubkey("cli-default", &no_comment_pub, &[])
            .expect("signer with default principal");
        assert_eq!(signer.principal, "cli-default");
        assert!(signer.permits_namespace("anything"));
        assert!(signer.is_valid_at(None));

        // parse_allowed_signers: comments, blank lines, plain key without options, multi-principal,
        // and trailing comma in options.
        let valid_file = format!(
            "\n# header comment\n\nalice@inst.edu,carol@inst.edu {no_comment_pub}\nbob@inst.edu namespaces=\"hpc-compose:container:v1\",,valid-after=\"20260101010203Z\" {no_comment_pub}\n"
        );
        let parsed = parse_allowed_signers(&valid_file).expect("valid allowed_signers");
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].principal, "alice@inst.edu");
        assert_eq!(parsed[1].principal, "carol@inst.edu");
        assert_eq!(parsed[2].principal, "bob@inst.edu");

        // Failure modes in parse_allowed_signers & parse_openssh_timestamp.
        for (line, expected_substr) in [
            ("only-principal".to_string(), "missing public key"),
            (format!(", {no_comment_pub}"), "empty principal list"),
            (
                format!("a@b namespaces=\"unterminated {no_comment_pub}"),
                "unclosed quote",
            ),
            ("a@b namespaces=\"x\"".to_string(), "missing SSH public key"),
            (
                format!("a@b cert-authority {no_comment_pub}"),
                "unsupported directive",
            ),
            (
                format!("a@b foo=\"bar\" {no_comment_pub}"),
                "unsupported option",
            ),
            (
                format!("a@b valid-after=\"2026\" {no_comment_pub}"),
                "invalid valid-after",
            ),
            (
                format!("a@b valid-before=\"20261301\" {no_comment_pub}"),
                "invalid valid-before",
            ),
            (
                format!("a@b valid-after=\"19690101\" {no_comment_pub}"),
                "invalid valid-after",
            ),
            (
                "a@b ssh-ed25519 AAAA-not-valid-key".to_string(),
                "invalid SSH public key",
            ),
        ] {
            let err = parse_allowed_signers(&line).expect_err(&format!("must fail: {line}"));
            assert!(
                err.to_string().contains(expected_substr),
                "expected '{expected_substr}' in '{err}' for line '{line}'"
            );
        }

        // validate_signature_filename edge cases & OCI helpers.
        assert!(!validate_signature_filename(".sshsig"));
        assert!(!validate_signature_filename(&format!(
            "{}.sshsig",
            "a".repeat(122)
        )));
        assert!(!validate_signature_filename("-leading.sshsig"));
        assert!(!validate_signature_filename("bad/slash.sshsig"));
        assert!(!validate_signature_filename("bad\\backslash.sshsig"));
        assert!(!validate_signature_filename("bad$char.sshsig"));
        assert_eq!(
            canonicalize_oci_ref_for_cosign("ghcr.io/org/app@sha256:abc").unwrap(),
            "ghcr.io/org/app@sha256:abc"
        );
    }

    #[test]
    fn openssh_public_key_prefixes_classify_key_tokens_and_reject_paths() {
        for token in [
            "ssh-ed25519",
            "ssh-rsa",
            "ecdsa-sha2-nistp256",
            "sk-ssh-ed25519@openssh.com",
            "sk-ecdsa-sha2-nistp256@openssh.com",
        ] {
            assert!(
                has_openssh_pubkey_prefix(token),
                "expected OpenSSH key prefix for {token:?}"
            );
        }
        for non_key in [
            "",
            "auto",
            "/etc/ssh/id.pub",
            "namespaces=\"a\"",
            "rsa-sha2",
        ] {
            assert!(
                !has_openssh_pubkey_prefix(non_key),
                "unexpected OpenSSH key prefix for {non_key:?}"
            );
        }
        assert_eq!(OPENSSH_PUBLIC_KEY_PREFIXES.len(), 4);
    }
}
