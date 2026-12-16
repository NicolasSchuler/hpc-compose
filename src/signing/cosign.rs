//! Subprocess adapter for air-gapped or keyless `cosign verify` / `cosign verify-blob`.

use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail};

use super::backend::{DEFAULT_SIGNING_TIMEOUT, ensure_regular_non_symlink};
use crate::process_probe::{self, ProbeOptions};
use crate::time_util::unix_timestamp_now;
use crate::trust::{
    ContainerVerificationReceipt, VerificationBackendKind, canonicalize_oci_ref_for_cosign,
    sha256_hex,
};

/// Options for invoking `cosign verify` on a remote OCI image reference.
#[derive(Debug, Clone)]
pub(crate) struct CosignVerifyOptions<'a> {
    pub(crate) cosign_bin: &'a str,
    pub(crate) key: Option<&'a str>,
    pub(crate) cert_identity: Option<&'a str>,
    pub(crate) cert_oidc_issuer: Option<&'a str>,
}

/// Runs `cosign verify` against a remote OCI reference before pulling/importing.
pub(crate) fn verify_oci_image(
    remote_ref: &str,
    options: &CosignVerifyOptions<'_>,
) -> Result<ContainerVerificationReceipt> {
    let oci_ref = canonicalize_oci_ref_for_cosign(remote_ref)?;
    let mut cmd = Command::new(options.cosign_bin);
    cmd.arg("verify");

    let (backend, principal, trust_root_sha256, offline) = if let Some(key) = options.key {
        let key_path = Path::new(key);
        let key_bytes = if key_path.exists() {
            ensure_regular_non_symlink(key_path, "cosign verification key")?;
            std::fs::read(key_path)
                .with_context(|| format!("failed to read cosign key '{}'", key_path.display()))?
        } else {
            key.as_bytes().to_vec()
        };
        cmd.arg("--key").arg(key).arg("--insecure-ignore-tlog=true");
        (
            VerificationBackendKind::CosignOffline,
            key.to_string(),
            Some(sha256_hex(&key_bytes)),
            true,
        )
    } else if let (Some(ident), Some(issuer)) = (options.cert_identity, options.cert_oidc_issuer) {
        cmd.arg("--certificate-identity")
            .arg(ident)
            .arg("--certificate-oidc-issuer")
            .arg(issuer);
        (
            VerificationBackendKind::CosignKeyless,
            format!("{ident} ({issuer})"),
            None,
            false,
        )
    } else {
        bail!(
            "cosign verification requires either `key` (offline keyed mode) or both `cert_identity` and `cert_oidc_issuer` (keyless OIDC mode)"
        );
    };

    cmd.arg(&oci_ref);
    let output = process_probe::run(
        &mut cmd,
        "cosign verify",
        ProbeOptions {
            timeout: DEFAULT_SIGNING_TIMEOUT,
            ..ProbeOptions::default()
        },
    )
    .map_err(|err| anyhow::anyhow!("cosign verify failed for '{oci_ref}': {}", err.detail()))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        bail!(
            "cosign verify rejected '{oci_ref}' ({}): {}",
            output.status,
            if stderr.is_empty() {
                "no stderr output".to_string()
            } else {
                stderr
            }
        );
    }

    let key_fingerprint = trust_root_sha256
        .as_deref()
        .map(|h| format!("sha256:{}", &h[..16.min(h.len())]))
        .unwrap_or_else(|| "oidc".to_string());

    Ok(ContainerVerificationReceipt {
        backend,
        verified_artifact_sha256: String::new(),
        verified_artifact_size_bytes: 0,
        verified_at_unix: unix_timestamp_now(),
        principal,
        key_fingerprint,
        namespace: "cosign".to_string(),
        trust_root_sha256,
        offline,
    })
}
