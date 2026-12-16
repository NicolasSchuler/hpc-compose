//! Subprocess adapter for offline `apptainer verify` / `singularity verify` on `.sif` images.

use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail};

use super::backend::{
    DEFAULT_SIGNING_TIMEOUT, ensure_regular_non_symlink, hash_file_sha256_and_sha512,
};
use crate::process_probe::{self, ProbeOptions};
use crate::time_util::unix_timestamp_now;
use crate::trust::{ContainerVerificationReceipt, VerificationBackendKind, sha256_hex};

/// Verifies an embedded signature inside a local `.sif` container image offline.
///
/// Uses `--key <pub.pem>` when a key is supplied, otherwise `--local` (never
/// passing `--ocsp-verify` in offline mode).
pub(crate) fn verify_sif_image(
    sif_bin: &str,
    sif_path: &Path,
    key: Option<&str>,
) -> Result<ContainerVerificationReceipt> {
    let (sha256_hex_digest, _, size_bytes) = hash_file_sha256_and_sha512(sif_path)?;
    let mut cmd = Command::new(sif_bin);
    cmd.arg("verify");

    let (principal, trust_root_sha256) = if let Some(key) = key {
        let key_path = Path::new(key);
        let key_bytes = if key_path.exists() {
            ensure_regular_non_symlink(key_path, "apptainer verification key")?;
            std::fs::read(key_path)
                .with_context(|| format!("failed to read apptainer key '{}'", key_path.display()))?
        } else {
            key.as_bytes().to_vec()
        };
        cmd.arg("--key").arg(key);
        (key.to_string(), Some(sha256_hex(&key_bytes)))
    } else {
        cmd.arg("--local");
        ("local-keyring".to_string(), None)
    };
    cmd.arg(sif_path);

    let output = process_probe::run(
        &mut cmd,
        "apptainer verify",
        ProbeOptions {
            timeout: DEFAULT_SIGNING_TIMEOUT,
            ..ProbeOptions::default()
        },
    )
    .map_err(|err| {
        anyhow::anyhow!(
            "apptainer verify failed for '{}': {}",
            sif_path.display(),
            err.detail()
        )
    })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        bail!(
            "apptainer verify rejected '{}' ({}): {}",
            sif_path.display(),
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
        .unwrap_or_else(|| "local-keyring".to_string());

    Ok(ContainerVerificationReceipt {
        backend: VerificationBackendKind::ApptainerSif,
        verified_artifact_sha256: sha256_hex_digest,
        verified_artifact_size_bytes: size_bytes,
        verified_at_unix: unix_timestamp_now(),
        principal,
        key_fingerprint,
        namespace: "apptainer-sif".to_string(),
        trust_root_sha256,
        offline: true,
    })
}
