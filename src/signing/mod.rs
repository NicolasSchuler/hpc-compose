//! Layer 2 signing & verification adapters (`SSHSIG`, `cosign`, `apptainer`,
//! and detached signature store).
//!
//! Strict internal acyclic DAG enforced in `tests/architecture_contracts.rs`:
//! `backend` -> `{ssh_sig, cosign, apptainer, store}` -> `mod`.

pub(crate) mod apptainer;
pub(crate) mod backend;
pub(crate) mod cosign;
pub(crate) mod ssh_sig;
pub(crate) mod store;

pub(crate) use apptainer::verify_sif_image;
pub(crate) use backend::{
    LoadedTrustAnchor, SigningKeySource, ensure_regular_non_symlink, hash_file_sha256_and_sha512,
    load_trust_anchor, read_sshsig_file_bounded,
};
pub(crate) use cosign::{CosignVerifyOptions, verify_oci_image};
#[cfg(test)]
pub(crate) use ssh_sig::sign_bytes;
pub(crate) use ssh_sig::{discover_signing_key, sign_file, verify_container_file_sshsig};
pub(crate) use store::{
    SIGNATURES_DIR_NAME, author_signature_filename, container_signature_path,
    read_signature_dir_checked, sidecar_signature_path, write_signature_file,
};

#[cfg(test)]
mod tests {
    use std::fs;

    use ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};

    use super::*;
    use crate::trust::{SignatureNamespace, verify_sshsig_bytes};

    fn write_test_key(
        dir: &std::path::Path,
        seed: [u8; 32],
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let kp = Ed25519Keypair::from_seed(&seed);
        let key = PrivateKey::new(kp.into(), "tester@hpc.example").expect("private key");
        let priv_path = dir.join("id_ed25519");
        let pub_path = dir.join("id_ed25519.pub");
        fs::write(
            &priv_path,
            key.to_openssh(LineEnding::LF).expect("priv pem"),
        )
        .expect("write priv");
        fs::write(
            &pub_path,
            format!("{}\n", key.public_key().to_openssh().expect("pub")),
        )
        .expect("write pub");
        (priv_path, pub_path)
    }

    #[test]
    fn pure_rust_sign_write_and_verify_round_trip_and_dos_guards() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let (priv_path, pub_path) = write_test_key(tmp.path(), [42u8; 32]);

        let payload = b"0123456789abcdef  bundle-receipt.json\n";
        let signed = sign_bytes(
            SignatureNamespace::BundleV1,
            payload,
            &SigningKeySource::KeyPath(priv_path.clone()),
            "ssh-keygen",
        )
        .expect("pure-rust sign");

        let sig_dir = tmp.path().join(SIGNATURES_DIR_NAME);
        let sig_name = author_signature_filename(&signed.short_key_id);
        let sig_path = sig_dir.join(&sig_name);
        write_signature_file(&sig_path, &signed.pem).expect("write sig");

        let listed = read_signature_dir_checked(&sig_dir).expect("read sig dir");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].0, sig_name);

        let anchor = load_trust_anchor(
            Some(pub_path.to_str().unwrap()),
            None,
            &[SignatureNamespace::BundleV1],
        )
        .expect("load anchor")
        .expect("some anchor");

        let verified = verify_sshsig_bytes(
            &listed[0].0,
            &listed[0].1,
            SignatureNamespace::BundleV1,
            payload,
            &anchor.signers,
            None,
        )
        .expect("verify");
        assert!(verified.valid, "{verified:?}");

        // Oversized signature file (>64 KiB) is rejected.
        let huge = sig_dir.join("99-huge.sshsig");
        fs::write(&huge, vec![b'A'; 65 * 1024]).expect("write huge");
        let err = read_signature_dir_checked(&sig_dir).expect_err("oversized sig rejected");
        assert!(err.to_string().contains("exceeds maximum permitted size"));
        fs::remove_file(&huge).expect("rm huge");

        // Rogue filename is rejected.
        let rogue = sig_dir.join("evil.txt");
        fs::write(&rogue, "nope").expect("write rogue");
        let err = read_signature_dir_checked(&sig_dir).expect_err("rogue file rejected");
        assert!(err.to_string().contains("disallowed filename"));
        fs::remove_file(&rogue).expect("rm rogue");

        // Symlink inside SIGNATURES/ is rejected.
        #[cfg(unix)]
        {
            let target = tmp.path().join("outside.sshsig");
            fs::write(&target, &signed.pem).expect("write target");
            let link = sig_dir.join("02-link.sshsig");
            std::os::unix::fs::symlink(&target, &link).expect("symlink");
            let err = read_signature_dir_checked(&sig_dir).expect_err("symlink rejected");
            assert!(err.to_string().contains("symlink"));
            fs::remove_file(&link).expect("rm link");
        }

        // Container file signing + streaming verification round-trip.
        let img = tmp.path().join("base.sqsh");
        fs::write(&img, b"fake squashfs image bytes").expect("write sqsh");
        let img_signed = sign_file(
            SignatureNamespace::ContainerV1,
            &img,
            &SigningKeySource::KeyPath(priv_path),
            "ssh-keygen",
        )
        .expect("sign sqsh");
        let img_sig_path = container_signature_path(&img);
        write_signature_file(&img_sig_path, &img_signed.pem).expect("write sqsh sig");
        let container_anchor = load_trust_anchor(
            Some(pub_path.to_str().unwrap()),
            None,
            &[SignatureNamespace::ContainerV1],
        )
        .expect("container anchor")
        .expect("some");
        let receipt = verify_container_file_sshsig(&img, &img_sig_path, &container_anchor)
            .expect("verify container");
        assert_eq!(receipt.principal, "tester@hpc.example");
        assert_eq!(receipt.namespace, "hpc-compose:container:v1");
        assert!(receipt.offline);
    }
}
