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

    #[test]
    fn verify_sif_image_covers_key_modes_and_error_paths() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let sif = tmp.path().join("model.sif");
        fs::write(&sif, b"fake sif payload").expect("write sif");
        let args_log = tmp.path().join("apptainer-args.log");
        let fake_ok = tmp.path().join("fake-apptainer-ok");
        crate::platform::write_test_script(
            &fake_ok,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"{}\"\nexit 0\n",
                args_log.display()
            ),
        );

        // 1. Existing PEM file key -> reads & hashes PEM bytes, passes --key <path>.
        let pem = tmp.path().join("verify.pem");
        fs::write(
            &pem,
            b"-----BEGIN PUBLIC KEY-----\nTEST\n-----END PUBLIC KEY-----\n",
        )
        .expect("write pem");
        let receipt_pem =
            verify_sif_image(fake_ok.to_str().unwrap(), &sif, Some(pem.to_str().unwrap()))
                .expect("verify with pem");
        assert_eq!(
            receipt_pem.backend,
            crate::trust::VerificationBackendKind::ApptainerSif
        );
        assert!(receipt_pem.offline);
        assert_eq!(receipt_pem.namespace, "apptainer-sif");
        assert_eq!(receipt_pem.principal, pem.to_str().unwrap());
        let expected_pem_hash = crate::trust::sha256_hex(&fs::read(&pem).expect("read pem"));
        assert_eq!(
            receipt_pem.trust_root_sha256.as_deref(),
            Some(expected_pem_hash.as_str())
        );
        assert_eq!(
            receipt_pem.key_fingerprint,
            format!("sha256:{}", &expected_pem_hash[..16])
        );
        let logged = fs::read_to_string(&args_log).expect("read args");
        assert!(logged.contains("verify --key "), "got: {logged}");

        // 2. Raw key reference (non-existent path) -> hashes key string bytes.
        let raw_ref = "0xDEADBEEF01234567";
        let receipt_raw = verify_sif_image(fake_ok.to_str().unwrap(), &sif, Some(raw_ref))
            .expect("verify with raw ref");
        let expected_raw_hash = crate::trust::sha256_hex(raw_ref.as_bytes());
        assert_eq!(receipt_raw.principal, raw_ref);
        assert_eq!(
            receipt_raw.trust_root_sha256.as_deref(),
            Some(expected_raw_hash.as_str())
        );

        // 3. No key -> --local keyring mode.
        let receipt_local =
            verify_sif_image(fake_ok.to_str().unwrap(), &sif, None).expect("verify local");
        assert_eq!(receipt_local.principal, "local-keyring");
        assert_eq!(receipt_local.key_fingerprint, "local-keyring");
        assert!(receipt_local.trust_root_sha256.is_none());
        let logged_local = fs::read_to_string(&args_log).expect("read args");
        assert!(
            logged_local.contains("verify --local "),
            "got: {logged_local}"
        );

        // 4. Missing binary -> process_probe spawn failure.
        let missing_bin = tmp.path().join("no-such-apptainer");
        let err_missing =
            verify_sif_image(missing_bin.to_str().unwrap(), &sif, None).expect_err("missing bin");
        assert!(
            err_missing.to_string().contains("apptainer verify failed"),
            "{err_missing:#}"
        );

        // 5. Non-zero exit with stderr.
        let fake_fail_stderr = tmp.path().join("fake-apptainer-fail-stderr");
        crate::platform::write_test_script(
            &fake_fail_stderr,
            "#!/bin/sh\necho 'signature mismatch' >&2\nexit 1\n",
        );
        let err_stderr = verify_sif_image(fake_fail_stderr.to_str().unwrap(), &sif, None)
            .expect_err("fail stderr");
        assert!(
            err_stderr.to_string().contains("apptainer verify rejected")
                && err_stderr.to_string().contains("signature mismatch"),
            "{err_stderr:#}"
        );

        // 6. Non-zero exit without stderr.
        let fake_fail_quiet = tmp.path().join("fake-apptainer-fail-quiet");
        crate::platform::write_test_script(&fake_fail_quiet, "#!/bin/sh\nexit 2\n");
        let err_quiet = verify_sif_image(fake_fail_quiet.to_str().unwrap(), &sif, None)
            .expect_err("fail quiet");
        assert!(
            err_quiet.to_string().contains("no stderr output"),
            "{err_quiet:#}"
        );
    }

    #[test]
    fn verify_oci_image_covers_keyed_keyless_and_error_paths() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let args_log = tmp.path().join("cosign-args.log");
        let fake_ok = tmp.path().join("fake-cosign-ok");
        crate::platform::write_test_script(
            &fake_ok,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"{}\"\nexit 0\n",
                args_log.display()
            ),
        );
        let digest_ref = "docker://ghcr.io#org/app@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        // 1. Keyed PEM file.
        let pem = tmp.path().join("cosign.pub");
        fs::write(
            &pem,
            b"-----BEGIN PUBLIC KEY-----\nCOSIGN\n-----END PUBLIC KEY-----\n",
        )
        .expect("write pem");
        let receipt_pem = verify_oci_image(
            digest_ref,
            &CosignVerifyOptions {
                cosign_bin: fake_ok.to_str().unwrap(),
                key: Some(pem.to_str().unwrap()),
                cert_identity: None,
                cert_oidc_issuer: None,
            },
        )
        .expect("cosign pem");
        assert_eq!(
            receipt_pem.backend,
            crate::trust::VerificationBackendKind::CosignOffline
        );
        assert!(receipt_pem.offline);
        assert_eq!(receipt_pem.namespace, "cosign");
        let pem_hash = crate::trust::sha256_hex(&fs::read(&pem).expect("read pem"));
        assert_eq!(
            receipt_pem.trust_root_sha256.as_deref(),
            Some(pem_hash.as_str())
        );
        assert_eq!(
            receipt_pem.key_fingerprint,
            format!("sha256:{}", &pem_hash[..16])
        );
        let logged = fs::read_to_string(&args_log).expect("args");
        assert!(
            logged.contains("--key ")
                && logged.contains("--insecure-ignore-tlog=true")
                && logged.contains("ghcr.io/org/app@sha256:"),
            "got: {logged}"
        );

        // 2. Keyed kms:// URI (non-file key reference).
        let kms_key = "kms://vault/hpc-signing-key";
        let receipt_kms = verify_oci_image(
            digest_ref,
            &CosignVerifyOptions {
                cosign_bin: fake_ok.to_str().unwrap(),
                key: Some(kms_key),
                cert_identity: None,
                cert_oidc_issuer: None,
            },
        )
        .expect("cosign kms");
        assert_eq!(receipt_kms.principal, kms_key);
        assert_eq!(
            receipt_kms.trust_root_sha256.as_deref(),
            Some(crate::trust::sha256_hex(kms_key.as_bytes()).as_str())
        );

        // 3. Keyless OIDC mode.
        let receipt_oidc = verify_oci_image(
            digest_ref,
            &CosignVerifyOptions {
                cosign_bin: fake_ok.to_str().unwrap(),
                key: None,
                cert_identity: Some("release@hpc.example"),
                cert_oidc_issuer: Some("https://accounts.hpc.example"),
            },
        )
        .expect("cosign keyless");
        assert_eq!(
            receipt_oidc.backend,
            crate::trust::VerificationBackendKind::CosignKeyless
        );
        assert!(!receipt_oidc.offline);
        assert_eq!(
            receipt_oidc.principal,
            "release@hpc.example (https://accounts.hpc.example)"
        );
        assert_eq!(receipt_oidc.key_fingerprint, "oidc");
        assert!(receipt_oidc.trust_root_sha256.is_none());
        let logged_oidc = fs::read_to_string(&args_log).expect("args");
        assert!(
            logged_oidc.contains("--certificate-identity release@hpc.example")
                && logged_oidc.contains("--certificate-oidc-issuer https://accounts.hpc.example"),
            "got: {logged_oidc}"
        );

        // 4. Neither key nor both OIDC fields -> bail before spawning.
        let err_neither = verify_oci_image(
            digest_ref,
            &CosignVerifyOptions {
                cosign_bin: fake_ok.to_str().unwrap(),
                key: None,
                cert_identity: Some("only-identity"),
                cert_oidc_issuer: None,
            },
        )
        .expect_err("neither mode");
        assert!(
            err_neither
                .to_string()
                .contains("cosign verification requires either"),
            "{err_neither:#}"
        );

        // 5. Missing binary.
        let missing_bin = tmp.path().join("no-such-cosign");
        let err_missing = verify_oci_image(
            digest_ref,
            &CosignVerifyOptions {
                cosign_bin: missing_bin.to_str().unwrap(),
                key: Some(kms_key),
                cert_identity: None,
                cert_oidc_issuer: None,
            },
        )
        .expect_err("missing cosign");
        assert!(
            err_missing.to_string().contains("cosign verify failed"),
            "{err_missing:#}"
        );

        // 6. Non-zero exit with stderr.
        let fake_fail_stderr = tmp.path().join("fake-cosign-fail-stderr");
        crate::platform::write_test_script(
            &fake_fail_stderr,
            "#!/bin/sh\necho 'no matching signatures' >&2\nexit 1\n",
        );
        let err_stderr = verify_oci_image(
            digest_ref,
            &CosignVerifyOptions {
                cosign_bin: fake_fail_stderr.to_str().unwrap(),
                key: Some(kms_key),
                cert_identity: None,
                cert_oidc_issuer: None,
            },
        )
        .expect_err("fail stderr");
        assert!(
            err_stderr.to_string().contains("cosign verify rejected")
                && err_stderr.to_string().contains("no matching signatures"),
            "{err_stderr:#}"
        );

        // 7. Non-zero exit without stderr.
        let fake_fail_quiet = tmp.path().join("fake-cosign-fail-quiet");
        crate::platform::write_test_script(&fake_fail_quiet, "#!/bin/sh\nexit 1\n");
        let err_quiet = verify_oci_image(
            digest_ref,
            &CosignVerifyOptions {
                cosign_bin: fake_fail_quiet.to_str().unwrap(),
                key: Some(kms_key),
                cert_identity: None,
                cert_oidc_issuer: None,
            },
        )
        .expect_err("fail quiet");
        assert!(
            err_quiet.to_string().contains("no stderr output"),
            "{err_quiet:#}"
        );
    }

    #[test]
    fn signature_store_guards_symlinks_parents_filenames_limits_and_sidecars() {
        let tmp = tempfile::tempdir().expect("tmpdir");

        // Nested parent creation via write_signature_file + sidecar_signature_path helper.
        let nested_sig = tmp
            .path()
            .join("nested")
            .join("dir")
            .join("01-author.sshsig");
        write_signature_file(&nested_sig, "-----BEGIN SSH SIGNATURE-----\n").expect("mkdir+write");
        assert!(nested_sig.is_file());
        assert_eq!(
            sidecar_signature_path(&tmp.path().join("bundle.tar.gz")),
            tmp.path().join("bundle.tar.gz.sshsig")
        );

        // Refuse writing over a symlink target.
        #[cfg(unix)]
        {
            let target = tmp.path().join("real.sshsig");
            fs::write(&target, "original").expect("write target");
            let link = tmp.path().join("link.sshsig");
            std::os::unix::fs::symlink(&target, &link).expect("symlink");
            let err = write_signature_file(&link, "overwrite").expect_err("refuse symlink write");
            assert!(
                err.to_string()
                    .contains("refusing to write signature over symlink"),
                "{err:#}"
            );
            assert_eq!(fs::read_to_string(&target).expect("read"), "original");
        }

        // read_signature_dir_checked rejects symlinked directory and regular file.
        let real_dir = tmp.path().join("real-sigs");
        fs::create_dir_all(&real_dir).expect("mkdir");
        #[cfg(unix)]
        {
            let link_dir = tmp.path().join("link-sigs");
            std::os::unix::fs::symlink(&real_dir, &link_dir).expect("symlink dir");
            let err = read_signature_dir_checked(&link_dir).expect_err("symlink dir rejected");
            assert!(
                err.to_string()
                    .contains("refusing to read symlinked signature directory"),
                "{err:#}"
            );
        }
        let regular_file = tmp.path().join("not-a-dir");
        fs::write(&regular_file, "hello").expect("write file");
        let err_file =
            read_signature_dir_checked(&regular_file).expect_err("regular file rejected");
        assert!(
            err_file.to_string().contains("expected directory"),
            "{err_file:#}"
        );

        // Tolerates allowlisted external sidecars (.tsr, .sigstore.json) and ignores them in result.
        let mixed_dir = tmp.path().join("mixed-sigs");
        fs::create_dir_all(&mixed_dir).expect("mkdir");
        fs::write(mixed_dir.join("02-second.sshsig"), "PEM2").expect("write");
        fs::write(mixed_dir.join("01-first.sshsig"), "PEM1").expect("write");
        fs::write(mixed_dir.join("01-first.tsr"), "timestamp-token").expect("write tsr");
        fs::write(mixed_dir.join("01-first.sigstore.json"), "{}").expect("write sigstore");
        let listed = read_signature_dir_checked(&mixed_dir).expect("read mixed");
        assert_eq!(
            listed,
            vec![
                ("01-first.sshsig".to_string(), "PEM1".to_string()),
                ("02-second.sshsig".to_string(), "PEM2".to_string()),
            ]
        );

        // Rejects bad filenames (dotfile, uppercase).
        for bad_name in [".hidden.sshsig", "UPPER.sshsig"] {
            let bad_dir = tmp.path().join(format!("bad-{bad_name}"));
            fs::create_dir_all(&bad_dir).expect("mkdir");
            fs::write(bad_dir.join(bad_name), "PEM").expect("write bad");
            let err = read_signature_dir_checked(&bad_dir).expect_err("bad filename rejected");
            assert!(
                err.to_string().contains("disallowed filename"),
                "{bad_name}: {err:#}"
            );
        }

        // Rejects >64 entries.
        let many_dir = tmp.path().join("many-sigs");
        fs::create_dir_all(&many_dir).expect("mkdir");
        for i in 0..=crate::trust::MAX_SIGNATURES_PER_TARGET {
            fs::write(many_dir.join(format!("{i:02}-sig.sshsig")), "PEM").expect("write");
        }
        let err_many = read_signature_dir_checked(&many_dir).expect_err(">64 entries rejected");
        assert!(
            err_many.to_string().contains("exceeds maximum entry limit"),
            "{err_many:#}"
        );
    }

    #[test]
    fn trust_anchor_loader_and_backend_guards_cover_all_sources_and_errors() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let (_priv_path, pub_path) = write_test_key(tmp.path(), [77u8; 32]);
        let pub_line = fs::read_to_string(&pub_path).expect("read pub");

        assert_eq!(
            SigningKeySource::AgentPublicKey(pub_line.trim().to_string()).display_label(),
            "ssh-agent"
        );

        // Non-regular path (directory) is rejected by ensure_regular_non_symlink.
        let err_dir = ensure_regular_non_symlink(tmp.path(), "trust key")
            .expect_err("directory must be rejected");
        assert!(
            err_dir.to_string().contains("must be a regular file"),
            "{err_dir:#}"
        );

        // Neither source -> Ok(None).
        assert!(
            load_trust_anchor(None, None, &[SignatureNamespace::BundleV1])
                .expect("none")
                .is_none()
        );

        // Combining --verify-key and --allowed-signers fails.
        let err_both = load_trust_anchor(
            Some(pub_path.to_str().unwrap()),
            Some(&pub_path),
            &[SignatureNamespace::BundleV1],
        )
        .expect_err("both trust sources must fail");
        assert!(
            err_both.to_string().contains("cannot be combined"),
            "{err_both:#}"
        );

        // Blank --verify-key fails.
        let err_empty = load_trust_anchor(Some("   "), None, &[SignatureNamespace::BundleV1])
            .expect_err("empty verify-key must fail");
        assert!(
            err_empty.to_string().contains("must not be empty"),
            "{err_empty:#}"
        );

        // Inline OpenSSH public key loads directly with label "inline public key".
        let inline_anchor =
            load_trust_anchor(Some(pub_line.trim()), None, &[SignatureNamespace::BundleV1])
                .expect("inline anchor")
                .expect("some inline anchor");
        assert_eq!(inline_anchor.source_label, "inline public key");
        assert_eq!(inline_anchor.signers.len(), 1);

        // Malformed inline public key fails with parse context.
        let err_bad_pub = load_trust_anchor(
            Some("ssh-ed25519 not-valid-base64!!!"),
            None,
            &[SignatureNamespace::BundleV1],
        )
        .expect_err("malformed inline key must fail");
        assert!(
            err_bad_pub
                .to_string()
                .contains("failed to parse public key"),
            "{err_bad_pub:#}"
        );

        // Valid allowed_signers file loads cleanly.
        let signers_path = tmp.path().join("allowed_signers");
        fs::write(
            &signers_path,
            format!(
                "tester@hpc.example namespaces=\"hpc-compose:bundle:v1\" {}\n",
                pub_line.trim()
            ),
        )
        .expect("write allowed_signers");
        let signers_anchor = load_trust_anchor(None, Some(&signers_path), &[])
            .expect("allowed_signers anchor")
            .expect("some allowed_signers");
        assert_eq!(signers_anchor.signers.len(), 1);
        assert_eq!(
            signers_anchor.source_label,
            signers_path.display().to_string()
        );

        // Empty / comments-only allowed_signers file fails.
        let empty_signers = tmp.path().join("empty_signers");
        fs::write(&empty_signers, "# only comments\n\n").expect("write empty signers");
        let err_empty_signers = load_trust_anchor(None, Some(&empty_signers), &[])
            .expect_err("empty allowed_signers must fail");
        assert!(
            err_empty_signers
                .to_string()
                .contains("contains no signer entries"),
            "{err_empty_signers:#}"
        );

        // Malformed allowed_signers line fails with parse context.
        let bad_signers = tmp.path().join("bad_signers");
        fs::write(&bad_signers, "alice ssh-ed25519 invalid!!!\n").expect("write bad signers");
        let err_bad_signers = load_trust_anchor(None, Some(&bad_signers), &[])
            .expect_err("malformed allowed_signers must fail");
        assert!(
            err_bad_signers
                .to_string()
                .contains("failed to parse allowed_signers"),
            "{err_bad_signers:#}"
        );
    }

    #[test]
    fn signature_store_and_verifier_error_paths() {
        let tmp = tempfile::tempdir().expect("tmpdir");

        // write_signature_file fails when parent is a regular file or destination is a directory.
        let blocker = tmp.path().join("blocker");
        fs::write(&blocker, "x").expect("write blocker");
        let err_mkdir = write_signature_file(&blocker.join("01.sshsig"), "PEM")
            .expect_err("file parent must fail");
        assert!(
            err_mkdir
                .to_string()
                .contains("failed to create signature dir"),
            "{err_mkdir:#}"
        );
        let existing_dir = tmp.path().join("sig-as-dir");
        fs::create_dir(&existing_dir).expect("mkdir");
        let err_write = write_signature_file(&existing_dir, "PEM")
            .expect_err("directory destination must fail");
        assert!(
            err_write.to_string().contains("failed to write signature"),
            "{err_write:#}"
        );

        // read_signature_dir_checked fails when directory does not exist.
        let err_missing = read_signature_dir_checked(&tmp.path().join("missing-sigs"))
            .expect_err("missing dir must fail");
        assert!(
            err_missing
                .to_string()
                .contains("failed to inspect signature directory"),
            "{err_missing:#}"
        );

        #[cfg(unix)]
        if unsafe { libc::geteuid() } != 0 {
            use std::os::unix::fs::PermissionsExt;

            // Unreadable signature directory surfaces read_dir error.
            let unreadable_dir = tmp.path().join("unreadable-sigs");
            fs::create_dir(&unreadable_dir).expect("mkdir unreadable");
            fs::set_permissions(&unreadable_dir, fs::Permissions::from_mode(0o000))
                .expect("chmod 0000");
            let err_unreadable =
                read_signature_dir_checked(&unreadable_dir).expect_err("unreadable dir must fail");
            fs::set_permissions(&unreadable_dir, fs::Permissions::from_mode(0o755))
                .expect("restore dir perms");
            assert!(
                err_unreadable
                    .to_string()
                    .contains("failed to read signature directory"),
                "{err_unreadable:#}"
            );

            // Unreadable key file surfaces read error in both cosign and apptainer verifiers.
            let unreadable_key = tmp.path().join("unreadable.pub");
            fs::write(&unreadable_key, "KEY").expect("write key");
            fs::set_permissions(&unreadable_key, fs::Permissions::from_mode(0o000))
                .expect("chmod 0000 key");
            let sif = tmp.path().join("img.sif");
            fs::write(&sif, b"sif-data").expect("write sif");

            let err_cosign = verify_oci_image(
                "docker://ghcr.io#org/app@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                &CosignVerifyOptions {
                    cosign_bin: "unused-cosign",
                    key: Some(unreadable_key.to_str().unwrap()),
                    cert_identity: None,
                    cert_oidc_issuer: None,
                },
            )
            .expect_err("unreadable cosign key must fail");
            let err_apptainer = verify_sif_image(
                "unused-apptainer",
                &sif,
                Some(unreadable_key.to_str().unwrap()),
            )
            .expect_err("unreadable apptainer key must fail");
            fs::set_permissions(&unreadable_key, fs::Permissions::from_mode(0o644))
                .expect("restore key perms");

            assert!(
                err_cosign.to_string().contains("failed to read cosign key"),
                "{err_cosign:#}"
            );
            assert!(
                err_apptainer
                    .to_string()
                    .contains("failed to read apptainer key"),
                "{err_apptainer:#}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn ssh_sig_error_fallback_and_discovery_paths_via_public_api() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let (priv_a, pub_a) = write_test_key(tmp.path(), [11u8; 32]);
        let dir_b = tmp.path().join("other");
        fs::create_dir(&dir_b).expect("mkdir other");
        let (_priv_b, pub_b) = write_test_key(&dir_b, [22u8; 32]);

        let subject = tmp.path().join("image.sqsh");
        fs::write(&subject, b"original-image").expect("write image");

        // 1. Non-UTF-8 key file triggers read error in load_unencrypted_ed25519_key.
        let binary_key = tmp.path().join("binary.key");
        fs::write(&binary_key, [0xff_u8, 0xfe, 0x00]).expect("write binary key");
        let err_read = sign_file(
            SignatureNamespace::ContainerV1,
            &subject,
            &SigningKeySource::KeyPath(binary_key),
            "unused-ssh-keygen",
        )
        .expect_err("non-utf8 key must fail");
        assert!(
            err_read.to_string().contains("failed to read signing key"),
            "{err_read:#}"
        );

        // 2. AgentPublicKey with missing ssh-keygen binary surfaces probe spawn failure.
        let missing_keygen = tmp.path().join("no-such-ssh-keygen");
        let err_spawn = sign_file(
            SignatureNamespace::ContainerV1,
            &subject,
            &SigningKeySource::AgentPublicKey("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest".into()),
            missing_keygen.to_str().unwrap(),
        )
        .expect_err("missing ssh-keygen must fail");
        assert!(
            err_spawn
                .to_string()
                .contains("ssh-keygen signing failed (ssh-agent)"),
            "{err_spawn:#}"
        );

        // 3. Failing ssh-keygen without stderr surfaces "no stderr output".
        let quiet_fail = tmp.path().join("quiet-fail-ssh-keygen");
        crate::platform::write_test_script(&quiet_fail, "#!/bin/sh\nexit 1\n");
        let err_quiet = sign_file(
            SignatureNamespace::ContainerV1,
            &subject,
            &SigningKeySource::AgentPublicKey("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest".into()),
            quiet_fail.to_str().unwrap(),
        )
        .expect_err("quiet fail ssh-keygen must fail");
        assert!(
            err_quiet.to_string().contains("no stderr output"),
            "{err_quiet:#}"
        );

        // 4. Container verification against a mismatched trust anchor reports verification failure.
        let signed = sign_file(
            SignatureNamespace::ContainerV1,
            &subject,
            &SigningKeySource::KeyPath(priv_a.clone()),
            "unused",
        )
        .expect("sign image");
        let sig_path = container_signature_path(&subject);
        write_signature_file(&sig_path, &signed.pem).expect("write sig");
        let wrong_anchor = load_trust_anchor(
            Some(pub_b.to_str().unwrap()),
            None,
            &[SignatureNamespace::ContainerV1],
        )
        .expect("load wrong anchor")
        .expect("some anchor");
        let err_mismatch = verify_container_file_sshsig(&subject, &sig_path, &wrong_anchor)
            .expect_err("mismatched key must fail verification");
        assert!(
            err_mismatch
                .to_string()
                .contains("container signature verification failed"),
            "{err_mismatch:#}"
        );

        // 5. discover_signing_key public entry point with explicit flag, configured key, and git/agent edge cases.
        assert_eq!(
            discover_signing_key(Some(&priv_a), None, tmp.path()).expect("explicit flag"),
            SigningKeySource::KeyPath(priv_a.clone())
        );

        struct EnvSnapshot {
            signing_key: Option<std::ffi::OsString>,
            home: Option<std::ffi::OsString>,
            path: Option<std::ffi::OsString>,
        }
        impl Drop for EnvSnapshot {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match self.signing_key.take() {
                        Some(v) => std::env::set_var(ssh_sig::SIGNING_KEY_ENV, v),
                        None => std::env::remove_var(ssh_sig::SIGNING_KEY_ENV),
                    }
                    match self.home.take() {
                        Some(v) => std::env::set_var("HOME", v),
                        None => std::env::remove_var("HOME"),
                    }
                    match self.path.take() {
                        Some(v) => std::env::set_var("PATH", v),
                        None => std::env::remove_var("PATH"),
                    }
                }
            }
        }

        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvSnapshot {
            signing_key: std::env::var_os(ssh_sig::SIGNING_KEY_ENV),
            home: std::env::var_os("HOME"),
            path: std::env::var_os("PATH"),
        };

        let fake_bin = tmp.path().join("bin");
        fs::create_dir(&fake_bin).expect("mkdir bin");
        let git_mode_file = tmp.path().join("git-mode");
        crate::platform::write_test_script(
            &fake_bin.join("git"),
            &format!(
                r#"#!/bin/sh
mode="$(/bin/cat '{}' 2>/dev/null || echo off)"
if [ "$3" = "config" ] && [ "$4" = "gpg.format" ]; then
  echo "ssh"
  exit 0
fi
if [ "$3" = "config" ] && [ "$4" = "user.signingkey" ]; then
  case "$mode" in
    empty-key-prefix) echo "key::   "; exit 0 ;;
    sk-ecdsa) echo "sk-ecdsa-sha2-nistp256@openssh.com AAAAGnNrLWVjZHNh user@git"; exit 0 ;;
    tilde) echo "~/.ssh/id_ed25519"; exit 0 ;;
    empty-val) echo ""; exit 0 ;;
    fail) exit 1 ;;
  esac
fi
exit 1
"#,
                git_mode_file.display()
            ),
        );
        crate::platform::write_test_script(&fake_bin.join("ssh-add"), "#!/bin/sh\nexit 1\n");

        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::remove_var(ssh_sig::SIGNING_KEY_ENV);
            std::env::remove_var("HOME");
            std::env::set_var("PATH", &fake_bin);
        }

        // Configured key succeeds when SIGNING_KEY_ENV is unset.
        assert_eq!(
            discover_signing_key(None, Some(pub_a.to_str().unwrap()), tmp.path())
                .expect("configured key"),
            SigningKeySource::KeyPath(pub_a)
        );

        // `key::   ` fails explicitly.
        fs::write(&git_mode_file, "empty-key-prefix").expect("mode");
        let err_empty_inline =
            discover_signing_key(None, None, tmp.path()).expect_err("empty key:: must fail");
        assert!(
            err_empty_inline
                .to_string()
                .contains("empty 'key::' public key"),
            "{err_empty_inline:#}"
        );

        // `sk-ecdsa-sha2-...` bare pubkey resolves to AgentPublicKey.
        fs::write(&git_mode_file, "sk-ecdsa").expect("mode");
        assert_eq!(
            discover_signing_key(None, None, tmp.path()).expect("sk-ecdsa bare pubkey"),
            SigningKeySource::AgentPublicKey(
                "sk-ecdsa-sha2-nistp256@openssh.com AAAAGnNrLWVjZHNh user@git".to_string()
            )
        );

        // `~/...` without absolute HOME errors explicitly.
        fs::write(&git_mode_file, "tilde").expect("mode");
        let err_no_home =
            discover_signing_key(None, None, tmp.path()).expect_err("tilde without HOME must fail");
        assert!(
            err_no_home
                .to_string()
                .contains("requires an absolute HOME directory"),
            "{err_no_home:#}"
        );

        // Empty user.signingkey and failing user.signingkey fall through to "no SSH signing key found".
        for mode in ["empty-val", "fail"] {
            fs::write(&git_mode_file, mode).expect("mode");
            let err_none = discover_signing_key(None, None, tmp.path()).expect_err("no key found");
            assert!(
                err_none.to_string().contains("no SSH signing key found"),
                "{mode}: {err_none:#}"
            );
        }

        // Missing `git` and `ssh-add` binaries (empty PATH) also fall through cleanly.
        let empty_bin = tmp.path().join("empty-bin");
        fs::create_dir(&empty_bin).expect("mkdir empty-bin");
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("PATH", &empty_bin);
        }
        let err_no_bins =
            discover_signing_key(None, None, tmp.path()).expect_err("no bins -> no key");
        assert!(
            err_no_bins.to_string().contains("no SSH signing key found"),
            "{err_no_bins:#}"
        );
    }
}
