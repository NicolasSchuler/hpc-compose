use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use crate::job::file_digest::sha256_file;

use super::super::*;
use super::*;

#[test]
fn export_artifacts_verifies_compute_node_digests_and_rejects_corruption() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
    fs::write(payload_dir.join("metrics/a.json"), b"good-a\n").expect("a");
    fs::write(payload_dir.join("metrics/b.json"), b"good-b\n").expect("b");
    let sha_a = sha256_file(&payload_dir.join("metrics/a.json")).expect("sha a");

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "default".into(),
        ArtifactBundleManifest {
            declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/metrics".into()],
            copied_relative_paths: vec!["metrics".into()],
            warnings: Vec::new(),
        },
    )]);
    manifest.file_digests = BTreeMap::from([
        ("metrics/a.json".into(), Some(sha_a.clone())),
        ("metrics/b.json".into(), None), // null budget-skipped digest allowed
    ]);
    write_artifact_manifest(&record, &manifest);

    export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect("matching and null compute-node digests succeed");

    // Corrupt a.json in payload_dir -> export must fail loudly without publishing corruption.
    fs::write(payload_dir.join("metrics/a.json"), b"tampered-a\n").expect("tamper");
    let err = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("digest mismatch must fail");
    assert!(
        err.to_string()
            .contains("compute-node artifact digest mismatch")
    );
    let export_dir = resolve_export_dir(
        &record.compose_file,
        record.artifact_export_dir.as_deref().expect("export dir"),
        &record.job_id,
    );
    assert_eq!(
        fs::read_to_string(export_dir.join("metrics/a.json")).expect("unchanged export"),
        "good-a\n"
    );

    // Restore a.json, record digest for missing file metrics/ghost.json -> fail loudly.
    fs::write(payload_dir.join("metrics/a.json"), b"good-a\n").expect("restore");
    manifest
        .file_digests
        .insert("metrics/ghost.json".into(), Some(sha_a));
    write_artifact_manifest(&record, &manifest);
    let err = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("missing expected file must fail");
    assert!(err.to_string().contains("missing from exported payload"));

    // Remove ghost, inject an unexpected new file metrics/sneaky.json -> fail loudly.
    manifest.file_digests.remove("metrics/ghost.json");
    write_artifact_manifest(&record, &manifest);
    fs::write(payload_dir.join("metrics/sneaky.json"), b"injected\n").expect("sneaky");
    let err = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("unexpected injected file must fail");
    assert!(err.to_string().contains("not recorded at teardown"));
    fs::remove_file(payload_dir.join("metrics/sneaky.json")).expect("cleanup sneaky");

    // Tightening an existing destination directory to 0700 must be preserved across re-export.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metrics_dest = export_dir.join("metrics");
        fs::set_permissions(&metrics_dest, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
        export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect("re-export succeeds");
        let mode = fs::metadata(&metrics_dest)
            .expect("metrics dest meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode, 0o700,
            "re-export must preserve restrictive 0700 directory permissions"
        );
    }
}

#[test]
fn verify_exported_artifacts_with_trust_covers_integrity_errors_and_signature_states() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let export_dir = tmp.path().join("export");
    fs::create_dir_all(&export_dir).expect("mkdir export");

    // 1. Missing _hpc-compose/bundles directory
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect_err("missing metadata dir must fail");
    assert!(format!("{err:#}").contains("was not found"), "{err:#}");

    let bundles_dir = export_dir.join("_hpc-compose/bundles");
    fs::create_dir_all(&bundles_dir).expect("mkdir bundles");

    // 2. Empty bundles dir (no *.sha256)
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect_err("empty bundles dir must fail");
    assert!(
        format!("{err:#}").contains("no exported artifact checksum manifests"),
        "{err:#}"
    );

    // Create a valid artifact file and compute its SHA-256
    let payload = export_dir.join("model.bin");
    fs::write(&payload, b"weights-v1").expect("write payload");
    let good_sha = sha256_file(&payload).expect("sha256");

    // 3. Empty manifest (only blank lines)
    let manifest_path = bundles_dir.join("default.sha256");
    fs::write(&manifest_path, "\n\n").expect("empty lines manifest");
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect_err("zero-entry manifest must fail");
    assert!(
        format!("{err:#}").contains("contains no entries"),
        "{err:#}"
    );

    // 4. Malformed checksum line (no double space)
    fs::write(&manifest_path, format!("{good_sha} model.bin\n")).expect("malformed");
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect_err("malformed line must fail");
    assert!(
        format!("{err:#}").contains("malformed checksum line"),
        "{err:#}"
    );

    // 5. Unsafe relative traversal (../) and absolute path
    fs::write(&manifest_path, format!("{good_sha}  ../escape.bin\n")).expect("traversal");
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect_err("parent traversal must fail");
    assert!(format!("{err:#}").contains("unsafe path"), "{err:#}");

    fs::write(&manifest_path, format!("{good_sha}  /etc/passwd\n")).expect("abs path");
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect_err("abs path must fail");
    assert!(format!("{err:#}").contains("unsafe path"), "{err:#}");

    // 6. SHA-256 mismatch
    let wrong_sha = "0".repeat(64);
    fs::write(&manifest_path, format!("{wrong_sha}  model.bin\n")).expect("mismatch");
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect_err("sha mismatch must fail");
    assert!(format!("{err:#}").contains("SHA-256 mismatch"), "{err:#}");

    // 7. Valid manifest without signatures -> verified, trust = None
    let valid_manifest = format!("{good_sha}  model.bin\n");
    fs::write(&manifest_path, &valid_manifest).expect("valid manifest");
    let ok = verify_exported_artifacts_with_trust(
        &export_dir,
        &["default".to_string(), "default".to_string()],
        None,
        None,
    )
    .expect("unsigned verify");
    assert!(ok.verified);
    assert_eq!(ok.bundles.len(), 1);
    assert_eq!(ok.bundles[0].files_verified, 1);
    assert!(ok.bundles[0].trust.is_none());

    // Generate an Ed25519 keypair + pub key file for trust verification
    let keypair = ssh_key::private::Ed25519Keypair::from_seed(&[11u8; 32]);
    let priv_key = ssh_key::PrivateKey::new(keypair.into(), "author@example").expect("priv");
    let pub_openssh = priv_key.public_key().to_openssh().expect("openssh");
    let pub_path = tmp.path().join("author.pub");
    fs::write(&pub_path, format!("{pub_openssh}\n")).expect("write pub");
    let pub_path_str = pub_path.to_str().expect("utf8 path");

    // 8. Anchor + missing .sigs dir -> rejected
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
        .expect_err("missing .sigs with anchor must fail");
    assert!(
        format!("{err:#}").contains("is unsigned; trust policy"),
        "{err:#}"
    );

    // 9. Empty .sigs dir: unsigned -> trust None; anchor -> rejected
    let sigs_dir = bundles_dir.join("default.sigs");
    fs::create_dir_all(&sigs_dir).expect("mkdir sigs");
    let empty_unsigned = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect("empty sigs unsigned ok");
    assert!(empty_unsigned.bundles[0].trust.is_none());
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
        .expect_err("empty .sigs with anchor must fail");
    assert!(
        format!("{err:#}").contains("contains no .sshsig files"),
        "{err:#}"
    );

    // 10. Invalid .sshsig (signed over wrong bytes) -> anchor fails
    let bad_sig = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::ArtifactV1.as_str(),
        ssh_key::HashAlg::Sha512,
        b"wrong-manifest-bytes",
    )
    .expect("sign wrong bytes")
    .to_pem(ssh_key::LineEnding::LF)
    .expect("pem");
    let sig_file = sigs_dir.join("author.sshsig");
    fs::write(&sig_file, &bad_sig).expect("write bad sig");
    let err = verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
        .expect_err("invalid sig with anchor must fail");
    assert!(
        format!("{err:#}").contains("artifact signature verification failed"),
        "{err:#}"
    );

    // 11. Valid .sshsig: unsigned -> PresentUnverified; with anchor -> Verified
    let good_sig = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::ArtifactV1.as_str(),
        ssh_key::HashAlg::Sha512,
        valid_manifest.as_bytes(),
    )
    .expect("sign valid manifest")
    .to_pem(ssh_key::LineEnding::LF)
    .expect("pem");
    fs::write(&sig_file, &good_sig).expect("write good sig");

    let unverified = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
        .expect("unsigned with sigs");
    let unverified_trust = unverified.bundles[0]
        .trust
        .as_ref()
        .expect("present unverified trust");
    assert_eq!(
        unverified_trust.signature_status,
        crate::trust::SignatureStatus::PresentUnverified
    );

    let verified = verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
        .expect("verified with anchor");
    let verified_trust = verified.bundles[0].trust.as_ref().expect("verified trust");
    assert_eq!(
        verified_trust.signature_status,
        crate::trust::SignatureStatus::Verified
    );
    assert!(verified_trust.author_signatures.iter().any(|s| s.valid));

    // 12. Symlinked _hpc-compose/bundles directory rejected
    #[cfg(unix)]
    {
        let sym_export = tmp.path().join("sym-export");
        fs::create_dir_all(sym_export.join("_hpc-compose")).expect("mkdir");
        std::os::unix::fs::symlink(&bundles_dir, sym_export.join("_hpc-compose/bundles"))
            .expect("symlink");
        let err = verify_exported_artifacts_with_trust(&sym_export, &[], None, None)
            .expect_err("symlinked bundles dir must fail");
        assert!(
            format!("{err:#}").contains("must be a regular directory"),
            "{err:#}"
        );
    }
}

#[test]
fn artifact_verify_report_text_lines_renders_verified_present_unverified_failed_and_unsigned() {
    let make_entry =
        |name: &str, trust: Option<crate::trust::BundleTrustReport>| ArtifactBundleVerifyEntry {
            name: name.to_string(),
            checksum_path: PathBuf::from(format!("/tmp/{name}.sha256")),
            files_verified: 2,
            trust,
        };
    let report = ArtifactVerifyReport {
        export_dir: PathBuf::from("/tmp/export"),
        verified: true,
        bundles: vec![
            make_entry(
                "verified",
                Some(crate::trust::BundleTrustReport {
                    bundle_root_sha256: "a".repeat(64),
                    signature_status: crate::trust::SignatureStatus::Verified,
                    author_signatures: vec![crate::trust::VerifiedSignatureRecord {
                        filename: "a.sshsig".into(),
                        principal: "alice@hpc".into(),
                        key_fingerprint: "SHA256:abc".into(),
                        namespace: "hpc-compose-artifact-v1".into(),
                        valid: true,
                        detail: None,
                    }],
                    witness_signatures: Vec::new(),
                    container_chain: Vec::new(),
                    policy_satisfied: true,
                    failures: Vec::new(),
                }),
            ),
            make_entry(
                "unverified",
                Some(crate::trust::BundleTrustReport {
                    bundle_root_sha256: "b".repeat(64),
                    signature_status: crate::trust::SignatureStatus::PresentUnverified,
                    author_signatures: Vec::new(),
                    witness_signatures: Vec::new(),
                    container_chain: Vec::new(),
                    policy_satisfied: true,
                    failures: Vec::new(),
                }),
            ),
            make_entry(
                "failed",
                Some(crate::trust::BundleTrustReport {
                    bundle_root_sha256: "c".repeat(64),
                    signature_status: crate::trust::SignatureStatus::Failed,
                    author_signatures: Vec::new(),
                    witness_signatures: Vec::new(),
                    container_chain: Vec::new(),
                    policy_satisfied: false,
                    failures: vec!["bad key".into(), "expired".into()],
                }),
            ),
            make_entry(
                "unsigned",
                Some(crate::trust::BundleTrustReport {
                    bundle_root_sha256: "d".repeat(64),
                    signature_status: crate::trust::SignatureStatus::Unsigned,
                    author_signatures: Vec::new(),
                    witness_signatures: Vec::new(),
                    container_chain: Vec::new(),
                    policy_satisfied: true,
                    failures: Vec::new(),
                }),
            ),
        ],
    };
    let lines = crate::output::logs::format_artifact_verify_lines(&report);
    assert!(lines[0].contains("4 bundle(s), 8 file(s)"));
    assert!(lines.iter().any(|l| l.contains(
        "bundle 'verified': signature VERIFIED (alice@hpc, SHA256:abc, hpc-compose-artifact-v1)"
    )));
    assert!(
        lines
            .iter()
            .any(|l| l.contains("bundle 'unverified': signature PRESENT BUT UNVERIFIED"))
    );
    assert!(
        lines
            .iter()
            .any(|l| l.contains("bundle 'failed': signature FAILED (bad key; expired)"))
    );
    assert!(!lines.iter().any(|l| l.contains("bundle 'unsigned'")));
}

#[test]
fn count_directory_files_and_verify_exported_provenance_cover_all_states() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    assert_eq!(
        count_directory_files_and_bytes(&tmp.path().join("nope")),
        (0, 0)
    );
    let tree = tmp.path().join("tree");
    fs::create_dir_all(tree.join("sub")).expect("mkdir");
    fs::write(tree.join("a.bin"), b"12345").expect("a");
    fs::write(tree.join("sub/b.bin"), b"xy").expect("b");
    assert_eq!(count_directory_files_and_bytes(&tree), (2, 7));

    let export_dir = tmp.path().join("exports");
    assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
    let bundles_dir = export_dir.join("_hpc-compose/bundles");
    fs::create_dir_all(&bundles_dir).expect("mkdir bundles");
    fs::write(bundles_dir.join("note.txt"), "skip").expect("txt");
    fs::write(bundles_dir.join("bad.json"), "{bad").expect("bad");
    assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
    fs::write(bundles_dir.join("other.json"), r#"{"job_id":"99"}"#).expect("other");
    assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
    fs::write(bundles_dir.join("mine.json"), r#"{"job_id":"42"}"#).expect("mine");
    assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
    fs::remove_file(bundles_dir.join("other.json")).expect("rm other");
    verify_exported_provenance_for_job(&export_dir, "42").expect("matching ok");
}
