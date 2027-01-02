//! Runtime artifact preparation for container and host backends.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};

use crate::cache::{
    extract_inline_registry_digest, read_manifest_verification, record_manifest_verification,
    sha256_artifact_file, touch_manifest,
};
use crate::planner::ImageSource;
use crate::runtime_plan::{
    RuntimePlan, base_image_cache_key, base_image_path_for_backend, prepared_image_cache_key,
};
#[cfg(test)]
use crate::runtime_plan::{RuntimeService, build_runtime_plan};
use crate::signing::{
    CosignVerifyOptions, LoadedTrustAnchor, container_signature_path, load_trust_anchor,
    verify_container_file_sshsig, verify_oci_image, verify_sif_image,
};
use crate::spec::{RuntimeBackend, RuntimeVerifyConfig, RuntimeVerifyMethod};
use crate::trust::{ContainerTrustPolicy, ContainerVerificationReceipt, SignatureNamespace};

mod backend;
mod options;
mod stream;
mod transaction;

use backend::{ContainerPrepareBackend, LocalImageMatch, PyxisBackend, SifBackend};
use transaction::{
    BaseArtifactTransaction, PreparedArtifactTransaction, run_base_artifact_transaction,
    run_prepared_artifact_transaction,
};

#[cfg(test)]
use options::NoopPrepareReporter;
#[cfg(test)]
pub(crate) use options::PREPARE_VERBOSE_ENV;
pub(crate) use options::{
    ArtifactAction, ArtifactStatus, ENROOT_TEMP_DIR_ENV, PrepareOptions, PrepareReporter,
    PrepareSummary, ServicePrepareResult, prepare_verbose_enabled, resolve_enroot_temp_dir,
};

/// Imports and prepares any missing runtime artifacts for the given plan.
///
/// Equivalent to [`prepare_runtime_plan_with_reporter`] with a no-op reporter;
/// kept for unit tests that do not render sub-progress.
#[cfg(test)]
fn prepare_runtime_plan(plan: &RuntimePlan, options: &PrepareOptions) -> Result<PrepareSummary> {
    prepare_runtime_plan_with_reporter(plan, options, &NoopPrepareReporter)
}

/// Imports and prepares any missing runtime artifacts, forwarding live
/// sub-progress (image import phases, tool output, byte counts) to `reporter`.
pub(crate) fn prepare_runtime_plan_with_reporter(
    plan: &RuntimePlan,
    options: &PrepareOptions,
    reporter: &dyn PrepareReporter,
) -> Result<PrepareSummary> {
    match plan.runtime.backend {
        RuntimeBackend::Pyxis => {
            let backend = PyxisBackend::initialize(plan, options)?;
            prepare_container_runtime_plan(plan, options, reporter, &backend)
        }
        RuntimeBackend::Apptainer | RuntimeBackend::Singularity => {
            let backend = SifBackend::initialize(plan, options)?;
            prepare_container_runtime_plan(plan, options, reporter, &backend)
        }
        RuntimeBackend::Host => prepare_host_runtime_plan(plan),
    }
}

fn resolve_active_verify_config(
    plan: &RuntimePlan,
    options: &PrepareOptions,
) -> Option<RuntimeVerifyConfig> {
    if let Some(cfg) = &plan.runtime.verify {
        if !cfg.policy.is_active() {
            return None;
        }
        let mut resolved = cfg.clone();
        if resolved.key.is_none() && resolved.cert_identity.is_none() {
            resolved.key = options.container_verify_key.clone();
        }
        return Some(resolved);
    }
    if options.default_verify_policy.is_active() {
        return Some(RuntimeVerifyConfig {
            policy: options.default_verify_policy,
            key: options.container_verify_key.clone(),
            ..RuntimeVerifyConfig::default()
        });
    }
    None
}

fn load_container_ssh_anchor(key: &str) -> Result<LoadedTrustAnchor> {
    let first = load_trust_anchor(Some(key), None, &[SignatureNamespace::ContainerV1]);
    match first {
        Ok(Some(anchor)) => Ok(anchor),
        Ok(None) => bail!("runtime.verify requires a public key or allowed_signers file"),
        Err(pub_err) => {
            let path = Path::new(key);
            if path.is_file()
                && let Ok(Some(anchor)) =
                    load_trust_anchor(None, Some(path), &[SignatureNamespace::ContainerV1])
            {
                return Ok(anchor);
            }
            Err(pub_err)
        }
    }
}

fn expected_trust_root_for_verify(verify: &RuntimeVerifyConfig) -> Option<String> {
    let key = verify.key.as_deref()?;
    let path = Path::new(key);
    if path.is_file() {
        let bytes = std::fs::read(path).ok()?;
        Some(crate::trust::sha256_hex(&bytes))
    } else {
        Some(crate::trust::sha256_hex(key.as_bytes()))
    }
}

fn apply_verify_policy(
    policy: ContainerTrustPolicy,
    service_name: &str,
    reporter: &dyn PrepareReporter,
    outcome: Result<Option<ContainerVerificationReceipt>>,
) -> Result<Option<ContainerVerificationReceipt>> {
    match outcome {
        Ok(receipt) => Ok(receipt),
        Err(err) => match policy {
            ContainerTrustPolicy::Warn => {
                reporter.step_notice(service_name, &format!("runtime.verify warning: {err}"));
                Ok(None)
            }
            ContainerTrustPolicy::BlessedBase | ContainerTrustPolicy::BlessedOnly => Err(err),
            ContainerTrustPolicy::Off => Ok(None),
        },
    }
}

fn verify_local_container_artifact(
    path: &Path,
    service_name: &str,
    verify: &RuntimeVerifyConfig,
    options: &PrepareOptions,
    backend: RuntimeBackend,
    reporter: &dyn PrepareReporter,
) -> Result<Option<ContainerVerificationReceipt>> {
    let sig_path = container_signature_path(path);
    let is_sif = path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("sif"));
    let run = || -> Result<Option<ContainerVerificationReceipt>> {
        match verify.method {
            RuntimeVerifyMethod::Digest => Ok(None),
            RuntimeVerifyMethod::Cosign => bail!(
                "runtime.verify method 'cosign' applies to remote OCI images, not local container '{}'; use method 'ssh_sig', 'apptainer', or 'auto'",
                path.display()
            ),
            RuntimeVerifyMethod::SshSig => {
                let Some(key) = verify.key.as_deref() else {
                    bail!(
                        "runtime.verify with method 'ssh_sig' requires `runtime.verify.key` (or `[defaults.trust].container_verify_key`) to verify '{}'",
                        path.display()
                    );
                };
                if !sig_path.exists() {
                    bail!(
                        "missing detached container signature '{}' for '{}'; sign it with `hpc-compose cache sign {}`",
                        sig_path.display(),
                        path.display(),
                        path.display()
                    );
                }
                let anchor = load_container_ssh_anchor(key)?;
                verify_container_file_sshsig(path, &sig_path, &anchor).map(Some)
            }
            RuntimeVerifyMethod::Apptainer => {
                let sif_bin = match backend {
                    RuntimeBackend::Singularity => options.singularity_bin.as_str(),
                    _ => options.apptainer_bin.as_str(),
                };
                verify_sif_image(sif_bin, path, verify.key.as_deref()).map(Some)
            }
            RuntimeVerifyMethod::Auto => {
                if !is_sif || sig_path.exists() {
                    let Some(key) = verify.key.as_deref() else {
                        bail!(
                            "runtime.verify requires `runtime.verify.key` (or `[defaults.trust].container_verify_key`) to verify local container '{}'",
                            path.display()
                        );
                    };
                    if !sig_path.exists() {
                        bail!(
                            "missing detached container signature '{}' for '{}'; sign it with `hpc-compose cache sign {}`",
                            sig_path.display(),
                            path.display(),
                            path.display()
                        );
                    }
                    let anchor = load_container_ssh_anchor(key)?;
                    verify_container_file_sshsig(path, &sig_path, &anchor).map(Some)
                } else {
                    let sif_bin = match backend {
                        RuntimeBackend::Singularity => options.singularity_bin.as_str(),
                        _ => options.apptainer_bin.as_str(),
                    };
                    verify_sif_image(sif_bin, path, verify.key.as_deref()).map(Some)
                }
            }
        }
    };
    apply_verify_policy(verify.policy, service_name, reporter, run())
}

fn verify_remote_oci_before_import(
    remote: &str,
    service_name: &str,
    verify: &RuntimeVerifyConfig,
    options: &PrepareOptions,
    reporter: &dyn PrepareReporter,
) -> Result<Option<ContainerVerificationReceipt>> {
    let run = || -> Result<Option<ContainerVerificationReceipt>> {
        if verify.enforces_digest_pin()
            && extract_inline_registry_digest(&ImageSource::Remote(remote.to_string())).is_none()
        {
            bail!(
                "service '{service_name}' image '{remote}' is not pinned by `@sha256:` digest as required by runtime.verify (policy '{}')",
                verify.policy.as_str()
            );
        }
        match verify.method {
            RuntimeVerifyMethod::Digest => Ok(None),
            RuntimeVerifyMethod::Cosign => verify_oci_image(
                remote,
                &CosignVerifyOptions {
                    cosign_bin: &options.cosign_bin,
                    key: verify.key.as_deref(),
                    cert_identity: verify.cert_identity.as_deref(),
                    cert_oidc_issuer: verify.cert_oidc_issuer.as_deref(),
                },
            )
            .map(Some),
            RuntimeVerifyMethod::Auto => {
                if verify.key.is_some() || verify.cert_identity.is_some() {
                    verify_oci_image(
                        remote,
                        &CosignVerifyOptions {
                            cosign_bin: &options.cosign_bin,
                            key: verify.key.as_deref(),
                            cert_identity: verify.cert_identity.as_deref(),
                            cert_oidc_issuer: verify.cert_oidc_issuer.as_deref(),
                        },
                    )
                    .map(Some)
                } else {
                    Ok(None)
                }
            }
            RuntimeVerifyMethod::SshSig | RuntimeVerifyMethod::Apptainer => Ok(None),
        }
    };
    apply_verify_policy(verify.policy, service_name, reporter, run())
}

fn prepare_container_runtime_plan<B: ContainerPrepareBackend>(
    plan: &RuntimePlan,
    options: &PrepareOptions,
    reporter: &dyn PrepareReporter,
    backend: &B,
) -> Result<PrepareSummary> {
    let mut summary = PrepareSummary::default();
    let mut refreshed_base_images = HashSet::new();
    let mut local_image_digests: HashMap<PathBuf, Option<String>> = HashMap::new();
    let active_verify = resolve_active_verify_config(plan, options);
    let expected_trust_root = active_verify
        .as_ref()
        .and_then(expected_trust_root_for_verify);

    for service in &plan.ordered_services {
        let mut result = ServicePrepareResult {
            service_name: service.name.clone(),
            base_image: None,
            runtime_image: ArtifactStatus {
                path: service.runtime_image.clone(),
                action: ArtifactAction::Present,
                note: None,
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: None,
            },
        };

        let (is_local, base_artifact_sha256) = if let Some(local_match) =
            backend.match_local_image(service)
        {
            match local_match {
                LocalImageMatch::Supported { path, direct_note } => {
                    if !path.is_file() {
                        bail!("{}", backend.missing_local_image_error(service, path));
                    }
                    let local_verification = if let Some(verify) = &active_verify {
                        verify_local_container_artifact(
                            path,
                            &service.name,
                            verify,
                            options,
                            plan.runtime.backend,
                            reporter,
                        )?
                    } else {
                        None
                    };
                    let artifact_sha256 = local_image_digests
                        .entry(path.to_path_buf())
                        .or_insert_with(|| sha256_artifact_file(path))
                        .clone();
                    let base_sha = artifact_sha256.clone();
                    result.runtime_image = ArtifactStatus {
                        path: path.to_path_buf(),
                        action: ArtifactAction::Present,
                        note: Some(direct_note.to_string()),
                        artifact_sha256,
                        registry_digest: None,
                        base_artifact_sha256: None,
                        prepare_recipe_sha256: None,
                        verification: local_verification,
                    };
                    (true, base_sha)
                }
                LocalImageMatch::Unsupported { message } => bail!("{message}"),
            }
        } else {
            match &service.source {
                ImageSource::Remote(remote) => {
                    let base_path =
                        base_image_path_for_backend(&plan.cache_dir, service, plan.runtime.backend);
                    let base_cache_key = base_image_cache_key(service);
                    let existing_receipt = read_manifest_verification(&base_path);
                    let needs_remote_verify = active_verify.is_some()
                        && (options.force_rebuild
                            || !crate::cache::image_artifact_is_committed(
                                &base_path,
                                crate::cache::CacheEntryKind::Base,
                                &base_cache_key,
                            )
                            || existing_receipt.is_none());
                    let mut oci_receipt = if needs_remote_verify {
                        if let Some(verify) = &active_verify {
                            verify_remote_oci_before_import(
                                remote,
                                &service.name,
                                verify,
                                options,
                                reporter,
                            )?
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let base_outcome = run_base_artifact_transaction(
                        &BaseArtifactTransaction {
                            target: &base_path,
                            service,
                            cache_key: &base_cache_key,
                            force_rebuild: options.force_rebuild,
                            verify_cache_integrity: active_verify.is_some(),
                            expected_trust_root_sha256: expected_trust_root.as_deref(),
                            reporter,
                        },
                        &mut refreshed_base_images,
                        |staging| backend.import_base_image(service, remote, staging, reporter),
                    )?;
                    let base_sha = base_outcome.artifact_sha256.clone();
                    let mut base_verification = base_outcome.verification;
                    if let Some(mut receipt) = oci_receipt.take() {
                        if let Some(sha) = &base_sha {
                            receipt.verified_artifact_sha256 = sha.clone();
                        }
                        receipt.verified_artifact_size_bytes =
                            std::fs::metadata(&base_path).map(|m| m.len()).unwrap_or(0);
                        record_manifest_verification(&base_path, receipt.clone())?;
                        base_verification = Some(receipt);
                    } else if let Some(verify) = &active_verify
                        && matches!(
                            verify.method,
                            RuntimeVerifyMethod::SshSig | RuntimeVerifyMethod::Apptainer
                        )
                        && let Some(receipt) = verify_local_container_artifact(
                            &base_path,
                            &service.name,
                            verify,
                            options,
                            plan.runtime.backend,
                            reporter,
                        )?
                    {
                        record_manifest_verification(&base_path, receipt.clone())?;
                        base_verification = Some(receipt);
                    }
                    result.base_image = Some(ArtifactStatus {
                        path: base_path.clone(),
                        action: base_outcome.action,
                        note: None,
                        artifact_sha256: base_outcome.artifact_sha256.clone(),
                        registry_digest: base_outcome.registry_digest.clone(),
                        base_artifact_sha256: None,
                        prepare_recipe_sha256: None,
                        verification: base_verification.clone(),
                    });
                    if service.prepare.is_none() {
                        result.runtime_image = ArtifactStatus {
                            path: base_path,
                            action: base_outcome.action,
                            note: Some(backend.direct_base_note().to_string()),
                            artifact_sha256: base_outcome.artifact_sha256,
                            registry_digest: base_outcome.registry_digest,
                            base_artifact_sha256: None,
                            prepare_recipe_sha256: None,
                            verification: base_verification,
                        };
                    }
                    (false, base_sha)
                }
                ImageSource::Host => unreachable!("host backend handled before container prepare"),
                ImageSource::LocalSqsh(_) | ImageSource::LocalSif(_) => {
                    unreachable!("handled by backend.match_local_image")
                }
            }
        };

        let Some(prepare) = &service.prepare else {
            if !is_local {
                touch_manifest(&service.runtime_image)?;
            }
            report_settled_runtime_image(reporter, &result);
            summary.services.push(result);
            continue;
        };

        let prepared_cache_key = prepared_image_cache_key(service, prepare, plan.runtime.backend);
        let check_prepared_integrity = active_verify
            .as_ref()
            .is_some_and(|v| v.policy == ContainerTrustPolicy::BlessedOnly);
        result.runtime_image = run_prepared_artifact_transaction(
            &PreparedArtifactTransaction {
                service,
                prepare,
                cache_key: &prepared_cache_key,
                base_artifact_sha256: base_artifact_sha256.as_deref(),
                force_rebuild: options.force_rebuild,
                verify_cache_integrity: check_prepared_integrity,
                expected_trust_root_sha256: expected_trust_root.as_deref(),
                reporter,
            },
            |staging| backend.build_prepared_image(service, prepare, staging, reporter),
        )?;
        if let Some(verify) = &active_verify
            && verify.policy == ContainerTrustPolicy::BlessedOnly
        {
            let prepared_path = result.runtime_image.path.clone();
            let prepared_verify = RuntimeVerifyConfig {
                method: match verify.method {
                    RuntimeVerifyMethod::Cosign | RuntimeVerifyMethod::Digest => {
                        RuntimeVerifyMethod::Auto
                    }
                    other => other,
                },
                ..verify.clone()
            };
            let receipt = verify_local_container_artifact(
                &prepared_path,
                &service.name,
                &prepared_verify,
                options,
                plan.runtime.backend,
                reporter,
            )
            .map_err(|err| {
                anyhow::anyhow!(
                    "runtime.verify policy 'blessed_only' requires the prepared runtime image '{}' itself to be signed ({err}); sign it with `hpc-compose cache sign {}` or use `policy: blessed_base`",
                    prepared_path.display(),
                    prepared_path.display()
                )
            })?;
            if let Some(receipt) = receipt {
                record_manifest_verification(&prepared_path, receipt.clone())?;
                result.runtime_image.verification = Some(receipt);
            }
        }
        report_settled_runtime_image(reporter, &result);
        summary.services.push(result);
    }

    Ok(summary)
}

/// Tells the reporter as soon as a service's final runtime artifact was built or
/// came straight from the cache, so live progress marks it done without waiting
/// for the summary and never blames it for a later service's failure. Local
/// images used as-is need no image work and report nothing.
fn report_settled_runtime_image(reporter: &dyn PrepareReporter, result: &ServicePrepareResult) {
    match result.runtime_image.action {
        ArtifactAction::Built => reporter.step_completed(&result.service_name),
        ArtifactAction::Reused => reporter.step_reused(&result.service_name),
        ArtifactAction::Present => {}
    }
}

fn prepare_host_runtime_plan(plan: &RuntimePlan) -> Result<PrepareSummary> {
    let mut summary = PrepareSummary::default();
    for service in &plan.ordered_services {
        summary.services.push(ServicePrepareResult {
            service_name: service.name.clone(),
            base_image: None,
            runtime_image: ArtifactStatus {
                path: PathBuf::new(),
                action: ArtifactAction::Present,
                note: Some("host runtime does not use image artifacts".to_string()),
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: None,
            },
        });
    }
    Ok(summary)
}

#[cfg(test)]
use backend::{
    EnrootImportContext, canonicalize_sif_remote_ref, import_base_image_with_verbose,
    temporary_rootfs_name,
};
#[cfg(test)]
use options::{
    PREPARE_GPU_ENV, enroot_data_dir, enroot_env, ensure_binary_available, gpu_flag_enabled,
    prepare_gpu_enabled, sif_cache_defaults, sif_sandbox_root_dir,
};
#[cfg(test)]
use stream::{
    StreamCtx, StreamFailureSignals, for_each_line_lossy, is_missing_image_error,
    is_stale_handle_error, run_container_command, run_streamed_command,
    run_streamed_command_with_verbose,
};
#[cfg(test)]
use transaction::{create_cache_dirs, ensure_parent_dir, temporary_artifact_staging_path};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod verify_tests {
    use std::cell::RefCell;

    use super::*;
    use crate::trust::VerificationBackendKind;

    #[derive(Default)]
    struct RecordingReporter {
        notices: RefCell<Vec<(String, String)>>,
        completed: RefCell<Vec<String>>,
        reused: RefCell<Vec<String>>,
    }

    impl PrepareReporter for RecordingReporter {
        fn step_completed(&self, service: &str) {
            self.completed.borrow_mut().push(service.to_string());
        }

        fn step_reused(&self, service: &str) {
            self.reused.borrow_mut().push(service.to_string());
        }

        fn step_notice(&self, service: &str, message: &str) {
            self.notices
                .borrow_mut()
                .push((service.to_string(), message.to_string()));
        }
    }

    fn sign_local_artifact_with_ephemeral_key(artifact: &Path) -> (String, PathBuf) {
        use ssh_key::{HashAlg, LineEnding, PrivateKey, private::Ed25519Keypair};

        let key = PrivateKey::new(Ed25519Keypair::from_seed(&[42u8; 32]).into(), "ci@inst.edu")
            .expect("ed25519 key");
        let pub_str = key.public_key().to_openssh().expect("openssh pub");
        let bytes = std::fs::read(artifact).expect("read artifact");
        let sig = key
            .sign(
                SignatureNamespace::ContainerV1.as_str(),
                HashAlg::Sha512,
                &bytes,
            )
            .expect("sign artifact");
        let sig_path = container_signature_path(artifact);
        std::fs::write(&sig_path, sig.to_pem(LineEnding::LF).expect("pem")).expect("write sig");
        (pub_str, sig_path)
    }

    fn sample_receipt(backend: VerificationBackendKind) -> ContainerVerificationReceipt {
        ContainerVerificationReceipt {
            backend,
            verified_artifact_sha256: "a".repeat(64),
            verified_artifact_size_bytes: 16,
            verified_at_unix: 1_700_000_000,
            principal: "ci@inst.edu".to_string(),
            key_fingerprint: "SHA256:test".to_string(),
            namespace: SignatureNamespace::ContainerV1.as_str().to_string(),
            trust_root_sha256: None,
            offline: true,
        }
    }

    #[test]
    fn apply_verify_policy_handles_warn_off_blessed_base_and_blessed_only() {
        let reporter = RecordingReporter::default();

        // Ok passes through unchanged.
        let receipt = sample_receipt(VerificationBackendKind::SshSig);
        let ok = apply_verify_policy(
            ContainerTrustPolicy::BlessedOnly,
            "api",
            &reporter,
            Ok(Some(receipt.clone())),
        )
        .expect("ok passes through");
        assert_eq!(ok, Some(receipt));
        assert!(reporter.notices.borrow().is_empty());

        // Warn downgrades error into Ok(None) and emits step_notice.
        let warned = apply_verify_policy(
            ContainerTrustPolicy::Warn,
            "api",
            &reporter,
            Err(anyhow::anyhow!("missing signature")),
        )
        .expect("warn returns Ok(None)");
        assert!(warned.is_none());
        let notices = reporter.notices.borrow();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].0, "api");
        assert!(
            notices[0]
                .1
                .contains("runtime.verify warning: missing signature")
        );
        drop(notices);

        // Off ignores error without emitting a notice.
        let off = apply_verify_policy(
            ContainerTrustPolicy::Off,
            "api",
            &reporter,
            Err(anyhow::anyhow!("ignored")),
        )
        .expect("off returns Ok(None)");
        assert!(off.is_none());
        assert_eq!(reporter.notices.borrow().len(), 1);

        // BlessedBase and BlessedOnly fail closed.
        for policy in [
            ContainerTrustPolicy::BlessedBase,
            ContainerTrustPolicy::BlessedOnly,
        ] {
            let err = apply_verify_policy(
                policy,
                "api",
                &reporter,
                Err(anyhow::anyhow!("untrusted image")),
            )
            .expect_err("enforcing policy must fail closed");
            assert!(err.to_string().contains("untrusted image"));
        }
    }

    #[test]
    fn verify_local_container_artifact_covers_all_five_methods() {
        let tmpdir = tempfile::tempdir().expect("tempdir");
        let sqsh = tmpdir.path().join("app.sqsh");
        let sif = tmpdir.path().join("app.sif");
        std::fs::write(&sqsh, b"fake-sqsh-image").expect("write sqsh");
        std::fs::write(&sif, b"fake-sif-image").expect("write sif");

        let fake_apptainer = tmpdir.path().join("fake-apptainer");
        let apptainer_log = tmpdir.path().join("apptainer.log");
        crate::platform::write_test_script(
            &fake_apptainer,
            &format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\nexit 0\n",
                apptainer_log.display()
            ),
        );
        let fake_singularity = tmpdir.path().join("fake-singularity");
        let singularity_log = tmpdir.path().join("singularity.log");
        crate::platform::write_test_script(
            &fake_singularity,
            &format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\nexit 0\n",
                singularity_log.display()
            ),
        );

        let options = PrepareOptions {
            apptainer_bin: fake_apptainer.display().to_string(),
            singularity_bin: fake_singularity.display().to_string(),
            ..PrepareOptions::default()
        };
        let reporter = RecordingReporter::default();

        // 1. Digest -> Ok(None)
        let digest_cfg = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Digest,
            ..RuntimeVerifyConfig::default()
        };
        assert!(
            verify_local_container_artifact(
                &sqsh,
                "app",
                &digest_cfg,
                &options,
                RuntimeBackend::Pyxis,
                &reporter,
            )
            .expect("digest ok")
            .is_none()
        );

        // 2. Cosign -> rejected for local container under BlessedBase, downgraded under Warn.
        let cosign_cfg = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Cosign,
            ..RuntimeVerifyConfig::default()
        };
        let err = verify_local_container_artifact(
            &sqsh,
            "app",
            &cosign_cfg,
            &options,
            RuntimeBackend::Pyxis,
            &reporter,
        )
        .expect_err("cosign rejected on local artifact");
        assert!(
            err.to_string()
                .contains("method 'cosign' applies to remote OCI images")
        );

        // 3. SshSig -> missing key, missing sidecar, then valid sidecar (and allowed_signers file).
        let ssh_no_key = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::SshSig,
            ..RuntimeVerifyConfig::default()
        };
        assert!(
            verify_local_container_artifact(
                &sqsh,
                "app",
                &ssh_no_key,
                &options,
                RuntimeBackend::Pyxis,
                &reporter,
            )
            .expect_err("missing key")
            .to_string()
            .contains("requires `runtime.verify.key`")
        );

        let (pub_str, sig_path) = sign_local_artifact_with_ephemeral_key(&sqsh);
        // Remove sidecar temporarily to test missing-sidecar error.
        let saved_sig = std::fs::read_to_string(&sig_path).expect("read sig");
        std::fs::remove_file(&sig_path).expect("remove sig");
        let ssh_with_key = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::SshSig,
            key: Some(pub_str.clone()),
            ..RuntimeVerifyConfig::default()
        };
        assert!(
            verify_local_container_artifact(
                &sqsh,
                "app",
                &ssh_with_key,
                &options,
                RuntimeBackend::Pyxis,
                &reporter,
            )
            .expect_err("missing sidecar")
            .to_string()
            .contains("missing detached container signature")
        );

        // Restore sidecar and verify via allowed_signers file fallback in load_container_ssh_anchor.
        std::fs::write(&sig_path, &saved_sig).expect("restore sig");
        let allowed_signers = tmpdir.path().join("allowed_signers");
        std::fs::write(
            &allowed_signers,
            format!("ci@inst.edu namespaces=\"hpc-compose:container:v1\" {pub_str}\n"),
        )
        .expect("write allowed_signers");
        let ssh_allowed_cfg = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::SshSig,
            key: Some(allowed_signers.display().to_string()),
            ..RuntimeVerifyConfig::default()
        };
        let ssh_receipt = verify_local_container_artifact(
            &sqsh,
            "app",
            &ssh_allowed_cfg,
            &options,
            RuntimeBackend::Pyxis,
            &reporter,
        )
        .expect("sshsig verify")
        .expect("receipt");
        assert_eq!(ssh_receipt.backend, VerificationBackendKind::SshSig);
        assert!(expected_trust_root_for_verify(&ssh_allowed_cfg).is_some());
        assert!(expected_trust_root_for_verify(&ssh_with_key).is_some());

        // 4. Apptainer -> invokes fake apptainer for Apptainer backend and fake singularity for Singularity.
        let apptainer_cfg = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Apptainer,
            ..RuntimeVerifyConfig::default()
        };
        let app_receipt = verify_local_container_artifact(
            &sif,
            "app",
            &apptainer_cfg,
            &options,
            RuntimeBackend::Apptainer,
            &reporter,
        )
        .expect("apptainer verify")
        .expect("apptainer receipt");
        assert_eq!(app_receipt.backend, VerificationBackendKind::ApptainerSif);
        assert!(
            std::fs::read_to_string(&apptainer_log)
                .expect("apptainer log")
                .contains("verify --local")
        );
        let sing_receipt = verify_local_container_artifact(
            &sif,
            "app",
            &apptainer_cfg,
            &options,
            RuntimeBackend::Singularity,
            &reporter,
        )
        .expect("singularity verify")
        .expect("singularity receipt");
        assert_eq!(sing_receipt.backend, VerificationBackendKind::ApptainerSif);
        assert!(
            std::fs::read_to_string(&singularity_log)
                .expect("singularity log")
                .contains("verify --local")
        );

        // 5. Auto:
        //    - .sif without sidecar -> uses apptainer/singularity
        //    - .sqsh without key -> error
        //    - .sqsh with key & without sidecar -> error
        //    - .sqsh with key & sidecar -> SshSig receipt
        let auto_no_key = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Auto,
            ..RuntimeVerifyConfig::default()
        };
        let auto_sif = verify_local_container_artifact(
            &sif,
            "app",
            &auto_no_key,
            &options,
            RuntimeBackend::Apptainer,
            &reporter,
        )
        .expect("auto sif")
        .expect("auto sif receipt");
        assert_eq!(auto_sif.backend, VerificationBackendKind::ApptainerSif);

        assert!(
            verify_local_container_artifact(
                &sqsh,
                "app",
                &auto_no_key,
                &options,
                RuntimeBackend::Pyxis,
                &reporter,
            )
            .expect_err("auto sqsh without key must fail")
            .to_string()
            .contains("requires `runtime.verify.key`")
        );

        let auto_with_key = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Auto,
            key: Some(pub_str),
            ..RuntimeVerifyConfig::default()
        };
        let auto_sqsh = verify_local_container_artifact(
            &sqsh,
            "app",
            &auto_with_key,
            &options,
            RuntimeBackend::Pyxis,
            &reporter,
        )
        .expect("auto sqsh")
        .expect("auto sqsh receipt");
        assert_eq!(auto_sqsh.backend, VerificationBackendKind::SshSig);

        std::fs::remove_file(&sig_path).expect("remove sig");
        assert!(
            verify_local_container_artifact(
                &sqsh,
                "app",
                &auto_with_key,
                &options,
                RuntimeBackend::Pyxis,
                &reporter,
            )
            .expect_err("auto sqsh missing sidecar")
            .to_string()
            .contains("missing detached container signature")
        );
    }

    #[test]
    fn verify_remote_oci_before_import_covers_pinning_cosign_auto_and_warn() {
        let tmpdir = tempfile::tempdir().expect("tempdir");
        let fake_cosign = tmpdir.path().join("fake-cosign");
        let cosign_log = tmpdir.path().join("cosign.log");
        crate::platform::write_test_script(
            &fake_cosign,
            &format!(
                "#!/bin/sh\necho \"$*\" >> '{}'\nexit 0\n",
                cosign_log.display()
            ),
        );
        let failing_cosign = tmpdir.path().join("failing-cosign");
        crate::platform::write_test_script(
            &failing_cosign,
            "#!/bin/sh\necho 'signature invalid' >&2\nexit 1\n",
        );

        let options = PrepareOptions {
            cosign_bin: fake_cosign.display().to_string(),
            ..PrepareOptions::default()
        };
        let reporter = RecordingReporter::default();
        let digest = "b".repeat(64);
        let pinned = format!("docker://nvcr.io#nvidia/pytorch@sha256:{digest}");
        let unpinned = "docker://nvcr.io/nvidia/pytorch:24.08";

        // 1. Unpinned refusal under BlessedBase, downgraded to notice under Warn.
        let digest_enforcing = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Digest,
            ..RuntimeVerifyConfig::default()
        };
        let unpinned_err = verify_remote_oci_before_import(
            unpinned,
            "train",
            &digest_enforcing,
            &options,
            &reporter,
        )
        .expect_err("unpinned ref must be refused");
        assert!(
            unpinned_err
                .to_string()
                .contains("not pinned by `@sha256:`")
        );

        let warn_unpinned = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::Warn,
            method: RuntimeVerifyMethod::Digest,
            require_digest: Some(true),
            ..RuntimeVerifyConfig::default()
        };
        assert!(
            verify_remote_oci_before_import(unpinned, "train", &warn_unpinned, &options, &reporter)
                .expect("warn allows unpinned")
                .is_none()
        );
        assert_eq!(reporter.notices.borrow().len(), 1);

        // 2. Digest with pinned ref -> Ok(None).
        assert!(
            verify_remote_oci_before_import(
                &pinned,
                "train",
                &digest_enforcing,
                &options,
                &reporter
            )
            .expect("pinned digest ok")
            .is_none()
        );

        // 3. Cosign with fake cosign -> Ok(Some(CosignOffline)).
        let pub_key = tmpdir.path().join("cosign.pub");
        std::fs::write(&pub_key, "PUBLIC KEY").expect("write pub");
        let cosign_cfg = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Cosign,
            key: Some(pub_key.display().to_string()),
            ..RuntimeVerifyConfig::default()
        };
        let cosign_receipt =
            verify_remote_oci_before_import(&pinned, "train", &cosign_cfg, &options, &reporter)
                .expect("cosign verify")
                .expect("cosign receipt");
        assert_eq!(
            cosign_receipt.backend,
            VerificationBackendKind::CosignOffline
        );
        assert!(
            std::fs::read_to_string(&cosign_log)
                .expect("cosign log")
                .contains(&format!("nvcr.io/nvidia/pytorch@sha256:{digest}"))
        );

        // 4. Auto with key -> invokes cosign; Auto without key -> Ok(None).
        let auto_with_key = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Auto,
            key: Some(pub_key.display().to_string()),
            ..RuntimeVerifyConfig::default()
        };
        let auto_receipt =
            verify_remote_oci_before_import(&pinned, "train", &auto_with_key, &options, &reporter)
                .expect("auto with key")
                .expect("auto cosign receipt");
        assert_eq!(auto_receipt.backend, VerificationBackendKind::CosignOffline);

        let auto_without_key = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::BlessedBase,
            method: RuntimeVerifyMethod::Auto,
            ..RuntimeVerifyConfig::default()
        };
        assert!(
            verify_remote_oci_before_import(
                &pinned,
                "train",
                &auto_without_key,
                &options,
                &reporter
            )
            .expect("auto without key")
            .is_none()
        );

        // 5. SshSig and Apptainer on remote OCI defer until local artifact -> Ok(None).
        for method in [RuntimeVerifyMethod::SshSig, RuntimeVerifyMethod::Apptainer] {
            let cfg = RuntimeVerifyConfig {
                policy: ContainerTrustPolicy::BlessedBase,
                method,
                ..RuntimeVerifyConfig::default()
            };
            assert!(
                verify_remote_oci_before_import(&pinned, "train", &cfg, &options, &reporter)
                    .expect("deferred remote method")
                    .is_none()
            );
        }

        // 6. Warn on failing cosign emits notice and returns Ok(None).
        let failing_opts = PrepareOptions {
            cosign_bin: failing_cosign.display().to_string(),
            ..PrepareOptions::default()
        };
        let cosign_warn = RuntimeVerifyConfig {
            policy: ContainerTrustPolicy::Warn,
            method: RuntimeVerifyMethod::Cosign,
            key: Some(pub_key.display().to_string()),
            ..RuntimeVerifyConfig::default()
        };
        assert!(
            verify_remote_oci_before_import(
                &pinned,
                "train",
                &cosign_warn,
                &failing_opts,
                &reporter
            )
            .expect("warn swallows cosign failure")
            .is_none()
        );
        assert_eq!(reporter.notices.borrow().len(), 2);

        // 7. report_settled_runtime_image dispatches Built/Reused/Present cleanly.
        for (svc, action) in [
            ("svc-built", ArtifactAction::Built),
            ("svc-reused", ArtifactAction::Reused),
            ("svc-present", ArtifactAction::Present),
        ] {
            report_settled_runtime_image(
                &reporter,
                &ServicePrepareResult {
                    service_name: svc.to_string(),
                    base_image: None,
                    runtime_image: ArtifactStatus {
                        path: PathBuf::from("/shared/cache/x.sqsh"),
                        action,
                        note: None,
                        artifact_sha256: None,
                        registry_digest: None,
                        base_artifact_sha256: None,
                        prepare_recipe_sha256: None,
                        verification: None,
                    },
                },
            );
        }
        assert_eq!(*reporter.completed.borrow(), vec!["svc-built"]);
        assert_eq!(*reporter.reused.borrow(), vec!["svc-reused"]);
    }
}
