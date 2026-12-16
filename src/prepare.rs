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
use crate::runtime_plan::{RuntimeService, base_image_path, build_runtime_plan};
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
    PreparedArtifactTransaction, run_base_artifact_transaction, run_prepared_artifact_transaction,
};

use options::NoopPrepareReporter;
pub use options::{
    ArtifactAction, ArtifactStatus, ENROOT_TEMP_DIR_ENV, PREPARE_VERBOSE_ENV, PrepareOptions,
    PrepareReporter, PrepareSummary, ServicePrepareResult, prepare_verbose_enabled,
    resolve_enroot_temp_dir,
};

/// Imports and prepares any missing runtime artifacts for the given plan.
///
/// Equivalent to [`prepare_runtime_plan_with_reporter`] with a no-op reporter;
/// kept for callers that do not render sub-progress.
pub fn prepare_runtime_plan(
    plan: &RuntimePlan,
    options: &PrepareOptions,
) -> Result<PrepareSummary> {
    prepare_runtime_plan_with_reporter(plan, options, &NoopPrepareReporter)
}

/// Imports and prepares any missing runtime artifacts, forwarding live
/// sub-progress (image import phases, tool output, byte counts) to `reporter`.
pub fn prepare_runtime_plan_with_reporter(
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
                        &base_path,
                        service,
                        &base_cache_key,
                        options.force_rebuild,
                        active_verify.is_some(),
                        expected_trust_root.as_deref(),
                        &mut refreshed_base_images,
                        reporter,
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
use backend::{canonicalize_sif_remote_ref, import_base_image_with_verbose, temporary_rootfs_name};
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
