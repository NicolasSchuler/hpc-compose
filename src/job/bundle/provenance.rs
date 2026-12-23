//! in-toto Statement v1 / SLSA Provenance v1 generation and verification for
//! publish-safe run bundles.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};

use crate::job::model::SubmissionRecord;
use crate::time_util::format_unix_rfc3339_utc;
use crate::tracked_paths;

use super::allowlist::{
    BADGE_FILE_NAME, CHECKSUMS_FILE_NAME, PROVENANCE_STATEMENT_FILE_NAME, RECEIPT_FILE_NAME,
    REDACTION_REPORT_FILE_NAME, REDACTION_REPORT_SCHEMA_VERSION, REPORT_FILE_NAME,
    RO_CRATE_FILE_NAME, RunBundleExportOptions, RunBundleReceipt,
};

pub(super) const IN_TOTO_STATEMENT_V1_TYPE: &str = "https://in-toto.io/Statement/v1";
pub(super) const SLSA_PROVENANCE_V1_PREDICATE_TYPE: &str = "https://slsa.dev/provenance/v1";
pub(super) const HPC_COMPOSE_SLURM_RUN_BUILD_TYPE: &str = "https://hpc-compose.dev/slurm-run/v1";

pub(super) fn verify_provenance_statement(
    statement_path: &Path,
    expected_digests: &BTreeMap<String, String>,
) -> Result<()> {
    let stmt: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(statement_path)
            .with_context(|| format!("failed to read {}", statement_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", statement_path.display()))?;
    if stmt.get("_type").and_then(serde_json::Value::as_str) != Some(IN_TOTO_STATEMENT_V1_TYPE) {
        bail!(
            "{} must have _type = {:?}",
            PROVENANCE_STATEMENT_FILE_NAME,
            IN_TOTO_STATEMENT_V1_TYPE
        );
    }
    if stmt
        .get("predicateType")
        .and_then(serde_json::Value::as_str)
        != Some(SLSA_PROVENANCE_V1_PREDICATE_TYPE)
    {
        bail!(
            "{} must have predicateType = {:?}",
            PROVENANCE_STATEMENT_FILE_NAME,
            SLSA_PROVENANCE_V1_PREDICATE_TYPE
        );
    }
    let subjects = stmt
        .get("subject")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| {
            anyhow::anyhow!("{} missing subject array", PROVENANCE_STATEMENT_FILE_NAME)
        })?;
    if subjects.is_empty() {
        bail!(
            "{} subject array must not be empty",
            PROVENANCE_STATEMENT_FILE_NAME
        );
    }
    let mut seen_subjects = BTreeSet::new();
    for entry in subjects {
        let name = entry
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{} subject entry missing name",
                    PROVENANCE_STATEMENT_FILE_NAME
                )
            })?;
        if !seen_subjects.insert(name) {
            bail!(
                "{} contains duplicate subject '{}'",
                PROVENANCE_STATEMENT_FILE_NAME,
                name
            );
        }
        let sha = entry
            .get("digest")
            .and_then(|d| d.get("sha256"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{} subject '{}' missing digest.sha256",
                    PROVENANCE_STATEMENT_FILE_NAME,
                    name
                )
            })?;
        let Some(actual) = expected_digests.get(name) else {
            bail!(
                "{} subject '{}' is missing from {}",
                PROVENANCE_STATEMENT_FILE_NAME,
                name,
                CHECKSUMS_FILE_NAME
            );
        };
        if !actual.eq_ignore_ascii_case(sha) {
            bail!(
                "{} subject digest mismatch for {}: statement has {}, {} has {}",
                PROVENANCE_STATEMENT_FILE_NAME,
                name,
                sha,
                CHECKSUMS_FILE_NAME,
                actual
            );
        }
    }
    for rel in expected_digests.keys() {
        if rel == PROVENANCE_STATEMENT_FILE_NAME || rel == RO_CRATE_FILE_NAME {
            continue;
        }
        if !seen_subjects.contains(rel.as_str()) {
            bail!(
                "{} is missing required subject '{}' listed in {}",
                PROVENANCE_STATEMENT_FILE_NAME,
                rel,
                CHECKSUMS_FILE_NAME
            );
        }
    }
    Ok(())
}

pub(super) fn build_provenance_statement(
    receipt: &RunBundleReceipt,
    exported_records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
    pre_statement_digests: &BTreeMap<String, String>,
) -> serde_json::Value {
    let subjects: Vec<serde_json::Value> = pre_statement_digests
        .iter()
        .map(|(name, sha)| {
            serde_json::json!({
                "name": name,
                "digest": { "sha256": sha }
            })
        })
        .collect();

    let mut resolved_dependencies = Vec::new();
    for (job, record) in receipt.jobs.iter().zip(exported_records.iter()) {
        if let Some(script_sha) = job.submitted_script_source_sha256.as_deref() {
            resolved_dependencies.push(serde_json::json!({
                "name": format!("submitted-script/{}.sbatch", job.job_id),
                "digest": { "sha256": script_sha },
                "annotations": {
                    "job_id": job.job_id,
                    "role": "submitted_sbatch_script"
                }
            }));
        }
        if let Some(prov) = record.provenance.as_ref() {
            if let Some(git) = prov.git.as_ref() {
                resolved_dependencies.push(serde_json::json!({
                    "name": format!("git/{}", job.job_id),
                    "digest": { "gitCommit": git.sha },
                    "annotations": {
                        "job_id": job.job_id,
                        "dirty": git.dirty
                    }
                }));
            }
            if let Some(source_hash) = prov.source_content_hash.as_deref() {
                resolved_dependencies.push(serde_json::json!({
                    "name": format!("source-snapshot/{}", job.job_id),
                    "digest": { "sha256": source_hash },
                    "annotations": { "job_id": job.job_id }
                }));
            }
            let service_names: BTreeSet<&str> = prov
                .image_refs
                .keys()
                .chain(prov.image_digests.keys())
                .map(String::as_str)
                .collect();
            for svc in service_names {
                let image_ref = prov.image_refs.get(svc);
                let digests = prov.image_digests.get(svc);
                let mut digest_map = serde_json::Map::new();
                if let Some(art_sha) = digests.and_then(|d| d.artifact_sha256.as_deref()) {
                    digest_map.insert(
                        "sha256".to_string(),
                        serde_json::Value::String(art_sha.to_string()),
                    );
                }
                let mut annotations = serde_json::Map::new();
                annotations.insert(
                    "job_id".to_string(),
                    serde_json::Value::String(job.job_id.clone()),
                );
                annotations.insert(
                    "service".to_string(),
                    serde_json::Value::String(svc.to_string()),
                );
                if let Some(reg) = digests.and_then(|d| d.registry_digest.as_deref()) {
                    annotations.insert(
                        "registry_digest".to_string(),
                        serde_json::Value::String(reg.to_string()),
                    );
                }
                if let Some(base_sha) = digests.and_then(|d| d.base_artifact_sha256.as_deref()) {
                    annotations.insert(
                        "base_artifact_sha256".to_string(),
                        serde_json::Value::String(base_sha.to_string()),
                    );
                }
                if let Some(recipe_sha) = digests.and_then(|d| d.prepare_recipe_sha256.as_deref()) {
                    annotations.insert(
                        "prepare_recipe_sha256".to_string(),
                        serde_json::Value::String(recipe_sha.to_string()),
                    );
                }
                let mut dep = serde_json::Map::new();
                if let Some(image_ref) = image_ref {
                    dep.insert(
                        "uri".to_string(),
                        serde_json::Value::String(image_ref.clone()),
                    );
                }
                dep.insert(
                    "name".to_string(),
                    serde_json::Value::String(format!("container/{}/{svc}", job.job_id)),
                );
                if !digest_map.is_empty() {
                    dep.insert("digest".to_string(), serde_json::Value::Object(digest_map));
                }
                dep.insert(
                    "annotations".to_string(),
                    serde_json::Value::Object(annotations),
                );
                resolved_dependencies.push(serde_json::Value::Object(dep));
            }
            for (staged_uri, staged_digest) in &prov.staged_inputs {
                let mut dep = serde_json::Map::new();
                dep.insert(
                    "uri".to_string(),
                    serde_json::Value::String(staged_uri.clone()),
                );
                dep.insert(
                    "name".to_string(),
                    serde_json::Value::String(format!("staged-input/{}/{staged_uri}", job.job_id)),
                );
                if staged_digest.len() == 64 && staged_digest.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    dep.insert(
                        "digest".to_string(),
                        serde_json::json!({ "sha256": staged_digest.to_ascii_lowercase() }),
                    );
                } else {
                    dep.insert(
                        "annotations".to_string(),
                        serde_json::json!({
                            "job_id": job.job_id,
                            "cache_key": staged_digest
                        }),
                    );
                }
                resolved_dependencies.push(serde_json::Value::Object(dep));
            }
        }
    }

    let mut byproducts = Vec::new();
    for name in [
        RECEIPT_FILE_NAME,
        REDACTION_REPORT_FILE_NAME,
        REPORT_FILE_NAME,
        BADGE_FILE_NAME,
    ] {
        if let Some(sha) = pre_statement_digests.get(name) {
            byproducts.push(serde_json::json!({
                "name": name,
                "digest": { "sha256": sha }
            }));
        }
    }
    for job in &receipt.jobs {
        for (rel, sha_opt) in [
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::HOST_FACTS_FILE_NAME
                ),
                job.host_facts_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::STATE_FILE_NAME
                ),
                job.state_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::EVENTS_FILE_NAME
                ),
                job.events_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::APP_METRICS_FILE_NAME
                ),
                job.app_metrics_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::ARTIFACTS_DIR_NAME,
                    tracked_paths::ARTIFACT_MANIFEST_FILE_NAME
                ),
                job.artifact_manifest_sha256.as_deref(),
            ),
        ] {
            if let Some(sha) = sha_opt {
                byproducts.push(serde_json::json!({
                    "name": rel,
                    "digest": { "sha256": sha }
                }));
            }
        }
        for (metric_name, sha) in &job.metrics_file_sha256 {
            byproducts.push(serde_json::json!({
                "name": format!(
                    "{}/{}/{}/{metric_name}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::METRICS_DIR_NAME
                ),
                "digest": { "sha256": sha }
            }));
        }
    }

    let earliest_submitted = receipt
        .jobs
        .iter()
        .map(|j| j.submitted_at)
        .min()
        .unwrap_or(receipt.exported_at_unix);
    let job_ids: Vec<&str> = receipt.jobs.iter().map(|j| j.job_id.as_str()).collect();

    serde_json::json!({
        "_type": IN_TOTO_STATEMENT_V1_TYPE,
        "subject": subjects,
        "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE,
        "predicate": {
            "buildDefinition": {
                "buildType": HPC_COMPOSE_SLURM_RUN_BUILD_TYPE,
                "externalParameters": {
                    "primary_job_id": receipt.primary_job_id,
                    "job_ids": job_ids,
                    "export_policy_version": receipt.export_policy_version,
                    "include_logs": options.include_logs,
                    "include_artifacts": options.include_artifacts,
                    "include_annotations": options.include_annotations,
                    "ro_crate": options.ro_crate,
                    "report": receipt.report_included,
                    "badge": receipt.badge_included
                },
                "internalParameters": {
                    "bundle_receipt_schema_version": receipt.schema_version,
                    "redaction_report_schema_version": REDACTION_REPORT_SCHEMA_VERSION,
                    "slsa_assurance": "self_attested_cli_l1"
                },
                "resolvedDependencies": resolved_dependencies
            },
            "runDetails": {
                "builder": {
                    "id": format!("https://hpc-compose.dev/cli/v{}", receipt.tool_version),
                    "version": {
                        "hpc-compose": receipt.tool_version
                    }
                },
                "metadata": {
                    "invocationId": receipt.primary_job_id,
                    "startedOn": format_unix_rfc3339_utc(earliest_submitted),
                    "finishedOn": format_unix_rfc3339_utc(receipt.exported_at_unix)
                },
                "byproducts": byproducts
            }
        }
    })
}
