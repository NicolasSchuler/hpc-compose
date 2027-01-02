//! Workflow Run RO-Crate 0.5 JSON-LD metadata generation for run bundles.

use std::collections::BTreeMap;

use crate::job::model::{JobState, SubmissionRecord};
use crate::time_util::format_unix_rfc3339_utc;
use crate::tracked_paths;

use super::allowlist::{
    BADGE_FILE_NAME, ExportedJobRunState, PROVENANCE_STATEMENT_FILE_NAME, RECEIPT_FILE_NAME,
    REDACTION_REPORT_FILE_NAME, REPORT_FILE_NAME, RO_CRATE_FILE_NAME, RunBundleReceipt,
};

fn file_encoding_format(rel_path: &str) -> &'static str {
    if rel_path.ends_with(".jsonl") {
        "application/x-ndjson"
    } else if rel_path.ends_with(".json") {
        "application/json"
    } else if rel_path.ends_with(".html") {
        "text/html"
    } else if rel_path.ends_with(".svg") {
        "image/svg+xml"
    } else if rel_path.ends_with(".yaml") || rel_path.ends_with(".yml") {
        "application/yaml"
    } else if rel_path.ends_with(".log")
        || rel_path.ends_with(".out")
        || rel_path.ends_with(".err")
        || rel_path.ends_with(".sbatch")
        || rel_path.ends_with(".txt")
    {
        "text/plain"
    } else {
        "application/octet-stream"
    }
}

fn ro_crate_action_status(job_status: Option<&str>) -> &'static str {
    let Some(raw) = job_status else {
        return "http://schema.org/CompletedActionStatus";
    };
    let state = JobState::parse(raw);
    if state.is_terminal() && !state.is_success() {
        "http://schema.org/FailedActionStatus"
    } else if state.is_live() {
        "http://schema.org/ActiveActionStatus"
    } else {
        "http://schema.org/CompletedActionStatus"
    }
}

pub(super) fn build_ro_crate_metadata(
    receipt: &RunBundleReceipt,
    exported_records: &[SubmissionRecord],
    exported_run_states: &[ExportedJobRunState],
    file_digests: &BTreeMap<String, String>,
) -> serde_json::Value {
    let mut graph = Vec::new();
    graph.push(serde_json::json!({
        "@id": RO_CRATE_FILE_NAME,
        "@type": "CreativeWork",
        "conformsTo": { "@id": "https://w3id.org/ro/crate/1.1" },
        "about": { "@id": "./" }
    }));

    let has_part: Vec<serde_json::Value> = file_digests
        .keys()
        .map(|rel| serde_json::json!({ "@id": rel }))
        .collect();
    let mut mentions: Vec<serde_json::Value> = receipt
        .jobs
        .iter()
        .map(|j| serde_json::json!({ "@id": format!("#job-{}", j.job_id) }))
        .collect();
    mentions.push(serde_json::json!({ "@id": "#verify-bundle" }));

    graph.push(serde_json::json!({
        "@id": "./",
        "@type": "Dataset",
        "name": format!("hpc-compose publish-safe run bundle ({})", receipt.primary_job_id),
        "description": format!(
            "Publish-safe, offline-replayable hpc-compose Slurm execution bundle covering {} job(s), sealed with SHA256SUMS, redaction accounting, and SLSA v1 provenance.",
            receipt.jobs.len()
        ),
        "datePublished": format_unix_rfc3339_utc(receipt.exported_at_unix),
        "license": { "@id": "#license-unspecified" },
        "conformsTo": { "@id": "https://w3id.org/ro/wfrun/process/0.5" },
        "hasPart": has_part,
        "mentions": mentions
    }));

    graph.push(serde_json::json!({
        "@id": "https://w3id.org/ro/wfrun/process/0.5",
        "@type": "CreativeWork",
        "name": "Process Run Crate",
        "version": "0.5"
    }));

    graph.push(serde_json::json!({
        "@id": "#license-unspecified",
        "@type": "CreativeWork",
        "name": "Unspecified (see accompanying repository or archival record)"
    }));

    graph.push(serde_json::json!({
        "@id": "#hpc-compose",
        "@type": "SoftwareApplication",
        "name": "hpc-compose",
        "version": receipt.tool_version
    }));

    let mut verify_objects = vec![serde_json::json!({ "@id": RECEIPT_FILE_NAME })];
    if file_digests.contains_key(PROVENANCE_STATEMENT_FILE_NAME) {
        verify_objects.push(serde_json::json!({ "@id": PROVENANCE_STATEMENT_FILE_NAME }));
    }
    graph.push(serde_json::json!({
        "@id": "#verify-bundle",
        "@type": "CheckAction",
        "name": "hpc-compose bundle integrity and publish-safe disclosure check",
        "instrument": { "@id": "#hpc-compose" },
        "object": verify_objects,
        "result": [{ "@id": REDACTION_REPORT_FILE_NAME }],
        "actionStatus": "http://schema.org/CompletedActionStatus"
    }));

    for ((job, record), run_state) in receipt
        .jobs
        .iter()
        .zip(exported_records.iter())
        .zip(exported_run_states.iter())
    {
        let mut objects = Vec::new();
        let rec_rel = format!(
            "{}/{}/{}.json",
            tracked_paths::METADATA_DIR_NAME,
            tracked_paths::JOBS_DIR_NAME,
            job.job_id
        );
        objects.push(serde_json::json!({ "@id": rec_rel }));
        if job.submitted_script_exported_sha256.is_some() {
            objects.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}.sbatch",
                    tracked_paths::METADATA_DIR_NAME,
                    tracked_paths::JOBS_DIR_NAME,
                    job.job_id
                )
            }));
        }

        let mut container_refs = Vec::new();
        if let Some(prov) = record.provenance.as_ref() {
            for (svc, image_ref) in &prov.image_refs {
                let container_id = format!("#container-{}-{svc}", job.job_id);
                let additional_type = if image_ref.to_ascii_lowercase().ends_with(".sif") {
                    "https://w3id.org/ro/terms/workflow-run#SIFImage"
                } else {
                    "https://w3id.org/ro/terms/workflow-run#DockerImage"
                };
                let mut node = serde_json::Map::new();
                node.insert(
                    "@id".to_string(),
                    serde_json::Value::String(container_id.clone()),
                );
                node.insert(
                    "@type".to_string(),
                    serde_json::Value::String("ContainerImage".to_string()),
                );
                node.insert(
                    "additionalType".to_string(),
                    serde_json::json!({ "@id": additional_type }),
                );
                node.insert(
                    "name".to_string(),
                    serde_json::Value::String(image_ref.clone()),
                );
                if let Some(sha) = prov
                    .image_digests
                    .get(svc)
                    .and_then(|d| d.artifact_sha256.as_deref())
                {
                    node.insert(
                        "sha256".to_string(),
                        serde_json::Value::String(sha.to_string()),
                    );
                }
                graph.push(serde_json::Value::Object(node));
                container_refs.push(serde_json::json!({ "@id": container_id }));
            }
        }

        let mut results = Vec::new();
        if job.host_facts_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::HOST_FACTS_FILE_NAME
                )
            }));
        }
        if job.state_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::STATE_FILE_NAME
                )
            }));
        }
        if job.events_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::EVENTS_FILE_NAME
                )
            }));
        }
        if job.app_metrics_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::APP_METRICS_FILE_NAME
                )
            }));
        }
        for name in job.metrics_file_sha256.keys() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}/{name}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::METRICS_DIR_NAME
                )
            }));
        }
        if job.artifact_manifest_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::ARTIFACTS_DIR_NAME,
                    tracked_paths::ARTIFACT_MANIFEST_FILE_NAME
                )
            }));
        }
        for log_name in &job.included_logs {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}/{log_name}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::LOGS_DIR_NAME
                )
            }));
        }
        if receipt.report_included && file_digests.contains_key(REPORT_FILE_NAME) {
            results.push(serde_json::json!({ "@id": REPORT_FILE_NAME }));
        }
        if receipt.badge_included && file_digests.contains_key(BADGE_FILE_NAME) {
            results.push(serde_json::json!({ "@id": BADGE_FILE_NAME }));
        }

        let mut action = serde_json::Map::new();
        action.insert(
            "@id".to_string(),
            serde_json::Value::String(format!("#job-{}", job.job_id)),
        );
        action.insert(
            "@type".to_string(),
            serde_json::Value::String("CreateAction".to_string()),
        );
        action.insert(
            "name".to_string(),
            serde_json::Value::String(format!("hpc-compose job {}", job.job_id)),
        );
        let start_unix = run_state.job_started_at.unwrap_or(job.submitted_at);
        action.insert(
            "startTime".to_string(),
            serde_json::Value::String(format_unix_rfc3339_utc(start_unix)),
        );
        if let Some(finished_unix) = run_state.job_finished_at {
            action.insert(
                "endTime".to_string(),
                serde_json::Value::String(format_unix_rfc3339_utc(finished_unix)),
            );
        }
        action.insert(
            "actionStatus".to_string(),
            serde_json::Value::String(
                ro_crate_action_status(run_state.job_status.as_deref()).to_string(),
            ),
        );
        action.insert(
            "instrument".to_string(),
            serde_json::json!({ "@id": "#hpc-compose" }),
        );
        if !container_refs.is_empty() {
            action.insert(
                "containerImage".to_string(),
                serde_json::Value::Array(container_refs),
            );
        }
        action.insert("object".to_string(), serde_json::Value::Array(objects));
        action.insert("result".to_string(), serde_json::Value::Array(results));
        graph.push(serde_json::Value::Object(action));
    }

    for (rel, sha) in file_digests {
        graph.push(serde_json::json!({
            "@id": rel,
            "@type": "File",
            "encodingFormat": file_encoding_format(rel),
            "sha256": sha
        }));
    }

    serde_json::json!({
        "@context": [
            "https://w3id.org/ro/crate/1.1/context",
            "https://w3id.org/ro/terms/workflow-run/context"
        ],
        "@graph": graph
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ro_crate_action_status_classifies_all_slurm_states_via_job_state() {
        for failed in [
            "BOOT_FAIL",
            "CANCELLED",
            "CANCELLED by 1000",
            "CANCELLED+",
            "DEADLINE",
            "FAILED",
            "FAILED+",
            "LAUNCH_FAILED",
            "NODE_FAIL",
            "OOM",
            "OUT_OF_MEMORY",
            "PREEMPTED",
            "RECONFIG_FAIL",
            "REVOKED",
            "TIMEOUT",
            "launch_failed",
            "oom",
        ] {
            assert_eq!(
                ro_crate_action_status(Some(failed)),
                "http://schema.org/FailedActionStatus",
                "expected FailedActionStatus for {failed:?}"
            );
        }

        for active in [
            "PENDING",
            "RUNNING",
            "RUNNING+",
            "CONFIGURING",
            "COMPLETING",
            "SUSPENDED",
            "REQUEUED",
            "REQUEUE_HOLD",
            "REQUEUE_FED",
            "RESV_DEL_HOLD",
            "RESIZING",
            "SIGNALING",
            "SPECIAL_EXIT",
            "STAGE_OUT",
            "STOPPED",
        ] {
            assert_eq!(
                ro_crate_action_status(Some(active)),
                "http://schema.org/ActiveActionStatus",
                "expected ActiveActionStatus for {active:?}"
            );
        }

        for completed in [
            None,
            Some("COMPLETED"),
            Some("completed+"),
            Some("unknown"),
            Some("WAITING_FOR_SCHEDULER"),
            Some("CUSTOM_STATE"),
        ] {
            assert_eq!(
                ro_crate_action_status(completed),
                "http://schema.org/CompletedActionStatus",
                "expected CompletedActionStatus for {completed:?}"
            );
        }
    }
}
