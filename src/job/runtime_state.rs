use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::metadata_io::read_json_optional;
use super::model::{SubmissionBackend, SubmissionRecord};
use super::record::{path_within_boundary, state_path_for_record_bounded};

/// Best-effort first service failure observed by the runtime supervisor.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct FirstFailure {
    pub service: String,
    pub exit_code: i32,
    pub at_unix: Option<u64>,
    pub node: Option<String>,
    pub rank: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct ServiceRuntimeStateFile {
    #[allow(dead_code)]
    #[serde(default)]
    pub(super) backend: Option<SubmissionBackend>,
    #[serde(default)]
    pub(super) job_status: Option<String>,
    #[serde(default)]
    pub(super) job_exit_code: Option<i32>,
    #[serde(default)]
    pub(super) supervisor_pid: Option<u32>,
    #[serde(default)]
    pub(super) attempt: Option<u32>,
    #[serde(default)]
    pub(super) is_resume: Option<bool>,
    #[serde(default)]
    pub(super) resume_dir: Option<PathBuf>,
    #[serde(default)]
    pub(super) services: Vec<ServiceRuntimeStateEntry>,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct ServiceRuntimeStateEntry {
    pub(super) service_name: String,
    #[serde(default)]
    pub(super) step_name: Option<String>,
    #[serde(default)]
    pub(super) log_path: Option<PathBuf>,
    #[serde(default)]
    pub(super) launch_index: Option<u32>,
    #[serde(default)]
    pub(super) launcher_pid: Option<u32>,
    #[serde(default)]
    pub(super) healthy: Option<bool>,
    #[serde(default)]
    pub(super) completed_successfully: Option<bool>,
    #[serde(default)]
    pub(super) readiness_configured: Option<bool>,
    #[serde(default)]
    pub(super) failure_policy_mode: Option<String>,
    #[serde(default)]
    pub(super) restart_count: Option<u32>,
    #[allow(dead_code)]
    #[serde(default)]
    pub(super) last_restarted_at: Option<u64>,
    #[serde(default)]
    pub(super) max_restarts: Option<u32>,
    #[serde(default)]
    pub(super) window_seconds: Option<u64>,
    #[serde(default)]
    pub(super) max_restarts_in_window: Option<u32>,
    #[serde(default)]
    pub(super) restart_failures_in_window: Option<u32>,
    #[serde(default)]
    pub(super) restart_failure_timestamps: Option<Vec<u64>>,
    #[serde(default)]
    pub(super) last_exit_code: Option<i32>,
    #[serde(default)]
    pub(super) started_at: Option<u64>,
    #[serde(default)]
    pub(super) ready_at: Option<u64>,
    #[serde(default)]
    pub(super) finished_at: Option<u64>,
    #[serde(default)]
    pub(super) stop_reason: Option<String>,
    #[serde(default)]
    pub(super) duration_seconds: Option<u64>,
    #[serde(default)]
    pub(super) first_failure_at: Option<u64>,
    #[serde(default)]
    pub(super) first_failure_exit_code: Option<i32>,
    #[serde(default)]
    pub(super) first_failure_node: Option<String>,
    #[serde(default)]
    pub(super) first_failure_rank: Option<String>,
    #[serde(default)]
    pub(super) placement_mode: Option<String>,
    #[serde(default)]
    pub(super) nodes: Option<u32>,
    #[serde(default)]
    pub(super) ntasks: Option<u32>,
    #[serde(default)]
    pub(super) ntasks_per_node: Option<u32>,
    #[serde(default)]
    pub(super) nodelist: Option<String>,
    #[serde(default)]
    pub(super) assertions: Option<ServiceRuntimeAssertionState>,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct ServiceRuntimeAssertionState {
    #[serde(default)]
    pub(super) configured: bool,
    #[serde(default)]
    pub(super) status: Option<String>,
    #[serde(default)]
    pub(super) expected_exit_code: Option<i32>,
    #[serde(default)]
    pub(super) artifacts_contain: Option<String>,
    #[serde(default)]
    pub(super) max_duration_seconds: Option<u64>,
    #[serde(default)]
    pub(super) duration_seconds: Option<u64>,
    #[serde(default)]
    pub(super) failures: Vec<String>,
}

pub(super) fn load_runtime_state(record: &SubmissionRecord) -> Option<ServiceRuntimeStateFile> {
    load_runtime_state_bounded(record, None)
}

pub(super) fn load_runtime_state_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Option<ServiceRuntimeStateFile> {
    let path = state_path_for_record_bounded(record, archive_boundary);
    if !path_within_boundary(&path, archive_boundary) {
        return None;
    }
    read_json_optional::<ServiceRuntimeStateFile>(&path)
}

pub(super) fn active_restart_failures_in_window(
    state: &ServiceRuntimeStateEntry,
    now: u64,
) -> Option<u32> {
    let timestamps = state.restart_failure_timestamps.as_ref()?;
    let window_seconds = state.window_seconds?;
    Some(
        timestamps
            .iter()
            .filter(|&&timestamp| now.saturating_sub(timestamp) < window_seconds)
            .count() as u32,
    )
}

pub(super) fn runtime_state_by_service(
    state: &ServiceRuntimeStateFile,
) -> BTreeMap<String, ServiceRuntimeStateEntry> {
    let mut by_service = BTreeMap::new();
    for service in &state.services {
        by_service.insert(service.service_name.clone(), service.clone());
    }
    by_service
}

pub(super) fn first_failure_from_runtime_state(
    state: &ServiceRuntimeStateFile,
) -> Option<FirstFailure> {
    state
        .services
        .iter()
        .filter_map(|service| {
            let exit_code = service.first_failure_exit_code?;
            Some(FirstFailure {
                service: service.service_name.clone(),
                exit_code,
                at_unix: service.first_failure_at,
                node: service.first_failure_node.clone(),
                rank: service.first_failure_rank.clone(),
            })
        })
        .min_by_key(|failure| failure.at_unix.unwrap_or(u64::MAX))
}
