use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::metadata_io::read_json_optional;
use super::model::{SubmissionBackend, SubmissionRecord};
use super::record::{
    is_regular_file_within_boundary, state_path_for_record, state_path_for_record_bounded,
};

/// Formal per-service runtime status derived from scheduler and `state.json` facts.
#[derive(Debug, Clone, PartialEq, Eq, Hash, schemars::JsonSchema)]
#[schemars(with = "String")]
pub enum ServiceStatus {
    /// Service launched and is waiting for its readiness probe to pass.
    Starting,
    /// Service is active and its readiness probe passed.
    Ready,
    /// Service is active with no readiness probe configured.
    Running,
    /// Service exited and is waiting in `restart_on_failure` backoff before relaunch.
    Restarting,
    /// Service finished cleanly (exit code 0).
    Exited,
    /// Service was stopped intentionally by supervisor teardown (`stop_reason`).
    Stopped,
    /// Service exited non-zero or was terminated by a failed allocation.
    Failed,
    /// Service state could not be determined.
    Unknown,
    /// Forward-compatible fallback for unrecognized status strings.
    Other(String),
}

impl ServiceStatus {
    /// Parses a wire status string into a typed [`ServiceStatus`].
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "starting" => Self::Starting,
            "ready" => Self::Ready,
            "running" => Self::Running,
            "restarting" => Self::Restarting,
            "exited" => Self::Exited,
            "stopped" => Self::Stopped,
            "failed" => Self::Failed,
            "unknown" => Self::Unknown,
            _ => Self::Other(trimmed.to_string()),
        }
    }

    /// Returns the canonical wire string for this service status.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Running => "running",
            Self::Restarting => "restarting",
            Self::Exited => "exited",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
            Self::Other(value) => value.as_str(),
        }
    }

    /// Returns `true` when the service is still active or in restart backoff.
    #[must_use]
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            Self::Starting | Self::Ready | Self::Running | Self::Restarting
        )
    }

    /// Returns `true` when the service has reached a terminal state.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Exited | Self::Stopped | Self::Failed)
    }
}

impl fmt::Display for ServiceStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for ServiceStatus {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ServiceStatus {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::parse(&raw))
    }
}

/// Monotonic supervisor lifecycle stage recorded in `state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, schemars::JsonSchema)]
#[schemars(with = "String")]
pub enum LifecycleStage {
    /// Supervisor is initializing allocation metadata and runtime links.
    Bootstrapping,
    /// Global software environment or `x-slurm.setup` commands are executing.
    Setup,
    /// `x-slurm.stage_in` transfers are executing.
    StageIn,
    /// Services are launched and being monitored.
    Running,
    /// Supervisor is draining and stopping services during cleanup.
    Stopping,
    /// Supervisor is collecting declared teardown artifacts.
    CollectingArtifacts,
    /// Supervisor is running `x-slurm.stage_out` transfers.
    StagingOut,
    /// Final terminal `job_status` and `job_exit_code` have been committed.
    Terminal,
    /// Forward-compatible fallback for unrecognized lifecycle strings.
    Other(String),
}

impl LifecycleStage {
    /// Parses a wire lifecycle stage string into a typed [`LifecycleStage`].
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "bootstrapping" => Self::Bootstrapping,
            "setup" => Self::Setup,
            "stage_in" => Self::StageIn,
            "running" => Self::Running,
            "stopping" | "draining" | "tearing_down" => Self::Stopping,
            "collecting_artifacts" => Self::CollectingArtifacts,
            "staging_out" => Self::StagingOut,
            "terminal" => Self::Terminal,
            _ => Self::Other(trimmed.to_string()),
        }
    }

    /// Returns the canonical wire string for this lifecycle stage.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Bootstrapping => "bootstrapping",
            Self::Setup => "setup",
            Self::StageIn => "stage_in",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::CollectingArtifacts => "collecting_artifacts",
            Self::StagingOut => "staging_out",
            Self::Terminal => "terminal",
            Self::Other(value) => value.as_str(),
        }
    }

    /// Returns `true` only when the supervisor has committed its terminal state.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Terminal)
    }
}

impl fmt::Display for LifecycleStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for LifecycleStage {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for LifecycleStage {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::parse(&raw))
    }
}

/// Intentional supervisor stop reason recorded on a service in `state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, schemars::JsonSchema)]
#[schemars(with = "String")]
pub enum StopReason {
    /// Service stopped during normal supervisor cleanup teardown.
    Cleanup,
    /// Service stopped because `x-slurm.complete_on` drivers succeeded.
    CompletedTrigger,
    /// Service stopped due to an explicit graceful stop control request.
    GracefulStop,
    /// Forward-compatible fallback for unrecognized stop reason strings.
    Other(String),
}

impl StopReason {
    /// Parses a wire stop reason string into a typed [`StopReason`].
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "cleanup" => Self::Cleanup,
            "completed_trigger" => Self::CompletedTrigger,
            "graceful_stop" => Self::GracefulStop,
            _ => Self::Other(trimmed.to_string()),
        }
    }

    /// Returns the canonical wire string for this stop reason.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Cleanup => "cleanup",
            Self::CompletedTrigger => "completed_trigger",
            Self::GracefulStop => "graceful_stop",
            Self::Other(value) => value.as_str(),
        }
    }
}

impl fmt::Display for StopReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for StopReason {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for StopReason {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::parse(&raw))
    }
}

/// Service failure policy mode persisted in `state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, schemars::JsonSchema)]
#[schemars(with = "String")]
pub enum FailurePolicyMode {
    /// Non-zero service exit fails the allocation.
    FailJob,
    /// Supervisor restarts the service subject to restart/window budgets.
    RestartOnFailure,
    /// Non-zero service exit is logged and ignored.
    Ignore,
    /// Forward-compatible fallback for unrecognized policy strings.
    Other(String),
}

impl FailurePolicyMode {
    /// Parses a wire failure policy string into a typed [`FailurePolicyMode`].
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "fail_job" => Self::FailJob,
            "restart_on_failure" => Self::RestartOnFailure,
            "ignore" => Self::Ignore,
            _ => Self::Other(trimmed.to_string()),
        }
    }

    /// Returns the canonical wire string for this failure policy mode.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::FailJob => "fail_job",
            Self::RestartOnFailure => "restart_on_failure",
            Self::Ignore => "ignore",
            Self::Other(value) => value.as_str(),
        }
    }
}

impl fmt::Display for FailurePolicyMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for FailurePolicyMode {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for FailurePolicyMode {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::parse(&raw))
    }
}

/// Post-run service assertion outcome persisted in `state.json`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, schemars::JsonSchema)]
#[schemars(with = "String")]
pub enum AssertionStatus {
    /// No assertions configured or evaluated.
    None,
    /// All configured assertions passed.
    Passed,
    /// At least one configured assertion failed.
    Failed,
    /// Assertions were skipped.
    Skipped,
    /// Forward-compatible fallback for unrecognized assertion status strings.
    Other(String),
}

impl AssertionStatus {
    /// Parses a wire assertion status string into a typed [`AssertionStatus`].
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "none" => Self::None,
            "passed" => Self::Passed,
            "failed" => Self::Failed,
            "skipped" => Self::Skipped,
            _ => Self::Other(trimmed.to_string()),
        }
    }

    /// Returns the canonical wire string for this assertion status.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::None => "none",
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Other(value) => value.as_str(),
        }
    }
}

impl fmt::Display for AssertionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for AssertionStatus {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for AssertionStatus {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::parse(&raw))
    }
}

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

/// Canonical deserializer/serializer for supervisor-written `state.json`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceRuntimeStateFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_schema_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at_unix: Option<u64>,
    #[serde(default)]
    pub backend: Option<SubmissionBackend>,
    #[serde(default)]
    pub job_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<LifecycleStage>,
    #[serde(default)]
    pub job_exit_code: Option<i32>,
    #[serde(default)]
    pub supervisor_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_started_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_finished_at: Option<u64>,
    #[serde(default)]
    pub attempt: Option<u32>,
    #[serde(default)]
    pub is_resume: Option<bool>,
    #[serde(default)]
    pub resume_dir: Option<PathBuf>,
    #[serde(default)]
    pub services: Vec<ServiceRuntimeStateEntry>,
}

/// One service entry persisted inside `state.json`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceRuntimeStateEntry {
    pub service_name: String,
    #[serde(default)]
    pub step_name: Option<String>,
    #[serde(default)]
    pub log_path: Option<PathBuf>,
    #[serde(default)]
    pub launch_index: Option<u32>,
    #[serde(default)]
    pub launcher_pid: Option<u32>,
    #[serde(default)]
    pub healthy: Option<bool>,
    #[serde(default)]
    pub completed_successfully: Option<bool>,
    #[serde(default)]
    pub readiness_configured: Option<bool>,
    #[serde(default)]
    pub failure_policy_mode: Option<FailurePolicyMode>,
    #[serde(default)]
    pub restart_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_restart_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_restarted_at: Option<u64>,
    #[serde(default)]
    pub max_restarts: Option<u32>,
    #[serde(default)]
    pub window_seconds: Option<u64>,
    #[serde(default)]
    pub max_restarts_in_window: Option<u32>,
    #[serde(default)]
    pub restart_failures_in_window: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_failure_timestamps: Option<Vec<u64>>,
    #[serde(default)]
    pub last_exit_code: Option<i32>,
    #[serde(default)]
    pub started_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_started_at: Option<u64>,
    #[serde(default)]
    pub ready_at: Option<u64>,
    #[serde(default)]
    pub finished_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff_until_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<StopReason>,
    #[serde(default)]
    pub duration_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_rank: Option<String>,
    #[serde(default)]
    pub placement_mode: Option<String>,
    #[serde(default)]
    pub nodes: Option<u32>,
    #[serde(default)]
    pub ntasks: Option<u32>,
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    #[serde(default)]
    pub nodelist: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertions: Option<ServiceRuntimeAssertionState>,
}

/// Post-run service assertion state persisted inside `state.json`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceRuntimeAssertionState {
    #[serde(default)]
    pub configured: bool,
    #[serde(default)]
    pub status: Option<AssertionStatus>,
    #[serde(default)]
    pub expected_exit_code: Option<i32>,
    #[serde(default)]
    pub artifacts_contain: Option<String>,
    #[serde(default)]
    pub max_duration_seconds: Option<u64>,
    #[serde(default)]
    pub duration_seconds: Option<u64>,
    #[serde(default)]
    pub failures: Vec<String>,
}

/// Loads `state.json` for a tracked record, returning `None` if absent or unreadable.
pub fn load_runtime_state(record: &SubmissionRecord) -> Option<ServiceRuntimeStateFile> {
    load_runtime_state_bounded(record, None)
}

/// Loads `state.json` for a tracked record, enforcing an optional archive boundary.
pub fn load_runtime_state_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Option<ServiceRuntimeStateFile> {
    let path = state_path_for_record_bounded(record, archive_boundary);
    if !is_regular_file_within_boundary(&path, archive_boundary) {
        return None;
    }
    read_json_optional::<ServiceRuntimeStateFile>(&path)
}

/// Loads `state.json` for a tracked record, distinguishing missing file (`Ok(None)`)
/// from malformed JSON (`Err(...)`).
pub fn try_load_runtime_state(
    record: &SubmissionRecord,
) -> Result<Option<ServiceRuntimeStateFile>> {
    let path = state_path_for_record(record);
    let raw = match fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    let parsed = serde_json::from_str::<ServiceRuntimeStateFile>(&raw)
        .with_context(|| format!("failed to parse {}", path.display()))?;
    Ok(Some(parsed))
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
