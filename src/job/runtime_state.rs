//! Supervisor-written `state.json` schema, wire enums, and bounded runtime state readers.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::attention::AttentionFirstFailure;
use super::metadata_io::read_json;
use super::model::{SubmissionBackend, SubmissionRecord};
use super::record::{
    is_regular_file_within_boundary, runtime_job_root_for_record, state_path_for_record,
    state_path_for_record_bounded,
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
    /// Global software environment or `slurm.setup` commands are executing.
    Setup,
    /// `slurm.stage_in` transfers are executing.
    StageIn,
    /// Services are launched and being monitored.
    Running,
    /// Supervisor is draining and stopping services during cleanup.
    Stopping,
    /// Supervisor is collecting declared teardown artifacts.
    CollectingArtifacts,
    /// Supervisor is running `slurm.stage_out` transfers.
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
    /// Service stopped because `slurm.complete_on` drivers succeeded.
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
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct FirstFailure {
    /// Name of the service that recorded the first failure.
    pub service: String,
    /// Non-zero exit code reported for the first failure.
    pub exit_code: i32,
    /// Unix timestamp (seconds) when the first failure occurred, when recorded.
    pub at_unix: Option<u64>,
    /// Compute node where the first failure occurred, when recorded.
    pub node: Option<String>,
    /// Process rank where the first failure occurred, when recorded.
    pub rank: Option<String>,
}

impl From<FirstFailure> for AttentionFirstFailure {
    fn from(failure: FirstFailure) -> Self {
        Self {
            service: failure.service,
            exit_code: Some(failure.exit_code),
            at_unix: failure.at_unix,
            node: failure.node,
            rank: failure.rank,
        }
    }
}

impl FirstFailure {
    pub(super) fn from_attention(failure: &AttentionFirstFailure) -> Option<Self> {
        Some(Self {
            service: failure.service.clone(),
            exit_code: failure.exit_code?,
            at_unix: failure.at_unix,
            node: failure.node.clone(),
            rank: failure.rank.clone(),
        })
    }
}

/// Canonical deserializer/serializer for supervisor-written `state.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceRuntimeStateFile {
    /// Schema version of the `state.json` payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_schema_version: Option<u32>,
    /// Monotonic revision counter incremented on each state file write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    /// Unix timestamp (seconds) when the supervisor last updated `state.json`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at_unix: Option<u64>,
    /// Execution backend recorded by the supervisor (`slurm` or `local`).
    #[serde(default)]
    pub backend: Option<SubmissionBackend>,
    /// Overall job status string recorded by the supervisor.
    #[serde(default)]
    pub job_status: Option<String>,
    /// Coarse supervisor lifecycle stage (for example `running` or `terminal`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<LifecycleStage>,
    /// Final exit code recorded for the job supervisor.
    #[serde(default)]
    pub job_exit_code: Option<i32>,
    /// Host PID of the running supervisor process, when active.
    #[serde(default)]
    pub supervisor_pid: Option<u32>,
    /// Unix timestamp (seconds) when job execution started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_started_at: Option<u64>,
    /// Unix timestamp (seconds) when job execution finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_finished_at: Option<u64>,
    /// Attempt index (`SLURM_RESTART_COUNT`, `0` for initial run).
    #[serde(default)]
    pub attempt: Option<u32>,
    /// Whether this attempt resumed from prior checkpoint state.
    #[serde(default)]
    pub is_resume: Option<bool>,
    /// Shared resume directory used by this attempt, if configured.
    #[serde(default)]
    pub resume_dir: Option<PathBuf>,
    /// Per-service runtime state entries recorded by the supervisor.
    #[serde(default)]
    pub services: Vec<ServiceRuntimeStateEntry>,
}

/// One service entry persisted inside `state.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceRuntimeStateEntry {
    /// Service name as declared in the Compose specification.
    pub service_name: String,
    /// Slurm step name assigned to this service launch, when known.
    #[serde(default)]
    pub step_name: Option<String>,
    /// Path to this service's combined stdout/stderr log file.
    #[serde(default)]
    pub log_path: Option<PathBuf>,
    /// Zero-based launch order index within the supervisor plan.
    #[serde(default)]
    pub launch_index: Option<u32>,
    /// Host PID of the service launcher process, when active.
    #[serde(default)]
    pub launcher_pid: Option<u32>,
    /// Whether the service passed its readiness check, when recorded.
    #[serde(default)]
    pub healthy: Option<bool>,
    /// Whether the service exited cleanly with a successful completion status.
    #[serde(default)]
    pub completed_successfully: Option<bool>,
    /// Whether an explicit readiness probe was configured for this service.
    #[serde(default)]
    pub readiness_configured: Option<bool>,
    /// Active failure-handling policy mode for this service.
    #[serde(default)]
    pub failure_policy_mode: Option<FailurePolicyMode>,
    /// Total supervisor restarts recorded for this service.
    #[serde(default)]
    pub restart_count: Option<u32>,
    /// Number of restarts caused by unexpected failures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_restart_count: Option<u32>,
    /// Unix timestamp (seconds) of the most recent restart attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_restarted_at: Option<u64>,
    /// Configured maximum total restart count, if capped.
    #[serde(default)]
    pub max_restarts: Option<u32>,
    /// Configured sliding restart-budget window in seconds, if any.
    #[serde(default)]
    pub window_seconds: Option<u64>,
    /// Configured maximum restarts allowed within `window_seconds`, if any.
    #[serde(default)]
    pub max_restarts_in_window: Option<u32>,
    /// Observed restart failures counted inside the active sliding window.
    #[serde(default)]
    pub restart_failures_in_window: Option<u32>,
    /// Unix timestamps (seconds) of failure restarts within the sliding window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_failure_timestamps: Option<Vec<u64>>,
    /// Most recent process exit code recorded for this service.
    #[serde(default)]
    pub last_exit_code: Option<i32>,
    /// Unix timestamp (seconds) when the service first started.
    #[serde(default)]
    pub started_at: Option<u64>,
    /// Unix timestamp (seconds) when the current restart instance started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_started_at: Option<u64>,
    /// Unix timestamp (seconds) when readiness first succeeded.
    #[serde(default)]
    pub ready_at: Option<u64>,
    /// Unix timestamp (seconds) when the service finished.
    #[serde(default)]
    pub finished_at: Option<u64>,
    /// Unix timestamp (seconds) until which restart backoff delays relaunch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff_until_unix: Option<u64>,
    /// Recorded reason the service stopped (for example `complete_on` or `operator_stop`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<StopReason>,
    /// Elapsed runtime duration of this service in seconds, when known.
    #[serde(default)]
    pub duration_seconds: Option<u64>,
    /// Unix timestamp (seconds) of this service's first failure, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_at: Option<u64>,
    /// Exit code of this service's first failure, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_exit_code: Option<i32>,
    /// Node hosting this service at its first failure, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_node: Option<String>,
    /// Rank identifier of this service at its first failure, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_rank: Option<String>,
    /// Placement strategy used for this service step (e.g. `full`, `node_index`).
    #[serde(default)]
    pub placement_mode: Option<String>,
    /// Number of nodes allocated to this service step.
    #[serde(default)]
    pub nodes: Option<u32>,
    /// Total tasks allocated to this service step.
    #[serde(default)]
    pub ntasks: Option<u32>,
    /// Tasks per node allocated to this service step.
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    /// Slurm hostlist assigned to this service step.
    #[serde(default)]
    pub nodelist: Option<String>,
    /// Post-run assertion evaluation results for this service, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertions: Option<ServiceRuntimeAssertionState>,
}

/// Post-run service assertion state persisted inside `state.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceRuntimeAssertionState {
    /// Whether any post-run assertion was configured on this service.
    #[serde(default)]
    pub configured: bool,
    /// Aggregate assertion outcome (`passed`, `failed`, or `pending`).
    #[serde(default)]
    pub status: Option<AssertionStatus>,
    /// Expected exit code required by the assertion, if configured.
    #[serde(default)]
    pub expected_exit_code: Option<i32>,
    /// Substring or pattern expected in exported artifacts, if configured.
    #[serde(default)]
    pub artifacts_contain: Option<String>,
    /// Maximum allowed runtime in seconds, if configured.
    #[serde(default)]
    pub max_duration_seconds: Option<u64>,
    /// Observed service duration in seconds evaluated against the assertion.
    #[serde(default)]
    pub duration_seconds: Option<u64>,
    /// Human-readable list of individual assertion failure descriptions.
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
    match RuntimeStateRead::load(record, archive_boundary) {
        RuntimeStateRead::Readable { state, .. } => Some(state),
        RuntimeStateRead::Missing { .. } | RuntimeStateRead::Unreadable { .. } => None,
    }
}

/// Keep the outcome as well as the parsed state so verification can explain
/// a missing or malformed file without resolving or reading it again.
#[derive(Debug)]
pub(super) enum RuntimeStateRead {
    Readable {
        path: PathBuf,
        state: ServiceRuntimeStateFile,
    },
    Missing {
        path: PathBuf,
    },
    Unreadable {
        path: PathBuf,
        error: String,
    },
}

impl RuntimeStateRead {
    pub(super) fn load(record: &SubmissionRecord, boundary: Option<&Path>) -> Self {
        let path = state_path_for_record_bounded(record, boundary);
        if boundary.is_some() {
            let outside_sentinel =
                format!(".outside-archive-{}", crate::tracked_paths::STATE_FILE_NAME);
            // A rejected latest or attempt link resolves to a sentinel
            // placeholder. Report the actual link and never open a file that
            // happens to occupy the sentinel path.
            if path.file_name() == Some(std::ffi::OsStr::new(&outside_sentinel)) {
                let actual = path
                    .parent()
                    .map(|parent| parent.join(crate::tracked_paths::STATE_FILE_NAME))
                    .unwrap_or_else(|| {
                        crate::tracked_paths::latest_state_path(&runtime_job_root_for_record(
                            record,
                        ))
                    });
                return Self::unreadable(actual, "no readable state within the archive".into());
            }
        }
        if !is_regular_file_within_boundary(&path, boundary) {
            if fs::symlink_metadata(&path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            {
                return Self::Missing { path };
            }
            return Self::unreadable(
                path,
                "expected a readable regular file within the tracked boundary".into(),
            );
        }
        match read_json(&path) {
            Ok(state) => Self::Readable { path, state },
            Err(err) => {
                if !STATE_READ_WARNINGS_MUTED.with(std::cell::Cell::get) {
                    crate::diagnostics::warn_with_code(
                        "corrupt_job_record",
                        format!("{}: {err:#}", path.display()),
                    );
                }
                Self::unreadable(path, err.root_cause().to_string())
            }
        }
    }

    /// An unreadable result; while a full-screen view mutes the warning on
    /// this thread, the error is also kept for it to report.
    fn unreadable(path: PathBuf, error: String) -> Self {
        if STATE_READ_WARNINGS_MUTED.with(std::cell::Cell::get) {
            MUTED_READ_FAILURE.with(|failure| *failure.borrow_mut() = Some(error.clone()));
        }
        Self::Unreadable { path, error }
    }

    pub(super) fn path(&self) -> &Path {
        match self {
            Self::Readable { path, .. }
            | Self::Missing { path }
            | Self::Unreadable { path, .. } => path,
        }
    }

    pub(super) fn state(&self) -> Option<&ServiceRuntimeStateFile> {
        match self {
            Self::Readable { state, .. } => Some(state),
            Self::Missing { .. } | Self::Unreadable { .. } => None,
        }
    }
}

thread_local! {
    /// Set while a full-screen view owns the terminal on this thread: a
    /// malformed `state.json` (often a write caught half way) is then
    /// reported by that view instead of as a raw warning on stderr, which
    /// would draw over the screen.
    static STATE_READ_WARNINGS_MUTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The newest unreadable-state error seen while muted on this thread.
    static MUTED_READ_FAILURE: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Restores the previous warning setting of this thread when dropped.
#[must_use = "the warning stays muted only while the guard lives"]
pub(crate) struct StateReadWarningsMuted {
    previous: bool,
}

impl Drop for StateReadWarningsMuted {
    fn drop(&mut self) {
        STATE_READ_WARNINGS_MUTED.with(|muted| muted.set(self.previous));
        if !self.previous {
            MUTED_READ_FAILURE.with(|failure| failure.borrow_mut().take());
        }
    }
}

impl StateReadWarningsMuted {
    /// The newest `state.json` read failure on this thread since the last
    /// call (a malformed file, often a write caught half way, or a path that
    /// is not a readable regular file); `None` when every read since then
    /// succeeded or found no file. A live view keeps its last good snapshot
    /// on `Some` instead of showing every service as unknown.
    pub(crate) fn take_read_failure(&self) -> Option<String> {
        MUTED_READ_FAILURE.with(|failure| failure.borrow_mut().take())
    }
}

impl ServiceRuntimeStateFile {
    /// Mutes the stderr warning for an unreadable `state.json` on this thread
    /// until the guard drops. The caller must surface the read error itself,
    /// through [`StateReadWarningsMuted::take_read_failure`].
    pub(crate) fn mute_read_warnings_on_this_thread() -> StateReadWarningsMuted {
        StateReadWarningsMuted {
            previous: STATE_READ_WARNINGS_MUTED.with(|muted| muted.replace(true)),
        }
    }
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

/// Historical evidence for this attempt, independent of final job success.
/// A successful retry preserves its earlier failure. A supervisor-requested
/// stop has a signal exit code but is never evidence of a service failure.
pub(super) fn first_failure_from_runtime_state(
    state: &ServiceRuntimeStateFile,
) -> Option<FirstFailure> {
    state
        .services
        .iter()
        .filter_map(|service| {
            let explicit = service.first_failure_exit_code.filter(|code| *code != 0);
            let exit_code = explicit.or_else(|| {
                service
                    .last_exit_code
                    .filter(|code| *code != 0 && service.stop_reason.is_none())
            })?;
            Some(FirstFailure {
                service: service.service_name.clone(),
                exit_code,
                at_unix: service.first_failure_at.or_else(|| {
                    // A retry can finish much later than its first failure.
                    explicit.is_none().then_some(service.finished_at).flatten()
                }),
                node: service.first_failure_node.clone(),
                rank: service.first_failure_rank.clone(),
            })
        })
        .min_by(|left, right| {
            let time = |f: &FirstFailure| (f.at_unix.is_none(), f.at_unix);
            time(left)
                .cmp(&time(right))
                .then_with(|| left.service.cmp(&right.service))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnosis_orders_legacy_failures_by_finish_then_name_and_skips_intentional_stops() {
        let mut state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
            "services":[
                {"service_name":"a-unknown", "last_exit_code": 8},
                {"service_name":"a-stop", "finished_at":2, "last_exit_code":143,"stop_reason":"completed_trigger"},
                {"service_name":"z", "finished_at":5, "last_exit_code":7},
                {"service_name":"y", "finished_at":5, "last_exit_code":9},
                {"service_name":"b", "finished_at":8, "last_exit_code":5}
            ]
        })).unwrap();
        for _ in 0..2 {
            let first = first_failure_from_runtime_state(&state).unwrap();
            assert_eq!(first.service, "y");
            assert_eq!(first.exit_code, 9);
            assert_eq!(first.at_unix, Some(5));
            state.services.reverse();
        }
    }

    #[cfg(unix)]
    #[test]
    fn runtime_state_read_reports_escaping_attempt_symlink_as_unreadable() {
        use std::os::unix::fs::symlink;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let archive = tmpdir.path().join("archive");
        let outside = tmpdir.path().join("outside-state.json");
        fs::write(&outside, r#"{"job_status":"COMPLETED"}"#).expect("outside state");

        let compose = archive.join("compose.yaml");
        let record = super::super::record::tracked_record(&compose, "8002", 100, "main");
        let job_root = runtime_job_root_for_record(&record);
        let attempt_dir = job_root.join("attempts/2");
        fs::create_dir_all(&attempt_dir).expect("attempt dir");
        symlink(&outside, attempt_dir.join("state.json")).expect("escaping symlink");
        // Even if a decoy file occupies the sentinel path, it must never be opened.
        fs::write(
            attempt_dir.join(".outside-archive-state.json"),
            r#"{"job_status":"COMPLETED"}"#,
        )
        .expect("decoy sentinel");

        match RuntimeStateRead::load(&record, Some(&archive)) {
            RuntimeStateRead::Unreadable { path, error } => {
                assert_eq!(path, attempt_dir.join("state.json"));
                assert!(
                    error.contains("no readable state within the archive"),
                    "unexpected error: {error}"
                );
            }
            other => panic!("expected Unreadable for escaping attempt symlink, got {other:?}"),
        }

        // A genuinely absent state file in a newer attempt still reports Missing.
        let missing_attempt = job_root.join("attempts/3");
        fs::create_dir_all(&missing_attempt).expect("missing attempt");
        match RuntimeStateRead::load(&record, Some(&archive)) {
            RuntimeStateRead::Missing { path } => {
                assert_eq!(path, missing_attempt.join("state.json"));
            }
            other => panic!("expected Missing for absent attempt state, got {other:?}"),
        }
    }
}
