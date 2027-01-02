//! Per-service failure-handling policy declarations and normalization.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::spec::validation::SpecDuration;

/// Per-service failure mode inside a single batch job.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ServiceFailureMode {
    /// Any non-zero service exit fails the whole job.
    #[default]
    FailJob,
    /// Non-zero exits are recorded but do not fail the whole job.
    Ignore,
    /// Non-zero exits trigger bounded restarts before failing the job.
    RestartOnFailure,
}

impl ServiceFailureMode {
    /// Returns the stable label used in rendered scripts and runtime state.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::FailJob => "fail_job",
            Self::Ignore => "ignore",
            Self::RestartOnFailure => "restart_on_failure",
        }
    }
}

/// Raw per-service failure policy declaration under `slurm.failure_policy`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceFailurePolicySpec {
    /// Failure handling mode (`fail_job`, `ignore`, or `restart_on_failure`).
    #[serde(default)]
    pub mode: ServiceFailureMode,
    /// Optional maximum total restart count under `restart_on_failure`.
    #[serde(default)]
    pub max_restarts: Option<u32>,
    /// Optional delay before each restart attempt under `restart_on_failure`.
    #[serde(default)]
    pub backoff: Option<SpecDuration>,
    /// Optional rolling restart-window duration under `restart_on_failure`.
    #[serde(default)]
    pub window: Option<SpecDuration>,
    /// Optional maximum restarts allowed within `window` under `restart_on_failure`.
    #[serde(default)]
    pub max_restarts_in_window: Option<u32>,
}

impl Default for ServiceFailurePolicySpec {
    fn default() -> Self {
        Self {
            mode: ServiceFailureMode::FailJob,
            max_restarts: None,
            backoff: None,
            window: None,
            max_restarts_in_window: None,
        }
    }
}

/// Normalized per-service failure policy with defaults resolved.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceFailurePolicy {
    /// Failure handling mode (`fail_job`, `ignore`, or `restart_on_failure`).
    pub mode: ServiceFailureMode,
    /// Maximum total restarts permitted (`0` unless `restart_on_failure`).
    pub max_restarts: u32,
    /// Backoff delay between restart attempts in seconds (`0` unless `restart_on_failure`).
    #[serde(rename = "backoff")]
    pub backoff_seconds: u64,
    /// Rolling restart-window duration in seconds (`0` unless `restart_on_failure`).
    #[serde(rename = "window")]
    pub window_seconds: u64,
    /// Maximum restarts permitted within `window_seconds` (`0` unless `restart_on_failure`).
    pub max_restarts_in_window: u32,
}

impl Default for ServiceFailurePolicy {
    fn default() -> Self {
        Self {
            mode: ServiceFailureMode::FailJob,
            max_restarts: 0,
            backoff_seconds: 0,
            window_seconds: 0,
            max_restarts_in_window: 0,
        }
    }
}

pub(super) fn normalize_failure_policy(
    policy: Option<&ServiceFailurePolicySpec>,
    service_name: &str,
) -> Result<ServiceFailurePolicy> {
    const DEFAULT_MAX_RESTARTS: u32 = 3;
    const DEFAULT_BACKOFF_SECONDS: u64 = 5;
    const DEFAULT_WINDOW_SECONDS: u64 = 60;

    let Some(policy) = policy else {
        return Ok(ServiceFailurePolicy::default());
    };
    match policy.mode {
        ServiceFailureMode::FailJob | ServiceFailureMode::Ignore => {
            if policy.max_restarts.is_some()
                || policy.backoff.is_some()
                || policy.window.is_some()
                || policy.max_restarts_in_window.is_some()
            {
                bail!(
                    "service '{service_name}' sets slurm.failure_policy.max_restarts/backoff/window/max_restarts_in_window, but those fields are only valid when mode is restart_on_failure"
                );
            }
            Ok(ServiceFailurePolicy {
                mode: policy.mode,
                max_restarts: 0,
                backoff_seconds: 0,
                window_seconds: 0,
                max_restarts_in_window: 0,
            })
        }
        ServiceFailureMode::RestartOnFailure => {
            let max_restarts = policy.max_restarts.unwrap_or(DEFAULT_MAX_RESTARTS);
            let backoff_seconds = policy
                .backoff
                .map(SpecDuration::as_seconds)
                .unwrap_or(DEFAULT_BACKOFF_SECONDS);
            let window_seconds = policy
                .window
                .map(SpecDuration::as_seconds)
                .unwrap_or(DEFAULT_WINDOW_SECONDS);
            let max_restarts_in_window = policy.max_restarts_in_window.unwrap_or(max_restarts);
            if max_restarts == 0 {
                bail!(
                    "service '{service_name}' sets slurm.failure_policy.max_restarts to 0; use a value of at least 1"
                );
            }
            if backoff_seconds == 0 {
                bail!(
                    "service '{service_name}' sets slurm.failure_policy.backoff to 0; use a value of at least 1 second"
                );
            }
            if window_seconds == 0 {
                bail!(
                    "service '{service_name}' sets slurm.failure_policy.window to 0; use a value of at least 1 second"
                );
            }
            if max_restarts_in_window == 0 {
                bail!(
                    "service '{service_name}' sets slurm.failure_policy.max_restarts_in_window to 0; use a value of at least 1"
                );
            }
            Ok(ServiceFailurePolicy {
                mode: policy.mode,
                max_restarts,
                backoff_seconds,
                window_seconds,
                max_restarts_in_window,
            })
        }
    }
}
