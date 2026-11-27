use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::interpolate::{InterpolationVars, interpolate_string};
use super::validation::validate_sbatch_safe_string;
use crate::spec_error::SpecError;

/// Top-level `x-slurm.notify` configuration.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NotifyConfig {
    #[serde(default)]
    pub email: Option<EmailNotifyConfig>,
}

/// First-class Slurm email notification configuration.
#[allow(missing_docs)]
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmailNotifyConfig {
    pub to: String,
    #[serde(default)]
    pub on: Vec<NotifyEvent>,
}

/// Email lifecycle events supported by Slurm mail hooks.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NotifyEvent {
    /// Send mail when the job begins executing.
    Start,
    /// Send mail when the job completes.
    End,
    /// Send mail when the job fails.
    Fail,
    /// Send mail when the job is requeued.
    Requeue,
    /// Send mail when the job cannot start due to an invalid dependency.
    InvalidDepend,
    /// Send mail when burst-buffer stage-out completes.
    StageOut,
    /// Send mail when the job reaches its time limit.
    TimeLimit,
    /// Send mail when the job reaches 90% of its time limit.
    #[serde(rename = "time_limit_90")]
    TimeLimit90,
    /// Send mail when the job reaches 80% of its time limit.
    #[serde(rename = "time_limit_80")]
    TimeLimit80,
    /// Send mail when the job reaches 50% of its time limit.
    #[serde(rename = "time_limit_50")]
    TimeLimit50,
    /// Send mail once per array task (a modifier; requires `x-slurm.array`).
    ArrayTasks,
    /// Use Slurm's `ALL` shorthand.
    All,
}

/// Runtime metrics collector supported by the job sampler.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MetricsCollector {
    /// Collect GPU telemetry through `nvidia-smi`.
    Gpu,
    /// Collect Slurm step metrics through `sstat`.
    Slurm,
    /// Collect sampled host CPU utilization through `/proc/stat`.
    Cpu,
}

/// Top-level `x-slurm.metrics` configuration.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub interval_seconds: Option<u64>,
    #[serde(default)]
    pub collectors: Vec<MetricsCollector>,
}

impl MetricsConfig {
    pub(super) fn validate(&self) -> Result<()> {
        if matches!(self.interval_seconds, Some(0)) {
            return Err(SpecError::MetricsIntervalTooLow.into());
        }
        Ok(())
    }
}

/// Advisory idle-resource watchdog action.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogAction {
    /// Surface an advisory in status/watch/stats output.
    Warn,
    /// Reserved for a future runtime-enforced self-cancel policy.
    Cancel,
}

/// Top-level `x-slurm.watchdog` configuration.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchdogConfig {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub action: Option<WatchdogAction>,
    #[serde(default)]
    pub grace_period_seconds: Option<u64>,
    #[serde(default)]
    pub gpu: Option<WatchdogResourceConfig>,
    #[serde(default)]
    pub cpu: Option<WatchdogResourceConfig>,
}

/// Per-resource thresholds for the idle-resource watchdog.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchdogResourceConfig {
    #[serde(default)]
    pub window_seconds: Option<u64>,
    #[serde(default)]
    pub compute_below_pct: Option<u32>,
    #[serde(default)]
    pub memory_resident_above_pct: Option<u32>,
}

pub(super) const DEFAULT_WATCHDOG_GRACE_PERIOD_SECONDS: u64 = 600;
pub(super) const DEFAULT_GPU_WATCHDOG_WINDOW_SECONDS: u64 = 1_800;
pub(super) const DEFAULT_CPU_WATCHDOG_WINDOW_SECONDS: u64 = 1_800;
pub(super) const DEFAULT_GPU_WATCHDOG_COMPUTE_BELOW_PCT: u32 = 2;
pub(super) const DEFAULT_CPU_WATCHDOG_COMPUTE_BELOW_PCT: u32 = 5;
pub(super) const DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT: u32 = 20;

impl WatchdogConfig {
    /// Returns the effective watchdog action.
    #[must_use]
    pub fn action(&self) -> WatchdogAction {
        self.action.unwrap_or(WatchdogAction::Warn)
    }

    /// Returns the effective grace period in seconds.
    #[must_use]
    pub fn grace_period_seconds(&self) -> u64 {
        self.grace_period_seconds
            .unwrap_or(DEFAULT_WATCHDOG_GRACE_PERIOD_SECONDS)
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.action == Some(WatchdogAction::Cancel) {
            bail!(
                "x-slurm.watchdog.action=cancel is reserved for a future runtime-enforced watchdog; the current implementation supports only action: warn"
            );
        }
        if matches!(self.grace_period_seconds, Some(0)) {
            bail!("x-slurm.watchdog.grace_period_seconds must be at least 1");
        }
        if let Some(gpu) = &self.gpu {
            gpu.validate("x-slurm.watchdog.gpu")?;
        }
        if let Some(cpu) = &self.cpu {
            cpu.validate("x-slurm.watchdog.cpu")?;
        }
        Ok(())
    }
}

impl WatchdogResourceConfig {
    fn validate(&self, field: &str) -> Result<()> {
        if matches!(self.window_seconds, Some(0)) {
            bail!("{field}.window_seconds must be at least 1");
        }
        validate_watchdog_percent(
            self.compute_below_pct,
            &format!("{field}.compute_below_pct"),
        )?;
        validate_watchdog_percent(
            self.memory_resident_above_pct,
            &format!("{field}.memory_resident_above_pct"),
        )?;
        Ok(())
    }
}

fn validate_watchdog_percent(value: Option<u32>, field: &str) -> Result<()> {
    if value.is_some_and(|value| value > 100) {
        bail!("{field} must be between 0 and 100");
    }
    Ok(())
}

impl NotifyConfig {
    pub(super) fn validate(&self, has_array: bool) -> Result<()> {
        if let Some(email) = &self.email {
            if email.to.trim().is_empty() {
                bail!("x-slurm.notify.email.to must not be empty");
            }
            validate_sbatch_safe_string(Some(email.to.as_str()), "x-slurm.notify.email.to")?;
            if email.on.contains(&NotifyEvent::ArrayTasks) && !has_array {
                return Err(SpecError::ArrayTasksRequiresArray.into());
            }
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        if let Some(email) = &mut self.email {
            email.to = interpolate_string(&email.to, vars)?;
        }
        Ok(())
    }
}

/// Stable ordering for normalized mail-type output, matching the
/// `man sbatch` `--mail-type` documentation order. `All` is handled
/// separately as a shorthand and is not part of this ordering.
const NOTIFY_EVENT_CANONICAL_ORDER: [NotifyEvent; 11] = [
    NotifyEvent::Start,
    NotifyEvent::End,
    NotifyEvent::Fail,
    NotifyEvent::Requeue,
    NotifyEvent::InvalidDepend,
    NotifyEvent::StageOut,
    NotifyEvent::TimeLimit,
    NotifyEvent::TimeLimit90,
    NotifyEvent::TimeLimit80,
    NotifyEvent::TimeLimit50,
    NotifyEvent::ArrayTasks,
];

pub(super) fn normalize_notify_events(events: &[NotifyEvent]) -> Vec<NotifyEvent> {
    if events.is_empty() {
        return vec![NotifyEvent::End, NotifyEvent::Fail];
    }
    let array_tasks = events.contains(&NotifyEvent::ArrayTasks);
    if events.contains(&NotifyEvent::All) {
        // `all` short-circuits to Slurm's `ALL` shorthand, but `array_tasks`
        // is an independent modifier that Slurm accepts alongside it
        // (`ALL,ARRAY_TASKS`), so keep it rather than silently dropping it.
        let mut normalized = vec![NotifyEvent::All];
        if array_tasks {
            normalized.push(NotifyEvent::ArrayTasks);
        }
        return normalized;
    }

    NOTIFY_EVENT_CANONICAL_ORDER
        .into_iter()
        .filter(|event| events.contains(event))
        .collect()
}

pub(super) fn notify_event_mail_type(event: NotifyEvent) -> &'static str {
    match event {
        NotifyEvent::Start => "BEGIN",
        NotifyEvent::End => "END",
        NotifyEvent::Fail => "FAIL",
        NotifyEvent::Requeue => "REQUEUE",
        NotifyEvent::InvalidDepend => "INVALID_DEPEND",
        NotifyEvent::StageOut => "STAGE_OUT",
        NotifyEvent::TimeLimit => "TIME_LIMIT",
        NotifyEvent::TimeLimit90 => "TIME_LIMIT_90",
        NotifyEvent::TimeLimit80 => "TIME_LIMIT_80",
        NotifyEvent::TimeLimit50 => "TIME_LIMIT_50",
        NotifyEvent::ArrayTasks => "ARRAY_TASKS",
        NotifyEvent::All => "ALL",
    }
}
