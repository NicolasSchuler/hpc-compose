//! Metrics sampling, idle-resource watchdog, notifications, phases, and log extraction specs.

use std::collections::BTreeSet;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::interpolate::{InterpolationVars, interpolate_optional_string, interpolate_string};
use super::validation::{
    SpecDuration, validate_phase_identifier, validate_portable_phase_ere,
    validate_sbatch_safe_string,
};
use crate::spec_error::SpecError;
use crate::tracked_paths::MetricsFile;

/// Top-level `slurm.notify` email notification configuration.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NotifyConfig {
    /// Email address passed to Slurm `--mail-user`.
    pub to: String,
    /// Lifecycle events passed to Slurm `--mail-type` (defaults to `[end, fail]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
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
    /// Send mail once per array task (a modifier; requires `slurm.array`).
    ArrayTasks,
    /// Use Slurm's `ALL` shorthand.
    All,
}

/// Runtime metrics collector supported by the job sampler.
#[derive(
    Debug,
    Clone,
    Copy,
    Deserialize,
    Serialize,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum MetricsCollector {
    /// Collect GPU telemetry through NVIDIA (`nvidia-smi`) or AMD (`amd-smi` / `rocm-smi`) tooling.
    Gpu,
    /// Collect Slurm step metrics through `sstat`.
    Slurm,
    /// Collect sampled host CPU utilization through `/proc/stat`.
    Cpu,
}

impl MetricsCollector {
    /// All supported runtime metrics collectors in canonical order.
    pub const ALL: &'static [Self] = &[Self::Gpu, Self::Slurm, Self::Cpu];

    /// Returns the canonical lowercase wire name written to `meta.json`,
    /// `coverage.jsonl`, and rendered sampler scripts.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gpu => "gpu",
            Self::Slurm => "slurm",
            Self::Cpu => "cpu",
        }
    }

    /// Parses a collector wire name (`"gpu"`, `"slurm"`, `"cpu"`), ignoring
    /// surrounding ASCII whitespace.
    #[must_use]
    pub fn from_wire_name(raw: &str) -> Option<Self> {
        match raw.trim() {
            "gpu" => Some(Self::Gpu),
            "slurm" => Some(Self::Slurm),
            "cpu" => Some(Self::Cpu),
            _ => None,
        }
    }

    /// Returns `true` for node-scoped collectors that emit per-node coverage
    /// telemetry (`gpu`, `cpu`), and `false` for allocation-scoped collectors
    /// queried centrally (`slurm`).
    #[must_use]
    pub const fn is_node_scoped(self) -> bool {
        match self {
            Self::Gpu | Self::Cpu => true,
            Self::Slurm => false,
        }
    }

    /// Returns the primary JSONL telemetry file produced by this collector.
    #[must_use]
    pub(crate) const fn metrics_file(self) -> MetricsFile {
        match self {
            Self::Gpu => MetricsFile::Gpu,
            Self::Slurm => MetricsFile::Slurm,
            Self::Cpu => MetricsFile::Cpu,
        }
    }

    /// Returns all JSONL telemetry files produced by this collector (primary
    /// stream plus any auxiliary per-collector stream such as GPU processes).
    #[must_use]
    pub(crate) const fn all_metrics_files(self) -> &'static [MetricsFile] {
        match self {
            Self::Gpu => &[MetricsFile::Gpu, MetricsFile::GpuProcesses],
            Self::Slurm => &[MetricsFile::Slurm],
            Self::Cpu => &[MetricsFile::Cpu],
        }
    }
}

/// Top-level `slurm.metrics` configuration.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    /// Whether runtime telemetry sampling is enabled (defaults to `true` when block is present).
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Sampling interval between consecutive telemetry probes (defaults to `5s`).
    #[serde(default)]
    pub interval: Option<SpecDuration>,
    /// Explicit list of collectors to run (`gpu`, `slurm`, `cpu`); empty uses allocation-aware defaults.
    #[serde(default)]
    pub collectors: Vec<MetricsCollector>,
}

impl MetricsConfig {
    pub(super) fn validate(&self) -> Result<()> {
        if matches!(self.interval.map(SpecDuration::as_seconds), Some(0)) {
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

/// Top-level `slurm.watchdog` configuration.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchdogConfig {
    /// Whether idle-resource watchdog advisories are enabled (defaults to `true` when block is present).
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Action taken when sustained idleness is detected (`warn` is currently supported).
    #[serde(default)]
    pub action: Option<WatchdogAction>,
    /// Initial startup grace period ignored before idleness detection begins.
    #[serde(default)]
    pub grace_period: Option<SpecDuration>,
    /// Per-GPU idleness threshold overrides.
    #[serde(default)]
    pub gpu: Option<WatchdogResourceConfig>,
    /// Per-CPU idleness threshold overrides.
    #[serde(default)]
    pub cpu: Option<WatchdogResourceConfig>,
}

/// Per-resource thresholds for the idle-resource watchdog.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchdogResourceConfig {
    /// Sustained window duration below the compute threshold before triggering an advisory.
    #[serde(default)]
    pub window: Option<SpecDuration>,
    /// Compute utilization percentage (`0..=100`) below which the resource is considered idle.
    #[serde(default)]
    pub compute_below_pct: Option<u32>,
    /// Resident memory percentage (`0..=100`) above which an idle resource is flagged as stalled/leaked.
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
        self.grace_period
            .map(SpecDuration::as_seconds)
            .unwrap_or(DEFAULT_WATCHDOG_GRACE_PERIOD_SECONDS)
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.action == Some(WatchdogAction::Cancel) {
            bail!(
                "slurm.watchdog.action=cancel is reserved for a future runtime-enforced watchdog; the current implementation supports only action: warn"
            );
        }
        if matches!(self.grace_period.map(SpecDuration::as_seconds), Some(0)) {
            bail!("slurm.watchdog.grace_period must be at least 1 second");
        }
        if let Some(gpu) = &self.gpu {
            gpu.validate("slurm.watchdog.gpu")?;
        }
        if let Some(cpu) = &self.cpu {
            cpu.validate("slurm.watchdog.cpu")?;
        }
        Ok(())
    }
}

impl WatchdogResourceConfig {
    fn validate(&self, field: &str) -> Result<()> {
        if matches!(self.window.map(SpecDuration::as_seconds), Some(0)) {
            bail!("{field}.window must be at least 1 second");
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
        if self.to.trim().is_empty() {
            bail!("slurm.notify.to must not be empty");
        }
        validate_sbatch_safe_string(Some(self.to.as_str()), "slurm.notify.to")?;
        if self.on.contains(&NotifyEvent::ArrayTasks) && !has_array {
            return Err(SpecError::ArrayTasksRequiresArray.into());
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        self.to = interpolate_string(&self.to, vars)?;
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

/// Default primary track name for `slurm.phases` entries that omit `track`.
pub const DEFAULT_PHASE_TRACK: &str = "main";

/// Resource whose idle state is expected during a declared phase.
#[derive(
    Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum PhaseIdleResource {
    /// GPU compute is expected to be idle during this phase (still measured as `declared_idle`).
    Gpu,
    /// Host CPU compute is expected to be idle during this phase.
    Cpu,
}

impl PhaseIdleResource {
    /// Returns the lowercase wire label for this resource.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gpu => "gpu",
            Self::Cpu => "cpu",
        }
    }
}

/// Service lifecycle transition for `type: service` phase triggers.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PhaseServiceEvent {
    /// Fires when the service launches.
    Started,
    /// Fires when the service's readiness probe passes.
    Healthy,
    /// Fires when the service exits.
    Exited,
}

impl PhaseServiceEvent {
    /// Returns the lowercase wire token used in rendered scripts.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Healthy => "healthy",
            Self::Exited => "exited",
        }
    }
}

/// Trigger condition entering or exiting a declared semantic phase.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum PhaseTriggerSpec {
    /// Fires when `service` reaches `on` (`started | healthy | exited`).
    Service {
        /// Service name in `services:`.
        service: String,
        /// Lifecycle transition to match.
        on: PhaseServiceEvent,
    },
    /// Fires when an application appends `{"phase":"<name>","event":"enter"|"exit"}`
    /// to `$HPC_COMPOSE_PHASE_FILE`.
    Marker {
        /// Optional service name restricting which service's marker file may trigger this phase.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
    },
    /// Fires when `service`'s log output matches a portable POSIX ERE pattern.
    Log {
        /// Service name whose log file is scanned incrementally.
        service: String,
        /// Portable POSIX ERE ∩ Rust regex pattern.
        pattern: String,
    },
}

impl PhaseTriggerSpec {
    /// Returns the referenced service name, if any.
    #[must_use]
    pub fn service_name(&self) -> Option<&str> {
        match self {
            Self::Service { service, .. } | Self::Log { service, .. } => Some(service.as_str()),
            Self::Marker { service } => service.as_deref(),
        }
    }

    fn validate(&self, field: &str) -> Result<()> {
        match self {
            Self::Service { service, .. } => {
                if service.trim().is_empty() {
                    bail!("{field}.service must not be empty");
                }
                validate_sbatch_safe_string(Some(service.as_str()), &format!("{field}.service"))?;
                Ok(())
            }
            Self::Marker { service } => {
                if let Some(svc) = service.as_deref() {
                    if svc.trim().is_empty() {
                        bail!("{field}.service must not be empty");
                    }
                    validate_sbatch_safe_string(Some(svc), &format!("{field}.service"))?;
                }
                Ok(())
            }
            Self::Log { service, pattern } => {
                if service.trim().is_empty() {
                    bail!("{field}.service must not be empty");
                }
                validate_sbatch_safe_string(Some(service.as_str()), &format!("{field}.service"))?;
                validate_portable_phase_ere(pattern, &format!("{field}.pattern"))?;
                Ok(())
            }
        }
    }

    fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        match self {
            Self::Service { service, .. } => {
                *service = interpolate_string(service, vars)?;
            }
            Self::Marker { service } => {
                interpolate_optional_string(service, vars)?;
            }
            Self::Log { service, .. } => {
                // Regex patterns are strictly literal and never submit-host
                // interpolated so `$` end-of-line anchors need no `$$` escape.
                *service = interpolate_string(service, vars)?;
            }
        }
        Ok(())
    }
}

/// Optional per-phase idle-watchdog threshold overrides (`gpu`, `cpu`).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PhaseWatchdogOverride {
    /// Per-phase GPU watchdog threshold override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<WatchdogResourceConfig>,
    /// Per-phase CPU watchdog threshold override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<WatchdogResourceConfig>,
}

impl PhaseWatchdogOverride {
    fn validate(&self, field: &str) -> Result<()> {
        if let Some(gpu) = &self.gpu {
            gpu.validate(&format!("{field}.gpu"))?;
        }
        if let Some(cpu) = &self.cpu {
            cpu.validate(&format!("{field}.cpu"))?;
        }
        Ok(())
    }
}

fn is_false_phase(value: &bool) -> bool {
    !*value
}

/// One declared semantic lifecycle phase under `slurm.phases`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PhaseSpec {
    /// Unique phase identifier (`[A-Za-z0-9_][A-Za-z0-9_-]{0,63}`).
    pub name: String,
    /// Optional concurrent phase track name (defaults to `"main"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track: Option<String>,
    /// Trigger condition that enters this phase.
    pub enter: PhaseTriggerSpec,
    /// Optional explicit trigger condition that exits this phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit: Option<PhaseTriggerSpec>,
    /// Optional minimum expected phase duration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<SpecDuration>,
    /// Optional target expected phase duration for progress estimation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<SpecDuration>,
    /// Optional duration threshold after which a stall warning is surfaced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after: Option<SpecDuration>,
    /// Resources expected to be idle during this phase (`gpu`, `cpu`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expect_idle: Vec<PhaseIdleResource>,
    /// Whether this phase may repeat multiple times in one run (e.g. per epoch).
    #[serde(default, skip_serializing_if = "is_false_phase")]
    pub repeat: bool,
    /// Expected number of occurrences when `repeat` is `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_count: Option<u32>,
    /// Optional per-phase idle-watchdog threshold overrides.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog: Option<PhaseWatchdogOverride>,
}

impl PhaseSpec {
    /// Returns the resolved track name (`"main"` when `track` is omitted).
    #[must_use]
    pub fn effective_track(&self) -> &str {
        self.track.as_deref().unwrap_or(DEFAULT_PHASE_TRACK)
    }

    /// Returns `min` in seconds, when configured.
    #[must_use]
    pub fn min_seconds(&self) -> Option<u64> {
        self.min.map(SpecDuration::as_seconds)
    }

    /// Returns `expect` in seconds, when configured.
    #[must_use]
    pub fn expect_seconds(&self) -> Option<u64> {
        self.expect.map(SpecDuration::as_seconds)
    }

    /// Returns `warn_after` in seconds, when configured.
    #[must_use]
    pub fn warn_after_seconds(&self) -> Option<u64> {
        self.warn_after.map(SpecDuration::as_seconds)
    }

    /// Returns `true` when either `enter` or `exit` uses a `type: log` trigger.
    #[must_use]
    pub fn uses_log_trigger(&self) -> bool {
        matches!(self.enter, PhaseTriggerSpec::Log { .. })
            || matches!(self.exit, Some(PhaseTriggerSpec::Log { .. }))
    }

    /// Returns `true` when either `enter` or `exit` uses a `type: marker` trigger.
    #[must_use]
    pub fn uses_marker_trigger(&self) -> bool {
        matches!(self.enter, PhaseTriggerSpec::Marker { .. })
            || matches!(self.exit, Some(PhaseTriggerSpec::Marker { .. }))
    }

    fn validate(&self, index: usize) -> Result<()> {
        let field = format!("slurm.phases[{index}]");
        validate_phase_identifier(&self.name, &format!("{field}.name"))?;
        if let Some(track) = self.track.as_deref() {
            validate_phase_identifier(track, &format!("{field}.track"))?;
        }
        self.enter.validate(&format!("{field}.enter"))?;
        if let Some(exit) = &self.exit {
            exit.validate(&format!("{field}.exit"))?;
        }
        let min_seconds = self.min_seconds();
        let expect_seconds = self.expect_seconds();
        let warn_after_seconds = self.warn_after_seconds();
        if matches!(min_seconds, Some(0)) {
            bail!("{field}.min must be at least 1 second");
        }
        if matches!(expect_seconds, Some(0)) {
            bail!("{field}.expect must be at least 1 second");
        }
        if matches!(warn_after_seconds, Some(0)) {
            bail!("{field}.warn_after must be at least 1 second");
        }
        if let (Some(min_s), Some(exp_s)) = (min_seconds, expect_seconds)
            && min_s > exp_s
        {
            bail!("{field} has min ({min_s}s) > expect ({exp_s}s); min must not exceed expect");
        }
        if let (Some(exp_s), Some(warn_s)) = (expect_seconds, warn_after_seconds)
            && exp_s > warn_s
        {
            bail!(
                "{field} has expect ({exp_s}s) > warn_after ({warn_s}s); expect must not exceed warn_after"
            );
        }
        if let (Some(min_s), Some(warn_s)) = (min_seconds, warn_after_seconds)
            && min_s > warn_s
        {
            bail!(
                "{field} has min ({min_s}s) > warn_after ({warn_s}s); min must not exceed warn_after"
            );
        }
        if let Some(count) = self.expect_count {
            if count == 0 {
                bail!("{field}.expect_count must be at least 1");
            }
            if !self.repeat {
                bail!(
                    "{field}.expect_count requires repeat: true on phase '{}'",
                    self.name
                );
            }
        }
        let mut seen_idle = BTreeSet::new();
        for resource in &self.expect_idle {
            if !seen_idle.insert(*resource) {
                bail!(
                    "{field}.expect_idle contains duplicate resource '{}'",
                    resource.as_str()
                );
            }
        }
        if let Some(watchdog) = &self.watchdog {
            watchdog.validate(&format!("{field}.watchdog"))?;
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        self.name = interpolate_string(&self.name, vars)?;
        interpolate_optional_string(&mut self.track, vars)?;
        self.enter.interpolate(vars)?;
        if let Some(exit) = &mut self.exit {
            exit.interpolate(vars)?;
        }
        Ok(())
    }
}

pub(super) fn validate_phases(phases: &[PhaseSpec]) -> Result<()> {
    let mut seen_names = BTreeSet::new();
    for (index, phase) in phases.iter().enumerate() {
        phase.validate(index)?;
        if !seen_names.insert(phase.name.as_str()) {
            bail!(
                "slurm.phases contains duplicate phase name '{}'",
                phase.name
            );
        }
    }
    Ok(())
}

/// Maximum number of declared `slurm.extract` log-metric rules per compose file.
const MAX_EXTRACT_RULES: usize = 32;
/// Maximum byte length of a single `slurm.extract[*].pattern` regex.
const MAX_EXTRACT_PATTERN_LEN: usize = 512;

/// Optimization polarity for an extracted application metric.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MetricDirection {
    /// Smaller values indicate better application progress (e.g., training loss, latency).
    LowerIsBetter,
    /// Larger values indicate better application progress (e.g., accuracy, tokens/s).
    HigherIsBetter,
}

impl MetricDirection {
    /// Returns the lowercase wire label for this metric direction.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LowerIsBetter => "lower_is_better",
            Self::HigherIsBetter => "higher_is_better",
        }
    }
}

/// Declarative read-side application-metric log parser under `slurm.extract`.
///
/// Patterns are evaluated in Rust's linear-time `regex` engine against the
/// service's log file. Capture the numeric value with a named group
/// `(?P<value>...)` (or the first capture group), and optionally `(?P<step>...)`
/// and/or `(?P<ts>...)`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtractRuleSpec {
    /// Metric identifier (e.g., `train_loss`, `tokens_per_sec`, `eval_acc`).
    pub name: String,
    /// Service name in `services:` whose log file is scanned.
    pub service: String,
    /// Rust regular expression capturing the numeric value (`(?P<value>...)` or group 1).
    pub pattern: String,
    /// Optional display unit (e.g., `tok/s`, `ms`, `%`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// Optional optimization polarity (`lower_is_better` or `higher_is_better`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<MetricDirection>,
}

impl ExtractRuleSpec {
    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        // Regex patterns are strictly literal and never submit-host
        // interpolated so `$` end-of-line anchors need no `$$` escape.
        self.service = interpolate_string(&self.service, vars)?;
        interpolate_optional_string(&mut self.unit, vars)?;
        Ok(())
    }
}

/// Resolves the capture group index used to extract the numeric metric value:
/// prefers named `(?P<value>...)`, otherwise falls back to the first unnamed
/// capture group (so named metadata groups like `(?P<step>...)` or `(?P<ts>...)`
/// are never mistaken for the metric value).
#[must_use]
pub(crate) fn extract_value_capture_index(compiled: &regex::Regex) -> Option<usize> {
    if let Some((idx, _)) = compiled
        .capture_names()
        .enumerate()
        .skip(1)
        .find(|(_, name)| *name == Some("value"))
    {
        return Some(idx);
    }
    compiled
        .capture_names()
        .enumerate()
        .skip(1)
        .find(|(_, name)| name.is_none())
        .map(|(idx, _)| idx)
}

pub(super) fn validate_extract_rules(rules: &[ExtractRuleSpec]) -> Result<()> {
    if rules.len() > MAX_EXTRACT_RULES {
        bail!(
            "slurm.extract defines {} rules; at most {MAX_EXTRACT_RULES} are supported",
            rules.len()
        );
    }
    let mut seen_names = BTreeSet::new();
    for (index, rule) in rules.iter().enumerate() {
        let field = format!("slurm.extract[{index}]");
        validate_phase_identifier(&rule.name, &format!("{field}.name"))?;
        if !seen_names.insert(rule.name.as_str()) {
            bail!(
                "{field}.name: duplicate extract metric name '{}'",
                rule.name
            );
        }
        if rule.service.trim().is_empty() {
            bail!("{field}.service must not be empty");
        }
        if rule.pattern.trim().is_empty() {
            bail!("{field}.pattern must not be empty");
        }
        if rule.pattern.len() > MAX_EXTRACT_PATTERN_LEN {
            bail!("{field}.pattern exceeds maximum length of {MAX_EXTRACT_PATTERN_LEN} bytes");
        }
        let compiled = regex::RegexBuilder::new(&rule.pattern)
            .size_limit(64 * 1024)
            .dfa_size_limit(64 * 1024)
            .build()
            .map_err(|err| anyhow::anyhow!("{field}.pattern is not a valid regex: {err}"))?;
        if extract_value_capture_index(&compiled).is_none() {
            bail!(
                "{field}.pattern must define a named '(?P<value>...)' group or at least one unnamed capture group '(...)'"
            );
        }
        if let Some(unit) = &rule.unit
            && (unit.chars().count() > 32 || unit.chars().any(char::is_control))
        {
            bail!("{field}.unit must be at most 32 printable characters");
        }
    }
    Ok(())
}

#[cfg(test)]
mod phase_tests {
    use super::*;

    fn base_phase(name: &str) -> PhaseSpec {
        PhaseSpec {
            name: name.to_string(),
            track: None,
            enter: PhaseTriggerSpec::Marker { service: None },
            exit: None,
            expect_idle: Vec::new(),
            expect: None,
            warn_after: None,
            min: None,
            repeat: false,
            expect_count: None,
            watchdog: None,
        }
    }

    #[test]
    fn validate_phases_rejects_invalid_thresholds_duplicates_and_triggers() {
        // Duplicate phase names.
        let err = validate_phases(&[base_phase("eval"), base_phase("eval")]).unwrap_err();
        assert!(err.to_string().contains("duplicate phase name"));

        // expect_count without repeat.
        let mut p = base_phase("step");
        p.expect_count = Some(3);
        assert!(validate_phases(&[p]).is_err());

        // min > expect and expect > warn_after.
        let mut p = base_phase("step");
        p.min = Some(SpecDuration(60));
        p.expect = Some(SpecDuration(30));
        assert!(validate_phases(&[p]).is_err());

        let mut p = base_phase("step");
        p.expect = Some(SpecDuration(120));
        p.warn_after = Some(SpecDuration(60));
        assert!(validate_phases(&[p]).is_err());

        // Duplicate expect_idle resource.
        let mut p = base_phase("step");
        p.expect_idle = vec![PhaseIdleResource::Gpu, PhaseIdleResource::Gpu];
        assert!(validate_phases(&[p]).is_err());

        // Empty log service / non-portable ERE pattern.
        let mut p = base_phase("step");
        p.enter = PhaseTriggerSpec::Log {
            service: " ".to_string(),
            pattern: "ok".to_string(),
        };
        assert!(validate_phases(&[p]).is_err());

        let mut p = base_phase("step");
        p.enter = PhaseTriggerSpec::Log {
            service: "app".to_string(),
            pattern: r"\d+".to_string(),
        };
        assert!(validate_phases(&[p]).is_err());

        // Invalid watchdog override threshold rejected.
        let mut p = base_phase("step");
        p.watchdog = Some(PhaseWatchdogOverride {
            gpu: Some(WatchdogResourceConfig {
                window: Some(SpecDuration(0)),
                compute_below_pct: None,
                memory_resident_above_pct: None,
            }),
            cpu: None,
        });
        assert!(validate_phases(&[p]).is_err());
    }

    #[test]
    fn validate_extract_rules_enforces_unique_names_and_capture_groups() {
        let valid = ExtractRuleSpec {
            name: "train_loss".to_string(),
            service: "trainer".to_string(),
            pattern: r"step=(?P<step>\d+).*loss=(?P<value>[0-9.eE+-]+)".to_string(),
            unit: None,
            direction: Some(MetricDirection::LowerIsBetter),
        };
        assert!(validate_extract_rules(std::slice::from_ref(&valid)).is_ok());

        let positional = ExtractRuleSpec {
            name: "throughput".to_string(),
            service: "trainer".to_string(),
            pattern: r"([0-9.]+)\s+tok/s".to_string(),
            unit: Some("tok/s".to_string()),
            direction: Some(MetricDirection::HigherIsBetter),
        };
        assert!(validate_extract_rules(&[valid.clone(), positional]).is_ok());

        let err = validate_extract_rules(&[valid.clone(), valid.clone()]).unwrap_err();
        assert!(err.to_string().contains("duplicate extract metric name"));

        let mut no_cap = valid.clone();
        no_cap.pattern = r"loss=[0-9.]+".to_string();
        assert!(validate_extract_rules(&[no_cap]).is_err());

        // A pattern with only named metadata groups (`step`/`ts`) and no `value`
        // or unnamed group must be rejected rather than capturing `step` as value.
        let mut only_step = valid.clone();
        only_step.pattern = r"step=(?P<step>\d+)\s+loss=[0-9.]+".to_string();
        assert!(validate_extract_rules(&[only_step]).is_err());

        // Named `step` followed by an unnamed positional capture binds group 2, not `step`.
        let step_then_unnamed = ExtractRuleSpec {
            name: "step_loss".to_string(),
            service: "trainer".to_string(),
            pattern: r"step=(?P<step>\d+)\s+loss=([0-9.]+)".to_string(),
            unit: None,
            direction: None,
        };
        assert!(validate_extract_rules(std::slice::from_ref(&step_then_unnamed)).is_ok());
        let re = regex::Regex::new(&step_then_unnamed.pattern).unwrap();
        assert_eq!(extract_value_capture_index(&re), Some(2));

        let mut bad_re = valid;
        bad_re.pattern = r"loss=([0-9+".to_string();
        assert!(validate_extract_rules(&[bad_re]).is_err());
    }

    #[test]
    fn metrics_collector_wire_names_scopes_and_files_roundtrip_exhaustively() {
        for &collector in MetricsCollector::ALL {
            let wire = collector.as_str();
            assert_eq!(MetricsCollector::from_wire_name(wire), Some(collector));
            assert_eq!(
                MetricsCollector::from_wire_name(&format!("  {wire}  ")),
                Some(collector)
            );
            assert!(
                collector
                    .all_metrics_files()
                    .contains(&collector.metrics_file()),
                "all_metrics_files must include primary metrics_file for {wire}"
            );
        }
        assert!(MetricsCollector::Gpu.is_node_scoped());
        assert!(MetricsCollector::Cpu.is_node_scoped());
        assert!(!MetricsCollector::Slurm.is_node_scoped());
        assert_eq!(MetricsCollector::Gpu.metrics_file(), MetricsFile::Gpu);
        assert_eq!(
            MetricsCollector::Gpu.all_metrics_files(),
            &[MetricsFile::Gpu, MetricsFile::GpuProcesses]
        );
        assert_eq!(MetricsCollector::Slurm.metrics_file(), MetricsFile::Slurm);
        assert_eq!(MetricsCollector::Cpu.metrics_file(), MetricsFile::Cpu);
        assert_eq!(MetricsCollector::from_wire_name("unknown"), None);
        assert_eq!(MetricsCollector::from_wire_name(""), None);
    }
}
