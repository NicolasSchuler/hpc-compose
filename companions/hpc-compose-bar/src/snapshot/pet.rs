//! Telemetry- and phase-reactive companion pet state derivation.

use serde::{Deserialize, Serialize};

use super::{BarSnapshot, Collector, JobCardSnapshot, VisualAttention};

/// Minimum telemetry uptime percentage before the pet treats an active job as alerting.
const PET_ALERT_MIN_UPTIME_PCT: f64 = 50.0;
/// Minimum power or VRAM fraction of limit at which the pet enters `Sweating`.
const PET_SWEATING_LIMIT_RATIO: f64 = 0.90;
/// Minimum live GPU utilization percentage at which the pet enters `Sprinting`.
const PET_SPRINTING_MIN_GPU_UTIL_PCT: f64 = 75.0;

/// Telemetry- and phase-reactive companion pet state derived deterministically
/// from a [`BarSnapshot`] (mirrored 1:1 by `PetState` in macOS Swift
/// `HpcComposeBarCore`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Default)]
#[serde(rename_all = "snake_case")]
pub enum PetState {
    /// Fleet idle with no active or unacknowledged jobs.
    #[default]
    Sleeping,
    /// Queued, starting, or loading model weights/dependencies.
    Loading,
    /// Active jobs running at moderate load.
    Working,
    /// Active GPU workload running at high utilization (`>= 75%`).
    Sprinting,
    /// Active job approaching power or VRAM limits (`>= 90%`).
    Sweating,
    /// Active job triggering an idle-resource watchdog warning.
    Dozing,
    /// Fleet idle except for unseen clean completions.
    Celebrating,
    /// Fleet has an active alert, failure, or degraded telemetry coverage.
    Alert,
}

impl PetState {
    /// All eight reactive [`PetState`] variants in canonical order.
    pub const ALL: [Self; 8] = [
        Self::Sleeping,
        Self::Loading,
        Self::Working,
        Self::Sprinting,
        Self::Sweating,
        Self::Dozing,
        Self::Celebrating,
        Self::Alert,
    ];

    /// Stable snake-case identifier matching Swift `PetState`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sleeping => "sleeping",
            Self::Loading => "loading",
            Self::Working => "working",
            Self::Sprinting => "sprinting",
            Self::Sweating => "sweating",
            Self::Dozing => "dozing",
            Self::Celebrating => "celebrating",
            Self::Alert => "alert",
        }
    }

    /// Short human-readable status note for tray tooltips and accessibility.
    #[must_use]
    pub const fn status_note(self) -> &'static str {
        match self {
            Self::Sleeping => "sleeping (idle)",
            Self::Loading => "loading (startup / model load)",
            Self::Working => "working (running)",
            Self::Sprinting => "sprinting (high GPU compute)",
            Self::Sweating => "sweating (near power or VRAM limit)",
            Self::Dozing => "dozing (idle GPU watchdog)",
            Self::Celebrating => "celebrating (completed)",
            Self::Alert => "alert (needs attention)",
        }
    }
}

pub(super) fn job_is_idle_watchdog_warning(job: &JobCardSnapshot) -> bool {
    if job.terminal {
        return false;
    }
    if job.reason_kinds.iter().any(|k| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "undeclared_idle" | "gpu_idle" | "idle_watchdog" | "idle_gpu"
        )
    }) {
        return true;
    }
    if let Some(tel) = &job.telemetry
        && tel.pattern_findings.iter().any(|f| {
            matches!(
                f.id.to_ascii_lowercase().as_str(),
                "undeclared_idle" | "gpu_idle" | "idle_watchdog" | "sustained_idle"
            )
        })
    {
        return true;
    }
    job.reasons.iter().any(|r| {
        let lower = r.to_ascii_lowercase();
        lower.contains("undeclared idle")
            || lower.contains("idle watchdog")
            || lower.contains("gpu idle")
    })
}

pub(super) fn job_is_alert(job: &JobCardSnapshot) -> bool {
    let unseen = !job.terminal || !job.seen;
    if unseen && job.attention == VisualAttention::ActionRequired {
        return true;
    }
    if job.terminal && !job.seen && job.ended_in_failure() {
        return true;
    }
    if !job.terminal
        && job.attention == VisualAttention::Degraded
        && !job_is_idle_watchdog_warning(job)
    {
        return true;
    }
    if !job.terminal
        && job
            .telemetry
            .as_ref()
            .and_then(|t| t.telemetry_uptime_pct)
            .is_some_and(|uptime| uptime < PET_ALERT_MIN_UPTIME_PCT)
    {
        return true;
    }
    false
}

pub(super) fn job_is_sweating(job: &JobCardSnapshot, now_unix: u64) -> bool {
    if job.terminal {
        return false;
    }
    let Some(tel) = &job.telemetry else {
        return false;
    };
    if tel.is_reading_stale(Collector::Gpu, now_unix) {
        return false;
    }
    if let (Some(power), Some(limit)) = (tel.power_w, tel.power_limit_w)
        && limit > 0.0
        && power / limit >= PET_SWEATING_LIMIT_RATIO
    {
        return true;
    }
    if let (Some(used), Some(total)) = (tel.vram_used_gib, tel.vram_total_gib)
        && total > 0.0
        && used / total >= PET_SWEATING_LIMIT_RATIO
    {
        return true;
    }
    tel.pattern_findings.iter().any(|f| {
        let id = f.id.to_ascii_lowercase();
        id.contains("thermal")
            || id.contains("power_cap")
            || id.contains("power_throttle")
            || id.contains("vram_pressure")
    })
}

pub(super) fn job_is_loading(job: &JobCardSnapshot) -> bool {
    if job.terminal {
        return false;
    }
    if job.is_queued() {
        return true;
    }
    if let Some(phase) = &job.active_phase {
        let lower = phase.to_ascii_lowercase();
        if [
            "load", "startup", "init", "stage", "staging", "warmup", "warm_up", "boot", "download",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
        {
            return true;
        }
    }
    if job.reason_kinds.iter().any(|k| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "expect_idle" | "declared_idle" | "starting"
        )
    }) {
        return true;
    }
    !job.services.is_empty() && job.services.iter().any(|s| !s.is_settled())
}

pub(super) fn job_is_sprinting(job: &JobCardSnapshot, now_unix: u64) -> bool {
    if job.terminal {
        return false;
    }
    let gpu_util = job
        .telemetry
        .as_ref()
        .and_then(|t| {
            if t.is_reading_stale(Collector::Gpu, now_unix) {
                None
            } else {
                t.gpu_util_pct
            }
        })
        .or(job.gpu_util_pct);
    gpu_util.is_some_and(|pct| pct >= PET_SPRINTING_MIN_GPU_UTIL_PCT)
}

/// Derives the single fleet-level [`PetState`] deterministically from
/// `snapshot` at `now_unix` using the fixed priority order:
/// `Alert > Dozing > Sweating > Loading > Sprinting > Working > Celebrating > Sleeping`.
#[must_use]
pub fn derive_pet_state(snapshot: &BarSnapshot, now_unix: u64) -> PetState {
    if snapshot.worst_attention == VisualAttention::ActionRequired
        || snapshot.jobs.iter().any(job_is_alert)
    {
        return PetState::Alert;
    }
    let active: Vec<&JobCardSnapshot> = snapshot.jobs.iter().filter(|j| !j.terminal).collect();
    if active.iter().any(|j| job_is_idle_watchdog_warning(j)) {
        return PetState::Dozing;
    }
    if active.iter().any(|j| job_is_sweating(j, now_unix)) {
        return PetState::Sweating;
    }
    if active.iter().any(|j| job_is_loading(j)) {
        return PetState::Loading;
    }
    if active.iter().any(|j| job_is_sprinting(j, now_unix)) {
        return PetState::Sprinting;
    }
    if !active.is_empty() {
        return PetState::Working;
    }
    if snapshot.worst_attention == VisualAttention::Completed {
        return PetState::Celebrating;
    }
    PetState::Sleeping
}
