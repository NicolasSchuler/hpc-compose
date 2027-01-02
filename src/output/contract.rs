//! Stable JSON output contract for `--format json` command output.
//!
//! Every command that emits `--format json` serializes a dedicated output DTO
//! that carries a top-level `schema_version`. These DTOs decouple the JSON
//! contract consumed by scripts from the internal and persisted structs used for
//! domain logic and on-disk state, so an internal field rename can no longer
//! silently break the JSON surface.
//!
//! Most leaks use a **flatten envelope** ([`flatten_envelope!`]): the envelope
//! prepends `schema_version` and `#[serde(flatten)]`s the report, so existing
//! fields keep their exact bytes (guarded by
//! [`tests::clean_output_only_prepends_schema_version`]). A few commands emit a
//! bare JSON array or a record that already carries its own version
//! (`cache list`, `metrics-probe`);
//! those stay byte-unchanged and only register a published schema — wrapping
//! them would be a breaking, non-additive shape change.
//!
//! The generated JSON Schemas are checked in under `schema/outputs/` and served
//! by `hpc-compose schema --output <command>`. The `bless_output_schemas` test
//! regenerates them and `checked_in_output_schemas_are_current` fails on drift
//! (mirroring the manpage generate/check pattern), which doubles as the
//! field-set pin: adding, removing, or renaming a field changes the generated
//! schema and forces a deliberate re-bless.

use schemars::JsonSchema;
use serde::Serialize;

use hpc_compose::cache::CacheEntryManifest;
use hpc_compose::diagnostics::{GroupedReport, Notice};
use hpc_compose::job::{
    ArtifactExportReport, ArtifactVerifyReport, CleanupReport, FreshnessLevel, JobDiffReport,
    JobEventsReport, JobInventoryEntry, JobInventoryScan, JobMatrixReport, JobTrendsReport,
    MetricsProbeReport, PsSnapshot, RunBundleExportReport, RunBundleVerifyReport, SpecDiffReport,
    StatsSnapshot, StatusSnapshot,
};
use hpc_compose::prepare::PrepareSummary;
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::spec::EffectiveComposeConfig;

// Layer-0 canonical schema version and Layer-1 topic DTOs imported directly
// from sibling submodules (never through the `output/mod.rs` facade).
use super::cache::{CacheInspectReport, CachePruneReport, CacheSignReport};
use super::common::OUTPUT_SCHEMA_VERSION;
use super::doctor::{
    ClusterReportJsonOutput, FabricSmokeJsonOutput, MpiSmokeJsonOutput, PhasesDoctorOutput,
    ReadinessDoctorOutput,
};
use super::inspect::{
    DependencyGraphOutput, InterpolationVarsOutput, RenderOutput, ValidateOutput,
};
pub(crate) use super::remote::{
    RemoteLoginOutput, RemoteLogoutEntry, RemoteLogoutOutput, RemoteSessionStatusEntry,
    RemoteStatusOutput,
};
use super::runtime::{
    DebugReport, NotebookConnectionOutput, NotebookDryRunOutput, PullOutput, ReachOutput,
    SmokeTestOutput,
};
use super::spec::{ContextOutput, ExplainOutput, LintOutput, PlanOutput};
use super::stats::StatsJsonlRecord;
use super::submit::{CancelOutput, SubmitOutput};
use super::workspace::{
    WorkspaceAllocateOutput, WorkspaceExtendOutput, WorkspaceReleaseOutput, WorkspaceStatusOutput,
};

/// Defines a flatten-envelope output DTO: a named `$name` struct that prepends a
/// top-level `schema_version` and `#[serde(flatten)]`s `$inner`. The flatten is
/// byte-identical to the bare `$inner` except for the inserted `schema_version`
/// line, so existing consumers keep their exact field bytes.
macro_rules! flatten_envelope {
    ($(#[$meta:meta])* $name:ident, $inner:ty) => {
        $(#[$meta])*
        #[derive(Debug, Serialize, JsonSchema)]
        pub(crate) struct $name {
            pub(crate) schema_version: u32,
            #[serde(flatten)]
            pub(crate) inner: $inner,
        }

        impl $name {
            pub(crate) fn new(inner: $inner) -> Self {
                Self {
                    schema_version: OUTPUT_SCHEMA_VERSION,
                    inner,
                }
            }
        }
    };
}

/// Per-profile remote query outcome included in `jobs list --all-profiles`.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub(crate) struct RemoteProfileJobsEntry {
    pub(crate) profile: String,
    pub(crate) login_host: String,
    pub(crate) status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reason_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) freshness: Option<FreshnessLevel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) jobs: Vec<JobInventoryEntry>,
}

/// `jobs list` / `ls` tracked-job inventory (`--format json`).
#[derive(Debug, Serialize, JsonSchema)]
pub(crate) struct JobListOutput {
    pub(crate) schema_version: u32,
    #[serde(flatten)]
    pub(crate) inner: JobInventoryScan,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) profile_results: Vec<RemoteProfileJobsEntry>,
}

impl JobListOutput {
    pub(crate) fn new(inner: JobInventoryScan) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            inner,
            profile_results: Vec::new(),
        }
    }

    pub(crate) fn with_profiles(
        inner: JobInventoryScan,
        profile_results: Vec<RemoteProfileJobsEntry>,
    ) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            inner,
            profile_results,
        }
    }
}

/// `restart` service restart output (`--format json`).
#[derive(Debug, Serialize, JsonSchema)]
pub(crate) struct RestartOutput {
    pub(crate) schema_version: u32,
    pub(crate) job_id: String,
    pub(crate) request_id: String,
    pub(crate) services: Vec<String>,
    pub(crate) request_path: std::path::PathBuf,
    pub(crate) waited: bool,
    pub(crate) acknowledged: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ack_path: Option<std::path::PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) restarted_at: Option<u64>,
}

/// `jobs export` / `jobs export --verify` JSON output (`--format json`).
#[derive(Debug, Serialize, JsonSchema)]
pub(crate) struct JobsExportOutput {
    pub(crate) schema_version: u32,
    pub(crate) mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) export: Option<RunBundleExportReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) verify: Option<RunBundleVerifyReport>,
}

impl JobsExportOutput {
    pub(crate) fn exported(report: RunBundleExportReport) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            mode: "export".to_string(),
            export: Some(report),
            verify: None,
        }
    }

    pub(crate) fn verified(report: RunBundleVerifyReport) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            mode: "verify".to_string(),
            export: None,
            verify: Some(report),
        }
    }
}
flatten_envelope!(
    /// `events` append-only supervisor lifecycle event stream (`--format json`).
    EventsOutput,
    JobEventsReport
);

flatten_envelope!(
    /// `status` combined tracked-job status (`--format json`).
    StatusOutput,
    StatusSnapshot
);
flatten_envelope!(
    /// `ps` per-service snapshot (`--format json`).
    PsOutput,
    PsSnapshot
);
/// Qualitative sampling-adequacy tier emitted in `stats --format json`.
#[derive(Debug, Clone, Copy, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SamplingAdequacyTierOutput {
    /// Sampling cadence is dense relative to run duration and load swings.
    Good,
    /// Sampling is too coarse for a short or bursty run; short bursts can be
    /// missed and integrated energy/idle totals may drift substantially.
    Coarse,
    /// No telemetry samples were recorded for the run.
    Insufficient,
}

/// Sampling-adequacy assessment included in `stats --format json` when
/// run-level telemetry is summarized.
#[derive(Debug, Clone, Serialize, JsonSchema, PartialEq, Eq)]
pub(crate) struct SamplingAdequacyOutput {
    /// Qualitative adequacy tier (`"good"`, `"coarse"`, or `"insufficient"`).
    pub(crate) tier: SamplingAdequacyTierOutput,
    /// Distinct primary telemetry sample timestamps recorded (minimum per-node
    /// distinct timestamp count on multi-node allocations).
    pub(crate) sample_count: usize,
    /// Configured nominal telemetry sampling interval in seconds.
    pub(crate) interval_seconds: u64,
    /// True when `sample_count < 11` or `interval_seconds / wall_seconds >= 0.15`.
    pub(crate) too_few_samples: bool,
    /// True when repeated sharp utilization reversals indicate burst aliasing
    /// against a multi-second sampling interval.
    pub(crate) rapid_burst_aliasing: bool,
    /// Human-readable guidance when sampling is coarse or insufficient; omitted
    /// when `tier` is `"good"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) warning: Option<String>,
}

impl From<&crate::insight::run_telemetry::SamplingAdequacy> for SamplingAdequacyOutput {
    fn from(value: &crate::insight::run_telemetry::SamplingAdequacy) -> Self {
        Self {
            tier: match value.tier {
                crate::insight::run_telemetry::SamplingAdequacyTier::Good => {
                    SamplingAdequacyTierOutput::Good
                }
                crate::insight::run_telemetry::SamplingAdequacyTier::Coarse => {
                    SamplingAdequacyTierOutput::Coarse
                }
                crate::insight::run_telemetry::SamplingAdequacyTier::Insufficient => {
                    SamplingAdequacyTierOutput::Insufficient
                }
            },
            sample_count: value.sample_count,
            interval_seconds: value.interval_seconds,
            too_few_samples: value.too_few_samples,
            rapid_burst_aliasing: value.rapid_burst_aliasing,
            warning: value.warning.clone(),
        }
    }
}

/// `stats` metrics and scheduler view (`--format json`).
#[derive(Debug, Serialize, JsonSchema)]
pub(crate) struct StatsOutput {
    pub(crate) schema_version: u32,
    #[serde(flatten)]
    pub(crate) inner: StatsSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sampling_adequacy: Option<SamplingAdequacyOutput>,
}

impl StatsOutput {
    pub(crate) fn new(inner: StatsSnapshot) -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            inner,
            sampling_adequacy: None,
        }
    }

    pub(crate) fn with_sampling_adequacy(
        mut self,
        sampling_adequacy: Option<SamplingAdequacyOutput>,
    ) -> Self {
        self.sampling_adequacy = sampling_adequacy;
        self
    }
}
/// Payload inside `artifacts --format json` (keeps export output byte-identical
/// while supporting additive `artifacts --verify --format json`).
#[derive(Debug, Serialize, JsonSchema)]
#[serde(untagged)]
pub(crate) enum ArtifactsPayload {
    Export(Box<ArtifactExportReport>),
    Verify(ArtifactVerifyReport),
}

flatten_envelope!(
    /// `artifacts` export or verify report (`--format json`).
    ArtifactsOutput,
    ArtifactsPayload
);

impl ArtifactsOutput {
    pub(crate) fn exported(report: ArtifactExportReport) -> Self {
        Self::new(ArtifactsPayload::Export(Box::new(report)))
    }

    pub(crate) fn verified(report: ArtifactVerifyReport) -> Self {
        Self::new(ArtifactsPayload::Verify(report))
    }
}
flatten_envelope!(
    /// `diff` two-run comparison (`--format json`).
    DiffOutput,
    JobDiffReport
);
flatten_envelope!(
    /// `diff --matrix` N-way comparison (`--format json`).
    DiffMatrixOutput,
    JobMatrixReport
);
flatten_envelope!(
    /// `diff --against-spec` current-spec-vs-snapshot comparison (`--format json`).
    DiffSpecOutput,
    SpecDiffReport
);
flatten_envelope!(
    /// `clean` / `gc` tracked-job cleanup report (`--format json`).
    CleanOutput,
    CleanupReport
);
flatten_envelope!(
    /// `spec prepare` image-preparation summary (`--format json`).
    PrepareOutput,
    PrepareSummary
);
flatten_envelope!(
    /// `spec preflight` grouped readiness report (`--format json`).
    PreflightOutput,
    GroupedReport
);
/// High-level state reported by `hpc-compose prompt --format json`.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PromptStateKind {
    Idle,
    Queued,
    Running,
    NeedsAction,
    Degraded,
    Failed,
    Completed,
    AuthRequired,
}

/// Read-only local shell-prompt payload (`hpc-compose prompt --format json`).
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub(crate) struct PromptOutput {
    pub(crate) schema_version: u32,
    pub(crate) active: bool,
    pub(crate) state: PromptStateKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) job_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cluster: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) scheduler_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) gpu_util_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cpu_util_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) elapsed_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) active_phase: Option<String>,
    #[serde(default)]
    pub(crate) extra_jobs: usize,
    #[serde(default)]
    pub(crate) stale: bool,
    #[serde(default)]
    pub(crate) failed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) freshness: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) age_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rendered: Option<String>,
}

impl PromptOutput {
    pub(crate) fn idle() -> Self {
        Self {
            schema_version: OUTPUT_SCHEMA_VERSION,
            active: false,
            state: PromptStateKind::Idle,
            source: None,
            job_id: None,
            display_name: None,
            cluster: None,
            scheduler_state: None,
            gpu_util_pct: None,
            cpu_util_pct: None,
            elapsed_seconds: None,
            active_phase: None,
            extra_jobs: 0,
            stale: false,
            failed: false,
            freshness: None,
            age_seconds: None,
            rendered: None,
        }
    }
}

flatten_envelope!(
    /// `jobs trends` local experiment trend ledger (`--format json`).
    JobTrendsOutput,
    JobTrendsReport
);

flatten_envelope!(
    /// `doctor` grouped environment diagnostics (`--format json`).
    DoctorOutput,
    GroupedReport
);

/// The registry of `--format json` output schemas. Each entry maps a schema stem
/// (the CLI command path joined by `-`) to the type whose JSON Schema is checked
/// in and served by the `schema` subcommand. Envelope commands map to their DTO;
/// the bare-payload commands map to their raw serialized type so the schema is
/// still published and pinned. Adding a `--format json` command without
/// registering it here fails [`tests::registry_covers_known_commands`].
macro_rules! output_schemas {
    ($($command:literal => $ty:ty),+ $(,)?) => {
        /// Schema stems that have a registered output schema.
        pub(crate) fn output_schema_commands() -> Vec<&'static str> {
            vec![$($command),+]
        }

        /// Returns the JSON Schema for one command's `--format json` output, or
        /// `None` when the command has no registered output schema.
        pub(crate) fn output_schema_json(command: &str) -> Option<String> {
            match command {
                $($command => Some(schema_string::<$ty>($command)),)+
                _ => None,
            }
        }
    };
}

output_schemas! {
    "jobs-list" => JobListOutput,
    "jobs-export" => JobsExportOutput,
    "jobs-trends" => JobTrendsOutput,
    "status" => StatusOutput,
    "ps" => PsOutput,
    "stats" => StatsOutput,
    "stats-jsonl" => StatsJsonlRecord<'static>,
    "artifacts" => ArtifactsOutput,
    "diff" => DiffOutput,
    "diff-matrix" => DiffMatrixOutput,
    "diff-spec" => DiffSpecOutput,
    "clean" => CleanOutput,
    "prepare" => PrepareOutput,
    "preflight" => PreflightOutput,
    "doctor" => DoctorOutput,
    // Owned DTOs with their own `schema_version` field (registered directly).
    "validate" => ValidateOutput,
    "render" => RenderOutput,
    "cache-inspect" => CacheInspectReport,
    "cache-prune" => CachePruneReport,
    "cache-sign" => CacheSignReport,
    "up" => SubmitOutput,
    "cancel" => CancelOutput,
    "restart" => RestartOutput,
    "dependencies" => DependencyGraphOutput,
    // Bare-payload commands: output stays byte-unchanged; schema still published.
    "metrics-probe" => MetricsProbeReport,
    "cache-list" => Vec<CacheEntryManifest>,
    // Effective-config outputs: printed as a (redacted) value of these types.
    "spec-config" => EffectiveComposeConfig,
    "spec-inspect" => RuntimePlan,
    // Command output DTOs (each carries its own `schema_version` field).
    "doctor-mpi-smoke" => MpiSmokeJsonOutput,
    "doctor-fabric-smoke" => FabricSmokeJsonOutput,
    "doctor-readiness" => ReadinessDoctorOutput,
    "doctor-phases" => PhasesDoctorOutput,
    "doctor-cluster-report" => ClusterReportJsonOutput<'static>,
    "diagnostic-notice" => Notice,
    "test" => SmokeTestOutput,
    "pull" => PullOutput,
    "reach" => ReachOutput,
    "notebook-dry-run" => NotebookDryRunOutput,
    "notebook" => NotebookConnectionOutput,
    "debug" => DebugReport,
    "explain" => ExplainOutput,
    "lint" => LintOutput,
    "plan" => PlanOutput,
    "context" => ContextOutput,
    "workspace-status" => WorkspaceStatusOutput,
    "workspace-allocate" => WorkspaceAllocateOutput,
    "workspace-extend" => WorkspaceExtendOutput,
    "workspace-release" => WorkspaceReleaseOutput,
    "vars" => InterpolationVarsOutput,
    "events" => EventsOutput,
    "prompt" => PromptOutput,
    "remote-status" => RemoteStatusOutput,
    "remote-login" => RemoteLoginOutput,
    "remote-logout" => RemoteLogoutOutput,
}

const OUTPUT_SCHEMA_ID_BASE: &str = "https://nicolasschuler.github.io/hpc-compose/schema/outputs";

/// Pretty-prints the JSON Schema for `T` with a canonical `$id` URI, pinned
/// version metadata (`x-schema-version` and `properties.schema_version.const`)
/// for versioned outputs, and a trailing newline. The same helper backs both
/// the checked-in files and the `schema --output` subcommand, so the two are
/// identical by construction.
fn schema_string<T: JsonSchema>(command: &str) -> String {
    let mut value =
        serde_json::to_value(schemars::schema_for!(T)).expect("json schema converts to value");
    if let Some(obj) = value.as_object_mut() {
        obj.insert(
            "$id".to_string(),
            serde_json::Value::String(format!("{OUTPUT_SCHEMA_ID_BASE}/{command}.schema.json")),
        );
        stamp_output_schema_version(obj, OUTPUT_SCHEMA_VERSION);
    }
    let mut json = serde_json::to_string_pretty(&value).expect("json schema serializes");
    json.push('\n');
    json
}

/// Stamps `properties.schema_version.const` and root `x-schema-version` onto
/// every versioned output schema (including internally tagged `oneOf` streams
/// whose summary variant carries `schema_version`), while leaving unversioned
/// bare-payload schemas untouched.
fn stamp_output_schema_version(
    root: &mut serde_json::Map<String, serde_json::Value>,
    version: u32,
) {
    let version_value = serde_json::Value::from(version);
    let mut stamped = false;
    if let Some(prop) = root
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
        .and_then(|props| props.get_mut("schema_version"))
        .and_then(serde_json::Value::as_object_mut)
    {
        prop.insert("const".to_string(), version_value.clone());
        stamped = true;
    }
    if let Some(variants) = root
        .get_mut("oneOf")
        .and_then(serde_json::Value::as_array_mut)
    {
        for variant in variants {
            if let Some(prop) = variant
                .get_mut("properties")
                .and_then(serde_json::Value::as_object_mut)
                .and_then(|props| props.get_mut("schema_version"))
                .and_then(serde_json::Value::as_object_mut)
            {
                prop.insert("const".to_string(), version_value.clone());
                stamped = true;
            }
        }
    }
    if stamped {
        root.insert("x-schema-version".to_string(), version_value);
    }
}

#[cfg(test)]
#[path = "contract_tests.rs"]
mod tests;
