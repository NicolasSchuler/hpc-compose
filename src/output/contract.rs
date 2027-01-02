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

// The generate/check machinery is exercised only by the drift and bless tests
// (and, transitively, `cargo test`); it has no runtime caller, so it is gated to
// test builds to stay clear of `clippy -D warnings`.
#[cfg(test)]
mod contract_gen {
    use std::collections::BTreeSet;
    use std::ffi::OsStr;
    use std::fs;
    use std::path::Path;

    use anyhow::{Context, Result, bail};

    use super::{output_schema_commands, output_schema_json};

    /// Repo-relative directory holding the checked-in output schemas.
    pub(super) const DEFAULT_OUTPUT_SCHEMA_DIR: &str = "schema/outputs";

    /// One command's checked-in output schema.
    pub(super) struct RenderedOutputSchema {
        pub(super) file_name: String,
        pub(super) contents: String,
    }

    /// Renders the checked-in JSON Schema for every registered output.
    pub(super) fn render_output_schemas() -> Vec<RenderedOutputSchema> {
        output_schema_commands()
            .into_iter()
            .map(|command| RenderedOutputSchema {
                file_name: format!("{command}.schema.json"),
                contents: output_schema_json(command).expect("registered command has a schema"),
            })
            .collect()
    }

    fn is_schema_file(path: &Path) -> bool {
        path.file_name()
            .and_then(OsStr::to_str)
            .is_some_and(|name| name.ends_with(".schema.json"))
    }

    /// Writes every registered output schema into `dir`, creating it if needed
    /// and removing stale `*.schema.json` files. Mirrors
    /// `manpages::write_manpages`.
    pub(super) fn write_output_schemas(dir: &Path) -> Result<()> {
        fs::create_dir_all(dir).with_context(|| format!("failed to create {}", dir.display()))?;

        let schemas = render_output_schemas();
        let expected: BTreeSet<_> = schemas.iter().map(|s| s.file_name.as_str()).collect();
        for entry in
            fs::read_dir(dir).with_context(|| format!("failed to read {}", dir.display()))?
        {
            let entry =
                entry.with_context(|| format!("failed to read entry under {}", dir.display()))?;
            let path = entry.path();
            if is_schema_file(&path)
                && let Some(name) = path.file_name().and_then(OsStr::to_str)
                && !expected.contains(name)
            {
                fs::remove_file(&path)
                    .with_context(|| format!("failed to remove stale schema {}", path.display()))?;
            }
        }

        for schema in schemas {
            let path = dir.join(&schema.file_name);
            fs::write(&path, schema.contents)
                .with_context(|| format!("failed to write {}", path.display()))?;
        }
        Ok(())
    }

    /// Fails when the checked-in schemas under `dir` do not match freshly
    /// generated output. Mirrors `manpages::check_manpages`.
    pub(super) fn check_output_schemas(dir: &Path) -> Result<()> {
        let schemas = render_output_schemas();
        let mut stale = Vec::new();
        let mut missing = Vec::new();

        for schema in &schemas {
            let path = dir.join(&schema.file_name);
            match fs::read_to_string(&path) {
                Ok(existing) if existing == schema.contents => {}
                Ok(_) => stale.push(schema.file_name.clone()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    missing.push(schema.file_name.clone())
                }
                Err(err) => {
                    return Err(err).with_context(|| format!("failed to read {}", path.display()));
                }
            }
        }

        let expected: BTreeSet<_> = schemas.iter().map(|s| s.file_name.as_str()).collect();
        let mut unexpected = Vec::new();
        if dir.exists() {
            for entry in
                fs::read_dir(dir).with_context(|| format!("failed to read {}", dir.display()))?
            {
                let entry = entry
                    .with_context(|| format!("failed to read entry under {}", dir.display()))?;
                let path = entry.path();
                if is_schema_file(&path)
                    && let Some(name) = path.file_name().and_then(OsStr::to_str)
                    && !expected.contains(name)
                {
                    unexpected.push(name.to_string());
                }
            }
        }

        if stale.is_empty() && missing.is_empty() && unexpected.is_empty() {
            return Ok(());
        }

        let mut message = String::from(
            "output schemas are out of date; run `cargo test bless_output_schemas -- --ignored`",
        );
        if !missing.is_empty() {
            message.push_str(&format!("\nmissing: {}", missing.join(", ")));
        }
        if !stale.is_empty() {
            message.push_str(&format!("\nstale: {}", stale.join(", ")));
        }
        if !unexpected.is_empty() {
            message.push_str(&format!("\nunexpected: {}", unexpected.join(", ")));
        }
        bail!("{message}");
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::contract_gen::{
        DEFAULT_OUTPUT_SCHEMA_DIR, check_output_schemas, write_output_schemas,
    };
    use super::*;

    fn repo_schema_dir() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join(DEFAULT_OUTPUT_SCHEMA_DIR)
    }

    fn sample_cleanup_report() -> CleanupReport {
        CleanupReport {
            compose_file: PathBuf::from("compose.yaml"),
            mode: "age".to_string(),
            dry_run: true,
            removed_job_ids: vec!["12345".to_string()],
            kept_job_ids: vec!["67890".to_string()],
            latest_pointer_job_id_before: Some("12345".to_string()),
            latest_job_id_before: Some("12345".to_string()),
            latest_job_id_after: Some("67890".to_string()),
            total_bytes_reclaimed: Some(2_048),
            jobs: Vec::new(),
            deep: None,
        }
    }

    /// Representative guard for the flatten-envelope mechanism (every envelope
    /// uses the identical macro): the wrapper must be byte-identical to the bare
    /// report except for a single inserted `schema_version` line. If serde ever
    /// reorders flattened fields this fails loudly.
    #[test]
    fn clean_output_only_prepends_schema_version() {
        let report = sample_cleanup_report();
        let raw = serde_json::to_string_pretty(&report).expect("raw");
        let wrapped = serde_json::to_string_pretty(&CleanOutput::new(report)).expect("wrapped");
        let expected = raw.replacen("{\n", "{\n  \"schema_version\": 1,\n", 1);
        assert_eq!(wrapped, expected);
    }

    #[test]
    fn checked_in_output_schemas_are_current() {
        check_output_schemas(&repo_schema_dir())
            .expect("checked-in output schemas match generated");
    }

    #[test]
    fn preflight_schema_accepts_omitted_empty_analysis_sections() {
        let output = serde_json::to_value(super::PreflightOutput::new(
            crate::diagnostics::Report::default().grouped(),
        ))
        .expect("empty preflight output");
        let schema: serde_json::Value =
            serde_json::from_str(&output_schema_json("preflight").expect("preflight schema"))
                .expect("schema JSON");
        for name in ["static_findings", "limitations", "limitation_details"] {
            assert!(output.get(name).is_none());
            assert!(schema["properties"].get(name).is_some());
        }
        for field in schema["required"].as_array().expect("required fields") {
            assert!(
                output.get(field.as_str().expect("field name")).is_some(),
                "schema requires a field omitted from empty preflight output: {field}"
            );
        }
    }

    #[test]
    fn effective_config_schema_accepts_omitted_empty_software_environments() {
        let spec = hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
            Path::new("compose.yaml"),
            "services:\n  app:\n    image: alpine:3.20\n",
            &std::collections::BTreeMap::new(),
        )
        .expect("load spec");
        let effective = spec
            .effective_config(
                Path::new("/shared/cache"),
                &std::collections::BTreeMap::new(),
            )
            .expect("effective config");
        let output = serde_json::to_value(effective).expect("serialize config");
        let schema: serde_json::Value =
            serde_json::from_str(&output_schema_json("spec-config").expect("config schema"))
                .expect("schema JSON");

        for (instance, definition) in [
            (&output, &schema),
            (
                &output["services"]["app"],
                &schema["$defs"]["EffectiveServiceConfig"],
            ),
        ] {
            assert!(instance.get("modules").is_none());
            assert!(instance.get("spack").is_none());
            for required in definition["required"].as_array().expect("required fields") {
                let field = required.as_str().expect("field name");
                assert!(
                    instance.get(field).is_some(),
                    "schema requires {field}, but config omits it: {instance}"
                );
            }
        }
    }

    /// Regenerates the checked-in schemas into the source tree. Ignored by
    /// default; run explicitly to re-bless after an intended contract change.
    #[test]
    #[ignore = "writes generated schemas into the source tree"]
    fn bless_output_schemas() {
        write_output_schemas(&repo_schema_dir()).expect("write output schemas");
    }

    /// Discover every command accepting JSON directly from Clap. Keep only
    /// aliases and secondary outputs explicit, so new commands cannot bypass
    /// schema registration by being absent from a second hard-coded list.
    #[test]
    fn registry_covers_known_commands() {
        use std::collections::BTreeSet;

        fn discover(cmd: &clap::Command, parent: &str, names: &mut BTreeSet<String>) {
            for sub in cmd.get_subcommands() {
                let name = format!("{parent}{}", sub.get_name());
                let flags: BTreeSet<_> = sub
                    .get_arguments()
                    .filter_map(clap::Arg::get_long)
                    .collect();
                if sub.get_arguments().any(|arg| {
                    arg.get_long() == Some("format")
                        && arg
                            .get_possible_values()
                            .iter()
                            .any(|v| v.get_name() == "json")
                }) {
                    // `down` and `cancel` both produce CancelOutput.
                    let stem = match name.as_str() {
                        "down" => "cancel",
                        "config" => "spec-config",
                        "inspect" => "spec-inspect",
                        other => other,
                    };
                    names.insert(stem.to_string());
                    if sub.get_arguments().any(|arg| {
                        arg.get_long() == Some("format")
                            && arg
                                .get_possible_values()
                                .iter()
                                .any(|v| v.get_name() == "jsonl")
                    }) {
                        names.insert(format!("{stem}-jsonl"));
                    }
                    for (command, flag, extra) in [
                        ("config", "variables", "vars"),
                        ("inspect", "dependencies", "dependencies"),
                        ("notebook", "dry-run", "notebook-dry-run"),
                        ("diff", "jobs", "diff-matrix"),
                        ("diff", "against-spec", "diff-spec"),
                    ] {
                        if name == command && flags.contains(flag) {
                            names.insert(extra.to_string());
                        }
                    }
                }
                discover(sub, &format!("{name}-"), names);
            }
        }

        // Building the full Clap tree needs the same debug stack as CLI help.
        let expected = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                // NDJSON diagnostics are shared across commands.
                let mut expected = BTreeSet::from(["diagnostic-notice".to_string()]);
                discover(&crate::cli::build_cli_command(), "", &mut expected);
                expected
            })
            .unwrap()
            .join()
            .unwrap();
        let commands = output_schema_commands();
        let actual: BTreeSet<_> = commands.iter().map(|name| name.to_string()).collect();
        assert_eq!(
            commands.len(),
            actual.len(),
            "duplicate schema registration"
        );
        assert_eq!(actual, expected);
        for command in commands {
            assert!(
                output_schema_json(command).is_some(),
                "no schema registered for {command}"
            );
        }
        assert!(output_schema_json("definitely-not-a-command").is_none());
    }

    /// Mechanical privacy guard between persisted `SubmissionRecord` and every
    /// published CLI output schema: no generated output schema may embed
    /// `SubmissionRecord` in `$defs` or expose private persisted fields
    /// (`config_snapshot_yaml`, `command_override`, `cached_artifacts`, or
    /// `artifact_export_dir` outside `context`'s `ContextRuntimePaths`).
    #[test]
    fn output_schemas_never_leak_private_submission_record_fields() {
        const ALWAYS_FORBIDDEN: &[&str] = &[
            "config_snapshot_yaml",
            "command_override",
            "cached_artifacts",
        ];

        fn walk_schema(
            command: &str,
            node: &serde_json::Value,
            path: &str,
            violations: &mut Vec<String>,
        ) {
            match node {
                serde_json::Value::Object(map) => {
                    if let Some(ref_val) = map.get("$ref").and_then(serde_json::Value::as_str)
                        && (ref_val == "#/$defs/SubmissionRecord"
                            || ref_val.ends_with("/SubmissionRecord"))
                    {
                        violations.push(format!(
                            "{command}: {path} references private SubmissionRecord via $ref '{ref_val}'"
                        ));
                    }
                    if let Some(props) =
                        map.get("properties").and_then(serde_json::Value::as_object)
                    {
                        for (prop_name, prop_schema) in props {
                            if ALWAYS_FORBIDDEN.contains(&prop_name.as_str()) {
                                violations.push(format!(
                                    "{command}: {path}.properties exposes private SubmissionRecord field '{prop_name}'"
                                ));
                            }
                            if prop_name == "artifact_export_dir"
                                && !(command == "context" && path == "$.$defs.ContextRuntimePaths")
                            {
                                violations.push(format!(
                                    "{command}: {path}.properties exposes private SubmissionRecord field 'artifact_export_dir'"
                                ));
                            }
                            walk_schema(
                                command,
                                prop_schema,
                                &format!("{path}.properties.{prop_name}"),
                                violations,
                            );
                        }
                    }
                    for (key, value) in map {
                        if key == "properties" {
                            continue;
                        }
                        walk_schema(command, value, &format!("{path}.{key}"), violations);
                    }
                }
                serde_json::Value::Array(items) => {
                    for (idx, item) in items.iter().enumerate() {
                        walk_schema(command, item, &format!("{path}[{idx}]"), violations);
                    }
                }
                _ => {}
            }
        }

        let mut violations = Vec::new();
        for command in output_schema_commands() {
            let raw = output_schema_json(command).expect("registered command has schema");
            let schema: serde_json::Value = serde_json::from_str(&raw).expect("valid schema JSON");
            if let Some(defs) = schema.get("$defs").and_then(serde_json::Value::as_object) {
                if defs.contains_key("SubmissionRecord") {
                    violations.push(format!("{command}: $defs defines private SubmissionRecord"));
                }
                if let Some(public_sub) = defs
                    .get("PublicSubmission")
                    .and_then(|v| v.get("properties"))
                    .and_then(serde_json::Value::as_object)
                {
                    for private_field in [
                        "config_snapshot_yaml",
                        "command_override",
                        "artifact_export_dir",
                        "cached_artifacts",
                    ] {
                        if public_sub.contains_key(private_field) {
                            violations.push(format!(
                                "{command}: PublicSubmission exposes private field '{private_field}'"
                            ));
                        }
                    }
                }
            }
            walk_schema(command, &schema, "$", &mut violations);
        }

        assert!(
            violations.is_empty(),
            "output schemas leaked private SubmissionRecord types or fields:\n{}",
            violations.join("\n")
        );
    }
}
