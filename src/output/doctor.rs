use std::path::{Path, PathBuf};

use hpc_compose::cluster::{ClusterProfile, MpiInstallationProfile};
use hpc_compose::diagnostics::GroupedReport;

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct ReadinessDoctorOutput {
    pub(crate) schema_version: u32,
    pub(crate) ok: bool,
    pub(crate) service: String,
    #[serde(rename = "type")]
    pub(crate) probe_type: &'static str,
    pub(crate) mode: &'static str,
    // `ReadinessProbeTarget` (in `hpc_compose::readiness_util`) does not derive
    // `JsonSchema` and is outside this task's editable scope, so describe it as a
    // permissive JSON value in the published schema. Serde output is unchanged.
    #[schemars(with = "serde_json::Value")]
    pub(crate) target: hpc_compose::readiness_util::ReadinessProbeTarget,
    pub(crate) timeout_seconds: u64,
    pub(crate) ran: bool,
    pub(crate) passed: bool,
    pub(crate) elapsed_seconds: Option<f64>,
    pub(crate) diagnostics: Vec<String>,
    pub(crate) next_steps: Vec<String>,
    pub(crate) required_tool: Option<&'static str>,
    pub(crate) generated_behavior: String,
}

/// `doctor cluster-report --format json` output. Hoisted from a
/// function-local struct so it is a published-schema-ready named DTO.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct ClusterReportJsonOutput<'a> {
    pub(crate) schema_version: u32,
    pub(crate) path: Option<&'a Path>,
    pub(crate) wrote: bool,
    pub(crate) profile: &'a ClusterProfile,
    pub(crate) diagnostics: GroupedReport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) drift: Option<crate::cluster::ClusterProfileDrift>,
}

#[derive(Debug, Clone, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct MpiSmokeSubmitResult {
    pub(crate) success: bool,
    pub(crate) status: Option<i32>,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
    pub(crate) service_log: Option<String>,
    pub(crate) checks: Vec<SmokeCheckRecord>,
    pub(crate) timed_out: bool,
}

impl MpiSmokeSubmitResult {
    pub(crate) fn render_text(&self) -> String {
        let mut output = String::new();
        output.push_str(&format!(
            "submit: {}\n",
            if self.success { "passed" } else { "failed" }
        ));
        if self.timed_out {
            output.push_str("timeout: yes\n");
        }
        if let Some(status) = self.status {
            output.push_str(&format!("exit status: {status}\n"));
        }
        if !self.stdout.trim().is_empty() {
            output.push_str("stdout:\n");
            output.push_str(&self.stdout);
            if !self.stdout.ends_with('\n') {
                output.push('\n');
            }
        }
        if !self.stderr.trim().is_empty() {
            output.push_str("stderr:\n");
            output.push_str(&self.stderr);
            if !self.stderr.ends_with('\n') {
                output.push('\n');
            }
        }
        if let Some(log) = self.service_log.as_ref()
            && !log.trim().is_empty()
        {
            output.push_str("service log:\n");
            output.push_str(log);
            if !log.ends_with('\n') {
                output.push('\n');
            }
        }
        if !self.checks.is_empty() {
            output.push_str("checks:\n");
            for check in &self.checks {
                output.push_str(&format!(
                    "  {}: {} ({})\n",
                    check.name,
                    check.status.as_str(),
                    check.reason
                ));
            }
        }
        output
    }
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub(crate) struct SmokeCheckRecord {
    pub(crate) name: String,
    pub(crate) status: SmokeCheckStatus,
    pub(crate) reason: String,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SmokeCheckStatus {
    Passed,
    Failed,
    Skipped,
}

impl SmokeCheckStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct MpiSmokeJsonOutput {
    pub(crate) schema_version: u32,
    pub(crate) service: String,
    pub(crate) requested_mpi_type: String,
    pub(crate) selected_mpi_profile: Option<String>,
    pub(crate) selected_implementation: Option<String>,
    pub(crate) advertised_mpi_types: Vec<String>,
    pub(crate) discovered_mpi_installations: Vec<MpiInstallationProfile>,
    pub(crate) profile_warnings: Vec<String>,
    pub(crate) expected_ranks: u32,
    pub(crate) host_mpi_bind_paths: Vec<String>,
    pub(crate) host_mpi_env: Vec<(String, String)>,
    pub(crate) rendered_srun: String,
    pub(crate) submitted: bool,
    pub(crate) script_path: Option<PathBuf>,
    pub(crate) script: Option<String>,
    pub(crate) result: Option<MpiSmokeSubmitResult>,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct FabricSmokeJsonOutput {
    pub(crate) schema_version: u32,
    pub(crate) service: String,
    pub(crate) requested_mpi_type: String,
    pub(crate) selected_mpi_profile: Option<String>,
    pub(crate) selected_implementation: Option<String>,
    pub(crate) advertised_mpi_types: Vec<String>,
    pub(crate) discovered_mpi_installations: Vec<MpiInstallationProfile>,
    pub(crate) profile_warnings: Vec<String>,
    pub(crate) expected_ranks: u32,
    pub(crate) host_mpi_bind_paths: Vec<String>,
    pub(crate) host_mpi_env: Vec<(String, String)>,
    pub(crate) rendered_srun: String,
    pub(crate) selected_checks: String,
    pub(crate) checks: Vec<SmokeCheckRecord>,
    pub(crate) submitted: bool,
    pub(crate) script_path: Option<PathBuf>,
    pub(crate) script: Option<String>,
    pub(crate) result: Option<MpiSmokeSubmitResult>,
}

/// One simulated phase transition detected by `doctor phases --log-file`.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub(crate) struct PhaseDoctorTransition {
    pub(crate) phase: String,
    pub(crate) track: String,
    pub(crate) event: String,
    pub(crate) trigger_type: String,
    pub(crate) iteration: u32,
    pub(crate) line_number: usize,
    pub(crate) byte_offset: u64,
}

/// `doctor phases --log-file <PATH> --format json` output.
#[derive(Debug, Clone, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct PhasesDoctorOutput {
    pub(crate) schema_version: u32,
    pub(crate) ok: bool,
    pub(crate) service: String,
    pub(crate) log_file: PathBuf,
    pub(crate) lines_scanned: usize,
    pub(crate) bytes_scanned: u64,
    pub(crate) declared_log_phases: Vec<String>,
    pub(crate) transitions: Vec<PhaseDoctorTransition>,
    pub(crate) unmatched_phases: Vec<String>,
    pub(crate) notes: Vec<String>,
}
