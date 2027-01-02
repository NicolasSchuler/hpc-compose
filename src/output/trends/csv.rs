//! RFC-4180 CSV renderer for `hpc-compose jobs trends --format csv`.

use crate::job::{AllocationEvidence, JobTrendsReport};

use super::super::layout::csv_row_minimal;

/// Renders [`JobTrendsReport`] as RFC-4180 CSV (`hpc-compose jobs trends --format csv`).
#[must_use]
pub(crate) fn job_trends_csv(report: &JobTrendsReport) -> String {
    let mut out = String::new();
    let mut header = vec![
        "job_id".to_string(),
        "submitted_at".to_string(),
        "state".to_string(),
        "git_sha".to_string(),
        "wall_s".to_string(),
        "telemetry_uptime_pct".to_string(),
        "gpu_util_mean_pct".to_string(),
        "peak_gpu_memory_mib".to_string(),
        "gpu_energy_wh".to_string(),
        "gpu_energy_evidence".to_string(),
    ];
    for metric in &report.selected_app_metrics {
        header.push(format!("app:{metric}"));
    }
    header.push("changes_vs_prev".to_string());
    out.push_str(&csv_row_minimal(&header));
    out.push('\n');

    for run in &report.runs {
        let mut fields = vec![
            run.job_id.clone(),
            run.submitted_at.to_string(),
            run.state.clone(),
            run.git_sha.clone().unwrap_or_default(),
            run.wall_seconds.map(|v| v.to_string()).unwrap_or_default(),
            run.telemetry_uptime_pct
                .map(|v| format!("{v:.1}"))
                .unwrap_or_default(),
            run.gpu_util_mean_pct
                .map(|v| format!("{v:.2}"))
                .unwrap_or_default(),
            run.peak_gpu_memory_mib
                .map(|v| v.to_string())
                .unwrap_or_default(),
            run.gpu_energy_wh
                .map(|v| format!("{v:.3}"))
                .unwrap_or_default(),
            run.gpu_energy_evidence
                .map(|ev| match ev {
                    AllocationEvidence::Complete => "complete",
                    AllocationEvidence::LowerBound => "lower_bound",
                    AllocationEvidence::PartialNodeScope => "partial_node_scope",
                })
                .unwrap_or("")
                .to_string(),
        ];
        for metric in &report.selected_app_metrics {
            fields.push(
                run.app_metrics
                    .get(metric)
                    .map(|m| format!("{:.6}", m.last))
                    .unwrap_or_default(),
            );
        }
        fields.push(run.config_changes_vs_prev.join("; "));
        out.push_str(&csv_row_minimal(&fields));
        out.push('\n');
    }
    out
}
