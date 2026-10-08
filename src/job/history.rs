//! Advice drawn from earlier tracked submissions of the same spec.

use std::path::Path;

use super::model::{SubmissionBackend, SubmissionKind, SubmissionRecord};
use super::record::scan_job_records;
use super::runtime_state::load_runtime_state;
use super::scheduler::JobState;
use crate::runtime_plan::RuntimePlan;
use crate::spec::gres_gpu_count;

/// Allocations at or above this many nodes count as large (AP-J01).
const LARGE_NODES: u32 = 4;
/// Allocations at or above this many GPUs count as large (AP-J01).
const LARGE_GPUS: u32 = 8;

/// Advice for a submission of `plan`, whose effective configuration is
/// `config_yaml`, from the spec's tracked Slurm history:
///
/// - AP-J01 and AP-B33: a large allocation whose exact configuration has
///   never completed and never had a canary;
/// - AP-B34: the last run of the unchanged configuration failed, so the
///   resubmission is likely to fail the same way.
#[must_use]
pub fn submission_history_advice(
    spec_path: &Path,
    plan: &RuntimePlan,
    config_yaml: &str,
) -> Vec<String> {
    let Ok(records) = scan_job_records(spec_path) else {
        return Vec::new();
    };
    let mut same = records
        .iter()
        .filter(|record| {
            record.backend == SubmissionBackend::Slurm
                && record.config_snapshot_yaml.as_deref() == Some(config_yaml)
        })
        .collect::<Vec<_>>();
    same.sort_by_key(|record| record.submitted_at);
    let mut advice = Vec::new();

    let nodes = plan.slurm.allocation_nodes();
    let gpus = allocation_gpus(plan, nodes);
    let large = nodes >= LARGE_NODES || gpus >= LARGE_GPUS;
    let proven = same.iter().any(|record| {
        record.kind == SubmissionKind::Canary
            || outcome(record).is_some_and(|state| state.is_success())
    });
    if large && !proven {
        advice.push(format!(
            "this configuration requests {nodes} node(s) and {gpus} GPU(s) but has no completed run or canary yet; `hpc-compose germinate` submits a short canary first"
        ));
    }

    if let Some(last) = same
        .iter()
        .rev()
        .find(|record| record.kind == SubmissionKind::Main)
        && let Some(state) =
            outcome(last).filter(|state| state.is_terminal() && !state.is_success())
    {
        advice.push(format!(
            "the last run of this unchanged configuration (job {}) ended {}; check `hpc-compose inspect --rightsize` and the logs before resubmitting it as it is",
            last.job_id,
            state.as_str()
        ));
    }
    advice
}

/// GPUs the allocation requests in total, when its request names a count.
fn allocation_gpus(plan: &RuntimePlan, nodes: u32) -> u32 {
    let slurm = &plan.slurm;
    slurm
        .gpus
        .or_else(|| {
            slurm
                .gpus_per_node
                .map(|per_node| per_node.saturating_mul(nodes))
        })
        .or_else(|| {
            slurm
                .gres
                .as_deref()
                .and_then(gres_gpu_count)
                .map(|per_node| per_node.saturating_mul(nodes))
        })
        .unwrap_or(0)
}

/// The final job status a run recorded in its runtime state, if it got that far.
fn outcome(record: &SubmissionRecord) -> Option<JobState> {
    load_runtime_state(record)?
        .job_status
        .as_deref()
        .map(JobState::parse)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::job::record::{
        build_submission_record, state_path_for_record, write_submission_record,
    };

    fn plan(nodes: u32) -> RuntimePlan {
        RuntimePlan {
            name: "history".into(),
            cache_dir: std::env::temp_dir(),
            runtime: Default::default(),
            slurm: crate::spec::SlurmConfig {
                nodes: Some(nodes),
                ..Default::default()
            },
            ordered_services: Vec::new(),
        }
    }

    #[test]
    fn large_unproven_and_failed_unchanged_submissions_get_advice() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let spec = tmpdir.path().join("compose.yaml");
        fs::write(&spec, "services: {}\n").expect("spec");
        let config = "x-slurm:\n  nodes: 8\n";

        // AP-J01: eight nodes, nothing has run yet.
        let advice = submission_history_advice(&spec, &plan(8), config);
        assert_eq!(advice.len(), 1, "{advice:?}");
        assert!(advice[0].contains("no completed run or canary"));
        assert!(submission_history_advice(&spec, &plan(1), config).is_empty());

        // AP-B34: the previous run of the same configuration failed.
        let mut record = build_submission_record(
            &spec,
            tmpdir.path(),
            &tmpdir.path().join("job.sbatch"),
            &plan(1),
            "4242",
        )
        .expect("record");
        record.config_snapshot_yaml = Some(config.to_string());
        write_submission_record(&record).expect("write record");
        let state = state_path_for_record(&record);
        fs::create_dir_all(state.parent().expect("state dir")).expect("state dir");
        fs::write(&state, r#"{"job_status":"FAILED","services":[]}"#).expect("state");
        let advice = submission_history_advice(&spec, &plan(1), config);
        assert_eq!(advice.len(), 1, "{advice:?}");
        assert!(advice[0].contains("job 4242) ended FAILED"));
        // A changed configuration is a new attempt, not a blind resubmission.
        assert!(submission_history_advice(&spec, &plan(1), "x-slurm:\n  mem: 64G\n").is_empty());
    }
}
