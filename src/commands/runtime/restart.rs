//! Tracked job restart and re-submission handler (`restart`).

use std::thread;
use std::time::{Duration, Instant};

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::job::{
    observations::{JobState, SchedulerOptions, load_runtime_state, probe_scheduler_status},
    repository::{SubmissionBackend, SubmissionRecord, runtime_job_root_for_record},
};
use anyhow::{Context, Result, bail};

use super::common::resolve_tracked_record;
use crate::output;

pub(crate) struct RestartCliOptions {
    pub(crate) services: Vec<String>,
    pub(crate) all: bool,
    pub(crate) job_id: Option<String>,
    pub(crate) wait: bool,
    pub(crate) timeout: String,
    pub(crate) format: Option<OutputFormat>,
}

pub(crate) fn restart(context: ResolvedContext, options: RestartCliOptions) -> Result<()> {
    if options.all && !options.services.is_empty() {
        return crate::commands::usage_error(
            "restart cannot combine --all with explicit service names",
        );
    }
    if !options.all && options.services.is_empty() {
        return crate::commands::usage_error("restart requires one or more SERVICE names or --all");
    }
    let timeout = if options.wait {
        Duration::from_secs(crate::job::observations::parse_compact_duration_for_flag(
            &options.timeout,
            "--timeout",
        )?)
    } else {
        Duration::from_secs(30)
    };

    let record = resolve_tracked_record(&context, options.job_id.as_deref())?.ok_or_else(|| {
        anyhow::anyhow!(crate::job::repository::no_tracked_job_message(
            &context.compose_file.value
        ))
    })?;

    // Verify job is live and running before writing a control request.
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    if let Some(state) = restart_job_non_runnable_state(&record, &scheduler_options) {
        if state.eq_ignore_ascii_case("PENDING") {
            bail!(
                "cannot restart services for job {}: job is still PENDING and has not started running yet",
                record.job_id
            );
        }
        bail!(
            "cannot restart services for job {}: job is already in terminal state {}",
            record.job_id,
            state
        );
    }

    let known_services: Vec<String> = record.service_logs.keys().cloned().collect();
    let target_services: Vec<String> = if options.all {
        if known_services.is_empty() {
            bail!(
                "tracked job {} has no recorded services to restart",
                record.job_id
            );
        }
        known_services.clone()
    } else {
        let mut selected = Vec::with_capacity(options.services.len());
        let candidates: Vec<&str> = known_services.iter().map(String::as_str).collect();
        for svc in &options.services {
            if !known_services.is_empty() && !known_services.iter().any(|k| k == svc) {
                return crate::commands::usage_error(crate::suggest::unknown_name_in(
                    "service",
                    svc,
                    &format!("tracked job {}", record.job_id),
                    &candidates,
                ));
            }
            if !selected.iter().any(|existing| existing == svc) {
                selected.push(svc.clone());
            }
        }
        selected
    };

    let is_local = record.backend == SubmissionBackend::Local;
    // The supervisor always watches `$JOB_ROOT/control` (even for resume-enabled
    // jobs whose per-attempt state lives under `$JOB_ROOT/attempts/<N>`).
    let job_root = runtime_job_root_for_record(&record);
    let control_dir = crate::runtime_control::control_dir_for_job_root(&job_root, is_local);
    let (request_id, request_path) =
        crate::runtime_control::write_restart_request_with_id(&control_dir, &target_services)?;
    let ack_path = crate::runtime_control::restart_ack_path(&control_dir, &request_id);

    let mut acknowledged = false;
    let mut restarted_at = None;
    if options.wait {
        const SCHEDULER_POLL_INTERVAL: Duration = Duration::from_secs(2);
        let deadline = Instant::now() + timeout;
        let mut last_scheduler_check = Instant::now();
        loop {
            if let Some(ack) = crate::runtime_control::read_restart_ack(&ack_path) {
                acknowledged = true;
                restarted_at = ack.restarted_at;
                if !ack.skipped_services.is_empty() {
                    bail!(
                        "supervisor acknowledged restart request {} for job {} but could not restart service(s) {} (not yet launched or unregistered)",
                        request_id,
                        record.job_id,
                        ack.skipped_services.join(", ")
                    );
                }
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                bail!(
                    "timed out after {} waiting for supervisor restart acknowledgement for job {} (request_id={}); check `hpc-compose status --job-id {}`",
                    options.timeout,
                    record.job_id,
                    request_id,
                    record.job_id
                );
            }
            let remaining = deadline.saturating_duration_since(now);
            if now.saturating_duration_since(last_scheduler_check) >= SCHEDULER_POLL_INTERVAL
                && remaining >= Duration::from_secs(1)
            {
                last_scheduler_check = now;
                if let Some(terminal_state) =
                    restart_job_terminal_state(&record, &scheduler_options)
                {
                    bail!(
                        "job {} entered terminal state {} before acknowledging restart request {}",
                        record.job_id,
                        terminal_state,
                        request_id
                    );
                }
            }
            thread::sleep(Duration::from_millis(100).min(remaining));
        }
    }

    match output::resolve_output_format(options.format) {
        OutputFormat::Text => {
            if options.wait {
                println!(
                    "Restarted service(s) {} in job {} (request_id={}, acknowledged)",
                    target_services.join(", "),
                    record.job_id,
                    request_id
                );
            } else {
                println!(
                    "Queued restart for service(s) {} in job {} (request_id={})",
                    target_services.join(", "),
                    record.job_id,
                    request_id
                );
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::RestartOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    job_id: record.job_id,
                    request_id,
                    services: target_services,
                    request_path,
                    waited: options.wait,
                    acknowledged,
                    ack_path: acknowledged.then_some(ack_path),
                    restarted_at,
                })
                .context("failed to serialize restart output")?
            );
        }
    }
    Ok(())
}

fn restart_job_non_runnable_state(
    record: &SubmissionRecord,
    scheduler_options: &SchedulerOptions,
) -> Option<String> {
    if record.backend == SubmissionBackend::Local {
        return restart_job_terminal_state(record, scheduler_options);
    }
    let status = probe_scheduler_status(&record.job_id, scheduler_options);
    if status.terminal
        || JobState::parse(&status.state).is_terminal()
        || status.state.eq_ignore_ascii_case("PENDING")
    {
        Some(status.state)
    } else {
        None
    }
}

fn restart_job_terminal_state(
    record: &SubmissionRecord,
    scheduler_options: &SchedulerOptions,
) -> Option<String> {
    if record.backend == SubmissionBackend::Local {
        if let Some(state) = load_runtime_state(record) {
            if let Some(st) = state.job_status.as_deref()
                && JobState::parse(st).is_terminal()
            {
                return Some(st.to_string());
            }
            if let Some(pid) = state.supervisor_pid
                && !crate::job::lifecycle::pid_is_running(pid)
            {
                return Some("STOPPED".to_string());
            }
        }
        return None;
    }
    let status = probe_scheduler_status(&record.job_id, scheduler_options);
    if status.terminal || JobState::parse(&status.state).is_terminal() {
        Some(status.state)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn restart_state_helpers_classify_local_and_slurm_job_states() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "version: \"2\"\nname: restart-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                root.join("cache").display(),
                img.display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        let local_rec = crate::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("local.sh"),
            &plan,
            "local-77701",
            SubmissionBackend::Local,
        )
        .expect("local rec");
        let state_path = crate::job::repository::state_path_for_record(&local_rec);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
        let sched = SchedulerOptions {
            squeue_bin: root.join("missing-squeue").display().to_string(),
            sacct_bin: root.join("missing-sacct").display().to_string(),
        };

        assert_eq!(restart_job_non_runnable_state(&local_rec, &sched), None);

        fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write terminal");
        assert_eq!(
            restart_job_non_runnable_state(&local_rec, &sched).as_deref(),
            Some("COMPLETED")
        );

        fs::write(
            &state_path,
            r#"{"job_status":"RUNNING","supervisor_pid":999999}"#,
        )
        .expect("write dead pid");
        assert_eq!(
            restart_job_terminal_state(&local_rec, &sched).as_deref(),
            Some("STOPPED")
        );

        fs::write(
            &state_path,
            format!(
                r#"{{"job_status":"RUNNING","supervisor_pid":{}}}"#,
                std::process::id()
            ),
        )
        .expect("write live pid");
        assert_eq!(restart_job_terminal_state(&local_rec, &sched), None);

        let slurm_rec = crate::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job.sbatch"),
            &plan,
            "77702",
            SubmissionBackend::Slurm,
        )
        .expect("slurm rec");
        let fake_squeue = root.join("fake-squeue");
        let fake_sacct = root.join("fake-sacct");
        crate::platform::write_test_script(&fake_squeue, "#!/bin/sh\necho 'PENDING|Resources'\n");
        crate::platform::write_test_script(&fake_sacct, "#!/bin/sh\necho 'FAILED|1:0|1|None'\n");
        let slurm_sched = SchedulerOptions {
            squeue_bin: fake_squeue.display().to_string(),
            sacct_bin: fake_sacct.display().to_string(),
        };
        assert_eq!(
            restart_job_non_runnable_state(&slurm_rec, &slurm_sched).as_deref(),
            Some("PENDING")
        );
        assert_eq!(restart_job_terminal_state(&slurm_rec, &slurm_sched), None);

        crate::platform::write_test_script(&fake_squeue, "#!/bin/sh\nexit 0\n");
        assert_eq!(
            restart_job_terminal_state(&slurm_rec, &slurm_sched).as_deref(),
            Some("FAILED")
        );
    }
}
