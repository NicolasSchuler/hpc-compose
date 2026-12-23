//! Interpretation of Slurm job states, service exit codes, and pending reasons
//! into a likely cause, a fix, and the next command to run.
//!
//! Surfacing the raw Slurm string (e.g. `OUT_OF_MEMORY`) or a bare exit code
//! (`137`) is necessary but not sufficient — the whole value proposition of
//! the tool is helping users move from an opaque failure to the next action.
//! [`diagnose_run`] is the single interpreter shared by `status`, `ps`,
//! `debug`, and `watch`, so every surface gives the same advice.

/// The follow-up command that best confirms or applies a diagnosis. Callers
/// turn it into a concrete command line with their own `-f`/`--profile`
/// context and job id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextStep {
    /// `hpc-compose stats --accounting`: memory or time usage decides the fix.
    Accounting,
    /// `hpc-compose logs`: the failing service's log holds the error.
    Logs,
    /// `hpc-compose up`: resubmitting is the fix.
    Resubmit,
    /// `hpc-compose debug --preflight`: a launch or environment problem.
    Preflight,
    /// `hpc-compose watch`: the job is queued; keep monitoring it.
    Watch,
    /// `hpc-compose cancel`: the queued job cannot start as submitted.
    Cancel,
}

/// What a tracked run's state most likely means and how to act on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunDiagnosis {
    /// One-line explanation of what happened.
    pub likely_cause: String,
    /// One-line, user-level remediation.
    pub fix: String,
    /// The command that confirms or applies the fix.
    pub next_step: NextStep,
}

impl RunDiagnosis {
    fn new(likely_cause: impl Into<String>, fix: impl Into<String>, next_step: NextStep) -> Self {
        Self {
            likely_cause: likely_cause.into(),
            fix: fix.into(),
            next_step,
        }
    }

    /// Replaces the `<job-id>` placeholder in `fix` with the concrete job ID
    /// when one is known.
    pub(crate) fn with_job_id(mut self, job_id: &str) -> Self {
        let trimmed = job_id.trim();
        if !trimmed.is_empty() && self.fix.contains("<job-id>") {
            self.fix = self.fix.replace(
                "<job-id>",
                &crate::shell_quote::quote_if_needed_for_display(trimmed),
            );
        }
        self
    }
}

/// Diagnoses a run from its Slurm state, the exit code of its failing service
/// (if any), and Slurm's pending reason (if queued).
///
/// Specific Slurm failure states win over exit codes (a `TIMEOUT` explains the
/// `143` its services exit with); a nonzero service exit code is interpreted
/// otherwise, even when the job itself is still running or completed; a
/// pending reason is interpreted while the job is queued. Returns `None` for
/// healthy, successful, or unrecognized situations, including ordinary
/// application exit statuses that only the service log can explain. State matching is
/// case-insensitive and keeps Slurm's trailing detail (`CANCELLED by 1234`).
#[must_use]
pub(crate) fn diagnose_run(
    state: &str,
    exit_code: Option<i64>,
    pending_reason: Option<&str>,
) -> Option<RunDiagnosis> {
    let normalized = state.trim().to_ascii_uppercase();
    let key = normalized
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_end_matches('+');
    if let Some(diagnosis) = diagnose_state(key, &normalized) {
        return Some(diagnosis);
    }
    if let Some(code) = exit_code.filter(|code| *code != 0) {
        // An ordinary application exit status (1, 2, ...) carries no cause
        // beyond what the service log says; callers show the code itself.
        return diagnose_exit_code(code);
    }
    if key == "FAILED" {
        return Some(RunDiagnosis::new(
            "the job failed before any service reported an exit code",
            "read the batch log for the first error; launch and environment problems show up there",
            NextStep::Preflight,
        ));
    }
    if matches!(
        key,
        "PENDING"
            | "CONFIGURING"
            | "REQUEUED"
            | "REQUEUE_HOLD"
            | "REQUEUE_FED"
            | "RESV_DEL_HOLD"
            | "SUSPENDED"
            | "SPECIAL_EXIT"
            | "STOPPED"
            | ""
    ) && let Some(reason) = pending_reason
    {
        return diagnose_pending_reason(reason);
    }
    None
}

fn diagnose_state(key: &str, normalized: &str) -> Option<RunDiagnosis> {
    let diagnosis = match key {
        "OUT_OF_MEMORY" | "OOM" => RunDiagnosis::new(
            "the job exceeded its memory allocation and Slurm killed it",
            "check peak memory with `hpc-compose stats --accounting` and raise slurm.mem (per node, shared by its services)",
            NextStep::Accounting,
        ),
        "TIMEOUT" => RunDiagnosis::new(
            "the job ran past its walltime limit and Slurm stopped it",
            "raise slurm.time (within the partition limit), or checkpoint with slurm.signal and slurm.resume",
            NextStep::Accounting,
        ),
        "CANCELLED" => cancelled_diagnosis(normalized),
        "NODE_FAIL" | "BOOT_FAIL" => RunDiagnosis::new(
            "a node failed (infrastructure, not your job)",
            "resubmit with `hpc-compose up`; report repeated node failures to your site support",
            NextStep::Resubmit,
        ),
        "PREEMPTED" => RunDiagnosis::new(
            "the job was preempted by higher-priority work",
            "resubmit, or use a higher-priority slurm.qos or slurm.partition if your site offers one",
            NextStep::Resubmit,
        ),
        "DEADLINE" => RunDiagnosis::new(
            "the job hit its scheduling deadline before completing",
            "adjust the deadline or shrink the resource request, then resubmit",
            NextStep::Resubmit,
        ),
        "REVOKED" => RunDiagnosis::new(
            "the job allocation was revoked by the scheduler or federation",
            "check cluster reservation or federation status, then resubmit with `hpc-compose up`",
            NextStep::Resubmit,
        ),
        "LAUNCH_FAILED" | "RECONFIG_FAIL" => RunDiagnosis::new(
            "Slurm could not launch the job step",
            "read the batch log and recheck the environment with `hpc-compose debug --preflight`",
            NextStep::Preflight,
        ),
        _ => return None,
    };
    Some(diagnosis)
}

fn cancelled_diagnosis(normalized: &str) -> RunDiagnosis {
    let uid = normalized
        .strip_prefix("CANCELLED BY ")
        .and_then(|rest| rest.split_whitespace().next())
        .filter(|uid| uid.chars().all(|ch| ch.is_ascii_digit()));
    match uid {
        Some("0") => RunDiagnosis::new(
            "the job was cancelled by uid 0 (root: an administrator or a site policy)",
            "ask your site support why the job was cancelled, then resubmit with `hpc-compose up`",
            NextStep::Resubmit,
        ),
        Some(uid) => RunDiagnosis::new(
            format!("the job was cancelled by uid {uid}"),
            "if you did not cancel it, check `hpc-compose logs` for a watchdog or failure-policy cancel; resubmit with `hpc-compose up`",
            NextStep::Logs,
        ),
        None => RunDiagnosis::new(
            "the job was cancelled",
            "if you did not cancel it, check `hpc-compose logs` for a watchdog or failure-policy cancel; resubmit with `hpc-compose up`",
            NextStep::Logs,
        ),
    }
}

/// Whether a log line reports that a GPU ran out of memory.
pub(crate) fn reports_gpu_out_of_memory(line: &str) -> bool {
    let line = line.to_ascii_lowercase();
    if line.contains("java.lang.outofmemoryerror") {
        return false;
    }
    const DIRECT_NEEDLES: [&str; 6] = [
        "cuda out of memory",
        "cuda error: out of memory",
        "hip out of memory",
        "torch.outofmemoryerror",
        "torch.cuda.outofmemoryerror",
        "cublas_status_alloc_failed",
    ];
    if DIRECT_NEEDLES.iter().any(|needle| line.contains(needle)) {
        return true;
    }
    line.contains("outofmemoryerror")
        && [
            "cuda", "rocm", "hip", "gpu", "torch", "triton", "vllm", "cublas",
        ]
        .iter()
        .any(|context| line.contains(context))
}

/// Explains a failure from the log line that caused it, for the causes that
/// neither the Slurm state nor the exit code shows.
pub(crate) fn diagnose_log_line(line: &str) -> Option<RunDiagnosis> {
    reports_gpu_out_of_memory(line).then(|| {
        RunDiagnosis::new(
            "the GPU ran out of memory",
            "lower the batch size or the sequence length, or request a GPU with more memory",
            NextStep::Logs,
        )
    })
}

fn diagnose_exit_code(code: i64) -> Option<RunDiagnosis> {
    let diagnosis = match code {
        137 => RunDiagnosis::new(
            "a service was killed with SIGKILL (exit 137), most often by the out-of-memory killer",
            "check peak memory with `hpc-compose stats --accounting` and raise slurm.mem; if memory was fine, look for a manual or watchdog kill",
            NextStep::Accounting,
        ),
        143 => RunDiagnosis::new(
            "a service was stopped with SIGTERM (exit 143), usually because the job was cancelled, hit its walltime, or another service failed first",
            "check the other service logs for the first failure and compare the runtime with slurm.time",
            NextStep::Logs,
        ),
        139 => RunDiagnosis::new(
            "a service crashed with a segmentation fault (exit 139)",
            "read the service log around the crash; check for library, MPI, or CUDA mismatches between the image and the host",
            NextStep::Logs,
        ),
        126 => RunDiagnosis::new(
            "the service command was found but could not be executed (exit 126)",
            "make the script executable (chmod +x), check its #! interpreter line, and avoid noexec mounts",
            NextStep::Logs,
        ),
        127 => RunDiagnosis::new(
            "the service command was not found (exit 127)",
            "check the command and entrypoint spelling and that the program exists on PATH inside the image",
            NextStep::Logs,
        ),
        129..=192 => RunDiagnosis::new(
            format!(
                "a service was terminated by signal {} (exit {code})",
                code - 128
            ),
            "read the service log for what sent the signal",
            NextStep::Logs,
        ),
        _ => return None,
    };
    Some(diagnosis)
}

fn diagnose_pending_reason(reason: &str) -> Option<RunDiagnosis> {
    let reason = reason.trim();
    let code = reason
        .split(|ch: char| ch == ',' || ch.is_whitespace())
        .next()
        .unwrap_or_default();
    let (cause, fix, next_step) = match code {
        "Priority" => (
            "queued behind higher-priority jobs",
            "nothing to fix; a smaller request (fewer nodes or GPUs, shorter slurm.time) can start sooner",
            NextStep::Watch,
        ),
        "Resources" => (
            "waiting for enough nodes or resources to free up",
            "nothing to fix; a smaller request (fewer nodes or GPUs, shorter slurm.time) can start sooner",
            NextStep::Watch,
        ),
        "ReqNodeNotAvail" => (
            "the requested nodes are unavailable (down, drained, or reserved)",
            "wait, or relax slurm.nodelist/slurm.constraint or pick another slurm.partition",
            NextStep::Watch,
        ),
        "PartitionTimeLimit" => (
            "the requested walltime exceeds the partition limit, so the job will never start",
            "cancel, lower slurm.time or choose another slurm.partition, then resubmit",
            NextStep::Cancel,
        ),
        "PartitionDown" | "PartitionInactive" => (
            "the partition is down or inactive",
            "wait for the partition to come back, or cancel and resubmit to another slurm.partition",
            NextStep::Watch,
        ),
        "DependencyNeverSatisfied" => (
            "a job dependency can never be satisfied",
            "cancel the job and resubmit once its dependency is fixed",
            NextStep::Cancel,
        ),
        "Dependency" => (
            "waiting for a job dependency to finish",
            "nothing to fix; the job starts when its dependency completes",
            NextStep::Watch,
        ),
        "BeginTime" => (
            "waiting for its requested begin time",
            "nothing to fix; the job becomes eligible at its begin time",
            NextStep::Watch,
        ),
        "JobHeldUser" => (
            "the job is held by its owner",
            "release it with `scontrol release <job-id>`",
            NextStep::Watch,
        ),
        "JobHeldAdmin" => (
            "the job is held by an administrator",
            "ask your site support to release it",
            NextStep::Watch,
        ),
        "Reservation" => (
            "waiting for its advance reservation to start",
            "nothing to fix; the job starts with its reservation",
            NextStep::Watch,
        ),
        "BadConstraints" => (
            "no node can satisfy the requested constraints",
            "cancel, fix slurm.constraint to match node features (`sinfo -o %f`), then resubmit",
            NextStep::Cancel,
        ),
        code if code.starts_with("QOSMax")
            && (code.contains("PerJob") || code.contains("MaxWallDuration")) =>
        {
            (
                "the request exceeds a per-job limit of its QOS, so the job will never start",
                "cancel, lower slurm.time / nodes / GPUs below the QOS maximum (`sacctmgr show qos <name> format=MaxWall,MaxTRESPerJob`) or pick another slurm.qos, then resubmit",
                NextStep::Cancel,
            )
        }
        code if code.starts_with("QOSMin") => (
            "the request is below a minimum requirement of its QOS, so the job will never start",
            "cancel, raise the request to meet the QOS minimum (`sacctmgr show qos <name> format=MinTRES`) or pick another slurm.qos, then resubmit",
            NextStep::Cancel,
        ),
        code if code.starts_with("AssocMax")
            && (code.contains("PerJob") || code.contains("MaxWallDuration")) =>
        {
            (
                "the request exceeds a per-job limit of its account/association, so the job will never start",
                "cancel, lower slurm.time / nodes / GPUs below the account maximum (`sacctmgr show assoc where account=<account> format=MaxWall,MaxTRESPerJob`) or use another slurm.account, then resubmit",
                NextStep::Cancel,
            )
        }
        code if code.starts_with("QOSMax") || code.starts_with("QOSGrp") => (
            "a QOS limit is reached",
            "wait for usage to drop, or shrink the request or choose another slurm.qos",
            NextStep::Watch,
        ),
        code if code.starts_with("AssocMax") || code.starts_with("AssocGrp") => (
            "an account limit is reached",
            "wait for usage to drop, or shrink the request or use another slurm.account",
            NextStep::Watch,
        ),
        _ => return None,
    };
    Some(RunDiagnosis::new(
        format!("{cause} (pending reason: {code})"),
        fix,
        next_step,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn diagnose(state: &str, exit_code: Option<i64>, reason: Option<&str>) -> RunDiagnosis {
        diagnose_run(state, exit_code, reason)
            .unwrap_or_else(|| panic!("expected a diagnosis for {state} {exit_code:?} {reason:?}"))
    }

    #[test]
    fn slurm_failure_states_name_the_spec_fields_to_change() {
        let oom = diagnose("OUT_OF_MEMORY", None, None);
        assert_eq!(oom.next_step, NextStep::Accounting);
        assert!(oom.fix.contains("slurm.mem"), "{oom:?}");
        let timeout = diagnose("timeout", Some(143), None);
        assert_eq!(timeout.next_step, NextStep::Accounting);
        assert!(timeout.fix.contains("slurm.time"), "{timeout:?}");
        assert!(timeout.likely_cause.contains("walltime"), "{timeout:?}");
        // Regression: never point at a non-existent service-level mem field.
        assert!(!oom.fix.contains("service's mem"));
        assert_eq!(
            diagnose("NODE_FAIL", None, None).next_step,
            NextStep::Resubmit
        );
        assert_eq!(
            diagnose("PREEMPTED", None, None).next_step,
            NextStep::Resubmit
        );
        assert_eq!(
            diagnose("LAUNCH_FAILED", None, None).next_step,
            NextStep::Preflight
        );
        // Trailing detail on a failure state is still recognized.
        assert_eq!(
            diagnose("OUT_OF_MEMORY (step 0)", None, None).next_step,
            NextStep::Accounting
        );
    }

    #[test]
    fn cancelled_states_report_who_cancelled_the_job() {
        let root = diagnose("CANCELLED by 0", Some(143), None);
        assert!(root.likely_cause.contains("uid 0"), "{root:?}");
        assert!(root.fix.contains("site support"), "{root:?}");
        let user = diagnose("CANCELLED by 1234", None, None);
        assert_eq!(user.likely_cause, "the job was cancelled by uid 1234");
        assert_eq!(user.next_step, NextStep::Logs);
        assert_eq!(
            diagnose("CANCELLED", None, None).likely_cause,
            "the job was cancelled"
        );
    }

    #[test]
    fn service_exit_codes_explain_signals_and_missing_commands() {
        let oom_kill = diagnose("FAILED", Some(137), None);
        assert!(oom_kill.likely_cause.contains("SIGKILL"), "{oom_kill:?}");
        assert!(oom_kill.fix.contains("slurm.mem"), "{oom_kill:?}");
        assert_eq!(oom_kill.next_step, NextStep::Accounting);
        assert!(
            diagnose("FAILED", Some(143), None)
                .likely_cause
                .contains("SIGTERM")
        );
        assert!(
            diagnose("FAILED", Some(139), None)
                .likely_cause
                .contains("segmentation fault")
        );
        assert!(diagnose("FAILED", Some(126), None).fix.contains("chmod +x"));
        let missing = diagnose("RUNNING", Some(127), None);
        assert!(missing.likely_cause.contains("not found"), "{missing:?}");
        assert_eq!(missing.next_step, NextStep::Logs);
        assert_eq!(
            diagnose("FAILED", Some(130), None).likely_cause,
            "a service was terminated by signal 2 (exit 130)"
        );
        // Ordinary application exit statuses are left to the service log.
        assert!(diagnose_run("COMPLETED", Some(3), None).is_none());
        assert!(diagnose_run("FAILED", Some(1), None).is_none());
        assert_eq!(
            diagnose("FAILED", None, None).next_step,
            NextStep::Preflight
        );
    }

    #[test]
    fn pending_reasons_explain_the_queue_and_when_to_cancel() {
        let priority = diagnose("PENDING", None, Some("Priority"));
        assert_eq!(
            priority.likely_cause,
            "queued behind higher-priority jobs (pending reason: Priority)"
        );
        assert_eq!(priority.next_step, NextStep::Watch);
        let too_long = diagnose("PENDING", None, Some("PartitionTimeLimit"));
        assert_eq!(too_long.next_step, NextStep::Cancel);
        assert!(too_long.fix.contains("slurm.time"), "{too_long:?}");
        assert!(
            diagnose("PENDING", None, Some("QOSMaxGRESPerUser"))
                .likely_cause
                .contains("QOS limit")
        );
        assert!(
            diagnose(
                "PENDING",
                None,
                Some("ReqNodeNotAvail, UnavailableNodes:n[1-2]")
            )
            .likely_cause
            .contains("(pending reason: ReqNodeNotAvail)")
        );
        assert!(diagnose_run("PENDING", None, Some("None")).is_none());
        assert!(diagnose_run("PENDING", None, None).is_none());
        // A pending reason is ignored once the job left the queue.
        assert!(diagnose_run("RUNNING", None, Some("Priority")).is_none());
    }

    #[test]
    fn pending_reason_table_says_cancel_only_when_waiting_cannot_help() {
        let cases = [
            (
                "Priority",
                NextStep::Watch,
                "higher-priority",
                "smaller request",
            ),
            (
                "Resources",
                NextStep::Watch,
                "resources to free up",
                "smaller request",
            ),
            (
                "ReqNodeNotAvail",
                NextStep::Watch,
                "nodes are unavailable",
                "slurm.nodelist",
            ),
            (
                "PartitionTimeLimit",
                NextStep::Cancel,
                "exceeds the partition limit",
                "slurm.time",
            ),
            (
                "PartitionDown",
                NextStep::Watch,
                "down or inactive",
                "slurm.partition",
            ),
            (
                "PartitionInactive",
                NextStep::Watch,
                "down or inactive",
                "slurm.partition",
            ),
            (
                "DependencyNeverSatisfied",
                NextStep::Cancel,
                "never be satisfied",
                "cancel the job",
            ),
            (
                "Dependency",
                NextStep::Watch,
                "dependency to finish",
                "dependency completes",
            ),
            ("BeginTime", NextStep::Watch, "begin time", "begin time"),
            (
                "JobHeldUser",
                NextStep::Watch,
                "held by its owner",
                "scontrol release <job-id>",
            ),
            (
                "JobHeldAdmin",
                NextStep::Watch,
                "administrator",
                "site support",
            ),
            (
                "Reservation",
                NextStep::Watch,
                "advance reservation",
                "reservation",
            ),
            (
                "BadConstraints",
                NextStep::Cancel,
                "requested constraints",
                "sinfo -o %f",
            ),
            // Per-job QOS and association limits never clear with time.
            (
                "QOSMaxWallDurationPerJobLimit",
                NextStep::Cancel,
                "per-job limit of its QOS, so the job will never start",
                "sacctmgr show qos",
            ),
            (
                "QOSMaxNodePerJobLimit",
                NextStep::Cancel,
                "per-job limit of its QOS, so the job will never start",
                "sacctmgr show qos",
            ),
            (
                "QOSMaxGRESPerJob",
                NextStep::Cancel,
                "per-job limit of its QOS, so the job will never start",
                "sacctmgr show qos",
            ),
            (
                "QOSMaxCpuPerJobLimit",
                NextStep::Cancel,
                "per-job limit of its QOS, so the job will never start",
                "sacctmgr show qos",
            ),
            (
                "QOSMinCpuNotSatisfied",
                NextStep::Cancel,
                "minimum requirement of its QOS, so the job will never start",
                "sacctmgr show qos",
            ),
            (
                "QOSMinGRES",
                NextStep::Cancel,
                "minimum requirement of its QOS, so the job will never start",
                "sacctmgr show qos",
            ),
            (
                "AssocMaxWallDurationPerJobLimit",
                NextStep::Cancel,
                "per-job limit of its account/association, so the job will never start",
                "sacctmgr show assoc",
            ),
            (
                "AssocMaxNodesPerJobLimit",
                NextStep::Cancel,
                "per-job limit of its account/association, so the job will never start",
                "sacctmgr show assoc",
            ),
            (
                "AssocMaxGRESPerJob",
                NextStep::Cancel,
                "per-job limit of its account/association, so the job will never start",
                "sacctmgr show assoc",
            ),
            // Per-user and group QOS/association limits clear as other jobs finish.
            (
                "QOSMaxGRESPerUser",
                NextStep::Watch,
                "a QOS limit is reached",
                "wait for usage to drop",
            ),
            (
                "QOSGrpCpuLimit",
                NextStep::Watch,
                "a QOS limit is reached",
                "wait for usage to drop",
            ),
            (
                "AssocMaxJobsLimit",
                NextStep::Watch,
                "an account limit is reached",
                "wait for usage to drop",
            ),
            (
                "AssocGrpGRES",
                NextStep::Watch,
                "an account limit is reached",
                "wait for usage to drop",
            ),
        ];

        for (code, expected_step, expected_cause, expected_fix) in cases {
            let diag = diagnose("PENDING", None, Some(code));
            assert_eq!(diag.next_step, expected_step, "code={code} diag={diag:?}");
            assert!(
                diag.likely_cause.contains(expected_cause)
                    && diag
                        .likely_cause
                        .contains(&format!("(pending reason: {code})")),
                "code={code} cause={:?}",
                diag.likely_cause
            );
            assert!(
                diag.fix.contains(expected_fix),
                "code={code} fix={:?}",
                diag.fix
            );
        }

        // Trailing Slurm detail and job-id substitution work across pending-like states.
        let held = diagnose("REQUEUE_HOLD", None, Some("JobHeldUser")).with_job_id("4242");
        assert!(held.fix.contains("scontrol release 4242"), "{held:?}");
        assert!(
            diagnose(
                "PENDING",
                None,
                Some("ReqNodeNotAvail, UnavailableNodes:n[1-2]")
            )
            .likely_cause
            .contains("(pending reason: ReqNodeNotAvail)")
        );
        assert!(diagnose_run("PENDING", None, Some("None")).is_none());
        assert!(diagnose_run("PENDING", None, Some("UnrecognizedReason")).is_none());
        assert!(diagnose_run("PENDING", None, None).is_none());
        // A pending reason is ignored once the job left the queue.
        assert!(diagnose_run("RUNNING", None, Some("Priority")).is_none());
    }

    #[test]
    fn healthy_and_successful_runs_have_no_diagnosis() {
        assert!(diagnose_run("COMPLETED", None, None).is_none());
        assert!(diagnose_run("COMPLETED", Some(0), None).is_none());
        assert!(diagnose_run("RUNNING", None, None).is_none());
        assert!(diagnose_run("", None, None).is_none());
    }

    #[test]
    fn reports_gpu_out_of_memory_distinguishes_gpu_oom_from_jvm_and_cpu_oom() {
        for gpu_line in [
            "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB",
            "torch.cuda.OutOfMemoryError: Tried to allocate 1.00 GiB",
            "RuntimeError: CUDA error: out of memory",
            "HIP out of memory. Tried to allocate 512.00 MiB",
            "OutOfMemoryError: GPU 0 has 128 MiB free (vLLM)",
        ] {
            assert!(reports_gpu_out_of_memory(gpu_line), "{gpu_line}");
            let diag = diagnose_log_line(gpu_line).expect("GPU OOM diagnosis");
            assert!(diag.likely_cause.contains("GPU ran out of memory"));
        }

        for non_gpu_line in [
            "Exception in thread \"main\" java.lang.OutOfMemoryError: Java heap space",
            "java.lang.OutOfMemoryError: GC overhead limit exceeded",
            "OutOfMemoryError: failed to allocate host buffer",
        ] {
            assert!(!reports_gpu_out_of_memory(non_gpu_line), "{non_gpu_line}");
            assert!(diagnose_log_line(non_gpu_line).is_none(), "{non_gpu_line}");
        }
    }
}
