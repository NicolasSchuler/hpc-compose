use std::path::Path;

use super::distributed::{render_distributed_port_helper, render_mpi_hostfile_helper};
use super::features::ScriptFeatures;
use super::text::{bash_array_literal, flag, shell_quote};
use crate::runtime_plan::RuntimePlan;
use crate::spec::{
    ArtifactCollectPolicy, MetricsCollector, RuntimeCacheCleanupPolicy, ScratchCleanupPolicy,
    ScratchScope,
};
use crate::tracked_paths;

pub(super) fn render_runtime_variables(
    out: &mut String,
    plan: &RuntimePlan,
    features: &ScriptFeatures,
    runtime_root: Option<&Path>,
) {
    let resume_host_path = plan.slurm.resume_dir().unwrap_or("");
    out.push_str("BACKEND=\"${HPC_COMPOSE_BACKEND_OVERRIDE:-slurm}\"\n");
    out.push_str(&format!(
        "RUNTIME_BACKEND_NAME={}\n",
        shell_quote(plan.runtime.backend.as_str())
    ));
    out.push_str("JOB_STATUS=\"RUNNING\"\n");
    out.push_str("JOB_LIFECYCLE=\"bootstrapping\"\n");
    out.push_str("JOB_STARTED_AT=\"$(date +%s)\"\n");
    out.push_str("JOB_FINISHED_AT=\"\"\n");
    out.push_str("STATE_REVISION=0\n");
    out.push_str("EVENT_SEQ=0\n");
    out.push_str("JOB_EXIT_CODE=\"\"\n");
    out.push_str("SUPERVISOR_PID=$$\n");
    out.push_str("RECEIVED_SIGNAL=\"\"\n");
    match runtime_root {
        // Real submissions bake the resolved absolute runtime root so the job
        // body never depends on `$SLURM_SUBMIT_DIR` at compute-node runtime.
        Some(runtime_root) => out.push_str(&format!(
            "JOB_ROOT={}/\"${{SLURM_JOB_ID}}\"\n",
            shell_quote(&runtime_root.display().to_string())
        )),
        // Dry-run previews keep the portable, machine-independent form.
        None => out.push_str(&format!(
            "JOB_ROOT=\"${{SLURM_SUBMIT_DIR:-$PWD}}/{}/${{SLURM_JOB_ID}}\"\n",
            tracked_paths::METADATA_DIR_NAME
        )),
    }
    out.push_str(&format!(
        "RESUME_ENABLED={}\n",
        flag(features.resume_enabled)
    ));
    out.push_str(&format!(
        "RESUME_HOST_PATH={}\n",
        shell_quote(resume_host_path)
    ));
    out.push_str(&format!(
        "RESUME_CONTAINER_PATH={}\n",
        shell_quote(tracked_paths::RESUME_CONTAINER_DIR)
    ));
    out.push_str(&format!(
        "RESUME_COMPOSE_NAME={}\n",
        shell_quote(&plan.name)
    ));
    out.push_str("ATTEMPT=\"${SLURM_RESTART_COUNT:-0}\"\n");
    out.push_str("IS_RESUME=0\n");
    out.push_str("if [[ \"$RESUME_ENABLED\" == \"1\" ]]; then\n");
    out.push_str(&format!(
        "  JOB_TMP=\"$JOB_ROOT/{}/$ATTEMPT\"\n",
        tracked_paths::ATTEMPTS_DIR_NAME
    ));
    out.push_str(&format!(
        "  RESUME_META_DIR=\"$RESUME_HOST_PATH/{}\"\n",
        tracked_paths::RESUME_METADATA_DIR_NAME
    ));
    out.push_str(&format!(
        "  RESUME_META_FILE=\"$RESUME_META_DIR/{}\"\n",
        tracked_paths::LATEST_RECORD_FILE_NAME
    ));
    out.push_str("  mkdir -p \"$RESUME_HOST_PATH\" \"$RESUME_META_DIR\"\n");
    out.push_str("  if (( ATTEMPT > 0 )) || [[ -f \"$RESUME_META_FILE\" ]]; then\n");
    out.push_str("    IS_RESUME=1\n");
    out.push_str("  fi\n");
    out.push_str("else\n");
    out.push_str("  JOB_TMP=\"$JOB_ROOT\"\n");
    out.push_str("  RESUME_META_DIR=\"\"\n");
    out.push_str("  RESUME_META_FILE=\"\"\n");
    out.push_str("fi\n");
    out.push_str(&format!(
        "ALLOCATION_DIR=\"$JOB_TMP/{}\"\n",
        tracked_paths::ALLOCATION_DIR_NAME
    ));
    out.push_str(&format!(
        "PRIMARY_NODE_FILE=\"$ALLOCATION_DIR/{}\"\n",
        tracked_paths::PRIMARY_NODE_FILE_NAME
    ));
    out.push_str(&format!(
        "NODELIST_FILE=\"$ALLOCATION_DIR/{}\"\n",
        tracked_paths::NODELIST_FILE_NAME
    ));
    out.push_str(&format!(
        "SERVICE_NODELIST_DIR=\"$ALLOCATION_DIR/{}\"\n",
        tracked_paths::SERVICE_NODELISTS_DIR_NAME
    ));
    out.push_str(&format!(
        "SERVICE_NODELIST_CONTAINER_DIR=\"{}\"\n",
        tracked_paths::under_job_container_dir(&format!(
            "{}/{}",
            tracked_paths::ALLOCATION_DIR_NAME,
            tracked_paths::SERVICE_NODELISTS_DIR_NAME
        ))
    ));
    if features.mpi_enabled {
        out.push_str(&format!(
            "MPI_HOSTFILE_DIR=\"$ALLOCATION_DIR/{}\"\n",
            tracked_paths::MPI_HOSTFILES_DIR_NAME
        ));
        out.push_str(&format!(
            "MPI_HOSTFILE_CONTAINER_DIR=\"{}\"\n",
            tracked_paths::under_job_container_dir(&format!(
                "{}/{}",
                tracked_paths::ALLOCATION_DIR_NAME,
                tracked_paths::MPI_HOSTFILES_DIR_NAME
            ))
        ));
    }
    if features.distributed_env_enabled {
        out.push_str(&format!(
            "DIST_HOSTFILE_DIR=\"$ALLOCATION_DIR/{}\"\n",
            tracked_paths::DISTRIBUTED_HOSTFILES_DIR_NAME
        ));
        out.push_str(&format!(
            "DIST_HOSTFILE_CONTAINER_DIR=\"{}\"\n",
            tracked_paths::under_job_container_dir(&format!(
                "{}/{}",
                tracked_paths::ALLOCATION_DIR_NAME,
                tracked_paths::DISTRIBUTED_HOSTFILES_DIR_NAME
            ))
        ));
    }
    out.push_str(&format!(
        "LOG_DIR=\"$JOB_TMP/{}\"\n",
        tracked_paths::LOGS_DIR_NAME
    ));
    if features.hooks_enabled {
        out.push_str(&format!(
            "HOOKS_DIR=\"$JOB_TMP/{}\"\n",
            tracked_paths::HOOKS_DIR_NAME
        ));
        out.push_str(&format!(
            "HOOKS_CONTAINER_DIR=\"{}\"\n",
            tracked_paths::under_job_container_dir(tracked_paths::HOOKS_DIR_NAME)
        ));
    }
    out.push_str(&format!(
        "STATE_FILE=\"$JOB_TMP/{}\"\n",
        tracked_paths::STATE_FILE_NAME
    ));
    out.push_str(&format!(
        "EVENTS_FILE=\"$JOB_TMP/{}\"\n",
        tracked_paths::EVENTS_FILE_NAME
    ));
    out.push_str(&format!(
        "PHASES_DIR=\"$JOB_TMP/{}\"\n",
        tracked_paths::PHASES_DIR_NAME
    ));
    out.push_str(&format!(
        "CONTROL_DIR=\"${{HPC_COMPOSE_DEV_CONTROL_DIR:-$JOB_ROOT/{}}}\"\n",
        tracked_paths::CONTROL_DIR_NAME
    ));
    out.push_str(&format!(
        "HOST_FACTS_FILE=\"$JOB_TMP/{}\"\n",
        tracked_paths::HOST_FACTS_FILE_NAME
    ));
    out.push_str(&format!(
        "SERVICE_EXIT_MARKER_DIR=\"$JOB_TMP/{}\"\n",
        tracked_paths::SERVICE_EXITS_DIR_NAME
    ));
    if features.artifacts_enabled {
        out.push_str(&format!(
            "ARTIFACTS_DIR=\"$JOB_TMP/{}\"\n",
            tracked_paths::ARTIFACTS_DIR_NAME
        ));
        out.push_str(&format!(
            "ARTIFACTS_PAYLOAD_DIR=\"$ARTIFACTS_DIR/{}\"\n",
            tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME
        ));
        out.push_str(&format!(
            "ARTIFACTS_MANIFEST_FILE=\"$ARTIFACTS_DIR/{}\"\n",
            tracked_paths::ARTIFACT_MANIFEST_FILE_NAME
        ));
    }
    if features.metrics_enabled {
        out.push_str(&format!(
            "METRICS_DIR=\"$JOB_TMP/{}\"\n",
            tracked_paths::METRICS_DIR_NAME
        ));
        out.push_str("METRICS_META_FILE=\"$METRICS_DIR/meta.json\"\n");
        out.push_str("GPU_METRICS_FILE=\"$METRICS_DIR/gpu.jsonl\"\n");
        out.push_str("GPU_PROCESSES_FILE=\"$METRICS_DIR/gpu_processes.jsonl\"\n");
        out.push_str("STEP_MAP_FILE=\"$METRICS_DIR/steps.jsonl\"\n");
        out.push_str("SLURM_METRICS_FILE=\"$METRICS_DIR/slurm.jsonl\"\n");
        out.push_str("CPU_METRICS_FILE=\"$METRICS_DIR/cpu.jsonl\"\n");
        out.push_str(&format!(
            "COVERAGE_METRICS_FILE=\"$METRICS_DIR/{}\"\n",
            tracked_paths::COVERAGE_METRICS_FILE_NAME
        ));
        out.push_str("METRICS_DIAGNOSTICS_DIR=\"$METRICS_DIR/diagnostics\"\n");
    }
    out.push_str(&format!(
        "CACHE_ROOT={}\n",
        shell_quote(&plan.cache_dir.display().to_string())
    ));
    if let Some(scratch) = &plan.slurm.scratch {
        out.push_str(&format!("SCRATCH_BASE={}\n", shell_quote(&scratch.base)));
        out.push_str(&format!(
            "SCRATCH_CONTAINER_PATH={}\n",
            shell_quote(&scratch.mount)
        ));
        out.push_str(&format!(
            "SCRATCH_SCOPE={}\n",
            shell_quote(match scratch.scope {
                ScratchScope::Shared => "shared",
                ScratchScope::NodeLocal => "node_local",
            })
        ));
        out.push_str("SCRATCH_HOST_PATH=\"$SCRATCH_BASE/${SLURM_JOB_ID}\"\n");
        out.push_str(&format!(
            "SCRATCH_CLEANUP_POLICY={}\n",
            shell_quote(match scratch.cleanup {
                ScratchCleanupPolicy::Always => "always",
                ScratchCleanupPolicy::OnSuccess => "on_success",
                ScratchCleanupPolicy::Never => "never",
            })
        ));
    }
    let enroot_runtime = tracked_paths::ENROOT_RUNTIME_DIR_NAME;
    out.push_str(&format!(
        "export ENROOT_CACHE_PATH=\"$CACHE_ROOT/{enroot_runtime}/${{SLURM_JOB_ID}}/cache\"\n"
    ));
    out.push_str(&format!(
        "export ENROOT_DATA_PATH=\"$CACHE_ROOT/{enroot_runtime}/${{SLURM_JOB_ID}}/data\"\n"
    ));
    out.push_str(&format!(
        "export ENROOT_TEMP_PATH=\"$CACHE_ROOT/{enroot_runtime}/${{SLURM_JOB_ID}}/tmp\"\n"
    ));
    out.push_str(&format!(
        "RUNTIME_CACHE_CLEANUP_POLICY={}\n",
        shell_quote(match plan.slurm.cleanup.runtime_cache {
            RuntimeCacheCleanupPolicy::Always => "always",
            RuntimeCacheCleanupPolicy::OnSuccess => "on_success",
            RuntimeCacheCleanupPolicy::Never => "never",
        })
    ));
    // Always defined (the enroot exports above are unconditional); the cleanup
    // trap calls it on every exit path. Default policy `never` makes it a no-op,
    // deferring to host-side `clean`/`down` reaping.
    out.push_str("cleanup_runtime_cache() {\n");
    out.push_str("  local exit_code=${1:-0}\n");
    out.push_str("  case \"$RUNTIME_CACHE_CLEANUP_POLICY\" in\n");
    out.push_str("    never) return 0 ;;\n");
    out.push_str("    on_success) (( exit_code == 0 )) || return 0 ;;\n");
    out.push_str("  esac\n");
    out.push_str("  # Per-job enroot dirs are namespaced by ${SLURM_JOB_ID}; rm -rf is\n");
    out.push_str("  # scoped to this job and never touches the shared $CACHE_ROOT root.\n");
    out.push_str(
        "  rm -rf \"${ENROOT_CACHE_PATH:-}\" \"${ENROOT_DATA_PATH:-}\" \"${ENROOT_TEMP_PATH:-}\"\n",
    );
    out.push_str("}\n");
    out.push_str(
        "mkdir -p \"$LOG_DIR\" \"$ALLOCATION_DIR\" \"$SERVICE_NODELIST_DIR\" \"$SERVICE_EXIT_MARKER_DIR\" \"$CONTROL_DIR\" \"$PHASES_DIR\"",
    );
    if features.hooks_enabled {
        out.push_str(" \"$HOOKS_DIR\"");
    }
    if features.artifacts_enabled {
        out.push_str(" \"$ARTIFACTS_DIR\"");
    }
    if features.metrics_enabled {
        out.push_str(" \"$METRICS_DIR\"");
    }
    if features.mpi_enabled {
        out.push_str(" \"$MPI_HOSTFILE_DIR\"");
    }
    if features.distributed_env_enabled {
        out.push_str(" \"$DIST_HOSTFILE_DIR\"");
    }
    out.push_str(" \"$ENROOT_CACHE_PATH\" \"$ENROOT_DATA_PATH\" \"$ENROOT_TEMP_PATH\"\n");
    out.push_str(": > \"$EVENTS_FILE\"\n");
    out.push_str(
        "if [[ \"$RESUME_ENABLED\" != \"1\" && \"${ATTEMPT:-0}\" =~ ^[0-9]+$ ]] && (( ATTEMPT > 0 )); then\n",
    );
    out.push_str("  rm -f \"$PHASES_DIR\"/*.jsonl 2>/dev/null || true\n");
    out.push_str("fi\n\n");
}

pub(super) fn render_service_state_arrays(
    out: &mut String,
    plan: &RuntimePlan,
    features: &ScriptFeatures,
) {
    out.push_str("SERVICE_PIDS=()\n");
    out.push_str("SERVICE_NAMES=()\n");
    out.push_str("SERVICE_STEP_NAMES=()\n");
    out.push_str("SERVICE_LOG_PATHS=()\n");
    out.push_str("SERVICE_HEALTHY=()\n");
    out.push_str("SERVICE_COMPLETED_SUCCESSFULLY=()\n");
    out.push_str("SERVICE_READINESS_CONFIGURED=()\n");
    out.push_str("SERVICE_READINESS_SETTLED=()\n");
    out.push_str("SERVICE_FAILURE_POLICY_MODE=()\n");
    out.push_str("SERVICE_MAX_RESTARTS=()\n");
    out.push_str("SERVICE_BACKOFF_SECONDS=()\n");
    out.push_str("SERVICE_WINDOW_SECONDS=()\n");
    out.push_str("SERVICE_MAX_RESTARTS_IN_WINDOW=()\n");
    out.push_str("SERVICE_RESTART_COUNT=()\n");
    out.push_str("SERVICE_FAILURE_RESTART_COUNT=()\n");
    out.push_str("SERVICE_LAST_RESTARTED_AT=()\n");
    out.push_str("SERVICE_RESTART_FAILURES_IN_WINDOW=()\n");
    out.push_str("SERVICE_RESTART_FAILURE_TIMESTAMPS=()\n");
    out.push_str("SERVICE_LAST_EXIT_CODE=()\n");
    out.push_str("SERVICE_STARTED_AT=()\n");
    out.push_str("SERVICE_LAST_STARTED_AT=()\n");
    out.push_str("SERVICE_READY_AT=()\n");
    out.push_str("SERVICE_FINISHED_AT=()\n");
    out.push_str("SERVICE_BACKOFF_UNTIL_UNIX=()\n");
    out.push_str("SERVICE_STOP_REASON=()\n");
    out.push_str("SERVICE_FIRST_FAILURE_AT=()\n");
    out.push_str("SERVICE_FIRST_FAILURE_EXIT_CODE=()\n");
    out.push_str("SERVICE_FIRST_FAILURE_NODE=()\n");
    out.push_str("SERVICE_FIRST_FAILURE_RANK=()\n");
    out.push_str("SERVICE_PLACEMENT_MODE=()\n");
    out.push_str("SERVICE_STEP_NODES=()\n");
    out.push_str("SERVICE_STEP_NTASKS=()\n");
    out.push_str("SERVICE_STEP_NTASKS_PER_NODE=()\n");
    out.push_str("SERVICE_STEP_NODELIST=()\n");
    out.push_str("SERVICE_HOST_EPILOGUE_SCRIPTS=()\n");
    out.push_str("SERVICE_HOST_EPILOGUE_RAN=()\n");
    out.push_str("SERVICE_EVENT_HOOK_MANIFESTS=()\n");
    if features.assertions_enabled {
        out.push_str("SERVICE_ASSERT_EXIT_CODES=()\n");
        out.push_str("SERVICE_ASSERT_ARTIFACT_PATTERNS=()\n");
        out.push_str("SERVICE_ASSERT_MAX_DURATIONS=()\n");
        out.push_str("SERVICE_ASSERT_DURATIONS=()\n");
        out.push_str("SERVICE_ASSERT_STATUS=()\n");
        out.push_str("SERVICE_ASSERT_FAILURES=()\n");
    }
    out.push_str("ALLOCATION_NODES=()\n");
    out.push_str("SERVICE_LAUNCH_FNS=()\n");
    out.push_str("SERVICE_DEPENDENTS=()\n");
    out.push_str(&format!(
        "TEARDOWN_GRACE_SECONDS={}\n",
        plan.slurm.teardown_grace_seconds()
    ));
    out.push_str(&format!(
        "COMPLETE_ON_SERVICES={}\n",
        bash_array_literal(plan.slurm.complete_on_services())
    ));
    out.push_str("CLEANING_UP=0\n");
    out.push_str("WAIT_HELPER_EXITED=0\n");
    out.push_str("WAIT_HELPER_EXIT_STATUS=\"\"\n");
    out.push_str("WAIT_HELPER_RESTARTED=0\n");
    out.push_str("declare -A SERVICE_INDEX_BY_NAME=()\n\n");
    if features.artifacts_enabled {
        out.push_str(&format!(
            "ARTIFACTS_COLLECT_POLICY={}\n",
            shell_quote(match plan.slurm.artifacts_collect_policy() {
                ArtifactCollectPolicy::Always => "always",
                ArtifactCollectPolicy::OnSuccess => "on_success",
                ArtifactCollectPolicy::OnFailure => "on_failure",
            })
        ));
        out.push_str(&format!(
            "ARTIFACTS_DIGESTS_ENABLED={}\n",
            flag(plan.slurm.artifacts_digests_enabled())
        ));
        out.push_str(&format!(
            "ARTIFACTS_DIGEST_TIMEOUT_SECONDS={}\n",
            plan.slurm.artifacts_digest_timeout_seconds()
        ));
        out.push_str(&format!(
            "ARTIFACT_BUNDLE_NAMES={}\n",
            bash_array_literal(&features.artifact_bundle_names)
        ));
        out.push_str(&format!(
            "ARTIFACT_PATTERN_BUNDLES={}\n",
            bash_array_literal(&features.artifact_pattern_bundles)
        ));
        out.push_str(&format!(
            "ARTIFACT_SOURCE_PATTERNS={}\n\n",
            bash_array_literal(&features.artifact_source_patterns)
        ));
        out.push_str("ARTIFACT_COPIED_RELATIVE_PATHS=()\n");
        out.push_str("ARTIFACT_BUNDLE_MATCH_RECORDS=()\n");
        out.push_str("ARTIFACT_BUNDLE_COPIED_RECORDS=()\n");
        out.push_str("ARTIFACT_BUNDLE_WARNING_RECORDS=()\n");
        out.push_str("ARTIFACT_WARNINGS=()\n");
        out.push_str("ARTIFACT_FILE_DIGEST_PATHS=()\n");
        out.push_str("ARTIFACT_FILE_DIGEST_VALUES=()\n\n");
    }
    if features.metrics_enabled {
        let slurm_collector_enabled = plan
            .slurm
            .metrics_collectors()
            .contains(&MetricsCollector::Slurm);
        out.push_str(&format!(
            "METRICS_INTERVAL_SECONDS={}\n",
            plan.slurm.metrics_interval_seconds()
        ));
        out.push_str("SAMPLER_PID=\"\"\n");
        out.push_str("GPU_WARNING_EMITTED=0\n");
        out.push_str("SLURM_WARNING_EMITTED=0\n");
        out.push_str("CPU_WARNING_EMITTED=0\n");
        out.push_str("STEPS_WARNING_EMITTED=0\n");
        out.push_str("LAST_STEP_MAP=\"\"\n");
        out.push_str(&format!(
            "GPU_COLLECTOR_ENABLED={}\n",
            flag(
                plan.slurm
                    .metrics_collectors()
                    .contains(&MetricsCollector::Gpu)
            )
        ));
        out.push_str(&format!(
            "SLURM_COLLECTOR_ENABLED={}\n",
            flag(slurm_collector_enabled)
        ));
        out.push_str(&format!(
            "CPU_COLLECTOR_ENABLED={}\n",
            flag(
                plan.slurm
                    .metrics_collectors()
                    .contains(&MetricsCollector::Cpu)
            )
        ));
        out.push_str("GPU_COLLECTOR_AVAILABLE=1\n");
        out.push_str("SLURM_COLLECTOR_AVAILABLE=1\n");
        out.push_str("CPU_COLLECTOR_AVAILABLE=1\n");
        out.push_str("GPU_COLLECTOR_NOTE=\"\"\n");
        out.push_str("SLURM_COLLECTOR_NOTE=\"\"\n");
        out.push_str("CPU_COLLECTOR_NOTE=\"\"\n");
        out.push_str("GPU_COLLECTOR_LAST_SAMPLED_AT=\"\"\n");
        out.push_str("SLURM_COLLECTOR_LAST_SAMPLED_AT=\"\"\n");
        out.push_str("CPU_COLLECTOR_LAST_SAMPLED_AT=\"\"\n");
        out.push_str("GPU_COVERAGE_SCOPE=unknown\n");
        out.push_str("GPU_COVERAGE_EXPECTED_NODES=1\n");
        out.push_str("GPU_COVERAGE_OBSERVED_NODES=0\n");
        out.push_str("GPU_COVERAGE_DEGRADED=0\n");
        out.push_str("GPU_COVERAGE_DEGRADED_TICKS=0\n");
        out.push_str("GPU_COVERAGE_FIRST_DEGRADED_REASON=\"\"\n");
        out.push_str("GPU_COVERAGE_REASON=\"\"\n");
        out.push_str("CPU_COVERAGE_SCOPE=unknown\n");
        out.push_str("CPU_COVERAGE_EXPECTED_NODES=1\n");
        out.push_str("CPU_COVERAGE_OBSERVED_NODES=0\n");
        out.push_str("CPU_COVERAGE_DEGRADED=0\n");
        out.push_str("CPU_COVERAGE_DEGRADED_TICKS=0\n");
        out.push_str("CPU_COVERAGE_FIRST_DEGRADED_REASON=\"\"\n");
        out.push_str("CPU_COVERAGE_REASON=\"\"\n\n");
        out.push_str("if [[ -n \"${HPC_COMPOSE_SLURM_COLLECTOR_ENABLED_OVERRIDE:-}\" ]]; then\n");
        out.push_str(
            "  SLURM_COLLECTOR_ENABLED=\"$HPC_COMPOSE_SLURM_COLLECTOR_ENABLED_OVERRIDE\"\n",
        );
        out.push_str("fi\n");
        out.push_str("if [[ -n \"${HPC_COMPOSE_SLURM_COLLECTOR_NOTE_OVERRIDE:-}\" ]]; then\n");
        out.push_str("  SLURM_COLLECTOR_NOTE=\"$HPC_COMPOSE_SLURM_COLLECTOR_NOTE_OVERRIDE\"\n");
        out.push_str("fi\n\n");
    }
}

pub(super) fn render_mount_helpers(out: &mut String) {
    out.push_str("append_unique_mount() {\n");
    out.push_str("  local candidate=$1\n");
    out.push_str("  local existing\n");
    out.push_str("  for existing in \"${PYXIS_MOUNTS[@]:-}\"; do\n");
    out.push_str("    [[ \"$existing\" == \"$candidate\" ]] && return 0\n");
    out.push_str("  done\n");
    out.push_str("  PYXIS_MOUNTS+=(\"$candidate\")\n");
    out.push_str("}\n\n");

    out.push_str("build_pyxis_mounts() {\n");
    out.push_str("  local extra\n");
    out.push_str("  PYXIS_MOUNTS=()\n");
    out.push_str(&format!(
        "  append_unique_mount \"$JOB_TMP:{}\"\n",
        tracked_paths::JOB_CONTAINER_DIR
    ));
    out.push_str("  if [[ \"$RESUME_ENABLED\" == \"1\" ]]; then\n");
    out.push_str("    append_unique_mount \"$RESUME_HOST_PATH:$RESUME_CONTAINER_PATH\"\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ \"${HPC_COMPOSE_SERVICE_SCRATCH_ENABLED:-0}\" == \"1\" && -n \"${SCRATCH_HOST_PATH:-}\" && -n \"${SCRATCH_CONTAINER_PATH:-}\" ]]; then\n");
    out.push_str("    append_unique_mount \"$SCRATCH_HOST_PATH:$SCRATCH_CONTAINER_PATH\"\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ -e /etc/slurm/task_prolog.hk ]]; then\n");
    out.push_str(
        "    append_unique_mount \"/etc/slurm/task_prolog.hk:/etc/slurm/task_prolog.hk\"\n",
    );
    out.push_str("    append_unique_mount \"/etc/slurm/task_prolog.hk:/etc/slurm/task_prolog\"\n");
    out.push_str("  elif [[ -e /etc/slurm/task_prolog ]]; then\n");
    out.push_str("    append_unique_mount \"/etc/slurm/task_prolog:/etc/slurm/task_prolog\"\n");
    out.push_str("    append_unique_mount \"/etc/slurm/task_prolog:/etc/slurm/task_prolog.hk\"\n");
    out.push_str("  fi\n");
    out.push_str("  [[ -d /scratch ]] && append_unique_mount \"/scratch:/scratch\"\n");
    out.push_str("  [[ -e /usr/lib64/slurm/libslurmfull.so ]] && append_unique_mount \"/usr/lib64/slurm/libslurmfull.so\"\n");
    out.push_str("  [[ -e /usr/lib64/libhwloc.so.15 ]] && append_unique_mount \"/usr/lib64/libhwloc.so.15\"\n");
    out.push_str("  for extra in \"$@\"; do\n");
    out.push_str("    append_unique_mount \"$extra\"\n");
    out.push_str("  done\n");
    out.push_str("  local joined=\"\"\n");
    out.push_str("  local item\n");
    out.push_str("  for item in \"${PYXIS_MOUNTS[@]}\"; do\n");
    out.push_str("    if [[ -n \"$joined\" ]]; then\n");
    out.push_str("      joined+=\",\"\n");
    out.push_str("    fi\n");
    out.push_str("    joined+=\"$item\"\n");
    out.push_str("  done\n");
    out.push_str("  printf '%s' \"$joined\"\n");
    out.push_str("}\n\n");
}

pub(super) fn render_json_and_link_helpers(out: &mut String, features: &ScriptFeatures) {
    out.push_str("json_escape() {\n");
    out.push_str("  local value=$1\n");
    out.push_str("  value=${value//\\\\/\\\\\\\\}\n");
    out.push_str("  value=${value//\\\"/\\\\\\\"}\n");
    out.push_str("  value=${value//$'\\n'/\\\\n}\n");
    out.push_str("  value=${value//$'\\r'/\\\\r}\n");
    out.push_str("  value=${value//$'\\t'/\\\\t}\n");
    out.push_str("  printf '%s' \"$value\"\n");
    out.push_str("}\n\n");

    out.push_str("trim_whitespace() {\n");
    out.push_str("  local value=${1-}\n");
    out.push_str("  value=${value#\"${value%%[![:space:]]*}\"}\n");
    out.push_str("  value=${value%\"${value##*[![:space:]]}\"}\n");
    out.push_str("  printf '%s' \"$value\"\n");
    out.push_str("}\n\n");

    out.push_str("json_string_or_null() {\n");
    out.push_str("  local value=${1-}\n");
    out.push_str("  if [[ -z \"$value\" ]]; then\n");
    out.push_str("    printf 'null'\n");
    out.push_str("  else\n");
    out.push_str("    printf '\"%s\"' \"$(json_escape \"$value\")\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("json_number_or_null() {\n");
    out.push_str("  local value=${1-}\n");
    out.push_str("  if [[ -z \"$value\" ]]; then\n");
    out.push_str("    printf 'null'\n");
    out.push_str("  else\n");
    out.push_str("    printf '%s' \"$value\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("json_number_array() {\n");
    out.push_str("  local raw_values=${1-}\n");
    out.push_str("  local -a values=()\n");
    out.push_str("  local value\n");
    out.push_str("  printf '['\n");
    out.push_str("  if [[ -n \"$raw_values\" ]]; then\n");
    out.push_str("    read -r -a values <<< \"$raw_values\"\n");
    out.push_str("    local first=1\n");
    out.push_str("    for value in \"${values[@]}\"; do\n");
    out.push_str("      [[ -z \"$value\" ]] && continue\n");
    out.push_str("      if (( first == 0 )); then\n");
    out.push_str("        printf ','\n");
    out.push_str("      fi\n");
    out.push_str("      printf '%s' \"$value\"\n");
    out.push_str("      first=0\n");
    out.push_str("    done\n");
    out.push_str("  fi\n");
    out.push_str("  printf ']'\n");
    out.push_str("}\n\n");

    if features.assertions_enabled {
        out.push_str("json_lines_array() {\n");
        out.push_str("  local raw=${1-}\n");
        out.push_str("  local first=1\n");
        out.push_str("  local line\n");
        out.push_str("  printf '['\n");
        out.push_str("  while IFS= read -r line; do\n");
        out.push_str("    [[ -z \"$line\" ]] && continue\n");
        out.push_str("    if (( first == 0 )); then\n");
        out.push_str("      printf ','\n");
        out.push_str("    fi\n");
        out.push_str("    printf '\"%s\"' \"$(json_escape \"$line\")\"\n");
        out.push_str("    first=0\n");
        out.push_str("  done <<< \"$raw\"\n");
        out.push_str("  printf ']'\n");
        out.push_str("}\n\n");
    }

    out.push_str("reset_wait_helper_exit_state() {\n");
    out.push_str("  WAIT_HELPER_EXITED=0\n");
    out.push_str("  WAIT_HELPER_EXIT_STATUS=\"\"\n");
    out.push_str("  WAIT_HELPER_RESTARTED=0\n");
    out.push_str("}\n\n");

    out.push_str("record_wait_helper_exit() {\n");
    out.push_str("  local pid=$1\n");
    out.push_str("  local status=0\n");
    out.push_str("  wait \"$pid\" || status=$?\n");
    out.push_str("  WAIT_HELPER_EXITED=1\n");
    out.push_str("  WAIT_HELPER_EXIT_STATUS=\"$status\"\n");
    out.push_str("}\n\n");

    out.push_str("replace_with_symlink() {\n");
    out.push_str("  local link_path=$1\n");
    out.push_str("  local target=$2\n");
    out.push_str("  if [[ -d \"$link_path\" && ! -L \"$link_path\" ]]; then\n");
    out.push_str("    rm -rf \"$link_path\"\n");
    out.push_str("  fi\n");
    out.push_str("  local tmp_link=\"${link_path}.tmp.${BASHPID:-$$}\"\n");
    out.push_str("  rm -f \"$tmp_link\"\n");
    out.push_str("  ln -s \"$target\" \"$tmp_link\"\n");
    out.push_str("  if mv -Tf \"$tmp_link\" \"$link_path\" 2>/dev/null || mv -fh \"$tmp_link\" \"$link_path\" 2>/dev/null; then\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  rm -f \"$tmp_link\"\n");
    out.push_str("  ln -sfn \"$target\" \"$link_path\"\n");
    out.push_str("}\n\n");

    out.push_str("update_latest_runtime_links() {\n");
    out.push_str("  [[ \"$RESUME_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str(&format!(
        "  local attempt_rel=\"{}/$ATTEMPT\"\n",
        tracked_paths::ATTEMPTS_DIR_NAME
    ));
    out.push_str(&format!(
        "  replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
        tracked_paths::ALLOCATION_DIR_NAME
    ));
    out.push_str(&format!(
        "  replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
        tracked_paths::LOGS_DIR_NAME
    ));
    out.push_str(&format!(
        "  replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
        tracked_paths::STATE_FILE_NAME
    ));
    out.push_str(&format!(
        "  replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
        tracked_paths::EVENTS_FILE_NAME
    ));
    out.push_str(&format!(
        "  replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
        tracked_paths::HOST_FACTS_FILE_NAME
    ));
    out.push_str(&format!(
        "  if [[ -d \"$JOB_TMP/{0}\" ]]; then\n",
        tracked_paths::PHASES_DIR_NAME
    ));
    out.push_str(&format!(
        "    replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
        tracked_paths::PHASES_DIR_NAME
    ));
    out.push_str("  fi\n");
    if features.metrics_enabled {
        out.push_str(&format!(
            "  replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
            tracked_paths::METRICS_DIR_NAME
        ));
    }
    if features.artifacts_enabled {
        out.push_str(&format!(
            "  replace_with_symlink \"$JOB_ROOT/{0}\" \"$attempt_rel/{0}\"\n",
            tracked_paths::ARTIFACTS_DIR_NAME
        ));
    }
    out.push_str("}\n\n");
}

pub(super) fn render_allocation_helpers(
    out: &mut String,
    plan: &RuntimePlan,
    features: &ScriptFeatures,
) {
    out.push_str("resolve_allocation_metadata() {\n");
    out.push_str("  local -a allocation_nodes=()\n");
    if plan.slurm.is_multi_node() {
        out.push_str("  if [[ -z \"${SLURM_JOB_NODELIST:-}\" ]]; then\n");
        out.push_str(
            "    echo \"SLURM_JOB_NODELIST is required to derive allocation metadata\" >&2\n",
        );
        out.push_str("    exit 1\n");
        out.push_str("  fi\n");
        out.push_str("  if ! command -v scontrol >/dev/null 2>&1; then\n");
        out.push_str("    echo \"scontrol is required to derive allocation metadata\" >&2\n");
        out.push_str("    exit 1\n");
        out.push_str("  fi\n");
        out.push_str(
            "  mapfile -t allocation_nodes < <(scontrol show hostnames \"$SLURM_JOB_NODELIST\")\n",
        );
        out.push_str("  if (( ${#allocation_nodes[@]} == 0 )); then\n");
        out.push_str("    echo \"failed to expand SLURM_JOB_NODELIST via scontrol\" >&2\n");
        out.push_str("    exit 1\n");
        out.push_str("  fi\n");
        out.push_str("  HPC_COMPOSE_PRIMARY_NODE=\"${allocation_nodes[0]}\"\n");
        out.push_str("  HPC_COMPOSE_NODE_COUNT=${#allocation_nodes[@]}\n");
        out.push_str("  HPC_COMPOSE_NODELIST=\"${allocation_nodes[*]}\"\n");
    } else {
        out.push_str("  local primary_node=\"${SLURMD_NODENAME:-${HOSTNAME:-}}\"\n");
        out.push_str("  if [[ -z \"$primary_node\" ]]; then\n");
        out.push_str("    primary_node=$(hostname)\n");
        out.push_str("  fi\n");
        out.push_str("  if [[ -z \"$primary_node\" ]]; then\n");
        out.push_str(
            "    echo \"failed to derive primary node metadata for single-node allocation\" >&2\n",
        );
        out.push_str("    exit 1\n");
        out.push_str("  fi\n");
        out.push_str("  allocation_nodes=(\"$primary_node\")\n");
        out.push_str("  HPC_COMPOSE_PRIMARY_NODE=\"$primary_node\"\n");
        out.push_str("  HPC_COMPOSE_NODE_COUNT=1\n");
        out.push_str("  HPC_COMPOSE_NODELIST=\"$primary_node\"\n");
    }
    out.push_str(&format!(
        "  HPC_COMPOSE_NODELIST_FILE=\"{}\"\n",
        tracked_paths::under_job_container_dir(&format!(
            "{}/{}",
            tracked_paths::ALLOCATION_DIR_NAME,
            tracked_paths::NODELIST_FILE_NAME
        ))
    ));
    out.push_str("  printf '%s\\n' \"${allocation_nodes[@]}\" > \"$NODELIST_FILE\"\n");
    out.push_str("  printf '%s\\n' \"$HPC_COMPOSE_PRIMARY_NODE\" > \"$PRIMARY_NODE_FILE\"\n");
    out.push_str("  ALLOCATION_NODES=(\"${allocation_nodes[@]}\")\n");
    out.push_str("  export HPC_COMPOSE_PRIMARY_NODE HPC_COMPOSE_NODE_COUNT HPC_COMPOSE_NODELIST HPC_COMPOSE_NODELIST_FILE\n");
    out.push_str("}\n\n");

    out.push_str("nodes_for_indices() {\n");
    out.push_str("  local -a nodes=()\n");
    out.push_str("  local index\n");
    out.push_str("  for index in \"$@\"; do\n");
    out.push_str("    if [[ -z \"$index\" ]]; then\n");
    out.push_str("      continue\n");
    out.push_str("    fi\n");
    out.push_str("    if (( index < 0 || index >= ${#ALLOCATION_NODES[@]} )); then\n");
    out.push_str("      echo \"service placement references allocation node index $index, but ${#ALLOCATION_NODES[@]} node(s) are available\" >&2\n");
    out.push_str("      exit 1\n");
    out.push_str("    fi\n");
    out.push_str("    nodes+=(\"${ALLOCATION_NODES[index]}\")\n");
    out.push_str("  done\n");
    out.push_str("  printf '%s' \"${nodes[*]}\"\n");
    out.push_str("}\n\n");

    out.push_str("comma_join_words() {\n");
    out.push_str("  local raw=${1:-}\n");
    out.push_str("  local -a words=()\n");
    out.push_str("  local joined=\"\"\n");
    out.push_str("  local word\n");
    out.push_str("  read -r -a words <<< \"$raw\"\n");
    out.push_str("  for word in \"${words[@]}\"; do\n");
    out.push_str("    [[ -z \"$word\" ]] && continue\n");
    out.push_str("    if [[ -n \"$joined\" ]]; then\n");
    out.push_str("      joined+=\",\"\n");
    out.push_str("    fi\n");
    out.push_str("    joined+=\"$word\"\n");
    out.push_str("  done\n");
    out.push_str("  printf '%s' \"$joined\"\n");
    out.push_str("}\n\n");

    out.push_str("word_count() {\n");
    out.push_str("  local raw=${1:-}\n");
    out.push_str("  local -a words=()\n");
    out.push_str("  if [[ -z \"$raw\" ]]; then\n");
    out.push_str("    printf '0'\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  read -r -a words <<< \"$raw\"\n");
    out.push_str("  printf '%s' \"${#words[@]}\"\n");
    out.push_str("}\n\n");

    out.push_str("first_word() {\n");
    out.push_str("  local raw=${1:-}\n");
    out.push_str("  local -a words=()\n");
    out.push_str("  read -r -a words <<< \"$raw\"\n");
    out.push_str("  printf '%s' \"${words[0]:-}\"\n");
    out.push_str("}\n\n");

    if features.distributed_env_enabled {
        render_distributed_port_helper(out);
    }

    out.push_str("write_nodelist_file() {\n");
    out.push_str("  local path=$1\n");
    out.push_str("  local nodelist=$2\n");
    out.push_str("  local -a nodes=()\n");
    out.push_str("  local node\n");
    out.push_str("  mkdir -p \"$(dirname \"$path\")\"\n");
    out.push_str("  : > \"$path\"\n");
    out.push_str("  read -r -a nodes <<< \"$nodelist\"\n");
    out.push_str("  for node in \"${nodes[@]}\"; do\n");
    out.push_str("    [[ -z \"$node\" ]] && continue\n");
    out.push_str("    printf '%s\\n' \"$node\" >> \"$path\"\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    if features.mpi_enabled || features.distributed_env_enabled {
        render_mpi_hostfile_helper(out);
    }
}

pub(super) fn render_poll_sleep_helper(out: &mut String) {
    out.push_str("internal_poll_sleep() {\n");
    out.push_str("  local interval=\"${HPC_COMPOSE_INTERNAL_POLL_SECONDS:-1}\"\n");
    out.push_str("  if [[ \"$interval\" =~ ^([1-9][0-9]?(\\.[0-9]+)?|0\\.[0-9]*[1-9][0-9]*)$ ]] && (( 10#${interval%%.*} <= 60 )); then\n");
    out.push_str("    if sleep \"$interval\" 2>/dev/null; then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  sleep 1\n");
    out.push_str("}\n\n");
}

pub(super) fn render_resume_metadata_writer(out: &mut String) {
    out.push_str("write_resume_metadata() {\n");
    out.push_str("  [[ \"$RESUME_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str("  local prev_job_id=\"\"\n");
    out.push_str("  if [[ -f \"$RESUME_META_FILE\" ]]; then\n");
    out.push_str("    local existing_job_id=\"\"\n");
    out.push_str("    local existing_prev_id=\"\"\n");
    out.push_str("    local meta_line\n");
    out.push_str("    while IFS= read -r meta_line; do\n");
    out.push_str("      if [[ \"$meta_line\" =~ \\\"job_id\\\"[[:space:]]*:[[:space:]]*\\\"([^\\\"]+)\\\" ]]; then\n");
    out.push_str("        existing_job_id=\"${BASH_REMATCH[1]}\"\n");
    out.push_str("      elif [[ \"$meta_line\" =~ \\\"previous_job_id\\\"[[:space:]]*:[[:space:]]*\\\"([^\\\"]+)\\\" ]]; then\n");
    out.push_str("        existing_prev_id=\"${BASH_REMATCH[1]}\"\n");
    out.push_str("      fi\n");
    out.push_str("    done < \"$RESUME_META_FILE\"\n");
    out.push_str(
        "    if [[ -n \"$existing_job_id\" && \"$existing_job_id\" != \"$SLURM_JOB_ID\" ]]; then\n",
    );
    out.push_str("      prev_job_id=\"$existing_job_id\"\n");
    out.push_str("    elif [[ -n \"$existing_prev_id\" ]]; then\n");
    out.push_str("      prev_job_id=\"$existing_prev_id\"\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  local tmp_resume=\"$RESUME_META_FILE.tmp.${BASHPID:-$$}\"\n");
    out.push_str("  {\n");
    out.push_str("    printf '{\\n'\n");
    out.push_str("    printf '  \"schema_version\": 1,\\n'\n");
    out.push_str(
        "    printf '  \"compose_name\": \"%s\",\\n' \"$(json_escape \"$RESUME_COMPOSE_NAME\")\"\n",
    );
    out.push_str("    printf '  \"job_id\": \"%s\",\\n' \"$(json_escape \"$SLURM_JOB_ID\")\"\n");
    out.push_str("    if [[ -n \"$prev_job_id\" ]]; then\n");
    out.push_str(
        "      printf '  \"previous_job_id\": \"%s\",\\n' \"$(json_escape \"$prev_job_id\")\"\n",
    );
    out.push_str("    fi\n");
    out.push_str("    printf '  \"attempt\": %s,\\n' \"$ATTEMPT\"\n");
    out.push_str("    printf '  \"updated_at\": \"%s\"\\n' \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"\n");
    out.push_str("    printf '}\\n'\n");
    out.push_str("  } > \"$tmp_resume\"\n");
    out.push_str("  mv \"$tmp_resume\" \"$RESUME_META_FILE\"\n");
    out.push_str("}\n\n");
}
