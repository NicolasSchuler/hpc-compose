use std::path::Path;

use super::distributed::{render_distributed_port_helper, render_mpi_hostfile_helper};
use super::features::ScriptFeatures;
use super::text::{bash_array_literal, flag, job_path_word, service_job_dir, shell_quote};
use crate::runtime_plan::RuntimePlan;
use crate::spec::{
    ArtifactCollectPolicy, MetricsCollector, RuntimeCacheCleanupPolicy, ScratchCleanupPolicy,
    ScratchScope,
};
use crate::tracked_paths::{self, MetricsFile};

const JSON_HELPERS: &str = include_str!("shell/json.bash");
const RUNTIME_STATIC_HELPERS: &str = include_str!("shell/runtime_helpers.bash");
const POLL_SLEEP_HELPER: &str = include_str!("shell/poll_sleep.bash");
const RESUME_METADATA_HELPER: &str = include_str!("shell/resume_metadata.bash");

pub(super) fn render_runtime_variables(
    out: &mut String,
    plan: &RuntimePlan,
    features: &ScriptFeatures,
    runtime_root: Option<&Path>,
) {
    let resume_host_path = plan.slurm.resume_dir().unwrap_or("");
    out.push_str(": \"${SLURM_JOB_ID:?SLURM_JOB_ID must be non-empty}\"\n");
    out.push_str(
        "if [[ \"$SLURM_JOB_ID\" == */* || \"$SLURM_JOB_ID\" == \".\" || \"$SLURM_JOB_ID\" == \"..\" ]]; then\n",
    );
    out.push_str("  echo \"Refusing unsafe SLURM_JOB_ID: $SLURM_JOB_ID\" >&2\n");
    out.push_str("  exit 1\n");
    out.push_str("fi\n");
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
        "readonly SERVICE_ALLOCATION_DIR=\"{}/{}\"\n",
        service_job_dir(plan.runtime.backend),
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
    if features.mpi_enabled {
        out.push_str(&format!(
            "MPI_HOSTFILE_DIR=\"$ALLOCATION_DIR/{}\"\n",
            tracked_paths::MPI_HOSTFILES_DIR_NAME
        ));
    }
    if features.distributed_env_enabled {
        out.push_str(&format!(
            "DIST_HOSTFILE_DIR=\"$ALLOCATION_DIR/{}\"\n",
            tracked_paths::DISTRIBUTED_HOSTFILES_DIR_NAME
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
        out.push_str(&format!(
            "METRICS_META_FILE=\"$METRICS_DIR/{}\"\n",
            MetricsFile::Meta.file_name()
        ));
        out.push_str(&format!(
            "GPU_METRICS_FILE=\"$METRICS_DIR/{}\"\n",
            MetricsFile::Gpu.file_name()
        ));
        out.push_str(&format!(
            "GPU_PROCESSES_FILE=\"$METRICS_DIR/{}\"\n",
            MetricsFile::GpuProcesses.file_name()
        ));
        out.push_str(&format!(
            "STEP_MAP_FILE=\"$METRICS_DIR/{}\"\n",
            tracked_paths::STEP_MAP_FILE_NAME
        ));
        out.push_str(&format!(
            "SLURM_METRICS_FILE=\"$METRICS_DIR/{}\"\n",
            MetricsFile::Slurm.file_name()
        ));
        out.push_str(&format!(
            "CPU_METRICS_FILE=\"$METRICS_DIR/{}\"\n",
            MetricsFile::Cpu.file_name()
        ));
        out.push_str(&format!(
            "COVERAGE_METRICS_FILE=\"$METRICS_DIR/{}\"\n",
            MetricsFile::Coverage.file_name()
        ));
        out.push_str("METRICS_DIAGNOSTICS_DIR=\"$METRICS_DIR/diagnostics\"\n");
        out.push_str("METRICS_SUPERVISOR_DIR=\"\"\n");
    }
    out.push_str(&format!(
        "CACHE_ROOT={}\n",
        shell_quote(&plan.cache_dir.display().to_string())
    ));
    if plan.cache_dir.is_relative() {
        out.push_str("CACHE_ROOT=\"$PWD/$CACHE_ROOT\"\n");
    }
    if let Some(scratch) = &plan.slurm.scratch {
        out.push_str(&format!("SCRATCH_BASE={}\n", job_path_word(&scratch.base)));
        // A setup command may change directory before teardown.
        out.push_str("[[ \"$SCRATCH_BASE\" == /* ]] || SCRATCH_BASE=\"$PWD/$SCRATCH_BASE\"\n");
        out.push_str(&format!(
            "SCRATCH_CONTAINER_PATH={}\n",
            shell_quote(&crate::planner::normalize_mount_destination(&scratch.mount))
        ));
        out.push_str(&format!(
            "SCRATCH_SCOPE={}\n",
            shell_quote(match scratch.scope {
                ScratchScope::Shared => "shared",
                ScratchScope::NodeLocal => "node_local",
            })
        ));
        out.push_str("SCRATCH_HOST_PATH=\"$SCRATCH_BASE/${SLURM_JOB_ID}\"\n");
        out.push_str("readonly owned_scratch_path=\"$SCRATCH_HOST_PATH\"\n");
        out.push_str(&format!(
            "readonly SCRATCH_CLEANUP_POLICY={}\n",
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
    // Keep ownership independent of the exported values that a site's setup
    // or software environment may change for services.
    out.push_str("readonly -a owned_enroot_dirs=(\"$ENROOT_CACHE_PATH\" \"$ENROOT_DATA_PATH\" \"$ENROOT_TEMP_PATH\")\n");
    out.push_str(&format!(
        "readonly RUNTIME_CACHE_CLEANUP_POLICY={}\n",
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
    out.push_str("  rm -rf -- \"${owned_enroot_dirs[@]}\"\n");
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
    out.push_str(" \"${owned_enroot_dirs[@]}\"\n");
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
    out.push_str("declare -A SERVICE_INDEX_BY_NAME=()\n");
    out.push_str("declare -A SERVICE_LOG_START_OFFSETS=()\n");
    out.push_str("declare -A SERVICE_LOG_START_FINGERPRINTS=()\n\n");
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
        out.push_str("LAST_STEP_MAP_AT=0\n");
        out.push_str("LAST_STEP_MAP_STATE_SIG=\"\"\n");
        out.push_str("METRICS_META_DEFER=0\n");
        out.push_str("METRICS_META_DIRTY=0\n");
        out.push_str("COVERAGE_STATE_DIRTY=0\n");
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
        out.push_str("GPU_COVERAGE_TOTAL_TICKS=0\n");
        out.push_str("GPU_COVERAGE_CLEAN_STREAK=0\n");
        out.push_str("GPU_COVERAGE_CURRENTLY_DEGRADED=\"\"\n");
        out.push_str("GPU_COVERAGE_FIRST_DEGRADED_REASON=\"\"\n");
        out.push_str("GPU_COVERAGE_REASON=\"\"\n");
        out.push_str("CPU_COVERAGE_SCOPE=unknown\n");
        out.push_str("CPU_COVERAGE_EXPECTED_NODES=1\n");
        out.push_str("CPU_COVERAGE_OBSERVED_NODES=0\n");
        out.push_str("CPU_COVERAGE_DEGRADED=0\n");
        out.push_str("CPU_COVERAGE_DEGRADED_TICKS=0\n");
        out.push_str("CPU_COVERAGE_TOTAL_TICKS=0\n");
        out.push_str("CPU_COVERAGE_CLEAN_STREAK=0\n");
        out.push_str("CPU_COVERAGE_CURRENTLY_DEGRADED=\"\"\n");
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
    let helpers = include_str!("shell/mounts.bash")
        .replace("@JOB_CONTAINER_DIR@", tracked_paths::JOB_CONTAINER_DIR);
    out.push_str(&helpers);
    out.push('\n');
}

pub(super) fn render_json_and_link_helpers(out: &mut String, features: &ScriptFeatures) {
    out.push_str(JSON_HELPERS);
    out.push('\n');

    if features.assertions_enabled {
        out.push_str("json_lines_array() {\n");
        out.push_str("  local raw=${1-}\n");
        out.push_str("  local first=1\n");
        out.push_str("  local line esc=\"\"\n");
        out.push_str("  printf '['\n");
        out.push_str("  while IFS= read -r line; do\n");
        out.push_str("    [[ -z \"$line\" ]] && continue\n");
        out.push_str("    if (( first == 0 )); then\n");
        out.push_str("      printf ','\n");
        out.push_str("    fi\n");
        out.push_str("    json_escape_into esc \"$line\"\n");
        out.push_str("    printf '\"%s\"' \"$esc\"\n");
        out.push_str("    first=0\n");
        out.push_str("  done <<< \"$raw\"\n");
        out.push_str("  printf ']'\n");
        out.push_str("}\n\n");
    }

    out.push_str(RUNTIME_STATIC_HELPERS);
    out.push('\n');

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
        "  HPC_COMPOSE_NODELIST_FILE=\"$SERVICE_ALLOCATION_DIR/{}\"\n",
        tracked_paths::NODELIST_FILE_NAME
    ));
    out.push_str("  printf '%s\\n' \"${allocation_nodes[@]}\" > \"$NODELIST_FILE\"\n");
    out.push_str("  printf '%s\\n' \"$HPC_COMPOSE_PRIMARY_NODE\" > \"$PRIMARY_NODE_FILE\"\n");
    out.push_str("  ALLOCATION_NODES=(\"${allocation_nodes[@]}\")\n");
    out.push_str("  export HPC_COMPOSE_PRIMARY_NODE HPC_COMPOSE_NODE_COUNT HPC_COMPOSE_NODELIST HPC_COMPOSE_NODELIST_FILE\n");
    out.push_str("}\n\n");

    if features.distributed_env_enabled {
        render_distributed_port_helper(out);
    }

    if features.mpi_enabled || features.distributed_env_enabled {
        render_mpi_hostfile_helper(out);
    }
}

pub(super) fn render_poll_sleep_helper(out: &mut String) {
    out.push_str(POLL_SLEEP_HELPER);
    out.push('\n');
}

pub(super) fn render_resume_metadata_writer(out: &mut String) {
    out.push_str(RESUME_METADATA_HELPER);
    out.push('\n');
}
