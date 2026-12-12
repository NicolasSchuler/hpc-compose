echo "[hpc-compose] job ${SLURM_JOB_ID:-local}: ${SLURM_JOB_NUM_NODES:-1} node(s) ${SLURM_JOB_NODELIST:-$(hostname)}, ${SLURM_CPUS_ON_NODE:-?} CPU(s) on the first node, GPUs ${SLURM_JOB_GPUS:-none}, started $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
transition_lifecycle bootstrapping
if [[ "$IS_RESUME" == "1" ]]; then
  append_event "job.started" "" ',"is_resume":true'
else
  append_event "job.started" "" ',"is_resume":false'
fi
if (( ${ATTEMPT:-0} > 0 )); then
  append_event "job.requeued" ""
fi

update_latest_runtime_links
resolve_allocation_metadata
CONTROL_STOP_REQUESTED=0
CONTROL_STOP_REQUEST_ID=""
if [[ -n "${CONTROL_DIR:-}" ]]; then
  rm -f "$CONTROL_DIR/stop.request" "$CONTROL_DIR/stopped" 2>/dev/null || true
  rm -rf "$CONTROL_DIR/restart" 2>/dev/null || true
fi
if (( SUPERVISOR_SCRATCH )); then
  init_scratch
  scratch_initialized=1
fi
readonly scratch_initialized
write_resume_metadata
write_host_facts || true
