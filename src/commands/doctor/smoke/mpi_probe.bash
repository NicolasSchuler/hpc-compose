# Shared MPI rank-environment and mpi4py smoke probe used by both
# `doctor mpi-smoke` and `doctor fabric-smoke`.

: "${EXIT_RANK_COUNT_UNKNOWN:=17}"
: "${EXIT_RANK_COUNT_MISMATCH:=18}"
: "${EXIT_MPI4PY_SIZE_MISMATCH:=19}"
: "${EXIT_MPI4PY_ALLREDUCE_MISMATCH:=20}"
: "${EXIT_MPI4PY_MISSING:=77}"

record_smoke_check() {
  local name="$1"
  local status="$2"
  shift 2
  local reason="$*"
  printf 'HPC_COMPOSE_SMOKE_CHECK\t%s\t%s\t%s\n' "$name" "$status" "$reason"
}

run_mpi_smoke_check() {
  local expected_ranks="$1"
  local emit_records="${2:-0}"
  if [ "$emit_records" = "1" ]; then
    echo "hpc-compose MPI/fabric smoke"
  fi
  local rank size mpi_version_cmd mpi_reason py_status
  rank="${SLURM_PROCID:-${PMI_RANK:-${PMIX_RANK:-unknown}}}"
  size="${SLURM_NTASKS:-${PMI_SIZE:-${PMIX_SIZE:-${SLURM_STEP_NUM_TASKS:-}}}}"
  echo "hpc-compose MPI smoke rank=$rank size=${size:-unknown} expected=$expected_ranks"
  echo "observed_rank_count=${size:-unknown}"
  echo "rank_variables SLURM_PROCID=${SLURM_PROCID:-} SLURM_LOCALID=${SLURM_LOCALID:-} SLURM_NODEID=${SLURM_NODEID:-} PMI_RANK=${PMI_RANK:-} PMI_SIZE=${PMI_SIZE:-} PMIX_RANK=${PMIX_RANK:-} PMIX_NAMESPACE=${PMIX_NAMESPACE:-}"
  for mpi_version_cmd in ompi_info mpichversion impi_info mpirun mpiexec; do
    if command -v "$mpi_version_cmd" >/dev/null 2>&1; then
      echo "mpi_version_command=$mpi_version_cmd"
      case "$mpi_version_cmd" in
        impi_info) "$mpi_version_cmd" -v || true ;;
        *) "$mpi_version_cmd" --version || "$mpi_version_cmd" -v || true ;;
      esac
      break
    fi
  done
  if [ -z "$size" ]; then
    if [ "$emit_records" = "1" ]; then
      record_smoke_check mpi failed "could not determine launched rank count from Slurm/PMI environment"
    fi
    echo "MPI smoke could not determine launched rank count from Slurm/PMI environment" >&2
    exit "$EXIT_RANK_COUNT_UNKNOWN"
  fi
  if [ "$size" != "$expected_ranks" ]; then
    if [ "$emit_records" = "1" ]; then
      record_smoke_check mpi failed "expected $expected_ranks ranks but launch reports $size"
    fi
    echo "MPI smoke expected $expected_ranks ranks but launch reports $size" >&2
    exit "$EXIT_RANK_COUNT_MISMATCH"
  fi
  mpi_reason="rank environment matched expected ranks"
  if command -v python3 >/dev/null 2>&1; then
    py_status=0
    python3 - "$expected_ranks" "$EXIT_MPI4PY_MISSING" "$EXIT_MPI4PY_SIZE_MISMATCH" "$EXIT_MPI4PY_ALLREDUCE_MISMATCH" <<'PY' || py_status=$?
import sys
expected = int(sys.argv[1])
exit_missing = int(sys.argv[2])
exit_size_mismatch = int(sys.argv[3])
exit_allreduce_mismatch = int(sys.argv[4])
try:
    from mpi4py import MPI
except ModuleNotFoundError as exc:
    if exc.name == "mpi4py":
        sys.exit(exit_missing)
    raise
comm = MPI.COMM_WORLD
size = comm.Get_size()
rank = comm.Get_rank()
print(f"mpi4py MPI_Init smoke rank={rank} size={size} expected={expected}", flush=True)
if size != expected:
    sys.exit(exit_size_mismatch)
observed = comm.allreduce(rank + 1, op=MPI.SUM)
expected_sum = expected * (expected + 1) // 2
print(f"mpi4py allreduce smoke observed={observed} expected={expected_sum}", flush=True)
if observed != expected_sum:
    sys.exit(exit_allreduce_mismatch)
PY
    if [ "$py_status" -eq 0 ]; then
      mpi_reason="rank environment and mpi4py allreduce passed"
    elif [ "$py_status" -eq "$EXIT_MPI4PY_MISSING" ]; then
      echo "WARN: mpi4py not installed; Slurm/PMI rank environment smoke passed but MPI_Init was not tested" >&2
    else
      if [ "$emit_records" = "1" ]; then
        record_smoke_check mpi failed "mpi4py MPI_Init/allreduce failed with exit $py_status"
      fi
      exit "$py_status"
    fi
  else
    echo "WARN: python3 not found; Slurm/PMI rank environment smoke passed but MPI_Init was not tested" >&2
  fi
  if [ "$emit_records" = "1" ]; then
    record_smoke_check mpi passed "$mpi_reason"
  fi
}
