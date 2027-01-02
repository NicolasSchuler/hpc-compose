# Fabric-specific smoke checks (NCCL, UCX/InfiniBand, OFI) appended by
# `doctor fabric-smoke` after `mpi_probe.bash`.

: "${EXIT_NCCL_TOOL_MISSING:=31}"
: "${EXIT_UCX_TOOL_MISSING:=32}"
: "${EXIT_OFI_TOOL_MISSING:=33}"

run_nccl_smoke_check() {
  local required="$1"
  echo "hpc-compose NCCL smoke"
  if command -v nvidia-smi >/dev/null 2>&1; then
    nvidia-smi || true
  elif command -v amd-smi >/dev/null 2>&1; then
    amd-smi list || true
  elif command -v rocm-smi >/dev/null 2>&1; then
    rocm-smi --showid || true
  fi
  if command -v all_reduce_perf >/dev/null 2>&1; then
    all_reduce_perf -b 8 -e 64M -f 2 -g 1
    record_smoke_check nccl passed "all_reduce_perf completed"
  elif [ "$required" = "1" ]; then
    record_smoke_check nccl failed "all_reduce_perf not found"
    echo "NCCL smoke requires all_reduce_perf but it was not found" >&2
    exit "$EXIT_NCCL_TOOL_MISSING"
  else
    record_smoke_check nccl skipped "all_reduce_perf not found"
  fi
}

run_ucx_smoke_check() {
  local required="$1"
  echo "hpc-compose UCX/IB smoke"
  local found=0
  if command -v ucx_info >/dev/null 2>&1; then
    ucx_info -v || true
    found=1
  fi
  if command -v ibstat >/dev/null 2>&1; then
    ibstat || true
    found=1
  fi
  if command -v ibv_devinfo >/dev/null 2>&1; then
    ibv_devinfo || true
    found=1
  fi
  if [ "$found" = "1" ]; then
    record_smoke_check ucx passed "UCX or InfiniBand diagnostics completed"
  elif [ "$required" = "1" ]; then
    record_smoke_check ucx failed "ucx_info, ibstat, and ibv_devinfo not found"
    echo "UCX smoke requires ucx_info, ibstat, or ibv_devinfo but none were found" >&2
    exit "$EXIT_UCX_TOOL_MISSING"
  else
    record_smoke_check ucx skipped "ucx_info, ibstat, and ibv_devinfo not found"
  fi
}

run_ofi_smoke_check() {
  local required="$1"
  echo "hpc-compose OFI smoke"
  if command -v fi_info >/dev/null 2>&1; then
    fi_info || true
    record_smoke_check ofi passed "fi_info completed"
  elif [ "$required" = "1" ]; then
    record_smoke_check ofi failed "fi_info not found"
    echo "OFI smoke requires fi_info but it was not found" >&2
    exit "$EXIT_OFI_TOOL_MISSING"
  else
    record_smoke_check ofi skipped "fi_info not found"
  fi
}
