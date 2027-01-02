use std::fs;
use std::path::{Path, PathBuf};

use super::cli_runner::write_script;

pub(crate) fn write_fake_enroot(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("fake-enroot.sh");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
cmd="${1:-}"
shift || true
case "$cmd" in
  import)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output)
          output="$2"
          shift 2
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  create)
    name=""
    while (($#)); do
      case "$1" in
        -n|--name)
          name="$2"
          shift 2
          ;;
        -f|--force)
          shift
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$ENROOT_DATA_PATH/$name"
    ;;
  start)
    image=""
    declare -a mounts=()
    declare -a envs=()
    while (($#)); do
      case "$1" in
        --mount)
          mounts+=("$2")
          shift 2
          ;;
        --env)
          envs+=("$2")
          shift 2
          ;;
        --root|--rw)
          shift
          ;;
        --*)
          shift
          ;;
        *)
          image="$1"
          shift
          break
          ;;
      esac
    done
    if [[ "$image" != */* && "$image" != *.sqsh && "$image" != *.squashfs ]]; then
      exit 0
    fi
    declare -a cmd=("$@")
    for pair in "${envs[@]-}"; do
      [[ -z "$pair" ]] && continue
      key="${pair%%=*}"
      value="${pair#*=}"
      for mount in "${mounts[@]-}"; do
        [[ -z "$mount" ]] && continue
        host="${mount%%:*}"
        rest="${mount#*:}"
        container="${rest%%:*}"
        value="${value//$container/$host}"
      done
      export "$key=$value"
    done
    if [[ ${#cmd[@]} -eq 0 ]]; then
      exit 0
    fi
    for i in "${!cmd[@]}"; do
      value="${cmd[$i]}"
      for mount in "${mounts[@]-}"; do
        [[ -z "$mount" ]] && continue
        host="${mount%%:*}"
        rest="${mount#*:}"
        container="${rest%%:*}"
        value="${value//$container/$host}"
      done
      cmd[$i]="$value"
    done
    if [[ ${#cmd[@]} -ge 3 && "${cmd[0]}" == "/bin/sh" && "${cmd[1]}" == "-lc" ]]; then
      script="${cmd[2]}"
      for mount in "${mounts[@]-}"; do
        [[ -z "$mount" ]] && continue
        host="${mount%%:*}"
        rest="${mount#*:}"
        container="${rest%%:*}"
        script="${script//$container/$host}"
      done
      declare -a args=("${cmd[@]:3}")
      if [[ ${#args[@]} -eq 0 ]]; then
        exec /bin/sh -lc "$script"
      fi
      exec /bin/sh -lc "$script" "${args[@]}"
    fi
    exec "${cmd[@]}"
    ;;
  export)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output)
          output="$2"
          shift 2
          ;;
        -f|--force)
          shift
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  remove)
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
"#,
    );
    path
}

pub(crate) fn write_fake_module(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let path = tmpdir.join("module");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
"#,
            log_path.display()
        ),
    );
    path
}

pub(crate) fn write_fake_nvidia_smi(
    tmpdir: &Path,
    gpu_output_file: &Path,
    process_output_file: &Path,
) -> PathBuf {
    let path = tmpdir.join("nvidia-smi");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
case "$*" in
  *"--query-gpu="*)
    cat '{}'
    ;;
  *"--query-compute-apps="*)
    cat '{}'
    ;;
  *)
    echo "unsupported query" >&2
    exit 1
    ;;
esac
"#,
            gpu_output_file.display(),
            process_output_file.display()
        ),
    );
    path
}

/// Writes the metrics a job-local sampler leaves for one RTX 4090 sampled
/// every five seconds for two minutes from `started_at`: idle at 60 W for the
/// first `idle_seconds`, then at `busy_util_pct` and 300 W.
///
/// `started_at` must fall on 2023-11-14 (UTC), the date the sample timestamps
/// are written with.
pub(crate) fn write_gpu_sampler_output(
    job_dir: &Path,
    started_at: u64,
    idle_seconds: u64,
    busy_util_pct: u32,
) {
    const SECONDS_PER_DAY: u64 = 86_400;
    assert_eq!(
        started_at / SECONDS_PER_DAY,
        19_675,
        "started_at must fall on 2023-11-14 UTC"
    );
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let coverage = serde_json::json!({
        "scope": "allocation",
        "expected_nodes": 1,
        "observed_nodes": 1,
        "degraded": false,
        "notes": []
    });
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [
                {"name": "gpu", "enabled": true, "available": true, "coverage": coverage}
            ]
        })
        .to_string(),
    )
    .expect("meta.json");
    let mut gpu_lines = String::new();
    let mut coverage_lines = String::new();
    for offset in (0..=120_u64).step_by(5) {
        let ts = started_at + offset;
        let clock = ts % SECONDS_PER_DAY;
        let at = format!(
            "2023-11-14T{:02}:{:02}:{:02}Z",
            clock / 3600,
            clock % 3600 / 60,
            clock % 60
        );
        let (util, power) = if offset < idle_seconds {
            (0, 60.0)
        } else {
            (busy_util_pct, 300.0)
        };
        gpu_lines.push_str(&format!(
            "{{\"sampled_at\":\"{at}\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"name\":\"NVIDIA RTX 4090\",\"utilization_gpu\":\"{util}\",\"utilization_memory\":\"40\",\"memory_used_mib\":\"12000\",\"memory_total_mib\":\"24564\",\"temperature_c\":\"55\",\"power_draw_w\":\"{power:.1}\",\"power_limit_w\":\"450.0\"}}\n"
        ));
        coverage_lines.push_str(&format!(
            "{{\"sampled_at\":\"{at}\",\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
        ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");
    fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).expect("coverage.jsonl");
}

pub(crate) fn write_fake_sif_runtime(tmpdir: &Path, name: &str, log_path: &Path) -> PathBuf {
    let path = tmpdir.join(name);
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
cmd="${{1:-}}"
shift || true
case "$cmd" in
  build)
    sandbox=0
    positional=()
    for arg in "$@"; do
      case "$arg" in
        --sandbox)
          sandbox=1
          ;;
        --force|--fakeroot)
          ;;
        --*)
          ;;
        *)
          positional+=("$arg")
          ;;
      esac
    done
    output="${{positional[0]:-}}"
    if [[ -z "$output" ]]; then
      echo "missing build output" >&2
      exit 2
    fi
    if [[ "$sandbox" == "1" ]]; then
      mkdir -p "$output"
    else
      mkdir -p "$(dirname "$output")"
      touch "$output"
    fi
    ;;
  exec|run)
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
"#,
            log_path.display()
        ),
    );
    path
}
