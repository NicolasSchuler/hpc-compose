//! Layer-0 render leaf emitting the in-job telemetry sampler helpers.
//!
//! Static Bash and Python helpers live in `src/render/shell/` so they are
//! checked directly by `shellcheck` and `python3 -m py_compile` (`ARCH-11`),
//! while metrics file names come from [`crate::tracked_paths::MetricsFile`]
//! (`ARCH-16`).

use crate::job::measurements::CURRENT_SAMPLER_PROTOCOL;
use crate::tracked_paths::MetricsFile;

const JSON_HELPERS: &str = include_str!("shell/json.bash");
const METRICS_TIMEOUT_HELPERS: &str = include_str!("shell/metrics_timeout.bash");
const METRICS_CPU_HELPERS: &str = include_str!("shell/metrics_cpu.bash");
const METRICS_GPU_HELPERS_TEMPLATE: &str = include_str!("shell/metrics_gpu.bash");
const METRICS_CORE_TEMPLATE: &str = include_str!("shell/metrics_core.bash");
const AMD_SMI_ROWS_PY: &str = include_str!("shell/amd_smi_rows.py");

pub(super) fn render_metrics_helpers(out: &mut String) {
    let amd_py = AMD_SMI_ROWS_PY.trim_end_matches('\n');
    let gpu_helpers = METRICS_GPU_HELPERS_TEMPLATE.replace("@AMD_SMI_ROWS_PY@", amd_py);
    let core = METRICS_CORE_TEMPLATE
        .replace("@JSON_HELPERS@", JSON_HELPERS.trim_end_matches('\n'))
        .replace(
            "@METRICS_TIMEOUT_HELPERS@",
            METRICS_TIMEOUT_HELPERS.trim_end_matches('\n'),
        )
        .replace("@METRICS_GPU_HELPERS@", gpu_helpers.trim_end_matches('\n'))
        .replace(
            "@METRICS_CPU_HELPERS@",
            METRICS_CPU_HELPERS.trim_end_matches('\n'),
        )
        .replace("@METRICS_GPU_FILE@", MetricsFile::Gpu.file_name())
        .replace(
            "@METRICS_GPU_PROCESSES_FILE@",
            MetricsFile::GpuProcesses.file_name(),
        )
        .replace("@METRICS_CPU_FILE@", MetricsFile::Cpu.file_name())
        .replace("@SAMPLER_PROTOCOL@", &CURRENT_SAMPLER_PROTOCOL.to_string());

    out.push_str(METRICS_TIMEOUT_HELPERS);
    out.push('\n');
    out.push_str(&gpu_helpers);
    out.push('\n');
    out.push_str(METRICS_CPU_HELPERS);
    out.push('\n');
    out.push_str(&core);
    out.push('\n');
}

#[cfg(test)]
mod tests {
    use super::{JSON_HELPERS, render_metrics_helpers};
    use crate::job::measurements::CURRENT_SAMPLER_PROTOCOL;
    use crate::tracked_paths::MetricsFile;
    use std::process::Command;

    #[test]
    fn rendered_metrics_helpers_emit_sampler_protocol_and_disable_gpu_collector_on_cpu_only_jobs() {
        let mut script = String::new();
        render_metrics_helpers(&mut script);
        assert!(
            script.contains(&format!(
                "\"sampler_protocol\": {CURRENT_SAMPLER_PROTOCOL},"
            )),
            "write_metrics_meta must emit current sampler_protocol"
        );
        assert!(
            !script.contains("@SAMPLER_PROTOCOL@"),
            "rendered metrics helpers must substitute @SAMPLER_PROTOCOL@"
        );
        assert!(
            script.contains("disable_gpu_collector_no_gpus"),
            "rendered metrics helpers must handle CPU-only jobs without GPU degradation"
        );

        let tmp = tempfile::tempdir().expect("tmpdir");
        let driver = format!(
            r#"set -euo pipefail
JOB_DIR="{job_dir}"
METRICS_DIR="$JOB_DIR/metrics"
mkdir -p "$METRICS_DIR"
METRICS_META_FILE="$METRICS_DIR/{meta_file}"
METRICS_WARNINGS_FILE="$METRICS_DIR/warnings.log"
METRICS_INTERVAL_SECONDS=5
SAMPLER_PID=""
METRICS_TICK_TIMEOUT_SECONDS=10
HPC_COMPOSE_NODE_COUNT=1
GPU_COLLECTOR_ENABLED=1
GPU_COLLECTOR_AVAILABLE=0
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COLLECTOR_NOTE=""
GPU_COVERAGE_SCOPE="unknown"
GPU_COVERAGE_EXPECTED_NODES=1
GPU_COVERAGE_OBSERVED_NODES=0
GPU_COVERAGE_DEGRADED=0
GPU_COVERAGE_REASON=""
SLURM_COLLECTOR_ENABLED=0
SLURM_COLLECTOR_AVAILABLE=0
SLURM_COLLECTOR_LAST_SAMPLED_AT=""
SLURM_COLLECTOR_NOTE=""
CPU_COLLECTOR_ENABLED=1
CPU_COLLECTOR_AVAILABLE=1
CPU_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COLLECTOR_NOTE=""
CPU_COVERAGE_SCOPE="allocation"
CPU_COVERAGE_EXPECTED_NODES=1
CPU_COVERAGE_OBSERVED_NODES=1
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_REASON=""
GPU_METRICS_FILE="$METRICS_DIR/{gpu_file}"
GPU_PROCESSES_FILE="$METRICS_DIR/{gpu_procs_file}"
COVERAGE_METRICS_FILE="$METRICS_DIR/{cov_file}"
{json_helpers}
{script}
unset SLURM_JOB_GPUS SLURM_STEP_GPUS CUDA_VISIBLE_DEVICES ROCR_VISIBLE_DEVICES HIP_VISIBLE_DEVICES HPC_COMPOSE_GPU_REQUESTED
job_has_no_gpus_allocated
disable_gpu_collector_no_gpus
"#,
            job_dir = tmp.path().display(),
            meta_file = MetricsFile::Meta.file_name(),
            gpu_file = MetricsFile::Gpu.file_name(),
            gpu_procs_file = MetricsFile::GpuProcesses.file_name(),
            cov_file = MetricsFile::Coverage.file_name(),
            json_helpers = JSON_HELPERS,
        );
        let output = Command::new("bash")
            .arg("-c")
            .arg(&driver)
            .output()
            .expect("run bash metrics helper test");
        assert!(
            output.status.success(),
            "bash driver failed: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        let meta_raw =
            std::fs::read_to_string(MetricsFile::Meta.path_in(&tmp.path().join("metrics")))
                .expect("read meta.json");
        let meta: serde_json::Value = serde_json::from_str(&meta_raw).expect("parse meta.json");
        assert_eq!(meta["sampler_protocol"], 1);
        assert_eq!(meta["coverage_bytes"], 0);
        let gpu = &meta["collectors"][0];
        assert_eq!(gpu["name"], "gpu");
        assert_eq!(gpu["enabled"], false);
        assert_eq!(gpu["coverage"]["degraded"], false);
        assert_eq!(gpu["note"], "no GPU on this job");
    }
}
