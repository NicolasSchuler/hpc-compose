//! Spec field validation, duration parsing, Slurm syntax checks, and root key allowlists.

mod duration;
mod paths;
mod regex_ere;
mod root_keys;
mod slurm_syntax;

pub use self::duration::{
    SpecDuration, parse_short_duration, parse_slurm_time_limit, parse_spec_duration,
};
pub(super) use self::duration::{parse_duration_seconds, validate_slurm_time_format};
pub(super) use self::paths::{
    normalize_artifact_path, parse_healthcheck_argv, parse_http_probe, parse_nc_probe,
    validate_artifact_bundle_name, validate_artifact_path, validate_mount_syntax,
    validate_resume_path, validate_service_assert_artifact_pattern, validate_slurm_log_pattern,
    validate_stage_path,
};
pub(super) use self::regex_ere::{validate_phase_identifier, validate_portable_phase_ere};
pub(super) use self::root_keys::{explain_authoring_type_error, validate_root};
pub(crate) use self::slurm_syntax::gres_gpu_count;
pub use self::slurm_syntax::gres_requests_gpu;
pub(super) use self::slurm_syntax::{
    validate_gpu_gres, validate_gpus_gres_conflict, validate_gpus_per_node_gres,
    validate_hint_cpu_bind, validate_positive_u32, validate_safe_env_name,
    validate_sbatch_safe_string, validate_sbatch_safe_strings, validate_service_name,
    validate_service_script, validate_shell_hook_script, validate_slurm_array_spec,
    validate_slurm_job_id, validate_slurm_memory_size,
};

const ROOT_ALLOWED_KEYS: &[&str] = &[
    "environment",
    "extends",
    "modules",
    "name",
    "runtime",
    "secrets",
    "services",
    "slurm",
    "spack",
    "version",
];

const SERVICE_ALLOWED_KEYS: &[&str] = &[
    "assert",
    "command",
    "depends_on",
    "entrypoint",
    "env_file",
    "environment",
    "extends",
    "image",
    "modules",
    "prepare",
    "read_only",
    "readiness",
    "script",
    "slurm",
    "spack",
    "volumes",
    "working_dir",
    "wrap",
];

pub(super) fn default_true() -> bool {
    true
}
