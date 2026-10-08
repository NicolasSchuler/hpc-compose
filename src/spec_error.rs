use std::path::PathBuf;

/// Marks a generic parsing or validation failure as originating from a compose
/// spec load. Specialized [`SpecError`] values remain unwrapped so their
/// structured diagnostics are preserved.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub(crate) struct SpecValidationError(#[from] anyhow::Error);

impl SpecValidationError {
    pub(crate) fn new(source: anyhow::Error) -> Self {
        Self(source)
    }
}

pub(crate) fn mark_spec_validation_error(error: anyhow::Error) -> anyhow::Error {
    if error.downcast_ref::<SpecError>().is_some()
        || error.downcast_ref::<SpecValidationError>().is_some()
    {
        error
    } else {
        SpecValidationError::new(error).into()
    }
}

#[derive(Debug, miette::Diagnostic, thiserror::Error)]
pub(crate) enum SpecError {
    #[error("spec must contain a top-level 'services' or 'steps' mapping")]
    #[diagnostic(
        code(hpc_compose::spec::missing_services),
        help("Add a top-level `services:` key with at least one service definition.")
    )]
    MissingServices,

    #[error("'{field}' must be a mapping, got {got}")]
    #[diagnostic(
        code(hpc_compose::spec::invalid_type),
        help("Ensure the field contains a YAML mapping (key: value pairs).")
    )]
    InvalidFieldType { field: String, got: String },

    #[error("'{field}' must be {expected}, got {got}")]
    #[diagnostic(code(hpc_compose::spec::invalid_authoring_type), help("{help_text}"))]
    InvalidAuthoringType {
        field: String,
        expected: String,
        got: String,
        help_text: String,
    },

    #[error("{field}: {message}")]
    #[diagnostic(code(hpc_compose::spec::invalid_raw_slurm_option), help("{help_text}"))]
    InvalidRawSlurmOption {
        field: String,
        message: String,
        help_text: String,
    },

    #[error("{scope} uses unsupported key '{key}'")]
    #[diagnostic(code(hpc_compose::spec::unsupported_key), help("{help_text}"))]
    UnsupportedServiceKey {
        scope: String,
        key: String,
        help_text: String,
    },

    #[error(
        "unsupported hpc-compose spec version '{version}'; this build supports version '{supported}'. {help_text}"
    )]
    #[diagnostic(code(hpc_compose::spec::unsupported_version), help("{help_text}"))]
    UnsupportedSpecVersion {
        version: String,
        supported: &'static str,
        help_text: String,
    },

    #[error(
        "top-level 'version' must be string \"1\" or integer 1, got {got}. Use `version: \"1\"` or omit `version` for v1 specs."
    )]
    #[diagnostic(
        code(hpc_compose::spec::invalid_version),
        help("Use `version: \"1\"` or omit `version` for v1 specs.")
    )]
    InvalidSpecVersion { got: String },

    #[error("x-slurm.artifacts.export_dir is required when x-slurm.artifacts is present")]
    #[diagnostic(
        code(hpc_compose::spec::artifacts_missing_export_dir),
        help("Add `export_dir: ./results/${{SLURM_JOB_ID}}` under `x-slurm.artifacts`.")
    )]
    ArtifactsMissingExportDir,

    #[error(
        "x-slurm.artifacts.paths entries must be absolute paths under /hpc-compose/job, got '{path}'"
    )]
    #[diagnostic(
        code(hpc_compose::spec::artifacts_invalid_path),
        help(
            "Artifact paths must start with `/hpc-compose/job/`. This directory is automatically mounted inside every service."
        )
    )]
    ArtifactsInvalidPath { path: String },

    #[error("{scope}.parallelism.{field} must be at least 1")]
    #[diagnostic(
        code(hpc_compose::spec::parallelism_non_positive),
        help("Set `tensor` and `pipeline` to positive integers under `parallelism`.")
    )]
    ParallelismNonPositive { scope: String, field: String },

    #[error("x-slurm.signal.at_seconds must be between 1 and 65535 seconds, got {value}")]
    #[diagnostic(
        code(hpc_compose::spec::signal_delay_out_of_range),
        help(
            "Slurm's --signal sig_time accepts 0-65535 seconds before the job's end time; hpc-compose requires at least 1 (0 defeats the point of an early-warning signal). Lower at_seconds or remove x-slurm.signal."
        )
    )]
    SignalDelayOutOfRange { value: u64 },

    #[error(
        "{scope}.parallelism tensor({tensor}) * pipeline({pipeline}) = {product} must equal nodes({nodes}) * gpus_per_node({gpus_per_node}) = {expected}"
    )]
    #[diagnostic(
        code(hpc_compose::spec::parallelism_gpu_mismatch),
        help(
            "Adjust `parallelism.tensor`/`parallelism.pipeline` or `nodes`/`gpus_per_node` so that tensor * pipeline equals the total GPU count (nodes * gpus_per_node)."
        )
    )]
    ParallelismGpuMismatch {
        scope: String,
        tensor: u32,
        pipeline: u32,
        nodes: u32,
        gpus_per_node: u32,
        product: u64,
        expected: u64,
    },

    #[error("x-slurm.resume.path must be an absolute host path, got '{path}'")]
    #[diagnostic(
        code(hpc_compose::spec::resume_relative_path),
        help(
            "Use an absolute path like `/shared/$USER/runs/my-run` that is visible from both the login node and compute nodes."
        )
    )]
    ResumeRelativePath { path: String },

    #[error("readiness and healthcheck are mutually exclusive for service '{service}'")]
    #[diagnostic(
        code(hpc_compose::spec::readiness_healthcheck_conflict),
        help(
            "Remove one of `readiness` or `healthcheck`. Use `readiness` for native probes or `healthcheck` for Compose-compatible syntax."
        )
    )]
    ReadinessHealthcheckConflict { service: String },

    #[error(
        "service '{service}' mixes {form_a}-form entrypoint with multi-line string command; use script or an explicit command list instead"
    )]
    #[diagnostic(
        code(hpc_compose::spec::mixed_command_forms),
        help(
            "Use either `script:` for multi-line shell, or matching `command`/`entrypoint` forms (both string or both list)."
        )
    )]
    MixedCommandForms {
        service: String,
        form_a: String,
        form_b: String,
    },

    #[error("healthcheck.test must start with CMD or CMD-SHELL for Compose compatibility")]
    #[diagnostic(
        code(hpc_compose::spec::healthcheck_invalid_test),
        help(
            "Use `[\"CMD\", \"nc\", \"-z\", \"localhost\", \"8080\"]` or `[\"CMD-SHELL\", \"curl -f http://localhost:8080/health\"]`."
        )
    )]
    HealthcheckInvalidTest,

    #[error("x-slurm.metrics.interval_seconds must be at least 1")]
    #[diagnostic(
        code(hpc_compose::spec::metrics_interval_too_low),
        help("Use a value of at least 1 second. The default is 5 seconds.")
    )]
    MetricsIntervalTooLow,

    #[error("service '{service}' sets both script and {conflict}; use only one")]
    #[diagnostic(
        code(hpc_compose::spec::script_command_conflict),
        help(
            "Remove either `script:` or the conflicting `command:`/`entrypoint:` key. `script` is shorthand for `/bin/sh -lc '<script>'`."
        )
    )]
    ScriptCommandConflict { service: String, conflict: String },

    #[error("service '{service}' env_file '{}' does not exist", path.display())]
    #[diagnostic(
        code(hpc_compose::spec::env_file_not_found),
        help(
            "env_file paths are read relative to the compose file's directory, on the machine running `hpc-compose` (the submit host) -- not inside the container and not staged to the compute node. Check the path, or commit the file if it is missing from version control."
        )
    )]
    EnvFileNotFound { service: String, path: PathBuf },

    #[error("service '{service}' env_file '{}' line {line}: {reason}", path.display())]
    #[diagnostic(
        code(hpc_compose::spec::env_file_malformed_line),
        help(
            "Each non-empty, non-comment line must be `KEY=VALUE`, optionally prefixed with `export `. Quote values containing spaces with single or double quotes."
        )
    )]
    EnvFileMalformedLine {
        service: String,
        path: PathBuf,
        line: usize,
        reason: String,
    },

    #[error(
        "service '{service}' sets both x-runtime.prepare and x-enroot.prepare; use only x-runtime.prepare for new specs"
    )]
    #[diagnostic(
        code(hpc_compose::spec::duplicate_prepare_hook),
        help(
            "`x-enroot.prepare` is a Pyxis/Enroot compatibility spelling. `x-runtime.prepare` works across all backends."
        )
    )]
    DuplicatePrepareHook { service: String },

    #[error(
        "service '{service}' uses x-enroot.prepare with runtime.backend={backend}; use x-runtime.prepare for non-Pyxis backends"
    )]
    #[diagnostic(
        code(hpc_compose::spec::enroot_prepare_requires_pyxis),
        help(
            "Switch to `x-runtime.prepare` which is backend-agnostic, or set `runtime.backend: pyxis`."
        )
    )]
    EnrootPrepareRequiresPyxis { service: String, backend: String },

    #[error(
        "depends_on condition for service '{service}' must be 'service_started', 'service_healthy', or 'service_completed_successfully', got '{got}'"
    )]
    #[diagnostic(
        code(hpc_compose::spec::invalid_dependency_condition),
        help("{help_text}")
    )]
    InvalidDependencyCondition {
        service: String,
        got: String,
        help_text: String,
    },

    #[error("environment list items must use KEY=VALUE syntax")]
    #[diagnostic(
        code(hpc_compose::spec::invalid_environment_entry),
        help(
            "Each list item under `environment:` must be a `KEY=VALUE` string, or switch to mapping form (`KEY: VALUE`)."
        )
    )]
    InvalidEnvironmentEntry,

    #[error("x-slurm.artifacts must contain at least one source path in paths or bundles")]
    #[diagnostic(
        code(hpc_compose::spec::artifacts_no_sources),
        help("Add at least one entry under `paths:` or define a named `bundles:` entry.")
    )]
    ArtifactsNoSources,

    #[error("x-slurm.artifacts.paths must not read from /hpc-compose/job/artifacts")]
    #[diagnostic(
        code(hpc_compose::spec::artifacts_reads_export_tree),
        help(
            "Artifact collection sources must not read from the export directory itself. Use a different `/hpc-compose/job/` subpath."
        )
    )]
    ArtifactsReadsExportTree,

    #[error("x-slurm.resume.path must be a host path, not a container-visible /hpc-compose path")]
    #[diagnostic(
        code(hpc_compose::spec::resume_container_path),
        help(
            "Use an absolute host path like `/shared/$USER/runs/my-run` that is visible from both the login node and compute nodes."
        )
    )]
    ResumeContainerPath { path: String },

    #[error(
        "healthcheck.{field} is not supported; use healthcheck.timeout or explicit readiness instead"
    )]
    #[diagnostic(
        code(hpc_compose::spec::healthcheck_unsupported_field),
        help(
            "Only `test`, `timeout`, and `disable` are supported in `healthcheck`. Use the native `readiness` block for interval/retries/start_period semantics."
        )
    )]
    HealthcheckUnsupportedField { service: String, field: String },

    #[error("{field} value '{value}' is not a valid Slurm time limit")]
    #[diagnostic(
        code(hpc_compose::spec::invalid_slurm_time),
        help(
            "Use one of Slurm's `--time` formats: minutes (`90`), MM:SS (`90:00`), HH:MM:SS (`1:00:00`), D-HH (`1-00`), D-HH:MM (`1-00:30`), or D-HH:MM:SS (`1-00:30:00`). A bare `1h`/`30m` is not accepted; write `1h` as `1:00:00` and `30m` as `30`."
        )
    )]
    InvalidSlurmTime { field: String, value: String },

    #[error("{field} value '{value}' is not a valid Slurm memory size")]
    #[diagnostic(
        code(hpc_compose::spec::invalid_slurm_memory),
        help(
            "Write a whole number with an optional K, M, G or T suffix: `4000` (mebibytes), `512M` or `32G`. Slurm does not accept fractions such as `1.5G`; write `1536M` instead."
        )
    )]
    InvalidSlurmMemory { field: String, value: String },

    #[error("{field} has an invalid GPU request '{value}': {problem}")]
    #[diagnostic(
        code(hpc_compose::spec::invalid_gpu_gres),
        help(
            "Write GPU GRES entries as `gpu`, `gpu:<count>` or `gpu:<type>:<count>` with a whole count of at least 1, for example `gpu:2` or `gpu:a100:4`."
        )
    )]
    InvalidGpuGres {
        field: String,
        value: String,
        problem: String,
    },

    #[error("{field} has an invalid mount '{value}': {problem}")]
    #[diagnostic(
        code(hpc_compose::spec::invalid_mount_syntax),
        help(
            "Use `host_path:container_path[:ro|rw]`, e.g. `./data:/workspace/data` or `/scratch/models:/models:ro`. The container path must be absolute and the optional mode must be `ro` or `rw`."
        )
    )]
    InvalidMountSyntax {
        field: String,
        value: String,
        problem: String,
    },

    #[error("{scope} sets both gpus and a gpu gres request; they are contradictory")]
    #[diagnostic(
        code(hpc_compose::spec::gpus_gres_conflict),
        help(
            "Slurm renders `--gres` and ignores `gpus` when both are set. Keep only one: either `gpus: <n>` for a simple count, or `gres: gpu:<type?>:<n>` for a typed request."
        )
    )]
    GpusGresConflict { scope: String },

    #[error("x-slurm.notify.email.on includes 'array_tasks', but x-slurm.array is not set")]
    #[diagnostic(
        code(hpc_compose::spec::array_tasks_requires_array),
        help(
            "`array_tasks` tells Slurm to mail once per array task, so it only makes sense for a job array. Add `x-slurm.array: \"0-9\"` (or your index range), or remove `array_tasks` from `x-slurm.notify.email.on`."
        )
    )]
    ArrayTasksRequiresArray,

    #[error("{field} must not be empty")]
    #[diagnostic(
        code(hpc_compose::spec::empty_field),
        help("Provide a non-empty value or remove the field if it is optional.")
    )]
    EmptyField { field: String },

    #[error("missing variable '{name}'")]
    #[diagnostic(
        code(hpc_compose::spec::missing_variable),
        help(
            "Set {name} in the process environment or in .env next to the compose file. Use ${{{name}:-default}} for an intentional default, or $$ for a literal dollar sign."
        )
    )]
    MissingVariable { name: String },

    #[error("{message}")]
    #[diagnostic(code(hpc_compose::spec::required_variable_unset), help("{help_text}"))]
    RequiredVariableUnset {
        name: String,
        message: String,
        help_text: String,
    },

    #[error("failed to load compose spec from {}", path.display())]
    #[diagnostic(
        code(hpc_compose::spec::load_failed),
        help(
            "Ensure the file exists and contains valid YAML. Run `hpc-compose schema` to see the expected structure."
        )
    )]
    LoadFailed {
        path: PathBuf,
        #[source]
        source: anyhow::Error,
    },

    #[error("compose spec not found at {}", path.display())]
    #[diagnostic(
        code(hpc_compose::spec::file_not_found),
        help(
            "No spec file at that path. Create one with `hpc-compose new` (run `hpc-compose new --help` for templates) or scaffold it interactively with `hpc-compose evolve`. The default path is `compose.yaml`; pass `-f <path>` to point elsewhere."
        )
    )]
    SpecFileNotFound { path: PathBuf },
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::io;

    use miette::Diagnostic;

    use super::*;

    fn load_failed_error() -> SpecError {
        SpecError::LoadFailed {
            path: PathBuf::from("missing.yaml"),
            source: io::Error::new(io::ErrorKind::NotFound, "missing file").into(),
        }
    }

    #[test]
    fn mark_spec_validation_error_wraps_generic_errors_transparently() {
        let error = anyhow::anyhow!("invalid semantic value").context("while validating service");
        let expected_chain = format!("{error:#}");

        let marked = mark_spec_validation_error(error);

        assert!(marked.downcast_ref::<SpecValidationError>().is_some());
        assert_eq!(format!("{marked:#}"), expected_chain);
    }

    #[test]
    fn mark_spec_validation_error_preserves_specialized_errors() {
        let error = anyhow::Error::from(SpecError::MissingServices)
            .context("while loading the compose file");
        let expected_chain = format!("{error:#}");

        let marked = mark_spec_validation_error(error);

        assert!(marked.downcast_ref::<SpecError>().is_some());
        assert!(marked.downcast_ref::<SpecValidationError>().is_none());
        assert_eq!(format!("{marked:#}"), expected_chain);
    }

    #[test]
    fn mark_spec_validation_error_is_idempotent() {
        let marked_once = mark_spec_validation_error(anyhow::anyhow!("invalid placement"))
            .context("while planning the compose file");
        let expected_chain = format!("{marked_once:#}");

        let marked_twice = mark_spec_validation_error(marked_once);

        assert!(marked_twice.downcast_ref::<SpecValidationError>().is_some());
        assert_eq!(format!("{marked_twice:#}"), expected_chain);
    }

    #[test]
    fn spec_error_variants_expose_expected_diagnostic_metadata() {
        let invalid_type = SpecError::InvalidFieldType {
            field: "services".into(),
            got: "sequence".into(),
        };
        assert_eq!(
            invalid_type.to_string(),
            "'services' must be a mapping, got sequence"
        );
        assert_eq!(
            invalid_type.code().expect("invalid type code").to_string(),
            "hpc_compose::spec::invalid_type"
        );
        assert!(
            invalid_type
                .help()
                .expect("invalid type help")
                .to_string()
                .contains("YAML mapping")
        );
        assert!(invalid_type.url().is_none());
        assert!(invalid_type.source_code().is_none());
        assert!(invalid_type.labels().is_none());
        assert!(invalid_type.related().is_none());
        assert!(invalid_type.diagnostic_source().is_none());

        let unsupported = SpecError::UnsupportedServiceKey {
            scope: "service 'api'".into(),
            key: "build".into(),
            help_text: "Use image instead.".into(),
        };
        assert_eq!(
            unsupported
                .code()
                .expect("unsupported key code")
                .to_string(),
            "hpc_compose::spec::unsupported_key"
        );
        assert_eq!(
            unsupported
                .help()
                .expect("unsupported key help")
                .to_string(),
            "Use image instead."
        );
    }

    #[test]
    fn required_variable_unset_variant_exposes_message_and_help() {
        let err = SpecError::RequiredVariableUnset {
            name: "HF_TOKEN".into(),
            message: "'HF_TOKEN' is required: set a token".into(),
            help_text: "Set `HF_TOKEN` before running this command.".into(),
        };
        assert_eq!(err.to_string(), "'HF_TOKEN' is required: set a token");
        assert_eq!(
            err.code().expect("required variable code").to_string(),
            "hpc_compose::spec::required_variable_unset"
        );
        assert!(
            err.help()
                .expect("required variable help")
                .to_string()
                .contains("HF_TOKEN")
        );
    }

    #[test]
    fn load_failed_variant_exposes_source_and_help() {
        let err = load_failed_error();
        assert!(err.source().is_some());
        assert_eq!(
            err.code().expect("load failed code").to_string(),
            "hpc_compose::spec::load_failed"
        );
        assert!(
            err.help()
                .expect("load failed help")
                .to_string()
                .contains("Ensure the file exists")
        );
    }
}
