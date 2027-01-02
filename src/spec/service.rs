//! Per-service compose definitions, commands, dependencies, prepare, and assertions.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::env::{EnvFileSpec, EnvironmentSpec, ModuleEnvSpec, SoftwareEnvConfig};
use super::healthcheck::ReadinessSpec;
use super::interpolate::{
    InterpolationMode, InterpolationVars, ParseEnvFileError, interpolate_optional_string,
    interpolate_string, interpolate_vec_strings, job_time_variable_reference, parse_env_file,
};
use super::slurm::ServiceSlurmConfig;
use super::validation::{
    SpecDuration, default_true, validate_mount_syntax, validate_service_assert_artifact_pattern,
    validate_service_script,
};
use crate::spec_error::SpecError;
use crate::suggest;

/// One service entry from the compose file.
#[derive(Debug, Clone, Deserialize)]
pub struct ServiceSpec {
    /// Container image reference or `.sqsh` / `.sif` path.
    #[serde(default)]
    pub image: Option<String>,
    /// Optional command override passed to the container or host runner.
    #[serde(default)]
    pub command: Option<CommandSpec>,
    /// Optional entrypoint override replacing the image default entrypoint.
    #[serde(default)]
    pub entrypoint: Option<CommandSpec>,
    /// Optional overlay-friendly command wrapper (e.g. a profiler such as
    /// `nsys profile ...` or `perf stat --`) prepended to the resolved service
    /// command without duplicating the base `command:` or `script:`.
    #[serde(default)]
    pub wrap: Option<CommandSpec>,
    /// Multi-line shell script executed via `/bin/sh -lc`.
    #[serde(default)]
    pub script: Option<String>,
    /// One or more `.env` files read from the project directory at submit time.
    #[serde(default)]
    pub env_file: Option<EnvFileSpec>,
    /// Service environment variables in mapping or `KEY=VALUE` list form.
    #[serde(default)]
    pub environment: EnvironmentSpec,
    /// Per-service environment modules to load before launching the step.
    #[serde(default)]
    pub modules: ModuleEnvSpec,
    /// Optional per-service Spack environment view path.
    #[serde(default)]
    pub spack: Option<String>,
    /// Bind mounts (`host_path:container_path[:ro|rw]`).
    #[serde(default)]
    pub volumes: Vec<String>,
    /// Container working directory override.
    #[serde(rename = "working_dir", default)]
    pub working_dir: Option<String>,
    /// Mount the container root filesystem read-only (Pyxis `--container-readonly`;
    /// Apptainer/Singularity rootfs is read-only by default).
    #[serde(default)]
    pub read_only: bool,
    /// Upstream service ordering and condition dependencies.
    #[serde(default)]
    pub depends_on: DependsOnSpec,
    /// Native readiness probe configuration.
    #[serde(default)]
    pub readiness: Option<ReadinessSpec>,
    /// Post-run service assertion checks (`assert:`).
    #[serde(rename = "assert", default)]
    pub assertions: Option<ServiceAssertSpec>,
    /// Per-service image customization steps executed during `prepare`.
    #[serde(default)]
    pub prepare: Option<PrepareSpec>,
    /// Per-service `slurm` step resources, placement, hooks, and failure policy.
    #[serde(default)]
    pub slurm: ServiceSlurmConfig,
}

/// Per-service post-run assertion contract.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceAssertSpec {
    /// Expected service exit code (`0..=255`).
    #[serde(default)]
    pub exit_code: Option<u16>,
    /// Artifact glob pattern that must match at least one produced file under `/hpc-compose/job`.
    #[serde(default)]
    pub artifacts_contain: Option<String>,
    /// Upper bound on how long the service is allowed to run.
    #[serde(default)]
    pub max_duration: Option<SpecDuration>,
}

impl ServiceAssertSpec {
    /// Returns true when at least one assertion is configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.exit_code.is_none() && self.artifacts_contain.is_none() && self.max_duration.is_none()
    }

    /// Returns `max_duration` in whole seconds, when configured.
    #[must_use]
    pub fn max_duration_seconds(&self) -> Option<u64> {
        self.max_duration.map(SpecDuration::as_seconds)
    }

    /// Returns the container-rooted artifact glob used by the runtime script.
    ///
    /// Relative patterns resolve under `/hpc-compose/job`.
    #[must_use]
    pub fn normalized_artifacts_contain(&self) -> Option<String> {
        self.artifacts_contain
            .as_deref()
            .map(normalize_service_assert_artifact_pattern)
    }

    pub(super) fn validate(&self, service_name: &str) -> Result<()> {
        if self.is_empty() {
            bail!("service '{service_name}' assert must configure at least one assertion");
        }
        if let Some(exit_code) = self.exit_code
            && exit_code > 255
        {
            bail!("service '{service_name}' assert.exit_code must be between 0 and 255");
        }
        if let Some(pattern) = self.artifacts_contain.as_deref() {
            validate_service_assert_artifact_pattern(
                pattern,
                &format!("service '{service_name}' assert.artifacts_contain"),
            )?;
        }
        if matches!(self.max_duration.map(SpecDuration::as_seconds), Some(0)) {
            bail!("service '{service_name}' assert.max_duration must be at least 1 second");
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_optional_string(&mut self.artifacts_contain, vars)?;
        Ok(())
    }
}

fn normalize_service_assert_artifact_pattern(value: &str) -> String {
    if value.starts_with('/') {
        value.to_string()
    } else {
        crate::tracked_paths::under_job_container_dir(value)
    }
}

/// Image customization for rebuilding a runtime artifact on the login node.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareSpec {
    /// Shell commands executed inside the container to build the prepared artifact.
    #[serde(default)]
    pub commands: Vec<String>,
    /// Bind mounts mounted temporarily while running prepare commands.
    #[serde(default)]
    pub mounts: Vec<String>,
    /// Environment variables exposed while running prepare commands.
    #[serde(default)]
    pub env: EnvironmentSpec,
    /// Run prepare commands as container root when `true`.
    #[serde(default = "default_true")]
    pub root: bool,
}

/// Accepted `depends_on` shapes.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(untagged)]
pub enum DependsOnSpec {
    /// No dependencies were declared.
    #[default]
    None,
    /// Compose list shorthand, which implies `service_started`.
    List(Vec<String>),
    /// Mapping form with explicit dependency conditions.
    Map(BTreeMap<String, DependsOnConditionSpec>),
}

/// Dependency condition declared for one dependency edge.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DependsOnConditionSpec {
    /// Required Compose condition (`service_started`, `service_healthy`, or `service_completed_successfully`).
    #[serde(default)]
    pub condition: Option<String>,
}

/// Normalized dependency conditions understood by the planner.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DependencyCondition {
    /// Wait only until the upstream service is started.
    ServiceStarted,
    /// Wait until the upstream service reports readiness.
    ServiceHealthy,
    /// Wait until the upstream service exits successfully.
    ServiceCompletedSuccessfully,
}

impl DependencyCondition {
    /// Returns the canonical Compose YAML token for this condition.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ServiceStarted => "service_started",
            Self::ServiceHealthy => "service_healthy",
            Self::ServiceCompletedSuccessfully => "service_completed_successfully",
        }
    }
}

/// A normalized service dependency edge.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceDependency {
    /// Name of the upstream service that must satisfy `condition`.
    pub name: String,
    /// Readiness or lifecycle condition required from the upstream service.
    pub condition: DependencyCondition,
    /// `true` when the author omitted the condition (list-form `depends_on` or
    /// mapping form without an explicit `condition:` key). Lint uses this to
    /// recommend making the implicit `service_started` default explicit.
    #[serde(default)]
    pub implicit: bool,
}

/// Accepted command or entrypoint syntaxes.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(untagged)]
pub enum CommandSpec {
    /// Shell form command.
    String(String),
    /// Exec form argv vector.
    Vec(Vec<String>),
}

impl DependsOnSpec {
    /// Normalizes the dependency declaration into explicit dependency edges.
    ///
    /// # Errors
    ///
    /// Returns an error when a dependency condition uses an unsupported value.
    pub fn entries(&self) -> Result<Vec<ServiceDependency>> {
        match self {
            DependsOnSpec::None => Ok(Vec::new()),
            DependsOnSpec::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for name in items {
                    out.push(ServiceDependency {
                        name: name.clone(),
                        condition: DependencyCondition::ServiceStarted,
                        implicit: true,
                    });
                }
                Ok(out)
            }
            DependsOnSpec::Map(items) => {
                let mut out = Vec::with_capacity(items.len());
                for (name, cfg) in items {
                    let (condition, implicit) = match cfg.condition.as_deref() {
                        None => (DependencyCondition::ServiceStarted, true),
                        Some("service_started") => (DependencyCondition::ServiceStarted, false),
                        Some("service_healthy") => (DependencyCondition::ServiceHealthy, false),
                        Some("service_completed_successfully") => {
                            (DependencyCondition::ServiceCompletedSuccessfully, false)
                        }
                        Some(other) => {
                            let candidates = [
                                "service_started",
                                "service_healthy",
                                "service_completed_successfully",
                            ];
                            let help_text = match suggest::nearest_default(other, &candidates) {
                                Some(s) => format!(
                                    "Use one of the three supported Compose dependency conditions. Did you mean \"{s}\"?"
                                ),
                                None => {
                                    "Use one of the three supported Compose dependency conditions."
                                        .to_string()
                                }
                            };
                            return Err(SpecError::InvalidDependencyCondition {
                                service: name.clone(),
                                got: other.to_string(),
                                help_text,
                            }
                            .into());
                        }
                    };
                    out.push(ServiceDependency {
                        name: name.clone(),
                        condition,
                        implicit,
                    });
                }
                Ok(out)
            }
        }
    }

    /// Returns only the dependency names, discarding their conditions.
    ///
    /// # Errors
    ///
    /// Propagates errors from [`DependsOnSpec::entries`] when the dependency
    /// declaration uses unsupported conditions.
    pub fn names(&self) -> Result<Vec<String>> {
        let entries = self.entries()?;
        Ok(entries.into_iter().map(|entry| entry.name).collect())
    }
}

impl CommandSpec {
    /// Returns `true` when this command uses shell-string form.
    #[must_use]
    pub fn is_string(&self) -> bool {
        matches!(self, CommandSpec::String(_))
    }

    /// Returns the shell-form string when this command uses string form.
    #[must_use]
    pub fn as_string(&self) -> Option<&str> {
        match self {
            CommandSpec::String(value) => Some(value),
            CommandSpec::Vec(_) => None,
        }
    }

    /// Returns the exec-form argv when this command uses vector form.
    #[must_use]
    pub fn as_vec(&self) -> Option<&[String]> {
        match self {
            CommandSpec::String(_) => None,
            CommandSpec::Vec(value) => Some(value),
        }
    }

    fn interpolate_if_vec(&mut self, vars: &InterpolationVars) -> Result<()> {
        match self {
            CommandSpec::String(_) => Ok(()),
            CommandSpec::Vec(items) => {
                for item in items.iter_mut() {
                    *item = interpolate_string(item, vars)?;
                }
                Ok(())
            }
        }
    }

    fn interpolate_all(&mut self, vars: &InterpolationVars) -> Result<()> {
        match self {
            CommandSpec::String(raw) => {
                *raw = interpolate_string(raw, vars)?;
                Ok(())
            }
            CommandSpec::Vec(items) => {
                for item in items.iter_mut() {
                    *item = interpolate_string(item, vars)?;
                }
                Ok(())
            }
        }
    }
}

impl ServiceSpec {
    /// Rejects job-time variables in fields that are interpolated on the
    /// submission host and then passed literally: the value would be
    /// frozen at load time, or the load fails on a variable that only the job
    /// sets. An escaped `$$VAR` is no remedy, because exec-form arguments and
    /// environment values are never expanded at job time.
    fn reject_job_time_variables(&self) -> Result<()> {
        let mut fields = Vec::new();
        for (label, spec) in [("command", &self.command), ("entrypoint", &self.entrypoint)] {
            if let Some(CommandSpec::Vec(items)) = spec {
                fields.extend(
                    items
                        .iter()
                        .enumerate()
                        .map(|(index, item)| (format!("{label}[{index}]"), item.as_str())),
                );
            }
        }
        if let Some(wrap) = &self.wrap {
            match wrap {
                CommandSpec::String(raw) => fields.push(("wrap".to_string(), raw.as_str())),
                CommandSpec::Vec(items) => fields.extend(
                    items
                        .iter()
                        .enumerate()
                        .map(|(index, item)| (format!("wrap[{index}]"), item.as_str())),
                ),
            }
        }
        match &self.environment {
            EnvironmentSpec::None => {}
            EnvironmentSpec::Map(map) => fields.extend(
                map.iter()
                    .map(|(key, value)| (format!("environment.{key}"), value.as_str())),
            ),
            EnvironmentSpec::List(items) => fields.extend(items.iter().filter_map(|item| {
                let (key, value) = item.split_once('=')?;
                Some((format!("environment.{key}"), value))
            })),
        }
        fields.extend(
            self.slurm
                .env
                .iter()
                .map(|(key, value)| (format!("slurm.env.{key}"), value.as_str())),
        );
        for (field, value) in fields {
            if let Some(name) = job_time_variable_reference(value) {
                bail!(
                    "{field} references ${name}, which is set only inside the running job, but this field is interpolated on the submission host when the spec is loaded and passed to the job literally; read ${name} at run time in a string-form command or script (for example `python train.py --rank ${name}`) or in the program itself"
                );
            }
        }
        Ok(())
    }

    /// Returns the normalized host-side software environment assembled from
    /// this service's `modules`, `spack`, and `slurm.env`.
    #[must_use]
    pub fn software_env(&self) -> SoftwareEnvConfig {
        SoftwareEnvConfig::from_v2_fields(&self.modules, self.spack.as_deref(), &self.slurm.env)
    }

    pub(super) fn interpolate(
        &mut self,
        vars: &InterpolationVars,
        mode: InterpolationMode,
    ) -> Result<()> {
        if mode == InterpolationMode::Strict {
            self.reject_job_time_variables()?;
        }
        interpolate_optional_string(&mut self.image, vars)
            .context("failed to interpolate image")?;
        if let Some(command) = &mut self.command {
            command
                .interpolate_if_vec(vars)
                .context("failed to interpolate command")?;
        }
        if let Some(entrypoint) = &mut self.entrypoint {
            entrypoint
                .interpolate_if_vec(vars)
                .context("failed to interpolate entrypoint")?;
        }
        if let Some(wrap) = &mut self.wrap {
            wrap.interpolate_all(vars)
                .context("failed to interpolate wrap")?;
        }
        self.environment.interpolate_values(vars)?;
        if let Some(env_file) = &mut self.env_file {
            env_file.interpolate_paths(vars)?;
        }
        interpolate_vec_strings(&mut self.modules.load, vars)?;
        interpolate_optional_string(&mut self.spack, vars)?;
        interpolate_vec_strings(&mut self.volumes, vars)?;
        interpolate_optional_string(&mut self.working_dir, vars)?;
        if let Some(readiness) = &mut self.readiness {
            readiness.interpolate(vars)?;
        }
        if let Some(assertions) = &mut self.assertions {
            assertions.interpolate(vars)?;
        }
        self.slurm.interpolate(vars)?;
        if let Some(prepare) = &mut self.prepare {
            prepare.interpolate(vars)?;
        }
        Ok(())
    }

    /// Folds top-level `defaults` (lowest precedence) and any declared
    /// `env_file:` into [`Self::environment`], clearing `env_file`, so the rest
    /// of the pipeline (planner, redaction, `config`) sees a single merged
    /// container environment. Merge precedence, lowest to highest: top-level
    /// `environment:`, `env_file` entries in list order, then inline service
    /// `environment:`.
    ///
    /// Paths must already be interpolated (see [`Self::interpolate`]); the
    /// `.env` file contents are never interpolated.
    ///
    /// # Errors
    ///
    /// Returns [`SpecError::EnvFileNotFound`] when a referenced file is missing
    /// and [`SpecError::EnvFileMalformedLine`] when a line is not `KEY=VALUE`.
    pub(super) fn resolve_env_file(
        &mut self,
        service_name: &str,
        project_dir: &Path,
        top_level_defaults: &[(String, String)],
    ) -> Result<()> {
        if self.env_file.is_none() && top_level_defaults.is_empty() {
            return Ok(());
        }
        let paths: Vec<String> = match &self.env_file {
            None => Vec::new(),
            Some(env_file) => env_file.paths().into_iter().map(str::to_string).collect(),
        };
        let mut merged: BTreeMap<String, String> = BTreeMap::new();
        for (key, value) in top_level_defaults {
            merged.insert(key.clone(), value.clone());
        }
        for rel in paths {
            let path = project_dir.join(&rel);
            if !path.exists() {
                return Err(SpecError::EnvFileNotFound {
                    service: service_name.to_string(),
                    path,
                }
                .into());
            }
            let vars = parse_env_file(&path)
                .map_err(|error| map_env_file_parse_error(service_name, &path, error))?;
            merged.extend(vars);
        }
        // Inline service `environment:` overrides both top-level defaults and env_file values.
        for (key, value) in self.environment.to_pairs()? {
            merged.insert(key, value);
        }
        self.env_file = None;
        self.environment = EnvironmentSpec::Map(merged);
        Ok(())
    }

    pub(super) fn normalize_script_and_command(&mut self, name: &str) -> Result<()> {
        if let Some(script) = self.script.take() {
            if self.command.is_some() {
                return Err(SpecError::ScriptCommandConflict {
                    service: name.to_string(),
                    conflict: "command".into(),
                }
                .into());
            }
            if self.entrypoint.is_some() {
                return Err(SpecError::ScriptCommandConflict {
                    service: name.to_string(),
                    conflict: "entrypoint".into(),
                }
                .into());
            }
            validate_service_script(&script, &format!("service '{name}' script"))?;
            self.command = Some(CommandSpec::Vec(vec![
                "/bin/sh".into(),
                "-lc".into(),
                script,
            ]));
        }

        if let Some(CommandSpec::String(command)) = self.command.as_ref()
            && command.contains('\n')
        {
            return Err(SpecError::MultiLineCommand {
                service: name.to_string(),
            }
            .into());
        }
        self.resolved_wrap_argv(name)?;
        Ok(())
    }

    /// Validates and tokenizes `services.<name>.wrap` into an exec-form argv.
    ///
    /// # Errors
    ///
    /// Returns an error when `wrap` spans multiple lines, contains unquoted
    /// shell operators or unclosed quotes, is empty, or starts with `-`.
    pub fn resolved_wrap_argv(&self, service_name: &str) -> Result<Option<Vec<String>>> {
        let Some(wrap) = self.wrap.as_ref() else {
            return Ok(None);
        };
        let argv = match wrap {
            CommandSpec::String(raw) => {
                if raw.contains('\n') || raw.contains('\r') {
                    bail!(
                        "service '{service_name}' wrap must be a single-line command wrapper or argv list"
                    );
                }
                crate::shell_quote::split_wrap_words(raw)
                    .map_err(|err| anyhow::anyhow!("service '{service_name}' wrap: {err}"))?
            }
            CommandSpec::Vec(items) => {
                if items.is_empty() {
                    bail!("service '{service_name}' wrap must contain at least one wrapper token");
                }
                items.clone()
            }
        };
        let Some(program) = argv.first() else {
            bail!("service '{service_name}' wrap must contain at least one wrapper token");
        };
        if program.trim().is_empty() {
            bail!("service '{service_name}' wrap[0] must be a non-empty wrapper program name");
        }
        if program.starts_with('-') {
            bail!(
                "service '{service_name}' wrap starts with '{program}', which srun would parse as its own option; start wrap with the wrapper executable (for example `nsys profile ...`)"
            );
        }
        Ok(Some(argv))
    }
}

/// Maps a low-level [`ParseEnvFileError`] to a user-facing error for a
/// specific service's `env_file:` entry. Malformed lines become a miette
/// [`SpecError::EnvFileMalformedLine`] carrying the line number and reason; a
/// post-existence-check I/O failure (e.g. a race or a permissions problem) is
/// reported with the file path for context.
fn map_env_file_parse_error(service: &str, path: &Path, error: ParseEnvFileError) -> anyhow::Error {
    match error {
        ParseEnvFileError::Io(io) => anyhow::Error::new(io).context(format!(
            "service '{service}' env_file '{}' could not be read",
            path.display()
        )),
        ParseEnvFileError::Line(line_error) => SpecError::EnvFileMalformedLine {
            service: service.to_string(),
            path: path.to_path_buf(),
            line: line_error.line,
            reason: line_error.kind.reason().to_string(),
        }
        .into(),
    }
}

impl PrepareSpec {
    pub(super) fn validate(&self, field: &str) -> Result<()> {
        for (index, mount) in self.mounts.iter().enumerate() {
            validate_mount_syntax(mount, &format!("{field}.mounts[{index}]"))?;
        }
        self.env.validate_names(&format!("{field}.env"))
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_vec_strings(&mut self.mounts, vars)?;
        self.env.interpolate_values(vars)?;
        Ok(())
    }
}
