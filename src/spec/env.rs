//! Environment variable, `.env` file, module, and Spack spec declarations.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::interpolate::{InterpolationVars, interpolate_string, interpolate_vec_strings};
use super::validation::validate_safe_env_name;
use crate::spec_error::SpecError;

/// Structured host-side software environment setup for modules, Spack views,
/// and exported environment variables.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SoftwareEnvConfig {
    /// Environment modules to purge and load on the compute node.
    #[serde(default)]
    pub modules: ModuleEnvSpec,
    /// Optional Spack environment view activated before launch.
    #[serde(default)]
    pub spack: Option<SpackEnvSpec>,
    /// Host-side environment variables exported before launching steps.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// Accepted `modules` syntaxes (`["cuda/12.4"]` or `{ purge: true, load: [...] }`).
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ModuleEnvSpec {
    /// Whether to run `module purge` before loading modules.
    pub purge: bool,
    /// Module names to load in order.
    pub load: Vec<String>,
}

impl ModuleEnvSpec {
    /// Returns true when neither `purge` nor any `load` entries are configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.purge && self.load.is_empty()
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawModuleEnvSpec {
    List(Vec<String>),
    Object(RawModuleEnvObject),
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModuleEnvObject {
    #[serde(default)]
    purge: bool,
    #[serde(default)]
    load: Vec<String>,
}

impl<'de> Deserialize<'de> for ModuleEnvSpec {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match RawModuleEnvSpec::deserialize(deserializer)? {
            RawModuleEnvSpec::List(load) => Ok(Self { purge: false, load }),
            RawModuleEnvSpec::Object(raw) => Ok(Self {
                purge: raw.purge,
                load: raw.load,
            }),
        }
    }
}

/// Spack environment view configuration.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpackEnvSpec {
    /// Absolute filesystem path to the Spack environment view directory.
    pub view: String,
}

/// Accepted environment syntaxes for service or prepare environments.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(untagged)]
pub enum EnvironmentSpec {
    /// No environment variables were declared.
    #[default]
    None,
    /// Mapping form such as `{ FOO: bar }`.
    Map(BTreeMap<String, String>),
    /// List form such as `["FOO=bar"]`.
    List(Vec<String>),
}

/// Accepted `env_file:` syntaxes (docker-compose compatible): a single file
/// path or a list of paths applied in order.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum EnvFileSpec {
    /// String form such as `env_file: config/train.env`.
    Single(String),
    /// List form such as `env_file: [base.env, train.env]` (later wins).
    List(Vec<String>),
}

impl EnvFileSpec {
    /// Returns the declared file paths in application order.
    #[must_use]
    pub fn paths(&self) -> Vec<&str> {
        match self {
            EnvFileSpec::Single(path) => vec![path.as_str()],
            EnvFileSpec::List(paths) => paths.iter().map(String::as_str).collect(),
        }
    }

    /// Interpolates `${VAR}` references in the declared *paths* (not the file
    /// contents, which are read literally to match docker-compose and the
    /// `.env` loader).
    pub(super) fn interpolate_paths(&mut self, vars: &InterpolationVars) -> Result<()> {
        match self {
            EnvFileSpec::Single(path) => {
                *path = interpolate_string(path, vars)?;
                Ok(())
            }
            EnvFileSpec::List(paths) => interpolate_vec_strings(paths, vars),
        }
    }
}

impl EnvironmentSpec {
    pub(super) fn is_none(&self) -> bool {
        matches!(self, EnvironmentSpec::None)
    }

    /// Normalizes the environment declaration into key/value pairs.
    ///
    /// # Errors
    ///
    /// Returns an error when list-form environment entries do not use
    /// `KEY=VALUE` syntax.
    pub fn to_pairs(&self) -> Result<Vec<(String, String)>> {
        match self {
            EnvironmentSpec::None => Ok(Vec::new()),
            EnvironmentSpec::Map(map) => Ok(map
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<Vec<_>>()),
            EnvironmentSpec::List(items) => {
                let mut pairs = Vec::with_capacity(items.len());
                for item in items {
                    let Some((key, value)) = item.split_once('=') else {
                        return Err(SpecError::InvalidEnvironmentEntry.into());
                    };
                    pairs.push((key.to_string(), value.to_string()));
                }
                Ok(pairs)
            }
        }
    }

    pub(super) fn validate_names(&self, field: &str) -> Result<()> {
        for (name, _) in self
            .to_pairs()
            .with_context(|| format!("{field} is invalid"))?
        {
            validate_safe_env_name(&name, field)?;
        }
        Ok(())
    }

    pub(super) fn interpolate_values(&mut self, vars: &InterpolationVars) -> Result<()> {
        match self {
            EnvironmentSpec::None => Ok(()),
            EnvironmentSpec::Map(map) => {
                for (key, value) in map.iter_mut() {
                    *value = interpolate_string(value, vars).with_context(|| {
                        format!("failed to interpolate environment key '{key}'")
                    })?;
                }
                Ok(())
            }
            EnvironmentSpec::List(items) => {
                for (index, item) in items.iter_mut().enumerate() {
                    let Some((key, value)) = item.split_once('=') else {
                        return Err(SpecError::InvalidEnvironmentEntry.into());
                    };
                    *item = format!(
                        "{key}={}",
                        interpolate_string(value, vars).with_context(|| format!(
                            "failed to interpolate environment[{index}] key '{key}'"
                        ))?
                    );
                }
                Ok(())
            }
        }
    }
}

impl SoftwareEnvConfig {
    /// Constructs a normalized software environment from v2 `modules`, `spack`,
    /// and `slurm.env` fields.
    #[must_use]
    pub(super) fn from_v2_fields(
        modules: &ModuleEnvSpec,
        spack: Option<&str>,
        env: &BTreeMap<String, String>,
    ) -> Self {
        Self {
            modules: modules.clone(),
            spack: spack.map(|view| SpackEnvSpec {
                view: view.to_string(),
            }),
            env: env.clone(),
        }
    }

    /// Returns true when no module, Spack, or environment setup is configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.modules.purge
            && self.modules.load.is_empty()
            && self.spack.is_none()
            && self.env.is_empty()
    }

    pub(super) fn validate(&self, field: &str) -> Result<()> {
        for (index, module) in self.modules.load.iter().enumerate() {
            validate_software_env_string(module, &format!("{field}.modules[{index}]"))?;
            if module.starts_with('-') {
                bail!("{field}.modules[{index}] must not start with '-'");
            }
        }
        if let Some(spack) = &self.spack {
            validate_software_env_string(&spack.view, &format!("{field}.spack"))?;
            if !Path::new(&spack.view).is_absolute() {
                bail!("{field}.spack must be an absolute path");
            }
        }
        for (name, value) in &self.env {
            validate_safe_env_name(name, &format!("{field}.slurm.env"))?;
            validate_software_env_string(value, &format!("{field}.slurm.env.{name}"))?;
        }
        Ok(())
    }

    pub(super) fn reject_job_time_variables(&self, prefix: &str) -> Result<()> {
        for (key, value) in &self.env {
            if let Some(name) = super::interpolate::job_time_variable_reference(value) {
                bail!(
                    "{prefix}.{key} references ${name}, which is set only inside the running job, but this field is interpolated on the submission host when the spec is loaded and passed to the job literally; read ${name} at run time in a string-form command or script (for example `python train.py --rank ${name}`) or in the program itself"
                );
            }
        }
        Ok(())
    }
}

fn validate_software_env_string(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if value.contains('\0') || value.contains('\n') || value.contains('\r') {
        bail!("{field} must not contain line breaks or null bytes");
    }
    Ok(())
}
