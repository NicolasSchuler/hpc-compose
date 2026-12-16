use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};

use super::compose::{ComposeSpec, SecretSpec};
use super::interpolate::{
    InterpolationUsage, InterpolationVars, interpolate_optional_string, interpolate_vec_strings,
    interpolation_vars, track_interpolation_usage,
};
use super::parse::{
    LoadSession, OverlayProvenance, load_raw_spec, load_raw_spec_from_str,
    load_raw_specs_with_provenance,
};
use super::service::{CommandSpec, ServiceSpec};
use crate::spec_error::mark_spec_validation_error;

/// The input of a single command. Resolve secret declarations, diagnostics and
/// planning from these same documents, even if an editor saves a new version.
#[derive(Clone)]
pub(crate) struct ComposeInput {
    paths: Vec<PathBuf>,
    captured: Arc<CapturedStack>,
}

struct CapturedStack {
    session: LoadSession,
    input: Option<AuthoringInput>,
}

struct AuthoringInput {
    spec: ComposeSpec,
    provenance: OverlayProvenance,
    primary_text: Arc<str>,
}

// Do not include raw YAML or interpolation values in debug output.
impl std::fmt::Debug for ComposeInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ComposeInput")
            .field("paths", &self.paths)
            .finish_non_exhaustive()
    }
}

pub(crate) struct ResolvedSpec {
    pub(crate) spec: ComposeSpec,
    /// Pre-interpolation merged compose spec (used by static lint rules such as
    /// `HPC017` to distinguish literal credentials from `${...}` references).
    pub(crate) raw_spec: ComposeSpec,
    pub(crate) provenance: OverlayProvenance,
    pub(crate) primary_text: Arc<str>,
    pub(crate) referenced: BTreeSet<String>,
    pub(crate) missing_defaults: BTreeSet<String>,
}

impl ComposeInput {
    pub(crate) fn capture(paths: &[PathBuf]) -> Self {
        let mut session = LoadSession::default();
        // A missing or malformed spec must not prevent use of commands that
        // only need settings. Reproduce the typed error if planning is needed.
        let input = Self::parse(paths, &mut session).ok();
        Self {
            paths: paths.to_owned(),
            captured: Arc::new(CapturedStack { session, input }),
        }
    }

    pub(crate) fn verify_unchanged(&self) -> Result<()> {
        self.captured.session.verify_unchanged()
    }

    fn parse(paths: &[PathBuf], session: &mut LoadSession) -> Result<AuthoringInput> {
        let (spec, provenance) = session.parse(paths)?;
        Ok(AuthoringInput {
            spec,
            provenance,
            primary_text: session.text(&paths[0], true)?,
        })
    }

    pub(crate) fn paths(&self) -> &[PathBuf] {
        &self.paths
    }

    pub(crate) fn secrets(&self) -> Option<&BTreeMap<String, SecretSpec>> {
        let secrets = &self.captured.input.as_ref()?.spec.secrets;
        for (name, secret) in secrets {
            secret.validate(name).ok()?;
        }
        Some(secrets)
    }

    pub(crate) fn referenced_variables(&self, vars: &BTreeMap<String, String>) -> BTreeSet<String> {
        self.captured
            .input
            .as_ref()
            .and_then(|input| interpolation_usage(input.spec.clone(), vars).ok())
            .map(|usage| usage.referenced)
            .unwrap_or_default()
    }

    pub(crate) fn resolve(&self, vars: &BTreeMap<String, String>) -> Result<ResolvedSpec> {
        (|| {
            let retry;
            let input = match self.captured.input.as_ref() {
                Some(input) => input,
                None => {
                    // Replay the original bytes to preserve the structured spec
                    // error and its source chain without reopening the files.
                    retry = Self::parse(&self.paths, &mut self.captured.session.clone())?;
                    &retry
                }
            };
            let raw_spec = input.spec.clone();
            let (spec, usage) =
                ComposeSpec::finish_with_usage(&self.paths[0], input.spec.clone(), vars)?;
            Ok(ResolvedSpec {
                spec,
                raw_spec,
                provenance: input.provenance.clone(),
                primary_text: input.primary_text.clone(),
                referenced: usage.referenced,
                missing_defaults: usage.missing_defaults,
            })
        })()
        .map_err(mark_spec_validation_error)
    }
}

fn interpolation_usage(
    mut spec: ComposeSpec,
    vars: &BTreeMap<String, String>,
) -> Result<InterpolationUsage> {
    track_interpolation_usage(vars, true, |inputs| spec.interpolate_for_usage(inputs))
}

/// Returns variables that consumed `${VAR:-default}` or `${VAR-default}`
/// defaults because `VAR` was missing from `vars`.
///
/// # Errors
///
/// Returns an error when interpolation syntax is malformed.
pub fn missing_defaulted_variables(
    path: &Path,
    vars: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    Ok(interpolation_usage(load_raw_spec(path)?, vars)?.missing_defaults)
}

/// Returns variables that consumed `${VAR:-default}` or `${VAR-default}`
/// defaults across a merged multi-file Compose overlay stack.
///
/// # Errors
///
/// Returns an error when any spec cannot be read/merged or interpolation syntax
/// is malformed.
pub fn missing_defaulted_variables_many(
    paths: &[PathBuf],
    vars: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    let (spec, _) = load_raw_specs_with_provenance(paths)?;
    Ok(interpolation_usage(spec, vars)?.missing_defaults)
}

/// Returns the variable names used by submit-host interpolation in a compose
/// spec. Literal shell bodies and unused fallback branches are skipped.
///
/// # Errors
///
/// Returns an error when the spec cannot be read, parsed, or contains malformed
/// interpolation syntax.
pub fn referenced_variables(
    path: &Path,
    vars: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    Ok(interpolation_usage(load_raw_spec(path)?, vars)?.referenced)
}

/// Returns interpolation variable names referenced across a merged multi-file
/// Compose overlay stack.
///
/// # Errors
///
/// Returns an error when any spec cannot be read/merged or contains malformed
/// interpolation syntax.
pub fn referenced_variables_many(
    paths: &[PathBuf],
    vars: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    let (spec, _) = load_raw_specs_with_provenance(paths)?;
    Ok(interpolation_usage(spec, vars)?.referenced)
}

impl ComposeSpec {
    /// Loads only the top-level `secrets:` block from a compose file, without
    /// applying interpolation (secrets feed the interpolation map themselves).
    /// Each declared secret is validated to set exactly one source.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be parsed or a secret declares
    /// both or neither of `file`/`env`.
    pub fn load_secrets(path: &Path) -> Result<BTreeMap<String, SecretSpec>> {
        Self::load_secrets_many(std::slice::from_ref(&path.to_path_buf()))
    }

    /// Loads the merged top-level `secrets:` block across a multi-file Compose
    /// overlay stack without applying interpolation.
    ///
    /// # Errors
    ///
    /// Returns an error when any file cannot be parsed or a secret declares
    /// both or neither of `file`/`env`.
    pub fn load_secrets_many(paths: &[PathBuf]) -> Result<BTreeMap<String, SecretSpec>> {
        (|| {
            ensure!(
                !paths.is_empty(),
                "at least one compose file path is required"
            );
            let (spec, _) = load_raw_specs_with_provenance(paths)?;
            for (name, secret) in &spec.secrets {
                secret.validate(name)?;
            }
            Ok(spec.secrets)
        })()
        .map_err(mark_spec_validation_error)
    }

    /// Loads, interpolates, and validates a compose file from disk.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read, the YAML cannot be
    /// parsed, interpolation fails, or semantic validation rejects the spec.
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_many(&[path.to_owned()])
    }

    /// Load the recorded overlay stack for callers without a live command
    /// context. The first file anchors the project environment and paths.
    pub(crate) fn load_many(paths: &[PathBuf]) -> Result<Self> {
        (|| {
            let primary = paths
                .first()
                .context("at least one compose file path is required")?;
            let vars = interpolation_vars(primary)?;
            Self::load_many_with_interpolation_vars(paths, &vars)
        })()
        .map_err(mark_spec_validation_error)
    }

    /// Loads, interpolates, and validates a compose file using explicit
    /// interpolation variables.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read, the YAML cannot be
    /// parsed, interpolation fails, or semantic validation rejects the spec.
    pub fn load_with_interpolation_vars(
        path: &Path,
        vars: &BTreeMap<String, String>,
    ) -> Result<Self> {
        (|| {
            let spec = load_raw_spec(path)?;
            Self::finish_load_with_interpolation_vars(path, spec, vars)
        })()
        .map_err(mark_spec_validation_error)
    }

    /// Loads, merges left-to-right, interpolates, and validates a multi-file
    /// Compose overlay stack using explicit interpolation variables. Relative
    /// paths (`env_file`, `secrets.file`, project directory) remain anchored to
    /// `paths[0]`.
    ///
    /// # Errors
    ///
    /// Returns an error when any file cannot be read or merged, interpolation
    /// fails, or semantic validation rejects the merged spec.
    pub fn load_many_with_interpolation_vars(
        paths: &[PathBuf],
        vars: &BTreeMap<String, String>,
    ) -> Result<Self> {
        Self::load_many_with_provenance(paths, vars).map(|(spec, _)| spec)
    }

    /// Loads, merges left-to-right, interpolates, and validates a multi-file
    /// Compose overlay stack, also returning field-level source-file provenance.
    ///
    /// # Errors
    ///
    /// Returns an error when any file cannot be read or merged, interpolation
    /// fails, or semantic validation rejects the merged spec.
    pub fn load_many_with_provenance(
        paths: &[PathBuf],
        vars: &BTreeMap<String, String>,
    ) -> Result<(Self, OverlayProvenance)> {
        (|| {
            ensure!(
                !paths.is_empty(),
                "at least one compose file path is required"
            );
            let (spec, provenance) = load_raw_specs_with_provenance(paths)?;
            let loaded = Self::finish_load_with_interpolation_vars(&paths[0], spec, vars)?;
            Ok((loaded, provenance))
        })()
        .map_err(mark_spec_validation_error)
    }

    /// Loads, interpolates, and validates an in-memory root compose document
    /// using explicit interpolation variables.
    ///
    /// `extends`, `.env`, `env_file`, and secret file references stay resolved
    /// relative to `path`; only the root YAML document comes from `raw`.
    ///
    /// # Errors
    ///
    /// Returns an error when the document cannot be parsed, interpolation fails,
    /// or semantic validation rejects the spec.
    pub fn load_with_interpolation_vars_from_str(
        path: &Path,
        raw: &str,
        vars: &BTreeMap<String, String>,
    ) -> Result<Self> {
        (|| {
            let spec = load_raw_spec_from_str(path, raw)?;
            Self::finish_load_with_interpolation_vars(path, spec, vars)
        })()
        .map_err(mark_spec_validation_error)
    }

    /// Fuzz-only parser seam that exercises YAML decode, root validation,
    /// normalization, DTO deserialization, and semantic validation without
    /// resolving external files.
    ///
    /// # Errors
    ///
    /// Returns the same parsing or validation errors as the exercised in-memory
    /// stages. This function is only compiled with the non-default `fuzzing`
    /// feature.
    #[cfg(feature = "fuzzing")]
    pub fn load_fuzz_root_from_str(raw: &str) -> Result<Self> {
        (|| {
            let mut spec = super::parse::load_fuzz_raw_spec_from_str(raw)?;
            spec.validate()?;
            Ok(spec)
        })()
        .map_err(mark_spec_validation_error)
    }

    fn finish_load_with_interpolation_vars(
        path: &Path,
        spec: Self,
        vars: &BTreeMap<String, String>,
    ) -> Result<Self> {
        Self::finish_with_usage(path, spec, vars).map(|(spec, _)| spec)
    }

    fn finish_with_usage(
        path: &Path,
        mut spec: Self,
        vars: &BTreeMap<String, String>,
    ) -> Result<(Self, InterpolationUsage)> {
        let usage =
            track_interpolation_usage(vars, false, |inputs| spec.interpolate_with_vars(inputs))
                .with_context(|| format!("failed to interpolate spec at {}", path.display()))?;
        // Fold top-level `environment:` defaults (lowest precedence) and each
        // service's `env_file:` into its `environment` before validation so
        // merged keys are name-checked and the planner, redaction, and `config`
        // all see a single environment. Done only on the load path (like
        // interpolation), not in `validate()`/the planner, which must stay
        // path-free and idempotent.
        let top_level_defaults = spec.environment.to_pairs()?;
        let project_dir = path.parent().unwrap_or_else(|| Path::new("."));
        for (name, service) in &mut spec.services {
            service.resolve_env_file(name, project_dir, &top_level_defaults)?;
        }
        // A named resource profile may still supply the allocation size.
        spec.validate_with_pending_profile(spec.slurm.resources.is_some())?;
        Ok((spec, usage))
    }

    fn interpolate_for_usage(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_optional_string(&mut self.name, vars)?;
        interpolate_vec_strings(&mut self.modules.load, vars)?;
        interpolate_optional_string(&mut self.spack, vars)?;
        self.environment.interpolate_values(vars)?;
        self.slurm.interpolate(vars)?;
        for (name, service) in &mut self.services {
            interpolate_service_for_usage(service, vars)
                .with_context(|| format!("failed to interpolate service '{name}'"))?;
        }
        Ok(())
    }

    fn interpolate_with_vars(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_optional_string(&mut self.name, vars)?;
        self.software_env().reject_job_time_variables("slurm.env")?;
        for (key, value) in self.environment.to_pairs()? {
            if let Some(var) = super::interpolate::job_time_variable_reference(&value) {
                anyhow::bail!(
                    "environment.{key} references ${var}, which is set only inside the running job, but this field is interpolated on the submission host when the spec is loaded and passed to the job literally; read ${var} at run time in a string-form command or script (for example `python train.py --rank ${var}`) or in the program itself"
                );
            }
        }
        interpolate_vec_strings(&mut self.modules.load, vars)?;
        interpolate_optional_string(&mut self.spack, vars)?;
        self.environment.interpolate_values(vars)?;
        self.slurm.interpolate(vars)?;
        for (name, service) in &mut self.services {
            service
                .interpolate(vars)
                .with_context(|| format!("failed to interpolate service '{name}'"))?;
        }
        Ok(())
    }
}

/// Mirrors `ServiceSpec::interpolate` for discovery passes (`allow_missing = true`)
/// without rejecting job-time variables (`SLURM_PROCID`, `CUDA_VISIBLE_DEVICES`),
/// so variable-discovery helpers succeed on specs that contain them while normal
/// loading (`finish_with_usage`) still rejects them.
fn interpolate_service_for_usage(
    service: &mut ServiceSpec,
    vars: &InterpolationVars,
) -> Result<()> {
    interpolate_optional_string(&mut service.image, vars).context("failed to interpolate image")?;
    if let Some(CommandSpec::Vec(items)) = &mut service.command {
        interpolate_vec_strings(items, vars).context("failed to interpolate command")?;
    }
    if let Some(CommandSpec::Vec(items)) = &mut service.entrypoint {
        interpolate_vec_strings(items, vars).context("failed to interpolate entrypoint")?;
    }
    service.environment.interpolate_values(vars)?;
    if let Some(env_file) = &mut service.env_file {
        env_file.interpolate_paths(vars)?;
    }
    interpolate_vec_strings(&mut service.modules.load, vars)?;
    interpolate_optional_string(&mut service.spack, vars)?;
    interpolate_vec_strings(&mut service.volumes, vars)?;
    interpolate_optional_string(&mut service.working_dir, vars)?;
    if let Some(readiness) = &mut service.readiness {
        readiness.interpolate(vars)?;
    }
    if let Some(assertions) = &mut service.assertions {
        assertions.interpolate(vars)?;
    }
    service.slurm.interpolate(vars)?;
    if let Some(prepare) = &mut service.prepare {
        interpolate_vec_strings(&mut prepare.mounts, vars)?;
        prepare.env.interpolate_values(vars)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn missing_defaulted_variables_walks_values_and_nested_defaults() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join("compose.yaml");
        fs::write(
            &path,
            r#"
services:
  app:
    image: "${IMAGE:-redis:7}"
    command:
      - sh
      - -lc
      - "echo ${OUTER:-${INNER:-fallback}}"
    environment:
      "${KEY_IGNORED:-not-a-value}": literal
      PRESENT: "${PRESENT:-unused}"
      EMPTY: "${EMPTY:-empty-default}"
"#,
        )
        .expect("compose");

        let vars = BTreeMap::from([
            ("PRESENT".to_string(), "set".to_string()),
            ("EMPTY".to_string(), String::new()),
        ]);
        let missing = missing_defaulted_variables(&path, &vars).expect("scan");
        assert_eq!(
            missing,
            BTreeSet::from([
                "IMAGE".to_string(),
                "OUTER".to_string(),
                "INNER".to_string(),
            ])
        );
    }

    #[test]
    fn missing_defaulted_variables_reports_malformed_yaml_values() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join("compose.yaml");
        fs::write(
            &path,
            "services:\n  app:\n    image: \"${BROKEN:-fallback\"\n",
        )
        .expect("compose");

        let error = missing_defaulted_variables(&path, &BTreeMap::new())
            .expect_err("unterminated expression");
        assert!(format!("{error:#}").contains("unterminated variable expression"));
    }
}
