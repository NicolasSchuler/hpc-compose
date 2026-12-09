use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};

use super::compose::{ComposeSpec, SecretSpec};
use super::interpolate::{
    collect_referenced_variables_from_value, interpolate_optional_string, interpolation_vars,
    track_missing_default_usage,
};
use super::parse::{
    OverlayProvenance, load_raw_spec, load_raw_spec_from_str, load_raw_specs_with_provenance,
    load_resolved_authoring_value, load_resolved_authoring_values,
};
use crate::spec_error::mark_spec_validation_error;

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
    let mut spec = load_raw_spec(path)?;
    track_missing_default_usage(|| spec.interpolate_with_vars(vars))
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
    ensure!(
        !paths.is_empty(),
        "at least one compose file path is required"
    );
    let (mut spec, _) = load_raw_specs_with_provenance(paths)?;
    track_missing_default_usage(|| spec.interpolate_with_vars(vars))
}

/// Returns interpolation variable names referenced by YAML scalar values in a
/// compose spec.
///
/// # Errors
///
/// Returns an error when the spec cannot be read, parsed, or contains malformed
/// interpolation syntax.
pub fn referenced_variables(
    path: &Path,
    vars: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    let value = load_resolved_authoring_value(path)?;
    let mut referenced = BTreeSet::new();
    collect_referenced_variables_from_value(&value, vars, &mut referenced, &mut Vec::new())?;
    Ok(referenced)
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
    let value = load_resolved_authoring_values(paths)?;
    let mut referenced = BTreeSet::new();
    collect_referenced_variables_from_value(&value, vars, &mut referenced, &mut Vec::new())?;
    Ok(referenced)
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
        (|| {
            let vars = interpolation_vars(path)?;
            Self::load_with_interpolation_vars(path, &vars)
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
        mut spec: Self,
        vars: &BTreeMap<String, String>,
    ) -> Result<Self> {
        spec.interpolate_with_vars(vars)
            .with_context(|| format!("failed to interpolate spec at {}", path.display()))?;
        // Fold each service's `env_file:` into its `environment` before
        // validation so the merged keys are name-checked and the planner,
        // redaction, and `config` all see a single environment. Done only on
        // the load path (like interpolation), not in `validate()`/the planner,
        // which must stay path-free and idempotent.
        let project_dir = path.parent().unwrap_or_else(|| Path::new("."));
        for (name, service) in &mut spec.services {
            service.resolve_env_file(name, project_dir)?;
        }
        spec.validate()?;
        Ok(spec)
    }

    pub(super) fn interpolate_with_vars(&mut self, vars: &BTreeMap<String, String>) -> Result<()> {
        interpolate_optional_string(&mut self.name, vars)?;
        self.software_env.reject_job_time_variables("x-env.env")?;
        self.software_env.interpolate(vars)?;
        self.slurm.interpolate(vars)?;
        for (name, service) in &mut self.services {
            service
                .interpolate(vars)
                .with_context(|| format!("failed to interpolate service '{name}'"))?;
        }
        Ok(())
    }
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
  "${KEY_IGNORED:-not-a-value}":
    image: "${IMAGE:-redis:7}"
    command:
      - sh
      - -lc
      - "echo ${OUTER:-${INNER:-fallback}}"
    environment:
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
