use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result};

use super::compose::{ComposeSpec, SecretSpec};
use super::interpolate::{
    LiteralSensitiveValue, collect_referenced_variables_from_value, interpolate_optional_string,
    interpolation_vars, literal_sensitive_values, track_missing_default_usage,
};
use super::parse::{
    load_raw_spec, load_raw_spec_from_str, load_resolved_authoring_value,
    load_resolved_authoring_value_from_str, load_standalone_raw_spec_from_str,
};
use super::sweep::SweepConfig;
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
/// defaults in an already-read compose document because `VAR` was missing from
/// `vars`.
///
/// # Errors
///
/// Returns an error when the YAML or interpolation syntax is malformed.
pub fn missing_defaulted_variables_from_str(
    raw: &str,
    vars: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    missing_defaulted_variables_from_str_at_path(Path::new("compose.yaml"), raw, vars)
}

/// Path-aware in-memory variant used by authoring diagnostics so `extends`
/// files resolve exactly as they do during the real load.
pub(crate) fn missing_defaulted_variables_from_str_at_path(
    path: &Path,
    raw: &str,
    vars: &BTreeMap<String, String>,
) -> Result<BTreeSet<String>> {
    let mut spec = load_raw_spec_from_str(path, raw)?;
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

/// Lists sensitive-named environment entries written as literals in the
/// uninterpolated, `extends`-resolved spec at `path`. Values that reference a
/// variable (`${HF_TOKEN}`, a `secrets:` entry), point to a file, or are too
/// short to be a credential are skipped, as are names that point to one
/// (`*_FILE`, `*_PATH`, `*_DIR`).
///
/// # Errors
///
/// Returns an error when the spec or an `extends` target cannot be read.
pub fn literal_sensitive_environment(path: &Path) -> Result<Vec<LiteralSensitiveValue>> {
    literal_sensitive_values(load_resolved_authoring_value(path)?)
}

/// [`literal_sensitive_environment`] for an unsaved document: `text` is the
/// root spec's content; `extends` targets are still read relative to `path`.
///
/// # Errors
///
/// Returns an error when the text or an `extends` target cannot be read.
pub fn literal_sensitive_environment_from_str(
    path: &Path,
    text: &str,
) -> Result<Vec<LiteralSensitiveValue>> {
    literal_sensitive_values(load_resolved_authoring_value_from_str(path, text)?)
}

impl ComposeSpec {
    /// Loads only the embedded sweep metadata without applying interpolation to
    /// the runnable spec. This lets `sweep submit` provide trial variables that
    /// a normal `plan` invocation may not have in its environment.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be read, the YAML cannot be
    /// parsed, or the sweep block is invalid.
    pub fn load_sweep(path: &Path) -> Result<Option<SweepConfig>> {
        (|| {
            let spec = load_raw_spec(path)?;
            if let Some(sweep) = &spec.sweep {
                sweep.validate()?;
            }
            Ok(spec.sweep)
        })()
        .map_err(mark_spec_validation_error)
    }

    /// Loads only the top-level `secrets:` block from a compose file, without
    /// applying interpolation (secrets feed the interpolation map themselves).
    /// Each declared secret is validated to set exactly one source.
    ///
    /// # Errors
    ///
    /// Returns an error when the file cannot be parsed or a secret declares
    /// both or neither of `file`/`env`.
    pub fn load_secrets(path: &Path) -> Result<BTreeMap<String, SecretSpec>> {
        (|| {
            let spec = load_raw_spec(path)?;
            for (name, secret) in &spec.secrets {
                secret.validate(name)?;
            }
            Ok(spec.secrets)
        })()
        .map_err(mark_spec_validation_error)
    }

    /// Loads only the top-level `secrets:` block from an in-memory root compose
    /// document, without applying interpolation.
    ///
    /// `extends` targets still resolve relative to `path` and are read from
    /// disk; only the root document is overlaid by `raw`.
    ///
    /// # Errors
    ///
    /// Returns an error when the document cannot be parsed or a secret declares
    /// both or neither of `file`/`env`.
    pub fn load_secrets_from_str(path: &Path, raw: &str) -> Result<BTreeMap<String, SecretSpec>> {
        (|| {
            let spec = load_raw_spec_from_str(path, raw)?;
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

    /// Loads and validates a persisted effective-config snapshot without
    /// interpolation or filesystem-backed `extends`/`env_file` resolution.
    ///
    /// Effective snapshots have already resolved those dynamic inputs at submit
    /// time. Reapplying them would make historical reads depend on today's
    /// environment and checkout rather than the persisted document.
    ///
    /// # Errors
    ///
    /// Returns an error when the document cannot be parsed, contains unresolved
    /// external config references, or fails semantic validation.
    pub(crate) fn load_effective_snapshot_from_str(path: &Path, raw: &str) -> Result<Self> {
        (|| {
            let mut spec = load_standalone_raw_spec_from_str(path, raw)?;
            if let Some((service, _)) = spec
                .services
                .iter()
                .find(|(_, service)| service.env_file.is_some())
            {
                anyhow::bail!(
                    "persisted effective config snapshot service '{service}' must not contain env_file"
                );
            }
            spec.validate()?;
            Ok(spec)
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
