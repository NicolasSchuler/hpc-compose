//! High-level compose spec loading, secret discovery, and variable-usage entrypoints.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};

use super::compose::{ComposeSpec, SecretSpec};
use super::interpolate::{
    InterpolationMode, InterpolationUsage, interpolation_vars, track_interpolation_usage,
};
use super::parse::{
    LoadSession, OverlayProvenance, load_raw_spec, load_raw_spec_from_str,
    load_raw_specs_with_provenance,
};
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
    track_interpolation_usage(vars, true, |inputs| {
        spec.interpolate(inputs, InterpolationMode::DiscoverUsage)
    })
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
        let usage = track_interpolation_usage(vars, false, |inputs| {
            spec.interpolate(inputs, InterpolationMode::Strict)
        })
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

    #[test]
    fn usage_discovery_covers_service_wrap_and_defers_job_time_rejection_to_strict_load() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join("compose.yaml");
        fs::write(
            &path,
            r#"
services:
  profiler_str:
    image: alpine:3.20
    wrap: "nsys profile -o ${WRAP_STR_OUT:-/scratch/rep} --tag=${WRAP_STR_TAG}"
    command: ["true"]
  profiler_vec:
    image: alpine:3.20
    wrap: ["perf", "stat", "-o", "${WRAP_VEC_OUT:-perf.out}", "--"]
    command: ["true"]
"#,
        )
        .expect("compose");

        let vars = BTreeMap::from([("WRAP_STR_TAG".to_string(), "run1".to_string())]);
        let referenced = referenced_variables(&path, &vars).expect("referenced");
        assert_eq!(
            referenced,
            BTreeSet::from([
                "WRAP_STR_OUT".to_string(),
                "WRAP_STR_TAG".to_string(),
                "WRAP_VEC_OUT".to_string(),
            ])
        );
        let missing = missing_defaulted_variables(&path, &vars).expect("missing defaults");
        assert_eq!(
            missing,
            BTreeSet::from(["WRAP_STR_OUT".to_string(), "WRAP_VEC_OUT".to_string()])
        );

        // Job-time variables in `wrap` or top-level `environment` succeed in
        // discovery mode but are still rejected during strict load.
        let job_time_path = tmpdir.path().join("job_time.yaml");
        fs::write(
            &job_time_path,
            r#"
environment:
  TOP_RANK: "${SLURM_PROCID}"
services:
  app:
    image: alpine:3.20
    wrap: "nsys profile -o ${OUT_PREFIX}_${SLURM_PROCID}"
    command: ["true"]
"#,
        )
        .expect("job_time compose");
        let discovered =
            referenced_variables(&job_time_path, &BTreeMap::new()).expect("discovery succeeds");
        assert_eq!(
            discovered,
            BTreeSet::from(["OUT_PREFIX".to_string(), "SLURM_PROCID".to_string()])
        );

        let strict_err = ComposeSpec::load_with_interpolation_vars(
            &job_time_path,
            &BTreeMap::from([
                ("OUT_PREFIX".to_string(), "rep".to_string()),
                ("SLURM_PROCID".to_string(), "0".to_string()),
            ]),
        )
        .expect_err("strict load must reject job-time variable");
        assert!(format!("{strict_err:#}").contains("SLURM_PROCID"));
    }
}
