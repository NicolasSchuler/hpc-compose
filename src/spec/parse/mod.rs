//! Compose YAML loading, shorthand desugaring, overlay merging, and diagnostics.

mod desugar;
mod diagnostics;
mod merge;
mod provenance;

#[cfg(test)]
mod tests;

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use serde_norway::Value;

use self::diagnostics::format_serde_spec_error;
use self::merge::{load_merged_authoring_value, load_resolved_value, strip_and_validate_tags};
pub(super) use self::provenance::LoadSession;
pub use self::provenance::OverlayProvenance;
use self::provenance::{CachedDocument, spec_identity};
use super::compose::ComposeSpec;
use super::validation::{explain_authoring_type_error, validate_root};

impl LoadSession {
    pub(super) fn parse(&mut self, paths: &[PathBuf]) -> Result<(ComposeSpec, OverlayProvenance)> {
        ensure!(
            !paths.is_empty(),
            "at least one compose file path is required"
        );
        let mut provenance = OverlayProvenance::default();
        let merged = load_merged_authoring_value(paths, Some(&mut provenance), self)?;
        validate_root(&merged)?;
        let spec = deserialize_spec(&paths[0], merged, Some(&provenance), self)?;
        Ok((spec, provenance))
    }
}

pub(super) fn load_raw_spec(path: &Path) -> Result<ComposeSpec> {
    load_raw_spec_with_root_text(path, None)
}

pub(super) fn load_raw_specs_with_provenance(
    paths: &[PathBuf],
) -> Result<(ComposeSpec, OverlayProvenance)> {
    LoadSession::default().parse(paths)
}

pub(super) fn load_raw_spec_from_str(path: &Path, raw: &str) -> Result<ComposeSpec> {
    load_raw_spec_with_root_text(path, Some(raw))
}

#[cfg(feature = "fuzzing")]
fn reject_unresolved_extends(value: &Value, document: &str) -> Result<()> {
    use anyhow::bail;

    use self::merge::string_key;

    let Some(root) = value.as_mapping() else {
        return Ok(());
    };
    if root.contains_key(string_key("extends")) {
        bail!("{document} must not contain root extends");
    }
    if let Some(services) = root.get(string_key("services")).and_then(Value::as_mapping) {
        for (name, service) in services {
            if service
                .as_mapping()
                .is_some_and(|service| service.contains_key(string_key("extends")))
            {
                let name = name.as_str().unwrap_or("<unknown>");
                bail!("{document} service '{name}' must not contain extends");
            }
        }
    }
    Ok(())
}

#[cfg(feature = "fuzzing")]
pub(super) fn load_fuzz_raw_spec_from_str(raw: &str) -> Result<ComposeSpec> {
    let mut value: Value =
        serde_norway::from_str(raw).context("failed to parse YAML from fuzz input")?;
    reject_unresolved_extends(&value, "fuzz parser")?;
    desugar::desugar_document(&mut value)?;
    let value = strip_and_validate_tags(value, "", Path::new("<fuzz>"))?;
    validate_root(&value)?;
    serde_norway::from_value(value).context("failed to deserialize fuzz spec")
}

fn load_raw_spec_with_root_text(path: &Path, root_text: Option<&str>) -> Result<ComposeSpec> {
    let mut session = LoadSession::default();
    if let Some(raw) = root_text {
        session.documents.insert(
            spec_identity(path),
            CachedDocument {
                display_path: path.to_owned(),
                contents: Ok(raw.into()),
            },
        );
    }
    let raw = load_resolved_value(path, &mut session)?;
    let value = strip_and_validate_tags(raw, "", path)?;
    validate_root(&value)?;
    deserialize_spec(path, value, None, &mut session)
}

fn deserialize_spec(
    path: &Path,
    value: Value,
    provenance: Option<&OverlayProvenance>,
    session: &mut LoadSession,
) -> Result<ComposeSpec> {
    // Deserialize through a path tracker so a type mismatch names the exact
    // field (e.g. `services.app.slurm.nodes`), not just the file.
    serde_path_to_error::deserialize(&value).map_err(|err| {
        if let Some(friendly) = explain_authoring_type_error(&value, err.path()) {
            let field = err.path().to_string();
            let context = if field == "." {
                format!("failed to deserialize spec at {}", path.display())
            } else {
                format!(
                    "failed to deserialize spec at {} (field '{field}')",
                    path.display()
                )
            };
            return anyhow::Error::from(friendly).context(context);
        }
        let raw_field = err.path().to_string();
        let inner_msg = err.into_inner().to_string();
        format_serde_spec_error(path, &raw_field, &inner_msg, provenance, session).into()
    })
}

/// One service entry returned by [`extract_service_names_best_effort`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BestEffortServiceEntry {
    /// Service key declared under `services:` (or legacy `steps:`).
    pub(crate) name: String,
    /// `true` when the service carries the `!reset` overlay deletion tag.
    pub(crate) reset: bool,
}

/// Extracts top-level service names from a compose YAML file without running
/// variable interpolation or full schema validation.
///
/// Supports both `services:` and legacy `steps:` sections and preserves
/// `!reset` overlay markers so callers merging `-f` stacks (such as shell
/// completion) can handle unresolved `${VAR}` references cleanly.
///
/// # Errors
///
/// Returns an error if `path` cannot be read or is not valid YAML.
pub(crate) fn extract_service_names_best_effort(
    path: &Path,
) -> Result<Vec<BestEffortServiceEntry>> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read compose file {}", path.display()))?;
    let value: Value = serde_norway::from_str(&raw)
        .with_context(|| format!("failed to parse compose file {}", path.display()))?;
    let Some(services) = value
        .get("services")
        .or_else(|| value.get("steps"))
        .and_then(Value::as_mapping)
    else {
        return Ok(Vec::new());
    };
    let mut entries = Vec::with_capacity(services.len());
    for (key, svc_val) in services {
        if let Some(name) = key.as_str() {
            let reset = matches!(svc_val, Value::Tagged(tagged) if tagged.tag == "!reset");
            entries.push(BestEffortServiceEntry {
                name: name.to_string(),
                reset,
            });
        }
    }
    Ok(entries)
}
