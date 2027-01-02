//! Overlay field provenance tracking and cached compose load sessions.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use serde_norway::Value;

use crate::spec_error::SpecError;

/// Tracks which compose file (base or overlay) supplied the winning value for
/// each canonical dotted spec field path (e.g. `slurm.partition`,
/// `services.app.image`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OverlayProvenance {
    /// Winning source compose file per canonical dotted field path.
    pub field_sources: BTreeMap<String, PathBuf>,
}

impl OverlayProvenance {
    /// Returns the winning compose file for `field_path`, falling back to the
    /// nearest recorded ancestor path when `field_path` names a finer sub-key
    /// (for example `services.app.readiness.tcp` -> `services.app.readiness`).
    #[must_use]
    pub fn source_file_for(&self, field_path: &str) -> Option<&Path> {
        let normalized = normalize_provenance_field_path(field_path);
        for candidate in [field_path, normalized.as_str()] {
            if let Some(path) = self.field_sources.get(candidate) {
                return Some(path.as_path());
            }
        }
        let mut prefix = normalized.as_str();
        while let Some((parent, _)) = prefix.rsplit_once('.') {
            if let Some(path) = self.field_sources.get(parent) {
                return Some(path.as_path());
            }
            prefix = parent;
        }
        None
    }

    pub(super) fn record_tree(&mut self, prefix: &str, value: &Value, source_file: &Path) {
        if !prefix.is_empty() {
            self.field_sources
                .insert(prefix.to_string(), source_file.to_path_buf());
        }
        if let Value::Mapping(map) = value {
            for (k, v) in map {
                if let Some(key) = k.as_str() {
                    let child = join_field_path(prefix, key);
                    self.record_tree(&child, v, source_file);
                }
            }
        }
    }

    pub(super) fn erase_subtree(&mut self, prefix: &str) {
        if prefix.is_empty() {
            self.field_sources.clear();
            return;
        }
        let dotted = format!("{prefix}.");
        self.field_sources
            .retain(|k, _| k != prefix && !k.starts_with(&dotted));
    }
}

fn normalize_provenance_field_path(field_path: &str) -> String {
    if !field_path.contains('[') {
        return field_path.to_string();
    }
    let mut out = String::with_capacity(field_path.len());
    let mut chars = field_path.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '[' {
            let mut inner = String::new();
            for next in chars.by_ref() {
                if next == ']' {
                    break;
                }
                inner.push(next);
            }
            if !inner.is_empty() {
                if !out.is_empty() && !out.ends_with('.') {
                    out.push('.');
                }
                out.push_str(&inner);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

pub(super) fn join_field_path(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_string()
    } else {
        format!("{prefix}.{key}")
    }
}

/// One cached document in a [`LoadSession`], keeping the caller-supplied
/// path for diagnostics alongside the read snapshot.
#[derive(Clone)]
pub(super) struct CachedDocument {
    pub(super) display_path: PathBuf,
    pub(super) contents: Result<Arc<str>, Arc<std::io::Error>>,
}

/// All documents used by one ordered stack, including shared extends targets.
/// Keep the original text so lint can examine the same bytes as the parser.
#[derive(Clone, Default)]
pub(in super::super) struct LoadSession {
    pub(super) loading: Vec<PathBuf>,
    pub(super) documents: BTreeMap<PathBuf, CachedDocument>,
}

impl LoadSession {
    /// A mutation based on an earlier preview must still target those bytes.
    /// Read only for this check, never reparse or silently update a decision.
    pub(in super::super) fn verify_unchanged(&self) -> Result<()> {
        for (identity, doc) in &self.documents {
            let Ok(original) = &doc.contents else {
                bail!("cannot verify Compose input {}", doc.display_path.display());
            };
            let current = fs::read(identity).with_context(|| {
                format!(
                    "failed to recheck Compose input {}",
                    doc.display_path.display()
                )
            })?;
            ensure!(
                current == original.as_bytes(),
                "Compose input {} changed after it was loaded. Rerun the command to review the updated configuration",
                doc.display_path.display(),
            );
        }
        Ok(())
    }

    pub(in super::super) fn text(&mut self, path: &Path, is_root: bool) -> Result<Arc<str>> {
        let identity = spec_identity(path);
        self.documents
            .entry(identity)
            .or_insert_with(|| CachedDocument {
                display_path: path.to_path_buf(),
                contents: fs::read_to_string(path).map(Arc::from).map_err(Arc::new),
            })
            .contents
            .clone()
            .map_err(|source| -> anyhow::Error {
                if is_root && source.kind() == std::io::ErrorKind::NotFound {
                    return SpecError::SpecFileNotFound {
                        path: path.to_path_buf(),
                    }
                    .into();
                }
                SpecError::LoadFailed {
                    path: path.to_path_buf(),
                    source: source.into(),
                }
                .into()
            })
    }
}

pub(super) fn spec_identity(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| {
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(path)
        };
        crate::path_util::normalize_path(absolute)
    })
}
