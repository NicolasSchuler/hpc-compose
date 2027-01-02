//! Cache inspection, pruning, and signing DTOs and terminal renderers.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::cache::CacheEntryKind;
use crate::planner::ImageSource;
use crate::term::{self, StyleContext};
use anyhow::Result;
use serde::Serialize;

use super::common::yes_no;
use super::layout::{PLACEHOLDER, format_human_timestamp, write_kv_block};

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct CacheArtifactInspect {
    pub(crate) path: PathBuf,
    pub(crate) artifact_present: bool,
    /// File size in bytes captured at the command boundary for human text
    /// rendering without touching the filesystem inside the output layer.
    #[serde(skip)]
    pub(crate) artifact_size_bytes: Option<u64>,
    pub(crate) manifest_path: PathBuf,
    pub(crate) manifest: Option<crate::cache::CacheEntryManifest>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct CacheInspectService {
    pub(crate) service_name: String,
    pub(crate) source_image: String,
    pub(crate) base_registry: Option<String>,
    pub(crate) base_artifact: Option<CacheArtifactInspect>,
    pub(crate) runtime_artifact: CacheArtifactInspect,
    pub(crate) current_reuse_expectation: String,
    pub(crate) note: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct CacheInspectReport {
    pub(crate) schema_version: u32,
    pub(crate) cache_dir: PathBuf,
    pub(crate) services: Vec<CacheInspectService>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct CachePruneReport {
    pub(crate) schema_version: u32,
    pub(crate) cache_dir: PathBuf,
    pub(crate) mode: String,
    /// `true` for a `--dry-run` preview: `removed_*` then list what *would* be
    /// removed and nothing was deleted.
    pub(crate) dry_run: bool,
    pub(crate) removed_count: usize,
    pub(crate) removed_paths: Vec<PathBuf>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct CacheSignReport {
    pub(crate) schema_version: u32,
    pub(crate) image_path: PathBuf,
    pub(crate) signature_path: PathBuf,
    pub(crate) fingerprint: String,
    pub(crate) namespace: String,
    pub(crate) verify_hint: String,
}

pub(crate) fn print_cache_inspect(report: &CacheInspectReport) -> Result<()> {
    write_cache_inspect(&mut io::stdout(), &StyleContext::stdout(), report)
}

/// Writes one block per service: a `Service <name>` heading, the service's
/// image and reuse expectation, then one aligned block per cache artifact.
pub(super) fn write_cache_inspect(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &CacheInspectReport,
) -> Result<()> {
    for (index, service) in report.services.iter().enumerate() {
        if index > 0 {
            writeln!(writer)?;
        }
        writeln!(
            writer,
            "{} {}",
            style.heading("Service"),
            style.heading(&service.service_name)
        )?;
        let mut pairs = vec![
            ("source image", service.source_image.clone()),
            (
                "reuse expectation",
                service.current_reuse_expectation.clone(),
            ),
        ];
        if let Some(note) = &service.note {
            pairs.push(("note", note.clone()));
        }
        write_kv_block(writer, style, 2, &pairs)?;

        if let Some(base_artifact) = &service.base_artifact {
            write_cache_artifact_block(
                writer,
                style,
                "Base artifact",
                base_artifact,
                service.base_registry.as_deref(),
            )?;
        }
        write_cache_artifact_block(
            writer,
            style,
            "Runtime artifact",
            &service.runtime_artifact,
            None,
        )?;
    }
    Ok(())
}

fn write_cache_artifact_block(
    writer: &mut impl Write,
    style: &StyleContext,
    title: &str,
    artifact: &CacheArtifactInspect,
    registry: Option<&str>,
) -> Result<()> {
    writeln!(writer)?;
    writeln!(writer, "  {}", style.heading(&format!("{title}:")))?;
    let path = artifact.path.display().to_string();
    let mut pairs = vec![
        (
            "path",
            if path.is_empty() {
                PLACEHOLDER.to_string()
            } else {
                path
            },
        ),
        ("present", artifact_presence(style, artifact)),
    ];
    if let Some(registry) = registry {
        pairs.push(("registry", registry.to_string()));
    }
    let manifest_path = artifact.manifest_path.display().to_string();
    let Some(manifest) = &artifact.manifest else {
        pairs.push((
            "manifest",
            format!("{manifest_path}  {}", style.muted("(missing)")),
        ));
        write_kv_block(writer, style, 4, &pairs)?;
        return Ok(());
    };
    let kind = match manifest.kind {
        CacheEntryKind::Base => "base",
        CacheEntryKind::Prepared => "prepared",
        CacheEntryKind::Dataset => "dataset",
        CacheEntryKind::Model => "model",
        CacheEntryKind::Source => "source",
        CacheEntryKind::Unknown => "unknown",
    };
    pairs.extend([
        ("manifest", manifest_path),
        ("kind", kind.to_string()),
        ("cache key", manifest.cache_key.clone()),
        ("source", manifest.source_image.clone()),
        ("services", manifest.service_names.join(", ")),
        ("created", format_human_timestamp(manifest.created_at)),
        ("last used", format_human_timestamp(manifest.last_used_at)),
    ]);
    if manifest.kind == CacheEntryKind::Prepared {
        pairs.push((
            "prepare root",
            yes_no(manifest.prepare_root.unwrap_or(true)).to_string(),
        ));
        pairs.push(("prepare commands", style.muted("not recorded")));
        pairs.push((
            "rebuild on mounts",
            yes_no(manifest.force_rebuild_due_to_mounts).to_string(),
        ));
    }
    write_kv_block(writer, style, 4, &pairs)?;
    Ok(())
}

/// `yes (1.2 GiB)` when the artifact exists on disk, otherwise a warning-toned
/// `no`.
fn artifact_presence(style: &StyleContext, artifact: &CacheArtifactInspect) -> String {
    if !artifact.artifact_present {
        return style.warning("no");
    }
    match artifact.artifact_size_bytes {
        Some(bytes) => format!(
            "{}  {}",
            style.success("yes"),
            style.muted(&format!("({})", crate::memory::format_binary_bytes(bytes)))
        ),
        None => style.success("yes"),
    }
}

pub(crate) fn source_image_display(source: &ImageSource) -> String {
    match source {
        ImageSource::LocalSqsh(path) => path.display().to_string(),
        ImageSource::LocalSif(path) => path.display().to_string(),
        ImageSource::Remote(remote) => remote.clone(),
        ImageSource::Host => "host".to_string(),
    }
}

pub(crate) fn print_prune_preview(cache_dir: &Path, selected: &[PathBuf], total_bytes: u64) {
    println!(
        "{}",
        term::styled_label("cache dir", &cache_dir.display().to_string())
    );
    println!(
        "{}",
        term::styled_label(
            "would remove",
            &format!(
                "{} ({})",
                selected.len(),
                crate::memory::format_binary_bytes(total_bytes)
            )
        )
    );
    for path in selected {
        println!(
            "{}: {}",
            term::styled_warning("would prune"),
            term::styled_dim(&path.display().to_string())
        );
    }
    println!("dry run: no cached artifacts were deleted");
}

pub(crate) fn print_prune_result(cache_dir: &Path, removed: &[PathBuf]) {
    println!(
        "{}",
        term::styled_label("cache dir", &cache_dir.display().to_string())
    );
    if removed.is_empty() {
        println!("removed: 0");
        return;
    }
    println!(
        "{}",
        term::styled_label("removed", &removed.len().to_string())
    );
    for path in removed {
        println!(
            "{}: {}",
            term::styled_warning("pruned"),
            term::styled_dim(&path.display().to_string())
        );
    }
}

pub(crate) fn print_cache_sign_result(report: &CacheSignReport) {
    println!(
        "{}",
        term::styled_label("signed image", &report.image_path.display().to_string())
    );
    println!(
        "{}",
        term::styled_label("signature", &report.signature_path.display().to_string())
    );
    println!("{}", term::styled_label("key", &report.fingerprint));
    println!("{}", term::styled_label("namespace", &report.namespace));
    println!("{}", term::styled_label("verify", &report.verify_hint));
}
