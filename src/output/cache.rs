use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::Result;
use hpc_compose::cache::CacheEntryKind;
use hpc_compose::planner::ImageSource;
use hpc_compose::term;
use serde::Serialize;

use super::yes_no;

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct CacheArtifactInspect {
    pub(crate) path: PathBuf,
    pub(crate) artifact_present: bool,
    pub(crate) manifest_path: PathBuf,
    pub(crate) manifest: Option<hpc_compose::cache::CacheEntryManifest>,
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
    pub(crate) removed_count: usize,
    pub(crate) removed_paths: Vec<PathBuf>,
}

pub(crate) fn print_cache_inspect(report: &CacheInspectReport) -> Result<()> {
    write_cache_inspect(&mut io::stdout(), report)
}

pub(super) fn write_cache_inspect(
    writer: &mut impl Write,
    report: &CacheInspectReport,
) -> Result<()> {
    for service in &report.services {
        writeln!(writer, "service: {}", service.service_name)?;
        writeln!(writer, "source image: {}", service.source_image)?;

        if let Some(base_artifact) = &service.base_artifact {
            writeln!(writer, "base artifact: {}", base_artifact.path.display())?;
            if let Some(base_registry) = &service.base_registry {
                writeln!(writer, "base registry: {base_registry}")?;
            }
            write_cache_artifact_block(writer, base_artifact)?;
        }

        writeln!(
            writer,
            "runtime artifact: {}",
            service.runtime_artifact.path.display()
        )?;
        write_cache_artifact_block(writer, &service.runtime_artifact)?;
        writeln!(
            writer,
            "current reuse expectation: {}",
            service.current_reuse_expectation
        )?;
        if let Some(note) = &service.note {
            writeln!(writer, "note: {note}")?;
        }
        writeln!(writer)?;
    }
    Ok(())
}

fn write_cache_artifact_block(
    writer: &mut impl Write,
    artifact: &CacheArtifactInspect,
) -> Result<()> {
    writeln!(
        writer,
        "artifact present: {}",
        yes_no(artifact.artifact_present)
    )?;
    writeln!(
        writer,
        "manifest path: {}",
        artifact.manifest_path.display()
    )?;
    if let Some(manifest) = &artifact.manifest {
        let kind = match manifest.kind {
            CacheEntryKind::Base => "base",
            CacheEntryKind::Prepared => "prepared",
            CacheEntryKind::Dataset => "dataset",
            CacheEntryKind::Model => "model",
            CacheEntryKind::Source => "source",
            CacheEntryKind::Unknown => "unknown",
        };
        writeln!(writer, "manifest kind: {kind}")?;
        writeln!(writer, "manifest cache key: {}", manifest.cache_key)?;
        writeln!(writer, "manifest source: {}", manifest.source_image)?;
        writeln!(
            writer,
            "manifest services: {}",
            manifest.service_names.join(",")
        )?;
        writeln!(writer, "manifest created_at: {}", manifest.created_at)?;
        writeln!(writer, "manifest last_used_at: {}", manifest.last_used_at)?;
        if manifest.kind == CacheEntryKind::Prepared {
            writeln!(
                writer,
                "prepare root: {}",
                manifest.prepare_root.unwrap_or(true)
            )?;
            writeln!(
                writer,
                "prepare commands: {}",
                if manifest.prepare_commands.is_empty() {
                    "0".to_string()
                } else {
                    manifest.prepare_commands.join(" | ")
                }
            )?;
            writeln!(
                writer,
                "force rebuild due to mounts: {}",
                yes_no(manifest.force_rebuild_due_to_mounts)
            )?;
        }
    } else {
        writeln!(writer, "manifest present: no")?;
    }
    Ok(())
}

pub(crate) fn source_image_display(source: &ImageSource) -> String {
    match source {
        ImageSource::LocalSqsh(path) => path.display().to_string(),
        ImageSource::LocalSif(path) => path.display().to_string(),
        ImageSource::Remote(remote) => remote.clone(),
        ImageSource::Host => "host".to_string(),
    }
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
