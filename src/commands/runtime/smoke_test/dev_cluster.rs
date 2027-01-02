//! Local containerized Slurm dev-cluster delegation (`test --submit --dev-cluster`).

use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;

use super::super::common::PrepareFlags;

pub(super) struct DevClusterSmokeOptions<'a> {
    pub(super) time: &'a str,
    pub(super) timeout: &'a str,
    pub(super) script_out: Option<PathBuf>,
    pub(super) wrap: &'a [String],
    pub(super) flags: PrepareFlags,
    pub(super) output_format: OutputFormat,
    pub(super) quiet: bool,
}

pub(super) fn smoke_test_via_dev_cluster(
    context: &ResolvedContext,
    options: DevClusterSmokeOptions<'_>,
) -> Result<()> {
    let DevClusterSmokeOptions {
        time,
        timeout,
        script_out,
        wrap,
        flags,
        output_format,
        quiet,
    } = options;
    let checkout_root = find_dev_cluster_checkout(&context.cwd)?;
    let project_dir = crate::path_util::repo_root_or_cwd(&context.cwd);
    let compose_files = context
        .effective_compose_files()
        .iter()
        .map(|path| dev_cluster_container_path(&project_dir, path, "compose file"))
        .collect::<Result<Vec<_>>>()?;
    let script_out = script_out
        .map(|path| {
            let absolute = crate::path_util::absolute_path(&path, &context.cwd);
            dev_cluster_container_path(&project_dir, &absolute, "--script-out")
        })
        .transpose()?;
    let devcluster_script = checkout_root.join("scripts/devcluster.sh");

    let up_status = Command::new(&devcluster_script)
        .arg("up")
        .arg("--project")
        .arg(&project_dir)
        .status()
        .with_context(|| {
            format!(
                "failed to start local Slurm dev cluster via {}",
                devcluster_script.display()
            )
        })?;
    dev_cluster_child_status_result(
        up_status,
        "local Slurm dev-cluster startup terminated by signal",
    )?;

    let mut args = vec![OsString::from("exec"), OsString::from("hpc-compose")];
    if quiet {
        args.push(OsString::from("--quiet"));
    }
    if let Some(settings_path) = &context.settings_path {
        let settings_path =
            dev_cluster_container_path(&project_dir, settings_path, "--settings-file")?;
        args.extend([
            OsString::from("--settings-file"),
            OsString::from(settings_path),
        ]);
    }
    if let Some(profile) = &context.selected_profile {
        args.extend([OsString::from("--profile"), OsString::from(profile)]);
    }
    args.extend([
        OsString::from("test"),
        OsString::from("--submit"),
        OsString::from("--time"),
        OsString::from(time),
        OsString::from("--timeout"),
        OsString::from(timeout),
    ]);
    for compose_file in &compose_files {
        args.extend([OsString::from("-f"), OsString::from(compose_file)]);
    }
    if let Some(path) = script_out {
        args.extend([OsString::from("--script-out"), OsString::from(path)]);
    }
    for entry in wrap {
        args.extend([OsString::from("--wrap"), OsString::from(entry)]);
    }
    if flags.keep_failed_prep {
        args.push(OsString::from("--keep-failed-prep"));
    }
    if flags.skip_prepare {
        args.push(OsString::from("--skip-prepare"));
    }
    if flags.force_rebuild {
        args.push(OsString::from("--force-rebuild"));
    }
    if flags.no_preflight {
        args.push(OsString::from("--no-preflight"));
    }
    if output_format == OutputFormat::Json {
        args.extend([OsString::from("--format"), OsString::from("json")]);
    }

    let exec_status = Command::new(&devcluster_script)
        .args(args)
        .status()
        .with_context(|| {
            format!(
                "failed to run test --submit inside local Slurm dev cluster via {}",
                devcluster_script.display()
            )
        })?;
    dev_cluster_child_status_result(
        exec_status,
        "local Slurm dev-cluster smoke test terminated by signal",
    )
}

pub(super) fn find_dev_cluster_checkout(start: &Path) -> Result<PathBuf> {
    if let Some(root) = find_dev_cluster_checkout_from(start) {
        return Ok(root);
    }
    if let Ok(exe) = env::current_exe()
        && let Some(root) = find_dev_cluster_checkout_from(&exe)
    {
        return Ok(root);
    }
    bail!(
        "test --submit --dev-cluster requires an hpc-compose source checkout containing scripts/devcluster.sh and dev-cluster/compose.yaml"
    );
}

pub(super) fn find_dev_cluster_checkout_from(start: &Path) -> Option<PathBuf> {
    for dir in start.ancestors() {
        if dir.join("scripts/devcluster.sh").is_file()
            && dir.join("dev-cluster/compose.yaml").is_file()
        {
            return Some(dir.to_path_buf());
        }
    }
    None
}

pub(super) fn dev_cluster_container_path(
    project_dir: &Path,
    host_path: &Path,
    label: &str,
) -> Result<String> {
    let relative = dev_cluster_project_relative_path(project_dir, host_path).with_context(|| {
        format!(
            "test --submit --dev-cluster requires {label} '{}' to live under the mounted project directory '{}'",
            host_path.display(),
            project_dir.display()
        )
    })?;
    Ok(Path::new("/workspace").join(relative).display().to_string())
}

pub(super) fn dev_cluster_project_relative_path(
    project_dir: &Path,
    host_path: &Path,
) -> Result<PathBuf> {
    if let Ok(relative) = host_path.strip_prefix(project_dir) {
        return Ok(relative.to_path_buf());
    }

    let canonical_project = fs::canonicalize(project_dir)
        .with_context(|| format!("failed to resolve {}", project_dir.display()))?;
    let canonical_host = canonical_or_parent_joined(host_path)
        .with_context(|| format!("failed to resolve {}", host_path.display()))?;
    canonical_host
        .strip_prefix(&canonical_project)
        .map(Path::to_path_buf)
        .with_context(|| "prefix not found")
}

pub(super) fn canonical_or_parent_joined(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        return fs::canonicalize(path)
            .with_context(|| format!("failed to resolve {}", path.display()));
    }
    let parent = path
        .parent()
        .with_context(|| format!("path '{}' has no parent", path.display()))?;
    let file_name = path
        .file_name()
        .with_context(|| format!("path '{}' has no file name", path.display()))?;
    Ok(fs::canonicalize(parent)
        .with_context(|| format!("failed to resolve {}", parent.display()))?
        .join(file_name))
}

pub(super) fn dev_cluster_child_status_result(
    status: std::process::ExitStatus,
    signal_message: &str,
) -> Result<()> {
    match status.code() {
        Some(0) => Ok(()),
        Some(code) => Err(crate::exit::ExitCodeError(code).into()),
        None => bail!("{signal_message}"),
    }
}
