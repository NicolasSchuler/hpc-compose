//! Construct, preview, and execute rsync project mirrors with remote-output
//! protection rules without depending on CLI or presentation layers.

use super::install::parse_version;
use super::staging::{lexical_join, warn_volumes_outside_stage};
use crate::memory::format_binary_bytes;
use crate::shell_quote;
use crate::spec::ComposeSpec;
use anyhow::{Context, Result};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};

/// Builds the `rsync -e` SSH transport command string, leaving safe SSH option
/// tokens unquoted while quoting tokens containing whitespace or shell
/// metacharacters.
pub(crate) fn build_rsync_ssh_transport(ssh_bin: &str, base_ssh_args: &[String]) -> String {
    shell_quote::join_quoted_for_shell(
        std::iter::once(ssh_bin).chain(base_ssh_args.iter().map(String::as_str)),
    )
}

/// How the live project sync reports progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RsyncProgress {
    /// No progress flags (`--quiet` runs and the dry-run deletion preview).
    None,
    /// rsync's own single-line whole-transfer progress (`--info=progress2`),
    /// drawn on an interactive terminal by rsync >= 3.1.
    Live,
    /// A captured transfer summary (`--stats`), condensed into one line after
    /// the sync; used when stderr is not interactive or rsync is too old.
    Stats,
}

/// Picks the sync progress style. `supports_progress2` probes the local rsync
/// and only runs for interactive, non-quiet invocations, so scripted and CI
/// runs never spawn an extra `rsync --version`.
pub(crate) fn choose_rsync_progress(
    show_progress: bool,
    interactive: bool,
    supports_progress2: impl FnOnce() -> bool,
) -> RsyncProgress {
    if !show_progress {
        RsyncProgress::None
    } else if interactive && supports_progress2() {
        RsyncProgress::Live
    } else {
        RsyncProgress::Stats
    }
}

/// Whether `rsync --version` reports 3.1 or newer (the first release with
/// `--info=progress2`). openrsync and Apple's rsync 2.6.9 report older
/// versions and fall back to `--stats`.
pub(crate) fn rsync_supports_info_progress2(rsync_bin: &str) -> bool {
    Command::new(rsync_bin)
        .arg("--version")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| parse_version(&String::from_utf8_lossy(&output.stdout)))
        .is_some_and(|version| version >= (3, 1, 0))
}

/// Condenses `rsync --stats` output into `N files updated (X transferred)`.
/// Handles both the rsync 3 (`regular files`) and 2.6 spellings and the
/// thousands separators rsync 3.1+ prints.
pub(crate) fn summarize_rsync_stats(stdout: &str) -> Option<String> {
    let field = |prefixes: &[&str]| {
        stdout.lines().find_map(|line| {
            let line = line.trim();
            prefixes
                .iter()
                .find_map(|prefix| line.strip_prefix(prefix))
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|value| value.replace(',', "").parse::<u64>().ok())
        })
    };
    let files = field(&[
        "Number of regular files transferred:",
        "Number of files transferred:",
    ])?;
    let bytes = field(&["Total transferred file size:"]).unwrap_or(0);
    let plural = if files == 1 { "" } else { "s" };
    Some(format!(
        "{files} file{plural} updated ({} transferred)",
        format_binary_bytes(bytes)
    ))
}

/// rsync arguments to mirror the local project into the remote stage dir. The
/// trailing slash on the source copies its contents into `stage/`. Heavy and
/// machine-local trees are always excluded; an optional `.hpcignore` adds more.
/// `progress` adds `--info=progress2` or `--stats` before the operands.
pub(crate) fn build_rsync_args(
    project_dir: &Path,
    host: &str,
    stage: &str,
    ssh_command: &str,
    hpcignore: Option<&Path>,
    protect_filters: &[String],
    progress: RsyncProgress,
) -> Vec<String> {
    let mut args = vec![
        "-az".to_string(),
        "--delete".to_string(),
        "-e".to_string(),
        ssh_command.to_string(),
        // Runtime/job state is excluded below and therefore protected from
        // `--delete`; do not protect the parent `.hpc-compose/` directory,
        // because staged settings/cluster files must still update or disappear.
        "--exclude".to_string(),
        ".git".to_string(),
        "--exclude".to_string(),
        "target".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/jobs/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/locks/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/logs/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/latest*.json".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/latest*.json.lock".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/[0-9]*/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose/local-*/".to_string(),
        "--exclude".to_string(),
        ".hpc-compose-remote".to_string(),
    ];
    if let Some(ignore) = hpcignore {
        args.push("--exclude-from".to_string());
        args.push(ignore.to_string_lossy().to_string());
    }
    args.extend(protect_filters.iter().cloned());
    match progress {
        RsyncProgress::None => {}
        RsyncProgress::Live => args.push("--info=progress2".to_string()),
        RsyncProgress::Stats => args.push("--stats".to_string()),
    }
    args.push("--".to_string());
    args.push(format!("{}/", project_dir.display()));
    args.push(format!("{host}:{stage}/"));
    args
}

/// Drops `--delete` from the option part (before the `--` operand separator)
/// of a live rsync invocation.
pub(crate) fn without_rsync_delete(args: Vec<String>) -> Vec<String> {
    let separator = args
        .iter()
        .rposition(|arg| arg == "--")
        .unwrap_or(args.len());
    args.into_iter()
        .enumerate()
        .filter(|(index, arg)| *index >= separator || arg != "--delete")
        .map(|(_, arg)| arg)
        .collect()
}

/// The same rsync invocation as a no-op preview: `--dry-run --itemize-changes`
/// is inserted before the `--` operand separator so the output lists every
/// `*deleting` path the live `--delete` sync would remove on the login node.
pub(crate) fn rsync_preview_args(live_args: &[String]) -> Vec<String> {
    let separator = live_args
        .iter()
        .rposition(|arg| arg == "--")
        .unwrap_or(live_args.len());
    let mut args = live_args[..separator].to_vec();
    args.push("--dry-run".to_string());
    args.push("--itemize-changes".to_string());
    args.extend_from_slice(&live_args[separator..]);
    args
}

/// Parses `rsync --itemize-changes` output into the paths it would delete.
pub(crate) fn parse_rsync_deletions(stdout: &str) -> Vec<String> {
    stdout
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("*deleting"))
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(str::to_string)
        .collect()
}

/// Maximum number of remote paths listed in the deletion confirmation preview.
const REMOTE_DELETE_PREVIEW_LIMIT: usize = 20;

pub(crate) fn remote_deletion_details(
    host: &str,
    stage: &str,
    deletions: &[String],
) -> Vec<String> {
    let mut details = vec![
        format!("login node: {host}"),
        format!("remote stage: {host}:{stage}"),
        format!(
            "will delete: {} path(s) on the login node that no longer exist locally",
            deletions.len()
        ),
    ];
    for path in deletions.iter().take(REMOTE_DELETE_PREVIEW_LIMIT) {
        details.push(format!("will delete: {stage}/{path}"));
    }
    let hidden = deletions.len().saturating_sub(REMOTE_DELETE_PREVIEW_LIMIT);
    if hidden > 0 {
        details.push(format!("... and {hidden} more"));
    }
    details.push(
        "keep remote-only files by listing them in .hpcignore or declaring slurm.artifacts.export_dir"
            .to_string(),
    );
    details
}

/// rsync protect filters (`P` rules shield paths from `--delete` without
/// changing what is transferred) for remote-only outputs that a sync from the
/// laptop must never wipe:
///
/// - a relative `slurm.artifacts.export_dir` under the staged project, where
///   `down`/`artifacts` export results on the login node; `${...}` templated
///   tails are cut at the first templated component (`./results/${SLURM_JOB_ID}`
///   protects `results/`). Every ancestor directory of a nested export dir is
///   protected too, so rsync never offers to delete (or fails to delete) a
///   parent that exists only on the login node;
/// - the default rendered batch script, which the remote `up` rewrites on every
///   submission next to the compose file.
pub(crate) fn remote_protect_filters_for_spec(
    spec: &ComposeSpec,
    compose_file: &Path,
    project_dir: &Path,
) -> Vec<String> {
    let mut filters = Vec::new();
    let compose_dir = compose_file.parent().unwrap_or(project_dir);
    warn_volumes_outside_stage(spec, compose_dir, project_dir);
    if let Some(export_dir) = spec
        .slurm
        .artifacts
        .as_ref()
        .and_then(|artifacts| artifacts.export_dir.as_deref())
        && let Some(rel) = export_dir_protect_prefix(export_dir, compose_dir, project_dir)
    {
        let segments = rel.split('/').collect::<Vec<_>>();
        for depth in 1..=segments.len() {
            filters.push(rsync_protect_rule(&segments[..depth], "/"));
        }
        filters.push(rsync_protect_rule(&segments, "/**"));
    }
    filters.extend(rendered_script_protect_filter(compose_file, project_dir));
    filters
}

/// The protect rule for the default rendered batch script alone, used when the
/// export dir cannot be resolved.
pub(crate) fn rendered_script_protect_filter(
    compose_file: &Path,
    project_dir: &Path,
) -> Option<String> {
    let script = crate::path_util::default_script_path(compose_file);
    let rel = script.strip_prefix(project_dir).ok()?;
    let rel = rel.to_string_lossy();
    let segments = rel.split('/').collect::<Vec<_>>();
    Some(rsync_protect_rule(&segments, ""))
}

/// Builds an anchored `--filter=P /<segments><suffix>` rule. rsync treats a
/// pattern as a wildcard pattern (where `\` escapes) only when it contains
/// `*`, `?`, or `[`; in that case every literal `\ * ? [ ]` in the path is
/// backslash-escaped so a directory named `run[1]` or `a*b` matches only
/// itself.
pub(crate) fn rsync_protect_rule(segments: &[&str], suffix: &str) -> String {
    let path = segments.join("/");
    let is_wildcard = |text: &str| text.contains(['*', '?', '[']);
    let path = if is_wildcard(&path) || is_wildcard(suffix) {
        let mut escaped = String::with_capacity(path.len());
        for ch in path.chars() {
            if matches!(ch, '\\' | '*' | '?' | '[' | ']') {
                escaped.push('\\');
            }
            escaped.push(ch);
        }
        escaped
    } else {
        path
    };
    format!("--filter=P /{path}{suffix}")
}

/// The static, project-relative directory prefix of a relative export dir, or
/// `None` when it is absolute, fully templated, or resolves outside (or to) the
/// staged project root.
pub(super) fn export_dir_protect_prefix(
    export_dir: &str,
    compose_dir: &Path,
    project_dir: &Path,
) -> Option<String> {
    let export_dir = export_dir.trim();
    if export_dir.is_empty() || Path::new(export_dir).is_absolute() {
        return None;
    }
    let static_prefix: PathBuf = Path::new(export_dir)
        .components()
        .take_while(|component| !component.as_os_str().to_string_lossy().contains('$'))
        .collect();
    let resolved = lexical_join(compose_dir, &static_prefix);
    let rel = resolved.strip_prefix(project_dir).ok()?;
    let rel = rel.to_string_lossy().trim_matches('/').to_string();
    (!rel.is_empty()).then_some(rel)
}

/// Outcome of a live `rsync` execution.
#[derive(Debug)]
pub(crate) struct RsyncRunOutcome {
    pub(crate) status: ExitStatus,
    pub(crate) stats_summary: Option<String>,
}

/// Runs the live project sync. rsync's own output (progress or stats) never
/// reaches stdout, which belongs to the delegated command's results.
pub(crate) fn run_live_rsync(
    rsync_bin: &str,
    args: &[String],
    progress: RsyncProgress,
) -> Result<RsyncRunOutcome> {
    const RSYNC_FAILED: &str = "failed to run rsync (is rsync installed on this host?)";
    match progress {
        RsyncProgress::None | RsyncProgress::Live => {
            let status = Command::new(rsync_bin)
                .args(args)
                .stdout(Stdio::from(io::stderr()))
                .status()
                .context(RSYNC_FAILED)?;
            Ok(RsyncRunOutcome {
                status,
                stats_summary: None,
            })
        }
        RsyncProgress::Stats => {
            let output = Command::new(rsync_bin)
                .args(args)
                .stdin(Stdio::null())
                .stderr(Stdio::inherit())
                .output()
                .context(RSYNC_FAILED)?;
            let stats_summary = output
                .status
                .success()
                .then(|| summarize_rsync_stats(&String::from_utf8_lossy(&output.stdout)))
                .flatten();
            Ok(RsyncRunOutcome {
                status: output.status,
                stats_summary,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn rsync_supports_info_progress2_and_run_live_rsync_work_with_fake_binary() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let fake_v3 = tmp.path().join("rsync-v3");
        crate::platform::write_test_script(
            &fake_v3,
            "#!/bin/sh\nif [ \"$1\" = '--version' ]; then echo 'rsync  version 3.2.7  protocol version 31'; exit 0; fi\n\
             printf 'Number of regular files transferred: 2\\nTotal transferred file size: 4,096 bytes\\n'\nexit 0\n",
        );
        let fake_v2 = tmp.path().join("rsync-v2");
        crate::platform::write_test_script(
            &fake_v2,
            "#!/bin/sh\necho 'rsync  version 2.6.9  protocol version 29'\nexit 0\n",
        );
        assert!(rsync_supports_info_progress2(
            &fake_v3.display().to_string()
        ));
        assert!(!rsync_supports_info_progress2(
            &fake_v2.display().to_string()
        ));

        let live = run_live_rsync(&fake_v3.display().to_string(), &[], RsyncProgress::None)
            .expect("live none");
        assert!(live.status.success());
        assert_eq!(live.stats_summary, None);

        let stats = run_live_rsync(&fake_v3.display().to_string(), &[], RsyncProgress::Stats)
            .expect("live stats");
        assert!(stats.status.success());
        assert_eq!(
            stats.stats_summary.as_deref(),
            Some("2 files updated (4.0 KiB transferred)")
        );
    }
}
