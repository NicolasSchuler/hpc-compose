#![allow(dead_code, unused_imports)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

mod cli_runner;
mod fake_remote;
mod fake_runtime;
mod fake_slurm;
mod fixtures;
mod node;

pub(crate) use cli_runner::{
    InterruptedRun, SENSITIVE_ENV_NAME_NEEDLES, assert_failure, assert_submitted, assert_success,
    bin_path, clear_global_option_env, has_normalized_line, has_normalized_line_prefix, kv_value,
    normalized_lines, read_script_body, run_cli, run_cli_and_interrupt_when,
    run_cli_until_stdout_contains, run_cli_with_env, shell_quote, static_notice_counts,
    stderr_text, stdout_text, submitted_headline, test_bash_path, write_failing_tool, write_script,
};
pub(crate) use fake_remote::{write_fake_rsync, write_fake_ssh, write_ssh_rule};
pub(crate) use fake_runtime::{
    write_fake_enroot, write_fake_module, write_fake_nvidia_smi, write_fake_sif_runtime,
    write_gpu_sampler_output,
};
pub(crate) use fake_slurm::{
    FakeSacctStep, FakeSlurmCluster, FakeSlurmClusterBuilder, FakeSqueueStep, WatchLifecycleSpec,
    write_fake_sacct, write_fake_sacct_accounting, write_fake_sacct_failure,
    write_fake_sacct_with_argv_log, write_fake_salloc, write_fake_sbatch,
    write_fake_sbatch_parsable_runs_script, write_fake_sbatch_runs_script,
    write_fake_sbatch_runs_script_ignoring_job_exit, write_fake_sbatch_runs_script_with_job_output,
    write_fake_sbatch_runs_script_with_nodelist, write_fake_sbatch_with_log, write_fake_scancel,
    write_fake_scontrol, write_fake_squeue, write_fake_squeue_with_argv_log, write_fake_srun,
    write_fake_srun_capture, write_fake_srun_failure, write_fake_srun_failure_policy,
    write_fake_srun_failure_policy_plan, write_fake_sstat, write_fake_sstat_failure,
};
pub(crate) use fixtures::{
    ReportJobFixtureSpec, TrackedJobFiles, replace_submission_record_for_test, runtime_plan,
    safe_cache_dir, write_artifacts_compose, write_compose, write_env_compose,
    write_example_compose, write_metrics_compose, write_mount_prepare_compose,
    write_prepare_compose, write_report_tracked_job, write_tracked_job_files,
};
pub(crate) use node::{
    SKIP_NODE_TESTS_ENV, assert_zero_cdn_and_valid_csp, run_in_node, run_node_script,
    run_node_script_with, state_bundle_dir_as_archive_root, tag_body,
};

/// Returns the repository root directory from Cargo's manifest path.
pub(crate) fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// Copies the directory tree `from` to `to`, creating `to`.
pub(crate) fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("create copy target");
    for entry in fs::read_dir(from).expect("read tree") {
        let entry = entry.expect("tree entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("entry type").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).expect("copy file");
        }
    }
}

/// Snapshots every entry under `root` without following symlinks, recording
/// symlink targets verbatim so read-only replay checks never dereference
/// escaping or broken links.
pub(crate) fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries = fs::read_dir(dir)
            .expect("read_dir")
            .map(|entry| entry.expect("entry").path())
            .collect::<Vec<_>>();
        entries.sort();
        for path in entries {
            let rel = path.strip_prefix(base).expect("strip prefix").to_path_buf();
            let meta = fs::symlink_metadata(&path).expect("symlink_metadata");
            if meta.file_type().is_symlink() {
                let target = fs::read_link(&path).expect("read_link");
                out.insert(rel, format!("symlink:{}", target.display()).into_bytes());
            } else if meta.is_dir() {
                walk(base, &path, out);
            } else {
                out.insert(rel, fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}
