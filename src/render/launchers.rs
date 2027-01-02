//! Layer-0 render leaf owning static shell launchers and interactive shell
//! argument rendering (`salloc` bootstrap, RStudio PAM launcher, `shell --image`).

use std::fmt::Write as _;
use std::path::Path;

use crate::shell_quote;
use crate::tracked_paths::{
    ALLOCATION_DIR_NAME, LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME, METADATA_DIR_NAME,
};

/// Rootless-safe POSIX shell launcher for RStudio Server (`rserver`).
///
/// Running `rserver` directly bypasses Rocker's root-only `/init` `PASSWORD`
/// setup. This launcher writes the `$PASSWORD` environment variable and
/// expected username into owner-only `0600` files inside a `0700` temp
/// directory and wires `--auth-pam-helper-path` to a tiny PAM helper that
/// validates login submissions without exposing the password on argv or
/// depending on PAM environment pass-through.
pub(crate) const RSTUDIO_LAUNCH_SCRIPT: &str = include_str!("shell/rstudio_launch.sh");

const ALLOCATION_BOOTSTRAP_SCRIPT: &str = include_str!("shell/allocation_bootstrap.bash");
const ALLOCATION_BOOTSTRAP_BODY_MARKER: &str = "# --- bootstrap body ---\n";

/// Inputs for [`render_allocation_bootstrap_script`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct AllocationBootstrapOptions<'a> {
    pub(crate) submit_dir: &'a Path,
    pub(crate) scontrol_bin: &'a str,
    pub(crate) compose_file: &'a Path,
    pub(crate) cache_dir: &'a Path,
    pub(crate) project_dir: &'a Path,
    pub(crate) runtime_backend: &'a str,
}

/// Renders the Bash bootstrap script executed inside an interactive `salloc`
/// allocation to materialize allocation metadata and export `HPC_COMPOSE_*`
/// environment variables.
#[must_use]
pub(crate) fn render_allocation_bootstrap_script(
    options: &AllocationBootstrapOptions<'_>,
) -> String {
    let body = ALLOCATION_BOOTSTRAP_SCRIPT
        .split_once(ALLOCATION_BOOTSTRAP_BODY_MARKER)
        .map(|(_, body)| body)
        .unwrap_or(ALLOCATION_BOOTSTRAP_SCRIPT);

    let submit_dir = options.submit_dir.display().to_string();
    let compose_file = options.compose_file.display().to_string();
    let cache_dir = options.cache_dir.display().to_string();
    let project_dir = options.project_dir.display().to_string();

    let mut out = String::with_capacity(body.len() + 512);
    out.push_str("#!/usr/bin/env bash\nset -euo pipefail\n");
    let _ = writeln!(out, "submit_dir={}", shell_quote::quote(&submit_dir));
    let _ = writeln!(
        out,
        "scontrol_bin={}",
        shell_quote::quote(options.scontrol_bin)
    );
    let _ = writeln!(out, "compose_file={}", shell_quote::quote(&compose_file));
    let _ = writeln!(out, "cache_dir={}", shell_quote::quote(&cache_dir));
    let _ = writeln!(out, "project_dir={}", shell_quote::quote(&project_dir));
    let _ = writeln!(
        out,
        "runtime_backend={}",
        shell_quote::quote(options.runtime_backend)
    );
    let _ = writeln!(
        out,
        "metadata_dir_name={}",
        shell_quote::quote(METADATA_DIR_NAME)
    );
    let _ = writeln!(
        out,
        "allocation_dir_name={}",
        shell_quote::quote(ALLOCATION_DIR_NAME)
    );
    let _ = writeln!(
        out,
        "nodelist_file_name={}",
        shell_quote::quote(LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME)
    );
    out.push_str(body);
    out
}

/// Appends Pyxis container-shell `srun` flags (`--pty`, `--container-image=`,
/// optional `--container-env=`) and the interactive command onto `base_srun_args`.
///
/// Inserts `"--"` before `command_override` when its first token starts with
/// `'-'` so it cannot be interpreted as an `srun` flag.
#[must_use]
pub(crate) fn build_interactive_image_shell_args(
    mut base_srun_args: Vec<String>,
    image: &str,
    env_keys: &[&str],
    command_override: &[String],
) -> Vec<String> {
    base_srun_args.push("--pty".to_string());
    base_srun_args.push(format!("--container-image={image}"));
    if !env_keys.is_empty() {
        base_srun_args.push(format!("--container-env={}", env_keys.join(",")));
    }
    if command_override.is_empty() {
        base_srun_args.push("bash".to_string());
        base_srun_args.push("-l".to_string());
    } else {
        if command_override
            .first()
            .is_some_and(|arg| arg.starts_with('-'))
        {
            base_srun_args.push("--".to_string());
        }
        base_srun_args.extend(command_override.iter().cloned());
    }
    base_srun_args
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn allocation_bootstrap_quotes_metacharacters_and_avoids_placeholder_collisions() {
        assert!(
            ALLOCATION_BOOTSTRAP_SCRIPT.contains(ALLOCATION_BOOTSTRAP_BODY_MARKER),
            "allocation_bootstrap.bash must contain the bootstrap body marker"
        );
        let submit_dir = Path::new("/tmp/sub'dir $(id)");
        let compose_file = Path::new("/tmp/sub'dir/compose.yaml");
        let cache_dir = Path::new("/shared/cache/@CACHE_DIR@");
        let project_dir = Path::new("/tmp/sub'dir");
        let rendered = render_allocation_bootstrap_script(&AllocationBootstrapOptions {
            submit_dir,
            scontrol_bin: "/opt/slurm bin/scontrol",
            compose_file,
            cache_dir,
            project_dir,
            runtime_backend: "pyxis",
        });

        assert!(!rendered.contains("submit_dir='.'\n"));
        assert!(rendered.contains("submit_dir='/tmp/sub'\"'\"'dir $(id)'\n"));
        assert!(rendered.contains("scontrol_bin='/opt/slurm bin/scontrol'\n"));
        assert!(rendered.contains("cache_dir='/shared/cache/@CACHE_DIR@'\n"));
        assert!(rendered.contains("cd -- \"$submit_dir\"\n"));
        assert!(rendered.contains("\"$scontrol_bin\" show hostnames"));

        #[cfg(unix)]
        {
            let status = std::process::Command::new("bash")
                .args(["-n", "-c", &rendered])
                .status()
                .expect("bash -n");
            assert!(
                status.success(),
                "rendered allocation bootstrap must pass bash -n"
            );
        }
    }

    #[test]
    fn rstudio_launch_script_is_valid_posix_sh_and_protects_credentials() {
        assert!(RSTUDIO_LAUNCH_SCRIPT.starts_with("#!/bin/sh\n"));
        assert!(RSTUDIO_LAUNCH_SCRIPT.contains("chmod 700 \"$auth_dir\""));
        assert!(RSTUDIO_LAUNCH_SCRIPT.contains("chmod 600 \"$auth_dir/password\""));
        assert!(RSTUDIO_LAUNCH_SCRIPT.contains("--auth-none=0"));

        #[cfg(unix)]
        {
            let status = std::process::Command::new("sh")
                .args(["-n", "-c", RSTUDIO_LAUNCH_SCRIPT])
                .status()
                .expect("sh -n");
            assert!(
                status.success(),
                "RSTUDIO_LAUNCH_SCRIPT must pass POSIX sh -n"
            );
        }
    }

    #[test]
    fn interactive_image_shell_args_defaults_to_login_bash_and_guards_dash_command() {
        let default_args = build_interactive_image_shell_args(
            vec!["--gpus=1".to_string()],
            "python:3.12",
            &["FOO", "BAR"],
            &[],
        );
        assert_eq!(
            default_args,
            vec![
                "--gpus=1",
                "--pty",
                "--container-image=python:3.12",
                "--container-env=FOO,BAR",
                "bash",
                "-l",
            ]
        );

        let dash_args = build_interactive_image_shell_args(
            Vec::new(),
            "alpine:3.20",
            &[],
            &["-weird-bin".to_string(), "--flag".to_string()],
        );
        assert_eq!(
            dash_args,
            vec![
                "--pty",
                "--container-image=alpine:3.20",
                "--",
                "-weird-bin",
                "--flag",
            ]
        );
    }
}
