//! Shared test fixtures and sharded unit test suite for `commands::runtime`.

mod dev_smoke_and_local;
mod locks_launch_and_inspect;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::context::{ResolvedBinaries, ResolvedContext, ResolvedValue, ValueSource};

fn write_compose(root: &Path) -> PathBuf {
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  app:\n    image: docker://redis:7\nslurm:\n  cache_dir: {}\n",
            root.join("cache").display()
        ),
    )
    .expect("write compose");
    compose
}

fn write_local_compose(root: &Path) -> PathBuf {
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = root.join("compose-local.yaml");
    fs::write(
            &compose,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                root.join("cache-local").display()
            ),
        )
        .expect("write local compose");
    compose
}

fn write_local_compose_with_services(root: &Path) -> PathBuf {
    let local_image = root.join("local-rich.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = root.join("compose-local-rich.yaml");
    fs::write(
            &compose,
            format!(
                "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\n    readiness:\n      type: log\n      pattern: ready\n      timeout: 5\n  worker:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                local_image.display(),
                root.join("cache-rich").display()
            ),
        )
        .expect("write rich local compose");
    compose
}

fn resolved_string(value: &str) -> ResolvedValue<String> {
    ResolvedValue {
        value: value.to_string(),
        source: ValueSource::Cli,
    }
}

fn context_for(compose: &Path, cwd: &Path) -> ResolvedContext {
    ResolvedContext {
        cwd: cwd.to_path_buf(),
        settings_path: None,
        settings_base_dir: None,
        selected_profile: None,
        compose_file: ResolvedValue {
            value: compose.to_path_buf(),
            source: ValueSource::Cli,
        },
        compose_input: None,
        compose_files: ResolvedValue {
            value: vec![compose.to_path_buf()],
            source: ValueSource::Cli,
        },
        cache_dir: ResolvedValue {
            value: cwd.join(".cache/hpc-compose"),
            source: ValueSource::Builtin,
        },
        login_host: None,
        login_user: None,
        remote_dir: None,
        ssh_opts: Vec::new(),
        cluster_profile: None,
        enroot_temp_dir: None,
        workspace: None,
        resource_profiles: BTreeMap::new(),
        binaries: ResolvedBinaries {
            enroot: resolved_string("/definitely/missing-enroot"),
            apptainer: resolved_string("/definitely/missing-apptainer"),
            singularity: resolved_string("/definitely/missing-singularity"),
            salloc: resolved_string("/definitely/missing-salloc"),
            sbatch: resolved_string("/definitely/missing-sbatch"),
            srun: resolved_string("/definitely/missing-srun"),
            scontrol: resolved_string("/definitely/missing-scontrol"),
            sinfo: resolved_string("/definitely/missing-sinfo"),
            squeue: resolved_string("/definitely/missing-squeue"),
            sacct: resolved_string("/definitely/missing-sacct"),
            sstat: resolved_string("/definitely/missing-sstat"),
            scancel: resolved_string("/definitely/missing-scancel"),
            ssh: resolved_string("/definitely/missing-ssh"),
            rsync: resolved_string("/definitely/missing-rsync"),
            ssh_keygen: resolved_string("/definitely/missing-ssh-keygen"),
            cosign: resolved_string("/definitely/missing-cosign"),
        },
        huggingface_cli_bin: "huggingface-cli".to_string(),
        interpolation_vars: BTreeMap::new(),
        interpolation_var_sources: BTreeMap::new(),
        watch: Default::default(),
        trust: Default::default(),
    }
}
