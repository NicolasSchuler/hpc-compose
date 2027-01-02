use std::fs;
use std::path::Path;

mod desugar_merge_and_validation_edges;
mod env_file_and_raw_options;
mod extends_and_services;
mod grammar_and_v2_shorthands;
mod loading_and_effective;
mod observability_migration_and_slurm_edges;
mod readiness_and_interpolation;
mod slurm_syntax_and_properties;
mod storage_notify_and_observability;

fn write_spec(tmpdir: &Path, body: &str) -> std::path::PathBuf {
    let path = tmpdir.join("compose.yaml");
    fs::write(&path, body).expect("write compose");
    path
}
