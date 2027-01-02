use std::fs;
use std::path::{Path, PathBuf};

use super::{
    commit_prepared_image, runtime_service, safe_cache_dir, write_fake_enroot, write_fake_sbatch,
    write_fake_srun, write_script, write_valid_compose,
};
use crate::cache::observation::{artifact_presence, reuse_expectation};
use crate::cli::{
    AuthoringCommand, CacheCommands, Commands, HoldOnExit, LifecycleCommand, OutputFormat,
    RemoteInstallMode, RuntimeLaunchArgs, StatsOutputFormat, SubmissionCommand, WatchMode,
};
use crate::commands::{run_command, run_command_with_file};
use crate::output::common::{resolve_output_format, resolve_stats_output_format, yes_no};
use crate::output::json::to_pretty_json;
use crate::planner::{ImageSource, PreparedImageSpec};
use crate::spec::RuntimeBackend;
use crate::tracked_paths::log_file_name_for_service;

#[test]
fn pretty_json_boundary_preserves_serde_shape_and_trailing_newline_policy() {
    let value = serde_json::json!({"schema_version": 1, "items": ["a", "b"]});
    let expected = serde_json::to_string_pretty(&value).expect("serde baseline");
    let actual = to_pretty_json(&value).expect("output boundary");
    assert_eq!(actual.as_bytes(), expected.as_bytes());
    assert!(!actual.ends_with('\n'), "printing owns the single newline");
}

#[test]
fn common_output_format_resolution_preserves_defaults_and_json_precedence() {
    assert_eq!(resolve_output_format(None), OutputFormat::Text);
    assert_eq!(
        resolve_output_format(Some(OutputFormat::Text)),
        OutputFormat::Text
    );
    assert_eq!(
        resolve_output_format(Some(OutputFormat::Json)),
        OutputFormat::Json
    );

    assert_eq!(resolve_stats_output_format(None), StatsOutputFormat::Text);
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Text)),
        StatsOutputFormat::Text
    );
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Json)),
        StatsOutputFormat::Json
    );
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Csv)),
        StatsOutputFormat::Csv
    );
}

fn rust_sources_under(root: &Path) -> Vec<PathBuf> {
    let mut sources = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).expect("read source directory") {
            let path = entry.expect("read source entry").path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                sources.push(path);
            }
        }
    }
    sources
}

fn is_unit_test_source(path: &Path, root: &Path) -> bool {
    let file_name = path.file_name().and_then(|name| name.to_str());
    let relative = path.strip_prefix(root).unwrap_or(path);
    matches!(file_name, Some("tests.rs"))
        || file_name.is_some_and(|name| name.ends_with("_tests.rs"))
        || relative
            .components()
            .any(|component| component.as_os_str() == "tests")
}

#[test]
fn is_unit_test_source_ignores_ancestor_tests_directory_outside_root() {
    let root = Path::new("/tmp/tests/hpc-compose/src/commands");
    assert!(!is_unit_test_source(&root.join("runtime/stats.rs"), root));
    assert!(is_unit_test_source(&root.join("runtime/tests.rs"), root));
    assert!(is_unit_test_source(
        &root.join("runtime/stats_tests.rs"),
        root
    ));
    assert!(is_unit_test_source(
        &root.join("runtime/tests/helpers.rs"),
        root
    ));
}

fn production_prefix(source: &str) -> &str {
    source
        .split_once("\n#[cfg(test)]\nmod tests")
        .map_or(source, |(production, _)| production)
}

#[test]
fn command_json_uses_the_output_serialization_boundary() {
    let commands = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/commands");
    let offenders: Vec<_> = rust_sources_under(&commands)
        .into_iter()
        .filter(|path| !is_unit_test_source(path, &commands))
        .filter(|path| {
            let source = fs::read_to_string(path).expect("read command source");
            production_prefix(&source).contains("serde_json::to_string_pretty")
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "command handlers must use output::to_pretty_json: {offenders:?}"
    );
}

#[test]
fn runtime_children_use_explicit_dependencies() {
    let runtime = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/commands/runtime");
    let offenders: Vec<_> = rust_sources_under(&runtime)
        .into_iter()
        .filter(|path| {
            !is_unit_test_source(path, &runtime)
                && path.file_name().and_then(|name| name.to_str()) != Some("mod.rs")
        })
        .filter(|path| {
            let source = fs::read_to_string(path).expect("read runtime source");
            production_prefix(&source).contains("use super::*;")
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "runtime command modules must name parent dependencies: {offenders:?}"
    );

    let facade = fs::read_to_string(runtime.join("mod.rs")).expect("read runtime facade");
    assert!(
        !facade.contains("pub(super) use"),
        "runtime facade must not expose a hidden mega-prelude"
    );
}

#[test]
fn yes_no_helper_covers_both_variants() {
    assert_eq!(yes_no(true), "yes");
    assert_eq!(yes_no(false), "no");
}

#[test]
fn cache_artifact_state_observes_path_presence() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("artifact.sqsh");

    assert_eq!(
        artifact_presence(&artifact).cache_state_label(),
        "cache miss"
    );
    fs::write(&artifact, "artifact").expect("artifact");
    assert_eq!(
        artifact_presence(&artifact).cache_state_label(),
        "cache hit"
    );
    fs::remove_file(&artifact).expect("remove artifact");
    assert_eq!(
        artifact_presence(&artifact).cache_state_label(),
        "cache miss"
    );
}

#[test]
fn sanitize_service_log_file_name_work() {
    assert_eq!(
        log_file_name_for_service("svc/name.with spaces"),
        "svc_x2f_name_x2e_with_x20_spaces.log"
    );
}

#[test]
fn runtime_cache_state_covers_prepare_and_local_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_sqsh = tmpdir.path().join("local.sqsh");
    let local_sif = tmpdir.path().join("local.sif");
    let remote_sqsh = tmpdir.path().join("remote.sqsh");
    std::fs::write(&local_sqsh, "x").expect("local");
    std::fs::write(&local_sif, "x").expect("local sif");
    std::fs::write(&remote_sqsh, "x").expect("remote");

    let with_forced_prepare = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        remote_sqsh.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    assert_eq!(
        reuse_expectation(&with_forced_prepare, RuntimeBackend::Pyxis).label(),
        "rebuild on prepare"
    );

    let forced_with_missing_artifact = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("forced-missing.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    assert_eq!(
        reuse_expectation(&forced_with_missing_artifact, RuntimeBackend::Pyxis).label(),
        "rebuild on prepare"
    );

    let with_cached_prepare = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        remote_sqsh.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    commit_prepared_image(&with_cached_prepare);
    assert_eq!(
        reuse_expectation(&with_cached_prepare, RuntimeBackend::Pyxis).label(),
        "cache hit"
    );

    let missing_prepare = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("prepared-missing.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    assert_eq!(
        reuse_expectation(&missing_prepare, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );

    let prepared_local_with_missing_source = runtime_service(
        ImageSource::LocalSif(tmpdir.path().join("missing-source.sif")),
        remote_sqsh.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    assert_eq!(
        reuse_expectation(&prepared_local_with_missing_source, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );

    let local_present = runtime_service(
        ImageSource::LocalSqsh(local_sqsh.clone()),
        tmpdir.path().join("unused-runtime.sqsh"),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_present, RuntimeBackend::Pyxis).label(),
        "local image present"
    );

    let local_missing = runtime_service(
        ImageSource::LocalSqsh(tmpdir.path().join("missing.sqsh")),
        remote_sqsh.clone(),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_missing, RuntimeBackend::Pyxis).label(),
        "local image missing"
    );

    let local_sif_present = runtime_service(
        ImageSource::LocalSif(local_sif),
        tmpdir.path().join("unused-runtime.sif"),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_sif_present, RuntimeBackend::Pyxis).label(),
        "local image present"
    );

    let local_sif_missing = runtime_service(
        ImageSource::LocalSif(tmpdir.path().join("missing.sif")),
        remote_sqsh.clone(),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_sif_missing, RuntimeBackend::Pyxis).label(),
        "local image missing"
    );

    let remote_present = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        remote_sqsh.clone(),
        None,
    );
    assert_eq!(
        reuse_expectation(&remote_present, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );
    crate::cache::upsert_base_manifest(
        &remote_sqsh,
        &remote_present.name,
        &remote_present.source,
        &crate::runtime_plan::base_image_cache_key(&remote_present),
    )
    .expect("base manifest");
    assert_eq!(
        reuse_expectation(&remote_present, RuntimeBackend::Pyxis).label(),
        "cache hit"
    );

    let remote_missing = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("missing-remote.sqsh"),
        None,
    );
    assert_eq!(
        reuse_expectation(&remote_missing, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );

    let host = runtime_service(ImageSource::Host, remote_sqsh, None);
    assert_eq!(
        reuse_expectation(&host, RuntimeBackend::Pyxis).label(),
        "host runtime"
    );
}

#[test]
fn render_from_path_reports_the_missing_compose_file() {
    let path = Path::new("/definitely/missing/compose.yaml");
    let err = crate::commands::load::load_runtime_plan_from_path(path)
        .and_then(|runtime| crate::render::render_script(&runtime))
        .expect_err("missing");
    assert!(err.to_string().contains("/definitely/missing/compose.yaml"));
}

#[test]
fn cancel_job_covers_remaining_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let empty_fail = tmpdir.path().join("scancel-empty");
    write_script(&empty_fail, "#!/bin/bash\nset -euo pipefail\nexit 1\n");
    let err =
        crate::job::cancel_job("42", empty_fail.to_str().expect("path")).expect_err("empty fail");
    assert_eq!(err.to_string(), "scancel failed for job 42");

    let stderr_fail = tmpdir.path().join("scancel-stderr");
    write_script(
        &stderr_fail,
        "#!/bin/bash\nset -euo pipefail\necho boom >&2\nexit 1\n",
    );
    let err =
        crate::job::cancel_job("42", stderr_fail.to_str().expect("path")).expect_err("stderr fail");
    assert!(err.to_string().contains("scancel failed for job 42: boom"));

    let err = crate::job::cancel_job(
        "42",
        tmpdir.path().join("missing-bin").to_str().expect("path"),
    )
    .expect_err("missing binary");
    assert!(err.to_string().contains("failed to execute"));
}

#[test]
fn run_command_covers_success_and_error_arms() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_valid_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch_ok = write_fake_sbatch(tmpdir.path(), true);
    let sbatch_fail = write_fake_sbatch(tmpdir.path(), false);
    let empty_cache = tmpdir.path().join("empty-cache");
    fs::create_dir_all(&empty_cache).expect("empty cache");
    let no_id_sbatch = tmpdir.path().join("sbatch-no-id");
    write_script(
        &no_id_sbatch,
        "#!/bin/bash\nset -euo pipefail\necho 'submitted without id'\n",
    );
    let scancel_ok = tmpdir.path().join("scancel-ok");
    write_script(
        &scancel_ok,
        "#!/bin/bash\nset -euo pipefail\necho 'cancel ok'\n",
    );
    let scancel_fail = tmpdir.path().join("scancel-fail");
    write_script(
        &scancel_fail,
        "#!/bin/bash\nset -euo pipefail\necho 'denied' >&2\nexit 1\n",
    );

    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Validate {
            strict_env: false,
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("validate");
    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Render {
            output: None,
            annotate: false,
            wrap: Vec::new(),
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("render stdout");
    let rendered = tmpdir.path().join("rendered.sbatch");
    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Render {
            output: Some(rendered.clone()),
            annotate: false,
            wrap: Vec::new(),
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("render file");
    assert!(rendered.exists());
    let render_err = run_command_with_file(
        Commands::Authoring(AuthoringCommand::Render {
            output: Some(tmpdir.path().join("missing-parent/rendered.sbatch")),
            annotate: false,
            wrap: Vec::new(),
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect_err("render write failure");
    assert!(
        render_err
            .to_string()
            .contains("failed to write rendered script")
    );

    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Prepare(Box::new(
            crate::cli::PrepareArgs {
                container_bins: crate::cli::ContainerBinArgs {
                    enroot_bin: Some(enroot.display().to_string()),
                    ..Default::default()
                },
                force_rebuild: true,
                ..Default::default()
            },
        ))),
        Some(compose.clone()),
    )
    .expect("prepare");

    let err = run_command_with_file(
        Commands::Authoring(AuthoringCommand::Preflight(Box::new(
            crate::cli::PreflightArgs {
                strict: true,
                container_bins: crate::cli::ContainerBinArgs {
                    enroot_bin: Some(enroot.display().to_string()),
                    ..Default::default()
                },
                submit_bins: crate::cli::SlurmSubmitBinArgs {
                    sbatch_bin: Some(sbatch_ok.display().to_string()),
                    srun_bin: Some(srun.display().to_string()),
                },
                ..Default::default()
            },
        ))),
        Some(compose.clone()),
    )
    .expect_err("strict warnings");
    assert!(err.to_string().contains("preflight reported warnings"));
    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Preflight(Box::new(
            crate::cli::PreflightArgs {
                container_bins: crate::cli::ContainerBinArgs {
                    enroot_bin: Some(enroot.display().to_string()),
                    ..Default::default()
                },
                submit_bins: crate::cli::SlurmSubmitBinArgs {
                    sbatch_bin: Some(sbatch_ok.display().to_string()),
                    srun_bin: Some(srun.display().to_string()),
                },
                ..Default::default()
            },
        ))),
        Some(compose.clone()),
    )
    .expect("non-strict preflight");

    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Inspect(Box::new(
            crate::cli::InspectArgs {
                tree: false,
                dependencies: false,
                dependencies_format: crate::cli::DependencyOutputFormat::Text,
                wrap: Vec::new(),
                format: None,
            },
        ))),
        Some(compose.clone()),
    )
    .expect("inspect");

    let make_up = |sbatch: &Path, no_preflight: bool, script_out: Option<PathBuf>| {
        Commands::Submission(SubmissionCommand::Up(Box::new(crate::cli::UpArgs {
            launch: RuntimeLaunchArgs {
                container_bins: crate::cli::ContainerBinArgs {
                    enroot_bin: Some(enroot.display().to_string()),
                    ..Default::default()
                },
                skip_prepare: true,
                no_preflight,
                ..Default::default()
            },
            prepare_verbose: false,
            script_out,
            wrap: Vec::new(),
            submit_bins: crate::cli::SlurmSubmitBinArgs {
                sbatch_bin: Some(sbatch.display().to_string()),
                srun_bin: Some(srun.display().to_string()),
            },
            query_bins: Default::default(),
            local: false,
            allow_resume_changes: false,
            resume_diff_only: false,
            dry_run: false,
            detach: true,
            watch_queue: false,
            queue_warn_after: None,
            watch_mode: WatchMode::Auto,
            hold_on_exit: HoldOnExit::Failure,
            notify: None,
            no_receipt: false,
            format: None,
            print_endpoints: false,
            metrics_interval: None,
            no_metrics: false,
            parent_job: None,
            relation: crate::cli::LineageRelationArg::Rerun,
            yes: false,
            remote: None,
            remote_install: RemoteInstallMode::Auto,
        })))
    };

    let err = run_command_with_file(make_up(&sbatch_fail, true, None), Some(compose.clone()))
        .expect_err("sbatch fail");
    assert!(err.to_string().contains("sbatch failed"));

    run_command_with_file(
        make_up(&sbatch_ok, false, Some(tmpdir.path().join("submit.sbatch"))),
        Some(compose.clone()),
    )
    .expect("submit");
    run_command_with_file(
        make_up(
            &no_id_sbatch,
            true,
            Some(tmpdir.path().join("submit-no-id.sbatch")),
        ),
        Some(compose.clone()),
    )
    .expect("submit without id");

    run_command(Commands::Lifecycle(LifecycleCommand::Cache {
        command: CacheCommands::List {
            cache_dir: Some(cache_dir.clone()),
            format: None,
        },
    }))
    .expect("cache list");
    run_command(Commands::Lifecycle(LifecycleCommand::Cache {
        command: CacheCommands::List {
            cache_dir: Some(empty_cache),
            format: None,
        },
    }))
    .expect("cache list empty");
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Inspect {
                service: Some("app".into()),
                format: None,
            },
        }),
        Some(compose.clone()),
    )
    .expect("cache inspect");
    let err = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: Some(cache_dir.clone()),
                age: None,
                all_unused: true,
                dry_run: false,
                yes: false,
                format: None,
            },
        }),
        None,
    )
    .expect_err("missing file");
    assert!(err.to_string().contains("--all-unused requires -f/--file"));
    let err = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: Some(cache_dir.clone()),
                age: Some(7),
                all_unused: true,
                dry_run: false,
                yes: false,
                format: None,
            },
        }),
        Some(compose.clone()),
    )
    .expect_err("conflicting strategies");
    assert!(
        err.to_string()
            .contains("cache prune accepts only one strategy at a time")
    );
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: Some(cache_dir),
                age: Some(999),
                all_unused: false,
                dry_run: false,
                yes: true,
                format: None,
            },
        }),
        None,
    )
    .expect("prune age");
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: None,
                age: None,
                all_unused: true,
                dry_run: false,
                yes: true,
                format: None,
            },
        }),
        Some(compose.clone()),
    )
    .expect("prune all unused");

    // 12345 has no tracked record for this compose file, so cancelling it
    // needs explicit confirmation (a typo would otherwise scancel a stranger's
    // job); without a terminal that is a usage error.
    let untracked = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cancel(Box::new(crate::cli::CancelArgs {
            job_id: Some("12345".into()),
            scancel_bin: Some(scancel_ok.display().to_string()),
            ..Default::default()
        }))),
        Some(compose.clone()),
    )
    .expect_err("untracked cancel requires --yes");
    assert!(untracked.to_string().contains("requires --yes"));
    assert_eq!(crate::exit::exit_code_for(&untracked), 2);
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cancel(Box::new(crate::cli::CancelArgs {
            job_id: Some("12345".into()),
            scancel_bin: Some(scancel_ok.display().to_string()),
            yes: true,
            ..Default::default()
        }))),
        Some(compose.clone()),
    )
    .expect("cancel ok");
    let cancel_err = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cancel(Box::new(crate::cli::CancelArgs {
            job_id: Some("12345".into()),
            scancel_bin: Some(scancel_fail.display().to_string()),
            yes: true,
            ..Default::default()
        }))),
        Some(compose.clone()),
    )
    .expect_err("cancel fail");
    assert!(
        cancel_err
            .to_string()
            .contains("scancel failed for job 12345")
    );
}
