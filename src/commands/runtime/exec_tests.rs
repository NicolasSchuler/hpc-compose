
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use crate::cli::{HoldOnExit, WatchMode};
use crate::job::repository::SubmissionBackend;

use super::{
    PrepareFlags, ResourceCliOptions, RunEphemeralOptions, RunWatchOptions,
    SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
    build_submission_record_with_options, check_shell_service_config_drift, load,
    resolve_shell_scratch_mount, run_ephemeral, shell, shell_service,
};

#[test]
fn run_watch_defaults_to_line_mode_unless_flags_ask_for_the_tui() {
    let resolve = RunWatchOptions::resolve;
    let options = |watch_mode, hold_on_exit| RunWatchOptions {
        watch_mode,
        hold_on_exit,
    };
    assert_eq!(
        resolve(None, None),
        options(WatchMode::Line, HoldOnExit::Failure)
    );
    // Holding the final view only exists in the TUI, so it implies auto.
    assert_eq!(
        resolve(None, Some(HoldOnExit::Always)),
        options(WatchMode::Auto, HoldOnExit::Always)
    );
    // An explicit mode always wins.
    for mode in [WatchMode::Auto, WatchMode::Tui, WatchMode::Line] {
        assert_eq!(
            resolve(Some(mode), None),
            options(mode, HoldOnExit::Failure)
        );
        assert_eq!(
            resolve(Some(mode), Some(HoldOnExit::Never)),
            options(mode, HoldOnExit::Never)
        );
    }
}

#[test]
fn resolve_shell_scratch_mount_anchors_relative_base_to_submit_dir() {
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmpdir = tempfile::Builder::new()
        .prefix("shell-scratch-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let root = tmpdir.path();
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            concat!(
                "name: shell-scratch\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "services:\n",
                "  app:\n",
                "    image: alpine:3.20\n",
                "    command: [echo, ok]\n",
            ),
            root.join("cache").display()
        ),
    )
    .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let submit_dir = root.join("submitted-from");
    let record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        &submit_dir,
        &root.join("job.sbatch"),
        &plan,
        "7788",
        SubmissionBackend::Slurm,
    )
    .expect("record");

    let relative = hpc_compose::spec::ScratchConfig {
        scope: hpc_compose::spec::ScratchScope::default(),
        base: "./scratch/${SLURM_JOB_ID}".to_string(),
        mount: "/scratch".to_string(),
        cleanup: hpc_compose::spec::ScratchCleanupPolicy::default(),
    };
    let (rel_host, rel_mount) = resolve_shell_scratch_mount(&relative, &record);
    assert_eq!(rel_host, submit_dir.join("scratch/7788/7788"));
    assert_eq!(rel_mount, "/scratch");

    let absolute = hpc_compose::spec::ScratchConfig {
        scope: hpc_compose::spec::ScratchScope::default(),
        base: "/nvme/scratch".to_string(),
        mount: "/work".to_string(),
        cleanup: hpc_compose::spec::ScratchCleanupPolicy::default(),
    };
    let (abs_host, abs_mount) = resolve_shell_scratch_mount(&absolute, &record);
    assert_eq!(abs_host, PathBuf::from("/nvme/scratch/7788"));
    assert_eq!(abs_mount, "/work");
}

#[test]
fn is_structural_shell_drift_path_classifies_runtime_scratch_and_service_fields() {
    for path in [
        "runtime",
        "x-runtime",
        "x-runtime.backend",
        "runtime.apptainer.bin",
        "x-runtime.flags",
        "slurm.cache_dir",
        "slurm.scratch",
        "slurm.scratch.base",
        "x-slurm.cache_dir",
        "x-slurm.scratch",
        "x-slurm.scratch.mount",
        "services.trainer",
        "services.trainer.image",
        "services.trainer.volumes",
        "services.trainer.volumes[0]",
        "services.trainer.volumes.data",
        "services.trainer.working_dir",
        "services.trainer.prepare",
        "services.trainer.prepare.pip",
        "services.trainer.x-runtime",
        "services.trainer.x-runtime.backend",
        "services.trainer.x-enroot",
        "services.trainer.x-enroot.writable",
    ] {
        assert!(
            hpc_compose::job::diagnosis::is_structural_shell_drift_path(path, "trainer"),
            "expected structural drift for {path}"
        );
    }

    for path in [
        "slurm.time",
        "slurm.partition",
        "services.other",
        "services.other.image",
        "services.trainer.command",
        "services.trainer.environment.FOO",
        "services.trainer.ports[0]",
    ] {
        assert!(
            !hpc_compose::job::diagnosis::is_structural_shell_drift_path(path, "trainer"),
            "did not expect structural drift for {path}"
        );
    }
}

#[test]
fn check_shell_service_config_drift_handles_missing_snapshot_nonstructural_and_structural_drift() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let img1 = root.join("v1.sqsh");
    let img2 = root.join("v2.sqsh");
    fs::write(&img1, b"v1").expect("img1");
    fs::write(&img2, b"v2").expect("img2");
    let compose = root.join("compose.yaml");
    let write_spec = |image: &PathBuf, env_val: &str| {
        fs::write(
                &compose,
                format!(
                    "name: drift\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n    environment:\n      MODE: {}\n",
                    root.join("cache").display(),
                    image.display(),
                    env_val
                ),
            )
            .expect("write compose");
    };

    write_spec(&img1, "a");
    let load_from_compose = || {
        let ctx = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: Some(compose.clone()),
            binary_overrides: Default::default(),
            huggingface_cli_bin: None,
        })
        .expect("resolve context");
        crate::commands::load::load_submission_inputs(
            crate::commands::load::LoadRequest::from_context(&ctx),
        )
        .expect("load submission inputs")
    };
    let loaded_v1 = load_from_compose();
    let mut record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("drift.sbatch"),
        &loaded_v1.runtime_plan,
        "8801",
        SubmissionBackend::Slurm,
    )
    .expect("record");
    let secrets = BTreeSet::new();

    // Missing snapshot gracefully warns and returns Ok.
    record.config_snapshot_yaml = None;
    check_shell_service_config_drift(&record, "app", &loaded_v1.effective_config, &secrets, false)
        .expect("missing snapshot should succeed");

    // Matching snapshot returns Ok.
    record.config_snapshot_yaml = Some(
        crate::job::repository::effective_config_snapshot_yaml(
            &loaded_v1.effective_config,
            &secrets,
        )
        .expect("snapshot yaml"),
    );
    check_shell_service_config_drift(&record, "app", &loaded_v1.effective_config, &secrets, false)
        .expect("unchanged spec should succeed");

    // Non-structural drift (env change) warns and still succeeds without --allow-drift.
    write_spec(&img1, "b");
    let loaded_env = load_from_compose();
    check_shell_service_config_drift(
        &record,
        "app",
        &loaded_env.effective_config,
        &secrets,
        false,
    )
    .expect("non-structural drift should succeed");

    // Structural drift (image change) fails with UsageError unless allow_drift is true.
    write_spec(&img2, "b");
    let loaded_img = load_from_compose();
    let err = check_shell_service_config_drift(
        &record,
        "app",
        &loaded_img.effective_config,
        &secrets,
        false,
    )
    .expect_err("structural drift should be refused");
    assert!(
        err.downcast_ref::<crate::exit::UsageError>().is_some(),
        "expected UsageError, got: {err:#}"
    );
    assert!(err.to_string().contains("services.app.image"), "{err:#}");
    assert!(err.to_string().contains("--allow-drift"), "{err:#}");

    check_shell_service_config_drift(&record, "app", &loaded_img.effective_config, &secrets, true)
        .expect("structural drift should proceed with allow_drift=true");
}

#[test]
fn run_ephemeral_and_shell_validation_cover_input_and_state_error_paths() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    let local_img = root.join("img.sqsh");
    fs::write(&local_img, "sqsh").unwrap();
    let compose = root.join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "name: exec-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '60']\n",
                cache_dir.display(),
                local_img.display()
            ),
        )
        .unwrap();

    let make_ctx = |srun: String, squeue: String, sacct: String| {
        hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: root.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            binary_overrides: hpc_compose::context::BinaryOverrides {
                srun: Some(srun),
                squeue: Some(squeue),
                sacct: Some(sacct),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap()
    };

    let ctx = make_ctx(
        "/definitely/missing-srun".to_string(),
        "/definitely/missing-squeue".to_string(),
        "/definitely/missing-sacct".to_string(),
    );
    let default_watch = RunWatchOptions::resolve(None, None);
    let flags = PrepareFlags {
        keep_failed_prep: false,
        skip_prepare: true,
        force_rebuild: false,
        no_preflight: true,
        verbose: false,
    };

    // run_ephemeral input validation errors
    let ephemeral_opts = |command: Vec<String>| RunEphemeralOptions {
        image: "alpine:3.20".into(),
        command,
        wrap: Vec::new(),
        resource_options: ResourceCliOptions::default(),
        dataset: None,
        output: None,
        script_out: None,
        flags,
        local: false,
        watch: default_watch,
        quiet: true,
    };
    assert!(
        run_ephemeral(ctx.clone(), ephemeral_opts(Vec::new()))
            .expect_err("empty command")
            .to_string()
            .contains("requires a command after --")
    );
    assert!(
        run_ephemeral(
            ctx.clone(),
            RunEphemeralOptions {
                dataset: Some(PathBuf::from("   ")),
                ..ephemeral_opts(vec!["echo".into()])
            },
        )
        .expect_err("blank dataset")
        .to_string()
        .contains("non-empty path")
    );
    assert!(
        run_ephemeral(
            ctx.clone(),
            RunEphemeralOptions {
                dataset: Some(PathBuf::from("hf://org/ds")),
                ..ephemeral_opts(vec!["echo".into()])
            },
        )
        .expect_err("url dataset")
        .to_string()
        .contains("not a 'hf://' URL")
    );
    assert!(
        run_ephemeral(
            ctx.clone(),
            RunEphemeralOptions {
                output: Some(PathBuf::new()),
                ..ephemeral_opts(vec!["echo".into()])
            },
        )
        .expect_err("empty output")
        .to_string()
        .contains("non-empty directory")
    );
    assert!(
        run_ephemeral(
            ctx.clone(),
            RunEphemeralOptions {
                wrap: vec!["other=env".into()],
                ..ephemeral_opts(vec!["echo".into()])
            },
        )
        .expect_err("unknown wrap service")
        .to_string()
        .contains("unknown --wrap service 'other'")
    );
    if cfg!(not(target_os = "linux")) {
        assert!(
            run_ephemeral(
                ctx.clone(),
                RunEphemeralOptions {
                    image: local_img.display().to_string(),
                    wrap: vec!["run=env".into()],
                    local: true,
                    ..ephemeral_opts(vec!["echo".into()])
                },
            )
            .expect_err("local on macOS")
            .to_string()
            .contains("only supported on Linux")
        );
    }

    // shell: command_override + missing srun_bin + failing srun_bin
    assert!(
        shell(
            ctx.clone(),
            "alpine:3.20".into(),
            vec!["echo".into(), "hi".into()],
            ResourceCliOptions::default(),
        )
        .expect_err("missing srun")
        .to_string()
        .contains("failed to execute")
    );

    let fail_srun = root.join("fail-srun");
    crate::platform::write_test_script(&fail_srun, "#!/bin/sh\nexit 7\n");
    let squeue_done = root.join("squeue-done");
    crate::platform::write_test_script(&squeue_done, "#!/bin/sh\nexit 0\n");
    let sacct_done = root.join("sacct-done");
    crate::platform::write_test_script(&sacct_done, "#!/bin/sh\necho COMPLETED\n");
    let ctx_fail = make_ctx(
        fail_srun.display().to_string(),
        squeue_done.display().to_string(),
        sacct_done.display().to_string(),
    );
    let shell_code_err = shell(
        ctx_fail.clone(),
        "alpine:3.20".into(),
        vec!["echo".into(), "hi".into()],
        ResourceCliOptions::default(),
    )
    .expect_err("srun exit 7");
    assert_eq!(crate::exit::exit_code_for(&shell_code_err), 7);

    // shell_service: missing tracked job
    assert!(
        shell_service(
            ctx_fail.clone(),
            "app".into(),
            Some("99999".into()),
            false,
            Vec::new(),
            Vec::new(),
        )
        .expect_err("missing job")
        .to_string()
        .contains("no tracked job '99999'")
    );

    // Seed a local-backend record -> shell_service rejects local backend
    let loaded = load::load_submission_inputs(load::LoadRequest::from_context(&ctx_fail)).unwrap();
    let local_rec = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &root.join("local.sh"),
        &loaded.runtime_plan,
        "local-1",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .unwrap();
    hpc_compose::job::repository::write_submission_record(&local_rec).unwrap();
    assert!(
        shell_service(
            ctx_fail.clone(),
            "app".into(),
            Some("local-1".into()),
            false,
            Vec::new(),
            Vec::new(),
        )
        .expect_err("local backend rejected")
        .to_string()
        .contains("Slurm")
    );

    // Seed a Slurm record -> unknown service, terminal job, missing srun, failing srun
    let slurm_rec = build_submission_record_with_options(
        &compose,
        root,
        &root.join("job.sbatch"),
        &loaded.runtime_plan,
        "55600",
        &SubmissionRecordBuildOptions::default(),
    )
    .unwrap();
    hpc_compose::job::repository::write_submission_record(&slurm_rec).unwrap();

    assert!(
        shell_service(
            ctx_fail.clone(),
            "missing-svc".into(),
            Some("55600".into()),
            false,
            Vec::new(),
            Vec::new(),
        )
        .expect_err("unknown service")
        .to_string()
        .contains("missing-svc")
    );
    assert!(
        shell_service(
            ctx_fail.clone(),
            "app".into(),
            Some("55600".into()),
            false,
            Vec::new(),
            Vec::new(),
        )
        .expect_err("terminal job")
        .to_string()
        .contains("COMPLETED")
    );

    // Now mark squeue as RUNNING so shell_service proceeds to spawn srun -> test missing & failing srun
    let squeue_run = root.join("squeue-run");
    crate::platform::write_test_script(&squeue_run, "#!/bin/sh\necho RUNNING\n");
    let ctx_missing_srun = make_ctx(
        "/definitely/missing-srun".to_string(),
        squeue_run.display().to_string(),
        sacct_done.display().to_string(),
    );
    assert!(
        shell_service(
            ctx_missing_srun,
            "app".into(),
            Some("55600".into()),
            false,
            vec!["id".into()],
            Vec::new(),
        )
        .expect_err("missing srun in shell_service")
        .to_string()
        .contains("failed to execute")
    );

    let ctx_fail_srun = make_ctx(
        fail_srun.display().to_string(),
        squeue_run.display().to_string(),
        sacct_done.display().to_string(),
    );
    let svc_code_err = shell_service(
        ctx_fail_srun,
        "app".into(),
        Some("55600".into()),
        false,
        vec!["id".into()],
        Vec::new(),
    )
    .expect_err("failing srun in shell_service");
    assert_eq!(crate::exit::exit_code_for(&svc_code_err), 7);
}
