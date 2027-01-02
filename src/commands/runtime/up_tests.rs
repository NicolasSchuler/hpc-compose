
use std::cell::RefCell;
use std::fs;
use std::path::{Path, PathBuf};

use crate::cli::{HoldOnExit, OutputFormat, WatchMode};
use crate::context::{ResolveRequest, ResolvedContext, resolve};
use crate::job::observations::SchedulerOptions;
use crate::job::repository::{
    JobProvenance, LineageRelation, SubmissionBackend, SubmissionKind,
    SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
    write_submission_record,
};
use crate::prepare::{ArtifactAction, ArtifactStatus, PrepareSummary, ServicePrepareResult};
use crate::spec::{HfStageKind, HfStageSource, StageInConfig, StageMode};

use super::{
    DuplicateGuardOptions, attach_resolved_artifact_provenance, diff_lines,
    guard_against_active_duplicate_submission_with_prompt, maybe_check_resume_diff,
    resolve_submission_lineage, watch_with_fallback,
};

fn write_test_compose(root: &Path, name: &str, body: &str) -> PathBuf {
    let path = root.join(name);
    fs::write(&path, body).expect("write compose");
    path
}

fn resolve_test_context(
    root: &Path,
    compose: &Path,
    squeue_bin: Option<String>,
    sacct_bin: Option<String>,
) -> ResolvedContext {
    let overrides = hpc_compose::context::BinaryOverrides {
        squeue: squeue_bin,
        sacct: sacct_bin,
        ..Default::default()
    };
    resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        profile: None,
        settings_file: None,
        compose_file_override: Some(compose.to_path_buf()),
        binary_overrides: overrides,
        huggingface_cli_bin: None,
    })
    .expect("resolve context")
}

#[test]
fn guard_against_active_duplicate_submission_covers_decline_confirm_non_interactive_quiet_and_terminal()
 {
    // Place the fixture outside `/tmp` so Linux preflight does not flag
    // `slurm.cache_dir` as node-local `/tmp` storage.
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("runtime-sub-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let compose = write_test_compose(
        root,
        "compose.yaml",
        &format!(
            "name: dup-guard\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n",
            root.join("cache").display(),
            img.display()
        ),
    );
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    let squeue_state = root.join("squeue.state");
    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    crate::platform::write_test_script(
        &squeue_bin,
        &format!(
            "#!/bin/sh\ncat '{}' 2>/dev/null || true\n",
            squeue_state.display()
        ),
    );
    crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\necho 'COMPLETED|0:0|0|None'\n");

    let ctx = resolve_test_context(
        root,
        &compose,
        Some(squeue_bin.display().to_string()),
        Some(sacct_bin.display().to_string()),
    );

    // No prior tracked submission -> Ok without prompt or warning.
    let warned = RefCell::new(Vec::new());
    guard_against_active_duplicate_submission_with_prompt(
        &ctx,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: true,
        },
        |_| panic!("should not prompt without prior record"),
        |msg| warned.borrow_mut().push(msg),
    )
    .expect("no prior record");
    assert!(warned.borrow().is_empty());

    // Seed a tracked Slurm submission.
    let record = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &root.join("job.sbatch"),
        &plan,
        "50101",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    // Active RUNNING job + interactive decline -> UsageError.
    fs::write(&squeue_state, "RUNNING|None\n").expect("squeue running");
    let prompt_seen = RefCell::new(String::new());
    let decline_err = guard_against_active_duplicate_submission_with_prompt(
        &ctx,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: true,
        },
        |prompt| {
            *prompt_seen.borrow_mut() = prompt.to_string();
            Ok(false)
        },
        |_| panic!("should not warn on interactive prompt"),
    )
    .expect_err("declining must abort");
    assert!(
        decline_err
            .to_string()
            .contains("aborted duplicate submission while job 50101 is still RUNNING"),
        "{decline_err:#}"
    );
    assert!(
        prompt_seen.borrow().contains("started")
            && prompt_seen.borrow().contains("Submit another?"),
        "{}",
        prompt_seen.borrow()
    );

    // Active PENDING job + interactive confirm -> Ok(()).
    fs::write(&squeue_state, "PENDING|Resources\n").expect("squeue pending");
    guard_against_active_duplicate_submission_with_prompt(
        &ctx,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: true,
        },
        |prompt| {
            assert!(prompt.contains("queued"), "{prompt}");
            Ok(true)
        },
        |_| panic!("should not warn when confirmed interactively"),
    )
    .expect("confirming must succeed");

    // Non-interactive -> emits warning with watch hint and returns Ok.
    warned.borrow_mut().clear();
    guard_against_active_duplicate_submission_with_prompt(
        &ctx,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: false,
        },
        |_| panic!("should not prompt non-interactively"),
        |msg| warned.borrow_mut().push(msg),
    )
    .expect("non-interactive warns and proceeds");
    assert_eq!(warned.borrow().len(), 1);
    assert!(
        warned.borrow()[0].contains("hpc-compose watch"),
        "{}",
        warned.borrow()[0]
    );

    // Quiet -> neither prompts nor warns.
    warned.borrow_mut().clear();
    guard_against_active_duplicate_submission_with_prompt(
        &ctx,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: true,
            yes: false,
            interactive: true,
        },
        |_| panic!("quiet must not prompt"),
        |msg| warned.borrow_mut().push(msg),
    )
    .expect("quiet skips prompt and warning");
    assert!(warned.borrow().is_empty());

    // Terminal scheduler state (squeue empty -> sacct COMPLETED) -> Ok without prompt or warn.
    fs::write(&squeue_state, "").expect("squeue empty");
    guard_against_active_duplicate_submission_with_prompt(
        &ctx,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: true,
        },
        |_| panic!("terminal job must not prompt"),
        |_| panic!("terminal job must not warn"),
    )
    .expect("terminal job passes cleanly");
}

#[test]
fn diff_lines_and_maybe_check_resume_diff_cover_all_branches() {
    assert_eq!(diff_lines("a\nb\n", "a\nb\n"), None);
    let diff = diff_lines("same\nold\nremoved\n", "same\nnew\n").expect("diff");
    assert!(diff.contains(" same\n"), "{diff}");
    assert!(diff.contains("-old\n+new\n"), "{diff}");
    assert!(diff.contains("-removed\n"), "{diff}");
    let added = diff_lines("a\n", "a\nb\n").expect("added");
    assert!(added.contains("+b\n"), "{added}");

    // Place the fixture outside `/tmp` so Linux preflight does not flag
    // `slurm.cache_dir` as node-local `/tmp` storage.
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("runtime-sub-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let resume_dir = root.join("resume");
    let compose = write_test_compose(
        root,
        "compose.yaml",
        &format!(
            "name: resume-diff\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
            root.join("cache").display(),
            resume_dir.display(),
            img.display()
        ),
    );
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    // --resume-diff-only + JSON is rejected.
    let json_err = maybe_check_resume_diff(
        &compose,
        Some(&resume_dir),
        "name: resume-diff\n",
        false,
        true,
        OutputFormat::Json,
    )
    .expect_err("resume-diff-only + json");
    assert!(
        json_err.to_string().contains("--format json"),
        "{json_err:#}"
    );

    // No resume_dir configured.
    assert!(
        maybe_check_resume_diff(&compose, None, "a\n", false, true, OutputFormat::Text)
            .expect("diff-only without resume_dir")
    );
    assert!(
        !maybe_check_resume_diff(&compose, None, "a\n", false, false, OutputFormat::Text)
            .expect("submit without resume_dir")
    );

    // No prior tracked submission for resume_dir.
    assert!(
        maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "a\n",
            false,
            true,
            OutputFormat::Text
        )
        .expect("diff-only without prior submission")
    );
    assert!(
        !maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "a\n",
            false,
            false,
            OutputFormat::Text
        )
        .expect("submit without prior submission")
    );

    // Prior submission without config_snapshot_yaml.
    let rec_no_snap = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &root.join("job1.sbatch"),
        &plan,
        "60001",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions {
            kind: SubmissionKind::Main,
            config_snapshot_yaml: None,
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("record 1");
    write_submission_record(&rec_no_snap).expect("write rec 1");
    assert!(
        maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "version: 1\n",
            false,
            true,
            OutputFormat::Text
        )
        .expect("diff-only without snapshot")
    );
    assert!(
        !maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "version: 1\n",
            false,
            false,
            OutputFormat::Text
        )
        .expect("submit without snapshot")
    );

    // Prior submission with config_snapshot_yaml: matching vs drifted.
    let rec_with_snap = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &root.join("job2.sbatch"),
        &plan,
        "60002",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions {
            kind: SubmissionKind::Main,
            config_snapshot_yaml: Some("name: resume-diff\nmode: v1\n".to_string()),
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("record 2");
    write_submission_record(&rec_with_snap).expect("write rec 2");

    // No changes.
    assert!(
        maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\nmode: v1\n",
            false,
            true,
            OutputFormat::Text
        )
        .expect("diff-only unchanged")
    );
    assert!(
        !maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\nmode: v1\n",
            false,
            false,
            OutputFormat::Text
        )
        .expect("submit unchanged")
    );

    // Drifted: --resume-diff-only returns Ok(true).
    assert!(
        maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\nmode: v2\n",
            false,
            true,
            OutputFormat::Text
        )
        .expect("diff-only drifted")
    );

    // Drifted without --allow-resume-changes refuses.
    let drift_err = maybe_check_resume_diff(
        &compose,
        Some(&resume_dir),
        "name: resume-diff\nmode: v2\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect_err("drift must refuse");
    assert!(
        drift_err.to_string().contains("--allow-resume-changes"),
        "{drift_err:#}"
    );

    // Drifted with --allow-resume-changes proceeds (returns Ok(false)).
    assert!(
        !maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\nmode: v2\n",
            true,
            false,
            OutputFormat::Text
        )
        .expect("allow-resume-changes proceeds")
    );
}

#[test]
fn attach_resolved_artifact_provenance_populates_prepare_local_and_staged_inputs() {
    // Place the fixture outside `/tmp` so Linux preflight does not flag
    // `slurm.cache_dir` as node-local `/tmp` storage.
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("runtime-sub-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let root = tmp.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_img = root.join("local.sqsh");
    fs::write(&local_img, b"local-sqsh-bytes").expect("local img");

    let compose = write_test_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
version: "2"
name: prov-demo
slurm:
  cache_dir: {cache}
services:
  prepared:
    image: alpine:3.20
    command: [echo, p]
  local_svc:
    image: {local}
    command: [echo, l]
"#,
            cache = cache_dir.display(),
            local = local_img.display(),
        ),
    );
    let mut plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    // Add a Host service (must be skipped) and duplicate HF stage_in entries.
    let mut host_svc = plan.ordered_services[1].clone();
    host_svc.name = "host_svc".to_string();
    host_svc.source = hpc_compose::planner::ImageSource::Host;
    plan.ordered_services.push(host_svc);

    plan.slurm.stage_in.push(StageInConfig {
        from: None,
        to: "/data/model-a".to_string(),
        mode: StageMode::Copy,
        hf: Some(HfStageSource {
            repo: "org/shared-repo".to_string(),
            revision: "rev1".to_string(),
            kind: HfStageKind::Model,
        }),
    });
    plan.slurm.stage_in.push(StageInConfig {
        from: None,
        to: "/data/model-b".to_string(),
        mode: StageMode::Copy,
        hf: Some(HfStageSource {
            repo: "org/shared-repo".to_string(),
            revision: "rev2".to_string(),
            kind: HfStageKind::Dataset,
        }),
    });
    plan.slurm.stage_in.push(StageInConfig {
        from: None,
        to: "/data/unique".to_string(),
        mode: StageMode::Copy,
        hf: Some(HfStageSource {
            repo: "org/unique-ds".to_string(),
            revision: "main-sha".to_string(),
            kind: HfStageKind::Dataset,
        }),
    });

    let receipt = crate::trust::ContainerVerificationReceipt {
        backend: crate::trust::VerificationBackendKind::SshSig,
        verified_artifact_sha256: "aaaa".to_string(),
        verified_artifact_size_bytes: 12,
        verified_at_unix: 1_700_000_000,
        principal: "ci@example.org".to_string(),
        key_fingerprint: "SHA256:test".to_string(),
        namespace: "hpc-compose:container:v1".to_string(),
        trust_root_sha256: None,
        offline: true,
    };
    let summary = PrepareSummary {
        services: vec![ServicePrepareResult {
            service_name: "prepared".to_string(),
            base_image: Some(ArtifactStatus {
                path: cache_dir.join("base.sqsh"),
                action: ArtifactAction::Reused,
                note: None,
                artifact_sha256: Some("base-sha".to_string()),
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: Some(receipt.clone()),
            }),
            runtime_image: ArtifactStatus {
                path: cache_dir.join("runtime.sqsh"),
                action: ArtifactAction::Built,
                note: None,
                artifact_sha256: Some("rt-sha".to_string()),
                registry_digest: Some("sha256:reg123".to_string()),
                base_artifact_sha256: Some("base-sha".to_string()),
                prepare_recipe_sha256: Some("recipe-sha".to_string()),
                verification: Some(receipt),
            },
        }],
    };

    let mut prov = JobProvenance {
        tool_version: "0.5.4".to_string(),
        git: None,
        image_refs: Default::default(),
        image_digests: Default::default(),
        staged_inputs: Default::default(),
        source_content_hash: None,
        service_wraps: Default::default(),
    };
    attach_resolved_artifact_provenance(&mut prov, &plan, Some(&summary));

    assert!(!prov.image_digests.contains_key("host_svc"));
    let prep_digest = prov.image_digests.get("prepared").expect("prepared digest");
    assert_eq!(prep_digest.artifact_sha256.as_deref(), Some("rt-sha"));
    assert_eq!(
        prep_digest.registry_digest.as_deref(),
        Some("sha256:reg123")
    );
    assert_eq!(
        prep_digest.base_artifact_sha256.as_deref(),
        Some("base-sha")
    );
    assert_eq!(
        prep_digest.prepare_recipe_sha256.as_deref(),
        Some("recipe-sha")
    );
    assert!(prep_digest.base_verification.is_some());
    assert!(prep_digest.runtime_verification.is_some());

    let local_digest = prov
        .image_digests
        .get("local_svc")
        .expect("local_svc digest");
    assert!(local_digest.artifact_sha256.is_some());

    // Unique repo uses bare hf:// key; duplicate repos disambiguate with @rev#to.
    assert!(prov.staged_inputs.contains_key("hf://org/unique-ds"));
    assert!(
        prov.staged_inputs
            .contains_key("hf://org/shared-repo@rev1#/data/model-a")
    );
    assert!(
        prov.staged_inputs
            .contains_key("hf://org/shared-repo@rev2#/data/model-b")
    );
}

#[test]
fn resolve_submission_lineage_handles_explicit_parent_and_resume_dir_precedence() {
    // Place the fixture outside `/tmp` so Linux preflight does not flag
    // `slurm.cache_dir` as node-local `/tmp` storage.
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("runtime-sub-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let resume_dir = root.join("resume");
    let compose = write_test_compose(
        root,
        "compose.yaml",
        &format!(
            "name: lineage-demo\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
            root.join("cache").display(),
            resume_dir.display(),
            img.display()
        ),
    );
    let other_compose = write_test_compose(
        root,
        "other.yaml",
        &format!(
            "name: other-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
            root.join("cache").display(),
            img.display()
        ),
    );
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    // Empty explicit parent -> UsageError.
    let empty_err =
        resolve_submission_lineage(root, &compose, None, Some(("   ", LineageRelation::Rerun)))
            .expect_err("empty parent job");
    assert!(
        empty_err
            .downcast_ref::<crate::exit::UsageError>()
            .is_some()
    );

    // Missing parent -> best-effort edge with root_job_id == parent_id.
    let missing = resolve_submission_lineage(
        root,
        &compose,
        None,
        Some(("99999", LineageRelation::Derived)),
    )
    .expect("best-effort lineage")
    .expect("Some lineage");
    assert_eq!(missing.parent_job_id, "99999");
    assert_eq!(missing.root_job_id, "99999");
    assert_eq!(missing.relation, LineageRelation::Derived);
    assert!(missing.parent_compose_file.is_none());

    // Neither explicit parent nor resume_dir -> None.
    assert!(
        resolve_submission_lineage(root, &compose, None, None)
            .expect("none lineage")
            .is_none()
    );

    // Seed parent record with existing root_job_id and older timestamp.
    let mut parent_rec = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &root.join("p.sbatch"),
        &plan,
        "70001",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions {
            lineage: Some(hpc_compose::job::repository::JobLineage {
                parent_job_id: "70000".to_string(),
                root_job_id: "70000".to_string(),
                relation: LineageRelation::Resume,
                parent_compose_file: None,
            }),
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("parent rec");
    parent_rec.submitted_at = 1_700_000_100;
    write_submission_record(&parent_rec).expect("write parent");

    // Explicit parent inherits root_job_id and records parent_compose_file when compose differs.
    let cross = resolve_submission_lineage(
        root,
        &other_compose,
        None,
        Some(("70001", LineageRelation::Rerun)),
    )
    .expect("cross compose lineage")
    .expect("Some");
    assert_eq!(cross.parent_job_id, "70001");
    assert_eq!(cross.root_job_id, "70000");
    assert_eq!(
        cross.parent_compose_file.as_deref(),
        Some(compose.as_path())
    );

    // Resume dir with latest.json pointing to 70001 resolves Resume lineage.
    let meta_dir = resume_dir.join(crate::tracked_paths::RESUME_METADATA_DIR_NAME);
    fs::create_dir_all(&meta_dir).expect("meta dir");
    fs::write(
        meta_dir.join(crate::tracked_paths::LATEST_RECORD_FILE_NAME),
        r#"{"job_id":"70001"}"#,
    )
    .expect("write latest meta");
    let resumed = resolve_submission_lineage(root, &compose, Some(&resume_dir), None)
        .expect("resume lineage")
        .expect("Some");
    assert_eq!(resumed.parent_job_id, "70001");
    assert_eq!(resumed.root_job_id, "70000");
    assert_eq!(resumed.relation, LineageRelation::Resume);

    // Newer tracked record for same resume_dir supersedes older meta_parent_id.
    let mut newer_rec = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &root.join("p2.sbatch"),
        &plan,
        "70002",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("newer rec");
    newer_rec.submitted_at = 1_700_000_200;
    write_submission_record(&newer_rec).expect("write newer");
    let resumed_newer = resolve_submission_lineage(root, &compose, Some(&resume_dir), None)
        .expect("newer resume lineage")
        .expect("Some");
    assert_eq!(resumed_newer.parent_job_id, "70002");
}

#[test]
fn watch_with_fallback_errors_on_tui_non_tty_and_falls_back_in_auto_mode() {
    // Place the fixture outside `/tmp` so Linux preflight does not flag
    // `slurm.cache_dir` as node-local `/tmp` storage.
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("runtime-sub-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let compose = write_test_compose(
        root,
        "compose.yaml",
        &format!(
            "name: watch-fb\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
            root.join("cache").display(),
            img.display()
        ),
    );
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &root.join("w.sbatch"),
        &plan,
        "80101",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    crate::platform::write_test_script(&squeue_bin, "#!/bin/sh\nexit 0\n");
    crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\necho 'COMPLETED|0:0|0|None'\n");
    let sched = SchedulerOptions {
        squeue_bin: squeue_bin.display().to_string(),
        sacct_bin: sacct_bin.display().to_string(),
    };

    // TUI mode wraps pre-entry startup failures with `--watch-mode tui` guidance.
    let mut failing_prefs = crate::watch_ui::WatchPrefs::default();
    failing_prefs.archive_mode = true;
    failing_prefs.archive_root = None;
    let tui_err = watch_with_fallback(
        &record,
        &sched,
        None,
        20,
        WatchMode::Tui,
        HoldOnExit::Never,
        failing_prefs,
    )
    .expect_err("WatchMode::Tui must fail when watch UI cannot start");
    assert!(
        tui_err
            .to_string()
            .contains("watch UI requested with --watch-mode tui but could not be started"),
        "{tui_err:#}"
    );

    // Line mode runs directly and returns Completed.
    let line_outcome = watch_with_fallback(
        &record,
        &sched,
        None,
        20,
        WatchMode::Line,
        HoldOnExit::Never,
        crate::watch_ui::WatchPrefs::default(),
    )
    .expect("WatchMode::Line completes");
    assert!(matches!(
        line_outcome,
        hpc_compose::job::observations::WatchOutcome::Completed(ref s)
            if s.terminal && s.state == "COMPLETED"
    ));

    // Auto mode falls back to line mode and completes cleanly for a terminal job.
    let outcome = watch_with_fallback(
        &record,
        &sched,
        None,
        20,
        WatchMode::Auto,
        HoldOnExit::Never,
        crate::watch_ui::WatchPrefs::default(),
    )
    .expect("WatchMode::Auto should fall back to line mode");
    assert!(
        matches!(
            outcome,
            hpc_compose::job::observations::WatchOutcome::Completed(ref s)
                if s.terminal && s.state == "COMPLETED"
        ),
        "unexpected watch outcome: {outcome:?}"
    );
}

#[test]
fn submission_helpers_cover_metrics_provenance_lineage_resume_legacy_and_prepare_submission() {
    use super::{
        MetricsOverrides, PrepareFlags, SlurmPrepareOptions, active_allocation_job_id,
        attach_submit_source_snapshot, collect_submit_provenance_with_progress,
        compare_submission_recency, default_ephemeral_run_script_path,
        detach_after_interrupted_queue_wait, legacy_snapshot_has_resume, prepare_slurm_submission,
        previous_resume_main_submission, tracked_cached_artifacts,
    };
    use crate::progress::ProgressReporter;

    // Place the fixture outside `/tmp` so Linux preflight does not flag
    // `slurm.cache_dir` as node-local `/tmp` storage.
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("runtime-sub-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let root = tmp.path();
    let cache_dir = root.join("cache");
    let runtime_root = root.join("custom-runtime");
    fs::create_dir_all(&cache_dir).expect("cache");
    fs::create_dir_all(&runtime_root).expect("runtime");

    // 1. MetricsOverrides::apply (disable + interval_seconds default collectors)
    let mut slurm_cfg = hpc_compose::spec::SlurmConfig::default();
    MetricsOverrides {
        disable: false,
        interval_seconds: Some(15),
    }
    .apply(&mut slurm_cfg);
    let metrics = slurm_cfg.metrics.as_ref().expect("metrics enabled");
    assert_eq!(metrics.interval.as_ref().map(|d| d.0), Some(15));
    assert_eq!(metrics.collectors.len(), 3);

    MetricsOverrides {
        disable: true,
        interval_seconds: None,
    }
    .apply(&mut slurm_cfg);
    assert_eq!(
        slurm_cfg.metrics.as_ref().and_then(|m| m.enabled),
        Some(false)
    );

    // 2. default_ephemeral_run_script_path(local = true)
    assert_eq!(
        default_ephemeral_run_script_path(root, true),
        root.join("hpc-compose-run.local.sh")
    );

    // 3. active_allocation_job_id returns None when HPC_COMPOSE_ALLOCATION != "1"
    {
        let _lock = crate::test_support::env_lock().lock().expect("env lock");
        let prev = std::env::var_os("HPC_COMPOSE_ALLOCATION");
        unsafe {
            std::env::set_var("HPC_COMPOSE_ALLOCATION", "0");
        }
        assert_eq!(active_allocation_job_id(), None);
        match prev {
            Some(v) => unsafe { std::env::set_var("HPC_COMPOSE_ALLOCATION", v) },
            None => unsafe { std::env::remove_var("HPC_COMPOSE_ALLOCATION") },
        }
    }

    // 4. Provenance with custom runtime_root, service.wrap, source snapshot failure, and artifact manifest digests
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let digest = "1".repeat(64);
    let compose = write_test_compose(
        root,
        "compose.yaml",
        &format!(
            "version: \"2\"\nname: prov-unit\nslurm:\n  cache_dir: {}\n  runtime_root: {}\nservices:\n  app:\n    image: docker://ubuntu@sha256:{digest}\n    wrap: [nsys, profile]\n    prepare:\n      commands: [echo hi]\n    command: [echo, hi]\n",
            cache_dir.display(),
            runtime_root.display()
        ),
    );
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let tracked = tracked_cached_artifacts(&plan);
    assert!(
        !tracked.is_empty(),
        "prepared service should track base + runtime artifacts"
    );

    let progress = ProgressReporter::new(false);
    let mut prov =
        collect_submit_provenance_with_progress(progress, root, &plan, &root.join("job.sbatch"))
            .expect("provenance");
    assert!(prov.service_wraps.contains_key("app"));

    // Seed a committed runtime manifest with registry_digest & verification receipt so attach_resolved_artifact_provenance reads it.
    let svc = &plan.ordered_services[0];
    let runtime_img = &svc.runtime_image;
    fs::create_dir_all(runtime_img.parent().expect("parent")).expect("mkdir");
    fs::write(runtime_img, b"prepared-bytes").expect("runtime img");
    let receipt = crate::trust::ContainerVerificationReceipt {
        backend: crate::trust::VerificationBackendKind::DigestOnly,
        verified_artifact_sha256: "a".repeat(64),
        verified_artifact_size_bytes: 14,
        verified_at_unix: 1,
        principal: "ci@example.org".into(),
        key_fingerprint: "SHA256:abc".into(),
        namespace: "hpc-compose:container:v1".into(),
        trust_root_sha256: None,
        offline: true,
    };
    hpc_compose::cache::upsert_prepared_manifest_with_digest(
        runtime_img,
        &svc.name,
        &svc.source,
        "test-key",
        svc.prepare.as_ref().expect("prepare"),
        Some(&"c".repeat(64)),
        true,
    )
    .expect("manifest");
    hpc_compose::cache::record_manifest_verification(runtime_img, receipt).expect("verification");
    attach_resolved_artifact_provenance(&mut prov, &plan, None);
    let app_art = prov
        .image_digests
        .get("app")
        .expect("app artifact provenance");
    assert_eq!(
        app_art.registry_digest.as_deref(),
        Some(format!("sha256:{digest}").as_str())
    );
    assert!(app_art.runtime_verification.is_some());

    // attach_submit_source_snapshot error path (cache_dir is a regular file)
    let file_cache = root.join("file-cache");
    fs::write(&file_cache, b"not-a-dir").expect("file cache");
    let _ = attach_submit_source_snapshot(prov.clone(), root, &file_cache, &[]);

    // 5. Lineage & resume recency tie-breakers and legacy snapshot matching
    let other_compose = write_test_compose(
        root,
        "other.yaml",
        &format!(
            "version: \"2\"\nname: other-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
            cache_dir.display(),
            img.display()
        ),
    );
    let other_plan =
        crate::commands::load::load_runtime_plan_from_path(&other_compose).expect("other plan");
    let mut rec_a = build_submission_record_with_backend_and_options(
        &other_compose,
        root,
        &root.join("other.sbatch"),
        &other_plan,
        "local-alpha",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions {
            kind: SubmissionKind::Main,
            config_snapshot_yaml: Some(
                "name: other-unit\nslurm:\n  resume:\n    path: /r\n".into(),
            ),
            ..Default::default()
        },
    )
    .expect("rec_a");
    rec_a.submitted_at = 1_700_000_010;
    let mut rec_b = build_submission_record_with_backend_and_options(
        &other_compose,
        root,
        &root.join("other.sbatch"),
        &other_plan,
        "local-beta",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions {
            kind: SubmissionKind::Main,
            config_snapshot_yaml: Some(
                "name: other-unit\nslurm:\n  resume:\n    path: /r\n".into(),
            ),
            ..Default::default()
        },
    )
    .expect("rec_b");
    rec_b.submitted_at = 1_700_000_010;
    assert_eq!(
        compare_submission_recency(&rec_a, &rec_b),
        std::cmp::Ordering::Less
    );
    assert!(legacy_snapshot_has_resume(&rec_a));

    write_submission_record(&rec_a).expect("write rec_a");
    write_submission_record(&rec_b).expect("write rec_b");

    let legacy_found = previous_resume_main_submission(&other_compose, Path::new("/r"))
        .expect("legacy resume record");
    assert_eq!(legacy_found.job_id, "local-beta");

    // Explicit parent from a different compose file populates parent_compose_file
    let lineage = resolve_submission_lineage(
        root,
        &compose,
        None,
        Some(("local-alpha", LineageRelation::Rerun)),
    )
    .expect("lineage")
    .expect("some lineage");
    assert_eq!(lineage.parent_compose_file, Some(other_compose.clone()));

    // Local latest record is skipped by guard_against_active_duplicate_submission_with_prompt
    let ctx_other = resolve_test_context(root, &other_compose, None, None);
    guard_against_active_duplicate_submission_with_prompt(
        &ctx_other,
        &other_compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: true,
        },
        |_| panic!("local backend must not prompt"),
        |_| panic!("local backend must not warn"),
    )
    .expect("local latest skips duplicate guard");

    // detach_after_interrupted_queue_wait passes through non-interrupt errors unchanged
    let passed = detach_after_interrupted_queue_wait(
        &rec_a,
        "PENDING",
        "",
        anyhow::anyhow!("not an interrupt"),
    );
    assert!(passed.to_string().contains("not an interrupt"));

    // 6. prepare_slurm_submission: preflight failure (Text + Json), full success with prepare + time_override, and script write failure
    let simple_compose = write_test_compose(
        root,
        "simple.yaml",
        &format!(
            "version: \"2\"\nname: prep-sub\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
            cache_dir.display(),
            img.display()
        ),
    );
    let mut ctx = resolve_test_context(root, &simple_compose, None, None);
    // Missing binaries trigger preflight errors in both Text and JSON modes
    ctx.binaries.sbatch.value = root.join("missing-sbatch").display().to_string();
    ctx.binaries.srun.value = root.join("missing-srun").display().to_string();
    ctx.binaries.enroot.value = root.join("missing-enroot").display().to_string();
    for fmt in [OutputFormat::Text, OutputFormat::Json] {
        let err = prepare_slurm_submission(
            &ctx,
            SlurmPrepareOptions {
                script_out: None,
                time_override: Some("00:05:00".into()),
                wrap: &[],
                flags: PrepareFlags {
                    keep_failed_prep: false,
                    skip_prepare: true,
                    force_rebuild: false,
                    no_preflight: false,
                    verbose: false,
                },
                watch: false,
                allow_resume_changes: false,
                output_format: fmt,
                quiet: false,
            },
            |_| Ok(()),
        )
        .err()
        .expect("preflight must fail when binaries missing");
        assert!(
            err.to_string().contains("preflight failed"),
            "fmt={fmt:?}: {err:#}"
        );
    }

    // Now provide passing fake binaries so preflight + prepare + render + script write all succeed
    let fake_sbatch = root.join("fake-sbatch");
    let fake_srun = root.join("fake-srun");
    let fake_enroot = root.join("fake-enroot");
    crate::platform::write_test_script(&fake_sbatch, "#!/bin/sh\necho 'slurm 24.05'\n");
    crate::platform::write_test_script(
        &fake_srun,
        "#!/bin/sh\necho '--container-image --container-mounts --container-workdir'\n",
    );
    crate::platform::write_test_script(&fake_enroot, "#!/bin/sh\necho 'enroot 3.4'\n");
    ctx.binaries.sbatch.value = fake_sbatch.display().to_string();
    ctx.binaries.srun.value = fake_srun.display().to_string();
    ctx.binaries.enroot.value = fake_enroot.display().to_string();

    let prepared = prepare_slurm_submission(
        &ctx,
        SlurmPrepareOptions {
            script_out: Some(root.join("out.sbatch")),
            time_override: Some("00:10:00".into()),
            wrap: &[],
            flags: PrepareFlags {
                keep_failed_prep: false,
                skip_prepare: false,
                force_rebuild: false,
                no_preflight: false,
                verbose: false,
            },
            watch: false,
            allow_resume_changes: false,
            output_format: OutputFormat::Text,
            quiet: false,
        },
        |_| Ok(()),
    )
    .expect("prepare_slurm_submission succeeds");
    assert!(prepared.script_path.is_file());
    assert_eq!(
        prepared.runtime_plan.slurm.time.as_deref(),
        Some("00:10:00")
    );

    // Script write error when script_out is an existing directory
    let dir_script = root.join("script-is-dir");
    fs::create_dir_all(&dir_script).expect("dir script");
    let write_err = prepare_slurm_submission(
        &ctx,
        SlurmPrepareOptions {
            script_out: Some(dir_script),
            time_override: None,
            wrap: &[],
            flags: PrepareFlags {
                keep_failed_prep: false,
                skip_prepare: true,
                force_rebuild: false,
                no_preflight: true,
                verbose: false,
            },
            watch: false,
            allow_resume_changes: false,
            output_format: OutputFormat::Text,
            quiet: true,
        },
        |_| Ok(()),
    )
    .err()
    .expect("writing script over directory must fail");
    assert!(
        write_err
            .to_string()
            .contains("failed to write rendered script"),
        "{write_err:#}"
    );
}
