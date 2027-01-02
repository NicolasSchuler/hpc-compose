use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use super::super::common::{
    allocation_bootstrap_script, attach_submit_source_snapshot, diff_lines,
    maybe_check_resume_diff, requested_walltime,
};
use super::super::submission::enrich_sbatch_failure;
use super::super::up::{
    DuplicateGuardOptions, guard_against_active_duplicate_submission_with_prompt,
};
use super::super::*;
use super::{context_for, resolved_string, write_compose, write_local_compose};
use crate::cli::{HoldOnExit, OutputFormat, WatchMode};
use crate::commands::load;
use crate::context::{ResolveRequest, ValueSource, resolve};
use crate::job::lifecycle::{
    CleanupMode, acquire_up_invocation_lock, build_cleanup_report,
    reclaim_stale_up_invocation_lock, up_invocation_lock_is_stale, up_invocation_lock_path,
    up_invocation_reclaim_lock_path,
};
use crate::job::repository::{
    SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
    build_submission_record_with_backend, build_submission_record_with_options,
    load_submission_record, state_path_for_record, write_submission_record,
};
use crate::platform::current_hostname_normalized as current_up_invocation_host;

fn plant_up_lock_with_host(compose: &Path, pid: u32, host: Option<&str>) -> PathBuf {
    let path = up_invocation_lock_path(compose);
    fs::create_dir_all(path.parent().expect("lock parent")).expect("create lock dir");
    let content = serde_json::json!({
        "pid": pid,
        "host": host,
        "command": "hpc-compose up",
        "compose_path": compose,
        "created_at_unix": 0,
    });
    fs::write(
        &path,
        serde_json::to_string_pretty(&content).expect("serialize lock"),
    )
    .expect("write lock");
    path
}

fn plant_up_lock(compose: &Path, pid: u32) -> PathBuf {
    let host = current_up_invocation_host().expect("test host should be discoverable");
    plant_up_lock_with_host(compose, pid, Some(&host))
}

#[test]
fn up_invocation_lock_is_stale_only_for_dead_same_host_pids() {
    let host = current_up_invocation_host().expect("test host should be discoverable");
    let foreign_host = format!("{host}-foreign");
    // Dead pid (u32::MAX is rejected by pid_is_running) on this host -> stale.
    assert!(up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": u32::MAX, "host": host }).to_string()
    ));
    // Dead pid on another host is undecidable from this process and is not reclaimed.
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": u32::MAX, "host": foreign_host }).to_string()
    ));
    // Our own live pid -> not stale.
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": std::process::id(), "host": host }).to_string()
    ));
    // Undecidable locks are never reclaimed.
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "command": "no pid here" }).to_string()
    ));
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": u32::MAX }).to_string()
    ));
    assert!(!up_invocation_lock_is_stale("not json at all"));
    assert!(!up_invocation_lock_is_stale("<unreadable>"));
}

#[test]
fn acquire_up_invocation_lock_reclaims_stale_pid() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmp.path());
    let lock_path = plant_up_lock(&compose, u32::MAX);
    assert!(lock_path.exists(), "precondition: stale lock present");

    let guard = acquire_up_invocation_lock(&compose).expect("stale lock should be reclaimed");

    // The reclaimed lock now records the current process.
    let written: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&lock_path).expect("read reclaimed lock"))
            .expect("parse reclaimed lock");
    assert_eq!(written["pid"], serde_json::Value::from(std::process::id()));
    assert_eq!(
        written["host"],
        serde_json::Value::from(current_up_invocation_host().expect("test host"))
    );
    assert!(
        written["created_at_unix"]
            .as_u64()
            .is_some_and(|timestamp| timestamp > 0),
        "lock timestamp must remain Unix seconds: {written}"
    );
    drop(guard);
    assert!(
        !lock_path.exists(),
        "dropping the guard removes the reclaimed lock"
    );
}

#[test]
fn acquire_up_invocation_lock_refuses_live_holder() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmp.path());
    // A live holder (this process) must not be reclaimed.
    let lock_path = plant_up_lock(&compose, std::process::id());

    let err =
        acquire_up_invocation_lock(&compose).expect_err("a live holder must block acquisition");
    assert!(
        err.to_string()
            .contains("another hpc-compose up appears to be running"),
        "unexpected error: {err}"
    );
    // The live holder's lock is left untouched.
    assert!(lock_path.exists(), "live holder's lock must be preserved");
}

#[test]
fn reclaim_stale_up_invocation_lock_preserves_changed_owner() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmp.path());
    let lock_path = plant_up_lock(&compose, u32::MAX);
    let stale_owner = fs::read_to_string(&lock_path).expect("read stale owner");

    // Simulate a competitor that acquired the main lock after we inspected the
    // stale owner but before we won the reclaim sidecar. Reclaim must re-read
    // and refuse to remove this new live owner.
    let host = current_up_invocation_host().expect("test host should be discoverable");
    fs::write(
        &lock_path,
        serde_json::to_string_pretty(&serde_json::json!({
            "pid": std::process::id(),
            "host": host,
            "command": "hpc-compose up",
            "compose_path": compose,
            "created_at_unix": 1,
        }))
        .expect("serialize new owner"),
    )
    .expect("replace lock owner");

    assert!(
        !reclaim_stale_up_invocation_lock(&lock_path, &stale_owner)
            .expect("reclaim attempt should not fail"),
        "changed owner must not be reclaimed"
    );
    let current: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&lock_path).expect("read current owner"))
            .expect("parse current owner");
    assert_eq!(current["pid"], serde_json::Value::from(std::process::id()));
    assert!(
        !up_invocation_reclaim_lock_path(&lock_path).exists(),
        "reclaim sidecar is removed after the guarded attempt"
    );
}

#[cfg(unix)]
#[test]
fn allocation_bootstrap_preserves_legacy_nodelist_file_contract() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let submit_dir = tmpdir.path().join("submit");
    fs::create_dir_all(&submit_dir).expect("submit dir");
    let compose = write_local_compose(tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let mut context = context_for(&compose, tmpdir.path());

    let scontrol_log = tmpdir.path().join("scontrol.args");
    let scontrol = tmpdir.path().join("scontrol");
    fs::write(
        &scontrol,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" > '{}'\nprintf 'node01\\nnode02\\n'\n",
            scontrol_log.display()
        ),
    )
    .expect("fake scontrol");
    let mut permissions = fs::metadata(&scontrol)
        .expect("scontrol metadata")
        .permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&scontrol, permissions).expect("chmod scontrol");
    context.binaries.scontrol = resolved_string(&scontrol.to_string_lossy());

    let bootstrap = allocation_bootstrap_script(&context, &runtime_plan, &submit_dir);
    let captured_env = tmpdir.path().join("allocation.env");
    let output = std::process::Command::new("bash")
        .arg("-lc")
        .arg(&bootstrap)
        .arg("hpc-compose-alloc")
        .args([
            "/bin/sh",
            "-c",
            "printf '%s\\n%s\\n%s\\n%s\\n' \"$HPC_COMPOSE_NODELIST\" \"$HPC_COMPOSE_NODELIST_FILE\" \"$HPC_COMPOSE_PRIMARY_NODE\" \"$HPC_COMPOSE_NODE_COUNT\" > \"$1\"",
            "capture-allocation-env",
        ])
        .arg(&captured_env)
        .env("SLURM_JOB_ID", "777")
        .env("SLURM_JOB_NODELIST", "node[01-02]")
        .env("SLURM_JOB_NUM_NODES", "2")
        .output()
        .expect("run allocation bootstrap");
    assert!(
        output.status.success(),
        "allocation bootstrap failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let legacy_nodelist_file = submit_dir.join(".hpc-compose/777/allocation/nodelist");
    assert_eq!(
        fs::read_to_string(&legacy_nodelist_file).expect("legacy nodelist file"),
        "node01\nnode02\n"
    );
    let captured = fs::read_to_string(captured_env).expect("captured allocation env");
    let lines = captured.lines().collect::<Vec<_>>();
    assert_eq!(lines[0], "node[01-02]");
    assert_eq!(lines[1], legacy_nodelist_file.to_string_lossy());
    assert_eq!(lines[2], "node01");
    assert_eq!(lines[3], "2");
    assert_eq!(
        fs::read_to_string(scontrol_log).expect("scontrol args"),
        "show hostnames node[01-02]\n"
    );
}

#[test]
fn active_allocation_target_omits_sbatch_directives_while_preserving_body() {
    use crate::planner::{ExecutionSpec, ImageSource, ServicePlacement};
    use crate::render::{RenderOptions, RenderTarget, render_script_for_target};
    use crate::runtime_plan::{RuntimePlan, RuntimeService};
    use crate::spec::{RuntimeConfig, ServiceSlurmConfig, SlurmConfig};

    let plan = RuntimePlan {
        name: "active-alloc-demo".into(),
        cache_dir: std::path::PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("00:05:00".into()),
            mem: Some("4G".into()),
            setup: vec!["echo '#SBATCH literal inside setup'".into()],
            ..SlurmConfig::default()
        },
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "app".into(),
            runtime_image: std::path::PathBuf::from("/shared/cache/app.sqsh"),
            execution: ExecutionSpec::Shell("echo ok".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: Default::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::LocalSqsh(std::path::PathBuf::from("/shared/cache/app.sqsh")),
        }],
    };

    let rendered = render_script_for_target(
        &plan,
        &RenderOptions::default(),
        RenderTarget::ActiveAllocation,
    )
    .expect("active allocation render");
    assert!(rendered.starts_with("#!/bin/bash\n# shellcheck shell=bash\n"));
    assert!(
        !rendered.lines().any(|line| line.starts_with("#SBATCH ")),
        "active-allocation target must omit #SBATCH directives"
    );
    assert!(rendered.contains("echo '#SBATCH literal inside setup'"));
    assert!(rendered.ends_with("monitor_services\n"));
}

#[test]
fn diff_lines_reports_changes_and_none_when_equal() {
    assert_eq!(diff_lines("same\n", "same\n"), None);
    let diff = diff_lines("a\nb\n", "a\nc\nd\n").expect("differing scripts produce a diff");
    assert!(diff.contains("--- previous") && diff.contains("+++ current"));
    assert!(diff.contains("-b"));
    assert!(diff.contains("+c"));
    assert!(diff.contains("+d"));
}

#[test]
fn requested_walltime_parses_time_and_ignores_invalid() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmpdir.path());
    let mut plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");

    plan.slurm.time = None;
    assert!(requested_walltime(&plan).is_none());

    plan.slurm.time = Some("01:00:00".to_string());
    let walltime = requested_walltime(&plan).expect("walltime parsed");
    assert_eq!(walltime.original, "01:00:00");
    assert_eq!(walltime.seconds, 3600);

    plan.slurm.time = Some("not-a-time".to_string());
    assert!(requested_walltime(&plan).is_none());
}

#[test]
fn attach_submit_source_snapshot_pins_hash_only_inside_a_git_tree() {
    let tmp = tempfile::tempdir().expect("tmp");
    let repo_root = tmp.path().join("src");
    let cache_dir = tmp.path().join("cache");
    fs::create_dir_all(&repo_root).expect("repo dir");
    fs::write(repo_root.join("main.rs"), b"fn main() {}").expect("src file");

    let base = hpc_compose::job::repository::JobProvenance {
        tool_version: "9.9.9".to_string(),
        git: None,
        image_refs: BTreeMap::new(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    };

    // No git provenance => the source is not snapshotted (nothing to pin), and
    // nothing is written to the cache.
    let without_git = attach_submit_source_snapshot(base.clone(), &repo_root, &cache_dir, &[]);
    assert!(without_git.source_content_hash.is_none());
    assert!(
        !cache_dir.join("source").exists(),
        "no snapshot staged for a non-git tree"
    );

    // With git provenance => the working-tree source is staged and its hash pinned.
    let with_git = hpc_compose::job::repository::JobProvenance {
        git: Some(hpc_compose::job::repository::GitProvenance {
            sha: "abc1234".to_string(),
            dirty: true,
            branch: Some("main".to_string()),
        }),
        ..base
    };
    let pinned = attach_submit_source_snapshot(with_git, &repo_root, &cache_dir, &[]);
    let hash = pinned
        .source_content_hash
        .expect("hash pinned inside a git tree");
    assert_eq!(hash.len(), 64, "full sha-256 hex");
    assert!(
        cache_dir.join("source").is_dir(),
        "snapshot staged under the source/ segment"
    );
}

#[test]
fn metrics_overrides_validate_and_apply() {
    // validate(): interval 0 is rejected; absent / positive are accepted.
    let invalid = MetricsOverrides {
        disable: false,
        interval_seconds: Some(0),
    }
    .validate()
    .unwrap_err();
    assert_eq!(crate::exit::exit_code_for(&invalid), 2);
    assert!(MetricsOverrides::default().validate().is_ok());
    assert!(
        MetricsOverrides {
            disable: false,
            interval_seconds: Some(5),
        }
        .validate()
        .is_ok()
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // --no-metrics disables metrics that the compose enabled.
    let with = tmpdir.path().join("with.yaml");
    fs::write(
        &with,
        format!(
            "name: demo\nslurm:\n  cache_dir: {}\n  metrics:\n    enabled: true\n    interval: 5\nservices:\n  app:\n    image: docker://redis:7\n    command: /bin/true\n",
            tmpdir.path().join("c1").display()
        ),
    )
    .expect("with metrics compose");
    let mut plan_with_metrics =
        load::load_runtime_plan_from_path(&with).expect("plan with metrics");
    MetricsOverrides {
        disable: true,
        interval_seconds: None,
    }
    .apply(&mut plan_with_metrics.slurm);
    assert_eq!(
        plan_with_metrics
            .slurm
            .metrics
            .as_ref()
            .and_then(|m| m.enabled),
        Some(false)
    );

    // --metrics-interval enables + sets the interval even when the compose has
    // no metrics block, defaulting collectors.
    let without = tmpdir.path().join("without.yaml");
    fs::write(
        &without,
        format!(
            "name: demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: docker://redis:7\n    command: /bin/true\n",
            tmpdir.path().join("c2").display()
        ),
    )
    .expect("no metrics compose");
    let mut plan_without_metrics =
        load::load_runtime_plan_from_path(&without).expect("plan without metrics");
    assert!(plan_without_metrics.slurm.metrics.is_none());
    MetricsOverrides {
        disable: false,
        interval_seconds: Some(10),
    }
    .apply(&mut plan_without_metrics.slurm);
    let metrics = plan_without_metrics
        .slurm
        .metrics
        .as_ref()
        .expect("metrics created");
    assert_eq!(metrics.enabled, Some(true));
    assert_eq!(metrics.interval, Some(crate::spec::SpecDuration(10)));
    assert!(!metrics.collectors.is_empty());

    let context = context_for(&without, tmpdir.path());
    let request = load::LoadRequest::from_context(&context);
    let submitted = load::load_submission_with_overrides(request.clone(), |slurm| {
        slurm.time = Some("00:15:00".into());
        MetricsOverrides {
            disable: false,
            interval_seconds: Some(12),
        }
        .apply(slurm);
    })
    .unwrap();
    let effective = submitted.effective_config.slurm;
    let executed = submitted.runtime_plan.slurm;
    assert_eq!(effective.time.as_deref(), Some("00:15:00"));
    assert_eq!(effective.time, executed.time);
    let metrics = effective.metrics.unwrap();
    assert_eq!(metrics.interval, 12);
    assert_eq!(metrics.interval, executed.metrics_interval_seconds());
    assert_eq!(metrics.collectors, executed.metrics_collectors());
    let authored = load::load_effective_config(request).unwrap();
    assert!(authored.slurm.metrics.is_none());
    assert!(authored.slurm.time.is_none());
}

#[test]
fn enrich_sbatch_failure_adds_association_hint_only_for_account_errors() {
    let enriched = enrich_sbatch_failure(
        "sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified",
    );
    assert!(enriched.contains("Invalid account"));
    assert!(enriched.contains("sacctmgr -nP show assoc"));
    assert!(enriched.contains("slurm.account"));

    // Invalid QOS is also an association problem.
    assert!(enrich_sbatch_failure("Invalid qos specification").contains("sacctmgr"));

    // Unrelated failures are passed through unchanged (trimmed).
    let other = enrich_sbatch_failure("  sbatch: error: Unable to open file script.sh  ");
    assert_eq!(other, "sbatch: error: Unable to open file script.sh");
    assert!(!other.contains("sacctmgr"));
}

#[test]
fn maybe_check_resume_diff_ignores_latest_submission_from_other_compose_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_a = tmpdir.path().join("a.yaml");
    let compose_b = tmpdir.path().join("b.yaml");
    fs::write(&compose_a, "services:\n  app:\n    image: alpine:3.20\n").expect("write a");
    fs::write(&compose_b, "services:\n  other:\n    image: alpine:3.20\n").expect("write b");

    let resume_a = tmpdir.path().join("resume-a");
    let record_a = SubmissionRecord {
        schema_version: 2,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "100".into(),
        submitted_at: 1_700_000_000,
        compose_file: compose_a.clone(),
        submit_dir: tmpdir.path().to_path_buf(),
        script_path: tmpdir.path().join("a.sbatch"),
        cache_dir: tmpdir.path().join("cache"),
        runtime_root: None,
        batch_log: tmpdir.path().join("slurm-100.out"),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: Some(resume_a.clone()),
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: Some("name: a\n".into()),
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
        overlay_files: Vec::new(),
    };
    let record_b = SubmissionRecord {
        job_id: "101".into(),
        submitted_at: 1_700_000_100,
        compose_file: compose_b.clone(),
        script_path: tmpdir.path().join("b.sbatch"),
        batch_log: tmpdir.path().join("slurm-101.out"),
        resume_dir: None,
        config_snapshot_yaml: Some("name: b\n".into()),
        ..record_a.clone()
    };
    hpc_compose::job::repository::write_submission_record(&record_a).expect("write record a");
    hpc_compose::job::repository::write_submission_record(&record_b).expect("write record b");

    // b.yaml is now latest.json, but resuming a.yaml with unchanged snapshot must
    // compare against record_a (same resume_dir) and pass with no drift.
    let handled = maybe_check_resume_diff(
        &compose_a,
        Some(resume_a.as_path()),
        "name: a\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect("unchanged resume should not drift against unrelated latest.json");
    assert!(!handled);

    // Resuming a brand-new resume_dir must not compare against b.yaml either.
    let resume_c = tmpdir.path().join("resume-c");
    let handled_new = maybe_check_resume_diff(
        &compose_a,
        Some(resume_c.as_path()),
        "name: brand-new\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect("new resume_dir should have no prior baseline");
    assert!(!handled_new);

    // A newer ordinary (non-resume) submission of the SAME compose file must not
    // override the exact resume_dir baseline from record_a.
    let record_a_non_resume = SubmissionRecord {
        job_id: "102".into(),
        submitted_at: 1_700_000_200,
        compose_file: compose_a.clone(),
        script_path: tmpdir.path().join("a-plain.sbatch"),
        batch_log: tmpdir.path().join("slurm-102.out"),
        resume_dir: None,
        config_snapshot_yaml: Some("name: a-plain-overlay\n".into()),
        ..record_a.clone()
    };
    hpc_compose::job::repository::write_submission_record(&record_a_non_resume)
        .expect("write non-resume record for compose_a");
    let handled_after_plain = maybe_check_resume_diff(
        &compose_a,
        Some(resume_a.as_path()),
        "name: a\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect("exact resume_dir baseline should beat newer non-resume run of same compose file");
    assert!(!handled_after_plain);

    // Actual drift against record_a must still be rejected.
    let err = maybe_check_resume_diff(
        &compose_a,
        Some(resume_a.as_path()),
        "name: a-changed\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect_err("changed resume config must be rejected");
    assert!(err.to_string().contains("resume config drift detected"));
}

#[test]
fn collect_publish_secrets_harvests_context_name_matched_and_tracked_secrets() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base_compose = write_compose(tmpdir.path());
    let mut ctx = context_for(&base_compose, tmpdir.path());
    ctx.interpolation_vars
        .insert("EXPLICIT_SECRET".to_string(), "pin".to_string());
    ctx.interpolation_var_sources
        .insert("EXPLICIT_SECRET".to_string(), ValueSource::Secret);
    ctx.interpolation_vars.insert(
        "MY_API_TOKEN".to_string(),
        "live_token_value_12345".to_string(),
    );
    ctx.interpolation_var_sources
        .insert("MY_API_TOKEN".to_string(), ValueSource::Compose);
    // Short non-secret name-matched var (e.g. XDG_SESSION_ID=3) is not harvested by value.
    ctx.interpolation_vars
        .insert("XDG_SESSION_ID".to_string(), "3".to_string());
    ctx.interpolation_var_sources
        .insert("XDG_SESSION_ID".to_string(), ValueSource::ProcessEnv);

    let secret_file = tmpdir.path().join("tracked.secret");
    fs::write(&secret_file, "tracked_overlay_secret_xyz\n").expect("secret file");
    let tracked_compose = tmpdir.path().join("tracked-compose.yaml");
    fs::write(
        &tracked_compose,
        format!(
            "name: tracked\nsecrets:\n  overlay_tok:\n    file: {}\nservices:\n  app:\n    image: docker://redis:7\nslurm:\n  cache_dir: {}\n",
            secret_file.display(),
            tmpdir.path().join("cache").display()
        ),
    )
    .expect("tracked compose");
    let record = SubmissionRecord {
        schema_version: 2,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "9001".into(),
        submitted_at: 1_700_000_000,
        compose_file: tracked_compose,
        submit_dir: tmpdir.path().to_path_buf(),
        script_path: tmpdir.path().join("job.sbatch"),
        cache_dir: tmpdir.path().join("cache"),
        runtime_root: None,
        batch_log: tmpdir.path().join("slurm-9001.out"),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: None,
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
        overlay_files: Vec::new(),
    };

    let live_secrets = super::super::secrets::collect_publish_secrets(
        Some(&ctx),
        std::slice::from_ref(&record),
        false,
    );
    assert!(live_secrets.contains("pin"), "{live_secrets:?}");
    assert!(
        live_secrets.contains("live_token_value_12345"),
        "{live_secrets:?}"
    );
    assert!(!live_secrets.contains("3"), "{live_secrets:?}");
    assert!(
        live_secrets.contains("tracked_overlay_secret_xyz"),
        "tracked compose secret must be harvested in live mode: {live_secrets:?}"
    );

    let archive_secrets = super::super::secrets::collect_publish_secrets(
        Some(&ctx),
        std::slice::from_ref(&record),
        true,
    );
    assert!(archive_secrets.contains("pin"));
    assert!(archive_secrets.contains("live_token_value_12345"));
    assert!(
        !archive_secrets.contains("tracked_overlay_secret_xyz"),
        "archive mode must not read host compose files outside the archive"
    );
}

#[test]
fn jobs_export_verify_error_mentions_include_annotations_and_job_list_quoting_is_safe() {
    let err = JobsExportCliOptions {
        job_id: None,
        jobs: Vec::new(),
        out: None,
        tarball: false,
        include_logs: false,
        include_artifacts: false,
        include_annotations: true,
        ro_crate: false,
        report: false,
        badge: false,
        verify: Some(PathBuf::from("/tmp/some-bundle")),
        sign: false,
        sign_key: None,
        verify_key: None,
        allowed_signers: None,
        archive_root: None,
        format: None,
    }
    .into_action(false)
    .err()
    .expect("verify + include-annotations must fail");
    assert!(
        err.to_string().contains("--include-annotations"),
        "conflict error must list --include-annotations: {err}"
    );

    assert_eq!(
        super::super::common::quote_job_list_for_display("101,102,103"),
        "101,102,103"
    );
    assert_eq!(
        super::super::common::quote_job_list_for_display("101;rm -rf /,102"),
        "'101;rm -rf /,102'"
    );
}

#[test]
fn scoped_selection_down_keeps_the_job_shown_during_confirmation() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let compose = write_compose(root);
    let plan = load::load_runtime_plan_from_path(&compose).expect("plan");
    let mut context = context_for(&compose, root);
    let fake_scancel = root.join("scancel");
    fs::write(
        &fake_scancel,
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.log\"\n",
    )
    .expect("fake scancel");
    fs::set_permissions(
        &fake_scancel,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    context.binaries.scancel = resolved_string(fake_scancel.to_str().unwrap());
    let submit = |id, time| {
        let mut record = build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job.sh"),
            &plan,
            id,
            SubmissionBackend::Slurm,
        )
        .expect("submission");
        record.submitted_at = time;
        write_submission_record(&record).expect("track submission");
    };
    submit("4001", 1);
    let target = CancelTarget::resolve(&context, None).expect("target");
    let mode = CancelMode::Teardown;
    let options = TeardownOptions::default();
    let details = cancel_confirmation_details(&target, mode, options);
    assert!(details.iter().any(|line| line.contains("scancel 4001")));
    submit("4002", 2);
    cancel(
        context,
        target,
        mode,
        options,
        Some(OutputFormat::Json),
        true,
    )
    .expect("down");
    assert_eq!(
        fs::read_to_string(root.join("scancel.log")).unwrap().trim(),
        "4001"
    );
    assert!(load_submission_record(&compose, Some("4001")).is_err());
    assert_eq!(
        load_submission_record(&compose, None).unwrap().job_id,
        "4002"
    );
}

#[cfg(unix)]
#[test]
fn duplicate_submission_guard_detects_requeued_pending_job_despite_terminal_state_and_honors_yes() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let compose = write_compose(root);
    let plan = load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = build_submission_record_with_backend(
        &compose,
        root,
        &root.join("hpc-compose.sbatch"),
        &plan,
        "55001",
        SubmissionBackend::Slurm,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    // Local state.json from an earlier attempt says COMPLETED, while Slurm
    // reports the job PENDING (requeued).
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir state");
    fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write state");

    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    fs::write(&squeue_bin, "#!/bin/sh\necho 'PENDING'\n").expect("write squeue");
    fs::write(&sacct_bin, "#!/bin/sh\nexit 0\n").expect("write sacct");
    for bin in [&squeue_bin, &sacct_bin] {
        fs::set_permissions(bin, PermissionsExt::from_mode(0o755)).expect("chmod");
    }

    let mut context = context_for(&compose, root);
    context.binaries.squeue = resolved_string(squeue_bin.to_str().unwrap());
    context.binaries.sacct = resolved_string(sacct_bin.to_str().unwrap());

    // Without --yes on an interactive TTY, declining aborts the submission.
    let mut prompted = false;
    let err = guard_against_active_duplicate_submission_with_prompt(
        &context,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: true,
        },
        |prompt| {
            prompted = true;
            assert!(
                prompt.contains("55001") && prompt.contains("PENDING"),
                "{prompt}"
            );
            Ok(false)
        },
        |_| panic!("interactive decline must not fall through to non-interactive warning"),
    )
    .expect_err("declining interactive duplicate confirmation must abort");
    assert!(prompted, "must prompt on interactive TTY without --yes");
    assert!(
        err.to_string().contains("aborted duplicate submission"),
        "{err}"
    );

    // With --yes on an interactive TTY, skip the prompt and still emit the warning.
    let mut warned = None;
    guard_against_active_duplicate_submission_with_prompt(
        &context,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: true,
            interactive: true,
        },
        |_| panic!("--yes must skip the interactive confirmation prompt"),
        |warning| warned = Some(warning),
    )
    .expect("--yes must allow submission");
    let warning = warned.expect("--yes must still emit an informational warning");
    assert!(
        warning.contains("Job 55001 for this spec is still PENDING"),
        "{warning}"
    );
}

#[cfg(unix)]
#[test]
fn duplicate_submission_guard_runs_before_prepare_and_script_write_and_up_releases_lock() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let compose = write_compose(root);
    let plan = load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = build_submission_record_with_backend(
        &compose,
        root,
        &root.join("earlier.sbatch"),
        &plan,
        "55002",
        SubmissionBackend::Slurm,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let script_out = root.join("submitted.sbatch");
    let order_marker = root.join("guard-order.txt");
    let lock_marker = root.join("sbatch-lock.txt");
    let lock_path = up_invocation_lock_path(&compose);

    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    let sbatch_bin = root.join("fake-sbatch");
    fs::write(
        &squeue_bin,
        format!(
            "#!/bin/sh\nif [ -e '{}' ]; then echo SCRIPT_ALREADY_EXISTS > '{}'; else echo BEFORE_SCRIPT > '{}'; fi\necho 'RUNNING'\n",
            script_out.display(),
            order_marker.display(),
            order_marker.display(),
        ),
    )
    .expect("write squeue");
    fs::write(&sacct_bin, "#!/bin/sh\nexit 0\n").expect("write sacct");
    fs::write(
        &sbatch_bin,
        format!(
            "#!/bin/sh\nif [ -e '{}' ]; then echo LOCK_HELD > '{}'; else echo LOCK_MISSING > '{}'; fi\necho 'Submitted batch job 55003'\n",
            lock_path.display(),
            lock_marker.display(),
            lock_marker.display(),
        ),
    )
    .expect("write sbatch");
    for bin in [&squeue_bin, &sacct_bin, &sbatch_bin] {
        fs::set_permissions(bin, PermissionsExt::from_mode(0o755)).expect("chmod");
    }

    let mut context = context_for(&compose, root);
    context.binaries.squeue = resolved_string(squeue_bin.to_str().unwrap());
    context.binaries.sacct = resolved_string(sacct_bin.to_str().unwrap());
    context.binaries.sbatch = resolved_string(sbatch_bin.to_str().unwrap());

    // When up runs with --yes --detach, the duplicate guard probes Slurm BEFORE
    // script rendering/writing, the invocation lock is held across sbatch, and
    // the lock is dropped once submission persistence completes.
    up(
        context,
        Some(script_out.clone()),
        PrepareFlags {
            keep_failed_prep: false,
            skip_prepare: true,
            force_rebuild: false,
            no_preflight: true,
            verbose: false,
        },
        UpOptions {
            detach: true,
            quiet: true,
            yes: true,
            ..UpOptions::default()
        },
        Some(OutputFormat::Json),
        MetricsOverrides::default(),
    )
    .expect("up --yes --detach");
    assert_eq!(
        fs::read_to_string(&order_marker)
            .expect("order marker")
            .trim(),
        "BEFORE_SCRIPT",
        "duplicate submission guard must run before rendering and writing script_out"
    );
    assert_eq!(
        fs::read_to_string(&lock_marker)
            .expect("lock marker")
            .trim(),
        "LOCK_HELD",
        "invocation lock must remain held across sbatch"
    );
    assert!(script_out.is_file(), "submitted script written");
    assert_eq!(
        load_submission_record(&compose, None)
            .expect("latest")
            .job_id,
        "55003"
    );
    assert!(
        !lock_path.exists(),
        "invocation lock must be dropped after submission persistence"
    );
}

#[test]
fn cancel_and_clean_confirmation_details_describe_untracked_stop_teardown_and_deep_clean() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: confirm-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n",
            root.join("cache").display(),
            img.display()
        ),
    )
    .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    // Untracked cancel target.
    assert_eq!(
        cancel_confirmation_action(CancelMode::StopOnly, Some("999"), false, false),
        "cancel untracked job 999"
    );
    assert_eq!(
        cancel_confirmation_action(CancelMode::Teardown, None, true, true),
        "tear down the latest tracked job and purge tracked cache artifacts"
    );
    let untracked = CancelTarget {
        record: None,
        job_id: "999".to_string(),
        purge: None,
    };
    let untracked_details =
        cancel_confirmation_details(&untracked, CancelMode::StopOnly, TeardownOptions::default());
    assert!(
        untracked_details
            .iter()
            .any(|l| l.contains("tracked metadata: not found")),
        "{untracked_details:?}"
    );

    // Tracked Slurm StopOnly + graceful + Teardown (with/without export).
    let mut slurm_rec = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("job.sbatch"),
        &plan,
        "91234",
        SubmissionBackend::Slurm,
    )
    .expect("slurm rec");
    slurm_rec.artifact_export_dir = Some(root.join("exports").display().to_string());
    slurm_rec.batch_log_managed = true;

    let target = CancelTarget {
        record: Some(slurm_rec.clone()),
        job_id: "91234".to_string(),
        purge: None,
    };
    let stop_details = cancel_confirmation_details(
        &target,
        CancelMode::StopOnly,
        TeardownOptions {
            graceful: true,
            ..TeardownOptions::default()
        },
    );
    assert!(
        stop_details
            .iter()
            .any(|l| l.contains("graceful stop via shared control file for job 91234")),
        "{stop_details:?}"
    );
    assert!(
        stop_details
            .iter()
            .any(|l| l.starts_with("kept: tracked metadata")),
        "{stop_details:?}"
    );

    let teardown_auto =
        cancel_confirmation_details(&target, CancelMode::Teardown, TeardownOptions::default());
    assert!(
        teardown_auto
            .iter()
            .any(|l| l.contains("auto-export collected artifacts")),
        "{teardown_auto:?}"
    );
    assert!(
        teardown_auto
            .iter()
            .any(|l| l.starts_with("will delete: batch log")),
        "{teardown_auto:?}"
    );

    let teardown_no_export = cancel_confirmation_details(
        &target,
        CancelMode::Teardown,
        TeardownOptions {
            no_export: true,
            ..TeardownOptions::default()
        },
    );
    assert!(
        teardown_no_export
            .iter()
            .any(|l| l.contains("skipped by --no-export")),
        "{teardown_no_export:?}"
    );

    // Local record already terminal in Teardown mode reports no scheduler action.
    let local_rec = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("local.sh"),
        &plan,
        "local-91235",
        SubmissionBackend::Local,
    )
    .expect("local rec");
    let local_state_path = hpc_compose::job::repository::state_path_for_record(&local_rec);
    fs::create_dir_all(local_state_path.parent().expect("state dir")).expect("mkdir");
    fs::write(&local_state_path, r#"{"job_status":"COMPLETED"}"#).expect("write state");
    let local_target = CancelTarget {
        record: Some(local_rec),
        job_id: "local-91235".to_string(),
        purge: None,
    };
    let local_details = cancel_confirmation_details(
        &local_target,
        CancelMode::Teardown,
        TeardownOptions::default(),
    );
    assert!(
        local_details
            .iter()
            .any(|l| l.contains("none (job local-91235 already finished)")),
        "{local_details:?}"
    );

    // clean_confirmation_details with kept/removed jobs, disk_usage, and deep orphan dirs.
    hpc_compose::job::repository::write_submission_record(&slurm_rec).expect("write slurm rec");
    let mut newer_rec = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("job2.sbatch"),
        &plan,
        "91236",
        SubmissionBackend::Slurm,
    )
    .expect("newer rec");
    newer_rec.submitted_at = slurm_rec.submitted_at + 100;
    hpc_compose::job::repository::write_submission_record(&newer_rec).expect("write newer rec");
    let mut report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, true, true)
        .expect("cleanup report");
    report.total_bytes_reclaimed = Some(4096);
    report.deep = Some(hpc_compose::job::lifecycle::DeepCleanupDetails {
        cache_dir: root.join("cache"),
        orphan_runtime_dirs: vec![hpc_compose::job::lifecycle::OrphanRuntimeDirReport {
            job_id: "orphan-1".to_string(),
            path: root.join("cache/runtime/orphan-1"),
            selected: true,
            reason: "orphan".to_string(),
            modified_at: Some(1_700_000_000),
            bytes_reclaimed: Some(512),
        }],
    });
    let clean_details = clean_confirmation_details(&report, true, true);
    assert!(
        clean_details.iter().any(|l| l == "selected job ids: 91234"),
        "{clean_details:?}"
    );
    assert!(
        clean_details.iter().any(|l| l == "kept job ids: 91236"),
        "{clean_details:?}"
    );
    assert!(
        clean_details.iter().any(|l| l == "estimated bytes: 4096"),
        "{clean_details:?}"
    );
    assert!(
        clean_details
            .iter()
            .any(|l| l.starts_with("selected tracked paths: ")),
        "{clean_details:?}"
    );
    assert!(
        clean_details.iter().any(|l| l == "orphan runtime dirs: 1"),
        "{clean_details:?}"
    );
}

#[test]
fn inspect_commands_cover_missing_records_diff_matrix_validation_archive_watch_and_artifacts() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: inspect-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
            cache_dir.display()
        ),
    )
    .unwrap();

    let context = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..Default::default()
    })
    .unwrap();

    // Missing tracked jobs across diff, diff_matrix, diff_against_spec, ps, watch, events
    assert!(
        diff(
            context.clone(),
            DiffOptions {
                job_id_1: Some("missing1".into()),
                job_id_2: Some("missing2".into()),
                ..Default::default()
            },
        )
        .expect_err("missing diff job")
        .to_string()
        .contains("was not found")
    );
    assert!(
        diff_matrix(
            context.clone(),
            DiffMatrixOptions {
                jobs: vec![" 123 ".into(), "".into()],
                ..Default::default()
            },
        )
        .expect_err("missing job after trimming trailing empty")
        .to_string()
        .contains("was not found")
    );
    assert!(
        diff_matrix(
            context.clone(),
            DiffMatrixOptions {
                jobs: vec!["123".into(), "".into(), "456".into()],
                ..Default::default()
            },
        )
        .expect_err("empty middle job")
        .to_string()
        .contains("empty job id")
    );
    assert!(
        diff_against_spec(context.clone(), Some("999".into()), None, false, None)
            .expect_err("missing job")
            .to_string()
            .contains("no tracked job '999'")
    );
    assert!(
        ps(context.clone(), Some("999".into()), None, None, false)
            .expect_err("missing ps job")
            .to_string()
            .contains("no tracked job '999'")
    );
    assert!(
        watch(
            context.clone(),
            Some("999".into()),
            None,
            20,
            WatchMode::Line,
            HoldOnExit::Never,
            WatchCommandOptions::default()
        )
        .expect_err("missing watch job")
        .to_string()
        .contains("no tracked job '999'")
    );
    assert!(
        events(
            context.clone(),
            EventsOptions {
                job_id: Some("999".into()),
                ..Default::default()
            },
        )
        .expect_err("missing events job")
        .to_string()
        .contains("no tracked job '999'")
    );

    // Non-existent archive_root for watch and events
    let missing_archive = root.join("no-such-archive");
    assert!(
        watch(
            context.clone(),
            None,
            None,
            20,
            WatchMode::Line,
            HoldOnExit::Never,
            WatchCommandOptions {
                archive_root: Some(missing_archive.clone()),
                ..Default::default()
            }
        )
        .expect_err("missing archive watch")
        .to_string()
        .contains("failed to canonicalize archive root")
    );
    assert!(
        events(
            context.clone(),
            EventsOptions {
                archive_root: Some(missing_archive),
                ..Default::default()
            },
        )
        .expect_err("missing archive events")
        .to_string()
        .contains("failed to canonicalize archive root")
    );

    // Seed a tracked record to test single-job diff_matrix error, archive watch TUI/Auto & ps, and offline status
    let loaded = load::load_submission_inputs(load::LoadRequest::from_context(&context)).unwrap();
    let mut record = build_submission_record_with_options(
        &compose,
        root,
        &root.join("job.sbatch"),
        &loaded.runtime_plan,
        "8101",
        &SubmissionRecordBuildOptions::default(),
    )
    .unwrap();
    record.artifact_export_dir = Some(root.join("exports").display().to_string());
    write_submission_record(&record).unwrap();

    // Offline status with artifact_export_dir configured
    status_with_offline(
        context.clone(),
        StatusOptions {
            job_id: Some("8101".into()),
            format: Some(OutputFormat::Text),
            offline: true,
            ..Default::default()
        },
    )
    .expect("offline status");

    // diff_matrix with only 1 resolvable run fails with >= 2 runs error
    assert!(
        diff_matrix(
            context.clone(),
            DiffMatrixOptions {
                jobs: vec!["8101".into()],
                ..Default::default()
            },
        )
        .expect_err("single run matrix")
        .to_string()
        .contains("at least two resolvable runs")
    );

    // diff with first job found and second job missing
    assert!(
        diff(
            context.clone(),
            DiffOptions {
                job_id_1: Some("8101".into()),
                job_id_2: Some("8999".into()),
                ..Default::default()
            },
        )
        .expect_err("second job missing")
        .to_string()
        .contains("tracked job '8999' was not found")
    );

    // Create an unpacked archive directory and exercise archive ps + archive watch (Auto + Tui) + archive artifacts guard
    let archive_dir = root.join("archive");
    let archive_jobs = archive_dir.join(".hpc-compose/jobs");
    fs::create_dir_all(&archive_jobs).unwrap();
    fs::write(archive_dir.join("manifest.json"), "{}").unwrap();
    let mut archive_record = record.clone();
    archive_record.runtime_root = Some(PathBuf::from(".hpc-compose/8101"));
    let archive_rec_json = serde_json::to_string_pretty(&archive_record).unwrap();
    fs::write(archive_jobs.join("8101.json"), &archive_rec_json).unwrap();
    fs::write(
        archive_dir.join(".hpc-compose/latest.json"),
        &archive_rec_json,
    )
    .unwrap();

    ps(
        context.clone(),
        Some("8101".into()),
        Some(archive_dir.clone()),
        Some(OutputFormat::Text),
        false,
    )
    .expect("archive ps text");

    // Archive watch in Auto mode (non-TTY falls through to line summary)
    watch(
        context.clone(),
        Some("8101".into()),
        None,
        10,
        WatchMode::Auto,
        HoldOnExit::Never,
        WatchCommandOptions {
            archive_root: Some(archive_dir.clone()),
            ..Default::default()
        },
    )
    .expect("archive watch auto");

    // Archive watch forced to Tui when the watch UI is disabled returns an error cleanly
    // (under `#[cfg(test)]`, `TerminalGuard::enter` is stubbed, so without disabling the
    // watch UI the event loop reads EOF and exits the process with SIGHUP / 129).
    {
        struct DisableWatchUiGuard(Option<std::ffi::OsString>);
        impl Drop for DisableWatchUiGuard {
            fn drop(&mut self) {
                // SAFETY: caller holds `env_lock()`.
                unsafe {
                    match self.0.take() {
                        Some(val) => std::env::set_var("HPC_COMPOSE_DISABLE_WATCH_UI", val),
                        None => std::env::remove_var("HPC_COMPOSE_DISABLE_WATCH_UI"),
                    }
                }
            }
        }
        let _lock = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = DisableWatchUiGuard(std::env::var_os("HPC_COMPOSE_DISABLE_WATCH_UI"));
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("HPC_COMPOSE_DISABLE_WATCH_UI", "1");
        }
        let tui_err = watch(
            context.clone(),
            Some("8101".into()),
            None,
            10,
            WatchMode::Tui,
            HoldOnExit::Never,
            WatchCommandOptions {
                archive_root: Some(archive_dir.clone()),
                ..Default::default()
            },
        )
        .expect_err("archive watch Tui when disabled must fail");
        assert!(
            tui_err
                .to_string()
                .contains("watch UI disabled by HPC_COMPOSE_DISABLE_WATCH_UI"),
            "{tui_err:#}"
        );
    }

    // Running `artifacts` inside an unpacked archive directory produces clear archive-specific UsageError
    let archive_ctx = resolve(&ResolveRequest {
        cwd: archive_dir.clone(),
        compose_file_override: Some(archive_dir.join("compose.yaml")),
        ..Default::default()
    })
    .unwrap();
    let art_err = artifacts(
        archive_ctx,
        ArtifactsOptions {
            job_id: Some("8101".into()),
            format: Some(OutputFormat::Text),
            quiet: true,
            ..Default::default()
        },
    )
    .expect_err("artifacts inside unpacked archive");
    assert_eq!(crate::exit::exit_code_for(&art_err), 2);
    assert!(
        art_err.to_string().contains("unpacked read-only archives"),
        "{art_err:#}"
    );
}
