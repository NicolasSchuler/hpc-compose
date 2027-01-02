use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use super::{
    kv_value, runtime_service, safe_cache_dir, sample_service_status, strip_ansi,
    submission_record, write_valid_compose,
};
use crate::job::{
    BatchLogStatus, PsSnapshot, SchedulerSource, SchedulerStatus, ServiceLogStatus, StatusSnapshot,
    WatchOutcome,
};
use crate::output::hints::{
    DiagnosisContext, HintContext, JobStage, archive_inspect_next_commands, diagnose_tracked_run,
    inspect_next_commands, inspect_next_commands_for_state, print_next_steps,
    ready_to_run_next_commands, submit_next_commands, submit_next_commands_for_record,
    validate_next_commands, write_run_diagnosis,
};
use crate::output::inspect::shell_quote_arg;
use crate::output::status::{write_ps_snapshot, write_status_snapshot};
use crate::output::submit::{
    DryRunView, SubmitResult, allocation_summary_rows, build_submit_endpoints,
    detach_summary_lines, failed_service_hint, finish_watch, write_dry_run_result,
    write_submit_result,
};
use crate::planner::ImageSource;
use crate::runtime_plan::RuntimePlan;
use crate::shell_quote::quote_if_needed_for_display;
use crate::spec::{ReadinessSpec, SlurmConfig};
use crate::term::StyleContext;

#[test]
fn run_diagnosis_names_who_cancelled_the_job_from_the_attributed_state() {
    let status = crate::job::SchedulerStatus {
        state: "CANCELLED".into(),
        source: crate::job::SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: Some("CANCELLED by 0".into()),
    };
    let diagnosis = diagnose_tracked_run(
        status.attributed_state(),
        None,
        None,
        "777",
        DiagnosisContext::Live(""),
    )
    .expect("cancel diagnosis");
    assert!(
        diagnosis.likely_cause.contains("cancelled by uid 0"),
        "{}",
        diagnosis.likely_cause
    );

    let mut out = Vec::new();
    write_run_diagnosis(
        &mut out,
        &StyleContext::plain(),
        status.attributed_state(),
        None,
        None,
        "777",
        DiagnosisContext::Live(" -f compose.yaml"),
    )
    .expect("diagnosis section");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("cancelled by uid 0"), "{text}");
}

#[test]
fn detach_summary_names_where_the_job_runs_and_keeps_the_command_context() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let mut record = submission_record(tmpdir.path(), &plan, "12345");
    let context = " -f 'specs/compose.yaml' --settings-file 'site.toml' --profile 'gpu'";

    let slurm = detach_summary_lines(&StyleContext::plain(), &record, "PENDING", context);
    assert!(
        slurm[0].ends_with("job 12345 is still PENDING on the cluster"),
        "{slurm:?}"
    );
    let target = format!("{context} --job-id 12345");
    assert!(
        slurm[1].ends_with(&format!("hpc-compose watch{target}")),
        "{slurm:?}"
    );
    assert!(
        slurm[2].ends_with(&format!("hpc-compose logs{target} --follow")),
        "{slurm:?}"
    );
    assert!(
        slurm[3].ends_with(&format!("hpc-compose cancel{target}")),
        "{slurm:?}"
    );

    record.backend = crate::job::SubmissionBackend::Local;
    let local = detach_summary_lines(&StyleContext::plain(), &record, "RUNNING", context);
    assert!(
        local[0].ends_with("job 12345 is still RUNNING locally"),
        "{local:?}"
    );
    assert!(!local[0].contains("cluster"), "{local:?}");
}

#[test]
fn finish_watch_requires_a_terminal_scheduler_result() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = submission_record(tmpdir.path(), &plan, "12345");
    finish_watch(
        &record,
        WatchOutcome::Completed(crate::job::SchedulerStatus {
            state: "COMPLETED".into(),
            source: crate::job::SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        }),
        " -f compose.yaml",
    )
    .expect("completed watch");

    let err = finish_watch(
        &record,
        WatchOutcome::Unknown(crate::job::SchedulerStatus {
            state: "unknown".into(),
            source: crate::job::SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some("scheduler tools were unavailable".into()),
        }),
        " -f compose.yaml",
    )
    .expect_err("unknown watch should fail");
    assert!(err.to_string().contains("could not be tracked"));
    assert!(err.to_string().contains("scheduler tools were unavailable"));
}

#[test]
fn failed_service_hint_skips_services_stopped_on_purpose() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let state_path = crate::job::state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");

    // A companion stopped after a `complete_on` trigger exits 143 from SIGTERM.
    fs::write(
        &state_path,
        r#"{"services":[{"service_name":"server","last_exit_code":143,"stop_reason":"completed_trigger"},{"service_name":"client","last_exit_code":0,"stop_reason":null}]}"#,
    )
    .expect("state");
    assert_eq!(failed_service_hint(&record), None);

    // The same exit code without a stop reason is a real failure.
    fs::write(
        &state_path,
        r#"{"services":[{"service_name":"server","last_exit_code":143,"stop_reason":null},{"service_name":"client","last_exit_code":0}]}"#,
    )
    .expect("state");
    assert_eq!(
        failed_service_hint(&record),
        Some(("server".to_string(), Some(143)))
    );
}

#[test]
fn readiness_endpoint_preserves_exact_authority_parsing_contract() {
    let cases = [
        ("http://node02:9000/health", ("node02".to_string(), 9000)),
        ("https://x/", ("x".to_string(), 443)),
        ("http://y/", ("y".to_string(), 80)),
        (
            "https://user:pass@host.example:8443/p",
            ("host.example".to_string(), 8443),
        ),
        (
            "http://[2001:db8::7]:8080/",
            ("2001:db8::7".to_string(), 8080),
        ),
        ("https://[2001:db8::7]/", ("2001:db8::7".to_string(), 443)),
        ("garbage", ("<host>".to_string(), 80)),
        ("https://[2001:db8::7", ("<host>".to_string(), 443)),
    ];

    for (url, expected) in cases {
        let endpoint = crate::readiness_analysis::readiness_endpoint(&ReadinessSpec::Http {
            url: url.to_string(),
            status_code: 200,
            timeout: None,
        })
        .expect("HTTP has an endpoint");
        assert_eq!(
            (endpoint.host, endpoint.port),
            expected,
            "authority case {url:?}"
        );
    }
}

#[test]
fn readiness_http_authority_policies_preserve_their_intentional_distinctions() {
    let cases = [
        // Missing/empty authorities are classified as implicit-localhost, while
        // endpoint presentation degrades to its host placeholder.
        ("http:///health", true, ("<host>".to_string(), 80)),
        ("http://user@/health", true, ("<host>".to_string(), 80)),
        // Empty hosts are present-but-not-local to the locality classifier and
        // remain empty in the descriptive endpoint.
        ("http://:8080/health", false, (String::new(), 8080)),
        ("http://[]:8081/health", false, (String::new(), 8081)),
        // Bracket handling deliberately ignores trailing authority garbage in
        // both policies, but endpoint presentation falls back to the default
        // port when the bytes after `]` are not an immediate `:<port>`.
        ("http://[::1]:8082/health", true, ("::1".to_string(), 8082)),
        (
            "http://[::1]trailing:8083/health",
            true,
            ("::1".to_string(), 80),
        ),
        ("http://[::1", true, ("<host>".to_string(), 80)),
        // Invalid ports do not affect locality and fall back to the scheme's
        // endpoint default.
        (
            "https://node.invalid:nope/health",
            false,
            ("node.invalid".to_string(), 443),
        ),
        // The endpoint scheme default is intentionally case-sensitive.
        (
            "HTTPS://secure.example/health",
            false,
            ("secure.example".to_string(), 80),
        ),
        // Both policies strip the final userinfo prefix before examining host.
        (
            "https://user:pass@localhost/health",
            true,
            ("localhost".to_string(), 443),
        ),
    ];

    for (url, implicit_localhost, endpoint) in cases {
        let readiness = ReadinessSpec::Http {
            url: url.to_string(),
            status_code: 200,
            timeout: None,
        };
        assert_eq!(
            crate::readiness_analysis::readiness_uses_implicit_localhost(Some(&readiness)),
            implicit_localhost,
            "locality case {url:?}"
        );
        let derived = crate::readiness_analysis::readiness_endpoint(&readiness)
            .expect("HTTP has an endpoint");
        assert_eq!(
            (derived.host, derived.port),
            endpoint,
            "endpoint case {url:?}"
        );
    }
}

#[test]
fn submit_endpoints_preserve_service_order_variants_and_original_url_bytes() {
    let service = |name: &str, readiness: Option<ReadinessSpec>| {
        let mut service = runtime_service(
            ImageSource::Remote("docker://example.invalid/image:tag".into()),
            PathBuf::from("/cache/image.sqsh"),
            None,
        );
        service.name = name.to_string();
        service.readiness = readiness;
        service
    };
    let original_url = "HTTPS://user:pass@[2001:db8::7]:nope/health?x=%2F";
    let plan = RuntimePlan {
        name: "readiness-endpoints".into(),
        cache_dir: PathBuf::from("/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            service(
                "sleep",
                Some(ReadinessSpec::Sleep {
                    duration: crate::spec::SpecDuration(1),
                }),
            ),
            service(
                "tcp-implicit",
                Some(ReadinessSpec::Tcp {
                    host: None,
                    port: 7001,
                    timeout: Some(crate::spec::SpecDuration(2)),
                }),
            ),
            service(
                "log",
                Some(ReadinessSpec::Log {
                    pattern: "ready".into(),
                    timeout: None,
                }),
            ),
            service(
                "http-original",
                Some(ReadinessSpec::Http {
                    url: original_url.into(),
                    status_code: 204,
                    timeout: Some(crate::spec::SpecDuration(3)),
                }),
            ),
            service(
                "tcp-explicit",
                Some(ReadinessSpec::Tcp {
                    host: Some("node02".into()),
                    port: 7002,
                    timeout: None,
                }),
            ),
            service("none", None),
        ],
    };

    let endpoints = build_submit_endpoints(&plan);
    assert_eq!(endpoints.len(), 3, "Sleep, Log, and None are excluded");
    assert_eq!(endpoints[0].service, "tcp-implicit");
    assert_eq!(endpoints[0].host, "<host>");
    assert_eq!(endpoints[0].port, 7001);
    assert_eq!(endpoints[0].url, None);
    assert_eq!(endpoints[1].service, "http-original");
    assert_eq!(endpoints[1].host, "2001:db8::7");
    assert_eq!(endpoints[1].port, 80);
    assert_eq!(endpoints[1].url.as_deref(), Some(original_url));
    assert_eq!(endpoints[2].service, "tcp-explicit");
    assert_eq!(endpoints[2].host, "node02");
    assert_eq!(endpoints[2].port, 7002);
    assert_eq!(endpoints[2].url, None);
}

#[test]
fn submit_next_commands_parameterizes_job_id_and_suggests_cancel_not_down() {
    let with_id = submit_next_commands(Some("12345"), true, "");
    assert_eq!(
        with_id,
        vec![
            "hpc-compose status --job-id 12345".to_string(),
            "hpc-compose logs --job-id 12345 --follow".to_string(),
            "hpc-compose stats --job-id 12345".to_string(),
            "hpc-compose artifacts --job-id 12345".to_string(),
            "hpc-compose pull --job-id 12345".to_string(),
            "hpc-compose cancel --job-id 12345".to_string(),
        ]
    );
    // Routine hints must never suggest destructive `down` (which deletes logs).
    assert!(
        with_id.iter().all(|c| !c.starts_with("hpc-compose down")),
        "routine hints must not suggest destructive down: {with_id:?}"
    );
    // artifacts (cluster export) and pull (laptop) both precede cancel.
    let artifacts = with_id
        .iter()
        .position(|c| c.starts_with("hpc-compose artifacts"))
        .expect("artifacts present");
    let pull = with_id
        .iter()
        .position(|c| c.starts_with("hpc-compose pull"))
        .expect("pull present");
    let cancel = with_id
        .iter()
        .position(|c| c == "hpc-compose cancel --job-id 12345")
        .expect("cancel present");
    assert!(artifacts < pull, "artifacts must precede pull");
    assert!(pull < cancel, "pull must precede cancel");

    // Without a configured export_dir the export step is omitted (it would bail).
    let no_export = submit_next_commands(Some("12345"), false, "");
    assert!(
        no_export
            .iter()
            .all(|c| !c.starts_with("hpc-compose artifacts") && !c.starts_with("hpc-compose pull")),
        "artifacts hint must be gated on a configured export_dir: {no_export:?}"
    );

    // Without a job id, no --job-id is appended to any suggestion.
    let without_id = submit_next_commands(None, true, "");
    assert!(without_id.iter().all(|c| !c.contains("--job-id")));
    assert!(without_id.contains(&"hpc-compose status".to_string()));
    assert!(without_id.contains(&"hpc-compose artifacts".to_string()));
    assert!(without_id.contains(&"hpc-compose cancel".to_string()));
}

#[test]
fn print_next_steps_is_noop_when_empty() {
    // Empty list prints nothing and does not panic.
    print_next_steps(&[]);
}

#[test]
fn inspect_next_commands_omit_status_and_down_and_omit_cancel_when_terminal() {
    let cmds = inspect_next_commands(Some("777"), true, "");
    assert!(
        cmds.iter().all(|c| !c.starts_with("hpc-compose status")),
        "inspect hints must not re-suggest status: {cmds:?}"
    );
    assert!(
        cmds.iter().all(|c| !c.starts_with("hpc-compose down")),
        "inspect hints must never suggest destructive down: {cmds:?}"
    );
    assert!(cmds.contains(&"hpc-compose stats --job-id 777".to_string()));
    assert!(cmds.contains(&"hpc-compose artifacts --job-id 777".to_string()));
    assert!(cmds.contains(&"hpc-compose pull --job-id 777".to_string()));
    assert!(cmds.contains(&"hpc-compose logs --job-id 777 --follow".to_string()));
    assert!(cmds.contains(&"hpc-compose cancel --job-id 777".to_string()));
    assert!(
        inspect_next_commands(Some("777"), false, "")
            .iter()
            .all(|c| !c.starts_with("hpc-compose artifacts") && !c.starts_with("hpc-compose pull")),
        "artifacts hint must be gated on a configured export_dir"
    );

    // Terminal jobs omit --follow, cancel, and down while keeping post-run inspection.
    let terminal = inspect_next_commands_for_state(Some("777"), true, "", JobStage::Failed);
    assert!(
        terminal.iter().all(|c| {
            !c.contains("--follow")
                && !c.starts_with("hpc-compose cancel")
                && !c.starts_with("hpc-compose down")
        }),
        "terminal hints must not suggest follow, cancel, or down: {terminal:?}"
    );
    assert!(terminal.contains(&"hpc-compose logs --job-id 777".to_string()));
    assert!(terminal.contains(&"hpc-compose stats --job-id 777".to_string()));
    assert!(terminal.contains(&"hpc-compose artifacts --job-id 777".to_string()));
    assert!(terminal.contains(&"hpc-compose pull --job-id 777".to_string()));
}

#[test]
fn archive_inspect_next_commands_omit_live_and_mutating_hints() {
    let cmds = archive_inspect_next_commands(Some("777"), Path::new("/tmp/my archive"));
    assert!(
        cmds.iter()
            .all(|c| !c.contains("--follow") && !c.starts_with("hpc-compose down")),
        "archive hints must never suggest live follow or mutating down: {cmds:?}"
    );
    assert!(
        cmds.contains(
            &"hpc-compose logs --archive-root '/tmp/my archive' --job-id 777".to_string()
        )
    );
    assert!(
        cmds.contains(
            &"hpc-compose stats --archive-root '/tmp/my archive' --job-id 777".to_string()
        )
    );
    assert!(
        cmds.contains(&"hpc-compose ps --archive-root '/tmp/my archive' --job-id 777".to_string())
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: Vec::new(),
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let mut failed_status = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "FAILED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        },
        queue_diagnostics: None,
        log_dir: PathBuf::from("/tmp/logs"),
        batch_log: BatchLogStatus {
            path: PathBuf::from("/tmp/slurm-12345.out"),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: Vec::new(),
        array: None,
        telemetry_coverage: Vec::new(),
        watchdog: None,
        verification: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut failed_service = sample_service_status(PathBuf::from("/tmp/logs/app.log"));
    failed_service.service_name = "app".into();
    failed_service.status = Some("failed".into());
    failed_service.last_exit_code = Some(127);
    failed_status.services.push(failed_service.clone());

    let mut out = Vec::new();
    write_status_snapshot(
        &mut out,
        &StyleContext::plain(),
        &failed_status,
        Some(DiagnosisContext::Archive(Path::new("/tmp/bundle"))),
    )
    .expect("archived status");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("likely cause"), "{text}");
    assert!(
        text.contains("hpc-compose logs --archive-root /tmp/bundle --job-id 12345 --service app"),
        "{text}"
    );
    assert!(!text.contains("--follow"), "{text}");

    let node_fail_ps = PsSnapshot {
        record,
        scheduler: SchedulerStatus {
            state: "NODE_FAIL".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        },
        queue_diagnostics: None,
        log_dir: PathBuf::from("/tmp/logs"),
        services: vec![failed_service],
        attempt: None,
        is_resume: None,
        resume_dir: None,
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut ps_out = Vec::new();
    write_ps_snapshot(
        &mut ps_out,
        &StyleContext::plain(),
        &node_fail_ps,
        false,
        Some(DiagnosisContext::Archive(Path::new("/tmp/bundle"))),
    )
    .expect("archived ps");
    let ps_text = String::from_utf8(ps_out).expect("utf8");
    assert!(ps_text.contains("likely cause"), "{ps_text}");
    assert!(!ps_text.contains("next:"), "{ps_text}");
    assert!(!ps_text.contains("hpc-compose up"), "{ps_text}");
}

#[test]
fn service_row_is_failed_ignores_cleanup_stop_reason_and_diagnosis_substitutes_job_id() {
    let mut row = sample_service_status(PathBuf::from("/tmp/server.log"));
    row.service_name = "server".into();
    row.last_exit_code = Some(143);
    row.status = Some("stopped".into());
    row.stop_reason = Some("cleanup".into());
    assert!(!row.is_failed());
    assert!(ServiceLogStatus::first_failed(std::slice::from_ref(&row)).is_none());

    row.stop_reason = None;
    row.status = Some("running".into());
    assert!(
        !row.is_failed(),
        "active retry still has the prior exit code"
    );
    row.status = Some("failed".into());
    assert!(row.is_failed());
    assert_eq!(
        ServiceLogStatus::first_failed(std::slice::from_ref(&row)).map(|s| s.service_name.as_str()),
        Some("server")
    );

    let held = crate::terminal_state::diagnose_run("PENDING", None, Some("JobHeldUser"))
        .expect("held diagnosis")
        .with_job_id("42");
    assert!(held.fix.contains("scontrol release 42"), "{}", held.fix);
    assert!(!held.fix.contains("<job-id>"), "{}", held.fix);
}

#[test]
fn spec_next_commands_preserve_the_checked_compose_file() {
    let file = Path::new("/tmp/hpc compose/demo'spec.yaml");
    let validate = validate_next_commands(Some(file), "");
    assert_eq!(
        validate,
        vec![
            "hpc-compose plan -f '/tmp/hpc compose/demo'\\''spec.yaml'".to_string(),
            "hpc-compose preflight -f '/tmp/hpc compose/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up --dry-run -f '/tmp/hpc compose/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up -f '/tmp/hpc compose/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string(),
        ]
    );

    let ready = ready_to_run_next_commands(Some(file), "");
    assert_eq!(
        ready,
        vec!["hpc-compose up -f '/tmp/hpc compose/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string()]
    );

    assert_eq!(
        validate_next_commands(None, ""),
        vec![
            "hpc-compose plan".to_string(),
            "hpc-compose preflight".to_string(),
            "hpc-compose up --dry-run".to_string(),
            "hpc-compose up # submits one Slurm job and may consume quota".to_string(),
        ]
    );
}

#[test]
fn display_shell_quote_and_exact_spec_hints_preserve_conditional_quoting() {
    assert_eq!(
        quote_if_needed_for_display("safe-token_1/path.yaml"),
        "safe-token_1/path.yaml"
    );
    assert_eq!(quote_if_needed_for_display("two words"), "'two words'");
    assert_eq!(quote_if_needed_for_display("demo'spec"), "'demo'\\''spec'");
    assert_eq!(quote_if_needed_for_display("job:17"), "job:17");
    assert_eq!(quote_if_needed_for_display(""), "");

    let file = Path::new("/tmp/team dir/demo'spec.yaml");
    assert_eq!(
        validate_next_commands(Some(file), ""),
        vec![
            "hpc-compose plan -f '/tmp/team dir/demo'\\''spec.yaml'".to_string(),
            "hpc-compose preflight -f '/tmp/team dir/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up --dry-run -f '/tmp/team dir/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up -f '/tmp/team dir/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string(),
        ]
    );
    assert_eq!(
        ready_to_run_next_commands(Some(file), ""),
        vec!["hpc-compose up -f '/tmp/team dir/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string()]
    );
}

#[test]
fn command_argument_quoting_preserves_its_allowlist_and_empty_contract() {
    assert_eq!(shell_quote_arg(""), "");
    assert_eq!(shell_quote_arg("key=value,next"), "key=value,next");
    assert_eq!(shell_quote_arg("two words"), "'two words'");
    assert_eq!(shell_quote_arg("it's"), "'it'\\''s'");
}

#[test]
fn submit_result_is_one_headline_with_aligned_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let latest = tmpdir.path().join(".hpc-compose/latest.json");
    let script = tmpdir.path().join("job.sbatch");
    let tracked = SubmitResult {
        plan: &plan,
        script_path: &script,
        record: Some(&record),
        tracked_metadata_path: Some(&latest),
        verb: "submitted",
        command_context: "",
    };
    let render = |style: &StyleContext, result: &SubmitResult<'_>| {
        let mut out = Vec::new();
        write_submit_result(&mut out, style, result, true).expect("submit result");
        String::from_utf8(out).expect("utf8")
    };

    let text = render(&StyleContext::plain(), &tracked);
    assert!(
        text.starts_with("+ Job 12345 submitted  (1 service)\n"),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "script"),
        Some(script.display().to_string())
    );
    assert!(
        kv_value(&text, "logs").is_some_and(|logs| logs.ends_with("/12345/logs/")),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "cache"),
        Some(plan.cache_dir.display().to_string())
    );
    assert_eq!(kv_value(&text, "track"), Some(latest.display().to_string()));
    // Slurm jobs log through sbatch; only local launches name a batch log.
    assert!(kv_value(&text, "batch log").is_none(), "{text}");
    assert!(!text.contains("Submitted batch job"));

    let untracked = render(
        &StyleContext::for_test(false, true),
        &SubmitResult {
            record: None,
            tracked_metadata_path: None,
            ..tracked
        },
    );
    assert!(
        untracked.starts_with("\u{2713} Job submitted  (1 service)\n"),
        "{untracked}"
    );
    assert!(kv_value(&untracked, "logs").is_none());
    assert!(kv_value(&untracked, "track").is_none());

    let colored = render(&StyleContext::for_test(true, false), &tracked);
    assert!(
        colored.starts_with(
            "\u{1b}[32m+\u{1b}[39m Job \u{1b}[1m12345\u{1b}[0m submitted  \u{1b}[2m(1 service)\u{1b}[0m\n"
        ),
        "{colored:?}"
    );
    assert_eq!(strip_ansi(&colored), text);
}

#[test]
fn dry_run_result_names_the_skipped_step() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let script = tmpdir.path().join("job.sbatch");
    for (local, headline) in [
        (
            false,
            "+ Dry run: script rendered, sbatch submission skipped  (1 service)",
        ),
        (
            true,
            "+ Dry run: script rendered, local launch skipped  (1 service)",
        ),
    ] {
        let mut out = Vec::new();
        write_dry_run_result(
            &mut out,
            &StyleContext::plain(),
            &DryRunView {
                plan: &plan,
                script_path: &script,
                script_line_count: Some(42),
                local,
                details: false,
            },
        )
        .expect("dry run");
        let brief = String::from_utf8(std::mem::take(&mut out)).expect("utf8");
        for hidden in ["cache", "backend", "note"] {
            assert_eq!(kv_value(&brief, hidden), None, "{brief}");
        }
        write_dry_run_result(
            &mut out,
            &StyleContext::plain(),
            &DryRunView {
                plan: &plan,
                script_path: &script,
                script_line_count: Some(42),
                local,
                details: true,
            },
        )
        .expect("dry run");
        let text = String::from_utf8(out).expect("utf8");
        assert_eq!(text.lines().next(), Some(headline));
        assert_eq!(
            kv_value(&text, "script"),
            Some(script.display().to_string())
        );
        assert_eq!(
            kv_value(&text, "cache"),
            Some(plan.cache_dir.display().to_string())
        );
        // Only a Slurm submission has an allocation to summarize.
        assert_eq!(text.contains("Allocation:"), !local, "{text}");
        if !local {
            assert_eq!(kv_value(&text, "nodes"), Some("1".to_string()));
            assert_eq!(kv_value(&text, "services"), Some("1 (app)".to_string()));
            assert_eq!(
                kv_value(&text, "backend"),
                Some(plan.runtime.backend.as_str().to_string())
            );
        }
    }
}

#[test]
fn allocation_summary_reports_requested_resources_and_cluster_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let mut plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    plan.slurm.partition = None;
    plan.slurm.mem = None;
    plan.slurm.time = None;
    plan.slurm.gpus = None;
    plan.slurm.gpus_per_node = None;
    plan.slurm.gres = None;
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["partition"], "cluster default");
    assert_eq!(rows["mem"], "cluster default");
    assert_eq!(rows["time"], "cluster default");
    assert_eq!(rows["gpus"], "none");

    plan.slurm.partition = Some("gpu".into());
    plan.slurm.nodes = Some(2);
    plan.slurm.gpus_per_node = Some(4);
    plan.slurm.mem = Some("64G".into());
    plan.slurm.time = Some("02:00:00".into());
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["partition"], "gpu");
    assert_eq!(rows["nodes"], "2");
    assert_eq!(rows["gpus"], "4 per node");
    assert_eq!(rows["mem"], "64G");
    assert_eq!(rows["time"], "02:00:00");
}

#[test]
fn allocation_summary_lists_every_gpu_and_memory_request() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let mut plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    plan.slurm.gpus = Some(8);
    plan.slurm.gpus_per_node = Some(4);
    plan.slurm.gpus_per_task = Some(1);
    plan.slurm.gres = None;
    plan.slurm.mem = None;
    plan.slurm.mem_per_gpu = Some("40G".into());
    plan.slurm.submit_args = Vec::new();
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["gpus"], "8 total, 4 per node, 1 per task");
    assert_eq!(rows["mem"], "40G per GPU");
    assert!(!rows.contains_key("gres"));

    // A GPU gres replaces the --gpus total in the rendered script.
    plan.slurm.gres = Some("gpu:a100:2".into());
    plan.slurm.gpus_per_node = None;
    plan.slurm.gpus_per_task = None;
    plan.slurm.mem_per_gpu = None;
    plan.slurm.submit_args = vec!["--mem-per-cpu=2G".into()];
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["gpus"], "gres gpu:a100:2");
    assert_eq!(rows["mem"], "2G per CPU");

    // A non-GPU gres gets its own row; the split `--mem-per-cpu VALUE` form
    // is read too.
    plan.slurm.gres = Some("nvme:1".into());
    plan.slurm.gpus = None;
    plan.slurm.mem = Some("64G".into());
    plan.slurm.submit_args = vec!["--mem-per-cpu".into(), "3G".into()];
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["gpus"], "none");
    assert_eq!(rows["gres"], "nvme:1");
    assert_eq!(rows["mem"], "64G, 3G per CPU");
}

#[test]
fn hint_context_only_leaves_exact_job_id_placeholder_unquoted() {
    let ctx = HintContext::default();
    assert_eq!(
        ctx.format_command("status", Some("<job-id>"), &[]),
        "hpc-compose status --job-id <job-id>"
    );
    assert_eq!(
        ctx.format_command_posix("status", Some("<job-id>"), &[]),
        "hpc-compose status --job-id <job-id>"
    );
    assert_eq!(
        ctx.format_command("status", Some("<bad;rm -rf />"), &[]),
        "hpc-compose status --job-id '<bad;rm -rf />'"
    );
    assert_eq!(
        ctx.format_command_posix("status", Some("<bad;rm -rf />"), &[]),
        "hpc-compose status --job-id '<bad;rm -rf />'"
    );
}

#[test]
fn submit_next_commands_for_record_always_keeps_explicit_job_id_on_cancel_and_hint_context_respects_settings_file()
 {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = submission_record(tmpdir.path(), &plan, "55443");
    crate::job::write_submission_record(&record).expect("persist latest");

    // Even when `record` is currently latest (so read hints omit `--job-id`),
    // destructive `cancel` MUST carry explicit `--job-id 55443`.
    let cmds = submit_next_commands_for_record(&record, false, "");
    assert!(cmds.contains(&"hpc-compose status".to_string()), "{cmds:?}");
    assert!(
        cmds.contains(&"hpc-compose logs --follow".to_string()),
        "{cmds:?}"
    );
    assert!(
        cmds.contains(&"hpc-compose cancel --job-id 55443".to_string()),
        "cancel must always include explicit --job-id: {cmds:?}"
    );

    // HintContext omits `-f` when no settings file exists in cwd and default
    // discovery matches `compose.yaml`, but keeps `-f` once `.hpc-compose/settings.toml` exists.
    let hint_ctx = HintContext::from_record(&record);
    let without_settings =
        hint_ctx.format_command_in_cwd("stats", Some("55443"), &[], tmpdir.path());
    assert_eq!(without_settings, "hpc-compose stats --job-id 55443");

    let settings_path = tmpdir.path().join(".hpc-compose/settings.toml");
    fs::create_dir_all(settings_path.parent().unwrap()).expect("settings dir");
    fs::write(&settings_path, "version = 1\n").expect("settings");
    let with_settings = hint_ctx.format_command_in_cwd("stats", Some("55443"), &[], tmpdir.path());
    assert_eq!(
        with_settings,
        "hpc-compose stats -f compose.yaml --job-id 55443"
    );
}
