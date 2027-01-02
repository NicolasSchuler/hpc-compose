use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use super::*;
use crate::spec::{ResumeConfig, ScratchConfig, SlurmConfig};

const PROBE_TEST_TIMEOUT: Duration = Duration::from_secs(10);

fn runtime_plan(tmpdir: &Path) -> RuntimePlan {
    RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: Vec::new(),
    }
}

fn write_fake_binary(path: &Path, body: &str) {
    fs::write(path, body).expect("write fake binary");
    let mut perms = fs::metadata(path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

fn write_fake_sbatch_submit(path: &Path) {
    write_fake_binary(
        path,
        r#"#!/bin/bash
set -euo pipefail
script_path=""
while [[ $# -gt 0 ]]; do
  case "$1" in
--parsable)
  shift
  ;;
--*)
  shift
  ;;
*)
  script_path="$1"
  shift
  ;;
  esac
done
if [[ -z "$script_path" ]]; then
  echo "missing script path" >&2
  exit 2
fi
export SLURM_JOB_ID=999
bash "$script_path" >/dev/null 2>&1 &
echo "999;test-cluster"
"#,
    );
}

#[test]
fn shared_fs_probe_script_preserves_exact_bytes_and_shell_quoting() {
    let script = render_shared_fs_probe_script(
        Path::new("/shared/user's cache/.hpc-compose-fs-probe-fixture"),
        "login:fixture's-token",
    );

    assert_eq!(
        script,
        r#"#!/bin/bash
#SBATCH --job-name=hpc-compose-fs-probe
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --time=00:01:00

set -euo pipefail

PROBE_ROOT='/shared/user'"'"'s cache/.hpc-compose-fs-probe-fixture'
LOGIN_TOKEN='login:fixture'"'"'s-token'
RESULT="$PROBE_ROOT/result.env"

fail() {
  tmp_result="$RESULT.tmp.$$"
  printf 'status=error\nmessage=%s\n' "$1" > "$tmp_result"
  mv "$tmp_result" "$RESULT"
  exit 1
}

login_sentinel="$PROBE_ROOT/login-sentinel"
[[ -f "$login_sentinel" ]] || fail "login sentinel is not visible on the compute node"
observed="$(cat "$login_sentinel")"
[[ "$observed" == "$LOGIN_TOKEN" ]] || fail "login sentinel contents changed before compute read"

compute_tmp="$PROBE_ROOT/compute-sentinel.tmp"
compute_final="$PROBE_ROOT/compute-sentinel"
printf 'compute:%s\n' "${SLURM_JOB_ID:-unknown}" > "$compute_tmp"
mv "$compute_tmp" "$compute_final"
[[ -f "$compute_final" ]] || fail "compute-to-login rename target was not created"

rename_tmp="$PROBE_ROOT/rename.tmp"
rename_final="$PROBE_ROOT/rename.final"
printf 'rename-ok\n' > "$rename_tmp"
mv "$rename_tmp" "$rename_final"
[[ "$(cat "$rename_final")" == "rename-ok" ]] || fail "rename atomicity check read unexpected contents"

available_kb=""
if command -v df >/dev/null 2>&1; then
  available_kb="$(df -Pk "$PROBE_ROOT" 2>/dev/null | awk 'NR==2 {print $4}')" || available_kb=""
fi

tmp_result="$RESULT.tmp"
printf 'status=ok\navailable_kb=%s\n' "$available_kb" > "$tmp_result"
mv "$tmp_result" "$RESULT"
"#
    );
}

#[test]
fn shared_fs_probe_passes_routing_options_as_single_argv_entries() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache"),
    };
    let argv_log = tmpdir.path().join("sbatch.argv");
    let sbatch = tmpdir.path().join("sbatch");
    write_fake_binary(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$@" > {}
script_path="${{@: -1}}"
export SLURM_JOB_ID=999
bash "$script_path" >/dev/null 2>&1 &
echo "999;test-cluster"
"#,
            crate::shell_quote::quote(&argv_log.display().to_string())
        ),
    );

    let slurm_args = SharedFsProbeSlurmArgs {
        partition: Some("short --nodes=99"),
        account: Some("research"),
        qos: Some("debug"),
        reservation: Some("maint-res"),
    };
    run_shared_fs_probe(
        &target,
        sbatch.to_str().expect("path"),
        "scancel",
        PROBE_TEST_TIMEOUT,
        &slurm_args,
        &NoopFsProbeReporter,
    )
    .expect("probe should pass");

    let logged = fs::read_to_string(&argv_log).expect("read argv log");
    let args: Vec<&str> = logged.lines().collect();
    assert_eq!(args[0], "--parsable");
    assert_eq!(args[1], "--partition=short --nodes=99");
    assert_eq!(args[2], "--account=research");
    assert_eq!(args[3], "--qos=debug");
    assert_eq!(args[4], "--reservation=maint-res");
    assert_eq!(args.len(), 6, "unexpected extra split args: {args:?}");
}

#[test]
fn shared_fs_probe_targets_cover_shared_paths_and_deduplicate() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    let cache = plan.cache_dir.clone();
    let scratch = tmpdir.path().join("scratch");
    plan.slurm.runtime_root = Some(cache.display().to_string());
    plan.slurm.resume = Some(ResumeConfig {
        path: cache.display().to_string(),
    });
    plan.slurm.scratch = Some(ScratchConfig {
        scope: ScratchScope::Shared,
        base: scratch.display().to_string(),
        mount: "/scratch".to_string(),
        cleanup: Default::default(),
    });

    let targets = shared_fs_probe_targets(&plan);

    assert_eq!(targets.len(), 2, "deduplicated targets: {targets:#?}");
    assert_eq!(targets[0].label, "cache directory");
    assert_eq!(targets[0].path, cache);
    assert_eq!(targets[1].label, "shared scratch");
    assert_eq!(targets[1].path, scratch);
}

#[test]
fn shared_fs_probe_runner_submits_parsable_probe_and_cleans_success() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache"),
    };
    let sbatch = tmpdir.path().join("sbatch");
    write_fake_sbatch_submit(&sbatch);

    let outcome = run_shared_fs_probe(
        &target,
        sbatch.to_str().expect("path"),
        "scancel",
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect("probe should pass");

    assert!(
        outcome.available_bytes.is_some_and(|bytes| bytes > 0),
        "compute-side df should report available bytes, got {outcome:#?}"
    );
    let leftovers = fs::read_dir(&target.path)
        .expect("read target")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert!(
        leftovers
            .iter()
            .all(|name| !name.starts_with(".hpc-compose-fs-probe-")),
        "successful probe should clean its probe directory, left: {leftovers:?}"
    );
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_cancels_successful_submit_when_result_never_appears() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache"),
    };
    let sbatch = tmpdir.path().join("sbatch-no-result");
    let scancel = tmpdir.path().join("scancel");
    let scancel_log = tmpdir.path().join("scancel.log");
    write_fake_binary(
        &sbatch,
        "#!/bin/bash\nprintf '5150;test-cluster\\n'\nexit 0\n",
    );
    write_fake_binary(
        &scancel,
        &format!(
            "#!/bin/bash\nprintf '%s\\n' \"$*\" > {}\n",
            crate::shell_quote::quote(&scancel_log.display().to_string())
        ),
    );

    const FAST_NO_RESULT_TIMEOUT: Duration = Duration::from_millis(1500);
    let err = run_shared_fs_probe(
        &target,
        sbatch.to_str().expect("path"),
        scancel.to_str().expect("path"),
        FAST_NO_RESULT_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("a submitted probe without a result must time out");

    assert_eq!(
        fs::read_to_string(&scancel_log).expect("scancel invocation"),
        "5150\n"
    );
    let probe_root = fs::read_dir(&target.path)
        .expect("probe target")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(".hpc-compose-fs-probe-"))
        })
        .expect("timed-out probe evidence directory");
    assert_eq!(err.submitted_job_id.as_deref(), Some("5150"));
    assert_eq!(
        err.message,
        format!(
            "shared filesystem probe job 5150 timed out after 1.5s; canceled submitted job 5150; probe files left at {}",
            probe_root.display()
        )
    );
}

#[cfg(unix)]
#[test]
fn probe_cancellation_claims_success_only_when_scancel_succeeds() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let failing = tmpdir.path().join("scancel-fail");
    write_fake_binary(
        &failing,
        "#!/bin/bash\necho 'permission denied' >&2\nexit 1\n",
    );
    let mut failed = "interrupted while waiting for probe job 77".to_string();
    append_probe_cancellation(&mut failed, failing.to_str().expect("path"), "77");
    assert!(!failed.contains("canceled submitted job"), "{failed}");
    assert!(
        failed.contains("failed to cancel submitted job 77"),
        "{failed}"
    );
    assert!(failed.contains("permission denied"), "{failed}");
    assert!(
        failed.ends_with("cancel it manually with `scancel 77`"),
        "{failed}"
    );

    let mut missing = String::new();
    append_probe_cancellation(&mut missing, "/definitely/missing-scancel", "78");
    assert!(
        missing.ends_with("cancel it manually with `scancel 78`"),
        "{missing}"
    );

    let succeeding = tmpdir.path().join("scancel-ok");
    write_fake_binary(&succeeding, "#!/bin/bash\nexit 0\n");
    let mut cancelled = String::new();
    append_probe_cancellation(&mut cancelled, succeeding.to_str().expect("path"), "79");
    assert_eq!(cancelled, "; canceled submitted job 79");
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_preserves_compute_report_and_evidence_on_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache"),
    };
    let sbatch = tmpdir.path().join("sbatch-compute-fail");
    write_fake_binary(
        &sbatch,
        r#"#!/bin/bash
set -euo pipefail
script_path="${@: -1}"
rm -f "$(dirname "$script_path")/login-sentinel"
export SLURM_JOB_ID=777
bash "$script_path" >/dev/null 2>&1 &
echo "777;test-cluster"
"#,
    );

    let err = run_shared_fs_probe(
        &target,
        sbatch.to_str().expect("path"),
        "scancel",
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("compute-side probe failure must be reported");

    assert_eq!(err.submitted_job_id.as_deref(), Some("777"));
    assert!(
        err.message
            .contains("login sentinel is not visible on the compute node"),
        "missing compute diagnostic: {}",
        err.message
    );
    assert!(
        err.message.contains("probe files left at"),
        "missing evidence: {}",
        err.message
    );
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_deadline_cancels_published_job_and_kills_submit_descendants() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache"),
    };
    let sbatch = tmpdir.path().join("sbatch-hang");
    let scancel = tmpdir.path().join("scancel");
    let scancel_log = tmpdir.path().join("scancel.log");
    let descendant_heartbeat = tmpdir.path().join("descendant-heartbeat");
    write_fake_binary(
        &sbatch,
        &format!(
            "#!/bin/bash\nset -euo pipefail\n(while true; do printf x >> {heartbeat}; sleep 0.05; done) &\nwhile [[ ! -s {heartbeat} ]]; do sleep 0.01; done\necho '999;test-cluster'\nsleep 30\n",
            heartbeat = crate::shell_quote::quote(&descendant_heartbeat.display().to_string())
        ),
    );
    write_fake_binary(
        &scancel,
        &format!(
            "#!/bin/bash\nprintf '%s\\n' \"$*\" > {}\n",
            crate::shell_quote::quote(&scancel_log.display().to_string())
        ),
    );

    const FAST_HANG_TIMEOUT: Duration = Duration::from_millis(1500);
    let started = std::time::Instant::now();
    let err = run_shared_fs_probe(
        &target,
        sbatch.to_str().expect("path"),
        scancel.to_str().expect("path"),
        FAST_HANG_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("hung scheduler probe must time out");
    let elapsed = started.elapsed();

    assert!(
        elapsed < FAST_HANG_TIMEOUT + FS_PROBE_CANCEL_TIMEOUT + Duration::from_secs(2),
        "probe ignored its client deadline and ran for {elapsed:?}"
    );
    assert_eq!(err.submitted_job_id.as_deref(), Some("999"));
    assert!(
        err.message.contains("timed out"),
        "unexpected error: {}",
        err.message
    );
    assert_eq!(
        fs::read_to_string(&scancel_log).unwrap_or_else(|read_err| panic!(
            "scancel invocation missing ({read_err}); {}",
            err.message
        )),
        "999\n",
        "the accepted allocation must be canceled by its parsed job ID"
    );
    let heartbeat_before = fs::metadata(&descendant_heartbeat)
        .expect("descendant heartbeat")
        .len();
    std::thread::sleep(Duration::from_millis(300));
    let heartbeat_after = fs::metadata(&descendant_heartbeat)
        .expect("descendant heartbeat after cleanup")
        .len();
    assert_eq!(
        heartbeat_after, heartbeat_before,
        "the timed-out sbatch process group left a heartbeat descendant alive"
    );
    assert!(
        err.message.contains("probe files left at"),
        "missing evidence path: {}",
        err.message
    );
    assert!(
        fs::read_dir(&target.path)
            .expect("probe target")
            .filter_map(Result::ok)
            .any(|entry| entry
                .file_name()
                .to_string_lossy()
                .starts_with(".hpc-compose-fs-probe-")),
        "timed-out probe should retain its evidence directory"
    );
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_cancels_published_job_after_submit_output_limit() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache"),
    };
    let sbatch = tmpdir.path().join("sbatch-verbose");
    let scancel = tmpdir.path().join("scancel");
    let scancel_log = tmpdir.path().join("scancel.log");
    write_fake_binary(
        &sbatch,
        "#!/bin/bash\nset -euo pipefail\nprintf '999;test-cluster\\n'\nhead -c 1048576 /dev/zero\n",
    );
    write_fake_binary(
        &scancel,
        &format!(
            "#!/bin/bash\nprintf '%s\\n' \"$*\" > {}\n",
            crate::shell_quote::quote(&scancel_log.display().to_string())
        ),
    );

    let err = run_shared_fs_probe(
        &target,
        sbatch.to_str().expect("path"),
        scancel.to_str().expect("path"),
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("oversized submit output must fail safely");

    assert_eq!(err.submitted_job_id.as_deref(), Some("999"));
    assert!(
        err.message.contains("capture limit"),
        "unexpected error: {}",
        err.message
    );
    assert_eq!(
        fs::read_to_string(scancel_log).expect("scancel invocation"),
        "999\n",
        "accepted probe allocation must be canceled even when submit output is oversized"
    );
}

#[test]
fn parse_shared_fs_probe_result_reports_status_and_headroom() {
    let outcome =
        parse_shared_fs_probe_result("status=ok\navailable_kb=2048\n").expect("ok result");
    assert_eq!(outcome.available_bytes, Some(2 * 1024 * 1024));

    let err = parse_shared_fs_probe_result("status=error\nmessage=not visible\n")
        .expect_err("error result");
    assert_eq!(err, "not visible");
}

#[test]
fn filesystem_probe_timeout_parsers_require_bounded_nonzero_values() {
    assert_eq!(
        parse_fs_probe_timeout_ms("250"),
        Some(Duration::from_millis(250))
    );
    assert_eq!(parse_fs_probe_timeout_ms("0"), None);
    assert_eq!(parse_fs_probe_timeout_ms("not-a-number"), None);
    assert_eq!(
        parse_fs_probe_timeout_ms(&(MAX_FS_PROBE_TIMEOUT.as_millis() + 1).to_string()),
        None
    );
}

#[test]
fn parsable_sbatch_output_accepts_job_id_and_optional_cluster_only() {
    assert_eq!(parse_sbatch_job_id(b"12345\n"), Some("12345".into()));
    assert_eq!(parse_sbatch_job_id(b"12345;site-a\n"), Some("12345".into()));
    assert_eq!(parse_sbatch_job_id(b"Submitted batch job 12345\n"), None);
    assert_eq!(parse_sbatch_job_id(b"--other-option\n"), None);
}

#[test]
fn fs_probe_timeout_from_env_parses_valid_and_falls_back_on_invalid_values() {
    struct EnvRestore(Option<std::ffi::OsString>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match self.0.take() {
                    Some(val) => env::set_var(FS_PROBE_TIMEOUT_ENV, val),
                    None => env::remove_var(FS_PROBE_TIMEOUT_ENV),
                }
            }
        }
    }

    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = EnvRestore(env::var_os(FS_PROBE_TIMEOUT_ENV));

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::remove_var(FS_PROBE_TIMEOUT_ENV);
    }
    assert_eq!(fs_probe_timeout_from_env(), DEFAULT_FS_PROBE_TIMEOUT);

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var(FS_PROBE_TIMEOUT_ENV, " 450 ");
    }
    assert_eq!(fs_probe_timeout_from_env(), Duration::from_millis(450));

    for invalid in ["0", "abc", "-5"] {
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::set_var(FS_PROBE_TIMEOUT_ENV, invalid);
        }
        assert_eq!(
            fs_probe_timeout_from_env(),
            DEFAULT_FS_PROBE_TIMEOUT,
            "invalid env value {invalid:?} should fall back to default"
        );
    }
}

#[test]
fn shared_fs_probe_targets_include_distinct_runtime_resume_and_skip_node_local_scratch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    let runtime_root = tmpdir.path().join("runtime");
    let resume_dir = tmpdir.path().join("resume");
    let local_scratch = tmpdir.path().join("local-scratch");
    plan.slurm.runtime_root = Some(runtime_root.display().to_string());
    plan.slurm.resume = Some(ResumeConfig {
        path: resume_dir.display().to_string(),
    });
    plan.slurm.scratch = Some(ScratchConfig {
        scope: ScratchScope::NodeLocal,
        base: local_scratch.display().to_string(),
        mount: "/scratch".to_string(),
        cleanup: Default::default(),
    });

    let targets = shared_fs_probe_targets(&plan);
    assert_eq!(targets.len(), 3);
    assert_eq!(targets[0].label, "cache directory");
    assert_eq!(targets[1].label, "runtime root");
    assert_eq!(targets[1].path, runtime_root);
    assert_eq!(targets[2].label, "resume directory");
    assert_eq!(targets[2].path, resume_dir);
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_invokes_reporter_callbacks_and_noop_reporter() {
    use std::sync::{Arc, Mutex};

    let noop = NoopFsProbeReporter;
    noop.probe_started(1, 2, "cache directory", Path::new("/shared/cache"));
    noop.probe_submitted("1");
    noop.probe_waiting();

    #[derive(Default)]
    struct RecordingReporter {
        submitted: Mutex<Vec<String>>,
        waiting: Mutex<usize>,
    }
    impl FsProbeReporter for RecordingReporter {
        fn probe_submitted(&self, job_id: &str) {
            self.submitted
                .lock()
                .expect("lock")
                .push(job_id.to_string());
        }
        fn probe_waiting(&self) {
            *self.waiting.lock().expect("lock") += 1;
        }
    }

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache"),
    };
    let sbatch = tmpdir.path().join("sbatch-delayed");
    write_fake_binary(
        &sbatch,
        r#"#!/bin/bash
set -euo pipefail
script_path="${@: -1}"
export SLURM_JOB_ID=888
(sleep 0.12; bash "$script_path") </dev/null >/dev/null 2>&1 &
echo "888;test-cluster"
"#,
    );

    let reporter = Arc::new(RecordingReporter::default());
    let outcome = run_shared_fs_probe(
        &target,
        sbatch.to_str().expect("path"),
        "scancel",
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        reporter.as_ref(),
    )
    .expect("delayed probe should pass");
    assert!(outcome.available_bytes.is_some());
    assert_eq!(*reporter.submitted.lock().expect("lock"), vec!["888"]);
    assert!(*reporter.waiting.lock().expect("lock") >= 1);
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_errors_on_unwritable_parent_timeout_overflow_and_exhausted_deadline() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let blocking_file = tmpdir.path().join("blocking-file");
    fs::write(&blocking_file, "x").expect("write file");

    let blocked_target = SharedFsProbeTarget {
        label: "cache directory",
        path: blocking_file.join("cache"),
    };
    let err = run_shared_fs_probe(
        &blocked_target,
        "sbatch",
        "scancel",
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("parent under regular file must fail");
    assert_eq!(err.submitted_job_id, None);
    assert!(
        err.message
            .contains("failed to create probe parent directory"),
        "{}",
        err.message
    );

    // SAFETY: `geteuid()` has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        let ro_dir = tmpdir.path().join("readonly-target");
        fs::create_dir_all(&ro_dir).expect("mkdir ro");
        fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o555)).expect("chmod ro");
        let ro_target = SharedFsProbeTarget {
            label: "cache directory",
            path: ro_dir.clone(),
        };
        let ro_err = run_shared_fs_probe(
            &ro_target,
            "sbatch",
            "scancel",
            PROBE_TEST_TIMEOUT,
            &SharedFsProbeSlurmArgs::default(),
            &NoopFsProbeReporter,
        )
        .expect_err("read-only target dir must fail");
        fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o755)).expect("restore perms");
        assert_eq!(ro_err.submitted_job_id, None);
        assert!(
            ro_err.message.contains("failed to create probe directory"),
            "{}",
            ro_err.message
        );
    }

    let overflow_target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("overflow-cache"),
    };
    let overflow_err = run_shared_fs_probe(
        &overflow_target,
        "sbatch",
        "scancel",
        Duration::MAX,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("Duration::MAX must overflow deadline");
    assert_eq!(overflow_err.submitted_job_id, None);
    assert!(
        overflow_err
            .message
            .contains("shared filesystem probe timeout is too large"),
        "{}",
        overflow_err.message
    );

    let past_deadline = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .unwrap_or_else(Instant::now);
    let submit_err = submit_shared_fs_probe(
        "sbatch",
        Path::new("/tmp/probe.sbatch"),
        &SharedFsProbeSlurmArgs::default(),
        past_deadline,
        Duration::from_secs(5),
    )
    .expect_err("exhausted deadline must fail before spawning sbatch");
    assert_eq!(submit_err.submitted_job_id, None);
    assert!(
        submit_err
            .detail
            .contains("shared filesystem sbatch probe timed out"),
        "{}",
        submit_err.detail
    );
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_handles_sbatch_nonzero_with_probe_message_and_non_numeric_stdout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let scancel = tmpdir.path().join("scancel");
    let scancel_log = tmpdir.path().join("scancel.log");
    write_fake_binary(
        &scancel,
        &format!(
            "#!/bin/bash\nprintf '%s\\n' \"$*\" > {}\n",
            crate::shell_quote::quote(&scancel_log.display().to_string())
        ),
    );

    // Non-zero sbatch that still printed a job ID, emitted stderr, and wrote
    // a failed `result.env` surfaces every diagnostic and cancels the job.
    let sbatch_nonzero = tmpdir.path().join("sbatch-nonzero");
    write_fake_binary(
        &sbatch_nonzero,
        r#"#!/bin/bash
set -euo pipefail
script_path="${@: -1}"
probe_root="$(dirname "$script_path")"
printf 'status=error\nmessage=compute disk full\n' > "$probe_root/result.env"
echo "4242;cluster"
echo "quota exceeded" >&2
exit 1
"#,
    );
    let target = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache-nonzero"),
    };
    let err = run_shared_fs_probe(
        &target,
        sbatch_nonzero.to_str().expect("path"),
        scancel.to_str().expect("path"),
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("nonzero sbatch must fail");
    assert_eq!(err.submitted_job_id.as_deref(), Some("4242"));
    assert!(
        err.message.contains("sbatch --parsable exited with"),
        "{}",
        err.message
    );
    assert!(err.message.contains("quota exceeded"), "{}", err.message);
    assert!(
        err.message.contains("canceled submitted job 4242"),
        "{}",
        err.message
    );
    assert!(
        err.message.contains("probe reported: compute disk full"),
        "{}",
        err.message
    );
    assert_eq!(fs::read_to_string(&scancel_log).expect("log"), "4242\n");

    // Zero exit with non-numeric stdout fails clearly.
    let sbatch_bad_stdout = tmpdir.path().join("sbatch-bad-stdout");
    write_fake_binary(
        &sbatch_bad_stdout,
        "#!/bin/bash\necho 'Submitted batch job 123'\nexit 0\n",
    );
    let target_bad = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache-bad-stdout"),
    };
    let bad_err = run_shared_fs_probe(
        &target_bad,
        sbatch_bad_stdout.to_str().expect("path"),
        scancel.to_str().expect("path"),
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("non-numeric sbatch stdout must fail");
    assert_eq!(bad_err.submitted_job_id, None);
    assert!(
        bad_err
            .message
            .contains("did not publish a numeric job ID: stdout: Submitted batch job 123"),
        "{}",
        bad_err.message
    );

    // Timed-out sbatch that wrote stderr includes stderr in the error detail.
    let sbatch_stderr_timeout = tmpdir.path().join("sbatch-stderr-timeout");
    write_fake_binary(
        &sbatch_stderr_timeout,
        "#!/bin/sh\necho 'controller busy' >&2\nsleep 10\n",
    );
    let target_to = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache-stderr-timeout"),
    };
    let to_err = run_shared_fs_probe(
        &target_to,
        sbatch_stderr_timeout.to_str().expect("path"),
        scancel.to_str().expect("path"),
        Duration::from_millis(1200),
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("timed-out sbatch must fail");
    assert!(
        to_err.message.contains("stderr: controller busy"),
        "{}",
        to_err.message
    );
}

#[cfg(unix)]
#[test]
fn shared_fs_probe_aborts_on_interrupt_and_validates_result_and_compute_sentinel() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let scancel = tmpdir.path().join("scancel");
    write_fake_binary(&scancel, "#!/bin/bash\nexit 0\n");

    // 1. Interruption while waiting for `result.env` cancels the job cleanly.
    let sbatch_no_result = tmpdir.path().join("sbatch-no-result");
    write_fake_binary(&sbatch_no_result, "#!/bin/bash\necho '600;cluster'\n");
    let target_int = SharedFsProbeTarget {
        label: "cache directory",
        path: tmpdir.path().join("cache-interrupt"),
    };
    let int_err = {
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        run_shared_fs_probe(
            &target_int,
            sbatch_no_result.to_str().expect("path"),
            scancel.to_str().expect("path"),
            PROBE_TEST_TIMEOUT,
            &SharedFsProbeSlurmArgs::default(),
            &NoopFsProbeReporter,
        )
        .expect_err("interrupted wait must fail")
    };
    assert_eq!(int_err.submitted_job_id.as_deref(), Some("600"));
    assert!(
        int_err
            .message
            .contains("interrupted while waiting for probe job 600"),
        "{}",
        int_err.message
    );
    assert!(
        int_err.message.contains("canceled submitted job 600"),
        "{}",
        int_err.message
    );

    // 2. Unreadable `result.env` (directory) fails with read error.
    let sbatch_dir_result = tmpdir.path().join("sbatch-dir-result");
    write_fake_binary(
        &sbatch_dir_result,
        r#"#!/bin/bash
set -euo pipefail
probe_root="$(dirname "${@: -1}")"
mkdir -p "$probe_root/result.env"
echo "601;cluster"
"#,
    );
    let err_read = run_shared_fs_probe(
        &SharedFsProbeTarget {
            label: "cache directory",
            path: tmpdir.path().join("cache-dir-result"),
        },
        sbatch_dir_result.to_str().expect("path"),
        scancel.to_str().expect("path"),
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("directory result.env must fail");
    assert_eq!(err_read.submitted_job_id.as_deref(), Some("601"));
    assert!(
        err_read.message.contains("failed to read probe result"),
        "{}",
        err_read.message
    );

    // 3. `status=ok` without `compute-sentinel` fails with missing sentinel error.
    let sbatch_no_sentinel = tmpdir.path().join("sbatch-no-sentinel");
    write_fake_binary(
        &sbatch_no_sentinel,
        r#"#!/bin/bash
set -euo pipefail
probe_root="$(dirname "${@: -1}")"
printf 'status=ok\navailable_kb=1024\n' > "$probe_root/result.env"
echo "602;cluster"
"#,
    );
    let err_missing = run_shared_fs_probe(
        &SharedFsProbeTarget {
            label: "cache directory",
            path: tmpdir.path().join("cache-no-sentinel"),
        },
        sbatch_no_sentinel.to_str().expect("path"),
        scancel.to_str().expect("path"),
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("missing compute sentinel must fail");
    assert_eq!(err_missing.submitted_job_id.as_deref(), Some("602"));
    assert!(
        err_missing
            .message
            .contains("login node could not read compute sentinel"),
        "{}",
        err_missing.message
    );

    // 4. `status=ok` with malformed `compute-sentinel` payload fails cleanly.
    let sbatch_bad_sentinel = tmpdir.path().join("sbatch-bad-sentinel");
    write_fake_binary(
        &sbatch_bad_sentinel,
        r#"#!/bin/bash
set -euo pipefail
probe_root="$(dirname "${@: -1}")"
printf 'bogus-payload\n' > "$probe_root/compute-sentinel"
printf 'status=ok\navailable_kb=1024\n' > "$probe_root/result.env"
echo "603;cluster"
"#,
    );
    let err_bad = run_shared_fs_probe(
        &SharedFsProbeTarget {
            label: "cache directory",
            path: tmpdir.path().join("cache-bad-sentinel"),
        },
        sbatch_bad_sentinel.to_str().expect("path"),
        scancel.to_str().expect("path"),
        PROBE_TEST_TIMEOUT,
        &SharedFsProbeSlurmArgs::default(),
        &NoopFsProbeReporter,
    )
    .expect_err("unexpected compute sentinel contents must fail");
    assert_eq!(err_bad.submitted_job_id.as_deref(), Some("603"));
    assert!(
        err_bad
            .message
            .contains("compute sentinel had unexpected contents"),
        "{}",
        err_bad.message
    );
}

#[test]
fn parse_shared_fs_probe_result_covers_malformed_lines_unknown_keys_and_status_variants() {
    let ok_empty_kb = parse_shared_fs_probe_result(
        "malformed-line\nunknown_key=ignored\nstatus=ok\navailable_kb=\n",
    )
    .expect("ok without available_kb");
    assert_eq!(ok_empty_kb.available_bytes, None);

    let ok_overflow =
        parse_shared_fs_probe_result(&format!("status=ok\navailable_kb={}\n", u64::MAX))
            .expect("overflowing kb yields None bytes");
    assert_eq!(ok_overflow.available_bytes, None);

    assert_eq!(
        parse_shared_fs_probe_result("status=error\n").expect_err("error without message"),
        "probe reported an unknown error"
    );
    assert_eq!(
        parse_shared_fs_probe_result("status=pending\n").expect_err("unexpected status"),
        "probe reported unexpected status 'pending'"
    );
    assert_eq!(
        parse_shared_fs_probe_result("available_kb=1024\n").expect_err("missing status"),
        "probe result did not include a status"
    );
}
