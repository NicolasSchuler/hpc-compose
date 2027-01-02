use std::fs;

use crate::job::model::SchedulerSource;

use super::super::array::{parse_sacct_array_tasks_output, parse_squeue_array_tasks_output};
use super::super::probes::{
    QueueDiagnosticsProbe, QueueProbeResult, assemble_status_components, parse_sacct_batch_output,
    parse_sacct_queue_diagnostics_output, parse_squeue_batch_output,
    parse_squeue_queue_diagnostics_output, probe_sacct_queue_diagnostics_result,
    probe_squeue_queue_diagnostics_result,
};
use super::super::state::attributed_state_field;
use super::super::*;
use super::*;

#[cfg(unix)]
#[test]
fn queue_probe_reads_the_start_time_in_utc_whatever_the_login_host_zone() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Answers in UTC only when the zone and format are pinned; otherwise it
    // prints the same instant the way a login host at UTC+14 would.
    let squeue = write_fake_script(
        tmpdir.path(),
        "squeue",
        r#"#!/bin/sh
if [ "$TZ" = "UTC" ] && [ "$SLURM_TIME_FORMAT" = "%Y-%m-%dT%H:%M:%SZ" ]; then
  echo 'RUNNING|None|2026-04-10T12:00:00Z'
else
  echo 'RUNNING|None|2026-04-11T02:00:00'
fi
"#,
    );
    let sacct = write_fake_script(tmpdir.path(), "sacct", "#!/bin/sh\nexit 0\n");
    let options = SchedulerOptions {
        squeue_bin: squeue.to_string_lossy().to_string(),
        sacct_bin: sacct.to_string_lossy().to_string(),
    };

    let (status, diagnostics) = probe_scheduler_status_with_queue_diagnostics("100", &options);
    assert_eq!(status.state, "RUNNING");
    let started_at = resolve_job_start_unix(diagnostics.as_ref(), None)
        .expect("the scheduler start time parses");
    // 2026-04-10T12:00:00Z
    assert_eq!(started_at, 1_775_822_400);

    let record = walltime_record(Some(RequestedWalltime {
        original: "01:00:00".into(),
        seconds: 3_600,
    }));
    let progress = walltime_progress(
        &record,
        &status,
        diagnostics.as_ref(),
        None,
        started_at + 333,
    )
    .expect("walltime progress for the running job");
    assert_eq!(progress.elapsed_seconds, 333);
}

#[cfg(unix)]
#[test]
fn probe_scheduler_status_many_batches_and_maps_states() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // squeue emits one `%i|%T|%r|%S` row per requested id (skipping the
    // ones it does not know), recording its argv so we can assert a single
    // comma-joined invocation.
    let squeue_log = tmpdir.path().join("squeue.argv");
    let squeue = write_fake_script(
        tmpdir.path(),
        "squeue",
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "-j" ]]; then job="$arg"; fi
  prev="$arg"
done
IFS=',' read -ra ids <<< "$job"
for id in "${{ids[@]}}"; do
  case "$id" in
    100) echo "100|RUNNING|N/A|N/A" ;;
    101) echo "101|PENDING|Resources|N/A" ;;
  esac
done
"#,
            squeue_log.display()
        ),
    );
    // sacct records any invocation and resolves only the terminal id (102).
    let sacct_log = tmpdir.path().join("sacct.argv");
    let sacct = write_fake_script(
        tmpdir.path(),
        "sacct",
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "-j" ]]; then job="$arg"; fi
  prev="$arg"
done
IFS=',' read -ra ids <<< "$job"
for id in "${{ids[@]}}"; do
  case "$id" in
    102) echo "102|COMPLETED|2026-01-01T00:00:00|2026-01-01T00:01:00|None" ;;
  esac
done
"#,
            sacct_log.display()
        ),
    );

    let options = SchedulerOptions {
        squeue_bin: squeue.to_string_lossy().to_string(),
        sacct_bin: sacct.to_string_lossy().to_string(),
    };
    let result = probe_scheduler_status_many(&["100", "101", "102", "103"], &options);
    assert_eq!(result["100"].0.state, "RUNNING");
    assert_eq!(result["100"].0.source, SchedulerSource::Squeue);
    assert_eq!(result["101"].0.state, "PENDING");
    assert_eq!(result["102"].0.state, "COMPLETED");
    assert_eq!(result["102"].0.source, SchedulerSource::Sacct);
    // 103 is absent from both probes -> shared "unavailable" status.
    assert_eq!(result["103"].0.state, "unknown");
    assert_eq!(result["103"].0.source, SchedulerSource::LocalOnly);

    // squeue ran exactly once with a comma-joined `-j` list of every id.
    let squeue_calls = fs::read_to_string(&squeue_log).expect("squeue log");
    assert_eq!(squeue_calls.lines().count(), 1);
    assert!(squeue_calls.contains("100,101,102,103"));
    // sacct ran exactly once, only for the ids squeue left unresolved
    // (the two live states are gated out).
    let sacct_calls = fs::read_to_string(&sacct_log).expect("sacct log");
    assert_eq!(sacct_calls.lines().count(), 1);
    assert!(sacct_calls.contains("102,103"));
    assert!(!sacct_calls.contains("-j 100"));
}

#[cfg(unix)]
#[test]
fn probe_scheduler_status_skips_sacct_for_live_squeue_state() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let squeue = write_fake_probe(tmpdir.path(), "squeue", "RUNNING|N/A|N/A");
    let sacct_log = tmpdir.path().join("sacct.argv");
    let sacct = write_fake_script(
        tmpdir.path(),
        "sacct",
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\necho 'RUNNING|2026-01-01T00:00:00|2026-01-01T00:01:00|None'\n",
            sacct_log.display()
        ),
    );
    let options = SchedulerOptions {
        squeue_bin: squeue.to_string_lossy().to_string(),
        sacct_bin: sacct.to_string_lossy().to_string(),
    };

    // State-only probe: squeue already reports RUNNING, so sacct is skipped.
    let status = probe_scheduler_status("100", &options);
    assert_eq!(status.state, "RUNNING");
    assert_eq!(status.source, SchedulerSource::Squeue);
    assert!(
        !sacct_log.exists(),
        "sacct must not run when squeue reports a live state for a state-only probe"
    );

    // The status/watch path keeps probing sacct so eligible-time diagnostics
    // survive for live jobs.
    let (with_diag, diagnostics) = probe_scheduler_status_with_queue_diagnostics("100", &options);
    assert_eq!(with_diag.state, "RUNNING");
    assert!(sacct_log.exists(), "status path must still probe sacct");
    assert_eq!(
        diagnostics.and_then(|queue| queue.eligible_time).as_deref(),
        Some("2026-01-01T00:00:00")
    );
}

#[cfg(unix)]
#[test]
fn scheduler_probe_parses_fake_squeue_and_sacct_diagnostics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let squeue = write_fake_probe(
        tmpdir.path(),
        "squeue",
        "PENDING|Resources|2026-04-10T12:00:00",
    );
    let sacct = write_fake_probe(
        tmpdir.path(),
        "sacct",
        "PENDING|2026-04-10T11:55:00|2026-04-10T12:05:00|Priority",
    );

    let QueueProbeResult::Probe(Some(squeue_probe)) =
        probe_squeue_queue_diagnostics_result("12345", squeue.to_str().expect("squeue path"))
    else {
        panic!("expected squeue probe");
    };
    assert_eq!(squeue_probe.state.as_deref(), Some("PENDING"));
    assert_eq!(squeue_probe.pending_reason.as_deref(), Some("Resources"));
    assert_eq!(
        squeue_probe.start_time.as_deref(),
        Some("2026-04-10T12:00:00")
    );

    let QueueProbeResult::Probe(Some(sacct_probe)) =
        probe_sacct_queue_diagnostics_result("12345", sacct.to_str().expect("sacct path"))
    else {
        panic!("expected sacct probe");
    };
    assert_eq!(sacct_probe.state.as_deref(), Some("PENDING"));
    assert_eq!(sacct_probe.pending_reason.as_deref(), Some("Priority"));
    assert_eq!(
        sacct_probe.eligible_time.as_deref(),
        Some("2026-04-10T11:55:00")
    );

    let (status, diagnostics) = probe_scheduler_status_with_queue_diagnostics(
        "12345",
        &SchedulerOptions {
            squeue_bin: squeue.to_string_lossy().to_string(),
            sacct_bin: sacct.to_string_lossy().to_string(),
        },
    );
    assert_eq!(status.source, SchedulerSource::Squeue);
    assert_eq!(status.state, "PENDING");
    let diagnostics = diagnostics.expect("diagnostics");
    assert_eq!(diagnostics.pending_reason.as_deref(), Some("Resources"));
    assert_eq!(
        diagnostics.eligible_time.as_deref(),
        Some("2026-04-10T11:55:00")
    );
    assert_eq!(
        diagnostics.start_time.as_deref(),
        Some("2026-04-10T12:00:00")
    );
}

#[test]
fn sacct_cancel_attribution_survives_into_the_scheduler_status() {
    assert_eq!(
        attributed_state_field(" CANCELLED by 43 ").as_deref(),
        Some("CANCELLED by 43")
    );
    assert_eq!(attributed_state_field("CANCELLED+"), None);
    assert_eq!(attributed_state_field("COMPLETED"), None);

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let sacct = write_fake_probe(
        tmpdir.path(),
        "sacct",
        "CANCELLED by 43|Unknown|Unknown|None",
    );
    let QueueProbeResult::Probe(Some(sacct_probe)) =
        probe_sacct_queue_diagnostics_result("12345", sacct.to_str().expect("sacct path"))
    else {
        panic!("expected sacct probe");
    };
    assert_eq!(sacct_probe.state.as_deref(), Some("CANCELLED"));
    assert_eq!(
        sacct_probe.attributed_state.as_deref(),
        Some("CANCELLED by 43")
    );

    // sacct alone.
    let (status, _) = assemble_status_components(None, Some(&sacct_probe), &[]);
    assert_eq!(status.state, "CANCELLED");
    assert_eq!(status.attributed_state(), "CANCELLED by 43");

    // squeue still lists the job as CANCELLED (no attribution in `%T`);
    // sacct's attribution for the same state is kept.
    let squeue_probe = QueueDiagnosticsProbe {
        state: Some("CANCELLED".into()),
        ..QueueDiagnosticsProbe::default()
    };
    let (status, _) = assemble_status_components(Some(&squeue_probe), Some(&sacct_probe), &[]);
    assert_eq!(status.source, SchedulerSource::Squeue);
    assert_eq!(status.attributed_state(), "CANCELLED by 43");

    // A different state never borrows the attribution.
    let running = QueueDiagnosticsProbe {
        state: Some("RUNNING".into()),
        ..QueueDiagnosticsProbe::default()
    };
    let (status, _) = assemble_status_components(Some(&running), Some(&sacct_probe), &[]);
    assert_eq!(status.attributed_state(), "RUNNING");
    assert!(status.detail.is_none());
}

#[cfg(unix)]
#[test]
fn watch_scheduler_probe_caches_eligible_time_and_skips_sacct_while_live() {
    let tmp = tempfile::tempdir().expect("tmp");
    let squeue_calls = tmp.path().join("squeue.calls");
    let sacct_calls = tmp.path().join("sacct.calls");
    let squeue_state = tmp.path().join("squeue.state");

    fs::write(&squeue_state, "RUNNING|None|2026-12-06T10:01:00\n").expect("state");
    let squeue = write_fake_script(
        tmp.path(),
        "squeue",
        &format!(
            "#!/bin/sh\necho call >> '{}'\ncat '{}'\n",
            squeue_calls.display(),
            squeue_state.display()
        ),
    );
    let sacct = write_fake_script(
        tmp.path(),
        "sacct",
        &format!(
            "#!/bin/sh\necho call >> '{}'\nif [ -s '{}' ]; then\n  echo 'RUNNING|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nelse\n  echo 'COMPLETED|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nfi\n",
            sacct_calls.display(),
            squeue_state.display()
        ),
    );

    let options = SchedulerOptions {
        squeue_bin: squeue.display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };
    let mut probe = WatchSchedulerProbe::new();

    // First live tick probes sacct once to cache eligible_time.
    let (st1, diag1) = probe.probe("555", &options);
    assert_eq!(st1.state, "RUNNING");
    assert_eq!(st1.source, SchedulerSource::Squeue);
    assert_eq!(
        diag1.as_ref().and_then(|d| d.eligible_time.as_deref()),
        Some("2026-12-06T10:00:00")
    );

    // Subsequent live ticks skip sacct entirely and still surface cached eligible_time.
    for _ in 0..3 {
        let (st, diag) = probe.probe("555", &options);
        assert_eq!(st.state, "RUNNING");
        assert_eq!(
            diag.as_ref().and_then(|d| d.eligible_time.as_deref()),
            Some("2026-12-06T10:00:00")
        );
    }
    assert_eq!(
        fs::read_to_string(&squeue_calls)
            .expect("squeue calls")
            .lines()
            .count(),
        4
    );
    assert_eq!(
        fs::read_to_string(&sacct_calls)
            .expect("sacct calls")
            .lines()
            .count(),
        1,
        "sacct must be probed at most once while squeue keeps reporting a live job"
    );

    // Once squeue no longer lists the job, WatchSchedulerProbe consults sacct for final state.
    fs::write(&squeue_state, "").expect("clear squeue");
    let (final_st, _) = probe.probe("555", &options);
    assert_eq!(final_st.state, "COMPLETED");
    assert!(final_st.terminal);
    assert_eq!(final_st.source, SchedulerSource::Sacct);
    assert_eq!(
        fs::read_to_string(&sacct_calls)
            .expect("sacct calls")
            .lines()
            .count(),
        2
    );
}

#[cfg(unix)]
#[test]
fn batched_scheduler_probes_aggregate_array_task_rows_under_parent_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let sacct_log = tmpdir.path().join("sacct.argv");
    let squeue = write_fake_script(
        tmpdir.path(),
        "squeue",
        r#"#!/bin/bash
printf '123_1|RUNNING|N/A|N/A\n'
printf '123_[2-4]|PENDING|Resources|2026-04-10T12:00:00\n'
printf '124_[0-3]|PENDING|Priority|2026-04-10T13:00:00\n'
"#,
    );
    let sacct = write_fake_script(
        tmpdir.path(),
        "sacct",
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$*" >> '{}'
printf '125_0|COMPLETED|2026-04-10T10:00:00|2026-04-10T10:01:00|None\n'
printf '125_1|FAILED|2026-04-10T10:00:00|2026-04-10T10:02:00|None\n'
printf '126_0|COMPLETED|2026-04-10T10:00:00|2026-04-10T10:01:00|None\n'
printf '126_1|COMPLETED|2026-04-10T10:00:00|2026-04-10T10:01:00|None\n'
"#,
            sacct_log.display()
        ),
    );
    let options = SchedulerOptions {
        squeue_bin: squeue.display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };

    let result = probe_scheduler_status_many(&["123", "124", "125", "126"], &options);
    assert_eq!(result["123"].0.state, "RUNNING");
    assert_eq!(result["123"].0.source, SchedulerSource::Squeue);
    assert_eq!(result["124"].0.state, "PENDING");
    assert_eq!(
        result["124"]
            .1
            .as_ref()
            .and_then(|d| d.pending_reason.as_deref()),
        Some("Priority")
    );
    assert_eq!(result["125"].0.state, "FAILED");
    assert!(result["125"].0.failed);
    assert_eq!(result["125"].0.source, SchedulerSource::Sacct);
    assert_eq!(result["126"].0.state, "COMPLETED");
    assert!(!result["126"].0.failed);
    assert_eq!(result["126"].0.source, SchedulerSource::Sacct);

    let sacct_calls = fs::read_to_string(&sacct_log).expect("sacct log");
    assert!(
        !sacct_calls.contains("123") && !sacct_calls.contains("124"),
        "live array parents resolved by squeue should skip sacct: {sacct_calls}"
    );
}

#[test]
fn queue_wait_prober_reuses_cached_eligible_time_when_subsequent_probe_has_no_diagnostics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let counter = tmpdir.path().join("squeue-count");
    let squeue = write_fake_script(
        tmpdir.path(),
        "squeue-flip",
        &format!(
            "#!/bin/sh\nif [ ! -f '{c}' ]; then\n  touch '{c}'\n  printf 'PENDING|Priority|2026-01-01T00:05:00\\n'\nelse\n  printf 'RUNNING|None|N/A\\n'\nfi\n",
            c = counter.display()
        ),
    );
    let sacct = write_fake_script(
        tmpdir.path(),
        "sacct-elig",
        "#!/bin/sh\nprintf 'PENDING|2026-01-01T00:01:00|Unknown|Priority\\n'\n",
    );
    let opts = SchedulerOptions {
        squeue_bin: squeue.display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };
    let mut prober = WatchSchedulerProbe::new();
    let (s1, d1) = prober.probe("42", &opts);
    assert_eq!(s1.state, "PENDING");
    assert_eq!(
        d1.as_ref().and_then(|d| d.eligible_time.as_deref()),
        Some("2026-01-01T00:01:00")
    );
    // Second probe sees RUNNING with no diagnostics from squeue; cached eligible_time is injected.
    let (s2, d2) = prober.probe("42", &opts);
    assert_eq!(s2.state, "RUNNING");
    assert_eq!(
        d2.as_ref().and_then(|d| d.eligible_time.as_deref()),
        Some("2026-01-01T00:01:00")
    );
}

#[test]
fn pure_squeue_and_sacct_table_parsers_decode_single_array_and_batch_outputs() {
    let sq = parse_squeue_queue_diagnostics_output("\nPENDING|Resources|2026-01-02T03:04:05\n")
        .expect("squeue row");
    assert_eq!(sq.state.as_deref(), Some("PENDING"));
    assert_eq!(sq.pending_reason.as_deref(), Some("Resources"));
    assert_eq!(sq.start_time.as_deref(), Some("2026-01-02T03:04:05"));
    assert!(parse_squeue_queue_diagnostics_output("   \n").is_none());

    let sa = parse_sacct_queue_diagnostics_output(
        "CANCELLED by 42|2026-01-02T03:00:00|2026-01-02T03:05:00|None\n",
    )
    .expect("sacct row");
    assert_eq!(sa.state.as_deref(), Some("CANCELLED"));
    assert_eq!(sa.attributed_state.as_deref(), Some("CANCELLED by 42"));
    assert_eq!(sa.eligible_time.as_deref(), Some("2026-01-02T03:00:00"));
    assert!(parse_sacct_queue_diagnostics_output("").is_none());

    let sq_arr = parse_squeue_array_tasks_output(
        "500_0|RUNNING|00:10|None\n500_1|PENDING|0:00|Priority\n",
        "500",
        Some(1),
    )
    .expect("squeue array");
    assert_eq!(sq_arr.len(), 1);
    assert_eq!(sq_arr[0].task_id, Some(1));
    assert!(parse_squeue_array_tasks_output("bad-row\n", "500", None).is_err());

    let sa_arr = parse_sacct_array_tasks_output(
        "500_0|COMPLETED|0:0|65\n500_1|FAILED|1:0|12\n",
        "500",
        None,
        Some("0-1"),
    )
    .expect("sacct array");
    assert_eq!(sa_arr.len(), 2);
    assert_eq!(sa_arr[0].elapsed_seconds, Some(65));
    assert!(parse_sacct_array_tasks_output("bad|row\n", "500", None, None).is_err());

    let sq_batch = parse_squeue_batch_output("101|RUNNING|None|2026-01-02T00:00:00\n|IGNORED\n");
    assert_eq!(sq_batch.len(), 1);
    assert_eq!(sq_batch["101"].state.as_deref(), Some("RUNNING"));

    let sa_batch =
        parse_sacct_batch_output("102|COMPLETED|2026-01-02T00:00:00|2026-01-02T00:01:00|None\n");
    assert_eq!(sa_batch.len(), 1);
    assert_eq!(sa_batch["102"].state.as_deref(), Some("COMPLETED"));
}
