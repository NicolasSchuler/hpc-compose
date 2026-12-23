#![no_main]

use std::fs;
use std::path::PathBuf;
use std::sync::OnceLock;

use hpc_compose::job::{
    JobState, format_walltime_duration, load_submission_record_from_archive_root,
    parse_compact_duration_for_flag, parse_log_since_duration, parse_queue_warn_after_duration,
    parse_scheduler_timestamp, translate_pending_reason,
};
use libfuzzer_sys::fuzz_target;

fn record_scratch_root() -> &'static PathBuf {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(|| {
        let dir =
            std::env::temp_dir().join(format!("hpc-compose-fuzz-scheduler-{}", std::process::id()));
        let _ = fs::create_dir_all(dir.join(".hpc-compose/jobs"));
        dir
    })
}

fn check_state_token(raw: &str) {
    let state = JobState::parse(raw);
    let wire = state.as_str();
    let terminal = state.is_terminal();
    let live = state.is_live();
    let success = state.is_success();
    let _queued = state.is_queued();
    let _waiting = state.is_waiting();

    assert!(
        !(terminal && live),
        "state {state:?} ({wire}) cannot be both terminal and live"
    );
    assert!(
        !(success && !terminal),
        "state {state:?} ({wire}) cannot be success without being terminal"
    );
}

fuzz_target!(|data: &[u8]| {
    let raw = String::from_utf8_lossy(data);
    check_state_token(&raw);
    if let Some(ts) = parse_scheduler_timestamp(&raw) {
        let _ = format_walltime_duration(ts % 86_400);
    }
    let _ = translate_pending_reason(&raw);
    let _ = parse_compact_duration_for_flag(&raw, "--fuzz");
    let _ = parse_log_since_duration(&raw);
    let _ = parse_queue_warn_after_duration(&raw);

    for line in raw.lines().take(64) {
        check_state_token(line);
        let _ = parse_scheduler_timestamp(line);
        let _ = translate_pending_reason(line);
        for field in line.split('|').take(8) {
            check_state_token(field);
            let _ = parse_scheduler_timestamp(field);
            let _ = translate_pending_reason(field);
        }
    }

    let root = record_scratch_root();
    let job_json = root.join(".hpc-compose/jobs/fuzz1.json");
    if fs::write(&job_json, data).is_ok() {
        let _ = load_submission_record_from_archive_root(root, Some("fuzz1"));
    }
});
