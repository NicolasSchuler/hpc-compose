//! Tracked jobs strip, job switching, and job picker tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Jobs strip, job switching, and the job picker
// ---------------------------------------------------------------------------

fn three_jobs(record: &SubmissionRecord) -> Vec<ListedJob> {
    vec![
        listed(record, "12345", "train", ListedJobState::Running),
        listed(record, "91001", "vllm", ListedJobState::Failed),
        listed(record, "91000", "prep", ListedJobState::Completed),
    ]
}

#[test]
fn jobs_strip_lists_tracked_jobs_and_keeps_the_watched_one_visible() {
    let mut model = sample_watch_model();
    let record = model.snapshot.record.clone();
    model.jobs.jobs = vec![listed(&record, "12345", "train", ListedJobState::Running)];
    let single = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        !single.iter().any(|line| line.starts_with("JOBS")),
        "one job: no strip"
    );

    model.jobs.jobs = three_jobs(&record);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let strip = &lines[anchor_line(&lines, "JOBS  ")];
    assert!(
        strip.starts_with(
            "JOBS  job 1 of 3  ·  [\u{25cf} 12345 train]  |  \u{2717} 91001 vllm  |  \u{2713} 91000 prep"
        ),
        "{strip}"
    );
    assert!(strip.ends_with("  J list"), "{strip}");
    let footer = lines.last().cloned().unwrap_or_default();
    assert!(footer.starts_with("< > job  "), "{footer}");
    assert!(
        !canonical_frame_lines(&render_watch_frame(&model, 120, 13))
            .iter()
            .any(|line| line.starts_with("JOBS")),
        "short terminals skip the strip"
    );

    // Colors: the watched job is reverse video; a failed one has a red
    // glyph and a plain ID and name.
    model.style = StyleContext::for_test(true, true);
    let frame = render_watch_frame(&model, 120, 30);
    let strip = frame
        .split('\n')
        .find(|line| line.contains("JOBS"))
        .expect("strip");
    assert!(strip.contains("\x1b[7m\u{25cf} 12345 train"), "{strip:?}");
    assert!(
        strip.contains("\x1b[31m\u{2717}\x1b[39m 91001 vllm"),
        "{strip:?}"
    );

    // Many jobs on a narrow terminal: the watched (last) job stays visible
    // with its position, and the jobs before it are counted, not cut.
    let mut many = sample_watch_model();
    many.jobs.jobs = (0..12)
        .map(|index| {
            listed(
                &record,
                &format!("9{index:04}"),
                "batch",
                ListedJobState::Completed,
            )
        })
        .collect();
    many.jobs
        .jobs
        .push(listed(&record, "12345", "train", ListedJobState::Running));
    let lines = canonical_frame_lines(&render_watch_frame(&many, 80, 24));
    let strip = &lines[anchor_line(&lines, "JOBS  ")];
    assert!(
        strip.starts_with("JOBS  job 13 of 13  ·  \u{2039} "),
        "{strip}"
    );
    assert!(strip.contains(" earlier  |  "), "{strip}");
    assert!(strip.contains("[\u{25cf} 12345 train]"), "{strip}");
    assert_jobs_strip_counts_every_job(strip, &many.jobs.jobs);

    // The watched job in the middle: jobs on both sides are counted.
    let mut middle = many.clone();
    let watched = middle.jobs.jobs.pop().expect("watched job");
    middle.jobs.jobs.insert(6, watched);
    let lines = canonical_frame_lines(&render_watch_frame(&middle, 80, 24));
    let strip = &lines[anchor_line(&lines, "JOBS  ")];
    assert!(
        strip.starts_with("JOBS  job 7 of 13  ·  \u{2039} "),
        "{strip}"
    );
    assert!(strip.contains(" later"), "{strip}");
    // Short of room the watched job keeps its whole ID and drops its name.
    assert!(strip.contains("[\u{25cf} 12345"), "{strip}");
    assert_jobs_strip_counts_every_job(strip, &middle.jobs.jobs);
}

/// Every job is either shown with its whole ID or counted in the
/// `‹ N earlier` / `› N later` markers of `strip`.
fn assert_jobs_strip_counts_every_job(strip: &str, jobs: &[ListedJob]) {
    let shown = jobs
        .iter()
        .filter(|job| {
            let id = &job.record.job_id;
            strip.contains(&format!(" {id} ")) || strip.contains(&format!(" {id}]"))
        })
        .count();
    let count_after = |marker: &str, word: &str| {
        strip
            .split(marker)
            .nth(1)
            .and_then(|rest| rest.trim_start().split(' ').next())
            .filter(|_| strip.contains(word))
            .and_then(|count| count.parse::<usize>().ok())
            .unwrap_or(0)
    };
    let earlier = count_after("\u{2039}", " earlier");
    let later = count_after("\u{203a}", " later");
    assert_eq!(shown + earlier + later, jobs.len(), "{strip}");
}

#[test]
fn discover_jobs_lists_jobs_from_the_compose_directory_newest_first() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, _, jobs) = two_tracked_jobs(tmpdir.path());
    let ids = jobs
        .iter()
        .map(|job| job.record.job_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.contains(&"local-watch-a") && ids.contains(&"local-watch-b"));
    assert!(
        jobs.iter()
            .all(|job| job.state == ListedJobState::Completed)
    );
    assert!(
        jobs.iter().all(|job| job.name == "demo"),
        "the compose name labels jobs"
    );

    // Dev mode stops its job on quit, so it never offers other jobs.
    assert_eq!(switchable_jobs(&first, QuitAction::Detach).len(), 2);
    assert!(switchable_jobs(&first, QuitAction::StopJob).is_empty());

    // The watched job is always listed, even when nothing else is tracked.
    let lonely = tempfile::tempdir().expect("tmpdir");
    let mut untracked = first.clone();
    untracked.compose_file = lonely.path().join("compose.yaml");
    let jobs = discover_jobs(&untracked, None);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].record.job_id, "local-watch-a");

    // Archive replay lists every record bundled in the archive.
    let archive = tempfile::tempdir().expect("archive");
    let jobs_dir = archive.path().join(".hpc-compose").join("jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::write(jobs_dir.join("71.json"), "{}").expect("record");
    fs::create_dir_all(archive.path().join("72")).expect("record dir");
    fs::write(archive.path().join("72").join("record.json"), "{}").expect("record");
    let mut ids = archive_job_ids(archive.path());
    ids.sort();
    assert_eq!(ids, ["71", "72"]);
}

#[test]
fn next_and_previous_job_keys_restart_the_view_on_the_chosen_job() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, snapshot, jobs) = two_tracked_jobs(tmpdir.path());
    let other = jobs
        .iter()
        .find(|job| job.record.job_id != first.job_id)
        .map(|job| job.record.job_id.clone())
        .expect("second job");

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([normal(WatchKey::NextJob)]);
    assert_eq!(run.result.state.job_id, other);
    assert!(
        run.frames
            .iter()
            .any(|frame| frame.contains(&format!("loading job {other}\u{2026}"))),
        "the switch says what it is doing"
    );
    assert!(run.last_frame()[0].contains(&format!("job {other}")));
    // The caller reports on the job it opened.
    assert!(matches!(run.result.outcome, WatchOutcome::Completed(_)));

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([normal(WatchKey::NextJob), normal(WatchKey::PrevJob)]);
    assert_eq!(run.result.state.job_id, first.job_id);

    // Display preferences carry over to the next job.
    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs;
    let run = harness.run([normal(WatchKey::ToggleWrap), normal(WatchKey::NextJob)]);
    assert_eq!(run.result.state.job_id, other);
    assert!(run.result.state.log_wrap);

    // Nothing to switch to.
    let run = WatchHarness::new(snapshot).run([normal(WatchKey::NextJob)]);
    assert_eq!(run.result.state.job_id, first.job_id);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no other tracked jobs to switch to")
    );
}

#[test]
fn job_picker_opens_on_the_watched_job_and_switches_on_enter() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, snapshot, jobs) = two_tracked_jobs(tmpdir.path());
    let current = jobs
        .iter()
        .position(|job| job.record.job_id == first.job_id)
        .expect("watched job listed");
    let (step, target) = if current == 0 {
        (PickerKey::Down, 1)
    } else {
        (PickerKey::Up, 0)
    };
    let target_id = jobs[target].record.job_id.clone();

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([
        normal(WatchKey::JobPicker),
        WatchInput::Picker(step),
        WatchInput::Picker(PickerKey::Select),
    ]);
    assert_eq!(run.result.state.job_id, target_id);
    assert!(
        run.frames
            .iter()
            .any(|frame| frame.contains(" Recent jobs (2) ")),
        "the picker overlay was shown"
    );

    // Enter on the watched job, or closing the picker, stays put.
    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([
        normal(WatchKey::JobPicker),
        WatchInput::Picker(PickerKey::Select),
        normal(WatchKey::JobPicker),
        WatchInput::Picker(step),
        WatchInput::Picker(PickerKey::Close),
    ]);
    assert_eq!(run.result.state.job_id, first.job_id);

    let run = WatchHarness::new(snapshot).run([normal(WatchKey::JobPicker)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no tracked jobs found")
    );
}

#[test]
fn job_picker_overlay_marks_the_cursor_and_the_watched_job() {
    let mut model = sample_watch_model();
    let record = model.snapshot.record.clone();
    model.jobs.jobs = three_jobs(&record);
    model.overlays.input_mode = InputMode::JobPicker;
    model.jobs.picker_index = 1;
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, " Recent jobs (3) ");
    let rows = (1..4)
        .map(|offset| boxed_line(&lines, top, offset))
        .collect::<Vec<_>>();
    assert_eq!(rows[0], "\u{25cf} 12345 train running   watching");
    assert_eq!(rows[1], "\u{25b8} \u{2717} 91001 vllm  failed");
    assert_eq!(rows[2], "\u{2713} 91000 prep  completed");
    assert_eq!(
        lines.last().map(String::as_str),
        Some("j/k move  Enter switch  Esc close")
    );

    // With colour, a row's state glyph is tinted and its text stays plain.
    model.style = StyleContext::for_test(true, true);
    let frame = render_watch_frame(&model, 120, 30);
    let row = frame
        .lines()
        .find(|line| line.contains("91000") && line.contains("completed"))
        .expect("completed job row");
    let text_start = row.find("91000").expect("job id");
    assert!(row[..text_start].contains("\x1b[3"), "{row:?}");
    assert!(!row[text_start..].contains("\x1b[3"), "{row:?}");
}

#[test]
fn copy_menu_and_job_picker_keys_map_only_inside_their_overlays() {
    let press = |code, mode| map_key_event(key(code, KeyModifiers::NONE), mode);
    assert_eq!(
        press(KeyCode::Char('<'), InputMode::Normal),
        Some(normal(WatchKey::PrevJob))
    );
    assert_eq!(
        press(KeyCode::Char('>'), InputMode::Normal),
        Some(normal(WatchKey::NextJob))
    );
    assert_eq!(
        press(KeyCode::Char('J'), InputMode::Normal),
        Some(normal(WatchKey::JobPicker))
    );
    assert_eq!(
        press(KeyCode::Char('D'), InputMode::Normal),
        Some(normal(WatchKey::ToggleDag))
    );
    assert_eq!(
        press(KeyCode::Char('F'), InputMode::Normal),
        Some(normal(WatchKey::ToggleFiles))
    );
    for (code, copy) in [
        ('l', CopyKey::Logs),
        ('a', CopyKey::Artifacts),
        ('p', CopyKey::Pull),
        ('s', CopyKey::Stats),
        ('d', CopyKey::Debug),
        ('h', CopyKey::Shell),
        ('x', CopyKey::Export),
        ('y', CopyKey::LogLine),
        ('z', CopyKey::Cancel),
    ] {
        assert_eq!(
            press(KeyCode::Char(code), InputMode::CopyMenu),
            Some(WatchInput::Copy(copy)),
            "{code}"
        );
    }
    assert_eq!(
        press(KeyCode::Esc, InputMode::CopyMenu),
        Some(WatchInput::Copy(CopyKey::Cancel))
    );
    for (code, picker) in [
        (KeyCode::Char('j'), PickerKey::Down),
        (KeyCode::Down, PickerKey::Down),
        (KeyCode::Char('k'), PickerKey::Up),
        (KeyCode::Up, PickerKey::Up),
        (KeyCode::Enter, PickerKey::Select),
        (KeyCode::Esc, PickerKey::Close),
        (KeyCode::Char('J'), PickerKey::Close),
        (KeyCode::Char('q'), PickerKey::Close),
    ] {
        assert_eq!(
            press(code, InputMode::JobPicker),
            Some(WatchInput::Picker(picker)),
            "{code:?}"
        );
    }
}
