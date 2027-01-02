//! Log sanitizer, incremental tailing, and ring-buffer tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Log sanitizer
// ---------------------------------------------------------------------------

#[test]
fn sanitize_log_line_keeps_color_and_strips_terminal_control() {
    // Plain SGR color survives untouched.
    assert_eq!(
        sanitize_log_line("\x1b[31mred\x1b[0m"),
        "\x1b[31mred\x1b[0m"
    );
    assert_eq!(
        sanitize_log_line("\x1b[38;5;196mx\x1b[m"),
        "\x1b[38;5;196mx\x1b[m"
    );
    // Cursor movement, screen clears, private modes, and intermediates go.
    assert_eq!(sanitize_log_line("a\x1b[2Jb\x1b[Hc"), "abc");
    assert_eq!(sanitize_log_line("\x1b[?25lhidden\x1b[?25h"), "hidden");
    assert_eq!(sanitize_log_line("\x1b[1 qcursor"), "cursor");
    // OSC (including OSC 52 clipboard writes), DCS, and 2-byte escapes go.
    assert_eq!(sanitize_log_line("x\x1b]52;c;ZXZpbA==\x07y"), "xy");
    assert_eq!(sanitize_log_line("x\x1b]0;title\x1b\\y"), "xy");
    assert_eq!(sanitize_log_line("\x1bPdevice\x1b\\z"), "z");
    assert_eq!(sanitize_log_line("\x1b(Bplain\x1b7\x1b8"), "plain");
    // Malformed or truncated escapes never leak an ESC byte.
    assert_eq!(sanitize_log_line("a\x1b[31"), "a");
    assert_eq!(sanitize_log_line("abc\x1b"), "abc");
    // C0/C1 controls are dropped; tabs expand to four spaces.
    assert_eq!(
        sanitize_log_line("bell\x07|nul\x00|del\x7f|nel\u{85}"),
        "bell|nul|del|nel"
    );
    assert_eq!(sanitize_log_line("a\tb"), "a    b");
    // Unicode text passes through.
    assert_eq!(sanitize_log_line("e\u{301} 漢字"), "e\u{301} 漢字");
    // Malformed CSI and C1 ST / embedded-ESC OSC never split UTF-8 or swallow text.
    assert_eq!(sanitize_log_line("a\x1b[31漢字"), "a漢字");
    assert_eq!(sanitize_plain_text("a\x1b[31\nfoo"), "a foo");
    assert_eq!(sanitize_log_line("\x1b[1 mplain"), "plain");
    assert_eq!(sanitize_log_line("\x1b[?1mplain"), "plain");
    assert_eq!(sanitize_log_line("x\x1b]0;title\u{9c}y"), "xy");
    assert_eq!(
        sanitize_log_line("\x1b]0;unterminated\x1b[32mok\x1b[0m"),
        "\x1b[32mok\x1b[0m"
    );
    assert_eq!(strip_ansi("a\x1b[31漢字"), "a漢字");
}

#[test]
fn sanitize_log_line_keeps_the_last_carriage_return_segment() {
    assert_eq!(sanitize_log_line(" 10%\r 50%\r100%"), "100%");
    assert_eq!(sanitize_log_line("done\r"), "done");
    assert_eq!(sanitize_log_line("\r\r"), "");
    assert_eq!(sanitize_log_line(""), "");
}

#[test]
fn sanitize_log_line_keeps_text_that_a_trailing_erase_cleared() {
    // Rich / tqdm: return to column 0, then erase the line.
    assert_eq!(
        sanitize_log_line("Downloading 90%\r\x1b[K"),
        "Downloading 90%"
    );
    assert_eq!(sanitize_log_line(" 50%\r 90%\r\x1b[2K"), " 90%");
    // tqdm clears a finished bar by overwriting it with spaces.
    assert_eq!(sanitize_log_line("bar 100%\r        \r"), "bar 100%");
    // Color around the cleared text survives; erase-then-draw is unchanged.
    assert_eq!(
        sanitize_log_line("\x1b[32mok\x1b[0m\r\x1b[K"),
        "\x1b[32mok\x1b[0m"
    );
    assert_eq!(sanitize_log_line("\r\x1b[2K 1.2/5.0 MB"), " 1.2/5.0 MB");
    // Lines with no visible text at all keep their old rendering.
    assert_eq!(sanitize_log_line("    "), "    ");
    assert_eq!(sanitize_log_line("\r\x1b[K"), "");
}

#[test]
fn live_tail_keeps_progress_text_when_the_erase_arrives_in_its_own_read() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "Downloading 90%\r\x1b[K").expect("seed log");
    let mut tail = LogTail::new(path.clone());
    let read = tail.poll().expect("erase without newline");
    assert_eq!(read.partial.as_deref(), Some("Downloading 90%"));
    append_log(&path, "\n");
    let read = tail.poll().expect("newline");
    assert_eq!(read.lines, vec!["Downloading 90%"]);
    assert_eq!(read.partial, None);
}

#[test]
fn sanitize_log_line_caps_line_length() {
    let long = sanitize_log_line(&"x".repeat(MAX_LOG_LINE_CHARS + 100));
    assert_eq!(long.chars().count(), MAX_LOG_LINE_CHARS + 3);
    assert!(long.ends_with("..."));
    assert!(!long.contains('\u{2026}'));
    // Color codes do not count toward the cap.
    let colored = format!("\x1b[32m{}\x1b[0m", "y".repeat(MAX_LOG_LINE_CHARS));
    assert_eq!(sanitize_log_line(&colored), colored);
}

#[test]
fn strip_ansi_handles_multibyte_text_between_escapes() {
    assert_eq!(strip_ansi("\x1b[31mred\x1b[0m"), "red");
    assert_eq!(strip_ansi("漢\x1b[1m字\x1b[0m"), "漢字");
    assert_eq!(strip_ansi("plain"), "plain");
    assert!(matches!(strip_ansi("plain"), Cow::Borrowed(_)));
}

// ---------------------------------------------------------------------------
// Incremental tailing and ring buffers
// ---------------------------------------------------------------------------

#[test]
fn compact_pending_keeps_only_the_live_progress_segment() {
    let compact = |bytes: &[u8]| {
        let mut pending = bytes.to_vec();
        compact_pending(&mut pending);
        String::from_utf8(pending).expect("utf8")
    };
    assert_eq!(compact(b"a\rb\rc"), "c");
    assert_eq!(compact(b"abc\r"), "abc\r");
    assert_eq!(compact(b"a\rbc\r\r"), "bc\r");
    assert_eq!(compact(b"plain"), "plain");
    // A blank live segment keeps only the newest visible one before it.
    assert_eq!(compact(b"a\rb\r\x1b[K"), "b\r\x1b[K");
    assert_eq!(compact(b"a\r  \r\x1b[K"), "a\r\x1b[K");
}

#[test]
fn log_tail_streams_lines_partials_progress_and_truncation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "one\ntwo\npart").expect("seed log");
    let mut tail = LogTail::new(path.clone());

    let read = tail.poll().expect("first poll");
    assert_eq!(read.lines, vec!["one", "two"]);
    assert_eq!(read.partial.as_deref(), Some("part"));

    // Completing the partial line commits it with the rest of the line.
    append_log(&path, "ial\nthree\n");
    let read = tail.poll().expect("second poll");
    assert_eq!(read.lines, vec!["partial", "three"]);
    assert_eq!(read.partial, None);

    // A progress bar rewriting itself with `\r` shows its latest state live.
    append_log(&path, "\r 10%\r 50%");
    assert_eq!(
        tail.poll().expect("progress").partial.as_deref(),
        Some(" 50%")
    );
    append_log(&path, "\r100%\n");
    let read = tail.poll().expect("progress done");
    assert_eq!(read.lines, vec!["100%"]);
    assert_eq!(read.partial, None);

    // Nothing new: nothing returned.
    assert_eq!(tail.poll().expect("idle"), TailRead::default());

    // Truncation (log rotation) restarts from the beginning.
    fs::write(&path, "fresh\n").expect("truncate log");
    assert_eq!(tail.poll().expect("after truncate").lines, vec!["fresh"]);

    // A missing file is not an error.
    fs::remove_file(&path).expect("remove log");
    assert_eq!(tail.poll().expect("missing"), TailRead::default());
    assert_eq!(tail.offset, 0);
}

#[test]
fn unterminated_output_without_carriage_returns_is_bounded() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "z".repeat(MAX_PENDING_LOG_BYTES + 10)).expect("seed log");
    let mut tail = LogTail::new(path);
    let read = tail.poll().expect("poll");
    assert_eq!(read.lines.len(), 1, "oversized partial is committed");
    assert!(read.lines[0].ends_with("..."));
    assert!(!read.lines[0].contains('\u{2026}'));
    assert_eq!(read.partial, None);
    assert!(tail.pending.is_empty());
}

#[test]
fn seed_log_tail_returns_newest_lines_and_resumes_at_the_partial_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "l1\nl2\nl3\nprog 5%").expect("seed log");
    let (lines, mut tail) = seed_log_tail(&path, 2).expect("seed");
    assert_eq!(lines, vec!["l2", "l3"]);
    assert_eq!(
        tail.poll().expect("poll").partial.as_deref(),
        Some("prog 5%"),
        "the unterminated line stays live instead of being frozen in the seed"
    );

    // Larger than one read chunk: the newest 2000 complete lines are kept.
    fs::write(&path, numbered_lines(3000)).expect("big log");
    let (lines, _) = seed_log_tail(&path, 2000).expect("seed big");
    assert_eq!(lines.len(), 2000);
    assert_eq!(lines.first().map(String::as_str), Some("line 1000"));
    assert_eq!(lines.last().map(String::as_str), Some("line 2999"));

    // Empty and missing files seed nothing.
    fs::write(&path, "").expect("empty log");
    assert!(seed_log_tail(&path, 10).expect("empty").0.is_empty());
    let missing = tmpdir.path().join("missing.log");
    let (lines, tail) = seed_log_tail(&missing, 10).expect("missing");
    assert!(lines.is_empty());
    assert_eq!(tail.offset, 0);
}

#[test]
fn seed_log_tail_bounds_newline_free_logs_and_resumes_at_eof() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    let skipped_note = format!(
        "... older output not shown: seeded from the last {} KiB of this log",
        MAX_SEED_BYTES / 1024
    );

    // A log with no newline at all: only a bounded suffix is kept, and the
    // tail starts at EOF instead of re-reading the file from offset 0.
    let len = MAX_SEED_BYTES * 4;
    fs::write(&path, "z".repeat(len as usize)).expect("newline-free log");
    let (lines, mut tail) = seed_log_tail(&path, 200).expect("seed");
    assert_eq!(lines, vec![skipped_note.clone()]);
    assert_eq!(tail.offset, len);
    assert!(tail.pending.len() <= MAX_PENDING_LOG_BYTES);
    let read = tail.poll().expect("poll the pending suffix");
    assert!(read.lines.is_empty());
    assert!(read.partial.is_some_and(|partial| partial.starts_with('z')));
    append_log(&path, "\nnext\n");
    let read = tail.poll().expect("poll appended bytes");
    assert_eq!(read.lines.len(), 2);
    assert_eq!(read.lines[1], "next");
    assert_eq!(tail.offset, len + 6, "only the appended bytes were read");

    // A progress bar redrawn only with `\r` keeps just its latest state live.
    let progress: String = (0..100_000).map(|step| format!("step {step}\r")).collect();
    fs::write(&path, &progress).expect("cr-only log");
    let (lines, mut tail) = seed_log_tail(&path, 200).expect("seed cr-only");
    assert_eq!(lines, vec![skipped_note.clone()]);
    assert_eq!(tail.offset, progress.len() as u64);
    assert_eq!(tail.pending, b"step 99999\r");
    append_log(&path, "\rdone\n");
    assert_eq!(tail.poll().expect("finish").lines, vec!["done"]);

    // Few newlines in a large log: the lines inside the bound are kept and
    // the skipped older content is noted.
    let mut mixed = String::from("head\n");
    mixed.push_str(&"x".repeat(MAX_SEED_BYTES as usize * 2));
    mixed.push_str("\nlast\nlive");
    fs::write(&path, &mixed).expect("mixed log");
    let (lines, mut tail) = seed_log_tail(&path, 10).expect("seed mixed");
    assert_eq!(lines, vec![skipped_note, "last".to_string()]);
    assert_eq!(tail.offset, mixed.len() as u64);
    assert_eq!(tail.poll().expect("live").partial.as_deref(), Some("live"));

    // Enough lines inside the bound: no note.
    fs::write(&path, numbered_lines(50)).expect("small log");
    let (lines, _) = seed_log_tail(&path, 10).expect("seed small");
    assert_eq!(lines.first().map(String::as_str), Some("line 040"));
}

#[test]
fn log_ring_keeps_the_newest_capacity_lines() {
    let mut ring = LogRing::new(3);
    let evicted: usize = (1..=10).map(|n| ring.push(n.to_string())).sum();
    assert_eq!(ring.lines(), ["8", "9", "10"]);
    assert_eq!(ring.len(), 3);
    assert_eq!(evicted, 7);
    assert_eq!(DEFAULT_LOG_RING_CAPACITY, 2000);
}

#[test]
fn all_view_merges_services_in_arrival_order_with_padded_prefixes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let api = write_log(&snapshot, "api", "a1\n");
    let worker = write_log(&snapshot, "worker", "w1\n");
    let style = plain_style();

    let mut all = AllLogs::build(&snapshot.services, 50, &style);
    // Seeded history is grouped per service; a marker says where arrival
    // order starts.
    assert_eq!(
        all.ring.lines(),
        ["[api]    a1", "[worker] w1", ALL_LOGS_ORDER_MARKER]
    );
    assert_eq!(all.prefix_cells(), 9);
    assert!(all.tracks(&snapshot.services));

    append_log(&worker, "w2\n");
    all.poll(&style);
    append_log(&api, "a2\napi progress 5%");
    let update = all.poll(&style);
    assert_eq!(
        all.ring.lines(),
        [
            "[api]    a1",
            "[worker] w1",
            ALL_LOGS_ORDER_MARKER,
            "[worker] w2",
            "[api]    a2"
        ]
    );
    assert_eq!(update.new_lines, 1);
    assert_eq!(all.partials, vec!["[api]    api progress 5%"]);

    let mut moved = snapshot.services.clone();
    moved[0].path = tmpdir.path().join("elsewhere.log");
    assert!(!all.tracks(&moved));
}

#[test]
fn paused_view_stays_anchored_and_counts_new_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let log = write_log(&snapshot, "api", &numbered_lines(10));
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.logs.viewport = LogViewport {
        visible_rows: 5,
        total_rows: 10,
        text_width: 80,
        ..LogViewport::default()
    };
    session.logs.follow = false;
    session.logs.scroll = 2;

    append_log(&log, "line 010\nline 011\nline 012\n");
    assert!(session.tail_logs());
    assert_eq!(session.logs.unseen_while_paused, 3);
    assert_eq!(session.logs.scroll, 5, "scroll grows with appended rows");

    // A live partial line takes one row; rewriting it keeps the anchor.
    append_log(&log, "progress 10%");
    assert!(session.tail_logs());
    assert_eq!(session.logs.scroll, 6);
    append_log(&log, "\rprogress 20%");
    assert!(session.tail_logs());
    assert_eq!(session.logs.scroll, 6);
    assert_eq!(session.logs.unseen_while_paused, 3);

    let badge = session.badge(Instant::now());
    let frame = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    let lines = canonical_frame_lines(&frame.text);
    let title = &lines[anchor_line(&lines, "Logs · api")];
    assert!(title.contains("PAUSED  +3 new"), "{title}");

    // Resuming follow clears the counter.
    session.handle_key(WatchKey::TogglePause);
    assert!(session.logs.follow);
    assert_eq!(session.logs.unseen_while_paused, 0);
}

#[test]
fn compact_pending_discards_invisible_segments_when_nothing_visible_precedes_cr() {
    let compact = |bytes: &[u8]| {
        let mut pending = bytes.to_vec();
        compact_pending(&mut pending);
        String::from_utf8(pending).expect("utf8")
    };
    // When every segment before the final `\r` is blank or an erase sequence,
    // compaction walks to the start and retains only the trailing live segment.
    assert_eq!(compact(b"   \r\x1b[K"), "\x1b[K");
    assert_eq!(compact(b"\r\r\x1b[K"), "\x1b[K");
    assert_eq!(compact(b"\x1b[2K\r   \r"), "");
}

#[test]
fn log_tail_and_seed_report_permission_errors_and_handle_empty_path_and_head_growth() {
    let mut empty = LogTail::new(PathBuf::new());
    assert_eq!(empty.poll().expect("empty path"), TailRead::default());

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log_path = tmpdir.path().join("grow.log");
    // Start shorter than LOG_HEAD_BYTES (64), then grow past it so head tracking refreshes.
    fs::write(&log_path, "ab\n").expect("short write");
    let mut tail = LogTail::new(log_path.clone());
    assert_eq!(tail.poll().expect("initial poll").lines, vec!["ab"]);
    append_log(&log_path, &"c".repeat(80));
    append_log(&log_path, "\n");
    let read = tail.poll().expect("growth poll");
    assert_eq!(read.restarted, None);
    assert_eq!(read.lines, vec!["c".repeat(80)]);

    // Atomic replacement with an equal-length file reports Replaced via inode change.
    #[cfg(unix)]
    {
        let replacement = tmpdir.path().join("grow.log.new");
        let existing_len = fs::metadata(&log_path).expect("meta").len() as usize;
        fs::write(&replacement, format!("{}\n", "x".repeat(existing_len - 1)))
            .expect("write replacement");
        fs::rename(&replacement, &log_path).expect("atomic rename");
        let replaced = tail.poll().expect("replaced poll");
        assert_eq!(replaced.restarted, Some(LogRestart::Replaced));
        assert_eq!(replaced.lines, vec!["x".repeat(existing_len - 1)]);
    }

    // Root bypasses mode bits, so only test permission-denied paths as a regular user.
    #[cfg(unix)]
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;

        let sealed_dir = tmpdir.path().join("sealed");
        fs::create_dir(&sealed_dir).expect("create sealed dir");
        let hidden = sealed_dir.join("hidden.log");
        fs::write(&hidden, "secret\n").expect("write hidden");
        fs::set_permissions(&sealed_dir, fs::Permissions::from_mode(0o000)).expect("chmod dir");

        let mut meta_tail = LogTail::new(hidden.clone());
        let tail_meta_err = meta_tail
            .poll()
            .expect_err("unsearchable dir fails metadata");
        assert!(
            tail_meta_err
                .to_string()
                .contains("failed to read metadata"),
            "{tail_meta_err:#}"
        );
        let seed_meta_err = seed_log_tail(&hidden, 10).expect_err("seed metadata error");
        assert!(
            seed_meta_err
                .to_string()
                .contains("failed to read metadata"),
            "{seed_meta_err:#}"
        );
        fs::set_permissions(&sealed_dir, fs::Permissions::from_mode(0o755)).expect("restore dir");

        let unreadable = tmpdir.path().join("unreadable.log");
        fs::write(&unreadable, "line\n").expect("write unreadable");
        fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).expect("chmod file");

        let mut open_tail = LogTail::new(unreadable.clone());
        let open_err = open_tail.poll().expect_err("0o000 file fails open");
        assert!(
            open_err.to_string().contains("failed to open"),
            "{open_err:#}"
        );
        let seed_open_err = seed_log_tail(&unreadable, 10).expect_err("seed open error");
        assert!(
            seed_open_err.to_string().contains("failed to open"),
            "{seed_open_err:#}"
        );
        assert_eq!(read_log_suffix(&unreadable, 5), None);

        fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644)).expect("restore file");
    }
}

#[test]
fn seed_log_tail_bounds_multibyte_utf8_partial_on_character_boundary() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("utf8.log");
    // 30,000 three-byte characters = 90,000 bytes (> MAX_PENDING_LOG_BYTES = 65,536).
    // The raw cut index (90_000 - 65_536 = 24_464) lands mid-character (24_464 % 3 == 2),
    // exercising the UTF-8 continuation-byte advance loop.
    fs::write(&path, "漢".repeat(30_000)).expect("write utf8 log");
    let (lines, tail) = seed_log_tail(&path, 50).expect("seed utf8");
    assert!(lines.is_empty(), "single unterminated line stays pending");
    assert!(tail.pending.len() <= MAX_PENDING_LOG_BYTES);
    let pending_text = std::str::from_utf8(&tail.pending).expect("valid utf8 boundary");
    assert!(pending_text.starts_with('漢'));
    assert!(pending_text.ends_with('漢'));

    // Seeding with max_lines = 0 returns no completed lines while still seeking to EOF.
    let lines_path = tmpdir.path().join("zero-seed.log");
    fs::write(&lines_path, "one\ntwo\npartial").expect("write zero-seed");
    let (zero_lines, mut zero_tail) = seed_log_tail(&lines_path, 0).expect("seed 0");
    assert!(zero_lines.is_empty());
    assert_eq!(
        zero_tail
            .poll()
            .expect("partial after zero seed")
            .partial
            .as_deref(),
        Some("partial")
    );

    // A single poll tick reads at most MAX_LOG_READ_BYTES (4 MiB) and continues on the next poll.
    let big_path = tmpdir.path().join("bounded-chunk.log");
    let chunk_cap = 4 * 1024 * 1024usize;
    let mut payload = vec![b'a'; chunk_cap];
    payload.extend_from_slice(b"\ntail-after-cap\n");
    fs::write(&big_path, &payload).expect("write >4MiB log");
    let mut big_tail = LogTail::new(big_path);
    let first = big_tail.poll().expect("first bounded poll");
    assert_eq!(big_tail.offset, chunk_cap as u64);
    assert_eq!(
        first.lines.len(),
        1,
        "oversized unterminated chunk commits once"
    );
    let second = big_tail.poll().expect("second bounded poll");
    assert_eq!(second.lines, vec!["", "tail-after-cap"]);
}

#[test]
fn service_log_handles_none_selection_reseed_truncation_marker_and_poll_errors() {
    use crate::watch_ui::logs::ServiceLog;

    let mut empty = ServiceLog::seed(None, 50);
    assert!(empty.service_name.is_empty());
    assert!(!empty.reseed_if_needed(None, 50));
    assert!(empty.last_lines(10).is_empty());

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let api_log = write_log(&snapshot, "api", "first-1\nfirst-2\n");
    assert!(empty.reseed_if_needed(Some(&snapshot.services[0]), 50));
    assert_eq!(empty.service_name, "api");
    assert!(!empty.reseed_if_needed(Some(&snapshot.services[0]), 50));

    // In-place truncation emits the Truncated restart marker followed by new lines.
    fs::write(&api_log, "short\nlive").expect("truncate log");
    let update = empty.poll();
    assert!(update.changed());
    assert_eq!(update.error, None);
    assert!(
        empty
            .ring
            .lines()
            .contains(&LogRestart::Truncated.marker().to_string()),
        "{:?}",
        empty.ring.lines()
    );
    assert_eq!(empty.last_lines(2), vec!["short", "live"]);

    // Switching back to no selected service clears the log view.
    assert!(empty.reseed_if_needed(None, 50));
    assert!(empty.service_name.is_empty());

    #[cfg(unix)]
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;

        let mut log = ServiceLog::seed(Some(&snapshot.services[0]), 50);
        fs::set_permissions(&api_log, fs::Permissions::from_mode(0o000)).expect("chmod");
        let err_update = log.poll();
        fs::set_permissions(&api_log, fs::Permissions::from_mode(0o644)).expect("restore");
        assert!(!err_update.changed());
        assert!(
            err_update
                .error
                .as_deref()
                .is_some_and(|msg| msg.contains("failed to open")),
            "{err_update:?}"
        );
    }
}

#[test]
fn all_logs_handles_empty_services_restart_markers_unreadable_files_and_line_indexing() {
    use crate::watch_ui::logs::log_line_at;

    let style = plain_style();
    let empty_all = AllLogs::build(&[], 50, &style);
    assert!(empty_all.ring.lines().is_empty());
    assert!(empty_all.tracks(&[]));

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let api_log = write_log(&snapshot, "api", "a-long-initial-line\n");
    let worker_log = write_log(&snapshot, "worker", "w-initial\n");
    let mut all = AllLogs::build(&snapshot.services, 50, &style);

    // Length and service-name mismatches invalidate tracking.
    assert!(!all.tracks(&snapshot.services[..1]));
    let mut renamed = snapshot.services.clone();
    renamed[0].service_name = "gateway".into();
    assert!(!all.tracks(&renamed));

    // Truncating one service log appends its restart marker with the padded prefix.
    fs::write(&api_log, "a-reset\n").expect("truncate api");
    let update = all.poll(&style);
    assert!(update.changed());
    assert_eq!(update.new_lines, 2);
    assert!(
        all.ring
            .lines()
            .iter()
            .any(|line| line.contains("[api]") && line.contains(LogRestart::Truncated.marker())),
        "{:?}",
        all.ring.lines()
    );

    // log_line_at indexes lines, then partials, then returns empty string out of bounds.
    let lines = vec!["one".to_string(), "two".to_string()];
    let partials = vec!["three".to_string()];
    assert_eq!(log_line_at(&lines, &partials, 0), "one");
    assert_eq!(log_line_at(&lines, &partials, 2), "three");
    assert_eq!(log_line_at(&lines, &partials, 5), "");

    #[cfg(unix)]
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;

        fs::set_permissions(&api_log, fs::Permissions::from_mode(0o000)).expect("chmod api");
        fs::set_permissions(&worker_log, fs::Permissions::from_mode(0o000)).expect("chmod worker");
        let err_update = all.poll(&style);
        fs::set_permissions(&api_log, fs::Permissions::from_mode(0o644)).expect("restore api");
        fs::set_permissions(&worker_log, fs::Permissions::from_mode(0o644))
            .expect("restore worker");
        // Retains the first failing service's sanitized error message.
        assert!(
            err_update
                .error
                .as_deref()
                .is_some_and(|msg| msg.starts_with("api: ") && msg.contains("failed to open")),
            "{err_update:?}"
        );
    }
}
