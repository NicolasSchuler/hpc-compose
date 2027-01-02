use super::*;
use crate::spec::ReadinessSpec;
use std::io::Write;
use std::net::TcpListener;

#[test]
fn readiness_probe_descriptions_preserve_effective_values_and_json() {
    struct Case {
        label: &'static str,
        readiness: ReadinessSpec,
        timeout_override: Option<u64>,
        log_file: Option<PathBuf>,
        expected_json: &'static str,
    }

    let cases = [
        Case {
            label: "sleep default",
            readiness: ReadinessSpec::Sleep {
                duration: crate::spec::SpecDuration(5),
            },
            timeout_override: None,
            log_file: None,
            expected_json: r#"{"probe_type":"sleep","target":{"kind":"sleep","seconds":5},"timeout_seconds":5,"required_tool":null,"generated_behavior":"wait_for_sleep \"$pid\" \"$name\" 5"}"#,
        },
        Case {
            label: "sleep override",
            readiness: ReadinessSpec::Sleep {
                duration: crate::spec::SpecDuration(5),
            },
            timeout_override: Some(9),
            log_file: None,
            expected_json: r#"{"probe_type":"sleep","target":{"kind":"sleep","seconds":9},"timeout_seconds":9,"required_tool":null,"generated_behavior":"wait_for_sleep \"$pid\" \"$name\" 5"}"#,
        },
        Case {
            label: "tcp implicit host and default timeout",
            readiness: ReadinessSpec::Tcp {
                host: None,
                port: 7001,
                timeout: None,
            },
            timeout_override: None,
            log_file: None,
            expected_json: r#"{"probe_type":"tcp","target":{"kind":"tcp","host":"127.0.0.1","port":7001},"timeout_seconds":60,"required_tool":"bash /dev/tcp in rendered jobs","generated_behavior":"wait_for_tcp \"$pid\" \"$name\" 127.0.0.1 7001 60"}"#,
        },
        Case {
            label: "tcp explicit timeout",
            readiness: ReadinessSpec::Tcp {
                host: Some("node02".into()),
                port: 7002,
                timeout: Some(crate::spec::SpecDuration(17)),
            },
            timeout_override: None,
            log_file: None,
            expected_json: r#"{"probe_type":"tcp","target":{"kind":"tcp","host":"node02","port":7002},"timeout_seconds":17,"required_tool":"bash /dev/tcp in rendered jobs","generated_behavior":"wait_for_tcp \"$pid\" \"$name\" node02 7002 17"}"#,
        },
        Case {
            label: "tcp override beats explicit timeout",
            readiness: ReadinessSpec::Tcp {
                host: Some("node03".into()),
                port: 7003,
                timeout: Some(crate::spec::SpecDuration(17)),
            },
            timeout_override: Some(23),
            log_file: None,
            expected_json: r#"{"probe_type":"tcp","target":{"kind":"tcp","host":"node03","port":7003},"timeout_seconds":23,"required_tool":"bash /dev/tcp in rendered jobs","generated_behavior":"wait_for_tcp \"$pid\" \"$name\" node03 7003 23"}"#,
        },
        Case {
            label: "log default timeout and file",
            readiness: ReadinessSpec::Log {
                pattern: "ready.*now".into(),
                timeout: None,
            },
            timeout_override: None,
            log_file: Some(PathBuf::from("/tmp/app.log")),
            expected_json: r#"{"probe_type":"log","target":{"kind":"log","pattern":"ready.*now","log_file":"/tmp/app.log"},"timeout_seconds":60,"required_tool":"grep in rendered jobs","generated_behavior":"wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/<service>.log\" <pattern> 60"}"#,
        },
        Case {
            label: "log override beats explicit timeout",
            readiness: ReadinessSpec::Log {
                pattern: "READY".into(),
                timeout: Some(crate::spec::SpecDuration(17)),
            },
            timeout_override: Some(23),
            log_file: None,
            expected_json: r#"{"probe_type":"log","target":{"kind":"log","pattern":"READY","log_file":null},"timeout_seconds":23,"required_tool":"grep in rendered jobs","generated_behavior":"wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/<service>.log\" <pattern> 23"}"#,
        },
        Case {
            label: "http default timeout",
            readiness: ReadinessSpec::Http {
                url: "http://127.0.0.1:8080/health".into(),
                status_code: 204,
                timeout: None,
            },
            timeout_override: None,
            log_file: None,
            expected_json: r#"{"probe_type":"http","target":{"kind":"http","url":"http://127.0.0.1:8080/health","expected_status":204},"timeout_seconds":60,"required_tool":"curl","generated_behavior":"wait_for_http \"$pid\" \"$name\" http://127.0.0.1:8080/health 204 60"}"#,
        },
        Case {
            label: "http explicit timeout",
            readiness: ReadinessSpec::Http {
                url: "https://node02/ready".into(),
                status_code: 200,
                timeout: Some(crate::spec::SpecDuration(17)),
            },
            timeout_override: None,
            log_file: None,
            expected_json: r#"{"probe_type":"http","target":{"kind":"http","url":"https://node02/ready","expected_status":200},"timeout_seconds":17,"required_tool":"curl","generated_behavior":"wait_for_http \"$pid\" \"$name\" https://node02/ready 200 17"}"#,
        },
        Case {
            label: "http override beats explicit timeout",
            readiness: ReadinessSpec::Http {
                url: "https://node03/ready".into(),
                status_code: 201,
                timeout: Some(crate::spec::SpecDuration(17)),
            },
            timeout_override: Some(23),
            log_file: None,
            expected_json: r#"{"probe_type":"http","target":{"kind":"http","url":"https://node03/ready","expected_status":201},"timeout_seconds":23,"required_tool":"curl","generated_behavior":"wait_for_http \"$pid\" \"$name\" https://node03/ready 201 23"}"#,
        },
    ];

    for case in cases {
        let description =
            describe_readiness_probe(&case.readiness, case.timeout_override, case.log_file);
        assert_eq!(
            serde_json::to_string(&description).expect("serialize readiness description"),
            case.expected_json,
            "{}",
            case.label
        );
    }
}

#[test]
fn host_probe_runs_tcp_and_log_checks() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let port = listener.local_addr().expect("addr").port();
    let handle = std::thread::spawn(move || {
        let _ = listener.accept();
    });
    let description = describe_readiness_probe(
        &ReadinessSpec::Tcp {
            host: None,
            port,
            timeout: Some(crate::spec::SpecDuration(1)),
        },
        None,
        None,
    );
    assert!(run_readiness_probe(&description).expect("probe").passed);
    handle.join().expect("join");

    let mut file = tempfile::NamedTempFile::new().expect("temp log");
    writeln!(file, "server ready").expect("write");
    let description = describe_readiness_probe(
        &ReadinessSpec::Log {
            pattern: "server ready".into(),
            timeout: Some(crate::spec::SpecDuration(1)),
        },
        None,
        Some(file.path().to_path_buf()),
    );
    assert!(run_readiness_probe(&description).expect("probe").passed);
}

#[test]
fn host_probe_covers_sleep_tcp_timeout_http_and_log_edge_cases() {
    // Sleep probe with 0s runs instantaneously.
    let sleep_desc = describe_readiness_probe(
        &ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(0),
        },
        None,
        None,
    );
    let sleep_result = run_readiness_probe(&sleep_desc).expect("sleep probe");
    assert!(sleep_result.passed);
    assert!(
        sleep_result
            .diagnostics
            .iter()
            .any(|d| d.contains("slept for 0s"))
    );

    // TCP probe against a closed ephemeral port exercises retry sleep and timeout.
    let unused_port = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        listener.local_addr().expect("addr").port()
    };
    let mut diag = Vec::new();
    assert!(
        !wait_for_tcp(
            "127.0.0.1",
            unused_port,
            Duration::from_millis(300),
            &mut diag,
        )
        .expect("tcp timeout should not error")
    );
    assert!(diag.iter().any(|d| d.contains("timed out waiting")));

    // TCP probe with an unresolvable host records the resolution error.
    let mut resolve_diag = Vec::new();
    assert!(
        !wait_for_tcp(
            "definitely-invalid-host-name.invalid",
            80,
            Duration::ZERO,
            &mut resolve_diag,
        )
        .expect("tcp resolve timeout should not error")
    );
    assert!(
        resolve_diag
            .iter()
            .any(|d| d.contains("failed to resolve") || d.contains("timed out"))
    );

    // HTTP probe against local ephemeral HTTP servers covers both matching and mismatched status codes.
    let ok_listener = TcpListener::bind("127.0.0.1:0").expect("http 200 listener");
    let ok_port = ok_listener.local_addr().expect("ok addr").port();
    let ok_server = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = ok_listener.accept() {
            let mut buf = [0u8; 512];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
        }
    });
    let http_ok_desc = describe_readiness_probe(
        &ReadinessSpec::Http {
            url: format!("http://127.0.0.1:{ok_port}/ready"),
            status_code: 200,
            timeout: Some(crate::spec::SpecDuration(2)),
        },
        None,
        None,
    );
    let http_ok = run_readiness_probe(&http_ok_desc).expect("http 200 probe");
    assert!(http_ok.passed);
    assert!(
        http_ok
            .diagnostics
            .iter()
            .any(|d| d.contains("received HTTP 200"))
    );
    ok_server.join().expect("join ok server");

    let err_listener = TcpListener::bind("127.0.0.1:0").expect("http 503 listener");
    let err_port = err_listener.local_addr().expect("err addr").port();
    let err_server = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = err_listener.accept() {
            let mut buf = [0u8; 512];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            let _ = stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 3\r\nConnection: close\r\n\r\nerr");
        }
    });
    let mut http_diag = Vec::new();
    assert!(
        !wait_for_http(
            &format!("http://127.0.0.1:{err_port}/ready"),
            200,
            Duration::ZERO,
            &mut http_diag,
        )
        .expect("http status mismatch should not error")
    );
    assert!(
        http_diag
            .iter()
            .any(|d| d.contains("received HTTP 503; expected 200"))
    );
    err_server.join().expect("join err server");

    // Log probe: invalid regex returns an error.
    let dir = tempfile::tempdir().expect("tempdir");
    let missing_log = dir.path().join("missing.log");
    let mut log_diag = Vec::new();
    let regex_err = wait_for_log("[unclosed", &missing_log, Duration::ZERO, &mut log_diag)
        .expect_err("invalid regex should error");
    assert!(regex_err.to_string().contains("not a valid regex"));

    // Log probe: missing file polls once and times out cleanly.
    assert!(
        !wait_for_log(
            "READY",
            &missing_log,
            Duration::from_millis(300),
            &mut log_diag,
        )
        .expect("missing log should time out cleanly")
    );
    assert!(
        log_diag
            .iter()
            .any(|d| d.contains("timed out waiting for pattern"))
    );

    // Log probe: non-NotFound open error (path beneath a regular file) bails.
    let regular_file = dir.path().join("regular");
    fs::write(&regular_file, "x").expect("write regular file");
    let invalid_log_path = regular_file.join("child.log");
    let open_err = wait_for_log("READY", &invalid_log_path, Duration::ZERO, &mut log_diag)
        .expect_err("open under regular file should fail");
    assert!(
        open_err
            .to_string()
            .contains("failed to read readiness log file")
    );

    // Log probe: truncated/rotated log file resets read offset and matches shorter new content.
    let rotating_log = dir.path().join("rotating.log");
    fs::write(
        &rotating_log,
        "initial verbose boot log line without match\n",
    )
    .expect("write initial log");
    let rotating_path_bg = rotating_log.clone();
    let writer = std::thread::spawn(move || {
        thread::sleep(Duration::from_millis(120));
        fs::write(&rotating_path_bg, "ok\n").expect("truncate log");
    });
    let mut rotate_diag = Vec::new();
    assert!(
        wait_for_log(
            "(?m)^ok$",
            &rotating_log,
            Duration::from_secs(2),
            &mut rotate_diag
        )
        .expect("rotated log should match")
    );
    writer.join().expect("join rotator");
}

#[cfg(unix)]
#[test]
fn http_readiness_enforces_curl_timeout_and_output_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let slow_curl = dir.path().join("slow-curl");
    crate::platform::write_test_script(&slow_curl, "#!/bin/sh\nsleep 10\n");
    let mut timeout_diag = Vec::new();
    let started = Instant::now();
    let passed = wait_for_http_with_bin(
        slow_curl.to_str().expect("utf8 path"),
        "http://127.0.0.1:9/health",
        200,
        Duration::ZERO,
        ProbeOptions {
            timeout: Duration::from_millis(100),
            max_output_bytes: 1024,
        },
        &mut timeout_diag,
    )
    .expect("bounded curl timeout should return Ok(false)");
    assert!(!passed);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "hanging curl must terminate promptly at probe timeout"
    );
    assert!(
        timeout_diag
            .iter()
            .any(|d| d.contains("curl probe timed out"))
    );

    let verbose_curl = dir.path().join("verbose-curl");
    crate::platform::write_test_script(
        &verbose_curl,
        "#!/bin/sh\nprintf '0123456789abcdef0123456789abcdef'\n",
    );
    let mut limit_diag = Vec::new();
    let passed = wait_for_http_with_bin(
        verbose_curl.to_str().expect("utf8 path"),
        "http://127.0.0.1:9/health",
        200,
        Duration::from_secs(2),
        ProbeOptions {
            timeout: Duration::from_secs(5),
            max_output_bytes: 8,
        },
        &mut limit_diag,
    )
    .expect("oversized curl output should return Ok(false)");
    assert!(!passed);
    assert!(
        limit_diag
            .iter()
            .any(|d| d.contains("curl probe output exceeded limit"))
    );
}

#[test]
fn readiness_loops_abort_promptly_when_interrupted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let missing_log = dir.path().join("never-appears.log");
    let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();

    let sleep_err = wait_for_sleep(30, &mut Vec::new()).expect_err("sleep interrupted");
    assert!(sleep_err.downcast_ref::<InterruptedError>().is_some());

    let tcp_err = wait_for_tcp("127.0.0.1", 1, Duration::from_secs(30), &mut Vec::new())
        .expect_err("tcp interrupted");
    assert!(tcp_err.downcast_ref::<InterruptedError>().is_some());

    let http_err = wait_for_http(
        "http://127.0.0.1:1/health",
        200,
        Duration::from_secs(30),
        &mut Vec::new(),
    )
    .expect_err("http interrupted");
    assert!(http_err.downcast_ref::<InterruptedError>().is_some());

    let log_err = wait_for_log(
        "READY",
        &missing_log,
        Duration::from_secs(30),
        &mut Vec::new(),
    )
    .expect_err("log interrupted");
    assert!(log_err.downcast_ref::<InterruptedError>().is_some());
}

#[test]
fn log_readiness_rolling_window_bounds_memory_and_preserves_boundary_matches() {
    // Rolling window stays strictly capped and aligns on newlines to avoid
    // false line-start matches from trimmed mid-line suffixes.
    let mut window = Vec::new();
    for chunk in ["prefix_ok\n", "noise_line_one\n", "noise_line_two\n"] {
        append_to_rolling_window(&mut window, chunk.as_bytes(), 24);
        assert!(window.len() <= 24, "window exceeded cap: {}", window.len());
    }
    let anchored = Regex::new("(?m)^ok$").expect("regex");
    assert!(!anchored.is_match(&String::from_utf8_lossy(&window)));

    // End-to-end wait_for_log_with_limits matches across chunk boundaries in
    // a file many times larger than the rolling window.
    let dir = tempfile::tempdir().expect("tempdir");
    let large_log = dir.path().join("large.log");
    let mut payload = String::new();
    for i in 0..200 {
        payload.push_str(&format!("boot progress line {i:04} padding_ok\n"));
    }
    payload.push_str("SERVER_READY_TOKEN\n");
    fs::write(&large_log, &payload).expect("write large log");

    let mut diag = Vec::new();
    assert!(
        wait_for_log_with_limits(
            "(?m)^SERVER_READY_TOKEN$",
            &large_log,
            Duration::from_secs(2),
            64,
            17,
            128,
            &mut diag,
        )
        .expect("match across chunk boundary")
    );
    assert!(diag.iter().any(|d| d.contains("matched pattern")));

    // Line-anchored `^ok$` must NOT falsely match `padding_ok\n` even when
    // trimmed through a small rolling window.
    let mut false_match_diag = Vec::new();
    assert!(
        !wait_for_log_with_limits(
            "(?m)^ok$",
            &large_log,
            Duration::ZERO,
            32,
            13,
            1024 * 1024,
            &mut false_match_diag,
        )
        .expect("non-matching scan should complete cleanly")
    );
}

#[test]
fn run_readiness_probe_errors_when_log_probe_omits_log_file() {
    let description = describe_readiness_probe(
        &ReadinessSpec::Log {
            pattern: "READY".into(),
            timeout: Some(crate::spec::SpecDuration(1)),
        },
        None,
        None,
    );
    let err = run_readiness_probe(&description).expect_err("missing log_file must fail");
    assert!(
        err.to_string()
            .contains("log readiness --run requires --log-file"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn sleep_interruptible_completes_short_nonzero_duration() {
    let started = Instant::now();
    sleep_interruptible(Duration::from_millis(60)).expect("short sleep should succeed");
    assert!(started.elapsed() >= Duration::from_millis(40));
}

#[cfg(unix)]
#[test]
fn http_readiness_handles_missing_binary_and_transient_zero_status_retries() {
    let mut missing_diag = Vec::new();
    let passed = wait_for_http_with_bin(
        "/definitely/missing/curl-binary",
        "http://127.0.0.1:9/health",
        200,
        Duration::from_secs(1),
        ProbeOptions {
            timeout: Duration::from_secs(2),
            max_output_bytes: 1024,
        },
        &mut missing_diag,
    )
    .expect("missing curl returns Ok(false) with diagnostics");
    assert!(!passed);
    assert!(
        missing_diag
            .iter()
            .any(|line| line.contains("failed to execute curl")),
        "missing execute diagnostic: {missing_diag:?}"
    );

    // Fake curl emits `000` on the first attempt (server still starting) and
    // `200` on the second attempt, exercising retry sleep + `000` filtering.
    let dir = tempfile::tempdir().expect("tempdir");
    let state = dir.path().join("attempt.flag");
    let retry_curl = dir.path().join("retry-curl");
    crate::platform::write_test_script(
        &retry_curl,
        &format!(
            "#!/bin/sh\nif [ -f '{}' ]; then\n  printf '200'\nelse\n  : > '{}'\n  printf '000'\nfi\n",
            state.display(),
            state.display()
        ),
    );
    let mut retry_diag = Vec::new();
    let ok = wait_for_http_with_bin(
        retry_curl.to_str().expect("utf8 path"),
        "http://127.0.0.1:8080/ready",
        200,
        Duration::from_secs(3),
        ProbeOptions {
            timeout: Duration::from_secs(2),
            max_output_bytes: 1024,
        },
        &mut retry_diag,
    )
    .expect("retry probe should succeed");
    assert!(ok);
    assert!(
        !retry_diag.iter().any(|line| line.contains("000")),
        "000 connection-refused code should not spam mismatch diagnostics: {retry_diag:?}"
    );
    assert!(
        retry_diag
            .iter()
            .any(|line| line.contains("received HTTP 200")),
        "expected HTTP 200 diagnostic: {retry_diag:?}"
    );

    // Persistent 503 exercises mismatch diagnostic across retry until timeout.
    let err_curl = dir.path().join("err-curl");
    crate::platform::write_test_script(&err_curl, "#!/bin/sh\nprintf '503'\n");
    let mut mismatch_diag = Vec::new();
    let passed = wait_for_http_with_bin(
        err_curl.to_str().expect("utf8 path"),
        "http://127.0.0.1:8080/ready",
        200,
        Duration::from_millis(100),
        ProbeOptions {
            timeout: Duration::from_secs(2),
            max_output_bytes: 1024,
        },
        &mut mismatch_diag,
    )
    .expect("503 timeout should return Ok(false)");
    assert!(!passed);
    assert!(
        mismatch_diag
            .iter()
            .any(|line| line.contains("received HTTP 503; expected 200"))
    );
    assert!(
        mismatch_diag
            .iter()
            .any(|line| line.contains("timed out waiting for HTTP 200"))
    );
}

#[test]
fn rolling_window_handles_zero_cap_oversized_chunks_and_utf8_boundaries() {
    let mut window = b"existing".to_vec();
    append_to_rolling_window(&mut window, b"more", 0);
    assert!(window.is_empty());

    // Oversized chunk with a newline aligns the kept suffix right after the newline.
    append_to_rolling_window(&mut window, b"line-one\nline-two\nready\n", 10);
    assert_eq!(window, b"ready\n");

    // Oversized chunk without any newline lands mid-character on 4-byte UTF-8
    // emojis and advances past continuation bytes to preserve UTF-8 validity.
    let emojis = "🦀🦀🦀🦀";
    append_to_rolling_window(&mut window, emojis.as_bytes(), 6);
    assert!(window.len() <= 6);
    let kept = std::str::from_utf8(&window).expect("valid UTF-8 after oversized trim");
    assert_eq!(kept, "🦀");

    // Incremental overflow in a single long UTF-8 line without newlines also
    // advances past continuation bytes instead of splitting a character.
    let mut multi = "éééé".as_bytes().to_vec(); // 8 bytes (4 x 2-byte chars)
    append_to_rolling_window(&mut multi, b"z", 6);
    assert!(multi.len() <= 6);
    let kept_multi = std::str::from_utf8(&multi).expect("valid UTF-8 after overflow drain");
    assert_eq!(kept_multi, "ééz");
}

#[cfg(unix)]
#[test]
fn log_readiness_errors_on_directory_read_and_respects_per_poll_budget() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut diag = Vec::new();
    let err = wait_for_log("READY", dir.path(), Duration::ZERO, &mut diag)
        .expect_err("reading a directory as a log file must fail");
    assert!(
        err.to_string()
            .contains("failed to read readiness log file"),
        "unexpected error: {err:#}"
    );

    // A file larger than `max_bytes_per_poll` spans multiple poll iterations
    // without sleeping between non-EOF iterations (`reached_eof = false`).
    let log_path = dir.path().join("chunked.log");
    let mut content = "0123456789abcdef\n".repeat(16);
    content.push_str("FINAL_READY_LINE\n");
    fs::write(&log_path, &content).expect("write log");

    let started = Instant::now();
    let mut budget_diag = Vec::new();
    let matched = wait_for_log_with_limits(
        "FINAL_READY_LINE",
        &log_path,
        Duration::from_secs(2),
        64,
        16,
        32,
        &mut budget_diag,
    )
    .expect("chunked log should match");
    assert!(matched);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "non-EOF budget iterations must not sleep per poll"
    );
}
