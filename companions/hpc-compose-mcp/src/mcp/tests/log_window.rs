use std::fs;

use serde_json::json;

use super::test_config;
use crate::mcp::log_window::read_bounded_log_window;
use crate::mcp::tools::McpSession;
use crate::policy::{MAX_LOG_WINDOW_BYTES, MAX_LOG_WINDOW_CALLS_PER_JOB};

#[test]
fn log_window_aligns_midline_seeks_and_advances_past_oversized_lines() {
    let tmp = tempfile::tempdir().unwrap();
    let logs_dir = tmp.path().join(".hpc-compose/9010/logs");
    fs::create_dir_all(&logs_dir).unwrap();
    let secret_log = logs_dir.join("worker.log");
    let content = "step=1 loss=2.1 HF_TOKEN=hf_123456789012345678901234\nnext=ok\n";
    fs::write(&secret_log, content).unwrap();

    // Seeking mid-line to offset=28 (immediately after `HF_TOKEN=hf_`) must
    // skip the partial line completely and emit only `next=ok`.
    let win = read_bounded_log_window(&secret_log, 28, 10).unwrap();
    assert_eq!(win.lines, vec!["next=ok"]);
    assert!(
        !win.lines.join("\n").contains("1234567890"),
        "{:?}",
        win.lines
    );
    assert_eq!(win.next_offset, content.len() as u64);
    assert_eq!(win.bytes_read, (content.len() as u64) - 28);

    let unterminated = logs_dir.join("unterminated.log");
    fs::write(&unterminated, "PASSWORD=supersecretvalue").unwrap();
    let empty = read_bounded_log_window(&unterminated, 9, 10).unwrap();
    assert!(empty.lines.is_empty(), "{:?}", empty.lines);
    assert_eq!(empty.next_offset, "PASSWORD=supersecretvalue".len() as u64);

    let oversized = logs_dir.join("oversized.log");
    let long_line = format!(
        "HF_TOKEN=hf_123456789012345678901234 {} PASSWORD=tailsecret\n",
        "a".repeat(MAX_LOG_WINDOW_BYTES + 2048)
    );
    let full = format!("{long_line}next=ok\n");
    fs::write(&oversized, &full).unwrap();

    let first = read_bounded_log_window(&oversized, 0, 10).unwrap();
    assert_eq!(first.lines.len(), 1);
    assert!(first.lines[0].contains("HF_TOKEN=<redacted>"));
    assert!(!first.lines[0].contains("hf_1234567890"));
    assert!(!first.lines[0].contains("tailsecret"));
    assert_eq!(first.next_offset, long_line.len() as u64);

    let second = read_bounded_log_window(&oversized, first.next_offset, 10).unwrap();
    assert_eq!(second.lines, vec!["next=ok"]);

    let mid_tail = read_bounded_log_window(&oversized, MAX_LOG_WINDOW_BYTES as u64, 10).unwrap();
    assert_eq!(mid_tail.lines, vec!["next=ok"]);
    assert!(!mid_tail.lines.join("\n").contains("tailsecret"));

    let mut sess = McpSession::new(test_config(
        "hpc-compose",
        tmp.path().to_path_buf(),
        Some(tmp.path().to_path_buf()),
        true,
    ));
    let resp = sess
        .call_tool(
            "log_window",
            &json!({"job_id": "9010", "service": "worker", "log_offset": 28, "max_lines": 10}),
        )
        .unwrap();
    assert_eq!(resp["data"]["lines"], json!(["next=ok"]));
    assert_eq!(resp["data"]["next_offset"], json!(content.len() as u64));
    assert!(!resp.to_string().contains("1234567890"));
}

#[test]
fn log_window_handles_crlf_eof_directories_oversized_cr_and_call_budget() {
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("archive");
    let logs_dir = archive.join("42/logs");
    fs::create_dir_all(&logs_dir).unwrap();
    let log_file = logs_dir.join("svc.log");
    fs::write(&log_file, "line1\r\nlast_no_nl\r").unwrap();

    let w1 = read_bounded_log_window(&log_file, 0, 10).unwrap();
    assert_eq!(w1.lines, vec!["line1", "last_no_nl"]);
    let w_eof = read_bounded_log_window(&log_file, 9999, 10).unwrap();
    assert!(w_eof.lines.is_empty());
    assert_eq!(w_eof.bytes_read, 0);
    assert!(read_bounded_log_window(&logs_dir, 0, 10).is_err());

    let big_log = logs_dir.join("big.log");
    let mut big = vec![b'a'; MAX_LOG_WINDOW_BYTES - 1];
    big.push(b'\r');
    big.extend_from_slice(b"tail\n");
    fs::write(&big_log, &big).unwrap();
    let w_big = read_bounded_log_window(&big_log, 0, 5).unwrap();
    assert_eq!(w_big.lines.len(), 1);
    assert!(!w_big.lines[0].ends_with('\r'));

    let mut offline = McpSession::new(test_config(
        "hpc-compose",
        tmp.path().to_path_buf(),
        Some(archive),
        true,
    ));
    for _ in 0..MAX_LOG_WINDOW_CALLS_PER_JOB {
        offline
            .call_tool(
                "log_window",
                &json!({"job_id": "42", "service": "svc", "max_lines": 1}),
            )
            .unwrap();
    }
    let budget_err = offline
        .call_tool(
            "log_window",
            &json!({"job_id": "42", "service": "svc", "max_lines": 1}),
        )
        .unwrap_err();
    assert!(budget_err.to_string().contains("budget exhausted"));
}
