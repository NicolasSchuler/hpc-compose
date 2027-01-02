use super::*;
use crate::process::DEFAULT_CLI_TIMEOUT;

fn local_options<'a>(service: &'a str, log_path: &'a Path) -> PhaseDraftOptions<'a> {
    PhaseDraftOptions {
        service,
        log_path,
        doctor: None,
    }
}

#[test]
fn extract_rule_and_phase_draft_self_verify_and_cache_by_image_and_command() {
    let log = "step=1 loss=2.45\nstep=2 loss=1.80\nstep=3 loss=1.20\n";
    let rule = ExtractRuleSpec {
        name: "train_loss".into(),
        service: "trainer".into(),
        pattern: r"step=(\d+)\s+loss=([0-9.]+)".into(),
        value_group: 2,
        x_group: Some(1),
        unit: Some("loss".into()),
        monotone: true,
    };
    let res = verify_extract_draft(&rule, log).expect("valid extract");
    assert_eq!(res.matched_count, 3);
    assert!(res.monotone_x);
    assert!(!res.truncated);
    assert_eq!(res.value_last, Some(1.2));

    let bad_log = "step=5 loss=2.45\nstep=2 loss=1.80\n";
    assert!(verify_extract_draft(&rule, bad_log).is_err());

    let tmp = tempfile::tempdir().unwrap();
    let key = DraftCacheKey::from_image_and_command("sha256:abc", "python train.py");
    assert_eq!(key.command_sha256.len(), 64);
    assert_eq!(key.file_stem().len(), CACHE_STEM_HEX_BYTES * 2);
    save_cached_draft(tmp.path(), &key, "slurm:\n  phases: []\n").unwrap();
    assert!(load_cached_draft(tmp.path(), &key).is_some());
}

#[test]
fn bounded_extract_enforces_byte_and_point_caps() {
    let mut lines = String::new();
    for i in 1..=20 {
        lines.push_str(&format!("step={i} loss=1.{i}\n"));
    }
    let rule = ExtractRuleSpec {
        name: "loss".into(),
        service: "trainer".into(),
        pattern: r"step=([0-9]+) loss=([0-9.]+)".into(),
        value_group: 2,
        x_group: Some(1),
        unit: None,
        monotone: true,
    };

    let capped_pts = run_extract_rule_bounded(
        Cursor::new(lines.as_bytes()),
        &rule,
        ExtractLimits {
            max_bytes: 8192,
            max_points: 5,
        },
        str::to_string,
    )
    .unwrap();
    assert_eq!(capped_pts.matched_count, 5);
    assert!(capped_pts.truncated);

    let capped_bytes = run_extract_rule_bounded(
        Cursor::new(lines.as_bytes()),
        &rule,
        ExtractLimits {
            max_bytes: 32,
            max_points: 100,
        },
        str::to_string,
    )
    .unwrap();
    assert!(capped_bytes.matched_count < 20);
    assert!(capped_bytes.truncated);
}

#[test]
fn bounded_extract_drops_partial_line_crossing_max_bytes_instead_of_emitting_truncated_number() {
    let log = "step=1 loss=2.5000\nstep=2 loss=1.2345\n";
    let rule = ExtractRuleSpec {
        name: "loss".into(),
        service: "trainer".into(),
        pattern: r"step=([0-9]+) loss=([0-9.]+)".into(),
        value_group: 2,
        x_group: Some(1),
        unit: None,
        monotone: true,
    };

    // Line 1 is 19 bytes ("step=1 loss=2.5000\n"). A cap of 34 bytes cuts
    // line 2 mid-number at "step=2 loss=1.2" and must NOT emit 1.2.
    let res = run_extract_rule_bounded(
        Cursor::new(log.as_bytes()),
        &rule,
        ExtractLimits {
            max_bytes: 34,
            max_points: 100,
        },
        str::to_string,
    )
    .unwrap();
    assert!(res.truncated);
    assert_eq!(res.matched_count, 1);
    assert_eq!(res.value_last, Some(2.5));

    // Exact line boundary includes complete line 1 and stops cleanly before line 2.
    let exact = run_extract_rule_bounded(
        Cursor::new(log.as_bytes()),
        &rule,
        ExtractLimits {
            max_bytes: 19,
            max_points: 100,
        },
        str::to_string,
    )
    .unwrap();
    assert!(exact.truncated);
    assert_eq!(exact.matched_count, 1);
    assert_eq!(exact.value_last, Some(2.5));

    // Complete EOF fitting exactly within max_bytes is NOT marked truncated.
    let full = run_extract_rule_bounded(
        Cursor::new(log.as_bytes()),
        &rule,
        ExtractLimits {
            max_bytes: log.len(),
            max_points: 100,
        },
        str::to_string,
    )
    .unwrap();
    assert!(!full.truncated);
    assert_eq!(full.matched_count, 2);
    assert_eq!(full.value_last, Some(1.2345));
}

#[test]
fn portable_phase_ere_rejects_pcre_escapes_and_bracket_backslashes() {
    for ok in [
        "^Loading weights",
        "^epoch[[:space:]]+[0-9]+$",
        "[[:alnum:]][[:digit:]][[:xdigit:]]",
        r"step \([0-9]+\) done",
        "[^ ]+ ready",
    ] {
        assert!(
            validate_portable_phase_ere(ok, "pattern").is_ok(),
            "expected portable ERE {ok:?} to be accepted"
        );
    }

    for bad in [
        "",
        r"step=\d+",
        r"step\s+ready",
        r"svc=\w+",
        r"(?:warmup|train)",
        r"(?i)ready",
        r"(a)\0",
        r"(a)\1",
        r"(a)\9",
        r"[\d]+",
        r"[a\\b]",
        r"[\]]",
        r"load.*?done",
        "line1\nline2",
        "[[:word:]]+",
        "[[:ascii:]]+",
        "[[:digit",
        "[[a-z]]",
        "[a[.ch.]b]",
        "[a[=e=]b]",
        "[a-z&&[^bc]]",
        "[a-z--[bc]]",
        "[a-z~~[bc]]",
    ] {
        assert!(
            validate_portable_phase_ere(bad, "pattern").is_err(),
            "expected non-portable pattern {bad:?} to be rejected"
        );
    }
}

#[test]
fn phase_overlay_escapes_dollar_signs_for_compose_interpolation() {
    let drafts = vec![
        PhaseTriggerDraft {
            name: "var".into(),
            pattern: "^step $VAR done$".into(),
        },
        PhaseTriggerDraft {
            name: "braced".into(),
            pattern: "^config ${VAR} loaded".into(),
        },
        PhaseTriggerDraft {
            name: "doubled".into(),
            pattern: "cost $$5".into(),
        },
    ];
    let yaml = phase_overlay(&drafts, "trainer").unwrap();
    let parsed: serde_norway::Value = serde_norway::from_str(&yaml).unwrap();
    let phases = match &parsed["slurm"]["phases"] {
        serde_norway::Value::Tagged(tagged) => tagged.value.as_sequence().unwrap(),
        other => panic!("expected !override tagged sequence, got {other:?}"),
    };
    assert_eq!(phases[0]["enter"]["pattern"], "^step $$VAR done$$");
    assert_eq!(phases[1]["enter"]["pattern"], "^config $${VAR} loaded");
    assert_eq!(phases[2]["enter"]["pattern"], "cost $$$$5");
}

#[test]
fn phase_draft_log_scanner_streams_with_line_and_total_byte_caps() {
    let regexes = vec![
        regex::bytes::RegexBuilder::new("^start")
            .unicode(false)
            .build()
            .unwrap(),
        regex::bytes::RegexBuilder::new("^after_long")
            .unicode(false)
            .build()
            .unwrap(),
        regex::bytes::RegexBuilder::new("^beyond_cap")
            .unicode(false)
            .build()
            .unwrap(),
    ];

    // Line 0 matches `start`, line 1 is a huge line exceeding `max_line_bytes`,
    // line 2 matches `after_long`, and line 3 sits past `max_total_bytes`.
    let mut payload = Vec::new();
    payload.extend_from_slice(b"[hpc-compose] start\n");
    payload.extend_from_slice(b"start\r\n");
    payload.extend_from_slice(&[b'x'; 200]);
    payload.push(b'\n');
    payload.extend_from_slice(b"after_long\n");
    let after_long_end = payload.len();
    payload.extend_from_slice(&[b'y'; 200]);
    payload.push(b'\n');
    payload.extend_from_slice(b"beyond_cap\n");

    let hits = scan_phase_draft_log(Cursor::new(&payload), &regexes, after_long_end, 32).unwrap();
    assert_eq!(hits[0], Some(1));
    assert!(hits[1].is_some() && hits[1] > hits[0]);
    assert_eq!(
        hits[2], None,
        "bytes past max_total_bytes must not be scanned"
    );
}

#[test]
fn proposed_phases_reject_duplicates_invalid_names_and_unfinished_lines() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("train.log");
    fs::write(&log, "first\nlast").unwrap();
    let draft = |name: &str, pattern: &str| PhaseTriggerDraft {
        name: name.into(),
        pattern: pattern.into(),
    };
    for name in ["unattributed", "invalid.name", "-invalid", &"a".repeat(65)] {
        assert!(
            verify_phases_draft(&[draft(name, "first")], &local_options("trainer", &log)).is_err()
        );
    }
    let dup = [draft("load", "first"), draft("load", "last")];
    let error = verify_phases_draft(&dup, &local_options("trainer", &log)).unwrap_err();
    assert!(error.to_string().contains("duplicate phase"));
    let end =
        verify_phases_draft(&[draft("end", "last")], &local_options("trainer", &log)).unwrap();
    assert!(!end.verified);
    assert!(end.doctor_status.is_none());
}

#[cfg(unix)]
#[test]
fn verify_phases_draft_reports_structured_doctor_status_across_failure_and_success_modes() {
    use std::time::Instant;

    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("trainer.log");
    let spec_path = tmp.path().join("compose.yaml");
    fs::write(&log_path, "Loading weights\nEval done\n").unwrap();
    fs::write(&spec_path, "services: {}\n").unwrap();
    let drafts = vec![
        PhaseTriggerDraft {
            name: "load".into(),
            pattern: "^Loading weights".into(),
        },
        PhaseTriggerDraft {
            name: "eval".into(),
            pattern: "^Eval done".into(),
        },
    ];

    let run_doctor = |bin: &str, timeout: Duration| {
        verify_phases_draft(
            &drafts,
            &PhaseDraftOptions {
                service: "trainer",
                log_path: &log_path,
                doctor: Some(DoctorCheckTarget {
                    hpc_compose_bin: bin,
                    compose_spec: &spec_path,
                    timeout,
                }),
            },
        )
        .unwrap()
    };

    // Missing binary fails closed with structured detail.
    let missing = run_doctor("/nonexistent/hpc-compose-bin", DEFAULT_CLI_TIMEOUT);
    assert!(!missing.verified);
    assert!(missing.summary.contains("doctor_phases_ok=false"));
    let missing_status = missing.doctor_status.as_ref().unwrap();
    assert!(!missing_status.ok);
    assert!(missing_status.detail.contains("failed to execute"));

    // Hung doctor subprocess is killed cleanly on timeout with structured detail.
    let hung = tmp.path().join("fake-doctor-hung.sh");
    write_test_script(&hung, "#!/bin/sh\nsleep 30\n");
    let t0 = Instant::now();
    let timed_out = run_doctor(hung.to_str().unwrap(), Duration::from_millis(120));
    assert!(t0.elapsed() < Duration::from_secs(5));
    assert!(!timed_out.verified);
    let to_status = timed_out.doctor_status.as_ref().unwrap();
    assert!(!to_status.ok);
    assert!(to_status.detail.contains("timed out"), "{to_status:?}");

    // Non-zero exit fails closed with exit status detail.
    let failing = tmp.path().join("fake-doctor-exit.sh");
    write_test_script(&failing, "#!/bin/sh\nexit 2\n");
    let exit_res = run_doctor(failing.to_str().unwrap(), DEFAULT_CLI_TIMEOUT);
    assert!(!exit_res.verified);
    assert!(
        exit_res
            .doctor_status
            .as_ref()
            .unwrap()
            .detail
            .contains("exited with")
    );

    // Fake doctor script exiting 0 with missing transitions fails closed.
    let bad_ok = tmp.path().join("fake-doctor-false.sh");
    write_test_script(&bad_ok, "#!/bin/sh\necho '{\"ok\":false}'\n");
    let res_false = run_doctor(bad_ok.to_str().unwrap(), DEFAULT_CLI_TIMEOUT);
    assert!(!res_false.verified);
    assert!(
        res_false
            .doctor_status
            .as_ref()
            .unwrap()
            .detail
            .contains("missing transitions")
    );

    // A successful response for unrelated phases does not verify this draft.
    let unrelated = tmp.path().join("fake-doctor-unrelated.sh");
    write_test_script(
        &unrelated,
        "#!/bin/sh\necho '{\"schema_version\":1,\"ok\":true,\"service\":\"other\",\"declared_log_phases\":[],\"unmatched_phases\":[],\"transitions\":[]}'\n",
    );
    let res_unrelated = run_doctor(unrelated.to_str().unwrap(), DEFAULT_CLI_TIMEOUT);
    assert!(!res_unrelated.verified);
    assert!(
        res_unrelated
            .doctor_status
            .as_ref()
            .unwrap()
            .detail
            .contains("did not confirm")
    );

    // Doctor receives the generated file as a second -f and confirms all transitions.
    let good = tmp.path().join("fake-doctor-ok.sh");
    write_test_script(
        &good,
        r#"#!/bin/sh
set -eu
[ "$3" = "-f" ] && [ "$5" = "-f" ] && [ "$4" != "$6" ]
grep -Fq 'phases: !override' "$6"
grep -Fq 'name: load' "$6"
grep -Fq '^Eval done' "$6"
echo '{"schema_version":1,"ok":true,"service":"trainer","declared_log_phases":["load","eval"],"unmatched_phases":[],"transitions":[{"event":"entered","trigger_type":"log","phase":"load"},{"event":"entered","trigger_type":"log","phase":"eval"}]}'
"#,
    );
    let res_ok = run_doctor(good.to_str().unwrap(), DEFAULT_CLI_TIMEOUT);
    assert!(res_ok.verified);
    assert!(res_ok.summary.contains("doctor_phases_ok=true"));
    assert_eq!(
        res_ok.doctor_status,
        Some(DoctorVerificationStatus {
            ok: true,
            detail: "confirmed".to_string(),
        })
    );
}

#[cfg(unix)]
fn write_test_script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;

    #[cfg(target_os = "macos")]
    {
        use std::sync::atomic::{AtomicU64, Ordering};
        static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
        if body.starts_with("#!/bin/sh\n") {
            let cache_dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
            if fs::create_dir_all(&cache_dir).is_ok()
                && fs::symlink_metadata(&cache_dir)
                    .map(|m| m.is_dir())
                    .unwrap_or(false)
                && fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o700)).is_ok()
            {
                let tramp = cache_dir.join("tramp-sh");
                if fs::symlink_metadata(&tramp).is_err() {
                    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
                    let tmp = cache_dir.join(format!(".tramp-sh.tmp.{}.{seq}", std::process::id()));
                    if fs::write(&tmp, "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n").is_ok()
                        && fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755)).is_ok()
                    {
                        let _ = fs::hard_link(&tmp, &tramp).or_else(|_| fs::rename(&tmp, &tramp));
                    }
                    let _ = fs::remove_file(&tmp);
                }
                let mut body_os = path.as_os_str().to_os_string();
                body_os.push(".body");
                let body_path = std::path::PathBuf::from(body_os);
                if fs::write(&body_path, body).is_ok()
                    && fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644)).is_ok()
                {
                    let _ = fs::remove_file(path);
                    if fs::hard_link(&tramp, path).is_ok()
                        || std::os::unix::fs::symlink(&tramp, path).is_ok()
                    {
                        return;
                    }
                    let _ = fs::remove_file(&body_path);
                }
            }
        }
    }
    let _ = fs::remove_file(path);
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn extract_rule_validates_capture_groups_defaults_and_empty_matches() {
    let rule: ExtractRuleSpec = serde_json::from_value(serde_json::json!({
        "name": "loss",
        "service": "trainer",
        "pattern": "loss=([0-9.]+)"
    }))
    .unwrap();
    assert_eq!(rule.value_group, 1);

    // When x_group is None, x defaults to 1-indexed line numbers.
    let res = run_extract_rule(&rule, "loss=2.0\nnoise\nloss=1.5\n").unwrap();
    assert_eq!(res.matched_count, 2);
    assert_eq!(res.series[0].x, 1.0);
    assert_eq!(res.series[1].x, 3.0);
    assert!(res.monotone_x);

    // Zero matches fail verify_extract_draft.
    let zero_err = verify_extract_draft(&rule, "nothing to see here\n").unwrap_err();
    assert!(zero_err.to_string().contains("matched 0 lines"));

    // Invalid value_group (0 or out of range) is rejected.
    for bad_vg in [0, 2] {
        let mut bad = rule.clone();
        bad.value_group = bad_vg;
        let err = run_extract_rule(&bad, "loss=1.0\n").unwrap_err();
        assert!(err.to_string().contains("value_group"), "{err}");
    }

    // Invalid x_group (Some(0) or out of range) is rejected.
    for bad_xg in [0, 2] {
        let mut bad = rule.clone();
        bad.x_group = Some(bad_xg);
        let err = run_extract_rule(&bad, "loss=1.0\n").unwrap_err();
        assert!(err.to_string().contains("x_group"), "{err}");
    }
}

#[test]
fn portable_phase_ere_rejects_null_trailing_backslash_and_all_escape_classes() {
    for bad in [
        "abc\0def",
        "trailing\\",
        r"\bword\b",
        r"\Bmid",
        r"\Astart",
        r"end\z",
        r"end\Z",
        r"\p{L}",
        r"\P{N}",
        r"\x41",
        r"\u0041",
        r"\U00000041",
        r"line\nbreak",
        r"cr\r",
        r"tab\t",
        r"\k",
        r"\a",
        "(unclosed",
    ] {
        assert!(
            validate_portable_phase_ere(bad, "pattern").is_err(),
            "expected {bad:?} to be rejected"
        );
    }

    // Escaped metacharacters are allowed in both POSIX ERE and Rust regex.
    for ok in [r"v1\.0", r"a\+b", r"a\\b", r"foo\*bar"] {
        assert!(
            validate_portable_phase_ere(ok, "pattern").is_ok(),
            "expected {ok:?} to be accepted"
        );
    }
}

#[test]
fn phase_draft_log_scanner_handles_interrupted_errors_and_small_chunks() {
    struct FlakyReader<'a> {
        data: &'a [u8],
        pos: usize,
        chunk: usize,
        injected_eintr: bool,
        fail_at_end: bool,
    }

    impl std::io::Read for FlakyReader<'_> {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            unreachable!()
        }
    }

    impl BufRead for FlakyReader<'_> {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            if !self.injected_eintr {
                self.injected_eintr = true;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "retry",
                ));
            }
            if self.pos >= self.data.len() {
                if self.fail_at_end {
                    return Err(std::io::Error::other("disk error"));
                }
                return Ok(&[]);
            }
            let end = (self.pos + self.chunk).min(self.data.len());
            Ok(&self.data[self.pos..end])
        }

        fn consume(&mut self, amt: usize) {
            self.pos = (self.pos + amt).min(self.data.len());
        }
    }

    let re = vec![
        regex::bytes::RegexBuilder::new("^match_me")
            .unicode(false)
            .build()
            .unwrap(),
        regex::bytes::RegexBuilder::new("^never_found")
            .unicode(false)
            .build()
            .unwrap(),
    ];

    // Chunk size 4 splits lines across fill_buf calls, including an overlong line.
    let payload = b"0123456789abcdef_overlong_line\nmatch_me_now\n";
    let hits = scan_phase_draft_log(
        FlakyReader {
            data: payload,
            pos: 0,
            chunk: 4,
            injected_eintr: false,
            fail_at_end: false,
        },
        &re,
        1024,
        10,
    )
    .unwrap();
    assert_eq!(hits[0], Some(1));
    assert_eq!(hits[1], None);

    // Fatal I/O errors propagate cleanly.
    let err = scan_phase_draft_log(
        FlakyReader {
            data: b"no_match\n",
            pos: 0,
            chunk: 4,
            injected_eintr: false,
            fail_at_end: true,
        },
        &re,
        1024,
        32,
    )
    .unwrap_err();
    assert!(err.to_string().contains("disk error"));
}

#[cfg(unix)]
#[test]
fn verify_phases_draft_edge_cases_and_doctor_json_failures() {
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("trainer.log");
    let spec_path = tmp.path().join("compose.yaml");
    fs::write(&log_path, "second phase\nfirst phase\n").unwrap();
    fs::write(&spec_path, "services: {}\n").unwrap();

    let draft = |name: &str, pattern: &str| PhaseTriggerDraft {
        name: name.into(),
        pattern: pattern.into(),
    };

    // Empty drafts rejected.
    assert!(verify_phases_draft(&[], &local_options("trainer", &log_path)).is_err());

    // Non-regular file (directory) rejected.
    let dir_err = verify_phases_draft(
        &[draft("p1", "^first")],
        &local_options("trainer", tmp.path()),
    )
    .unwrap_err();
    assert!(dir_err.to_string().contains("not a regular file"));

    // Out-of-order phase matches yield verified=false.
    let out_of_order = verify_phases_draft(
        &[draft("first", "^first"), draft("second", "^second")],
        &local_options("trainer", &log_path),
    )
    .unwrap();
    assert!(!out_of_order.verified);
    assert!(out_of_order.summary.contains("ordered=false"));

    // Partial doctor args (only bin or only spec) are rejected by DoctorCheckTarget::from_optional.
    assert!(
        DoctorCheckTarget::from_optional(Some("hpc-compose"), None, DEFAULT_CLI_TIMEOUT).is_err()
    );
    assert!(DoctorCheckTarget::from_optional(None, Some(&spec_path), DEFAULT_CLI_TIMEOUT).is_err());
    assert!(
        DoctorCheckTarget::from_optional(None, None, DEFAULT_CLI_TIMEOUT)
            .unwrap()
            .is_none()
    );

    // Fake doctor returning invalid JSON fails closed with detail.
    let bad_json = tmp.path().join("fake-doctor-bad-json.sh");
    write_test_script(&bad_json, "#!/bin/sh\necho 'not-json'\n");
    let res = verify_phases_draft(
        &[draft("second", "^second"), draft("first", "^first")],
        &PhaseDraftOptions {
            service: "trainer",
            log_path: &log_path,
            doctor: Some(DoctorCheckTarget {
                hpc_compose_bin: bad_json.to_str().unwrap(),
                compose_spec: &spec_path,
                timeout: DEFAULT_CLI_TIMEOUT,
            }),
        },
    )
    .unwrap();
    assert!(!res.verified);
    assert!(res.summary.contains("doctor_phases_ok=false"));
    assert!(
        res.doctor_status
            .as_ref()
            .unwrap()
            .detail
            .contains("invalid JSON")
    );
}
