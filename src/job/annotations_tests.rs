use super::*;

fn sample_triage_record(summary: &str) -> JobAnnotationRecord {
    JobAnnotationRecord {
        schema_version: ANNOTATION_SCHEMA_VERSION,
        id: "ann-1".to_string(),
        created_at_unix: 1_700_000_500,
        author: "hpc-compose-mcp".to_string(),
        kind: AnnotationKind::Triage,
        trigger: Some("phase.overrun".to_string()),
        summary: summary.to_string(),
        provenance: ProvenanceClass::Inferred,
        model_id: Some("offline-fixture".to_string()),
        citations: vec![AnnotationCitation {
            token: "energy".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(41.25),
            formatted: "41.25 Wh".to_string(),
        }],
        tool_calls: vec![AnnotationToolCallReceipt {
            call_id: "c1".to_string(),
            tool: "stats".to_string(),
            args_summary: "--summary --by-phase".to_string(),
            payload_bytes: 512,
            included_log_text: false,
            result_sha256: Some("abc123".to_string()),
        }],
        draft: None,
        snooze_until_unix: None,
    }
}

#[test]
fn numbers_by_reference_accepts_bound_citations_and_rejects_bare_digits() {
    let facts = serde_json::json!({
        "summary": { "gpu_energy_wh": 41.25 }
    });
    let ok_rec = sample_triage_record("Observed GPU energy was [ref:energy] during warmup.");
    let ok_res = verify_annotation_numbers_by_reference(&ok_rec, Some(&facts));
    assert!(ok_res.valid, "expected valid: {ok_res:?}");
    assert!(ok_res.unbound_numbers.is_empty());
    assert!(ok_res.dangling_refs.is_empty());

    let bare_rec =
        sample_triage_record("Observed GPU energy was 41.25 Wh and utilization hit 99%.");
    let bare_res = verify_annotation_numbers_by_reference(&bare_rec, Some(&facts));
    assert!(!bare_res.valid);
    assert_eq!(bare_res.unbound_numbers, vec!["41.25", "99%"]);

    let mismatch_facts = serde_json::json!({
        "summary": { "gpu_energy_wh": 12.0 }
    });
    let mm_res = verify_annotation_numbers_by_reference(&ok_rec, Some(&mismatch_facts));
    assert!(!mm_res.valid);
    assert!(
        mm_res
            .dangling_refs
            .iter()
            .any(|r| r.contains("value mismatch"))
    );

    let dangling_rec = sample_triage_record("Missing ref [ref:unknown] in prose.");
    let dang_res = verify_annotation_numbers_by_reference(&dangling_rec, Some(&facts));
    assert!(!dang_res.valid);
    assert!(
        dang_res
            .dangling_refs
            .iter()
            .any(|r| r.contains("unresolved placeholder [ref:unknown]"))
    );
}

#[test]
fn append_and_load_annotations_jsonl_round_trips_and_skips_corrupt_lines() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let path = tmp.path().join("annotations.jsonl");
    let (empty, skipped) = load_annotations_jsonl(&path).expect("missing file ok");
    assert!(empty.is_empty());
    assert_eq!(skipped, 0);

    let rec = sample_triage_record("GPU energy was [ref:energy].");
    append_annotation_jsonl(&path, &rec).expect("append");
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{not valid json}\n{\"schema_version\":999}\n")
        .unwrap();

    let (loaded, skipped) = load_annotations_jsonl(&path).expect("load");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0], rec);
    assert_eq!(skipped, 2);
    assert_eq!(ProvenanceClass::Measured.as_str(), "measured");
    assert_eq!(ProvenanceClass::Declared.as_str(), "declared");
    assert_eq!(ProvenanceClass::AppReported.as_str(), "app_reported");
    assert_eq!(ProvenanceClass::Inferred.as_str(), "inferred");
}

#[cfg(unix)]
#[test]
fn append_annotation_jsonl_enforces_owner_only_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let path = tmp.path().join("annotations.jsonl");
    let first = sample_triage_record("First note [ref:energy].");
    append_annotation_jsonl(&path, &first).expect("append first");
    let created_mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
    assert_eq!(
        created_mode, 0o600,
        "new annotations.jsonl must be created with owner-only 0o600 permissions"
    );

    // Simulate a pre-existing world-readable file and verify append tightens it.
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("loosen mode");
    let second = sample_triage_record("Second note [ref:energy].");
    append_annotation_jsonl(&path, &second).expect("append second");
    let tightened_mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
    assert_eq!(
        tightened_mode, 0o600,
        "pre-existing annotations.jsonl must be tightened to 0o600 on append"
    );

    let (loaded, skipped) = load_annotations_jsonl(&path).expect("load both");
    assert_eq!(skipped, 0);
    assert_eq!(loaded, vec![first, second]);
}

#[test]
fn checked_in_annotations_schema_matches_type_definition() {
    let mut generated =
        serde_json::to_value(schemars::schema_for!(JobAnnotationRecord)).expect("generate schema");
    if let Some(map) = generated.as_object_mut() {
        map.insert(
            "$id".to_string(),
            JsonValue::String(
                "https://nicolasschuler.github.io/hpc-compose/schema/annotations.schema.json"
                    .to_string(),
            ),
        );
    }
    let schema_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("schema/annotations.schema.json");
    if std::env::var_os("UPDATE_ANNOTATIONS_SCHEMA").is_some() {
        let pretty = format!(
            "{}\n",
            serde_json::to_string_pretty(&generated).expect("pretty schema")
        );
        fs::write(&schema_path, pretty).expect("write schema/annotations.schema.json");
    }
    let checked_in: JsonValue = serde_json::from_str(
        &fs::read_to_string(&schema_path).expect("read schema/annotations.schema.json"),
    )
    .expect("parse schema/annotations.schema.json");
    assert_eq!(
        generated, checked_in,
        "schema/annotations.schema.json drifted from JobAnnotationRecord"
    );
}

#[test]
fn citation_display_matches_mcp_conformance_cases() {
    let cases: JsonValue = serde_json::from_str(include_str!(
        "../../companions/hpc-compose-mcp/tests/fixtures/annotation_display.json"
    ))
    .unwrap();
    let run_suite = |suite: &JsonValue| {
        let facts = &suite["facts"];
        for case in suite["cases"].as_array().unwrap() {
            let mut record = sample_triage_record("Observed [ref:energy].");
            let citation = &mut record.citations[0];
            citation.json_pointer = case["pointer"].as_str().unwrap().to_string();
            citation.resolved_value = facts.pointer(&citation.json_pointer).unwrap().clone();
            citation.formatted = case["display"].as_str().unwrap().to_string();
            let result = verify_annotation_numbers_by_reference(&record, Some(facts));
            assert_eq!(
                result.valid,
                case["valid"].as_bool().unwrap(),
                "{case}: {result:?}"
            );
        }
    };
    run_suite(&cases);
    run_suite(&cases["partial_node_scope"]);
}

#[test]
fn citation_formatted_validation_rejects_fabricated_numbers_extra_numbers_and_bad_qualifiers() {
    let facts = serde_json::json!({
        "summary": {
            "gpu_energy_wh": 41.253,
            "coverage_ratio": 0.996,
            "uncovered_seconds": 0.0,
            "allocation_evidence": "complete"
        },
        "scheduler": {
            "state": "COMPLETED"
        }
    });

    // Valid rounded display string matches within display rounding tolerance.
    let mut ok_rounded = sample_triage_record("Energy was [ref:energy].");
    ok_rounded.citations[0].resolved_value = serde_json::json!(41.253);
    ok_rounded.citations[0].formatted = "41.25 Wh".to_string();
    assert!(verify_annotation_numbers_by_reference(&ok_rounded, Some(&facts)).valid);

    // Fabricated number inside formatted MUST fail even when resolved_value matches facts.
    let mut fabricated = ok_rounded.clone();
    fabricated.citations[0].formatted = "999.99 Wh".to_string();
    let fab_res = verify_annotation_numbers_by_reference(&fabricated, Some(&facts));
    assert!(!fab_res.valid);
    assert!(
        fab_res
            .dangling_refs
            .iter()
            .any(|r| r.contains("does not match resolved value"))
    );
    assert!(
        fab_res
            .dangling_refs
            .iter()
            .any(|r| r.contains("unverified placeholder [ref:energy]"))
    );

    // Extra unverified number in formatted MUST fail.
    let mut extra = ok_rounded.clone();
    extra.citations[0].formatted = "41.25 Wh (up 200%)".to_string();
    assert!(!verify_annotation_numbers_by_reference(&extra, Some(&facts)).valid);

    // Ratio field formatted as percentage passes when floor/rounded, fails if rounded to 100.0%.
    let mut ratio_ok = sample_triage_record("Uptime was [ref:cov].");
    ratio_ok.citations = vec![AnnotationCitation {
        token: "cov".to_string(),
        call_id: "c1".to_string(),
        json_pointer: "/summary/coverage_ratio".to_string(),
        provenance: ProvenanceClass::Measured,
        resolved_value: serde_json::json!(0.996),
        formatted: "99.6%".to_string(),
    }];
    assert!(verify_annotation_numbers_by_reference(&ratio_ok, Some(&facts)).valid);

    let mut ratio_100 = ratio_ok.clone();
    ratio_100.citations[0].formatted = "100.0%".to_string();
    assert!(!verify_annotation_numbers_by_reference(&ratio_100, Some(&facts)).valid);

    // Lower-bound qualifier consistency on allocation totals.
    let lb_facts = serde_json::json!({
        "summary": {
            "gpu_energy_wh": 41.25,
            "allocation_evidence": "lower_bound"
        }
    });
    let lb_missing = sample_triage_record("Energy was [ref:energy].");
    assert!(!verify_annotation_numbers_by_reference(&lb_missing, Some(&lb_facts)).valid);
    let mut lb_present = lb_missing.clone();
    lb_present.citations[0].formatted = "≥ 41.25 Wh".to_string();
    assert!(verify_annotation_numbers_by_reference(&lb_present, Some(&lb_facts)).valid);
    // Complete total with spurious lower-bound qualifier fails.
    assert!(!verify_annotation_numbers_by_reference(&lb_present, Some(&facts)).valid);

    // Missing facts_root or non-facts pointer MUST fail instead of silently passing.
    assert!(!verify_annotation_numbers_by_reference(&ok_rounded, None).valid);
    let mut unverified_ptr = sample_triage_record("Custom [ref:custom].");
    unverified_ptr.citations = vec![AnnotationCitation {
        token: "custom".to_string(),
        call_id: "c1".to_string(),
        json_pointer: "/custom/unverified".to_string(),
        provenance: ProvenanceClass::Measured,
        resolved_value: serde_json::json!(12.0),
        formatted: "12.0".to_string(),
    }];
    assert!(!verify_annotation_numbers_by_reference(&unverified_ptr, Some(&facts)).valid);

    // Non-numeric pointer smuggling a number inside formatted fails.
    let mut smuggle = sample_triage_record("State [ref:st].");
    smuggle.citations = vec![AnnotationCitation {
        token: "st".to_string(),
        call_id: "c1".to_string(),
        json_pointer: "/scheduler/state".to_string(),
        provenance: ProvenanceClass::Measured,
        resolved_value: serde_json::json!("COMPLETED"),
        formatted: "COMPLETED in 12.5s".to_string(),
    }];
    assert!(!verify_annotation_numbers_by_reference(&smuggle, Some(&facts)).valid);
}

#[test]
fn floored_percentages_non_percent_ratios_and_gapped_totals_are_enforced() {
    let check_citation = |facts: &JsonValue, pointer: &str, formatted: &str| {
        let mut rec = sample_triage_record("Observed [ref:val].");
        rec.citations = vec![AnnotationCitation {
            token: "val".to_string(),
            call_id: "c1".to_string(),
            json_pointer: pointer.to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: facts.pointer(pointer).unwrap().clone(),
            formatted: formatted.to_string(),
        }];
        verify_annotation_numbers_by_reference(&rec, Some(facts)).valid
    };

    let ratio_facts = serde_json::json!({
        "summary": {
            "coverage_ratio": 0.9999,
            "idle_ratio": 0.998,
            "full_ratio": 1.0
        }
    });
    assert!(check_citation(
        &ratio_facts,
        "/summary/coverage_ratio",
        "99.9%"
    ));
    assert!(!check_citation(
        &ratio_facts,
        "/summary/coverage_ratio",
        "100.0%"
    ));
    assert!(!check_citation(
        &ratio_facts,
        "/summary/coverage_ratio",
        "99.8%"
    ));
    assert!(check_citation(&ratio_facts, "/summary/idle_ratio", "99%"));
    assert!(!check_citation(&ratio_facts, "/summary/idle_ratio", "100%"));
    assert!(!check_citation(&ratio_facts, "/summary/idle_ratio", "98%"));
    // Non-percent ratios below 1.0 must never round up to 1.0.
    assert!(!check_citation(
        &ratio_facts,
        "/summary/coverage_ratio",
        "1.0"
    ));
    assert!(check_citation(
        &ratio_facts,
        "/summary/coverage_ratio",
        "0.9999"
    ));
    assert!(check_citation(&ratio_facts, "/summary/full_ratio", "1.0"));
    assert!(check_citation(&ratio_facts, "/summary/full_ratio", "100%"));

    // Gapped allocation total with coverage_ratio = 0.9995 (< 1.0) requires lower bound.
    let gapped_facts = serde_json::json!({
        "summary": {
            "gpu_energy_wh": 41.25,
            "coverage_ratio": 0.9995
        }
    });
    assert!(!check_citation(
        &gapped_facts,
        "/summary/gpu_energy_wh",
        "41.25 Wh"
    ));
    assert!(check_citation(
        &gapped_facts,
        "/summary/gpu_energy_wh",
        "≥ 41.25 Wh"
    ));
}

#[test]
fn numeric_scanning_handles_leading_dots_unicode_minus_scientific_and_unicode_digits() {
    let facts = serde_json::json!({
        "summary": {
            "half": 0.5,
            "delta": -42.5,
            "positive": 42.5,
            "energy": 41.253,
            "tiny": 0.000151,
            "zero": 0.0,
            "nested": { "secret": 12 }
        },
        "scheduler": {
            "state": "COMPLETED"
        }
    });
    let check = |pointer: &str, formatted: &str| {
        let mut rec = sample_triage_record("Observed [ref:v].");
        rec.citations = vec![AnnotationCitation {
            token: "v".to_string(),
            call_id: "c1".to_string(),
            json_pointer: pointer.to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: facts.pointer(pointer).unwrap().clone(),
            formatted: formatted.to_string(),
        }];
        verify_annotation_numbers_by_reference(&rec, Some(&facts)).valid
    };

    // Leading-dot decimals are recognized and cannot be smuggled.
    assert!(check("/summary/half", ".5"));
    assert!(!check("/summary/energy", "41.25 Wh (.5)"));
    assert!(!check("/scheduler/state", "COMPLETED .5s"));

    // Unicode minus (U+2212) is parsed as negative, never silently dropped as positive.
    assert!(check("/summary/delta", "\u{2212}42.5"));
    assert!(!check("/summary/positive", "\u{2212}42.5"));

    // Scientific notation: valid normalized forms pass; overflowing/zero-mantissa/denormalized fail.
    assert!(check("/summary/energy", "4.13e1"));
    assert!(check("/summary/tiny", "1.5e-4"));
    assert!(check("/summary/zero", "0e0"));
    assert!(!check("/summary/energy", "0e309"));
    assert!(!check("/summary/zero", "0e309"));
    assert!(!check("/summary/energy", "0e5"));
    assert!(!check("/summary/energy", "41.25e0"));
    assert!(!check("/summary/energy", "0.4125e2"));
    assert!(!check("/summary/energy", "1e500"));
    assert!(!check("/scheduler/state", "COMPLETED 1e500"));
    let huge_int = format!("1{}", "0".repeat(309));
    assert!(!check("/summary/energy", &huge_int));
    assert!(!check("/scheduler/state", &format!("COMPLETED {huge_int}")));

    // Non-ASCII Unicode digits/numeric characters are rejected in both prose and citations.
    for bad_prose in [
        "Observed ５０ Wh during warmup.",
        "Observed ٥٠ Wh during warmup.",
        "Observed ½ of GPU capacity.",
        "Power density reached m².",
    ] {
        let mut rec = sample_triage_record(bad_prose);
        rec.citations.clear();
        let res = verify_annotation_numbers_by_reference(&rec, Some(&facts));
        assert!(!res.valid, "expected prose '{bad_prose}' to fail");
        assert!(
            !res.unbound_numbers.is_empty(),
            "expected unbound numeric capture for '{bad_prose}': {res:?}"
        );
    }
    assert!(!check("/summary/half", "０.５"));
    assert!(!check("/scheduler/state", "COMPLETED ５０"));
    assert!(!check("/summary/nested", "value 12"));
    assert!(!check("/summary/nested", "value ５"));
}

#[test]
fn phase_conservation_and_matrix_phase_summary_totals_enforce_lower_bound_on_partial_coverage() {
    let partial_facts = serde_json::json!({
        "summary": {
            "coverage_ratio": 1.0,
            "allocation_evidence": "complete"
        },
        "phases": {
            "phases": [
                { "coverage_ratio": 0.75, "gpu_energy_wh": 10.0 }
            ],
            "conservation": {
                "gpu_energy_wh_total": 12.0,
                "main_track_gpu_energy_wh": 10.0,
                "idle_gpu_seconds_total": 25.0,
                "main_track_idle_gpu_seconds": 20.0,
                "declared_idle_gpu_seconds_total": 15.0,
                "undeclared_idle_gpu_seconds_total": 5.0
            }
        },
        "phase_summaries": [
            {
                "job_id": "101",
                "phases": {
                    "phases": [
                        { "coverage_ratio": 0.6, "gpu_energy_wh": 8.0 },
                        { "coverage_ratio": 1.0, "gpu_energy_wh": 4.0 }
                    ]
                }
            }
        ]
    });

    let check = |facts: &JsonValue, pointer: &str, formatted: &str| {
        let mut rec = sample_triage_record("Observed [ref:v].");
        rec.citations = vec![AnnotationCitation {
            token: "v".to_string(),
            call_id: "c1".to_string(),
            json_pointer: pointer.to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: facts.pointer(pointer).unwrap().clone(),
            formatted: formatted.to_string(),
        }];
        verify_annotation_numbers_by_reference(&rec, Some(facts)).valid
    };

    for (ptr, plain, lb) in [
        (
            "/phases/conservation/gpu_energy_wh_total",
            "12 Wh",
            "≥ 12 Wh",
        ),
        (
            "/phases/conservation/main_track_gpu_energy_wh",
            "10 Wh",
            "≥ 10 Wh",
        ),
        (
            "/phases/conservation/idle_gpu_seconds_total",
            "25 s",
            "≥ 25 s",
        ),
        (
            "/phases/conservation/main_track_idle_gpu_seconds",
            "20 s",
            "≥ 20 s",
        ),
        (
            "/phases/conservation/declared_idle_gpu_seconds_total",
            "15 s",
            "≥ 15 s",
        ),
        (
            "/phases/conservation/undeclared_idle_gpu_seconds_total",
            "5 s",
            "≥ 5 s",
        ),
        (
            "/phase_summaries/0/phases/phases/0/gpu_energy_wh",
            "8 Wh",
            "≥ 8 Wh",
        ),
    ] {
        assert!(
            !check(&partial_facts, ptr, plain),
            "{ptr} without lower-bound qualifier must fail on partial coverage"
        );
        assert!(
            check(&partial_facts, ptr, lb),
            "{ptr} with lower-bound qualifier must pass on partial coverage"
        );
    }

    // Complete matrix phase row passes without lower-bound qualifier.
    assert!(check(
        &partial_facts,
        "/phase_summaries/0/phases/phases/1/gpu_energy_wh",
        "4 Wh"
    ));

    // Complete single-run conservation passes without lower-bound qualifier.
    let complete_facts = serde_json::json!({
        "summary": {
            "coverage_ratio": 1.0,
            "allocation_evidence": "complete"
        },
        "phases": {
            "phases": [
                { "coverage_ratio": 1.0, "gpu_energy_wh": 10.0 }
            ],
            "conservation": {
                "gpu_energy_wh_total": 10.0
            }
        }
    });
    assert!(check(
        &complete_facts,
        "/phases/conservation/gpu_energy_wh_total",
        "10 Wh"
    ));
}

#[test]
fn load_and_append_annotations_jsonl_handle_blank_lines_and_io_errors() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let path = tmp.path().join("annotations.jsonl");
    let rec = sample_triage_record("GPU energy was [ref:energy].");
    append_annotation_jsonl(&path, &rec).expect("append");
    // Append blank lines alongside valid content to verify empty-line skipping.
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"\n   \n\t\n")
        .unwrap();
    let (loaded, skipped) = load_annotations_jsonl(&path).expect("load with blanks");
    assert_eq!(loaded.len(), 1);
    assert_eq!(skipped, 0);

    // Parent path is a regular file -> create_dir_all fails.
    let file_as_parent = tmp.path().join("not_a_dir");
    fs::write(&file_as_parent, b"blocker").unwrap();
    let bad_child = file_as_parent.join("annotations.jsonl");
    assert!(append_annotation_jsonl(&bad_child, &rec).is_err());

    // Target path is an existing directory -> OpenOptions::open fails.
    let dir_as_file = tmp.path().join("dir_target");
    fs::create_dir(&dir_as_file).unwrap();
    assert!(append_annotation_jsonl(&dir_as_file, &rec).is_err());
}

#[test]
fn verify_numbers_by_reference_covers_citation_errors_trailing_digits_and_non_numeric() {
    let facts = serde_json::json!({
        "summary": {
            "gpu_energy_wh": 41.25,
            "state": "COMPLETED",
            "label": "node 7",
            "active": true
        }
    });

    // Unknown call_id, invalid JSON pointer (missing leading '/'), and missing pointer.
    let mut bad_rec = sample_triage_record(
        "Check [ref:bad_call] [ref:bad_ptr] [ref:missing_ptr] and trailing 42",
    );
    bad_rec.citations = vec![
        AnnotationCitation {
            token: "bad_call".to_string(),
            call_id: "unknown_call".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(41.25),
            formatted: "41.25 Wh".to_string(),
        },
        AnnotationCitation {
            token: "bad_ptr".to_string(),
            call_id: "stats".to_string(),
            json_pointer: "summary/gpu_energy_wh".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(41.25),
            formatted: "41.25 Wh".to_string(),
        },
        AnnotationCitation {
            token: "missing_ptr".to_string(),
            call_id: "facts".to_string(),
            json_pointer: "/summary/does_not_exist".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(1.0),
            formatted: "1".to_string(),
        },
    ];
    let res = verify_annotation_numbers_by_reference(&bad_rec, Some(&facts));
    assert!(!res.valid);
    assert!(
        res.dangling_refs
            .iter()
            .any(|r| r.contains("unknown call_id"))
    );
    assert!(
        res.dangling_refs
            .iter()
            .any(|r| r.contains("invalid JSON pointer"))
    );
    assert!(
        res.dangling_refs
            .iter()
            .any(|r| r.contains("missing pointer"))
    );
    assert_eq!(res.unbound_numbers, vec!["42"]);

    // Non-numeric string & bool citations: exact match allowed, smuggled numbers rejected.
    let mut non_num = sample_triage_record("State [ref:st], label [ref:lbl], flag [ref:ok].");
    non_num.citations = vec![
        AnnotationCitation {
            token: "st".to_string(),
            call_id: "stats".to_string(),
            json_pointer: "/summary/state".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!("COMPLETED"),
            formatted: "COMPLETED".to_string(),
        },
        AnnotationCitation {
            token: "lbl".to_string(),
            call_id: "stats".to_string(),
            json_pointer: "/summary/label".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!("node 7"),
            formatted: "node 7".to_string(),
        },
        AnnotationCitation {
            token: "ok".to_string(),
            call_id: "stats".to_string(),
            json_pointer: "/summary/active".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(true),
            formatted: "true".to_string(),
        },
    ];
    let ok_res = verify_annotation_numbers_by_reference(&non_num, Some(&facts));
    assert!(ok_res.valid, "expected valid non-numeric refs: {ok_res:?}");

    // Injecting an unverified number into a non-numeric citation fails.
    non_num.citations[0].formatted = "COMPLETED in 99 s".to_string();
    non_num.citations[2].formatted = "true (5)".to_string();
    let bad_non_num = verify_annotation_numbers_by_reference(&non_num, Some(&facts));
    assert!(!bad_non_num.valid);
    assert!(
        bad_non_num
            .dangling_refs
            .iter()
            .any(|r| r.contains("injects unverified number"))
    );
}

#[test]
fn extract_and_validate_formatted_numbers_cover_signs_thousands_scientific_and_bounds() {
    // Thousands separators, explicit plus sign, unicode minus, leading dot, scientific notation.
    let parsed = extract_formatted_numbers("+1,234.50 and \u{2212}.5 and 2.5e+2 and 3.0e\u{2212}1")
        .expect("parse valid formats");
    assert_eq!(parsed.len(), 4);
    assert!((parsed[0].value - 1234.5).abs() < 1e-9);
    assert!((parsed[1].value - (-0.5)).abs() < 1e-9);
    assert!((parsed[2].value - 250.0).abs() < 1e-9);
    assert_eq!(parsed[2].exponent, Some(2));
    assert!((parsed[3].value - 0.3).abs() < 1e-9);
    assert_eq!(parsed[3].exponent, Some(-1));

    // Out-of-range exponent and non-finite overflow.
    assert!(
        extract_formatted_numbers("1.0e9999999999999")
            .unwrap_err()
            .contains("out-of-range exponent")
    );
    assert!(
        extract_formatted_numbers("1.0e400")
            .unwrap_err()
            .contains("not finite")
    );

    let facts = serde_json::json!({
        "summary": {
            "gpu_energy_wh": 41.25,
            "zero_val": 0.0,
            "allocation_evidence": "complete"
        }
    });
    let make_cit = |ptr: &str, val: f64, formatted: &str| AnnotationCitation {
        token: "t".to_string(),
        call_id: "stats".to_string(),
        json_pointer: ptr.to_string(),
        provenance: ProvenanceClass::Measured,
        resolved_value: serde_json::json!(val),
        formatted: formatted.to_string(),
    };

    // Empty formatted string, missing numeric value, extra unverified numbers.
    assert!(
        validate_citation_formatted(&make_cit("/summary/gpu_energy_wh", 41.25, "   "), &facts)
            .unwrap_err()
            .contains("empty")
    );
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "high energy"),
            &facts
        )
        .unwrap_err()
        .contains("missing numeric value")
    );
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "41.25 Wh (99%)"),
            &facts
        )
        .unwrap_err()
        .contains("extra unverified numbers")
    );

    // Scientific notation edge cases: valid normalized, zero mantissa matching/mismatching,
    // non-normalized mantissa, and out-of-range ULP exponent (0.0e309).
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "4.125e+1 Wh"),
            &facts
        )
        .is_ok()
    );
    assert!(
        validate_citation_formatted(&make_cit("/summary/zero_val", 0.0, "0.0e0 Wh"), &facts)
            .is_ok()
    );
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "0.0e0 Wh"),
            &facts
        )
        .unwrap_err()
        .contains("zero mantissa")
    );
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "41.25e0 Wh"),
            &facts
        )
        .unwrap_err()
        .contains("normalized scientific notation")
    );
    assert!(
        validate_citation_formatted(&make_cit("/summary/zero_val", 0.0, "0.0e310 Wh"), &facts)
            .unwrap_err()
            .contains("out-of-range scientific exponent")
    );

    // Complete allocation evidence rejects lower-bound qualifier.
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "≥ 41.25 Wh"),
            &facts
        )
        .unwrap_err()
        .contains("lower-bound qualifier on complete total")
    );

    // Missing allocation_evidence: gapped summary requires lower-bound, clean summary rejects it.
    let gapped_no_evidence = serde_json::json!({
        "summary": { "gpu_energy_wh": 41.25, "uncovered_seconds": 12.0 }
    });
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "41.25 Wh"),
            &gapped_no_evidence
        )
        .unwrap_err()
        .contains("gapped total")
    );
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, ">= 41.25 Wh"),
            &gapped_no_evidence
        )
        .is_ok()
    );

    let clean_no_evidence = serde_json::json!({
        "summary": { "gpu_energy_wh": 41.25, "coverage_ratio": 1.0 }
    });
    assert!(
        validate_citation_formatted(
            &make_cit("/summary/gpu_energy_wh", 41.25, "at least 41.25 Wh"),
            &clean_no_evidence
        )
        .unwrap_err()
        .contains("unexpected lower-bound qualifier")
    );
}

#[test]
fn phase_total_requires_lower_bound_handles_matrix_conservation_and_missing_parents() {
    let matrix_facts = serde_json::json!({
        "summary": { "coverage_ratio": 1.0 },
        "phase_summaries": {
            "run_a": {
                "phases": {
                    "phases": [
                        { "coverage_ratio": 0.75, "gpu_energy_wh": 8.0 }
                    ],
                    "conservation": {
                        "gpu_energy_wh_total": 8.0,
                        "partial_coverage_residual_gpu_energy_wh": 1.5
                    }
                }
            },
            "run_clean": {
                "phases": {
                    "phases": [
                        { "coverage_ratio": 1.0, "gpu_energy_wh": 10.0 }
                    ],
                    "conservation": {
                        "gpu_energy_wh_total": 10.0,
                        "partial_coverage_residual_gpu_energy_wh": 0.0
                    }
                }
            }
        }
    });

    assert!(phase_total_requires_lower_bound(
        "/phase_summaries/run_a/phases/conservation/gpu_energy_wh_total",
        &matrix_facts
    ));
    assert!(!phase_total_requires_lower_bound(
        "/phase_summaries/run_clean/phases/conservation/gpu_energy_wh_total",
        &matrix_facts
    ));
    // Missing parent paths return false cleanly.
    assert!(!phase_total_requires_lower_bound(
        "/phases/phases/99/gpu_energy_wh",
        &matrix_facts
    ));
    assert!(!phase_total_requires_lower_bound(
        "/phase_summaries/missing/phases/phases/0/gpu_energy_wh",
        &matrix_facts
    ));
    assert!(!phase_total_requires_lower_bound(
        "/phases/conservation/gpu_energy_wh_total",
        &matrix_facts
    ));
    assert!(!phase_total_requires_lower_bound(
        "/phase_summaries/missing/phases/conservation/gpu_energy_wh_total",
        &matrix_facts
    ));
}

#[test]
fn annotations_operator_notes_format_parsing_and_partial_scope_qualifiers() {
    let facts = serde_json::json!({
        "summary": {
            "gpu_energy_wh": 41.25,
            "gpu_energy_joules": 148500.0,
            "idle_gpu_seconds": 15.0,
            "loss_fraction": 0.25,
            "hit_rate": 0.80,
            "eval_accuracy": 0.91,
            "ratio": 0.50,
            "allocation_evidence": "partial_node_scope",
            "supports_allocation_conclusions": false
        },
        "phases": {
            "phases": [
                { "degraded_coverage": true, "coverage_ratio": 1.0, "idle_gpu_seconds": 12.0, "declared_idle_gpu_seconds": 8.0, "undeclared_idle_gpu_seconds": 4.0, "gpu_energy_joules": 1000.0 },
                { "unobserved": true, "coverage_ratio": 1.0, "gpu_energy_wh": 5.0 },
                { "uncovered_seconds": 3.0, "coverage_ratio": 1.0, "gpu_energy_wh": 6.0 }
            ],
            "conservation": {
                "gpu_energy_wh_total": 11.0,
                "partial_coverage_residual_gpu_energy_wh": 1.2
            }
        }
    });

    // 1. Human operator Note & Snooze with Declared provenance are exempt from the bare-digit wall.
    for kind in [AnnotationKind::Note, AnnotationKind::Snooze] {
        let mut op = sample_triage_record("Reviewed 2026 run: 4 GPUs idle for 30s.");
        op.kind = kind;
        op.provenance = ProvenanceClass::Declared;
        op.citations.clear();
        let res = verify_annotation_numbers_by_reference(&op, Some(&facts));
        assert!(
            res.valid,
            "{kind:?} should allow operator bare digits: {res:?}"
        );
    }

    // 2. Unclosed `[ref:unterminated` stays literal and trailing punctuation on bare digits trims cleanly.
    let mut unclosed = sample_triage_record("Saw [ref:unterminated with 42., 7-, and 9, end");
    unclosed.citations.clear();
    let res = verify_annotation_numbers_by_reference(&unclosed, Some(&facts));
    assert!(!res.valid);
    assert_eq!(res.unbound_numbers, vec!["42", "7", "9"]);

    // 3. extract_formatted_numbers: non-exponent 'e', non-thousands commas, sign after alnum.
    let parsed = extract_formatted_numbers("42 eV, 1,2 and 1,2345 on node-1 and -7.5")
        .expect("parse edge tokens");
    let vals: Vec<f64> = parsed.iter().map(|p| p.value).collect();
    assert_eq!(vals, vec![42.0, 1.0, 2.0, 1.0, 2345.0, 1.0, -7.5]);

    // 4. is_ratio_pointer recognizes ratio, _fraction, _rate, and _accuracy; has_lower_bound_qualifier variants.
    for ptr in [
        "/summary/ratio",
        "/summary/loss_fraction",
        "/summary/hit_rate",
        "/summary/eval_accuracy",
    ] {
        assert!(is_ratio_pointer(ptr), "{ptr}");
    }
    assert!(!is_ratio_pointer("/summary/gpu_energy_wh"));
    for q in [
        "≥ 10",
        ">= 10",
        "at least 10",
        "lower bound 10",
        "lower-bound 10",
    ] {
        assert!(has_lower_bound_qualifier(q), "{q}");
    }

    // 5. partial_node_scope rejects allocation totals even with a lower-bound qualifier.
    let mut partial_cit = AnnotationCitation {
        token: "e".into(),
        call_id: "stats".into(),
        json_pointer: "/summary/gpu_energy_wh".into(),
        provenance: ProvenanceClass::Measured,
        resolved_value: serde_json::json!(41.25),
        formatted: "lower-bound 41.25 Wh".into(),
    };
    assert!(
        validate_citation_formatted(&partial_cit, &facts)
            .expect_err("partial_node_scope must reject allocation totals")
            .contains("unsupported under partial_node_scope")
    );
    partial_cit.json_pointer = "/summary/idle_gpu_seconds".into();
    partial_cit.resolved_value = serde_json::json!(15.0);
    partial_cit.formatted = "at least 15 s".into();
    assert!(
        validate_citation_formatted(&partial_cit, &facts)
            .expect_err("partial_node_scope rejects idle_gpu_seconds")
            .contains("unsupported under partial_node_scope")
    );

    // 6. phase_total_requires_lower_bound across degraded_coverage, unobserved, uncovered_seconds,
    //    and conservation residual fields.
    let complete_summary_facts = serde_json::json!({
        "summary": { "coverage_ratio": 1.0, "allocation_evidence": "complete" },
        "phases": facts["phases"].clone()
    });
    for ptr in [
        "/phases/phases/0/idle_gpu_seconds",
        "/phases/phases/0/declared_idle_gpu_seconds",
        "/phases/phases/0/undeclared_idle_gpu_seconds",
        "/phases/phases/0/gpu_energy_joules",
        "/phases/phases/1/gpu_energy_wh",
        "/phases/phases/2/gpu_energy_wh",
        "/phases/conservation/gpu_energy_wh_total",
    ] {
        assert!(
            phase_total_requires_lower_bound(ptr, &complete_summary_facts),
            "expected lower-bound requirement for {ptr}"
        );
    }
    assert!(summary_is_partial(&facts["summary"]));
    assert!(summary_is_partial(&serde_json::json!({
        "supports_allocation_conclusions": false
    })));
    assert!(summary_is_partial(&serde_json::json!({
        "uncovered_seconds": 2.0
    })));
}
