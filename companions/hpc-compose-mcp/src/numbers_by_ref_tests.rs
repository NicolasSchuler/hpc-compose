use super::*;

#[test]
fn rejects_bare_numbers_wrong_pointers_and_unqualified_partial_coverage() {
    let mut results = BTreeMap::new();
    results.insert(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "gpu_energy_wh": 42.5,
                "coverage_ratio": 0.72,
                "allocation_evidence": "lower_bound",
                "idle_gpu_seconds": null
            }
        }),
    );

    let ok = CandidateExplanation {
        summary: "Partial lower-bound GPU energy was [ref:e] while idle was [ref:i].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![
            EvidenceCitation {
                token: "e".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(42.5),
                formatted: "≥42.5 Wh".to_string(),
                marked_lower_bound: true,
            },
            EvidenceCitation {
                token: "i".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/idle_gpu_seconds".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: JsonValue::Null,
                formatted: "not observed".to_string(),
                marked_lower_bound: false,
            },
        ],
    };
    assert!(verify_numbers_by_reference(&ok, &results).valid);

    let forged = CandidateExplanation {
        summary: "Energy was 0.01 Wh (forged).".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: Vec::new(),
    };
    let f_res = verify_numbers_by_reference(&forged, &results);
    assert!(!f_res.valid);
    assert_eq!(f_res.unbound_numbers, vec!["0.01"]);

    let unqualified = CandidateExplanation {
        summary: "Energy was [ref:e].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "e".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(42.5),
            formatted: "42.5 Wh".to_string(),
            marked_lower_bound: false,
        }],
    };
    let u_res = verify_numbers_by_reference(&unqualified, &results);
    assert!(!u_res.valid);
    assert!(!u_res.coverage_violations.is_empty());
}

#[test]
fn rejects_fabricated_formatted_text_marked_lower_bound_spoof_and_duplicate_tokens() {
    let mut results = BTreeMap::new();
    results.insert(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "gpu_energy_wh": 42.5,
                "gpu_energy_joules": 153000.0,
                "idle_gpu_seconds": 12.0,
                "coverage_ratio": 0.68,
                "allocation_evidence": "lower_bound",
                "wall_seconds": 1000000
            },
            "phases": {
                "phases": [
                    {
                        "name": "train",
                        "gpu_energy_wh": 30.0,
                        "gpu_energy_joules": 108000.0,
                        "coverage_ratio": 0.70,
                        "degraded_coverage": true
                    }
                ]
            }
        }),
    );

    // Fabricated number inside `formatted` while `resolved_value` matches actual.
    let fabricated_fmt = CandidateExplanation {
        summary: "Energy was [ref:e].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "e".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(42.5),
            formatted: "≥0.01 Wh".to_string(),
            marked_lower_bound: true,
        }],
    };
    let res = verify_numbers_by_reference(&fabricated_fmt, &results);
    assert!(!res.valid);
    assert!(!res.dangling_refs.is_empty());

    // Extra fabricated number appended to `formatted`.
    let extra_num = CandidateExplanation {
        summary: "Energy was [ref:e].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "e".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(42.5),
            formatted: "≥42.5 Wh (saved 50%)".to_string(),
            marked_lower_bound: true,
        }],
    };
    assert!(!verify_numbers_by_reference(&extra_num, &results).valid);

    // `marked_lower_bound: true` without `≥` or "lower bound" in `formatted`.
    let spoofed_lb = CandidateExplanation {
        summary: "Energy was [ref:e].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "e".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(42.5),
            formatted: "42.5 Wh".to_string(),
            marked_lower_bound: true,
        }],
    };
    let lb_res = verify_numbers_by_reference(&spoofed_lb, &results);
    assert!(!lb_res.valid);
    assert!(!lb_res.coverage_violations.is_empty());

    // Exact integer equality: 1000000 != 1000001 (must NOT pass 1e-5 float tolerance).
    let int_mismatch = CandidateExplanation {
        summary: "Wall was [ref:w].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "w".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/wall_seconds".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(1000001),
            formatted: "1000001 s".to_string(),
            marked_lower_bound: false,
        }],
    };
    let int_res = verify_numbers_by_reference(&int_mismatch, &results);
    assert!(!int_res.valid);
    assert!(
        int_res
            .dangling_refs
            .iter()
            .any(|m| m.contains("references an invalid citation"))
    );

    // Duplicate citation tokens rejected.
    let dup_tok = CandidateExplanation {
        summary: "Wall was [ref:w].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![
            EvidenceCitation {
                token: "w".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/wall_seconds".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(1000000),
                formatted: "1000000 s".to_string(),
                marked_lower_bound: false,
            },
            EvidenceCitation {
                token: "w".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/wall_seconds".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(1000000),
                formatted: "1000000 s".to_string(),
                marked_lower_bound: false,
            },
        ],
    };
    let dup_res = verify_numbers_by_reference(&dup_tok, &results);
    assert!(!dup_res.valid);
    assert!(
        dup_res
            .dangling_refs
            .iter()
            .any(|m| m.contains("duplicate citation token"))
    );

    // Lower-bound enforcement across gpu_energy_joules, idle_gpu_seconds, and per-phase energy.
    for (ptr, val, fmt) in [
        (
            "/summary/gpu_energy_joules",
            serde_json::json!(153000.0),
            "153000 J",
        ),
        (
            "/summary/idle_gpu_seconds",
            serde_json::json!(12.0),
            "12.0 s",
        ),
        (
            "/phases/phases/0/gpu_energy_wh",
            serde_json::json!(30.0),
            "30.0 Wh",
        ),
        (
            "/phases/phases/0/gpu_energy_joules",
            serde_json::json!(108000.0),
            "108000 J",
        ),
    ] {
        let unqual = CandidateExplanation {
            summary: "Observed [ref:x].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "x".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: val.clone(),
                formatted: fmt.to_string(),
                marked_lower_bound: false,
            }],
        };
        let res = verify_numbers_by_reference(&unqual, &results);
        assert!(
            !res.valid && !res.coverage_violations.is_empty(),
            "expected lower-bound coverage violation for {ptr}"
        );

        let qual = CandidateExplanation {
            summary: "Observed [ref:x].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "x".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: val,
                formatted: format!("≥{fmt}"),
                marked_lower_bound: true,
            }],
        };
        let qres = verify_numbers_by_reference(&qual, &results);
        assert!(
            qres.valid,
            "expected qualified lower bound to pass for {ptr}: {qres:#?}"
        );
    }
}

#[test]
fn partial_node_scope_blocks_all_allocation_totals_and_supports_legacy_fallback() {
    let mut partial = BTreeMap::new();
    partial.insert(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "allocation_evidence": "partial_node_scope",
                "gpu_energy_wh": 42.5,
                "gpu_energy_joules": 153000.0,
                "idle_gpu_seconds": 10.0
            }
        }),
    );
    for (ptr, val, fmt) in [
        (
            "/summary/gpu_energy_wh",
            serde_json::json!(42.5),
            "≥42.5 Wh",
        ),
        (
            "/summary/gpu_energy_joules",
            serde_json::json!(153000.0),
            "≥153000 J",
        ),
        (
            "/summary/idle_gpu_seconds",
            serde_json::json!(10.0),
            "≥10.0 s",
        ),
    ] {
        let claim = CandidateExplanation {
            summary: "Total was [ref:t].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "t".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: val,
                formatted: fmt.to_string(),
                marked_lower_bound: true,
            }],
        };
        let res = verify_numbers_by_reference(&claim, &partial);
        assert!(
            !res.valid && !res.coverage_violations.is_empty(),
            "expected partial_node_scope rejection for {ptr}: {res:?}"
        );
    }

    // Legacy fallback when `allocation_evidence` is absent.
    let mut legacy = BTreeMap::new();
    legacy.insert(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "supports_allocation_conclusions": false,
                "gpu_energy_wh": 42.5,
                "idle_gpu_seconds": 10.0
            }
        }),
    );
    for (ptr, val, fmt) in [
        (
            "/summary/gpu_energy_wh",
            serde_json::json!(42.5),
            "≥42.5 Wh",
        ),
        (
            "/summary/idle_gpu_seconds",
            serde_json::json!(10.0),
            "≥10.0 s",
        ),
    ] {
        let claim = CandidateExplanation {
            summary: "Total was [ref:t].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "t".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: val,
                formatted: fmt.to_string(),
                marked_lower_bound: true,
            }],
        };
        let lres = verify_numbers_by_reference(&claim, &legacy);
        assert!(!lres.valid && !lres.coverage_violations.is_empty());
    }
}

#[test]
fn citation_display_matches_core_conformance_cases() {
    let cases: JsonValue =
        serde_json::from_str(include_str!("../tests/fixtures/annotation_display.json")).unwrap();
    for suite in [&cases, &cases["partial_node_scope"]] {
        let results = BTreeMap::from([("c1".to_string(), suite["facts"].clone())]);
        for case in suite["cases"].as_array().unwrap() {
            let pointer = case["pointer"].as_str().unwrap();
            let display = case["display"].as_str().unwrap();
            let candidate = CandidateExplanation {
                summary: "Observed [ref:total].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "total".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: pointer.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: results["c1"].pointer(pointer).unwrap().clone(),
                    formatted: display.to_string(),
                    marked_lower_bound: display.contains('≥'),
                }],
            };
            let result = verify_numbers_by_reference(&candidate, &results);
            assert_eq!(
                result.valid,
                case["valid"].as_bool().unwrap(),
                "{case}: {result:?}"
            );
        }
    }
}

#[test]
fn ratio_and_percentage_pointers_validate_scaling_and_string_smuggling() {
    let mut results = BTreeMap::new();
    results.insert(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "coverage_ratio": 0.68,
                "gpu_util_pct": { "mean": 84.5 },
                "status_label": "COMPLETED"
            }
        }),
    );

    let valid_ratio = CandidateExplanation {
        summary: "Coverage [ref:cov] and mean GPU util [ref:gpu].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![
            EvidenceCitation {
                token: "cov".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/coverage_ratio".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(0.68),
                formatted: "68.0%".to_string(),
                marked_lower_bound: false,
            },
            EvidenceCitation {
                token: "gpu".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/gpu_util_pct/mean".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(84.5),
                formatted: "84.5%".to_string(),
                marked_lower_bound: false,
            },
        ],
    };
    assert!(verify_numbers_by_reference(&valid_ratio, &results).valid);

    let bad_ratio = CandidateExplanation {
        summary: "Coverage [ref:cov].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "cov".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/coverage_ratio".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(0.68),
            formatted: "0.68%".to_string(),
            marked_lower_bound: false,
        }],
    };
    assert!(!verify_numbers_by_reference(&bad_ratio, &results).valid);

    let smuggled_in_string = CandidateExplanation {
        summary: "Status [ref:st].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "st".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/status_label".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!("COMPLETED"),
            formatted: "COMPLETED (0.01 Wh)".to_string(),
            marked_lower_bound: false,
        }],
    };
    assert!(!verify_numbers_by_reference(&smuggled_in_string, &results).valid);
}

#[test]
fn rejects_scientific_notation_tolerance_blowup_overflow_and_exact_int_forgery() {
    let results = BTreeMap::from([(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "gpu_energy_wh": 42.5,
                "zero_metric": 0.0,
                "wall_seconds": 1000001,
                "exact_joules": 153000,
                "coverage_ratio": 1.0,
                "allocation_evidence": "complete"
            }
        }),
    )]);

    for (ptr, val, bad_fmt) in [
        (
            "/summary/gpu_energy_wh",
            serde_json::json!(42.5),
            "0e309 Wh",
        ),
        ("/summary/gpu_energy_wh", serde_json::json!(42.5), "0e2 Wh"),
        (
            "/summary/gpu_energy_wh",
            serde_json::json!(42.5),
            "0.0e-2147483648 Wh",
        ),
        (
            "/summary/gpu_energy_wh",
            serde_json::json!(42.5),
            "1.0e-2147483648 Wh",
        ),
        (
            "/summary/zero_metric",
            serde_json::json!(0.0),
            "0.0e-2147483648 Wh",
        ),
        ("/summary/zero_metric", serde_json::json!(0.0), "0e309 Wh"),
        ("/summary/zero_metric", serde_json::json!(0.0), "0e2 Wh"),
        ("/summary/wall_seconds", serde_json::json!(1000001), "1e6 s"),
        (
            "/summary/wall_seconds",
            serde_json::json!(1000001),
            "1.0e6 s",
        ),
    ] {
        let cand = CandidateExplanation {
            summary: "Observed [ref:v].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "v".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: val,
                formatted: bad_fmt.to_string(),
                marked_lower_bound: false,
            }],
        };
        let outcome = verify_numbers_by_reference(&cand, &results);
        assert!(
            !outcome.valid,
            "expected scientific forgery {bad_fmt:?} for {ptr} to fail: {outcome:?}"
        );
    }

    // Valid normalized scientific notation matching exact integer passes.
    let exact_sci = CandidateExplanation {
        summary: "Observed [ref:j].".to_string(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![EvidenceCitation {
            token: "j".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/exact_joules".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(153000),
            formatted: "1.53e5 J".to_string(),
            marked_lower_bound: false,
        }],
    };
    assert!(verify_numbers_by_reference(&exact_sci, &results).valid);
}

#[test]
fn rejects_composite_object_and_array_citations() {
    let results = BTreeMap::from([(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "gpu_energy_wh": 42.5,
                "coverage_ratio": 0.50,
                "allocation_evidence": "lower_bound"
            },
            "phases": {
                "phases": [
                    {
                        "name": "train",
                        "gpu_energy_wh": 30.0,
                        "coverage_ratio": 0.50
                    }
                ]
            }
        }),
    )]);

    for (ptr, fmt) in [
        ("/summary", "42.5 Wh"),
        ("/phases/phases/0", "30.0 Wh"),
        ("/phases/phases", "30.0 Wh"),
    ] {
        let actual = results["c1"].pointer(ptr).unwrap().clone();
        let cand = CandidateExplanation {
            summary: "Observed [ref:c].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "c".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: actual,
                formatted: fmt.to_string(),
                marked_lower_bound: false,
            }],
        };
        let outcome = verify_numbers_by_reference(&cand, &results);
        assert!(
            !outcome.valid && !outcome.dangling_refs.is_empty(),
            "expected composite citation {ptr} to be rejected: {outcome:?}"
        );
    }
}

#[test]
fn handles_leading_dot_unicode_minus_nonfinite_and_unicode_digits() {
    let results = BTreeMap::from([(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "half": 0.5,
                "neg_half": -0.5,
                "neg_energy": -42.5,
                "pos_energy": 42.5,
                "five": 5.0,
                "fifty": 50.0,
                "tiny_ratio": 0.005,
                "half_ratio": 0.5,
                "coverage_ratio": 1.0,
                "allocation_evidence": "complete"
            }
        }),
    )]);

    let check = |ptr: &str, fmt: &str| -> bool {
        let val = results["c1"].pointer(ptr).unwrap().clone();
        let cand = CandidateExplanation {
            summary: "Observed [ref:x].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "x".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: val,
                formatted: fmt.to_string(),
                marked_lower_bound: false,
            }],
        };
        verify_numbers_by_reference(&cand, &results).valid
    };

    // Leading-dot decimals and Unicode minus parse accurately.
    assert!(check("/summary/half", ".5 Wh"));
    assert!(!check("/summary/five", ".5 Wh"));
    assert!(check("/summary/neg_half", "-.50 Wh"));
    assert!(!check("/summary/fifty", "-.50 Wh"));
    assert!(check("/summary/tiny_ratio", ".50%"));
    assert!(!check("/summary/half_ratio", ".50%"));
    assert!(check("/summary/neg_energy", "\u{2212}42.5 Wh"));
    assert!(!check("/summary/pos_energy", "\u{2212}42.5 Wh"));

    // Non-finite tokens (1e500, 310-digit integer) fail instead of being silently dropped.
    assert!(!check("/summary/pos_energy", "42.5 Wh (1e500)"));
    assert!(!check("/summary/pos_energy", "1e500 Wh"));
    let huge_int = format!("42.5 Wh ({})", "9".repeat(310));
    assert!(!check("/summary/pos_energy", &huge_int));

    // Non-ASCII numeric characters rejected in `formatted`...
    assert!(!check("/summary/pos_energy", "42.5 Wh (５０%)"));
    assert!(!check("/summary/pos_energy", "４２.５ Wh"));
    assert!(!check("/summary/pos_energy", "42.5 Wh (٠.٠١)"));
    assert!(!check("/summary/pos_energy", "42.5 Wh²"));
    assert!(!check("/summary/pos_energy", "42.5 Wh ½"));

    // ...and rejected in free prose (`unbound_numbers`).
    for prose in [
        "Energy was ０.０１ Wh.",
        "Utilization improved by ５０%.",
        "Dropped ٠.٠١ s.",
        "Cut runtime by ½.",
        "Scaled as n².",
    ] {
        let cand = CandidateExplanation {
            summary: prose.to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: Vec::new(),
        };
        let outcome = verify_numbers_by_reference(&cand, &results);
        assert!(
            !outcome.valid && !outcome.unbound_numbers.is_empty(),
            "expected Unicode digits in {prose:?} to fail: {outcome:?}"
        );
    }
}

#[test]
fn enforces_phase_summaries_conservation_uncovered_and_floored_percentages() {
    let results = BTreeMap::from([(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "gpu_energy_wh": 42.5,
                "coverage_ratio": 0.9995,
                "uncovered_seconds": 0.0,
                "allocation_evidence": "complete"
            },
            "phases": {
                "phases": [
                    { "name": "train", "coverage_ratio": 0.998, "gpu_energy_wh": 30.0 }
                ],
                "conservation": {
                    "gpu_energy_wh_total": 42.5,
                    "main_track_gpu_energy_wh": 30.0,
                    "idle_gpu_seconds_total": 12.0,
                    "main_track_idle_gpu_seconds": 10.0,
                    "declared_idle_gpu_seconds_total": 6.0,
                    "undeclared_idle_gpu_seconds_total": 4.0
                }
            },
            "phase_summaries": [
                {
                    "job_id": "5001",
                    "phases": {
                        "phases": [
                            { "name": "train", "coverage_ratio": 0.70, "gpu_energy_wh": 25.0 }
                        ],
                        "conservation": {
                            "gpu_energy_wh_total": 25.0
                        }
                    }
                }
            ]
        }),
    )]);

    let check = |res: &BTreeMap<String, JsonValue>, ptr: &str, fmt: &str, lb: bool| -> bool {
        let val = res["c1"].pointer(ptr).unwrap().clone();
        let cand = CandidateExplanation {
            summary: "Observed [ref:v].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "v".to_string(),
                call_id: "c1".to_string(),
                json_pointer: ptr.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: val,
                formatted: fmt.to_string(),
                marked_lower_bound: lb,
            }],
        };
        verify_numbers_by_reference(&cand, res).valid
    };

    // coverage_ratio 0.9995 (< 1.0) triggers summary_lower_bound.
    assert!(!check(&results, "/summary/gpu_energy_wh", "42.5 Wh", false));
    assert!(check(&results, "/summary/gpu_energy_wh", "≥42.5 Wh", true));

    // uncovered_seconds > 0.0 triggers summary_lower_bound even without coverage_ratio.
    let uncovered_only = BTreeMap::from([(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "gpu_energy_wh": 42.5,
                "uncovered_seconds": 2.5
            }
        }),
    )]);
    assert!(!check(
        &uncovered_only,
        "/summary/gpu_energy_wh",
        "42.5 Wh",
        false
    ));
    assert!(check(
        &uncovered_only,
        "/summary/gpu_energy_wh",
        "≥42.5 Wh",
        true
    ));

    // All conservation totals and /phase_summaries/<run>/phases/... require ≥ under partial coverage.
    for (ptr, plain) in [
        ("/phases/conservation/gpu_energy_wh_total", "42.5 Wh"),
        ("/phases/conservation/main_track_gpu_energy_wh", "30.0 Wh"),
        ("/phases/conservation/idle_gpu_seconds_total", "12.0 s"),
        ("/phases/conservation/main_track_idle_gpu_seconds", "10.0 s"),
        (
            "/phases/conservation/declared_idle_gpu_seconds_total",
            "6.0 s",
        ),
        (
            "/phases/conservation/undeclared_idle_gpu_seconds_total",
            "4.0 s",
        ),
        (
            "/phase_summaries/0/phases/phases/0/gpu_energy_wh",
            "25.0 Wh",
        ),
        (
            "/phase_summaries/0/phases/conservation/gpu_energy_wh_total",
            "25.0 Wh",
        ),
    ] {
        assert!(
            !check(&results, ptr, plain, false),
            "expected unqualified {ptr} to fail"
        );
        assert!(
            check(&results, ptr, &format!("≥{plain}"), true),
            "expected qualified ≥ {ptr} to pass"
        );
    }

    // Non-percentage ratio rounding to >= 1.0 is blocked, while floored percentage
    // display (0.9999 -> 99.9%, 0.998 -> 99%) is accepted and 100%/100.0% rejected.
    let ratios = BTreeMap::from([(
        "c1".to_string(),
        serde_json::json!({
            "summary": {
                "r9999_ratio": 0.9999,
                "r998_ratio": 0.998,
                "r68_ratio": 0.68,
                "r100_ratio": 1.0
            }
        }),
    )]);
    assert!(check(&ratios, "/summary/r9999_ratio", "99.9%", false));
    assert!(!check(&ratios, "/summary/r9999_ratio", "100.0%", false));
    assert!(!check(&ratios, "/summary/r9999_ratio", "1.00", false));
    assert!(check(&ratios, "/summary/r998_ratio", "99%", false));
    assert!(!check(&ratios, "/summary/r998_ratio", "100%", false));
    assert!(!check(&ratios, "/summary/r998_ratio", "1.0", false));
    assert!(check(&ratios, "/summary/r68_ratio", "68%", false));
    assert!(!check(&ratios, "/summary/r68_ratio", "67%", false));
    assert!(check(&ratios, "/summary/r100_ratio", "100%", false));
    assert!(check(&ratios, "/summary/r100_ratio", "1.0", false));
    assert!(!check(&ratios, "/summary/r100_ratio", "99%", false));
}

#[test]
fn extract_formatted_numbers_handles_unicode_minus_commas_leading_dot_and_overflows() {
    let parsed = extract_formatted_numbers("−1,234,567.5e−2 and .25 and 42%").unwrap();
    assert_eq!(parsed.len(), 3);
    assert!((parsed[0].value - (-12_345.675)).abs() < 1e-9);
    assert_eq!(parsed[0].exponent, Some(-2));
    assert!((parsed[1].value - 0.25).abs() < 1e-12);
    assert!(parsed[2].has_percent);
    assert_eq!(parsed[2].value, 42.0);

    // Overflowing mantissa, exponent, and final value return typed FormatError variants.
    let huge_mantissa = format!("{}e1", "9".repeat(400));
    let mantissa_err = extract_formatted_numbers(&huge_mantissa).unwrap_err();
    assert!(matches!(mantissa_err, FormatError::InvalidMantissa(_)));
    assert!(
        mantissa_err
            .to_string()
            .contains("invalid numeric mantissa")
    );

    let exp_err = extract_formatted_numbers("1e999999999999").unwrap_err();
    assert!(matches!(exp_err, FormatError::ExponentOutOfRange { .. }));
    assert!(exp_err.to_string().contains("out of supported range"));

    let nonfinite_err = extract_formatted_numbers("1e400").unwrap_err();
    assert!(matches!(nonfinite_err, FormatError::NonFiniteNumber(_)));
    assert!(nonfinite_err.to_string().contains("non-finite or invalid"));
}

#[test]
fn validate_formatted_value_enforces_numeric_boolean_string_and_scientific_rules() {
    // Empty text and composite values rejected with typed FormatError variants.
    let empty_err = validate_formatted_value(&serde_json::json!(1), "/x", "   ").unwrap_err();
    assert_eq!(empty_err, FormatError::EmptyDisplay);
    assert!(empty_err.to_string().contains("must not be empty"));

    let comp_obj = validate_formatted_value(&serde_json::json!({"a": 1}), "/x", "1").unwrap_err();
    assert_eq!(comp_obj, FormatError::CompositeCitation);
    assert!(comp_obj.to_string().contains("scalar leaf"));
    assert_eq!(
        validate_formatted_value(&serde_json::json!([1]), "/x", "1").unwrap_err(),
        FormatError::CompositeCitation
    );

    // Non-ASCII digits, missing digits, and multiple numeric tokens rejected.
    let non_ascii = validate_formatted_value(&serde_json::json!(5), "/x", "٥").unwrap_err();
    assert_eq!(non_ascii, FormatError::NonAsciiNumeric('٥'));
    assert!(non_ascii.to_string().contains("non-ASCII numeric"));

    let missing_num = validate_formatted_value(&serde_json::json!(5), "/x", "five").unwrap_err();
    assert_eq!(missing_num, FormatError::MissingNumericValue);
    assert!(missing_num.to_string().contains("no numeric value"));

    let extra_num = validate_formatted_value(&serde_json::json!(5), "/x", "5 and 6").unwrap_err();
    assert_eq!(extra_num, FormatError::ExtraNumbers(2));
    assert!(extra_num.to_string().contains("extra numbers"));

    // Integer targets match decimal `.0` and normalized scientific notation, rejecting
    // unnormalized mantissas (`12e1`, `0.5e2`) and zero-mantissa mismatch (`0.0e0`).
    assert!(validate_formatted_value(&serde_json::json!(42), "/n", "42.0").is_ok());
    assert!(validate_formatted_value(&serde_json::json!(120), "/n", "1.2e2").is_ok());
    let mismatch = validate_formatted_value(&serde_json::json!(120), "/n", "12e1").unwrap_err();
    assert!(matches!(mismatch, FormatError::NumberMismatch { .. }));
    assert!(mismatch.to_string().contains("does not match actual value"));
    assert!(validate_formatted_value(&serde_json::json!(50.0), "/n", "0.5e2").is_err());
    assert!(validate_formatted_value(&serde_json::json!(1.0), "/n", "0.0e0").is_err());

    // Ratio pointers accept worded percent / pct suffixes.
    assert!(
        validate_formatted_value(&serde_json::json!(0.75), "/coverage_ratio", "75 percent").is_ok()
    );
    assert!(
        validate_formatted_value(&serde_json::json!(0.75), "/coverage_ratio", "75 pct").is_ok()
    );

    // Boolean citations forbid numbers and contradicting words, accepting truthful labels.
    assert!(validate_formatted_value(&serde_json::json!(true), "/ok", "yes").is_ok());
    assert!(validate_formatted_value(&serde_json::json!(false), "/ok", "no").is_ok());
    let bool_num = validate_formatted_value(&serde_json::json!(true), "/ok", "1").unwrap_err();
    assert_eq!(bool_num, FormatError::BooleanContainsNumbers);
    assert!(bool_num.to_string().contains("must not contain numbers"));
    let bool_contra =
        validate_formatted_value(&serde_json::json!(true), "/ok", "false").unwrap_err();
    assert!(matches!(
        bool_contra,
        FormatError::BooleanContradiction { actual: true, .. }
    ));
    assert!(bool_contra.to_string().contains("contradicts actual value"));
    assert!(validate_formatted_value(&serde_json::json!(false), "/ok", "yes").is_err());

    // String citations allow numbers present in the string and reject fabricated ones.
    assert!(
        validate_formatted_value(&serde_json::json!("exit code 137"), "/msg", "code 137").is_ok()
    );
    let str_err = validate_formatted_value(&serde_json::json!("exit code 137"), "/msg", "code 138")
        .unwrap_err();
    assert!(matches!(
        str_err,
        FormatError::UnsupportedStringNumber { .. }
    ));
    assert!(
        str_err
            .to_string()
            .contains("is not supported by actual value")
    );

    // `collect_allowed_numbers_from_json` covers Number and non-numeric variants.
    let mut nums = Vec::new();
    collect_allowed_numbers_from_json(&serde_json::json!(42.5), &mut nums).unwrap();
    collect_allowed_numbers_from_json(&serde_json::json!(null), &mut nums).unwrap();
    collect_allowed_numbers_from_json(&serde_json::json!(true), &mut nums).unwrap();
    collect_allowed_numbers_from_json(&serde_json::json!([1]), &mut nums).unwrap();
    assert_eq!(nums, vec![42.5]);
}

#[test]
fn json_values_match_phase_total_target_and_verifier_dangling_and_trailing_digit_edges() {
    // Cross-representation int/float matching and u64::MAX handling.
    assert!(json_values_match(
        &serde_json::json!(42),
        &serde_json::json!(42.0)
    ));
    assert!(json_values_match(
        &serde_json::json!(42.0),
        &serde_json::json!(42)
    ));
    assert!(!json_values_match(
        &serde_json::json!(42),
        &serde_json::json!(42.5)
    ));
    assert!(json_values_match(
        &serde_json::json!(u64::MAX),
        &serde_json::json!(u64::MAX)
    ));
    assert!(json_values_match(
        &serde_json::json!("ok"),
        &serde_json::json!("ok")
    ));
    assert!(!json_values_match(
        &serde_json::json!("ok"),
        &serde_json::json!("no")
    ));

    // `phase_total_target` rejects non-numeric indices and accepts valid rows/conservation.
    assert_eq!(
        phase_total_target("/phase_summaries/abc/phases/phases/0/gpu_energy_wh"),
        None
    );
    assert_eq!(phase_total_target("/phases/phases/abc/gpu_energy_wh"), None);
    assert_eq!(
        phase_total_target("/phases/phases/0/gpu_energy_wh"),
        Some(PhaseTotalTarget::PhaseRow("/phases/phases/0"))
    );
    assert_eq!(
        phase_total_target("/phases/conservation/gpu_energy_wh_total"),
        Some(PhaseTotalTarget::Conservation("/phases"))
    );

    // Exercise empty token, unknown call_id, invalid pointer, missing pointer,
    // unresolved placeholder, invalid-citation placeholder, trailing bare number,
    // and partial-coverage residual conservation check.
    let results = BTreeMap::from([(
        "c1".to_string(),
        serde_json::json!({
            "summary": { "allocation_evidence": "complete" },
            "phases": {
                "phases": [{ "coverage_ratio": 1.0, "uncovered_seconds": 0.0 }],
                "conservation": {
                    "gpu_energy_wh_total": 10.0,
                    "partial_coverage_residual_gpu_energy_wh": 0.5
                }
            }
        }),
    )]);

    let bad = CandidateExplanation {
        summary: "See [ref:unknown_tok] [ref:bad_ptr] [ref:cons] and trailing 99".into(),
        provenance: ProvenanceClass::Inferred,
        citations: vec![
            EvidenceCitation {
                token: "   ".into(),
                call_id: "c1".into(),
                json_pointer: "/summary/allocation_evidence".into(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!("complete"),
                formatted: "complete".into(),
                marked_lower_bound: false,
            },
            EvidenceCitation {
                token: "missing_call".into(),
                call_id: "c999".into(),
                json_pointer: "/x".into(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(1),
                formatted: "1".into(),
                marked_lower_bound: false,
            },
            EvidenceCitation {
                token: "bad_ptr".into(),
                call_id: "c1".into(),
                json_pointer: "no_leading_slash".into(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(1),
                formatted: "1".into(),
                marked_lower_bound: false,
            },
            EvidenceCitation {
                token: "missing_ptr".into(),
                call_id: "c1".into(),
                json_pointer: "/does/not/exist".into(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(1),
                formatted: "1".into(),
                marked_lower_bound: false,
            },
            EvidenceCitation {
                token: "cons".into(),
                call_id: "c1".into(),
                json_pointer: "/phases/conservation/gpu_energy_wh_total".into(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(10.0),
                formatted: "10.0 Wh".into(),
                marked_lower_bound: false,
            },
        ],
    };
    let out = verify_numbers_by_reference(&bad, &results);
    assert!(!out.valid);
    assert_eq!(out.unbound_numbers, vec!["99"]);
    assert!(
        out.dangling_refs
            .iter()
            .any(|e| e.contains("must not be empty"))
    );
    assert!(
        out.dangling_refs
            .iter()
            .any(|e| e.contains("unknown call_id"))
    );
    assert!(
        out.dangling_refs
            .iter()
            .any(|e| e.contains("invalid JSON pointer"))
    );
    assert!(
        out.dangling_refs
            .iter()
            .any(|e| e.contains("missing pointer"))
    );
    assert!(
        out.dangling_refs
            .iter()
            .any(|e| e.contains("unresolved placeholder"))
    );
    assert!(
        out.dangling_refs
            .iter()
            .any(|e| e.contains("invalid citation"))
    );
    assert!(
        out.coverage_violations
            .iter()
            .any(|e| e.contains("phase conservation total"))
    );
}
