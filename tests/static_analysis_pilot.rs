use std::path::Path;
use std::process::Command;

use serde_json::Value;

#[test]
fn offline_static_analysis_pilot_separates_calibration_from_independent_accuracy() {
    let output = Command::new("python3")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")))
        .args([
            "scripts/static_analysis_pilot.py",
            "--binary",
            env!("CARGO_BIN_EXE_hpc-compose"),
        ])
        .output()
        .expect("run static-analysis pilot with Python 3");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "pilot stdout should contain one JSON document: {error}; stderr={}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    assert!(output.status.success(), "{report:#}");
    assert!(output.stderr.is_empty());
    assert_eq!(report["status"], "ok");
    assert_eq!(report["human_validation"], "pending");
    assert!(report["reference"].is_null());
    assert_eq!(report["calibration_mismatches"], serde_json::json!([]));
    assert_eq!(report["cases"].as_array().expect("cases").len(), 23);
    for group in report["summary"].as_object().expect("summary").values() {
        for rule in group.as_object().expect("group").values() {
            assert!(rule["independent_accuracy"].is_null());
            assert_eq!(rule["execution_failed"], 0);
            assert_eq!(rule["invalid_configuration"], 0);
        }
    }
    let cpu = &report["summary"]["repository"]["HPC010"];
    assert_eq!(cpu["eligible"], 5);
    assert_eq!(cpu["unknown"], 5);
    let cpu = &report["summary"]["calibration"]["HPC010"];
    assert_eq!(cpu["detected"], 1);
    assert_eq!(cpu["not_detected"], 1);
    assert_eq!(cpu["unknown"], 1);
    assert_eq!(cpu["decision_coverage"]["numerator"], 2);
    assert_eq!(cpu["decision_coverage"]["denominator"], 3);
    let readiness = &report["summary"]["repository"]["HPC013"];
    assert_eq!(readiness["eligible"], 2);
    assert_eq!(readiness["detected"], 1);
    assert_eq!(readiness["not_detected"], 1);
    for rule in ["HPC010", "HPC012"] {
        let contextual = &report["summary"]["contextual_calibration"][rule];
        assert_eq!(contextual["cases"], 4);
        assert_eq!(contextual["eligible"], 4);
        assert_eq!(contextual["detected"], 1);
        assert_eq!(contextual["not_detected"], 2);
        assert_eq!(contextual["unknown"], 1);
        assert_eq!(contextual["decision_coverage"]["numerator"], 3);
        assert_eq!(contextual["decision_coverage"]["denominator"], 4);
    }
    let raw = &report["summary"]["raw_option_calibration"]["raw_options"];
    assert_eq!(raw["eligible"], 6);
    assert_eq!(raw["rejected"], 4);
    assert_eq!(raw["accepted"], 2);
    assert_eq!(raw["not_detected"], 0);
    assert_eq!(report["tracks"]["raw_options"]["invalid_configurations"], 4);
    let submission = &report["summary"]["submission_environment_calibration"]["HPC014"];
    assert_eq!(submission["eligible"], 5);
    assert_eq!(submission["detected"], 2);
    assert_eq!(submission["not_detected"], 3);
    assert_eq!(submission["finding_instances"], 2);
    assert_eq!(report["tracks"]["static"]["cases"], 12);
    assert_eq!(report["tracks"]["raw_options"]["cases"], 6);
    assert_eq!(report["tracks"]["submission_environment"]["cases"], 5);
    for case in report["cases"].as_array().expect("cases") {
        assert!(case["error"].is_null(), "{case}");
        if case["track"] == "submission_environment" {
            assert_eq!(case["lint"]["preview"]["dry_run"], true);
            for field in ["submitted", "launched", "tracking_persisted"] {
                assert_eq!(case["lint"]["preview"][field], false);
            }
            for finding in case["lint"]["findings"].as_array().expect("findings") {
                assert_eq!(finding["level"], "warning");
            }
        }
        if case["rules"]["raw_options"]["status"] == "rejected" {
            assert_eq!(
                case["rules"]["raw_options"]["rejection_evidence_matches"],
                true
            );
        }
    }
    let text = String::from_utf8(output.stdout).expect("UTF-8 JSON");
    for private_value in [
        "unrelated-name-must-not-be-disclosed",
        "unrelated-cpus-must-not-be-disclosed",
        "unrelated-tasks-must-not-be-disclosed",
    ] {
        assert!(!text.contains(private_value));
    }
}
