//! Instrument only the dataset digest and parsed histories, independently of
//! the small reads for state, log excerpts and manifest metadata.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::comparison::COMPARISON_MODELS;
use super::series::{DATASET_TRAVERSALS, RUN_MODELS};
use super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job_for_duration};
use super::{ReportOutputs, write_comparison, write_single_run};
use crate::job::{
    load_submission_records_from_archive_root, sha256_bytes, take_hash_reads, telemetry_io,
};

const DURATION: u64 = 10_240;
const HISTORIES: [&str; 4] = ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl", "slurm.jsonl"];

/// Enumerate exactly what the synthetic archive contains, independently of
/// the report's traversal, hash selection, inventory and telemetry reader.
fn expected_dataset(root: &Path, ids: &[String]) -> (String, BTreeMap<PathBuf, u64>) {
    let mut files = vec!["latest.json".to_string()];
    for id in ids {
        files.push(format!("jobs/{id}.json"));
        for file in [
            "host.json",
            "state.json",
            "events.jsonl",
            "logs/api.log",
            "logs/app.log",
            "metrics/meta.json",
        ] {
            files.push(format!("{id}/{file}"));
        }
        files.extend(HISTORIES.map(|name| format!("{id}/metrics/{name}")));
    }
    files.sort();
    let mut hash = Sha256::new();
    let mut lengths = BTreeMap::new();
    for relative in files {
        let path = root.join(".hpc-compose").join(&relative);
        let bytes = fs::read(&path).unwrap();
        hash.update(format!("{relative}\0{}\n", sha256_bytes(&bytes)));
        lengths.insert(path, bytes.len() as u64);
    }
    let sums = root.join("SHA256SUMS");
    lengths.insert(sums.clone(), fs::metadata(sums).unwrap().len());
    (hex::encode(hash.finalize()), lengths)
}

fn assert_reads(root: &Path, ids: &[String], lengths: &BTreeMap<PathBuf, u64>) {
    let mut expected_histories = BTreeSet::new();
    for id in ids {
        let dir = root.join(".hpc-compose").join(id).join("metrics");
        expected_histories.extend(HISTORIES.map(|name| dir.join(name)));
    }
    let histories = telemetry_io::take();
    let hashes = take_hash_reads();
    eprintln!(
        "{} runs, {} dataset traversals, {} hash opens / {} bytes, {} history opens / {} bytes",
        ids.len(),
        DATASET_TRAVERSALS.get(),
        hashes.len(),
        hashes.iter().map(|(_, bytes)| bytes).sum::<u64>(),
        histories.opened.len(),
        histories.bytes
    );
    assert_eq!(DATASET_TRAVERSALS.take(), 1);
    assert_eq!(RUN_MODELS.take(), ids.len());
    assert_eq!(COMPARISON_MODELS.take(), usize::from(ids.len() > 1));
    assert_eq!(hashes.len(), lengths.len());
    assert_eq!(&hashes.into_iter().collect::<BTreeMap<_, _>>(), lengths);
    assert_eq!(histories.opened.len(), expected_histories.len());
    assert_eq!(
        histories.opened.into_iter().collect::<BTreeSet<_>>(),
        expected_histories
    );
    assert_eq!(
        histories.bytes as u64,
        expected_histories
            .iter()
            .map(|path| lengths[path])
            .sum::<u64>()
    );
}

#[test]
fn both_formats_share_one_digest_and_each_runs_parsed_history_and_evidence() {
    let archive = tempfile::tempdir().unwrap();
    let root = archive.path().canonicalize().unwrap();
    let ids = ["77951".to_string(), "77952".to_string()];
    for (index, id) in ids.iter().enumerate() {
        let mut run = FixtureRun::new(id);
        run.tp_size = (index + 1).to_string();
        write_tracked_job_for_duration(&root, &run, DURATION);
        let metrics = root.join(".hpc-compose").join(id).join("metrics");
        let meta = metrics.join("meta.json");
        let mut metadata: Value = serde_json::from_slice(&fs::read(&meta).unwrap()).unwrap();
        metadata["collectors"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"name":"slurm", "enabled":true, "available":true}));
        fs::write(meta, metadata.to_string()).unwrap();
        let mut slurm = String::new();
        for offset in (0..=DURATION).step_by(5) {
            use std::fmt::Write;
            let (date, clock) = crate::time_util::utc_date_and_clock(FIXTURE_T0 + offset);
            writeln!(
                slurm,
                r#"{{"sampled_at":"{date}T{clock}Z","step_id":"{id}.0","ntasks":"1"}}"#
            )
            .unwrap();
        }
        fs::write(metrics.join("slurm.jsonl"), slurm).unwrap();
    }
    let sums = b"fixture checksums\n";
    fs::write(root.join("SHA256SUMS"), sums).unwrap();
    let (digest, lengths) = expected_dataset(&root, &ids);
    let records = load_submission_records_from_archive_root(&root, &ids).unwrap();
    let output = tempfile::tempdir().unwrap();
    let html = output.path().join("report.html");
    let svg = output.path().join("report.svg");
    let outputs = |command| ReportOutputs {
        html: Some(&html),
        svg: Some(&svg),
        command,
    };
    for count in [1, 2] {
        let single = count == 1;
        telemetry_io::take();
        take_hash_reads();
        DATASET_TRAVERSALS.take();
        RUN_MODELS.take();
        COMPARISON_MODELS.take();
        if single {
            let window = (FIXTURE_T0 + 2, FIXTURE_T0 + DURATION - 2);
            write_single_run(
                &records[0],
                Some(&root),
                BTreeSet::new(),
                false,
                Some(window),
                outputs("hpc-compose stats --job-id 77951"),
            )
            .unwrap();
        } else {
            write_comparison(
                &records,
                Some(&root),
                BTreeSet::new(),
                None,
                outputs("hpc-compose diff --jobs 77951,77952"),
            )
            .unwrap();
        }
        assert_reads(&root, &ids[..count], &lengths);
        let page = fs::read_to_string(&html).unwrap();
        let data = page
            .split_once(r#"<script id="hpc-report-data" type="application/json">"#)
            .unwrap()
            .1
            .split_once("</script>")
            .unwrap()
            .0;
        let payload: Value = serde_json::from_str(data).unwrap();
        let model = &payload["model"];
        assert_eq!(model["dataset_sha256"], digest);
        assert!(fs::read_to_string(&svg).unwrap().contains(&digest));
        for (index, id) in ids.iter().enumerate().take(count) {
            let run = if single { model } else { &model["runs"][index] };
            assert_eq!(run["job_id"], *id);
            assert_eq!(run["dataset_sha256"], digest);
            assert_eq!(run["bundle_sha256sums_digest"], sha256_bytes(sums));
            let summary = &run["stats_output"]["summary"];
            let wall = if single { DURATION - 4 } else { DURATION };
            let ticks = if single {
                DURATION / 5 - 1
            } else {
                DURATION / 5 + 1
            };
            assert_eq!(summary["wall_seconds"], wall);
            assert_eq!(summary["observed_seconds"], wall as f64);
            assert_eq!(summary["coverage_ratio"], 1.0);
            assert_eq!(summary["parsed_jsonl_lines"], ticks * 3);
            assert_eq!(summary["skipped_jsonl_lines"], 0);
            assert_eq!(
                run["stats_output"]["steps"][0]["step_id"],
                format!("{id}.0")
            );
            let gpu_path = format!(".hpc-compose/{id}/metrics/gpu.jsonl");
            let gpu = run["files_inventory"]["entries"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["relative_path"] == gpu_path)
                .unwrap();
            assert_eq!(
                gpu["sha256"],
                sha256_bytes(&fs::read(root.join(gpu_path)).unwrap())
            );
            if single {
                assert!(run.get("integrator").is_some());
            } else {
                for omitted in [
                    "integrator",
                    "log_excerpts",
                    "log_findings",
                    "device_heatmap",
                    "service_graph",
                    "diagnostics",
                ] {
                    assert!(
                        run.get(omitted).is_none(),
                        "comparison run should omit unrendered `{omitted}` payload"
                    );
                }
                let evidence = &model["run_inclusions"][index]["evidence"];
                assert_eq!(
                    evidence["telemetry_uptime_ratio"],
                    summary["coverage_ratio"]
                );
                for field in ["wall_seconds", "parsed_jsonl_lines", "skipped_jsonl_lines"] {
                    assert_eq!(evidence[field], summary[field]);
                }
            }
        }
    }
}
