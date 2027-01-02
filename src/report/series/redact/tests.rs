use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use crate::insight::files::JobFileEntry;
use crate::insight::service_graph::ServiceGraphNode;
use crate::job::{
    AccountingRow, AccountingSnapshot, AnnotationVerification, HostGpuFact, JobAnnotationRecord,
};
use crate::redaction::{
    REDACTED_CACHE_DIR_PLACEHOLDER, REDACTED_PATH_PLACEHOLDER, redacted_image_placeholder,
};

use super::super::model::{ReportChainOfCustody, ReportServiceCustody, VerifiedAnnotationView};
use super::redact_live_single_run_model;
use crate::job::load_submission_record_from_archive_root;
use crate::trust::{ContainerVerificationReceipt, VerificationBackendKind};

#[test]
fn exhaustive_live_redaction_scrubs_sensitive_fields_and_preserves_public_images() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = super::super::super::test_fixtures::FixtureRun::new("99290");
    super::super::super::test_fixtures::write_tracked_job(tmp.path(), &run);

    let mut record =
        load_submission_record_from_archive_root(tmp.path(), Some("99290")).expect("record");
    let canary = "redact-canary-token-99290";
    let private_cache = tmp.path().join("site-private-cache");
    record.cache_dir = private_cache.clone();
    record.resume_dir = Some(tmp.path().join("site-resume-checkpoints"));
    record.provenance = Some(
        serde_json::from_value(serde_json::json!({
            "tool_version": "0.5.4",
            "git": {
                "sha": "0123456789abcdef0123456789abcdef01234567",
                "dirty": false,
                "branch": "private/exp-branch"
            },
            "image_refs": {
                "api": "nvcr.io/nvidia/pytorch:24.08-py3",
                "app": "/lustre/team/private/trainer.sqsh"
            },
            "staged_inputs": {
                "s3://internal-data/train.tar": format!("sha256:aaa {canary}")
            },
            "service_wraps": {
                "app": {
                    "label": "/opt/site/bin/nsys",
                    "argv_sha256": "a".repeat(64)
                }
            }
        }))
        .unwrap(),
    );

    let mut model =
        super::super::load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
            .expect("live model");

    // Re-inject raw unredacted fields across substructs to exercise every exhaustive handler.
    model.stats_output.inner.record = Some(record.clone());
    model.stats_output.inner.resume_dir = Some(tmp.path().join("site-resume-checkpoints"));
    if let Some(facts) = model.stats_output.inner.host_facts.as_mut() {
        facts.nodelist = Some("cluster-gpu-[01-02]".to_string());
        facts.primary_node = Some("cluster-gpu-01".to_string());
        facts.gpus.push(HostGpuFact {
            vendor: Some(format!("nvidia-{canary}")),
            name: Some("NVIDIA H100".to_string()),
            driver_version: Some("560.35.03".to_string()),
            memory_total_mib: Some(81920),
            mig_mode: None,
            mig_profile: None,
        });
    }
    model.stats_output.inner.accounting = Some(AccountingSnapshot {
        available: true,
        reason: Some(format!("acct-note {canary}")),
        source: "sacct".to_string(),
        summary: None,
        rows: vec![AccountingRow {
            job_id_raw: "99290".to_string(),
            job_name: format!("job-{canary}"),
            state: "COMPLETED".to_string(),
            exit_code: "0:0".to_string(),
            elapsed_raw_seconds: Some(60),
            alloc_cpus: Some(4),
            cpu_time_raw_seconds: Some(240),
            total_cpu_seconds: Some(240),
            alloc_tres: "cpu=4,mem=16G".to_string(),
            req_tres: "cpu=4,mem=16G".to_string(),
            alloc_tres_map: BTreeMap::new(),
            req_tres_map: BTreeMap::new(),
            max_rss_bytes: None,
            tres_usage_in_tot: String::new(),
            tres_usage_in_tot_map: BTreeMap::new(),
            nnodes: Some(1),
            account: Some("secret-grant-acct".to_string()),
            qos: Some("secret-priority-qos".to_string()),
            partition: Some("secret-gpu-part".to_string()),
            start: None,
            end: None,
        }],
    });
    model.chain_of_custody = Some(ReportChainOfCustody {
        git_sha: Some("0123456789abcdef".to_string()),
        git_dirty: false,
        git_branch: Some("private/exp-branch".to_string()),
        source_content_hash: Some("b".repeat(64)),
        script_sha256: Some("c".repeat(64)),
        effective_config_sha256: Some("d".repeat(64)),
        services: vec![
            ReportServiceCustody {
                service: "api".to_string(),
                image_ref: Some("nvcr.io/nvidia/pytorch:24.08-py3".to_string()),
                registry_digest: Some(format!("sha256:{}", "1".repeat(64))),
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                artifact_sha256: None,
                base_verification: Some(ContainerVerificationReceipt {
                    backend: VerificationBackendKind::SshSig,
                    verified_artifact_sha256: "2".repeat(64),
                    verified_artifact_size_bytes: 1024,
                    verified_at_unix: 1_765_100_000,
                    principal: format!("signer-{canary}@cluster-gpu-01"),
                    key_fingerprint: "SHA256:abcdef".to_string(),
                    namespace: "hpc-compose:container:v1".to_string(),
                    trust_root_sha256: None,
                    offline: true,
                }),
                runtime_verification: None,
                wrap_label: None,
                wrap_argv_sha256: None,
            },
            ReportServiceCustody {
                service: "app".to_string(),
                image_ref: Some("/lustre/team/private/trainer.sqsh".to_string()),
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                artifact_sha256: None,
                base_verification: None,
                runtime_verification: None,
                wrap_label: Some("/opt/site/bin/nsys".to_string()),
                wrap_argv_sha256: Some("a".repeat(64)),
            },
        ],
    });
    model.service_graph.nodes = vec![
        ServiceGraphNode {
            name: "api".to_string(),
            layer: 0,
            image: Some("nvcr.io/nvidia/pytorch:24.08-py3".to_string()),
            node_placement: Some("node 0".to_string()),
            gpus: Some(1),
            readiness_label: Some("tcp:8000".to_string()),
            ports: vec!["8000:8000".to_string()],
            completes_job: false,
        },
        ServiceGraphNode {
            name: "app".to_string(),
            layer: 1,
            image: Some("/lustre/team/private/trainer.sqsh".to_string()),
            node_placement: Some(format!("host cluster-gpu-01 {canary}")),
            gpus: Some(1),
            readiness_label: None,
            ports: Vec::new(),
            completes_job: true,
        },
    ];
    model.files_inventory.entries.push(JobFileEntry {
        kind: "artifact",
        label: format!("model-weights {canary}"),
        relative_path: "/lustre/team/private/weights.pt".to_string(),
        size_bytes: Some(4096),
        sha256: None,
        error_lines: None,
        warning_lines: None,
        bundle: Some(format!("bundle-{canary}")),
        cli_command: Some(format!("cat /lustre/team/private/{canary}")),
    });
    model.files_inventory.quick_commands.push((
        format!("Open {canary}"),
        format!("hpc-compose logs --job-id 99290 # {canary} cluster-gpu-01"),
    ));
    let ann_record: JobAnnotationRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "id": format!("ann-{canary}"),
        "created_at_unix": 1_765_100_000,
        "author": format!("operator-{canary}"),
        "kind": "triage",
        "trigger": "phase.overrun",
        "summary": format!("Slow step on cluster-gpu-01 ({canary})"),
        "provenance": "inferred",
        "citations": [{
            "token": "t1",
            "call_id": "c1",
            "json_pointer": "/summary/wall_seconds",
            "provenance": "measured",
            "resolved_value": {"host": "cluster-gpu-01", "secret": canary},
            "formatted": format!("val-{canary}")
        }],
        "tool_calls": [{
            "call_id": "c1",
            "tool": "stats",
            "args_summary": format!("--token {canary}"),
            "payload_bytes": 64,
            "included_log_text": false
        }],
        "draft": {
            "kind": "phases",
            "yaml": format!("phases: [{canary}]"),
            "verified_locally": true,
            "verification_summary": format!("ok {canary}"),
            "cache_key": {
                "image_digest": format!("/lustre/team/private/{canary}.sqsh"),
                "command_sha256": "e".repeat(64)
            }
        }
    }))
    .unwrap();
    model.annotations.push(VerifiedAnnotationView {
        record: ann_record,
        verification: AnnotationVerification {
            valid: true,
            unbound_numbers: Vec::new(),
            dangling_refs: Vec::new(),
        },
    });

    let secrets = BTreeSet::from([canary.to_string()]);
    redact_live_single_run_model(
        &mut model,
        &record,
        &secrets,
        &BTreeSet::new(),
        &BTreeSet::new(),
    );

    let rec = model.stats_output.inner.record.as_ref().unwrap();
    assert_eq!(rec.cache_dir, PathBuf::from(REDACTED_CACHE_DIR_PLACEHOLDER));
    assert_eq!(
        model.stats_output.inner.resume_dir.as_deref(),
        Some(Path::new(REDACTED_PATH_PLACEHOLDER))
    );

    let custody = model.chain_of_custody.as_ref().unwrap();
    assert_eq!(custody.git_branch, None);
    assert_eq!(
        custody.services[0].image_ref.as_deref(),
        Some("nvcr.io/nvidia/pytorch:24.08-py3")
    );
    assert_eq!(
        custody.services[1].image_ref.as_deref(),
        Some(redacted_image_placeholder("app").as_str())
    );
    assert_eq!(custody.services[1].wrap_label.as_deref(), Some("nsys"));

    assert_eq!(
        model.service_graph.nodes[0].image.as_deref(),
        Some("nvcr.io/nvidia/pytorch:24.08-py3")
    );
    assert_eq!(
        model.service_graph.nodes[1].image.as_deref(),
        Some(redacted_image_placeholder("app").as_str())
    );
    assert!(
        model.files_inventory.entries.iter().any(|entry| {
            entry.relative_path == format!("{REDACTED_PATH_PLACEHOLDER}/weights.pt")
        })
    );

    let serialized = serde_json::to_string(&model).expect("serialize redacted model");
    for forbidden in [
        canary,
        "cluster-gpu-01",
        "cluster-gpu-02",
        "site-private-cache",
        "site-resume-checkpoints",
        "private/exp-branch",
        "/lustre/team/private/trainer.sqsh",
        "/lustre/team/private/weights.pt",
        "/opt/site/bin/nsys",
        "internal-data",
        "secret-grant-acct",
        "secret-priority-qos",
        "secret-gpu-part",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "redacted model leaked `{forbidden}`"
        );
    }
    assert!(
        serialized.contains("nvcr.io/nvidia/pytorch:24.08-py3"),
        "public OCI image ref must be preserved verbatim"
    );
}
