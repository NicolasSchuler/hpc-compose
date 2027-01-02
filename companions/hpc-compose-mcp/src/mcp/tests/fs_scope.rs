use std::fs;
use std::path::Path;

use serde_json::json;

#[cfg(unix)]
use super::{test_config, write_test_script};
use crate::mcp::fs_scope::{
    escape_json_pointer, path_starts_with_root, resolve_confined_candidate,
    resolve_service_log_path,
};
#[cfg(unix)]
use crate::mcp::tools::McpSession;

#[cfg(unix)]
#[test]
fn symlink_escape_blocked_and_cli_uses_remote_equals_and_events_limit() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    let outside = tmp.path().join("outside-secret.txt");
    fs::write(&outside, "TOP_SECRET=123\n").unwrap();

    let root = tmp.path().join("archive");
    let logs_dir = root.join(".hpc-compose/9002/logs");
    fs::create_dir_all(&logs_dir).unwrap();
    symlink(&outside, logs_dir.join("trainer.log")).unwrap();

    let mut sess = McpSession::new(test_config("hpc-compose", root.clone(), Some(root), true));
    fs::create_dir_all(logs_dir.join("dirsvc.log")).unwrap();
    assert!(
        sess.call_tool("log_window", &json!({"job_id":"9002","service":"dirsvc"}))
            .is_err()
    );
    assert!(
        sess.call_tool("log_window", &json!({"job_id":"9002","service":"trainer"}))
            .is_err()
    );
    assert!(
        sess.call_tool(
            "extract",
            &json!({"job_id":"9002","service":"trainer","pattern":r"([0-9]+)"})
        )
        .is_err()
    );

    let fake_cli = tmp.path().join("fake-hpc-compose.sh");
    let args_log = tmp.path().join("argv.log");
    write_test_script(
        &fake_cli,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nprintf 'SSH=%s\\n' \"$HPC_COMPOSE_REMOTE_SSH_OPTS\" >> '{}'\necho '{{\"schema_version\":1,\"job_id\":\"10\",\"events\":[],\"truncated\":false,\"jobs\":[{{\"job_id\":\"1\",\"failure\":{{\"scheduler_state\":\"FAILED\",\"error_log_line\":\"leak\"}}}}]}}'\n",
            args_log.display(),
            args_log.display()
        ),
    );

    let mut live_sess = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        tmp.path().to_path_buf(),
        None,
        false,
    ));
    let fleet_res = live_sess
        .call_tool("fleet", &json!({"remote": "alice@login01"}))
        .unwrap();
    let failure = &fleet_res["data"]["jobs"][0]["failure"];
    assert!(failure.get("error_log_line").is_none());
    live_sess
        .call_tool(
            "events",
            &json!({"job_id": "10", "remote": "alice@login01"}),
        )
        .unwrap();

    let recorded = fs::read_to_string(&args_log).unwrap();
    assert!(recorded.contains("--remote=alice@login01"), "{recorded}");
    assert!(recorded.contains("--limit 200"), "{recorded}");
    assert!(recorded.contains("ProxyCommand=false"), "{recorded}");
}

#[cfg(unix)]
#[test]
fn path_starts_with_root_blocks_traversal_and_symlink_escapes_while_allowing_cleaned_children() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    let project = tmp.path().join("project");
    let sibling = tmp.path().join("project_sibling");
    let outside = tmp.path().join("outside");
    let outside_sub = outside.join("sub");
    fs::create_dir_all(project.join("sub")).unwrap();
    fs::create_dir_all(&sibling).unwrap();
    fs::create_dir_all(&outside_sub).unwrap();
    fs::write(project.join("compose.yaml"), "services: {}\n").unwrap();
    fs::write(outside.join("secret.yaml"), "services: {}\n").unwrap();
    fs::write(outside_sub.join("other.yaml"), "services: {}\n").unwrap();

    let escape_link = project.join("escape");
    symlink(&outside_sub, &escape_link).unwrap();
    let dangling_link = project.join("dangling");
    symlink(outside.join("missing-target"), &dangling_link).unwrap();

    let canon_root = project.canonicalize().unwrap();

    assert!(path_starts_with_root(
        &project.join("compose.yaml"),
        &canon_root
    ));
    assert!(path_starts_with_root(
        &project.join("deleted_dir/compose.yaml"),
        &canon_root
    ));
    assert!(path_starts_with_root(
        &project.join("sub/../compose.yaml"),
        &canon_root
    ));

    for escaped in [
        project.join("../outside/secret.yaml"),
        project.join("../outside/nonexistent.yaml"),
        project.join("missing/../../outside/nonexistent.yaml"),
        sibling.join("compose.yaml"),
        escape_link.join("other.yaml"),
        escape_link.join("nonexistent.yaml"),
        escape_link.join("../secret.yaml"),
        escape_link.join("../nonexistent.yaml"),
        dangling_link.clone(),
        dangling_link.join("compose.yaml"),
    ] {
        assert!(
            !path_starts_with_root(&escaped, &canon_root),
            "path escape must be rejected: {}",
            escaped.display()
        );
    }
}

#[test]
fn service_log_resolution_and_confined_paths_cover_all_layouts() {
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("arch");
    fs::create_dir_all(archive.join(".hpc-compose/jobs")).unwrap();
    fs::create_dir_all(archive.join("200/logs")).unwrap();

    fs::write(
        archive.join("200/record.json"),
        serde_json::to_string(&json!({
            "job_id": "200",
            "submitted_at": 2000,
            "requested_walltime": { "seconds": 3600 },
            "compose_file": "/work/my-exp/train-v1.yaml",
            "service_logs": {
                "api": archive.join("200/logs/custom_api.log").display().to_string(),
                "moved": "/remote/cluster/path/moved_svc.log"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(archive.join("200/logs/custom_api.log"), "ok\n").unwrap();
    fs::write(archive.join("200/logs/moved_svc.log"), "moved\n").unwrap();
    fs::write(archive.join("200/logs/from_rel.log"), "rel\n").unwrap();

    assert!(resolve_service_log_path(tmp.path(), Some(&archive), "200", "api").is_ok());
    assert!(resolve_service_log_path(tmp.path(), Some(&archive), "200", "moved").is_ok());

    fs::write(
        archive.join(".hpc-compose/jobs/100.json"),
        serde_json::to_string(&json!({
            "job_id": "100",
            "service_logs": { "web": "200/logs/from_rel.log" }
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(resolve_service_log_path(tmp.path(), Some(&archive), "100", "web").is_ok());
    assert!(resolve_service_log_path(tmp.path(), Some(&archive), "100", "nonexistent").is_err());

    // Legacy raw `<service>.log` fallback when encoded filename differs (`api-worker`).
    fs::write(archive.join("200/logs/api-worker.log"), "legacy\n").unwrap();
    assert!(resolve_service_log_path(tmp.path(), Some(&archive), "200", "api-worker").is_ok());

    assert_eq!(escape_json_pointer("a/b~c"), "a~1b~0c");

    let canon_arch = archive.canonicalize().unwrap();
    assert!(path_starts_with_root(
        Path::new("./200/logs/custom_api.log"),
        &canon_arch
    ));
    assert!(resolve_confined_candidate(Path::new("/..")).is_none());
}
