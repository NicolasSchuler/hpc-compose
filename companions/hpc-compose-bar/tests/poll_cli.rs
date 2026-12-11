//! Runs the built `hpc-compose-bar` binary against a fake `hpc-compose` and a
//! temporary configuration and state directory. No real alert sink is
//! configured: the only sink is a shell hook script written by the test.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

fn write_script(path: &Path, body: &str) {
    fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn read_json(path: &Path) -> Value {
    serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}

/// Runs `hpc-compose-bar poll` with `flags` and returns what it printed.
fn poll(config_dir: &Path, state_dir: &Path, flags: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
        .arg("--config-dir")
        .arg(config_dir)
        .arg("--state-dir")
        .arg(state_dir)
        .arg("poll")
        .args(flags)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "poll {flags:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn poll_json_prints_the_snapshot_with_the_alerts_the_poll_released() {
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    let project_root = tmp.path().join("project");
    for dir in [&config_dir, &project_root] {
        fs::create_dir_all(dir).unwrap();
    }
    let snapshot_file = state_dir.join("snapshot.json");

    let fake_hpc_compose = tmp.path().join("hpc-compose");
    write_script(&fake_hpc_compose, "cat payload.json");
    // The hook is the one sink. While it runs it keeps the alert it was
    // handed and a copy of snapshot.json as the poll wrote it before the
    // dispatch.
    let hook = tmp.path().join("hook");
    let hook_payload = tmp.path().join("hook-payload.json");
    let snapshot_during_dispatch = tmp.path().join("snapshot-during-dispatch.json");
    write_script(
        &hook,
        &format!(
            "cat > '{}'\ncp '{}' '{}'",
            hook_payload.display(),
            snapshot_file.display(),
            snapshot_during_dispatch.display()
        ),
    );
    // Quiet hours are off, so the test does not depend on the time of day.
    fs::write(
        config_dir.join("config.toml"),
        format!(
            "hpc_compose_bin = {:?}\n\n[quiet_hours]\nenabled = false\nstart = \"22:00\"\nend = \"07:00\"\n\n[notifications]\nshell_hook = [{:?}]\n",
            fake_hpc_compose.display().to_string(),
            hook.display().to_string()
        ),
    )
    .unwrap();
    fs::write(
        config_dir.join("projects.toml"),
        format!(
            "[[projects]]\nalias = \"demo\"\nproject_root = {:?}\n",
            project_root.display().to_string()
        ),
    )
    .unwrap();
    let write_payload = |level: &str, state: &str, terminal: bool| {
        let payload = json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "501",
                "scheduler_state": state,
                "scheduler_terminal": terminal,
                "attention": { "level": level, "headline": format!("job {level}") },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(project_root.join("payload.json"), payload.to_string()).unwrap();
    };

    // The first poll is a baseline: nothing to alert about.
    write_payload("running", "RUNNING", false);
    let baseline: Value =
        serde_json::from_str(&poll(&config_dir, &state_dir, &["--json"])).unwrap();
    assert_eq!(baseline["banner_alerts"], json!([]));
    assert_eq!(read_json(&snapshot_file), baseline);
    assert!(!hook_payload.exists(), "no alert, so the hook did not run");

    // The job fails: the poll releases one alert and prints the snapshot
    // that lists it.
    write_payload("failed", "FAILED", true);
    let printed: Value = serde_json::from_str(&poll(
        &config_dir,
        &state_dir,
        &["--json", "--no-desktop-notify"],
    ))
    .unwrap();
    let alerts = printed["banner_alerts"].as_array().unwrap();
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    let alert = &alerts[0];
    let id = alert["id"].as_str().unwrap();
    assert!(
        id.len() == 24 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "the id is the ledger's dedup key: {id}"
    );
    assert_eq!(
        *alert,
        json!({
            "id": id,
            "kind": "job.failed",
            "title": "demo failed",
            "body": "job failed · job 501",
            "urgent": true,
            "job_card_key": "local/501",
            "released_at_unix": printed["generated_at_unix"]
        })
    );
    assert_eq!(
        read_json(&snapshot_file),
        printed,
        "snapshot.json is the snapshot that was printed"
    );

    // The poll had written the snapshot once before the dispatch, without
    // the alert; the hook then got the alert that the snapshot lists now.
    let during_dispatch = read_json(&snapshot_during_dispatch);
    assert_eq!(during_dispatch["banner_alerts"], json!([]));
    assert_eq!(
        during_dispatch["generated_at_unix"],
        printed["generated_at_unix"]
    );
    assert_eq!(during_dispatch["jobs"], printed["jobs"]);
    let handed_to_hook = read_json(&hook_payload);
    assert_eq!(handed_to_hook["title"], alert["title"]);
    assert_eq!(handed_to_hook["body"], alert["body"]);

    // A poll without news releases nothing and keeps the alert listed once.
    fs::remove_file(&hook_payload).unwrap();
    let again: Value = serde_json::from_str(&poll(&config_dir, &state_dir, &["--json"])).unwrap();
    assert_eq!(again["banner_alerts"], printed["banner_alerts"]);
    assert!(!hook_payload.exists(), "nothing was sent twice");

    // A demo poll never has banner alerts.
    let demo: Value =
        serde_json::from_str(&poll(&config_dir, &state_dir, &["--demo", "--json"])).unwrap();
    assert_eq!(demo["banner_alerts"], json!([]));
    assert_eq!(read_json(&snapshot_file)["banner_alerts"], json!([]));
}

fn run_bar(config_dir: &Path, state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
        .arg("--config-dir")
        .arg(config_dir)
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn open_dry_run_and_copy_respect_remote_profile_rerun_restart_and_project_root() {
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&config_dir).unwrap();

    // Rerun uses --parent-job + --relation rerun + --remote=<host> (single arg).
    let out = run_bar(
        &config_dir,
        &state_dir,
        &[
            "open",
            "--dry-run",
            "--action",
            "rerun",
            "--job",
            "4242137",
            "--profile",
            "haicore",
            "--remote",
            "u@login.example",
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let line = String::from_utf8(out.stdout).unwrap();
    assert_eq!(
        line.trim(),
        "hpc-compose up --parent-job 4242137 --relation rerun --profile haicore --remote=u@login.example"
    );

    // Local profile never adds --remote.
    let local = run_bar(
        &config_dir,
        &state_dir,
        &[
            "open",
            "--dry-run",
            "--action",
            "watch",
            "--job",
            "4242137",
            "--profile",
            "local-prof",
        ],
    );
    assert!(local.status.success());
    assert_eq!(
        String::from_utf8(local.stdout).unwrap().trim(),
        "hpc-compose watch --job-id 4242137 --profile local-prof"
    );

    // Restart puts `--` before positional service and dry-run quotes project-root.
    let restart = run_bar(
        &config_dir,
        &state_dir,
        &[
            "open",
            "--dry-run",
            "--action",
            "restart",
            "--job",
            "4242137",
            "--service",
            "web",
            "--remote",
            "u@login.example",
            "--project-root",
            "/tmp/my dir",
        ],
    );
    assert!(restart.status.success());
    assert_eq!(
        String::from_utf8(restart.stdout).unwrap().trim(),
        "cd '/tmp/my dir' && hpc-compose restart --job-id 4242137 --remote=u@login.example -- web"
    );

    // Profile-less remote-login emits --remote=<host> without --profile.
    let login = run_bar(
        &config_dir,
        &state_dir,
        &[
            "open",
            "--dry-run",
            "--action",
            "remote-login",
            "--remote",
            "u@login.example",
        ],
    );
    assert!(login.status.success());
    assert_eq!(
        String::from_utf8(login.stdout).unwrap().trim(),
        "hpc-compose remote login --remote=u@login.example"
    );

    // Leading `-` service name is rejected cleanly.
    let bad = run_bar(
        &config_dir,
        &state_dir,
        &[
            "open",
            "--dry-run",
            "--action",
            "restart",
            "--job",
            "4242137",
            "--service",
            "-evil",
        ],
    );
    assert!(!bad.status.success());

    // `copy` accepts --remote and --project-root and falls back to stdout when no clipboard tool is in PATH.
    let copy = Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
        .env("PATH", "")
        .arg("--config-dir")
        .arg(&config_dir)
        .arg("--state-dir")
        .arg(&state_dir)
        .args([
            "copy",
            "--action",
            "debug",
            "--job",
            "4242137",
            "--remote",
            "u@login.example",
            "--project-root",
            "/tmp/proj",
        ])
        .output()
        .unwrap();
    assert!(
        copy.status.success(),
        "{}",
        String::from_utf8_lossy(&copy.stderr)
    );
    assert_eq!(
        String::from_utf8(copy.stdout).unwrap().trim(),
        "cd /tmp/proj && hpc-compose debug --job-id 4242137 --remote=u@login.example (clipboard: stdout)"
    );
}

#[test]
fn ack_and_snooze_are_cluster_qualified_and_suppress_non_urgent_alerts() {
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    let local_root = tmp.path().join("local-proj");
    let remote_root = tmp.path().join("remote-proj");
    let job_root = tmp.path().join("job-root");
    for dir in [&config_dir, &local_root, &remote_root, &job_root] {
        fs::create_dir_all(dir).unwrap();
    }

    let fake_ssh = tmp.path().join("ssh");
    write_script(&fake_ssh, "exit 0");
    let fake_compose = tmp.path().join("hpc-compose");
    write_script(&fake_compose, "cat payload.json");
    let hook = tmp.path().join("hook");
    let hook_log = tmp.path().join("hook.jsonl");
    write_script(
        &hook,
        &format!(
            "cat >> '{}'; echo >> '{}'",
            hook_log.display(),
            hook_log.display()
        ),
    );

    fs::write(
        config_dir.join("config.toml"),
        format!(
            "hpc_compose_bin = {:?}\nssh_bin = {:?}\n\n[quiet_hours]\nenabled = false\nstart = \"22:00\"\nend = \"07:00\"\n\n[notifications]\nshell_hook = [{:?}]\n",
            fake_compose.display().to_string(),
            fake_ssh.display().to_string(),
            hook.display().to_string(),
        ),
    )
    .unwrap();
    fs::write(
        config_dir.join("projects.toml"),
        format!(
            "[[projects]]\nalias = \"local\"\nproject_root = {:?}\n\n[[projects]]\nalias = \"remote\"\nproject_root = {:?}\nprofile = \"haicore\"\nremote = \"u@haicore.example\"\n",
            local_root.display().to_string(),
            remote_root.display().to_string(),
        ),
    )
    .unwrap();

    let write_job = |root: &Path, level: &str, state: &str, terminal: bool| {
        let payload = json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "501",
                "scheduler_state": state,
                "scheduler_terminal": terminal,
                "attention": { "level": level, "headline": format!("job {level}") },
                "freshness": { "state": "live" }
            }]
        });
        fs::write(root.join("payload.json"), payload.to_string()).unwrap();
    };

    // Baseline both clusters with same numeric job ID 501.
    write_job(&local_root, "running", "RUNNING", false);
    write_job(&remote_root, "running", "RUNNING", false);
    let _ = poll(&config_dir, &state_dir, &["--json", "--no-desktop-notify"]);

    // Snooze ONLY local/501 for 30 minutes.
    let snooze = run_bar(
        &config_dir,
        &state_dir,
        &[
            "snooze",
            "--job",
            "501",
            "--job-root",
            &job_root.display().to_string(),
            "--minutes",
            "30",
        ],
    );
    assert!(
        snooze.status.success(),
        "{}",
        String::from_utf8_lossy(&snooze.stderr)
    );
    let after_snooze = read_json(&state_dir.join("snapshot.json"));
    assert!(after_snooze["snoozed_until_unix"].as_u64().is_some());
    let jobs = after_snooze["jobs"].as_array().unwrap();
    let local_card = jobs.iter().find(|j| j["project_alias"] == "local").unwrap();
    let remote_card = jobs
        .iter()
        .find(|j| j["project_alias"] == "remote")
        .unwrap();
    assert!(local_card["snoozed_until_unix"].as_u64().is_some());
    assert!(remote_card.get("snoozed_until_unix").is_none());
    assert!(job_root.join("annotations.jsonl").exists());

    // Local 501 degrades (non-urgent -> suppressed by snooze), while haicore/501
    // fails (urgent + other cluster -> delivered!).
    write_job(&local_root, "degraded", "RUNNING", false);
    write_job(&remote_root, "failed", "FAILED", true);
    let after_fail: Value = serde_json::from_str(&poll(
        &config_dir,
        &state_dir,
        &["--json", "--no-desktop-notify"],
    ))
    .unwrap();
    let banners = after_fail["banner_alerts"].as_array().unwrap();
    assert_eq!(banners.len(), 1, "{banners:?}");
    assert_eq!(banners[0]["job_card_key"], "haicore/501");
    assert_eq!(banners[0]["kind"], "job.failed");
    assert_eq!(
        fs::read_to_string(&hook_log).unwrap().lines().count(),
        1,
        "snoozed local degradation must not fire shell hook"
    );

    // Cluster-qualified ack clears haicore/501 immediately without touching local/501.
    let ack = run_bar(
        &config_dir,
        &state_dir,
        &["ack", "--job", "501", "--profile", "haicore"],
    );
    assert!(
        ack.status.success(),
        "{}",
        String::from_utf8_lossy(&ack.stderr)
    );
    let after_ack = read_json(&state_dir.join("snapshot.json"));
    let jobs = after_ack["jobs"].as_array().unwrap();
    let local_card = jobs.iter().find(|j| j["project_alias"] == "local").unwrap();
    let remote_card = jobs
        .iter()
        .find(|j| j["project_alias"] == "remote")
        .unwrap();
    assert_eq!(remote_card["seen"], json!(true));
    assert_eq!(remote_card["attention"], json!("none"));
    assert_eq!(local_card["seen"], json!(false));
    assert_eq!(local_card["attention"], json!("degraded"));
}

#[test]
fn invalid_config_is_rejected_and_concurrent_polls_serialize_cleanly() {
    let tmp = tempfile::tempdir().unwrap();
    let bad_cfg = tmp.path().join("bad-cfg");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&bad_cfg).unwrap();

    fs::write(
        bad_cfg.join("config.toml"),
        "[quiet_hours]\nenabled = true\nstart = \"25:00\"\nend = \"07:00\"\n",
    )
    .unwrap();
    let out = run_bar(&bad_cfg, &state_dir, &["poll", "--demo"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("quiet_hours"), "{stderr}");

    fs::write(
        bad_cfg.join("config.toml"),
        "[notifications]\nntfy_url = \"http://insecure.example/topic\"\n",
    )
    .unwrap();
    let out = run_bar(&bad_cfg, &state_dir, &["poll", "--demo"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("https://"), "{stderr}");

    // Concurrent polls serialize under StateLock without corrupting snapshot.json.
    let good_cfg = tmp.path().join("good-cfg");
    let proj = tmp.path().join("proj");
    fs::create_dir_all(&good_cfg).unwrap();
    fs::create_dir_all(&proj).unwrap();
    let fake_compose = tmp.path().join("hpc-compose");
    write_script(&fake_compose, "sleep 0.03\ncat payload.json");
    fs::write(
        proj.join("payload.json"),
        json!({
            "schema_version": 1,
            "jobs": [{
                "job_id": "901",
                "scheduler_state": "RUNNING",
                "scheduler_terminal": false,
                "attention": { "level": "ok", "headline": "healthy" },
                "freshness": { "state": "live" }
            }]
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        good_cfg.join("config.toml"),
        format!(
            "hpc_compose_bin = {:?}\n\n[quiet_hours]\nenabled = false\nstart = \"22:00\"\nend = \"07:00\"\n",
            fake_compose.display().to_string()
        ),
    )
    .unwrap();
    fs::write(
        good_cfg.join("projects.toml"),
        format!(
            "[[projects]]\nalias = \"demo\"\nproject_root = {:?}\n",
            proj.display().to_string()
        ),
    )
    .unwrap();

    let children: Vec<_> = (0..4)
        .map(|_| {
            Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
                .arg("--config-dir")
                .arg(&good_cfg)
                .arg("--state-dir")
                .arg(&state_dir)
                .args(["poll", "--json", "--no-desktop-notify"])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(parsed["schema_version"], json!(1));
    }
    let final_snap = read_json(&state_dir.join("snapshot.json"));
    assert_eq!(final_snap["schema_version"], json!(1));
    assert_eq!(final_snap["jobs"][0]["job_id"], json!("901"));
}
