//! Runs the built `hpc-compose-bar` binary against a fake `hpc-compose` and a
//! temporary configuration and state directory. No real alert sink is
//! configured: the only sink is a shell hook script written by the test.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Value, json};

/// Writes an executable test script at `path`.
///
/// On macOS, executing a newly created `0o755` script triggers per-inode
/// `syspolicyd` scanning. Caching one `0o755` trampoline per shell interpreter
/// under a user-private temp directory, storing `body` in `<path>.body`
/// (`0o644`), and hardlinking (or symlinking) the cached trampoline to `path`
/// avoids that per-script latency across test runs.
fn write_test_script(path: &Path, body: &str) {
    #[cfg(target_os = "macos")]
    {
        if try_write_macos_trampoline_script(path, body) {
            return;
        }
    }
    let _ = fs::remove_file(path);
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(target_os = "macos")]
fn try_write_macos_trampoline_script(path: &Path, body: &str) -> bool {
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    let (trampoline_name, trampoline_body) = if body.starts_with("#!/bin/sh\n") {
        ("tramp-sh", "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n")
    } else if body.starts_with("#!/bin/bash\n") {
        (
            "tramp-bin-bash",
            "#!/bin/sh\nexec /bin/bash \"$0.body\" \"$@\"\n",
        )
    } else if body.starts_with("#!/usr/bin/env bash\n") {
        (
            "tramp-env-bash",
            "#!/bin/sh\nexec /usr/bin/env bash \"$0.body\" \"$@\"\n",
        )
    } else {
        return false;
    };

    let cache_dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
    if fs::create_dir_all(&cache_dir).is_err() {
        return false;
    }
    if !fs::symlink_metadata(&cache_dir)
        .map(|meta| meta.is_dir())
        .unwrap_or(false)
    {
        return false;
    }
    if fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o700)).is_err() {
        return false;
    }

    let trampoline_path = cache_dir.join(trampoline_name);
    if fs::symlink_metadata(&trampoline_path).is_err() {
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = cache_dir.join(format!(
            ".{trampoline_name}.tmp.{}.{seq}",
            std::process::id()
        ));
        if fs::write(&tmp_path, trampoline_body).is_err()
            || fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o755)).is_err()
        {
            let _ = fs::remove_file(&tmp_path);
            return false;
        }
        match fs::hard_link(&tmp_path, &trampoline_path) {
            Ok(()) => {
                let _ = fs::remove_file(&tmp_path);
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                let _ = fs::remove_file(&tmp_path);
            }
            Err(_) => {
                if fs::rename(&tmp_path, &trampoline_path).is_err() {
                    let _ = fs::remove_file(&tmp_path);
                    return false;
                }
            }
        }
    }

    let mut body_os = path.as_os_str().to_os_string();
    body_os.push(".body");
    let body_path = PathBuf::from(body_os);
    if fs::write(&body_path, body).is_err()
        || fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644)).is_err()
    {
        let _ = fs::remove_file(&body_path);
        return false;
    }

    let _ = fs::remove_file(path);
    if fs::hard_link(&trampoline_path, path).is_ok()
        || std::os::unix::fs::symlink(&trampoline_path, path).is_ok()
    {
        return true;
    }
    let _ = fs::remove_file(&body_path);
    false
}

fn write_script(path: &Path, body: &str) {
    write_test_script(path, &format!("#!/bin/sh\n{body}\n"));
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
            "job_card_key": "|/501",
            "released_at_unix": printed["generated_at_unix"]
        })
    );
    assert_eq!(
        read_json(&snapshot_file),
        printed,
        "snapshot.json is the snapshot that was printed"
    );

    // `banner_alerts` is persisted to snapshot.json BEFORE running slow
    // external sinks (like shell_hook), so a process kill mid-sink never
    // permanently drops native banner alerts after ledger recording.
    let during_dispatch = read_json(&snapshot_during_dispatch);
    assert_eq!(during_dispatch["banner_alerts"], printed["banner_alerts"]);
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

/// A configuration with one local project, whose `hpc-compose` prints
/// `payload.json`, and a shell hook that appends each alert to `hook.jsonl`.
/// Returns (config dir, state dir, project root, hook log).
fn local_project_with_hook(tmp: &Path) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
    let config_dir = tmp.join("config");
    let state_dir = tmp.join("state");
    let project_root = tmp.join("project");
    for dir in [&config_dir, &project_root] {
        fs::create_dir_all(dir).unwrap();
    }
    let fake_hpc_compose = tmp.join("hpc-compose");
    write_script(&fake_hpc_compose, "cat payload.json");
    let hook = tmp.join("hook");
    let hook_log = tmp.join("hook.jsonl");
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
            "hpc_compose_bin = {:?}\n\n[quiet_hours]\nenabled = false\nstart = \"22:00\"\nend = \"07:00\"\n\n[notifications]\nshell_hook = [{:?}]\n",
            fake_hpc_compose.display().to_string(),
            hook.display().to_string()
        ),
    )
    .unwrap();
    fs::write(
        config_dir.join("projects.toml"),
        format!(
            "[[projects]]\nalias = \"train\"\nproject_root = {:?}\n",
            project_root.display().to_string()
        ),
    )
    .unwrap();
    (config_dir, state_dir, project_root, hook_log)
}

fn write_job_501(project_root: &Path, level: &str, state: &str, terminal: bool) {
    let payload = json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "501",
            "scheduler_state": state,
            "scheduler_terminal": terminal,
            "attention": { "level": level, "headline": format!("trainer {level}") },
            "freshness": { "state": "live" }
        }]
    });
    fs::write(project_root.join("payload.json"), payload.to_string()).unwrap();
}

fn hook_lines(hook_log: &Path) -> usize {
    fs::read_to_string(hook_log).map_or(0, |log| log.lines().count())
}

#[test]
fn demo_poll_sets_real_state_aside_and_a_later_failure_is_still_alerted() {
    let tmp = tempfile::tempdir().unwrap();
    let (config_dir, state_dir, project_root, hook_log) = local_project_with_hook(tmp.path());
    let snapshot_file = state_dir.join("snapshot.json");
    let set_aside = state_dir.join("snapshot.before-demo.json");
    let ledger = state_dir.join("notifications-ledger.jsonl");

    write_job_501(&project_root, "running", "RUNNING", false);
    let real: Value = serde_json::from_str(&poll(&config_dir, &state_dir, &["--json"])).unwrap();
    assert!(real.get("demo").is_none(), "written only for example data");
    let ledger_before = fs::read_to_string(&ledger).unwrap_or_default();

    // Example data is shown, the real snapshot is set aside, and nothing is
    // recorded as delivered.
    let demo: Value =
        serde_json::from_str(&poll(&config_dir, &state_dir, &["--demo", "--json"])).unwrap();
    assert_eq!(demo["demo"], json!(true));
    assert_eq!(read_json(&snapshot_file)["demo"], json!(true));
    assert_eq!(read_json(&set_aside), real);
    assert_eq!(
        fs::read_to_string(&ledger).unwrap_or_default(),
        ledger_before
    );
    assert_eq!(hook_lines(&hook_log), 0);

    // Example jobs cannot be acknowledged or handed off.
    let ack = run_bar(&config_dir, &state_dir, &["ack", "--job", "4242137"]);
    assert!(!ack.status.success());
    assert!(
        String::from_utf8_lossy(&ack.stderr).contains("example data from `poll --demo`"),
        "{}",
        String::from_utf8_lossy(&ack.stderr)
    );
    let open = run_bar(
        &config_dir,
        &state_dir,
        &[
            "open",
            "--dry-run",
            "--job",
            "4242137",
            "--profile",
            "haicore",
            "--remote",
            "researcher@haicore.example",
            "--action",
            "watch",
        ],
    );
    assert!(
        !open.status.success(),
        "{}",
        String::from_utf8_lossy(&open.stdout)
    );
    assert!(String::from_utf8_lossy(&open.stderr).contains("example data"));

    // A second demo poll keeps the real snapshot, not the example one.
    let _ = poll(&config_dir, &state_dir, &["--demo"]);
    assert_eq!(read_json(&set_aside), real);

    // The real job fails meanwhile: the next real poll compares with the
    // real snapshot and alerts.
    write_job_501(&project_root, "failed", "FAILED", true);
    let after: Value = serde_json::from_str(&poll(
        &config_dir,
        &state_dir,
        &["--json", "--no-desktop-notify"],
    ))
    .unwrap();
    assert!(after.get("demo").is_none());
    let alerts = after["banner_alerts"].as_array().unwrap();
    assert_eq!(alerts.len(), 1, "{after}");
    assert_eq!(alerts[0]["kind"], "job.failed");
    assert_eq!(hook_lines(&hook_log), 1);
    assert!(!set_aside.exists(), "the real snapshot is current again");
}

#[test]
fn an_acknowledgment_covers_one_ended_attempt_and_a_requeued_failure_alerts_again() {
    let tmp = tempfile::tempdir().unwrap();
    let (config_dir, state_dir, project_root, hook_log) = local_project_with_hook(tmp.path());
    let poll_json = |flags: &[&str]| -> Value {
        serde_json::from_str(&poll(&config_dir, &state_dir, flags)).unwrap()
    };
    let card = |snap: &Value| snap["jobs"][0].clone();

    write_job_501(&project_root, "running", "RUNNING", false);
    let _ = poll_json(&["--json"]);

    // A running job has no outcome to acknowledge yet.
    let early = run_bar(&config_dir, &state_dir, &["ack", "--job", "501"]);
    assert!(!early.status.success());
    assert!(
        String::from_utf8_lossy(&early.stderr).contains("job 501 is still running"),
        "{}",
        String::from_utf8_lossy(&early.stderr)
    );

    write_job_501(&project_root, "failed", "FAILED", true);
    let failed = poll_json(&["--json", "--no-desktop-notify"]);
    let first_alert = failed["banner_alerts"][0]["id"].clone();
    assert!(first_alert.is_string(), "{failed}");
    assert_eq!(hook_lines(&hook_log), 1);

    let ack = run_bar(&config_dir, &state_dir, &["ack", "--job", "501"]);
    assert!(
        ack.status.success(),
        "{}",
        String::from_utf8_lossy(&ack.stderr)
    );
    let acknowledged = read_json(&state_dir.join("snapshot.json"));
    assert_eq!(card(&acknowledged)["seen"], json!(true));
    assert_eq!(card(&acknowledged)["attention"], json!("none"));
    assert_eq!(
        card(&poll_json(&["--json"]))["seen"],
        json!(true),
        "the acknowledgment holds while the job stays failed"
    );

    // Requeued: a new attempt nobody has seen.
    write_job_501(&project_root, "running", "RUNNING", false);
    let requeued = poll_json(&["--json"]);
    assert_eq!(card(&requeued)["seen"], json!(false));

    // Its failure is a new alert (a second later: alerts are dated to the
    // second).
    std::thread::sleep(std::time::Duration::from_millis(1_100));
    write_job_501(&project_root, "failed", "FAILED", true);
    let failed_again = poll_json(&["--json", "--no-desktop-notify"]);
    assert_eq!(card(&failed_again)["seen"], json!(false));
    assert_eq!(card(&failed_again)["attention"], json!("action_required"));
    let alerts = failed_again["banner_alerts"].as_array().unwrap();
    assert!(
        alerts
            .iter()
            .any(|a| a["kind"] == "job.failed" && a["id"] != first_alert),
        "{alerts:?}"
    );
    assert_eq!(hook_lines(&hook_log), 2);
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
fn rerun_preserves_selected_project_overlay_order_and_cluster_or_declines() {
    use hpc_compose_bar::config::TrackedProject;
    use hpc_compose_bar::fetch_guard::parse_jobs_list_payload;
    use hpc_compose_bar::snapshot::SeenState;

    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    let project_root = tmp.path().join("project");
    fs::create_dir_all(&config_dir).unwrap();
    fs::create_dir_all(&project_root).unwrap();
    let cli = tmp.path().join("hpc-compose");
    write_script(&cli, "printf '%s\\n' \"$@\" > args.txt\ncat status.json");
    fs::write(
        config_dir.join("config.toml"),
        format!("hpc_compose_bin = {cli:?}\n"),
    )
    .unwrap();
    for file in [
        "compose.yaml",
        "train.yaml",
        "site override.yaml",
        "last.yaml",
    ] {
        fs::write(project_root.join(file), "services: {}\n").unwrap();
    }

    for remote in [None, Some("u@login.example")] {
        let project = TrackedProject {
            alias: "test".into(),
            project_root: project_root.clone(),
            compose_file: Some("compose.yaml".into()),
            profile: Some("gpu".into()),
            remote: remote.map(String::from),
            notify_email_configured: false,
        };
        let dir = if remote.is_some() {
            Path::new("/remote/staged")
        } else {
            project_root.as_path()
        };
        let mut record = json!({
            "schema_version": 3, "job_id": "42", "kind": "main", "backend": "slurm",
            "cluster_profile": "gpu", "submit_dir": dir, "compose_file": dir.join("train.yaml"),
            "scheduler_terminal": true
        });
        let mut cards = Vec::new();
        parse_jobs_list_payload(
            &json!({"jobs": [record]}),
            &project,
            &SeenState::default(),
            0,
            &mut cards,
        )
        .unwrap();
        let primary = cards[0].rerun_file.as_deref().unwrap();
        assert_eq!(Path::new(primary), project_root.join("train.yaml"));
        let mut args = vec![
            "open",
            "--action",
            "rerun",
            "--dry-run",
            "--job",
            "42",
            "--profile",
            "gpu",
            "--project-root",
            project_root.to_str().unwrap(),
            "--compose-file",
            primary,
        ];
        if let Some(host) = remote {
            args.extend(["--remote", host]);
        }
        let run = |record: &Value, extra: &[&str]| {
            fs::write(
                project_root.join("status.json"),
                json!({"schema_version": 1, "record": record}).to_string(),
            )
            .unwrap();
            run_bar(&config_dir, &state_dir, &[args.as_slice(), extra].concat())
        };
        record["overlay_files"] = json!([dir.join("site override.yaml"), dir.join("last.yaml")]);
        let preview = run(&record, &[]);
        assert!(
            preview.status.success(),
            "{}",
            String::from_utf8_lossy(&preview.stderr)
        );
        let text = String::from_utf8(preview.stdout).unwrap();
        let root = project_root.display();
        let suffix = remote.map_or_else(String::new, |host| format!(" --remote={host}"));
        assert_eq!(
            text.trim(),
            format!(
                "cd {root} && {} up -f {root}/train.yaml -f '{root}/site override.yaml' -f {root}/last.yaml --parent-job 42 --relation rerun --profile gpu{suffix}",
                cli.display()
            )
        );
        // The structured preview names the same command, the target, and
        // the input files in the order they are passed.
        let json_preview = run(&record, &["--json"]);
        assert!(json_preview.status.success());
        let preview: Value = serde_json::from_slice(&json_preview.stdout).unwrap();
        assert_eq!(preview["command"], text.trim());
        assert_eq!(preview["action"], "rerun");
        assert_eq!(preview["mutating"], true);
        assert_eq!(preview["job_id"], "42");
        assert_eq!(preview["profile"], "gpu");
        assert_eq!(preview["remote"], json!(remote));
        assert_eq!(preview["project_root"], project_root.display().to_string());
        assert_eq!(
            preview["compose_files"],
            json!([
                project_root.join("train.yaml"),
                project_root.join("site override.yaml"),
                project_root.join("last.yaml")
            ])
        );
        assert_eq!(preview["warnings"], json!([]));
        let status_args = fs::read_to_string(project_root.join("args.txt")).unwrap();
        assert!(status_args.starts_with("status\n--job-id\n42\n"));
        assert!(status_args.contains(&format!("-f\n{primary}\n")));
        assert_eq!(
            status_args.contains("--remote=u@login.example"),
            remote.is_some()
        );
        assert!(!status_args.contains("--yes"));

        let mut changed = record.clone();
        changed["overlay_files"] = json!([dir.join("last.yaml")]);
        let stale = run(&changed, &["--expect-command", text.trim()]);
        assert!(!stale.status.success());
        assert!(String::from_utf8_lossy(&stale.stderr).contains("changed since preview"));
        for (field, invalid) in [
            ("job_id", json!("43")),
            ("kind", json!("notebook")),
            ("cluster_profile", json!("other")),
            ("compose_file", json!(dir.join("compose.yaml"))),
            ("overlay_files", json!([dir.join("missing.yaml")])),
            ("overlay_files", json!([dir.join("../outside.yaml")])),
        ] {
            let mut changed = record.clone();
            changed[field] = invalid;
            let refused = run(&changed, &[]);
            assert!(
                !refused.status.success() && refused.stdout.is_empty(),
                "{field}"
            );
        }
    }
}

#[test]
fn open_dry_run_and_copy_respect_remote_profile_rerun_restart_and_project_root() {
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&config_dir).unwrap();

    // Rerun without the original selection must never fall back to compose.yaml.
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
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--project-root"));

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
    // Watch opens the full-screen view, also for a remote job (whose watch
    // would otherwise fall back to line output).
    assert_eq!(
        String::from_utf8(local.stdout).unwrap().trim(),
        "hpc-compose watch --watch-mode tui --job-id 4242137 --profile local-prof"
    );
    // A profile without the project directory may resolve elsewhere: said.
    assert!(
        String::from_utf8_lossy(&local.stderr).contains("no --project-root: profile 'local-prof'"),
        "{}",
        String::from_utf8_lossy(&local.stderr)
    );

    // A queued job is withdrawn, not stopped through a supervisor that has
    // not started: plain `cancel`, without `--graceful` or `--yes`.
    let withdraw = run_bar(
        &config_dir,
        &state_dir,
        &[
            "open",
            "--dry-run",
            "--action",
            "cancel-queued",
            "--job",
            "4242137",
            "--remote",
            "u@login.example",
        ],
    );
    assert!(withdraw.status.success());
    assert_eq!(
        String::from_utf8(withdraw.stdout).unwrap().trim(),
        "hpc-compose cancel --job-id 4242137 --remote=u@login.example"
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

    // `copy` accepts --remote and --project-root. Without a clipboard program
    // it prints the command and fails instead of claiming a copy.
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
    assert_eq!(copy.status.code(), Some(1));
    assert_eq!(
        String::from_utf8(copy.stdout).unwrap().trim(),
        "cd /tmp/proj && hpc-compose debug --job-id 4242137 --remote=u@login.example"
    );
    assert!(
        String::from_utf8_lossy(&copy.stderr).contains("not copied: no clipboard program"),
        "{}",
        String::from_utf8_lossy(&copy.stderr)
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

    // Without a job directory the job is muted just the same, and nothing is
    // written beside the job: the menu bar app does not know the directory.
    fs::remove_file(job_root.join("annotations.jsonl")).unwrap();
    let unannotated = run_bar(&config_dir, &state_dir, &["snooze", "--job", "501"]);
    assert!(
        unannotated.status.success(),
        "{}",
        String::from_utf8_lossy(&unannotated.stderr)
    );
    let muted = read_json(&state_dir.join("snapshot.json"));
    assert!(muted["snoozed_until_unix"].as_u64() > after_snooze["snoozed_until_unix"].as_u64());
    assert!(!job_root.join("annotations.jsonl").exists());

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
    assert_eq!(banners[0]["job_card_key"], "haicore|u@haicore.example/501");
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
        &[
            "ack",
            "--job",
            "501",
            "--profile",
            "haicore",
            "--remote",
            "u@haicore.example",
        ],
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

    // The next poll reads the same failure again: it stays acknowledged and
    // is not counted as an alert.
    assert_eq!(after_ack["counts"]["action_required"], json!(0));
    let next: Value = serde_json::from_str(&poll(
        &config_dir,
        &state_dir,
        &["--json", "--no-desktop-notify"],
    ))
    .unwrap();
    assert_eq!(next["counts"]["action_required"], json!(0), "{next}");
}

#[test]
fn shared_profile_never_transfers_an_ack_or_snooze_to_another_host() {
    use hpc_compose_bar::snapshot::{
        demo_snapshot, load_seen_state, read_snapshot, write_snapshot_atomic,
    };

    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    let job_root = tmp.path().join("job");
    for dir in [&config_dir, &state_dir, &job_root] {
        fs::create_dir_all(dir).unwrap();
    }
    let mut snapshot = demo_snapshot(1_000);
    snapshot.demo = false;
    let mut first_terminal = snapshot.jobs[0].clone();
    first_terminal.job_id = "501".into();
    first_terminal.profile = Some("gpu".into());
    first_terminal.remote = Some("u@cluster-a".into());
    let mut second_terminal = first_terminal.clone();
    second_terminal.remote = Some("u@cluster-b".into());
    let mut first_running = snapshot.jobs.iter().find(|j| !j.terminal).unwrap().clone();
    first_running.job_id = "502".into();
    first_running.profile = Some("gpu".into());
    first_running.remote = Some("u@cluster-a".into());
    let mut second_running = first_running.clone();
    second_running.remote = Some("u@cluster-b".into());
    snapshot.jobs = vec![
        first_terminal,
        second_terminal,
        first_running,
        second_running,
    ];
    write_snapshot_atomic(&state_dir, &snapshot).unwrap();
    fs::write(
        state_dir.join("brain-state.json"),
        json!({
            "seen_terminal_jobs": ["gpu/501"],
            "snoozed_jobs_until_unix": {"gpu/502": u64::MAX}
        })
        .to_string(),
    )
    .unwrap();
    let legacy = load_seen_state(&state_dir);
    assert!(legacy.seen_terminal_jobs.is_empty());
    assert!(legacy.snoozed_jobs_until_unix.is_empty());
    let incomplete = run_bar(
        &config_dir,
        &state_dir,
        &["ack", "--job", "501", "--profile", "gpu"],
    );
    assert!(!incomplete.status.success());
    assert!(String::from_utf8_lossy(&incomplete.stderr).contains("--remote"));
    assert_eq!(read_snapshot(&state_dir).unwrap(), snapshot);

    // Snoozing a terminal job is rejected cleanly.
    let bad_snooze = run_bar(
        &config_dir,
        &state_dir,
        &[
            "snooze",
            "--job",
            "501",
            "--profile",
            "gpu",
            "--remote",
            "u@cluster-a",
            "--minutes",
            "30",
        ],
    );
    assert!(!bad_snooze.status.success());
    assert!(
        String::from_utf8_lossy(&bad_snooze.stderr).contains("already finished"),
        "{}",
        String::from_utf8_lossy(&bad_snooze.stderr)
    );

    let ack_out = run_bar(
        &config_dir,
        &state_dir,
        &[
            "ack",
            "--job",
            "501",
            "--profile",
            "gpu",
            "--remote",
            "u@cluster-a",
        ],
    );
    assert!(
        ack_out.status.success(),
        "{}",
        String::from_utf8_lossy(&ack_out.stderr)
    );
    let snooze_out = run_bar(
        &config_dir,
        &state_dir,
        &[
            "snooze",
            "--job",
            "502",
            "--profile",
            "gpu",
            "--remote",
            "u@cluster-a",
            "--job-root",
            job_root.to_str().unwrap(),
            "--minutes",
            "30",
        ],
    );
    assert!(
        snooze_out.status.success(),
        "{}",
        String::from_utf8_lossy(&snooze_out.stderr)
    );
    let saved = read_snapshot(&state_dir).unwrap();
    assert!(saved.jobs[0].seen);
    assert_eq!(saved.jobs[1], snapshot.jobs[1]);
    assert!(saved.jobs[2].snoozed_until_unix.is_some());
    assert_eq!(saved.jobs[3], snapshot.jobs[3]);
    let persisted = load_seen_state(&state_dir);
    assert!(
        persisted.is_job_seen(hpc_compose_bar::snapshot::JobCardKey::new(
            Some("gpu"),
            Some("u@cluster-a"),
            "501",
        ))
    );
    assert!(
        !persisted.is_job_seen(hpc_compose_bar::snapshot::JobCardKey::new(
            Some("gpu"),
            Some("u@cluster-b"),
            "501",
        ))
    );
    assert!(
        persisted
            .snooze_until(
                hpc_compose_bar::snapshot::JobCardKey::new(
                    Some("gpu"),
                    Some("u@cluster-a"),
                    "502",
                ),
                0,
            )
            .is_some()
    );
    assert_eq!(
        persisted.snooze_until(
            hpc_compose_bar::snapshot::JobCardKey::new(Some("gpu"), Some("u@cluster-b"), "502"),
            0,
        ),
        None
    );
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

#[test]
fn rerun_accepts_relative_project_root_and_symlink_aliases() {
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    let real_root = tmp.path().join("real-project");
    let link_root = tmp.path().join("link-project");
    fs::create_dir_all(&config_dir).unwrap();
    fs::create_dir_all(&real_root).unwrap();
    std::os::unix::fs::symlink(&real_root, &link_root).unwrap();

    let cli = tmp.path().join("hpc-compose");
    write_script(&cli, "cat status.json");
    fs::write(
        config_dir.join("config.toml"),
        format!("hpc_compose_bin = {cli:?}\n"),
    )
    .unwrap();
    let train = real_root.join("train.yaml");
    fs::write(&train, "services: {}\n").unwrap();

    let record = json!({
        "schema_version": 3,
        "job_id": "42",
        "kind": "main",
        "backend": "slurm",
        "cluster_profile": "gpu",
        "submit_dir": real_root,
        "compose_file": train,
        "overlay_files": [],
        "scheduler_terminal": true
    });
    fs::write(
        real_root.join("status.json"),
        json!({"schema_version": 1, "record": record}).to_string(),
    )
    .unwrap();

    // Relative `--project-root .` from inside the project directory.
    let rel_out = Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
        .current_dir(&real_root)
        .args([
            "--config-dir",
            config_dir.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "open",
            "--action",
            "rerun",
            "--dry-run",
            "--job",
            "42",
            "--profile",
            "gpu",
            "--project-root",
            ".",
            "--compose-file",
            train.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        rel_out.status.success(),
        "relative --project-root . failed: {}",
        String::from_utf8_lossy(&rel_out.stderr)
    );

    // Symlinked `--project-root` with real `--compose-file`, and vice versa.
    let link_train = link_root.join("train.yaml");
    for (root_arg, file_arg) in [(&link_root, &train), (&real_root, &link_train)] {
        let out = run_bar(
            &config_dir,
            &state_dir,
            &[
                "open",
                "--action",
                "rerun",
                "--dry-run",
                "--job",
                "42",
                "--profile",
                "gpu",
                "--project-root",
                root_arg.to_str().unwrap(),
                "--compose-file",
                file_arg.to_str().unwrap(),
            ],
        );
        assert!(
            out.status.success(),
            "symlink alias ({}, {}) failed: {}",
            root_arg.display(),
            file_arg.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn cli_help_config_print_defaults_and_manual_poll_summary() {
    let tmp = tempfile::tempdir().unwrap();
    let (config_dir, state_dir, project_root, _) = local_project_with_hook(tmp.path());

    // `poll --manual` without `--json` prints a concise summary and writes prompt.json alongside snapshot.json.
    write_job_501(&project_root, "failed", "FAILED", true);
    let summary = poll(
        &config_dir,
        &state_dir,
        &["--manual", "--no-desktop-notify"],
    );
    assert!(
        summary.contains("Polled 1 project: 1 job (1 need attention). Wrote "),
        "{summary:?}"
    );
    assert!(summary.contains("snapshot.json"), "{summary:?}");
    assert!(
        state_dir.join("prompt.json").is_file(),
        "poll must write compact prompt.json alongside snapshot.json"
    );

    // Degraded jobs are surfaced alongside action_required in `poll --manual`.
    write_job_501(&project_root, "degraded", "RUNNING", false);
    let degraded_summary = poll(
        &config_dir,
        &state_dir,
        &["--manual", "--no-desktop-notify"],
    );
    assert!(
        degraded_summary.contains("Polled 1 project: 1 job (0 need attention, 1 degraded). Wrote "),
        "{degraded_summary:?}"
    );

    // `config --print-defaults` works even if config.toml has a typo, and prints valid TOML.
    let broken_cfg = tmp.path().join("broken-cfg");
    fs::create_dir_all(&broken_cfg).unwrap();
    fs::write(
        broken_cfg.join("config.toml"),
        "poll_intervall_seconds = 5\n",
    )
    .unwrap();
    let defaults_out = run_bar(&broken_cfg, &state_dir, &["config", "--print-defaults"]);
    assert!(
        defaults_out.status.success(),
        "{}",
        String::from_utf8_lossy(&defaults_out.stderr)
    );
    let defaults_text = String::from_utf8(defaults_out.stdout).unwrap();
    for key in [
        "keepalive_policy",
        "quiet_hours",
        "notifications",
        "terminal",
        "glance_mode",
        "hpc_compose_bin",
        "ssh_bin",
    ] {
        assert!(defaults_text.contains(key), "missing {key}");
    }

    // Typo in config.toml fails loudly on poll with suggestion.
    let bad_poll = run_bar(&broken_cfg, &state_dir, &["poll"]);
    assert!(!bad_poll.status.success());
    let stderr = String::from_utf8_lossy(&bad_poll.stderr);
    assert!(
        stderr.contains("poll_intervall_seconds") && stderr.contains("poll_interval_seconds"),
        "{stderr}"
    );

    // Plain-English poll help and flag descriptions.
    let top_help = Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(top_help.status.success());
    let top_text = String::from_utf8(top_help.stdout).unwrap();
    assert!(
        top_text.contains("reuses open SSH sessions only, never prompts for 2FA"),
        "{top_text}"
    );
    assert!(!top_text.contains("fail-closed 0-packet"), "{top_text}");
    assert!(
        top_text.contains("Directory containing config.toml"),
        "{top_text}"
    );
    assert!(
        top_text.contains("Directory storing snapshot.json"),
        "{top_text}"
    );

    let render_help = Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
        .args(["render", "--help"])
        .output()
        .unwrap();
    let render_text = String::from_utf8(render_help.stdout).unwrap();
    for phrase in [
        "Override status-line density",
        "Emit tmux color styling",
        "Use the light-theme color palette",
        "Use plain ASCII status glyphs",
        "Render the built-in example snapshot",
    ] {
        assert!(
            render_text.contains(phrase),
            "missing '{phrase}' in:\n{render_text}"
        );
    }
}

#[test]
fn add_command_discovers_specs_handles_flags_duplicates_dry_run_and_errors() {
    use hpc_compose_bar::config::load_projects;

    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("fresh-config");
    let state_dir = tmp.path().join("state");

    // Project 1 has both hpc-compose.yaml and compose.yaml -> prefers hpc-compose.yaml.
    let proj_hpc = tmp.path().join("train");
    fs::create_dir_all(&proj_hpc).unwrap();
    fs::write(proj_hpc.join("hpc-compose.yaml"), "services: {}\n").unwrap();
    fs::write(proj_hpc.join("compose.yaml"), "services: {}\n").unwrap();

    // --dry-run prints the entry without creating config_dir or projects.toml.
    let dry = run_bar(
        &config_dir,
        &state_dir,
        &["add", proj_hpc.to_str().unwrap(), "--dry-run"],
    );
    assert!(
        dry.status.success(),
        "{}",
        String::from_utf8_lossy(&dry.stderr)
    );
    let dry_stdout = String::from_utf8(dry.stdout).unwrap();
    assert!(dry_stdout.contains("[[projects]]"), "{dry_stdout}");
    assert!(dry_stdout.contains("alias = \"train\""), "{dry_stdout}");
    assert!(
        dry_stdout.contains("compose_file = \"hpc-compose.yaml\""),
        "{dry_stdout}"
    );
    assert!(
        !config_dir.join("projects.toml").exists(),
        "--dry-run must not write projects.toml"
    );

    // Real add creates config_dir (0o700) and projects.toml (0o600) atomically.
    let added = run_bar(
        &config_dir,
        &state_dir,
        &["add", proj_hpc.to_str().unwrap()],
    );
    assert!(
        added.status.success(),
        "{}",
        String::from_utf8_lossy(&added.stderr)
    );
    let canon_hpc = fs::canonicalize(&proj_hpc).unwrap();
    let projects_path = config_dir.join("projects.toml");
    let added_stdout = String::from_utf8(added.stdout).unwrap();
    assert_eq!(
        added_stdout.trim(),
        format!(
            "Added project 'train' ({}, hpc-compose.yaml) to {}",
            canon_hpc.display(),
            projects_path.display()
        )
    );
    assert_eq!(
        fs::metadata(&config_dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(&projects_path).unwrap().permissions().mode() & 0o777,
        0o600
    );

    // Re-running add on the same project is idempotent and exits 0.
    let dup = run_bar(
        &config_dir,
        &state_dir,
        &["add", proj_hpc.to_str().unwrap(), "--alias", "other-name"],
    );
    assert!(
        dup.status.success(),
        "{}",
        String::from_utf8_lossy(&dup.stderr)
    );
    assert_eq!(
        String::from_utf8(dup.stdout).unwrap().trim(),
        format!("Already tracked as 'train' in {}", projects_path.display())
    );

    // Same directory with a distinct profile + remote + compose-file is a distinct entry.
    let with_flags = run_bar(
        &config_dir,
        &state_dir,
        &[
            "add",
            proj_hpc.to_str().unwrap(),
            "--alias",
            "train-gpu",
            "--compose-file",
            "compose.yaml",
            "--profile",
            "haicore",
            "--remote",
            "researcher@haicore.example",
        ],
    );
    assert!(
        with_flags.status.success(),
        "{}",
        String::from_utf8_lossy(&with_flags.stderr)
    );
    let with_flags_out = String::from_utf8(with_flags.stdout).unwrap();
    assert!(
        with_flags_out.contains("Added project 'train-gpu'")
            && with_flags_out.contains("compose.yaml")
            && with_flags_out.contains("profile=haicore")
            && with_flags_out.contains("remote=researcher@haicore.example"),
        "{with_flags_out}"
    );

    // Omitting PATH defaults to current working directory and auto-discovers compose.yaml.
    let proj_cwd = tmp.path().join("eval-suite");
    fs::create_dir_all(&proj_cwd).unwrap();
    fs::write(proj_cwd.join("compose.yaml"), "services: {}\n").unwrap();
    let cwd_add = Command::new(env!("CARGO_BIN_EXE_hpc-compose-bar"))
        .current_dir(&proj_cwd)
        .args([
            "--config-dir",
            config_dir.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "add",
        ])
        .output()
        .unwrap();
    assert!(
        cwd_add.status.success(),
        "{}",
        String::from_utf8_lossy(&cwd_add.stderr)
    );
    let canon_cwd = fs::canonicalize(&proj_cwd).unwrap();
    let cwd_stdout = String::from_utf8(cwd_add.stdout).unwrap();
    assert_eq!(
        cwd_stdout.trim(),
        format!(
            "Added project 'eval-suite' ({}, compose.yaml) to {}",
            canon_cwd.display(),
            projects_path.display()
        )
    );

    // Symlinked alias to an already-tracked directory is also caught as duplicate.
    let link_cwd = tmp.path().join("eval-link");
    std::os::unix::fs::symlink(&proj_cwd, &link_cwd).unwrap();
    let sym_dup = run_bar(
        &config_dir,
        &state_dir,
        &["add", link_cwd.to_str().unwrap()],
    );
    assert!(sym_dup.status.success());
    assert!(
        String::from_utf8(sym_dup.stdout)
            .unwrap()
            .contains("Already tracked as 'eval-suite'"),
    );

    // Verify all 3 entries parse cleanly via load_projects.
    let loaded = load_projects(&config_dir).unwrap();
    assert_eq!(loaded.projects.len(), 3, "{:?}", loaded.projects);
    assert_eq!(loaded.projects[0].alias, "train");
    assert_eq!(
        loaded.projects[0].compose_file.as_deref(),
        Some("hpc-compose.yaml")
    );
    assert_eq!(loaded.projects[1].alias, "train-gpu");
    assert_eq!(
        loaded.projects[1].compose_file.as_deref(),
        Some("compose.yaml")
    );
    assert_eq!(loaded.projects[1].profile.as_deref(), Some("haicore"));
    assert_eq!(
        loaded.projects[1].remote.as_deref(),
        Some("researcher@haicore.example")
    );
    assert_eq!(loaded.projects[2].alias, "eval-suite");
    assert_eq!(
        loaded.projects[2].compose_file.as_deref(),
        Some("compose.yaml")
    );

    // Error cases: missing dir, file instead of dir, empty dir with no compose file,
    // missing explicit --compose-file, invalid --remote, invalid --alias, malformed projects.toml.
    let missing_dir = run_bar(
        &config_dir,
        &state_dir,
        &["add", tmp.path().join("does-not-exist").to_str().unwrap()],
    );
    assert!(!missing_dir.status.success());
    assert!(
        String::from_utf8_lossy(&missing_dir.stderr).contains("does not exist"),
        "{}",
        String::from_utf8_lossy(&missing_dir.stderr)
    );

    let not_a_dir = run_bar(
        &config_dir,
        &state_dir,
        &["add", proj_hpc.join("compose.yaml").to_str().unwrap()],
    );
    assert!(!not_a_dir.status.success());
    assert!(
        String::from_utf8_lossy(&not_a_dir.stderr).contains("not a directory"),
        "{}",
        String::from_utf8_lossy(&not_a_dir.stderr)
    );

    let empty_dir = tmp.path().join("empty");
    fs::create_dir_all(&empty_dir).unwrap();
    let no_spec = run_bar(
        &config_dir,
        &state_dir,
        &["add", empty_dir.to_str().unwrap()],
    );
    assert!(!no_spec.status.success());
    let no_spec_err = String::from_utf8_lossy(&no_spec.stderr);
    assert!(
        no_spec_err.contains("no compose file found") && no_spec_err.contains("--compose-file"),
        "{no_spec_err}"
    );

    let bad_file = run_bar(
        &config_dir,
        &state_dir,
        &[
            "add",
            proj_hpc.to_str().unwrap(),
            "--compose-file",
            "missing.yaml",
        ],
    );
    assert!(!bad_file.status.success());
    assert!(String::from_utf8_lossy(&bad_file.stderr).contains("missing.yaml"));

    let bad_remote = run_bar(
        &config_dir,
        &state_dir,
        &[
            "add",
            proj_hpc.to_str().unwrap(),
            "--remote",
            "-oProxyCommand=evil",
        ],
    );
    assert!(!bad_remote.status.success());

    let bad_alias = run_bar(
        &config_dir,
        &state_dir,
        &["add", proj_hpc.to_str().unwrap(), "--alias", "../evil"],
    );
    assert!(!bad_alias.status.success());

    // Malformed existing projects.toml is never clobbered.
    let broken_cfg = tmp.path().join("broken-projects");
    fs::create_dir_all(&broken_cfg).unwrap();
    let broken_body = "[[project]]\nalias = \"typo\"\n";
    fs::write(broken_cfg.join("projects.toml"), broken_body).unwrap();
    let malformed = run_bar(
        &broken_cfg,
        &state_dir,
        &["add", proj_hpc.to_str().unwrap()],
    );
    assert!(!malformed.status.success());
    assert_eq!(
        fs::read_to_string(broken_cfg.join("projects.toml")).unwrap(),
        broken_body
    );
}

#[test]
fn ack_prunes_banner_alerts_and_snooze_prunes_only_non_urgent_and_skips_zero_annotation() {
    use hpc_compose_bar::snapshot::{
        AlertTransition, BannerAlert, TransitionKind, demo_snapshot, read_snapshot,
        write_snapshot_atomic,
    };

    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let state_dir = tmp.path().join("state");
    let job_root = tmp.path().join("job-root");
    for dir in [&config_dir, &state_dir, &job_root] {
        fs::create_dir_all(dir).unwrap();
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut snap = demo_snapshot(now);
    snap.demo = false;
    let mut terminal_job = snap.jobs.iter().find(|j| j.terminal).unwrap().clone();
    terminal_job.job_id = "601".into();
    terminal_job.profile = None;
    terminal_job.remote = None;
    terminal_job.seen = false;
    let mut live_job = snap.jobs.iter().find(|j| !j.terminal).unwrap().clone();
    live_job.job_id = "602".into();
    live_job.profile = None;
    live_job.remote = None;
    live_job.attention = hpc_compose_bar::snapshot::VisualAttention::Degraded;
    snap.jobs = vec![terminal_job.clone(), live_job.clone()];
    snap.transitions = vec![
        AlertTransition {
            job_id: "601".into(),
            display_name: terminal_job.display_name.clone(),
            profile: None,
            remote: None,
            kind: TransitionKind::Failed,
            summary: "oom".into(),
            at_unix: now,
            urgent: true,
        },
        AlertTransition {
            job_id: "602".into(),
            display_name: live_job.display_name.clone(),
            profile: None,
            remote: None,
            kind: TransitionKind::Degraded,
            summary: "node silent".into(),
            at_unix: now,
            urgent: false,
        },
        AlertTransition {
            job_id: "602".into(),
            display_name: live_job.display_name.clone(),
            profile: None,
            remote: None,
            kind: TransitionKind::Degraded,
            summary: "walltime critical".into(),
            at_unix: now,
            urgent: true,
        },
    ];
    snap.banner_alerts = vec![
        BannerAlert {
            id: "a-601".into(),
            kind: "job.failed".into(),
            title: "601 failed".into(),
            body: "oom".into(),
            urgent: true,
            job_card_key: Some("|/601".into()),
            session_key: None,
            released_at_unix: now,
            failed_sinks: Vec::new(),
        },
        BannerAlert {
            id: "a-602-non-urgent".into(),
            kind: "job.degraded".into(),
            title: "602 degraded".into(),
            body: "node silent".into(),
            urgent: false,
            job_card_key: Some("|/602".into()),
            session_key: None,
            released_at_unix: now,
            failed_sinks: Vec::new(),
        },
        BannerAlert {
            id: "a-602-urgent".into(),
            kind: "job.needs_action".into(),
            title: "602 needs action".into(),
            body: "walltime critical".into(),
            urgent: true,
            job_card_key: Some("|/602".into()),
            session_key: None,
            released_at_unix: now,
            failed_sinks: Vec::new(),
        },
    ];
    write_snapshot_atomic(&state_dir, &snap).unwrap();

    // Ack removes 601's banner_alert without touching 602's.
    let ack = run_bar(&config_dir, &state_dir, &["ack", "--job", "601"]);
    assert!(
        ack.status.success(),
        "{}",
        String::from_utf8_lossy(&ack.stderr)
    );
    let after_ack = read_snapshot(&state_dir).unwrap();
    assert!(
        after_ack
            .banner_alerts
            .iter()
            .all(|a| a.job_card_key.as_deref() != Some("|/601")),
        "ack must prune matching banner_alerts: {:?}",
        after_ack.banner_alerts
    );
    assert_eq!(after_ack.banner_alerts.len(), 2);

    // Snooze on 602 prunes ONLY non-urgent banner_alerts and non-urgent transitions for 602.
    let snooze = run_bar(
        &config_dir,
        &state_dir,
        &["snooze", "--job", "602", "--minutes", "30"],
    );
    assert!(
        snooze.status.success(),
        "{}",
        String::from_utf8_lossy(&snooze.stderr)
    );
    let after_snooze = read_snapshot(&state_dir).unwrap();
    assert_eq!(
        after_snooze
            .banner_alerts
            .iter()
            .map(|a| a.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a-602-urgent"],
        "snooze must prune non-urgent banner_alerts and keep urgent ones"
    );
    assert_eq!(
        after_snooze
            .transitions
            .iter()
            .map(|t| (t.job_id.as_str(), t.urgent))
            .collect::<Vec<_>>(),
        vec![("602", true)],
        "snooze must prune non-urgent transitions and keep urgent ones"
    );

    // Snooze with --minutes 0 clears the snooze and does NOT write a zero-duration annotation.
    let unsnooze = run_bar(
        &config_dir,
        &state_dir,
        &[
            "snooze",
            "--job",
            "602",
            "--minutes",
            "0",
            "--job-root",
            job_root.to_str().unwrap(),
        ],
    );
    assert!(
        unsnooze.status.success(),
        "{}",
        String::from_utf8_lossy(&unsnooze.stderr)
    );
    let after_unsnooze = read_snapshot(&state_dir).unwrap();
    assert!(after_unsnooze.jobs[1].snoozed_until_unix.is_none());
    assert!(
        !job_root.join("annotations.jsonl").exists(),
        "--minutes 0 must not write a zero-duration snooze annotation"
    );
}

#[test]
fn polled_terminal_jobs_never_carry_snoozed_until_unix_and_all_queued_states_emit_cancel_queued() {
    let tmp = tempfile::tempdir().unwrap();
    let (config_dir, state_dir, project_root, _hook_log) = local_project_with_hook(tmp.path());
    let poll_json = || -> Value {
        serde_json::from_str(&poll(
            &config_dir,
            &state_dir,
            &["--json", "--no-desktop-notify"],
        ))
        .unwrap()
    };

    // Baseline live job 501, snooze it, then transition it to terminal FAILED.
    write_job_501(&project_root, "running", "RUNNING", false);
    let _ = poll_json();
    let snooze = run_bar(
        &config_dir,
        &state_dir,
        &["snooze", "--job", "501", "--minutes", "60"],
    );
    assert!(
        snooze.status.success(),
        "{}",
        String::from_utf8_lossy(&snooze.stderr)
    );
    write_job_501(&project_root, "failed", "FAILED", true);
    let after_finish = poll_json();
    let finished_card = &after_finish["jobs"][0];
    assert_eq!(finished_card["terminal"], json!(true));
    assert!(
        finished_card.get("snoozed_until_unix").is_none(),
        "terminal job must never carry snoozed_until_unix: {finished_card}"
    );

    // All 7 queued scheduler states produce cancel-queued and never shell or restart.
    let queued_states = [
        "PENDING",
        "CONFIGURING",
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "RESV_DEL_HOLD",
        "SPECIAL_EXIT",
    ];
    let jobs: Vec<Value> = queued_states
        .iter()
        .enumerate()
        .map(|(idx, state)| {
            json!({
                "job_id": format!("{}", 700 + idx),
                "scheduler_state": state,
                "scheduler_terminal": false,
                "attention": { "level": "starting", "headline": format!("{state} (Resources)") },
                "freshness": { "state": "live" }
            })
        })
        .collect();
    fs::write(
        project_root.join("payload.json"),
        json!({ "schema_version": 1, "jobs": jobs }).to_string(),
    )
    .unwrap();
    let polled = poll_json();
    let polled_jobs = polled["jobs"].as_array().unwrap();
    assert_eq!(polled_jobs.len(), queued_states.len());
    for (card, state) in polled_jobs.iter().zip(queued_states) {
        let actions: Vec<&str> = card["actions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(
            actions,
            vec!["watch", "status", "cancel-queued"],
            "queued state {state} must offer cancel-queued and no shell/restart/logs"
        );
    }
}

#[test]
fn config_render_icon_open_ack_demo_poll_and_tray_cli_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("cfg");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&config_dir).unwrap();
    fs::create_dir_all(&state_dir).unwrap();

    // Effective `config` (without --print-defaults) prints header and TOML.
    let cfg_out = run_bar(&config_dir, &state_dir, &["config"]);
    assert!(
        cfg_out.status.success(),
        "{}",
        String::from_utf8_lossy(&cfg_out.stderr)
    );
    let cfg_text = String::from_utf8(cfg_out.stdout).unwrap();
    assert!(cfg_text.contains("# Effective config from"), "{cfg_text}");
    assert!(cfg_text.contains("poll_interval_seconds"), "{cfg_text}");

    // `config --json` outputs structured effective config JSON, and rejects `--print-defaults --json`.
    let cfg_json_out = run_bar(&config_dir, &state_dir, &["config", "--json"]);
    assert!(
        cfg_json_out.status.success(),
        "{}",
        String::from_utf8_lossy(&cfg_json_out.stderr)
    );
    let cfg_json: Value = serde_json::from_slice(&cfg_json_out.stdout).unwrap();
    assert_eq!(cfg_json["schema_version"], json!(1));
    assert_eq!(
        cfg_json["config_path"],
        json!(config_dir.join("config.toml").display().to_string())
    );
    assert_eq!(cfg_json["poll_interval_seconds"], json!(30));
    assert_eq!(
        cfg_json["keepalive_policy"]["mode"],
        json!("while_jobs_active")
    );
    assert_eq!(cfg_json["quiet_hours"]["enabled"], json!(true));
    assert_eq!(cfg_json["quiet_hours"]["start"], json!("22:00"));
    assert_eq!(cfg_json["quiet_hours"]["end"], json!("07:00"));
    assert_eq!(cfg_json["hpc_compose_bin"], json!("hpc-compose"));

    let conflict_out = run_bar(
        &config_dir,
        &state_dir,
        &["config", "--print-defaults", "--json"],
    );
    assert!(!conflict_out.status.success());

    let custom_cfg_dir = tmp.path().join("custom-cfg");
    fs::create_dir_all(&custom_cfg_dir).unwrap();
    fs::write(
        custom_cfg_dir.join("config.toml"),
        "poll_interval_seconds = 60\nhpc_compose_bin = \"/opt/bin/hpc-compose\"\n\n[keepalive_policy]\nmode = \"cap_hours\"\ncap_hours = 6\n\n[quiet_hours]\nenabled = false\nstart = \"23:00\"\nend = \"06:00\"\n",
    )
    .unwrap();
    let custom_json_out = run_bar(&custom_cfg_dir, &state_dir, &["config", "--json"]);
    assert!(custom_json_out.status.success());
    let custom_json: Value = serde_json::from_slice(&custom_json_out.stdout).unwrap();
    assert_eq!(custom_json["poll_interval_seconds"], json!(60));
    assert_eq!(
        custom_json["hpc_compose_bin"],
        json!("/opt/bin/hpc-compose")
    );
    assert_eq!(custom_json["keepalive_policy"]["mode"], json!("cap_hours"));
    assert_eq!(custom_json["keepalive_policy"]["cap_hours"], json!(6));
    assert_eq!(custom_json["quiet_hours"]["enabled"], json!(false));

    // `render` with missing snapshot: tmux prints `hpc?`, swiftbar/waybar render offline fallback.
    let tmux_missing = run_bar(&config_dir, &state_dir, &["render", "tmux"]);
    assert!(tmux_missing.status.success());
    assert_eq!(
        String::from_utf8(tmux_missing.stdout).unwrap().trim(),
        "hpc?"
    );

    let swift_missing = run_bar(
        &config_dir,
        &state_dir,
        &["render", "swiftbar", "--glance", "icon"],
    );
    assert!(swift_missing.status.success());
    assert!(!swift_missing.stdout.is_empty());

    let waybar_missing = run_bar(
        &config_dir,
        &state_dir,
        &["render", "waybar", "--glance", "worst"],
    );
    assert!(waybar_missing.status.success());
    let wb: Value = serde_json::from_slice(&waybar_missing.stdout).unwrap();
    assert!(wb["text"].is_string());

    // `render` with `--demo`, `--pet`, `--ascii`, `--styled`, `--light`, and all `--glance` modes.
    for args in [
        &[
            "render", "tmux", "--demo", "--pet", "--ascii", "--styled", "--light", "--glance",
            "counts",
        ][..],
        &["render", "swiftbar", "--demo", "--pet", "--glance", "worst"][..],
        &["render", "waybar", "--demo", "--ascii", "--glance", "icon"][..],
    ] {
        let out = run_bar(&config_dir, &state_dir, args);
        assert!(
            out.status.success(),
            "render {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(!out.stdout.is_empty());
    }

    // `poll --demo --manual` writes demo snapshot and prints human summary.
    let demo_poll = run_bar(
        &config_dir,
        &state_dir,
        &["poll", "--demo", "--manual", "--no-desktop-notify"],
    );
    assert!(
        demo_poll.status.success(),
        "{}",
        String::from_utf8_lossy(&demo_poll.stderr)
    );
    let demo_summary = String::from_utf8(demo_poll.stdout).unwrap();
    assert!(demo_summary.contains("projects"), "{demo_summary}");

    // `render tmux` now reads the persisted snapshot from `state_dir`.
    let tmux_saved = run_bar(&config_dir, &state_dir, &["render", "tmux"]);
    assert!(tmux_saved.status.success());
    assert_ne!(String::from_utf8(tmux_saved.stdout).unwrap().trim(), "hpc?");

    // `open` refuses demo jobs when demo snapshot is active.
    let demo_snap = read_json(&state_dir.join("snapshot.json"));
    let demo_job = &demo_snap["jobs"][0];
    let mut demo_open_args: Vec<String> = vec![
        "open".into(),
        "--job".into(),
        demo_job["job_id"].as_str().unwrap().into(),
        "--action".into(),
        "watch".into(),
        "--dry-run".into(),
    ];
    if let Some(p) = demo_job["profile"].as_str() {
        demo_open_args.extend(["--profile".into(), p.into()]);
    }
    if let Some(r) = demo_job["remote"].as_str() {
        demo_open_args.extend(["--remote".into(), r.into()]);
    }
    let demo_open_refs: Vec<&str> = demo_open_args.iter().map(String::as_str).collect();
    let demo_open = run_bar(&config_dir, &state_dir, &demo_open_refs);
    assert!(
        !demo_open.status.success(),
        "open on demo snapshot must be refused"
    );

    // `icon` exercises every state, freshness, pose, blink frame 1..3, and `--pet` mode.
    for state in [
        "none",
        "completed",
        "healthy",
        "progressing",
        "degraded",
        "action-required",
    ] {
        let out = run_bar(
            &config_dir,
            &state_dir,
            &["icon", "--state", state, "--pet"],
        );
        assert!(out.status.success());
        assert!(String::from_utf8(out.stdout).unwrap().contains("<svg"));
    }
    for fresh in ["live", "stale", "offline", "auth-required"] {
        let out = run_bar(
            &config_dir,
            &state_dir,
            &["icon", "--freshness", fresh, "--blink-frame", "1"],
        );
        assert!(out.status.success());
        assert!(String::from_utf8(out.stdout).unwrap().contains("<svg"));
    }
    for (idx, pose) in [
        "rest",
        "working-a",
        "working-b",
        "hover-perk",
        "alert-bounce",
        "celebrate-hop",
        "sleeping-z",
        "loading-a",
        "loading-b",
        "sprinting-a",
        "sprinting-b",
        "sweating",
        "dozing",
    ]
    .iter()
    .enumerate()
    {
        let mut args = vec!["icon", "--pose", pose];
        let blink_str;
        if idx == 0 {
            args.extend(["--blink-frame", "2"]);
        } else if idx == 1 {
            blink_str = "3".to_string();
            args.extend(["--blink-frame", &blink_str]);
        }
        let out = run_bar(&config_dir, &state_dir, &args);
        assert!(
            out.status.success(),
            "icon --pose {pose} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8(out.stdout).unwrap().contains("<svg"));
    }

    // `open --json` and `--expect-command` mismatch against a real local project.
    let (cfg2, state2, project_root, _hook_log) = local_project_with_hook(&tmp.path().join("real"));
    write_job_501(&project_root, "running", "RUNNING", false);
    let _ = poll(&cfg2, &state2, &["--no-desktop-notify"]);

    let open_json = run_bar(
        &cfg2,
        &state2,
        &[
            "open",
            "--job",
            "501",
            "--action",
            "watch",
            "--project-root",
            project_root.to_str().unwrap(),
            "--dry-run",
            "--json",
        ],
    );
    assert!(
        open_json.status.success(),
        "{}",
        String::from_utf8_lossy(&open_json.stderr)
    );
    let preview: Value = serde_json::from_slice(&open_json.stdout).unwrap();
    assert!(preview["command"].is_string());

    let mismatch = run_bar(
        &cfg2,
        &state2,
        &[
            "open",
            "--job",
            "501",
            "--action",
            "watch",
            "--project-root",
            project_root.to_str().unwrap(),
            "--dry-run",
            "--expect-command",
            "something-different",
        ],
    );
    assert!(
        !mismatch.status.success(),
        "--expect-command mismatch must fail"
    );
    assert!(String::from_utf8_lossy(&mismatch.stderr).contains("changed since preview"));

    // `ack` on an active (non-terminal) job bails with an explanatory message.
    let ack_active = run_bar(&cfg2, &state2, &["ack", "--job", "501"]);
    assert!(!ack_active.status.success());
    assert!(String::from_utf8_lossy(&ack_active.stderr).contains("still running"));

    #[cfg(not(target_os = "linux"))]
    {
        let tray = run_bar(&cfg2, &state2, &["tray"]);
        assert!(!tray.status.success());
        assert!(
            String::from_utf8_lossy(&tray.stderr).contains("Linux D-Bus StatusNotifierItem only")
        );
    }
}
