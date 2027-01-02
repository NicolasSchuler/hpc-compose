use std::fs;
use std::path::{Path, PathBuf};

use super::*;
use crate::context::{ResolveRequest, resolve as resolve_context};
use crate::job::{
    SubmissionBackend, build_submission_record_with_backend, write_submission_record,
};

#[test]
fn workspace_output_dtos_preserve_exact_null_json_bytes() {
    let status = WorkspaceStatusOutput {
        schema_version: 1,
        profile: None,
        name: "fixture-workspace".to_string(),
        exists: false,
        path: None,
        expiry_epoch: None,
        remaining_display: None,
        expiry_display: None,
        extensions_remaining: None,
        state_path: PathBuf::from("state/status.toml"),
    };
    let actual = crate::output::to_pretty_json(&status).expect("serialize workspace status");
    let expected = r#"{
  "schema_version": 1,
  "profile": null,
  "name": "fixture-workspace",
  "exists": false,
  "path": null,
  "expiry_epoch": null,
  "remaining_display": null,
  "expiry_display": null,
  "extensions_remaining": null,
  "state_path": "state/status.toml"
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));

    let allocate = WorkspaceAllocateOutput {
        schema_version: 1,
        profile: None,
        name: "fixture-workspace".to_string(),
        already_allocated: true,
        duration_days: None,
        path: PathBuf::from("workspace/path"),
        expiry_epoch: None,
        remaining_display: None,
        expiry_display: None,
        extensions_remaining: None,
        state_path: PathBuf::from("state/allocate.toml"),
    };
    let actual = crate::output::to_pretty_json(&allocate).expect("serialize workspace allocate");
    let expected = r#"{
  "schema_version": 1,
  "profile": null,
  "name": "fixture-workspace",
  "already_allocated": true,
  "duration_days": null,
  "path": "workspace/path",
  "expiry_epoch": null,
  "remaining_display": null,
  "expiry_display": null,
  "extensions_remaining": null,
  "state_path": "state/allocate.toml"
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));

    let extend = WorkspaceExtendOutput {
        schema_version: 1,
        profile: None,
        name: "fixture-workspace".to_string(),
        days: 7,
        path: PathBuf::from("workspace/path"),
        expiry_epoch: None,
        remaining_display: None,
        expiry_display: None,
        extensions_remaining: None,
        state_path: PathBuf::from("state/extend.toml"),
    };
    let actual = crate::output::to_pretty_json(&extend).expect("serialize workspace extend");
    let expected = r#"{
  "schema_version": 1,
  "profile": null,
  "name": "fixture-workspace",
  "days": 7,
  "path": "workspace/path",
  "expiry_epoch": null,
  "remaining_display": null,
  "expiry_display": null,
  "extensions_remaining": null,
  "state_path": "state/extend.toml"
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));

    let release = WorkspaceReleaseOutput {
        schema_version: 1,
        profile: None,
        name: "fixture-workspace".to_string(),
        released: false,
        path: None,
        state_path: PathBuf::from("state/release.toml"),
    };
    let actual = crate::output::to_pretty_json(&release).expect("serialize workspace release");
    let expected = r#"{
  "schema_version": 1,
  "profile": null,
  "name": "fixture-workspace",
  "released": false,
  "path": null,
  "state_path": "state/release.toml"
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));
}

fn resolve_workspace_context(
    root: &Path,
    settings_toml: Option<&str>,
    profile: Option<&str>,
) -> ResolvedContext {
    let settings_file = settings_toml.map(|body| {
        let dir = root.join(".hpc-compose");
        fs::create_dir_all(&dir).expect("mkdir .hpc-compose");
        let path = dir.join("settings.toml");
        fs::write(&path, body).expect("write settings.toml");
        path
    });
    let compose = root.join("compose.yaml");
    if !compose.exists() {
        fs::write(
            &compose,
            "name: demo\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
        )
        .expect("write compose.yaml");
    }
    resolve_context(&ResolveRequest {
        cwd: root.to_path_buf(),
        profile: profile.map(str::to_string),
        settings_file,
        compose_file_override: Some(compose),
        ..ResolveRequest::default()
    })
    .expect("resolve context")
}

#[cfg(unix)]
struct FakeWsHarness {
    root: PathBuf,
    ws_dir: PathBuf,
}

#[cfg(unix)]
impl FakeWsHarness {
    fn new(root: &Path, initially_present: bool) -> Self {
        let ws_dir = root.join("scratch/hpc-cache");
        fs::create_dir_all(root.join("ws-bin")).expect("mkdir ws-bin");
        fs::create_dir_all(root.join("ws-meta")).expect("mkdir ws-meta");
        if initially_present {
            fs::create_dir_all(&ws_dir).expect("mkdir ws_dir");
            fs::write(root.join("ws-meta/present"), "1").expect("mark present");
        }
        let harness = Self {
            root: root.to_path_buf(),
            ws_dir,
        };
        harness.install_default_scripts();
        harness
    }

    fn write_script(&self, name: &str, body: &str) -> String {
        use std::os::unix::fs::PermissionsExt;
        let path = self.root.join("ws-bin").join(name);
        let script = format!(
            "#!/bin/sh\nset -eu\nMETA='{}'\nWS_DIR='{}'\n{body}\n",
            self.root.join("ws-meta").display(),
            self.ws_dir.display(),
        );
        fs::write(&path, script).expect("write script");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod script");
        path.display().to_string()
    }

    fn install_default_scripts(&self) {
        self.write_script(
            "ws_find",
            "if [ -f \"$META/present\" ]; then echo \"$WS_DIR\"; exit 0; else exit 1; fi",
        );
        self.write_script(
            "ws_allocate",
            "echo \"$*\" >> \"$META/allocate.log\"\nmkdir -p \"$WS_DIR\"\ntouch \"$META/present\"\necho \"$WS_DIR\"",
        );
        self.write_script(
            "ws_extend",
            "echo \"$*\" >> \"$META/extend.log\"\nif [ ! -f \"$META/present\" ]; then exit 1; fi",
        );
        self.write_script(
            "ws_release",
            "echo \"$*\" >> \"$META/release.log\"\nrm -f \"$META/present\"",
        );
        self.write_script(
            "ws_list",
            "if [ -f \"$META/present\" ]; then\n\
             printf 'id: hpc-cache\\n     workspace directory  : %s\\n     remaining time       : 29 days 12 hours\\n     expiration date      : Mon Aug  3 10:00:00 2026\\n     available extensions : 3\\n' \"$WS_DIR\"\n\
             fi",
        );
    }

    fn tool_args(&self) -> WorkspaceToolArgs {
        let bin = |name: &str| self.root.join("ws-bin").join(name).display().to_string();
        WorkspaceToolArgs {
            ws_find_bin: bin("ws_find"),
            ws_allocate_bin: bin("ws_allocate"),
            ws_extend_bin: bin("ws_extend"),
            ws_release_bin: bin("ws_release"),
            ws_list_bin: bin("ws_list"),
        }
    }

    fn log(&self, name: &str) -> String {
        fs::read_to_string(self.root.join("ws-meta").join(name)).unwrap_or_default()
    }
}

#[test]
fn configured_workspace_validated_days_and_expiry_formatting_cover_edge_cases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // Missing workspace settings with and without a selected profile name the exact TOML block.
    let no_ws_default = resolve_workspace_context(tmpdir.path(), None, None);
    let err_default = configured_workspace(&no_ws_default).expect_err("missing workspace");
    assert!(
        err_default
            .to_string()
            .contains("[profiles.<name>.workspace]"),
        "{err_default:#}"
    );

    let no_ws_profile = resolve_workspace_context(
        tmpdir.path(),
        Some("version = 1\n[profiles.horeka]\nlogin_host = \"horeka\"\n"),
        Some("horeka"),
    );
    let err_profile = configured_workspace(&no_ws_profile).expect_err("missing profile workspace");
    assert!(
        err_profile
            .to_string()
            .contains("[profiles.horeka.workspace]"),
        "{err_profile:#}"
    );

    // Blank workspace name is rejected as missing.
    let blank = resolve_workspace_context(
        tmpdir.path(),
        Some("version = 1\n[defaults.workspace]\nname = \"   \"\n"),
        None,
    );
    assert!(configured_workspace(&blank).is_err());

    // Flag-like workspace name starting with '-' is rejected to prevent option injection.
    let flag_like = resolve_workspace_context(
        tmpdir.path(),
        Some("version = 1\n[defaults.workspace]\nname = \"--force\"\n"),
        None,
    );
    let err_flag = configured_workspace(&flag_like).expect_err("leading dash rejected");
    assert!(
        err_flag.to_string().contains("must not start with '-'"),
        "{err_flag:#}"
    );

    // Valid configuration preserves name and duration_days.
    let valid = resolve_workspace_context(
        tmpdir.path(),
        Some("version = 1\n[defaults.workspace]\nname = \"hpc-cache\"\nduration_days = 15\n"),
        None,
    );
    assert_eq!(
        configured_workspace(&valid).expect("valid"),
        ("hpc-cache".to_string(), Some(15))
    );

    // Duration validation rejects 0 and accepts positive days.
    let err_zero = validated_days(0, "--duration-days").expect_err("zero days");
    assert!(
        err_zero.to_string().contains("--duration-days"),
        "{err_zero:#}"
    );
    assert_eq!(validated_days(7, "--days").expect("valid days"), 7);

    // Exercise all four expiry-line combinations without panicking.
    print_expiry_lines(Some("10 days"), Some("Mon Aug 3"), Some(2));
    print_expiry_lines(Some("10 days"), None, None);
    print_expiry_lines(None, Some("Mon Aug 3"), None);
    print_expiry_lines(None, None, Some(0));
}

#[cfg(unix)]
#[test]
fn workspace_status_records_existing_and_missing_observations_in_text_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let settings =
        "version = 1\n[profiles.horeka.workspace]\nname = \"hpc-cache\"\nduration_days = 20\n";
    let ws = FakeWsHarness::new(tmpdir.path(), true);
    let ctx = resolve_workspace_context(tmpdir.path(), Some(settings), Some("horeka"));
    let state_path = workspace_state_path(ctx.settings_path.as_deref(), &ctx.cwd);

    // Existing workspace: Text and JSON modes both succeed and persist state under the profile key.
    run(
        ctx.clone(),
        WorkspaceCommands::Status {
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("status text existing");
    run(
        ctx.clone(),
        WorkspaceCommands::Status {
            tools: ws.tool_args(),
            format: Some(OutputFormat::Json),
        },
    )
    .expect("status json existing");

    let saved = load_workspace_state(&state_path).expect("load state");
    let entry = saved.profiles.get("horeka").expect("horeka entry");
    assert_eq!(entry.name, "hpc-cache");
    assert_eq!(entry.path, ws.ws_dir);
    assert_eq!(entry.extensions_remaining, Some(3));
    assert!(entry.expiry_epoch.is_some());

    // Missing workspace clears the previously recorded profile entry.
    fs::remove_file(tmpdir.path().join("ws-meta/present")).expect("mark absent");
    run(
        ctx,
        WorkspaceCommands::Status {
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("status text missing");
    let cleared = load_workspace_state(&state_path).expect("load cleared state");
    assert!(!cleared.profiles.contains_key("horeka"));

    // Without a selected profile, state is keyed under `default`.
    let default_ctx = resolve_workspace_context(
        tmpdir.path(),
        Some("version = 1\n[defaults.workspace]\nname = \"hpc-cache\"\n"),
        None,
    );
    fs::write(tmpdir.path().join("ws-meta/present"), "1").expect("mark present again");
    run(
        default_ctx,
        WorkspaceCommands::Status {
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("status default profile");
    let saved_default = load_workspace_state(&state_path).expect("load default state");
    assert!(
        saved_default
            .profiles
            .contains_key(DEFAULT_STATE_PROFILE_KEY)
    );
}

#[cfg(unix)]
#[test]
fn workspace_allocate_is_idempotent_validates_days_and_verifies_post_allocate_visibility() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let settings = "version = 1\n[defaults.workspace]\nname = \"hpc-cache\"\nduration_days = 14\n";
    let ctx = resolve_workspace_context(tmpdir.path(), Some(settings), None);
    let ws = FakeWsHarness::new(tmpdir.path(), false);

    // Zero duration is rejected before invoking ws_allocate.
    let err_zero = run(
        ctx.clone(),
        WorkspaceCommands::Allocate {
            duration_days: Some(0),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect_err("zero duration rejected");
    assert!(
        err_zero.to_string().contains("--duration-days"),
        "{err_zero:#}"
    );
    assert!(ws.log("allocate.log").is_empty());

    // Missing workspace allocates using the settings duration (14 days) and persists state.
    run(
        ctx.clone(),
        WorkspaceCommands::Allocate {
            duration_days: None,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("allocate missing workspace");
    assert_eq!(ws.log("allocate.log").trim(), "hpc-cache 14");

    // Re-running allocate finds the existing workspace and never calls ws_allocate a second time.
    run(
        ctx.clone(),
        WorkspaceCommands::Allocate {
            duration_days: Some(7),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("idempotent allocate text");
    run(
        ctx.clone(),
        WorkspaceCommands::Allocate {
            duration_days: Some(7),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Json),
        },
    )
    .expect("idempotent allocate json");
    assert_eq!(
        ws.log("allocate.log").lines().count(),
        1,
        "ws_allocate must not be called when workspace already exists"
    );

    // If ws_allocate exits 0 but ws_find still cannot locate the workspace, allocate fails clearly.
    fs::remove_file(tmpdir.path().join("ws-meta/present")).expect("mark absent");
    ws.write_script("ws_allocate", "exit 0");
    let err_invisible = run(
        ctx,
        WorkspaceCommands::Allocate {
            duration_days: Some(5),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect_err("invisible after allocate");
    assert!(
        err_invisible
            .to_string()
            .contains("ws_allocate reported success but ws_find still cannot locate workspace"),
        "{err_invisible:#}"
    );
}

#[cfg(unix)]
#[test]
fn workspace_extend_renews_existing_workspace_and_handles_missing_zero_and_disappeared_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let settings = "version = 1\n[defaults.workspace]\nname = \"hpc-cache\"\n";
    let ctx = resolve_workspace_context(tmpdir.path(), Some(settings), None);
    let ws = FakeWsHarness::new(tmpdir.path(), false);

    // Extending a non-existent workspace points at `workspace allocate`.
    let err_missing = run(
        ctx.clone(),
        WorkspaceCommands::Extend {
            days: Some(10),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect_err("extend missing workspace");
    assert!(
        err_missing
            .to_string()
            .contains("does not exist; run `hpc-compose workspace allocate` first"),
        "{err_missing:#}"
    );

    // Mark workspace present and check zero-day validation.
    fs::create_dir_all(&ws.ws_dir).expect("mkdir ws_dir");
    fs::write(tmpdir.path().join("ws-meta/present"), "1").expect("mark present");
    let err_zero = run(
        ctx.clone(),
        WorkspaceCommands::Extend {
            days: Some(0),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect_err("zero extend days");
    assert!(err_zero.to_string().contains("--days"), "{err_zero:#}");

    // Default duration falls back to DEFAULT_WORKSPACE_DURATION_DAYS (30).
    run(
        ctx.clone(),
        WorkspaceCommands::Extend {
            days: None,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("extend text");
    run(
        ctx.clone(),
        WorkspaceCommands::Extend {
            days: Some(7),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Json),
        },
    )
    .expect("extend json");
    assert_eq!(
        ws.log("extend.log").lines().collect::<Vec<_>>(),
        vec!["hpc-cache 30", "hpc-cache 7"]
    );

    // Workspace vanishing between initial ws_find and post-extend observe fails explicitly.
    ws.write_script("ws_extend", "rm -f \"$META/present\"");
    let err_gone = run(
        ctx,
        WorkspaceCommands::Extend {
            days: Some(5),
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect_err("disappeared while extending");
    assert!(
        err_gone.to_string().contains("disappeared while extending"),
        "{err_gone:#}"
    );
}

#[cfg(unix)]
#[test]
fn workspace_release_handles_missing_blocking_jobs_confirmation_success_and_state_warning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let settings = "version = 1\n[defaults.workspace]\nname = \"hpc-cache\"\n";
    let ctx = resolve_workspace_context(tmpdir.path(), Some(settings), None);
    let ws = FakeWsHarness::new(tmpdir.path(), false);

    // Releasing a missing workspace succeeds idempotently in both text and JSON modes.
    run(
        ctx.clone(),
        WorkspaceCommands::Release {
            yes: false,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("release missing text");
    run(
        ctx.clone(),
        WorkspaceCommands::Release {
            yes: false,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Json),
        },
    )
    .expect("release missing json");
    assert!(ws.log("release.log").is_empty());

    // Create the workspace and a tracked job whose cache_dir sits inside it.
    fs::create_dir_all(&ws.ws_dir).expect("mkdir ws_dir");
    fs::write(tmpdir.path().join("ws-meta/present"), "1").expect("mark present");
    let sqsh = tmpdir.path().join("app.sqsh");
    fs::write(&sqsh, "sqsh").expect("sqsh");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
            sqsh.display(),
            ws.ws_dir.join("cache").display()
        ),
    )
    .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "98765",
        SubmissionBackend::Slurm,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let err_blocked = run(
        ctx.clone(),
        WorkspaceCommands::Release {
            yes: true,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect_err("release blocked by tracked job");
    assert!(
        err_blocked
            .to_string()
            .contains("refusing to release workspace")
            && err_blocked.to_string().contains("98765"),
        "{err_blocked:#}"
    );
    assert!(ws.log("release.log").is_empty());

    // Remove the blocking record; non-interactive release without `--yes` is refused.
    fs::remove_dir_all(tmpdir.path().join(".hpc-compose/jobs")).expect("remove jobs dir");
    let err_confirm = run(
        ctx.clone(),
        WorkspaceCommands::Release {
            yes: false,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect_err("release requires --yes");
    assert!(err_confirm.to_string().contains("--yes"), "{err_confirm:#}");
    assert!(ws.log("release.log").is_empty());

    // Confirmed release runs ws_release and succeeds in text mode.
    run(
        ctx.clone(),
        WorkspaceCommands::Release {
            yes: true,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Text),
        },
    )
    .expect("release text");
    assert_eq!(ws.log("release.log").trim(), "hpc-cache");

    // Re-mark present, turn workspace-state.toml into a directory so refresh_state fails,
    // and verify release STILL succeeds in JSON mode (state cleanup only warns).
    fs::write(tmpdir.path().join("ws-meta/present"), "1").expect("mark present");
    let state_path = workspace_state_path(ctx.settings_path.as_deref(), &ctx.cwd);
    let _ = fs::remove_file(&state_path);
    fs::create_dir_all(&state_path).expect("blocking state dir");
    run(
        ctx,
        WorkspaceCommands::Release {
            yes: true,
            tools: ws.tool_args(),
            format: Some(OutputFormat::Json),
        },
    )
    .expect("release json succeeds despite state update failure");
    assert_eq!(ws.log("release.log").lines().count(), 2);
}
