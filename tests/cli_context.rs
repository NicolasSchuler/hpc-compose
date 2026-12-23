use std::fs;

use crate::support::*;
use serde_json::Value;

#[test]
fn authoring_next_commands_preserve_explicit_settings_and_profile() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path().join("researcher's project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_compose(
        &project,
        "study.yaml",
        "services:\n  app:\n    image: ${HPC_UX_PROFILE_IMAGE}\n    command: [echo, hello]\n",
    );
    let settings = project.join("custom settings.toml");
    fs::write(
        &settings,
        "[profiles.\"research profile\".env]\nHPC_UX_PROFILE_IMAGE = \"alpine:3.20\"\n",
    )
    .expect("settings");
    let args = [
        "--offline",
        "--settings-file",
        settings.to_str().expect("settings path"),
        "--profile",
        "research profile",
        "validate",
        "-f",
        compose.to_str().expect("compose path"),
    ];
    let checked = run_cli(tmpdir.path(), &args);
    assert_success(&checked);
    let text = stdout_text(&checked);
    let hint = text
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("hpc-compose plan "))
        .expect("plan hint");
    // Execute the printed shell arguments from outside the project. The image
    // variable exists only in the explicitly selected settings/profile, and
    // both the apostrophe and spaces must survive the copyable command.
    let command = hint.replacen("hpc-compose ", "\"$1\" --offline ", 1);
    let followed = std::process::Command::new("/bin/sh")
        .args(["-c", &command, "hpc-ux-hint"])
        .arg(bin_path())
        .current_dir(tmpdir.path())
        .output()
        .expect("follow plan hint");
    assert_success(&followed);
    assert!(stdout_text(&followed).contains("docker://alpine:3.20"));

    let plan = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "--settings-file",
            settings.to_str().unwrap(),
            "--profile",
            "research profile",
            "plan",
            "--explain",
            "--format",
            "json",
            "-f",
            compose.to_str().unwrap(),
        ],
    );
    assert_success(&plan);
    let payload: Value = serde_json::from_slice(&plan.stdout).expect("plan json");
    let next = payload["explanations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|hint| hint["level"] == "next")
        .unwrap()["message"]
        .as_str()
        .unwrap();
    assert!(next.contains("--settings-file"));
    assert!(next.contains("--profile 'research profile'"));
    assert!(!next.contains("HPC_UX_PROFILE_IMAGE"));
}

fn write_profile_settings(
    root: &std::path::Path,
    profile: &str,
    compose_file: &str,
    cache_dir: &std::path::Path,
    enroot_bin: &std::path::Path,
    sbatch_bin: &std::path::Path,
    srun_bin: &std::path::Path,
) {
    fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "{profile}"

[profiles.{profile}]
compose_file = "{compose_file}"

[profiles.{profile}.env]
CACHE_DIR = "{cache_dir}"

[profiles.{profile}.binaries]
enroot = "{enroot_bin}"
sbatch = "{sbatch_bin}"
srun = "{srun_bin}"
"#,
            cache_dir = cache_dir.display(),
            enroot_bin = enroot_bin.display(),
            sbatch_bin = sbatch_bin.display(),
            srun_bin = srun_bin.display(),
        ),
    )
    .expect("settings");
}

#[test]
fn submit_uses_profile_compose_env_and_binary_overrides() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");

    let compose = write_compose(
        tmpdir.path(),
        "profile-compose.yaml",
        &format!(
            r#"
name: profiled
slurm:
  job_name: profiled
  cache_dir: ${{CACHE_DIR}}
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = tmpdir.path().join("sbatch-profile");
    write_script(
        &sbatch,
        "#!/bin/bash\nset -euo pipefail\necho 'Submitted batch job 42424'\n",
    );
    write_profile_settings(
        tmpdir.path(),
        "dev",
        compose.file_name().and_then(|v| v.to_str()).expect("name"),
        &cache_dir,
        &enroot,
        &sbatch,
        &srun,
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "--profile",
            "dev",
            "up",
            "--detach",
            "--skip-prepare",
            "--no-preflight",
        ],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    // Raw sbatch chatter moves to stderr; stdout carries the result block.
    assert!(stderr_text(&output).contains("Submitted batch job 42424"));
    assert!(submitted_headline(&stdout, "42424"), "{stdout}");
    assert!(kv_value(&stdout, "cache").is_some(), "{stdout}");
}

#[test]
fn submit_uses_profile_env_files_for_runtime_interpolation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = write_compose(
        tmpdir.path(),
        "profile-compose.yaml",
        &format!(
            r#"
name: env-file-profile
slurm:
  job_name: env-file-profile
  cache_dir: ${{CACHE_DIR}}
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    fs::write(
        tmpdir.path().join("profile.env"),
        format!("CACHE_DIR={}\n", cache_dir.display()),
    )
    .expect("profile env");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "dev"

[profiles.dev]
compose_file = "{}"
env_files = ["profile.env"]

[profiles.dev.binaries]
enroot = "{}"
sbatch = "{}"
srun = "{}"
"#,
            compose.file_name().and_then(|v| v.to_str()).expect("name"),
            enroot.display(),
            sbatch.display(),
            srun.display(),
        ),
    )
    .expect("settings");

    let output = run_cli(
        tmpdir.path(),
        &[
            "--profile",
            "dev",
            "up",
            "--detach",
            "--skip-prepare",
            "--no-preflight",
        ],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    // Raw sbatch chatter moves to stderr; stdout carries the result block.
    assert!(stderr_text(&output).contains("Submitted batch job 12345"));
    assert!(submitted_headline(&stdout, "12345"), "{stdout}");
    assert!(kv_value(&stdout, "cache").is_some(), "{stdout}");
}

#[test]
fn context_json_reports_sources_and_runtime_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("canonical root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = write_compose(
        tmpdir.path(),
        "profile-compose.yaml",
        &format!(
            r#"
name: profiled
slurm:
  cache_dir: ${{CACHE_DIR}}
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    write_profile_settings(
        tmpdir.path(),
        "dev",
        compose.file_name().and_then(|v| v.to_str()).expect("name"),
        &cache_dir,
        &enroot,
        &sbatch,
        &srun,
    );

    let output = run_cli(
        tmpdir.path(),
        &["--profile", "dev", "context", "--format", "json"],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("context json");
    assert_eq!(payload["selected_profile"], Value::from("dev"));
    assert_eq!(payload["cwd"], Value::from(root.display().to_string()));
    assert_eq!(
        payload["settings_base_dir"],
        Value::from(root.display().to_string())
    );
    assert_eq!(payload["compose_file"]["source"], Value::from("profile"));
    assert_eq!(
        payload["binaries"]["srun"]["source"],
        Value::from("profile")
    );
    assert_eq!(
        payload["runtime_paths"]["cache_dir"]["source"],
        Value::from("compose")
    );
    assert_eq!(
        payload["interpolation_var_sources"]["CACHE_DIR"],
        Value::from("profile")
    );
    assert_eq!(
        payload["runtime_paths"]["compose_dir"],
        Value::from(root.display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["current_submit_dir"],
        Value::from(root.display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["default_script_path"],
        Value::from(root.join("hpc-compose.sbatch").display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["runtime_job_root_pattern"],
        Value::from(root.join(".hpc-compose/{job_id}").display().to_string())
    );
    assert_eq!(payload["compose_load_error"], Value::Null);
}

#[test]
fn parallelism_uses_the_node_count_after_resource_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join(".hpc-compose")).unwrap();
    let settings = root.join(".hpc-compose/settings.toml");
    let run = |node_setting: &str, nodes: &str, tensor: u32| {
        fs::write(
            &settings,
            format!("version = 1\n[resource_profiles.gpu]\npartition = \"gpu\"\n{node_setting}\n"),
        )
        .unwrap();
        let compose = write_compose(
            root,
            "parallel.yaml",
            &format!(
                "slurm:\n  resources: gpu\n  {nodes}\n  gpus_per_node: 4\n  parallelism: {{tensor: {tensor}, pipeline: 2}}\nservices:\n  app:\n    image: alpine:3.20\n    command: /bin/true\n"
            ),
        );
        run_cli(root, &["validate", "-f", compose.to_str().unwrap()])
    };
    assert_success(&run("nodes = 2", "", 4));
    assert_success(&run("nodes = 1", "nodes: 2", 4));
    for args in [("nodes = 2", "", 2), ("", "", 4), ("nodes = 2", "", 0)] {
        let output = run(args.0, args.1, args.2);
        assert_eq!(output.status.code(), Some(2), "{}", stderr_text(&output));
        assert!(
            stderr_text(&output).contains("parallelism"),
            "{}",
            stderr_text(&output)
        );
    }
}

#[test]
fn context_resolves_custom_runtime_roots_against_submit_directory() {
    let dir = safe_cache_dir();
    let root = fs::canonicalize(dir.path()).unwrap();
    let specs_dir = root.join("specs");
    fs::create_dir_all(&specs_dir).unwrap();
    let absolute = root.join("absolute");
    let cases = [
        (
            "relative",
            root.join("relative").join("{job_id}"),
            Some(specs_dir.join("relative").join("{job_id}")),
        ),
        (absolute.to_str().unwrap(), absolute.join("{job_id}"), None),
    ];
    for (configured, expected, compose_relative) in cases {
        let compose = write_compose(
            &specs_dir,
            "compose.yaml",
            &format!(
                "services:\n  app:\n    image: alpine:3.20\nslurm:\n  runtime_root: {configured}\n  cache_dir: {}\n",
                root.join("cache").display()
            ),
        );
        let out = run_cli(
            &root,
            &[
                "context",
                "-f",
                compose.to_str().unwrap(),
                "--format",
                "json",
            ],
        );
        assert_success(&out);
        let payload: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(payload["compose_load_error"], Value::Null, "{payload}");
        assert_eq!(
            payload["runtime_paths"]["runtime_job_root_pattern"],
            serde_json::json!(expected)
        );
        if let Some(forbidden) = compose_relative {
            assert_ne!(
                payload["runtime_paths"]["runtime_job_root_pattern"],
                serde_json::json!(forbidden)
            );
        }
    }
}

#[test]
fn context_json_scopes_and_redacts_interpolation_vars_by_default() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = write_compose(
        tmpdir.path(),
        "profile-compose.yaml",
        &format!(
            r#"
name: scoped-vars
slurm:
  cache_dir: ${{CACHE_DIR}}
services:
  app:
    image: {}
    command: /bin/sh -lc "printf '%s' '${{API_TOKEN}}' '${{RUNTIME_ONLY}}'"
    environment:
      API_TOKEN: ${{API_TOKEN}}
"#,
            local_image.display()
        ),
    );
    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "dev"

[profiles.dev]
compose_file = "{}"

[profiles.dev.env]
CACHE_DIR = "{}"
API_TOKEN = "super-secret-token"
RUNTIME_ONLY = "not-an-authoring-input"
UNUSED_SECRET = "should-not-appear"
"#,
            compose.file_name().and_then(|v| v.to_str()).expect("name"),
            cache_dir.display(),
        ),
    )
    .expect("settings");

    let output = run_cli(
        tmpdir.path(),
        &["--profile", "dev", "context", "--format", "json"],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("context json");
    assert_eq!(
        payload["interpolation_vars"]["CACHE_DIR"],
        Value::from(cache_dir.display().to_string())
    );
    assert_eq!(
        payload["interpolation_vars"]["API_TOKEN"],
        Value::from("<redacted>")
    );
    assert!(payload["interpolation_vars"].get("UNUSED_SECRET").is_none());
    assert!(payload["interpolation_vars"].get("RUNTIME_ONLY").is_none());
    assert_eq!(
        payload["interpolation_var_sources"]["API_TOKEN"],
        Value::from("profile")
    );

    let unredacted = run_cli(
        tmpdir.path(),
        &[
            "--profile",
            "dev",
            "context",
            "--show-values",
            "--format",
            "json",
        ],
    );
    assert_success(&unredacted);
    let payload: Value = serde_json::from_str(&stdout_text(&unredacted)).expect("context json");
    assert_eq!(
        payload["interpolation_vars"]["API_TOKEN"],
        Value::from("super-secret-token")
    );
}

#[test]
fn context_json_reports_builtin_cache_dir_source_when_unset() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("canonical root");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );

    let output = run_cli(tmpdir.path(), &["context", "--format", "json"]);
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("context json");
    assert_eq!(payload["compose_file"]["source"], Value::from("builtin"));
    assert_eq!(
        payload["compose_file"]["value"],
        Value::from(root.join("compose.yaml").display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["cache_dir"]["source"],
        Value::from("builtin")
    );
    assert_eq!(payload["compose_load_error"], Value::Null);
}

#[test]
fn context_json_reports_profile_and_defaults_cache_sources() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("root");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = write_compose(
        tmpdir.path(),
        "profile-compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "dev"

[defaults.cache]
dir = "defaults-cache"

[profiles.dev]
compose_file = "{}"

[profiles.dev.cache]
dir = "profile-cache"
"#,
            compose.file_name().and_then(|v| v.to_str()).expect("name"),
        ),
    )
    .expect("settings");

    let profile = run_cli(
        tmpdir.path(),
        &["--profile", "dev", "context", "--format", "json"],
    );
    assert_success(&profile);
    let payload: Value = serde_json::from_str(&stdout_text(&profile)).expect("profile json");
    assert_eq!(
        payload["runtime_paths"]["cache_dir"]["source"],
        Value::from("profile")
    );
    assert_eq!(
        payload["runtime_paths"]["cache_dir"]["value"],
        Value::from(root.join("profile-cache").display().to_string())
    );

    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "dev"

[defaults.cache]
dir = "defaults-cache"

[profiles.dev]
compose_file = "{}"
"#,
            compose.file_name().and_then(|v| v.to_str()).expect("name"),
        ),
    )
    .expect("settings");
    let defaults = run_cli(
        tmpdir.path(),
        &["--profile", "dev", "context", "--format", "json"],
    );
    assert_success(&defaults);
    let payload: Value = serde_json::from_str(&stdout_text(&defaults)).expect("defaults json");
    assert_eq!(
        payload["runtime_paths"]["cache_dir"]["source"],
        Value::from("defaults")
    );
    assert_eq!(
        payload["runtime_paths"]["cache_dir"]["value"],
        Value::from(root.join("defaults-cache").display().to_string())
    );
}

#[test]
fn preflight_applies_settings_cache_path_policy() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = write_compose(
        tmpdir.path(),
        "profile-compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "dev"

[profiles.dev]
compose_file = "{}"

[profiles.dev.cache]
dir = "/tmp/hpc-compose-settings-cache"
"#,
            compose.file_name().and_then(|v| v.to_str()).expect("name"),
        ),
    )
    .expect("settings");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let output = run_cli(
        tmpdir.path(),
        &[
            "--profile",
            "dev",
            "preflight",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(stdout_text(&output).contains("not shared"));
}

#[test]
fn context_json_reports_nested_submit_dir_separately_from_compose_dir() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let nested = tmpdir.path().join("nested/workdir");
    fs::create_dir_all(&nested).expect("nested cwd");
    let root = fs::canonicalize(tmpdir.path()).expect("canonical root");
    let nested_cwd = fs::canonicalize(&nested).expect("canonical nested");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = write_compose(
        tmpdir.path(),
        "profile-compose.yaml",
        &format!(
            r#"
name: profiled
slurm:
  cache_dir: ${{CACHE_DIR}}
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    write_profile_settings(
        tmpdir.path(),
        "dev",
        compose.file_name().and_then(|v| v.to_str()).expect("name"),
        &cache_dir,
        &enroot,
        &sbatch,
        &srun,
    );

    let output = run_cli(
        &nested,
        &["--profile", "dev", "context", "--format", "json"],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("context json");
    assert_eq!(
        payload["cwd"],
        Value::from(nested_cwd.display().to_string())
    );
    assert_eq!(
        payload["settings_base_dir"],
        Value::from(root.display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["compose_dir"],
        Value::from(root.display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["current_submit_dir"],
        Value::from(nested_cwd.display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["default_script_path"],
        Value::from(root.join("hpc-compose.sbatch").display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["runtime_job_root_pattern"],
        Value::from(
            nested_cwd
                .join(".hpc-compose/{job_id}")
                .display()
                .to_string()
        )
    );
    assert_eq!(payload["compose_load_error"], Value::Null);
}

#[test]
fn context_json_reports_resolution_even_when_compose_is_missing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("canonical root");
    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        r#"
version = 1
default_profile = "dev"

[profiles.dev]
compose_file = "missing.yaml"
"#,
    )
    .expect("settings");

    let output = run_cli(
        tmpdir.path(),
        &["--profile", "dev", "context", "--format", "json"],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("context json");
    assert_eq!(payload["selected_profile"], Value::from("dev"));
    assert_eq!(
        payload["compose_file"]["value"],
        Value::from(root.join("missing.yaml").display().to_string())
    );
    assert!(
        payload["compose_load_error"]
            .as_str()
            .expect("compose load error")
            .contains("missing.yaml")
    );
    assert!(payload["runtime_paths"]["cache_dir"].is_null());
    assert!(payload["runtime_paths"]["resume_dir"].is_null());
    assert!(payload["runtime_paths"]["artifact_export_dir"].is_null());
    assert_eq!(
        payload["runtime_paths"]["default_script_path"],
        Value::from(root.join("hpc-compose.sbatch").display().to_string())
    );
    assert_eq!(
        payload["runtime_paths"]["metadata_root"]["value"],
        Value::from(root.join(".hpc-compose").display().to_string())
    );
}

#[test]
fn doctor_uses_profile_binary_overrides_and_detects_pyxis_from_srun_help() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let home = tmpdir.path().join("home");
    let xdg_cache = tmpdir.path().join("xdg-cache");
    fs::create_dir_all(home.join(".hpc-compose")).expect("home dir");
    fs::create_dir_all(&xdg_cache).expect("xdg cache");

    let enroot = tmpdir.path().join("enroot-custom");
    write_script(
        &enroot,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"version\" ]]; then echo 'enroot 3.5.0'; exit 0; fi\nexit 0\n",
    );
    let sbatch = tmpdir.path().join("sbatch-custom");
    write_script(
        &sbatch,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--version\" ]]; then echo 'sbatch 23.11'; exit 0; fi\necho 'Submitted batch job 1'\n",
    );
    let srun = tmpdir.path().join("srun-custom");
    write_script(
        &srun,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--version\" ]]; then echo 'srun 23.11'; exit 0; fi\nif [[ \"${1:-}\" == \"--help\" ]]; then echo 'usage: srun --container-image=IMAGE'; exit 0; fi\nexit 0\n",
    );
    let squeue = tmpdir.path().join("squeue-custom");
    write_script(
        &squeue,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--version\" ]]; then echo 'squeue 23.11'; exit 0; fi\nexit 0\n",
    );
    let sacct = tmpdir.path().join("sacct-custom");
    write_script(
        &sacct,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--version\" ]]; then echo 'sacct 23.11'; exit 0; fi\nexit 0\n",
    );
    let scancel = tmpdir.path().join("scancel-custom");
    write_script(
        &scancel,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--version\" ]]; then echo 'scancel 23.11'; exit 0; fi\nexit 0\n",
    );

    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "dev"

[profiles.dev.binaries]
enroot = "{enroot}"
sbatch = "{sbatch}"
srun = "{srun}"
squeue = "{squeue}"
sacct = "{sacct}"
scancel = "{scancel}"
"#,
            enroot = enroot.display(),
            sbatch = sbatch.display(),
            srun = srun.display(),
            squeue = squeue.display(),
            sacct = sacct.display(),
            scancel = scancel.display(),
        ),
    )
    .expect("settings");

    let output = run_cli_with_env(
        tmpdir.path(),
        &["--profile", "dev", "doctor", "--format", "json"],
        &[
            ("HOME", home.to_str().expect("home")),
            ("XDG_CACHE_HOME", xdg_cache.to_str().expect("cache")),
        ],
    );
    assert_success(&output);

    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("doctor json");
    let passed_checks = payload["passed_checks"]
        .as_array()
        .expect("passed checks array");

    assert!(
        passed_checks
            .iter()
            .any(|item| item["message"].as_str() == Some("sbatch: sbatch 23.11"))
    );
    assert!(
        passed_checks
            .iter()
            .any(|item| item["message"].as_str() == Some("srun: srun 23.11"))
    );
    assert!(
        passed_checks
            .iter()
            .any(|item| item["message"].as_str() == Some("enroot: enroot 3.5.0"))
    );
    assert!(
        passed_checks
            .iter()
            .any(|item| item["message"].as_str() == Some("Pyxis: available"))
    );
}

#[test]
fn doctor_cluster_report_writes_profile_from_profile_binary_overrides() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let home = tmpdir.path().join("home");
    fs::create_dir_all(&home).expect("home");

    let enroot = tmpdir.path().join("enroot-custom");
    write_script(&enroot, "#!/bin/sh\n");
    let sbatch = tmpdir.path().join("sbatch-custom");
    write_script(
        &sbatch,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--version\" ]]; then echo 'sbatch 24.05'; exit 0; fi\nexit 2\n",
    );
    let srun = tmpdir.path().join("srun-custom");
    write_script(
        &srun,
        "#!/bin/bash\nset -euo pipefail\ncase \"${1:-}\" in\n  --version) echo 'srun 24.05' ;;\n  --help) echo 'usage: srun --container-image=IMAGE' ;;\n  --mpi=list) echo 'MPI plugin types are pmix,pmi2' ;;\n  *) exit 0 ;;\nesac\n",
    );
    let sinfo = tmpdir.path().join("sinfo-custom");
    write_script(
        &sinfo,
        "#!/bin/bash\nset -euo pipefail\nprintf '%s\\n' 'gpu*|up|01:00:00|2|64|gpu:a100:4|a100,ib'\n",
    );
    let scontrol = tmpdir.path().join("scontrol-custom");
    write_script(
        &scontrol,
        "#!/bin/bash\nset -euo pipefail\nprintf '%s\\n' 'PartitionName=gpu State=UP MaxTime=02:00:00 DefaultTime=00:30:00 TRES=cpu=64,gres/gpu:a100:4 AllowQos=normal DefaultQOS=normal'\n",
    );

    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        format!(
            r#"
version = 1
default_profile = "dev"

[profiles.dev.binaries]
enroot = "{enroot}"
apptainer = "{missing_apptainer}"
singularity = "{missing_singularity}"
sbatch = "{sbatch}"
srun = "{srun}"
scontrol = "{scontrol}"
sinfo = "{sinfo}"
"#,
            enroot = enroot.display(),
            missing_apptainer = tmpdir.path().join("missing-apptainer").display(),
            missing_singularity = tmpdir.path().join("missing-singularity").display(),
            sbatch = sbatch.display(),
            srun = srun.display(),
            scontrol = scontrol.display(),
            sinfo = sinfo.display(),
        ),
    )
    .expect("settings");

    let out_path = tmpdir.path().join("cluster.toml");
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "--profile",
            "dev",
            "doctor",
            "cluster-report",
            "--out",
            out_path.to_str().expect("out path"),
            "--format",
            "json",
        ],
        &[("HOME", home.to_str().expect("home"))],
    );
    assert_success(&output);

    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("cluster json");
    assert_eq!(payload["wrote"], Value::from(true));
    assert_eq!(payload["path"], Value::from(out_path.display().to_string()));
    assert_eq!(
        payload["profile"]["slurm_version"],
        Value::from("slurm 24.05")
    );
    assert_eq!(payload["profile"]["runtimes"]["pyxis"], Value::from(true));
    assert_eq!(payload["profile"]["runtimes"]["enroot"], Value::from(true));
    assert_eq!(
        payload["profile"]["mpi_types"],
        Value::from(vec!["pmi2", "pmix"])
    );
    assert_eq!(
        payload["profile"]["partitions"][0]["name"],
        Value::from("gpu")
    );
    assert_eq!(payload["profile"]["gpu_models"], Value::from(vec!["a100"]));

    let written = fs::read_to_string(out_path).expect("written profile");
    assert!(written.contains("schema_version = 1"));
    assert!(written.contains("name = \"gpu\""));
}

#[test]
fn context_text_reports_resume_export_and_interpolation_sources() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    fs::write(tmpdir.path().join(".env"), "FROM_DOTENV=hello\n").expect("dotenv");
    write_compose(
        tmpdir.path(),
        "compose-context.yaml",
        &format!(
            r#"
name: context-demo
slurm:
  cache_dir: ./cache
  resume:
    path: /shared/runs/demo
  artifacts:
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/logs/**
services:
  app:
    image: {}
    environment:
      FROM_DOTENV: ${{FROM_DOTENV}}
    command: /bin/true
"#,
            local_image.display()
        ),
    );

    let output = run_cli(tmpdir.path(), &["context", "--format", "text"]);
    assert_success(&output);
    let stdout = stdout_text(&output);
    assert!(stdout.contains("Settings:"), "{stdout}");
    assert!(stdout.contains("Compose:"), "{stdout}");
    assert!(stdout.contains("compose file"), "{stdout}");
    assert!(stdout.contains("Paths:"), "{stdout}");
    assert!(stdout.contains("Interpolation vars:"), "{stdout}");
}

#[test]
fn validate_strict_env_detects_missing_fallback_and_accepts_profile_env() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "strict-compose.yaml",
        r#"
services:
  app:
    image: redis:7
    command: ["sh", "-lc", "echo ${NEEDED_VAR:-fallback}"]
"#,
    );

    let strict_fail = run_cli(
        tmpdir.path(),
        &[
            "validate",
            "-f",
            compose.to_str().expect("path"),
            "--strict-env",
        ],
    );
    assert_failure(&strict_fail);
    assert!(
        stderr_text(&strict_fail).contains("strict env validation failed"),
        "stderr: {}",
        stderr_text(&strict_fail)
    );

    fs::create_dir_all(tmpdir.path().join(".hpc-compose")).expect("settings dir");
    fs::write(
        tmpdir.path().join(".hpc-compose/settings.toml"),
        r#"
version = 1
default_profile = "strict"

[profiles.strict]
compose_file = "strict-compose.yaml"

[profiles.strict.env]
NEEDED_VAR = "present"
"#,
    )
    .expect("settings");

    let strict_ok = run_cli(
        tmpdir.path(),
        &["--profile", "strict", "validate", "--strict-env"],
    );
    assert_success(&strict_ok);
}

#[test]
fn validate_strict_env_ignores_comment_only_fallbacks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
    # ${{IGNORED_ONLY_IN_COMMENT:-fallback}}
"#,
            local_image.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "validate",
            "--strict-env",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    assert!(stdout_text(&output).contains("spec is valid"));
}

/// The global `-f/--file` resolves as: flag, then `HPC_COMPOSE_FILE`, then the
/// active context, then `./compose.yaml`, then `./compose.yml`.
#[test]
fn global_file_flag_env_default_and_compose_yml_fallback_select_the_spec() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let body = "services:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n";
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let yml = write_compose(&project, "compose.yml", body);

    // Only compose.yml exists: discovery falls back to it.
    let fallback = run_cli(&project, &["validate"]);
    assert_success(&fallback);

    // compose.yaml wins over compose.yml when both exist.
    write_compose(&project, "compose.yaml", "services: [not, a, mapping]\n");
    let preferred = run_cli(&project, &["validate"]);
    assert_eq!(
        preferred.status.code(),
        Some(2),
        "{}",
        stderr_text(&preferred)
    );
    fs::remove_file(project.join("compose.yaml")).expect("remove compose.yaml");

    // HPC_COMPOSE_FILE selects the spec from a directory with no compose file.
    let elsewhere = tmpdir.path().join("elsewhere");
    fs::create_dir_all(&elsewhere).expect("elsewhere");
    let from_env = run_cli_with_env(
        &elsewhere,
        &["validate"],
        &[("HPC_COMPOSE_FILE", yml.to_str().expect("path"))],
    );
    assert_success(&from_env);

    // An explicit -f overrides the environment default.
    let flag_wins = run_cli_with_env(
        &elsewhere,
        &["validate", "-f", yml.to_str().expect("path")],
        &[("HPC_COMPOSE_FILE", "definitely-missing.yaml")],
    );
    assert_success(&flag_wins);

    // `notebook` builds its own spec: an exported HPC_COMPOSE_FILE is ignored
    // there, while an explicit -f is rejected (covered in cli_exit_codes).
    let script_out = elsewhere.join("notebook.sbatch");
    let notebook = run_cli_with_env(
        &elsewhere,
        &[
            "notebook",
            "--dry-run",
            "--no-preflight",
            "--script-out",
            script_out.to_str().expect("path"),
        ],
        &[("HPC_COMPOSE_FILE", yml.to_str().expect("path"))],
    );
    assert_success(&notebook);
}

/// `context` reports where the compose file came from: `HPC_COMPOSE_FILE` alone
/// is the process environment, and an explicit `-f` overriding it is the CLI.
#[test]
fn context_reports_environment_source_for_compose_file_default() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let body = "services:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n";
    let from_env_file = write_compose(tmpdir.path(), "from-env.yaml", body);
    let from_flag_file = write_compose(tmpdir.path(), "from-flag.yaml", body);
    let env = [("HPC_COMPOSE_FILE", from_env_file.to_str().expect("path"))];

    let from_env = run_cli_with_env(tmpdir.path(), &["context", "--format", "json"], &env);
    assert_success(&from_env);
    let payload: Value = serde_json::from_str(&stdout_text(&from_env)).expect("context json");
    assert_eq!(
        payload["compose_file"]["source"],
        Value::from("process_env")
    );
    assert!(
        payload["compose_file"]["value"]
            .as_str()
            .is_some_and(|value| value.ends_with("from-env.yaml")),
        "{payload}"
    );

    let from_flag = run_cli_with_env(
        tmpdir.path(),
        &[
            "context",
            "--format",
            "json",
            "-f",
            from_flag_file.to_str().expect("path"),
        ],
        &env,
    );
    assert_success(&from_flag);
    let payload: Value = serde_json::from_str(&stdout_text(&from_flag)).expect("context json");
    assert_eq!(payload["compose_file"]["source"], Value::from("cli"));
    assert!(
        payload["compose_file"]["value"]
            .as_str()
            .is_some_and(|value| value.ends_with("from-flag.yaml")),
        "{payload}"
    );
}

/// An exported but empty `HPC_COMPOSE_FILE`, `HPC_COMPOSE_PROFILE`, or
/// `HPC_COMPOSE_SETTINGS_FILE` counts as unset instead of failing to parse;
/// an explicit empty flag stays a usage error.
#[test]
fn empty_global_option_environment_values_count_as_unset() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_compose(
        tmpdir.path(),
        "compose.yaml",
        "services:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
    );
    let empty = [
        ("HPC_COMPOSE_FILE", ""),
        ("HPC_COMPOSE_PROFILE", ""),
        ("HPC_COMPOSE_SETTINGS_FILE", ""),
    ];

    for (variable, _) in empty {
        let validate = run_cli_with_env(tmpdir.path(), &["validate"], &[(variable, "")]);
        assert_success(&validate);
    }

    let context = run_cli_with_env(tmpdir.path(), &["context", "--format", "json"], &empty);
    assert_success(&context);
    let payload: Value = serde_json::from_str(&stdout_text(&context)).expect("context json");
    assert_eq!(payload["compose_file"]["source"], Value::from("builtin"));
    assert_eq!(payload["selected_profile"], Value::Null);
    assert_eq!(payload["settings_path"], Value::Null);

    for flag in ["--file", "--profile", "--settings-file"] {
        let output = run_cli(tmpdir.path(), &["validate", flag, ""]);
        assert_eq!(
            output.status.code(),
            Some(2),
            "explicit empty {flag} must be a usage error\nstderr:\n{}",
            stderr_text(&output)
        );
        assert!(
            stderr_text(&output).contains("a value is required"),
            "{}",
            stderr_text(&output)
        );
    }
}

/// The hidden completion endpoint still answers when global flags, including
/// `-f/--file` and `-v`/`--debug`, come before it.
#[test]
fn completion_values_endpoint_accepts_global_flags_before_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "stack.yaml",
        "services:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n  db:\n    image: alpine:3.20\n    command: [\"true\"]\n",
    );
    let compose = compose.to_str().expect("path");
    let attached_long = format!("--file={compose}");
    let attached_short = format!("-f{compose}");
    let cases: Vec<Vec<&str>> = vec![
        vec!["-f", compose],
        vec!["--file", compose],
        vec![attached_long.as_str()],
        vec![attached_short.as_str()],
        vec!["-v", "--debug", "--verbose", "-f", compose],
        vec!["-qvv", "--color", "never", "-f", compose],
    ];
    for globals in cases {
        let mut args = globals.clone();
        args.extend(["__complete-values", "--kind", "service"]);
        let output = run_cli(tmpdir.path(), &args);
        assert_success(&output);
        assert_eq!(stdout_text(&output), "app\ndb\n", "{args:?}");
    }
}

/// `plan` ends with copyable next steps; `-q` keeps stdout to the plan itself.
#[test]
fn plan_prints_next_steps_unless_quiet() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "services:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
    );
    let compose = compose.to_str().expect("path");

    let plan = run_cli(tmpdir.path(), &["plan", "-f", compose]);
    assert_success(&plan);
    let text = stdout_text(&plan);
    assert!(text.contains("Next:"), "{text}");
    assert!(text.contains("hpc-compose up --dry-run"), "{text}");

    let quiet = run_cli(tmpdir.path(), &["-q", "plan", "-f", compose]);
    assert_success(&quiet);
    assert!(
        !stdout_text(&quiet).contains("Next:"),
        "{}",
        stdout_text(&quiet)
    );
}

#[test]
fn doctor_cluster_report_diff_check_and_policy_preservation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let bin = root.join("bin");
    fs::create_dir_all(&bin).expect("bin dir");

    let sbatch_ver = root.join("sbatch.version");
    fs::write(&sbatch_ver, "slurm 23.11.4\n").expect("ver");
    let fake_sbatch = bin.join("sbatch");
    write_script(
        &fake_sbatch,
        &format!("#!/usr/bin/env bash\ncat '{}'\n", sbatch_ver.display()),
    );
    let fake_sinfo = bin.join("sinfo");
    write_script(
        &fake_sinfo,
        "#!/usr/bin/env bash\necho 'gpu|up|1-00:00:00|16|64|gpu:a100:4|(null)|01:00:00|normal'\n",
    );
    let fake_srun = bin.join("srun");
    write_script(&fake_srun, "#!/usr/bin/env bash\necho 'pmix'\n");

    // Configure fake sbatch, sinfo & srun via settings.toml so doctor picks them up cleanly.
    fs::create_dir_all(root.join(".hpc-compose")).expect("dot dir");
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        format!(
            "version = 1\n[defaults.binaries]\nsbatch = \"{}\"\nsinfo = \"{}\"\nsrun = \"{}\"\n",
            fake_sbatch.display(),
            fake_sinfo.display(),
            fake_srun.display()
        ),
    )
    .expect("settings");

    // 1. Seed a baseline cluster profile with human-maintained [site] and [containers] policy sections.
    let profile_path = root.join(".hpc-compose/cluster.toml");
    let generated = run_cli(
        root,
        &[
            "doctor",
            "cluster-report",
            "--out",
            profile_path.to_str().expect("out"),
        ],
    );
    assert_success(&generated);
    let base_toml = fs::read_to_string(&profile_path).expect("read baseline");
    let mut doc: toml::Value = toml::from_str(&base_toml).expect("parse baseline toml");
    doc["site"] = toml::toml! {
        name = "HAICORE-Test"
        contact = "hpc-support@example.edu"
    }
    .into();
    doc["containers"] = toml::toml! {
        approved_backends = ["pyxis"]
    }
    .into();
    fs::write(
        &profile_path,
        toml::to_string_pretty(&doc).expect("serialize baseline"),
    )
    .expect("write baseline with policy");

    // 2. --check passes cleanly when only volatile fields (generated_at_unix) changed.
    let check_ok = run_cli(
        root,
        &[
            "doctor",
            "cluster-report",
            "--check",
            "--against",
            profile_path.to_str().expect("against"),
            "--format",
            "json",
        ],
    );
    assert_success(&check_ok);
    let check_ok_json: Value = serde_json::from_str(&stdout_text(&check_ok)).expect("json");
    assert_eq!(check_ok_json["drift"]["has_drift"], false);

    // 3. Upgrade Slurm version -> --diff detects drift, --check exits non-zero.
    fs::write(&sbatch_ver, "slurm 24.05.3\n").expect("upgrade ver");
    let diff_out = run_cli(
        root,
        &[
            "doctor",
            "cluster-report",
            "--diff",
            "--against",
            profile_path.to_str().expect("against"),
            "--format",
            "json",
        ],
    );
    assert_success(&diff_out);
    let diff_json: Value = serde_json::from_str(&stdout_text(&diff_out)).expect("diff json");
    assert_eq!(diff_json["wrote"], false);
    assert_eq!(diff_json["drift"]["has_drift"], true);
    assert!(
        diff_json["drift"]["changes"]
            .as_array()
            .expect("changes")
            .iter()
            .any(|c| c["field"] == "slurm_version")
    );

    let check_fail = run_cli(
        root,
        &[
            "doctor",
            "cluster-report",
            "--check",
            "--against",
            profile_path.to_str().expect("against"),
        ],
    );
    assert_failure(&check_fail);

    // 4. Updating the profile preserves [site] and [containers] policy by default!
    let refresh = run_cli(
        root,
        &[
            "doctor",
            "cluster-report",
            "--out",
            profile_path.to_str().expect("out"),
        ],
    );
    assert_success(&refresh);
    let refreshed = fs::read_to_string(&profile_path).expect("refreshed");
    assert!(refreshed.contains("slurm 24.05.3"), "{refreshed}");
    assert!(
        refreshed.contains("HAICORE-Test") && refreshed.contains("approved_backends"),
        "default cluster-report refresh must preserve site policy sections:\n{refreshed}"
    );

    // 5. --replace-policy explicitly resets site policy sections.
    let replace = run_cli(
        root,
        &[
            "doctor",
            "cluster-report",
            "--replace-policy",
            "--out",
            profile_path.to_str().expect("out"),
        ],
    );
    assert_success(&replace);
    let replaced = fs::read_to_string(&profile_path).expect("replaced");
    assert!(
        !replaced.contains("HAICORE-Test"),
        "--replace-policy should drop old policy sections:\n{replaced}"
    );

    // 6. --against / --include-volatile without --diff or --check fail with UsageError (exit 2).
    let bad_against = run_cli(
        root,
        &[
            "doctor",
            "cluster-report",
            "--against",
            profile_path.to_str().expect("against"),
        ],
    );
    assert_eq!(bad_against.status.code(), Some(2));
    assert!(
        stderr_text(&bad_against).contains("--against"),
        "stderr: {}",
        stderr_text(&bad_against)
    );
    let bad_volatile = run_cli(root, &["doctor", "cluster-report", "--include-volatile"]);
    assert_eq!(bad_volatile.status.code(), Some(2));

    // 7. Legacy `doctor --cluster-report` flag was removed; users must use
    //    the `doctor cluster-report` subcommand (which is policy-classified).
    let removed_flag = run_cli(
        root,
        &[
            "doctor",
            "--cluster-report",
            "--cluster-report-out",
            profile_path.to_str().expect("out"),
        ],
    );
    assert_eq!(removed_flag.status.code(), Some(2));

    // 8. `doctor cluster-report` works even when a compose file in cwd references
    //    an unset secret variable (it does not resolve compose secrets).
    fs::write(
        root.join("compose.yaml"),
        "services:\n  app:\n    image: alpine:3.20\n    environment:\n      API_TOKEN: ${UNSET_CLUSTER_REPORT_SECRET:?required}\n",
    )
    .expect("write secret compose");
    let report_with_unset_secret = run_cli(
        root,
        &["doctor", "cluster-report", "--out", "-", "--format", "json"],
    );
    assert_success(&report_with_unset_secret);
}

#[test]
fn doctor_counts_distinct_rocm_gpu_indices() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let fake_bin = root.join("bin");
    fs::create_dir_all(&fake_bin).expect("bin dir");
    write_script(
        &fake_bin.join("rocm-smi"),
        "#!/bin/sh\n\
         echo 'GPU[0] : GPU ID: 0x740c'\n\
         echo 'GPU[0] : Unique ID: 0xaaaa'\n\
         echo 'GPU[1] : GPU ID: 0x740c'\n\
         echo 'GPU[1] : Unique ID: 0xbbbb'\n",
    );
    let out = run_cli_with_env(
        root,
        &["doctor", "--format", "json"],
        &[(
            "PATH",
            &format!(
                "{}:{}",
                fake_bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )],
    );
    let payload: Value = serde_json::from_str(&stdout_text(&out)).expect("doctor json");
    let passed = payload["passed_checks"].as_array().expect("passed_checks");
    let gpu_check = passed
        .iter()
        .find(|c| c["message"].as_str().unwrap_or_default().contains("ROCm"))
        .unwrap_or_else(|| panic!("missing ROCm GPU check in: {payload}"));
    let msg = gpu_check["message"].as_str().unwrap_or_default();
    assert!(
        msg.contains("2 AMD ROCm device(s)"),
        "expected 2 distinct ROCm GPUs (not 4 output lines), got: {msg}"
    );
}
