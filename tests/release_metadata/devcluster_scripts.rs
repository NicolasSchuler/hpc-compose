use std::fs;
use std::path::Path;
use std::process::Command;

use crate::support::{repo_root, write_script};

#[test]
fn devcluster_e2e_cleanup_preserves_repo_runtime_state() {
    let script = fs::read_to_string(repo_root().join("scripts/devcluster_e2e.sh"))
        .expect("read devcluster e2e script");

    assert!(
        !script.contains("$repo_root/.hpc-compose") && !script.contains("/workspace/.hpc-compose"),
        "dev-cluster e2e cleanup must not delete repo-level .hpc-compose runtime/config state"
    );
    assert!(
        script.contains(".tmp/devcluster-e2e"),
        "dev-cluster e2e should use an owned gitignored work dir for generated state"
    );
}

/// The unit suite fakes Slurm, so only the dev-cluster suites exercise a real
/// scheduler. CI must run them, and a release must not build or publish
/// anything from a commit they fail on.
#[test]
fn devcluster_suites_run_in_ci_and_gate_release_builds() {
    let reusable = "uses: ./.github/workflows/dev-cluster.yml";
    let ci =
        fs::read_to_string(repo_root().join(".github/workflows/ci.yml")).expect("read CI workflow");
    assert!(
        ci.contains(reusable),
        "CI should run the dev-cluster suites through the reusable workflow"
    );

    let release = fs::read_to_string(repo_root().join(".github/workflows/release.yml"))
        .expect("read release workflow");
    assert!(
        release.contains(reusable),
        "the release workflow should run the dev-cluster suites on the tagged commit"
    );
    assert_eq!(
        release.matches("needs: [verify, dev-cluster]").count(),
        2,
        "the release build and skill jobs must both wait for the dev-cluster suites"
    );
    assert!(
        !release.contains("needs: verify\n"),
        "no release job may depend on the faked-Slurm test suite alone"
    );

    let suites = fs::read_to_string(repo_root().join(".github/workflows/dev-cluster.yml"))
        .expect("read dev-cluster workflow");
    for suite in [
        "scripts/devcluster_e2e.sh",
        "scripts/devcluster_remote_e2e.sh",
        "scripts/devcluster_otp_e2e.sh",
    ] {
        assert!(
            suites.contains(suite),
            "the dev-cluster workflow should run {suite}"
        );
    }
    assert_eq!(
        suites.matches("if: ${{ !cancelled() }}").count(),
        2,
        "the SSH suites should report on their own after an in-container suite failure"
    );
}

#[test]
fn devcluster_ci_collects_redacted_failure_evidence_before_teardown() {
    let workflow = fs::read_to_string(repo_root().join(".github/workflows/dev-cluster.yml"))
        .expect("read dev-cluster workflow");
    let collector_name = "Collect redacted dev-cluster failure evidence";
    let upload_name = "Upload dev-cluster failure evidence";
    let teardown_name = "Tear down the dev cluster";
    let collector_index = workflow
        .find(collector_name)
        .unwrap_or_else(|| panic!("CI should contain '{collector_name}'"));
    let upload_index = workflow
        .find(upload_name)
        .unwrap_or_else(|| panic!("CI should contain '{upload_name}'"));
    let teardown_index = workflow
        .find(teardown_name)
        .unwrap_or_else(|| panic!("CI should contain '{teardown_name}'"));
    assert!(
        collector_index < upload_index && upload_index < teardown_index,
        "failure evidence must be collected and uploaded before cluster teardown"
    );

    let collector_step = &workflow[collector_index..upload_index];
    assert!(
        collector_step.contains("if: failure()")
            && collector_step.contains("scripts/devcluster_collect_evidence.sh"),
        "collector step must run only on failure through the redacting helper"
    );
    let upload_step = &workflow[upload_index..teardown_index];
    assert!(
        upload_step.contains("if: failure()")
            && upload_step.contains("actions/upload-artifact@")
            && upload_step.contains(".tmp/devcluster-failure-evidence"),
        "failure evidence must be uploaded before teardown"
    );

    let helper = fs::read_to_string(repo_root().join("scripts/devcluster_collect_evidence.sh"))
        .expect("read dev-cluster evidence collector");
    for required in [
        "umask 077",
        "--tail",
        "HPC_COMPOSE_REDACTED",
        "Bearer",
        "sk-",
        "gh[pousr]_",
    ] {
        assert!(
            helper.contains(required),
            "evidence collector should contain redaction/scope guard {required:?}"
        );
    }
    for forbidden in ["docker inspect", "printenv", " env ", ".hpc-compose/jobs"] {
        assert!(
            !helper.contains(forbidden),
            "evidence collector must not capture broad or secret-bearing source {forbidden:?}"
        );
    }
    assert!(
        helper.contains("mktemp \"${TMPDIR:-/tmp}/hpc-compose-devcluster-evidence.")
            && !helper.contains("$output_dir/.unredacted-capture"),
        "raw pre-redaction bytes must live outside the uploaded artifact directory even if the collector is interrupted"
    );
}

#[test]
fn devcluster_evidence_redactor_scrubs_common_credential_shapes() {
    let mut child = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster_collect_evidence.sh"))
        .arg("--redact-stdin")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn dev-cluster evidence redactor");
    let input = b"Authorization: Bearer abc.def_123\n\
GH_TOKEN=ghp_abcdefghijklmnopqrstuvwxyz\n\
OPENAI_API_KEY=sk-abcdefghijklmnopqrstuvwxyz\n\
remote=https://user:password@example.test/path\n\
safe scheduler diagnostic\n";
    std::io::Write::write_all(child.stdin.as_mut().expect("redactor stdin"), input)
        .expect("write redactor input");
    let output = child.wait_with_output().expect("wait for redactor");
    assert!(output.status.success(), "redactor should succeed");
    let redacted = String::from_utf8(output.stdout).expect("redactor UTF-8 output");
    for secret in [
        "abc.def_123",
        "ghp_abcdefghijklmnopqrstuvwxyz",
        "sk-abcdefghijklmnopqrstuvwxyz",
        "user:password",
    ] {
        assert!(
            !redacted.contains(secret),
            "redacted evidence must not retain {secret:?}: {redacted}"
        );
    }
    assert!(redacted.contains("HPC_COMPOSE_REDACTED"));
    assert!(redacted.contains("safe scheduler diagnostic"));
}

#[test]
fn devcluster_help_does_not_require_a_container_engine() {
    let output = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster.sh"))
        .arg("--help")
        .output()
        .expect("run devcluster help");

    assert!(
        output.status.success(),
        "devcluster --help failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("scripts/devcluster.sh up [--project DIR]"));
    assert!(!stdout.contains("set -euo pipefail"));
    assert!(
        String::from_utf8_lossy(&output.stderr).is_empty(),
        "--help should not probe Docker/Podman before printing usage"
    );
}

#[cfg(unix)]
#[test]
fn devcluster_exec_omits_tty_flags_when_not_attached_to_tty() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let log = tmp.path().join("docker.log");
    let docker = tmp.path().join("docker");
    write_script(
        &docker,
        r#"#!/usr/bin/env bash
set -euo pipefail
: "${FAKE_DOCKER_LOG:?}"
printf '%s' "${1:-}" >> "$FAKE_DOCKER_LOG"
for arg in "${@:2}"; do
  printf ' <%s>' "$arg" >> "$FAKE_DOCKER_LOG"
done
printf '\n' >> "$FAKE_DOCKER_LOG"
if [[ "${1:-}" == "compose" && "${2:-}" == "version" ]]; then
  exit 0
fi
if [[ "${1:-}" == "exec" ]]; then
  exit 0
fi
exit 1
"#,
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());

    let output = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster.sh"))
        .arg("exec")
        .arg("hpc-compose")
        .arg("--version")
        .env("PATH", path)
        .env("FAKE_DOCKER_LOG", &log)
        .output()
        .expect("run devcluster exec");

    assert!(
        output.status.success(),
        "devcluster exec failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let log = fs::read_to_string(log).expect("docker log");
    assert!(
        log.contains(
            "exec <--user> <researcher> <--env> <USER=researcher> <--env> <LOGNAME=researcher> \
             <hpc-compose-devcluster> <hpc-compose> <--version>"
        ),
        "devcluster exec should run the command as the cluster user, without tty flags in non-TTY mode:\n{log}"
    );
    assert!(
        !log.contains("<-it>"),
        "devcluster exec must not force an interactive TTY when stdout/stdin are not TTYs:\n{log}"
    );
}

/// Writes a fake container tool that appends each invocation to `log` and
/// exits 0 only when its arguments start with one of `accepted_prefixes`.
#[cfg(unix)]
fn write_fake_container_tool(dir: &Path, name: &str, log: &Path, accepted_prefixes: &[&str]) {
    let accepted = accepted_prefixes
        .iter()
        .map(|prefix| format!("  \"{prefix}\"*) exit 0 ;;\n"))
        .collect::<String>();
    let script = format!(
        "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> '{}'\ncase \"$*\" in\n{accepted}esac\nexit 1\n",
        log.display()
    );
    write_script(&dir.join(name), &script);
}

/// A docker CLI without the compose plugin but with a standalone
/// `docker-compose` next to it (Colima and Homebrew setups) must work.
#[cfg(unix)]
#[test]
fn devcluster_uses_standalone_docker_compose_without_the_compose_plugin() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let docker_log = tmp.path().join("docker.log");
    let compose_log = tmp.path().join("docker-compose.log");
    // `docker compose version` fails: this docker has no compose plugin.
    write_fake_container_tool(tmp.path(), "docker", &docker_log, &[]);
    write_fake_container_tool(
        tmp.path(),
        "docker-compose",
        &compose_log,
        &["version", "-f "],
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());

    let output = Command::new("bash")
        .arg(repo_root().join("scripts/devcluster.sh"))
        .arg("down")
        .env("PATH", path)
        .env_remove("DEVCLUSTER_ENGINE")
        .output()
        .expect("run devcluster down");

    assert!(
        output.status.success(),
        "devcluster down failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let docker_calls = fs::read_to_string(&docker_log).expect("docker log");
    assert!(
        docker_calls.contains("compose version"),
        "the compose plugin should be probed first:\n{docker_calls}"
    );
    let compose_calls = fs::read_to_string(&compose_log).expect("docker-compose log");
    assert!(
        compose_calls.lines().any(|call| call.starts_with("-f ")
            && call.ends_with("dev-cluster/compose.yaml down --volumes --remove-orphans")),
        "the cluster should be driven through standalone docker-compose, and `down` should remove its volumes:\n{compose_calls}"
    );
}

/// `exec` reaches the login node as the cluster user by default, and a compute
/// node or the root account on request. Run with /bin/bash on purpose: on macOS
/// that is bash 3.2, which aborts under `set -u` on constructs newer versions
/// accept, such as expanding an empty array.
#[cfg(unix)]
#[test]
fn devcluster_exec_targets_the_selected_cluster_node() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let docker_log = tmp.path().join("docker.log");
    write_fake_container_tool(
        tmp.path(),
        "docker",
        &docker_log,
        &["compose version", "exec "],
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());
    let run = |args: &[&str]| {
        Command::new("/bin/bash")
            .arg(repo_root().join("scripts/devcluster.sh"))
            .arg("exec")
            .args(args)
            .env("PATH", &path)
            .env_remove("DEVCLUSTER_ENGINE")
            .stdin(std::process::Stdio::null())
            .output()
            .expect("run devcluster exec")
    };

    // Commands run as the cluster user unless --root asks for the administrator.
    let as_user = "exec --user researcher --env USER=researcher --env LOGNAME=researcher";
    for (args, expected_call) in [
        (
            &["hostname"][..],
            format!("{as_user} hpc-compose-devcluster hostname"),
        ),
        (
            &["--node", "login", "hostname"][..],
            format!("{as_user} hpc-compose-devcluster hostname"),
        ),
        (
            &["--node", "node2", "hostname"][..],
            format!("{as_user} hpc-compose-devcluster-node2 hostname"),
        ),
        (
            &["--root", "--node", "node1", "hostname"][..],
            "exec --user root hpc-compose-devcluster-node1 hostname".to_string(),
        ),
        (
            &["--node", "node1", "--root", "hostname"][..],
            "exec --user root hpc-compose-devcluster-node1 hostname".to_string(),
        ),
    ] {
        let output = run(args);
        assert!(
            output.status.success(),
            "devcluster exec {args:?} failed\nstderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let calls = fs::read_to_string(&docker_log).expect("docker log");
        assert_eq!(
            calls.lines().last(),
            Some(expected_call.as_str()),
            "devcluster exec {args:?} reached the wrong container or user:\n{calls}"
        );
    }

    let output = run(&["--node", "node9", "hostname"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown node 'node9'"),
        "an unknown node should be rejected with a clear message"
    );

    let output = run(&["--user", "root", "hostname"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown exec option '--user'"),
        "an unknown option should be rejected, not passed to the engine"
    );
}

#[cfg(unix)]
#[test]
fn devcluster_engine_override_selects_podman_and_rejects_unknown_engines() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let docker_log = tmp.path().join("docker.log");
    let podman_log = tmp.path().join("podman.log");
    // A working docker is present, so only the override can select podman.
    write_fake_container_tool(
        tmp.path(),
        "docker",
        &docker_log,
        &["compose version", "exec "],
    );
    write_fake_container_tool(
        tmp.path(),
        "podman",
        &podman_log,
        &["compose version", "exec "],
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let path = format!("{}:{}", tmp.path().display(), old_path.to_string_lossy());
    let run = |engine: &str| {
        Command::new("bash")
            .arg(repo_root().join("scripts/devcluster.sh"))
            .args(["exec", "hpc-compose", "--version"])
            .env("PATH", &path)
            .env("DEVCLUSTER_ENGINE", engine)
            .output()
            .expect("run devcluster exec")
    };

    let output = run("podman");
    assert!(
        output.status.success(),
        "devcluster exec through podman failed\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let podman_calls = fs::read_to_string(&podman_log).expect("podman log");
    assert!(
        podman_calls.contains("hpc-compose-devcluster hpc-compose --version"),
        "exec should go through podman:\n{podman_calls}"
    );
    assert!(
        !docker_log.exists(),
        "docker must not be probed when podman is requested"
    );

    let output = run("containerd");
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("DEVCLUSTER_ENGINE must be"),
        "an unknown engine should be rejected with a clear message"
    );
}
