#![allow(dead_code)]

use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use hpc_compose::planner::build_plan;
use hpc_compose::render::log_file_name_for_service;
use hpc_compose::runtime_plan::{RuntimePlan, build_runtime_plan};
use hpc_compose::spec::ComposeSpec;

pub(crate) fn bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_hpc-compose"))
}

pub(crate) fn run_cli(cwd: &Path, args: &[&str]) -> Output {
    run_cli_inner(cwd, args, &[], None)
}

pub(crate) fn run_cli_with_env(cwd: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
    run_cli_inner(cwd, args, envs, None)
}

pub(crate) fn run_cli_until_stdout_contains(
    cwd: &Path,
    args: &[&str],
    needle: &str,
    timeout: Duration,
) -> Output {
    let stdout_file = tempfile::NamedTempFile::new().expect("stdout temp file");
    let stderr_file = tempfile::NamedTempFile::new().expect("stderr temp file");
    let mut command = Command::new(bin_path());
    command
        .current_dir(cwd)
        .args(args)
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .env("HPC_COMPOSE_INTERNAL_POLL_MS", "40")
        .env("TERM", "xterm-256color")
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file.reopen().expect("reopen stdout")))
        .stderr(Stdio::from(stderr_file.reopen().expect("reopen stderr")));
    clear_global_option_env(&mut command);
    command.process_group(0);

    let mut child = command.spawn().expect("spawn cli");
    let started = Instant::now();
    let mut poll_delay = Duration::from_millis(2);
    loop {
        if let Some(status) = child.try_wait().expect("poll cli") {
            return captured_output(status, stdout_file.path(), stderr_file.path());
        }
        let stdout = fs::read_to_string(stdout_file.path()).unwrap_or_default();
        if stdout.contains(needle) {
            signal_process_group(child.id(), libc::SIGTERM);
            let status = wait_or_kill(&mut child, Duration::from_secs(5));
            return captured_output(status, stdout_file.path(), stderr_file.path());
        }
        if started.elapsed() >= timeout {
            signal_process_group(child.id(), libc::SIGKILL);
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "cli did not print {:?} after {}s\ncwd: {}\nargs: {:?}\nstdout:\n{}\nstderr:\n{}",
                needle,
                timeout.as_secs(),
                cwd.display(),
                args,
                fs::read_to_string(stdout_file.path()).unwrap_or_default(),
                fs::read_to_string(stderr_file.path()).unwrap_or_default()
            );
        }
        thread::sleep(poll_delay);
        poll_delay = (poll_delay * 2).min(Duration::from_millis(20));
    }
}

fn wait_for_child_exit_without_reaping(pid: u32) {
    if pid == 0 || pid > i32::MAX as u32 {
        return;
    }
    loop {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOWAIT,
            )
        };
        if rc == 0 {
            return;
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EINTR) {
            return;
        }
    }
}

/// Environment defaults for global CLI options. Cleared for every spawned CLI
/// so a developer's exported `HPC_COMPOSE_FILE` or `HPC_COMPOSE_OFFLINE` cannot
/// change what a test exercises; tests that need one pass it explicitly.
pub(crate) const GLOBAL_OPTION_ENV_VARS: &[&str] = &[
    "HPC_COMPOSE_FILE",
    "HPC_COMPOSE_PROFILE",
    "HPC_COMPOSE_SETTINGS_FILE",
    "HPC_COMPOSE_OFFLINE",
];

/// Name fragments that make the CLI treat an environment variable as a
/// credential; the same list as `SENSITIVE_NAME_NEEDLES` in `src/domain.rs`
/// (a test in `tests/cli_runtime.rs` keeps the two equal).
pub(crate) const SENSITIVE_ENV_NAME_NEEDLES: &[&str] = &[
    "SECRET",
    "TOKEN",
    "PASSWORD",
    "PASSWD",
    "API_KEY",
    "ACCESS_KEY",
    "PRIVATE_KEY",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "SESSION",
    "BEARER",
];

/// Terminal emulator and notification environment variables cleared for every
/// spawned CLI so the developer's terminal (for example Ghostty or tmux) cannot
/// override OSC dialect detection in tests; callers pass them explicitly when needed.
pub(crate) const TERMINAL_NOTIFY_ENV_VARS: &[&str] = &[
    "GHOSTTY_RESOURCES_DIR",
    "KITTY_WINDOW_ID",
    "VTE_VERSION",
    "WEZTERM_EXECUTABLE",
    "WT_SESSION",
    "TMUX",
    "TERM_PROGRAM",
    "HPC_COMPOSE_NOTIFY_DIALECT",
    "HPC_COMPOSE_NOTIFY_TMUX",
];

/// Clears the global-option defaults, terminal notification hints, and every
/// inherited variable whose name the CLI treats as a credential. Bundle export
/// redacts any value equal to such a variable's, so a developer's
/// `SOMETHING_SESSION=1` would turn every `"1"` of an exported spec into
/// `<redacted>` and make results depend on the machine running the tests; tests
/// that need one pass it explicitly.
pub(crate) fn clear_global_option_env(command: &mut Command) {
    for name in GLOBAL_OPTION_ENV_VARS {
        command.env_remove(name);
    }
    for name in TERMINAL_NOTIFY_ENV_VARS {
        command.env_remove(name);
    }
    for (name, _) in std::env::vars_os() {
        let sensitive = name.to_str().is_some_and(|name| {
            let upper = name.to_ascii_uppercase();
            SENSITIVE_ENV_NAME_NEEDLES
                .iter()
                .any(|needle| upper.contains(needle))
        });
        if sensitive {
            command.env_remove(&name);
        }
    }
}

fn run_cli_inner(cwd: &Path, args: &[&str], envs: &[(&str, &str)], stdin: Option<&str>) -> Output {
    const CLI_TIMEOUT: Duration = Duration::from_secs(300);

    let stdout_file = tempfile::NamedTempFile::new().expect("stdout temp file");
    let stderr_file = tempfile::NamedTempFile::new().expect("stderr temp file");
    let mut command = Command::new(bin_path());
    command
        .current_dir(cwd)
        .args(args)
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .env("HPC_COMPOSE_INTERNAL_POLL_MS", "40")
        // Pin a capable TERM so default CLI output stays deterministic even when
        // tests run from a TERM=dumb shell; callers can override TERM via `envs`.
        .env("TERM", "xterm-256color");
    clear_global_option_env(&mut command);
    command
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::from(stdout_file.reopen().expect("reopen stdout")))
        .stderr(Stdio::from(stderr_file.reopen().expect("reopen stderr")));
    for (key, value) in envs {
        command.env(key, value);
    }
    // Put each CLI invocation in its own process group so a timed-out test can
    // clean up descendants spawned by fake scheduler/runtime scripts. Under
    // nextest, nextest owns process-group termination and skipping the watchdog
    // with a separate process group would orphan background descendants.
    if std::env::var_os("NEXTEST").is_none() {
        command.process_group(0);
    }

    let mut child = command.spawn().expect("spawn cli");
    if let Some(input) = stdin
        && let Some(mut child_stdin) = child.stdin.take()
    {
        child_stdin
            .write_all(input.as_bytes())
            .expect("write stdin");
    }

    if std::env::var_os("NEXTEST").is_some() {
        let status = child.wait().expect("wait cli");
        return Output {
            status,
            stdout: fs::read(stdout_file.path()).expect("read stdout"),
            stderr: fs::read(stderr_file.path()).expect("read stderr"),
        };
    }

    let pid = child.id();
    let state = Arc::new((Mutex::new(false), Condvar::new()));
    let timed_out = Arc::new(AtomicBool::new(false));
    let watchdog_state = Arc::clone(&state);
    let watchdog_timed_out = Arc::clone(&timed_out);
    let watchdog = thread::spawn(move || {
        let (lock, cvar) = &*watchdog_state;
        let guard = lock.lock().expect("cli timeout mutex");
        let (mut guard, _) = cvar
            .wait_timeout_while(guard, CLI_TIMEOUT, |done| !*done)
            .expect("wait cli timeout");
        if !*guard {
            watchdog_timed_out.store(true, Ordering::SeqCst);
            signal_process_group(pid, libc::SIGKILL);
            *guard = true;
        }
    });

    // Block in the kernel until the child exits without reaping its PID yet, so
    // the watchdog can never race PID reuse before acquiring the mutex.
    wait_for_child_exit_without_reaping(pid);
    {
        let (lock, cvar) = &*state;
        let mut done = lock.lock().expect("cli timeout mutex");
        *done = true;
        cvar.notify_all();
    }
    let _ = watchdog.join();

    if timed_out.load(Ordering::SeqCst) {
        let _ = child.kill();
        let _ = child.wait();
        let stdout =
            String::from_utf8_lossy(&fs::read(stdout_file.path()).expect("read timed-out stdout"))
                .into_owned();
        let stderr =
            String::from_utf8_lossy(&fs::read(stderr_file.path()).expect("read timed-out stderr"))
                .into_owned();
        let message = format!(
            "cli timed out after {}s\ncwd: {}\nargs: {:?}\nstdout:\n{}\nstderr:\n{}",
            CLI_TIMEOUT.as_secs(),
            cwd.display(),
            args,
            stdout,
            stderr
        );
        emit_github_error(&message);
        panic!("{}", message);
    }

    let status = child.wait().expect("wait cli");

    Output {
        status,
        stdout: fs::read(stdout_file.path()).expect("read stdout"),
        stderr: fs::read(stderr_file.path()).expect("read stderr"),
    }
}

fn signal_process_group(pid: u32, signal: libc::c_int) {
    if pid == 0 || pid > i32::MAX as u32 {
        return;
    }
    unsafe {
        libc::kill(-(pid as i32), signal);
    }
}

fn wait_or_kill(child: &mut std::process::Child, timeout: Duration) -> std::process::ExitStatus {
    let started = Instant::now();
    let mut poll_delay = Duration::from_millis(1);
    loop {
        if let Some(status) = child.try_wait().expect("poll cli") {
            return status;
        }
        if started.elapsed() >= timeout {
            signal_process_group(child.id(), libc::SIGKILL);
            let _ = child.kill();
            return child.wait().expect("wait killed cli");
        }
        thread::sleep(poll_delay);
        poll_delay = (poll_delay * 2).min(Duration::from_millis(20));
    }
}

fn captured_output(status: std::process::ExitStatus, stdout: &Path, stderr: &Path) -> Output {
    Output {
        status,
        stdout: fs::read(stdout).expect("read stdout"),
        stderr: fs::read(stderr).expect("read stderr"),
    }
}

fn emit_github_error(message: &str) {
    if std::env::var_os("GITHUB_ACTIONS").is_none() {
        return;
    }
    let escaped = message
        .replace('%', "%25")
        .replace('\r', "%0D")
        .replace('\n', "%0A");
    eprintln!("::error title=hpc-compose CLI test timeout::{escaped}");
}

pub(crate) fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Environment variable that allows the browser-parity tests to be skipped
/// on a machine without Node.js; it takes effect when set to `1`.
pub(crate) const SKIP_NODE_TESTS_ENV: &str = "HPC_COMPOSE_SKIP_NODE_TESTS";

/// Runs `script` in Node.js for a browser-parity test: a test that runs the
/// JavaScript of the HTML report outside a browser and compares it with what
/// the CLI computes.
///
/// With Node.js installed the script runs and its finished process is
/// returned. Without it the check must not pass unnoticed, so the call
/// panics with a message that says Node.js is required and names
/// [`SKIP_NODE_TESTS_ENV`]. Only when that variable is set to `1` does the
/// call return `None` instead, after writing one line to stderr that names
/// the skipped test (`test_name`); the caller then returns without running
/// the check.
pub(crate) fn run_node_script(test_name: &str, script: &Path) -> Option<Output> {
    let skip_allowed = std::env::var(SKIP_NODE_TESTS_ENV).is_ok_and(|value| value == "1");
    // The stderr of the process itself, not `eprintln!`: the test harness
    // holds back what a passing test prints through the macro, and a check
    // that did not run has to stay visible.
    run_node_script_with(
        "node",
        skip_allowed,
        &mut std::io::stderr(),
        test_name,
        script,
    )
}

/// [`run_node_script`] with the name of the Node.js program, the skip
/// decision and the stream of the skip notice passed in, so that a test can
/// reach each of its three outcomes without changing `PATH` or the
/// environment of the test process.
pub(crate) fn run_node_script_with(
    node_program: &str,
    skip_allowed: bool,
    skip_notice: &mut dyn Write,
    test_name: &str,
    script: &Path,
) -> Option<Output> {
    match Command::new(node_program).arg(script).output() {
        Ok(output) => Some(output),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if !skip_allowed {
                panic!(
                    "Node.js is required for the browser-parity tests: {test_name} runs the \
                     JavaScript of the HTML report in `{node_program}`, which was not found on \
                     PATH. Install Node.js, or set {SKIP_NODE_TESTS_ENV}=1 to skip these tests \
                     on a machine without it."
                );
            }
            let _ = writeln!(
                skip_notice,
                "skipped {test_name}: Node.js (`{node_program}`) is not installed and \
                 {SKIP_NODE_TESTS_ENV}=1 is set, so this browser-parity check did not run"
            );
            None
        }
        Err(err) => panic!("{test_name}: failed to start `{node_program}`: {err}"),
    }
}

/// The text inside the `<script id="{id}" …>` element of a rendered report
/// page: the page script (`hpc-report-app`) or its data (`hpc-report-data`).
pub(crate) fn tag_body<'a>(html: &'a str, id: &str) -> &'a str {
    let open = format!("<script id=\"{id}\"");
    let after_open = &html[html.find(&open).unwrap_or_else(|| panic!("missing {open}"))..];
    let body = &after_open[after_open.find('>').expect("end of opening tag") + 1..];
    &body[..body.find("</script>").expect("closing tag")]
}

/// Runs `script` after the page script in Node.js and returns what it prints
/// as JSON. `None` means Node.js is not installed and the browser-parity
/// tests may be skipped (see [`run_node_script`], which has then named
/// `test_name` on stderr): the calling test returns without its check.
pub(crate) fn run_in_node(
    test_name: &str,
    dir: &Path,
    name: &str,
    app_js: &str,
    script: &str,
) -> Option<serde_json::Value> {
    let runner = dir.join(format!("{name}.cjs"));
    fs::write(&runner, format!("{app_js}\n{script}\n")).expect("write node script");
    let out = run_node_script(test_name, &runner)?;
    assert!(
        out.status.success(),
        "node failed for {name}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Some(
        serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|err| panic!("{name}: node printed no JSON ({err})")),
    )
}

/// Copies the directory tree `from` to `to`, creating `to`.
pub(crate) fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("create copy target");
    for entry in fs::read_dir(from).expect("read tree") {
        let entry = entry.expect("tree entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("entry type").is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).expect("copy file");
        }
    }
}

/// The files of one finished tracked job with a single service `app`, as
/// `hpc-compose` keeps them under `.hpc-compose/` of the project: the
/// submission record, `state.json`, the sampler output and, when given, the
/// host facts. [`write_tracked_job_files`] writes them.
pub(crate) struct TrackedJobFiles<'a> {
    pub(crate) job_id: &'a str,
    /// Submission and start of the job and of its service, in Unix seconds.
    pub(crate) started_at: u64,
    /// End of the job and of its service, in Unix seconds.
    pub(crate) finished_at: u64,
    /// Whether the job and its service completed; otherwise both failed.
    pub(crate) completed: bool,
    /// The effective configuration the record keeps.
    pub(crate) config_snapshot_yaml: &'a str,
    /// Contents of `metrics/gpu.jsonl`.
    pub(crate) gpu_jsonl: &'a str,
    /// Contents of `metrics/coverage.jsonl`.
    pub(crate) coverage_jsonl: &'a str,
    /// Contents of `metrics/meta.json`; none when the sampler recorded no
    /// metadata.
    pub(crate) sampler_meta: Option<serde_json::Value>,
    /// Contents of `host.json`; none when no host facts were recorded.
    pub(crate) host: Option<serde_json::Value>,
}

/// Writes `job` as a tracked job of the project at `proj` whose spec is
/// `compose`; the job becomes the project's latest job.
pub(crate) fn write_tracked_job_files(proj: &Path, compose: &Path, job: &TrackedJobFiles<'_>) {
    let job_id = job.job_id;
    let meta = proj.join(".hpc-compose");
    let job_dir = meta.join(job_id);
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(meta.join("jobs")).expect("jobs dir");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let record = serde_json::json!({
        "schema_version": 1,
        "backend": "slurm",
        "kind": "main",
        "job_id": job_id,
        "submitted_at": job.started_at,
        "compose_file": compose,
        "submit_dir": proj,
        "script_path": proj.join("job.sbatch"),
        "cache_dir": proj.join("cache"),
        "batch_log": meta.join("logs").join(format!("hpc-compose-{job_id}.out")),
        "service_logs": { "app": job_dir.join("logs/app.log") },
        "config_snapshot_yaml": job.config_snapshot_yaml
    });
    let record_text = serde_json::to_string_pretty(&record).unwrap();
    fs::write(
        meta.join("jobs").join(format!("{job_id}.json")),
        &record_text,
    )
    .expect("record");
    fs::write(meta.join("latest.json"), &record_text).expect("latest record");
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": job.finished_at,
        "backend": "slurm",
        "job_status": if job.completed { "completed" } else { "failed" },
        "lifecycle_stage": "finished",
        "job_started_at": job.started_at,
        "job_finished_at": job.finished_at,
        "services": [{
            "service_name": "app", "started_at": job.started_at, "finished_at": job.finished_at,
            "readiness_configured": false, "completed_successfully": job.completed,
            "last_exit_code": if job.completed { 0 } else { 1 }
        }]
    });
    fs::write(job_dir.join("state.json"), state.to_string()).expect("state.json");
    if let Some(sampler) = &job.sampler_meta {
        fs::write(metrics_dir.join("meta.json"), sampler.to_string()).expect("meta.json");
    }
    if let Some(host) = &job.host {
        fs::write(job_dir.join("host.json"), host.to_string()).expect("host.json");
    }
    fs::write(metrics_dir.join("gpu.jsonl"), job.gpu_jsonl).expect("gpu.jsonl");
    fs::write(metrics_dir.join("coverage.jsonl"), job.coverage_jsonl).expect("coverage.jsonl");
}

pub(crate) fn run_cli_with_stdin(cwd: &Path, args: &[&str], stdin: &str) -> Output {
    run_cli_inner(cwd, args, &[], Some(stdin))
}

pub(crate) fn stdout_text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

pub(crate) fn stderr_text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

/// Value of the first aligned `key:  value` line in human output, with the
/// alignment padding removed, so assertions do not depend on key widths.
pub(crate) fn kv_value(text: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}:");
    text.lines().find_map(|line| {
        line.trim_start()
            .strip_prefix(&prefix)
            .map(|value| value.trim().to_string())
    })
}

/// Human output lines with whitespace runs collapsed, so table rows can be
/// asserted independently of column widths.
pub(crate) fn normalized_lines(text: &str) -> Vec<String> {
    text.lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect()
}

/// Whether any whitespace-normalized line of `text` equals `expected`.
pub(crate) fn has_normalized_line(text: &str, expected: &str) -> bool {
    normalized_lines(text).iter().any(|line| line == expected)
}

/// Whether any whitespace-normalized line of `text` starts with `prefix`.
pub(crate) fn has_normalized_line_prefix(text: &str, prefix: &str) -> bool {
    normalized_lines(text)
        .iter()
        .any(|line| line.starts_with(prefix))
}

/// The submission headline printed by `up`/`run`, accepting either glyph set
/// (`✓` on UTF-8 terminals, `+` otherwise).
pub(crate) fn submitted_headline(text: &str, job_id: &str) -> bool {
    let headline = format!(" Job {job_id} submitted  (");
    text.lines().any(|line| {
        (line.starts_with('\u{2713}') || line.starts_with('+')) && line.contains(&headline)
    })
}

/// Asserts the text-mode submission contract: raw `sbatch` chatter on stderr,
/// one result headline for `job_id` on stdout.
pub(crate) fn assert_submitted(output: &Output, job_id: &str) {
    let stdout = stdout_text(output);
    let stderr = stderr_text(output);
    assert!(
        stderr.contains(&format!("Submitted batch job {job_id}")),
        "raw sbatch output belongs on stderr:\n{stderr}"
    );
    assert!(
        !stdout.contains("Submitted batch job"),
        "raw sbatch output must not reach stdout:\n{stdout}"
    );
    assert!(
        submitted_headline(&stdout, job_id),
        "missing submission headline for {job_id}:\n{stdout}"
    );
}

pub(crate) fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "command failed\nstdout:\n{}\nstderr:\n{}",
        stdout_text(output),
        stderr_text(output)
    );
}

pub(crate) fn assert_failure(output: &Output) {
    assert!(
        !output.status.success(),
        "command unexpectedly succeeded\nstdout:\n{}\nstderr:\n{}",
        stdout_text(output),
        stderr_text(output)
    );
}

fn script_body_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".body");
    PathBuf::from(os)
}

fn write_script_direct(path: &Path, body: &str) {
    let _ = fs::remove_file(script_body_path(path));
    fs::write(path, body).expect("write script");
    let mut perms = fs::metadata(path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

#[cfg(target_os = "macos")]
fn ensure_cached_trampoline(name: &str, content: &str) -> std::io::Result<PathBuf> {
    use std::sync::atomic::AtomicUsize;

    static TMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

    let dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
    let tramp = dir.join(name);
    if tramp.is_file() {
        return Ok(tramp);
    }
    fs::create_dir_all(&dir)?;
    let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));

    let tmp = dir.join(format!(
        ".{name}.{}.{}.tmp",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, Ordering::Relaxed),
    ));
    fs::write(&tmp, content)?;
    fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755))?;
    match fs::hard_link(&tmp, &tramp) {
        Ok(()) => {
            let _ = fs::remove_file(&tmp);
            Ok(tramp)
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(&tmp);
            Ok(tramp)
        }
        Err(_) => {
            fs::rename(&tmp, &tramp)?;
            Ok(tramp)
        }
    }
}

#[cfg(target_os = "macos")]
fn write_script_trampoline(path: &Path, body: &str) -> std::io::Result<bool> {
    let Some((tramp_name, tramp_content)) = (if body.starts_with("#!/bin/sh\n") {
        Some(("tramp-sh", "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n"))
    } else if body.starts_with("#!/bin/bash\n") {
        Some((
            "tramp-bin-bash",
            "#!/bin/sh\nexec /bin/bash \"$0.body\" \"$@\"\n",
        ))
    } else if body.starts_with("#!/usr/bin/env bash\n") {
        Some((
            "tramp-env-bash",
            "#!/bin/sh\nexec /usr/bin/env bash \"$0.body\" \"$@\"\n",
        ))
    } else {
        None
    }) else {
        return Ok(false);
    };

    let tramp = ensure_cached_trampoline(tramp_name, tramp_content)?;
    let body_path = script_body_path(path);
    fs::write(&body_path, body)?;
    fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644))?;

    let _ = fs::remove_file(path);
    let link_result = match fs::hard_link(&tramp, path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let tramp = ensure_cached_trampoline(tramp_name, tramp_content)?;
            fs::hard_link(&tramp, path)
        }
        Err(err) => Err(err),
    };
    match link_result {
        Ok(()) => Ok(true),
        Err(err) if err.raw_os_error() == Some(libc::EXDEV) => {
            std::os::unix::fs::symlink(&tramp, path)?;
            Ok(true)
        }
        Err(err) => {
            let _ = fs::remove_file(&body_path);
            Err(err)
        }
    }
}

/// Writes an executable test helper script.
///
/// On macOS, freshly created `0o755` scripts trigger synchronous `syspolicyd`
/// scanning on first execution. When `body` uses a standard shell shebang,
/// link a cached trampoline at `path` and store the non-executable body at
/// `<path>.body` so repeated test runs reuse the already-scanned inode.
pub(crate) fn write_script(path: &Path, body: &str) {
    #[cfg(target_os = "macos")]
    {
        if matches!(write_script_trampoline(path, body), Ok(true)) {
            return;
        }
    }
    write_script_direct(path, body);
}

/// Reads the script text written by [`write_script`], resolving the sidecar
/// `<path>.body` file when the macOS trampoline is in use.
pub(crate) fn read_script_body(path: &Path) -> String {
    let body_path = script_body_path(path);
    if body_path.is_file() {
        fs::read_to_string(&body_path).expect("read script body")
    } else {
        fs::read_to_string(path).expect("read script")
    }
}

pub(crate) fn test_bash_path() -> PathBuf {
    if let Some(path) = std::env::var_os("HPC_COMPOSE_TEST_BASH") {
        let path = PathBuf::from(path);
        if bash_supports_associative_arrays(&path) {
            return path;
        }
    }
    static DEFAULT_BASH: OnceLock<PathBuf> = OnceLock::new();
    DEFAULT_BASH
        .get_or_init(|| {
            for candidate in [
                PathBuf::from("/opt/homebrew/bin/bash"),
                PathBuf::from("/usr/local/bin/bash"),
                PathBuf::from("bash"),
                PathBuf::from("/bin/bash"),
            ] {
                if bash_supports_associative_arrays(&candidate) {
                    return candidate;
                }
            }
            PathBuf::from("bash")
        })
        .clone()
}

fn bash_supports_associative_arrays(path: &Path) -> bool {
    Command::new(path)
        .arg("-c")
        .arg("declare -A h=([x]=y); [[ ${h[x]} == y ]]")
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

pub(crate) fn shell_quote(value: &str) -> String {
    if value.is_empty() {
        return "''".to_string();
    }
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

pub(crate) fn write_fake_enroot(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("fake-enroot.sh");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
cmd="${1:-}"
shift || true
case "$cmd" in
  import)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output)
          output="$2"
          shift 2
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  create)
    name=""
    while (($#)); do
      case "$1" in
        -n|--name)
          name="$2"
          shift 2
          ;;
        -f|--force)
          shift
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$ENROOT_DATA_PATH/$name"
    ;;
  start)
    image=""
    declare -a mounts=()
    declare -a envs=()
    while (($#)); do
      case "$1" in
        --mount)
          mounts+=("$2")
          shift 2
          ;;
        --env)
          envs+=("$2")
          shift 2
          ;;
        --root|--rw)
          shift
          ;;
        --*)
          shift
          ;;
        *)
          image="$1"
          shift
          break
          ;;
      esac
    done
    if [[ "$image" != */* && "$image" != *.sqsh && "$image" != *.squashfs ]]; then
      exit 0
    fi
    declare -a cmd=("$@")
    for pair in "${envs[@]-}"; do
      [[ -z "$pair" ]] && continue
      key="${pair%%=*}"
      value="${pair#*=}"
      for mount in "${mounts[@]-}"; do
        [[ -z "$mount" ]] && continue
        host="${mount%%:*}"
        rest="${mount#*:}"
        container="${rest%%:*}"
        value="${value//$container/$host}"
      done
      export "$key=$value"
    done
    if [[ ${#cmd[@]} -eq 0 ]]; then
      exit 0
    fi
    for i in "${!cmd[@]}"; do
      value="${cmd[$i]}"
      for mount in "${mounts[@]-}"; do
        [[ -z "$mount" ]] && continue
        host="${mount%%:*}"
        rest="${mount#*:}"
        container="${rest%%:*}"
        value="${value//$container/$host}"
      done
      cmd[$i]="$value"
    done
    if [[ ${#cmd[@]} -ge 3 && "${cmd[0]}" == "/bin/sh" && "${cmd[1]}" == "-lc" ]]; then
      script="${cmd[2]}"
      for mount in "${mounts[@]-}"; do
        [[ -z "$mount" ]] && continue
        host="${mount%%:*}"
        rest="${mount#*:}"
        container="${rest%%:*}"
        script="${script//$container/$host}"
      done
      declare -a args=("${cmd[@]:3}")
      if [[ ${#args[@]} -eq 0 ]]; then
        exec /bin/sh -lc "$script"
      fi
      exec /bin/sh -lc "$script" "${args[@]}"
    fi
    exec "${cmd[@]}"
    ;;
  export)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output)
          output="$2"
          shift 2
          ;;
        -f|--force)
          shift
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  remove)
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
"#,
    );
    path
}

pub(crate) fn write_fake_srun(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
exit 0
"#,
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn write_fake_srun_failure_policy(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
job_name=""
for arg in "$@"; do
  case "$arg" in
    --job-name=*)
      job_name="${arg#--job-name=}"
      break
      ;;
  esac
done
state_root="${SLURM_SUBMIT_DIR:-$PWD}/.hpc-compose/fake-srun"
mkdir -p "$state_root"
key="$(printf '%s' "$job_name" | tr -c 'A-Za-z0-9._-' '_')"
count_file="$state_root/${key}.count"
plan_file="$state_root/${key}.plan"
count=0
if [[ -f "$count_file" ]]; then
  count="$(cat "$count_file")"
fi
count=$((count + 1))
echo "$count" > "$count_file"
if [[ -f "$plan_file" ]]; then
  line="$(sed -n "${count}p" "$plan_file")"
  if [[ -z "$line" ]]; then
    line="$(tail -n 1 "$plan_file")"
  fi
  if [[ -n "$line" ]]; then
    read -r exit_code sleep_seconds <<< "$line"
    sleep_seconds="${sleep_seconds:-0}"
    if (( sleep_seconds > 0 )); then
      sleep "$sleep_seconds"
    fi
    exit "$exit_code"
  fi
fi
case "$job_name" in
  hpc-compose:app)
    if (( count == 1 )); then
      exit 41
    fi
    exit 0
    ;;
  hpc-compose:sidecar)
    exit 42
    ;;
  hpc-compose:flaky)
    exit 43
    ;;
  *)
    exit 0
    ;;
esac
"#,
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn fake_srun_key(job_name: &str) -> String {
    job_name
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

pub(crate) fn write_fake_srun_failure_policy_plan(
    tmpdir: &Path,
    job_name: &str,
    attempts: &[(i32, u64)],
) -> PathBuf {
    let path = write_fake_srun_failure_policy(tmpdir);
    let state_root = tmpdir.join(".hpc-compose/fake-srun");
    fs::create_dir_all(&state_root).expect("create fake srun state");
    let key = fake_srun_key(job_name);
    let plan = attempts
        .iter()
        .map(|(exit_code, sleep_seconds)| format!("{exit_code} {sleep_seconds}"))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(state_root.join(format!("{key}.plan")), format!("{plan}\n")).expect("write plan");
    path
}

pub(crate) fn write_fake_srun_failure(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
exit 17
"#,
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn write_fake_srun_capture(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
if [[ "${{1:-}}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
output_path=""
for arg in "$@"; do
  case "$arg" in
    --output=*)
      output_path="${{arg#--output=}}"
      ;;
  esac
done
printf 'args:%s\n' "$*" >> '{}'
printf 'env:%s|%s|%s|%s\n' "${{HPC_COMPOSE_PRIMARY_NODE:-}}" "${{HPC_COMPOSE_NODE_COUNT:-}}" "${{HPC_COMPOSE_NODELIST:-}}" "${{HPC_COMPOSE_NODELIST_FILE:-}}" >> '{}'
printf 'service_env:%s|%s|%s|%s\n' "${{HPC_COMPOSE_SERVICE_PRIMARY_NODE:-}}" "${{HPC_COMPOSE_SERVICE_NODE_COUNT:-}}" "${{HPC_COMPOSE_SERVICE_NODELIST:-}}" "${{HPC_COMPOSE_SERVICE_NODELIST_FILE:-}}" >> '{}'
printf 'dist_env:%s|%s|%s|%s|%s\n' "${{HPC_COMPOSE_DIST_MASTER_ADDR:-}}" "${{HPC_COMPOSE_DIST_MASTER_PORT:-}}" "${{HPC_COMPOSE_DIST_NNODES:-}}" "${{HPC_COMPOSE_DIST_NPROC_PER_NODE:-}}" "${{HPC_COMPOSE_DIST_WORLD_SIZE:-}}" >> '{}'
printf 'mpi_env:%s|%s\n' "${{HPC_COMPOSE_MPI_HOSTFILE:-}}" "${{HPC_COMPOSE_MPI_TYPE:-}}" >> '{}'
if [[ -n "$output_path" ]]; then
  mkdir -p "$(dirname "$output_path")"
  printf 'ready\n' >> "$output_path"
fi
if [[ "$*" == *"--job-name=hpc-compose:bootstrap"* ]]; then
  sleep 2
fi
exit 0
"#,
            log_path.display(),
            log_path.display(),
            log_path.display(),
            log_path.display(),
            log_path.display()
        ),
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn write_fake_scontrol(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("scontrol");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "show" && "${2:-}" == "hostnames" ]]; then
  if [[ $# -ge 3 ]]; then
    raw="${3//,/ }"
    for host in $raw; do
      printf '%s\n' "$host"
    done
  fi
  exit 0
fi
echo "unsupported scontrol invocation" >&2
exit 1
"#,
    );
    path
}

/// Fake `salloc` that records its full argv (one line per invocation) to
/// `log_path`, then emulates `salloc [opts] command...`: it shifts past the
/// leading `--flag[=value]` options the CLI passes, exports a synthetic
/// `SLURM_JOB_ID` (plus nodelist / node count / submit dir so the allocation
/// bootstrap script can populate `HPC_COMPOSE_*`), and `exec`s the remaining
/// command so the inner program actually runs under the allocation.
///
/// When `exit_override` is `Some(code)` the fake records its argv and then
/// exits with `code` *without* running the inner command, simulating salloc
/// itself failing so callers can assert exit-code propagation. The paired
/// `scontrol` fake is written alongside because the bootstrap resolves node
/// names through it.
pub(crate) fn write_fake_salloc(
    tmpdir: &Path,
    log_path: &Path,
    exit_override: Option<i32>,
) -> PathBuf {
    let path = tmpdir.join("salloc");
    let exit_line = match exit_override {
        Some(code) => format!("exit {code}\n"),
        None => String::new(),
    };
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{log}'
{exit_line}while [[ $# -gt 0 && "$1" == --* ]]; do
  shift
done
export SLURM_JOB_ID=4242
export SLURM_JOB_NODELIST='node01'
export SLURM_JOB_NUM_NODES=1
export SLURM_SUBMIT_DIR="$PWD"
exec "$@"
"#,
            log = log_path.display(),
            exit_line = exit_line,
        ),
    );
    write_fake_scontrol(tmpdir);
    path
}

/// Writes the metrics a job-local sampler leaves for one RTX 4090 sampled
/// every five seconds for two minutes from `started_at`: idle at 60 W for the
/// first `idle_seconds`, then at `busy_util_pct` and 300 W.
///
/// `started_at` must fall on 2023-11-14 (UTC), the date the sample timestamps
/// are written with.
pub(crate) fn write_gpu_sampler_output(
    job_dir: &Path,
    started_at: u64,
    idle_seconds: u64,
    busy_util_pct: u32,
) {
    const SECONDS_PER_DAY: u64 = 86_400;
    assert_eq!(
        started_at / SECONDS_PER_DAY,
        19_675,
        "started_at must fall on 2023-11-14 UTC"
    );
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let coverage = serde_json::json!({
        "scope": "allocation",
        "expected_nodes": 1,
        "observed_nodes": 1,
        "degraded": false,
        "notes": []
    });
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [
                {"name": "gpu", "enabled": true, "available": true, "coverage": coverage}
            ]
        })
        .to_string(),
    )
    .expect("meta.json");
    let mut gpu_lines = String::new();
    let mut coverage_lines = String::new();
    for offset in (0..=120_u64).step_by(5) {
        let ts = started_at + offset;
        let clock = ts % SECONDS_PER_DAY;
        let at = format!(
            "2023-11-14T{:02}:{:02}:{:02}Z",
            clock / 3600,
            clock % 3600 / 60,
            clock % 60
        );
        let (util, power) = if offset < idle_seconds {
            (0, 60.0)
        } else {
            (busy_util_pct, 300.0)
        };
        gpu_lines.push_str(&format!(
            "{{\"sampled_at\":\"{at}\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"gpu-01\",\"name\":\"NVIDIA RTX 4090\",\"utilization_gpu\":\"{util}\",\"utilization_memory\":\"40\",\"memory_used_mib\":\"12000\",\"memory_total_mib\":\"24564\",\"temperature_c\":\"55\",\"power_draw_w\":\"{power:.1}\",\"power_limit_w\":\"450.0\"}}\n"
        ));
        coverage_lines.push_str(&format!(
            "{{\"sampled_at\":\"{at}\",\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
        ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");
    fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).expect("coverage.jsonl");
}

pub(crate) fn write_fake_sbatch(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
echo "Submitted batch job 12345"
"#,
    );
    path
}

pub(crate) fn write_fake_sbatch_with_log(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-log");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
echo "Submitted batch job 12345"
"#,
            log_path.display()
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-run-script");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path" >/dev/null 2>&1
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_parsable_runs_script(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-parsable-run-script");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --parsable)
      shift
      ;;
    --*)
      shift
      ;;
    *)
      script_path="$1"
      shift
      ;;
  esac
done
if [[ -z "$script_path" ]]; then
  echo "missing script path" >&2
  exit 2
fi
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path" >/dev/null 2>&1 &
echo "12345;test-cluster"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script_with_job_output(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-run-script-with-output");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path"
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script_ignoring_job_exit(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-run-script-ignore-exit");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path" >/dev/null 2>&1 || true
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script_with_nodelist(
    tmpdir: &Path,
    file_name: &str,
    job_nodelist: &str,
) -> PathBuf {
    let path = tmpdir.join(file_name);
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST='{}'
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path"
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            job_nodelist,
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_module(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let path = tmpdir.join("module");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
"#,
            log_path.display()
        ),
    );
    path
}

pub(crate) fn write_fake_scancel(tmpdir: &Path, log_path: &Path, success: bool) -> PathBuf {
    let path = tmpdir.join(if success { "scancel" } else { "scancel-fail" });
    let body = if success {
        format!(
            "#!/bin/bash\nset -euo pipefail\necho \"$@\" >> '{}'\n",
            log_path.display()
        )
    } else {
        format!(
            "#!/bin/bash\nset -euo pipefail\necho \"$@\" >> '{}'\necho 'permission denied' >&2\nexit 17\n",
            log_path.display()
        )
    };
    write_script(&path, &body);
    path
}

pub(crate) fn write_fake_squeue(tmpdir: &Path, state_file: &Path) -> PathBuf {
    let path = tmpdir.join("squeue");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
content="$(cat '{}' 2>/dev/null || true)"
format_string=""
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "-o" || "$prev" == "--format" ]]; then
    format_string="$arg"
  fi
  if [[ "$prev" == "-j" || "$prev" == "--jobs" ]]; then
    job="$arg"
  fi
  case "$arg" in
    --format=*)
      format_string="${{arg#--format=}}"
      ;;
  esac
  prev="$arg"
done
state=""
reason="N/A"
start="N/A"
case "$content" in
  ""|NONE)
    exit 0
    ;;
  *"STATE="*)
    while IFS= read -r line; do
      case "$line" in
        STATE=*)
          state="${{line#STATE=}}"
          ;;
        REASON=*)
          reason="${{line#REASON=}}"
          ;;
        START=*)
          start="${{line#START=}}"
          ;;
      esac
    done <<< "$content"
    ;;
  *)
    while IFS= read -r line; do
      if [[ -n "$line" && "$line" != "NONE" ]]; then
        state="$line"
        break
      fi
    done <<< "$content"
    ;;
esac
if [[ -z "$state" || "$state" == "NONE" ]]; then
  exit 0
fi
case "$format_string" in
  *"%i|%T|%r|%S"*)
    # Batched probe: one row per requested id, keyed by job id.
    IFS=',' read -ra ids <<< "$job"
    for id in "${{ids[@]}}"; do
      printf '%s|%s|%s|%s\n' "$id" "$state" "${{reason:-N/A}}" "${{start:-N/A}}"
    done
    ;;
  *"%T|%r|%S"*)
    printf '%s|%s|%s\n' "$state" "${{reason:-N/A}}" "${{start:-N/A}}"
    ;;
  *)
    printf '%s\n' "$state"
    ;;
esac
"#,
            state_file.display()
        ),
    );
    path
}

pub(crate) fn write_fake_squeue_with_argv_log(
    tmpdir: &Path,
    state_file: &Path,
    log_path: &Path,
) -> PathBuf {
    let path = tmpdir.join("squeue-log");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
exec '{}' "$@"
"#,
            log_path.display(),
            write_fake_squeue(tmpdir, state_file).display()
        ),
    );
    path
}

/// Fake `ssh` that records its full argv (one line per invocation) to `log_path`
/// and, for each invocation, emits canned stdout / exit codes driven by a simple
/// response-rule directory (`rules_dir`).
///
/// Each regular file in `rules_dir` is one rule (processed in filename order,
/// first match wins):
///   line 1: a substring to match against the delegated remote command (the last
///           ssh argument, e.g. the `mkdir -p ...`, probe, or `... up -f ...`
///           command),
///   line 2: the exit code to return on a match,
///   line 3+: the stdout to print on a match.
/// With no matching rule the fake is permissive: it records the argv and exits 0.
pub(crate) fn write_fake_ssh(tmpdir: &Path, log_path: &Path, rules_dir: &Path) -> PathBuf {
    fs::create_dir_all(rules_dir).expect("ssh rules dir");
    let path = tmpdir.join("ssh");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
# Permissive-but-recording fake ssh: log argv, then consult response rules.
printf '%s\n' "$*" >> '{log}'
remote_cmd="${{@: -1}}"
rules_dir='{rules}'
if [ -d "$rules_dir" ]; then
  for rule in "$rules_dir"/*; do
    [ -f "$rule" ] || continue
    pattern="$(sed -n '1p' "$rule")"
    code="$(sed -n '2p' "$rule")"
    case "$remote_cmd" in
      *"$pattern"*)
        sed -n '3,$p' "$rule"
        exit "${{code:-0}}"
        ;;
    esac
  done
fi
exit 0
"#,
            log = log_path.display(),
            rules = rules_dir.display(),
        ),
    );
    path
}

/// Writes one [`write_fake_ssh`] response rule: match `pattern` (a substring of
/// the delegated remote command), print `stdout`, and exit with `exit_code`.
/// `name` sets the filename, which controls match precedence (filename order).
pub(crate) fn write_ssh_rule(
    rules_dir: &Path,
    name: &str,
    pattern: &str,
    exit_code: i32,
    stdout: &str,
) {
    fs::create_dir_all(rules_dir).expect("ssh rules dir");
    fs::write(
        rules_dir.join(name),
        format!("{pattern}\n{exit_code}\n{stdout}"),
    )
    .expect("write ssh rule");
}

/// Fake `rsync` that records its full argv (one line per invocation) to
/// `log_path` and simulates a successful sync (exit 0). When the destination
/// argument is a local path (no `host:` prefix) it is created so downstream
/// steps see a populated tree.
pub(crate) fn write_fake_rsync(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let path = tmpdir.join("rsync");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$*" >> '{log}'
dest="${{@: -1}}"
case "$dest" in
  *:*) : ;;            # remote destination: nothing to create locally
  *) mkdir -p "$dest" ;;
esac
exit 0
"#,
            log = log_path.display(),
        ),
    );
    path
}

pub(crate) fn write_fake_sacct(tmpdir: &Path, state_file: &Path) -> PathBuf {
    let path = tmpdir.join("sacct");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
content="$(cat '{}' 2>/dev/null || true)"
format_string=""
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "--format" ]]; then
    format_string="$arg"
  fi
  if [[ "$prev" == "-j" || "$prev" == "--jobs" ]]; then
    job="$arg"
  fi
  case "$arg" in
    --format=*)
      format_string="${{arg#--format=}}"
      ;;
  esac
  prev="$arg"
done
state=""
reason="None"
eligible="Unknown"
start="Unknown"
case "$content" in
  ""|NONE)
    exit 0
    ;;
  *"STATE="*)
    while IFS= read -r line; do
      case "$line" in
        STATE=*)
          state="${{line#STATE=}}"
          ;;
        REASON=*)
          reason="${{line#REASON=}}"
          ;;
        ELIGIBLE=*)
          eligible="${{line#ELIGIBLE=}}"
          ;;
        START=*)
          start="${{line#START=}}"
          ;;
      esac
    done <<< "$content"
    ;;
  *)
    while IFS= read -r line; do
      if [[ -n "$line" && "$line" != "NONE" ]]; then
        state="$line"
        break
      fi
    done <<< "$content"
    ;;
esac
if [[ -z "$state" || "$state" == "NONE" ]]; then
  exit 0
fi
case "$format_string" in
  *"JobID,State,Eligible,Start,Reason"*)
    # Batched probe: one row per requested id, keyed by job id.
    IFS=',' read -ra ids <<< "$job"
    for id in "${{ids[@]}}"; do
      printf '%s|%s|%s|%s|%s\n' \
        "$id" \
        "$state" \
        "${{eligible:-Unknown}}" \
        "${{start:-Unknown}}" \
        "${{reason:-None}}"
    done
    ;;
  *"State,Eligible,Start,Reason"*)
    printf '%s|%s|%s|%s\n' \
      "$state" \
      "${{eligible:-Unknown}}" \
      "${{start:-Unknown}}" \
      "${{reason:-None}}"
    ;;
  *)
    printf '%s\n' "$state"
    ;;
esac
"#,
            state_file.display()
        ),
    );
    path
}

pub(crate) fn write_fake_sacct_with_argv_log(
    tmpdir: &Path,
    state_file: &Path,
    log_path: &Path,
) -> PathBuf {
    let path = tmpdir.join("sacct-log");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
exec '{}' "$@"
"#,
            log_path.display(),
            write_fake_sacct(tmpdir, state_file).display()
        ),
    );
    path
}

pub(crate) fn write_fake_sacct_accounting(
    tmpdir: &Path,
    state_file: &Path,
    accounting_file: &Path,
) -> PathBuf {
    let path = tmpdir.join("sacct-accounting");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
format_string=""
for arg in "$@"; do
  case "$arg" in
    --format=*)
      format_string="${{arg#--format=}}"
      ;;
  esac
done
if [[ "$format_string" == *"JobIDRaw,JobName,State"* ]]; then
  cat '{}' 2>/dev/null || true
  exit 0
fi
exec '{}' "$@"
"#,
            accounting_file.display(),
            write_fake_sacct(tmpdir, state_file).display()
        ),
    );
    path
}

pub(crate) fn write_fake_sacct_failure(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sacct-fail");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
echo "accounting database unavailable" >&2
exit 42
"#,
    );
    path
}

pub(crate) fn write_fake_sstat(tmpdir: &Path, output_file: &Path) -> PathBuf {
    let path = tmpdir.join("sstat");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
cat '{}' 2>/dev/null || true
"#,
            output_file.display()
        ),
    );
    path
}

pub(crate) fn write_fake_sstat_failure(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sstat-fail");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
echo "job accounting unavailable" >&2
exit 23
"#,
    );
    path
}

pub(crate) fn write_fake_nvidia_smi(
    tmpdir: &Path,
    gpu_output_file: &Path,
    process_output_file: &Path,
) -> PathBuf {
    let path = tmpdir.join("nvidia-smi");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
case "$*" in
  *"--query-gpu="*)
    cat '{}'
    ;;
  *"--query-compute-apps="*)
    cat '{}'
    ;;
  *)
    echo "unsupported query" >&2
    exit 1
    ;;
esac
"#,
            gpu_output_file.display(),
            process_output_file.display()
        ),
    );
    path
}

pub(crate) fn write_fake_watch_sbatch(
    tmpdir: &Path,
    job_id: &str,
    squeue_state: &Path,
    sacct_state: &Path,
    terminal_state: &str,
    final_log_line: &str,
    include_sacct_gap: bool,
) -> PathBuf {
    let gap_delay = if include_sacct_gap { "0.06" } else { "0" };
    write_fake_watch_sbatch_with_delays(
        tmpdir,
        job_id,
        squeue_state,
        sacct_state,
        terminal_state,
        final_log_line,
        "0.06",
        "0.06",
        gap_delay,
    )
}

#[allow(clippy::too_many_arguments)]
fn write_fake_watch_sbatch_with_delays(
    tmpdir: &Path,
    job_id: &str,
    squeue_state: &Path,
    sacct_state: &Path,
    terminal_state: &str,
    final_log_line: &str,
    pending_delay: &str,
    running_delay: &str,
    gap_delay: &str,
) -> PathBuf {
    let path = tmpdir.join(format!("sbatch-{}-{job_id}", terminal_state.to_lowercase()));
    let log_dir = tmpdir.join(format!(".hpc-compose/{job_id}/logs"));
    let service_log = log_dir.join(log_file_name_for_service("app"));
    write_script(
        &path,
        &format!(
            r#"#!/bin/sh
set -eu
mkdir -p '{}'
printf 'PENDING\n' > '{}'
rm -f '{}'
(
  sleep {}
  printf 'RUNNING\n' > '{}'
  printf 'booting\n' > '{}'
  sleep {}
  printf '{}\n' >> '{}'
  printf 'NONE\n' > '{}'
  sleep {}
  printf '{}\n' > '{}'
) >/dev/null 2>&1 &
echo "Submitted batch job {job_id}"
"#,
            log_dir.display(),
            squeue_state.display(),
            sacct_state.display(),
            pending_delay,
            squeue_state.display(),
            service_log.display(),
            running_delay,
            final_log_line,
            service_log.display(),
            squeue_state.display(),
            gap_delay,
            terminal_state,
            sacct_state.display()
        ),
    );
    path
}

pub(crate) fn write_fake_sif_runtime(tmpdir: &Path, name: &str, log_path: &Path) -> PathBuf {
    let path = tmpdir.join(name);
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
cmd="${{1:-}}"
shift || true
case "$cmd" in
  build)
    sandbox=0
    positional=()
    for arg in "$@"; do
      case "$arg" in
        --sandbox)
          sandbox=1
          ;;
        --force|--fakeroot)
          ;;
        --*)
          ;;
        *)
          positional+=("$arg")
          ;;
      esac
    done
    output="${{positional[0]:-}}"
    if [[ -z "$output" ]]; then
      echo "missing build output" >&2
      exit 2
    fi
    if [[ "$sandbox" == "1" ]]; then
      mkdir -p "$output"
    else
      mkdir -p "$(dirname "$output")"
      touch "$output"
    fi
    ;;
  exec|run)
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
"#,
            log_path.display()
        ),
    );
    path
}

pub(crate) fn write_compose(tmpdir: &Path, name: &str, body: &str) -> PathBuf {
    let path = tmpdir.join(name);
    fs::write(&path, body).expect("write compose");
    path
}

pub(crate) fn runtime_plan(path: &Path) -> RuntimePlan {
    let spec = ComposeSpec::load(path).expect("load spec");
    let plan = build_plan(path, spec).expect("build plan");
    build_runtime_plan(&plan)
}

pub(crate) fn safe_cache_dir() -> tempfile::TempDir {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&root).expect("cache root");
    tempfile::Builder::new()
        .prefix("case-")
        .tempdir_in(root)
        .expect("cache tempdir")
}

pub(crate) fn write_prepare_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    write_compose(
        tmpdir,
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - -m
      - main
    prepare:
      commands:
        - pip install --no-cache-dir click
"#,
            cache_dir.display()
        ),
    )
}

pub(crate) fn write_example_compose(
    tmpdir: &Path,
    example_name: &str,
    cache_dir: &Path,
) -> PathBuf {
    let source = repo_root().join("examples").join(example_name);
    let body = fs::read_to_string(&source).expect("read example");
    if body.contains("${CACHE_DIR") {
        fs::write(
            tmpdir.join(".env"),
            format!("CACHE_DIR={}\n", cache_dir.display()),
        )
        .expect("write example .env");
    }
    let rewritten = body
        .replace(
            "/shared/$USER/hpc-compose-cache",
            &cache_dir.display().to_string(),
        )
        .replace(
            "/cluster/shared/hpc-compose-cache",
            &cache_dir.display().to_string(),
        );
    write_compose(tmpdir, example_name, &rewritten)
}

pub(crate) fn write_metrics_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    write_compose(
        tmpdir,
        "compose-metrics.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  metrics:
    interval: 60s
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - main.py
"#,
            cache_dir.display()
        ),
    )
}

pub(crate) fn write_artifacts_compose_with_paths(
    tmpdir: &Path,
    cache_dir: &Path,
    collect_policy: &str,
    paths: &[&str],
) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    let paths_yaml = paths
        .iter()
        .map(|path| format!("      - {path}"))
        .collect::<Vec<_>>()
        .join("\n");
    write_compose(
        tmpdir,
        &format!("compose-artifacts-{collect_policy}.yaml"),
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  metrics:
    interval: 1s
  artifacts:
    collect: {}
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
{}
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - main.py
"#,
            cache_dir.display(),
            collect_policy,
            paths_yaml
        ),
    )
}

pub(crate) fn write_artifacts_compose(
    tmpdir: &Path,
    cache_dir: &Path,
    collect_policy: &str,
) -> PathBuf {
    write_artifacts_compose_with_paths(
        tmpdir,
        cache_dir,
        collect_policy,
        &[
            "/hpc-compose/job/metrics/**",
            "/hpc-compose/job/missing/*.txt",
        ],
    )
}

pub(crate) fn write_mount_prepare_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::create_dir_all(tmpdir.join("deps")).expect("deps dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    write_compose(
        tmpdir,
        "compose-mount.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - -m
      - main
    prepare:
      commands:
        - pip install --no-cache-dir click
      mounts:
        - ./deps:/deps
"#,
            cache_dir.display()
        ),
    )
}

pub(crate) fn write_env_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(
        tmpdir.join(".env"),
        "SECRET_TOKEN=super-secret\nMESSAGE=hi-from-dotenv\n",
    )
    .expect("dotenv");
    write_compose(
        tmpdir,
        "compose-env.yaml",
        &format!(
            r#"
name: env-demo
slurm:
  job_name: env-demo
  time: "00:10:00"
  cache_dir: {}
services:
  app:
    image: python:3.11-slim
    volumes:
      - ./app:/workspace
    environment:
      SECRET_TOKEN: $SECRET_TOKEN
    command:
      - python
      - -c
      - print("${{MESSAGE}}")
"#,
            cache_dir.display()
        ),
    )
}

/// Scripted `sbatch` outcome for [`FakeSlurmCluster`].
#[derive(Debug, Clone)]
pub(crate) enum FakeSbatchResponse {
    /// Acknowledge submission and return `job_id`.
    Accept { job_id: String },
    /// Reject submission with `exit_code` and `stderr` (e.g. invalid account/partition).
    Reject { exit_code: i32, stderr: String },
}

/// One scripted `squeue` poll response for a single job id in [`FakeSlurmCluster`].
#[derive(Debug, Clone)]
pub(crate) struct FakeSqueueStep {
    /// Slurm state token (e.g. `"RUNNING"`, `"SUSPENDED"`, `"PREEMPTED"`), or
    /// `None` when the job is no longer listed in `squeue`.
    pub(crate) state: Option<String>,
    pub(crate) reason: String,
    pub(crate) start: String,
    pub(crate) exit_code: i32,
    pub(crate) stderr: Option<String>,
}

impl FakeSqueueStep {
    pub(crate) fn state(state: impl Into<String>) -> Self {
        Self {
            state: Some(state.into()),
            reason: "None".to_string(),
            start: "2026-12-20T12:00:00".to_string(),
            exit_code: 0,
            stderr: None,
        }
    }

    pub(crate) fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = reason.into();
        self
    }

    pub(crate) fn absent() -> Self {
        Self {
            state: None,
            reason: "None".to_string(),
            start: "N/A".to_string(),
            exit_code: 0,
            stderr: None,
        }
    }

    pub(crate) fn error(exit_code: i32, stderr: impl Into<String>) -> Self {
        Self {
            state: None,
            reason: "None".to_string(),
            start: "N/A".to_string(),
            exit_code,
            stderr: Some(stderr.into()),
        }
    }
}

/// One scripted `sacct` poll response for a single job id in [`FakeSlurmCluster`].
#[derive(Debug, Clone)]
pub(crate) struct FakeSacctStep {
    /// Slurm state token (e.g. `"COMPLETED"`, `"CANCELLED by 1000"`), or `None`
    /// when accounting has no row yet.
    pub(crate) state: Option<String>,
    pub(crate) eligible: String,
    pub(crate) start: String,
    pub(crate) reason: String,
    pub(crate) accounting_rows: Option<String>,
    pub(crate) exit_code: i32,
    pub(crate) stderr: Option<String>,
}

impl FakeSacctStep {
    pub(crate) fn state(state: impl Into<String>) -> Self {
        Self {
            state: Some(state.into()),
            eligible: "2026-12-20T11:59:55".to_string(),
            start: "2026-12-20T12:00:00".to_string(),
            reason: "None".to_string(),
            accounting_rows: None,
            exit_code: 0,
            stderr: None,
        }
    }

    pub(crate) fn empty() -> Self {
        Self {
            state: None,
            eligible: "Unknown".to_string(),
            start: "Unknown".to_string(),
            reason: "None".to_string(),
            accounting_rows: None,
            exit_code: 0,
            stderr: None,
        }
    }

    pub(crate) fn error(exit_code: i32, stderr: impl Into<String>) -> Self {
        Self {
            state: None,
            eligible: "Unknown".to_string(),
            start: "Unknown".to_string(),
            reason: "None".to_string(),
            accounting_rows: None,
            exit_code,
            stderr: Some(stderr.into()),
        }
    }
}

/// Builder for a scripted [`FakeSlurmCluster`] (`TST-08`).
pub(crate) struct FakeSlurmClusterBuilder {
    root: PathBuf,
    sbatch: Vec<FakeSbatchResponse>,
    squeue: std::collections::BTreeMap<String, Vec<FakeSqueueStep>>,
    sacct: std::collections::BTreeMap<String, Vec<FakeSacctStep>>,
    scancel_failure: Option<(i32, String)>,
}

impl FakeSlurmClusterBuilder {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            sbatch: Vec::new(),
            squeue: std::collections::BTreeMap::new(),
            sacct: std::collections::BTreeMap::new(),
            scancel_failure: None,
        }
    }

    pub(crate) fn sbatch_accept(mut self, job_id: impl Into<String>) -> Self {
        self.sbatch.push(FakeSbatchResponse::Accept {
            job_id: job_id.into(),
        });
        self
    }

    pub(crate) fn sbatch_reject(mut self, exit_code: i32, stderr: impl Into<String>) -> Self {
        self.sbatch.push(FakeSbatchResponse::Reject {
            exit_code,
            stderr: stderr.into(),
        });
        self
    }

    pub(crate) fn job_squeue_timeline(
        mut self,
        job_id: impl Into<String>,
        steps: Vec<FakeSqueueStep>,
    ) -> Self {
        self.squeue.insert(job_id.into(), steps);
        self
    }

    pub(crate) fn job_sacct_timeline(
        mut self,
        job_id: impl Into<String>,
        steps: Vec<FakeSacctStep>,
    ) -> Self {
        self.sacct.insert(job_id.into(), steps);
        self
    }

    pub(crate) fn scancel_fail(mut self, exit_code: i32, stderr: impl Into<String>) -> Self {
        self.scancel_failure = Some((exit_code, stderr.into()));
        self
    }

    pub(crate) fn build(self) -> FakeSlurmCluster {
        let cluster_dir = self.root.join("fake-slurm-cluster");
        let bin_dir = cluster_dir.join("bin");
        fs::create_dir_all(&bin_dir).expect("create fake slurm bin dir");

        let sbatch_json: Vec<serde_json::Value> = if self.sbatch.is_empty() {
            vec![serde_json::json!({"kind": "accept", "job_id": "12345"})]
        } else {
            self.sbatch
                .iter()
                .map(|resp| match resp {
                    FakeSbatchResponse::Accept { job_id } => {
                        serde_json::json!({"kind": "accept", "job_id": job_id})
                    }
                    FakeSbatchResponse::Reject { exit_code, stderr } => serde_json::json!({
                        "kind": "reject",
                        "exit_code": exit_code,
                        "stderr": stderr,
                    }),
                })
                .collect()
        };

        let squeue_json: serde_json::Map<String, serde_json::Value> = self
            .squeue
            .into_iter()
            .map(|(job_id, steps)| {
                let items: Vec<serde_json::Value> = steps
                    .into_iter()
                    .map(|step| {
                        serde_json::json!({
                            "state": step.state,
                            "reason": step.reason,
                            "start": step.start,
                            "exit_code": step.exit_code,
                            "stderr": step.stderr,
                        })
                    })
                    .collect();
                (job_id, serde_json::Value::Array(items))
            })
            .collect();

        let sacct_json: serde_json::Map<String, serde_json::Value> = self
            .sacct
            .into_iter()
            .map(|(job_id, steps)| {
                let items: Vec<serde_json::Value> = steps
                    .into_iter()
                    .map(|step| {
                        serde_json::json!({
                            "state": step.state,
                            "eligible": step.eligible,
                            "start": step.start,
                            "reason": step.reason,
                            "accounting_rows": step.accounting_rows,
                            "exit_code": step.exit_code,
                            "stderr": step.stderr,
                        })
                    })
                    .collect();
                (job_id, serde_json::Value::Array(items))
            })
            .collect();

        let scancel_json = self.scancel_failure.map(
            |(exit_code, stderr)| serde_json::json!({"exit_code": exit_code, "stderr": stderr}),
        );

        let scenario = serde_json::json!({
            "sbatch": sbatch_json,
            "squeue": squeue_json,
            "sacct": sacct_json,
            "scancel_failure": scancel_json,
        });
        let scenario_path = cluster_dir.join("scenario.json");
        fs::write(
            &scenario_path,
            serde_json::to_string_pretty(&scenario).expect("serialize scenario"),
        )
        .expect("write scenario");

        let state_path = cluster_dir.join("state.json");
        fs::write(
            &state_path,
            r#"{"sbatch_idx":0,"squeue_idx":{},"sacct_idx":{}}"#,
        )
        .expect("write state");

        let argv_log_path = cluster_dir.join("argv.jsonl");
        let lock_path = cluster_dir.join("state.lock");
        let driver_path = cluster_dir.join("driver.py");

        write_script(
            &driver_path,
            r#"#!/usr/bin/env python3
import fcntl
import json
from pathlib import Path
import sys

def load_step(steps, idx):
    if not steps:
        return None
    return steps[min(idx, len(steps) - 1)]

def parse_squeue_args(argv):
    fmt = ""
    jobs = []
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-o", "--format") and i + 1 < len(argv):
            fmt = argv[i + 1]
            i += 2
            continue
        if arg.startswith("--format="):
            fmt = arg.split("=", 1)[1]
        elif arg in ("-j", "--jobs") and i + 1 < len(argv):
            jobs.extend(part for part in argv[i + 1].split(",") if part)
            i += 2
            continue
        elif arg.startswith("--jobs="):
            jobs.extend(part for part in arg.split("=", 1)[1].split(",") if part)
        i += 1
    return fmt, jobs

def parse_sacct_args(argv):
    fmt = ""
    jobs = []
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == "--format" and i + 1 < len(argv):
            fmt = argv[i + 1]
            i += 2
            continue
        if arg.startswith("--format="):
            fmt = arg.split("=", 1)[1]
        elif arg in ("-j", "--jobs") and i + 1 < len(argv):
            jobs.extend(part for part in argv[i + 1].split(",") if part)
            i += 2
            continue
        elif arg.startswith("--jobs="):
            jobs.extend(part for part in arg.split("=", 1)[1].split(",") if part)
        i += 1
    return fmt, jobs

def main():
    cluster_dir = Path(sys.argv[1])
    tool = sys.argv[2]
    argv = sys.argv[3:]

    lock_path = cluster_dir / "state.lock"
    scenario = json.loads((cluster_dir / "scenario.json").read_text(encoding="utf-8"))
    state_path = cluster_dir / "state.json"
    argv_log = cluster_dir / "argv.jsonl"

    with lock_path.open("a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        with argv_log.open("a", encoding="utf-8") as log_out:
            log_out.write(json.dumps({"bin": tool, "argv": argv}) + "\n")
        state = json.loads(state_path.read_text(encoding="utf-8"))

        if tool == "sbatch":
            idx = state.get("sbatch_idx", 0)
            resp = load_step(scenario["sbatch"], idx)
            state["sbatch_idx"] = idx + 1
            state_path.write_text(json.dumps(state), encoding="utf-8")
            if resp["kind"] == "reject":
                if resp.get("stderr"):
                    print(resp["stderr"], file=sys.stderr)
                return int(resp["exit_code"])
            job_id = resp["job_id"]
            if "--parsable" in argv:
                print(f"{job_id};fake-cluster")
            else:
                print(f"Submitted batch job {job_id}")
            return 0

        if tool == "scancel":
            failure = scenario.get("scancel_failure")
            if failure is not None:
                if failure.get("stderr"):
                    print(failure["stderr"], file=sys.stderr)
                return int(failure["exit_code"])
            return 0

        if tool == "squeue":
            fmt, jobs = parse_squeue_args(argv)
            timelines = scenario.get("squeue", {})
            cursors = state.setdefault("squeue_idx", {})
            lines = []
            for jid in jobs:
                steps = timelines.get(jid)
                if not steps:
                    continue
                idx = cursors.get(jid, 0)
                step = load_step(steps, idx)
                cursors[jid] = idx + 1
                if step["exit_code"] != 0:
                    state_path.write_text(json.dumps(state), encoding="utf-8")
                    if step.get("stderr"):
                        print(step["stderr"], file=sys.stderr)
                    return int(step["exit_code"])
                st = step.get("state")
                if not st:
                    continue
                reason = step.get("reason") or "N/A"
                start = step.get("start") or "N/A"
                if "%i|%T|%r|%S" in fmt:
                    lines.append(f"{jid}|{st}|{reason}|{start}")
                elif "%T|%r|%S" in fmt:
                    lines.append(f"{st}|{reason}|{start}")
                else:
                    lines.append(st)
            state_path.write_text(json.dumps(state), encoding="utf-8")
            for line in lines:
                print(line)
            return 0

        if tool == "sacct":
            fmt, jobs = parse_sacct_args(argv)
            timelines = scenario.get("sacct", {})
            cursors = state.setdefault("sacct_idx", {})
            lines = []
            for jid in jobs:
                steps = timelines.get(jid)
                if not steps:
                    continue
                idx = cursors.get(jid, 0)
                step = load_step(steps, idx)
                cursors[jid] = idx + 1
                if step["exit_code"] != 0:
                    state_path.write_text(json.dumps(state), encoding="utf-8")
                    if step.get("stderr"):
                        print(step["stderr"], file=sys.stderr)
                    return int(step["exit_code"])
                if "JobIDRaw,JobName,State" in fmt:
                    custom = step.get("accounting_rows")
                    if custom is not None:
                        lines.extend(custom.splitlines())
                    elif step.get("state"):
                        lines.append(
                            f"{jid}|job|{step['state']}|0:0|30|1024K|00:00:10|cpu=4,mem=32G"
                        )
                    continue
                st = step.get("state")
                if not st:
                    continue
                eligible = step.get("eligible") or "Unknown"
                start = step.get("start") or "Unknown"
                reason = step.get("reason") or "None"
                if "JobID,State,Eligible,Start,Reason" in fmt:
                    lines.append(f"{jid}|{st}|{eligible}|{start}|{reason}")
                elif "State,Eligible,Start,Reason" in fmt:
                    lines.append(f"{st}|{eligible}|{start}|{reason}")
                else:
                    lines.append(st)
            state_path.write_text(json.dumps(state), encoding="utf-8")
            for line in lines:
                print(line)
            return 0

    print(f"unsupported fake slurm tool: {tool}", file=sys.stderr)
    return 2

if __name__ == "__main__":
    raise SystemExit(main())
"#,
        );

        let mut bins = std::collections::BTreeMap::new();
        for tool in ["sbatch", "squeue", "sacct", "scancel"] {
            let shim = bin_dir.join(tool);
            write_script(
                &shim,
                &format!(
                    "#!/bin/bash\nset -euo pipefail\nexec python3 '{}' '{}' '{}' \"$@\"\n",
                    driver_path.display(),
                    cluster_dir.display(),
                    tool
                ),
            );
            bins.insert(tool.to_string(), shim);
        }

        FakeSlurmCluster {
            argv_log_path,
            lock_path,
            sbatch_bin: bins.remove("sbatch").expect("sbatch shim"),
            squeue_bin: bins.remove("squeue").expect("squeue shim"),
            sacct_bin: bins.remove("sacct").expect("sacct shim"),
            scancel_bin: bins.remove("scancel").expect("scancel shim"),
        }
    }
}

/// Scripted fake Slurm cluster backed by per-job timelines and argv logs (`TST-08`).
pub(crate) struct FakeSlurmCluster {
    argv_log_path: PathBuf,
    #[allow(dead_code)]
    lock_path: PathBuf,
    sbatch_bin: PathBuf,
    squeue_bin: PathBuf,
    sacct_bin: PathBuf,
    scancel_bin: PathBuf,
}

impl FakeSlurmCluster {
    pub(crate) fn builder(root: &Path) -> FakeSlurmClusterBuilder {
        FakeSlurmClusterBuilder::new(root)
    }

    pub(crate) fn sbatch_bin(&self) -> &Path {
        &self.sbatch_bin
    }

    pub(crate) fn squeue_bin(&self) -> &Path {
        &self.squeue_bin
    }

    pub(crate) fn sacct_bin(&self) -> &Path {
        &self.sacct_bin
    }

    pub(crate) fn scancel_bin(&self) -> &Path {
        &self.scancel_bin
    }

    /// Writes `.hpc-compose/settings.toml` inside `project_dir` pointing
    /// `[defaults.binaries]` at this cluster's fake binaries.
    pub(crate) fn write_settings(&self, project_dir: &Path) -> PathBuf {
        let settings_dir = project_dir.join(".hpc-compose");
        fs::create_dir_all(&settings_dir).expect("create settings dir");
        let path = settings_dir.join("settings.toml");
        fs::write(
            &path,
            format!(
                "[defaults.binaries]\nsbatch = {:?}\nsqueue = {:?}\nsacct = {:?}\nscancel = {:?}\n",
                self.sbatch_bin.display().to_string(),
                self.squeue_bin.display().to_string(),
                self.sacct_bin.display().to_string(),
                self.scancel_bin.display().to_string(),
            ),
        )
        .expect("write settings.toml");
        path
    }

    /// Returns recorded argv vectors for every invocation of `tool`
    /// (`"sbatch"`, `"squeue"`, `"sacct"`, or `"scancel"`).
    pub(crate) fn calls(&self, tool: &str) -> Vec<Vec<String>> {
        let Ok(content) = fs::read_to_string(&self.argv_log_path) else {
            return Vec::new();
        };
        content
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|entry| entry["bin"].as_str() == Some(tool))
            .map(|entry| {
                entry["argv"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|arg| arg.as_str().map(str::to_string))
                    .collect()
            })
            .collect()
    }
}
