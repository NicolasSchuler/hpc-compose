use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

pub(crate) fn bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_hpc-compose"))
}

pub(crate) fn run_cli(cwd: &Path, args: &[&str]) -> Output {
    run_cli_inner(cwd, args, &[])
}

pub(crate) fn run_cli_with_env(cwd: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
    run_cli_inner(cwd, args, envs)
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
const GLOBAL_OPTION_ENV_VARS: &[&str] = &[
    "HPC_COMPOSE_FILE",
    "HPC_COMPOSE_PROFILE",
    "HPC_COMPOSE_SETTINGS_FILE",
    "HPC_COMPOSE_OFFLINE",
];

/// Name fragments that make the CLI treat an environment variable as a
/// credential; kept equal to `SENSITIVE_NAME_NEEDLES` in `src/domain.rs`.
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
const TERMINAL_NOTIFY_ENV_VARS: &[&str] = &[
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

fn run_cli_inner(cwd: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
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
        .stdin(Stdio::null())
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

/// Writes a fake tool script that records each invocation to `log_path` and
/// exits non-zero, used by dry-run and offline tests to prove a tool was never
/// invoked.
pub(crate) fn write_failing_tool(tmpdir: &Path, name: &str, log_path: &Path) -> PathBuf {
    let path = tmpdir.join(name);
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$0 $*" >> '{}'
exit 42
"#,
            log_path.display()
        ),
    );
    path
}

/// Counts structured diagnostic notice codes emitted as NDJSON on stderr.
pub(crate) fn static_notice_counts(output: &Output) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for line in stderr_text(output).lines().filter(|line| !line.is_empty()) {
        let value: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|err| panic!("stderr line should be valid JSON: {line} ({err})"));
        let code = value["code"]
            .as_str()
            .unwrap_or_else(|| panic!("notice missing code: {value}"))
            .to_string();
        *counts.entry(code).or_default() += 1;
    }
    counts
}

/// Output of a CLI run stopped with one Ctrl-C (`SIGINT` to the CLI only).
pub(crate) struct InterruptedRun {
    pub(crate) code: Option<i32>,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

/// Spawns the CLI in its own process group, waits until `ready` holds (polled
/// with the stdout and stderr written so far), delivers one `SIGINT` to the CLI
/// process only, and collects the result. Panics when the CLI exits before
/// `ready`, or does not stop within `exit_within` after the `SIGINT`.
pub(crate) fn run_cli_and_interrupt_when(
    cwd: &Path,
    args: &[&str],
    envs: &[(&str, &str)],
    ready: impl Fn(&str, &str) -> bool,
    exit_within: Duration,
) -> InterruptedRun {
    let stdout_file = tempfile::NamedTempFile::new().expect("stdout file");
    let stderr_file = tempfile::NamedTempFile::new().expect("stderr file");
    let mut command = Command::new(bin_path());
    command
        .current_dir(cwd)
        .args(args)
        .envs(envs.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file.reopen().expect("reopen stdout")))
        .stderr(Stdio::from(stderr_file.reopen().expect("reopen stderr")))
        .process_group(0);
    let mut child = command.spawn().expect("spawn cli");
    let read = |file: &tempfile::NamedTempFile| fs::read_to_string(file.path()).unwrap_or_default();

    let started = Instant::now();
    while !ready(&read(&stdout_file), &read(&stderr_file)) {
        if let Some(status) = child.try_wait().expect("poll cli") {
            panic!(
                "cli exited with {status} before it was ready:\n{}\n{}",
                read(&stdout_file),
                read(&stderr_file)
            );
        }
        if started.elapsed() > Duration::from_secs(60) {
            let _ = child.kill();
            panic!("cli never became ready:\n{}", read(&stderr_file));
        }
        thread::sleep(Duration::from_millis(20));
    }
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
    assert_eq!(rc, 0, "failed to send SIGINT");

    let interrupted_at = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll cli") {
            break status;
        }
        if interrupted_at.elapsed() > exit_within {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "cli did not stop within {exit_within:?} after Ctrl-C:\n{}",
                read(&stderr_file)
            );
        }
        thread::sleep(Duration::from_millis(20));
    };
    InterruptedRun {
        code: status.code(),
        stdout: read(&stdout_file),
        stderr: read(&stderr_file),
    }
}
