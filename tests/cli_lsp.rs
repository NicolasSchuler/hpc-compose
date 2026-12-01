use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::support::{assert_success, bin_path, run_cli_with_env, stdout_text};

#[test]
fn lsp_stdio_publishes_diagnostics_for_did_open() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmp.path().join("compose.yaml");
    let uri = format!("file://{}", compose_path.display());

    let mut child = Command::new(bin_path())
        .arg("lsp")
        .env("SBATCH_GPUS", "99")
        .current_dir(tmp.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hpc-compose lsp");
    let mut stdin = child.stdin.take().expect("lsp stdin");
    let stdout = child.stdout.take().expect("lsp stdout");
    let mut guard = ChildGuard { child };
    let messages = spawn_lsp_reader(stdout);

    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "processId": null,
                "rootUri": null,
                "capabilities": {}
            }
        }),
    );
    let initialize = recv_lsp_message_matching(&messages, Duration::from_secs(5), |message| {
        message.get("id").and_then(Value::as_i64) == Some(1)
    });
    assert!(
        initialize.get("result").is_some(),
        "initialize should return server capabilities: {initialize}"
    );
    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "initialized",
            "params": {}
        }),
    );

    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "textDocument/didOpen",
            "params": {
                "textDocument": {
                    "uri": uri,
                    "languageId": "yaml",
                    "version": 1,
                    "text": "services:\n  app:\n    image: alpine:3.20\n    ports: [] # 🧪\n"
                }
            }
        }),
    );
    let published = recv_lsp_message_matching(&messages, Duration::from_secs(5), |message| {
        message.get("method").and_then(Value::as_str) == Some("textDocument/publishDiagnostics")
    });
    let diagnostics = published["params"]["diagnostics"]
        .as_array()
        .expect("diagnostics array");
    assert_eq!(diagnostics.len(), 1, "published diagnostics: {published}");
    let diagnostic = &diagnostics[0];
    assert_eq!(diagnostic["source"], "hpc-compose");
    assert_eq!(diagnostic["code"], "hpc_compose::spec::unsupported_key");
    assert_eq!(diagnostic["data"]["field"], "services.app.ports");
    assert_eq!(diagnostic["range"]["start"]["character"], 4);
    assert_eq!(diagnostic["range"]["end"]["character"], 18);
    assert!(
        diagnostic["data"]["recommendation"]
            .as_str()
            .expect("recommendation")
            .contains("ports are not supported"),
        "diagnostic should carry agent recommendation data: {diagnostic}"
    );
    assert!(
        diagnostic["message"]
            .as_str()
            .expect("message")
            .contains("Help: ports are not supported; use host-network semantics"),
        "recovery should also be visible in an ordinary editor: {diagnostic}"
    );

    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "textDocument/didChange",
            "params": {
                "textDocument": { "uri": uri, "version": 2 },
                "contentChanges": [{ "text": "services:\n  app: [" }]
            }
        }),
    );
    let malformed = recv_lsp_message_matching(&messages, Duration::from_secs(5), |message| {
        message["params"]["version"] == 2
    });
    let message = malformed["params"]["diagnostics"][0]["message"]
        .as_str()
        .expect("malformed YAML diagnostic message");
    assert!(message.contains("expected node content"), "{message}");
    assert!(message.contains("line 3 column 1"), "{message}");

    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "textDocument/didChange",
            "params": {
                "textDocument": { "uri": uri, "version": 3 },
                "contentChanges": [{ "text": "x-slurm:\n  time: '00:10:00'\nservices:\n  app:\n    image: alpine:3.20\n" }]
            }
        }),
    );
    let corrected = recv_lsp_message_matching(&messages, Duration::from_secs(5), |message| {
        message["params"]["version"] == 3
    });
    assert_eq!(corrected["params"]["diagnostics"], json!([]));

    let static_spec = r#"runtime:
  backend: host
x-slurm:
  cache_dir: /shared/hpc-compose-static-diagnostics
  nodes: 1
  ntasks: 1
  cpus_per_task: 4
  gpus: 1
  time: '00:10:00'
services:
  first:
    command: /bin/true
    environment: ['NOTE=🧪', 'OMP_NUM_THREADS=4', 'OMP_PROC_BIND=close']
    # Explicit launch threads exceed the CPU request below.
    readiness:
      type: sleep
      seconds: 1
    x-slurm:
      ntasks: 1
      cpus_per_task: 3
      gpus: 1
  second:
    command: /bin/true
    depends_on:
      first:
        condition: service_healthy
    x-slurm:
      ntasks: 1
      cpus_per_task: 3
      gpus: 1
"#;
    std::fs::write(&compose_path, static_spec).expect("write static fixture");
    let lint = run_cli_with_env(
        tmp.path(),
        &[
            "lint",
            "-f",
            compose_path.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
        &[("SBATCH_GPUS", "99")],
    );
    assert_success(&lint);
    let lint: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint JSON");
    let findings = lint["findings"].as_array().expect("lint findings");
    assert!(!findings.is_empty());

    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "textDocument/didChange",
            "params": {
                "textDocument": { "uri": uri, "version": 4 },
                "contentChanges": [{ "text": static_spec }]
            }
        }),
    );
    let static_diagnostics =
        recv_lsp_message_matching(&messages, Duration::from_secs(5), |message| {
            message["params"]["version"] == 4
        });
    let diagnostics = static_diagnostics["params"]["diagnostics"]
        .as_array()
        .expect("diagnostics");
    assert_eq!(diagnostics.len(), findings.len(), "{static_diagnostics}");
    for finding in findings {
        let diagnostic = diagnostics
            .iter()
            .find(|diagnostic| {
                diagnostic["code"] == finding["code"]
                    && diagnostic["data"]["field"] == finding["field"]
                    && diagnostic["message"].as_str().is_some_and(|message| {
                        message.starts_with(finding["message"].as_str().expect("message"))
                    })
            })
            .unwrap_or_else(|| {
                panic!("missing editor diagnostic for {finding}: {static_diagnostics}")
            });
        assert_eq!(diagnostic["source"], "hpc-compose");
        assert_eq!(diagnostic["severity"], 2);
        assert_eq!(
            diagnostic["data"]["recommendation"],
            finding["recommendation"]
        );
        let (field, line, character) = match finding["code"].as_str().expect("code") {
            "HPC010" => ("services.second.x-slurm.cpus_per_task", 28, 6),
            "HPC011" => ("services.second.x-slurm.gpus", 29, 6),
            "HPC012" => ("services.first.environment.OMP_NUM_THREADS", 12, 29),
            "HPC013" => ("services.second.depends_on.first.condition", 25, 8),
            other => panic!("unexpected static finding: {other}"),
        };
        assert_eq!(finding["field"], field);
        assert_eq!(diagnostic["range"]["start"]["line"], line, "{diagnostic}");
        assert_eq!(
            diagnostic["range"]["start"]["character"], character,
            "{diagnostic}"
        );
        assert_eq!(diagnostic["range"]["end"]["line"], line, "{diagnostic}");
        let end_character = if finding["code"] == "HPC012" {
            character + "'OMP_NUM_THREADS=4'".encode_utf16().count()
        } else {
            static_spec
                .lines()
                .nth(line)
                .expect("source line")
                .encode_utf16()
                .count()
        };
        assert_eq!(
            diagnostic["range"]["end"]["character"], end_character,
            "{diagnostic}"
        );
    }

    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "shutdown",
            "params": null
        }),
    );
    let shutdown = recv_lsp_message_matching(&messages, Duration::from_secs(5), |message| {
        message.get("id").and_then(Value::as_i64) == Some(2)
    });
    assert!(
        shutdown.get("error").is_none(),
        "shutdown should succeed: {shutdown}"
    );
    write_lsp_message(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "exit",
            "params": null
        }),
    );
    drop(stdin);

    let status = guard.wait(Duration::from_secs(5));
    assert!(status.success(), "lsp exited with {status}");
}

struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn wait(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().expect("poll lsp child") {
                return status;
            }
            if started.elapsed() >= timeout {
                let _ = self.child.kill();
                return self.child.wait().expect("wait killed lsp child");
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn spawn_lsp_reader(stdout: ChildStdout) -> Receiver<Result<Value, String>> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        loop {
            match read_lsp_message(&mut reader) {
                Ok(message) => {
                    if tx.send(Ok(message)).is_err() {
                        break;
                    }
                }
                Err(error) => {
                    let _ = tx.send(Err(error));
                    break;
                }
            }
        }
    });
    rx
}

fn write_lsp_message(stdin: &mut ChildStdin, message: Value) {
    let body = message.to_string();
    write!(stdin, "Content-Length: {}\r\n\r\n{}", body.len(), body).expect("write lsp message");
    stdin.flush().expect("flush lsp message");
}

fn recv_lsp_message_matching(
    rx: &Receiver<Result<Value, String>>,
    timeout: Duration,
    mut predicate: impl FnMut(&Value) -> bool,
) -> Value {
    let started = Instant::now();
    loop {
        let remaining = timeout
            .checked_sub(started.elapsed())
            .unwrap_or(Duration::ZERO);
        assert!(
            !remaining.is_zero(),
            "timed out waiting for matching LSP message"
        );
        match rx.recv_timeout(remaining) {
            Ok(Ok(message)) if predicate(&message) => return message,
            Ok(Ok(_)) => continue,
            Ok(Err(error)) => panic!("failed to read LSP message: {error}"),
            Err(error) => panic!("timed out waiting for LSP message: {error}"),
        }
    }
}

fn read_lsp_message(reader: &mut impl BufRead) -> Result<Value, String> {
    let mut content_length = None;
    loop {
        let mut line = String::new();
        let bytes = reader
            .read_line(&mut line)
            .map_err(|error| error.to_string())?;
        if bytes == 0 {
            return Err("unexpected EOF while reading LSP headers".to_string());
        }
        let header = line.trim_end_matches(['\r', '\n']);
        if header.is_empty() {
            break;
        }
        if let Some(value) = header.strip_prefix("Content-Length:") {
            content_length = Some(
                value
                    .trim()
                    .parse::<usize>()
                    .map_err(|error| error.to_string())?,
            );
        }
    }

    let len = content_length.ok_or("missing Content-Length header")?;
    let mut body = vec![0_u8; len];
    reader
        .read_exact(&mut body)
        .map_err(|error| error.to_string())?;
    serde_json::from_slice(&body).map_err(|error| error.to_string())
}
