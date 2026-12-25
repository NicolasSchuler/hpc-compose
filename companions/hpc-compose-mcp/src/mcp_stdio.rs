//! Policy-compiled read-only MCP JSON-RPC 2.0 `stdio` server exposing the 8
//! bounded tools (`fleet`, `status`, `stats`, `compare`, `drift`, `events`,
//! consent-gated `log_window`, and consent-gated deterministic `extract`).

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{OnceLock, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use regex::{Captures, Regex};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};

use crate::drafter::{ExtractRuleSpec, run_extract_rule_bounded};
use crate::numbers_by_ref::ToolCallReceipt;
use crate::policy::{
    ALLOWED_TOOLS, JOB_ID_PATTERN, MAX_COMPARE_JOBS, MAX_EVENTS, MAX_EXTRACT_SCAN_BYTES,
    MAX_EXTRACT_SERIES_POINTS, MAX_FLEET_JOBS, MAX_LOG_WINDOW_BYTES, MAX_LOG_WINDOW_CALLS_PER_JOB,
    MAX_LOG_WINDOW_LINES, MAX_SESSION_RECEIPTS, MAX_STDIO_LINE_BYTES, merged_fail_closed_ssh_opts,
    validate_ident, validate_job_id, validate_remote_host, validate_window, verify_compiled_argv,
};

const DEFAULT_FLEET_LIMIT: usize = 20;
const CLI_SUBPROCESS_TIMEOUT: Duration = Duration::from_secs(30);
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(200);

#[cfg(unix)]
unsafe extern "C" {
    fn kill(pid: std::ffi::c_int, sig: std::ffi::c_int) -> std::ffi::c_int;
}

#[cfg(unix)]
const SIGKILL: std::ffi::c_int = 9;

/// Latest MCP protocol revision supported by this server (`INT-3`).
pub const MCP_PROTOCOL_LATEST: &str = "2025-06-18";
/// MCP protocol revisions accepted during `initialize` negotiation.
pub const MCP_PROTOCOL_SUPPORTED: &[&str] = &["2025-06-18", "2024-11-05"];

fn negotiate_protocol_version(params: &JsonValue) -> &'static str {
    if let Some(requested) = params.get("protocolVersion").and_then(JsonValue::as_str)
        && let Some(&matched) = MCP_PROTOCOL_SUPPORTED.iter().find(|&&v| v == requested)
    {
        return matched;
    }
    MCP_PROTOCOL_LATEST
}

#[derive(Debug, Clone)]
pub struct McpServerConfig {
    pub hpc_compose_bin: String,
    pub project_root: PathBuf,
    pub archive_root: Option<PathBuf>,
    pub compose_files: Vec<PathBuf>,
    pub allow_log_windows: bool,
}

#[derive(Debug)]
enum ToolCallError {
    InvalidParams(anyhow::Error),
    Execution(anyhow::Error),
}

impl ToolCallError {
    fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::InvalidParams(err) | Self::Execution(err) => err,
        }
    }
}

pub struct McpSession {
    pub config: McpServerConfig,
    protocol_version: &'static str,
    cli_timeout: Duration,
    next_call_seq: u64,
    evicted_up_to_seq: u64,
    pub receipts: Vec<ToolCallReceipt>,
    pub results_by_call_id: BTreeMap<String, JsonValue>,
    log_window_calls_by_job: BTreeMap<String, usize>,
}

impl McpSession {
    #[must_use]
    pub fn new(config: McpServerConfig) -> Self {
        Self {
            config,
            protocol_version: MCP_PROTOCOL_LATEST,
            cli_timeout: CLI_SUBPROCESS_TIMEOUT,
            next_call_seq: 1,
            evicted_up_to_seq: 0,
            receipts: Vec::new(),
            results_by_call_id: BTreeMap::new(),
            log_window_calls_by_job: BTreeMap::new(),
        }
    }

    #[cfg(test)]
    fn with_cli_timeout(mut self, timeout: Duration) -> Self {
        self.cli_timeout = timeout;
        self
    }

    /// Resolves a previously recorded tool result by `call_id`, returning an
    /// explicit expired-reference error if the call was evicted by the bounded
    /// session retention cap (`MAX_SESSION_RECEIPTS`).
    pub fn get_recorded_result(&self, call_id: &str) -> Result<&JsonValue> {
        if let Some(val) = self.results_by_call_id.get(call_id) {
            return Ok(val);
        }
        if let Some(seq) = call_id
            .strip_prefix('c')
            .and_then(|s| s.parse::<u64>().ok())
            && seq >= 1
            && seq <= self.evicted_up_to_seq
        {
            bail!(
                "expired reference: call_id '{call_id}' was evicted from session retention ledger (max {MAX_SESSION_RECEIPTS} retained receipts)"
            );
        }
        bail!("unknown call_id '{call_id}'")
    }

    fn record_call(
        &mut self,
        tool: &str,
        args_summary: String,
        included_log_text: bool,
        data: JsonValue,
    ) -> JsonValue {
        let call_id = format!("c{}", self.next_call_seq);
        self.next_call_seq += 1;
        let canonical = serde_json::to_string(&data).unwrap_or_default();
        let sha: String = Sha256::digest(canonical.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let receipt = ToolCallReceipt {
            call_id: call_id.clone(),
            tool: tool.to_string(),
            args_summary,
            payload_bytes: canonical.len(),
            included_log_text,
            result_sha256: sha,
        };
        while self.receipts.len() >= MAX_SESSION_RECEIPTS {
            let oldest = self.receipts.remove(0);
            self.results_by_call_id.remove(&oldest.call_id);
            if let Some(seq) = oldest
                .call_id
                .strip_prefix('c')
                .and_then(|s| s.parse::<u64>().ok())
            {
                self.evicted_up_to_seq = self.evicted_up_to_seq.max(seq);
            }
        }
        self.receipts.push(receipt.clone());
        self.results_by_call_id
            .insert(call_id.clone(), data.clone());
        json!({
            "call_id": call_id,
            "receipt": receipt,
            "data": data,
        })
    }

    /// Handles one MCP JSON-RPC 2.0 request object and returns an optional response.
    ///
    /// Enforces JSON-RPC 2.0 envelope validation (`object`, `jsonrpc == "2.0"`,
    /// valid `method`, and `id` string/number/null), suppresses replies to ALL
    /// notifications (messages without an `"id"` field), and distinguishes
    /// protocol errors (`-32600`, `-32601`, `-32602`) from MCP tool execution
    /// errors (`isError: true`).
    pub fn handle_rpc(&mut self, req: &JsonValue) -> Option<JsonValue> {
        let Some(obj) = req.as_object() else {
            return Some(rpc_error(
                JsonValue::Null,
                -32600,
                "invalid request: expected JSON object",
            ));
        };

        let raw_id = obj.get("id");
        let valid_id = match raw_id {
            None => None,
            Some(id) if id.is_string() || id.is_number() || id.is_null() => Some(id.clone()),
            Some(_) => {
                return Some(rpc_error(
                    JsonValue::Null,
                    -32600,
                    "invalid request: 'id' must be a string, number, or null",
                ));
            }
        };

        if obj.get("jsonrpc").and_then(JsonValue::as_str) != Some("2.0") {
            return Some(rpc_error(
                valid_id.unwrap_or(JsonValue::Null),
                -32600,
                "invalid request: missing or unsupported 'jsonrpc' version (expected \"2.0\")",
            ));
        }

        let Some(method) = obj
            .get("method")
            .and_then(JsonValue::as_str)
            .filter(|m| !m.is_empty())
        else {
            return Some(rpc_error(
                valid_id.unwrap_or(JsonValue::Null),
                -32600,
                "invalid request: missing or non-string 'method'",
            ));
        };

        // JSON-RPC 2.0 notifications omit `id` and MUST NOT receive a reply.
        let id = valid_id?;

        let params = match obj.get("params") {
            None | Some(JsonValue::Null) => json!({}),
            Some(p) if p.is_object() => p.clone(),
            Some(_) => {
                return Some(rpc_error(
                    id,
                    -32602,
                    "invalid params: expected JSON object",
                ));
            }
        };

        match method {
            "initialize" => {
                let negotiated = negotiate_protocol_version(&params);
                self.protocol_version = negotiated;
                Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": negotiated,
                        "capabilities": { "tools": { "listChanged": false } },
                        "serverInfo": {
                            "name": "hpc-compose-mcp",
                            "version": env!("CARGO_PKG_VERSION"),
                            "policyMode": if self.config.allow_log_windows {
                                "read-only+log-window-consent"
                            } else {
                                "telemetry-only-read-only"
                            }
                        }
                    }
                }))
            }
            "ping" => Some(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
            "tools/list" => Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "tools": tool_descriptors(self.config.allow_log_windows) }
            })),
            "tools/call" => {
                let Some(name) = params
                    .get("name")
                    .and_then(JsonValue::as_str)
                    .filter(|s| !s.is_empty())
                else {
                    return Some(rpc_error(
                        id,
                        -32602,
                        "invalid params: tools/call requires non-empty string 'name'",
                    ));
                };
                let args = match params.get("arguments") {
                    None | Some(JsonValue::Null) => json!({}),
                    Some(a) if a.is_object() => a.clone(),
                    Some(_) => {
                        return Some(rpc_error(
                            id,
                            -32602,
                            "invalid params: tools/call 'arguments' must be a JSON object",
                        ));
                    }
                };
                match self.call_tool_classified(name, &args) {
                    Ok(val) => {
                        let summary = summarize_tool_call_text(name, &val);
                        let content = if self.protocol_version == "2024-11-05" {
                            let serialized =
                                serde_json::to_string(&val).unwrap_or_else(|_| "{}".to_string());
                            json!([
                                { "type": "text", "text": summary },
                                { "type": "text", "text": serialized }
                            ])
                        } else {
                            json!([{
                                "type": "text",
                                "text": summary
                            }])
                        };
                        Some(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": content,
                                "structuredContent": val
                            }
                        }))
                    }
                    Err(ToolCallError::InvalidParams(err)) => {
                        Some(rpc_error(id, -32602, &format!("{err:#}")))
                    }
                    Err(ToolCallError::Execution(err)) => Some(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{
                                "type": "text",
                                "text": format!("{err:#}")
                            }],
                            "isError": true
                        }
                    })),
                }
            }
            other => Some(rpc_error(id, -32601, &format!("method not found: {other}"))),
        }
    }

    pub fn call_tool(&mut self, name: &str, args: &JsonValue) -> Result<JsonValue> {
        self.call_tool_classified(name, args)
            .map_err(ToolCallError::into_anyhow)
    }

    fn call_tool_classified(
        &mut self,
        name: &str,
        args: &JsonValue,
    ) -> std::result::Result<JsonValue, ToolCallError> {
        if !ALLOWED_TOOLS.contains(&name) {
            return Err(ToolCallError::InvalidParams(anyhow!(
                "tool '{name}' is not in the policy-compiled read-only allowlist (zero actuator surface)"
            )));
        }
        if !args.is_object() {
            return Err(ToolCallError::InvalidParams(anyhow!(
                "tool '{name}' arguments must be a JSON object"
            )));
        }
        match name {
            "fleet" => self.tool_fleet(args),
            "status" => self.tool_status(args),
            "stats" => self.tool_stats(args),
            "compare" => self.tool_compare(args),
            "drift" => self.tool_drift(args),
            "events" => self.tool_events(args),
            "log_window" => self.tool_log_window(args),
            "extract" => self.tool_extract(args),
            _ => unreachable!(),
        }
    }

    fn run_cli_json(&self, argv: &[String], remote: Option<&str>) -> Result<JsonValue> {
        verify_compiled_argv(argv)?;
        let mut cmd = Command::new(&self.config.hpc_compose_bin);
        cmd.current_dir(&self.config.project_root).args(argv);
        if remote.is_some() {
            let merged_ssh_opts = merged_fail_closed_ssh_opts(
                std::env::var("HPC_COMPOSE_REMOTE_SSH_OPTS").ok().as_deref(),
            );
            cmd.env("HPC_COMPOSE_REMOTE_MUX_ONLY", "1")
                .env("HPC_COMPOSE_REMOTE_SSH_OPTS", merged_ssh_opts);
        }
        let out = run_command_bounded(cmd, self.cli_timeout)
            .with_context(|| format!("failed to run {}", self.config.hpc_compose_bin))?;
        if out.timed_out {
            let subcmd = argv.first().map(String::as_str).unwrap_or("command");
            bail!(
                "hpc-compose {subcmd} timed out after {}s",
                self.cli_timeout.as_secs().max(1)
            );
        }
        let status = out
            .status
            .ok_or_else(|| anyhow!("hpc-compose exited without status"))?;
        if !status.success() {
            bail!("{}", format_cli_failure(argv, status, &out.stderr));
        }
        let mut data =
            serde_json::from_slice(&out.stdout).context("failed to parse hpc-compose JSON")?;
        check_cli_response(argv, &mut data)?;
        Ok(data)
    }

    fn push_common_scope(
        &self,
        argv: &mut Vec<String>,
        args: &JsonValue,
    ) -> std::result::Result<Option<String>, ToolCallError> {
        let remote = optional_str_arg(args, "remote")?;
        if let Some(root) = self.config.archive_root.as_ref() {
            if remote.is_some() {
                return Err(ToolCallError::InvalidParams(anyhow!(
                    "remote is not permitted when server is running in offline --archive-root mode"
                )));
            }
            argv.push("--archive-root".into());
            argv.push(root.display().to_string());
            return Ok(None);
        }
        if let Some(remote) = remote {
            validate_remote_host(remote).map_err(ToolCallError::InvalidParams)?;
            argv.push(format!("--remote={remote}"));
            return Ok(Some(remote.to_string()));
        }
        Ok(None)
    }

    fn tool_fleet(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(args, &["remote", "limit", "cursor"])?;
        let remote = optional_str_arg(args, "remote")?;
        let limit = match optional_u64_arg(args, "limit")? {
            Some(0) => return Err(invalid_params("limit must be at least 1")),
            Some(v) => v.min(MAX_FLEET_JOBS as u64) as usize,
            None => DEFAULT_FLEET_LIMIT,
        };
        let offset = match optional_str_arg(args, "cursor")? {
            None => 0usize,
            Some(raw) => raw.parse::<usize>().map_err(|_| {
                invalid_params(format!(
                    "invalid cursor '{raw}': expected non-negative integer offset"
                ))
            })?,
        };
        if let Some(root) = self.config.archive_root.as_ref() {
            if remote.is_some() {
                return Err(ToolCallError::InvalidParams(anyhow!(
                    "remote is not permitted when server is running in offline --archive-root mode"
                )));
            }
            let data = list_jobs_from_archive_root(root, limit, offset)
                .map_err(ToolCallError::Execution)?;
            return Ok(self.record_call(
                "fleet",
                format!(
                    "archive_offline root={} limit={limit} cursor={offset}",
                    root.display()
                ),
                false,
                data,
            ));
        }

        let mut argv = vec!["jobs".into(), "list".into(), "--with-status".into()];
        if let Some(r) = remote {
            validate_remote_host(r).map_err(ToolCallError::InvalidParams)?;
            argv.push("--mux-only".into());
            argv.push(format!("--remote={r}"));
        }
        argv.push("--format".into());
        argv.push("json".into());
        let raw_data = self
            .run_cli_json(&argv, remote)
            .map_err(ToolCallError::Execution)?;

        let canonical_project_root = self
            .config
            .project_root
            .canonicalize()
            .unwrap_or_else(|_| self.config.project_root.clone());
        let raw_jobs = raw_data
            .get("jobs")
            .and_then(JsonValue::as_array)
            .cloned()
            .unwrap_or_default();
        let scoped_jobs: Vec<JsonValue> = if remote.is_some() {
            raw_jobs
        } else {
            raw_jobs
                .into_iter()
                .filter(|job| {
                    job_within_project_root(job, &self.config.project_root, &canonical_project_root)
                })
                .collect()
        };

        let total = scoped_jobs.len();
        let start = offset.min(total);
        let end = start.saturating_add(limit).min(total);
        let truncated = end < total;
        let next_cursor = truncated.then(|| end.to_string());

        let mut included_log_text = false;
        let mut jobs = Vec::with_capacity(end.saturating_sub(start));
        for job in &scoped_jobs[start..end] {
            let (compact, used_log) = project_fleet_job(job, self.config.allow_log_windows);
            included_log_text |= used_log;
            jobs.push(compact);
        }

        let scan_root = if remote.is_some() {
            raw_data
                .get("scan_root")
                .cloned()
                .unwrap_or_else(|| json!(canonical_project_root))
        } else {
            json!(canonical_project_root)
        };
        let mut payload = serde_json::Map::new();
        payload.insert("schema_version".into(), json!(1));
        payload.insert("scan_root".into(), scan_root);
        payload.insert("total".into(), json!(total));
        payload.insert("returned".into(), json!(jobs.len()));
        payload.insert("limit".into(), json!(limit));
        payload.insert("truncated".into(), json!(truncated));
        if let Some(cursor) = next_cursor {
            payload.insert("next_cursor".into(), json!(cursor));
        }
        payload.insert("jobs".into(), JsonValue::Array(jobs));
        let data = JsonValue::Object(payload);
        Ok(self.record_call(
            "fleet",
            format!("{} limit={limit} cursor={offset}", argv.join(" ")),
            included_log_text,
            data,
        ))
    }

    fn tool_status(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(args, &["job_id", "verify", "remote"])?;
        let mut argv = vec!["status".into()];
        if let Some(jid) = optional_str_arg(args, "job_id")? {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
            argv.push("--job-id".into());
            argv.push(jid.to_string());
        }
        if optional_bool_arg(args, "verify")? == Some(true) {
            argv.push("--verify".into());
        }
        let remote = self.push_common_scope(&mut argv, args)?;
        argv.push("--format".into());
        argv.push("json".into());
        let data = self
            .run_cli_json(&argv, remote.as_deref())
            .map_err(ToolCallError::Execution)?;
        Ok(self.record_call("status", argv.join(" "), false, data))
    }

    fn tool_stats(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(args, &["job_id", "window", "remote"])?;
        let mut argv = vec!["stats".into(), "--summary".into(), "--by-phase".into()];
        if let Some(jid) = optional_str_arg(args, "job_id")? {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
            argv.push("--job-id".into());
            argv.push(jid.to_string());
        }
        if let Some(win) = optional_str_arg(args, "window")? {
            validate_window(win).map_err(ToolCallError::InvalidParams)?;
            argv.push("--window".into());
            argv.push(win.to_string());
        }
        let remote = self.push_common_scope(&mut argv, args)?;
        argv.push("--format".into());
        argv.push("json".into());
        let data = self
            .run_cli_json(&argv, remote.as_deref())
            .map_err(ToolCallError::Execution)?;
        Ok(self.record_call("stats", argv.join(" "), false, data))
    }

    fn tool_compare(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(args, &["job_ids", "remote"])?;
        let jobs = args
            .get("job_ids")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| {
                ToolCallError::InvalidParams(anyhow!("compare requires job_ids array (2..=4)"))
            })?;
        if jobs.len() < 2 || jobs.len() > MAX_COMPARE_JOBS {
            return Err(ToolCallError::InvalidParams(anyhow!(
                "compare requires between 2 and {MAX_COMPARE_JOBS} job IDs"
            )));
        }
        let mut valid_ids = Vec::with_capacity(jobs.len());
        for j in jobs {
            let s = j.as_str().ok_or_else(|| {
                ToolCallError::InvalidParams(anyhow!("job_ids entries must be strings"))
            })?;
            validate_job_id(s).map_err(ToolCallError::InvalidParams)?;
            valid_ids.push(s.to_string());
        }
        let mut argv = vec![
            "diff".into(),
            "--jobs".into(),
            valid_ids.join(","),
            "--by-phase".into(),
        ];
        let remote = self.push_common_scope(&mut argv, args)?;
        argv.push("--format".into());
        argv.push("json".into());
        let data = self
            .run_cli_json(&argv, remote.as_deref())
            .map_err(ToolCallError::Execution)?;
        Ok(self.record_call("compare", argv.join(" "), false, data))
    }

    fn tool_drift(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(args, &["job_id", "remote"])?;
        let mut argv = vec!["diff".into(), "--against-spec".into()];
        for file in &self.config.compose_files {
            argv.push("-f".into());
            argv.push(file.to_string_lossy().into_owned());
        }
        if let Some(jid) = optional_str_arg(args, "job_id")? {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
            argv.push("--job-id".into());
            argv.push(jid.to_string());
        }
        let remote = self.push_common_scope(&mut argv, args)?;
        argv.push("--format".into());
        argv.push("json".into());
        let data = self
            .run_cli_json(&argv, remote.as_deref())
            .map_err(ToolCallError::Execution)?;
        Ok(self.record_call("drift", argv.join(" "), false, data))
    }

    fn tool_events(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(args, &["job_id", "since", "remote"])?;
        let mut argv = vec!["events".into()];
        if let Some(jid) = optional_str_arg(args, "job_id")? {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
            argv.push("--job-id".into());
            argv.push(jid.to_string());
        }
        let since = optional_u64_arg(args, "since")?;
        if let Some(since_val) = since {
            argv.push("--since".into());
            argv.push(since_val.to_string());
        }
        argv.push("--limit".into());
        argv.push(MAX_EVENTS.to_string());
        let remote = self.push_common_scope(&mut argv, args)?;
        argv.push("--format".into());
        argv.push("json".into());
        let mut data = self
            .run_cli_json(&argv, remote.as_deref())
            .map_err(ToolCallError::Execution)?;
        // Belt-and-suspenders cap if an older/mock binary ignored `--limit`.
        if let Some(arr) = data.get_mut("events").and_then(JsonValue::as_array_mut)
            && arr.len() > MAX_EVENTS
        {
            if since.is_some() {
                arr.truncate(MAX_EVENTS);
            } else {
                let keep_from = arr.len() - MAX_EVENTS;
                arr.drain(..keep_from);
            }
            if let Some(obj) = data.as_object_mut() {
                obj.insert("truncated".to_string(), json!(true));
            }
        }
        Ok(self.record_call("events", argv.join(" "), false, data))
    }

    fn resolve_service_log_path(&self, job_id: &str, service: &str) -> Result<PathBuf> {
        validate_job_id(job_id)?;
        validate_ident("service", service)?;
        let base = self
            .config
            .archive_root
            .as_deref()
            .unwrap_or(self.config.project_root.as_path());
        let canonical_base = base
            .canonicalize()
            .with_context(|| format!("failed to canonicalize root directory {}", base.display()))?;

        let mut candidates: Vec<PathBuf> = Vec::new();

        // 1. Consult recorded `service_logs[service]` from tracked job record if present.
        for rec_candidate in [
            base.join(".hpc-compose")
                .join("jobs")
                .join(format!("{job_id}.json")),
            base.join("jobs").join(format!("{job_id}.json")),
            base.join(job_id).join("record.json"),
        ] {
            if let Ok(rec_path) = validate_confined_regular_file(&canonical_base, &rec_candidate)
                && let Ok(raw) = fs::read_to_string(&rec_path)
                && let Ok(rec_json) = serde_json::from_str::<JsonValue>(&raw)
                && let Some(recorded_str) = rec_json
                    .pointer(&format!("/service_logs/{}", escape_json_pointer(service)))
                    .and_then(JsonValue::as_str)
            {
                let recorded = PathBuf::from(recorded_str);
                if recorded.is_relative() {
                    candidates.push(base.join(&recorded));
                } else if recorded.starts_with(&canonical_base) || recorded.starts_with(base) {
                    candidates.push(recorded.clone());
                }
                if let Some(file_name) = recorded.file_name().and_then(|n| n.to_str())
                    && !file_name.is_empty()
                    && !file_name.contains(['/', '\\'])
                    && file_name != "."
                    && file_name != ".."
                {
                    candidates.push(
                        base.join(".hpc-compose")
                            .join(job_id)
                            .join("logs")
                            .join(file_name),
                    );
                    if self.config.archive_root.is_some() {
                        candidates.push(base.join(job_id).join("logs").join(file_name));
                    }
                }
            }
        }

        // 2. Core safe filename encoding (`api-worker` -> `api_x2d_worker.log`).
        let encoded_name = encode_service_log_filename(service);
        candidates.push(
            base.join(".hpc-compose")
                .join(job_id)
                .join("logs")
                .join(&encoded_name),
        );
        if self.config.archive_root.is_some() {
            candidates.push(base.join(job_id).join("logs").join(&encoded_name));
        }

        // 3. Legacy raw `<service>.log` fallback when different from encoded name.
        let raw_name = format!("{service}.log");
        if raw_name != encoded_name {
            candidates.push(
                base.join(".hpc-compose")
                    .join(job_id)
                    .join("logs")
                    .join(&raw_name),
            );
            if self.config.archive_root.is_some() {
                candidates.push(base.join(job_id).join("logs").join(&raw_name));
            }
        }

        for candidate in candidates {
            // Check symlink_metadata so escaping symlinks, dangling symlinks, and FIFOs
            // fail closed immediately instead of being silently skipped or opened.
            if fs::symlink_metadata(&candidate).is_ok() {
                return validate_confined_regular_file(&canonical_base, &candidate);
            }
        }

        bail!("service log not found for job '{job_id}' service '{service}'")
    }

    fn tool_log_window(
        &mut self,
        args: &JsonValue,
    ) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(args, &["job_id", "service", "log_offset", "max_lines"])?;
        if !self.config.allow_log_windows {
            return Err(ToolCallError::Execution(anyhow!(
                "log_window is disabled in default telemetry-only mode; restart with --allow-log-windows to grant explicit consent"
            )));
        }
        let job_id = required_str_arg(args, "job_id")?;
        let service = required_str_arg(args, "service")?;
        validate_job_id(job_id).map_err(ToolCallError::InvalidParams)?;
        validate_ident("service", service).map_err(ToolCallError::InvalidParams)?;
        let offset = optional_u64_arg(args, "log_offset")?.unwrap_or(0);
        let max_lines = match optional_u64_arg(args, "max_lines")? {
            Some(0) => return Err(invalid_params("max_lines must be at least 1")),
            Some(v) => v.min(MAX_LOG_WINDOW_LINES as u64) as usize,
            None => MAX_LOG_WINDOW_LINES,
        };

        let current_calls = self
            .log_window_calls_by_job
            .get(job_id)
            .copied()
            .unwrap_or(0);
        if current_calls >= MAX_LOG_WINDOW_CALLS_PER_JOB {
            return Err(ToolCallError::Execution(anyhow!(
                "log_window call budget exhausted ({MAX_LOG_WINDOW_CALLS_PER_JOB} calls max per job)"
            )));
        }

        let path = self
            .resolve_service_log_path(job_id, service)
            .map_err(ToolCallError::Execution)?;
        let window =
            read_bounded_log_window(&path, offset, max_lines).map_err(ToolCallError::Execution)?;
        *self
            .log_window_calls_by_job
            .entry(job_id.to_string())
            .or_insert(0) += 1;

        let data = json!({
            "job_id": job_id,
            "service": service,
            "log_offset": offset,
            "bytes_read": window.bytes_read,
            "next_offset": window.next_offset,
            "lines": window.lines,
        });
        Ok(self.record_call(
            "log_window",
            format!("job={job_id} service={service} offset={offset} max_lines={max_lines}"),
            true,
            data,
        ))
    }

    fn tool_extract(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        reject_unknown_keys(
            args,
            &[
                "job_id",
                "service",
                "pattern",
                "name",
                "value_group",
                "x_group",
                "unit",
                "monotone",
            ],
        )?;
        if !self.config.allow_log_windows {
            return Err(ToolCallError::Execution(anyhow!(
                "extract with client-supplied log regex is disabled in default telemetry-only mode; restart with --allow-log-windows to grant explicit consent"
            )));
        }
        let job_id = required_str_arg(args, "job_id")?;
        let service = required_str_arg(args, "service")?;
        let pattern = required_str_arg(args, "pattern")?;
        validate_job_id(job_id).map_err(ToolCallError::InvalidParams)?;
        validate_ident("service", service).map_err(ToolCallError::InvalidParams)?;
        let value_group = optional_u64_arg(args, "value_group")?.unwrap_or(1);
        if value_group == 0 {
            return Err(invalid_params("value_group must be >= 1"));
        }
        let x_group = match optional_u64_arg(args, "x_group")? {
            Some(0) => return Err(invalid_params("x_group must be >= 1")),
            other => other.map(|v| v as usize),
        };
        let rule = ExtractRuleSpec {
            name: optional_str_arg(args, "name")?
                .unwrap_or("extracted_metric")
                .to_string(),
            service: service.to_string(),
            pattern: pattern.to_string(),
            value_group: value_group as usize,
            x_group,
            unit: optional_str_arg(args, "unit")?.map(String::from),
            monotone: optional_bool_arg(args, "monotone")?.unwrap_or(false),
        };
        let path = self
            .resolve_service_log_path(job_id, service)
            .map_err(ToolCallError::Execution)?;
        let file = File::open(&path)
            .with_context(|| format!("failed to open log {}", path.display()))
            .map_err(ToolCallError::Execution)?;
        if !file
            .metadata()
            .map_err(|e| ToolCallError::Execution(e.into()))?
            .is_file()
        {
            return Err(ToolCallError::Execution(anyhow!(
                "policy violation: log path {} is not a regular file",
                path.display()
            )));
        }
        let series = run_extract_rule_bounded(
            BufReader::new(file),
            &rule,
            MAX_EXTRACT_SCAN_BYTES,
            MAX_EXTRACT_SERIES_POINTS,
            scrub_sensitive_log_text,
        )
        .map_err(ToolCallError::Execution)?;
        if rule.monotone && !series.monotone_x {
            return Err(ToolCallError::Execution(anyhow!(
                "extract rule '{}' failed monotonicity check on x-axis",
                rule.name
            )));
        }
        let data = serde_json::to_value(&series).map_err(|e| ToolCallError::Execution(e.into()))?;
        Ok(self.record_call(
            "extract",
            format!("job={job_id} service={service} rule={}", rule.name),
            false,
            data,
        ))
    }
}

struct BoundedCommandOutput {
    status: Option<ExitStatus>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    timed_out: bool,
}

fn spawn_pipe_reader<R: Read + Send + 'static>(mut pipe: R) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = pipe.read_to_end(&mut buf);
        let _ = tx.send(buf);
    });
    rx
}

#[cfg(unix)]
fn kill_process_group(pgid: Option<std::ffi::c_int>) {
    if let Some(pgid) = pgid {
        // SAFETY: `child` was spawned with `process_group(0)` and `pgid > 0`.
        // Either `child` is not yet reaped or a descendant in its group still
        // holds an output pipe open, pinning `pgid` to that process group.
        unsafe {
            kill(-pgid, SIGKILL);
        }
    }
}

/// Runs `cmd` in its own Unix process group with background stdout/stderr pipe
/// draining, killing the entire process group if `timeout` elapses (including
/// if a detached grandchild holds stdout/stderr open past `timeout`).
fn run_command_bounded(
    mut cmd: Command,
    timeout: Duration,
) -> std::io::Result<BoundedCommandOutput> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    let mut child = cmd.spawn()?;
    #[cfg(unix)]
    let pgid = std::ffi::c_int::try_from(child.id())
        .ok()
        .filter(|&p| p > 0);
    let stdout_rx = child.stdout.take().map(spawn_pipe_reader);
    let stderr_rx = child.stderr.take().map(spawn_pipe_reader);

    let deadline = Instant::now() + timeout;
    let mut status = None;
    let mut timed_out = false;
    let mut poll_ms = 2u64;
    loop {
        match child.try_wait()? {
            Some(s) => {
                status = Some(s);
                break;
            }
            None => {
                let now = Instant::now();
                if now >= deadline {
                    timed_out = true;
                    #[cfg(unix)]
                    kill_process_group(pgid);
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                let remaining = deadline.saturating_duration_since(now);
                std::thread::sleep(remaining.min(Duration::from_millis(poll_ms)));
                poll_ms = (poll_ms * 2).min(20);
            }
        }
    }

    let mut drain = |rx: Option<mpsc::Receiver<Vec<u8>>>| -> Vec<u8> {
        let Some(rx) = rx else {
            return Vec::new();
        };
        let wait = if timed_out {
            PIPE_DRAIN_GRACE
        } else {
            deadline.saturating_duration_since(Instant::now())
        };
        match rx.recv_timeout(wait) {
            Ok(bytes) => bytes,
            Err(_) => {
                if !timed_out {
                    timed_out = true;
                    #[cfg(unix)]
                    kill_process_group(pgid);
                }
                rx.recv_timeout(PIPE_DRAIN_GRACE).unwrap_or_default()
            }
        }
    };
    let stdout = drain(stdout_rx);
    let stderr = drain(stderr_rx);

    Ok(BoundedCommandOutput {
        status,
        stdout,
        stderr,
        timed_out,
    })
}

/// Encodes a service name into core's tracked log filename (`api-worker` ->
/// `api_x2d_worker.log`), matching `src/domain.rs:service_token` and
/// `src/tracked_paths.rs:log_file_name_for_service`.
#[must_use]
pub fn encode_service_log_filename(service: &str) -> String {
    let mut token = String::new();
    for byte in service.bytes() {
        if byte.is_ascii_alphanumeric() {
            token.push(byte as char);
        } else {
            token.push_str(&format!("_x{byte:02x}_"));
        }
    }
    format!("{token}.log")
}

fn is_plain_numeric_value(raw: &str) -> bool {
    if raw.starts_with('"') || raw.starts_with('\'') {
        return false;
    }
    let trimmed = raw.trim_end_matches([',', ';', '}', ']', ')']);
    if trimmed.is_empty() {
        return false;
    }
    static NUM_RE: OnceLock<Regex> = OnceLock::new();
    let re = NUM_RE.get_or_init(|| {
        Regex::new(r"^[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$").unwrap()
    });
    re.is_match(trimmed)
}

/// Scrubs common credential tokens, Bearer / Authorization headers, URI
/// basic-auth passwords, CLI credential flags, and sensitive `KEY=VAL` /
/// `KEY: VAL` assignments from log text before regex scanning or returning
/// log windows, while preserving plain numeric `token_*` telemetry metrics.
#[must_use]
pub fn scrub_sensitive_log_text(text: &str) -> String {
    struct ScrubRules {
        fixed: Vec<(Regex, &'static str)>,
        token_prefixed_kv: Regex,
    }

    static RULES: OnceLock<ScrubRules> = OnceLock::new();
    let rules = RULES.get_or_init(|| {
        // Keep outer regex case-sensitive so camelCase boundaries ([a-z0-9]Token,
        // auth[A-Z]) stay exact and benign keys like `author` are never scrubbed.
        const SENSITIVE_KEY_NO_AUTHZ: &str = concat!(
            r"(?:",
            r"[A-Za-z0-9_-]*(?i:SECRET|PASSWORD|PASSWD|API[-_]?KEY|ACCESS[-_]?KEY|PRIVATE[-_]?KEY|CREDENTIAL|COOKIE|BEARER)[A-Za-z0-9_-]*",
            r"|(?:[A-Za-z0-9_-]*[_-])?(?i:TOKEN)",
            r"|[A-Za-z0-9_-]*[a-z0-9]Token",
            r"|(?:[A-Za-z0-9_-]*[_-])?(?i:AUTH|SESSION)(?:[_-][A-Za-z0-9_-]*)?",
            r"|[A-Za-z0-9_-]*[a-z0-9](?:Auth|Session)(?:[A-Z][A-Za-z0-9_-]*|[_-][A-Za-z0-9_-]*)?",
            r"|(?i:AUTH|SESSION)[A-Z][A-Za-z0-9_-]*",
            r")"
        );
        const SENSITIVE_KEY_WITH_AUTHZ: &str = concat!(
            r"(?:",
            r"[A-Za-z0-9_-]*(?i:SECRET|PASSWORD|PASSWD|API[-_]?KEY|ACCESS[-_]?KEY|PRIVATE[-_]?KEY|CREDENTIAL|COOKIE|BEARER)[A-Za-z0-9_-]*",
            r"|(?:[A-Za-z0-9_-]*[_-])?(?i:TOKEN)",
            r"|[A-Za-z0-9_-]*[a-z0-9]Token",
            r"|(?:[A-Za-z0-9_-]*[_-])?(?i:AUTH|AUTHORIZATION|SESSION)(?:[_-][A-Za-z0-9_-]*)?",
            r"|[A-Za-z0-9_-]*[a-z0-9](?:Auth|Session)(?:[A-Z][A-Za-z0-9_-]*|[_-][A-Za-z0-9_-]*)?",
            r"|(?i:AUTH|SESSION)[A-Z][A-Za-z0-9_-]*",
            r")"
        );
        const TOKEN_PREFIXED_KEY: &str = concat!(
            r"(?:",
            r"(?:[A-Za-z0-9_-]*[_-])?(?i:TOKEN)[_-][A-Za-z0-9_-]+",
            r"|(?:[A-Za-z0-9_-]*[_-])?(?i:TOKEN)[A-Z][A-Za-z0-9_-]*",
            r")"
        );
        const CLI_FLAG: &str = r"--(?:[A-Za-z0-9_.-]*\.)?(?:bearer[-_]?token|token|password|passwd|secret|api[-_]?key|access[-_]?key|auth[-_]?token|client[-_]?secret)";
        const VAL: &str = r#"(?:'[^']*(?:'|$)|"(?:[^"\\]|\\.)*(?:"|$)|[^\s"'`]+)"#;

        let gh = r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b";
        let uri_cred = r#"([A-Za-z][A-Za-z0-9+.-]*://[^/\s:@"'`<>]*:)([^/\s@"'`<>]+)(@)"#;
        let auth_header = format!(
            r#"(["']?\b(?:[A-Za-z0-9_-]*[_-])?(?i:AUTHORIZATION)["']?\s*:\s*(?:(?i:Bearer|Basic|Digest|Token)\s+)?)({VAL})"#
        );
        let cli_sq_eq = format!(r"(?i)'({CLI_FLAG}\s*=\s*)[^']*(?:'|$)");
        let cli_dq_eq = format!(r#"(?i)"({CLI_FLAG}\s*=\s*)(?:[^"\\]|\\.)*(?:"|$)"#);
        let cli_eq = format!(r"(?i)({CLI_FLAG}\s*=\s*)({VAL})");
        let cli_sp = format!(r#"(?i)((?:'{CLI_FLAG}'|"{CLI_FLAG}"|{CLI_FLAG})\s+)({VAL})"#);
        let sq = format!(r"'({SENSITIVE_KEY_WITH_AUTHZ}\s*=\s*)[^']*(?:'|$)");
        let dq = format!(r#""({SENSITIVE_KEY_WITH_AUTHZ}\s*=\s*)(?:[^"\\]|\\.)*(?:"|$)"#);
        let kv_eq = format!(r"\b({SENSITIVE_KEY_WITH_AUTHZ}\s*=\s*)({VAL})");
        let kv_colon = format!(r#"(["']?\b{SENSITIVE_KEY_NO_AUTHZ}["']?\s*:\s*)({VAL})"#);
        let token_prefixed_kv = format!(
            r#"(["']?\b{TOKEN_PREFIXED_KEY}["']?(?:\s*=\s*|\s*:\s*))({VAL})"#
        );

        let specs: [(&str, &'static str); 15] = [
            (r"\bhf_[A-Za-z0-9]{20,}\b", "<redacted>"),
            (gh, "<redacted>"),
            (r"\bAKIA[0-9A-Z]{16}\b", "<redacted>"),
            (r"\bsk-[A-Za-z0-9_-]{20,}\b", "<redacted>"),
            (r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}", "Bearer <redacted>"),
            (&auth_header, "${1}<redacted>"),
            (uri_cred, "$1<redacted>$3"),
            (&cli_sq_eq, "'${1}<redacted>'"),
            (&cli_dq_eq, "\"${1}<redacted>\""),
            (&cli_eq, "${1}<redacted>"),
            (&cli_sp, "${1}<redacted>"),
            (&sq, "'${1}<redacted>'"),
            (&dq, "\"${1}<redacted>\""),
            (&kv_eq, "${1}<redacted>"),
            (&kv_colon, "${1}<redacted>"),
        ];
        ScrubRules {
            fixed: specs
                .into_iter()
                .map(|(pat, rep)| (Regex::new(pat).unwrap(), rep))
                .collect(),
            token_prefixed_kv: Regex::new(&token_prefixed_kv).unwrap(),
        }
    });

    let mut out = text.to_string();
    for (re, replacement) in &rules.fixed {
        if re.is_match(&out) {
            out = re.replace_all(&out, *replacement).into_owned();
        }
    }
    if rules.token_prefixed_kv.is_match(&out) {
        out = rules
            .token_prefixed_kv
            .replace_all(&out, |caps: &Captures<'_>| {
                let val = &caps[2];
                if is_plain_numeric_value(val) {
                    caps[0].to_string()
                } else {
                    format!("{}<redacted>", &caps[1])
                }
            })
            .into_owned();
    }
    out
}

struct CliErrorEnvelope {
    code: String,
    message: String,
    remediation: Option<String>,
    exit_code: Option<i64>,
}

fn is_valid_error_code(code: &str) -> bool {
    !code.is_empty()
        && code.len() <= 96
        && code.split("::").all(|seg| {
            !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
}

/// Extracts the final structured NDJSON error envelope written by `hpc-compose
/// --format json` on stderr (`CliErrorNotice`), ignoring arbitrary unstructured
/// text so raw stderr never leaks private data.
fn parse_cli_error_envelope(stderr: &[u8]) -> Option<CliErrorEnvelope> {
    let text = std::str::from_utf8(stderr).ok()?;
    for line in text.lines().rev() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') || !trimmed.ends_with('}') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<JsonValue>(trimmed) else {
            continue;
        };
        if val.get("level").and_then(JsonValue::as_str) != Some("error") {
            continue;
        }
        let Some(code) = val
            .get("code")
            .and_then(JsonValue::as_str)
            .filter(|c| is_valid_error_code(c))
        else {
            continue;
        };
        let Some(message) = val
            .get("message")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|m| !m.is_empty())
        else {
            continue;
        };
        let remediation = val
            .get("remediation")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .map(str::to_string);
        let exit_code = val.get("exit_code").and_then(JsonValue::as_i64);
        return Some(CliErrorEnvelope {
            code: code.to_string(),
            message: message.to_string(),
            remediation,
            exit_code,
        });
    }
    None
}

/// Scrubs credentials, private host paths, and control characters from a
/// structured CLI error string before forwarding it to an MCP client.
fn sanitize_cli_error_text(raw: &str) -> String {
    static UNIX_PATH_RE: OnceLock<Regex> = OnceLock::new();
    static WIN_PATH_RE: OnceLock<Regex> = OnceLock::new();
    let unix_re = UNIX_PATH_RE.get_or_init(|| {
        Regex::new(r#"(?P<prefix>^|[\s'"(=:,])/(?:[A-Za-z0-9._@+-]+/)+[A-Za-z0-9._@+-]*"#).unwrap()
    });
    let win_re = WIN_PATH_RE.get_or_init(|| Regex::new(r#"[A-Za-z]:\\[^\s'"`,;)]+"#).unwrap());

    let scrubbed = scrub_sensitive_log_text(raw);
    let no_unix = unix_re.replace_all(&scrubbed, "${prefix}<path>");
    let no_paths = win_re.replace_all(&no_unix, "<path>");
    let mut clean = String::with_capacity(no_paths.len().min(240));
    let mut prev_space = false;
    for ch in no_paths.chars() {
        if ch.is_control() {
            if !prev_space && !clean.is_empty() {
                clean.push(' ');
                prev_space = true;
            }
            continue;
        }
        if ch.is_whitespace() {
            if !prev_space && !clean.is_empty() {
                clean.push(' ');
                prev_space = true;
            }
        } else {
            clean.push(ch);
            prev_space = false;
        }
        if clean.len() >= 240 {
            break;
        }
    }
    clean.trim().to_string()
}

fn format_cli_failure(argv: &[String], status: std::process::ExitStatus, stderr: &[u8]) -> String {
    let subcmd = argv.first().map(String::as_str).unwrap_or("command");
    let Some(envelope) = parse_cli_error_envelope(stderr) else {
        return format!(
            "hpc-compose {subcmd} failed ({status}). Run it locally to inspect private diagnostics."
        );
    };

    let msg = sanitize_cli_error_text(&envelope.message);
    let remediation = envelope
        .remediation
        .as_deref()
        .map(sanitize_cli_error_text)
        .filter(|s| !s.is_empty());

    let lower = envelope.message.to_ascii_lowercase();
    let extra_hint = if (lower.contains("no tracked job")
        || lower.contains("tracked job") && lower.contains("not found")
        || lower.contains("unknown job"))
        && argv.iter().any(|a| a == "--job-id" || a == "--jobs")
    {
        Some("Call the `fleet` tool to list tracked job IDs.")
    } else if argv.iter().any(|a| a == "--against-spec")
        && (lower.contains("compose")
            || lower.contains("spec")
            || lower.contains("no such file")
            || lower.contains("not found"))
    {
        Some("`drift` requires `--compose-file` / `-f` or a `compose.yaml` in the project root.")
    } else if lower.contains("controlmaster")
        || lower.contains("mux-only")
        || lower.contains("remote login")
    {
        Some("No open SSH ControlMaster session; run `hpc-compose remote login` locally first.")
    } else {
        None
    };

    let exit_label = envelope
        .exit_code
        .or_else(|| status.code().map(i64::from))
        .map_or_else(|| status.to_string(), |c| format!("exit {c}"));

    let mut out = format!(
        "hpc-compose {subcmd} failed ({exit_label}, {}): {msg}",
        envelope.code
    );
    if let Some(rem) = remediation {
        if !out.ends_with('.') {
            out.push('.');
        }
        out.push(' ');
        out.push_str(&rem);
    }
    if let Some(hint) = extra_hint
        && !out
            .to_ascii_lowercase()
            .contains(&hint.to_ascii_lowercase())
    {
        if !out.ends_with('.') {
            out.push('.');
        }
        out.push(' ');
        out.push_str(hint);
    }
    scrub_sensitive_log_text(&out)
}

fn validate_confined_regular_file(canonical_base: &Path, candidate: &Path) -> Result<PathBuf> {
    let canonical = candidate.canonicalize().with_context(|| {
        format!(
            "policy violation: cannot safely resolve path {}",
            candidate.display()
        )
    })?;
    if !canonical.starts_with(canonical_base) {
        bail!(
            "policy violation: resolved path '{}' escapes allowed root '{}'",
            canonical.display(),
            canonical_base.display()
        );
    }
    let meta = fs::metadata(&canonical)
        .with_context(|| format!("failed to stat {}", canonical.display()))?;
    if !meta.is_file() {
        bail!(
            "policy violation: path '{}' is not a regular file",
            canonical.display()
        );
    }
    Ok(canonical)
}

fn escape_json_pointer(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

fn rpc_error(id: JsonValue, code: i64, message: &str) -> JsonValue {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

fn invalid_params(message: impl std::fmt::Display) -> ToolCallError {
    ToolCallError::InvalidParams(anyhow!("{message}"))
}

fn reject_unknown_keys(
    args: &JsonValue,
    allowed: &[&str],
) -> std::result::Result<(), ToolCallError> {
    if let Some(obj) = args.as_object() {
        for key in obj.keys() {
            if !allowed.contains(&key.as_str()) {
                return Err(invalid_params(format!("unknown parameter '{key}'")));
            }
        }
    }
    Ok(())
}

fn optional_str_arg<'a>(
    args: &'a JsonValue,
    key: &str,
) -> std::result::Result<Option<&'a str>, ToolCallError> {
    match args.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(v) => v.as_str().map(Some).ok_or_else(|| {
            ToolCallError::InvalidParams(anyhow!("parameter '{key}' must be a string"))
        }),
    }
}

fn required_str_arg<'a>(
    args: &'a JsonValue,
    key: &str,
) -> std::result::Result<&'a str, ToolCallError> {
    optional_str_arg(args, key)?
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ToolCallError::InvalidParams(anyhow!("missing required string parameter '{key}'"))
        })
}

fn optional_u64_arg(
    args: &JsonValue,
    key: &str,
) -> std::result::Result<Option<u64>, ToolCallError> {
    match args.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(v) => v.as_u64().map(Some).ok_or_else(|| {
            ToolCallError::InvalidParams(anyhow!(
                "parameter '{key}' must be a non-negative integer"
            ))
        }),
    }
}

fn optional_bool_arg(
    args: &JsonValue,
    key: &str,
) -> std::result::Result<Option<bool>, ToolCallError> {
    match args.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(v) => v.as_bool().map(Some).ok_or_else(|| {
            ToolCallError::InvalidParams(anyhow!("parameter '{key}' must be a boolean"))
        }),
    }
}

/// Check the envelope and target before the response reaches the session
/// ledger. A failed parse must not expose child diagnostics or the raw body.
fn check_cli_response(argv: &[String], data: &mut JsonValue) -> Result<()> {
    let command = argv[0].as_str();
    if data["schema_version"] != 1 {
        bail!("missing or unsupported hpc-compose {command} schema version");
    }
    let arg = |key| {
        argv.windows(2)
            .find(|pair| pair[0] == key)
            .map(|p| p[1].as_str())
    };
    let valid_id = |id: &JsonValue| {
        id.as_str().is_some_and(|id| {
            validate_job_id(id).is_ok() && arg("--job-id").is_none_or(|target| target == id)
        })
    };
    let valid = match command {
        "jobs" => data["jobs"]
            .as_array()
            .is_some_and(|jobs| jobs.iter().all(|job| valid_id(&job["job_id"]))),
        "status" => {
            retain_observation_metadata(data);
            valid_id(&data["record"]["job_id"]) && data["scheduler"].is_object()
        }
        "stats" => {
            retain_observation_metadata(data);
            valid_id(&data["job_id"])
                && data["scheduler"].is_object()
                && (data["record"].is_null() || data["record"]["job_id"] == data["job_id"])
        }
        "events" => valid_id(&data["job_id"]) && data["events"].is_array(),
        "diff" if arg("--jobs").is_some() => {
            let ids = arg("--jobs").unwrap_or_default();
            let ordered = data["runs"].as_array().is_some_and(|runs| {
                runs.iter()
                    .map(|run| run["job_id"].as_str())
                    .eq(ids.split(',').map(Some))
            });
            let columns = ids.split(',').count();
            ordered
                && data["rows"].as_array().is_some_and(|rows| {
                    rows.iter().all(|row| {
                        row["section"].is_string()
                            && row["path"].is_string()
                            && row["values"].as_array().is_some_and(|cells| {
                                cells.len() == columns
                                    && cells.iter().all(|v| v.is_string() || v.is_null())
                            })
                    })
                })
        }
        "diff" => {
            valid_id(&data["job_id"])
                && ["config_changes", "resource_changes"]
                    .into_iter()
                    .all(|field| {
                        data[field].as_array().is_some_and(|changes| {
                            changes.iter().all(|change| change["path"].is_string())
                        })
                    })
        }
        _ => false,
    };
    if !valid {
        bail!("invalid hpc-compose {command} response or mismatched job ID");
    }
    if command == "diff" {
        retain_comparison_metadata(data);
    }
    Ok(())
}

/// Older CLIs may compare whole environments, command lines or staged URIs.
/// Preserve changed fields and presence per run without sending their contents.
fn retain_comparison_metadata(data: &mut JsonValue) {
    for field in ["config_changes", "resource_changes"] {
        if let Some(changes) = data.get_mut(field).and_then(JsonValue::as_array_mut) {
            for change in changes {
                let path = change["path"].as_str().unwrap_or_default();
                if field == "config_changes"
                    || path.ends_with(".command")
                    || path.ends_with(".image")
                {
                    *change = json!({"path": path});
                }
            }
        }
    }
    if let Some(rows) = data.get_mut("rows").and_then(JsonValue::as_array_mut) {
        rows.retain(|row| {
            !row["path"]
                .as_str()
                .is_some_and(|path| path.starts_with("provenance.staged_inputs."))
        });
        for row in rows {
            let path = row["path"].as_str().unwrap_or_default();
            if (row["section"] == "config"
                || path.ends_with(".command")
                || path.ends_with(".image")
                || path.starts_with("provenance.image_refs.")
                || path == "provenance.git.branch")
                && let Some(values) = row["values"].as_array_mut()
            {
                for value in values.iter_mut().filter(|v| !v.is_null()) {
                    *value = json!("<redacted>");
                }
            }
        }
    }
}

/// The CLI can be an older local or remote installation. Project its private
/// submission record before hashing, retaining or returning any tool result.
/// Consent to log windows does not extend to launch arguments or config.
fn retain_observation_metadata(data: &mut JsonValue) {
    let Some(record) = data.get_mut("record") else {
        return;
    };
    let Some(fields) = record.as_object_mut() else {
        *record = JsonValue::Null;
        return;
    };
    fields.retain(|name, _| {
        matches!(
            name.as_str(),
            "schema_version"
                | "job_id"
                | "kind"
                | "backend"
                | "submitted_at"
                | "service_name"
                | "requested_walltime"
                | "slurm_array"
                | "script_sha256"
        )
    });
}

fn resolve_confined_candidate(candidate: &Path) -> Option<PathBuf> {
    let mut current = PathBuf::new();
    let mut tail: Vec<&std::ffi::OsStr> = Vec::new();
    for comp in candidate.components() {
        match comp {
            Component::Prefix(p) => {
                if !tail.is_empty() {
                    return None;
                }
                current.push(p.as_os_str());
            }
            Component::RootDir => {
                if !tail.is_empty() {
                    return None;
                }
                current.push(comp.as_os_str());
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if tail.pop().is_none() {
                    if !current.pop() {
                        return None;
                    }
                    if let Ok(canon) = current.canonicalize() {
                        current = canon;
                    }
                }
            }
            Component::Normal(seg) => {
                if tail.is_empty() {
                    let next = current.join(seg);
                    match next.canonicalize() {
                        Ok(canon) => current = canon,
                        Err(_) => {
                            // Fail closed on dangling symlinks or unreadable symlink targets.
                            if fs::symlink_metadata(&next).is_ok_and(|m| m.file_type().is_symlink())
                            {
                                return None;
                            }
                            tail.push(seg);
                        }
                    }
                } else {
                    tail.push(seg);
                }
            }
        }
    }
    for seg in tail {
        current.push(seg);
    }
    if current
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    Some(current)
}

fn path_starts_with_root(candidate: &Path, _root: &Path, canonical_root: &Path) -> bool {
    let resolved_root = canonical_root
        .canonicalize()
        .ok()
        .or_else(|| resolve_confined_candidate(canonical_root))
        .unwrap_or_else(|| canonical_root.to_path_buf());
    let full_candidate = if candidate.is_relative() {
        resolved_root.join(candidate)
    } else {
        candidate.to_path_buf()
    };
    if let Ok(canon) = full_candidate.canonicalize() {
        return canon.starts_with(&resolved_root);
    }
    resolve_confined_candidate(&full_candidate)
        .is_some_and(|resolved| resolved.starts_with(&resolved_root))
}

/// Returns `true` when `job` belongs under `project_root`. Entries that carry
/// no host path fields (for example synthetic unit fixtures) are retained.
fn job_within_project_root(job: &JsonValue, project_root: &Path, canonical_root: &Path) -> bool {
    let mut saw_any_path = false;
    for key in ["compose_file", "submit_dir", "compose_metadata_root"] {
        if let Some(raw) = job
            .get(key)
            .and_then(JsonValue::as_str)
            .filter(|s| !s.is_empty())
        {
            saw_any_path = true;
            if path_starts_with_root(Path::new(raw), project_root, canonical_root) {
                return true;
            }
        }
    }
    !saw_any_path
}

fn short_name_from_job(job: &JsonValue) -> Option<String> {
    if let Some(name) = job
        .get("display_name")
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(name.to_string());
    }
    let compose = job.get("compose_file").and_then(JsonValue::as_str)?;
    let path = Path::new(compose);
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty());
    match stem {
        Some(stem) if !matches!(stem, "compose" | "hpc-compose") => Some(stem.to_string()),
        _ => path
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .or(stem)
            .map(str::to_string),
    }
}

/// Projects one `jobs list --with-status` entry down to a compact fleet card
/// (id, name, state, attention headline, age, walltime, compact failure brief)
/// so large fleets do not blow up agent context windows.
fn project_fleet_job(job: &JsonValue, allow_log_windows: bool) -> (JsonValue, bool) {
    let mut out = serde_json::Map::new();
    let mut included_log_text = false;

    if let Some(id) = job.get("job_id") {
        out.insert("job_id".into(), id.clone());
    }
    if let Some(name) = short_name_from_job(job) {
        out.insert("display_name".into(), json!(name));
    }
    for key in [
        "kind",
        "backend",
        "is_latest",
        "submitted_at",
        "age_seconds",
        "scheduler_state",
        "scheduler_terminal",
        "active_phase",
        "wall_elapsed_seconds",
        "wall_limit_seconds",
    ] {
        if let Some(val) = job.get(key)
            && !val.is_null()
        {
            out.insert(key.into(), val.clone());
        }
    }
    if let Some(attn) = job.get("attention").and_then(JsonValue::as_object) {
        if let Some(level) = attn.get("level").filter(|v| !v.is_null()) {
            out.insert("attention_level".into(), level.clone());
        }
        if let Some(headline) = attn.get("headline").filter(|v| !v.is_null()) {
            out.insert("attention_headline".into(), headline.clone());
        }
    }
    if let Some(failure) = job.get("failure").and_then(JsonValue::as_object) {
        let mut compact_failure = serde_json::Map::new();
        for key in [
            "scheduler_state",
            "exit_code",
            "first_failure_service",
            "likely_cause",
        ] {
            if let Some(val) = failure.get(key)
                && !val.is_null()
            {
                compact_failure.insert(key.into(), val.clone());
            }
        }
        if allow_log_windows && let Some(JsonValue::String(line)) = failure.get("error_log_line") {
            compact_failure.insert(
                "error_log_line".into(),
                JsonValue::String(scrub_sensitive_log_text(line)),
            );
            included_log_text = true;
        }
        if !compact_failure.is_empty() {
            out.insert("failure".into(), JsonValue::Object(compact_failure));
        }
    }

    (JsonValue::Object(out), included_log_text)
}

/// Concise human-readable summary placed in MCP `content[0].text` while the
/// full structured payload lives exclusively in `structuredContent`.
fn summarize_tool_call_text(name: &str, envelope: &JsonValue) -> String {
    let call_id = envelope
        .get("call_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("c?");
    let data = &envelope["data"];
    match name {
        "fleet" => {
            let total = data.get("total").and_then(JsonValue::as_u64).unwrap_or(0);
            let returned = data
                .get("returned")
                .and_then(JsonValue::as_u64)
                .or_else(|| {
                    data.get("jobs")
                        .and_then(JsonValue::as_array)
                        .map(|a| a.len() as u64)
                })
                .unwrap_or(0);
            let truncated = data
                .get("truncated")
                .and_then(JsonValue::as_bool)
                .unwrap_or(false);
            let next = data.get("next_cursor").and_then(JsonValue::as_str);
            let preview: Vec<String> = data
                .get("jobs")
                .and_then(JsonValue::as_array)
                .map(|jobs| {
                    jobs.iter()
                        .take(3)
                        .filter_map(|job| {
                            let id = job.get("job_id").and_then(JsonValue::as_str)?;
                            let state = job
                                .get("scheduler_state")
                                .and_then(JsonValue::as_str)
                                .unwrap_or("unknown");
                            Some(format!("{id} ({state})"))
                        })
                        .collect()
                })
                .unwrap_or_default();
            let mut summary = format!("fleet ({call_id}): returned {returned} of {total} job(s)");
            if truncated {
                if let Some(cursor) = next {
                    summary.push_str(&format!(" (truncated; next_cursor={cursor})"));
                } else {
                    summary.push_str(" (truncated)");
                }
            }
            if !preview.is_empty() {
                summary.push_str(&format!(" — {}", preview.join(", ")));
            }
            summary
        }
        "status" => {
            let id = data
                .pointer("/record/job_id")
                .and_then(JsonValue::as_str)
                .unwrap_or("?");
            let state = data
                .pointer("/scheduler/state")
                .and_then(JsonValue::as_str)
                .unwrap_or("unknown");
            let headline = data
                .pointer("/attention/headline")
                .and_then(JsonValue::as_str);
            match headline {
                Some(h) if !h.is_empty() => {
                    format!("status ({call_id}): job {id} {state} — {h}")
                }
                _ => format!("status ({call_id}): job {id} {state}"),
            }
        }
        "stats" => {
            let id = data
                .get("job_id")
                .and_then(JsonValue::as_str)
                .unwrap_or("?");
            let state = data
                .pointer("/scheduler/state")
                .and_then(JsonValue::as_str)
                .unwrap_or("unknown");
            let mut parts = Vec::new();
            if let Some(wall) = data
                .pointer("/summary/wall_seconds")
                .and_then(JsonValue::as_f64)
            {
                parts.push(format!("wall={wall:.0}s"));
            }
            if let Some(wh) = data
                .pointer("/summary/gpu_energy_wh")
                .and_then(JsonValue::as_f64)
            {
                parts.push(format!("gpu_energy={wh:.2}Wh"));
            }
            if let Some(cov) = data
                .pointer("/summary/coverage_ratio")
                .and_then(JsonValue::as_f64)
            {
                parts.push(format!("coverage={:.1}%", cov * 100.0));
            }
            if parts.is_empty() {
                format!("stats ({call_id}): job {id} {state}")
            } else {
                format!("stats ({call_id}): job {id} {state} ({})", parts.join(", "))
            }
        }
        "compare" => {
            let runs: Vec<&str> = data
                .get("runs")
                .and_then(JsonValue::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|r| r.get("job_id").and_then(JsonValue::as_str))
                        .collect()
                })
                .unwrap_or_default();
            let row_count = data
                .get("rows")
                .and_then(JsonValue::as_array)
                .map_or(0, Vec::len);
            format!(
                "compare ({call_id}): {} run(s) [{}], {row_count} diff row(s)",
                runs.len(),
                runs.join(", ")
            )
        }
        "drift" => {
            let id = data
                .get("job_id")
                .and_then(JsonValue::as_str)
                .unwrap_or("?");
            let cfg = data
                .get("config_changes")
                .and_then(JsonValue::as_array)
                .map_or(0, Vec::len);
            let res = data
                .get("resource_changes")
                .and_then(JsonValue::as_array)
                .map_or(0, Vec::len);
            format!(
                "drift ({call_id}): job {id} — {cfg} config change(s), {res} resource change(s)"
            )
        }
        "events" => {
            let id = data
                .get("job_id")
                .and_then(JsonValue::as_str)
                .unwrap_or("?");
            let count = data
                .get("events")
                .and_then(JsonValue::as_array)
                .map_or(0, Vec::len);
            let truncated = data
                .get("truncated")
                .and_then(JsonValue::as_bool)
                .unwrap_or(false);
            if truncated {
                format!("events ({call_id}): job {id} — {count} event(s) (truncated)")
            } else {
                format!("events ({call_id}): job {id} — {count} event(s)")
            }
        }
        "log_window" => {
            let id = data
                .get("job_id")
                .and_then(JsonValue::as_str)
                .unwrap_or("?");
            let svc = data
                .get("service")
                .and_then(JsonValue::as_str)
                .unwrap_or("?");
            let count = data
                .get("lines")
                .and_then(JsonValue::as_array)
                .map_or(0, Vec::len);
            let next = data
                .get("next_offset")
                .and_then(JsonValue::as_u64)
                .unwrap_or(0);
            format!(
                "log_window ({call_id}): job {id} service {svc} — {count} line(s), next_offset={next}"
            )
        }
        "extract" => {
            let rule = data
                .get("rule_name")
                .or_else(|| data.get("name"))
                .and_then(JsonValue::as_str)
                .unwrap_or("extracted_metric");
            let count = data
                .get("matched_count")
                .and_then(JsonValue::as_u64)
                .unwrap_or(0);
            format!("extract ({call_id}): rule '{rule}' — {count} matched point(s)")
        }
        _ => format!("{name} ({call_id}): ok (see structuredContent)"),
    }
}

#[cfg(test)]
fn strip_fleet_error_log_lines(data: &mut JsonValue) {
    if let Some(jobs) = data.get_mut("jobs").and_then(JsonValue::as_array_mut) {
        for job in jobs {
            if let Some(failure) = job.get_mut("failure").and_then(JsonValue::as_object_mut) {
                failure.remove("error_log_line");
            }
        }
    }
    if let Some(profiles) = data
        .get_mut("profile_results")
        .and_then(JsonValue::as_array_mut)
    {
        for prof in profiles {
            if let Some(jobs) = prof.get_mut("jobs").and_then(JsonValue::as_array_mut) {
                for job in jobs {
                    if let Some(failure) = job.get_mut("failure").and_then(JsonValue::as_object_mut)
                    {
                        failure.remove("error_log_line");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
fn scrub_fleet_error_log_lines(data: &mut JsonValue) -> bool {
    let mut included_log_text = false;
    let mut scrub_entry = |job: &mut JsonValue| {
        if let Some(failure) = job.get_mut("failure").and_then(JsonValue::as_object_mut) {
            match failure.get("error_log_line") {
                Some(JsonValue::String(line)) => {
                    let clean = scrub_sensitive_log_text(line);
                    failure.insert("error_log_line".to_string(), JsonValue::String(clean));
                    included_log_text = true;
                }
                Some(JsonValue::Null) | None => {}
                Some(_) => {
                    failure.remove("error_log_line");
                }
            }
        }
    };
    if let Some(jobs) = data.get_mut("jobs").and_then(JsonValue::as_array_mut) {
        for job in jobs {
            scrub_entry(job);
        }
    }
    if let Some(profiles) = data
        .get_mut("profile_results")
        .and_then(JsonValue::as_array_mut)
    {
        for prof in profiles {
            if let Some(jobs) = prof.get_mut("jobs").and_then(JsonValue::as_array_mut) {
                for job in jobs {
                    scrub_entry(job);
                }
            }
        }
    }
    included_log_text
}

fn list_jobs_from_archive_root(
    archive_root: &Path,
    limit: usize,
    offset: usize,
) -> Result<JsonValue> {
    let canonical_root = archive_root.canonicalize().with_context(|| {
        format!(
            "failed to canonicalize archive_root {}",
            archive_root.display()
        )
    })?;
    if !canonical_root.is_dir() {
        bail!(
            "archive_root '{}' is not a directory",
            canonical_root.display()
        );
    }

    let mut record_paths: Vec<PathBuf> = Vec::new();
    for jobs_dir in [
        canonical_root.join(".hpc-compose").join("jobs"),
        canonical_root.join("jobs"),
    ] {
        if let Ok(entries) = fs::read_dir(&jobs_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) == Some("json") {
                    record_paths.push(path);
                }
            }
        }
    }
    if canonical_root.join("record.json").exists() {
        record_paths.push(canonical_root.join("record.json"));
    }
    if let Ok(entries) = fs::read_dir(&canonical_root) {
        for entry in entries.flatten() {
            let candidate = entry.path().join("record.json");
            if candidate.exists() {
                record_paths.push(candidate);
            }
        }
    }

    let mut by_job_id: BTreeMap<String, (u64, JsonValue)> = BTreeMap::new();
    for path in record_paths {
        let Ok(confined) = validate_confined_regular_file(&canonical_root, &path) else {
            continue;
        };
        let Ok(raw) = fs::read_to_string(&confined) else {
            continue;
        };
        let Ok(rec) = serde_json::from_str::<JsonValue>(&raw) else {
            continue;
        };
        let Some(job_id) = rec.get("job_id").and_then(JsonValue::as_str) else {
            continue;
        };
        if validate_job_id(job_id).is_err() {
            continue;
        }
        let submitted_at = rec
            .get("submitted_at")
            .and_then(JsonValue::as_u64)
            .unwrap_or(0);
        let kind = rec
            .get("kind")
            .and_then(JsonValue::as_str)
            .unwrap_or("main");
        let backend = rec
            .get("backend")
            .and_then(JsonValue::as_str)
            .unwrap_or("slurm");
        let wall_limit_seconds = rec
            .pointer("/requested_walltime/seconds")
            .and_then(JsonValue::as_u64);
        let display_name = extract_archive_display_name(&rec);

        let mut scheduler_state: Option<String> = None;
        let mut wall_elapsed_seconds: Option<u64> = None;
        let mut runtime_present = false;
        for runtime_dir in [
            canonical_root.join(".hpc-compose").join(job_id),
            canonical_root.join(job_id),
        ] {
            if let Ok(canon_dir) = runtime_dir.canonicalize()
                && canon_dir.starts_with(&canonical_root)
                && canon_dir.is_dir()
            {
                runtime_present = true;
                let state_path = canon_dir.join("state.json");
                if let Ok(confined_state) =
                    validate_confined_regular_file(&canonical_root, &state_path)
                    && let Ok(state_raw) = fs::read_to_string(&confined_state)
                    && let Ok(state_json) = serde_json::from_str::<JsonValue>(&state_raw)
                {
                    scheduler_state = state_json
                        .get("job_status")
                        .and_then(JsonValue::as_str)
                        .map(|s| s.to_ascii_uppercase());
                    if let (Some(start), Some(end)) = (
                        state_json.get("job_started_at").and_then(JsonValue::as_u64),
                        state_json
                            .get("job_finished_at")
                            .and_then(JsonValue::as_u64),
                    ) {
                        wall_elapsed_seconds = Some(end.saturating_sub(start));
                    }
                }
                break;
            }
        }

        let mut entry = serde_json::Map::new();
        entry.insert("job_id".into(), json!(job_id));
        if let Some(name) = display_name {
            entry.insert("display_name".into(), json!(name));
        }
        entry.insert("kind".into(), json!(kind));
        entry.insert("backend".into(), json!(backend));
        entry.insert("submitted_at".into(), json!(submitted_at));
        if let Some(state) = scheduler_state {
            entry.insert("scheduler_state".into(), json!(state));
        }
        if let Some(elapsed) = wall_elapsed_seconds {
            entry.insert("wall_elapsed_seconds".into(), json!(elapsed));
        }
        if let Some(limit_s) = wall_limit_seconds {
            entry.insert("wall_limit_seconds".into(), json!(limit_s));
        }
        entry.insert("runtime_job_root_present".into(), json!(runtime_present));
        by_job_id
            .entry(job_id.to_string())
            .or_insert((submitted_at, JsonValue::Object(entry)));
    }

    let mut sorted: Vec<(String, u64, JsonValue)> = by_job_id
        .into_iter()
        .map(|(id, (ts, entry))| (id, ts, entry))
        .collect();
    sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
    let total = sorted.len();
    let start = offset.min(total);
    let end = start.saturating_add(limit).min(total);
    let truncated = end < total;
    let next_cursor = truncated.then(|| end.to_string());

    let jobs: Vec<JsonValue> = sorted
        .into_iter()
        .enumerate()
        .skip(start)
        .take(end.saturating_sub(start))
        .map(|(idx, (_, _, mut entry))| {
            if let Some(obj) = entry.as_object_mut() {
                obj.insert("is_latest".to_string(), json!(idx == 0));
            }
            entry
        })
        .collect();

    let mut payload = serde_json::Map::new();
    payload.insert("schema_version".into(), json!(1));
    payload.insert("mode".into(), json!("archive_offline"));
    payload.insert("scan_root".into(), json!(canonical_root));
    payload.insert("total".into(), json!(total));
    payload.insert("returned".into(), json!(jobs.len()));
    payload.insert("limit".into(), json!(limit));
    payload.insert("truncated".into(), json!(truncated));
    if let Some(cursor) = next_cursor {
        payload.insert("next_cursor".into(), json!(cursor));
    }
    payload.insert("jobs".into(), JsonValue::Array(jobs));
    Ok(JsonValue::Object(payload))
}

fn extract_archive_display_name(rec: &JsonValue) -> Option<String> {
    if let Some(yaml) = rec.get("config_snapshot_yaml").and_then(JsonValue::as_str) {
        let mut top_name: Option<String> = None;
        let mut in_slurm = false;
        let mut slurm_indent: Option<usize> = None;
        for line in yaml.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let indent = line.len() - line.trim_start_matches(' ').len();
            if indent == 0 {
                in_slurm = trimmed == "slurm:" || trimmed.starts_with("slurm: ");
                slurm_indent = None;
                if let Some(rest) = trimmed.strip_prefix("name:") {
                    let val = rest.trim().trim_matches('"').trim_matches('\'').trim();
                    if !val.is_empty() && val != "null" {
                        top_name = Some(val.to_string());
                    }
                }
                continue;
            }
            if in_slurm {
                match slurm_indent {
                    None => slurm_indent = Some(indent),
                    Some(expected) if indent < expected => {
                        in_slurm = false;
                        continue;
                    }
                    Some(expected) if indent > expected => continue,
                    Some(_) => {}
                }
                if let Some(rest) = trimmed.strip_prefix("job_name:") {
                    let val = rest.trim().trim_matches('"').trim_matches('\'').trim();
                    if !val.is_empty() && val != "null" {
                        return Some(val.to_string());
                    }
                }
            }
        }
        if top_name.is_some() {
            return top_name;
        }
    }
    short_name_from_job(rec)
}

struct LogWindow {
    lines: Vec<String>,
    bytes_read: u64,
    next_offset: u64,
}

fn advance_past_line(file: &mut File, start_offset: u64) -> Result<u64> {
    file.seek(SeekFrom::Start(start_offset))?;
    let mut pos = start_offset;
    let mut chunk = [0u8; 8192];
    loop {
        match file.read(&mut chunk) {
            Ok(0) => return Ok(pos),
            Ok(n) => {
                if let Some(rel_nl) = chunk[..n].iter().position(|&b| b == b'\n') {
                    let next_pos = pos + (rel_nl as u64) + 1;
                    file.seek(SeekFrom::Start(next_pos))?;
                    return Ok(next_pos);
                }
                pos += n as u64;
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        }
    }
}

fn read_bounded_log_window(path: &Path, offset: u64, max_lines: usize) -> Result<LogWindow> {
    let mut file =
        File::open(path).with_context(|| format!("failed to open log {}", path.display()))?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        bail!(
            "policy violation: path '{}' is not a regular file",
            path.display()
        );
    }
    let file_len = meta.len();
    if offset >= file_len {
        return Ok(LogWindow {
            lines: Vec::new(),
            bytes_read: 0,
            next_offset: offset,
        });
    }

    // Align to a true line boundary so callers can never seek mid-line past a
    // secret prefix (`HF_TOKEN=hf_`, `PASSWORD=`, etc.) to defeat line scrubbing.
    let aligned_offset = if offset > 0 {
        file.seek(SeekFrom::Start(offset - 1))?;
        let mut prev = [0u8; 1];
        let prev_read = loop {
            match file.read(&mut prev) {
                Ok(n) => break n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err.into()),
            }
        };
        if prev_read == 0 {
            return Ok(LogWindow {
                lines: Vec::new(),
                bytes_read: 0,
                next_offset: offset,
            });
        }
        if prev[0] != b'\n' {
            advance_past_line(&mut file, offset)?
        } else {
            offset
        }
    } else {
        0
    };

    let mut buf = Vec::with_capacity(MAX_LOG_WINDOW_BYTES.min(4096));
    let mut chunk = [0u8; 4096];
    let mut hit_eof = false;
    while buf.len() < MAX_LOG_WINDOW_BYTES {
        let want = (MAX_LOG_WINDOW_BYTES - buf.len()).min(chunk.len());
        match file.read(&mut chunk[..want]) {
            Ok(0) => {
                hit_eof = true;
                break;
            }
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        }
    }

    let limit = max_lines.min(MAX_LOG_WINDOW_LINES);
    let mut lines = Vec::new();
    let mut pos = 0usize;
    let mut next_offset: Option<u64> = None;
    while pos < buf.len() && lines.len() < limit {
        if let Some(rel_nl) = buf[pos..].iter().position(|&b| b == b'\n') {
            let line_end = pos + rel_nl;
            let raw_slice = if line_end > pos && buf[line_end - 1] == b'\r' {
                &buf[pos..line_end - 1]
            } else {
                &buf[pos..line_end]
            };
            lines.push(scrub_sensitive_log_text(&String::from_utf8_lossy(
                raw_slice,
            )));
            pos = line_end + 1;
        } else {
            // Trailing unterminated slice: emit at EOF, or when a single line exceeds
            // MAX_LOG_WINDOW_BYTES emit the scrubbed prefix and advance past the
            // rest of that line so callers never get a mid-line continuation offset.
            if hit_eof {
                let raw_slice = if buf.ends_with(b"\r") {
                    &buf[pos..buf.len() - 1]
                } else {
                    &buf[pos..]
                };
                lines.push(scrub_sensitive_log_text(&String::from_utf8_lossy(
                    raw_slice,
                )));
                pos = buf.len();
            } else if lines.is_empty() {
                let raw_slice = if buf.ends_with(b"\r") {
                    &buf[pos..buf.len() - 1]
                } else {
                    &buf[pos..]
                };
                lines.push(scrub_sensitive_log_text(&String::from_utf8_lossy(
                    raw_slice,
                )));
                next_offset = Some(advance_past_line(
                    &mut file,
                    aligned_offset + buf.len() as u64,
                )?);
            }
            break;
        }
    }
    let next_offset = next_offset.unwrap_or(aligned_offset + pos as u64);
    let bytes_read = next_offset.saturating_sub(offset);
    Ok(LogWindow {
        lines,
        bytes_read,
        next_offset,
    })
}

fn receipt_envelope_output_schema(data_schema: JsonValue) -> JsonValue {
    json!({
        "type": "object",
        "properties": {
            "call_id": {
                "type": "string",
                "description": "Session-unique call identifier for Numbers-by-Reference citations"
            },
            "receipt": {
                "type": "object",
                "properties": {
                    "call_id": { "type": "string" },
                    "tool": { "type": "string" },
                    "args_summary": { "type": "string" },
                    "payload_bytes": { "type": "integer", "minimum": 0 },
                    "included_log_text": { "type": "boolean" },
                    "result_sha256": { "type": "string" }
                },
                "required": [
                    "call_id",
                    "tool",
                    "args_summary",
                    "payload_bytes",
                    "included_log_text",
                    "result_sha256"
                ]
            },
            "data": data_schema
        },
        "required": ["call_id", "receipt", "data"]
    })
}

/// Returns MCP tool descriptors for `tools/list`.
///
/// Disabled consent-gated tools (`log_window`, `extract`) are omitted when
/// `allow_log_windows` is `false` so clients only see callable tools (`INT-3`).
#[must_use]
pub fn tool_descriptors(allow_log_windows: bool) -> Vec<JsonValue> {
    let remote_capable_annotations = json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": true
    });
    let local_only_annotations = json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false
    });

    let mut tools = vec![
        json!({
            "name": "fleet",
            "title": "List Tracked Jobs",
            "description": "Start here to discover tracked jobs in this project, see which runs are active or failed, and find job IDs before inspecting details. Returns a compact paginated projection (default 20, max 50) and supports optional read-only remote queries.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6]) queried fail-closed via --mux-only"
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_FLEET_JOBS,
                        "description": "Maximum number of jobs to return (1..=50, default 20)"
                    },
                    "cursor": {
                        "type": "string",
                        "pattern": "^[0-9]+$",
                        "description": "Pagination offset cursor returned as next_cursor by a previous fleet call"
                    }
                },
                "required": [],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "schema_version": { "type": "integer" },
                    "scan_root": { "type": "string" },
                    "mode": { "type": "string" },
                    "total": { "type": "integer", "minimum": 0 },
                    "returned": { "type": "integer", "minimum": 0 },
                    "limit": { "type": "integer", "minimum": 1 },
                    "truncated": { "type": "boolean" },
                    "next_cursor": { "type": "string" },
                    "jobs": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "job_id": { "type": "string" },
                                "display_name": { "type": "string" },
                                "kind": { "type": "string" },
                                "backend": { "type": "string" },
                                "scheduler_state": { "type": "string" },
                                "attention_level": { "type": "string" },
                                "attention_headline": { "type": "string" }
                            },
                            "required": ["job_id"]
                        }
                    }
                },
                "required": ["schema_version", "total", "returned", "limit", "truncated", "jobs"]
            })),
            "annotations": remote_capable_annotations
        }),
        json!({
            "name": "status",
            "title": "Inspect Job Status",
            "description": "Use to check whether a job is queued, running, degraded, or failed, see its attention headline, freshness, and per-service states, and optionally verify tracked artifacts and checksums.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {
                        "type": "string",
                        "pattern": JOB_ID_PATTERN,
                        "description": "Tracked Slurm or local job ID (defaults to latest tracked job)"
                    },
                    "verify": {
                        "type": "boolean",
                        "description": "Verify tracked job artifacts and checksums"
                    },
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6])"
                    }
                },
                "required": [],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "schema_version": { "type": "integer" },
                    "record": { "type": "object" },
                    "scheduler": { "type": "object" },
                    "attention": { "type": ["object", "null"] },
                    "freshness": { "type": ["object", "null"] },
                    "services": { "type": "array" }
                },
                "required": ["schema_version", "record", "scheduler"]
            })),
            "annotations": remote_capable_annotations
        }),
        json!({
            "name": "stats",
            "title": "Read Job Telemetry & Phase Stats",
            "description": "Use to inspect GPU/CPU utilization, VRAM, power and energy totals, telemetry coverage ratio, and per-phase resource attribution for a job (optionally filtered to a start..end Unix timestamp window).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {
                        "type": "string",
                        "pattern": JOB_ID_PATTERN,
                        "description": "Tracked Slurm or local job ID (defaults to latest tracked job)"
                    },
                    "window": {
                        "type": "string",
                        "pattern": "^[0-9]+\\.\\.[0-9]+$",
                        "description": "Optional Unix timestamp analysis window (<start_unix>..<end_unix>, start < end)"
                    },
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6])"
                    }
                },
                "required": [],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "schema_version": { "type": "integer" },
                    "job_id": { "type": "string" },
                    "scheduler": { "type": "object" },
                    "summary": { "type": ["object", "null"] },
                    "phases": { "type": ["object", "null"] }
                },
                "required": ["schema_version", "job_id", "scheduler"]
            })),
            "annotations": remote_capable_annotations
        }),
        json!({
            "name": "compare",
            "title": "Compare Multiple Runs",
            "description": "Use to compare 2 to 4 runs side by side to diagnose regressions, spot GPU model or host hardware confounders, and contrast per-phase telemetry metrics across experiments.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_ids": {
                        "type": "array",
                        "items": {
                            "type": "string",
                            "pattern": JOB_ID_PATTERN
                        },
                        "minItems": 2,
                        "maxItems": MAX_COMPARE_JOBS,
                        "description": "2 to 4 tracked job IDs to compare"
                    },
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6])"
                    }
                },
                "required": ["job_ids"],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "schema_version": { "type": "integer" },
                    "runs": { "type": "array" },
                    "rows": { "type": "array" }
                },
                "required": ["schema_version", "runs", "rows"]
            })),
            "annotations": remote_capable_annotations
        }),
        json!({
            "name": "drift",
            "title": "Check Spec Drift",
            "description": "Use to check whether the current Compose file on disk has changed relative to the configuration and Slurm resources captured when a tracked job was submitted.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {
                        "type": "string",
                        "pattern": JOB_ID_PATTERN,
                        "description": "Tracked Slurm or local job ID (defaults to latest tracked job)"
                    },
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6])"
                    }
                },
                "required": [],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "schema_version": { "type": "integer" },
                    "job_id": { "type": "string" },
                    "config_changes": { "type": "array" },
                    "resource_changes": { "type": "array" }
                },
                "required": ["schema_version", "job_id", "config_changes", "resource_changes"]
            })),
            "annotations": remote_capable_annotations
        }),
        json!({
            "name": "events",
            "title": "Read Lifecycle Events",
            "description": "Use after a failure, restart, or phase overrun to see what each service and phase did in chronological order (append-only supervisor events, up to 200 per call).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {
                        "type": "string",
                        "pattern": JOB_ID_PATTERN,
                        "description": "Tracked Slurm or local job ID (defaults to latest tracked job)"
                    },
                    "since": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Return only events with sequence number strictly greater than since"
                    },
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6])"
                    }
                },
                "required": [],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "schema_version": { "type": "integer" },
                    "job_id": { "type": "string" },
                    "events": { "type": "array" },
                    "truncated": { "type": "boolean" }
                },
                "required": ["schema_version", "job_id", "events"]
            })),
            "annotations": remote_capable_annotations
        }),
    ];

    if allow_log_windows {
        tools.push(json!({
            "name": "log_window",
            "title": "Read Bounded Log Window",
            "description": "Use only when structured status, stats, and events cannot explain an error and you need bounded, secret-scrubbed lines from a specific local service log (<=200 lines, <=16 KiB, <=3 calls/job).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {
                        "type": "string",
                        "pattern": JOB_ID_PATTERN,
                        "description": "Tracked Slurm or local job ID"
                    },
                    "service": {
                        "type": "string",
                        "pattern": "^[A-Za-z0-9][A-Za-z0-9._-]*$",
                        "description": "Service name whose tracked log to read"
                    },
                    "log_offset": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Byte offset into the service log file (default 0)"
                    },
                    "max_lines": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_LOG_WINDOW_LINES,
                        "description": "Maximum number of lines to return (1..=200)"
                    }
                },
                "required": ["job_id", "service"],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "service": { "type": "string" },
                    "log_offset": { "type": "integer", "minimum": 0 },
                    "bytes_read": { "type": "integer", "minimum": 0 },
                    "next_offset": { "type": "integer", "minimum": 0 },
                    "lines": { "type": "array", "items": { "type": "string" } }
                },
                "required": ["job_id", "service", "log_offset", "bytes_read", "next_offset", "lines"]
            })),
            "annotations": local_only_annotations
        }));
        tools.push(json!({
            "name": "extract",
            "title": "Extract Numeric Series from Log",
            "description": "Use to pull a bounded numeric metric series (such as training loss or step throughput) from a scrubbed local service log via a linear-time regex without loading raw log prose into context (<=8 MiB scan, <=2000 points).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": {
                        "type": "string",
                        "pattern": JOB_ID_PATTERN,
                        "description": "Tracked Slurm or local job ID"
                    },
                    "service": {
                        "type": "string",
                        "pattern": "^[A-Za-z0-9][A-Za-z0-9._-]*$",
                        "description": "Service name whose tracked log to scan"
                    },
                    "pattern": {
                        "type": "string",
                        "description": "Linear-time Rust regex with numeric capture group(s)"
                    },
                    "name": {
                        "type": "string",
                        "description": "Optional logical series name (default: extracted_metric)"
                    },
                    "value_group": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "1-based capture group index for metric value (default: 1)"
                    },
                    "x_group": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Optional 1-based capture group index for x-axis coordinate"
                    },
                    "unit": {
                        "type": "string",
                        "description": "Optional display unit for extracted values"
                    },
                    "monotone": {
                        "type": "boolean",
                        "description": "Require non-decreasing x-axis values (default: false)"
                    }
                },
                "required": ["job_id", "service", "pattern"],
                "additionalProperties": false
            },
            "outputSchema": receipt_envelope_output_schema(json!({
                "type": "object",
                "properties": {
                    "rule_name": { "type": "string" },
                    "matched_count": { "type": "integer", "minimum": 0 },
                    "monotone_x": { "type": "boolean" },
                    "series": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "line_no": { "type": "integer", "minimum": 1 },
                                "x": { "type": "number" },
                                "value": { "type": "number" }
                            },
                            "required": ["line_no", "x", "value"]
                        }
                    },
                    "value_min": { "type": ["number", "null"] },
                    "value_max": { "type": ["number", "null"] },
                    "value_last": { "type": ["number", "null"] },
                    "truncated": { "type": "boolean" }
                },
                "required": [
                    "rule_name",
                    "matched_count",
                    "monotone_x",
                    "series",
                    "value_min",
                    "value_max",
                    "value_last",
                    "truncated"
                ]
            })),
            "annotations": local_only_annotations
        }));
    }

    tools
}

enum StdioLine {
    Line(String),
    TooLong,
}

fn read_bounded_stdio_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<Option<StdioLine>> {
    let mut buf = Vec::new();
    let mut oversized = false;
    loop {
        let available = match reader.fill_buf() {
            Ok(slice) => slice,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        if available.is_empty() {
            if buf.is_empty() && !oversized {
                return Ok(None);
            }
            break;
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            let take_len = nl_pos + 1;
            if !oversized {
                if buf.len() + nl_pos > max_bytes {
                    oversized = true;
                    buf.clear();
                } else {
                    buf.extend_from_slice(&available[..nl_pos]);
                }
            }
            reader.consume(take_len);
            break;
        }
        let len = available.len();
        if !oversized {
            if buf.len() + len > max_bytes {
                oversized = true;
                buf.clear();
            } else {
                buf.extend_from_slice(available);
            }
        }
        reader.consume(len);
    }
    if oversized {
        return Ok(Some(StdioLine::TooLong));
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    let line = String::from_utf8(buf)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    Ok(Some(StdioLine::Line(line)))
}

/// Runs the bounded MCP JSON-RPC 2.0 loop over arbitrary `reader` and `writer`.
pub fn run_stdio_loop<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    session: &mut McpSession,
) -> Result<()> {
    loop {
        let next = match read_bounded_stdio_line(reader, MAX_STDIO_LINE_BYTES) {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(err) if err.kind() == std::io::ErrorKind::InvalidData => {
                let err_resp = rpc_error(
                    JsonValue::Null,
                    -32700,
                    &format!("parse error: invalid UTF-8 ({err})"),
                );
                writeln!(writer, "{}", serde_json::to_string(&err_resp)?)?;
                writer.flush()?;
                continue;
            }
            Err(err) => return Err(err.into()),
        };

        let line = match next {
            StdioLine::TooLong => {
                let err_resp = rpc_error(
                    JsonValue::Null,
                    -32600,
                    &format!("invalid request: line exceeds {MAX_STDIO_LINE_BYTES} byte limit"),
                );
                writeln!(writer, "{}", serde_json::to_string(&err_resp)?)?;
                writer.flush()?;
                continue;
            }
            StdioLine::Line(line) => line,
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: JsonValue = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(err) => {
                let err_resp = rpc_error(JsonValue::Null, -32700, &format!("parse error: {err}"));
                writeln!(writer, "{}", serde_json::to_string(&err_resp)?)?;
                writer.flush()?;
                continue;
            }
        };
        if let Some(resp) = session.handle_rpc(&req) {
            writeln!(writer, "{}", serde_json::to_string(&resp)?)?;
            writer.flush()?;
        }
    }
    Ok(())
}

/// Runs the MCP JSON-RPC 2.0 loop over `stdin`/`stdout`.
pub fn run_stdio_server(config: McpServerConfig) -> Result<()> {
    let mut session = McpSession::new(config);
    let stdin = std::io::stdin();
    let mut reader = BufReader::new(stdin.lock());
    let mut stdout = std::io::stdout().lock();
    run_stdio_loop(&mut reader, &mut stdout, &mut session)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn mcp_session_exposes_eight_tools_with_schemas_and_gates_log_and_extract() {
        let tmp = tempfile::tempdir().unwrap();
        let logs_dir = tmp.path().join(".hpc-compose/9001/logs");
        fs::create_dir_all(&logs_dir).unwrap();
        fs::write(
            logs_dir.join(encode_service_log_filename("api-worker")),
            "step=1 loss=2.1 HF_TOKEN=hf_123456789012345678901234\nstep=2 loss=1.5 tokens_per_s=4100\n",
        )
        .unwrap();

        let mut ro_sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(tmp.path().to_path_buf()),
            compose_files: Vec::new(),
            allow_log_windows: false,
        });
        let list_resp = ro_sess
            .handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
            .unwrap();
        let tools = list_resp["result"]["tools"].as_array().unwrap();
        // Disabled consent-gated tools (`log_window`, `extract`) are omitted from tools/list.
        assert_eq!(tools.len(), 6);
        assert!(
            !tools
                .iter()
                .any(|t| matches!(t["name"].as_str(), Some("log_window" | "extract")))
        );
        for tool in tools {
            let schema = &tool["inputSchema"];
            assert_eq!(schema["type"], "object", "tool missing inputSchema: {tool}");
            assert!(schema["properties"].is_object());
            assert!(schema["required"].is_array());
            assert_eq!(schema["additionalProperties"], false);
            assert_eq!(
                tool["outputSchema"]["type"], "object",
                "tool missing outputSchema: {tool}"
            );
            assert!(
                tool["title"].as_str().is_some_and(|s| !s.is_empty()),
                "tool missing title: {tool}"
            );
        }

        // Unknown / mutating tools rejected with -32602 via JSON-RPC and Err via call_tool.
        assert!(ro_sess.call_tool("cancel", &json!({})).is_err());
        let cancel_rpc = ro_sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "cancel", "arguments": {} }
            }))
            .unwrap();
        assert_eq!(cancel_rpc["error"]["code"], -32602);

        // Both `log_window` and `extract` are consent-gated in telemetry-only mode and return
        // MCP `isError: true` over JSON-RPC.
        let lw_rpc = ro_sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "log_window",
                    "arguments": { "job_id": "9001", "service": "api-worker" }
                }
            }))
            .unwrap();
        assert_eq!(lw_rpc["result"]["isError"], true);
        assert!(
            ro_sess
                .call_tool(
                    "extract",
                    &json!({
                        "job_id": "9001",
                        "service": "api-worker",
                        "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                        "value_group": 2
                    })
                )
                .is_err()
        );

        // With explicit consent, both `log_window` and `extract` resolve encoded service log
        // filenames (`api_x2d_worker.log`), scrub secrets, and enforce monotone/bounds.
        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(tmp.path().to_path_buf()),
            compose_files: Vec::new(),
            allow_log_windows: true,
        });
        let lw = sess
            .call_tool(
                "log_window",
                &json!({"job_id": "9001", "service": "api-worker", "max_lines": 1}),
            )
            .unwrap();
        let line0 = lw["data"]["lines"][0].as_str().unwrap();
        assert!(line0.contains("HF_TOKEN=<redacted>"), "{line0}");
        assert!(!line0.contains("hf_1234567890"), "{line0}");

        // Advance using exact `bytes_read` and verify second line is read without skipping.
        let next_offset = lw["data"]["bytes_read"].as_u64().unwrap();
        let lw2 = sess
            .call_tool(
                "log_window",
                &json!({
                    "job_id": "9001",
                    "service": "api-worker",
                    "log_offset": next_offset,
                    "max_lines": 1
                }),
            )
            .unwrap();
        let line1 = lw2["data"]["lines"][0].as_str().unwrap();
        assert!(
            line1.contains("step=2 loss=1.5 tokens_per_s=4100"),
            "{line1}"
        );

        // `extract` works with consent, cannot see scrubbed secret digits, and enforces monotone.
        let ext = sess
            .call_tool(
                "extract",
                &json!({
                    "job_id": "9001",
                    "service": "api-worker",
                    "name": "loss",
                    "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                    "x_group": 1,
                    "value_group": 2,
                    "monotone": true
                }),
            )
            .unwrap();
        assert_eq!(ext["call_id"], "c3");
        assert_eq!(ext["data"]["matched_count"], 2);
        assert_eq!(ext["data"]["value_last"], 1.5);

        let secret_probe = sess
            .call_tool(
                "extract",
                &json!({
                    "job_id": "9001",
                    "service": "api-worker",
                    "pattern": r"hf_([0-9]+)",
                    "value_group": 1
                }),
            )
            .unwrap();
        assert_eq!(secret_probe["data"]["matched_count"], 0);

        // Non-monotone log fails when `monotone: true`.
        fs::write(
            logs_dir.join("trainer.log"),
            "step=5 loss=2.1\nstep=2 loss=1.5\n",
        )
        .unwrap();
        assert!(
            sess.call_tool(
                "extract",
                &json!({
                    "job_id": "9001",
                    "service": "trainer",
                    "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                    "x_group": 1,
                    "value_group": 2,
                    "monotone": true
                })
            )
            .is_err()
        );
    }

    #[test]
    fn jsonrpc_envelope_validation_notifications_and_bounded_stdio() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(tmp.path().to_path_buf()),
            compose_files: Vec::new(),
            allow_log_windows: false,
        });

        // Non-object, missing jsonrpc, invalid id -> -32600.
        assert_eq!(
            sess.handle_rpc(&json!([1, 2, 3])).unwrap()["error"]["code"],
            -32600
        );
        assert_eq!(
            sess.handle_rpc(&json!({"jsonrpc":"1.0","id":1,"method":"ping"}))
                .unwrap()["error"]["code"],
            -32600
        );
        assert_eq!(
            sess.handle_rpc(&json!({"jsonrpc":"2.0","id":{"bad":true},"method":"ping"}))
                .unwrap()["error"]["code"],
            -32600
        );

        // Any message without `id` is a notification and gets ZERO reply.
        assert!(
            sess.handle_rpc(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .is_none()
        );
        assert!(
            sess.handle_rpc(&json!({"jsonrpc":"2.0","method":"notifications/cancelled"}))
                .is_none()
        );
        assert!(
            sess.handle_rpc(&json!({"jsonrpc":"2.0","method":"custom/no_id_notification"}))
                .is_none()
        );

        // Unknown method with `id` -> -32601; non-object params -> -32602.
        assert_eq!(
            sess.handle_rpc(&json!({"jsonrpc":"2.0","id":"req1","method":"unknown/op"}))
                .unwrap()["error"]["code"],
            -32601
        );
        assert_eq!(
            sess.handle_rpc(&json!({"jsonrpc":"2.0","id":7,"method":"ping","params":[1]}))
                .unwrap()["error"]["code"],
            -32602
        );

        // Oversized stdio line returns -32600 and keeps loop synchronized for next line.
        let mut input = vec![b'a'; MAX_STDIO_LINE_BYTES + 128];
        input.push(b'\n');
        input.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}\n");
        let mut reader = Cursor::new(input);
        let mut out = Vec::new();
        run_stdio_loop(&mut reader, &mut out, &mut sess).unwrap();
        let lines: Vec<JsonValue> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["error"]["code"], -32600);
        assert_eq!(lines[1]["id"], 9);
        assert_eq!(lines[1]["result"], json!({}));
    }

    #[test]
    fn job_id_schemas_accept_the_same_slurm_and_local_ids_as_the_validator() {
        for id in ["501", "501_2", "local-1730000000-26501"] {
            assert_eq!(validate_job_id(id).unwrap(), id);
        }
        for id in ["local-501", "local-1-2_3", "local-1-2/..", "-1", "501_"] {
            assert!(validate_job_id(id).is_err(), "{id}");
        }
        let mut schemas = 0;
        for descriptor in tool_descriptors(true) {
            let properties = &descriptor["inputSchema"]["properties"];
            if let Some(schema) = properties
                .get("job_id")
                .or_else(|| properties.get("job_ids").map(|ids| &ids["items"]))
            {
                assert_eq!(schema["pattern"], JOB_ID_PATTERN, "{descriptor}");
                schemas += 1;
            }
        }
        assert_eq!(schemas, 7);
    }

    #[test]
    fn fleet_offline_archive_isolation_and_error_log_line_stripping() {
        let tmp = tempfile::tempdir().unwrap();
        let archive = tmp.path().join("archive");
        let jobs_dir = archive.join(".hpc-compose/jobs");
        let job_dir = archive.join(".hpc-compose/5001");
        fs::create_dir_all(&jobs_dir).unwrap();
        fs::create_dir_all(&job_dir).unwrap();
        fs::write(
            jobs_dir.join("5001.json"),
            serde_json::to_string(&json!({
                "job_id": "5001",
                "kind": "main",
                "backend": "slurm",
                "submitted_at": 1_700_000_000u64
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(
            jobs_dir.join("local-1730000000-26501.json"),
            json!({"job_id": "local-1730000000-26501", "backend": "local"}).to_string(),
        )
        .unwrap();
        fs::write(
            job_dir.join("state.json"),
            serde_json::to_string(&json!({ "job_status": "COMPLETED" })).unwrap(),
        )
        .unwrap();

        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "/nonexistent/must-not-run".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(archive),
            compose_files: Vec::new(),
            allow_log_windows: false,
        });
        // Rejects `remote` in archive mode.
        assert!(
            sess.call_tool("fleet", &json!({"remote": "login01"}))
                .is_err()
        );

        // Lists jobs offline without spawning `hpc-compose`.
        let fleet = sess.call_tool("fleet", &json!({})).unwrap();
        assert_eq!(fleet["data"]["mode"], "archive_offline");
        let jobs = fleet["data"]["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[1]["job_id"], "local-1730000000-26501");
        assert_eq!(jobs[1]["backend"], "local");
        assert_eq!(jobs[0]["job_id"], "5001");
        assert_eq!(jobs[0]["scheduler_state"], "COMPLETED");

        // `strip_fleet_error_log_lines` removes `failure.error_log_line` in telemetry-only mode.
        let mut live_payload = json!({
            "jobs": [{
                "job_id": "777",
                "failure": {
                    "scheduler_state": "FAILED",
                    "error_log_line": "FATAL secret=hunter2"
                }
            }]
        });
        strip_fleet_error_log_lines(&mut live_payload);
        assert!(
            live_payload["jobs"][0]["failure"]
                .get("error_log_line")
                .is_none()
        );
        assert_eq!(
            live_payload["jobs"][0]["failure"]["scheduler_state"],
            "FAILED"
        );
    }

    #[cfg(unix)]
    #[test]
    fn malformed_cli_responses_and_errors_never_reach_the_ledger() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let fake = tmp.path().join("bad-cli");
        let mut session = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake.to_string_lossy().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        });
        for body in [
            "echo private-canary >&2; exit 1",
            "echo 'not-json-private-canary'",
            r#"echo '{"schema_version":2,"record":{"job_id":"42"},"scheduler":{}}'"#,
            r#"echo '{"schema_version":1,"private":"private-canary"}'"#,
            r#"echo '{"schema_version":1,"record":{"job_id":"43"},"scheduler":{}}'"#,
        ] {
            fs::write(&fake, format!("#!/bin/sh\n{body}\n")).unwrap();
            fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
            let reply = session
                .handle_rpc(&json!({
                    "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": {"name": "status", "arguments": {"job_id": "42"}}
                }))
                .unwrap();
            assert_eq!(reply["result"]["isError"], true, "{reply}");
            assert!(!reply.to_string().contains("private-canary"));
            assert!(session.receipts.is_empty());
        }
    }

    #[test]
    fn comparison_checks_ids_and_columns_and_omits_private_cells() {
        let compare = ["diff", "--jobs", "1,2"].map(str::to_string);
        let mut matrix = json!({
            "schema_version": 1, "runs": [{"job_id":"1"}, {"job_id":"2"}],
            "rows":[
                {"section":"config","path":"services.app.environment.LABEL","values":["private-canary",null]},
                {"section":"resources","path":"services.app.command","values":["private-canary","run"]},
                {"section":"provenance","path":"provenance.staged_inputs.private-canary","values":[null, "abc"]},
                {"section":"host","path":"host.gpu_model","values":["A100","H100"]}
            ]
        });
        check_cli_response(&compare, &mut matrix).unwrap();
        assert!(!matrix.to_string().contains("private-canary"));
        assert_eq!(matrix["rows"][2]["values"], json!(["A100", "H100"]));
        matrix["rows"][0]["values"] = json!(["short"]);
        assert!(check_cli_response(&compare, &mut matrix).is_err());
        matrix["rows"] = json!([]);
        matrix["runs"][1]["job_id"] = json!("3");
        assert!(check_cli_response(&compare, &mut matrix).is_err());
        let drift = ["diff", "--against-spec", "--job-id", "1"].map(str::to_string);
        let mut changes = json!({
            "schema_version": 1, "job_id":"1",
            "config_changes":[{"path":"services.app.environment.LABEL","left":"private-canary"}],
            "resource_changes":[{"path":"services.app.command","right":"private-canary"}]
        });
        check_cli_response(&drift, &mut changes).unwrap();
        assert!(!changes.to_string().contains("private-canary"));
        assert_eq!(
            changes["config_changes"][0]["path"],
            "services.app.environment.LABEL"
        );
    }

    #[cfg(unix)]
    #[test]
    fn observation_tools_keep_legacy_execution_material_out_of_rpc_and_receipts() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let fake_cli = tmp.path().join("old-cli");
        fs::write(
            &fake_cli,
            r#"#!/bin/sh
cat <<'EOF'
{
    "schema_version": 1,
    "job_id": "42",
    "record": {
        "job_id": "42",
        "kind": "notebook",
        "command_override": ["jupyter","lab","--ServerApp.token","legacy-canary"],
        "config_snapshot_yaml": "command: jupyter --ServerApp.token=legacy-canary",
        "private_launch_field": "legacy-canary"
    },
    "scheduler": {"state": "RUNNING"}
}
EOF
"#,
        )
        .unwrap();
        fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();
        for allow_log_windows in [false, true] {
            let mut session = McpSession::new(McpServerConfig {
                hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
                project_root: tmp.path().to_path_buf(),
                archive_root: None,
                compose_files: Vec::new(),
                allow_log_windows,
            });
            for name in ["status", "stats"] {
                let response = session
                    .handle_rpc(&json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {"name": name, "arguments": {"job_id": "42"}}
                    }))
                    .unwrap();
                assert!(!response.to_string().contains("legacy-canary"));
                let result = &response["result"]["structuredContent"];
                assert_eq!(result["data"]["record"]["job_id"], "42");
                assert_eq!(result["data"]["scheduler"]["state"], "RUNNING");
                let text = response["result"]["content"][0]["text"].as_str().unwrap();
                assert!(
                    !text.contains("legacy-canary"),
                    "text summary must not leak legacy material: {text}"
                );
                assert!(
                    text.contains(name) && text.contains("42"),
                    "text summary should concisely name the tool and job: {text}"
                );
                assert!(
                    serde_json::from_str::<JsonValue>(text).is_err(),
                    "content[0].text should be a concise human summary, not duplicated JSON: {text}"
                );
                let id = result["call_id"].as_str().unwrap();
                assert_eq!(session.get_recorded_result(id).unwrap(), &result["data"]);
                assert_eq!(
                    result["receipt"]["payload_bytes"],
                    result["data"].to_string().len()
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn symlink_escape_blocked_and_cli_uses_remote_equals_and_events_limit() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside-secret.txt");
        fs::write(&outside, "TOP_SECRET=123\n").unwrap();

        let root = tmp.path().join("archive");
        let logs_dir = root.join(".hpc-compose/9002/logs");
        fs::create_dir_all(&logs_dir).unwrap();
        symlink(&outside, logs_dir.join("trainer.log")).unwrap();

        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: root.clone(),
            archive_root: Some(root),
            compose_files: Vec::new(),
            allow_log_windows: true,
        });
        // Non-regular file (directory masquerading as log) is also rejected before open.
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

        // Fake CLI recording exact argv and env to prove `--remote=user@host` and `--limit 200`.
        let fake_cli = tmp.path().join("fake-hpc-compose.sh");
        let args_log = tmp.path().join("argv.log");
        fs::write(
            &fake_cli,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nprintf 'SSH=%s\\n' \"$HPC_COMPOSE_REMOTE_SSH_OPTS\" >> '{}'\necho '{{\"schema_version\":1,\"job_id\":\"10\",\"events\":[],\"truncated\":false,\"jobs\":[{{\"job_id\":\"1\",\"failure\":{{\"scheduler_state\":\"FAILED\",\"error_log_line\":\"leak\"}}}}]}}'\n",
                args_log.display(),
                args_log.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

        let mut live_sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        });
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

    #[test]
    fn receipt_ledger_is_bounded_and_reports_expired_references() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(tmp.path().to_path_buf()),
            compose_files: Vec::new(),
            allow_log_windows: false,
        });
        for i in 0..(MAX_SESSION_RECEIPTS + 5) {
            sess.record_call("status", format!("n={i}"), false, json!({"n": i}));
        }
        assert_eq!(sess.receipts.len(), MAX_SESSION_RECEIPTS);
        assert_eq!(sess.results_by_call_id.len(), MAX_SESSION_RECEIPTS);

        let err = sess.get_recorded_result("c1").unwrap_err().to_string();
        assert!(err.contains("expired reference"), "{err}");
        assert!(sess.get_recorded_result("c6").is_ok());
        let unknown = sess.get_recorded_result("c9999").unwrap_err().to_string();
        assert!(unknown.contains("unknown call_id"), "{unknown}");
    }

    #[test]
    fn log_window_aligns_midline_seeks_and_advances_past_oversized_lines() {
        let tmp = tempfile::tempdir().unwrap();
        let logs_dir = tmp.path().join(".hpc-compose/9010/logs");
        fs::create_dir_all(&logs_dir).unwrap();
        let secret_log = logs_dir.join("worker.log");
        let content = "step=1 loss=2.1 HF_TOKEN=hf_123456789012345678901234\nnext=ok\n";
        fs::write(&secret_log, content).unwrap();

        // Seeking mid-line to offset=28 (immediately after `HF_TOKEN=hf_`) must
        // skip the partial line completely and emit only `next=ok`.
        let win = read_bounded_log_window(&secret_log, 28, 10).unwrap();
        assert_eq!(win.lines, vec!["next=ok"]);
        assert!(
            !win.lines.join("\n").contains("1234567890"),
            "{:?}",
            win.lines
        );
        assert_eq!(win.next_offset, content.len() as u64);
        assert_eq!(win.bytes_read, (content.len() as u64) - 28);

        // Seeking mid-line inside an unterminated secret line must return empty.
        let unterminated = logs_dir.join("unterminated.log");
        fs::write(&unterminated, "PASSWORD=supersecretvalue").unwrap();
        let empty = read_bounded_log_window(&unterminated, 9, 10).unwrap();
        assert!(empty.lines.is_empty(), "{:?}", empty.lines);
        assert_eq!(empty.next_offset, "PASSWORD=supersecretvalue".len() as u64);

        // A single line exceeding MAX_LOG_WINDOW_BYTES must emit a scrubbed prefix
        // and advance `next_offset` past the remainder of that line to `next=ok`.
        let oversized = logs_dir.join("oversized.log");
        let long_line = format!(
            "HF_TOKEN=hf_123456789012345678901234 {} PASSWORD=tailsecret\n",
            "a".repeat(MAX_LOG_WINDOW_BYTES + 2048)
        );
        let full = format!("{long_line}next=ok\n");
        fs::write(&oversized, &full).unwrap();

        let first = read_bounded_log_window(&oversized, 0, 10).unwrap();
        assert_eq!(first.lines.len(), 1);
        assert!(first.lines[0].contains("HF_TOKEN=<redacted>"));
        assert!(!first.lines[0].contains("hf_1234567890"));
        assert!(!first.lines[0].contains("tailsecret"));
        assert_eq!(first.next_offset, long_line.len() as u64);

        let second = read_bounded_log_window(&oversized, first.next_offset, 10).unwrap();
        assert_eq!(second.lines, vec!["next=ok"]);

        // Attempting to manually seek mid-line into the oversized tail also skips to `next=ok`.
        let mid_tail =
            read_bounded_log_window(&oversized, MAX_LOG_WINDOW_BYTES as u64, 10).unwrap();
        assert_eq!(mid_tail.lines, vec!["next=ok"]);
        assert!(!mid_tail.lines.join("\n").contains("tailsecret"));

        // Verify the MCP tool layer returns line-aligned `next_offset` and never leaks tokens.
        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(tmp.path().to_path_buf()),
            compose_files: Vec::new(),
            allow_log_windows: true,
        });
        let resp = sess
            .call_tool(
                "log_window",
                &json!({"job_id": "9010", "service": "worker", "log_offset": 28, "max_lines": 10}),
            )
            .unwrap();
        assert_eq!(resp["data"]["lines"], json!(["next=ok"]));
        assert_eq!(resp["data"]["next_offset"], json!(content.len() as u64));
        assert!(!resp.to_string().contains("1234567890"));
    }

    #[test]
    fn secret_scrubber_handles_colon_kv_json_dicts_and_auth_schemes() {
        let colon = scrub_sensitive_log_text("password: hunter2");
        assert_eq!(colon, "password: <redacted>");

        let json_line =
            scrub_sensitive_log_text(r#"{"api_key": "supersecret", "password": "hunter2"}"#);
        assert!(!json_line.contains("supersecret"), "{json_line}");
        assert!(!json_line.contains("hunter2"), "{json_line}");
        assert!(!json_line.contains("=<redacted>"), "{json_line}");

        let compact_json =
            scrub_sensitive_log_text(r#"{"api_key":"supersecret","token":"tok_abc12345"}"#);
        assert!(!compact_json.contains("supersecret"), "{compact_json}");
        assert!(!compact_json.contains("tok_abc12345"), "{compact_json}");

        let py_dict = scrub_sensitive_log_text("{'api_key': 'supersecret', 'password': 'hunter2'}");
        assert!(!py_dict.contains("supersecret"), "{py_dict}");
        assert!(!py_dict.contains("hunter2"), "{py_dict}");

        for (raw, scheme, leaked) in [
            ("Authorization: Basic dXNlcjpwYXNz", "Basic", "dXNlcjpwYXNz"),
            (
                "Authorization: Digest deadbeef1234",
                "Digest",
                "deadbeef1234",
            ),
            (
                "Authorization: Token my_secret_tok",
                "Token",
                "my_secret_tok",
            ),
            (
                "Proxy-Authorization: Basic dXNlcjpwYXNz",
                "Basic",
                "dXNlcjpwYXNz",
            ),
        ] {
            let scrubbed = scrub_sensitive_log_text(raw);
            assert!(
                scrubbed.contains(&format!("{scheme} <redacted>")),
                "{scrubbed}"
            );
            assert!(!scrubbed.contains(leaked), "{scrubbed}");
        }

        // Generalized URI credentials across schemes including empty username.
        for (raw, leaked) in [
            ("postgres://admin:s3cr3t@db.internal:5432/app", "s3cr3t"),
            ("redis://:redis_pw@cache.local:6379/0", "redis_pw"),
            ("mysql://root:hunter2@127.0.0.1/db", "hunter2"),
            ("mongodb+srv://u:mongo_pw@cluster0.example/db", "mongo_pw"),
            ("amqp://guest:rabbit_pw@broker:5672/", "rabbit_pw"),
        ] {
            let scrubbed = scrub_sensitive_log_text(raw);
            assert!(scrubbed.contains(":<redacted>@"), "{scrubbed}");
            assert!(!scrubbed.contains(leaked), "{scrubbed}");
        }

        // CLI flags: --bearer-token, single-quoted pairs, spaces around =, escaped quotes,
        // and unterminated quotes at EOL (e.g. 16 KiB truncation).
        for (raw, leaked) in [
            ("--bearer-token abcdef123456", "abcdef123456"),
            ("--bearer_token=abcdef123456", "abcdef123456"),
            ("'--ServerApp.token' 'deadbeef123456'", "deadbeef123456"),
            (r#"--password="say \"hi\" topsecret""#, "topsecret"),
            ("api_key = my_spaced_secret", "my_spaced_secret"),
            (
                "HF_TOKEN = \"unterminated_at_16kib_secret",
                "unterminated_at_16kib_secret",
            ),
            (
                "password: 'unterminated_single_secret",
                "unterminated_single_secret",
            ),
            ("accessToken=tok_camel_secret", "tok_camel_secret"),
            ("apiKey: key_camel_secret", "key_camel_secret"),
            (
                r#"{"clientSecret": "cli_camel_secret"}"#,
                "cli_camel_secret",
            ),
            ("x-api-key: hyp_api_secret", "hyp_api_secret"),
            ("auth-token = hyp_auth_secret", "hyp_auth_secret"),
            ("token_value=non_numeric_secret", "non_numeric_secret"),
        ] {
            let scrubbed = scrub_sensitive_log_text(raw);
            assert!(scrubbed.contains("<redacted>"), "{raw} -> {scrubbed}");
            assert!(!scrubbed.contains(leaked), "{raw} -> {scrubbed}");
        }

        // Ordinary training metrics, token throughput prose, and numeric token_* metrics
        // remain completely intact.
        for clean in [
            "step=2 loss=1.5 tokens_per_s=4100",
            "token throughput 4100",
            "Basic sanity check passed",
            "token_accuracy=0.93 token_count=4096",
            r#"{"token_count": 4096, "eval_token_accuracy": 0.93}"#,
            "author: Alice",
        ] {
            assert_eq!(
                scrub_sensitive_log_text(clean),
                clean,
                "false positive on {clean:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn fleet_receipt_tracks_included_log_text_when_error_log_line_is_retained() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let fake_cli = tmp.path().join("fake-fleet.sh");
        fs::write(
            &fake_cli,
            r#"#!/bin/sh
echo '{"schema_version":1,"jobs":[{"job_id":"77","failure":{"scheduler_state":"FAILED","error_log_line":"FATAL password: hunter2"}}]}'
"#,
        )
        .unwrap();
        fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

        // Telemetry-only mode strips `error_log_line` and sets `included_log_text = false`.
        let mut ro = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        });
        let ro_res = ro.call_tool("fleet", &json!({})).unwrap();
        assert_eq!(ro_res["receipt"]["included_log_text"], false);
        assert!(
            ro_res["data"]["jobs"][0]["failure"]
                .get("error_log_line")
                .is_none()
        );

        // Consent mode scrubs and retains `error_log_line` and marks `included_log_text = true`.
        let mut consented = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: true,
        });
        let yes_res = consented.call_tool("fleet", &json!({})).unwrap();
        assert_eq!(yes_res["receipt"]["included_log_text"], true);
        let scrubbed = yes_res["data"]["jobs"][0]["failure"]["error_log_line"]
            .as_str()
            .unwrap();
        assert_eq!(scrubbed, "FATAL password: <redacted>");

        // Consent mode with no `error_log_line` present keeps `included_log_text = false`.
        fs::write(
            &fake_cli,
            r#"#!/bin/sh
echo '{"schema_version":1,"jobs":[{"job_id":"78","failure":{"scheduler_state":"FAILED"}}]}'
"#,
        )
        .unwrap();
        let no_line_res = consented.call_tool("fleet", &json!({})).unwrap();
        assert_eq!(no_line_res["receipt"]["included_log_text"], false);

        // Profile-nested `error_log_line` is also scrubbed and reported as included.
        let mut nested = json!({
            "profile_results": [{
                "jobs": [{
                    "job_id": "79",
                    "failure": { "error_log_line": "err API_KEY=topsecret" }
                }]
            }]
        });
        assert!(scrub_fleet_error_log_lines(&mut nested));
        assert_eq!(
            nested["profile_results"][0]["jobs"][0]["failure"]["error_log_line"],
            "err API_KEY=<redacted>"
        );
    }

    #[test]
    fn tool_descriptors_mark_all_tools_read_only_and_drift_forwards_compose_files() {
        let ro_tools = tool_descriptors(false);
        assert_eq!(ro_tools.len(), 6);
        let full_tools = tool_descriptors(true);
        assert_eq!(full_tools.len(), ALLOWED_TOOLS.len());
        for tool in &full_tools {
            assert_eq!(tool["annotations"]["readOnlyHint"], true);
            assert_eq!(tool["annotations"]["destructiveHint"], false);
            assert_eq!(tool["annotations"]["idempotentHint"], true);
            let is_local_only = matches!(tool["name"].as_str(), Some("log_window" | "extract"));
            assert_eq!(
                tool["annotations"]["openWorldHint"], !is_local_only,
                "openWorldHint mismatch on {}",
                tool["name"]
            );
            assert_eq!(tool["outputSchema"]["type"], "object");
            assert!(tool["title"].as_str().is_some_and(|t| !t.is_empty()));
        }

        let tmp = tempfile::tempdir().unwrap();
        let fake_cli = tmp.path().join("fake-hpc-compose");
        let argv_out = tmp.path().join("argv.txt");
        fs::write(
            &fake_cli,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\necho '{{\"schema_version\":1,\"job_id\":\"42\",\"config_changes\":[],\"resource_changes\":[]}}'\n",
                argv_out.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut p = fs::metadata(&fake_cli).unwrap().permissions();
            p.set_mode(0o755);
            fs::set_permissions(&fake_cli, p).unwrap();
        }

        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: vec![PathBuf::from("train.yaml"), PathBuf::from("site.yaml")],
            allow_log_windows: false,
        });
        let resp = sess.call_tool("drift", &json!({"job_id": "42"})).unwrap();
        assert_eq!(resp["data"]["job_id"], "42");
        let recorded = fs::read_to_string(&argv_out).unwrap();
        let args: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            args,
            vec![
                "diff",
                "--against-spec",
                "-f",
                "train.yaml",
                "-f",
                "site.yaml",
                "--job-id",
                "42",
                "--format",
                "json"
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn fleet_scopes_to_project_root_projects_compact_entries_paginates_and_summarizes_content() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let project = tmp.path().join("my-project");
        let sibling = tmp.path().join("other-project");
        fs::create_dir_all(&project).unwrap();
        fs::create_dir_all(&sibling).unwrap();

        let fake_cli = tmp.path().join("fake-fleet-rich.sh");
        let payload = json!({
            "schema_version": 1,
            "scan_root": tmp.path(),
            "jobs": [
                {
                    "job_id": "101",
                    "display_name": "train-a",
                    "kind": "main",
                    "backend": "slurm",
                    "submitted_at": 1700000300u64,
                    "age_seconds": 30u64,
                    "submit_dir": project.join("sub"),
                    "compose_file": project.join("sub/compose.yaml"),
                    "scheduler_state": "RUNNING",
                    "wall_elapsed_seconds": 30u64,
                    "wall_limit_seconds": 3600u64,
                    "is_latest": true,
                    "attention": {"headline": "GPU util healthy"},
                    "services": [{"name": "trainer", "huge_blob": "x".repeat(4000)}],
                    "telemetry": {"samples": vec![1; 500]},
                    "event_chain": [{"msg": "verbose event"}]
                },
                {
                    "job_id": "102",
                    "display_name": "train-b",
                    "kind": "main",
                    "backend": "slurm",
                    "submitted_at": 1700000200u64,
                    "age_seconds": 130u64,
                    "submit_dir": project,
                    "compose_file": project.join("compose.yaml"),
                    "scheduler_state": "COMPLETED",
                    "is_latest": false
                },
                {
                    "job_id": "103",
                    "display_name": "eval-c",
                    "kind": "run",
                    "backend": "slurm",
                    "submitted_at": 1700000100u64,
                    "age_seconds": 230u64,
                    "submit_dir": project,
                    "compose_file": project.join("compose.yaml"),
                    "scheduler_state": "FAILED",
                    "failure": {"scheduler_state": "FAILED", "error_log_line": "SECRET=leaked"}
                },
                {
                    "job_id": "999",
                    "display_name": "unrelated-job",
                    "kind": "main",
                    "backend": "slurm",
                    "submitted_at": 1700000400u64,
                    "submit_dir": sibling,
                    "compose_file": sibling.join("compose.yaml"),
                    "scheduler_state": "RUNNING"
                }
            ]
        });
        fs::write(
            &fake_cli,
            format!("#!/bin/sh\ncat <<'EOF'\n{}\nEOF\n", payload),
        )
        .unwrap();
        fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: project.clone(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        });

        // Page 1 via JSON-RPC: limit=2 scopes out sibling job 999, strips bloated fields,
        // paginates with total=3 / returned=2 / truncated=true / next_cursor="2", and
        // returns a concise human summary in content[0].text (never duplicating JSON).
        let rpc1 = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "fleet", "arguments": {"limit": 2}}
            }))
            .unwrap();
        let sc1 = &rpc1["result"]["structuredContent"];
        let data1 = &sc1["data"];
        assert_eq!(data1["total"], 3);
        assert_eq!(data1["returned"], 2);
        assert_eq!(data1["limit"], 2);
        assert_eq!(data1["truncated"], true);
        assert_eq!(data1["next_cursor"], "2");
        let jobs1 = data1["jobs"].as_array().unwrap();
        assert_eq!(jobs1.len(), 2);
        assert_eq!(jobs1[0]["job_id"], "101");
        assert_eq!(jobs1[0]["display_name"], "train-a");
        assert_eq!(jobs1[0]["attention_headline"], "GPU util healthy");
        assert!(jobs1[0].get("services").is_none());
        assert!(jobs1[0].get("telemetry").is_none());
        assert!(jobs1[0].get("event_chain").is_none());
        assert_eq!(jobs1[1]["job_id"], "102");
        assert!(!sc1.to_string().contains("unrelated-job"));

        let text1 = rpc1["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text1.contains("fleet (c1):")
                && text1.contains("returned 2 of 3 job(s)")
                && text1.contains("next_cursor=2"),
            "unexpected fleet summary text: {text1}"
        );
        assert!(
            text1.len() < sc1.to_string().len(),
            "text summary must be much smaller than structuredContent"
        );
        assert!(serde_json::from_str::<JsonValue>(text1).is_err());

        // Page 2 using cursor="2" returns the remaining job 103 with truncated=false.
        let page2 = sess
            .call_tool("fleet", &json!({"limit": 2, "cursor": "2"}))
            .unwrap();
        assert_eq!(page2["data"]["total"], 3);
        assert_eq!(page2["data"]["returned"], 1);
        assert_eq!(page2["data"]["truncated"], false);
        assert!(page2["data"].get("next_cursor").is_none());
        assert_eq!(page2["data"]["jobs"][0]["job_id"], "103");
        assert!(
            page2["data"]["jobs"][0]["failure"]
                .get("error_log_line")
                .is_none()
        );

        // Archive mode pagination also respects limit and cursor.
        let arch_dir = tmp.path().join("arch-pages");
        let arch_jobs = arch_dir.join(".hpc-compose/jobs");
        fs::create_dir_all(&arch_jobs).unwrap();
        for (id, ts) in [("5001", 10u64), ("5002", 20u64), ("5003", 30u64)] {
            fs::write(
                arch_jobs.join(format!("{id}.json")),
                json!({"job_id": id, "kind": "main", "backend": "slurm", "submitted_at": ts})
                    .to_string(),
            )
            .unwrap();
        }
        let mut arch_sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "/nonexistent/must-not-run".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(arch_dir),
            compose_files: Vec::new(),
            allow_log_windows: false,
        });
        let a1 = arch_sess.call_tool("fleet", &json!({"limit": 2})).unwrap();
        assert_eq!(a1["data"]["total"], 3);
        assert_eq!(a1["data"]["returned"], 2);
        assert_eq!(a1["data"]["truncated"], true);
        assert_eq!(a1["data"]["next_cursor"], "2");
        assert_eq!(a1["data"]["jobs"][0]["job_id"], "5003");
        assert_eq!(a1["data"]["jobs"][1]["job_id"], "5002");

        let a2 = arch_sess
            .call_tool("fleet", &json!({"limit": 2, "cursor": "2"}))
            .unwrap();
        assert_eq!(a2["data"]["total"], 3);
        assert_eq!(a2["data"]["returned"], 1);
        assert_eq!(a2["data"]["truncated"], false);
        assert_eq!(a2["data"]["jobs"][0]["job_id"], "5001");
    }

    #[cfg(unix)]
    #[test]
    fn initialize_negotiates_protocol_version_and_cli_errors_return_sanitized_actionable_guidance()
    {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let fake_cli = tmp.path().join("fake-err-cli");
        let spawn_marker = tmp.path().join("was-spawned");
        fs::write(
            &fake_cli,
            format!(
                r#"#!/bin/sh
touch '{}'
case "$1" in
  status)
    echo '{{"schema_version":1,"level":"error","code":"hpc_compose::error","message":"no tracked job found for 999 in /Users/alice/private-canary/proj HF_TOKEN=hf_123456789012345678901234","remediation":"Check /Users/alice/private-canary/.hpc-compose","exit_code":1}}' >&2
    exit 1
    ;;
  diff)
    echo '{{"schema_version":1,"level":"error","code":"hpc_compose::spec::load_failed","message":"failed to load compose spec from /Users/alice/private-canary/compose.yaml","remediation":"Pass -f compose.yaml","exit_code":2}}' >&2
    exit 2
    ;;
  *)
    exit 1
    ;;
esac
"#,
                spawn_marker.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        });

        // Protocol version negotiation: 2025-06-18, 2024-11-05, and default -> 2025-06-18.
        let init_new = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-06-18" }
            }))
            .unwrap();
        assert_eq!(init_new["result"]["protocolVersion"], "2025-06-18");

        let init_old = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "initialize",
                "params": { "protocolVersion": "2024-11-05" }
            }))
            .unwrap();
        assert_eq!(init_old["result"]["protocolVersion"], "2024-11-05");

        let init_default = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "initialize"
            }))
            .unwrap();
        assert_eq!(init_default["result"]["protocolVersion"], "2025-06-18");

        // Reversed stats window is rejected BEFORE spawning the CLI.
        let bad_win = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "stats", "arguments": { "window": "5..1" } }
            }))
            .unwrap();
        assert_eq!(bad_win["error"]["code"], -32602);
        assert!(
            bad_win["error"]["message"]
                .as_str()
                .unwrap()
                .contains("strictly less than")
        );
        assert!(
            !spawn_marker.exists(),
            "CLI must not be spawned for reversed window"
        );

        // Structured CLI error on status forwards code + fleet hint while scrubbing paths and secrets.
        let status_err = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "status", "arguments": { "job_id": "999" } }
            }))
            .unwrap();
        assert_eq!(status_err["result"]["isError"], true);
        let status_text = status_err["result"]["content"][0]["text"].as_str().unwrap();
        assert!(status_text.contains("hpc_compose::error"), "{status_text}");
        assert!(status_text.contains("fleet"), "{status_text}");
        assert!(status_text.contains("<path>"), "{status_text}");
        assert!(status_text.contains("HF_TOKEN=<redacted>"), "{status_text}");
        assert!(
            !status_text.contains("private-canary") && !status_text.contains("hf_1234567890"),
            "must never leak private paths or secrets: {status_text}"
        );

        // Structured CLI error on drift gives compose-file guidance without leaking private path.
        let drift_err = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": { "name": "drift", "arguments": { "job_id": "205" } }
            }))
            .unwrap();
        assert_eq!(drift_err["result"]["isError"], true);
        let drift_text = drift_err["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            drift_text.contains("hpc_compose::spec::load_failed"),
            "{drift_text}"
        );
        assert!(drift_text.contains("--compose-file"), "{drift_text}");
        assert!(!drift_text.contains("private-canary"), "{drift_text}");
    }

    fn assert_matches_json_schema(value: &JsonValue, schema: &JsonValue, path: &str) {
        if let Some(ty) = schema.get("type") {
            let allowed: Vec<&str> = match ty {
                JsonValue::String(s) => vec![s.as_str()],
                JsonValue::Array(arr) => arr.iter().filter_map(JsonValue::as_str).collect(),
                _ => Vec::new(),
            };
            let matches_type = allowed.iter().any(|t| match *t {
                "object" => value.is_object(),
                "array" => value.is_array(),
                "string" => value.is_string(),
                "boolean" => value.is_boolean(),
                "null" => value.is_null(),
                "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
                "number" => value.is_number(),
                _ => false,
            });
            assert!(
                matches_type,
                "schema type mismatch at {path}: expected {allowed:?}, got {value}"
            );
        }
        if let Some(min) = schema.get("minimum").and_then(JsonValue::as_f64)
            && let Some(num) = value.as_f64()
        {
            assert!(
                num >= min,
                "schema minimum mismatch at {path}: {num} < {min}"
            );
        }
        if let Some(obj) = value.as_object() {
            if let Some(required) = schema.get("required").and_then(JsonValue::as_array) {
                for key in required.iter().filter_map(JsonValue::as_str) {
                    assert!(
                        obj.contains_key(key),
                        "missing required key '{key}' at {path} in {value}"
                    );
                }
            }
            if let Some(props) = schema.get("properties").and_then(JsonValue::as_object) {
                for (key, prop_schema) in props {
                    if let Some(prop_val) = obj.get(key) {
                        assert_matches_json_schema(prop_val, prop_schema, &format!("{path}.{key}"));
                    }
                }
            }
        }
        if let Some(arr) = value.as_array()
            && let Some(item_schema) = schema.get("items")
        {
            for (idx, item) in arr.iter().enumerate() {
                assert_matches_json_schema(item, item_schema, &format!("{path}[{idx}]"));
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn protocol_2024_11_05_includes_serialized_json_in_content_while_2025_06_18_stays_summary_only()
    {
        let tmp = tempfile::tempdir().unwrap();
        let logs_dir = tmp.path().join(".hpc-compose/9020/logs");
        fs::create_dir_all(&logs_dir).unwrap();
        fs::write(
            logs_dir.join("trainer.log"),
            "step=1 loss=2.1\nstep=2 loss=1.4\n",
        )
        .unwrap();

        let make_session = || {
            McpSession::new(McpServerConfig {
                hpc_compose_bin: "/nonexistent/must-not-run".into(),
                project_root: tmp.path().to_path_buf(),
                archive_root: Some(tmp.path().to_path_buf()),
                compose_files: Vec::new(),
                allow_log_windows: true,
            })
        };

        // 2025-06-18 client receives concise summary only in content + structuredContent.
        let mut sess_new = make_session();
        let init_new = sess_new
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-06-18" }
            }))
            .unwrap();
        assert_eq!(init_new["result"]["protocolVersion"], "2025-06-18");
        let resp_new = sess_new
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "extract",
                    "arguments": {
                        "job_id": "9020",
                        "service": "trainer",
                        "name": "train_loss",
                        "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                        "x_group": 1,
                        "value_group": 2
                    }
                }
            }))
            .unwrap();
        let content_new = resp_new["result"]["content"].as_array().unwrap();
        assert_eq!(content_new.len(), 1);
        let summary_new = content_new[0]["text"].as_str().unwrap();
        assert!(
            summary_new.contains("rule 'train_loss'"),
            "custom rule_name must appear in summary: {summary_new}"
        );

        // 2024-11-05 client receives full serialized JSON payload in content.
        let mut sess_old = make_session();
        let init_old = sess_old
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2024-11-05" }
            }))
            .unwrap();
        assert_eq!(init_old["result"]["protocolVersion"], "2024-11-05");
        let resp_old = sess_old
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "extract",
                    "arguments": {
                        "job_id": "9020",
                        "service": "trainer",
                        "name": "train_loss",
                        "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                        "x_group": 1,
                        "value_group": 2
                    }
                }
            }))
            .unwrap();
        let content_old = resp_old["result"]["content"].as_array().unwrap();
        assert_eq!(content_old.len(), 2, "{content_old:?}");
        assert!(
            content_old[0]["text"]
                .as_str()
                .unwrap()
                .contains("rule 'train_loss'")
        );
        let parsed_json: JsonValue =
            serde_json::from_str(content_old[1]["text"].as_str().unwrap()).unwrap();
        assert_eq!(parsed_json, resp_old["result"]["structuredContent"]);
        assert_eq!(parsed_json["data"]["rule_name"], "train_loss");
        assert_eq!(parsed_json["data"]["value_last"], 1.4);
    }

    #[cfg(unix)]
    #[test]
    fn all_tools_structured_content_satisfies_advertised_output_schema() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let logs_dir = tmp.path().join(".hpc-compose/42/logs");
        fs::create_dir_all(&logs_dir).unwrap();
        fs::write(
            logs_dir.join("trainer.log"),
            "step=1 loss=2.5\nstep=2 loss=1.5\n",
        )
        .unwrap();

        let fake_cli = tmp.path().join("fake-schema-cli");
        fs::write(
            &fake_cli,
            r#"#!/bin/sh
case "$1" in
  jobs)
    echo '{"schema_version":1,"scan_root":".","jobs":[{"job_id":"42","display_name":"train","kind":"main","backend":"slurm","scheduler_state":"COMPLETED"}]}'
    ;;
  status)
    echo '{"schema_version":1,"record":{"job_id":"42","kind":"main","backend":"slurm"},"scheduler":{"state":"COMPLETED"},"attention":{"level":"completed","headline":"done"},"freshness":{"state":"live","observed_at_unix":100},"services":[]}'
    ;;
  stats)
    echo '{"schema_version":1,"job_id":"42","scheduler":{"state":"COMPLETED"},"summary":{"wall_seconds":120.0,"gpu_energy_wh":5.0,"coverage_ratio":1.0},"phases":{"phases":[{"name":"train","wall_seconds":120.0}],"unattributed_seconds":0.0}}'
    ;;
  diff)
    case "$2" in
      --jobs)
        echo '{"schema_version":1,"runs":[{"job_id":"42"},{"job_id":"43"}],"rows":[{"section":"host","path":"host.gpu_model","values":["A100","H100"]}]}'
        ;;
      --against-spec)
        echo '{"schema_version":1,"job_id":"42","config_changes":[],"resource_changes":[]}'
        ;;
    esac
    ;;
  events)
    echo '{"schema_version":1,"job_id":"42","events":[{"seq":1,"kind":"job.started"}],"truncated":false}'
    ;;
  *)
    exit 1
    ;;
esac
"#,
        )
        .unwrap();
        fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: true,
        });

        let list = sess
            .handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
            .unwrap();
        let schemas: BTreeMap<String, JsonValue> = list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| {
                (
                    t["name"].as_str().unwrap().to_string(),
                    t["outputSchema"].clone(),
                )
            })
            .collect();
        assert_eq!(schemas.len(), ALLOWED_TOOLS.len());

        let calls: [(&str, JsonValue); 8] = [
            ("fleet", json!({})),
            ("status", json!({"job_id": "42"})),
            ("stats", json!({"job_id": "42"})),
            ("compare", json!({"job_ids": ["42", "43"]})),
            ("drift", json!({"job_id": "42"})),
            ("events", json!({"job_id": "42"})),
            ("log_window", json!({"job_id": "42", "service": "trainer"})),
            (
                "extract",
                json!({
                    "job_id": "42",
                    "service": "trainer",
                    "name": "train_loss",
                    "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                    "x_group": 1,
                    "value_group": 2
                }),
            ),
        ];

        for (idx, (tool, arguments)) in calls.into_iter().enumerate() {
            let resp = sess
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": idx + 10,
                    "method": "tools/call",
                    "params": { "name": tool, "arguments": arguments }
                }))
                .unwrap();
            assert_ne!(resp["result"]["isError"], true, "{tool}: {resp}");
            let structured = &resp["result"]["structuredContent"];
            assert_matches_json_schema(structured, &schemas[tool], tool);
        }
    }

    #[cfg(unix)]
    #[test]
    fn path_starts_with_root_blocks_traversal_and_symlink_escapes_while_allowing_cleaned_children()
    {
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

        // Legitimate existing and deleted children under root are accepted.
        assert!(path_starts_with_root(
            &project.join("compose.yaml"),
            &project,
            &canon_root
        ));
        assert!(path_starts_with_root(
            &project.join("deleted_dir/compose.yaml"),
            &project,
            &canon_root
        ));
        assert!(path_starts_with_root(
            &project.join("sub/../compose.yaml"),
            &project,
            &canon_root
        ));

        // Traversal via `..` (both existing and nonexistent), sibling prefix,
        // existing symlink escape, nonexistent child under symlink escape,
        // symlink + `..` escape, and dangling symlink must all be rejected.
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
                !path_starts_with_root(&escaped, &project, &canon_root),
                "path escape must be rejected: {}",
                escaped.display()
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn run_cli_json_enforces_subprocess_timeout_and_kills_process_group_grandchild() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let hung_cli = tmp.path().join("hung-cli");
        fs::write(&hung_cli, "#!/bin/sh\nsleep 30\n").unwrap();
        fs::set_permissions(&hung_cli, fs::Permissions::from_mode(0o755)).unwrap();

        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: hung_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        })
        .with_cli_timeout(Duration::from_millis(150));

        let t0 = Instant::now();
        let err = sess
            .call_tool("status", &json!({"job_id": "42"}))
            .unwrap_err()
            .to_string();
        assert!(t0.elapsed() < Duration::from_secs(5), "hung cli not killed");
        assert!(err.contains("timed out"), "{err}");

        // A child that exits immediately while leaving a background grandchild holding
        // stdout open must also terminate within the timeout instead of blocking forever.
        let leaky_cli = tmp.path().join("leaky-cli");
        fs::write(&leaky_cli, "#!/bin/sh\n(sleep 30) &\nexit 0\n").unwrap();
        fs::set_permissions(&leaky_cli, fs::Permissions::from_mode(0o755)).unwrap();

        let mut leaky_sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: leaky_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        })
        .with_cli_timeout(Duration::from_millis(150));

        let t1 = Instant::now();
        let err2 = leaky_sess
            .call_tool("status", &json!({"job_id": "42"}))
            .unwrap_err()
            .to_string();
        assert!(
            t1.elapsed() < Duration::from_secs(5),
            "grandchild holding stdout open must not hang run_cli_json"
        );
        assert!(err2.contains("timed out"), "{err2}");
    }

    #[cfg(unix)]
    fn write_test_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;

        #[cfg(target_os = "macos")]
        {
            use std::sync::atomic::{AtomicU64, Ordering};
            static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
            if body.starts_with("#!/bin/sh\n") {
                let cache_dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
                if fs::create_dir_all(&cache_dir).is_ok()
                    && fs::symlink_metadata(&cache_dir)
                        .map(|m| m.is_dir())
                        .unwrap_or(false)
                    && fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o700)).is_ok()
                {
                    let tramp = cache_dir.join("tramp-sh");
                    if fs::symlink_metadata(&tramp).is_err() {
                        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
                        let tmp =
                            cache_dir.join(format!(".tramp-sh.tmp.{}.{seq}", std::process::id()));
                        if fs::write(&tmp, "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n").is_ok()
                            && fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755)).is_ok()
                        {
                            let _ =
                                fs::hard_link(&tmp, &tramp).or_else(|_| fs::rename(&tmp, &tramp));
                        }
                        let _ = fs::remove_file(&tmp);
                    }
                    let mut body_os = path.as_os_str().to_os_string();
                    body_os.push(".body");
                    let body_path = PathBuf::from(body_os);
                    if fs::write(&body_path, body).is_ok()
                        && fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644))
                            .is_ok()
                    {
                        let _ = fs::remove_file(path);
                        if fs::hard_link(&tramp, path).is_ok()
                            || std::os::unix::fs::symlink(&tramp, path).is_ok()
                        {
                            return;
                        }
                        let _ = fs::remove_file(&body_path);
                    }
                }
            }
        }
        let _ = fs::remove_file(path);
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn handle_rpc_covers_all_jsonrpc_error_codes_and_tool_execution_is_error() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "/nonexistent/hpc-compose-missing".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        });

        // Missing or empty method -> -32600 Invalid Request.
        let missing_method = sess
            .handle_rpc(&json!({"jsonrpc": "2.0", "id": 1}))
            .unwrap();
        assert_eq!(missing_method["error"]["code"], -32600);
        let empty_method = sess
            .handle_rpc(&json!({"jsonrpc": "2.0", "id": 2, "method": ""}))
            .unwrap();
        assert_eq!(empty_method["error"]["code"], -32600);

        // Unknown method -> -32601 Method Not Found.
        let unknown = sess
            .handle_rpc(&json!({"jsonrpc": "2.0", "id": 3, "method": "resources/list"}))
            .unwrap();
        assert_eq!(unknown["error"]["code"], -32601);

        // tools/call missing name, empty name, or non-object arguments -> -32602.
        let no_name = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "arguments": {} }
            }))
            .unwrap();
        assert_eq!(no_name["error"]["code"], -32602);

        let bad_args = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "fleet", "arguments": [1, 2] }
            }))
            .unwrap();
        assert_eq!(bad_args["error"]["code"], -32602);

        // tools/call with omitted arguments defaults to `{}` and surfaces CLI spawn failure as isError.
        let exec_err = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": { "name": "fleet" }
            }))
            .unwrap();
        assert_eq!(exec_err["result"]["isError"], true);
        assert!(
            exec_err["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("failed to run")
        );

        // Direct call_tool rejects non-object arguments.
        assert!(sess.call_tool("fleet", &json!("not-an-object")).is_err());
    }

    #[test]
    fn run_stdio_loop_and_read_bounded_line_handle_utf8_oversized_blank_malformed_and_ping() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: None,
            compose_files: Vec::new(),
            allow_log_windows: false,
        });

        let mut input = Vec::new();
        input.extend_from_slice(b"\n   \r\n"); // blank lines skipped
        input.extend_from_slice(&[0xff, 0xfe, b'\n']); // invalid UTF-8 -> -32700
        input.extend_from_slice(b"{not-json}\n"); // malformed JSON -> -32700
        input.extend_from_slice(&vec![b'x'; MAX_STDIO_LINE_BYTES + 16]); // oversized -> -32600
        input.push(b'\n');
        input.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"ping\"}\r\n");

        let mut reader = Cursor::new(input);
        let mut out = Vec::new();
        run_stdio_loop(&mut reader, &mut out, &mut sess).unwrap();

        let lines: Vec<JsonValue> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0]["error"]["code"], -32700);
        assert!(
            lines[0]["error"]["message"]
                .as_str()
                .unwrap()
                .contains("invalid UTF-8")
        );
        assert_eq!(lines[1]["error"]["code"], -32700);
        assert_eq!(lines[2]["error"]["code"], -32600);
        assert_eq!(lines[3]["id"], 7);
        assert!(lines[3]["result"].is_object());

        // Exercise chunked BufRead with Interrupted retry, EOF-without-newline,
        // oversized across chunks, and fatal I/O error propagation.
        struct ChunkedReader<'a> {
            data: &'a [u8],
            pos: usize,
            chunk: usize,
            eintr_once: bool,
            fail_eof: bool,
        }
        impl std::io::Read for ChunkedReader<'_> {
            fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
                unreachable!()
            }
        }
        impl BufRead for ChunkedReader<'_> {
            fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
                if !self.eintr_once {
                    self.eintr_once = true;
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "retry",
                    ));
                }
                if self.pos >= self.data.len() {
                    if self.fail_eof {
                        return Err(std::io::Error::other("broken pipe"));
                    }
                    return Ok(&[]);
                }
                let end = (self.pos + self.chunk).min(self.data.len());
                Ok(&self.data[self.pos..end])
            }
            fn consume(&mut self, amt: usize) {
                self.pos = (self.pos + amt).min(self.data.len());
            }
        }

        let mut r1 = ChunkedReader {
            data: b"hello_no_newline",
            pos: 0,
            chunk: 5,
            eintr_once: false,
            fail_eof: false,
        };
        assert!(matches!(
            read_bounded_stdio_line(&mut r1, 64).unwrap(),
            Some(StdioLine::Line(ref s)) if s == "hello_no_newline"
        ));
        assert!(read_bounded_stdio_line(&mut r1, 64).unwrap().is_none());

        let mut r2 = ChunkedReader {
            data: b"0123456789abcdef\nshort\n",
            pos: 0,
            chunk: 4,
            eintr_once: false,
            fail_eof: false,
        };
        assert!(matches!(
            read_bounded_stdio_line(&mut r2, 8).unwrap(),
            Some(StdioLine::TooLong)
        ));
        assert!(matches!(
            read_bounded_stdio_line(&mut r2, 8).unwrap(),
            Some(StdioLine::Line(ref s)) if s == "short"
        ));

        let mut r3 = ChunkedReader {
            data: b"",
            pos: 0,
            chunk: 4,
            eintr_once: true,
            fail_eof: true,
        };
        let mut sink = Vec::new();
        assert!(run_stdio_loop(&mut r3, &mut sink, &mut sess).is_err());
    }

    #[test]
    fn summarize_tool_call_text_and_cli_failure_formatting_cover_all_branches() {
        // Fleet with returned fallback, truncated without cursor, and preview entries.
        let fleet_sum = summarize_tool_call_text(
            "fleet",
            &json!({
                "call_id": "c1",
                "data": {
                    "total": 3,
                    "truncated": true,
                    "jobs": [
                        {"job_id": "101", "scheduler_state": "RUNNING", "display_name": "train"}
                    ]
                }
            }),
        );
        assert!(fleet_sum.contains("(truncated)"), "{fleet_sum}");
        assert!(fleet_sum.contains("101"), "{fleet_sum}");

        // Events truncated vs non-truncated.
        let ev_trunc = summarize_tool_call_text(
            "events",
            &json!({
                "call_id": "c2",
                "data": {"job_id": "101", "events": [{"seq": 1}], "truncated": true}
            }),
        );
        assert!(ev_trunc.contains("(truncated)"), "{ev_trunc}");

        // Extract with `name` fallback (when `rule_name` absent).
        let ext_sum = summarize_tool_call_text(
            "extract",
            &json!({
                "call_id": "c3",
                "data": {"name": "gpu_util", "matched_count": 4}
            }),
        );
        assert!(ext_sum.contains("gpu_util"), "{ext_sum}");
        assert!(ext_sum.contains("4 matched point(s)"), "{ext_sum}");

        // Unknown tool fallback.
        let other = summarize_tool_call_text("custom_tool", &json!({"call_id": "c4", "data": {}}));
        assert!(other.contains("custom_tool (c4): ok"), "{other}");

        // `parse_cli_error_envelope` ignores non-JSON, non-error, invalid code, empty message.
        let stderr = concat!(
            "plain text line\n",
            "{\"level\":\"info\",\"code\":\"E_OK\",\"message\":\"ignore\"}\n",
            "{\"level\":\"error\",\"code\":\"bad code!\",\"message\":\"ignore\"}\n",
            "{\"level\":\"error\",\"code\":\"E_EMPTY\",\"message\":\"   \"}\n",
            "{\"level\":\"error\",\"code\":\"E_NO_MUX\",\"exit_code\":7,\"message\":\"ControlMaster socket missing\",\"remediation\":\"Run login\"}\n"
        );
        let env = parse_cli_error_envelope(stderr.as_bytes()).unwrap();
        assert_eq!(env.code, "E_NO_MUX");
        assert_eq!(env.exit_code, Some(7));
        assert_eq!(env.remediation.as_deref(), Some("Run login"));

        // `format_cli_failure` for drift `--against-spec`, ControlMaster hint, and plain failure.
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            let status = std::process::ExitStatus::from_raw(2 << 8);

            let drift_msg = format_cli_failure(
                &["diff".into(), "--against-spec".into()],
                status,
                b"{\"level\":\"error\",\"code\":\"E_SPEC\",\"message\":\"compose spec not found\",\"remediation\":\"Pass -f\"}\n",
            );
            assert!(drift_msg.contains("E_SPEC"), "{drift_msg}");
            assert!(drift_msg.contains("--compose-file"), "{drift_msg}");

            let mux_msg = format_cli_failure(
                &["status".into()],
                status,
                b"{\"level\":\"error\",\"code\":\"E_MUX\",\"message\":\"ControlMaster mux-only\\u0007\\trefused\"}\n",
            );
            assert!(mux_msg.contains("hpc-compose remote login"), "{mux_msg}");

            let long_json = json!({
                "level": "error",
                "code": "E_LONG",
                "message": format!("{} failure", "a".repeat(300)),
            })
            .to_string();
            let plain_msg = format_cli_failure(&["status".into()], status, long_json.as_bytes());
            assert!(plain_msg.contains("E_LONG"), "{plain_msg}");
            assert!(plain_msg.len() < 300, "{plain_msg}");
        }

        // `is_plain_numeric_value` edge cases.
        assert!(!is_plain_numeric_value("\"42\""));
        assert!(!is_plain_numeric_value("'42'"));
        assert!(!is_plain_numeric_value(","));
        assert!(is_plain_numeric_value("42,"));

        // `escape_json_pointer` and `validate_cli_response` / `retain_observation_metadata` edges.
        assert_eq!(escape_json_pointer("a/b~c"), "a~1b~0c");
        let mut diff_data = json!({
            "schema_version": 1,
            "job_id": "42",
            "config_changes": [],
            "resource_changes": [
                {"path": "services.app.image", "old": "a", "new": "b"},
                {"path": "services.app.command", "old": "x", "new": "y"}
            ]
        });
        assert!(check_cli_response(&["diff".into()], &mut diff_data).is_ok());
        assert_eq!(
            diff_data["resource_changes"][0],
            json!({"path": "services.app.image"})
        );
        assert_eq!(
            diff_data["resource_changes"][1],
            json!({"path": "services.app.command"})
        );
        assert!(
            check_cli_response(&["unknown_cmd".into()], &mut json!({"schema_version": 1})).is_err()
        );

        let mut non_obj_rec = json!({"record": "not-an-object"});
        retain_observation_metadata(&mut non_obj_rec);
        assert!(non_obj_rec["record"].is_null());
    }

    #[cfg(unix)]
    #[test]
    fn tool_param_validation_events_truncation_and_log_window_budget_and_edges() {
        let tmp = tempfile::tempdir().unwrap();
        let archive = tmp.path().join("archive");
        fs::create_dir_all(&archive).unwrap();

        // Fake CLI that echoes valid JSON per subcommand and emits > MAX_EVENTS for events.
        let fake_cli = tmp.path().join("fake-hpc.sh");
        write_test_script(
            &fake_cli,
            r#"#!/bin/sh
cmd="$1"
case "$cmd" in
  status)
    echo '{"schema_version":1,"job_id":"42","scheduler":{"state":"RUNNING"},"record":{"job_id":"42","kind":"main"}}'
    ;;
  stats)
    echo '{"schema_version":1,"job_id":"42","scheduler":{"state":"RUNNING"},"summary":{"gpu_energy_wh":1.0}}'
    ;;
  diff)
    echo '{"schema_version":1,"job_id":"42","config_changes":[],"resource_changes":[]}'
    ;;
  events)
    i=0
    printf '{"schema_version":1,"job_id":"42","events":['
    while [ "$i" -lt 210 ]; do
      if [ "$i" -gt 0 ]; then printf ','; fi
      printf '{"seq":%d,"kind":"tick"}' "$i"
      i=$((i + 1))
    done
    printf ']}\n'
    ;;
  *)
    echo '{"schema_version":1,"jobs":[]}'
    ;;
esac
"#,
        );

        let mut offline = McpSession::new(McpServerConfig {
            hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(archive.clone()),
            compose_files: Vec::new(),
            allow_log_windows: true,
        });

        // `remote` rejected in offline `--archive-root` mode via push_common_scope.
        assert!(
            offline
                .call_tool("status", &json!({"job_id": "42", "remote": "cluster"}))
                .is_err()
        );
        // `status` with verify=true and archive_root works; non-bool verify rejected.
        assert!(
            offline
                .call_tool("status", &json!({"job_id": "42", "verify": true}))
                .is_ok()
        );
        assert!(
            offline
                .call_tool("status", &json!({"job_id": "42", "verify": "yes"}))
                .is_err()
        );
        // `stats` with valid --window and unknown parameter rejection.
        assert!(
            offline
                .call_tool("stats", &json!({"job_id": "42", "window": "100..200"}))
                .is_ok()
        );
        assert!(
            offline
                .call_tool("stats", &json!({"job_id": "42", "bogus": 1}))
                .is_err()
        );
        // `drift` with explicit job_id.
        assert!(offline.call_tool("drift", &json!({"job_id": "42"})).is_ok());

        // `fleet` parameter rejections: limit=0, bad cursor, non-string cursor, non-u64 limit.
        assert!(offline.call_tool("fleet", &json!({"limit": 0})).is_err());
        assert!(
            offline
                .call_tool("fleet", &json!({"cursor": "not_int"}))
                .is_err()
        );
        assert!(offline.call_tool("fleet", &json!({"cursor": 123})).is_err());
        assert!(
            offline
                .call_tool("fleet", &json!({"limit": "ten"}))
                .is_err()
        );

        // `compare` parameter rejections: missing job_ids, <2, >4, non-string item.
        assert!(offline.call_tool("compare", &json!({})).is_err());
        assert!(
            offline
                .call_tool("compare", &json!({"job_ids": ["1"]}))
                .is_err()
        );
        assert!(
            offline
                .call_tool("compare", &json!({"job_ids": ["1", "2", "3", "4", "5"]}))
                .is_err()
        );
        assert!(
            offline
                .call_tool("compare", &json!({"job_ids": ["1", 2]}))
                .is_err()
        );

        // `events` truncates > MAX_EVENTS both without `since` (drain head) and with `since` (truncate tail).
        let ev_tail = offline
            .call_tool("events", &json!({"job_id": "42"}))
            .unwrap();
        assert_eq!(ev_tail["data"]["truncated"], true);
        assert_eq!(
            ev_tail["data"]["events"].as_array().unwrap().len(),
            MAX_EVENTS
        );
        assert_eq!(ev_tail["data"]["events"][0]["seq"], 10);

        let ev_since = offline
            .call_tool("events", &json!({"job_id": "42", "since": 5}))
            .unwrap();
        assert_eq!(ev_since["data"]["truncated"], true);
        assert_eq!(
            ev_since["data"]["events"].as_array().unwrap().len(),
            MAX_EVENTS
        );
        assert_eq!(ev_since["data"]["events"][0]["seq"], 0);

        // `log_window` and `extract` parameter checks + missing log + budget exhaustion.
        assert!(
            offline
                .call_tool("log_window", &json!({"job_id": "42"}))
                .is_err()
        );
        assert!(
            offline
                .call_tool(
                    "log_window",
                    &json!({"job_id": "42", "service": "svc", "max_lines": 0})
                )
                .is_err()
        );
        assert!(
            offline
                .call_tool(
                    "extract",
                    &json!({"job_id": "42", "service": "svc", "pattern": "x=(1)", "value_group": 0})
                )
                .is_err()
        );
        assert!(
            offline
                .call_tool(
                    "extract",
                    &json!({"job_id": "42", "service": "svc", "pattern": "x=(1)", "x_group": 0})
                )
                .is_err()
        );
        assert!(
            offline
                .call_tool(
                    "extract",
                    &json!({"job_id": "42", "service": "missing", "pattern": "x=([0-9]+)"})
                )
                .is_err()
        );

        // Set up a log with CRLF and a final line without newline, plus test offset >= file_len
        // and call budget exhaustion.
        let logs_dir = archive.join("42/logs");
        fs::create_dir_all(&logs_dir).unwrap();
        let log_file = logs_dir.join("svc.log");
        fs::write(&log_file, "line1\r\nlast_no_nl\r").unwrap();

        let w1 = read_bounded_log_window(&log_file, 0, 10).unwrap();
        assert_eq!(w1.lines, vec!["line1", "last_no_nl"]);
        let w_eof = read_bounded_log_window(&log_file, 9999, 10).unwrap();
        assert!(w_eof.lines.is_empty());
        assert_eq!(w_eof.bytes_read, 0);
        // Directory is rejected as non-regular file.
        assert!(read_bounded_log_window(&logs_dir, 0, 10).is_err());

        // Oversized line ending in `\r` at window boundary.
        let big_log = logs_dir.join("big.log");
        let mut big = vec![b'a'; MAX_LOG_WINDOW_BYTES - 1];
        big.push(b'\r');
        big.extend_from_slice(b"tail\n");
        fs::write(&big_log, &big).unwrap();
        let w_big = read_bounded_log_window(&big_log, 0, 5).unwrap();
        assert_eq!(w_big.lines.len(), 1);
        assert!(!w_big.lines[0].ends_with('\r'));

        // Exhaust MAX_LOG_WINDOW_CALLS_PER_JOB for job 42.
        for _ in 0..MAX_LOG_WINDOW_CALLS_PER_JOB {
            offline
                .call_tool(
                    "log_window",
                    &json!({"job_id": "42", "service": "svc", "max_lines": 1}),
                )
                .unwrap();
        }
        let budget_err = offline
            .call_tool(
                "log_window",
                &json!({"job_id": "42", "service": "svc", "max_lines": 1}),
            )
            .unwrap_err();
        assert!(budget_err.to_string().contains("budget exhausted"));
    }

    #[test]
    fn archive_listing_display_name_and_service_log_resolution_cover_all_layouts() {
        let tmp = tempfile::tempdir().unwrap();

        // Missing archive_root and non-directory archive_root return errors.
        assert!(list_jobs_from_archive_root(&tmp.path().join("nope"), 10, 0).is_err());
        let plain_file = tmp.path().join("not_a_dir");
        fs::write(&plain_file, "x").unwrap();
        assert!(list_jobs_from_archive_root(&plain_file, 10, 0).is_err());

        // Build an archive with:
        // - root `record.json` (job 100) with `config_snapshot_yaml` containing `slurm.job_name`
        // - `<job>/record.json` (job 200) with `state.json` elapsed time & `requested_walltime`
        // - `.hpc-compose/jobs/` containing invalid JSON, missing job_id, invalid job_id, and valid job 300
        let archive = tmp.path().join("arch");
        fs::create_dir_all(archive.join(".hpc-compose/jobs")).unwrap();
        fs::create_dir_all(archive.join("200/logs")).unwrap();
        fs::create_dir_all(archive.join("300/logs")).unwrap();

        fs::write(
            archive.join("record.json"),
            serde_json::to_string(&json!({
                "job_id": "100",
                "submitted_at": 1000,
                "config_snapshot_yaml": "# comment\n\nname: top-fallback\nslurm:\n  nested:\n    deep: 1\n  job_name: 'slurm-name'\n",
                "service_logs": { "web": "200/logs/from_rel.log" }
            }))
            .unwrap(),
        )
        .unwrap();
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
        fs::write(
            archive.join("200/state.json"),
            serde_json::to_string(&json!({
                "job_status": "completed",
                "job_started_at": 2010,
                "job_finished_at": 2070
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(archive.join("200/logs/custom_api.log"), "ok\n").unwrap();
        fs::write(archive.join("200/logs/moved_svc.log"), "moved\n").unwrap();
        fs::write(archive.join("200/logs/from_rel.log"), "rel\n").unwrap();

        fs::write(archive.join(".hpc-compose/jobs/bad.json"), "{broken").unwrap();
        fs::write(
            archive.join(".hpc-compose/jobs/noid.json"),
            r#"{"submitted_at": 1}"#,
        )
        .unwrap();
        fs::write(
            archive.join(".hpc-compose/jobs/badid.json"),
            r#"{"job_id": "../escape"}"#,
        )
        .unwrap();
        fs::write(
            archive.join(".hpc-compose/jobs/300.json"),
            serde_json::to_string(&json!({
                "job_id": "300",
                "submitted_at": 3000,
                "compose_file": "/work/demo-proj/compose.yaml"
            }))
            .unwrap(),
        )
        .unwrap();

        let listed = list_jobs_from_archive_root(&archive, 10, 0).unwrap();
        let jobs = listed["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 3);
        assert_eq!(jobs[0]["job_id"], "300");
        assert_eq!(jobs[0]["is_latest"], true);
        assert_eq!(jobs[0]["display_name"], "demo-proj");
        assert_eq!(jobs[1]["job_id"], "200");
        assert_eq!(jobs[1]["display_name"], "train-v1");
        assert_eq!(jobs[1]["wall_elapsed_seconds"], 60);
        assert_eq!(jobs[1]["wall_limit_seconds"], 3600);
        assert_eq!(jobs[2]["job_id"], "100");
        assert_eq!(jobs[2]["display_name"], "slurm-name");

        // `extract_archive_display_name` fallback to top-level `name:` when `slurm` block has no `job_name`.
        let top_only = json!({
            "config_snapshot_yaml": "name: \"fallback-top\"\nslurm:\n  partition: gpu\nother:\n  x: 1\n"
        });
        assert_eq!(
            extract_archive_display_name(&top_only).as_deref(),
            Some("fallback-top")
        );

        // `resolve_service_log_path` resolves recorded absolute path, recorded remote basename
        // in archive_root, and recorded relative path.
        let sess = McpSession::new(McpServerConfig {
            hpc_compose_bin: "hpc-compose".into(),
            project_root: tmp.path().to_path_buf(),
            archive_root: Some(archive.clone()),
            compose_files: Vec::new(),
            allow_log_windows: true,
        });
        assert!(sess.resolve_service_log_path("200", "api").is_ok());
        assert!(sess.resolve_service_log_path("200", "moved").is_ok());

        // Relative recorded path via `.hpc-compose/jobs/100.json`.
        fs::write(
            archive.join(".hpc-compose/jobs/100.json"),
            serde_json::to_string(&json!({
                "job_id": "100",
                "service_logs": { "web": "200/logs/from_rel.log" }
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(sess.resolve_service_log_path("100", "web").is_ok());
        assert!(sess.resolve_service_log_path("100", "nonexistent").is_err());

        // `path_starts_with_root` with relative candidate and CurDir `.` component.
        let canon_arch = archive.canonicalize().unwrap();
        assert!(path_starts_with_root(
            Path::new("./200/logs/custom_api.log"),
            &archive,
            &canon_arch
        ));
        assert!(resolve_confined_candidate(Path::new("/..")).is_none());
    }
}
