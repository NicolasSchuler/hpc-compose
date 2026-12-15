//! Policy-compiled read-only MCP JSON-RPC 2.0 `stdio` server exposing the 8
//! bounded tools (`fleet`, `status`, `stats`, `compare`, `drift`, `events`,
//! consent-gated `log_window`, and consent-gated deterministic `extract`).

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use anyhow::{Context, Result, anyhow, bail};
use regex::Regex;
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
            next_call_seq: 1,
            evicted_up_to_seq: 0,
            receipts: Vec::new(),
            results_by_call_id: BTreeMap::new(),
            log_window_calls_by_job: BTreeMap::new(),
        }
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
            "initialize" => Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2024-11-05",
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
            })),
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
                    Ok(val) => Some(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{
                                "type": "text",
                                "text": serde_json::to_string(&val).unwrap_or_default()
                            }],
                            "structuredContent": val
                        }
                    })),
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
        let out = cmd
            .output()
            .with_context(|| format!("failed to run {}", self.config.hpc_compose_bin))?;
        if !out.status.success() {
            bail!(
                "hpc-compose {} failed ({}). Run it locally to inspect private diagnostics.",
                argv[0],
                out.status,
            );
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
        reject_unknown_keys(args, &["remote"])?;
        let remote = optional_str_arg(args, "remote")?;
        if let Some(root) = self.config.archive_root.as_ref() {
            if remote.is_some() {
                return Err(ToolCallError::InvalidParams(anyhow!(
                    "remote is not permitted when server is running in offline --archive-root mode"
                )));
            }
            let data = list_jobs_from_archive_root(root).map_err(ToolCallError::Execution)?;
            return Ok(self.record_call(
                "fleet",
                format!("archive_offline root={}", root.display()),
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
        let mut data = self
            .run_cli_json(&argv, remote)
            .map_err(ToolCallError::Execution)?;
        if let Some(arr) = data.get_mut("jobs").and_then(JsonValue::as_array_mut)
            && arr.len() > MAX_FLEET_JOBS
        {
            arr.truncate(MAX_FLEET_JOBS);
        }
        let included_log_text = if !self.config.allow_log_windows {
            strip_fleet_error_log_lines(&mut data);
            false
        } else {
            scrub_fleet_error_log_lines(&mut data)
        };
        Ok(self.record_call("fleet", argv.join(" "), included_log_text, data))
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

/// Scrubs common credential tokens, Bearer headers, URL basic-auth passwords,
/// CLI credential flags, and sensitive `KEY=VAL` / `KEY: VAL` assignments from
/// log text before regex scanning or returning log windows.
#[must_use]
pub fn scrub_sensitive_log_text(text: &str) -> String {
    static RULES: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    let rules = RULES.get_or_init(|| {
        const SENSITIVE_KEY: &str =
            r"(?:[A-Za-z0-9_]*(?:SECRET|PASSWORD|PASSWD|API_KEY|ACCESS_KEY|PRIVATE_KEY|CREDENTIAL|COOKIE|BEARER)[A-Za-z0-9_]*|(?:[A-Za-z0-9_]*_)?(?:TOKEN|AUTH|AUTHORIZATION|SESSION)(?:_[A-Za-z0-9_]*)?)";
        let gh = r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b";
        let cli_eq =
            r#"(?i)(--(?:[A-Za-z0-9_.-]*\.)?(?:token|password|passwd|secret|api[-_]?key|access[-_]?key|auth[-_]?token|client[-_]?secret)=)('[^']*'|"[^"]*"|[^\s"'`]+)"#;
        let cli_sp =
            r#"(?i)(--(?:[A-Za-z0-9_.-]*\.)?(?:token|password|passwd|secret|api[-_]?key|access[-_]?key|auth[-_]?token|client[-_]?secret)\s+)('[^']*'|"[^"]*"|[^\s"'`]+)"#;
        let sq = format!(r"(?i)'({SENSITIVE_KEY})=([^']*)'");
        let dq = format!(r#"(?i)"({SENSITIVE_KEY})=([^"]*)""#);
        let kv_eq = format!(r#"(?i)\b({SENSITIVE_KEY})=('[^']*'|"[^"]*"|[^\s"'`]+)"#);
        let kv_colon =
            format!(r#"(?i)(["']?\b{SENSITIVE_KEY}["']?\s*:\s*)('[^']*'|"[^"]*"|[^\s"'`]+)"#);
        let specs: [(&str, &'static str); 13] = [
            (r"\bhf_[A-Za-z0-9]{20,}\b", "<redacted>"),
            (gh, "<redacted>"),
            (r"\bAKIA[0-9A-Z]{16}\b", "<redacted>"),
            (r"\bsk-[A-Za-z0-9_-]{20,}\b", "<redacted>"),
            (r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}", "Bearer <redacted>"),
            (
                r"(?i)\b(Basic|Digest|Token)\s+[A-Za-z0-9._~+/=-]{6,}",
                "$1 <redacted>",
            ),
            (r"(?i)(https?://[^/\s:@]+:)([^/\s@]+)(@)", "$1<redacted>$3"),
            (cli_eq, "$1<redacted>"),
            (cli_sp, "$1<redacted>"),
            (&sq, "'$1=<redacted>'"),
            (&dq, "\"$1=<redacted>\""),
            (&kv_eq, "$1=<redacted>"),
            (&kv_colon, "$1<redacted>"),
        ];
        specs
            .into_iter()
            .map(|(pat, rep)| (Regex::new(pat).unwrap(), rep))
            .collect()
    });

    let mut out = text.to_string();
    for (re, replacement) in rules {
        if re.is_match(&out) {
            out = re.replace_all(&out, *replacement).into_owned();
        }
    }
    out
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

fn list_jobs_from_archive_root(archive_root: &Path) -> Result<JsonValue> {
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

        let mut scheduler_state: Option<String> = None;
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
                        .map(String::from);
                }
                break;
            }
        }

        let entry = json!({
            "job_id": job_id,
            "kind": kind,
            "backend": backend,
            "submitted_at": submitted_at,
            "scheduler_state": scheduler_state,
            "runtime_job_root_present": runtime_present,
        });
        by_job_id
            .entry(job_id.to_string())
            .or_insert((submitted_at, entry));
    }

    let mut sorted: Vec<(String, u64, JsonValue)> = by_job_id
        .into_iter()
        .map(|(id, (ts, entry))| (id, ts, entry))
        .collect();
    sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
    sorted.truncate(MAX_FLEET_JOBS);
    let jobs: Vec<JsonValue> = sorted
        .into_iter()
        .enumerate()
        .map(|(idx, (_, _, mut entry))| {
            if let Some(obj) = entry.as_object_mut() {
                obj.insert("is_latest".to_string(), json!(idx == 0));
            }
            entry
        })
        .collect();

    Ok(json!({
        "schema_version": 1,
        "mode": "archive_offline",
        "scan_root": canonical_root,
        "jobs": jobs,
    }))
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

#[must_use]
pub fn tool_descriptors(allow_log_windows: bool) -> Vec<JsonValue> {
    let mut tools = vec![
        json!({
            "name": "fleet",
            "description": "List tracked jobs with status (read-only, <=50 jobs)",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6]) queried fail-closed via --mux-only"
                    }
                },
                "required": [],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "status",
            "description": "Inspect job status, attention, freshness, and optional verify verdict (read-only)",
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
            }
        }),
        json!({
            "name": "stats",
            "description": "Read coverage-aware telemetry summary and --by-phase attribution (read-only)",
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
                        "description": "Optional Unix timestamp analysis window (<start_unix>..<end_unix>)"
                    },
                    "remote": {
                        "type": "string",
                        "description": "Optional SSH destination (host alias, user@host, or [ipv6])"
                    }
                },
                "required": [],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "compare",
            "description": "Compare 2..=4 jobs via diff --jobs --by-phase (read-only)",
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
            }
        }),
        json!({
            "name": "drift",
            "description": "Check config drift via diff --against-spec (read-only)",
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
            }
        }),
        json!({
            "name": "events",
            "description": "Read append-only supervisor events.jsonl (<=200 events, read-only)",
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
            }
        }),
        json!({
            "name": "log_window",
            "description": if allow_log_windows {
                "Read bounded secret-scrubbed log window by byte log_offset (<=200 lines, <=16 KiB, <=3 calls/job; consent granted)"
            } else {
                "Disabled in default telemetry-only mode (requires --allow-log-windows consent)"
            },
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
            }
        }),
        json!({
            "name": "extract",
            "description": if allow_log_windows {
                "Deterministic bounded linear-time regex numeric series extractor over scrubbed logs (returns numbers only, <=8 MiB scan, <=2000 points; consent granted)"
            } else {
                "Disabled in default telemetry-only mode (client-supplied log regex requires --allow-log-windows consent)"
            },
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
            }
        }),
    ];
    let read_only_annotations = json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false
    });
    for tool in &mut tools {
        if let Some(obj) = tool.as_object_mut() {
            obj.insert("annotations".into(), read_only_annotations.clone());
        }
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
        assert_eq!(tools.len(), 8);
        for tool in tools {
            let schema = &tool["inputSchema"];
            assert_eq!(schema["type"], "object", "tool missing inputSchema: {tool}");
            assert!(schema["properties"].is_object());
            assert!(schema["required"].is_array());
            assert_eq!(schema["additionalProperties"], false);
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
                assert_eq!(&serde_json::from_str::<JsonValue>(text).unwrap(), result);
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
            ("header Basic dXNlcjpwYXNz", "Basic", "dXNlcjpwYXNz"),
            ("header Digest deadbeef1234", "Digest", "deadbeef1234"),
            ("header Token my_secret_tok", "Token", "my_secret_tok"),
        ] {
            let scrubbed = scrub_sensitive_log_text(raw);
            assert!(
                scrubbed.contains(&format!("{scheme} <redacted>")),
                "{scrubbed}"
            );
            assert!(!scrubbed.contains(leaked), "{scrubbed}");
        }

        // Ordinary training metrics remain untouched.
        let clean = "step=2 loss=1.5 tokens_per_s=4100";
        assert_eq!(scrub_sensitive_log_text(clean), clean);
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
        for allow in [false, true] {
            let tools = tool_descriptors(allow);
            assert_eq!(tools.len(), ALLOWED_TOOLS.len());
            for tool in tools {
                assert_eq!(tool["annotations"]["readOnlyHint"], true);
                assert_eq!(tool["annotations"]["destructiveHint"], false);
                assert_eq!(tool["annotations"]["idempotentHint"], true);
                assert_eq!(tool["annotations"]["openWorldHint"], false);
            }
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
}
