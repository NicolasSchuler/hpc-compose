//! MCP session state, typed tool dispatch, and stdio JSON-RPC 2.0 server loop.

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};

use crate::drafter::{ExtractLimits, ExtractRuleSpec, run_extract_rule_bounded};
use crate::hex::encode_hex;
use crate::numbers_by_ref::ToolCallReceipt;
use crate::policy::{
    DEFAULT_FLEET_LIMIT, MAX_COMPARE_JOBS, MAX_EVENTS, MAX_FLEET_JOBS,
    MAX_LOG_WINDOW_CALLS_PER_JOB, MAX_LOG_WINDOW_LINES, MAX_SESSION_RECEIPTS, MAX_STDIO_LINE_BYTES,
    validate_ident, validate_job_id, validate_remote_host, validate_window,
};

use super::cli_runner::{CliCommand, CliScope, run_cli_json};
use super::descriptors::tool_descriptors;
use super::fs_scope::{job_within_project_root, resolve_service_log_path};
use super::log_window::read_bounded_log_window;
use super::protocol::{
    CallId, CompareArgs, DriftArgs, EventsArgs, ExtractArgs, FleetArgs, JsonRpcResponse,
    LogWindowArgs, McpProtocolVersion, McpTool, RPC_INVALID_PARAMS, RPC_INVALID_REQUEST,
    RPC_METHOD_NOT_FOUND, RPC_PARSE_ERROR, RpcId, StatsArgs, StatusArgs, StdioLine, ToolCallError,
    invalid_params, parse_json_rpc_request, parse_tool_args, parse_tools_call_params,
    read_bounded_stdio_line,
};
use super::sanitize::{project_fleet_job, summarize_tool_call_text};
use super::scrub::scrub_sensitive_log_text;

/// Runtime configuration for the read-only MCP stdio server.
#[derive(Debug, Clone)]
pub struct McpServerConfig {
    /// Path or executable name of the `hpc-compose` CLI binary.
    pub hpc_compose_bin: String,
    /// Project directory used as working directory and local `fleet` scope boundary.
    pub project_root: PathBuf,
    /// Optional unpacked archive directory for offline `--archive-root` inspection.
    pub archive_root: Option<PathBuf>,
    /// Optional compose spec files forwarded via `-f` to `drift` (`diff --against-spec`).
    pub compose_files: Vec<PathBuf>,
    /// Explicit opt-in enabling consent-gated `log_window` and `extract` tools.
    pub allow_log_windows: bool,
    /// Timeout enforced on every read-only `hpc-compose` CLI subprocess invocation.
    pub cli_timeout: Duration,
}

pub(super) struct McpSession {
    pub(super) config: McpServerConfig,
    protocol_version: McpProtocolVersion,
    next_call_seq: u64,
    evicted_up_to_seq: u64,
    pub(super) receipts: VecDeque<ToolCallReceipt>,
    pub(super) results_by_call_id: BTreeMap<CallId, JsonValue>,
    log_window_calls_by_job: BTreeMap<String, usize>,
}

impl McpSession {
    #[must_use]
    pub(super) fn new(config: McpServerConfig) -> Self {
        Self {
            config,
            protocol_version: McpProtocolVersion::LATEST,
            next_call_seq: 1,
            evicted_up_to_seq: 0,
            receipts: VecDeque::new(),
            results_by_call_id: BTreeMap::new(),
            log_window_calls_by_job: BTreeMap::new(),
        }
    }

    /// Resolves a previously recorded tool result by `call_id`, returning an
    /// explicit expired-reference error if the call was evicted by the bounded
    /// session retention cap (`MAX_SESSION_RECEIPTS`).
    #[cfg(test)]
    pub(super) fn get_recorded_result(&self, call_id: &str) -> Result<&JsonValue> {
        if let Some(parsed) = CallId::parse(call_id) {
            if let Some(val) = self.results_by_call_id.get(&parsed) {
                return Ok(val);
            }
            if parsed.seq() <= self.evicted_up_to_seq {
                anyhow::bail!(
                    "expired reference: call_id '{call_id}' was evicted from session retention ledger (max {MAX_SESSION_RECEIPTS} retained receipts)"
                );
            }
        }
        anyhow::bail!("unknown call_id '{call_id}'")
    }

    pub(super) fn record_call(
        &mut self,
        tool: McpTool,
        args_summary: String,
        included_log_text: bool,
        data: JsonValue,
    ) -> JsonValue {
        let call_id = CallId::new(self.next_call_seq);
        self.next_call_seq += 1;
        let call_id_str = call_id.to_string();
        let canonical = serde_json::to_string(&data).unwrap_or_default();
        let sha = encode_hex(&Sha256::digest(canonical.as_bytes()));
        let receipt = ToolCallReceipt {
            call_id: call_id_str.clone(),
            tool: tool.as_str().to_string(),
            args_summary,
            payload_bytes: canonical.len(),
            included_log_text,
            result_sha256: sha,
        };
        while self.receipts.len() >= MAX_SESSION_RECEIPTS {
            if let Some(oldest) = self.receipts.pop_front()
                && let Some(oldest_id) = CallId::parse(&oldest.call_id)
            {
                self.results_by_call_id.remove(&oldest_id);
                self.evicted_up_to_seq = self.evicted_up_to_seq.max(oldest_id.seq());
            }
        }
        self.receipts.push_back(receipt.clone());
        self.results_by_call_id.insert(call_id, data.clone());
        json!({
            "call_id": call_id_str,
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
    pub(super) fn handle_rpc(&mut self, req: &JsonValue) -> Option<JsonValue> {
        let parsed = match parse_json_rpc_request(req) {
            Ok(parsed) => parsed,
            Err(err_resp) => return Some(err_resp.into_json()),
        };

        // JSON-RPC 2.0 notifications omit `id` and MUST NOT receive a reply.
        let id = parsed.id?;

        let response = match parsed.method.as_str() {
            "initialize" => {
                let negotiated = McpProtocolVersion::negotiate(&parsed.params);
                self.protocol_version = negotiated;
                JsonRpcResponse::ok(
                    id,
                    json!({
                        "protocolVersion": negotiated.as_str(),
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
                    }),
                )
            }
            "ping" => JsonRpcResponse::ok(id, json!({})),
            "tools/list" => JsonRpcResponse::ok(
                id,
                json!({ "tools": tool_descriptors(self.config.allow_log_windows) }),
            ),
            "tools/call" => self.handle_tools_call(id, &parsed.params),
            other => JsonRpcResponse::error(
                id,
                RPC_METHOD_NOT_FOUND,
                format!("method not found: {other}"),
            ),
        };
        Some(response.into_json())
    }

    fn handle_tools_call(&mut self, id: RpcId, params: &JsonValue) -> JsonRpcResponse {
        let (name, args) = match parse_tools_call_params(params) {
            Ok(pair) => pair,
            Err(msg) => return JsonRpcResponse::error(id, RPC_INVALID_PARAMS, msg),
        };
        let Some(tool) = McpTool::from_name(&name) else {
            return JsonRpcResponse::error(
                id,
                RPC_INVALID_PARAMS,
                format!(
                    "tool '{name}' is not in the policy-compiled read-only allowlist (zero actuator surface)"
                ),
            );
        };
        match self.dispatch_tool(tool, &args) {
            Ok(val) => {
                let summary = summarize_tool_call_text(tool, &val);
                let content = if self.protocol_version.includes_json_text_fallback() {
                    let serialized =
                        serde_json::to_string(&val).unwrap_or_else(|_| "{}".to_string());
                    json!([
                        { "type": "text", "text": summary },
                        { "type": "text", "text": serialized }
                    ])
                } else {
                    json!([{ "type": "text", "text": summary }])
                };
                JsonRpcResponse::ok(
                    id,
                    json!({
                        "content": content,
                        "structuredContent": val
                    }),
                )
            }
            Err(ToolCallError::InvalidParams(err)) => {
                JsonRpcResponse::error(id, RPC_INVALID_PARAMS, format!("{err:#}"))
            }
            Err(ToolCallError::Execution(err)) => JsonRpcResponse::ok(
                id,
                json!({
                    "content": [{
                        "type": "text",
                        "text": format!("{err:#}")
                    }],
                    "isError": true
                }),
            ),
        }
    }

    #[cfg(test)]
    pub(super) fn call_tool(&mut self, name: &str, args: &JsonValue) -> Result<JsonValue> {
        let tool = McpTool::from_name(name).ok_or_else(|| {
            anyhow!(
                "tool '{name}' is not in the policy-compiled read-only allowlist (zero actuator surface)"
            )
        })?;
        self.dispatch_tool(tool, args)
            .map_err(ToolCallError::into_anyhow)
    }

    fn dispatch_tool(
        &mut self,
        tool: McpTool,
        args: &JsonValue,
    ) -> std::result::Result<JsonValue, ToolCallError> {
        match tool {
            McpTool::Fleet => self.tool_fleet(args),
            McpTool::Status => self.tool_status(args),
            McpTool::Stats => self.tool_stats(args),
            McpTool::Compare => self.tool_compare(args),
            McpTool::Drift => self.tool_drift(args),
            McpTool::Events => self.tool_events(args),
            McpTool::LogWindow => self.tool_log_window(args),
            McpTool::Extract => self.tool_extract(args),
        }
    }

    fn resolve_cli_scope(
        &self,
        remote: Option<String>,
    ) -> std::result::Result<CliScope, ToolCallError> {
        if let Some(root) = self.config.archive_root.as_ref() {
            if remote.is_some() {
                return Err(invalid_params(
                    "remote is not permitted when server is running in offline --archive-root mode",
                ));
            }
            return Ok(CliScope::Archive(root.clone()));
        }
        if let Some(host) = remote {
            validate_remote_host(&host).map_err(ToolCallError::InvalidParams)?;
            return Ok(CliScope::Remote(host));
        }
        Ok(CliScope::Local)
    }

    fn execute_cli(
        &self,
        cmd_spec: &CliCommand,
    ) -> std::result::Result<(Vec<String>, JsonValue), ToolCallError> {
        run_cli_json(
            &self.config.hpc_compose_bin,
            &self.config.project_root,
            self.config.cli_timeout,
            cmd_spec,
        )
        .map_err(ToolCallError::Execution)
    }

    fn tool_fleet(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: FleetArgs = parse_tool_args(McpTool::Fleet, args)?;
        let limit = match parsed.limit {
            Some(0) => return Err(invalid_params("limit must be at least 1")),
            Some(v) => v.min(MAX_FLEET_JOBS as u64) as usize,
            None => DEFAULT_FLEET_LIMIT,
        };
        let offset = match parsed.cursor.as_deref() {
            None => 0usize,
            Some(raw) => raw.parse::<usize>().map_err(|_| {
                invalid_params(format!(
                    "invalid cursor '{raw}': expected non-negative integer offset"
                ))
            })?,
        };
        let scope = self.resolve_cli_scope(parsed.remote)?;
        let is_remote = matches!(scope, CliScope::Remote(_));
        let archive_mode = matches!(scope, CliScope::Archive(_));
        let cmd_spec = CliCommand::Fleet { scope };
        let (argv, raw_data) = self.execute_cli(&cmd_spec)?;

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
        let scoped_jobs: Vec<JsonValue> = if is_remote || archive_mode {
            raw_jobs
        } else {
            raw_jobs
                .into_iter()
                .filter(|job| job_within_project_root(job, &canonical_project_root))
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

        let scan_root = if let Some(root) = self.config.archive_root.as_ref() {
            raw_data
                .get("scan_root")
                .cloned()
                .unwrap_or_else(|| json!(root.canonicalize().unwrap_or_else(|_| root.clone())))
        } else if is_remote {
            raw_data
                .get("scan_root")
                .cloned()
                .unwrap_or_else(|| json!(canonical_project_root))
        } else {
            json!(canonical_project_root)
        };
        let mut payload = serde_json::Map::new();
        payload.insert("schema_version".into(), json!(1));
        if archive_mode {
            payload.insert("mode".into(), json!("archive_offline"));
        }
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
            McpTool::Fleet,
            format!("{} limit={limit} cursor={offset}", argv.join(" ")),
            included_log_text,
            data,
        ))
    }

    fn tool_status(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: StatusArgs = parse_tool_args(McpTool::Status, args)?;
        if let Some(jid) = parsed.job_id.as_deref() {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
        }
        let scope = self.resolve_cli_scope(parsed.remote)?;
        let cmd_spec = CliCommand::Status {
            job_id: parsed.job_id,
            verify: parsed.verify.unwrap_or(false),
            scope,
        };
        let (argv, data) = self.execute_cli(&cmd_spec)?;
        Ok(self.record_call(McpTool::Status, argv.join(" "), false, data))
    }

    fn tool_stats(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: StatsArgs = parse_tool_args(McpTool::Stats, args)?;
        if let Some(jid) = parsed.job_id.as_deref() {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
        }
        if let Some(win) = parsed.window.as_deref() {
            validate_window(win).map_err(ToolCallError::InvalidParams)?;
        }
        let scope = self.resolve_cli_scope(parsed.remote)?;
        let cmd_spec = CliCommand::Stats {
            job_id: parsed.job_id,
            window: parsed.window,
            scope,
        };
        let (argv, data) = self.execute_cli(&cmd_spec)?;
        Ok(self.record_call(McpTool::Stats, argv.join(" "), false, data))
    }

    fn tool_compare(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: CompareArgs = parse_tool_args(McpTool::Compare, args)?;
        if parsed.job_ids.len() < 2 || parsed.job_ids.len() > MAX_COMPARE_JOBS {
            return Err(invalid_params(format!(
                "compare requires between 2 and {MAX_COMPARE_JOBS} job IDs"
            )));
        }
        for jid in &parsed.job_ids {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
        }
        let scope = self.resolve_cli_scope(parsed.remote)?;
        let cmd_spec = CliCommand::Compare {
            job_ids: parsed.job_ids,
            scope,
        };
        let (argv, data) = self.execute_cli(&cmd_spec)?;
        Ok(self.record_call(McpTool::Compare, argv.join(" "), false, data))
    }

    fn tool_drift(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: DriftArgs = parse_tool_args(McpTool::Drift, args)?;
        if let Some(jid) = parsed.job_id.as_deref() {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
        }
        let scope = self.resolve_cli_scope(parsed.remote)?;
        let cmd_spec = CliCommand::Drift {
            compose_files: self.config.compose_files.clone(),
            job_id: parsed.job_id,
            scope,
        };
        let (argv, data) = self.execute_cli(&cmd_spec)?;
        Ok(self.record_call(McpTool::Drift, argv.join(" "), false, data))
    }

    fn tool_events(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: EventsArgs = parse_tool_args(McpTool::Events, args)?;
        if let Some(jid) = parsed.job_id.as_deref() {
            validate_job_id(jid).map_err(ToolCallError::InvalidParams)?;
        }
        let scope = self.resolve_cli_scope(parsed.remote)?;
        let since = parsed.since;
        let cmd_spec = CliCommand::Events {
            job_id: parsed.job_id,
            since,
            limit: MAX_EVENTS,
            scope,
        };
        let (argv, mut data) = self.execute_cli(&cmd_spec)?;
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
        Ok(self.record_call(McpTool::Events, argv.join(" "), false, data))
    }

    fn tool_log_window(
        &mut self,
        args: &JsonValue,
    ) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: LogWindowArgs = parse_tool_args(McpTool::LogWindow, args)?;
        if !self.config.allow_log_windows {
            return Err(ToolCallError::Execution(anyhow!(
                "log_window is disabled in default telemetry-only mode; restart with --allow-log-windows to grant explicit consent"
            )));
        }
        validate_job_id(&parsed.job_id).map_err(ToolCallError::InvalidParams)?;
        validate_ident("service", &parsed.service).map_err(ToolCallError::InvalidParams)?;
        let offset = parsed.log_offset.unwrap_or(0);
        let max_lines = match parsed.max_lines {
            Some(0) => return Err(invalid_params("max_lines must be at least 1")),
            Some(v) => v.min(MAX_LOG_WINDOW_LINES as u64) as usize,
            None => MAX_LOG_WINDOW_LINES,
        };

        let current_calls = self
            .log_window_calls_by_job
            .get(&parsed.job_id)
            .copied()
            .unwrap_or(0);
        if current_calls >= MAX_LOG_WINDOW_CALLS_PER_JOB {
            return Err(ToolCallError::Execution(anyhow!(
                "log_window call budget exhausted ({MAX_LOG_WINDOW_CALLS_PER_JOB} calls max per job)"
            )));
        }

        let path = resolve_service_log_path(
            &self.config.project_root,
            self.config.archive_root.as_deref(),
            &parsed.job_id,
            &parsed.service,
        )
        .map_err(ToolCallError::Execution)?;
        let window =
            read_bounded_log_window(&path, offset, max_lines).map_err(ToolCallError::Execution)?;
        *self
            .log_window_calls_by_job
            .entry(parsed.job_id.clone())
            .or_insert(0) += 1;

        let data = json!({
            "job_id": parsed.job_id,
            "service": parsed.service,
            "log_offset": offset,
            "bytes_read": window.bytes_read,
            "next_offset": window.next_offset,
            "lines": window.lines,
        });
        Ok(self.record_call(
            McpTool::LogWindow,
            format!(
                "job={} service={} offset={offset} max_lines={max_lines}",
                parsed.job_id, parsed.service
            ),
            true,
            data,
        ))
    }

    fn tool_extract(&mut self, args: &JsonValue) -> std::result::Result<JsonValue, ToolCallError> {
        let parsed: ExtractArgs = parse_tool_args(McpTool::Extract, args)?;
        if !self.config.allow_log_windows {
            return Err(ToolCallError::Execution(anyhow!(
                "extract with client-supplied log regex is disabled in default telemetry-only mode; restart with --allow-log-windows to grant explicit consent"
            )));
        }
        validate_job_id(&parsed.job_id).map_err(ToolCallError::InvalidParams)?;
        validate_ident("service", &parsed.service).map_err(ToolCallError::InvalidParams)?;
        if parsed.pattern.is_empty() {
            return Err(invalid_params(
                "missing required string parameter 'pattern'",
            ));
        }
        let value_group = parsed.value_group.unwrap_or(1);
        if value_group == 0 {
            return Err(invalid_params("value_group must be >= 1"));
        }
        let x_group = match parsed.x_group {
            Some(0) => return Err(invalid_params("x_group must be >= 1")),
            other => other.map(|v| v as usize),
        };
        let rule = ExtractRuleSpec {
            name: parsed
                .name
                .unwrap_or_else(|| "extracted_metric".to_string()),
            service: parsed.service.clone(),
            pattern: parsed.pattern,
            value_group: value_group as usize,
            x_group,
            unit: parsed.unit,
            monotone: parsed.monotone.unwrap_or(false),
        };
        let path = resolve_service_log_path(
            &self.config.project_root,
            self.config.archive_root.as_deref(),
            &parsed.job_id,
            &parsed.service,
        )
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
            ExtractLimits::MCP_DEFAULT,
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
            McpTool::Extract,
            format!(
                "job={} service={} rule={}",
                parsed.job_id, parsed.service, rule.name
            ),
            false,
            data,
        ))
    }
}

/// Runs the bounded MCP JSON-RPC 2.0 loop over arbitrary `reader` and `writer`.
pub(super) fn run_stdio_loop<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    session: &mut McpSession,
) -> Result<()> {
    loop {
        let next = match read_bounded_stdio_line(reader, MAX_STDIO_LINE_BYTES) {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(err) if err.kind() == std::io::ErrorKind::InvalidData => {
                let err_resp = JsonRpcResponse::error(
                    RpcId::Null,
                    RPC_PARSE_ERROR,
                    format!("parse error: invalid UTF-8 ({err})"),
                );
                writeln!(writer, "{}", serde_json::to_string(&err_resp)?)?;
                writer.flush()?;
                continue;
            }
            Err(err) => return Err(err.into()),
        };

        let line = match next {
            StdioLine::TooLong => {
                let err_resp = JsonRpcResponse::error(
                    RpcId::Null,
                    RPC_INVALID_REQUEST,
                    format!("invalid request: line exceeds {MAX_STDIO_LINE_BYTES} byte limit"),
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
                let err_resp = JsonRpcResponse::error(
                    RpcId::Null,
                    RPC_PARSE_ERROR,
                    format!("parse error: {err}"),
                );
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
