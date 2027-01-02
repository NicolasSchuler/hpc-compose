//! Typed MCP protocol primitives, JSON-RPC 2.0 envelopes, per-tool argument
//! DTOs, and bounded stdio line framing.

use std::fmt;
use std::io::BufRead;

use anyhow::anyhow;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};

pub(super) const JSONRPC_VERSION: &str = "2.0";
pub(super) const RPC_PARSE_ERROR: i64 = -32700;
pub(super) const RPC_INVALID_REQUEST: i64 = -32600;
pub(super) const RPC_METHOD_NOT_FOUND: i64 = -32601;
pub(super) const RPC_INVALID_PARAMS: i64 = -32602;

/// Closed enumeration of the 8 policy-compiled read-only MCP tools.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum McpTool {
    Fleet,
    Status,
    Stats,
    Compare,
    Drift,
    Events,
    LogWindow,
    Extract,
}

impl McpTool {
    #[cfg(test)]
    pub(super) const ALL: [Self; 8] = [
        Self::Fleet,
        Self::Status,
        Self::Stats,
        Self::Compare,
        Self::Drift,
        Self::Events,
        Self::LogWindow,
        Self::Extract,
    ];

    #[must_use]
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Fleet => "fleet",
            Self::Status => "status",
            Self::Stats => "stats",
            Self::Compare => "compare",
            Self::Drift => "drift",
            Self::Events => "events",
            Self::LogWindow => "log_window",
            Self::Extract => "extract",
        }
    }

    #[must_use]
    pub(super) fn from_name(name: &str) -> Option<Self> {
        match name {
            "fleet" => Some(Self::Fleet),
            "status" => Some(Self::Status),
            "stats" => Some(Self::Stats),
            "compare" => Some(Self::Compare),
            "drift" => Some(Self::Drift),
            "events" => Some(Self::Events),
            "log_window" => Some(Self::LogWindow),
            "extract" => Some(Self::Extract),
            _ => None,
        }
    }
}

/// MCP protocol revisions negotiated during `initialize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum McpProtocolVersion {
    V2025_06_18,
    V2024_11_05,
}

impl McpProtocolVersion {
    pub(super) const LATEST: Self = Self::V2025_06_18;

    #[must_use]
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::V2025_06_18 => "2025-06-18",
            Self::V2024_11_05 => "2024-11-05",
        }
    }

    #[must_use]
    pub(super) fn negotiate(params: &JsonValue) -> Self {
        match params.get("protocolVersion").and_then(JsonValue::as_str) {
            Some("2024-11-05") => Self::V2024_11_05,
            Some("2025-06-18") | Some(_) | None => Self::LATEST,
        }
    }

    #[must_use]
    pub(super) const fn includes_json_text_fallback(self) -> bool {
        matches!(self, Self::V2024_11_05)
    }
}

/// Session-unique numeric call identifier rendered as `c<seq>` on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CallId(u64);

impl CallId {
    #[must_use]
    pub(super) const fn new(seq: u64) -> Self {
        Self(seq)
    }

    #[must_use]
    pub(super) const fn seq(self) -> u64 {
        self.0
    }

    #[must_use]
    pub(super) fn parse(raw: &str) -> Option<Self> {
        raw.strip_prefix('c')
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&seq| seq >= 1)
            .map(Self)
    }
}

impl fmt::Display for CallId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "c{}", self.0)
    }
}

/// Valid JSON-RPC 2.0 request/response identifier.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub(super) enum RpcId {
    String(String),
    Number(serde_json::Number),
    Null,
}

impl RpcId {
    fn try_from_json(value: &JsonValue) -> Option<Self> {
        match value {
            JsonValue::String(s) => Some(Self::String(s.clone())),
            JsonValue::Number(n) => Some(Self::Number(n.clone())),
            JsonValue::Null => Some(Self::Null),
            JsonValue::Bool(_) | JsonValue::Array(_) | JsonValue::Object(_) => None,
        }
    }
}

/// Validated JSON-RPC 2.0 request or notification envelope.
#[derive(Debug)]
pub(super) struct JsonRpcRequest {
    pub(super) id: Option<RpcId>,
    pub(super) method: String,
    pub(super) params: JsonValue,
}

/// Structured JSON-RPC 2.0 error body.
#[derive(Debug, Serialize)]
pub(super) struct JsonRpcErrorBody {
    pub(super) code: i64,
    pub(super) message: String,
}

/// Typed JSON-RPC 2.0 response envelope.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub(super) enum JsonRpcResponse {
    Result {
        jsonrpc: &'static str,
        id: RpcId,
        result: JsonValue,
    },
    Error {
        jsonrpc: &'static str,
        id: RpcId,
        error: JsonRpcErrorBody,
    },
}

impl JsonRpcResponse {
    #[must_use]
    pub(super) fn ok(id: RpcId, result: JsonValue) -> Self {
        Self::Result {
            jsonrpc: JSONRPC_VERSION,
            id,
            result,
        }
    }

    #[must_use]
    pub(super) fn error(id: RpcId, code: i64, message: impl Into<String>) -> Self {
        Self::Error {
            jsonrpc: JSONRPC_VERSION,
            id,
            error: JsonRpcErrorBody {
                code,
                message: message.into(),
            },
        }
    }

    #[must_use]
    pub(super) fn into_json(self) -> JsonValue {
        serde_json::to_value(self).expect("JsonRpcResponse serialization is infallible")
    }
}

/// Validates a raw JSON value against the JSON-RPC 2.0 request envelope rules.
pub(super) fn parse_json_rpc_request(
    req: &JsonValue,
) -> std::result::Result<JsonRpcRequest, JsonRpcResponse> {
    let Some(obj) = req.as_object() else {
        return Err(JsonRpcResponse::error(
            RpcId::Null,
            RPC_INVALID_REQUEST,
            "invalid request: expected JSON object",
        ));
    };

    let valid_id = match obj.get("id") {
        None => None,
        Some(raw) => match RpcId::try_from_json(raw) {
            Some(id) => Some(id),
            None => {
                return Err(JsonRpcResponse::error(
                    RpcId::Null,
                    RPC_INVALID_REQUEST,
                    "invalid request: 'id' must be a string, number, or null",
                ));
            }
        },
    };

    if obj.get("jsonrpc").and_then(JsonValue::as_str) != Some(JSONRPC_VERSION) {
        return Err(JsonRpcResponse::error(
            valid_id.unwrap_or(RpcId::Null),
            RPC_INVALID_REQUEST,
            "invalid request: missing or unsupported 'jsonrpc' version (expected \"2.0\")",
        ));
    }

    let Some(method) = obj
        .get("method")
        .and_then(JsonValue::as_str)
        .filter(|m| !m.is_empty())
    else {
        return Err(JsonRpcResponse::error(
            valid_id.unwrap_or(RpcId::Null),
            RPC_INVALID_REQUEST,
            "invalid request: missing or non-string 'method'",
        ));
    };

    let Some(id) = valid_id else {
        return Ok(JsonRpcRequest {
            id: None,
            method: method.to_string(),
            params: json!({}),
        });
    };

    let params = match obj.get("params") {
        None | Some(JsonValue::Null) => json!({}),
        Some(p) if p.is_object() => p.clone(),
        Some(_) => {
            return Err(JsonRpcResponse::error(
                id,
                RPC_INVALID_PARAMS,
                "invalid params: expected JSON object",
            ));
        }
    };

    Ok(JsonRpcRequest {
        id: Some(id),
        method: method.to_string(),
        params,
    })
}

/// Parses `tools/call` parameters (`name` and optional object `arguments`).
pub(super) fn parse_tools_call_params(
    params: &JsonValue,
) -> std::result::Result<(String, JsonValue), &'static str> {
    let Some(name) = params
        .get("name")
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty())
    else {
        return Err("invalid params: tools/call requires non-empty string 'name'");
    };
    let args = match params.get("arguments") {
        None | Some(JsonValue::Null) => json!({}),
        Some(a) if a.is_object() => a.clone(),
        Some(_) => {
            return Err("invalid params: tools/call 'arguments' must be a JSON object");
        }
    };
    Ok((name.to_string(), args))
}

#[derive(Debug)]
pub(super) enum ToolCallError {
    InvalidParams(anyhow::Error),
    Execution(anyhow::Error),
}

#[cfg(test)]
impl ToolCallError {
    pub(super) fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::InvalidParams(err) | Self::Execution(err) => err,
        }
    }
}

pub(super) fn invalid_params(message: impl fmt::Display) -> ToolCallError {
    ToolCallError::InvalidParams(anyhow!("{message}"))
}

pub(super) fn parse_tool_args<T: DeserializeOwned>(
    tool: McpTool,
    args: &JsonValue,
) -> std::result::Result<T, ToolCallError> {
    if !args.is_object() {
        return Err(invalid_params(format!(
            "tool '{}' arguments must be a JSON object",
            tool.as_str()
        )));
    }
    serde_json::from_value(args.clone()).map_err(|err| {
        invalid_params(format!(
            "invalid arguments for tool '{}': {err}",
            tool.as_str()
        ))
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FleetArgs {
    #[serde(default)]
    pub(super) remote: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<u64>,
    #[serde(default)]
    pub(super) cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StatusArgs {
    #[serde(default)]
    pub(super) job_id: Option<String>,
    #[serde(default)]
    pub(super) verify: Option<bool>,
    #[serde(default)]
    pub(super) remote: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StatsArgs {
    #[serde(default)]
    pub(super) job_id: Option<String>,
    #[serde(default)]
    pub(super) window: Option<String>,
    #[serde(default)]
    pub(super) remote: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CompareArgs {
    pub(super) job_ids: Vec<String>,
    #[serde(default)]
    pub(super) remote: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DriftArgs {
    #[serde(default)]
    pub(super) job_id: Option<String>,
    #[serde(default)]
    pub(super) remote: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EventsArgs {
    #[serde(default)]
    pub(super) job_id: Option<String>,
    #[serde(default)]
    pub(super) since: Option<u64>,
    #[serde(default)]
    pub(super) remote: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LogWindowArgs {
    pub(super) job_id: String,
    pub(super) service: String,
    #[serde(default)]
    pub(super) log_offset: Option<u64>,
    #[serde(default)]
    pub(super) max_lines: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ExtractArgs {
    pub(super) job_id: String,
    pub(super) service: String,
    pub(super) pattern: String,
    #[serde(default)]
    pub(super) name: Option<String>,
    #[serde(default)]
    pub(super) value_group: Option<u64>,
    #[serde(default)]
    pub(super) x_group: Option<u64>,
    #[serde(default)]
    pub(super) unit: Option<String>,
    #[serde(default)]
    pub(super) monotone: Option<bool>,
}

pub(super) enum StdioLine {
    Line(String),
    TooLong,
}

pub(super) fn read_bounded_stdio_line<R: BufRead>(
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
