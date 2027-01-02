//! MCP `tools/list` descriptors single-sourced from policy patterns and caps.

use serde_json::{Value as JsonValue, json};

use crate::policy::{
    DEFAULT_FLEET_LIMIT, IDENT_PATTERN, JOB_ID_PATTERN, MAX_COMPARE_JOBS, MAX_EVENTS,
    MAX_EXTRACT_SCAN_BYTES, MAX_EXTRACT_SERIES_POINTS, MAX_FLEET_JOBS, MAX_LOG_WINDOW_BYTES,
    MAX_LOG_WINDOW_CALLS_PER_JOB, MAX_LOG_WINDOW_LINES, WINDOW_PATTERN,
};

use super::protocol::McpTool;

const CURSOR_PATTERN: &str = "^[0-9]+$";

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
/// `allow_log_windows` is `false` so clients only see callable tools.
#[must_use]
pub(super) fn tool_descriptors(allow_log_windows: bool) -> Vec<JsonValue> {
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
            "name": McpTool::Fleet.as_str(),
            "title": "List Tracked Jobs",
            "description": format!(
                "Start here to discover tracked jobs in this project, see which runs are active or failed, and find job IDs before inspecting details. Returns a compact paginated projection (default {DEFAULT_FLEET_LIMIT}, max {MAX_FLEET_JOBS}) and supports optional read-only remote queries."
            ),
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
                        "description": format!(
                            "Maximum number of jobs to return (1..={MAX_FLEET_JOBS}, default {DEFAULT_FLEET_LIMIT})"
                        )
                    },
                    "cursor": {
                        "type": "string",
                        "pattern": CURSOR_PATTERN,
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
            "name": McpTool::Status.as_str(),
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
            "name": McpTool::Stats.as_str(),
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
                        "pattern": WINDOW_PATTERN,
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
            "name": McpTool::Compare.as_str(),
            "title": "Compare Multiple Runs",
            "description": format!(
                "Use to compare 2 to {MAX_COMPARE_JOBS} runs side by side to diagnose regressions, spot GPU model or host hardware confounders, and contrast per-phase telemetry metrics across experiments."
            ),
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
                        "description": format!("2 to {MAX_COMPARE_JOBS} tracked job IDs to compare")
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
            "name": McpTool::Drift.as_str(),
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
            "name": McpTool::Events.as_str(),
            "title": "Read Lifecycle Events",
            "description": format!(
                "Use after a failure, restart, or phase overrun to see what each service and phase did in chronological order (append-only supervisor events, up to {MAX_EVENTS} per call)."
            ),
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
        let max_log_kib = MAX_LOG_WINDOW_BYTES / 1024;
        let max_extract_mib = MAX_EXTRACT_SCAN_BYTES / (1024 * 1024);
        tools.push(json!({
            "name": McpTool::LogWindow.as_str(),
            "title": "Read Bounded Log Window",
            "description": format!(
                "Use only when structured status, stats, and events cannot explain an error and you need bounded, secret-scrubbed lines from a specific local service log (<={MAX_LOG_WINDOW_LINES} lines, <={max_log_kib} KiB, <={MAX_LOG_WINDOW_CALLS_PER_JOB} calls/job)."
            ),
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
                        "pattern": IDENT_PATTERN,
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
                        "description": format!("Maximum number of lines to return (1..={MAX_LOG_WINDOW_LINES})")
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
            "name": McpTool::Extract.as_str(),
            "title": "Extract Numeric Series from Log",
            "description": format!(
                "Use to pull a bounded numeric metric series (such as training loss or step throughput) from a scrubbed local service log via a linear-time regex without loading raw log prose into context (<={max_extract_mib} MiB scan, <={MAX_EXTRACT_SERIES_POINTS} points)."
            ),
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
                        "pattern": IDENT_PATTERN,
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
