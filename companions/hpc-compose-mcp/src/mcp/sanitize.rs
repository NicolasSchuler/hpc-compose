//! Response projection, private-metadata redaction, and concise text summaries.

use std::path::Path;

use serde_json::{Value as JsonValue, json};

use super::protocol::McpTool;
use super::scrub::scrub_sensitive_log_text;

/// Older CLIs may compare whole environments, command lines or staged URIs.
/// Preserve changed fields and presence per run without sending their contents.
pub(super) fn retain_comparison_metadata(data: &mut JsonValue) {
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
pub(super) fn retain_observation_metadata(data: &mut JsonValue) {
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
pub(super) fn project_fleet_job(job: &JsonValue, allow_log_windows: bool) -> (JsonValue, bool) {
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
pub(super) fn summarize_tool_call_text(tool: McpTool, envelope: &JsonValue) -> String {
    let call_id = envelope
        .get("call_id")
        .and_then(JsonValue::as_str)
        .unwrap_or("c?");
    let data = &envelope["data"];
    match tool {
        McpTool::Fleet => {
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
        McpTool::Status => {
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
        McpTool::Stats => {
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
        McpTool::Compare => {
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
        McpTool::Drift => {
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
        McpTool::Events => {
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
        McpTool::LogWindow => {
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
        McpTool::Extract => {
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
    }
}
