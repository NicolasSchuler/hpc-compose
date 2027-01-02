//! Typed serde wire DTOs for `hpc-compose jobs list --with-status --format json`
//! with lenient optional-field deserialization so hostile or future-version
//! optional values degrade to `None` / empty without rejecting valid job cards.

use serde::Deserialize;

mod lenient {
    use serde::{Deserialize, Deserializer};
    use serde_json::Value as JsonValue;

    /// Deserializes an optional value leniently: missing, `null`, or wrong-type
    /// JSON values decode to `None` instead of failing the enclosing record.
    pub(super) fn opt<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
    where
        D: Deserializer<'de>,
        T: for<'a> Deserialize<'a>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        Ok(serde_json::from_value(val).ok())
    }

    /// Strict finite `f64` lenient deserializer (`NaN`/infinity/strings/objects -> `None`).
    pub(super) fn opt_f64<'de, D>(deserializer: D) -> Result<Option<f64>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        Ok(val.as_f64().filter(|n| n.is_finite()))
    }

    /// Strict non-negative integer `u64` lenient deserializer (rejects floats,
    /// negatives, and strings).
    pub(super) fn opt_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        Ok(val.as_u64())
    }

    /// Strict integer `i32` lenient deserializer.
    pub(super) fn opt_i32<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        Ok(val.as_i64().and_then(|n| i32::try_from(n).ok()))
    }

    /// Lenient JSON array of objects: non-arrays decode to empty; malformed
    /// elements inside the array are skipped.
    pub(super) fn vec_objects<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
    where
        D: Deserializer<'de>,
        T: for<'a> Deserialize<'a>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        let Some(arr) = val.as_array() else {
            return Ok(Vec::new());
        };
        Ok(arr
            .iter()
            .filter(|elem| elem.is_object())
            .filter_map(|elem| serde_json::from_value::<T>(elem.clone()).ok())
            .collect())
    }

    /// Optional lenient JSON array of objects: `null` / non-array decodes to
    /// `None` so fallback fields (`timeline` -> `events`) preserve precedence.
    pub(super) fn opt_vec_objects<'de, D, T>(deserializer: D) -> Result<Option<Vec<T>>, D::Error>
    where
        D: Deserializer<'de>,
        T: for<'a> Deserialize<'a>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        if val.is_null() {
            return Ok(None);
        }
        let Some(arr) = val.as_array() else {
            return Ok(Some(Vec::new()));
        };
        Ok(Some(
            arr.iter()
                .filter(|elem| elem.is_object())
                .filter_map(|elem| serde_json::from_value::<T>(elem.clone()).ok())
                .collect(),
        ))
    }

    /// Lenient JSON array of strings: non-arrays decode to empty; non-string
    /// entries are skipped.
    pub(super) fn vec_strings<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        let Some(arr) = val.as_array() else {
            return Ok(Vec::new());
        };
        Ok(arr
            .iter()
            .filter_map(|elem| elem.as_str().map(str::to_string))
            .collect())
    }

    /// Lenient JSON array of optional finite `f64` samples preserving gap positions
    /// (`null` and non-numeric entries become `None` rather than being dropped).
    pub(super) fn vec_opt_f64<'de, D>(deserializer: D) -> Result<Vec<Option<f64>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        let Some(arr) = val.as_array() else {
            return Ok(Vec::new());
        };
        Ok(arr
            .iter()
            .map(|elem| elem.as_f64().filter(|n| n.is_finite()))
            .collect())
    }

    /// Deserializes Compose `depends_on` in either short list form (`["db"]`) or
    /// long object form (`{"db": {"condition": "service_healthy"}}`).
    pub(super) fn depends_on<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        match val {
            JsonValue::Array(deps) => Ok(deps
                .iter()
                .filter_map(|d| d.as_str().map(str::to_string))
                .collect()),
            JsonValue::Object(deps) => Ok(deps.keys().cloned().collect()),
            _ => Ok(Vec::new()),
        }
    }

    /// Deserializes an optional JSON object into `T`, returning `None` for
    /// non-object values or deserialization errors.
    pub(super) fn opt_object<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
    where
        D: Deserializer<'de>,
        T: for<'a> Deserialize<'a>,
    {
        let val = JsonValue::deserialize(deserializer)?;
        if !val.is_object() {
            return Ok(None);
        }
        Ok(serde_json::from_value(val).ok())
    }
}

/// Wire representation of one entry in `jobs list --with-status --format json`.
#[derive(Debug, Default, Deserialize)]
pub(super) struct WireJobEntry {
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) job_id: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) display_name: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) compose_file: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) submit_dir: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) kind: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) scheduler_state: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) scheduler_terminal: Option<bool>,
    #[serde(default, deserialize_with = "lenient::opt_object")]
    pub(super) attention: Option<WireAttention>,
    #[serde(default, deserialize_with = "lenient::opt_object")]
    pub(super) freshness: Option<WireFreshness>,
    #[serde(default, deserialize_with = "lenient::opt_object")]
    pub(super) telemetry: Option<WireTelemetry>,
    #[serde(default, deserialize_with = "lenient::vec_objects")]
    pub(super) services: Vec<WireServiceRow>,
    #[serde(default, deserialize_with = "lenient::opt_object")]
    pub(super) failure: Option<WireFailure>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) observed_nodes: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) expected_nodes: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) supports_allocation_conclusions: Option<bool>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) submitted_at: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) submitted_at_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) finished_at_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) finished_at: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) job_finished_at: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) active_phase: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) wall_elapsed_seconds: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) wall_limit_seconds: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireAttention {
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) level: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) headline: Option<String>,
    #[serde(default, deserialize_with = "lenient::vec_objects")]
    pub(super) reasons: Vec<WireAttentionReason>,
    #[serde(default, deserialize_with = "lenient::opt_object")]
    pub(super) first_failure: Option<WireFirstFailure>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireAttentionReason {
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) summary: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) kind: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) evidence: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) next_command: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireFirstFailure {
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) service: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) at_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_i32")]
    pub(super) exit_code: Option<i32>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) node: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireFreshness {
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) state: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireServiceRow {
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) name: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) service_name: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) status: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) ready: Option<bool>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) healthy: Option<bool>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) readiness_label: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) node: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) nodelist: Option<String>,
    #[serde(default, deserialize_with = "lenient::depends_on")]
    pub(super) depends_on: Vec<String>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) restarts: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) restart_count: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_i32")]
    pub(super) exit_code: Option<i32>,
    #[serde(default, deserialize_with = "lenient::opt_i32")]
    pub(super) last_exit_code: Option<i32>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) completes_job: Option<bool>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) gpu_util_pct: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) gpu_count: Option<u64>,
    #[serde(default, deserialize_with = "lenient::vec_strings")]
    pub(super) waiting_on: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WirePatternFinding {
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) id: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) severity: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) title: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) short_summary: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) summary: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireTelemetry {
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) gpu_util_pct: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) vram_used_gib: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) vram_used_mib: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) vram_total_gib: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) vram_total_mib: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) power_w: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) power_limit_w: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) cpu_util_pct: Option<f64>,
    #[serde(default, deserialize_with = "lenient::vec_opt_f64")]
    pub(super) gpu_util_history: Vec<Option<f64>>,
    #[serde(default, deserialize_with = "lenient::opt_f64")]
    pub(super) telemetry_uptime_pct: Option<f64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) gpu_count: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) history_interval_seconds: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) history_end_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::vec_opt_f64")]
    pub(super) cpu_util_history: Vec<Option<f64>>,
    #[serde(default, deserialize_with = "lenient::vec_objects")]
    pub(super) pattern_findings: Vec<WirePatternFinding>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) pattern_window_seconds: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) gpu_sampled_at_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) cpu_sampled_at_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) observed_nodes: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) expected_nodes: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) supports_allocation_conclusions: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireTimelineRow {
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) seq: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) ts_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt_u64")]
    pub(super) at_unix: Option<u64>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) service: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt_i32")]
    pub(super) exit_code: Option<i32>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) stop_reason: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) node: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) collateral: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct WireFailure {
    #[serde(default, deserialize_with = "lenient::opt_i32")]
    pub(super) exit_code: Option<i32>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) signal: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) outcome: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt_vec_objects")]
    pub(super) timeline: Option<Vec<WireTimelineRow>>,
    #[serde(default, deserialize_with = "lenient::opt_vec_objects")]
    pub(super) events: Option<Vec<WireTimelineRow>>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) evidence: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) likely_cause: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) error_log_line: Option<String>,
    #[serde(default, deserialize_with = "lenient::vec_strings")]
    pub(super) event_chain: Vec<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) next_command: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) fix: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) phase_at_failure: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) phase: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) verify_verdict: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) recommendation: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) first_failure_service: Option<String>,
    #[serde(default, deserialize_with = "lenient::opt")]
    pub(super) first_failure_node: Option<String>,
}
