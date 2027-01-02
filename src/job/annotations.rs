//! Non-authoritative per-job triage annotations (`<job_root>/annotations.jsonl`)
//! and deterministic Numbers-by-Reference verification.
//!
//! **Architectural wall:**
//! - Annotations are strictly non-authoritative and are excluded from
//!   publish-safe `jobs export` bundles by default (requiring explicit
//!   `--include-annotations` opt-in).
//! - Every numeric claim in model-authored prose must be bound via an explicit
//!   `[ref:<token>]` placeholder resolving to a verified `(call_id, json_pointer)`
//!   tool result. Any bare ASCII digit (`0-9`) in free prose outside a verified
//!   reference fails deterministic verification and is quarantined by renderers.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use anyhow::{Context, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// Current schema version for records in `<job_root>/annotations.jsonl`.
pub const ANNOTATION_SCHEMA_VERSION: u32 = 1;

/// Epistemic provenance class of an annotation or cited evidence value.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProvenanceClass {
    /// Directly observed by the telemetry sampler, Slurm accounting, or supervisor.
    Measured,
    /// Declared in the user's compose/Slurm specification YAML.
    Declared,
    /// Extracted deterministically from service logs by a linear-time regex rule.
    AppReported,
    /// Model-authored explanation prose (must carry zero bare unbound numbers).
    Inferred,
}

impl ProvenanceClass {
    /// Canonical wire string for this provenance class.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Measured => "measured",
            Self::Declared => "declared",
            Self::AppReported => "app_reported",
            Self::Inferred => "inferred",
        }
    }
}

/// Kind of non-authoritative entry stored in `annotations.jsonl`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AnnotationKind {
    /// Anomaly triage explanation grounded in Numbers-by-Reference citations.
    Triage,
    /// Locally self-verified declarative `slurm.phases` or `extract:` draft.
    DraftSpec,
    /// Operator notification snooze mirrored from `hpc-compose-bar`.
    Snooze,
    /// Local human operator note.
    Note,
}

/// Declarative artifact kind proposed by the adaptive monitor.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DraftArtifactKind {
    /// Proposed `slurm.phases` YAML fragment verified via `doctor phases`.
    Phases,
    /// Proposed deterministic `extract:` log-series regex rule.
    Extract,
}

/// Deterministic cache key for reusing verified drafts across repetitions `2..N`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct DraftCacheKey {
    /// Digest of the container image (`sha256:...` or resolved image token).
    pub image_digest: String,
    /// SHA-256 hex digest of the canonical service command.
    pub command_sha256: String,
}

/// Receipt of one read-only tool invocation disclosed under `[What was sent?]`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct AnnotationToolCallReceipt {
    /// Session-scoped monotonic call identifier (e.g. `c1`, `c2`).
    pub call_id: String,
    /// Read-only MCP tool name (e.g. `status`, `stats`, `events`, `extract`).
    pub tool: String,
    /// Bounded human-readable summary of tool arguments (zero secrets).
    pub args_summary: String,
    /// Byte size of the returned JSON payload passed to the model.
    pub payload_bytes: usize,
    /// Whether any raw log lines left the local machine in this call.
    #[serde(default)]
    pub included_log_text: bool,
    /// Optional SHA-256 hex digest of the canonical JSON tool result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_sha256: Option<String>,
}

/// One Numbers-by-Reference binding from a `[ref:<token>]` prose placeholder to
/// an exact `(call_id, json_pointer)` value in a verified tool result.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct AnnotationCitation {
    /// Placeholder key referenced inside `summary` as `[ref:<token>]`.
    pub token: String,
    /// Identifier of the tool call in `tool_calls` (or `"stats"`/`"facts"`).
    pub call_id: String,
    /// RFC 6901 JSON Pointer inside the tool result (e.g. `"/summary/gpu_energy_wh"`).
    pub json_pointer: String,
    /// Epistemic provenance class of the cited value.
    pub provenance: ProvenanceClass,
    /// Exact JSON value resolved at `(call_id, json_pointer)`.
    pub resolved_value: JsonValue,
    /// Deterministic formatted display string (e.g. `"41.2 Wh"`).
    pub formatted: String,
}

/// Drafted declarative `slurm.phases` or `extract:` YAML artifact.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct AnnotationDraftArtifact {
    /// Whether this draft proposes `slurm.phases` or `extract:` rules.
    pub kind: DraftArtifactKind,
    /// Canonical re-serialized YAML fragment (never unapplied raw model comments).
    pub yaml: String,
    /// Whether local deterministic self-verification passed (`doctor phases` / `extract`).
    pub verified_locally: bool,
    /// Concise summary of local verification (match counts, monotonicity, warnings).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_summary: Option<String>,
    /// Cache key for zero-token reuse on subsequent repetitions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_key: Option<DraftCacheKey>,
}

/// One append-only JSONL record inside `<job_root>/annotations.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct JobAnnotationRecord {
    /// Schema version (currently [`ANNOTATION_SCHEMA_VERSION`] = `1`).
    pub schema_version: u32,
    /// Stable identifier for this annotation record.
    pub id: String,
    /// Unix timestamp (seconds) when the annotation was recorded.
    pub created_at_unix: u64,
    /// Producer identity (e.g. `"human"`, `"hpc-compose-bar"`, `"hpc-compose-mcp"`).
    pub author: String,
    /// Category of annotation.
    pub kind: AnnotationKind,
    /// Optional deterministic trigger that woke the monitor (e.g. `"phase.overrun"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<String>,
    /// Non-authoritative prose summary; numeric claims must use `[ref:<token>]`.
    pub summary: String,
    /// Provenance class of the annotation itself.
    pub provenance: ProvenanceClass,
    /// Optional model identifier disclosed when `author` invoked an LLM.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    /// Verified Numbers-by-Reference citation bindings referenced in `summary`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub citations: Vec<AnnotationCitation>,
    /// Disclosure ledger of read-only tool calls sent to produce this entry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<AnnotationToolCallReceipt>,
    /// Optional locally verified declarative YAML draft (`slurm.phases` / `extract:`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<AnnotationDraftArtifact>,
    /// Optional snooze expiry Unix timestamp when `kind == AnnotationKind::Snooze`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snooze_until_unix: Option<u64>,
}

/// Deterministic outcome of Numbers-by-Reference verification on one annotation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct AnnotationVerification {
    /// `true` iff every `[ref:<token>]` resolved cleanly and zero bare digits appeared in prose.
    pub valid: bool,
    /// Bare numeric tokens detected in free prose outside `[ref:<token>]` bindings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unbound_numbers: Vec<String>,
    /// `[ref:<token>]` placeholders or citation pointers that failed resolution or value match.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dangling_refs: Vec<String>,
}

/// Loads all valid [`JobAnnotationRecord`] entries from an `annotations.jsonl`
/// file. Missing files return an empty list; malformed lines are skipped rather
/// than failing authoritative telemetry reads.
pub fn load_annotations_jsonl(path: &Path) -> Result<(Vec<JobAnnotationRecord>, usize)> {
    if !path.is_file() {
        return Ok((Vec::new(), 0));
    }
    let file = fs::File::open(path)
        .with_context(|| format!("failed to open annotations file {}", path.display()))?;
    let reader = BufReader::new(file);
    let mut records = Vec::new();
    let mut skipped = 0usize;
    for line in reader.lines() {
        let line = line
            .with_context(|| format!("failed to read line from annotations {}", path.display()))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<JobAnnotationRecord>(trimmed) {
            Ok(rec) if rec.schema_version == ANNOTATION_SCHEMA_VERSION => records.push(rec),
            Ok(_) | Err(_) => skipped += 1,
        }
    }
    Ok((records, skipped))
}

/// Appends one [`JobAnnotationRecord`] line atomically (O_APPEND) to `path`.
pub fn append_annotation_jsonl(path: &Path, record: &JobAnnotationRecord) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create annotations dir {}", parent.display()))?;
    }
    let line = serde_json::to_string(record).context("failed to serialize annotation record")?;
    let mut file = crate::secure_io::open_append_owner_only(path)
        .with_context(|| format!("failed to open annotations file {}", path.display()))?;
    writeln!(file, "{line}")
        .with_context(|| format!("failed to append annotation to {}", path.display()))?;
    file.sync_data()
        .with_context(|| format!("failed to sync annotations file {}", path.display()))?;
    Ok(())
}

/// Deterministically verifies Numbers-by-Reference compliance for one
/// [`JobAnnotationRecord`].
///
/// Rules enforced:
/// 1. Every `[ref:<token>]` placeholder in `summary` must match a verified
///    citation in `record.citations`.
/// 2. Every citation's `call_id` must appear in `record.tool_calls` (or equal
///    `"stats"` / `"facts"` when directly bound to embedded `stats_output`).
/// 3. Every citation pointer must be verifiable against `facts_root`
///    (`facts_root` present and `call_id` is `"stats"` / `"facts"` or
///    `json_pointer` starts with `"/summary/"`, `"/phases/"`, or
///    `"/scheduler/"`), exist in `facts_root`, and match
///    `citation.resolved_value` (numbers within `1e-6` relative/absolute
///    tolerance).
/// 4. Every citation's `formatted` display string must match its
///    `resolved_value` (within display rounding tolerance, allowing `x100`
///    percentages for ratio fields), must not inject extra unverified numbers,
///    and must qualify totals for incompletely observed allocations and phases.
/// 5. After stripping verified `[ref:<token>]` placeholders, **zero bare ASCII
///    digits (`0-9`)** may remain in `summary` for non-`Snooze`/non-`Note`
///    model-authored (`Inferred` / `Triage` / `DraftSpec`) entries.
#[must_use]
pub fn verify_annotation_numbers_by_reference(
    record: &JobAnnotationRecord,
    facts_root: Option<&JsonValue>,
) -> AnnotationVerification {
    let mut unbound_numbers = Vec::new();
    let mut dangling_refs = Vec::new();

    let known_calls: BTreeSet<&str> = record
        .tool_calls
        .iter()
        .map(|c| c.call_id.as_str())
        .collect();
    let citations_by_token: BTreeMap<&str, &AnnotationCitation> = record
        .citations
        .iter()
        .map(|c| (c.token.as_str(), c))
        .collect();

    // Validate every declared citation first.
    let mut valid_tokens = BTreeSet::new();
    for citation in &record.citations {
        let is_facts_call = matches!(citation.call_id.as_str(), "stats" | "facts");
        if !is_facts_call && !known_calls.contains(citation.call_id.as_str()) {
            dangling_refs.push(format!(
                "{}: unknown call_id '{}'",
                citation.token, citation.call_id
            ));
            continue;
        }
        if !citation.json_pointer.starts_with('/') {
            dangling_refs.push(format!(
                "{}: invalid JSON pointer '{}'",
                citation.token, citation.json_pointer
            ));
            continue;
        }
        let check_against_facts = is_facts_call
            || citation.json_pointer.starts_with("/summary/")
            || citation.json_pointer.starts_with("/phases/")
            || citation.json_pointer.starts_with("/phase_summaries/")
            || citation.json_pointer.starts_with("/scheduler/");
        let Some(root) = facts_root else {
            dangling_refs.push(format!(
                "{}: unverified pointer {} (missing facts root)",
                citation.token, citation.json_pointer
            ));
            continue;
        };
        if !check_against_facts {
            dangling_refs.push(format!(
                "{}: unverified pointer {} (outside verifiable facts scope)",
                citation.token, citation.json_pointer
            ));
            continue;
        }
        match root.pointer(&citation.json_pointer) {
            Some(actual) if json_values_match(actual, &citation.resolved_value) => {
                if let Err(reason) = validate_citation_formatted(citation, root) {
                    dangling_refs.push(format!("{}: {reason}", citation.token));
                } else {
                    valid_tokens.insert(citation.token.as_str());
                }
            }
            Some(_) => {
                dangling_refs.push(format!(
                    "{}: value mismatch at {}",
                    citation.token, citation.json_pointer
                ));
            }
            None => {
                dangling_refs.push(format!(
                    "{}: missing pointer {}",
                    citation.token, citation.json_pointer
                ));
            }
        }
    }

    // Parse `[ref:<token>]` placeholders and strip valid ones before digit scan.
    let mut stripped = String::with_capacity(record.summary.len());
    let bytes = record.summary.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if record.summary[i..].starts_with("[ref:")
            && let Some(rel_end) = record.summary[i + 5..].find(']')
        {
            let token = &record.summary[i + 5..i + 5 + rel_end];
            if !citations_by_token.contains_key(token) {
                dangling_refs.push(format!("unresolved placeholder [ref:{token}]"));
            } else if !valid_tokens.contains(token) {
                dangling_refs.push(format!("unverified placeholder [ref:{token}]"));
                stripped.push(' ');
            } else {
                stripped.push(' ');
            }
            i += 5 + rel_end + 1;
            continue;
        }
        let Some(ch) = record.summary[i..].chars().next() else {
            break;
        };
        stripped.push(ch);
        i += ch.len_utf8();
    }

    // Scan remaining free prose for any bare ASCII or Unicode numeric sequence.
    let enforce_digit_wall = matches!(
        record.kind,
        AnnotationKind::Triage | AnnotationKind::DraftSpec
    ) || record.provenance == ProvenanceClass::Inferred;
    if enforce_digit_wall {
        let mut cur = String::new();
        for ch in stripped.chars() {
            if ch.is_numeric()
                || (!cur.is_empty() && matches!(ch, '.' | ',' | '%' | '-' | '_' | '\u{2212}'))
            {
                cur.push(ch);
            } else if !cur.is_empty() {
                let trimmed = cur
                    .trim_end_matches(['.', ',', '-', '_', '\u{2212}'])
                    .to_string();
                if trimmed.chars().any(char::is_numeric) {
                    unbound_numbers.push(trimmed);
                }
                cur.clear();
            }
        }
        if !cur.is_empty() {
            let trimmed = cur
                .trim_end_matches(['.', ',', '-', '_', '\u{2212}'])
                .to_string();
            if trimmed.chars().any(char::is_numeric) {
                unbound_numbers.push(trimmed);
            }
        }
    }

    AnnotationVerification {
        valid: unbound_numbers.is_empty() && dangling_refs.is_empty(),
        unbound_numbers,
        dangling_refs,
    }
}

fn json_values_match(actual: &JsonValue, cited: &JsonValue) -> bool {
    match (actual.as_f64(), cited.as_f64()) {
        (Some(a), Some(b)) => {
            let tol = 1e-6_f64.max(a.abs().max(b.abs()) * 1e-5);
            (a - b).abs() <= tol
        }
        _ => actual == cited,
    }
}

#[derive(Debug, Clone, Copy)]
struct ParsedFormattedNumber {
    value: f64,
    decimals: usize,
    exponent: Option<i32>,
    mantissa: Option<f64>,
}

fn extract_formatted_numbers(
    text: &str,
) -> std::result::Result<Vec<ParsedFormattedNumber>, String> {
    let chars: Vec<char> = text.chars().collect();
    let len = chars.len();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < len {
        let ch = chars[i];
        let is_unicode_minus = ch == '\u{2212}';
        let is_ascii_sign = matches!(ch, '+' | '-');
        let starts_number_after_sign = (is_unicode_minus || is_ascii_sign)
            && ((i + 1 < len && chars[i + 1].is_ascii_digit())
                || (i + 2 < len && chars[i + 1] == '.' && chars[i + 2].is_ascii_digit()))
            && (is_unicode_minus
                || i == 0
                || (!chars[i - 1].is_ascii_alphanumeric()
                    && chars[i - 1] != '.'
                    && chars[i - 1] != '_'));
        let is_leading_dot = ch == '.' && i + 1 < len && chars[i + 1].is_ascii_digit();
        if !ch.is_ascii_digit() && !starts_number_after_sign && !is_leading_dot {
            i += 1;
            continue;
        }

        let start = i;
        let mut raw = String::new();
        if starts_number_after_sign {
            if is_unicode_minus || ch == '-' {
                raw.push('-');
            } else {
                raw.push('+');
            }
            i += 1;
        }

        let mut saw_int_digit = false;
        while i < len {
            if chars[i].is_ascii_digit() {
                raw.push(chars[i]);
                saw_int_digit = true;
                i += 1;
            } else if saw_int_digit
                && chars[i] == ','
                && i + 3 < len
                && chars[i + 1].is_ascii_digit()
                && chars[i + 2].is_ascii_digit()
                && chars[i + 3].is_ascii_digit()
                && (i + 4 >= len || !chars[i + 4].is_ascii_digit())
            {
                // Thousands separator `,ddd` (not followed by a 4th digit).
                i += 1;
            } else {
                break;
            }
        }

        let mut decimals = 0usize;
        if i + 1 < len && chars[i] == '.' && chars[i + 1].is_ascii_digit() {
            raw.push('.');
            i += 1;
            while i < len && chars[i].is_ascii_digit() {
                raw.push(chars[i]);
                decimals += 1;
                i += 1;
            }
        }

        let mantissa_str = raw.clone();
        let mut exponent = None;
        let mut mantissa = None;
        if i < len && matches!(chars[i], 'e' | 'E') {
            let mut j = i + 1;
            let mut exp_str = String::new();
            if j < len && matches!(chars[j], '+' | '-' | '\u{2212}') {
                exp_str.push(if chars[j] == '+' { '+' } else { '-' });
                j += 1;
            }
            let exp_digit_start = j;
            while j < len && chars[j].is_ascii_digit() {
                exp_str.push(chars[j]);
                j += 1;
            }
            if j > exp_digit_start {
                let raw_span: String = chars[start..j].iter().collect();
                let exp_val = exp_str
                    .parse::<i32>()
                    .map_err(|_| format!("numeric token '{raw_span}' has out-of-range exponent"))?;
                let m_val = mantissa_str
                    .parse::<f64>()
                    .map_err(|_| format!("numeric token '{raw_span}' has invalid mantissa"))?;
                if !m_val.is_finite() {
                    return Err(format!(
                        "numeric token '{raw_span}' has non-finite mantissa"
                    ));
                }
                raw.push('e');
                raw.push_str(&exp_str);
                exponent = Some(exp_val);
                mantissa = Some(m_val);
                i = j;
            }
        }

        let raw_span: String = chars[start..i].iter().collect();
        let value = raw
            .parse::<f64>()
            .map_err(|_| format!("failed to parse numeric token '{raw_span}'"))?;
        if !value.is_finite() {
            return Err(format!("numeric token '{raw_span}' is not finite"));
        }
        out.push(ParsedFormattedNumber {
            value,
            decimals,
            exponent,
            mantissa,
        });
    }
    Ok(out)
}

fn is_ratio_pointer(pointer: &str) -> bool {
    let segment = pointer.rsplit('/').next().unwrap_or("");
    segment == "ratio"
        || segment.ends_with("_ratio")
        || segment.ends_with("_fraction")
        || segment.ends_with("_rate")
        || segment.ends_with("_accuracy")
}

fn is_phase_total_field(field: &str) -> bool {
    matches!(
        field,
        "gpu_energy_wh"
            | "gpu_energy_joules"
            | "idle_gpu_seconds"
            | "declared_idle_gpu_seconds"
            | "undeclared_idle_gpu_seconds"
    )
}

fn is_conservation_total_field(field: &str) -> bool {
    matches!(
        field,
        "gpu_energy_wh_total"
            | "main_track_gpu_energy_wh"
            | "idle_gpu_seconds_total"
            | "main_track_idle_gpu_seconds"
            | "declared_idle_gpu_seconds_total"
            | "undeclared_idle_gpu_seconds_total"
    )
}

fn summary_is_partial(summary: &JsonValue) -> bool {
    matches!(
        summary["allocation_evidence"].as_str(),
        Some("lower_bound" | "partial_node_scope")
    ) || summary["supports_allocation_conclusions"] == false
        || summary["uncovered_seconds"]
            .as_f64()
            .is_some_and(|s| s > 0.0)
        || summary["coverage_ratio"].as_f64().is_some_and(|r| r < 1.0)
}

fn phase_row_is_partial(phase: &JsonValue) -> bool {
    phase["degraded_coverage"] == true
        || phase["unobserved"] == true
        || phase["uncovered_seconds"].as_f64().is_some_and(|s| s > 0.0)
        || phase["coverage_ratio"].as_f64().is_none_or(|r| r < 1.0)
}

fn phase_total_requires_lower_bound(pointer: &str, facts: &JsonValue) -> bool {
    let segments: Vec<&str> = pointer.split('/').skip(1).collect();
    match segments.as_slice() {
        ["phases", "phases", idx, field] if !idx.is_empty() && is_phase_total_field(field) => {
            let parent = format!("/phases/phases/{idx}");
            let Some(phase) = facts.pointer(&parent) else {
                return false;
            };
            summary_is_partial(&facts["summary"]) || phase_row_is_partial(phase)
        }
        ["phase_summaries", run, "phases", "phases", idx, field]
            if !run.is_empty() && !idx.is_empty() && is_phase_total_field(field) =>
        {
            let parent = format!("/phase_summaries/{run}/phases/phases/{idx}");
            let Some(phase) = facts.pointer(&parent) else {
                return false;
            };
            summary_is_partial(&facts["summary"]) || phase_row_is_partial(phase)
        }
        ["phases", "conservation", field] if is_conservation_total_field(field) => {
            let Some(phases_obj) = facts.pointer("/phases") else {
                return false;
            };
            summary_is_partial(&facts["summary"])
                || phases_obj["conservation"]["partial_coverage_residual_gpu_energy_wh"]
                    .as_f64()
                    .is_some_and(|r| r > 0.0)
                || phases_obj["phases"]
                    .as_array()
                    .is_some_and(|rows| rows.iter().any(phase_row_is_partial))
        }
        ["phase_summaries", run, "phases", "conservation", field]
            if !run.is_empty() && is_conservation_total_field(field) =>
        {
            let report_ptr = format!("/phase_summaries/{run}/phases");
            let Some(phases_obj) = facts.pointer(&report_ptr) else {
                return false;
            };
            summary_is_partial(&facts["summary"])
                || phases_obj["conservation"]["partial_coverage_residual_gpu_energy_wh"]
                    .as_f64()
                    .is_some_and(|r| r > 0.0)
                || phases_obj["phases"]
                    .as_array()
                    .is_some_and(|rows| rows.iter().any(phase_row_is_partial))
        }
        _ => false,
    }
}

fn is_allocation_total_pointer(pointer: &str) -> bool {
    matches!(
        pointer,
        "/summary/gpu_energy_wh" | "/summary/gpu_energy_joules" | "/summary/idle_gpu_seconds"
    )
}

fn has_lower_bound_qualifier(formatted: &str) -> bool {
    let lower = formatted.to_ascii_lowercase();
    formatted.contains('≥')
        || lower.contains(">=")
        || lower.contains("at least")
        || lower.contains("lower bound")
        || lower.contains("lower-bound")
}

fn validate_citation_formatted(
    citation: &AnnotationCitation,
    facts_root: &JsonValue,
) -> std::result::Result<(), String> {
    if citation.formatted.trim().is_empty() {
        return Err("formatted display string is empty".to_string());
    }
    if citation
        .formatted
        .chars()
        .any(|ch| ch.is_numeric() && !ch.is_ascii_digit())
    {
        return Err(format!(
            "formatted '{}' contains disallowed non-ASCII numeric characters",
            citation.formatted
        ));
    }
    let formatted_nums = extract_formatted_numbers(&citation.formatted)?;

    if let Some(resolved_num) = citation.resolved_value.as_f64() {
        if !resolved_num.is_finite() {
            return Err("resolved numeric value is not finite".to_string());
        }
        if formatted_nums.is_empty() {
            return Err(format!(
                "formatted '{}' is missing numeric value for {}",
                citation.formatted, resolved_num
            ));
        }
        if formatted_nums.len() > 1 {
            return Err(format!(
                "formatted '{}' contains extra unverified numbers",
                citation.formatted
            ));
        }
        let cited = formatted_nums[0];
        let is_ratio = is_ratio_pointer(&citation.json_pointer);
        let display = citation.formatted.to_ascii_lowercase();
        let percentage = is_ratio
            && (display.contains('%') || display.contains("percent") || display.contains("pct"));
        let target = if percentage {
            resolved_num * 100.0
        } else {
            resolved_num
        };
        let unit = if let Some(exp) = cited.exponent {
            let mantissa = cited.mantissa.unwrap_or(0.0);
            if !mantissa.is_finite() {
                return Err(format!(
                    "formatted '{}' has non-finite scientific mantissa",
                    citation.formatted
                ));
            }
            let decimals_i32 = i32::try_from(cited.decimals).map_err(|_| {
                format!(
                    "formatted '{}' has excessive fractional precision",
                    citation.formatted
                )
            })?;
            let ulp_exp = exp.checked_sub(decimals_i32).ok_or_else(|| {
                format!(
                    "formatted '{}' has overflowing scientific exponent",
                    citation.formatted
                )
            })?;
            let ulp = 10_f64.powi(ulp_exp);
            if !ulp.is_finite() {
                return Err(format!(
                    "formatted '{}' has out-of-range scientific exponent",
                    citation.formatted
                ));
            }
            if mantissa == 0.0 {
                if target != 0.0 {
                    return Err(format!(
                        "formatted '{}' has zero mantissa for non-zero value {}",
                        citation.formatted, resolved_num
                    ));
                }
                0.0
            } else {
                let abs_m = mantissa.abs();
                if !(1.0..10.0).contains(&abs_m) {
                    return Err(format!(
                        "formatted '{}' must use normalized scientific notation",
                        citation.formatted
                    ));
                }
                ulp
            }
        } else {
            10_f64.powi(-(cited.decimals.min(9) as i32))
        };
        let eps = 1e-6_f64.max(target.abs() * 1e-9);
        let standard_ok = (cited.value - target).abs() <= 0.5 * unit + eps;
        let floored_ok =
            percentage && cited.value <= target + eps && (target - cited.value) < unit + eps;
        let ratio_round_up_violation = (percentage && resolved_num < 1.0 && cited.value >= 100.0)
            || (is_ratio && !percentage && resolved_num < 1.0 && cited.value >= 1.0);
        if ratio_round_up_violation || !(standard_ok || floored_ok) {
            return Err(format!(
                "formatted '{}' does not match resolved value {}",
                citation.formatted, resolved_num
            ));
        }

        if phase_total_requires_lower_bound(&citation.json_pointer, facts_root)
            && !has_lower_bound_qualifier(&citation.formatted)
        {
            return Err(format!(
                "formatted '{}' must carry a lower-bound qualifier for {}",
                citation.formatted, citation.json_pointer
            ));
        }
        if is_allocation_total_pointer(&citation.json_pointer) {
            let has_lb = has_lower_bound_qualifier(&citation.formatted);
            match facts_root
                .pointer("/summary/allocation_evidence")
                .and_then(JsonValue::as_str)
            {
                Some("partial_node_scope") => {
                    return Err(format!(
                        "allocation total {} is unsupported under partial_node_scope",
                        citation.json_pointer
                    ));
                }
                Some("lower_bound") if !has_lb => {
                    return Err(format!(
                        "formatted '{}' must carry a lower-bound qualifier for {}",
                        citation.formatted, citation.json_pointer
                    ));
                }
                Some("complete") if has_lb => {
                    return Err(format!(
                        "formatted '{}' carries lower-bound qualifier on complete total {}",
                        citation.formatted, citation.json_pointer
                    ));
                }
                None => {
                    let has_gaps = facts_root
                        .pointer("/summary/uncovered_seconds")
                        .and_then(JsonValue::as_f64)
                        .is_some_and(|u| u > 0.0)
                        || facts_root
                            .pointer("/summary/coverage_ratio")
                            .and_then(JsonValue::as_f64)
                            .is_some_and(|r| r < 1.0);
                    if has_gaps && !has_lb {
                        return Err(format!(
                            "formatted '{}' must carry a lower-bound qualifier for gapped total {}",
                            citation.formatted, citation.json_pointer
                        ));
                    }
                    if !has_gaps && has_lb {
                        return Err(format!(
                            "formatted '{}' carries unexpected lower-bound qualifier for {}",
                            citation.formatted, citation.json_pointer
                        ));
                    }
                }
                _ => {}
            }
        }
        return Ok(());
    }

    // Non-numeric / null / object / array values must never smuggle unverified numbers inside `formatted`.
    if !formatted_nums.is_empty() {
        let allowed_nums = match &citation.resolved_value {
            JsonValue::String(text) => extract_formatted_numbers(text).unwrap_or_default(),
            _ => Vec::new(),
        };
        for cited in &formatted_nums {
            let matched = allowed_nums
                .iter()
                .any(|allowed| (allowed.value - cited.value).abs() <= 1e-9);
            if !matched {
                return Err(format!(
                    "formatted '{}' injects unverified number {} for non-numeric value",
                    citation.formatted, cited.value
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "annotations_tests.rs"]
mod tests;
