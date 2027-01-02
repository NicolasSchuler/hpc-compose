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
mod tests {
    use super::*;

    fn sample_triage_record(summary: &str) -> JobAnnotationRecord {
        JobAnnotationRecord {
            schema_version: ANNOTATION_SCHEMA_VERSION,
            id: "ann-1".to_string(),
            created_at_unix: 1_700_000_500,
            author: "hpc-compose-mcp".to_string(),
            kind: AnnotationKind::Triage,
            trigger: Some("phase.overrun".to_string()),
            summary: summary.to_string(),
            provenance: ProvenanceClass::Inferred,
            model_id: Some("offline-fixture".to_string()),
            citations: vec![AnnotationCitation {
                token: "energy".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(41.25),
                formatted: "41.25 Wh".to_string(),
            }],
            tool_calls: vec![AnnotationToolCallReceipt {
                call_id: "c1".to_string(),
                tool: "stats".to_string(),
                args_summary: "--summary --by-phase".to_string(),
                payload_bytes: 512,
                included_log_text: false,
                result_sha256: Some("abc123".to_string()),
            }],
            draft: None,
            snooze_until_unix: None,
        }
    }

    #[test]
    fn numbers_by_reference_accepts_bound_citations_and_rejects_bare_digits() {
        let facts = serde_json::json!({
            "summary": { "gpu_energy_wh": 41.25 }
        });
        let ok_rec = sample_triage_record("Observed GPU energy was [ref:energy] during warmup.");
        let ok_res = verify_annotation_numbers_by_reference(&ok_rec, Some(&facts));
        assert!(ok_res.valid, "expected valid: {ok_res:?}");
        assert!(ok_res.unbound_numbers.is_empty());
        assert!(ok_res.dangling_refs.is_empty());

        let bare_rec =
            sample_triage_record("Observed GPU energy was 41.25 Wh and utilization hit 99%.");
        let bare_res = verify_annotation_numbers_by_reference(&bare_rec, Some(&facts));
        assert!(!bare_res.valid);
        assert_eq!(bare_res.unbound_numbers, vec!["41.25", "99%"]);

        let mismatch_facts = serde_json::json!({
            "summary": { "gpu_energy_wh": 12.0 }
        });
        let mm_res = verify_annotation_numbers_by_reference(&ok_rec, Some(&mismatch_facts));
        assert!(!mm_res.valid);
        assert!(
            mm_res
                .dangling_refs
                .iter()
                .any(|r| r.contains("value mismatch"))
        );

        let dangling_rec = sample_triage_record("Missing ref [ref:unknown] in prose.");
        let dang_res = verify_annotation_numbers_by_reference(&dangling_rec, Some(&facts));
        assert!(!dang_res.valid);
        assert!(
            dang_res
                .dangling_refs
                .iter()
                .any(|r| r.contains("unresolved placeholder [ref:unknown]"))
        );
    }

    #[test]
    fn append_and_load_annotations_jsonl_round_trips_and_skips_corrupt_lines() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("annotations.jsonl");
        let (empty, skipped) = load_annotations_jsonl(&path).expect("missing file ok");
        assert!(empty.is_empty());
        assert_eq!(skipped, 0);

        let rec = sample_triage_record("GPU energy was [ref:energy].");
        append_annotation_jsonl(&path, &rec).expect("append");
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{not valid json}\n{\"schema_version\":999}\n")
            .unwrap();

        let (loaded, skipped) = load_annotations_jsonl(&path).expect("load");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0], rec);
        assert_eq!(skipped, 2);
        assert_eq!(ProvenanceClass::Measured.as_str(), "measured");
        assert_eq!(ProvenanceClass::Declared.as_str(), "declared");
        assert_eq!(ProvenanceClass::AppReported.as_str(), "app_reported");
        assert_eq!(ProvenanceClass::Inferred.as_str(), "inferred");
    }

    #[cfg(unix)]
    #[test]
    fn append_annotation_jsonl_enforces_owner_only_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("annotations.jsonl");
        let first = sample_triage_record("First note [ref:energy].");
        append_annotation_jsonl(&path, &first).expect("append first");
        let created_mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(
            created_mode, 0o600,
            "new annotations.jsonl must be created with owner-only 0o600 permissions"
        );

        // Simulate a pre-existing world-readable file and verify append tightens it.
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("loosen mode");
        let second = sample_triage_record("Second note [ref:energy].");
        append_annotation_jsonl(&path, &second).expect("append second");
        let tightened_mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(
            tightened_mode, 0o600,
            "pre-existing annotations.jsonl must be tightened to 0o600 on append"
        );

        let (loaded, skipped) = load_annotations_jsonl(&path).expect("load both");
        assert_eq!(skipped, 0);
        assert_eq!(loaded, vec![first, second]);
    }

    #[test]
    fn checked_in_annotations_schema_matches_type_definition() {
        let mut generated = serde_json::to_value(schemars::schema_for!(JobAnnotationRecord))
            .expect("generate schema");
        if let Some(map) = generated.as_object_mut() {
            map.insert(
                "$id".to_string(),
                JsonValue::String(
                    "https://nicolasschuler.github.io/hpc-compose/schema/annotations.schema.json"
                        .to_string(),
                ),
            );
        }
        let schema_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("schema/annotations.schema.json");
        if std::env::var_os("UPDATE_ANNOTATIONS_SCHEMA").is_some() {
            let pretty = format!(
                "{}\n",
                serde_json::to_string_pretty(&generated).expect("pretty schema")
            );
            fs::write(&schema_path, pretty).expect("write schema/annotations.schema.json");
        }
        let checked_in: JsonValue = serde_json::from_str(
            &fs::read_to_string(&schema_path).expect("read schema/annotations.schema.json"),
        )
        .expect("parse schema/annotations.schema.json");
        assert_eq!(
            generated, checked_in,
            "schema/annotations.schema.json drifted from JobAnnotationRecord"
        );
    }

    #[test]
    fn citation_display_matches_mcp_conformance_cases() {
        let cases: JsonValue = serde_json::from_str(include_str!(
            "../../companions/hpc-compose-mcp/tests/fixtures/annotation_display.json"
        ))
        .unwrap();
        let run_suite = |suite: &JsonValue| {
            let facts = &suite["facts"];
            for case in suite["cases"].as_array().unwrap() {
                let mut record = sample_triage_record("Observed [ref:energy].");
                let citation = &mut record.citations[0];
                citation.json_pointer = case["pointer"].as_str().unwrap().to_string();
                citation.resolved_value = facts.pointer(&citation.json_pointer).unwrap().clone();
                citation.formatted = case["display"].as_str().unwrap().to_string();
                let result = verify_annotation_numbers_by_reference(&record, Some(facts));
                assert_eq!(
                    result.valid,
                    case["valid"].as_bool().unwrap(),
                    "{case}: {result:?}"
                );
            }
        };
        run_suite(&cases);
        run_suite(&cases["partial_node_scope"]);
    }

    #[test]
    fn citation_formatted_validation_rejects_fabricated_numbers_extra_numbers_and_bad_qualifiers() {
        let facts = serde_json::json!({
            "summary": {
                "gpu_energy_wh": 41.253,
                "coverage_ratio": 0.996,
                "uncovered_seconds": 0.0,
                "allocation_evidence": "complete"
            },
            "scheduler": {
                "state": "COMPLETED"
            }
        });

        // Valid rounded display string matches within display rounding tolerance.
        let mut ok_rounded = sample_triage_record("Energy was [ref:energy].");
        ok_rounded.citations[0].resolved_value = serde_json::json!(41.253);
        ok_rounded.citations[0].formatted = "41.25 Wh".to_string();
        assert!(verify_annotation_numbers_by_reference(&ok_rounded, Some(&facts)).valid);

        // Fabricated number inside formatted MUST fail even when resolved_value matches facts.
        let mut fabricated = ok_rounded.clone();
        fabricated.citations[0].formatted = "999.99 Wh".to_string();
        let fab_res = verify_annotation_numbers_by_reference(&fabricated, Some(&facts));
        assert!(!fab_res.valid);
        assert!(
            fab_res
                .dangling_refs
                .iter()
                .any(|r| r.contains("does not match resolved value"))
        );
        assert!(
            fab_res
                .dangling_refs
                .iter()
                .any(|r| r.contains("unverified placeholder [ref:energy]"))
        );

        // Extra unverified number in formatted MUST fail.
        let mut extra = ok_rounded.clone();
        extra.citations[0].formatted = "41.25 Wh (up 200%)".to_string();
        assert!(!verify_annotation_numbers_by_reference(&extra, Some(&facts)).valid);

        // Ratio field formatted as percentage passes when floor/rounded, fails if rounded to 100.0%.
        let mut ratio_ok = sample_triage_record("Uptime was [ref:cov].");
        ratio_ok.citations = vec![AnnotationCitation {
            token: "cov".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/coverage_ratio".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(0.996),
            formatted: "99.6%".to_string(),
        }];
        assert!(verify_annotation_numbers_by_reference(&ratio_ok, Some(&facts)).valid);

        let mut ratio_100 = ratio_ok.clone();
        ratio_100.citations[0].formatted = "100.0%".to_string();
        assert!(!verify_annotation_numbers_by_reference(&ratio_100, Some(&facts)).valid);

        // Lower-bound qualifier consistency on allocation totals.
        let lb_facts = serde_json::json!({
            "summary": {
                "gpu_energy_wh": 41.25,
                "allocation_evidence": "lower_bound"
            }
        });
        let lb_missing = sample_triage_record("Energy was [ref:energy].");
        assert!(!verify_annotation_numbers_by_reference(&lb_missing, Some(&lb_facts)).valid);
        let mut lb_present = lb_missing.clone();
        lb_present.citations[0].formatted = "≥ 41.25 Wh".to_string();
        assert!(verify_annotation_numbers_by_reference(&lb_present, Some(&lb_facts)).valid);
        // Complete total with spurious lower-bound qualifier fails.
        assert!(!verify_annotation_numbers_by_reference(&lb_present, Some(&facts)).valid);

        // Missing facts_root or non-facts pointer MUST fail instead of silently passing.
        assert!(!verify_annotation_numbers_by_reference(&ok_rounded, None).valid);
        let mut unverified_ptr = sample_triage_record("Custom [ref:custom].");
        unverified_ptr.citations = vec![AnnotationCitation {
            token: "custom".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/custom/unverified".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(12.0),
            formatted: "12.0".to_string(),
        }];
        assert!(!verify_annotation_numbers_by_reference(&unverified_ptr, Some(&facts)).valid);

        // Non-numeric pointer smuggling a number inside formatted fails.
        let mut smuggle = sample_triage_record("State [ref:st].");
        smuggle.citations = vec![AnnotationCitation {
            token: "st".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/scheduler/state".to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!("COMPLETED"),
            formatted: "COMPLETED in 12.5s".to_string(),
        }];
        assert!(!verify_annotation_numbers_by_reference(&smuggle, Some(&facts)).valid);
    }

    #[test]
    fn floored_percentages_non_percent_ratios_and_gapped_totals_are_enforced() {
        let check_citation = |facts: &JsonValue, pointer: &str, formatted: &str| {
            let mut rec = sample_triage_record("Observed [ref:val].");
            rec.citations = vec![AnnotationCitation {
                token: "val".to_string(),
                call_id: "c1".to_string(),
                json_pointer: pointer.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: facts.pointer(pointer).unwrap().clone(),
                formatted: formatted.to_string(),
            }];
            verify_annotation_numbers_by_reference(&rec, Some(facts)).valid
        };

        let ratio_facts = serde_json::json!({
            "summary": {
                "coverage_ratio": 0.9999,
                "idle_ratio": 0.998,
                "full_ratio": 1.0
            }
        });
        assert!(check_citation(
            &ratio_facts,
            "/summary/coverage_ratio",
            "99.9%"
        ));
        assert!(!check_citation(
            &ratio_facts,
            "/summary/coverage_ratio",
            "100.0%"
        ));
        assert!(!check_citation(
            &ratio_facts,
            "/summary/coverage_ratio",
            "99.8%"
        ));
        assert!(check_citation(&ratio_facts, "/summary/idle_ratio", "99%"));
        assert!(!check_citation(&ratio_facts, "/summary/idle_ratio", "100%"));
        assert!(!check_citation(&ratio_facts, "/summary/idle_ratio", "98%"));
        // Non-percent ratios below 1.0 must never round up to 1.0.
        assert!(!check_citation(
            &ratio_facts,
            "/summary/coverage_ratio",
            "1.0"
        ));
        assert!(check_citation(
            &ratio_facts,
            "/summary/coverage_ratio",
            "0.9999"
        ));
        assert!(check_citation(&ratio_facts, "/summary/full_ratio", "1.0"));
        assert!(check_citation(&ratio_facts, "/summary/full_ratio", "100%"));

        // [JOB-05]: gapped allocation total with coverage_ratio = 0.9995 (< 1.0) requires lower bound.
        let gapped_facts = serde_json::json!({
            "summary": {
                "gpu_energy_wh": 41.25,
                "coverage_ratio": 0.9995
            }
        });
        assert!(!check_citation(
            &gapped_facts,
            "/summary/gpu_energy_wh",
            "41.25 Wh"
        ));
        assert!(check_citation(
            &gapped_facts,
            "/summary/gpu_energy_wh",
            "≥ 41.25 Wh"
        ));
    }

    #[test]
    fn numeric_scanning_handles_leading_dots_unicode_minus_scientific_and_unicode_digits() {
        let facts = serde_json::json!({
            "summary": {
                "half": 0.5,
                "delta": -42.5,
                "positive": 42.5,
                "energy": 41.253,
                "tiny": 0.000151,
                "zero": 0.0,
                "nested": { "secret": 12 }
            },
            "scheduler": {
                "state": "COMPLETED"
            }
        });
        let check = |pointer: &str, formatted: &str| {
            let mut rec = sample_triage_record("Observed [ref:v].");
            rec.citations = vec![AnnotationCitation {
                token: "v".to_string(),
                call_id: "c1".to_string(),
                json_pointer: pointer.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: facts.pointer(pointer).unwrap().clone(),
                formatted: formatted.to_string(),
            }];
            verify_annotation_numbers_by_reference(&rec, Some(&facts)).valid
        };

        // Leading-dot decimals are recognized and cannot be smuggled.
        assert!(check("/summary/half", ".5"));
        assert!(!check("/summary/energy", "41.25 Wh (.5)"));
        assert!(!check("/scheduler/state", "COMPLETED .5s"));

        // Unicode minus (U+2212) is parsed as negative, never silently dropped as positive.
        assert!(check("/summary/delta", "\u{2212}42.5"));
        assert!(!check("/summary/positive", "\u{2212}42.5"));

        // Scientific notation: valid normalized forms pass; overflowing/zero-mantissa/denormalized fail.
        assert!(check("/summary/energy", "4.13e1"));
        assert!(check("/summary/tiny", "1.5e-4"));
        assert!(check("/summary/zero", "0e0"));
        assert!(!check("/summary/energy", "0e309"));
        assert!(!check("/summary/zero", "0e309"));
        assert!(!check("/summary/energy", "0e5"));
        assert!(!check("/summary/energy", "41.25e0"));
        assert!(!check("/summary/energy", "0.4125e2"));
        assert!(!check("/summary/energy", "1e500"));
        assert!(!check("/scheduler/state", "COMPLETED 1e500"));
        let huge_int = format!("1{}", "0".repeat(309));
        assert!(!check("/summary/energy", &huge_int));
        assert!(!check("/scheduler/state", &format!("COMPLETED {huge_int}")));

        // Non-ASCII Unicode digits/numeric characters are rejected in both prose and citations.
        for bad_prose in [
            "Observed ５０ Wh during warmup.",
            "Observed ٥٠ Wh during warmup.",
            "Observed ½ of GPU capacity.",
            "Power density reached m².",
        ] {
            let mut rec = sample_triage_record(bad_prose);
            rec.citations.clear();
            let res = verify_annotation_numbers_by_reference(&rec, Some(&facts));
            assert!(!res.valid, "expected prose '{bad_prose}' to fail");
            assert!(
                !res.unbound_numbers.is_empty(),
                "expected unbound numeric capture for '{bad_prose}': {res:?}"
            );
        }
        assert!(!check("/summary/half", "０.５"));
        assert!(!check("/scheduler/state", "COMPLETED ５０"));
        assert!(!check("/summary/nested", "value 12"));
        assert!(!check("/summary/nested", "value ５"));
    }

    #[test]
    fn phase_conservation_and_matrix_phase_summary_totals_enforce_lower_bound_on_partial_coverage()
    {
        let partial_facts = serde_json::json!({
            "summary": {
                "coverage_ratio": 1.0,
                "allocation_evidence": "complete"
            },
            "phases": {
                "phases": [
                    { "coverage_ratio": 0.75, "gpu_energy_wh": 10.0 }
                ],
                "conservation": {
                    "gpu_energy_wh_total": 12.0,
                    "main_track_gpu_energy_wh": 10.0,
                    "idle_gpu_seconds_total": 25.0,
                    "main_track_idle_gpu_seconds": 20.0,
                    "declared_idle_gpu_seconds_total": 15.0,
                    "undeclared_idle_gpu_seconds_total": 5.0
                }
            },
            "phase_summaries": [
                {
                    "job_id": "101",
                    "phases": {
                        "phases": [
                            { "coverage_ratio": 0.6, "gpu_energy_wh": 8.0 },
                            { "coverage_ratio": 1.0, "gpu_energy_wh": 4.0 }
                        ]
                    }
                }
            ]
        });

        let check = |facts: &JsonValue, pointer: &str, formatted: &str| {
            let mut rec = sample_triage_record("Observed [ref:v].");
            rec.citations = vec![AnnotationCitation {
                token: "v".to_string(),
                call_id: "c1".to_string(),
                json_pointer: pointer.to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: facts.pointer(pointer).unwrap().clone(),
                formatted: formatted.to_string(),
            }];
            verify_annotation_numbers_by_reference(&rec, Some(facts)).valid
        };

        for (ptr, plain, lb) in [
            (
                "/phases/conservation/gpu_energy_wh_total",
                "12 Wh",
                "≥ 12 Wh",
            ),
            (
                "/phases/conservation/main_track_gpu_energy_wh",
                "10 Wh",
                "≥ 10 Wh",
            ),
            (
                "/phases/conservation/idle_gpu_seconds_total",
                "25 s",
                "≥ 25 s",
            ),
            (
                "/phases/conservation/main_track_idle_gpu_seconds",
                "20 s",
                "≥ 20 s",
            ),
            (
                "/phases/conservation/declared_idle_gpu_seconds_total",
                "15 s",
                "≥ 15 s",
            ),
            (
                "/phases/conservation/undeclared_idle_gpu_seconds_total",
                "5 s",
                "≥ 5 s",
            ),
            (
                "/phase_summaries/0/phases/phases/0/gpu_energy_wh",
                "8 Wh",
                "≥ 8 Wh",
            ),
        ] {
            assert!(
                !check(&partial_facts, ptr, plain),
                "{ptr} without lower-bound qualifier must fail on partial coverage"
            );
            assert!(
                check(&partial_facts, ptr, lb),
                "{ptr} with lower-bound qualifier must pass on partial coverage"
            );
        }

        // Complete matrix phase row passes without lower-bound qualifier.
        assert!(check(
            &partial_facts,
            "/phase_summaries/0/phases/phases/1/gpu_energy_wh",
            "4 Wh"
        ));

        // Complete single-run conservation passes without lower-bound qualifier.
        let complete_facts = serde_json::json!({
            "summary": {
                "coverage_ratio": 1.0,
                "allocation_evidence": "complete"
            },
            "phases": {
                "phases": [
                    { "coverage_ratio": 1.0, "gpu_energy_wh": 10.0 }
                ],
                "conservation": {
                    "gpu_energy_wh_total": 10.0
                }
            }
        });
        assert!(check(
            &complete_facts,
            "/phases/conservation/gpu_energy_wh_total",
            "10 Wh"
        ));
    }

    #[test]
    fn load_and_append_annotations_jsonl_handle_blank_lines_and_io_errors() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("annotations.jsonl");
        let rec = sample_triage_record("GPU energy was [ref:energy].");
        append_annotation_jsonl(&path, &rec).expect("append");
        // Append blank lines alongside valid content to verify empty-line skipping.
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"\n   \n\t\n")
            .unwrap();
        let (loaded, skipped) = load_annotations_jsonl(&path).expect("load with blanks");
        assert_eq!(loaded.len(), 1);
        assert_eq!(skipped, 0);

        // Parent path is a regular file -> create_dir_all fails.
        let file_as_parent = tmp.path().join("not_a_dir");
        fs::write(&file_as_parent, b"blocker").unwrap();
        let bad_child = file_as_parent.join("annotations.jsonl");
        assert!(append_annotation_jsonl(&bad_child, &rec).is_err());

        // Target path is an existing directory -> OpenOptions::open fails.
        let dir_as_file = tmp.path().join("dir_target");
        fs::create_dir(&dir_as_file).unwrap();
        assert!(append_annotation_jsonl(&dir_as_file, &rec).is_err());
    }

    #[test]
    fn verify_numbers_by_reference_covers_citation_errors_trailing_digits_and_non_numeric() {
        let facts = serde_json::json!({
            "summary": {
                "gpu_energy_wh": 41.25,
                "state": "COMPLETED",
                "label": "node 7",
                "active": true
            }
        });

        // Unknown call_id, invalid JSON pointer (missing leading '/'), and missing pointer.
        let mut bad_rec = sample_triage_record(
            "Check [ref:bad_call] [ref:bad_ptr] [ref:missing_ptr] and trailing 42",
        );
        bad_rec.citations = vec![
            AnnotationCitation {
                token: "bad_call".to_string(),
                call_id: "unknown_call".to_string(),
                json_pointer: "/summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(41.25),
                formatted: "41.25 Wh".to_string(),
            },
            AnnotationCitation {
                token: "bad_ptr".to_string(),
                call_id: "stats".to_string(),
                json_pointer: "summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(41.25),
                formatted: "41.25 Wh".to_string(),
            },
            AnnotationCitation {
                token: "missing_ptr".to_string(),
                call_id: "facts".to_string(),
                json_pointer: "/summary/does_not_exist".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(1.0),
                formatted: "1".to_string(),
            },
        ];
        let res = verify_annotation_numbers_by_reference(&bad_rec, Some(&facts));
        assert!(!res.valid);
        assert!(
            res.dangling_refs
                .iter()
                .any(|r| r.contains("unknown call_id"))
        );
        assert!(
            res.dangling_refs
                .iter()
                .any(|r| r.contains("invalid JSON pointer"))
        );
        assert!(
            res.dangling_refs
                .iter()
                .any(|r| r.contains("missing pointer"))
        );
        assert_eq!(res.unbound_numbers, vec!["42"]);

        // Non-numeric string & bool citations: exact match allowed, smuggled numbers rejected.
        let mut non_num = sample_triage_record("State [ref:st], label [ref:lbl], flag [ref:ok].");
        non_num.citations = vec![
            AnnotationCitation {
                token: "st".to_string(),
                call_id: "stats".to_string(),
                json_pointer: "/summary/state".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!("COMPLETED"),
                formatted: "COMPLETED".to_string(),
            },
            AnnotationCitation {
                token: "lbl".to_string(),
                call_id: "stats".to_string(),
                json_pointer: "/summary/label".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!("node 7"),
                formatted: "node 7".to_string(),
            },
            AnnotationCitation {
                token: "ok".to_string(),
                call_id: "stats".to_string(),
                json_pointer: "/summary/active".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(true),
                formatted: "true".to_string(),
            },
        ];
        let ok_res = verify_annotation_numbers_by_reference(&non_num, Some(&facts));
        assert!(ok_res.valid, "expected valid non-numeric refs: {ok_res:?}");

        // Injecting an unverified number into a non-numeric citation fails.
        non_num.citations[0].formatted = "COMPLETED in 99 s".to_string();
        non_num.citations[2].formatted = "true (5)".to_string();
        let bad_non_num = verify_annotation_numbers_by_reference(&non_num, Some(&facts));
        assert!(!bad_non_num.valid);
        assert!(
            bad_non_num
                .dangling_refs
                .iter()
                .any(|r| r.contains("injects unverified number"))
        );
    }

    #[test]
    fn extract_and_validate_formatted_numbers_cover_signs_thousands_scientific_and_bounds() {
        // Thousands separators, explicit plus sign, unicode minus, leading dot, scientific notation.
        let parsed =
            extract_formatted_numbers("+1,234.50 and \u{2212}.5 and 2.5e+2 and 3.0e\u{2212}1")
                .expect("parse valid formats");
        assert_eq!(parsed.len(), 4);
        assert!((parsed[0].value - 1234.5).abs() < 1e-9);
        assert!((parsed[1].value - (-0.5)).abs() < 1e-9);
        assert!((parsed[2].value - 250.0).abs() < 1e-9);
        assert_eq!(parsed[2].exponent, Some(2));
        assert!((parsed[3].value - 0.3).abs() < 1e-9);
        assert_eq!(parsed[3].exponent, Some(-1));

        // Out-of-range exponent and non-finite overflow.
        assert!(
            extract_formatted_numbers("1.0e9999999999999")
                .unwrap_err()
                .contains("out-of-range exponent")
        );
        assert!(
            extract_formatted_numbers("1.0e400")
                .unwrap_err()
                .contains("not finite")
        );

        let facts = serde_json::json!({
            "summary": {
                "gpu_energy_wh": 41.25,
                "zero_val": 0.0,
                "allocation_evidence": "complete"
            }
        });
        let make_cit = |ptr: &str, val: f64, formatted: &str| AnnotationCitation {
            token: "t".to_string(),
            call_id: "stats".to_string(),
            json_pointer: ptr.to_string(),
            provenance: ProvenanceClass::Measured,
            resolved_value: serde_json::json!(val),
            formatted: formatted.to_string(),
        };

        // Empty formatted string, missing numeric value, extra unverified numbers.
        assert!(
            validate_citation_formatted(&make_cit("/summary/gpu_energy_wh", 41.25, "   "), &facts)
                .unwrap_err()
                .contains("empty")
        );
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "high energy"),
                &facts
            )
            .unwrap_err()
            .contains("missing numeric value")
        );
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "41.25 Wh (99%)"),
                &facts
            )
            .unwrap_err()
            .contains("extra unverified numbers")
        );

        // Scientific notation edge cases: valid normalized, zero mantissa matching/mismatching,
        // non-normalized mantissa, and out-of-range ULP exponent (0.0e309).
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "4.125e+1 Wh"),
                &facts
            )
            .is_ok()
        );
        assert!(
            validate_citation_formatted(&make_cit("/summary/zero_val", 0.0, "0.0e0 Wh"), &facts)
                .is_ok()
        );
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "0.0e0 Wh"),
                &facts
            )
            .unwrap_err()
            .contains("zero mantissa")
        );
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "41.25e0 Wh"),
                &facts
            )
            .unwrap_err()
            .contains("normalized scientific notation")
        );
        assert!(
            validate_citation_formatted(&make_cit("/summary/zero_val", 0.0, "0.0e310 Wh"), &facts)
                .unwrap_err()
                .contains("out-of-range scientific exponent")
        );

        // Complete allocation evidence rejects lower-bound qualifier.
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "≥ 41.25 Wh"),
                &facts
            )
            .unwrap_err()
            .contains("lower-bound qualifier on complete total")
        );

        // Missing allocation_evidence: gapped summary requires lower-bound, clean summary rejects it.
        let gapped_no_evidence = serde_json::json!({
            "summary": { "gpu_energy_wh": 41.25, "uncovered_seconds": 12.0 }
        });
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "41.25 Wh"),
                &gapped_no_evidence
            )
            .unwrap_err()
            .contains("gapped total")
        );
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, ">= 41.25 Wh"),
                &gapped_no_evidence
            )
            .is_ok()
        );

        let clean_no_evidence = serde_json::json!({
            "summary": { "gpu_energy_wh": 41.25, "coverage_ratio": 1.0 }
        });
        assert!(
            validate_citation_formatted(
                &make_cit("/summary/gpu_energy_wh", 41.25, "at least 41.25 Wh"),
                &clean_no_evidence
            )
            .unwrap_err()
            .contains("unexpected lower-bound qualifier")
        );
    }

    #[test]
    fn phase_total_requires_lower_bound_handles_matrix_conservation_and_missing_parents() {
        let matrix_facts = serde_json::json!({
            "summary": { "coverage_ratio": 1.0 },
            "phase_summaries": {
                "run_a": {
                    "phases": {
                        "phases": [
                            { "coverage_ratio": 0.75, "gpu_energy_wh": 8.0 }
                        ],
                        "conservation": {
                            "gpu_energy_wh_total": 8.0,
                            "partial_coverage_residual_gpu_energy_wh": 1.5
                        }
                    }
                },
                "run_clean": {
                    "phases": {
                        "phases": [
                            { "coverage_ratio": 1.0, "gpu_energy_wh": 10.0 }
                        ],
                        "conservation": {
                            "gpu_energy_wh_total": 10.0,
                            "partial_coverage_residual_gpu_energy_wh": 0.0
                        }
                    }
                }
            }
        });

        assert!(phase_total_requires_lower_bound(
            "/phase_summaries/run_a/phases/conservation/gpu_energy_wh_total",
            &matrix_facts
        ));
        assert!(!phase_total_requires_lower_bound(
            "/phase_summaries/run_clean/phases/conservation/gpu_energy_wh_total",
            &matrix_facts
        ));
        // Missing parent paths return false cleanly.
        assert!(!phase_total_requires_lower_bound(
            "/phases/phases/99/gpu_energy_wh",
            &matrix_facts
        ));
        assert!(!phase_total_requires_lower_bound(
            "/phase_summaries/missing/phases/phases/0/gpu_energy_wh",
            &matrix_facts
        ));
        assert!(!phase_total_requires_lower_bound(
            "/phases/conservation/gpu_energy_wh_total",
            &matrix_facts
        ));
        assert!(!phase_total_requires_lower_bound(
            "/phase_summaries/missing/phases/conservation/gpu_energy_wh_total",
            &matrix_facts
        ));
    }
}
