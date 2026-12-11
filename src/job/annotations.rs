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
use std::fs::{self, OpenOptions};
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
    /// Locally self-verified declarative `x-slurm.phases` or `extract:` draft.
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
    /// Proposed `x-slurm.phases` YAML fragment verified via `doctor phases`.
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

/// Drafted declarative `x-slurm.phases` or `extract:` YAML artifact.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct AnnotationDraftArtifact {
    /// Whether this draft proposes `x-slurm.phases` or `extract:` rules.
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
    /// Optional locally verified declarative YAML draft (`x-slurm.phases` / `extract:`).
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
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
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
///    and must match the allocation-evidence lower-bound qualifier for
///    allocation-wide totals.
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
        let ch = record.summary[i..].chars().next().unwrap();
        stripped.push(ch);
        i += ch.len_utf8();
    }

    // Scan remaining free prose for any bare ASCII digit sequence.
    let enforce_digit_wall = matches!(
        record.kind,
        AnnotationKind::Triage | AnnotationKind::DraftSpec
    ) || record.provenance == ProvenanceClass::Inferred;
    if enforce_digit_wall {
        let mut cur = String::new();
        for ch in stripped.chars() {
            if ch.is_ascii_digit() || (!cur.is_empty() && matches!(ch, '.' | ',' | '%' | '-' | '_'))
            {
                cur.push(ch);
            } else if !cur.is_empty() {
                let trimmed = cur.trim_end_matches(['.', ',', '-', '_']).to_string();
                if trimmed.chars().any(|c| c.is_ascii_digit()) {
                    unbound_numbers.push(trimmed);
                }
                cur.clear();
            }
        }
        if !cur.is_empty() {
            let trimmed = cur.trim_end_matches(['.', ',', '-', '_']).to_string();
            if trimmed.chars().any(|c| c.is_ascii_digit()) {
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
    followed_by_percent: bool,
}

fn extract_formatted_numbers(text: &str) -> Vec<ParsedFormattedNumber> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let negative = bytes[i] == b'-'
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric());
        if !bytes[i].is_ascii_digit() && !negative {
            i += 1;
            continue;
        }
        let start = i;
        if negative {
            i += 1;
        }
        let mut saw_dot = false;
        let mut decimals = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            if b.is_ascii_digit() {
                if saw_dot {
                    decimals += 1;
                }
                i += 1;
            } else if b == b'.' && !saw_dot && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit()
            {
                saw_dot = true;
                i += 1;
            } else if b == b',' && !saw_dot && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit()
            {
                i += 1;
            } else {
                break;
            }
        }
        let raw_token = &text[start..i];
        let cleaned = raw_token.replace(',', "");
        if let Ok(value) = cleaned.parse::<f64>()
            && value.is_finite()
        {
            let rest = text[i..].trim_start();
            let followed_by_percent = rest.starts_with('%');
            out.push(ParsedFormattedNumber {
                value,
                decimals,
                followed_by_percent,
            });
        }
    }
    out
}

fn is_ratio_pointer(pointer: &str) -> bool {
    let segment = pointer.rsplit('/').next().unwrap_or("");
    segment.contains("ratio") || segment.ends_with("_fraction")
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
    let formatted_nums = extract_formatted_numbers(&citation.formatted);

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
        let unit = 10_f64.powi(-(cited.decimals.min(9) as i32));
        let direct_tol = (0.5 * unit).max(resolved_num.abs() * 1e-9) + 1e-9;
        let direct_match = (cited.value - resolved_num).abs() <= direct_tol;

        let pct_match = is_ratio_pointer(&citation.json_pointer) && cited.followed_by_percent && {
            let scaled = resolved_num * 100.0;
            let floor_tol = unit.max(scaled.abs() * 1e-9) + 1e-9;
            let rounds_incomplete_to_100 = resolved_num < 1.0 && cited.value >= 100.0;
            !rounds_incomplete_to_100 && (cited.value - scaled).abs() <= floor_tol
        };
        if !direct_match && !pct_match {
            return Err(format!(
                "formatted '{}' does not match resolved value {}",
                citation.formatted, resolved_num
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
                            .is_some_and(|r| r < 0.999);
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

    // Non-numeric / null values must never smuggle unverified numbers inside `formatted`.
    let allowed_nums = match &citation.resolved_value {
        JsonValue::String(text) => extract_formatted_numbers(text),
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
}
