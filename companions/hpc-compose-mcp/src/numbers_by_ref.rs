//! Deterministic **Numbers-by-Reference** verifier ("The Model May Explain a
//! Run, Never Produce a Number").
//!
//! Enforces:
//! - Every `[ref:<token>]` placeholder resolves a unique, valid
//!   `(call_id, json_pointer)` in the session's verified tool-result ledger and
//!   matches `resolved_value` (exact integer equality for integers).
//! - Every citation's `formatted` string matches its `resolved_value` within
//!   display rounding tolerance with zero fabricated or extra numbers.
//! - Four provenance classes: `measured`, `declared`, `app_reported`, `inferred`.
//! - Partial/degraded coverage (`/summary/allocation_evidence` `"partial_node_scope"`
//!   or `"lower_bound"`, `/summary/uncovered_seconds > 0`, or `coverage_ratio < 1.0`)
//!   blocks unqualified whole-run, per-phase, and conservation idle/energy claims
//!   and propagates `null` strictly as `"not observed"`.
//! - Zero bare digits (ASCII or Unicode numeric) in prose outside verified `[ref:<token>]`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

const FULL_COVERAGE_RATIO: f64 = 1.0;
const MAX_EXACT_F64_INT: f64 = 9_007_199_254_740_992.0;
const MAX_DECIMAL_PLACES: usize = 300;
const FLOAT_ABS_TOL: f64 = 1e-6;
const FLOAT_REL_TOL: f64 = 1e-5;
const ROUNDING_REL_EPS: f64 = 1e-9;
const HALF_ULP_FACTOR: f64 = 0.5;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ProvenanceClass {
    Measured,
    Declared,
    AppReported,
    Inferred,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct ToolCallReceipt {
    pub(crate) call_id: String,
    pub(crate) tool: String,
    pub(crate) args_summary: String,
    pub(crate) payload_bytes: usize,
    pub(crate) included_log_text: bool,
    pub(crate) result_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct EvidenceCitation {
    pub(crate) token: String,
    pub(crate) call_id: String,
    pub(crate) json_pointer: String,
    pub(crate) provenance: ProvenanceClass,
    pub(crate) resolved_value: JsonValue,
    pub(crate) formatted: String,
    #[serde(default)]
    pub(crate) marked_lower_bound: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct CandidateExplanation {
    pub(crate) summary: String,
    pub(crate) provenance: ProvenanceClass,
    pub(crate) citations: Vec<EvidenceCitation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct VerificationOutcome {
    pub(crate) valid: bool,
    pub(crate) unbound_numbers: Vec<String>,
    pub(crate) dangling_refs: Vec<String>,
    pub(crate) coverage_violations: Vec<String>,
}

/// Structured validation failure returned when checking formatted citation text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FormatError {
    EmptyDisplay,
    CompositeCitation,
    NonAsciiNumeric(char),
    InvalidMantissa(String),
    ExponentOutOfRange { mantissa: String, exponent: String },
    NonFiniteNumber(String),
    MissingNumericValue,
    ExtraNumbers(usize),
    NumberMismatch { raw: String, actual: String },
    BooleanContainsNumbers,
    BooleanContradiction { formatted: String, actual: bool },
    UnsupportedStringNumber { raw: String, actual: String },
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyDisplay => write!(f, "formatted display text must not be empty"),
            Self::CompositeCitation => write!(
                f,
                "composite object/array citations are not allowed; cite a scalar leaf"
            ),
            Self::NonAsciiNumeric(ch) => {
                write!(
                    f,
                    "formatted display text contains non-ASCII numeric character '{ch}'"
                )
            }
            Self::InvalidMantissa(raw) => {
                write!(f, "non-finite or invalid numeric mantissa '{raw}'")
            }
            Self::ExponentOutOfRange { mantissa, exponent } => write!(
                f,
                "exponent '{exponent}' out of supported range in '{mantissa}e{exponent}'"
            ),
            Self::NonFiniteNumber(raw) => {
                write!(f, "non-finite or invalid numeric token '{raw}'")
            }
            Self::MissingNumericValue => {
                write!(
                    f,
                    "numeric citation formatted text contains no numeric value"
                )
            }
            Self::ExtraNumbers(count) => write!(
                f,
                "numeric citation formatted text contains extra numbers ({count} tokens)"
            ),
            Self::NumberMismatch { raw, actual } => {
                write!(
                    f,
                    "formatted number '{raw}' does not match actual value {actual}"
                )
            }
            Self::BooleanContainsNumbers => {
                write!(
                    f,
                    "boolean citation formatted text must not contain numbers"
                )
            }
            Self::BooleanContradiction { formatted, actual } => {
                write!(
                    f,
                    "formatted boolean '{formatted}' contradicts actual value {actual}"
                )
            }
            Self::UnsupportedStringNumber { raw, actual } => {
                write!(
                    f,
                    "formatted number '{raw}' is not supported by actual value {actual}"
                )
            }
        }
    }
}

impl std::error::Error for FormatError {}

/// Deterministically verifies `candidate` strictly against `tool_results`
/// (`call_id -> canonical JSON output`).
#[must_use]
pub(crate) fn verify_numbers_by_reference(
    candidate: &CandidateExplanation,
    tool_results: &BTreeMap<String, JsonValue>,
) -> VerificationOutcome {
    let mut dangling_refs = Vec::new();
    let mut coverage_violations = Vec::new();

    let (citations_by_token, duplicate_tokens) =
        index_citations(&candidate.citations, &mut dangling_refs);

    let mut valid_tokens = BTreeSet::new();
    for citation in &candidate.citations {
        if citation.token.trim().is_empty() || duplicate_tokens.contains(citation.token.as_str()) {
            continue;
        }
        if verify_single_citation(
            citation,
            tool_results,
            &mut dangling_refs,
            &mut coverage_violations,
        ) {
            valid_tokens.insert(citation.token.as_str());
        }
    }

    let stripped = strip_verified_placeholders(
        &candidate.summary,
        &citations_by_token,
        &valid_tokens,
        &mut dangling_refs,
    );
    let unbound_numbers = collect_unbound_numbers(&stripped);

    VerificationOutcome {
        valid: unbound_numbers.is_empty()
            && dangling_refs.is_empty()
            && coverage_violations.is_empty(),
        unbound_numbers,
        dangling_refs,
        coverage_violations,
    }
}

fn index_citations<'a>(
    citations: &'a [EvidenceCitation],
    dangling_refs: &mut Vec<String>,
) -> (BTreeMap<&'a str, &'a EvidenceCitation>, BTreeSet<&'a str>) {
    let mut by_token = BTreeMap::new();
    let mut duplicates = BTreeSet::new();
    for citation in citations {
        if citation.token.trim().is_empty() {
            dangling_refs.push("citation token must not be empty".to_string());
            continue;
        }
        if by_token.insert(citation.token.as_str(), citation).is_some() {
            duplicates.insert(citation.token.as_str());
            dangling_refs.push(format!("duplicate citation token '{}'", citation.token));
        }
    }
    (by_token, duplicates)
}

fn verify_single_citation(
    citation: &EvidenceCitation,
    tool_results: &BTreeMap<String, JsonValue>,
    dangling_refs: &mut Vec<String>,
    coverage_violations: &mut Vec<String>,
) -> bool {
    let Some(root) = tool_results.get(&citation.call_id) else {
        dangling_refs.push(format!(
            "{}: unknown call_id '{}'",
            citation.token, citation.call_id
        ));
        return false;
    };
    if !citation.json_pointer.starts_with('/') {
        dangling_refs.push(format!(
            "{}: invalid JSON pointer '{}'",
            citation.token, citation.json_pointer
        ));
        return false;
    }
    let Some(actual) = root.pointer(&citation.json_pointer) else {
        dangling_refs.push(format!(
            "{}: missing pointer {} in {}",
            citation.token, citation.json_pointer, citation.call_id
        ));
        return false;
    };
    if actual.is_object() || actual.is_array() {
        dangling_refs.push(format!(
            "{}: pointer {} in {} must reference a scalar leaf (number, string, bool, or null), not an object or array",
            citation.token, citation.json_pointer, citation.call_id
        ));
        return false;
    }
    if !json_values_match(actual, &citation.resolved_value) {
        dangling_refs.push(format!(
            "{}: value mismatch at {} in {} (actual={}, cited={})",
            citation.token,
            citation.json_pointer,
            citation.call_id,
            actual,
            citation.resolved_value
        ));
        return false;
    }

    let formatted_marks_lower_bound = citation.formatted.contains('≥')
        || citation
            .formatted
            .to_ascii_lowercase()
            .contains("lower bound");
    if citation.marked_lower_bound && !formatted_marks_lower_bound {
        coverage_violations.push(format!(
            "{}: marked_lower_bound=true requires '≥' or 'lower bound' in formatted text '{}'",
            citation.token, citation.formatted
        ));
    }

    if actual.is_null() {
        let fmt_l = citation.formatted.trim().to_ascii_lowercase();
        if fmt_l != "not observed" && fmt_l != "—" && fmt_l != "-" {
            coverage_violations.push(format!(
                "{}: null value at {} must propagate as 'not observed' or '—', got '{}'",
                citation.token, citation.json_pointer, citation.formatted
            ));
        }
        return true;
    }

    if let Err(reason) =
        validate_formatted_value(actual, &citation.json_pointer, &citation.formatted)
    {
        dangling_refs.push(format!(
            "{}: invalid formatted value '{}' for {} ({reason})",
            citation.token, citation.formatted, citation.json_pointer
        ));
        return false;
    }

    check_citation_coverage(
        citation,
        root,
        formatted_marks_lower_bound,
        coverage_violations,
    );
    true
}

#[derive(Debug, Clone, Copy)]
struct SummaryCoverageContext {
    supports_alloc: bool,
    summary_lower_bound: bool,
}

fn extract_summary_coverage_context(root: &JsonValue) -> SummaryCoverageContext {
    let allocation_evidence = root
        .pointer("/summary/allocation_evidence")
        .and_then(JsonValue::as_str);
    let supports_alloc = match allocation_evidence {
        Some("partial_node_scope") => false,
        Some(_) => true,
        None => root
            .pointer("/summary/supports_allocation_conclusions")
            .and_then(JsonValue::as_bool)
            .unwrap_or(true),
    };
    let cov_ratio = root
        .pointer("/summary/coverage_ratio")
        .and_then(JsonValue::as_f64);
    let uncovered_seconds = root
        .pointer("/summary/uncovered_seconds")
        .and_then(JsonValue::as_f64);
    let summary_lower_bound = allocation_evidence == Some("lower_bound")
        || uncovered_seconds.is_some_and(|u| u > 0.0)
        || cov_ratio.is_some_and(|r| r < FULL_COVERAGE_RATIO);
    SummaryCoverageContext {
        supports_alloc,
        summary_lower_bound,
    }
}

fn check_citation_coverage(
    citation: &EvidenceCitation,
    root: &JsonValue,
    formatted_marks_lower_bound: bool,
    coverage_violations: &mut Vec<String>,
) {
    let ctx = extract_summary_coverage_context(root);
    if is_allocation_total_pointer(&citation.json_pointer) && !ctx.supports_alloc {
        coverage_violations.push(format!(
            "{}: allocation-wide {} cannot be claimed under partial_node_scope / unsupported allocation scope",
            citation.token, citation.json_pointer
        ));
    } else if is_allocation_total_pointer(&citation.json_pointer)
        && ctx.summary_lower_bound
        && !formatted_marks_lower_bound
    {
        coverage_violations.push(format!(
            "{}: partial-coverage {} must be marked as lower bound (≥)",
            citation.token, citation.json_pointer
        ));
    } else if let Some(target) = phase_total_target(&citation.json_pointer) {
        check_phase_total_coverage(
            citation,
            root,
            target,
            ctx,
            formatted_marks_lower_bound,
            coverage_violations,
        );
    }
}

fn check_phase_total_coverage(
    citation: &EvidenceCitation,
    root: &JsonValue,
    target: PhaseTotalTarget<'_>,
    ctx: SummaryCoverageContext,
    formatted_marks_lower_bound: bool,
    coverage_violations: &mut Vec<String>,
) {
    if formatted_marks_lower_bound {
        return;
    }
    match target {
        PhaseTotalTarget::PhaseRow(prefix) => {
            if let Some(phase) = root.pointer(prefix)
                && (ctx.summary_lower_bound
                    || !ctx.supports_alloc
                    || phase_row_is_lower_bound(phase))
            {
                coverage_violations.push(format!(
                    "{}: partial-coverage phase total {} must be marked as lower bound (≥)",
                    citation.token, citation.json_pointer
                ));
            }
        }
        PhaseTotalTarget::Conservation(report_prefix) => {
            if let Some(report) = root.pointer(report_prefix) {
                let any_phase_lower_bound = report
                    .get("phases")
                    .and_then(JsonValue::as_array)
                    .is_some_and(|rows| rows.iter().any(phase_row_is_lower_bound));
                let has_partial_residual = report
                    .pointer("/conservation/partial_coverage_residual_gpu_energy_wh")
                    .and_then(JsonValue::as_f64)
                    .is_some_and(|v| v > 0.0);
                if ctx.summary_lower_bound
                    || !ctx.supports_alloc
                    || any_phase_lower_bound
                    || has_partial_residual
                {
                    coverage_violations.push(format!(
                        "{}: partial-coverage phase conservation total {} must be marked as lower bound (≥)",
                        citation.token, citation.json_pointer
                    ));
                }
            }
        }
    }
}

fn strip_verified_placeholders(
    summary: &str,
    citations_by_token: &BTreeMap<&str, &EvidenceCitation>,
    valid_tokens: &BTreeSet<&str>,
    dangling_refs: &mut Vec<String>,
) -> String {
    let mut stripped = String::with_capacity(summary.len());
    let mut i = 0usize;
    while let Some(ch) = summary[i..].chars().next() {
        if summary[i..].starts_with("[ref:")
            && let Some(end_rel) = summary[i + 5..].find(']')
        {
            let tok = &summary[i + 5..i + 5 + end_rel];
            if !citations_by_token.contains_key(tok) {
                dangling_refs.push(format!("unresolved placeholder [ref:{tok}]"));
            } else if !valid_tokens.contains(tok) {
                dangling_refs.push(format!(
                    "placeholder [ref:{tok}] references an invalid citation"
                ));
            } else {
                stripped.push(' ');
            }
            i += 5 + end_rel + 1;
            continue;
        }
        stripped.push(ch);
        i += ch.len_utf8();
    }
    stripped
}

fn collect_unbound_numbers(stripped: &str) -> Vec<String> {
    let mut unbound_numbers = Vec::new();
    let mut cur = String::new();
    let flush = |buf: &mut String, out: &mut Vec<String>| {
        if !buf.is_empty() {
            let trimmed = buf
                .trim_end_matches(['.', ',', '-', '_', '\u{2212}'])
                .to_string();
            if trimmed.chars().any(char::is_numeric) {
                out.push(trimmed);
            }
            buf.clear();
        }
    };

    for ch in stripped.chars() {
        if ch.is_numeric()
            || (!cur.is_empty() && matches!(ch, '.' | ',' | '%' | '-' | '_' | '\u{2212}'))
        {
            cur.push(ch);
        } else {
            flush(&mut cur, &mut unbound_numbers);
        }
    }
    flush(&mut cur, &mut unbound_numbers);
    unbound_numbers
}

fn is_allocation_total_pointer(pointer: &str) -> bool {
    matches!(
        pointer,
        "/summary/gpu_energy_wh" | "/summary/gpu_energy_joules" | "/summary/idle_gpu_seconds"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PhaseTotalTarget<'a> {
    PhaseRow(&'a str),
    Conservation(&'a str),
}

fn phase_row_is_lower_bound(phase: &JsonValue) -> bool {
    phase["degraded_coverage"] == true
        || phase["unobserved"] == true
        || phase["uncovered_seconds"].as_f64().is_some_and(|s| s > 0.0)
        || phase["coverage_ratio"]
            .as_f64()
            .is_none_or(|r| r < FULL_COVERAGE_RATIO)
}

fn phase_total_target(pointer: &str) -> Option<PhaseTotalTarget<'_>> {
    let (base_len, rel) = if let Some(after_ps) = pointer.strip_prefix("/phase_summaries/") {
        let (run_idx, _) = after_ps.split_once('/')?;
        if run_idx.is_empty() || !run_idx.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let prefix_len = "/phase_summaries/".len() + run_idx.len();
        (prefix_len, &pointer[prefix_len..])
    } else {
        (0, pointer)
    };

    if let Some(rest) = rel.strip_prefix("/phases/phases/") {
        let (idx, field) = rest.split_once('/')?;
        if idx.is_empty() || !idx.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        if matches!(
            field,
            "gpu_energy_wh"
                | "gpu_energy_joules"
                | "idle_gpu_seconds"
                | "declared_idle_gpu_seconds"
                | "undeclared_idle_gpu_seconds"
        ) {
            let end = base_len + "/phases/phases/".len() + idx.len();
            return Some(PhaseTotalTarget::PhaseRow(&pointer[..end]));
        }
    }

    if let Some(field) = rel.strip_prefix("/phases/conservation/")
        && matches!(
            field,
            "gpu_energy_wh_total"
                | "main_track_gpu_energy_wh"
                | "idle_gpu_seconds_total"
                | "main_track_idle_gpu_seconds"
                | "declared_idle_gpu_seconds_total"
                | "undeclared_idle_gpu_seconds_total"
        )
    {
        let end = base_len + "/phases".len();
        return Some(PhaseTotalTarget::Conservation(&pointer[..end]));
    }

    None
}

fn is_ratio_pointer(pointer: &str) -> bool {
    let leaf = pointer.rsplit('/').next().unwrap_or("");
    leaf.ends_with("_ratio")
        || leaf == "ratio"
        || leaf.ends_with("_fraction")
        || leaf.ends_with("_rate")
        || leaf.ends_with("_accuracy")
}

#[derive(Debug, Clone)]
struct FormattedNumber {
    raw_digits: String,
    value: f64,
    mantissa: Option<f64>,
    decimals: usize,
    exponent: Option<i32>,
    has_percent: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumericStart {
    Signed,
    Unsigned,
}

fn starts_number_at(chars: &[char], idx: usize) -> bool {
    idx < chars.len()
        && (chars[idx].is_ascii_digit()
            || (chars[idx] == '.' && idx + 1 < chars.len() && chars[idx + 1].is_ascii_digit()))
}

fn classify_numeric_start(chars: &[char], idx: usize) -> Option<NumericStart> {
    let is_unicode_minus_start = chars[idx] == '\u{2212}' && starts_number_at(chars, idx + 1);
    let is_ascii_signed_start = matches!(chars[idx], '-' | '+')
        && starts_number_at(chars, idx + 1)
        && (idx == 0
            || (!chars[idx - 1].is_ascii_alphanumeric()
                && chars[idx - 1] != '.'
                && chars[idx - 1] != '_'));
    if is_unicode_minus_start || is_ascii_signed_start {
        return Some(NumericStart::Signed);
    }
    if starts_number_at(chars, idx) {
        return Some(NumericStart::Unsigned);
    }
    None
}

fn parse_integer_and_fraction(
    chars: &[char],
    start: usize,
    raw_digits: &mut String,
) -> (usize, usize) {
    let len = chars.len();
    let mut i = start;
    while i < len {
        if chars[i].is_ascii_digit() {
            raw_digits.push(chars[i]);
            i += 1;
        } else if chars[i] == ','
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
        raw_digits.push('.');
        i += 1;
        while i < len && chars[i].is_ascii_digit() {
            raw_digits.push(chars[i]);
            decimals += 1;
            i += 1;
        }
    }
    (i, decimals)
}

fn parse_scientific_exponent(
    chars: &[char],
    idx: usize,
    raw_digits: &mut String,
) -> Result<(usize, Option<f64>, Option<i32>), FormatError> {
    let len = chars.len();
    if idx >= len || !matches!(chars[idx], 'e' | 'E') {
        return Ok((idx, None, None));
    }
    let mut j = idx + 1;
    let mut exp_str = String::new();
    if j < len && matches!(chars[j], '+' | '-' | '\u{2212}') {
        exp_str.push(if chars[j] == '\u{2212}' {
            '-'
        } else {
            chars[j]
        });
        j += 1;
    }
    let exp_digit_start = j;
    while j < len && chars[j].is_ascii_digit() {
        exp_str.push(chars[j]);
        j += 1;
    }
    if j == exp_digit_start {
        return Ok((idx, None, None));
    }

    let parsed_mantissa = raw_digits
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())
        .ok_or_else(|| FormatError::InvalidMantissa(raw_digits.clone()))?;
    let exp_val = exp_str
        .parse::<i32>()
        .map_err(|_| FormatError::ExponentOutOfRange {
            mantissa: raw_digits.clone(),
            exponent: exp_str.clone(),
        })?;
    raw_digits.push('e');
    raw_digits.push_str(&exp_str);
    Ok((j, Some(parsed_mantissa), Some(exp_val)))
}

fn extract_formatted_numbers(s: &str) -> Result<Vec<FormattedNumber>, FormatError> {
    let chars: Vec<char> = s.chars().collect();
    let len = chars.len();
    let mut out = Vec::new();
    let mut i = 0usize;

    while i < len {
        let Some(start_kind) = classify_numeric_start(&chars, i) else {
            i += 1;
            continue;
        };

        let mut raw_digits = String::new();
        if start_kind == NumericStart::Signed {
            raw_digits.push(if chars[i] == '\u{2212}' {
                '-'
            } else {
                chars[i]
            });
            i += 1;
        }

        let (next_i, decimals) = parse_integer_and_fraction(&chars, i, &mut raw_digits);
        let (next_i, mantissa, exponent) =
            parse_scientific_exponent(&chars, next_i, &mut raw_digits)?;
        i = next_i;

        let has_percent = i < len && chars[i] == '%';
        let value = raw_digits
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .ok_or_else(|| FormatError::NonFiniteNumber(raw_digits.clone()))?;
        out.push(FormattedNumber {
            raw_digits,
            value,
            mantissa,
            decimals,
            exponent,
            has_percent,
        });
    }

    Ok(out)
}

fn formatted_mentions_percent(formatted: &str) -> bool {
    let lower = formatted.to_ascii_lowercase();
    formatted.contains('%') || lower.contains("percent") || lower.contains("pct")
}

fn scientific_ulp(tok: &FormattedNumber) -> Option<f64> {
    let exp = tok.exponent?;
    let mantissa = tok.mantissa?;
    if !mantissa.is_finite() {
        return None;
    }
    let abs_m = mantissa.abs();
    if !(1.0..10.0).contains(&abs_m) {
        return None;
    }
    let dec = i32::try_from(tok.decimals).ok()?;
    let ulp_exp = exp.checked_sub(dec)?;
    let ulp = 10_f64.powi(ulp_exp);
    ulp.is_finite().then_some(ulp)
}

fn token_matches_target(
    tok: &FormattedNumber,
    target: f64,
    exact_int: Option<i128>,
    allow_floor_pct: bool,
) -> bool {
    if let Some(exact) = exact_int {
        if tok.exponent.is_some() {
            if scientific_ulp(tok).is_none() {
                return false;
            }
            return float_equals_exact_int(tok.value, exact);
        }
        if tok.decimals == 0 {
            return tok.raw_digits.parse::<i128>().ok() == Some(exact);
        }
        return float_equals_exact_int(tok.value, exact);
    }

    let unit = if tok.exponent.is_some() {
        if tok.mantissa == Some(0.0) && target != 0.0 {
            return false;
        }
        let Some(ulp) = scientific_ulp(tok) else {
            return false;
        };
        ulp
    } else {
        let Ok(dec) = i32::try_from(tok.decimals.min(MAX_DECIMAL_PLACES)) else {
            return false;
        };
        10_f64.powi(-dec)
    };
    let eps = FLOAT_ABS_TOL.max(target.abs() * ROUNDING_REL_EPS);
    if (tok.value - target).abs() <= HALF_ULP_FACTOR * unit + eps {
        return true;
    }
    allow_floor_pct && tok.value <= target + eps && (target - tok.value) < unit
}

fn collect_allowed_numbers_from_json(
    value: &JsonValue,
    out_nums: &mut Vec<f64>,
) -> Result<(), FormatError> {
    match value {
        JsonValue::Number(n) => {
            if let Some(f) = n.as_f64() {
                out_nums.push(f);
            }
        }
        JsonValue::String(s) => {
            for tok in extract_formatted_numbers(s)? {
                out_nums.push(tok.value);
            }
        }
        JsonValue::Array(_) | JsonValue::Object(_) | JsonValue::Null | JsonValue::Bool(_) => {}
    }
    Ok(())
}

fn validate_formatted_value(
    actual: &JsonValue,
    pointer: &str,
    formatted: &str,
) -> Result<(), FormatError> {
    if formatted.trim().is_empty() {
        return Err(FormatError::EmptyDisplay);
    }
    if actual.is_object() || actual.is_array() {
        return Err(FormatError::CompositeCitation);
    }
    if let Some(ch) = formatted
        .chars()
        .find(|c| c.is_numeric() && !c.is_ascii_digit())
    {
        return Err(FormatError::NonAsciiNumeric(ch));
    }
    let tokens = extract_formatted_numbers(formatted)?;

    if let Some(actual_f64) = actual.as_f64() {
        if tokens.is_empty() {
            return Err(FormatError::MissingNumericValue);
        }
        if tokens.len() > 1 {
            return Err(FormatError::ExtraNumbers(tokens.len()));
        }
        let tok = &tokens[0];
        let ratio = is_ratio_pointer(pointer);
        let pct_display = tok.has_percent || (ratio && formatted_mentions_percent(formatted));
        let matched = if ratio && pct_display {
            !(actual_f64 < FULL_COVERAGE_RATIO && tok.value >= 100.0)
                && token_matches_target(tok, actual_f64 * 100.0, None, true)
        } else if ratio && !pct_display && actual_f64 < FULL_COVERAGE_RATIO && tok.value >= 1.0 {
            false
        } else {
            token_matches_target(tok, actual_f64, json_int_as_i128(actual), pct_display)
        };
        if !matched {
            return Err(FormatError::NumberMismatch {
                raw: tok.raw_digits.clone(),
                actual: actual.to_string(),
            });
        }
        return Ok(());
    }

    if let Some(actual_bool) = actual.as_bool() {
        if !tokens.is_empty() {
            return Err(FormatError::BooleanContainsNumbers);
        }
        let lower = formatted.trim().to_ascii_lowercase();
        let contradicts = if actual_bool {
            matches!(lower.as_str(), "false" | "no")
        } else {
            matches!(lower.as_str(), "true" | "yes")
        };
        if contradicts {
            return Err(FormatError::BooleanContradiction {
                formatted: formatted.to_string(),
                actual: actual_bool,
            });
        }
        return Ok(());
    }

    // String scalar: every numeric token appearing in `formatted` must appear
    // in `actual` (preventing fabricated numbers smuggled via string citations).
    if !tokens.is_empty() {
        let mut allowed = Vec::new();
        collect_allowed_numbers_from_json(actual, &mut allowed)?;
        for tok in &tokens {
            let found = allowed
                .iter()
                .any(|&a| token_matches_target(tok, a, None, false));
            if !found {
                return Err(FormatError::UnsupportedStringNumber {
                    raw: tok.raw_digits.clone(),
                    actual: actual.to_string(),
                });
            }
        }
    }
    Ok(())
}

fn json_int_as_i128(v: &JsonValue) -> Option<i128> {
    if let Some(i) = v.as_i64() {
        Some(i128::from(i))
    } else {
        v.as_u64().map(i128::from)
    }
}

fn float_equals_exact_int(f: f64, i: i128) -> bool {
    f.is_finite() && f.fract() == 0.0 && f.abs() <= MAX_EXACT_F64_INT && (f as i128) == i
}

fn json_values_match(actual: &JsonValue, cited: &JsonValue) -> bool {
    match (json_int_as_i128(actual), json_int_as_i128(cited)) {
        (Some(a), Some(b)) => a == b,
        (Some(a), None) => cited.as_f64().is_some_and(|b| float_equals_exact_int(b, a)),
        (None, Some(b)) => actual
            .as_f64()
            .is_some_and(|a| float_equals_exact_int(a, b)),
        (None, None) => match (actual.as_f64(), cited.as_f64()) {
            (Some(a), Some(b)) => {
                let tol = FLOAT_ABS_TOL.max(a.abs().max(b.abs()) * FLOAT_REL_TOL);
                (a - b).abs() <= tol
            }
            _ => actual == cited,
        },
    }
}

#[cfg(test)]
#[path = "numbers_by_ref_tests.rs"]
mod tests;
