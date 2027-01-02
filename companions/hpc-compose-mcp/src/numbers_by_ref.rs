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

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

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

/// Deterministically verifies `candidate` strictly against `tool_results`
/// (`call_id -> canonical JSON output`).
#[must_use]
pub(crate) fn verify_numbers_by_reference(
    candidate: &CandidateExplanation,
    tool_results: &BTreeMap<String, JsonValue>,
) -> VerificationOutcome {
    let mut unbound_numbers = Vec::new();
    let mut dangling_refs = Vec::new();
    let mut coverage_violations = Vec::new();

    let mut citations_by_token: BTreeMap<&str, &EvidenceCitation> = BTreeMap::new();
    let mut duplicate_tokens: BTreeSet<&str> = BTreeSet::new();
    for c in &candidate.citations {
        if c.token.trim().is_empty() {
            dangling_refs.push("citation token must not be empty".to_string());
            continue;
        }
        if citations_by_token.insert(c.token.as_str(), c).is_some() {
            duplicate_tokens.insert(c.token.as_str());
            dangling_refs.push(format!("duplicate citation token '{}'", c.token));
        }
    }
    let mut valid_tokens = BTreeSet::new();

    for c in &candidate.citations {
        if c.token.trim().is_empty() || duplicate_tokens.contains(c.token.as_str()) {
            continue;
        }
        let Some(root) = tool_results.get(&c.call_id) else {
            dangling_refs.push(format!("{}: unknown call_id '{}'", c.token, c.call_id));
            continue;
        };
        if !c.json_pointer.starts_with('/') {
            dangling_refs.push(format!(
                "{}: invalid JSON pointer '{}'",
                c.token, c.json_pointer
            ));
            continue;
        }
        let Some(actual) = root.pointer(&c.json_pointer) else {
            dangling_refs.push(format!(
                "{}: missing pointer {} in {}",
                c.token, c.json_pointer, c.call_id
            ));
            continue;
        };
        if actual.is_object() || actual.is_array() {
            dangling_refs.push(format!(
                "{}: pointer {} in {} must reference a scalar leaf (number, string, bool, or null), not an object or array",
                c.token, c.json_pointer, c.call_id
            ));
            continue;
        }
        if !json_values_match(actual, &c.resolved_value) {
            dangling_refs.push(format!(
                "{}: value mismatch at {} in {} (actual={}, cited={})",
                c.token, c.json_pointer, c.call_id, actual, c.resolved_value
            ));
            continue;
        }

        let formatted_marks_lower_bound =
            c.formatted.contains('≥') || c.formatted.to_ascii_lowercase().contains("lower bound");
        if c.marked_lower_bound && !formatted_marks_lower_bound {
            coverage_violations.push(format!(
                "{}: marked_lower_bound=true requires '≥' or 'lower bound' in formatted text '{}'",
                c.token, c.formatted
            ));
        }

        // Null propagation guardrail: nulls must render as "not observed" / "—", never "0".
        if actual.is_null() {
            let fmt_l = c.formatted.trim().to_ascii_lowercase();
            if fmt_l != "not observed" && fmt_l != "—" && fmt_l != "-" {
                coverage_violations.push(format!(
                    "{}: null value at {} must propagate as 'not observed' or '—', got '{}'",
                    c.token, c.json_pointer, c.formatted
                ));
            }
        } else if let Err(reason) = validate_formatted_value(actual, &c.json_pointer, &c.formatted)
        {
            dangling_refs.push(format!(
                "{}: invalid formatted value '{}' for {} ({reason})",
                c.token, c.formatted, c.json_pointer
            ));
            continue;
        }

        // Partial-coverage / partial-node guardrail using real `/summary/allocation_evidence`
        // (falling back to legacy `supports_allocation_conclusions` only when absent).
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
            || cov_ratio.is_some_and(|r| r < 1.0);

        if !actual.is_null() {
            if is_allocation_total_pointer(&c.json_pointer) && !supports_alloc {
                coverage_violations.push(format!(
                    "{}: allocation-wide {} cannot be claimed under partial_node_scope / unsupported allocation scope",
                    c.token, c.json_pointer
                ));
            } else if is_allocation_total_pointer(&c.json_pointer)
                && summary_lower_bound
                && !formatted_marks_lower_bound
            {
                coverage_violations.push(format!(
                    "{}: partial-coverage {} must be marked as lower bound (≥)",
                    c.token, c.json_pointer
                ));
            } else if let Some(target) = phase_total_target(&c.json_pointer) {
                match target {
                    PhaseTotalTarget::PhaseRow(prefix) => {
                        if let Some(phase) = root.pointer(prefix) {
                            let phase_lower_bound = summary_lower_bound
                                || !supports_alloc
                                || phase_row_is_lower_bound(phase);
                            if phase_lower_bound && !formatted_marks_lower_bound {
                                coverage_violations.push(format!(
                                    "{}: partial-coverage phase total {} must be marked as lower bound (≥)",
                                    c.token, c.json_pointer
                                ));
                            }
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
                            let conservation_lower_bound = summary_lower_bound
                                || !supports_alloc
                                || any_phase_lower_bound
                                || has_partial_residual;
                            if conservation_lower_bound && !formatted_marks_lower_bound {
                                coverage_violations.push(format!(
                                    "{}: partial-coverage phase conservation total {} must be marked as lower bound (≥)",
                                    c.token, c.json_pointer
                                ));
                            }
                        }
                    }
                }
            }
        }

        valid_tokens.insert(c.token.as_str());
    }

    // Strip verified `[ref:<token>]` placeholders before scanning free prose for digits.
    let mut stripped = String::with_capacity(candidate.summary.len());
    let mut i = 0usize;
    let s = candidate.summary.as_str();
    while let Some(ch) = s[i..].chars().next() {
        if s[i..].starts_with("[ref:")
            && let Some(end_rel) = s[i + 5..].find(']')
        {
            let tok = &s[i + 5..i + 5 + end_rel];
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

    VerificationOutcome {
        valid: unbound_numbers.is_empty()
            && dangling_refs.is_empty()
            && coverage_violations.is_empty(),
        unbound_numbers,
        dangling_refs,
        coverage_violations,
    }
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
        || phase["coverage_ratio"].as_f64().is_none_or(|r| r < 1.0)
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

fn extract_formatted_numbers(s: &str) -> std::result::Result<Vec<FormattedNumber>, String> {
    let chars: Vec<char> = s.chars().collect();
    let len = chars.len();
    let mut out = Vec::new();
    let mut i = 0usize;

    let starts_number_at = |idx: usize| -> bool {
        idx < len
            && (chars[idx].is_ascii_digit()
                || (chars[idx] == '.' && idx + 1 < len && chars[idx + 1].is_ascii_digit()))
    };

    while i < len {
        let is_unicode_minus_start = chars[i] == '\u{2212}' && starts_number_at(i + 1);
        let is_ascii_signed_start = matches!(chars[i], '-' | '+')
            && starts_number_at(i + 1)
            && (i == 0
                || (!chars[i - 1].is_ascii_alphanumeric()
                    && chars[i - 1] != '.'
                    && chars[i - 1] != '_'));
        let is_signed_start = is_unicode_minus_start || is_ascii_signed_start;
        let is_leading_dot_start = chars[i] == '.' && i + 1 < len && chars[i + 1].is_ascii_digit();

        if !chars[i].is_ascii_digit() && !is_signed_start && !is_leading_dot_start {
            i += 1;
            continue;
        }

        let mut raw_digits = String::new();
        if is_signed_start {
            raw_digits.push(if chars[i] == '\u{2212}' {
                '-'
            } else {
                chars[i]
            });
            i += 1;
        }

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

        let mut mantissa = None;
        let mut exponent = None;
        if i < len && matches!(chars[i], 'e' | 'E') {
            let mut j = i + 1;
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
            if j > exp_digit_start {
                let parsed_mantissa = raw_digits
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .ok_or_else(|| {
                        format!("non-finite or invalid numeric mantissa '{raw_digits}'")
                    })?;
                let exp_val = exp_str.parse::<i32>().map_err(|_| {
                    format!(
                        "exponent '{exp_str}' out of supported range in '{raw_digits}e{exp_str}'"
                    )
                })?;
                mantissa = Some(parsed_mantissa);
                raw_digits.push('e');
                raw_digits.push_str(&exp_str);
                exponent = Some(exp_val);
                i = j;
            }
        }

        let has_percent = i < len && chars[i] == '%';
        let value = raw_digits
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .ok_or_else(|| format!("non-finite or invalid numeric token '{raw_digits}'"))?;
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
        let Ok(dec) = i32::try_from(tok.decimals.min(300)) else {
            return false;
        };
        10_f64.powi(-dec)
    };
    let eps = 1e-6_f64.max(target.abs() * 1e-9);
    if (tok.value - target).abs() <= 0.5 * unit + eps {
        return true;
    }
    allow_floor_pct && tok.value <= target + eps && (target - tok.value) < unit
}

fn collect_allowed_numbers_from_json(
    value: &JsonValue,
    out_nums: &mut Vec<f64>,
) -> std::result::Result<(), String> {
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
) -> std::result::Result<(), String> {
    if formatted.trim().is_empty() {
        return Err("formatted display text must not be empty".to_string());
    }
    if actual.is_object() || actual.is_array() {
        return Err(
            "composite object/array citations are not allowed; cite a scalar leaf".to_string(),
        );
    }
    if let Some(ch) = formatted
        .chars()
        .find(|c| c.is_numeric() && !c.is_ascii_digit())
    {
        return Err(format!(
            "formatted display text contains non-ASCII numeric character '{ch}'"
        ));
    }
    let tokens = extract_formatted_numbers(formatted)?;

    if let Some(actual_f64) = actual.as_f64() {
        if tokens.is_empty() {
            return Err("numeric citation formatted text contains no numeric value".to_string());
        }
        if tokens.len() > 1 {
            return Err(format!(
                "numeric citation formatted text contains extra numbers ({} tokens)",
                tokens.len()
            ));
        }
        let tok = &tokens[0];
        let ratio = is_ratio_pointer(pointer);
        let pct_display = tok.has_percent || (ratio && formatted_mentions_percent(formatted));
        let matched = if ratio && pct_display {
            !(actual_f64 < 1.0 && tok.value >= 100.0)
                && token_matches_target(tok, actual_f64 * 100.0, None, true)
        } else if ratio && !pct_display && actual_f64 < 1.0 && tok.value >= 1.0 {
            false
        } else {
            token_matches_target(tok, actual_f64, json_int_as_i128(actual), pct_display)
        };
        if !matched {
            return Err(format!(
                "formatted number '{}' does not match actual value {}",
                tok.raw_digits, actual
            ));
        }
        return Ok(());
    }

    if let Some(actual_bool) = actual.as_bool() {
        if !tokens.is_empty() {
            return Err("boolean citation formatted text must not contain numbers".to_string());
        }
        let lower = formatted.trim().to_ascii_lowercase();
        let contradicts = if actual_bool {
            matches!(lower.as_str(), "false" | "no")
        } else {
            matches!(lower.as_str(), "true" | "yes")
        };
        if contradicts {
            return Err(format!(
                "formatted boolean '{}' contradicts actual value {}",
                formatted, actual_bool
            ));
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
                return Err(format!(
                    "formatted number '{}' is not supported by actual value {}",
                    tok.raw_digits, actual
                ));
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
    f.is_finite() && f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0 && (f as i128) == i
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
                let tol = 1e-6_f64.max(a.abs().max(b.abs()) * 1e-5);
                (a - b).abs() <= tol
            }
            _ => actual == cited,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_bare_numbers_wrong_pointers_and_unqualified_partial_coverage() {
        let mut results = BTreeMap::new();
        results.insert(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "gpu_energy_wh": 42.5,
                    "coverage_ratio": 0.72,
                    "allocation_evidence": "lower_bound",
                    "idle_gpu_seconds": null
                }
            }),
        );

        let ok = CandidateExplanation {
            summary: "Partial lower-bound GPU energy was [ref:e] while idle was [ref:i]."
                .to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![
                EvidenceCitation {
                    token: "e".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: "/summary/gpu_energy_wh".to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(42.5),
                    formatted: "≥42.5 Wh".to_string(),
                    marked_lower_bound: true,
                },
                EvidenceCitation {
                    token: "i".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: "/summary/idle_gpu_seconds".to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: JsonValue::Null,
                    formatted: "not observed".to_string(),
                    marked_lower_bound: false,
                },
            ],
        };
        assert!(verify_numbers_by_reference(&ok, &results).valid);

        let forged = CandidateExplanation {
            summary: "Energy was 0.01 Wh (forged).".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: Vec::new(),
        };
        let f_res = verify_numbers_by_reference(&forged, &results);
        assert!(!f_res.valid);
        assert_eq!(f_res.unbound_numbers, vec!["0.01"]);

        let unqualified = CandidateExplanation {
            summary: "Energy was [ref:e].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "e".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(42.5),
                formatted: "42.5 Wh".to_string(),
                marked_lower_bound: false,
            }],
        };
        let u_res = verify_numbers_by_reference(&unqualified, &results);
        assert!(!u_res.valid);
        assert!(!u_res.coverage_violations.is_empty());
    }

    #[test]
    fn rejects_fabricated_formatted_text_marked_lower_bound_spoof_and_duplicate_tokens() {
        let mut results = BTreeMap::new();
        results.insert(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "gpu_energy_wh": 42.5,
                    "gpu_energy_joules": 153000.0,
                    "idle_gpu_seconds": 12.0,
                    "coverage_ratio": 0.68,
                    "allocation_evidence": "lower_bound",
                    "wall_seconds": 1000000
                },
                "phases": {
                    "phases": [
                        {
                            "name": "train",
                            "gpu_energy_wh": 30.0,
                            "gpu_energy_joules": 108000.0,
                            "coverage_ratio": 0.70,
                            "degraded_coverage": true
                        }
                    ]
                }
            }),
        );

        // Fabricated number inside `formatted` while `resolved_value` matches actual.
        let fabricated_fmt = CandidateExplanation {
            summary: "Energy was [ref:e].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "e".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(42.5),
                formatted: "≥0.01 Wh".to_string(),
                marked_lower_bound: true,
            }],
        };
        let res = verify_numbers_by_reference(&fabricated_fmt, &results);
        assert!(!res.valid);
        assert!(!res.dangling_refs.is_empty());

        // Extra fabricated number appended to `formatted`.
        let extra_num = CandidateExplanation {
            summary: "Energy was [ref:e].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "e".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(42.5),
                formatted: "≥42.5 Wh (saved 50%)".to_string(),
                marked_lower_bound: true,
            }],
        };
        assert!(!verify_numbers_by_reference(&extra_num, &results).valid);

        // `marked_lower_bound: true` without `≥` or "lower bound" in `formatted`.
        let spoofed_lb = CandidateExplanation {
            summary: "Energy was [ref:e].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "e".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/gpu_energy_wh".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(42.5),
                formatted: "42.5 Wh".to_string(),
                marked_lower_bound: true,
            }],
        };
        let lb_res = verify_numbers_by_reference(&spoofed_lb, &results);
        assert!(!lb_res.valid);
        assert!(!lb_res.coverage_violations.is_empty());

        // Exact integer equality: 1000000 != 1000001 (must NOT pass 1e-5 float tolerance).
        let int_mismatch = CandidateExplanation {
            summary: "Wall was [ref:w].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "w".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/wall_seconds".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(1000001),
                formatted: "1000001 s".to_string(),
                marked_lower_bound: false,
            }],
        };
        let int_res = verify_numbers_by_reference(&int_mismatch, &results);
        assert!(!int_res.valid);
        assert!(
            int_res
                .dangling_refs
                .iter()
                .any(|m| m.contains("references an invalid citation"))
        );

        // Duplicate citation tokens rejected.
        let dup_tok = CandidateExplanation {
            summary: "Wall was [ref:w].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![
                EvidenceCitation {
                    token: "w".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: "/summary/wall_seconds".to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(1000000),
                    formatted: "1000000 s".to_string(),
                    marked_lower_bound: false,
                },
                EvidenceCitation {
                    token: "w".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: "/summary/wall_seconds".to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(1000000),
                    formatted: "1000000 s".to_string(),
                    marked_lower_bound: false,
                },
            ],
        };
        let dup_res = verify_numbers_by_reference(&dup_tok, &results);
        assert!(!dup_res.valid);
        assert!(
            dup_res
                .dangling_refs
                .iter()
                .any(|m| m.contains("duplicate citation token"))
        );

        // Lower-bound enforcement across gpu_energy_joules, idle_gpu_seconds, and per-phase energy.
        for (ptr, val, fmt) in [
            (
                "/summary/gpu_energy_joules",
                serde_json::json!(153000.0),
                "153000 J",
            ),
            (
                "/summary/idle_gpu_seconds",
                serde_json::json!(12.0),
                "12.0 s",
            ),
            (
                "/phases/phases/0/gpu_energy_wh",
                serde_json::json!(30.0),
                "30.0 Wh",
            ),
            (
                "/phases/phases/0/gpu_energy_joules",
                serde_json::json!(108000.0),
                "108000 J",
            ),
        ] {
            let unqual = CandidateExplanation {
                summary: "Observed [ref:x].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "x".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: val.clone(),
                    formatted: fmt.to_string(),
                    marked_lower_bound: false,
                }],
            };
            let res = verify_numbers_by_reference(&unqual, &results);
            assert!(
                !res.valid && !res.coverage_violations.is_empty(),
                "expected lower-bound coverage violation for {ptr}"
            );

            let qual = CandidateExplanation {
                summary: "Observed [ref:x].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "x".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: val,
                    formatted: format!("≥{fmt}"),
                    marked_lower_bound: true,
                }],
            };
            let qres = verify_numbers_by_reference(&qual, &results);
            assert!(
                qres.valid,
                "expected qualified lower bound to pass for {ptr}: {qres:#?}"
            );
        }
    }

    #[test]
    fn partial_node_scope_blocks_all_allocation_totals_and_supports_legacy_fallback() {
        let mut partial = BTreeMap::new();
        partial.insert(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "allocation_evidence": "partial_node_scope",
                    "gpu_energy_wh": 42.5,
                    "gpu_energy_joules": 153000.0,
                    "idle_gpu_seconds": 10.0
                }
            }),
        );
        for (ptr, val, fmt) in [
            (
                "/summary/gpu_energy_wh",
                serde_json::json!(42.5),
                "≥42.5 Wh",
            ),
            (
                "/summary/gpu_energy_joules",
                serde_json::json!(153000.0),
                "≥153000 J",
            ),
            (
                "/summary/idle_gpu_seconds",
                serde_json::json!(10.0),
                "≥10.0 s",
            ),
        ] {
            let claim = CandidateExplanation {
                summary: "Total was [ref:t].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "t".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: val,
                    formatted: fmt.to_string(),
                    marked_lower_bound: true,
                }],
            };
            let res = verify_numbers_by_reference(&claim, &partial);
            assert!(
                !res.valid && !res.coverage_violations.is_empty(),
                "expected partial_node_scope rejection for {ptr}: {res:?}"
            );
        }

        // Legacy fallback when `allocation_evidence` is absent.
        let mut legacy = BTreeMap::new();
        legacy.insert(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "supports_allocation_conclusions": false,
                    "gpu_energy_wh": 42.5,
                    "idle_gpu_seconds": 10.0
                }
            }),
        );
        for (ptr, val, fmt) in [
            (
                "/summary/gpu_energy_wh",
                serde_json::json!(42.5),
                "≥42.5 Wh",
            ),
            (
                "/summary/idle_gpu_seconds",
                serde_json::json!(10.0),
                "≥10.0 s",
            ),
        ] {
            let claim = CandidateExplanation {
                summary: "Total was [ref:t].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "t".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: val,
                    formatted: fmt.to_string(),
                    marked_lower_bound: true,
                }],
            };
            let lres = verify_numbers_by_reference(&claim, &legacy);
            assert!(!lres.valid && !lres.coverage_violations.is_empty());
        }
    }

    #[test]
    fn citation_display_matches_core_conformance_cases() {
        let cases: JsonValue =
            serde_json::from_str(include_str!("../tests/fixtures/annotation_display.json"))
                .unwrap();
        for suite in [&cases, &cases["partial_node_scope"]] {
            let results = BTreeMap::from([("c1".to_string(), suite["facts"].clone())]);
            for case in suite["cases"].as_array().unwrap() {
                let pointer = case["pointer"].as_str().unwrap();
                let display = case["display"].as_str().unwrap();
                let candidate = CandidateExplanation {
                    summary: "Observed [ref:total].".to_string(),
                    provenance: ProvenanceClass::Inferred,
                    citations: vec![EvidenceCitation {
                        token: "total".to_string(),
                        call_id: "c1".to_string(),
                        json_pointer: pointer.to_string(),
                        provenance: ProvenanceClass::Measured,
                        resolved_value: results["c1"].pointer(pointer).unwrap().clone(),
                        formatted: display.to_string(),
                        marked_lower_bound: display.contains('≥'),
                    }],
                };
                let result = verify_numbers_by_reference(&candidate, &results);
                assert_eq!(
                    result.valid,
                    case["valid"].as_bool().unwrap(),
                    "{case}: {result:?}"
                );
            }
        }
    }

    #[test]
    fn ratio_and_percentage_pointers_validate_scaling_and_string_smuggling() {
        let mut results = BTreeMap::new();
        results.insert(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "coverage_ratio": 0.68,
                    "gpu_util_pct": { "mean": 84.5 },
                    "status_label": "COMPLETED"
                }
            }),
        );

        let valid_ratio = CandidateExplanation {
            summary: "Coverage [ref:cov] and mean GPU util [ref:gpu].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![
                EvidenceCitation {
                    token: "cov".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: "/summary/coverage_ratio".to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(0.68),
                    formatted: "68.0%".to_string(),
                    marked_lower_bound: false,
                },
                EvidenceCitation {
                    token: "gpu".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: "/summary/gpu_util_pct/mean".to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(84.5),
                    formatted: "84.5%".to_string(),
                    marked_lower_bound: false,
                },
            ],
        };
        assert!(verify_numbers_by_reference(&valid_ratio, &results).valid);

        let bad_ratio = CandidateExplanation {
            summary: "Coverage [ref:cov].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "cov".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/coverage_ratio".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(0.68),
                formatted: "0.68%".to_string(),
                marked_lower_bound: false,
            }],
        };
        assert!(!verify_numbers_by_reference(&bad_ratio, &results).valid);

        let smuggled_in_string = CandidateExplanation {
            summary: "Status [ref:st].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "st".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/status_label".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!("COMPLETED"),
                formatted: "COMPLETED (0.01 Wh)".to_string(),
                marked_lower_bound: false,
            }],
        };
        assert!(!verify_numbers_by_reference(&smuggled_in_string, &results).valid);
    }

    #[test]
    fn rejects_scientific_notation_tolerance_blowup_overflow_and_exact_int_forgery() {
        let results = BTreeMap::from([(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "gpu_energy_wh": 42.5,
                    "zero_metric": 0.0,
                    "wall_seconds": 1000001,
                    "exact_joules": 153000,
                    "coverage_ratio": 1.0,
                    "allocation_evidence": "complete"
                }
            }),
        )]);

        for (ptr, val, bad_fmt) in [
            (
                "/summary/gpu_energy_wh",
                serde_json::json!(42.5),
                "0e309 Wh",
            ),
            ("/summary/gpu_energy_wh", serde_json::json!(42.5), "0e2 Wh"),
            (
                "/summary/gpu_energy_wh",
                serde_json::json!(42.5),
                "0.0e-2147483648 Wh",
            ),
            (
                "/summary/gpu_energy_wh",
                serde_json::json!(42.5),
                "1.0e-2147483648 Wh",
            ),
            (
                "/summary/zero_metric",
                serde_json::json!(0.0),
                "0.0e-2147483648 Wh",
            ),
            ("/summary/zero_metric", serde_json::json!(0.0), "0e309 Wh"),
            ("/summary/zero_metric", serde_json::json!(0.0), "0e2 Wh"),
            ("/summary/wall_seconds", serde_json::json!(1000001), "1e6 s"),
            (
                "/summary/wall_seconds",
                serde_json::json!(1000001),
                "1.0e6 s",
            ),
        ] {
            let cand = CandidateExplanation {
                summary: "Observed [ref:v].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "v".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: val,
                    formatted: bad_fmt.to_string(),
                    marked_lower_bound: false,
                }],
            };
            let outcome = verify_numbers_by_reference(&cand, &results);
            assert!(
                !outcome.valid,
                "expected scientific forgery {bad_fmt:?} for {ptr} to fail: {outcome:?}"
            );
        }

        // Valid normalized scientific notation matching exact integer passes.
        let exact_sci = CandidateExplanation {
            summary: "Observed [ref:j].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "j".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/exact_joules".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(153000),
                formatted: "1.53e5 J".to_string(),
                marked_lower_bound: false,
            }],
        };
        assert!(verify_numbers_by_reference(&exact_sci, &results).valid);
    }

    #[test]
    fn rejects_composite_object_and_array_citations() {
        let results = BTreeMap::from([(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "gpu_energy_wh": 42.5,
                    "coverage_ratio": 0.50,
                    "allocation_evidence": "lower_bound"
                },
                "phases": {
                    "phases": [
                        {
                            "name": "train",
                            "gpu_energy_wh": 30.0,
                            "coverage_ratio": 0.50
                        }
                    ]
                }
            }),
        )]);

        for (ptr, fmt) in [
            ("/summary", "42.5 Wh"),
            ("/phases/phases/0", "30.0 Wh"),
            ("/phases/phases", "30.0 Wh"),
        ] {
            let actual = results["c1"].pointer(ptr).unwrap().clone();
            let cand = CandidateExplanation {
                summary: "Observed [ref:c].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "c".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: actual,
                    formatted: fmt.to_string(),
                    marked_lower_bound: false,
                }],
            };
            let outcome = verify_numbers_by_reference(&cand, &results);
            assert!(
                !outcome.valid && !outcome.dangling_refs.is_empty(),
                "expected composite citation {ptr} to be rejected: {outcome:?}"
            );
        }
    }

    #[test]
    fn handles_leading_dot_unicode_minus_nonfinite_and_unicode_digits() {
        let results = BTreeMap::from([(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "half": 0.5,
                    "neg_half": -0.5,
                    "neg_energy": -42.5,
                    "pos_energy": 42.5,
                    "five": 5.0,
                    "fifty": 50.0,
                    "tiny_ratio": 0.005,
                    "half_ratio": 0.5,
                    "coverage_ratio": 1.0,
                    "allocation_evidence": "complete"
                }
            }),
        )]);

        let check = |ptr: &str, fmt: &str| -> bool {
            let val = results["c1"].pointer(ptr).unwrap().clone();
            let cand = CandidateExplanation {
                summary: "Observed [ref:x].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "x".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: val,
                    formatted: fmt.to_string(),
                    marked_lower_bound: false,
                }],
            };
            verify_numbers_by_reference(&cand, &results).valid
        };

        // Leading-dot decimals and Unicode minus parse accurately.
        assert!(check("/summary/half", ".5 Wh"));
        assert!(!check("/summary/five", ".5 Wh"));
        assert!(check("/summary/neg_half", "-.50 Wh"));
        assert!(!check("/summary/fifty", "-.50 Wh"));
        assert!(check("/summary/tiny_ratio", ".50%"));
        assert!(!check("/summary/half_ratio", ".50%"));
        assert!(check("/summary/neg_energy", "\u{2212}42.5 Wh"));
        assert!(!check("/summary/pos_energy", "\u{2212}42.5 Wh"));

        // Non-finite tokens (1e500, 310-digit integer) fail instead of being silently dropped.
        assert!(!check("/summary/pos_energy", "42.5 Wh (1e500)"));
        assert!(!check("/summary/pos_energy", "1e500 Wh"));
        let huge_int = format!("42.5 Wh ({})", "9".repeat(310));
        assert!(!check("/summary/pos_energy", &huge_int));

        // Non-ASCII numeric characters rejected in `formatted`...
        assert!(!check("/summary/pos_energy", "42.5 Wh (５０%)"));
        assert!(!check("/summary/pos_energy", "４２.５ Wh"));
        assert!(!check("/summary/pos_energy", "42.5 Wh (٠.٠١)"));
        assert!(!check("/summary/pos_energy", "42.5 Wh²"));
        assert!(!check("/summary/pos_energy", "42.5 Wh ½"));

        // ...and rejected in free prose (`unbound_numbers`).
        for prose in [
            "Energy was ０.０１ Wh.",
            "Utilization improved by ５０%.",
            "Dropped ٠.٠١ s.",
            "Cut runtime by ½.",
            "Scaled as n².",
        ] {
            let cand = CandidateExplanation {
                summary: prose.to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: Vec::new(),
            };
            let outcome = verify_numbers_by_reference(&cand, &results);
            assert!(
                !outcome.valid && !outcome.unbound_numbers.is_empty(),
                "expected Unicode digits in {prose:?} to fail: {outcome:?}"
            );
        }
    }

    #[test]
    fn enforces_phase_summaries_conservation_uncovered_and_floored_percentages() {
        let results = BTreeMap::from([(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "gpu_energy_wh": 42.5,
                    "coverage_ratio": 0.9995,
                    "uncovered_seconds": 0.0,
                    "allocation_evidence": "complete"
                },
                "phases": {
                    "phases": [
                        { "name": "train", "coverage_ratio": 0.998, "gpu_energy_wh": 30.0 }
                    ],
                    "conservation": {
                        "gpu_energy_wh_total": 42.5,
                        "main_track_gpu_energy_wh": 30.0,
                        "idle_gpu_seconds_total": 12.0,
                        "main_track_idle_gpu_seconds": 10.0,
                        "declared_idle_gpu_seconds_total": 6.0,
                        "undeclared_idle_gpu_seconds_total": 4.0
                    }
                },
                "phase_summaries": [
                    {
                        "job_id": "5001",
                        "phases": {
                            "phases": [
                                { "name": "train", "coverage_ratio": 0.70, "gpu_energy_wh": 25.0 }
                            ],
                            "conservation": {
                                "gpu_energy_wh_total": 25.0
                            }
                        }
                    }
                ]
            }),
        )]);

        let check = |res: &BTreeMap<String, JsonValue>, ptr: &str, fmt: &str, lb: bool| -> bool {
            let val = res["c1"].pointer(ptr).unwrap().clone();
            let cand = CandidateExplanation {
                summary: "Observed [ref:v].".to_string(),
                provenance: ProvenanceClass::Inferred,
                citations: vec![EvidenceCitation {
                    token: "v".to_string(),
                    call_id: "c1".to_string(),
                    json_pointer: ptr.to_string(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: val,
                    formatted: fmt.to_string(),
                    marked_lower_bound: lb,
                }],
            };
            verify_numbers_by_reference(&cand, res).valid
        };

        // coverage_ratio 0.9995 (< 1.0) triggers summary_lower_bound.
        assert!(!check(&results, "/summary/gpu_energy_wh", "42.5 Wh", false));
        assert!(check(&results, "/summary/gpu_energy_wh", "≥42.5 Wh", true));

        // uncovered_seconds > 0.0 triggers summary_lower_bound even without coverage_ratio.
        let uncovered_only = BTreeMap::from([(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "gpu_energy_wh": 42.5,
                    "uncovered_seconds": 2.5
                }
            }),
        )]);
        assert!(!check(
            &uncovered_only,
            "/summary/gpu_energy_wh",
            "42.5 Wh",
            false
        ));
        assert!(check(
            &uncovered_only,
            "/summary/gpu_energy_wh",
            "≥42.5 Wh",
            true
        ));

        // All conservation totals and /phase_summaries/<run>/phases/... require ≥ under partial coverage.
        for (ptr, plain) in [
            ("/phases/conservation/gpu_energy_wh_total", "42.5 Wh"),
            ("/phases/conservation/main_track_gpu_energy_wh", "30.0 Wh"),
            ("/phases/conservation/idle_gpu_seconds_total", "12.0 s"),
            ("/phases/conservation/main_track_idle_gpu_seconds", "10.0 s"),
            (
                "/phases/conservation/declared_idle_gpu_seconds_total",
                "6.0 s",
            ),
            (
                "/phases/conservation/undeclared_idle_gpu_seconds_total",
                "4.0 s",
            ),
            (
                "/phase_summaries/0/phases/phases/0/gpu_energy_wh",
                "25.0 Wh",
            ),
            (
                "/phase_summaries/0/phases/conservation/gpu_energy_wh_total",
                "25.0 Wh",
            ),
        ] {
            assert!(
                !check(&results, ptr, plain, false),
                "expected unqualified {ptr} to fail"
            );
            assert!(
                check(&results, ptr, &format!("≥{plain}"), true),
                "expected qualified ≥ {ptr} to pass"
            );
        }

        // Non-percentage ratio rounding to >= 1.0 is blocked, while floored percentage
        // display (0.9999 -> 99.9%, 0.998 -> 99%) is accepted and 100%/100.0% rejected.
        let ratios = BTreeMap::from([(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "r9999_ratio": 0.9999,
                    "r998_ratio": 0.998,
                    "r68_ratio": 0.68,
                    "r100_ratio": 1.0
                }
            }),
        )]);
        assert!(check(&ratios, "/summary/r9999_ratio", "99.9%", false));
        assert!(!check(&ratios, "/summary/r9999_ratio", "100.0%", false));
        assert!(!check(&ratios, "/summary/r9999_ratio", "1.00", false));
        assert!(check(&ratios, "/summary/r998_ratio", "99%", false));
        assert!(!check(&ratios, "/summary/r998_ratio", "100%", false));
        assert!(!check(&ratios, "/summary/r998_ratio", "1.0", false));
        assert!(check(&ratios, "/summary/r68_ratio", "68%", false));
        assert!(!check(&ratios, "/summary/r68_ratio", "67%", false));
        assert!(check(&ratios, "/summary/r100_ratio", "100%", false));
        assert!(check(&ratios, "/summary/r100_ratio", "1.0", false));
        assert!(!check(&ratios, "/summary/r100_ratio", "99%", false));
    }

    #[test]
    fn extract_formatted_numbers_handles_unicode_minus_commas_leading_dot_and_overflows() {
        let parsed = extract_formatted_numbers("−1,234,567.5e−2 and .25 and 42%").unwrap();
        assert_eq!(parsed.len(), 3);
        assert!((parsed[0].value - (-12_345.675)).abs() < 1e-9);
        assert_eq!(parsed[0].exponent, Some(-2));
        assert!((parsed[1].value - 0.25).abs() < 1e-12);
        assert!(parsed[2].has_percent);
        assert_eq!(parsed[2].value, 42.0);

        // Overflowing mantissa, exponent, and final value all return errors.
        let huge_mantissa = format!("{}e1", "9".repeat(400));
        assert!(extract_formatted_numbers(&huge_mantissa).is_err());
        assert!(extract_formatted_numbers("1e999999999999").is_err());
        assert!(extract_formatted_numbers("1e400").is_err());
    }

    #[test]
    fn validate_formatted_value_enforces_numeric_boolean_string_and_scientific_rules() {
        // Empty text and composite values rejected directly.
        assert!(validate_formatted_value(&serde_json::json!(1), "/x", "   ").is_err());
        assert!(validate_formatted_value(&serde_json::json!({"a": 1}), "/x", "1").is_err());
        assert!(validate_formatted_value(&serde_json::json!([1]), "/x", "1").is_err());

        // Non-ASCII digits, missing digits, and multiple numeric tokens rejected.
        assert!(validate_formatted_value(&serde_json::json!(5), "/x", "٥").is_err());
        assert!(validate_formatted_value(&serde_json::json!(5), "/x", "five").is_err());
        assert!(validate_formatted_value(&serde_json::json!(5), "/x", "5 and 6").is_err());

        // Integer targets match decimal `.0` and normalized scientific notation, rejecting
        // unnormalized mantissas (`12e1`, `0.5e2`) and zero-mantissa mismatch (`0.0e0`).
        assert!(validate_formatted_value(&serde_json::json!(42), "/n", "42.0").is_ok());
        assert!(validate_formatted_value(&serde_json::json!(120), "/n", "1.2e2").is_ok());
        assert!(validate_formatted_value(&serde_json::json!(120), "/n", "12e1").is_err());
        assert!(validate_formatted_value(&serde_json::json!(50.0), "/n", "0.5e2").is_err());
        assert!(validate_formatted_value(&serde_json::json!(1.0), "/n", "0.0e0").is_err());

        // Ratio pointers accept worded percent / pct suffixes.
        assert!(
            validate_formatted_value(&serde_json::json!(0.75), "/coverage_ratio", "75 percent")
                .is_ok()
        );
        assert!(
            validate_formatted_value(&serde_json::json!(0.75), "/coverage_ratio", "75 pct").is_ok()
        );

        // Boolean citations forbid numbers and contradicting words, accepting truthful labels.
        assert!(validate_formatted_value(&serde_json::json!(true), "/ok", "yes").is_ok());
        assert!(validate_formatted_value(&serde_json::json!(false), "/ok", "no").is_ok());
        assert!(validate_formatted_value(&serde_json::json!(true), "/ok", "1").is_err());
        assert!(validate_formatted_value(&serde_json::json!(true), "/ok", "false").is_err());
        assert!(validate_formatted_value(&serde_json::json!(false), "/ok", "yes").is_err());

        // String citations allow numbers present in the string and reject fabricated ones.
        assert!(
            validate_formatted_value(&serde_json::json!("exit code 137"), "/msg", "code 137")
                .is_ok()
        );
        assert!(
            validate_formatted_value(&serde_json::json!("exit code 137"), "/msg", "code 138")
                .is_err()
        );

        // `collect_allowed_numbers_from_json` covers Number and non-numeric variants.
        let mut nums = Vec::new();
        collect_allowed_numbers_from_json(&serde_json::json!(42.5), &mut nums).unwrap();
        collect_allowed_numbers_from_json(&serde_json::json!(null), &mut nums).unwrap();
        collect_allowed_numbers_from_json(&serde_json::json!(true), &mut nums).unwrap();
        collect_allowed_numbers_from_json(&serde_json::json!([1]), &mut nums).unwrap();
        assert_eq!(nums, vec![42.5]);
    }

    #[test]
    fn json_values_match_phase_total_target_and_verifier_dangling_and_trailing_digit_edges() {
        // Cross-representation int/float matching and u64::MAX handling.
        assert!(json_values_match(
            &serde_json::json!(42),
            &serde_json::json!(42.0)
        ));
        assert!(json_values_match(
            &serde_json::json!(42.0),
            &serde_json::json!(42)
        ));
        assert!(!json_values_match(
            &serde_json::json!(42),
            &serde_json::json!(42.5)
        ));
        assert!(json_values_match(
            &serde_json::json!(u64::MAX),
            &serde_json::json!(u64::MAX)
        ));
        assert!(json_values_match(
            &serde_json::json!("ok"),
            &serde_json::json!("ok")
        ));
        assert!(!json_values_match(
            &serde_json::json!("ok"),
            &serde_json::json!("no")
        ));

        // `phase_total_target` rejects non-numeric indices and accepts valid rows/conservation.
        assert_eq!(
            phase_total_target("/phase_summaries/abc/phases/phases/0/gpu_energy_wh"),
            None
        );
        assert_eq!(phase_total_target("/phases/phases/abc/gpu_energy_wh"), None);
        assert_eq!(
            phase_total_target("/phases/phases/0/gpu_energy_wh"),
            Some(PhaseTotalTarget::PhaseRow("/phases/phases/0"))
        );
        assert_eq!(
            phase_total_target("/phases/conservation/gpu_energy_wh_total"),
            Some(PhaseTotalTarget::Conservation("/phases"))
        );

        // Exercise empty token, unknown call_id, invalid pointer, missing pointer,
        // unresolved placeholder, invalid-citation placeholder, trailing bare number,
        // and partial-coverage residual conservation check.
        let results = BTreeMap::from([(
            "c1".to_string(),
            serde_json::json!({
                "summary": { "allocation_evidence": "complete" },
                "phases": {
                    "phases": [{ "coverage_ratio": 1.0, "uncovered_seconds": 0.0 }],
                    "conservation": {
                        "gpu_energy_wh_total": 10.0,
                        "partial_coverage_residual_gpu_energy_wh": 0.5
                    }
                }
            }),
        )]);

        let bad = CandidateExplanation {
            summary: "See [ref:unknown_tok] [ref:bad_ptr] [ref:cons] and trailing 99".into(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![
                EvidenceCitation {
                    token: "   ".into(),
                    call_id: "c1".into(),
                    json_pointer: "/summary/allocation_evidence".into(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!("complete"),
                    formatted: "complete".into(),
                    marked_lower_bound: false,
                },
                EvidenceCitation {
                    token: "missing_call".into(),
                    call_id: "c999".into(),
                    json_pointer: "/x".into(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(1),
                    formatted: "1".into(),
                    marked_lower_bound: false,
                },
                EvidenceCitation {
                    token: "bad_ptr".into(),
                    call_id: "c1".into(),
                    json_pointer: "no_leading_slash".into(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(1),
                    formatted: "1".into(),
                    marked_lower_bound: false,
                },
                EvidenceCitation {
                    token: "missing_ptr".into(),
                    call_id: "c1".into(),
                    json_pointer: "/does/not/exist".into(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(1),
                    formatted: "1".into(),
                    marked_lower_bound: false,
                },
                EvidenceCitation {
                    token: "cons".into(),
                    call_id: "c1".into(),
                    json_pointer: "/phases/conservation/gpu_energy_wh_total".into(),
                    provenance: ProvenanceClass::Measured,
                    resolved_value: serde_json::json!(10.0),
                    formatted: "10.0 Wh".into(),
                    marked_lower_bound: false,
                },
            ],
        };
        let out = verify_numbers_by_reference(&bad, &results);
        assert!(!out.valid);
        assert_eq!(out.unbound_numbers, vec!["99"]);
        assert!(
            out.dangling_refs
                .iter()
                .any(|e| e.contains("must not be empty"))
        );
        assert!(
            out.dangling_refs
                .iter()
                .any(|e| e.contains("unknown call_id"))
        );
        assert!(
            out.dangling_refs
                .iter()
                .any(|e| e.contains("invalid JSON pointer"))
        );
        assert!(
            out.dangling_refs
                .iter()
                .any(|e| e.contains("missing pointer"))
        );
        assert!(
            out.dangling_refs
                .iter()
                .any(|e| e.contains("unresolved placeholder"))
        );
        assert!(
            out.dangling_refs
                .iter()
                .any(|e| e.contains("invalid citation"))
        );
        assert!(
            out.coverage_violations
                .iter()
                .any(|e| e.contains("phase conservation total"))
        );
    }
}
