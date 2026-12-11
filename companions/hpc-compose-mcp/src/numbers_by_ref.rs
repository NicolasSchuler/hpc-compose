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
//!   or `"lower_bound"`, or `coverage_ratio < 0.999`) blocks unqualified
//!   whole-run and per-phase idle/energy claims and propagates `null` strictly
//!   as `"not observed"`.
//! - Zero bare ASCII digits (`0-9`) in prose outside verified `[ref:<token>]`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProvenanceClass {
    Measured,
    Declared,
    AppReported,
    Inferred,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolCallReceipt {
    pub call_id: String,
    pub tool: String,
    pub args_summary: String,
    pub payload_bytes: usize,
    pub included_log_text: bool,
    pub result_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EvidenceCitation {
    pub token: String,
    pub call_id: String,
    pub json_pointer: String,
    pub provenance: ProvenanceClass,
    pub resolved_value: JsonValue,
    pub formatted: String,
    #[serde(default)]
    pub marked_lower_bound: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CandidateExplanation {
    pub summary: String,
    pub provenance: ProvenanceClass,
    pub citations: Vec<EvidenceCitation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VerificationOutcome {
    pub valid: bool,
    pub unbound_numbers: Vec<String>,
    pub dangling_refs: Vec<String>,
    pub coverage_violations: Vec<String>,
}

/// Deterministically verifies `candidate` strictly against `tool_results`
/// (`call_id -> canonical JSON output`).
#[must_use]
pub fn verify_numbers_by_reference(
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
        let summary_lower_bound =
            allocation_evidence == Some("lower_bound") || cov_ratio.is_some_and(|r| r < 0.999);

        if !actual.is_null() {
            if c.json_pointer == "/summary/idle_gpu_seconds" && !supports_alloc {
                coverage_violations.push(format!(
                    "{}: allocation-wide idle_gpu_seconds cannot be claimed under partial_node_scope / unsupported allocation scope",
                    c.token
                ));
            } else if matches!(
                c.json_pointer.as_str(),
                "/summary/gpu_energy_wh"
                    | "/summary/gpu_energy_joules"
                    | "/summary/idle_gpu_seconds"
            ) && (summary_lower_bound || !supports_alloc)
                && !formatted_marks_lower_bound
            {
                coverage_violations.push(format!(
                    "{}: partial-coverage {} must be marked as lower bound (≥)",
                    c.token, c.json_pointer
                ));
            } else if let Some(phase_prefix) = phase_energy_pointer_prefix(&c.json_pointer) {
                let phase_cov = root
                    .pointer(&format!("{phase_prefix}/coverage_ratio"))
                    .and_then(JsonValue::as_f64);
                let phase_degraded = root
                    .pointer(&format!("{phase_prefix}/degraded_coverage"))
                    .and_then(JsonValue::as_bool)
                    .unwrap_or(false);
                let phase_lower_bound = summary_lower_bound
                    || !supports_alloc
                    || phase_degraded
                    || phase_cov.is_some_and(|r| r < 0.999);
                if phase_lower_bound && !formatted_marks_lower_bound {
                    coverage_violations.push(format!(
                        "{}: partial-coverage phase energy {} must be marked as lower bound (≥)",
                        c.token, c.json_pointer
                    ));
                }
            }
        }

        valid_tokens.insert(c.token.as_str());
    }

    // Strip verified `[ref:<token>]` placeholders before scanning free prose for digits.
    let mut stripped = String::with_capacity(candidate.summary.len());
    let mut i = 0usize;
    let s = candidate.summary.as_str();
    while i < s.len() {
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
        let ch = s[i..].chars().next().unwrap();
        stripped.push(ch);
        i += ch.len_utf8();
    }

    let mut cur = String::new();
    for ch in stripped.chars() {
        if ch.is_ascii_digit() || (!cur.is_empty() && matches!(ch, '.' | ',' | '%' | '-' | '_')) {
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

    VerificationOutcome {
        valid: unbound_numbers.is_empty()
            && dangling_refs.is_empty()
            && coverage_violations.is_empty(),
        unbound_numbers,
        dangling_refs,
        coverage_violations,
    }
}

fn phase_energy_pointer_prefix(pointer: &str) -> Option<&str> {
    let rest = pointer.strip_prefix("/phases/phases/")?;
    let (idx, field) = rest.split_once('/')?;
    if idx.is_empty() || !idx.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if field.starts_with("gpu_energy_") {
        Some(&pointer[.."/phases/phases/".len() + idx.len()])
    } else {
        None
    }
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
    decimals: usize,
    exponent: Option<i32>,
    has_percent: bool,
}

fn extract_formatted_numbers(s: &str) -> Vec<FormattedNumber> {
    let chars: Vec<char> = s.chars().collect();
    let len = chars.len();
    let mut out = Vec::new();
    let mut i = 0usize;

    while i < len {
        let is_signed_start = matches!(chars[i], '-' | '+')
            && i + 1 < len
            && chars[i + 1].is_ascii_digit()
            && (i == 0
                || (!chars[i - 1].is_ascii_alphanumeric()
                    && chars[i - 1] != '.'
                    && chars[i - 1] != '_'));
        if !chars[i].is_ascii_digit() && !is_signed_start {
            i += 1;
            continue;
        }

        let mut raw_digits = String::new();
        if is_signed_start {
            raw_digits.push(chars[i]);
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

        let mut exponent = None;
        if i < len && matches!(chars[i], 'e' | 'E') {
            let mut j = i + 1;
            if j < len && matches!(chars[j], '+' | '-') {
                j += 1;
            }
            let exp_digit_start = j;
            while j < len && chars[j].is_ascii_digit() {
                j += 1;
            }
            if j > exp_digit_start {
                let exp_str: String = chars[i + 1..j].iter().collect();
                if let Ok(exp_val) = exp_str.parse::<i32>() {
                    raw_digits.push('e');
                    raw_digits.push_str(&exp_str);
                    exponent = Some(exp_val);
                    i = j;
                }
            }
        }

        let has_percent = i < len && chars[i] == '%';
        if let Ok(value) = raw_digits.parse::<f64>()
            && value.is_finite()
        {
            out.push(FormattedNumber {
                raw_digits,
                value,
                decimals,
                exponent,
                has_percent,
            });
        }
    }

    out
}

fn formatted_mentions_percent(formatted: &str) -> bool {
    let lower = formatted.to_ascii_lowercase();
    formatted.contains('%') || lower.contains("percent") || lower.contains("pct")
}

fn token_matches_target(tok: &FormattedNumber, target: f64, exact_int: Option<i128>) -> bool {
    if let Some(exp) = tok.exponent {
        let ulp = 10_f64.powi(exp - tok.decimals as i32);
        let tol = 0.5 * ulp + 1e-6_f64.max(target.abs() * 1e-9);
        return (tok.value - target).abs() <= tol;
    }
    if let Some(exact) = exact_int
        && tok.decimals == 0
    {
        return tok.raw_digits.parse::<i128>().ok() == Some(exact);
    }
    let step = 10_f64.powi(-(tok.decimals as i32));
    let tol = 0.5 * step + 1e-6_f64.max(target.abs() * 1e-9);
    (tok.value - target).abs() <= tol
}

fn collect_allowed_numbers_from_json(value: &JsonValue, out_nums: &mut Vec<f64>) {
    match value {
        JsonValue::Number(n) => {
            if let Some(f) = n.as_f64() {
                out_nums.push(f);
            }
        }
        JsonValue::String(s) => {
            for tok in extract_formatted_numbers(s) {
                out_nums.push(tok.value);
            }
        }
        JsonValue::Array(items) => {
            for item in items {
                collect_allowed_numbers_from_json(item, out_nums);
            }
        }
        JsonValue::Object(map) => {
            for v in map.values() {
                collect_allowed_numbers_from_json(v, out_nums);
            }
        }
        JsonValue::Null | JsonValue::Bool(_) => {}
    }
}

fn validate_formatted_value(
    actual: &JsonValue,
    pointer: &str,
    formatted: &str,
) -> std::result::Result<(), String> {
    if formatted.trim().is_empty() {
        return Err("formatted display text must not be empty".to_string());
    }
    let tokens = extract_formatted_numbers(formatted);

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
            token_matches_target(tok, actual_f64 * 100.0, None)
        } else {
            token_matches_target(tok, actual_f64, json_int_as_i128(actual))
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

    // String, array, or object: every numeric token appearing in `formatted` must appear
    // in `actual` (preventing fabricated numbers smuggled via string/composite citations).
    if !tokens.is_empty() {
        let mut allowed = Vec::new();
        collect_allowed_numbers_from_json(actual, &mut allowed);
        for tok in &tokens {
            let found = allowed.iter().any(|&a| token_matches_target(tok, a, None));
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
                    "allocation_evidence": "partial_node_scope",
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
    fn partial_node_scope_blocks_non_null_idle_and_supports_legacy_fallback() {
        let mut partial = BTreeMap::new();
        partial.insert(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "allocation_evidence": "partial_node_scope",
                    "idle_gpu_seconds": 10.0
                }
            }),
        );
        let claim = CandidateExplanation {
            summary: "Idle was [ref:i].".to_string(),
            provenance: ProvenanceClass::Inferred,
            citations: vec![EvidenceCitation {
                token: "i".to_string(),
                call_id: "c1".to_string(),
                json_pointer: "/summary/idle_gpu_seconds".to_string(),
                provenance: ProvenanceClass::Measured,
                resolved_value: serde_json::json!(10.0),
                formatted: "≥10.0 s".to_string(),
                marked_lower_bound: true,
            }],
        };
        let res = verify_numbers_by_reference(&claim, &partial);
        assert!(!res.valid);
        assert!(!res.coverage_violations.is_empty());

        // Legacy fallback when `allocation_evidence` is absent.
        let mut legacy = BTreeMap::new();
        legacy.insert(
            "c1".to_string(),
            serde_json::json!({
                "summary": {
                    "supports_allocation_conclusions": false,
                    "idle_gpu_seconds": 10.0
                }
            }),
        );
        let lres = verify_numbers_by_reference(&claim, &legacy);
        assert!(!lres.valid);
        assert!(!lres.coverage_violations.is_empty());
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
}
