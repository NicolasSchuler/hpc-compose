//! Secret and private-path scrubbing for log lines and structured CLI errors.

use std::sync::OnceLock;

use regex::{Captures, Regex};

const MAX_CLI_ERROR_CHARS: usize = 240;

pub(super) fn is_plain_numeric_value(raw: &str) -> bool {
    if raw.starts_with('"') || raw.starts_with('\'') {
        return false;
    }
    let trimmed = raw.trim_end_matches([',', ';', '}', ']', ')']);
    if trimmed.is_empty() {
        return false;
    }
    static NUM_RE: OnceLock<Regex> = OnceLock::new();
    let re = NUM_RE.get_or_init(|| {
        Regex::new(r"^[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$")
            .expect("numeric value regex is valid")
    });
    re.is_match(trimmed)
}

/// Scrubs common credential tokens, Bearer / Authorization headers, URI
/// basic-auth passwords, CLI credential flags, and sensitive `KEY=VAL` /
/// `KEY: VAL` assignments from log text before regex scanning or returning
/// log windows, while preserving plain numeric `token_*` telemetry metrics.
#[must_use]
pub(super) fn scrub_sensitive_log_text(text: &str) -> String {
    struct ScrubRules {
        fixed: Vec<(Regex, &'static str)>,
        token_prefixed_kv: Regex,
    }

    static RULES: OnceLock<ScrubRules> = OnceLock::new();
    let rules = RULES.get_or_init(|| {
        // Keep outer regex case-sensitive so camelCase boundaries ([a-z0-9]Token,
        // auth[A-Z]) stay exact and benign keys like `author` are never scrubbed.
        const SENSITIVE_KEY_BASE: &str = concat!(
            r"[A-Za-z0-9_-]*(?i:SECRET|PASSWORD|PASSWD|API[-_]?KEY|ACCESS[-_]?KEY|PRIVATE[-_]?KEY|CREDENTIAL|COOKIE|BEARER)[A-Za-z0-9_-]*",
            r"|(?:[A-Za-z0-9_-]*[_-])?(?i:TOKEN)",
            r"|[A-Za-z0-9_-]*[a-z0-9]Token",
            r"|[A-Za-z0-9_-]*[a-z0-9](?:Auth|Session)(?:[A-Z][A-Za-z0-9_-]*|[_-][A-Za-z0-9_-]*)?",
            r"|(?i:AUTH|SESSION)[A-Z][A-Za-z0-9_-]*",
        );
        const TOKEN_PREFIXED_KEY: &str = concat!(
            r"(?:",
            r"(?:[A-Za-z0-9_-]*[_-])?(?i:TOKEN)[_-][A-Za-z0-9_-]+",
            r"|(?:[A-Za-z0-9_-]*[_-])?(?i:TOKEN)[A-Z][A-Za-z0-9_-]*",
            r")"
        );
        const CLI_FLAG: &str = r"--(?:[A-Za-z0-9_.-]*\.)?(?:bearer[-_]?token|token|password|passwd|secret|api[-_]?key|access[-_]?key|auth[-_]?token|client[-_]?secret)";
        const VAL: &str = r#"(?:'[^']*(?:'|$)|"(?:[^"\\]|\\.)*(?:"|$)|[^\s"'`]+)"#;

        let sensitive_key_no_authz = format!(
            r"(?:{SENSITIVE_KEY_BASE}|(?:[A-Za-z0-9_-]*[_-])?(?i:AUTH|SESSION)(?:[_-][A-Za-z0-9_-]*)?)"
        );
        let sensitive_key_with_authz = format!(
            r"(?:{SENSITIVE_KEY_BASE}|(?:[A-Za-z0-9_-]*[_-])?(?i:AUTH|AUTHORIZATION|SESSION)(?:[_-][A-Za-z0-9_-]*)?)"
        );

        let gh = r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b";
        let uri_cred = r#"([A-Za-z][A-Za-z0-9+.-]*://[^/\s:@"'`<>]*:)([^/\s@"'`<>]+)(@)"#;
        let auth_header = format!(
            r#"(["']?\b(?:[A-Za-z0-9_-]*[_-])?(?i:AUTHORIZATION)["']?\s*:\s*(?:(?i:Bearer|Basic|Digest|Token)\s+)?)({VAL})"#
        );
        let cli_sq_eq = format!(r"(?i)'({CLI_FLAG}\s*=\s*)[^']*(?:'|$)");
        let cli_dq_eq = format!(r#"(?i)"({CLI_FLAG}\s*=\s*)(?:[^"\\]|\\.)*(?:"|$)"#);
        let cli_eq = format!(r"(?i)({CLI_FLAG}\s*=\s*)({VAL})");
        let cli_sp = format!(r#"(?i)((?:'{CLI_FLAG}'|"{CLI_FLAG}"|{CLI_FLAG})\s+)({VAL})"#);
        let sq = format!(r"'({sensitive_key_with_authz}\s*=\s*)[^']*(?:'|$)");
        let dq = format!(r#""({sensitive_key_with_authz}\s*=\s*)(?:[^"\\]|\\.)*(?:"|$)"#);
        let kv_eq = format!(r"\b({sensitive_key_with_authz}\s*=\s*)({VAL})");
        let kv_colon = format!(r#"(["']?\b{sensitive_key_no_authz}["']?\s*:\s*)({VAL})"#);
        let token_prefixed_kv = format!(
            r#"(["']?\b{TOKEN_PREFIXED_KEY}["']?(?:\s*=\s*|\s*:\s*))({VAL})"#
        );

        let specs: [(&str, &'static str); 15] = [
            (r"\bhf_[A-Za-z0-9]{20,}\b", "<redacted>"),
            (gh, "<redacted>"),
            (r"\bAKIA[0-9A-Z]{16}\b", "<redacted>"),
            (r"\bsk-[A-Za-z0-9_-]{20,}\b", "<redacted>"),
            (r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}", "Bearer <redacted>"),
            (&auth_header, "${1}<redacted>"),
            (uri_cred, "$1<redacted>$3"),
            (&cli_sq_eq, "'${1}<redacted>'"),
            (&cli_dq_eq, "\"${1}<redacted>\""),
            (&cli_eq, "${1}<redacted>"),
            (&cli_sp, "${1}<redacted>"),
            (&sq, "'${1}<redacted>'"),
            (&dq, "\"${1}<redacted>\""),
            (&kv_eq, "${1}<redacted>"),
            (&kv_colon, "${1}<redacted>"),
        ];
        ScrubRules {
            fixed: specs
                .into_iter()
                .map(|(pat, rep)| (Regex::new(pat).expect("log scrub regex is valid"), rep))
                .collect(),
            token_prefixed_kv: Regex::new(&token_prefixed_kv)
                .expect("token-prefixed scrub regex is valid"),
        }
    });

    let mut out = text.to_string();
    for (re, replacement) in &rules.fixed {
        if re.is_match(&out) {
            out = re.replace_all(&out, *replacement).into_owned();
        }
    }
    if rules.token_prefixed_kv.is_match(&out) {
        out = rules
            .token_prefixed_kv
            .replace_all(&out, |caps: &Captures<'_>| {
                let val = &caps[2];
                if is_plain_numeric_value(val) {
                    caps[0].to_string()
                } else {
                    format!("{}<redacted>", &caps[1])
                }
            })
            .into_owned();
    }
    out
}

/// Scrubs credentials, private host paths, and control characters from a
/// structured CLI error string before forwarding it to an MCP client.
pub(super) fn sanitize_cli_error_text(raw: &str) -> String {
    static UNIX_PATH_RE: OnceLock<Regex> = OnceLock::new();
    static WIN_PATH_RE: OnceLock<Regex> = OnceLock::new();
    let unix_re = UNIX_PATH_RE.get_or_init(|| {
        Regex::new(r#"(?P<prefix>^|[\s'"(=:,])/(?:[A-Za-z0-9._@+-]+/)+[A-Za-z0-9._@+-]*"#)
            .expect("unix path sanitization regex is valid")
    });
    let win_re = WIN_PATH_RE.get_or_init(|| {
        Regex::new(r#"[A-Za-z]:\\[^\s'"`,;)]+"#).expect("windows path sanitization regex is valid")
    });

    let scrubbed = scrub_sensitive_log_text(raw);
    let no_unix = unix_re.replace_all(&scrubbed, "${prefix}<path>");
    let no_paths = win_re.replace_all(&no_unix, "<path>");
    let mut clean = String::with_capacity(no_paths.len().min(MAX_CLI_ERROR_CHARS));
    let mut prev_space = false;
    for ch in no_paths.chars() {
        if ch.is_control() {
            if !prev_space && !clean.is_empty() {
                clean.push(' ');
                prev_space = true;
            }
            continue;
        }
        if ch.is_whitespace() {
            if !prev_space && !clean.is_empty() {
                clean.push(' ');
                prev_space = true;
            }
        } else {
            clean.push(ch);
            prev_space = false;
        }
        if clean.len() >= MAX_CLI_ERROR_CHARS {
            break;
        }
    }
    clean.trim().to_string()
}
