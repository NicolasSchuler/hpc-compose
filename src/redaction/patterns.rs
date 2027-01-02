//! Compiled scrubbing patterns, token-boundary replacers, and CLI flag matchers.

use std::ops::Range;
use std::sync::OnceLock;

use regex::{Captures, Regex, Replacer};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::secrets::{MIN_SUBSTRING_REDACTION_LEN, REDACTED_PLACEHOLDER};

/// Identifier category for deterministic pseudonymization inside publish-safe
/// run bundles.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RedactKind {
    User,
    Account,
    Partition,
    Qos,
    Reservation,
    ClusterProfile,
    StagedInput,
}

impl RedactKind {
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Account => "account",
            Self::Partition => "partition",
            Self::Qos => "qos",
            Self::Reservation => "reservation",
            Self::ClusterProfile => "cluster_profile",
            Self::StagedInput => "input",
        }
    }
}

/// Canonical stems for credential-bearing CLI flags (`--<stem>` or
/// `--<prefix>.<stem>`). Multi-word stems accept `-`, `_`, or no separator
/// (for example `--api-key`, `--api_key`, and `--apikey`) identically across
/// [`is_sensitive_cli_flag`] and [`credential_regexes`].
pub(super) const SENSITIVE_CLI_FLAG_STEMS: &[&[&str]] = &[
    &["token"],
    &["password"],
    &["passwd"],
    &["secret"],
    &["api", "key"],
    &["access", "key"],
    &["auth", "token"],
    &["client", "secret"],
    &["bearer", "token"],
];

fn matches_cli_flag_stem(tail: &str, parts: &[&str]) -> bool {
    let Some((&first, rest)) = parts.split_first() else {
        return false;
    };
    let Some(mut remaining) = tail.strip_prefix(first) else {
        return false;
    };
    for &part in rest {
        if let Some(after_sep) = remaining
            .strip_prefix('-')
            .or_else(|| remaining.strip_prefix('_'))
        {
            remaining = after_sep;
        }
        let Some(after_part) = remaining.strip_prefix(part) else {
            return false;
        };
        remaining = after_part;
    }
    remaining.is_empty()
}

fn cli_flag_names_regex() -> String {
    SENSITIVE_CLI_FLAG_STEMS
        .iter()
        .map(|parts| {
            parts
                .iter()
                .map(|part| regex::escape(part))
                .collect::<Vec<_>>()
                .join("[-_]?")
        })
        .collect::<Vec<_>>()
        .join("|")
}

/// Returns `true` when a CLI flag name carries a credential/token value in its
/// attached (`--flag=VAL`) or following argv token (`--flag VAL`).
pub(crate) fn is_sensitive_cli_flag(flag: &str) -> bool {
    let Some(stripped) = flag.strip_prefix("--") else {
        return false;
    };
    let lower = stripped.to_ascii_lowercase();
    let tail = lower.rsplit('.').next().unwrap_or(&lower);
    SENSITIVE_CLI_FLAG_STEMS
        .iter()
        .any(|parts| matches_cli_flag_stem(tail, parts))
}

/// Extracts literal secret values passed via sensitive CLI flags (for example
/// Jupyter's `["--ServerApp.token", "<hex>"]`) so they can be added to the
/// bundle's `known_secrets` set and scrubbed from scripts and logs too.
pub(crate) fn extract_command_secret_values(argv: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut expect_secret = false;
    for arg in argv {
        if expect_secret {
            if arg.len() >= MIN_SUBSTRING_REDACTION_LEN && arg != REDACTED_PLACEHOLDER {
                out.push(arg.clone());
            }
            expect_secret = false;
            continue;
        }
        if let Some((flag, val)) = arg.split_once('=')
            && is_sensitive_cli_flag(flag)
        {
            let trimmed = val.trim_matches(|c| c == '\'' || c == '"');
            if trimmed.len() >= MIN_SUBSTRING_REDACTION_LEN && trimmed != REDACTED_PLACEHOLDER {
                out.push(trimmed.to_string());
            }
            continue;
        }
        if is_sensitive_cli_flag(arg) {
            expect_secret = true;
        }
    }
    out
}

struct CountingReplacer<'a> {
    replacement: &'a str,
    hits: usize,
}

impl Replacer for CountingReplacer<'_> {
    fn replace_append(&mut self, caps: &Captures<'_>, dst: &mut String) {
        self.hits += 1;
        caps.expand(self.replacement, dst);
    }
}

/// Runs a regex replacement in a single pass and returns the rewritten string
/// together with the number of matches replaced, or `None` when nothing matched
/// (avoiding any allocation on the no-match path).
pub(super) fn replace_all_counting(
    re: &Regex,
    text: &str,
    replacement: &str,
) -> Option<(String, usize)> {
    let mut replacer = CountingReplacer {
        replacement,
        hits: 0,
    };
    let replaced = re.replace_all(text, replacer.by_ref());
    if replacer.hits == 0 {
        None
    } else {
        Some((replaced.into_owned(), replacer.hits))
    }
}

fn is_token_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

/// Replaces whole-token occurrences of each raw value in one left-to-right pass.
/// `protected` byte ranges (sorted by start, on char boundaries) are copied
/// verbatim and no replacement may overlap them.
pub(super) fn replace_tokens_single_pass(
    haystack: &str,
    replacements: &[(String, String, &'static str)],
    protected: &[Range<usize>],
) -> (String, Vec<&'static str>) {
    let bytes = haystack.as_bytes();
    let mut out = String::with_capacity(haystack.len());
    let mut hit_rules = Vec::new();
    let mut spans = protected.iter().peekable();
    let mut i = 0;
    while i < bytes.len() {
        while spans.next_if(|span| span.end <= i).is_some() {}
        if let Some(span) = spans.peek()
            && span.start <= i
        {
            out.push_str(&haystack[i..span.end]);
            i = span.end;
            continue;
        }
        let limit = spans.peek().map_or(bytes.len(), |span| span.start);
        let prev_ok = i == 0 || !is_token_ident_byte(bytes[i - 1]);
        let mut matched = false;
        if prev_ok {
            let rest = &haystack[i..];
            for (raw, pseudo, rule) in replacements {
                if rest.starts_with(raw.as_str()) {
                    let end = i + raw.len();
                    let next_ok = end == bytes.len() || !is_token_ident_byte(bytes[end]);
                    if next_ok && end <= limit {
                        out.push_str(pseudo);
                        hit_rules.push(*rule);
                        i = end;
                        matched = true;
                        break;
                    }
                }
            }
        }
        if !matched {
            let ch = haystack[i..].chars().next().expect("valid char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    (out, hit_rules)
}

fn is_path_start_boundary(prev: Option<u8>) -> bool {
    match prev {
        None => true,
        Some(b) => matches!(
            b,
            b' ' | b'\t' | b'\n' | b'\r' | b'\'' | b'"' | b'=' | b':' | b',' | b';' | b'(' | b'['
        ),
    }
}

fn is_path_end_boundary(next: Option<u8>) -> bool {
    match next {
        None => true,
        Some(b) => matches!(
            b,
            b'/' | b' '
                | b'\t'
                | b'\n'
                | b'\r'
                | b'\''
                | b'"'
                | b':'
                | b','
                | b';'
                | b')'
                | b']'
                | b'}'
        ),
    }
}

pub(super) fn replace_path_prefix(
    haystack: &str,
    root: &str,
    replacement: &str,
) -> (String, usize) {
    let bytes = haystack.as_bytes();
    let mut out = String::with_capacity(haystack.len());
    let mut hits = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        let prev = if i == 0 { None } else { Some(bytes[i - 1]) };
        if is_path_start_boundary(prev) && haystack[i..].starts_with(root) {
            let end = i + root.len();
            let next = bytes.get(end).copied();
            if is_path_end_boundary(next) {
                out.push_str(replacement);
                hits += 1;
                i = end;
                continue;
            }
        }
        let ch = haystack[i..].chars().next().expect("valid char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    (out, hits)
}

#[derive(Clone, Copy)]
pub(super) enum SbatchDirectiveAction {
    Pseudonymize(RedactKind),
    Nodelist,
    RedactPath,
    RedactValue(&'static str),
}

pub(super) fn sbatch_directive_regexes() -> &'static [(SbatchDirectiveAction, Regex)] {
    static RULES: OnceLock<Vec<(SbatchDirectiveAction, Regex)>> = OnceLock::new();
    RULES.get_or_init(|| {
        vec![
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Account),
                Regex::new(r"(?m)^(#SBATCH\s+(?:--account|-A)(?:=|\s+))(\S+)")
                    .expect("sbatch account regex"),
            ),
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Partition),
                Regex::new(r"(?m)^(#SBATCH\s+(?:--partition|-p)(?:=|\s+))(\S+)")
                    .expect("sbatch partition regex"),
            ),
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Qos),
                Regex::new(r"(?m)^(#SBATCH\s+--qos(?:=|\s+))(\S+)").expect("sbatch qos regex"),
            ),
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Reservation),
                Regex::new(r"(?m)^(#SBATCH\s+--reservation(?:=|\s+))(\S+)")
                    .expect("sbatch reservation regex"),
            ),
            (
                SbatchDirectiveAction::RedactValue("sbatch_mail_user_scrubbing"),
                Regex::new(r"(?m)^(#SBATCH\s+--mail-user(?:=|\s+))(\S+)")
                    .expect("sbatch mail-user regex"),
            ),
            (
                SbatchDirectiveAction::RedactPath,
                Regex::new(r"(?m)^(#SBATCH\s+(?:--chdir|-D|--output|-o|--error|-e)(?:=|\s+))(\S+)")
                    .expect("sbatch path directive regex"),
            ),
            (
                SbatchDirectiveAction::Nodelist,
                Regex::new(r"(?m)^(#SBATCH\s+(?:--nodelist|-w|--exclude|-x)(?:=|\s+))(\S+)")
                    .expect("sbatch nodelist directive regex"),
            ),
            (
                SbatchDirectiveAction::RedactValue("sbatch_constraint_scrubbing"),
                Regex::new(r"(?m)^(#SBATCH\s+(?:--constraint|-C)(?:=|\s+))(\S+)")
                    .expect("sbatch constraint directive regex"),
            ),
        ]
    })
}

pub(super) fn could_overlap_numeric_or_timestamp(s: &str) -> bool {
    !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_digit()
                || matches!(
                    b,
                    b'.' | b'-' | b'+' | b':' | b'T' | b't' | b'Z' | b'z' | b'e' | b'E'
                )
        })
}

pub(super) fn is_plain_numeric(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut has_digit = false;
    for &b in bytes {
        if b.is_ascii_digit() {
            has_digit = true;
        } else if !matches!(b, b'.' | b'-' | b'+' | b'e' | b'E') {
            return false;
        }
    }
    has_digit
}

pub(super) fn is_rfc3339_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 20 || b.len() > 35 {
        return false;
    }
    b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
        && matches!(b[10], b'T' | b't')
        && b[11..13].iter().all(u8::is_ascii_digit)
        && b[13] == b':'
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[16] == b':'
        && b[17..19].iter().all(u8::is_ascii_digit)
        && b[19..]
            .iter()
            .all(|&c| c.is_ascii_digit() || matches!(c, b'.' | b'Z' | b'z' | b'+' | b'-' | b':'))
}

#[derive(Clone, Copy)]
pub(super) enum CredentialTrigger {
    Hf,
    GitHub,
    Aws,
    Sk,
    Bearer,
    UrlAt,
    CliDoubleDash,
}

pub(super) struct CredentialRule {
    pub(super) name: &'static str,
    pub(super) trigger: CredentialTrigger,
    pub(super) regex: Regex,
    pub(super) replacement: &'static str,
}

fn contains_ascii_case_insensitive(haystack: &str, needle_lower: &[u8]) -> bool {
    haystack
        .as_bytes()
        .windows(needle_lower.len())
        .any(|window| {
            window
                .iter()
                .zip(needle_lower)
                .all(|(h, n)| h.to_ascii_lowercase() == *n)
        })
}

pub(super) fn credential_rule_might_match(trigger: CredentialTrigger, text: &str) -> bool {
    match trigger {
        CredentialTrigger::Hf => text.contains("hf_"),
        CredentialTrigger::GitHub => text.contains("gh") || text.contains("github_pat_"),
        CredentialTrigger::Aws => text.contains("AKIA"),
        CredentialTrigger::Sk => text.contains("sk-"),
        CredentialTrigger::Bearer => {
            text.len() >= 15 && contains_ascii_case_insensitive(text, b"bearer")
        }
        CredentialTrigger::UrlAt => text.contains("://") && text.contains('@'),
        CredentialTrigger::CliDoubleDash => text.contains("--"),
    }
}

pub(super) fn credential_regexes() -> &'static [CredentialRule] {
    static RULES: OnceLock<Vec<CredentialRule>> = OnceLock::new();
    RULES.get_or_init(|| {
        let cli_flag_names = cli_flag_names_regex();
        vec![
            CredentialRule {
                name: "huggingface_token_scrubbing",
                trigger: CredentialTrigger::Hf,
                regex: Regex::new(r"\bhf_[A-Za-z0-9]{20,}\b").expect("hf regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "github_token_scrubbing",
                trigger: CredentialTrigger::GitHub,
                regex: Regex::new(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b")
                    .expect("gh regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "aws_key_scrubbing",
                trigger: CredentialTrigger::Aws,
                regex: Regex::new(r"\bAKIA[0-9A-Z]{16}\b").expect("aws regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "api_token_scrubbing",
                trigger: CredentialTrigger::Sk,
                regex: Regex::new(r"\bsk-[A-Za-z0-9_-]{20,}\b").expect("sk regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "bearer_header_scrubbing",
                trigger: CredentialTrigger::Bearer,
                regex: Regex::new(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}").expect("bearer regex"),
                replacement: "Bearer <redacted>",
            },
            CredentialRule {
                name: "url_credential_scrubbing",
                trigger: CredentialTrigger::UrlAt,
                regex: Regex::new(r#"([A-Za-z][A-Za-z0-9+.-]*://[^/\s:@"'`<>]*:)([^/\s@"'`<>]+)(@)"#)
                    .expect("url credential regex"),
                replacement: "${1}<redacted>${3}",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)'(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})=)(?:[^']|'\\''|'"'"')*'"#,
                ))
                .expect("cli single-quoted eq credential regex"),
                replacement: "'$1<redacted>'",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)"(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})=)(?:[^"\\]|\\.)*""#,
                ))
                .expect("cli double-quoted eq credential regex"),
                replacement: "\"$1<redacted>\"",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?mi)(^|[^'"A-Za-z0-9_-])(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})=)(?:'(?:[^']|'\\''|'"'"')*'|"(?:[^"\\]|\\.)*"|[^\s'"`]+)"#,
                ))
                .expect("cli eq credential regex"),
                replacement: "$1$2<redacted>",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)('--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})'\s+)'(?:[^']|'\\''|'"'"')*'"#,
                ))
                .expect("cli single-quoted pair credential regex"),
                replacement: "$1'<redacted>'",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})\s+)(?:'(?:[^']|'\\''|'"'"')*'|"(?:[^"\\]|\\.)*"|[^\s"'`]+)"#,
                ))
                .expect("cli space pair credential regex"),
                replacement: "$1<redacted>",
            },
        ]
    })
}

pub(super) fn sensitive_env_assignment_regexes() -> &'static [(Regex, &'static str)] {
    static RULES: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    RULES.get_or_init(|| {
        let needles = crate::domain::SENSITIVE_NAME_NEEDLES
            .iter()
            .map(|needle| regex::escape(needle))
            .collect::<Vec<_>>()
            .join("|");
        vec![
            (
                Regex::new(&format!(
                    r#"(?i)'([A-Za-z0-9_]*(?:{needles})[A-Za-z0-9_]*)=(?:[^']|'\\''|'"'"')*'"#
                ))
                .expect("single-quoted sensitive env regex"),
                "'$1=<redacted>'",
            ),
            (
                Regex::new(&format!(
                    r#"(?i)"([A-Za-z0-9_]*(?:{needles})[A-Za-z0-9_]*)=(?:[^"\\]|\\.)*""#
                ))
                .expect("double-quoted sensitive env regex"),
                "\"$1=<redacted>\"",
            ),
            (
                Regex::new(&format!(
                    r#"(?mi)\b([A-Za-z0-9_]*(?:{needles})[A-Za-z0-9_]*)=(?:'(?:[^']|'\\''|'"'"')*'|"(?:[^"\\]|\\.)*"|[^\s"'`]+)"#
                ))
                .expect("unquoted sensitive env regex"),
                "$1=<redacted>",
            ),
        ]
    })
}

pub(super) fn user_path_prefix_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(concat!(
            r#"(^|[\s'"=:,;(])(?:"#,
            // Site-specific parallel filesystem scratch roots
            r#"/pfs/work\d+/workspace/scratch/[^/\s'"`:,;)]+|"#,
            r#"/hkfs/(?:home|work)/(?:workspace/scratch/[^/\s'"`:,;)]+|projects?/[^/\s'"`:,;)]+/[^/\s'"`:,;)]+|[^/\s'"`:,;)]+)|"#,
            // Generic Unix home, scratch, and cluster storage mounts
            r#"/(?:home|Users|scratch|lustre|gpfs|work|projects?)(?:/(?:workspace/scratch|projects?|users?|work|home))?/[^/\s'"`:,;)]+)"#,
        ))
        .expect("user path prefix regex")
    })
}
