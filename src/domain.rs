//! Shared Layer-0 domain primitives, parsers, and vocabulary with zero
//! internal crate dependencies.
//!
//! Houses sensitive environment-name heuristics, staged-input kinds and
//! HuggingFace identifier validation, bind-mount and node-index range parsers,
//! content-addressed cache key/prefix helpers, ASCII identifier predicates,
//! `sbatch` acknowledgement parsing, registry host extraction, service
//! step-name encoding, and shared pure formatting/encoding primitives.

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Substrings (case-insensitive) that mark an environment name as sensitive
/// when it has not been declared as a secret.
pub(crate) const SENSITIVE_NAME_NEEDLES: &[&str] = &[
    "SECRET",
    "TOKEN",
    "PASSWORD",
    "PASSWD",
    "API_KEY",
    "ACCESS_KEY",
    "PRIVATE_KEY",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "SESSION",
    "BEARER",
];

/// Returns `true` when an environment *name* looks like it holds a credential.
/// Diagnostic output redacts such values, and lint warns when one is written
/// literally into a spec.
#[must_use]
pub fn is_sensitive_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    SENSITIVE_NAME_NEEDLES
        .iter()
        .any(|needle| upper.contains(needle))
}

/// The kind of staged input. Used both to pick the on-disk subdirectory and to
/// stamp the sidecar manifest. Reused by downstream `hf://` staging (#11) — do
/// not introduce a parallel kind enum there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StagedInputKind {
    /// A dataset staged under `cache_dir/datasets/<key>`.
    Dataset,
    /// A model staged under `cache_dir/models/<key>`.
    Model,
    /// A content-addressed snapshot of a project's working-tree source, staged
    /// under `cache_dir/source/<key>`. Unlike `Dataset`/`Model` (keyed by an
    /// immutable upstream `(uri, revision)`), a source snapshot is keyed by the
    /// **content hash** of the tree, so a dirty working tree is captured
    /// distinctly from a clean one. See `cache::source`.
    Source,
}

impl StagedInputKind {
    /// The cache-root subdirectory segment for this kind.
    #[must_use]
    pub fn as_dir_segment(self) -> &'static str {
        match self {
            StagedInputKind::Dataset => "datasets",
            StagedInputKind::Model => "models",
            StagedInputKind::Source => "source",
        }
    }
}

/// The `hf://` URI scheme prefix recognized by `cache::dataset::parse_hf_uri`.
pub const HF_URI_SCHEME: &str = "hf://";

/// Validates a HuggingFace repo id (`org/name`).
///
/// Requires exactly two non-empty segments drawn from `[A-Za-z0-9._-]`. The
/// allowlist deliberately excludes `@`, whitespace, and every shell
/// metacharacter, so a validated repo is safe to embed in the rendered batch
/// script and a repo cannot smuggle a second `@rev` past validation.
///
/// # Errors
/// Returns an error when the repo is not exactly `org/name` or contains a
/// disallowed character.
pub fn validate_hf_repo(repo: &str) -> Result<()> {
    let segments: Vec<&str> = repo.split('/').collect();
    if segments.len() != 2 || segments.iter().any(|s| s.is_empty()) {
        bail!("HuggingFace repo must be 'org/name', got '{repo}'");
    }
    if !repo
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '/'))
    {
        bail!(
            "HuggingFace repo '{repo}' may only contain letters, digits, '-', '_', '.', and a single '/'"
        );
    }
    Ok(())
}

/// Validates that a revision is an immutable pin.
///
/// Accepts only a commit-SHA-shaped hex token (>= 7 hex chars) or an explicit
/// version-looking tag (`v?N(.N)*` with an optional `-` pre-release suffix of
/// `[A-Za-z0-9.-]`). Branch names and other floating refs are rejected for
/// reproducibility, and every accepted shape is free of shell metacharacters by
/// construction.
///
/// # Errors
/// Returns an error when the revision is empty or not an immutable pin.
pub fn validate_hf_revision(revision: &str) -> Result<()> {
    if revision.is_empty() {
        bail!("HuggingFace revision must be a non-empty immutable pin");
    }
    if !is_immutable_revision(revision) {
        bail!(
            "HuggingFace revision '{revision}' is not an immutable pin; use a commit SHA (>= 7 hex chars) or an explicit version tag (e.g. 'v1.2.0'), not a branch/floating ref"
        );
    }
    Ok(())
}

/// Whether a revision is an immutable pin (commit SHA or explicit version tag).
fn is_immutable_revision(revision: &str) -> bool {
    is_commit_sha(revision) || is_version_tag(revision)
}

/// A commit-SHA-shaped token: all hex, at least 7 chars (short or full SHA).
fn is_commit_sha(s: &str) -> bool {
    s.len() >= 7 && s.chars().all(|c| c.is_ascii_hexdigit())
}

/// An explicit version-looking tag: optional `v`, a numeric `N(.N)*` core, and
/// an optional `-` pre-release suffix of `[A-Za-z0-9.-]`.
fn is_version_tag(s: &str) -> bool {
    let core = s.strip_prefix('v').unwrap_or(s);
    let (numeric, suffix) = match core.split_once('-') {
        Some((numeric, rest)) => (numeric, Some(rest)),
        None => (core, None),
    };
    if numeric.is_empty()
        || !numeric.chars().next().is_some_and(|c| c.is_ascii_digit())
        || !numeric.chars().all(|c| c.is_ascii_digit() || c == '.')
    {
        return false;
    }
    match suffix {
        None => true,
        Some(suffix) => {
            !suffix.is_empty()
                && suffix
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
        }
    }
}

pub(crate) enum MountParts<'a> {
    HostContainer {
        host: &'a str,
        container: &'a str,
        mode: Option<&'a str>,
    },
    UnsupportedMode(&'a str),
    InvalidShape,
}

pub(crate) fn split_mount_parts(value: &str) -> MountParts<'_> {
    let parts = value.split(':').collect::<Vec<_>>();
    match parts.as_slice() {
        [host, container] => MountParts::HostContainer {
            host,
            container,
            mode: None,
        },
        [host, container, mode @ ("ro" | "rw")] => MountParts::HostContainer {
            host,
            container,
            mode: Some(mode),
        },
        [_, _, mode] => MountParts::UnsupportedMode(mode),
        _ => MountParts::InvalidShape,
    }
}

pub(crate) fn parse_node_index_ranges(value: &str, label: &str) -> Result<Vec<(u32, u32)>> {
    if value.trim().is_empty() {
        bail!("{label} must not be empty");
    }

    let mut ranges = Vec::new();
    for part in value.split(',') {
        let part = part.trim();
        if part.is_empty() {
            bail!("{label} contains an empty range segment");
        }
        let (start, end) = match part.split_once('-') {
            Some((start, end)) => (start.trim(), end.trim()),
            None => (part, part),
        };
        if start.is_empty() || end.is_empty() {
            bail!("{label} contains an incomplete range '{part}'");
        }
        let start = start
            .parse::<u32>()
            .with_context(|| format!("{label} contains invalid node index '{start}'"))?;
        let end = end
            .parse::<u32>()
            .with_context(|| format!("{label} contains invalid node index '{end}'"))?;
        if end < start {
            bail!("{label} contains descending range '{part}'");
        }
        ranges.push((start, end));
    }
    Ok(ranges)
}

pub(crate) fn resolve_node_index_expr(
    value: &str,
    allocation_nodes: u32,
    label: &str,
) -> Result<Vec<u32>> {
    let mut indices = BTreeSet::new();
    for (start, end) in parse_node_index_ranges(value, label)? {
        if end >= allocation_nodes {
            bail!(
                "{label} references node index {end}, but the allocation only has {} node(s)",
                allocation_nodes
            );
        }
        for index in start..=end {
            indices.insert(index);
        }
    }
    Ok(indices.into_iter().collect())
}

pub(crate) fn artifact_cache_key(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    hex::encode(hasher.finalize())
}

/// Returns a short (up to 16-byte) UTF-8-safe prefix of a digest string
/// without panicking on short or multi-byte inputs.
pub(crate) fn short_digest_prefix(hash: &str) -> &str {
    let end = hash.floor_char_boundary(16);
    &hash[..end]
}

pub(crate) fn artifact_filename_token(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

pub(crate) fn ascii_identifier_start(ch: char) -> bool {
    ch == '_' || ch.is_ascii_alphabetic()
}

pub(crate) fn ascii_identifier_continue(ch: char) -> bool {
    ch == '_' || ch.is_ascii_alphanumeric()
}

pub(crate) fn is_ascii_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    chars.next().is_some_and(ascii_identifier_start) && chars.all(ascii_identifier_continue)
}

/// Expected `sbatch` acknowledgement format for [`parse_sbatch_ack`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SbatchAckMode {
    /// Human-readable `Submitted batch job <digits>` acknowledgement anywhere in the output.
    Human,
    /// `sbatch --parsable` output (`<digits>` or `<digits>;<cluster>` on its own line).
    Parsable,
    /// Complete acknowledgement line: either `Submitted batch job <digits>`
    /// (optionally followed by `on cluster <name>`) or `--parsable` `<digits>`
    /// / `<digits>;<cluster>`. When `complete_stream` is `false`, an
    /// unterminated trailing line is ignored because digits may still be in
    /// flight.
    AnyCompleteLine { complete_stream: bool },
}

fn is_numeric_job_id(token: &str) -> bool {
    !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_digit())
}

fn parse_parsable_sbatch_line(line: &str) -> Option<&str> {
    let trimmed = line.trim();
    let candidate = trimmed.split_once(';').map_or(trimmed, |(id, _)| id);
    is_numeric_job_id(candidate).then_some(candidate)
}

fn parse_human_sbatch_marker(text: &str) -> Option<&str> {
    const MARKER: &str = "Submitted batch job ";
    let rest = &text[text.find(MARKER)? + MARKER.len()..];
    let len = rest
        .chars()
        .take_while(|ch| ch.is_ascii_digit())
        .map(char::len_utf8)
        .sum::<usize>();
    (len > 0).then(|| &rest[..len])
}

fn parse_complete_sbatch_ack_line(line: &str) -> Option<&str> {
    let tokens = line.split_whitespace().collect::<Vec<_>>();
    match tokens.as_slice() {
        ["Submitted", "batch", "job", id]
        | ["Submitted", "batch", "job", id, "on", "cluster", _]
            if is_numeric_job_id(id) =>
        {
            Some(id)
        }
        [parsable] => parse_parsable_sbatch_line(parsable),
        _ => None,
    }
}

/// Canonical `sbatch` job-ID acknowledgement parser shared by submission,
/// shared-filesystem probes, and doctor smoke probes.
pub(crate) fn parse_sbatch_ack(text: &str, mode: SbatchAckMode) -> Option<&str> {
    match mode {
        SbatchAckMode::Human => parse_human_sbatch_marker(text),
        SbatchAckMode::Parsable => text.lines().find_map(parse_parsable_sbatch_line),
        SbatchAckMode::AnyCompleteLine { complete_stream } => {
            let complete = if complete_stream {
                text
            } else {
                &text[..text.rfind('\n')?]
            };
            complete.lines().find_map(parse_complete_sbatch_ack_line)
        }
    }
}

pub(crate) fn extract_human_sbatch_job_id(text: &str) -> Option<&str> {
    parse_sbatch_ack(text, SbatchAckMode::Human)
}

pub(crate) fn registry_host_for_remote(remote: &str) -> String {
    let without_scheme = remote.split("://").nth(1).unwrap_or(remote);
    if let Some((host, _)) = without_scheme.split_once('#') {
        return host.to_string();
    }

    let has_path_component = without_scheme.contains('/');
    if !has_path_component {
        return "registry-1.docker.io".to_string();
    }

    let first = without_scheme.split('/').next().unwrap_or(without_scheme);
    if first == "localhost" || first.contains('.') || first.contains(':') {
        first.to_string()
    } else {
        "registry-1.docker.io".to_string()
    }
}

pub(crate) fn service_token(value: &str) -> String {
    let mut token = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() {
            token.push(byte as char);
        } else {
            token.push_str(&format!("_x{byte:02x}_"));
        }
    }
    token
}

pub(crate) fn service_step_name(value: &str) -> String {
    format!("hpc-compose:{}", service_token(value))
}

/// Formats energy in Watt-hours using magnitude-adapted precision:
/// `< 10.0 Wh` -> two decimals (`5.25 Wh`), `10.0..1000.0 Wh` -> one decimal
/// (`42.5 Wh`), and `>= 1000.0 Wh` -> two-decimal kilowatt-hours (`1.23 kWh`).
/// Non-finite and negative values render as `"—"`.
#[allow(dead_code)] // Consumed by presentation surfaces once wired in the follow-up batch.
#[must_use]
pub(crate) fn format_energy_wh(wh: f64) -> String {
    if !wh.is_finite() || wh < 0.0 {
        return "—".to_string();
    }
    // Clear negative zero so `-0.0` never formats as `-0.00 Wh`.
    let wh = wh.abs();
    if wh >= 1000.0 {
        format!("{:.2} kWh", wh / 1000.0)
    } else if wh >= 10.0 {
        format!("{wh:.1} Wh")
    } else {
        format!("{wh:.2} Wh")
    }
}

/// Truncates `text` to at most `max_chars` Unicode scalar values by replacing
/// its middle with `'…'` so both ends remain readable.
#[allow(dead_code)] // Consumed by presentation surfaces once wired in the follow-up batch.
#[must_use]
pub(crate) fn middle_ellipsis(text: &str, max_chars: usize) -> String {
    let len = text.chars().count();
    if len <= max_chars {
        return text.to_string();
    }
    if max_chars == 0 {
        return String::new();
    }
    let kept = max_chars - 1;
    let head = kept.div_ceil(2);
    let tail = kept - head;
    text.chars()
        .take(head)
        .chain(std::iter::once('…'))
        .chain(text.chars().skip(len - tail))
        .collect()
}

/// Encodes `input` using standard RFC 4648 base64 with `=` padding.
#[allow(dead_code)] // Consumed by presentation surfaces once wired in the follow-up batch.
#[must_use]
pub(crate) fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
pub(crate) const ARTIFACT_FILENAME_TOKEN_CASES: &[(&str, &str)] = &[
    ("", ""),
    ("safe-AZ_09", "safe-AZ_09"),
    ("svc/name", "svc_name"),
    ("svc.name", "svc_name"),
    ("svc name\tpart", "svc_name_part"),
    ("svc///name...end", "svc___name___end"),
    ("café🙂", "caf__"),
    (
        "long-name_0123456789-long-name_0123456789-long-name_0123456789-long-name_0123456789/terminal",
        "long-name_0123456789-long-name_0123456789-long-name_0123456789-long-name_0123456789_terminal",
    ),
];

#[cfg(test)]
pub(crate) const ASCII_IDENTIFIER_NAME_CASES: &[(&str, bool)] = &[
    ("", false),
    ("_", true),
    ("A", true),
    ("z", true),
    ("_A0", true),
    ("A_Z9", true),
    ("0A", false),
    ("A-B", false),
    ("A.B", false),
    ("A B", false),
    ("A\tB", false),
    ("é", false),
    ("Aé", false),
    ("🙂", false),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_mount_parts_classifies_shapes() {
        assert!(matches!(
            split_mount_parts("/h:/c"),
            MountParts::HostContainer { mode: None, .. }
        ));
        assert!(matches!(
            split_mount_parts("/h:/c:ro"),
            MountParts::HostContainer {
                mode: Some("ro"),
                ..
            }
        ));
        assert!(matches!(
            split_mount_parts("/h:/c:rw"),
            MountParts::HostContainer {
                mode: Some("rw"),
                ..
            }
        ));
        assert!(matches!(
            split_mount_parts("/h:/c:rx"),
            MountParts::UnsupportedMode("rx")
        ));
        assert!(matches!(
            split_mount_parts("/host-only"),
            MountParts::InvalidShape
        ));
        assert!(matches!(
            split_mount_parts("a:b:c:d"),
            MountParts::InvalidShape
        ));
    }

    #[test]
    fn parse_node_index_ranges_parses_and_rejects() {
        assert_eq!(
            parse_node_index_ranges("0,2-3", "nodes").unwrap(),
            vec![(0, 0), (2, 3)]
        );
        for (input, needle) in [
            ("  ", "must not be empty"),
            ("0,,1", "empty range segment"),
            ("1-", "incomplete range"),
            ("a", "invalid node index"),
            ("3-1", "descending range"),
        ] {
            let err = parse_node_index_ranges(input, "nodes")
                .unwrap_err()
                .to_string();
            assert!(err.contains(needle), "for {input:?} got: {err}");
        }
    }

    #[test]
    fn resolve_node_index_expr_bounds_and_dedups() {
        assert_eq!(
            resolve_node_index_expr("0-2,1", 4, "nodes").unwrap(),
            vec![0, 1, 2]
        );
        let err = resolve_node_index_expr("0-4", 4, "nodes")
            .unwrap_err()
            .to_string();
        assert!(err.contains("only has 4 node(s)"), "got: {err}");
    }

    #[test]
    fn cache_key_separates_parts_and_digest_prefix_is_16() {
        assert_ne!(
            artifact_cache_key(&["x", "y"]),
            artifact_cache_key(&["x", "z"])
        );
        // The NUL separator prevents the classic concatenation collision.
        assert_ne!(
            artifact_cache_key(&["ab", "c"]),
            artifact_cache_key(&["a", "bc"])
        );
        assert_eq!(short_digest_prefix(&artifact_cache_key(&["x"])).len(), 16);
    }

    #[test]
    fn short_digest_prefix_is_panic_free_on_short_and_multibyte_inputs() {
        assert_eq!(short_digest_prefix(""), "");
        assert_eq!(short_digest_prefix("abc"), "abc");
        assert_eq!(short_digest_prefix("0123456789abcdef"), "0123456789abcdef");
        assert_eq!(
            short_digest_prefix("0123456789abcdef0123"),
            "0123456789abcdef"
        );
        // 15 ASCII bytes + 2-byte UTF-8 char straddling byte index 16.
        assert_eq!(short_digest_prefix("0123456789abcdeé"), "0123456789abcde");
        // Pure multi-byte input (4 bytes each): 4 chars == 16 bytes.
        let emojis = "🔥".repeat(6);
        assert_eq!(short_digest_prefix(&emojis), "🔥🔥🔥🔥");
        // 3-byte chars: 5 chars == 15 bytes (6th straddles byte 16).
        let cjk = "漢".repeat(8);
        assert_eq!(short_digest_prefix(&cjk), "漢漢漢漢漢");
    }

    #[test]
    fn artifact_filename_token_preserves_exact_character_mapping() {
        for &(input, expected) in ARTIFACT_FILENAME_TOKEN_CASES {
            assert_eq!(artifact_filename_token(input), expected, "input {input:?}");
        }
    }

    #[test]
    fn ascii_identifier_predicates_preserve_exact_grammar() {
        for &(input, expected) in ASCII_IDENTIFIER_NAME_CASES {
            assert_eq!(is_ascii_identifier(input), expected, "input {input:?}");
        }

        for ch in ['_', 'A', 'z'] {
            assert!(ascii_identifier_start(ch), "start {ch:?}");
            assert!(ascii_identifier_continue(ch), "continue {ch:?}");
        }
        for ch in ['0', '9'] {
            assert!(!ascii_identifier_start(ch), "start {ch:?}");
            assert!(ascii_identifier_continue(ch), "continue {ch:?}");
        }
        for ch in ['-', '.', 'é', '🙂'] {
            assert!(!ascii_identifier_start(ch), "start {ch:?}");
            assert!(!ascii_identifier_continue(ch), "continue {ch:?}");
        }
    }

    #[test]
    fn human_sbatch_job_id_preserves_exact_marker_policy() {
        let cases = [
            ("Submitted batch job 12345\n", Some("12345")),
            (" \tSubmitted batch job 42 \t", Some("42")),
            ("Submitted batch job  42", None),
            ("submitted batch job 7", None),
            ("banner\nSubmitted batch job 81\nfooter", Some("81")),
            (
                "Reservation 7 active\nSubmitted batch job 13579",
                Some("13579"),
            ),
            ("Submitted batch job 42 (cluster=gpu)", Some("42")),
            ("Submitted batch job nope\nSubmitted batch job 99", None),
            ("", None),
            ("   \n  ", None),
            ("préface 🙂\nSubmitted batch job 314終", Some("314")),
            ("Submitted batch job １２３", None),
            ("no submission marker 123", None),
            ("Submitted batch job 12345\nnodes 8", Some("12345")),
        ];

        for (input, expected) in cases {
            assert_eq!(
                extract_human_sbatch_job_id(input),
                expected,
                "input {input:?}"
            );
            assert_eq!(
                parse_sbatch_ack(input, SbatchAckMode::Human),
                expected,
                "human ack input {input:?}"
            );
        }
    }

    #[test]
    fn parse_sbatch_ack_handles_parsable_and_streaming_complete_lines() {
        assert_eq!(
            parse_sbatch_ack("999;test-cluster\n", SbatchAckMode::Parsable),
            Some("999")
        );
        assert_eq!(
            parse_sbatch_ack("warning line\n4711\n", SbatchAckMode::Parsable),
            Some("4711")
        );
        assert_eq!(
            parse_sbatch_ack("Submitted batch job 99\n", SbatchAckMode::Parsable),
            None
        );

        assert_eq!(
            parse_sbatch_ack(
                "Submitted batch job 987\n",
                SbatchAckMode::AnyCompleteLine {
                    complete_stream: false
                }
            ),
            Some("987")
        );
        assert_eq!(
            parse_sbatch_ack(
                "Submitted batch job 55 on cluster alpha\n",
                SbatchAckMode::AnyCompleteLine {
                    complete_stream: false
                }
            ),
            Some("55")
        );
        assert_eq!(
            parse_sbatch_ack(
                "4711;alpha\n",
                SbatchAckMode::AnyCompleteLine {
                    complete_stream: false
                }
            ),
            Some("4711")
        );
        assert_eq!(
            parse_sbatch_ack(
                "Submitted batch job 12",
                SbatchAckMode::AnyCompleteLine {
                    complete_stream: false
                }
            ),
            None
        );
        assert_eq!(
            parse_sbatch_ack(
                "Submitted batch job 12",
                SbatchAckMode::AnyCompleteLine {
                    complete_stream: true
                }
            ),
            Some("12")
        );
        assert_eq!(
            parse_sbatch_ack(
                "sbatch: error: QOSMaxSubmitJobPerUserLimit 64\n",
                SbatchAckMode::AnyCompleteLine {
                    complete_stream: true
                }
            ),
            None
        );
    }

    #[test]
    fn registry_host_policy_preserves_defaults_separators_and_explicit_hosts() {
        let cases = [
            ("docker://redis:7", "registry-1.docker.io"),
            ("docker://library/redis:7", "registry-1.docker.io"),
            ("redis:7", "registry-1.docker.io"),
            ("docker://ghcr.io/acme/app:1", "ghcr.io"),
            (
                "docker://registry.scc.kit.edu#proj/app:latest",
                "registry.scc.kit.edu",
            ),
            ("docker://localhost:5000/app:latest", "localhost:5000"),
            ("podman://myhost:5000/app:latest", "myhost:5000"),
        ];

        for (remote, expected) in cases {
            assert_eq!(
                registry_host_for_remote(remote),
                expected,
                "remote {remote:?}"
            );
        }
    }

    #[test]
    fn service_identity_encodes_non_alphanumeric_utf8_bytes() {
        assert_eq!(service_token("api.worker-1"), "api_x2e_worker_x2d_1");
        assert_eq!(service_token("café"), "caf_xc3__xa9_");
        assert_eq!(service_token("_"), "_x5f_");
        assert_eq!(service_token(""), "");
        assert_eq!(
            service_step_name("api.worker-1"),
            "hpc-compose:api_x2e_worker_x2d_1"
        );
    }

    #[test]
    fn format_energy_wh_applies_magnitude_precision_and_handles_invalid_inputs() {
        assert_eq!(format_energy_wh(0.0), "0.00 Wh");
        assert_eq!(format_energy_wh(-0.0), "0.00 Wh");
        assert_eq!(format_energy_wh(5.25), "5.25 Wh");
        assert_eq!(format_energy_wh(9.99), "9.99 Wh");
        assert_eq!(format_energy_wh(10.0), "10.0 Wh");
        assert_eq!(format_energy_wh(42.5), "42.5 Wh");
        assert_eq!(format_energy_wh(340.24), "340.2 Wh");
        assert_eq!(format_energy_wh(999.94), "999.9 Wh");
        assert_eq!(format_energy_wh(1000.0), "1.00 kWh");
        assert_eq!(format_energy_wh(1234.0), "1.23 kWh");
        assert_eq!(format_energy_wh(1250.0), "1.25 kWh");
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01, -100.0] {
            assert_eq!(format_energy_wh(invalid), "—", "input {invalid:?}");
        }
    }

    #[test]
    fn middle_ellipsis_preserves_both_ends_and_unicode_boundaries() {
        assert_eq!(middle_ellipsis("abcdefghij", 10), "abcdefghij");
        assert_eq!(middle_ellipsis("short", 16), "short");
        assert_eq!(middle_ellipsis("abcdefghij", 6), "abc…ij");
        assert_eq!(middle_ellipsis("abcdefghij", 5), "ab…ij");
        assert_eq!(middle_ellipsis("inference-gateway", 16), "inferenc…gateway");
        assert_eq!(middle_ellipsis("abcdefghij", 2), "a…");
        assert_eq!(middle_ellipsis("abcdefghij", 1), "…");
        assert_eq!(middle_ellipsis("abcdefghij", 0), "");
        assert_eq!(middle_ellipsis("knoten-äöü-07", 8), "knot…-07");
    }

    #[test]
    fn base64_encode_matches_rfc4648_test_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_encode(&[0xff, 0xef, 0x00]), "/+8A");
    }
}
