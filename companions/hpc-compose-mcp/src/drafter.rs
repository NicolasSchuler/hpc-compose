//! Deterministic local self-verification and caching for drafted
//! `slurm.phases` and `extract:` rules.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Cursor, Write};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use regex::RegexBuilder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::hex::encode_hex;
use crate::policy::{
    MAX_EXTRACT_SCAN_BYTES, MAX_EXTRACT_SERIES_POINTS, validate_ident, verify_compiled_argv,
};
use crate::process::run_command_bounded;

const REGEX_SIZE_LIMIT_BYTES: usize = 1 << 20;
const MAX_PHASE_DRAFT_LINE_BYTES: usize = 64 * 1024;
const MAX_PHASE_NAME_LEN: usize = 64;
const CACHE_STEM_HEX_BYTES: usize = 16;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DraftCacheKey {
    pub(crate) image_digest: String,
    pub(crate) command_sha256: String,
}

impl DraftCacheKey {
    #[must_use]
    pub(crate) fn from_image_and_command(image_digest: &str, command: &str) -> Self {
        let mut h = Sha256::new();
        h.update(command.as_bytes());
        Self {
            image_digest: image_digest.to_string(),
            command_sha256: encode_hex(&h.finalize()),
        }
    }

    #[must_use]
    pub(crate) fn file_stem(&self) -> String {
        let mut h = Sha256::new();
        h.update(self.image_digest.as_bytes());
        h.update(b"|");
        h.update(self.command_sha256.as_bytes());
        let digest = h.finalize();
        encode_hex(&digest[..CACHE_STEM_HEX_BYTES])
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExtractLimits {
    pub(crate) max_bytes: usize,
    pub(crate) max_points: usize,
}

impl ExtractLimits {
    pub(crate) const MCP_DEFAULT: Self = Self {
        max_bytes: MAX_EXTRACT_SCAN_BYTES,
        max_points: MAX_EXTRACT_SERIES_POINTS,
    };
    pub(crate) const UNBOUNDED: Self = Self {
        max_bytes: usize::MAX / 2,
        max_points: usize::MAX,
    };
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct ExtractRuleSpec {
    pub(crate) name: String,
    pub(crate) service: String,
    pub(crate) pattern: String,
    #[serde(default = "default_value_group")]
    pub(crate) value_group: usize,
    #[serde(default)]
    pub(crate) x_group: Option<usize>,
    #[serde(default)]
    pub(crate) unit: Option<String>,
    #[serde(default)]
    pub(crate) monotone: bool,
}

fn default_value_group() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct ExtractedPoint {
    pub(crate) line_no: usize,
    pub(crate) x: f64,
    pub(crate) value: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct ExtractSeriesResult {
    pub(crate) rule_name: String,
    pub(crate) matched_count: usize,
    pub(crate) monotone_x: bool,
    pub(crate) series: Vec<ExtractedPoint>,
    pub(crate) value_min: Option<f64>,
    pub(crate) value_max: Option<f64>,
    pub(crate) value_last: Option<f64>,
    #[serde(default)]
    pub(crate) truncated: bool,
}

/// Runs a bounded streaming deterministic linear-time Rust `regex` extraction
/// over `reader`, applying `scrub_line` before matching and enforcing both
/// byte and point caps in `limits`.
pub(crate) fn run_extract_rule_bounded<R, F>(
    reader: R,
    rule: &ExtractRuleSpec,
    limits: ExtractLimits,
    scrub_line: F,
) -> Result<ExtractSeriesResult>
where
    R: BufRead,
    F: Fn(&str) -> String,
{
    let re = RegexBuilder::new(&rule.pattern)
        .size_limit(REGEX_SIZE_LIMIT_BYTES)
        .build()
        .with_context(|| format!("invalid linear-time regex '{}'", rule.pattern))?;
    if rule.value_group == 0 || rule.value_group >= re.captures_len() {
        bail!(
            "extract rule '{}' value_group {} is out of range (regex has {} capture group(s))",
            rule.name,
            rule.value_group,
            re.captures_len().saturating_sub(1)
        );
    }
    if let Some(xg) = rule.x_group
        && (xg == 0 || xg >= re.captures_len())
    {
        bail!(
            "extract rule '{}' x_group {} is out of range (regex has {} capture group(s))",
            rule.name,
            xg,
            re.captures_len().saturating_sub(1)
        );
    }

    let mut series = Vec::new();
    let mut monotone_x = true;
    let mut prev_x: Option<f64> = None;
    let mut truncated = false;
    let mut total_bytes = 0usize;
    let mut line_no = 0usize;

    let mut limited = reader.take((limits.max_bytes as u64).saturating_add(1));
    let mut buf = Vec::new();
    loop {
        buf.clear();
        let n = limited.read_until(b'\n', &mut buf)?;
        if n == 0 {
            break;
        }
        if total_bytes.saturating_add(n) > limits.max_bytes {
            truncated = true;
            break;
        }
        total_bytes = total_bytes.saturating_add(n);
        line_no += 1;

        while matches!(buf.last(), Some(b'\n' | b'\r')) {
            buf.pop();
        }
        let raw_line = String::from_utf8_lossy(&buf);
        let line = scrub_line(&raw_line);
        if let Some(caps) = re.captures(&line)
            && let Some(value) = caps
                .get(rule.value_group)
                .and_then(|m| m.as_str().parse::<f64>().ok())
                .filter(|v| v.is_finite())
        {
            let x_opt = match rule.x_group {
                Some(xg) => caps
                    .get(xg)
                    .and_then(|m| m.as_str().parse::<f64>().ok())
                    .filter(|v| v.is_finite()),
                None => Some(line_no as f64),
            };
            if let Some(x) = x_opt {
                if series.len() >= limits.max_points {
                    truncated = true;
                    break;
                }
                if let Some(px) = prev_x
                    && x < px
                {
                    monotone_x = false;
                }
                prev_x = Some(x);
                series.push(ExtractedPoint { line_no, x, value });
            }
        }
    }

    let value_min = series.iter().map(|p| p.value).reduce(f64::min);
    let value_max = series.iter().map(|p| p.value).reduce(f64::max);
    let value_last = series.last().map(|p| p.value);
    Ok(ExtractSeriesResult {
        rule_name: rule.name.clone(),
        matched_count: series.len(),
        monotone_x,
        series,
        value_min,
        value_max,
        value_last,
        truncated,
    })
}

/// Runs a deterministic linear-time Rust `regex` extraction over `log_text`
/// returning ONLY numeric series points (zero raw log prose leaves this tool).
fn run_extract_rule(rule: &ExtractRuleSpec, log_text: &str) -> Result<ExtractSeriesResult> {
    run_extract_rule_bounded(
        Cursor::new(log_text.as_bytes()),
        rule,
        ExtractLimits::UNBOUNDED,
        str::to_string,
    )
}

/// Self-verifies an `extract:` rule against `log_text` (non-empty matches and
/// monotonicity when `rule.monotone == true`).
pub(crate) fn verify_extract_draft(
    rule: &ExtractRuleSpec,
    log_text: &str,
) -> Result<ExtractSeriesResult> {
    let res = run_extract_rule(rule, log_text)?;
    if res.matched_count == 0 {
        bail!(
            "extract draft '{}' matched 0 lines in target log",
            rule.name
        );
    }
    if rule.monotone && !res.monotone_x {
        bail!(
            "extract draft '{}' failed monotonicity check on x-axis",
            rule.name
        );
    }
    Ok(res)
}

/// Validates a `type: log` phase trigger pattern against the **POSIX ERE ∩ Rust
/// `regex` linear-time common subset** so in-job `LC_ALL=C grep -E` and local
/// `hpc-compose doctor phases --log-file` agree identically.
fn validate_portable_phase_ere(pattern: &str, field: &str) -> Result<()> {
    if pattern.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    if pattern.contains('\0') {
        bail!("{field} must not contain null bytes");
    }
    if pattern.contains('\n') || pattern.contains('\r') {
        bail!("{field} must not contain line breaks");
    }

    let chars: Vec<char> = pattern.chars().collect();
    let len = chars.len();
    let mut i = 0;
    let mut in_bracket = false;
    let mut bracket_start = 0;

    while i < len {
        let ch = chars[i];
        if in_bracket {
            if ch == '[' {
                if i + 1 < len && chars[i + 1] == ':' {
                    // POSIX bracket class such as [:digit:] or [:space:].
                    let mut j = i + 2;
                    while j + 1 < len && !(chars[j] == ':' && chars[j + 1] == ']') {
                        j += 1;
                    }
                    if j + 1 >= len {
                        bail!("{field} has an unclosed POSIX character class '[:...'");
                    }
                    let class_name: String = chars[i + 2..j].iter().collect();
                    if !matches!(
                        class_name.as_str(),
                        "alnum"
                            | "alpha"
                            | "blank"
                            | "cntrl"
                            | "digit"
                            | "graph"
                            | "lower"
                            | "print"
                            | "punct"
                            | "space"
                            | "upper"
                            | "xdigit"
                    ) {
                        bail!(
                            "{field} uses POSIX character class '[:{class_name}:]' which is not a standard portable POSIX ERE class"
                        );
                    }
                    i = j + 2;
                    continue;
                }
                bail!(
                    "{field} uses nested '[' inside a character class '[...]' which differs between POSIX ERE (grep -E) and Rust regex; only POSIX '[:class:]' classes are allowed inside '[...]'"
                );
            }
            if ch == '\\' {
                bail!(
                    "{field} uses '\\' inside a character class '[...]' which is a literal backslash in POSIX ERE (grep -E) but an escape in Rust regex; place literal '-' at the start/end or use standard POSIX classes like '[:space:]'"
                );
            }
            if i + 1 < len
                && ((ch == '&' && chars[i + 1] == '&')
                    || (ch == '-' && chars[i + 1] == '-')
                    || (ch == '~' && chars[i + 1] == '~'))
            {
                bail!(
                    "{field} uses '{ch}{ch}' inside a character class '[...]' which is a set operator in Rust regex but literal characters in POSIX ERE (grep -E)"
                );
            }
            if ch == ']' && i > bracket_start {
                in_bracket = false;
            }
            i += 1;
            continue;
        }

        if ch == '[' {
            in_bracket = true;
            bracket_start = i + 1;
            if bracket_start < len && chars[bracket_start] == '^' {
                bracket_start += 1;
            }
            i += 1;
            continue;
        }

        if ch == '\\' {
            if i + 1 >= len {
                bail!("{field} has a trailing backslash");
            }
            reject_non_portable_escape(chars[i + 1], field)?;
            i += 2;
            continue;
        }

        if ch == '(' && i + 1 < len && chars[i + 1] == '?' {
            bail!(
                "{field} uses PCRE group syntax '(?...' which is not portable to POSIX ERE (grep -E); use standard ERE groups '(...)'"
            );
        }

        if matches!(ch, '*' | '+' | '?' | '}') && i + 1 < len && chars[i + 1] == '?' {
            bail!(
                "{field} uses non-greedy quantifier '{ch}?' which is not supported in POSIX ERE (grep -E); use greedy quantifiers or negated character classes like '[^ ]+'"
            );
        }

        i += 1;
    }

    RegexBuilder::new(pattern)
        .size_limit(REGEX_SIZE_LIMIT_BYTES)
        .build()
        .with_context(|| format!("{field} is not a valid portable POSIX ERE / Rust regex"))?;
    Ok(())
}

fn reject_non_portable_escape(next: char, field: &str) -> Result<()> {
    match next {
        'd' | 'D' => bail!(
            "{field} uses '\\{next}' which is not portable to POSIX ERE (grep -E); use '[0-9]' or '[^0-9]'"
        ),
        'w' | 'W' => bail!(
            "{field} uses '\\{next}' which is not portable to POSIX ERE (grep -E); use '[A-Za-z0-9_]' or '[^A-Za-z0-9_]'"
        ),
        's' | 'S' => bail!(
            "{field} uses '\\{next}' which is not portable to POSIX ERE (grep -E); use '[[:space:]]' or '[^[:space:]]'"
        ),
        'b' | 'B' | 'A' | 'z' | 'Z' => bail!(
            "{field} uses anchor escape '\\{next}' which is not portable to POSIX ERE (grep -E); use '^', '$', or explicit separators"
        ),
        '0'..='9' => bail!(
            "{field} uses backreference/octal escape '\\{next}' which is unsupported in POSIX ERE / Rust regex"
        ),
        'p' | 'P' | 'x' | 'u' | 'U' | 'n' | 'r' | 't' => bail!(
            "{field} uses escape '\\{next}' which is not portable across POSIX ERE (grep -E) implementations"
        ),
        c if c.is_ascii_alphabetic() => bail!(
            "{field} uses escape '\\{c}' which is not portable across POSIX ERE (grep -E) and Rust regex"
        ),
        _ => Ok(()),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct PhaseTriggerDraft {
    pub(crate) name: String,
    pub(crate) pattern: String,
}

/// Optional `hpc-compose doctor phases` target used to cross-check a phase draft.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DoctorCheckTarget<'a> {
    pub(crate) hpc_compose_bin: &'a str,
    pub(crate) compose_spec: &'a Path,
    pub(crate) timeout: Duration,
}

impl<'a> DoctorCheckTarget<'a> {
    pub(crate) fn from_optional(
        hpc_compose_bin: Option<&'a str>,
        compose_spec: Option<&'a Path>,
        timeout: Duration,
    ) -> Result<Option<Self>> {
        match (hpc_compose_bin, compose_spec) {
            (None, None) => Ok(None),
            (Some(bin), Some(spec)) => Ok(Some(Self {
                hpc_compose_bin: bin,
                compose_spec: spec,
                timeout,
            })),
            _ => bail!("doctor phases verification requires both hpc_compose_bin and compose_spec"),
        }
    }
}

/// Parameters controlling [`verify_phases_draft`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct PhaseDraftOptions<'a> {
    pub(crate) service: &'a str,
    pub(crate) log_path: &'a Path,
    pub(crate) doctor: Option<DoctorCheckTarget<'a>>,
}

/// Structured outcome returned by bounded `hpc-compose doctor phases` verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DoctorVerificationStatus {
    pub(crate) ok: bool,
    pub(crate) detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PhaseDraftVerification {
    pub(crate) verified: bool,
    pub(crate) matched_phases: Vec<String>,
    pub(crate) doctor_status: Option<DoctorVerificationStatus>,
    pub(crate) summary: String,
    pub(crate) canonical_yaml: String,
}

/// Serialize a replacement overlay, so verification and later application
/// both replace any phases from the base project without editing that file.
fn phase_overlay(drafts: &[PhaseTriggerDraft], service: &str) -> Result<String> {
    use serde_norway::value::{Tag, TaggedValue, Value};
    let entries = drafts
        .iter()
        .map(|d| {
            serde_json::json!({
                "name": d.name,
                "enter": {
                    "type": "log",
                    "service": service,
                    "pattern": d.pattern.replace('$', "$$"),
                }
            })
        })
        .collect::<Vec<_>>();
    let phases = Value::Tagged(Box::new(TaggedValue {
        tag: Tag::new("!override"),
        value: serde_norway::to_value(entries)?,
    }));
    let overlay = std::collections::BTreeMap::from([(
        "slurm",
        std::collections::BTreeMap::from([("phases", phases)]),
    )]);
    Ok(serde_norway::to_string(&overlay)?)
}

fn scan_phase_draft_log<R: BufRead>(
    mut reader: R,
    regexes: &[regex::bytes::Regex],
    max_total_bytes: usize,
    max_line_bytes: usize,
) -> Result<Vec<Option<usize>>> {
    let mut first_match: Vec<Option<usize>> = vec![None; regexes.len()];
    let mut remaining_unmatched = regexes.len();
    let mut total_read = 0usize;
    let mut line_idx = 0usize;
    let mut line_buf: Vec<u8> = Vec::new();
    let mut line_overflowed = false;

    while remaining_unmatched > 0 && total_read < max_total_bytes {
        let available = match reader.fill_buf() {
            Ok(slice) => slice,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        };
        if available.is_empty() {
            break;
        }
        let budget = max_total_bytes - total_read;
        let chunk = &available[..available.len().min(budget)];

        let mut consumed = 0usize;
        while consumed < chunk.len() && remaining_unmatched > 0 {
            let rest = &chunk[consumed..];
            if let Some(rel_term) = rest.iter().position(|&b| matches!(b, b'\n' | b'\r')) {
                if !line_overflowed {
                    let room = max_line_bytes.saturating_sub(line_buf.len());
                    line_buf.extend_from_slice(&rest[..rel_term.min(room)]);
                }
                consumed += rel_term + 1;

                if !line_buf.is_empty() && !line_buf.starts_with(b"[hpc-compose] ") {
                    for (slot, re) in first_match.iter_mut().zip(regexes.iter()) {
                        if slot.is_none() && re.is_match(&line_buf) {
                            *slot = Some(line_idx);
                            remaining_unmatched -= 1;
                        }
                    }
                }
                line_buf.clear();
                line_overflowed = false;
                line_idx += 1;
            } else {
                if !line_overflowed {
                    let room = max_line_bytes.saturating_sub(line_buf.len());
                    if rest.len() > room {
                        line_buf.extend_from_slice(&rest[..room]);
                        line_overflowed = true;
                    } else {
                        line_buf.extend_from_slice(rest);
                    }
                }
                consumed += rest.len();
            }
        }

        reader.consume(consumed);
        total_read += consumed;
    }

    Ok(first_match)
}

fn doctor_confirms_draft(
    target: &DoctorCheckTarget<'_>,
    options: &PhaseDraftOptions<'_>,
    overlay: &str,
    expected: &[String],
) -> Result<DoctorVerificationStatus> {
    let mut draft = tempfile::NamedTempFile::new()?;
    draft.write_all(overlay.as_bytes())?;
    draft.flush()?;
    let argv = vec![
        "doctor".into(),
        "phases".into(),
        "-f".into(),
        target.compose_spec.canonicalize()?.display().to_string(),
        "-f".into(),
        draft.path().display().to_string(),
        "--service".into(),
        options.service.to_string(),
        "--log-file".into(),
        options.log_path.canonicalize()?.display().to_string(),
        "--format".into(),
        "json".into(),
    ];
    verify_compiled_argv(&argv)?;

    let mut cmd = Command::new(target.hpc_compose_bin);
    cmd.args(&argv);
    let out = match run_command_bounded(cmd, target.timeout) {
        Ok(out) => out,
        Err(err) => {
            return Ok(DoctorVerificationStatus {
                ok: false,
                detail: format!("failed to execute doctor phases: {err}"),
            });
        }
    };
    if out.timed_out {
        return Ok(DoctorVerificationStatus {
            ok: false,
            detail: format!(
                "doctor phases timed out after {}s",
                target.timeout.as_secs().max(1)
            ),
        });
    }
    let Some(status) = out.status else {
        return Ok(DoctorVerificationStatus {
            ok: false,
            detail: "doctor phases exited without status".to_string(),
        });
    };
    if !status.success() {
        return Ok(DoctorVerificationStatus {
            ok: false,
            detail: format!("doctor phases exited with {status}"),
        });
    }
    let report = match serde_json::from_slice::<serde_json::Value>(&out.stdout) {
        Ok(report) => report,
        Err(err) => {
            return Ok(DoctorVerificationStatus {
                ok: false,
                detail: format!("doctor phases returned invalid JSON: {err}"),
            });
        }
    };
    let Some(transitions) = report["transitions"].as_array() else {
        return Ok(DoctorVerificationStatus {
            ok: false,
            detail: "doctor phases output missing transitions array".to_string(),
        });
    };
    let entered = transitions
        .iter()
        .filter(|t| t["event"] == "entered" && t["trigger_type"] == "log")
        .map(|t| t["phase"].as_str().unwrap_or_default());
    let confirmed = report["schema_version"] == 1
        && report["ok"] == true
        && report["service"] == options.service
        && report["declared_log_phases"] == serde_json::json!(expected)
        && report["unmatched_phases"] == serde_json::json!([])
        && entered.eq(expected.iter().map(String::as_str));
    if confirmed {
        Ok(DoctorVerificationStatus {
            ok: true,
            detail: "confirmed".to_string(),
        })
    } else {
        Ok(DoctorVerificationStatus {
            ok: false,
            detail: "doctor phases did not confirm all expected log transitions".to_string(),
        })
    }
}

/// Check the proposed ordered log triggers and, when requested, ask
/// `hpc-compose doctor phases` to validate the exact serialized draft over
/// the supplied base spec. No project files are overwritten.
pub(crate) fn verify_phases_draft(
    drafts: &[PhaseTriggerDraft],
    options: &PhaseDraftOptions<'_>,
) -> Result<PhaseDraftVerification> {
    if drafts.is_empty() {
        bail!("phase draft list cannot be empty");
    }
    validate_ident("service", options.service)?;
    let mut names = BTreeSet::new();
    for d in drafts {
        if d.name.is_empty()
            || d.name.len() > MAX_PHASE_NAME_LEN
            || d.name == "unattributed"
            || d.name.starts_with('-')
            || !d
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            bail!(
                "invalid phase name. Use at most {MAX_PHASE_NAME_LEN} letters, digits, underscores or hyphens and avoid reserved names"
            );
        }
        if !names.insert(&d.name) {
            bail!("duplicate phase name '{}'", d.name);
        }
        validate_portable_phase_ere(&d.pattern, &format!("phase '{}' pattern", d.name))?;
    }
    let canonical_yaml = phase_overlay(drafts, options.service)?;
    let regexes = drafts
        .iter()
        .map(|d| {
            regex::bytes::RegexBuilder::new(&d.pattern)
                .unicode(false)
                .size_limit(REGEX_SIZE_LIMIT_BYTES)
                .build()
                .with_context(|| format!("invalid phase regex for '{}'", d.name))
        })
        .collect::<Result<Vec<_>>>()?;

    let file = File::open(options.log_path)
        .with_context(|| format!("failed to open log {}", options.log_path.display()))?;
    if !file.metadata()?.is_file() {
        bail!(
            "log path '{}' is not a regular file",
            options.log_path.display()
        );
    }
    let first_matches = scan_phase_draft_log(
        BufReader::new(file),
        &regexes,
        MAX_EXTRACT_SCAN_BYTES,
        MAX_PHASE_DRAFT_LINE_BYTES,
    )?;

    let mut matched = Vec::new();
    let mut last_line_seen = 0usize;
    let mut ordered = true;
    for (d, first_idx) in drafts.iter().zip(first_matches) {
        if let Some(idx) = first_idx {
            if idx < last_line_seen {
                ordered = false;
            }
            last_line_seen = idx;
            matched.push(d.name.clone());
        }
    }

    let doctor_status = match options.doctor.as_ref() {
        None => None,
        Some(target) => Some(doctor_confirms_draft(
            target,
            options,
            &canonical_yaml,
            &matched,
        )?),
    };
    let doctor_failed = doctor_status.as_ref().is_some_and(|status| !status.ok);
    let verified = matched.len() == drafts.len() && ordered && !doctor_failed;
    let summary = match doctor_status.as_ref() {
        Some(status) if status.ok => format!(
            "matched {}/{} phases (ordered={}, doctor_phases_ok=true)",
            matched.len(),
            drafts.len(),
            ordered,
        ),
        Some(status) => format!(
            "matched {}/{} phases (ordered={}, doctor_phases_ok=false: {})",
            matched.len(),
            drafts.len(),
            ordered,
            status.detail,
        ),
        None => format!(
            "matched {}/{} phases (ordered={}, doctor_phases_ok=not_run)",
            matched.len(),
            drafts.len(),
            ordered,
        ),
    };
    Ok(PhaseDraftVerification {
        verified,
        matched_phases: matched,
        doctor_status,
        summary,
        canonical_yaml,
    })
}

pub(crate) fn save_cached_draft(cache_dir: &Path, key: &DraftCacheKey, yaml: &str) -> Result<()> {
    fs::create_dir_all(cache_dir)?;
    let path = cache_dir.join(format!("{}.yaml", key.file_stem()));
    fs::write(path, yaml)?;
    Ok(())
}

#[must_use]
pub(crate) fn load_cached_draft(cache_dir: &Path, key: &DraftCacheKey) -> Option<String> {
    let path = cache_dir.join(format!("{}.yaml", key.file_stem()));
    fs::read_to_string(path).ok()
}

#[cfg(test)]
#[path = "drafter_tests.rs"]
mod tests;
