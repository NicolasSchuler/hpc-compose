//! Deterministic local self-verification and caching for drafted
//! `x-slurm.phases` and `extract:` rules, plus atomic `<job_root>/annotations.jsonl`
//! persistence.

use std::fs::{self, OpenOptions};
use std::io::{BufRead, Cursor, Write};
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail};
use regex::RegexBuilder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::numbers_by_ref::{EvidenceCitation, ProvenanceClass, ToolCallReceipt};
use crate::policy::{validate_ident, verify_compiled_argv};

const REGEX_SIZE_LIMIT_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftCacheKey {
    pub image_digest: String,
    pub command_sha256: String,
}

impl DraftCacheKey {
    #[must_use]
    pub fn from_image_and_command(image_digest: &str, command: &str) -> Self {
        let mut h = Sha256::new();
        h.update(command.as_bytes());
        let cmd_hex: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
        Self {
            image_digest: image_digest.to_string(),
            command_sha256: cmd_hex,
        }
    }

    #[must_use]
    pub fn file_stem(&self) -> String {
        let mut h = Sha256::new();
        h.update(self.image_digest.as_bytes());
        h.update(b"|");
        h.update(self.command_sha256.as_bytes());
        h.finalize()
            .iter()
            .take(16)
            .map(|b| format!("{b:02x}"))
            .collect()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExtractRuleSpec {
    pub name: String,
    pub service: String,
    pub pattern: String,
    #[serde(default = "default_value_group")]
    pub value_group: usize,
    #[serde(default)]
    pub x_group: Option<usize>,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub monotone: bool,
}

fn default_value_group() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExtractedPoint {
    pub line_no: usize,
    pub x: f64,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExtractSeriesResult {
    pub rule_name: String,
    pub matched_count: usize,
    pub monotone_x: bool,
    pub series: Vec<ExtractedPoint>,
    pub value_min: Option<f64>,
    pub value_max: Option<f64>,
    pub value_last: Option<f64>,
    #[serde(default)]
    pub truncated: bool,
}

/// Runs a bounded streaming deterministic linear-time Rust `regex` extraction
/// over `reader`, applying `scrub_line` before matching and enforcing both
/// `max_bytes` and `max_points` caps.
pub fn run_extract_rule_bounded<R, F>(
    reader: R,
    rule: &ExtractRuleSpec,
    max_bytes: usize,
    max_points: usize,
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

    let mut limited = reader.take((max_bytes as u64).saturating_add(1));
    let mut buf = Vec::new();
    loop {
        buf.clear();
        let n = limited.read_until(b'\n', &mut buf)?;
        if n == 0 {
            break;
        }
        if total_bytes.saturating_add(n) > max_bytes {
            let remaining = max_bytes.saturating_sub(total_bytes);
            buf.truncate(remaining);
            truncated = true;
            if remaining == 0 {
                break;
            }
        }
        total_bytes = total_bytes.saturating_add(buf.len());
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
                if series.len() >= max_points {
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
        if truncated {
            break;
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
pub fn run_extract_rule(rule: &ExtractRuleSpec, log_text: &str) -> Result<ExtractSeriesResult> {
    run_extract_rule_bounded(
        Cursor::new(log_text.as_bytes()),
        rule,
        usize::MAX / 2,
        usize::MAX,
        str::to_string,
    )
}

/// Self-verifies an `extract:` rule against `log_text` (non-empty matches and
/// monotonicity when `rule.monotone == true`).
pub fn verify_extract_draft(rule: &ExtractRuleSpec, log_text: &str) -> Result<ExtractSeriesResult> {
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
pub fn validate_portable_phase_ere(pattern: &str, field: &str) -> Result<()> {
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
            if ch == '[' && i + 1 < len && matches!(chars[i + 1], ':' | '.' | '=') {
                // POSIX bracket class such as [:digit:] or [:space:].
                let delim = chars[i + 1];
                i += 2;
                while i + 1 < len && !(chars[i] == delim && chars[i + 1] == ']') {
                    i += 1;
                }
                i = (i + 2).min(len);
                continue;
            }
            if ch == '\\' {
                bail!(
                    "{field} uses '\\' inside bracket expression '[...]', which is literal in POSIX ERE (grep -E) but an escape in Rust regex"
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
pub struct PhaseTriggerDraft {
    pub name: String,
    pub pattern: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PhaseDraftVerification {
    pub verified: bool,
    pub matched_phases: Vec<String>,
    pub summary: String,
    pub canonical_yaml: String,
}

/// Self-verifies drafted `x-slurm.phases` log triggers locally against `log_path`
/// (optionally also delegating to `hpc-compose doctor phases --log-file <PATH>`
/// when `compose_spec` and `hpc_compose_bin` are provided).
pub fn verify_phases_draft(
    drafts: &[PhaseTriggerDraft],
    service: &str,
    log_path: &Path,
    hpc_compose_bin: Option<&str>,
    compose_spec: Option<&Path>,
) -> Result<PhaseDraftVerification> {
    if drafts.is_empty() {
        bail!("phase draft list cannot be empty");
    }
    validate_ident("service", service)?;
    let log_text = fs::read_to_string(log_path)
        .with_context(|| format!("failed to read log {}", log_path.display()))?;

    let mut matched = Vec::new();
    let mut last_line_seen = 0usize;
    let mut ordered = true;
    for d in drafts {
        validate_ident("phase name", &d.name)?;
        validate_portable_phase_ere(&d.pattern, &format!("phase '{}' pattern", d.name))?;
        let re = RegexBuilder::new(&d.pattern)
            .size_limit(REGEX_SIZE_LIMIT_BYTES)
            .build()
            .with_context(|| format!("invalid phase regex '{}' for '{}'", d.pattern, d.name))?;
        if let Some((idx, _)) = log_text
            .lines()
            .enumerate()
            .find(|(_, line)| !line.starts_with("[hpc-compose] ") && re.is_match(line))
        {
            let line_no = idx + 1;
            if line_no < last_line_seen {
                ordered = false;
            }
            last_line_seen = line_no;
            matched.push(d.name.clone());
        }
    }

    let doctor_ok = match (hpc_compose_bin, compose_spec) {
        (None, None) => true,
        (Some(bin), Some(spec)) => {
            let argv = vec![
                "doctor".to_string(),
                "phases".to_string(),
                "-f".to_string(),
                spec.display().to_string(),
                "--service".to_string(),
                service.to_string(),
                "--log-file".to_string(),
                log_path.display().to_string(),
                "--format".to_string(),
                "json".to_string(),
            ];
            verify_compiled_argv(&argv)?;
            let mut ok = false;
            if let Ok(o) = Command::new(bin).args(&argv).output()
                && o.status.success()
                && let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(&o.stdout)
                && parsed.get("ok").and_then(serde_json::Value::as_bool) == Some(true)
            {
                ok = true;
            }
            ok
        }
        _ => bail!("doctor phases verification requires both hpc_compose_bin and compose_spec"),
    };

    // Re-serialize canonically via serde_norway so no raw model comments can survive.
    let yaml_value = serde_json::json!({
        "x-slurm": {
            "phases": drafts.iter().map(|d| serde_json::json!({
                "name": d.name,
                "enter": {
                    "type": "log",
                    "service": service,
                    "pattern": d.pattern,
                }
            })).collect::<Vec<_>>()
        }
    });
    let canonical_yaml = serde_norway::to_string(&yaml_value)?;
    let verified = matched.len() == drafts.len() && ordered && doctor_ok;
    let summary = format!(
        "matched {}/{} phases (ordered={}, doctor_phases_ok={})",
        matched.len(),
        drafts.len(),
        ordered,
        doctor_ok
    );
    Ok(PhaseDraftVerification {
        verified,
        matched_phases: matched,
        summary,
        canonical_yaml,
    })
}

/// Saves or loads a verified draft in `cache_dir` keyed by `(image_digest, command_sha256)`.
pub fn save_cached_draft(cache_dir: &Path, key: &DraftCacheKey, yaml: &str) -> Result<()> {
    fs::create_dir_all(cache_dir)?;
    let path = cache_dir.join(format!("{}.yaml", key.file_stem()));
    fs::write(path, yaml)?;
    Ok(())
}

#[must_use]
pub fn load_cached_draft(cache_dir: &Path, key: &DraftCacheKey) -> Option<String> {
    let path = cache_dir.join(format!("{}.yaml", key.file_stem()));
    fs::read_to_string(path).ok()
}

/// Appends one validated annotation record to `<job_root>/annotations.jsonl`
/// matching `schema/annotations.schema.json` (version 1).
#[allow(clippy::too_many_arguments)]
pub fn write_annotation_record(
    job_root: &Path,
    id: &str,
    created_at_unix: u64,
    kind: &str,
    trigger: Option<&str>,
    summary: &str,
    provenance: ProvenanceClass,
    model_id: Option<&str>,
    citations: &[EvidenceCitation],
    tool_calls: &[ToolCallReceipt],
    draft: Option<serde_json::Value>,
) -> Result<()> {
    fs::create_dir_all(job_root)?;
    let path = job_root.join("annotations.jsonl");
    let rec = serde_json::json!({
        "schema_version": 1,
        "id": id,
        "created_at_unix": created_at_unix,
        "author": "hpc-compose-mcp",
        "kind": kind,
        "trigger": trigger,
        "summary": summary,
        "provenance": provenance,
        "model_id": model_id,
        "citations": citations,
        "tool_calls": tool_calls,
        "draft": draft,
    });
    let mut f = OpenOptions::new().create(true).append(true).open(&path)?;
    writeln!(f, "{}", serde_json::to_string(&rec)?)?;
    f.sync_data()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_rule_and_phase_draft_self_verify_and_cache_by_image_and_command() {
        let log = "step=1 loss=2.45\nstep=2 loss=1.80\nstep=3 loss=1.20\n";
        let rule = ExtractRuleSpec {
            name: "train_loss".into(),
            service: "trainer".into(),
            pattern: r"step=(\d+)\s+loss=([0-9.]+)".into(),
            value_group: 2,
            x_group: Some(1),
            unit: Some("loss".into()),
            monotone: true,
        };
        let res = verify_extract_draft(&rule, log).expect("valid extract");
        assert_eq!(res.matched_count, 3);
        assert!(res.monotone_x);
        assert!(!res.truncated);
        assert_eq!(res.value_last, Some(1.2));

        let bad_log = "step=5 loss=2.45\nstep=2 loss=1.80\n";
        assert!(verify_extract_draft(&rule, bad_log).is_err());

        let tmp = tempfile::tempdir().unwrap();
        let key = DraftCacheKey::from_image_and_command("sha256:abc", "python train.py");
        save_cached_draft(tmp.path(), &key, "x-slurm:\n  phases: []\n").unwrap();
        assert!(load_cached_draft(tmp.path(), &key).is_some());
    }

    #[test]
    fn bounded_extract_enforces_byte_and_point_caps() {
        let mut lines = String::new();
        for i in 1..=20 {
            lines.push_str(&format!("step={i} loss=1.{i}\n"));
        }
        let rule = ExtractRuleSpec {
            name: "loss".into(),
            service: "trainer".into(),
            pattern: r"step=([0-9]+) loss=([0-9.]+)".into(),
            value_group: 2,
            x_group: Some(1),
            unit: None,
            monotone: true,
        };

        let capped_pts = run_extract_rule_bounded(
            Cursor::new(lines.as_bytes()),
            &rule,
            8192,
            5,
            str::to_string,
        )
        .unwrap();
        assert_eq!(capped_pts.matched_count, 5);
        assert!(capped_pts.truncated);

        let capped_bytes = run_extract_rule_bounded(
            Cursor::new(lines.as_bytes()),
            &rule,
            32,
            100,
            str::to_string,
        )
        .unwrap();
        assert!(capped_bytes.matched_count < 20);
        assert!(capped_bytes.truncated);
    }

    #[test]
    fn portable_phase_ere_rejects_pcre_escapes_and_bracket_backslashes() {
        for ok in [
            "^Loading weights",
            "^epoch[[:space:]]+[0-9]+$",
            r"step \([0-9]+\) done",
            "[^ ]+ ready",
        ] {
            assert!(
                validate_portable_phase_ere(ok, "pattern").is_ok(),
                "expected portable ERE {ok:?} to be accepted"
            );
        }

        for bad in [
            "",
            r"step=\d+",
            r"step\s+ready",
            r"svc=\w+",
            r"(?:warmup|train)",
            r"(?i)ready",
            r"(a)\0",
            r"(a)\1",
            r"(a)\9",
            r"[\d]+",
            r"[a\\b]",
            r"[\]]",
            r"load.*?done",
            "line1\nline2",
        ] {
            assert!(
                validate_portable_phase_ere(bad, "pattern").is_err(),
                "expected non-portable pattern {bad:?} to be rejected"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn verify_phases_draft_fails_closed_on_spawn_error_or_doctor_not_ok() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let log_path = tmp.path().join("trainer.log");
        let spec_path = tmp.path().join("compose.yaml");
        fs::write(&log_path, "Loading weights\nEval done\n").unwrap();
        fs::write(&spec_path, "services: {}\n").unwrap();
        let drafts = vec![
            PhaseTriggerDraft {
                name: "load".into(),
                pattern: "^Loading weights".into(),
            },
            PhaseTriggerDraft {
                name: "eval".into(),
                pattern: "^Eval done".into(),
            },
        ];

        // Missing binary fails closed (verified == false).
        let missing = verify_phases_draft(
            &drafts,
            "trainer",
            &log_path,
            Some("/nonexistent/hpc-compose-bin"),
            Some(&spec_path),
        )
        .unwrap();
        assert!(!missing.verified);
        assert!(missing.summary.contains("doctor_phases_ok=false"));

        // Fake doctor script exiting 0 with ok=false fails closed.
        let bad_ok = tmp.path().join("fake-doctor-false.sh");
        fs::write(&bad_ok, "#!/bin/sh\necho '{\"ok\":false}'\n").unwrap();
        fs::set_permissions(&bad_ok, fs::Permissions::from_mode(0o755)).unwrap();
        let res_false = verify_phases_draft(
            &drafts,
            "trainer",
            &log_path,
            Some(bad_ok.to_str().unwrap()),
            Some(&spec_path),
        )
        .unwrap();
        assert!(!res_false.verified);

        // Fake doctor script asserting `--service trainer` and returning ok=true passes.
        let good = tmp.path().join("fake-doctor-ok.sh");
        fs::write(
            &good,
            "#!/bin/sh\ncase \"$*\" in\n  *\"--service trainer\"*) echo '{\"ok\":true}'; exit 0 ;;\n  *) echo '{\"ok\":false}'; exit 1 ;;\nesac\n",
        )
        .unwrap();
        fs::set_permissions(&good, fs::Permissions::from_mode(0o755)).unwrap();
        let res_ok = verify_phases_draft(
            &drafts,
            "trainer",
            &log_path,
            Some(good.to_str().unwrap()),
            Some(&spec_path),
        )
        .unwrap();
        assert!(res_ok.verified);
        assert!(res_ok.summary.contains("doctor_phases_ok=true"));
    }
}
