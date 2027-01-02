//! Phase identifier and portable POSIX ERE / Rust regex validation.

use anyhow::{Context, Result, bail};

/// Validates a semantic phase name or concurrent track identifier.
///
/// Identifiers must be non-empty ASCII tokens (`[A-Za-z0-9_][A-Za-z0-9_-]{0,63}`)
/// and cannot collide with the synthetic conservation bucket `unattributed`.
pub(in super::super) fn validate_phase_identifier(value: &str, field: &str) -> Result<()> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        bail!("{field} must not be empty");
    }
    if trimmed != value {
        bail!("{field} '{value}' must not have leading or trailing whitespace");
    }
    if value.len() > 64 {
        bail!("{field} '{value}' must be at most 64 characters");
    }
    if matches!(value, "unattributed" | "(unattributed)") {
        bail!("{field} '{value}' is reserved for unattributed telemetry conservation");
    }
    let mut bytes = value.bytes();
    let first = bytes.next().unwrap_or_default();
    if !(first.is_ascii_alphanumeric() || first == b'_')
        || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        bail!("{field} '{value}' must start with [A-Za-z0-9_] and contain only [A-Za-z0-9_-]");
    }
    Ok(())
}

/// Validates a `type: log` phase trigger pattern against the **POSIX ERE ∩ Rust
/// `regex` linear-time common subset** so in-job `LC_ALL=C grep -E` and local
/// `hpc-compose doctor phases --log-file` agree identically.
pub(in super::super) fn validate_portable_phase_ere(pattern: &str, field: &str) -> Result<()> {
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

    regex::RegexBuilder::new(pattern)
        .size_limit(1 << 20)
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
        '0' => bail!(
            "{field} uses escape '\\0' which is not portable between POSIX ERE (grep -E) and Rust regex"
        ),
        '1'..='9' => bail!(
            "{field} uses backreference '\\{next}' which is not linear-time and is unsupported in POSIX ERE / Rust regex"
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

#[cfg(test)]
mod tests {
    use super::validate_portable_phase_ere;

    #[test]
    fn portable_phase_ere_accepts_common_posix_ere_patterns() {
        for pattern in [
            r"^epoch [0-9]+ start$",
            r"step [[:digit:]]+[[:space:]]+done",
            r"[^[:space:]]+: ready",
            r"^[-a-zA-Z0-9_]+ (ok|done)$",
            r"a&&b --flag ~~tilde",
            r"\[INFO\] rank\([0-9]+\)",
            r"[]a]literal",
        ] {
            assert!(
                validate_portable_phase_ere(pattern, "pattern").is_ok(),
                "expected portable pattern to pass: {pattern}"
            );
        }
    }

    #[test]
    fn portable_phase_ere_rejects_bracket_escapes_nested_brackets_set_ops_and_nul_escape() {
        for (label, pattern) in [
            ("backslash-in-bracket", r"[\]]"),
            ("escaped-backslash-in-bracket", r"[\\]"),
            ("escaped-dash-in-bracket", r"[a\-z]"),
            ("nested-bracket-class", r"[a-z[0-9]]"),
            ("literal-nested-bracket", r"[a[b]"),
            ("collating-symbol", r"[[.ch.]]"),
            ("equivalence-class", r"[[=a=]]"),
            ("negated-posix-class", r"[[:^digit:]]"),
            ("non-posix-word-class", r"[[:word:]]"),
            ("non-posix-ascii-class", r"[[:ascii:]]"),
            ("unclosed-posix-class", r"[[:digit]"),
            ("bracket-intersection", r"[a-z&&[^aeiou]]"),
            ("bracket-difference", r"[a-z--aeiou]"),
            ("bracket-double-dash", r"[--]"),
            ("bracket-symmetric-diff", r"[a-z~~0-9]"),
            ("nul-escape", r"foo\0bar"),
            ("backref-1", r"(foo)\1"),
            ("pcre-group", r"(?:foo)"),
            ("lazy-quantifier", r"foo.*?bar"),
        ] {
            assert!(
                validate_portable_phase_ere(pattern, "pattern").is_err(),
                "expected portable ERE rejection for {label} ({pattern})"
            );
        }
    }
}
