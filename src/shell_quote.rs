//! POSIX shell single-quoting policies with byte-stable output.
//!
//! [`quote`] is the canonical general-purpose policy and represents embedded
//! apostrophes with a double-quoted segment between single-quoted runs. Some
//! established staging, runtime, and presentation paths instead use a
//! backslash-escaped apostrophe between single-quoted runs;
//! [`quote_always_with_backslash_apostrophe`] preserves those exact bytes.
//! Callers that quote conditionally retain their existing allowlists and
//! delegate only the always-quoted branch.

/// Wraps `value` in single quotes, escaping embedded apostrophes with a
/// double-quoted apostrophe segment between single-quoted runs, so the result
/// is one shell word that expands to exactly `value` with no further
/// interpretation.
#[must_use]
pub(crate) fn quote(value: &str) -> String {
    if value.is_empty() {
        return "''".to_string();
    }
    let escaped = value.replace('\'', "'\"'\"'");
    format!("'{escaped}'")
}

/// Always wraps `value` in single quotes, escaping embedded apostrophes with
/// a backslash-escaped apostrophe between single-quoted runs.
///
/// This preserves exact output bytes for paths that historically used that
/// representation. New executable render paths should continue using
/// [`quote`] unless their output contract requires these bytes.
#[must_use]
pub(crate) fn quote_always_with_backslash_apostrophe(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// Quotes a token only when needed for display in a suggested shell command.
///
/// This deliberately preserves an empty string as empty for existing hint
/// rendering, so it must not be used to construct commands that will actually
/// be executed. Tokens containing only ASCII alphanumerics or `/._-:` remain
/// unquoted; every other token is single-quoted with embedded apostrophes
/// escaped using the existing backslash-apostrophe display sequence.
#[must_use]
pub(crate) fn quote_if_needed_for_display(value: &str) -> String {
    if value
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-' | ':'))
    {
        value.to_string()
    } else {
        quote_always_with_backslash_apostrophe(value)
    }
}

/// Joins argv tokens into a command string suitable for POSIX shells and
/// `rsync -e`, leaving safe SSH-style option tokens unquoted and wrapping any
/// token containing whitespace, quotes, or shell metacharacters with [`quote`].
#[must_use]
pub(crate) fn join_quoted_for_shell<'a, I>(tokens: I) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    tokens
        .into_iter()
        .map(quote_if_needed_for_shell_word)
        .collect::<Vec<_>>()
        .join(" ")
}

fn quote_if_needed_for_shell_word(value: &str) -> String {
    if !value.is_empty()
        && value.chars().all(|ch| {
            ch.is_ascii_alphanumeric()
                || matches!(
                    ch,
                    '/' | '.' | '_' | '-' | ':' | '@' | '%' | '=' | '+' | ',' | '~'
                )
        })
    {
        value.to_string()
    } else {
        quote(value)
    }
}

/// Splits a shell-style option string into individual argument tokens using
/// POSIX single-quote, double-quote, and backslash-escape rules.
///
/// Returns an error on unclosed single/double quotes or a trailing lone
/// backslash rather than silently truncating arguments.
pub(crate) fn split_shell_words(input: &str) -> Result<Vec<String>, String> {
    split_shell_words_impl(input, false)
}

/// Splits a service `wrap` string into an exec-form argv vector.
///
/// Uses POSIX single-quote, double-quote, and backslash-escape rules, while
/// rejecting empty input and unquoted shell metacharacters (`|`, `&`, `;`,
/// `<`, `>`, `(`, `)`, `$`, `` ` ``) because `wrap` prepends directly to the
/// service argv without invoking an intermediate shell.
pub(crate) fn split_wrap_words(input: &str) -> Result<Vec<String>, String> {
    let words = split_shell_words_impl(input, true)?;
    if words.is_empty() {
        return Err("wrap must contain at least one wrapper token".to_string());
    }
    Ok(words)
}

fn split_shell_words_impl(
    input: &str,
    reject_unquoted_shell_ops: bool,
) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut in_word = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            c if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut current));
                    in_word = false;
                }
            }
            '\'' => {
                in_word = true;
                let mut closed = false;
                for next in chars.by_ref() {
                    if next == '\'' {
                        closed = true;
                        break;
                    }
                    current.push(next);
                }
                if !closed {
                    return Err("unclosed single quote".to_string());
                }
            }
            '"' => {
                in_word = true;
                let mut closed = false;
                while let Some(next) = chars.next() {
                    match next {
                        '"' => {
                            closed = true;
                            break;
                        }
                        '\\' => match chars.next() {
                            Some(escaped @ ('"' | '\\' | '$' | '`' | '\n')) => {
                                if escaped != '\n' {
                                    current.push(escaped);
                                }
                            }
                            Some(other) => {
                                current.push('\\');
                                current.push(other);
                            }
                            None => return Err("unclosed double quote".to_string()),
                        },
                        other => current.push(other),
                    }
                }
                if !closed {
                    return Err("unclosed double quote".to_string());
                }
            }
            '\\' => {
                in_word = true;
                match chars.next() {
                    Some('\n') => {}
                    Some(escaped) => current.push(escaped),
                    None => return Err("trailing backslash escape".to_string()),
                }
            }
            other => {
                if reject_unquoted_shell_ops
                    && matches!(other, '|' | '&' | ';' | '<' | '>' | '(' | ')' | '$' | '`')
                {
                    return Err(format!(
                        "unquoted shell operator '{other}' is not allowed in wrap; wrap is tokenized directly into an exec argv without a shell (quote literal characters or use script:)"
                    ));
                }
                in_word = true;
                current.push(other);
            }
        }
    }

    if in_word {
        words.push(current);
    }

    Ok(words)
}

#[cfg(test)]
mod tests {
    use super::{
        join_quoted_for_shell, quote, quote_always_with_backslash_apostrophe,
        quote_if_needed_for_display, split_shell_words, split_wrap_words,
    };
    use proptest::prelude::*;

    /// Interprets the POSIX quoting that [`quote`] produces, concatenating the
    /// literal contents of single- and double-quoted runs. This lets the
    /// property test assert a round-trip without spawning a shell.
    fn unquote(quoted: &str) -> String {
        let mut out = String::new();
        let mut chars = quoted.chars();
        while let Some(c) = chars.next() {
            match c {
                '\'' => {
                    for d in chars.by_ref() {
                        if d == '\'' {
                            break;
                        }
                        out.push(d);
                    }
                }
                '"' => {
                    for d in chars.by_ref() {
                        if d == '"' {
                            break;
                        }
                        out.push(d);
                    }
                }
                other => out.push(other),
            }
        }
        out
    }

    #[test]
    fn quotes_empty_and_simple_values() {
        assert_eq!(quote(""), "''");
        assert_eq!(quote("abc"), "'abc'");
        assert_eq!(quote("a b"), "'a b'");
    }

    #[test]
    fn escapes_embedded_single_quote() {
        assert_eq!(quote("a'b"), "'a'\"'\"'b'");
        assert_eq!(unquote(&quote("a'b")), "a'b");
    }

    #[test]
    fn backslash_apostrophe_quoting_preserves_exact_always_quoted_bytes() {
        let cases = [
            ("", "''"),
            ("safe-token", "'safe-token'"),
            ("two words", "'two words'"),
            ("demo'spec", "'demo'\\''spec'"),
        ];

        for (value, expected) in cases {
            assert_eq!(
                quote_always_with_backslash_apostrophe(value),
                expected,
                "value {value:?}"
            );
        }
    }

    #[test]
    fn display_quoting_preserves_the_existing_conditional_matrix() {
        let cases = [
            ("safe-token_1/path.yaml", "safe-token_1/path.yaml"),
            ("job:17", "job:17"),
            ("two words", "'two words'"),
            ("demo'spec", "'demo'\\''spec'"),
            ("", ""),
        ];

        for (value, expected) in cases {
            assert_eq!(
                quote_if_needed_for_display(value),
                expected,
                "value {value:?}"
            );
        }
    }

    #[test]
    fn split_shell_words_handles_quotes_escapes_and_errors() {
        assert_eq!(split_shell_words("").unwrap(), Vec::<String>::new());
        assert_eq!(split_shell_words("   \t\n ").unwrap(), Vec::<String>::new());
        assert_eq!(
            split_shell_words(
                r#"-p 2222 -i "/path with spaces/id_ed25519" -o 'ProxyCommand=ssh -W %h:%p jump'"#
            )
            .unwrap(),
            vec![
                "-p",
                "2222",
                "-i",
                "/path with spaces/id_ed25519",
                "-o",
                "ProxyCommand=ssh -W %h:%p jump",
            ]
        );
        assert_eq!(
            split_shell_words(r#"-i /my\ key/id -o "User=\"alice\"""#).unwrap(),
            vec!["-i", "/my key/id", "-o", "User=\"alice\""]
        );
        assert_eq!(split_shell_words("'' \"\"").unwrap(), vec!["", ""]);
        assert!(split_shell_words("-o 'unclosed").is_err());
        assert!(split_shell_words("-o \"unclosed").is_err());
        assert!(split_shell_words("-i /path\\").is_err());
    }

    #[test]
    fn join_quoted_for_shell_preserves_control_master_and_quotes_spaces() {
        let joined = join_quoted_for_shell([
            "-i",
            "/path with spaces/key",
            "-o",
            "ProxyCommand=ssh -W %h:%p jump",
            "-o",
            "ControlPath=~/.ssh/cm-%r@%h:%p",
        ]);
        assert_eq!(
            joined,
            "-i '/path with spaces/key' -o 'ProxyCommand=ssh -W %h:%p jump' -o ControlPath=~/.ssh/cm-%r@%h:%p"
        );
        assert_eq!(
            split_shell_words(&joined).unwrap(),
            vec![
                "-i",
                "/path with spaces/key",
                "-o",
                "ProxyCommand=ssh -W %h:%p jump",
                "-o",
                "ControlPath=~/.ssh/cm-%r@%h:%p",
            ]
        );
    }

    #[test]
    fn split_wrap_words_handles_quoting_and_rejects_unquoted_shell_operators() {
        assert_eq!(
            split_wrap_words(
                "nsys profile --trace=cuda,nvtx -o '/hpc-compose/job/run with spaces'"
            )
            .unwrap(),
            vec![
                "nsys",
                "profile",
                "--trace=cuda,nvtx",
                "-o",
                "/hpc-compose/job/run with spaces",
            ]
        );
        // Quoted metacharacters stay literal.
        assert_eq!(
            split_wrap_words("likwid-perfctr -g 'FLOPS_DP|MEM' --").unwrap(),
            vec!["likwid-perfctr", "-g", "FLOPS_DP|MEM", "--"]
        );
        // Empty input and unquoted shell operators are rejected.
        assert!(split_wrap_words("   ").is_err());
        for bad in [
            "nsys profile | tee out.log",
            "nsys profile && echo done",
            "nsys profile; rm -rf /",
            "nsys profile > out.log",
            "nsys profile < in.txt",
            "nsys $(whoami)",
            "nsys `whoami`",
            "(nsys profile)",
            "nsys profile -o $HOME/out",
        ] {
            let err = split_wrap_words(bad).expect_err(&format!("expected error for: {bad}"));
            assert!(err.contains("not allowed in wrap"), "{bad} -> {err}");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 64,
            ..ProptestConfig::default()
        })]

        /// For any input, the quoted form must reverse back to the original,
        /// which would have caught every historical allowlist divergence.
        #[test]
        fn quote_round_trips(s in ".*") {
            prop_assert_eq!(unquote(&quote(&s)), s);
        }

        #[test]
        fn split_join_round_trips(words in prop::collection::vec("[^\n]*", 0..8)) {
            let joined = join_quoted_for_shell(words.iter().map(String::as_str));
            prop_assert_eq!(split_shell_words(&joined).unwrap(), words);
        }

    }

    #[cfg(unix)]
    fn real_bash_batch_cases() -> u32 {
        std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .map(|n| n.div_ceil(64).max(1))
            .unwrap_or(1)
    }

    #[cfg(unix)]
    proptest! {
        #![proptest_config(ProptestConfig {
            cases: real_bash_batch_cases(),
            ..ProptestConfig::default()
        })]

        /// Real-bash oracle: `bash -c "printf -- '%s\0' ..."` must print
        /// arbitrary non-NUL UTF-8 strings (including newlines, quotes, `$()`,
        /// backticks, backslashes, leading dashes, and Unicode) verbatim for
        /// both `quote` and `quote_always_with_backslash_apostrophe`.
        #[test]
        fn quoted_values_round_trip_through_real_bash(
            values in prop::collection::vec(
                prop::collection::vec(
                    prop::char::any().prop_filter("non-NUL", |ch| *ch != '\0'),
                    0..64,
                )
                .prop_map(|chars| chars.into_iter().collect::<String>()),
                64..=64,
            )
        ) {
            let mut script = String::from("printf -- '%s\\0'");
            for s in &values {
                script.push(' ');
                script.push_str(&quote(s));
                script.push(' ');
                script.push_str(&quote_always_with_backslash_apostrophe(s));
            }
            let output = std::process::Command::new("bash")
                .args(["-c", &script])
                .output()
                .expect("spawn bash");
            prop_assert!(
                output.status.success(),
                "bash failed for batch: status={:?}, stderr={}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            let trimmed = output
                .stdout
                .strip_suffix(b"\0")
                .expect("printf output ends with NUL");
            let parts: Vec<&[u8]> = trimmed.split(|&b| b == 0).collect();
            prop_assert_eq!(parts.len(), values.len() * 2);
            for (idx, expected) in values.iter().enumerate() {
                let actual = String::from_utf8(parts[idx * 2].to_vec())
                    .expect("quote bash output is valid UTF-8");
                prop_assert_eq!(actual, expected.clone());

                let backslash_actual = String::from_utf8(parts[idx * 2 + 1].to_vec())
                    .expect("backslash-apostrophe bash output is valid UTF-8");
                prop_assert_eq!(backslash_actual, expected.clone());
            }
        }
    }
}
