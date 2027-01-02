//! Strict input validation, neutral sanitizing of remote strings, and
//! per-host output escaping.
//!
//! Remote text is sanitized once at ingestion into neutral display text (no
//! control characters, so no terminal escape injection, and no bidirectional
//! controls, so no visual reordering), which `snapshot.json` and the macOS
//! app show verbatim. Every renderer then escapes that text for its host:
//! SwiftBar `|` parameter injection ([`escape_swiftbar_text`]) and leading
//! `-` menu syntax ([`escape_swiftbar_line_start`]), tmux `#` format and `%`
//! time expansion ([`escape_tmux_text`]), and Waybar/Pango or notify-send
//! `< > &` markup injection ([`escape_pango_markup`]).

use std::sync::OnceLock;

use anyhow::{Result, bail};
use regex::Regex;

static JOB_ID_RE: OnceLock<Regex> = OnceLock::new();
static IDENT_RE: OnceLock<Regex> = OnceLock::new();
static REMOTE_USER_RE: OnceLock<Regex> = OnceLock::new();
static REMOTE_HOST_RE: OnceLock<Regex> = OnceLock::new();
static REMOTE_IPV6_RE: OnceLock<Regex> = OnceLock::new();

/// Validates a Slurm job ID (`12345`, `12345_6`) or local tracked job ID
/// (`local-<timestamp>-<pid>`), rejecting path traversal and shell syntax.
pub fn validate_job_id(job_id: &str) -> Result<&str> {
    let re = JOB_ID_RE.get_or_init(|| {
        Regex::new(r"^([0-9]+(_[0-9]+)?|local-[0-9]+-[0-9]+)$").expect("valid static job ID regex")
    });
    if re.is_match(job_id) {
        Ok(job_id)
    } else {
        bail!("invalid job ID '{job_id}': expected a Slurm ID or local-<timestamp>-<pid>")
    }
}

/// Validates a safe identifier (`profile`, `service`, `alias`) matching
/// `^[A-Za-z0-9][A-Za-z0-9._-]*$` with no `..` traversal sequences.
pub fn validate_safe_ident<'a>(kind: &str, value: &'a str) -> Result<&'a str> {
    let re = IDENT_RE.get_or_init(|| {
        Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._-]*$").expect("valid static identifier regex")
    });
    if re.is_match(value) && !value.contains("..") {
        Ok(value)
    } else {
        bail!("invalid {kind} '{value}': must match ^[A-Za-z0-9][A-Za-z0-9._-]*$ without '..'")
    }
}

/// Validates an SSH remote destination (`host`, `user@host`, `[ipv6]`, or
/// `user@[ipv6]`), rejecting leading `-`, whitespace, control/bidi characters,
/// path traversal, and shell metacharacters.
pub fn validate_remote_host(value: &str) -> Result<&str> {
    if value.is_empty() || value.starts_with('-') {
        bail!("invalid remote host '{value}': must not be empty or start with '-'");
    }
    if value
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control() || is_bidi_control(ch))
    {
        bail!("invalid remote host '{value}': contains whitespace or control characters");
    }
    let (user_opt, host_part) = match value.split_once('@') {
        Some((user, host)) => (Some(user), host),
        None => (None, value),
    };
    if let Some(user) = user_opt {
        let user_re = REMOTE_USER_RE.get_or_init(|| {
            Regex::new(r"^[A-Za-z0-9_][A-Za-z0-9._-]*$").expect("valid static remote user regex")
        });
        if !user_re.is_match(user) || user.contains("..") {
            bail!("invalid remote user in '{value}'");
        }
    }
    let host_valid = if let Some(inner) = host_part
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        let ipv6_re = REMOTE_IPV6_RE.get_or_init(|| {
            Regex::new(r"^[0-9A-Fa-f:]+(%[A-Za-z0-9._-]+)?$")
                .expect("valid static remote IPv6 regex")
        });
        inner.contains(':') && ipv6_re.is_match(inner)
    } else {
        let host_re = REMOTE_HOST_RE.get_or_init(|| {
            Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._-]*$").expect("valid static remote host regex")
        });
        host_re.is_match(host_part) && !host_part.contains("..")
    };
    if host_valid {
        Ok(value)
    } else {
        bail!("invalid remote host '{value}': must be host, user@host, or [ipv6]")
    }
}

/// Bidirectional embedding and override controls (U+202A to U+202E), isolate
/// controls (U+2066 to U+2069), and the directional marks U+200E, U+200F and
/// U+061C. They are format characters, not control characters, and can make
/// text display in a different order than it is stored (`gnp.exe` shown as
/// `exe.png`).
#[must_use]
pub fn is_bidi_control(ch: char) -> bool {
    matches!(
        ch,
        '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}' | '\u{061C}'
    )
}

/// Whether `text` contains any of the 12 Unicode bidirectional control
/// characters (see [`is_bidi_control`]).
#[must_use]
pub fn contains_bidi_control(text: &str) -> bool {
    text.chars().any(is_bidi_control)
}

/// Sanitizes untrusted remote strings (job names, headlines, error messages)
/// into neutral display text: control characters are dropped (newline,
/// carriage return, and tab become a space), bidirectional embedding,
/// override and isolate controls and directional marks are dropped (the
/// zero-width joiner and non-joiner stay, emoji and several scripts need
/// them), and whitespace runs collapse to one space. Host metacharacters
/// (`|`, `#`, `<`, `>`, `&`) are kept so the text reads as written
/// (`timeout (>600s)`); the renderers escape them for their host with the
/// `escape_*` functions in this module.
#[must_use]
pub fn sanitize_remote_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_control() {
            if matches!(ch, '\n' | '\r' | '\t') {
                out.push(' ');
            }
            continue;
        }
        if is_bidi_control(ch) {
            continue;
        }
        out.push(ch);
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Escapes neutral text for a SwiftBar menu line, where `|` separates the
/// title from its parameters (`bash=`, `param1=`, ...) and newlines start a
/// new menu line: `|` becomes `¦`, and `\r` / `\n` become spaces.
#[must_use]
pub fn escape_swiftbar_text(text: &str) -> String {
    text.replace('|', "¦").replace(['\r', '\n'], " ")
}

/// Escapes neutral text that starts a SwiftBar menu line (after the line's
/// own nesting prefix). Leading `-` characters are menu syntax there (`--`
/// nests the line in a submenu, `---` is a separator), so on top of
/// [`escape_swiftbar_text`] each leading `-` becomes the look-alike `‐`
/// (U+2010 HYPHEN) and the text reads the same.
#[must_use]
pub fn escape_swiftbar_line_start(text: &str) -> String {
    let rest = text.trim_start_matches('-');
    let leading_hyphens = text.len() - rest.len();
    format!(
        "{}{}",
        "\u{2010}".repeat(leading_hyphens),
        escape_swiftbar_text(rest)
    )
}

/// Escapes neutral text for tmux, which expands `#` format sequences in
/// status lines and messages (`#{…}`, `#[…]`, and `#(…)`, which runs a shell
/// command) and passes them through `strftime(3)`: `#` becomes the fullwidth
/// `＃` and `%` is doubled, so `92% done` is not read as a time conversion.
#[must_use]
pub fn escape_tmux_text(text: &str) -> String {
    text.replace('#', "＃").replace('%', "%%")
}

/// Escapes neutral text for Pango markup (Waybar text and tooltips,
/// notify-send): `&` becomes `&amp;`, `<` becomes `&lt;`, and `>` becomes
/// `&gt;`. `&` is replaced first so the new entities are not escaped again.
#[must_use]
pub fn escape_pango_markup(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Middle-ellipsizes a label keeping the tail (e.g. `llama-eval…seed-42`) and
/// returns neutral text. Escape the result for its host only after this call,
/// so an escape sequence is never cut in half.
/// Never call this on a Slurm job ID — job IDs must never be truncated.
#[must_use]
pub fn middle_ellipsis(raw: &str, max_chars: usize, ascii: bool) -> String {
    let clean = sanitize_remote_text(raw);
    let chars: Vec<char> = clean.chars().collect();
    if chars.len() <= max_chars || max_chars < 5 {
        return clean;
    }
    let ell = if ascii { "..." } else { "…" };
    let ell_len = ell.chars().count();
    let budget = max_chars.saturating_sub(ell_len);
    let tail_len = (budget / 2).max(2);
    let head_len = budget.saturating_sub(tail_len).max(1);
    let head: String = chars[..head_len].iter().collect();
    let tail: String = chars[chars.len() - tail_len..].iter().collect();
    format!("{head}{ell}{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_job_ids_and_rejects_shell_injection() {
        assert!(validate_job_id("4242137").is_ok());
        assert!(validate_job_id("4242137_12").is_ok());
        assert!(validate_job_id("local-1708510200-321").is_ok());
        assert!(validate_job_id("local-1708510200-321/other").is_err());
        assert!(validate_job_id("4242137; rm -rf /").is_err());
        assert!(validate_job_id("../etc/passwd").is_err());
        assert!(validate_safe_ident("profile", "haicore_a100-1.0").is_ok());
        assert!(validate_safe_ident("profile", "haicore|bash=evil").is_err());
        assert!(validate_safe_ident("service", "--all").is_err());
        assert!(validate_safe_ident("service", "-y").is_err());
        assert!(validate_safe_ident("service", ".").is_err());
        assert!(validate_safe_ident("service", "..").is_err());
        assert!(validate_safe_ident("service", ".hidden").is_err());
        assert!(validate_safe_ident("service", "a..b").is_err());
        assert!(validate_safe_ident("service", "").is_err());
    }

    #[test]
    fn validates_remote_hosts_and_rejects_options_and_shell_metacharacters() {
        for ok in [
            "login.haicore.example",
            "researcher@haicore.example",
            "u@h",
            "login1",
            "[2001:db8::1]",
            "researcher@[2001:db8::1]",
            "user@[fe80::1%en0]",
        ] {
            assert!(validate_remote_host(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "-oProxyCommand=evil",
            "user@-host",
            "@host",
            "user@",
            "user@a@b",
            "host with space",
            "host\nnext",
            "host;rm",
            "host|bash=x",
            "host$(id)",
            "../etc",
            "[]",
            "[not-ipv6]",
            "user\u{202e}@host",
        ] {
            assert!(validate_remote_host(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn neutral_text_keeps_host_metacharacters_and_drops_control_characters() {
        assert_eq!(sanitize_remote_text("timeout (>600s)"), "timeout (>600s)");
        assert_eq!(sanitize_remote_text("a < b && c"), "a < b && c");
        assert_eq!(sanitize_remote_text("job #3"), "job #3");
        assert_eq!(sanitize_remote_text("x | y"), "x | y");
        let clean = sanitize_remote_text("evil\n| bash=id\r\t#(whoami)\x1b[31m\x07\u{9b}<b>&");
        assert_eq!(clean, "evil | bash=id #(whoami)[31m<b>&");
        assert!(!clean.chars().any(char::is_control));

        let ell = middle_ellipsis("llama-eval-long-experiment-seed-42", 18, false);
        assert!(ell.contains('…'));
        assert!(ell.ends_with("seed-42"));
        assert_eq!(middle_ellipsis("x |\n<y>", 18, false), "x | <y>");
    }

    #[test]
    fn neutral_text_drops_bidirectional_controls_and_keeps_joiners() {
        // A right-to-left override makes `gnp.exe` display as `exe.png`.
        assert_eq!(
            sanitize_remote_text("report\u{202E}gnp.exe"),
            "reportgnp.exe"
        );
        let controls = [
            '\u{202A}', '\u{202B}', '\u{202C}', '\u{202D}', '\u{202E}', '\u{2066}', '\u{2067}',
            '\u{2068}', '\u{2069}', '\u{200E}', '\u{200F}', '\u{061C}',
        ];
        for control in controls {
            assert_eq!(
                sanitize_remote_text(&format!("a{control}b")),
                "ab",
                "U+{:04X}",
                u32::from(control)
            );
        }
        // Zero-width joiner (emoji sequences) and non-joiner (Persian) stay.
        let family = "👨\u{200D}👩\u{200D}👧 job";
        assert_eq!(sanitize_remote_text(family), family);
        let persian = "می\u{200C}خواهم";
        assert_eq!(sanitize_remote_text(persian), persian);
        // Right-to-left text itself is untouched; only the controls go.
        assert_eq!(sanitize_remote_text("שלום עולם"), "שלום עולם");
        assert_eq!(
            middle_ellipsis("\u{2067}abc\u{2069}", 18, false),
            "abc",
            "every renderer that ellipsizes sanitizes again"
        );
    }

    #[test]
    fn host_escapers_replace_exactly_their_own_metacharacters() {
        let neutral = "a < b && c > d | job #3";
        assert_eq!(escape_swiftbar_text(neutral), "a < b && c > d ¦ job #3");
        assert_eq!(escape_tmux_text(neutral), "a < b && c > d | job ＃3");
        assert_eq!(
            escape_pango_markup(neutral),
            "a &lt; b &amp;&amp; c &gt; d | job #3"
        );
        assert_eq!(
            escape_tmux_text("#{pane_id} #(id) #[fg=red]"),
            "＃{pane_id} ＃(id) ＃[fg=red]"
        );
        assert_eq!(
            escape_tmux_text("GPU 92% · up 100%d"),
            "GPU 92%% · up 100%%d",
            "tmux runs messages through strftime"
        );
        assert_eq!(escape_swiftbar_line_start("--help | x"), "‐‐help ¦ x");
        assert_eq!(escape_swiftbar_line_start("-"), "‐");
        assert_eq!(
            escape_swiftbar_line_start("a - b --c"),
            "a - b --c",
            "only leading hyphens are menu syntax"
        );
        assert_eq!(
            escape_pango_markup("&lt;"),
            "&amp;lt;",
            "existing entities stay literal"
        );
        assert_eq!(escape_swiftbar_text("plain"), "plain");
        assert_eq!(
            escape_swiftbar_text("line1\nline2\rline3 | bash=rm"),
            "line1 line2 line3 ¦ bash=rm"
        );
        for control in [
            '\u{202A}', '\u{202B}', '\u{202C}', '\u{202D}', '\u{202E}', '\u{2066}', '\u{2067}',
            '\u{2068}', '\u{2069}', '\u{200E}', '\u{200F}', '\u{061C}',
        ] {
            assert!(
                contains_bidi_control(&format!("a{control}b")),
                "U+{:04X}",
                u32::from(control)
            );
        }
        assert!(!contains_bidi_control("plain text 👨\u{200D}👩"));

        // Ellipsize first, then escape: no entity is cut in half.
        let escaped = escape_pango_markup(&middle_ellipsis(&"&".repeat(24), 9, false));
        assert_eq!(escaped, "&amp;&amp;&amp;&amp;…&amp;&amp;&amp;&amp;");
    }
}
