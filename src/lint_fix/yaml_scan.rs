//! Line-level YAML scanning, block boundary detection, and comment-preserving text splicing.

/// Result of a surgical line-level YAML rewrite.
#[derive(Debug)]
pub(super) struct RewriteOutcome {
    pub(super) new_text: String,
}

/// Returns the value text following `key:` on the same line, when present.
///
/// For `depends_on: [a, b]` this returns `"[a, b]"`; for `depends_on:` (empty)
/// it returns `None`.
pub(super) fn inline_value_after_key(line: &str, key: &str) -> Option<String> {
    let (spelling, after) = mapping_key_parts(line)?;
    if !mapping_key_matches(spelling, key) {
        return None;
    }
    let rest = after.trim_start();
    // Strip a trailing comment so `depends_on: [a] # note` -> "[a]".
    let rest = strip_trailing_comment(rest);
    if rest.is_empty() {
        None
    } else {
        Some(rest.to_string())
    }
}

pub(super) fn strip_trailing_comment(value: &str) -> &str {
    split_trailing_comment(value).0
}

/// Splits a YAML value slice into `(trimmed_value, trailing_comment_with_spacing)`
/// without touching `#` inside single- or double-quoted strings.
pub(super) fn split_trailing_comment(value: &str) -> (&str, Option<&str>) {
    let without_newline = value.strip_suffix('\n').unwrap_or(value);
    let without_newline = without_newline
        .strip_suffix('\r')
        .unwrap_or(without_newline);
    let bytes = without_newline.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut prev = b' ';
    for (idx, &byte) in bytes.iter().enumerate() {
        match byte {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'#' if !in_single && !in_double && (prev == b' ' || prev == b'\t') => {
                let value_end = without_newline[..idx].trim_end().len();
                return (
                    &without_newline[..value_end],
                    Some(&without_newline[value_end..]),
                );
            }
            _ => {}
        }
        prev = byte;
    }
    (without_newline.trim_end(), None)
}

pub(super) fn render_yaml_key(name: &str) -> String {
    let simple = name.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        && !matches!(
            name.to_ascii_lowercase().as_str(),
            "true" | "false" | "null" | "yes" | "no" | "on" | "off"
        );
    if simple {
        name.to_string()
    } else {
        serde_json::to_string(name).expect("string key serializes as JSON")
    }
}

/// Replaces `lines[start..end)` with the given replacement text (which may span
/// multiple lines), preserving the rest of the buffer byte-for-byte.
pub(super) fn splice(lines: &[&str], start: usize, end: usize, replacement: &str) -> String {
    let mut out = String::new();
    for line in &lines[..start] {
        out.push_str(line);
    }
    out.push_str(replacement);
    for line in &lines[end..] {
        out.push_str(line);
    }
    out
}

pub(super) fn indent_of(line: &str) -> usize {
    line.bytes().take_while(|byte| *byte == b' ').count()
}

pub(super) fn is_blank_or_comment(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.is_empty() || trimmed.starts_with('#')
}

pub(super) fn find_top_key(lines: &[&str], keys: &[&str]) -> Option<usize> {
    let mut min_indent = usize::MAX;
    let mut found = None;
    for (idx, line) in lines.iter().enumerate() {
        if is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent > min_indent {
            continue;
        }
        let matches_key = mapping_key_parts(line)
            .is_some_and(|(spelling, _)| keys.iter().any(|key| mapping_key_matches(spelling, key)));
        if matches_key && indent < min_indent {
            min_indent = indent;
            found = Some(idx);
        }
    }
    found
}

/// Finds a child mapping entry named *key* whose key sits at an indent greater
/// than `parent_indent`, scanning the parent's block.
pub(super) fn find_child_mapping_entry(
    lines: &[&str],
    parent_idx: usize,
    parent_indent: usize,
    key: &str,
) -> Option<usize> {
    let child_indent = first_child_indent(lines, parent_idx, parent_indent)?;
    for (idx, line) in lines.iter().enumerate() {
        if idx <= parent_idx || is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= parent_indent {
            break;
        }
        if indent == child_indent && is_key_line(line, key) {
            return Some(idx);
        }
    }
    None
}

fn is_key_line(line: &str, key: &str) -> bool {
    mapping_key_parts(line).is_some_and(|(spelling, _)| mapping_key_matches(spelling, key))
}

pub(super) fn is_mapping_entry(line: &str, expected_indent: usize, key: &str) -> bool {
    indent_of(line) == expected_indent && is_key_line(line, key)
}

/// Finds a mapping key and the text after its separator, retaining the key's
/// original spelling so quoted dependency names survive a rewrite.
pub(super) fn mapping_key_parts(line: &str) -> Option<(&str, &str)> {
    let trimmed = line.trim_start();
    let bytes = trimmed.as_bytes();
    let first = *bytes.first()?;
    let key_end = if first == b'\'' {
        let mut index = 1;
        loop {
            if *bytes.get(index)? == b'\'' {
                if bytes.get(index + 1) == Some(&b'\'') {
                    index += 2;
                } else {
                    break index + 1;
                }
            } else {
                index += 1;
            }
        }
    } else if first == b'"' {
        let mut index = 1;
        let mut escaped = false;
        loop {
            let byte = *bytes.get(index)?;
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                break index + 1;
            }
            index += 1;
        }
    } else {
        bytes.iter().enumerate().find_map(|(index, byte)| {
            (*byte == b':'
                && bytes
                    .get(index + 1)
                    .is_none_or(|next| next.is_ascii_whitespace()))
            .then_some(index)
        })?
    };
    let rest = trimmed.get(key_end..)?;
    let spaces = rest.len() - rest.trim_start_matches([' ', '\t']).len();
    let after_colon = rest.get(spaces..)?.strip_prefix(':')?;
    let spelling = trimmed.get(..key_end)?.trim_end();
    (!spelling.is_empty()).then_some((spelling, after_colon))
}

pub(super) fn mapping_key_matches(spelling: &str, expected: &str) -> bool {
    if spelling.starts_with(['\'', '"']) {
        serde_norway::from_str::<String>(spelling).is_ok_and(|parsed| parsed == expected)
    } else {
        spelling == expected
    }
}

pub(super) fn first_child_indent(
    lines: &[&str],
    parent_idx: usize,
    parent_indent: usize,
) -> Option<usize> {
    for (idx, line) in lines.iter().enumerate() {
        if idx <= parent_idx || is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= parent_indent {
            return None;
        }
        return Some(indent);
    }
    None
}

/// Returns the exclusive end line index of the block that starts at
/// `start_idx` (whose key indent is `parent_indent`), excluding any trailing
/// blank or comment lines separating this block from the next key or EOF.
pub(super) fn block_end_line(lines: &[&str], start_idx: usize, parent_indent: usize) -> usize {
    let mut end = lines.len();
    for (idx, line) in lines.iter().enumerate() {
        if idx <= start_idx || is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= parent_indent {
            end = idx;
            break;
        }
    }
    while end > start_idx + 1 && is_blank_or_comment(lines[end - 1]) {
        end -= 1;
    }
    end
}

/// Counts YAML comments and anchors/merge keys appearing outside the file
/// header, ignoring `#` and `&` inside quoted strings and block scalars.
pub(super) fn count_non_header_comments_and_anchors(body: &str) -> (usize, usize) {
    let mut comments = 0usize;
    let mut anchors = 0usize;
    let mut block_scalar_indent: Option<usize> = None;

    for line in body.lines() {
        let trimmed = line.trim();
        if let Some(parent_indent) = block_scalar_indent {
            if trimmed.is_empty() || indent_of(line) > parent_indent {
                continue;
            }
            block_scalar_indent = None;
        }
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('#') {
            comments += 1;
            continue;
        }

        let bytes = line.as_bytes();
        let mut in_single = false;
        let mut in_double = false;
        let mut escaped = false;
        let mut prev = b' ';
        let mut comment_start = line.len();
        let mut idx = 0;

        while idx < bytes.len() {
            let byte = bytes[idx];
            if in_double {
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    in_double = false;
                }
                prev = byte;
                idx += 1;
                continue;
            }
            if in_single {
                if byte == b'\'' {
                    if bytes.get(idx + 1) == Some(&b'\'') {
                        idx += 2;
                        prev = b'\'';
                        continue;
                    }
                    in_single = false;
                }
                prev = byte;
                idx += 1;
                continue;
            }
            match byte {
                b'"' => in_double = true,
                b'\'' => in_single = true,
                b'#' if prev == b' ' || prev == b'\t' => {
                    comments += 1;
                    comment_start = idx;
                    break;
                }
                b'&' if matches!(prev, b' ' | b'\t' | b'[' | b',' | b'{' | b':')
                    && bytes.get(idx + 1).is_some_and(|next| {
                        !next.is_ascii_whitespace()
                            && !matches!(next, b',' | b'[' | b']' | b'{' | b'}')
                    }) =>
                {
                    anchors += 1;
                }
                _ => {}
            }
            prev = byte;
            idx += 1;
        }

        let code_part = line[..comment_start].trim_end();
        if line_opens_block_scalar(code_part) {
            block_scalar_indent = Some(indent_of(line));
        }
    }

    (comments, anchors)
}

pub(super) fn line_opens_block_scalar(code_part: &str) -> bool {
    let trimmed = code_part.trim_end();
    let Some(last_token) = trimmed.split_whitespace().last() else {
        return false;
    };
    let indicator = last_token.strip_prefix(':').unwrap_or(last_token);
    let mut chars = indicator.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !matches!(first, '|' | '>') {
        return false;
    }
    chars.all(|ch| matches!(ch, '-' | '+' | '1'..='9'))
}

/// Keeps double quotes around unquoted colon-separated Slurm `time:` values
/// (`HH:MM:SS`, `MM:SS`, `D-HH:MM:SS`) emitted by `serde_norway` so YAML 1.1
/// parsers never misinterpret them as base-60 sexagesimal integers.
pub(super) fn quote_sexagesimal_time_lines(yaml: &str) -> String {
    let mut out = String::with_capacity(yaml.len() + 16);
    let mut block_scalar_indent: Option<usize> = None;

    for line in yaml.split_inclusive('\n') {
        let trimmed = line.trim();
        if let Some(parent_indent) = block_scalar_indent {
            if trimmed.is_empty() || indent_of(line) > parent_indent {
                out.push_str(line);
                continue;
            }
            block_scalar_indent = None;
        }

        let newline = if line.ends_with("\r\n") {
            "\r\n"
        } else if line.ends_with('\n') {
            "\n"
        } else {
            ""
        };
        let without_nl = &line[..line.len() - newline.len()];

        if let Some((spelling, after_colon)) = mapping_key_parts(without_nl)
            && mapping_key_matches(spelling, "time")
        {
            let (raw_val, trailing_comment) = split_trailing_comment(after_colon.trim_start());
            if !raw_val.is_empty()
                && !raw_val.starts_with(['"', '\''])
                && raw_val.contains(':')
                && raw_val
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b == b':' || b == b'-')
            {
                let indent = " ".repeat(indent_of(without_nl));
                let comment = trailing_comment.unwrap_or("");
                out.push_str(&format!(
                    "{indent}{spelling}: \"{raw_val}\"{comment}{newline}"
                ));
                continue;
            }
        }

        if line_opens_block_scalar(split_trailing_comment(without_nl).0) {
            block_scalar_indent = Some(indent_of(without_nl));
        }
        out.push_str(line);
    }

    out
}

pub(super) fn extract_leading_comments(text: &str) -> String {
    let mut out = String::new();
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            out.push_str(line);
        } else {
            break;
        }
    }
    out
}

fn scalar_matches_value(after_colon: &str, expected: &str) -> bool {
    let (raw_val, _) = split_trailing_comment(after_colon.trim_start());
    if raw_val == expected {
        return true;
    }
    raw_val.starts_with(['\'', '"'])
        && serde_norway::from_str::<String>(raw_val).is_ok_and(|parsed| parsed == expected)
}

pub(super) fn block_has_sibling_value(
    lines: &[&str],
    parent_idx: usize,
    parent_indent: usize,
    child_indent: usize,
    key: &str,
    expected_value: &str,
) -> bool {
    let end = block_end_line(lines, parent_idx, parent_indent);
    for line in &lines[(parent_idx + 1)..end] {
        if is_blank_or_comment(line) || indent_of(line) != child_indent {
            continue;
        }
        let without_nl = line.trim_end_matches(['\r', '\n']);
        if let Some((spelling, after_colon)) = mapping_key_parts(without_nl)
            && mapping_key_matches(spelling, key)
            && scalar_matches_value(after_colon, expected_value)
        {
            return true;
        }
    }
    false
}
