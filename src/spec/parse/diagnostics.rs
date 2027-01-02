//! Miette diagnostic formatting and YAML source-span resolution for spec parse errors.

use std::path::{Path, PathBuf};

use super::provenance::{LoadSession, OverlayProvenance};
use crate::spec_error::SpecError;

pub(super) fn format_serde_spec_error(
    primary_path: &Path,
    raw_field: &str,
    inner_msg: &str,
    provenance: Option<&OverlayProvenance>,
    session: &mut LoadSession,
) -> SpecError {
    let base_field = if raw_field == "." {
        String::new()
    } else {
        raw_field.to_string()
    };

    if let Some((bad_key, candidates)) = parse_serde_unknown_item(inner_msg, "unknown field") {
        let full_field = if base_field.is_empty() {
            bad_key.to_string()
        } else if base_field == bad_key || base_field.ends_with(&format!(".{bad_key}")) {
            base_field.clone()
        } else {
            format!("{base_field}.{bad_key}")
        };
        let (target_path, raw_text) =
            resolve_error_source(primary_path, &full_field, &base_field, provenance, session);
        let span = locate_yaml_field_span(&raw_text, &full_field, false);
        let suggestion = suggest_spec_key(bad_key, &candidates);
        let label = match suggestion {
            Some(best) => format!("unknown key '{bad_key}' — did you mean '{best}'?"),
            None => format!("unknown key '{bad_key}'"),
        };
        let mut help_parts = Vec::new();
        if let Some(best) = suggestion {
            help_parts.push(format!("Did you mean \"{best}\"?"));
        }
        if !candidates.is_empty() && candidates.len() <= 10 {
            help_parts.push(format!("Valid keys here: {}.", candidates.join(", ")));
        } else {
            help_parts.push("Run `hpc-compose schema` to see all supported fields.".to_string());
        }
        return SpecError::Deserialize {
            message: format!(
                "failed to deserialize spec at {} (field '{full_field}'): unknown field `{bad_key}`",
                target_path.display()
            ),
            src: miette::NamedSource::new(target_path.display().to_string(), raw_text),
            span,
            label,
            help_text: help_parts.join(" "),
        };
    }

    if let Some((bad_variant, candidates)) = parse_serde_unknown_item(inner_msg, "unknown variant")
    {
        let (target_path, raw_text) =
            resolve_error_source(primary_path, &base_field, &base_field, provenance, session);
        let span = locate_yaml_field_span(&raw_text, &base_field, true);
        let is_docker_backend =
            base_field == "runtime.backend" && bad_variant.eq_ignore_ascii_case("docker");
        let (label, help_text) = if is_docker_backend {
            (
                "'docker' is not an HPC runtime backend".to_string(),
                "The Docker daemon does not run on shared HPC clusters. Use an HPC runtime backend instead: \"pyxis\" (Slurm/Enroot, default), \"apptainer\", \"singularity\", or \"host\" (no container).".to_string(),
            )
        } else {
            let suggestion = crate::suggest::nearest_default(bad_variant, &candidates);
            let label = match suggestion {
                Some(best) => format!("invalid value '{bad_variant}' — did you mean '{best}'?"),
                None => format!("invalid value '{bad_variant}'"),
            };
            let mut help_parts = Vec::new();
            if let Some(best) = suggestion {
                help_parts.push(format!("Did you mean \"{best}\"?"));
            }
            if !candidates.is_empty() {
                help_parts.push(format!("Expected one of: {}.", candidates.join(", ")));
            }
            (label, help_parts.join(" "))
        };
        let field_clause = if base_field.is_empty() {
            String::new()
        } else {
            format!(" (field '{base_field}')")
        };
        return SpecError::Deserialize {
            message: format!(
                "failed to deserialize spec at {}{field_clause}: unknown variant `{bad_variant}`",
                target_path.display()
            ),
            src: miette::NamedSource::new(target_path.display().to_string(), raw_text),
            span,
            label,
            help_text,
        };
    }

    if let Some((friendly_detail, label, help_text)) =
        translate_serde_type_error(&base_field, inner_msg)
    {
        let (target_path, raw_text) =
            resolve_error_source(primary_path, &base_field, &base_field, provenance, session);
        let span = locate_yaml_field_span(&raw_text, &base_field, true);
        let field_clause = if base_field.is_empty() {
            String::new()
        } else {
            format!(" (field '{base_field}')")
        };
        return SpecError::Deserialize {
            message: format!(
                "failed to deserialize spec at {}{field_clause}: {friendly_detail}",
                target_path.display()
            ),
            src: miette::NamedSource::new(target_path.display().to_string(), raw_text),
            span,
            label,
            help_text,
        };
    }

    let (target_path, raw_text) =
        resolve_error_source(primary_path, &base_field, &base_field, provenance, session);
    let span = if base_field.is_empty() {
        None
    } else {
        locate_yaml_field_span(&raw_text, &base_field, true)
    };
    let field_clause = if base_field.is_empty() {
        String::new()
    } else {
        format!(" (field '{base_field}')")
    };
    let help_text = if let Some(missing) = parse_missing_field(inner_msg) {
        if base_field.is_empty() {
            format!("Add the required `{missing}:` field.")
        } else {
            format!("Add the required `{missing}:` field under `{base_field}`.")
        }
    } else if base_field.is_empty() {
        "Run `hpc-compose schema` to inspect the expected spec structure.".to_string()
    } else {
        format!(
            "Check the value at `{base_field}` or run `hpc-compose schema` to inspect the expected format."
        )
    };
    SpecError::Deserialize {
        message: format!(
            "failed to deserialize spec at {}{field_clause}: {inner_msg}",
            target_path.display()
        ),
        src: miette::NamedSource::new(target_path.display().to_string(), raw_text),
        span,
        label: if base_field.is_empty() {
            "invalid spec value".to_string()
        } else {
            format!("invalid value for '{base_field}'")
        },
        help_text,
    }
}

fn resolve_error_source(
    primary_path: &Path,
    preferred_field: &str,
    fallback_field: &str,
    provenance: Option<&OverlayProvenance>,
    session: &mut LoadSession,
) -> (PathBuf, String) {
    let source_path = provenance
        .and_then(|prov| {
            prov.source_file_for(preferred_field)
                .or_else(|| prov.source_file_for(fallback_field))
        })
        .unwrap_or(primary_path)
        .to_path_buf();
    let raw_text = session
        .text(&source_path, false)
        .map(|text| text.to_string())
        .unwrap_or_default();
    (source_path, raw_text)
}

fn parse_serde_unknown_item<'a>(message: &'a str, prefix: &str) -> Option<(&'a str, Vec<&'a str>)> {
    let start = message.find(prefix)?;
    let rest = &message[start + prefix.len()..];
    let rest = rest.trim_start().strip_prefix('`')?;
    let (item, after) = rest.split_once('`')?;
    let candidates = after
        .split_once("expected")
        .map(|(_, tail)| tail.split('`').skip(1).step_by(2).collect::<Vec<_>>())
        .unwrap_or_default();
    Some((item, candidates))
}

fn parse_missing_field(message: &str) -> Option<&str> {
    let rest = message.split_once("missing field `")?.1;
    rest.split_once('`').map(|(field, _)| field)
}

fn suggest_spec_key<'a>(given: &str, candidates: &[&'a str]) -> Option<&'a str> {
    if let Some(best) = crate::suggest::nearest_default(given, candidates) {
        return Some(best);
    }
    let lower = given.to_ascii_lowercase();
    let alias_target = match lower.as_str() {
        "memory" | "ram" | "mem_per_node" => Some("mem"),
        "walltime" | "timelimit" | "time_limit" | "wall_time" => Some("time"),
        "cpus" | "cpu" | "cores" => Some("cpus_per_task"),
        "gpu" => Some("gpus"),
        "queue" => Some("partition"),
        "tasks" => Some("ntasks"),
        "tasks_per_node" => Some("ntasks_per_node"),
        "name" => Some("job_name"),
        "workdir" | "cwd" => Some("working_dir"),
        "env_vars" => Some("environment"),
        "cmd" => Some("command"),
        "timeout_seconds" => Some("timeout"),
        "interval_seconds" => Some("interval"),
        _ => None,
    };
    if let Some(target) = alias_target
        && let Some(&matched) = candidates.iter().find(|&&candidate| candidate == target)
    {
        return Some(matched);
    }
    // Prefix match (e.g. "mem" is a prefix of "memory" or vice versa) when unique.
    let prefix_matches: Vec<&'a str> = candidates
        .iter()
        .copied()
        .filter(|candidate| {
            let cand_lower = candidate.to_ascii_lowercase();
            (cand_lower.len() >= 3 && lower.starts_with(&cand_lower))
                || (lower.len() >= 3 && cand_lower.starts_with(&lower))
        })
        .collect();
    if prefix_matches.len() == 1 {
        return Some(prefix_matches[0]);
    }
    None
}

fn translate_serde_type_error(field: &str, message: &str) -> Option<(String, String, String)> {
    let (prefix_kind, rest) = if let Some(rest) = message.strip_prefix("invalid type: ") {
        ("type", rest)
    } else {
        let rest = message.strip_prefix("invalid value: ")?;
        ("value", rest)
    };
    let (got_raw, expected_raw) = rest.split_once(", expected ")?;
    let expected_raw = expected_raw.trim();
    let got_friendly = friendly_serde_got(got_raw.trim());
    let leaf = field
        .rsplit('.')
        .next()
        .unwrap_or("value")
        .split('[')
        .next()
        .unwrap_or("value");

    match expected_raw {
        "u8" | "u16" | "u32" | "u64" | "usize" | "an integer" => {
            let example = integer_example_for_field(leaf);
            let expected_phrase = if prefix_kind == "value" {
                format!("a non-negative whole number, e.g. {example}")
            } else {
                format!("a whole number, e.g. {example}")
            };
            Some((
                format!("expected {expected_phrase}, got {got_friendly}"),
                "expected a whole number".to_string(),
                format!(
                    "Set `{leaf}` to a non-negative whole number without quotes (for example `{example}`)."
                ),
            ))
        }
        "i8" | "i16" | "i32" | "i64" | "isize" => {
            let example = integer_example_for_field(leaf);
            Some((
                format!("expected a whole number, e.g. {example}, got {got_friendly}"),
                "expected a whole number".to_string(),
                format!("Set `{leaf}` to a whole number without quotes (for example `{example}`)."),
            ))
        }
        "a boolean" => Some((
            format!("expected true or false, got {got_friendly}"),
            "expected true or false".to_string(),
            format!("Use an unquoted boolean value: `{leaf}: true` or `{leaf}: false`."),
        )),
        "a string" => Some((
            format!("expected a string, got {got_friendly}"),
            "expected a string".to_string(),
            format!(
                "Quote values that YAML parses as numbers or booleans (for example `{leaf}: \"value\"`)."
            ),
        )),
        "a sequence" => Some((
            format!("expected a YAML list, got {got_friendly}"),
            "expected a list".to_string(),
            format!("Write `{leaf}` as a YAML list (for example `{leaf}: [item1, item2]`)."),
        )),
        "a map" => Some((
            format!("expected a mapping (key: value pairs), got {got_friendly}"),
            "expected a mapping".to_string(),
            format!("Write `{leaf}` as a YAML mapping of `key: value` entries."),
        )),
        _ => None,
    }
}

fn friendly_serde_got(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("integer `")
        && let Some(num) = rest.strip_suffix('`')
    {
        return format!("integer {num}");
    }
    if let Some(rest) = raw.strip_prefix("boolean `")
        && let Some(val) = rest.strip_suffix('`')
    {
        return format!("boolean {val}");
    }
    if let Some(rest) = raw.strip_prefix("floating point `")
        && let Some(val) = rest.strip_suffix('`')
    {
        return format!("decimal number {val}");
    }
    if raw == "unit value" {
        return "null/empty value".to_string();
    }
    raw.to_string()
}

fn integer_example_for_field(leaf: &str) -> String {
    match leaf {
        "gpus" | "gpus_per_node" | "gpus_per_task" => format!("{leaf}: 2"),
        "nodes" => "nodes: 2".to_string(),
        "ntasks" | "ntasks_per_node" => format!("{leaf}: 4"),
        "cpus_per_task" | "cpus_per_gpu" => format!("{leaf}: 4"),
        "port" => "port: 8080".to_string(),
        "status_code" => "status_code: 200".to_string(),
        "exit_code" => "exit_code: 0".to_string(),
        "max_restarts" | "max_restarts_in_window" => format!("{leaf}: 3"),
        "node_percent" => "node_percent: 50".to_string(),
        "tensor" | "pipeline" => format!("{leaf}: 2"),
        _ => format!("{leaf}: 1"),
    }
}

pub(super) fn format_yaml_syntax_error(
    path: &Path,
    raw: &str,
    err: &serde_norway::Error,
) -> SpecError {
    let raw_msg = err.to_string();
    let loc = err.location();
    let (span, has_tab) = yaml_error_span_and_tab_check(raw, loc, &raw_msg);
    let (label, help_text) = if has_tab {
        (
            "tab indentation is not allowed in YAML".to_string(),
            "YAML forbids tab characters for indentation; replace leading tabs with spaces (typically 2 spaces per indentation level).".to_string(),
        )
    } else {
        (
            "invalid YAML syntax here".to_string(),
            "Fix the YAML syntax error (check indentation with spaces, colons followed by a space, and quote values containing ':' or '#').".to_string(),
        )
    };
    SpecError::YamlSyntax {
        path: path.to_path_buf(),
        message: raw_msg,
        src: miette::NamedSource::new(path.display().to_string(), raw.to_string()),
        span,
        label,
        help_text,
    }
}

fn yaml_error_span_and_tab_check(
    raw: &str,
    loc: Option<serde_norway::Location>,
    raw_msg: &str,
) -> (Option<miette::SourceSpan>, bool) {
    let msg_mentions_tab = raw_msg.to_ascii_lowercase().contains("tab");
    let Some(loc) = loc else {
        return (None, msg_mentions_tab);
    };
    let line_1based = loc.line();
    let col_1based = loc.column();

    // Inspect the reported line (and immediately preceding line) for leading tabs.
    let mut current_line_start = 0usize;
    let mut target_line: Option<(usize, &str)> = None;
    let mut prev_line: Option<(usize, &str)> = None;
    for (idx, line) in raw.split_inclusive('\n').enumerate() {
        if idx + 1 == line_1based {
            target_line = Some((current_line_start, line));
            break;
        }
        prev_line = Some((current_line_start, line));
        current_line_start += line.len();
    }

    for candidate in [target_line, prev_line].into_iter().flatten() {
        let (line_start, line_str) = candidate;
        let leading_spaces = line_str.bytes().take_while(|&b| b == b' ').count();
        if line_str.as_bytes().get(leading_spaces) == Some(&b'\t') {
            let tab_offset = line_start + leading_spaces;
            let tab_len = line_str[leading_spaces..]
                .bytes()
                .take_while(|&b| b == b'\t')
                .count()
                .max(1);
            return (
                Some(miette::SourceSpan::new(tab_offset.into(), tab_len)),
                true,
            );
        }
    }

    let offset = if let Some((line_start, line_str)) = target_line {
        let col_offset = line_str
            .char_indices()
            .nth(col_1based.saturating_sub(1))
            .map(|(byte_idx, _)| byte_idx)
            .unwrap_or_else(|| {
                let trimmed = line_str.trim_end_matches(['\r', '\n']);
                trimmed
                    .char_indices()
                    .next_back()
                    .map_or(0, |(byte_idx, _)| byte_idx)
            });
        line_start + col_offset
    } else if loc.index() < raw.len() {
        raw.floor_char_boundary(loc.index())
    } else {
        raw.char_indices()
            .next_back()
            .map_or(0, |(byte_idx, _)| byte_idx)
    };

    let span = if raw.is_empty() {
        None
    } else {
        let safe_offset = raw.floor_char_boundary(offset.min(raw.len().saturating_sub(1)));
        let len = raw[safe_offset..]
            .chars()
            .next()
            .map(char::len_utf8)
            .unwrap_or(1);
        Some(miette::SourceSpan::new(safe_offset.into(), len))
    };
    (span, msg_mentions_tab)
}

#[derive(Debug)]
enum PathSegment {
    Key(String),
    Index(usize),
}

fn parse_dotted_path_segments(field_path: &str) -> Vec<PathSegment> {
    let mut segments = Vec::new();
    for part in field_path.split('.') {
        if part.is_empty() {
            continue;
        }
        let mut rest = part;
        while let Some(open) = rest.find('[') {
            let head = &rest[..open];
            if !head.is_empty() {
                segments.push(PathSegment::Key(head.to_string()));
            }
            if let Some(close) = rest[open + 1..].find(']') {
                let inner = &rest[open + 1..open + 1 + close];
                if let Ok(idx) = inner.parse::<usize>() {
                    segments.push(PathSegment::Index(idx));
                } else if !inner.is_empty() {
                    segments.push(PathSegment::Key(inner.to_string()));
                }
                rest = &rest[open + 1 + close + 1..];
            } else {
                rest = "";
                break;
            }
        }
        if !rest.is_empty() {
            segments.push(PathSegment::Key(rest.to_string()));
        }
    }
    segments
}

/// Locates a dotted/indexed field path inside raw YAML source text so miette
/// can underline the offending key or value.
fn locate_yaml_field_span(
    raw: &str,
    field_path: &str,
    highlight_value: bool,
) -> Option<miette::SourceSpan> {
    if raw.is_empty() || field_path.is_empty() {
        return None;
    }
    let segments = parse_dotted_path_segments(field_path);
    if segments.is_empty() {
        return None;
    }

    let mut depth = 0usize;
    let mut parent_indents: Vec<Option<usize>> = vec![None; segments.len()];
    let mut seq_counts: Vec<usize> = vec![0; segments.len()];
    let mut offset = 0usize;

    for line in raw.split_inclusive('\n') {
        let line_start = offset;
        offset += line.len();
        let trimmed_nl = line.trim_end_matches(['\r', '\n']);
        let trimmed = trimmed_nl.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let indent = trimmed_nl.bytes().take_while(|&b| b == b' ').count();

        // Pop any matched depths whose parent scope has ended.
        while depth > 0 {
            if let Some(parent_indent) = parent_indents[depth - 1]
                && indent <= parent_indent
            {
                depth -= 1;
                seq_counts[depth] = 0;
                continue;
            }
            break;
        }

        let Some(seg) = segments.get(depth) else {
            break;
        };

        match seg {
            PathSegment::Key(expected_key) => {
                if let Some((key_start, key_end, val_start, val_end)) =
                    match_yaml_mapping_line(trimmed_nl, indent, expected_key)
                {
                    if depth + 1 == segments.len() {
                        let (rel_start, rel_end) = if highlight_value && val_end > val_start {
                            (val_start, val_end)
                        } else {
                            (key_start, key_end)
                        };
                        return Some(miette::SourceSpan::new(
                            (line_start + rel_start).into(),
                            rel_end.saturating_sub(rel_start).max(1),
                        ));
                    }
                    parent_indents[depth] = Some(indent);
                    depth += 1;
                    if depth < seq_counts.len() {
                        seq_counts[depth] = 0;
                    }
                }
            }
            PathSegment::Index(target_idx) => {
                let after_indent = &trimmed_nl[indent..];
                if let Some(after_dash) = after_indent
                    .strip_prefix("- ")
                    .or_else(|| (after_indent == "-").then_some(""))
                {
                    let current_idx = seq_counts[depth];
                    seq_counts[depth] += 1;
                    if current_idx == *target_idx {
                        if depth + 1 == segments.len() {
                            let val_trim = after_dash.trim();
                            let rel_start = indent + 2;
                            let len = val_trim.len().max(1);
                            return Some(miette::SourceSpan::new(
                                (line_start + rel_start.min(trimmed_nl.len())).into(),
                                len,
                            ));
                        }
                        parent_indents[depth] = Some(indent);
                        depth += 1;
                        if depth < seq_counts.len() {
                            seq_counts[depth] = 0;
                        }
                        // Handle `- key: value` on the same line as the sequence dash.
                        if let Some(PathSegment::Key(next_key)) = segments.get(depth) {
                            let inline_indent = indent + 2;
                            if let Some((key_start, key_end, val_start, val_end)) =
                                match_yaml_mapping_line(trimmed_nl, inline_indent, next_key)
                            {
                                if depth + 1 == segments.len() {
                                    let (rel_start, rel_end) =
                                        if highlight_value && val_end > val_start {
                                            (val_start, val_end)
                                        } else {
                                            (key_start, key_end)
                                        };
                                    return Some(miette::SourceSpan::new(
                                        (line_start + rel_start).into(),
                                        rel_end.saturating_sub(rel_start).max(1),
                                    ));
                                }
                                parent_indents[depth] = Some(inline_indent);
                                depth += 1;
                                if depth < seq_counts.len() {
                                    seq_counts[depth] = 0;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    None
}

fn match_yaml_mapping_line(
    line: &str,
    start_offset: usize,
    expected_key: &str,
) -> Option<(usize, usize, usize, usize)> {
    let slice = line.get(start_offset..)?;
    let colon_rel = slice.find(':')?;
    let raw_key = slice[..colon_rel].trim();
    let unquoted = raw_key
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .or_else(|| {
            raw_key
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
        })
        .unwrap_or(raw_key);
    if unquoted != expected_key {
        return None;
    }
    let key_start = start_offset + (slice.len() - slice.trim_start().len());
    let key_end = start_offset + colon_rel;
    let after_colon = &slice[colon_rel + 1..];
    let after_ws_len = after_colon.len() - after_colon.trim_start().len();
    let val_start = start_offset + colon_rel + 1 + after_ws_len;
    let val_slice = after_colon.trim_start();
    // Trim trailing comment (` # ...`) if not inside quotes.
    let val_trimmed = val_slice.split(" #").next().unwrap_or(val_slice).trim_end();
    let val_end = val_start + val_trimmed.len();
    Some((key_start, key_end, val_start, val_end))
}
