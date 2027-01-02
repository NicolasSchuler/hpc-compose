use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use serde_norway::{Mapping, Value};

use super::compose::ComposeSpec;
use super::validation::{explain_authoring_type_error, validate_root};
use crate::domain::{MountParts, split_mount_parts};
use crate::spec_error::SpecError;

/// Tracks which compose file (base or overlay) supplied the winning value for
/// each canonical dotted spec field path (e.g. `slurm.partition`,
/// `services.app.image`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OverlayProvenance {
    /// Winning source compose file per canonical dotted field path.
    pub field_sources: BTreeMap<String, PathBuf>,
}

impl OverlayProvenance {
    /// Returns the winning compose file for `field_path`, falling back to the
    /// nearest recorded ancestor path when `field_path` names a finer sub-key
    /// (for example `services.app.readiness.tcp` -> `services.app.readiness`).
    #[must_use]
    pub fn source_file_for(&self, field_path: &str) -> Option<&Path> {
        let normalized = normalize_provenance_field_path(field_path);
        for candidate in [field_path, normalized.as_str()] {
            if let Some(path) = self.field_sources.get(candidate) {
                return Some(path.as_path());
            }
        }
        let mut prefix = normalized.as_str();
        while let Some((parent, _)) = prefix.rsplit_once('.') {
            if let Some(path) = self.field_sources.get(parent) {
                return Some(path.as_path());
            }
            prefix = parent;
        }
        None
    }

    fn record_tree(&mut self, prefix: &str, value: &Value, source_file: &Path) {
        if !prefix.is_empty() {
            self.field_sources
                .insert(prefix.to_string(), source_file.to_path_buf());
        }
        if let Value::Mapping(map) = value {
            for (k, v) in map {
                if let Some(key) = k.as_str() {
                    let child = join_field_path(prefix, key);
                    self.record_tree(&child, v, source_file);
                }
            }
        }
    }

    fn erase_subtree(&mut self, prefix: &str) {
        if prefix.is_empty() {
            self.field_sources.clear();
            return;
        }
        let dotted = format!("{prefix}.");
        self.field_sources
            .retain(|k, _| k != prefix && !k.starts_with(&dotted));
    }
}

fn normalize_provenance_field_path(field_path: &str) -> String {
    if !field_path.contains('[') {
        return field_path.to_string();
    }
    let mut out = String::with_capacity(field_path.len());
    let mut chars = field_path.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '[' {
            let mut inner = String::new();
            for next in chars.by_ref() {
                if next == ']' {
                    break;
                }
                inner.push(next);
            }
            if !inner.is_empty() {
                if !out.is_empty() && !out.ends_with('.') {
                    out.push('.');
                }
                out.push_str(&inner);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn join_field_path(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_string()
    } else {
        format!("{prefix}.{key}")
    }
}

pub(super) fn load_raw_spec(path: &Path) -> Result<ComposeSpec> {
    load_raw_spec_with_root_text(path, None)
}

pub(super) fn load_raw_specs_with_provenance(
    paths: &[PathBuf],
) -> Result<(ComposeSpec, OverlayProvenance)> {
    LoadSession::default().parse(paths)
}

/// One cached document in a [`LoadSession`], keeping the caller-supplied
/// path for diagnostics alongside the read snapshot.
#[derive(Clone)]
struct CachedDocument {
    display_path: PathBuf,
    contents: Result<Arc<str>, Arc<std::io::Error>>,
}

/// All documents used by one ordered stack, including shared extends targets.
/// Keep the original text so lint can examine the same bytes as the parser.
#[derive(Clone, Default)]
pub(super) struct LoadSession {
    loading: Vec<PathBuf>,
    documents: BTreeMap<PathBuf, CachedDocument>,
}

impl LoadSession {
    pub(super) fn parse(&mut self, paths: &[PathBuf]) -> Result<(ComposeSpec, OverlayProvenance)> {
        ensure!(
            !paths.is_empty(),
            "at least one compose file path is required"
        );
        let mut provenance = OverlayProvenance::default();
        let merged = load_merged_authoring_value(paths, Some(&mut provenance), self)?;
        validate_root(&merged)?;
        let spec = deserialize_spec(&paths[0], merged, Some(&provenance), self)?;
        Ok((spec, provenance))
    }

    /// A mutation based on an earlier preview must still target those bytes.
    /// Read only for this check, never reparse or silently update a decision.
    pub(super) fn verify_unchanged(&self) -> Result<()> {
        for (identity, doc) in &self.documents {
            let Ok(original) = &doc.contents else {
                bail!("cannot verify Compose input {}", doc.display_path.display());
            };
            let current = fs::read(identity).with_context(|| {
                format!(
                    "failed to recheck Compose input {}",
                    doc.display_path.display()
                )
            })?;
            ensure!(
                current == original.as_bytes(),
                "Compose input {} changed after it was loaded. Rerun the command to review the updated configuration",
                doc.display_path.display(),
            );
        }
        Ok(())
    }

    pub(super) fn text(&mut self, path: &Path, is_root: bool) -> Result<Arc<str>> {
        let identity = spec_identity(path);
        self.documents
            .entry(identity)
            .or_insert_with(|| CachedDocument {
                display_path: path.to_path_buf(),
                contents: fs::read_to_string(path).map(Arc::from).map_err(Arc::new),
            })
            .contents
            .clone()
            .map_err(|source| -> anyhow::Error {
                if is_root && source.kind() == std::io::ErrorKind::NotFound {
                    return SpecError::SpecFileNotFound {
                        path: path.to_path_buf(),
                    }
                    .into();
                }
                SpecError::LoadFailed {
                    path: path.to_path_buf(),
                    source: source.into(),
                }
                .into()
            })
    }
}

pub(super) fn load_raw_spec_from_str(path: &Path, raw: &str) -> Result<ComposeSpec> {
    load_raw_spec_with_root_text(path, Some(raw))
}

fn load_merged_authoring_value(
    paths: &[PathBuf],
    mut provenance: Option<&mut OverlayProvenance>,
    session: &mut LoadSession,
) -> Result<Value> {
    let base_path = &paths[0];
    let raw_base = load_resolved_value(base_path, session)?;
    let mut merged = strip_and_validate_tags(raw_base, "", base_path)?;
    if let Some(prov) = provenance.as_deref_mut() {
        prov.record_tree("", &merged, base_path);
    }
    for overlay_path in &paths[1..] {
        let overlay = load_resolved_value(overlay_path, session)?;
        merged = merge_overlay_root(merged, overlay, overlay_path, provenance.as_deref_mut())?;
    }
    Ok(merged)
}

#[cfg(feature = "fuzzing")]
fn reject_unresolved_extends(value: &Value, document: &str) -> Result<()> {
    let Some(root) = value.as_mapping() else {
        return Ok(());
    };
    if root.contains_key(string_key("extends")) {
        bail!("{document} must not contain root extends");
    }
    if let Some(services) = root.get(string_key("services")).and_then(Value::as_mapping) {
        for (name, service) in services {
            if service
                .as_mapping()
                .is_some_and(|service| service.contains_key(string_key("extends")))
            {
                let name = name.as_str().unwrap_or("<unknown>");
                bail!("{document} service '{name}' must not contain extends");
            }
        }
    }
    Ok(())
}

#[cfg(feature = "fuzzing")]
pub(super) fn load_fuzz_raw_spec_from_str(raw: &str) -> Result<ComposeSpec> {
    let mut value: Value =
        serde_norway::from_str(raw).context("failed to parse YAML from fuzz input")?;
    reject_unresolved_extends(&value, "fuzz parser")?;
    desugar_document(&mut value)?;
    let value = strip_and_validate_tags(value, "", Path::new("<fuzz>"))?;
    validate_root(&value)?;
    serde_norway::from_value(value).context("failed to deserialize fuzz spec")
}

fn load_raw_spec_with_root_text(path: &Path, root_text: Option<&str>) -> Result<ComposeSpec> {
    let mut session = LoadSession::default();
    if let Some(raw) = root_text {
        session.documents.insert(
            spec_identity(path),
            CachedDocument {
                display_path: path.to_owned(),
                contents: Ok(raw.into()),
            },
        );
    }
    let raw = load_resolved_value(path, &mut session)?;
    let value = strip_and_validate_tags(raw, "", path)?;
    validate_root(&value)?;
    deserialize_spec(path, value, None, &mut session)
}

fn deserialize_spec(
    path: &Path,
    value: Value,
    provenance: Option<&OverlayProvenance>,
    session: &mut LoadSession,
) -> Result<ComposeSpec> {
    // Deserialize through a path tracker so a type mismatch names the exact
    // field (e.g. `services.app.slurm.nodes`), not just the file.
    serde_path_to_error::deserialize(&value).map_err(|err| {
        if let Some(friendly) = explain_authoring_type_error(&value, err.path()) {
            let field = err.path().to_string();
            let context = if field == "." {
                format!("failed to deserialize spec at {}", path.display())
            } else {
                format!(
                    "failed to deserialize spec at {} (field '{field}')",
                    path.display()
                )
            };
            return anyhow::Error::from(friendly).context(context);
        }
        let raw_field = err.path().to_string();
        let inner_msg = err.into_inner().to_string();
        format_serde_spec_error(path, &raw_field, &inner_msg, provenance, session).into()
    })
}

fn format_serde_spec_error(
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

fn format_yaml_syntax_error(path: &Path, raw: &str, err: &serde_norway::Error) -> SpecError {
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

fn load_resolved_value(path: &Path, session: &mut LoadSession) -> Result<Value> {
    let identity = spec_identity(path);
    if session.loading.contains(&identity) {
        bail!(
            "extends cycle detected while loading {}; stack: {}",
            path.display(),
            session
                .loading
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(" -> ")
        );
    }
    session.loading.push(identity);
    let result = (|| {
        let raw = session.text(path, session.loading.len() == 1)?;
        let mut value: Value = serde_norway::from_str(&raw)
            .map_err(|err| anyhow::Error::from(format_yaml_syntax_error(path, &raw, &err)))?;
        desugar_document(&mut value)?;
        resolve_top_level_extends(path, &mut value, session)?;
        resolve_service_extends(path, &mut value, session)?;
        Ok(value)
    })();
    session.loading.pop();
    result
}

fn spec_identity(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| {
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(path)
        };
        crate::path_util::normalize_path(absolute)
    })
}

// ---------------------------------------------------------------------------
// Per-file v2 shorthand desugaring (runs BEFORE extends and -f overlay merge)
// ---------------------------------------------------------------------------

fn desugar_with_tag<F>(value: &mut Value, transform: F) -> Result<()>
where
    F: FnOnce(&mut Value) -> Result<()>,
{
    match value {
        Value::Tagged(tagged) => {
            if tagged.tag == "!override" {
                transform(&mut tagged.value)?;
            }
            Ok(())
        }
        other => transform(other),
    }
}

fn desugar_document(value: &mut Value) -> Result<()> {
    desugar_with_tag(value, |inner| {
        let Some(root) = inner.as_mapping_mut() else {
            return Ok(());
        };
        if let Some(version) = root.get_mut(string_key("version"))
            && let Some(int_v) = version.as_u64()
        {
            *version = Value::String(int_v.to_string());
        }
        if let Some(runtime) = root.get_mut(string_key("runtime")) {
            desugar_with_tag(runtime, desugar_runtime_value)?;
        }
        if let Some(modules) = root.get_mut(string_key("modules")) {
            desugar_with_tag(modules, |v| desugar_modules_value(v, "modules"))?;
        }
        if let Some(slurm) = root.get_mut(string_key("slurm")) {
            desugar_with_tag(slurm, desugar_top_slurm)?;
        }
        if let Some(services) = root.get_mut(string_key("services")) {
            desugar_with_tag(services, |svcs| {
                if let Some(svc_map) = svcs.as_mapping_mut() {
                    for (name, svc) in svc_map.iter_mut() {
                        let svc_name = name.as_str().unwrap_or("<service>").to_string();
                        desugar_with_tag(svc, |v| desugar_service_value(v, &svc_name))?;
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    })
}

fn desugar_runtime_value(value: &mut Value) -> Result<()> {
    let Some(runtime) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(verify) = runtime.get_mut(string_key("verify")) {
        desugar_with_tag(verify, |v| {
            if let Value::String(raw) = v {
                let policy = raw.trim().to_string();
                let mut map = Mapping::new();
                map.insert(string_key("policy"), Value::String(policy));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_modules_value(value: &mut Value, field: &str) -> Result<()> {
    if let Value::Sequence(items) = value {
        for (index, item) in items.iter().enumerate() {
            if !matches!(item, Value::String(_)) {
                bail!("{field}[{index}] must be a string");
            }
        }
        let load = std::mem::take(items);
        let mut map = Mapping::new();
        map.insert(string_key("load"), Value::Sequence(load));
        *value = Value::Mapping(map);
    }
    Ok(())
}

fn desugar_top_slurm(value: &mut Value) -> Result<()> {
    let Some(slurm) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(metrics) = slurm.get_mut(string_key("metrics")) {
        desugar_with_tag(metrics, desugar_metrics_value)?;
    }
    if let Some(watchdog) = slurm.get_mut(string_key("watchdog")) {
        desugar_with_tag(watchdog, desugar_watchdog_value)?;
    }
    if let Some(complete_on) = slurm.get_mut(string_key("complete_on")) {
        desugar_with_tag(complete_on, |v| {
            if let Value::String(svc) = v {
                let single = std::mem::take(svc);
                *v = Value::Sequence(vec![Value::String(single)]);
            }
            Ok(())
        })?;
    }
    if let Some(resume) = slurm.get_mut(string_key("resume")) {
        desugar_with_tag(resume, |v| {
            if let Value::String(path) = v {
                let mut map = Mapping::new();
                map.insert(string_key("path"), Value::String(std::mem::take(path)));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    if let Some(notify) = slurm.get_mut(string_key("notify")) {
        desugar_with_tag(notify, |v| {
            if let Value::String(addr) = v {
                let mut map = Mapping::new();
                map.insert(string_key("to"), Value::String(std::mem::take(addr)));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    if let Some(signal) = slurm.get_mut(string_key("signal")) {
        desugar_with_tag(signal, desugar_signal_value)?;
    }
    if let Some(bb) = slurm.get_mut(string_key("burst_buffer")) {
        desugar_with_tag(bb, |v| {
            match v {
                Value::String(line) => {
                    let mut map = Mapping::new();
                    map.insert(
                        string_key("directives"),
                        Value::Sequence(vec![Value::String(std::mem::take(line))]),
                    );
                    *v = Value::Mapping(map);
                }
                Value::Sequence(lines) => {
                    let mut map = Mapping::new();
                    map.insert(
                        string_key("directives"),
                        Value::Sequence(std::mem::take(lines)),
                    );
                    *v = Value::Mapping(map);
                }
                _ => {}
            }
            Ok(())
        })?;
    }
    if let Some(dep) = slurm.get_mut(string_key("dependency")) {
        desugar_with_tag(dep, desugar_dependency_value)?;
    }
    if let Some(artifacts) = slurm.get_mut(string_key("artifacts")) {
        desugar_with_tag(artifacts, |v| {
            if let Some(art_map) = v.as_mapping_mut()
                && let Some(bundles) = art_map.get_mut(string_key("bundles"))
            {
                desugar_with_tag(bundles, |b| {
                    if let Some(b_map) = b.as_mapping_mut() {
                        for (_, bundle_val) in b_map.iter_mut() {
                            desugar_with_tag(bundle_val, |bv| {
                                if let Value::Sequence(paths) = bv {
                                    let mut map = Mapping::new();
                                    map.insert(
                                        string_key("paths"),
                                        Value::Sequence(std::mem::take(paths)),
                                    );
                                    *bv = Value::Mapping(map);
                                }
                                Ok(())
                            })?;
                        }
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })?;
    }
    if let Some(phases) = slurm.get_mut(string_key("phases")) {
        desugar_with_tag(phases, |v| {
            if let Some(seq) = v.as_sequence_mut() {
                for (index, phase_val) in seq.iter_mut().enumerate() {
                    if let Some(phase) = phase_val.as_mapping_mut() {
                        for slot in ["enter", "exit"] {
                            if let Some(trigger) = phase.get_mut(string_key(slot)) {
                                let label = format!("slurm.phases[{index}].{slot}");
                                desugar_with_tag(trigger, |tv| {
                                    desugar_phase_trigger_value(tv, &label)
                                })?;
                            }
                        }
                    }
                }
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_metrics_value(value: &mut Value) -> Result<()> {
    match value {
        Value::Bool(enabled) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(*enabled));
            *value = Value::Mapping(map);
        }
        Value::String(interval) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(true));
            map.insert(
                string_key("interval"),
                Value::String(std::mem::take(interval)),
            );
            *value = Value::Mapping(map);
        }
        Value::Number(n) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(true));
            map.insert(string_key("interval"), Value::Number(n.clone()));
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_watchdog_value(value: &mut Value) -> Result<()> {
    match value {
        Value::Bool(enabled) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(*enabled));
            *value = Value::Mapping(map);
        }
        Value::String(action) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(true));
            map.insert(string_key("action"), Value::String(std::mem::take(action)));
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_signal_value(value: &mut Value) -> Result<()> {
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    let (batch_shell, rest) = if let Some(after) = trimmed.strip_prefix("B:") {
        (true, after)
    } else {
        (false, trimmed)
    };
    let Some((name, at_raw)) = rest.split_once('@') else {
        bail!(
            "slurm.signal shorthand '{trimmed}' must use '[B:]<SIGNAL>@<DURATION>' (for example 'USR1@90s' or 'B:USR1@2m')"
        );
    };
    if name.trim().is_empty() || at_raw.trim().is_empty() {
        bail!(
            "slurm.signal shorthand '{trimmed}' must specify both signal name and lead time (for example 'USR1@90s')"
        );
    }
    let mut map = Mapping::new();
    map.insert(string_key("name"), Value::String(name.trim().to_string()));
    let at_trimmed = at_raw.trim();
    if at_trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let secs = at_trimmed
            .parse::<u64>()
            .with_context(|| format!("invalid slurm.signal lead time '{at_trimmed}'"))?;
        map.insert(string_key("at"), Value::Number(secs.into()));
    } else {
        map.insert(string_key("at"), Value::String(at_trimmed.to_string()));
    }
    if batch_shell {
        map.insert(string_key("shell"), Value::String("batch".into()));
    }
    *value = Value::Mapping(map);
    Ok(())
}

fn desugar_dependency_value(value: &mut Value) -> Result<()> {
    match value {
        Value::Number(n) => {
            let mut map = Mapping::new();
            map.insert(string_key("id"), Value::String(n.to_string()));
            map.insert(string_key("condition"), Value::String("afterok".into()));
            *value = Value::Mapping(map);
        }
        Value::String(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!("slurm.dependency shorthand must not be empty");
            }
            let mut map = Mapping::new();
            let mut saw_id = false;
            for part in trimmed.split('+') {
                let token = part.trim();
                if token.is_empty() {
                    bail!("slurm.dependency shorthand '{trimmed}' contains an empty '+' clause");
                }
                if token == "singleton" {
                    map.insert(string_key("singleton"), Value::Bool(true));
                    continue;
                }
                if saw_id {
                    bail!(
                        "slurm.dependency shorthand '{trimmed}' specifies multiple job ids; only one job id (optionally combined with '+singleton') is supported"
                    );
                }
                saw_id = true;
                if let Some((cond, id)) = token.split_once(':') {
                    map.insert(string_key("condition"), Value::String(cond.to_string()));
                    map.insert(string_key("id"), Value::String(id.to_string()));
                } else {
                    map.insert(string_key("id"), Value::String(token.to_string()));
                    map.insert(string_key("condition"), Value::String("afterok".into()));
                }
            }
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_phase_trigger_value(value: &mut Value, field: &str) -> Result<()> {
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    if trimmed == "marker" {
        let mut map = Mapping::new();
        map.insert(string_key("type"), Value::String("marker".into()));
        *value = Value::Mapping(map);
        return Ok(());
    }
    let Some((service, rest)) = trimmed.split_once(':') else {
        bail!(
            "{field} shorthand '{trimmed}' must be 'marker', '<service>:marker', '<service>:started|healthy|exited', or '<service>:log:<pattern>'"
        );
    };
    let mut map = Mapping::new();
    if rest == "marker" {
        map.insert(string_key("type"), Value::String("marker".into()));
        map.insert(string_key("service"), Value::String(service.to_string()));
    } else if matches!(rest, "started" | "healthy" | "ready" | "exited") {
        let on = if rest == "ready" { "healthy" } else { rest };
        map.insert(string_key("type"), Value::String("service".into()));
        map.insert(string_key("service"), Value::String(service.to_string()));
        map.insert(string_key("on"), Value::String(on.to_string()));
    } else if let Some(pattern) = rest.strip_prefix("log:") {
        map.insert(string_key("type"), Value::String("log".into()));
        map.insert(string_key("service"), Value::String(service.to_string()));
        map.insert(string_key("pattern"), Value::String(pattern.to_string()));
    } else {
        bail!(
            "{field} shorthand '{trimmed}' has unrecognized trigger '{rest}'; expected 'marker', 'started', 'healthy', 'exited', or 'log:<pattern>'"
        );
    }
    *value = Value::Mapping(map);
    Ok(())
}

fn desugar_service_value(value: &mut Value, service_name: &str) -> Result<()> {
    let Some(service) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(modules) = service.get_mut(string_key("modules")) {
        let field = format!("service '{service_name}' modules");
        desugar_with_tag(modules, |v| desugar_modules_value(v, &field))?;
    }
    if let Some(prepare) = service.get_mut(string_key("prepare")) {
        desugar_with_tag(prepare, desugar_prepare_value)?;
    }
    if let Some(depends_on) = service.get_mut(string_key("depends_on")) {
        desugar_with_tag(depends_on, desugar_depends_on_value)?;
    }
    if let Some(readiness) = service.get_mut(string_key("readiness")) {
        let field = format!("service '{service_name}' readiness");
        desugar_with_tag(readiness, |v| desugar_readiness_value(v, &field))?;
    }
    if let Some(slurm) = service.get_mut(string_key("slurm")) {
        desugar_with_tag(slurm, |v| desugar_service_slurm(v, service_name))?;
    }
    Ok(())
}

fn desugar_prepare_value(value: &mut Value) -> Result<()> {
    match value {
        Value::String(cmd) => {
            let mut map = Mapping::new();
            map.insert(
                string_key("commands"),
                Value::Sequence(vec![Value::String(std::mem::take(cmd))]),
            );
            *value = Value::Mapping(map);
        }
        Value::Sequence(cmds) => {
            let mut map = Mapping::new();
            map.insert(
                string_key("commands"),
                Value::Sequence(std::mem::take(cmds)),
            );
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_depends_on_value(value: &mut Value) -> Result<()> {
    let Some(map) = value.as_mapping_mut() else {
        return Ok(());
    };
    for (_, cond_val) in map.iter_mut() {
        desugar_with_tag(cond_val, |v| {
            if let Value::String(cond) = v {
                let normalized = match cond.as_str() {
                    "started" => "service_started",
                    "healthy" => "service_healthy",
                    "completed_successfully" => "service_completed_successfully",
                    other => other,
                };
                let mut inner = Mapping::new();
                inner.insert(
                    string_key("condition"),
                    Value::String(normalized.to_string()),
                );
                *v = Value::Mapping(inner);
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_readiness_value(value: &mut Value, field: &str) -> Result<()> {
    if let Value::Number(num) = value {
        let Some(port) = num.as_u64().and_then(|v| u16::try_from(v).ok()) else {
            bail!("{field} integer port shorthand must be between 1 and 65535");
        };
        let mut map = Mapping::new();
        map.insert(string_key("type"), Value::String("tcp".into()));
        map.insert(string_key("port"), Value::Number(port.into()));
        *value = Value::Mapping(map);
        return Ok(());
    }
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    let mut map = Mapping::new();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        map.insert(string_key("type"), Value::String("http".into()));
        map.insert(string_key("url"), Value::String(trimmed.to_string()));
    } else if let Some(rest) = trimmed.strip_prefix("tcp://") {
        let Some((host, port_str)) = rest.rsplit_once(':') else {
            bail!(
                "{field} shorthand '{trimmed}' must include a port (for example 'tcp://localhost:8080')"
            );
        };
        let port = port_str.parse::<u16>().with_context(|| {
            format!("{field} shorthand '{trimmed}' has invalid TCP port '{port_str}'")
        })?;
        map.insert(string_key("type"), Value::String("tcp".into()));
        if !host.is_empty() {
            map.insert(string_key("host"), Value::String(host.to_string()));
        }
        map.insert(string_key("port"), Value::Number(port.into()));
    } else if let Some(port_str) = trimmed.strip_prefix("tcp:") {
        let port = port_str.parse::<u16>().with_context(|| {
            format!("{field} shorthand '{trimmed}' has invalid TCP port '{port_str}'")
        })?;
        map.insert(string_key("type"), Value::String("tcp".into()));
        map.insert(string_key("port"), Value::Number(port.into()));
    } else if let Some(dur) = trimmed.strip_prefix("sleep:") {
        map.insert(string_key("type"), Value::String("sleep".into()));
        let dur_trimmed = dur.trim();
        if dur_trimmed.bytes().all(|b| b.is_ascii_digit()) && !dur_trimmed.is_empty() {
            let secs = dur_trimmed.parse::<u64>().with_context(|| {
                format!("{field} shorthand '{trimmed}' has invalid sleep duration")
            })?;
            map.insert(string_key("duration"), Value::Number(secs.into()));
        } else {
            map.insert(
                string_key("duration"),
                Value::String(dur_trimmed.to_string()),
            );
        }
    } else if let Some(pattern) = trimmed.strip_prefix("log:") {
        map.insert(string_key("type"), Value::String("log".into()));
        map.insert(string_key("pattern"), Value::String(pattern.to_string()));
    } else if let Some((host, port_str)) = trimmed.rsplit_once(':')
        && !host.is_empty()
        && !host.contains("://")
        && let Ok(port) = port_str.parse::<u16>()
    {
        map.insert(string_key("type"), Value::String("tcp".into()));
        map.insert(string_key("host"), Value::String(host.to_string()));
        map.insert(string_key("port"), Value::Number(port.into()));
    } else {
        bail!(
            "{field} shorthand '{trimmed}' is not recognized; use 'http(s)://...', 'tcp://host:port', 'tcp:<port>', 'sleep:<duration>', 'log:<pattern>', or a mapping"
        );
    }
    *value = Value::Mapping(map);
    Ok(())
}

fn desugar_service_slurm(value: &mut Value, service_name: &str) -> Result<()> {
    let Some(slurm) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(placement) = slurm.get_mut(string_key("placement")) {
        let field = format!("service '{service_name}' slurm.placement");
        desugar_with_tag(placement, |v| desugar_placement_value(v, &field))?;
    }
    if let Some(mpi) = slurm.get_mut(string_key("mpi")) {
        desugar_with_tag(mpi, |v| {
            if let Value::String(mpi_type) = v {
                let mut map = Mapping::new();
                map.insert(string_key("type"), Value::String(std::mem::take(mpi_type)));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    if let Some(fp) = slurm.get_mut(string_key("failure_policy")) {
        let field = format!("service '{service_name}' slurm.failure_policy");
        desugar_with_tag(fp, |v| desugar_failure_policy_value(v, &field))?;
    }
    if let Some(scratch) = slurm.get_mut(string_key("scratch")) {
        desugar_with_tag(scratch, |v| {
            if let Value::Bool(enabled) = v {
                let mut map = Mapping::new();
                map.insert(string_key("enabled"), Value::Bool(*enabled));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_placement_value(value: &mut Value, field: &str) -> Result<()> {
    match value {
        Value::Number(n) => {
            let Some(index) = n.as_u64() else {
                bail!("{field} integer shorthand must be a non-negative node index");
            };
            let mut map = Mapping::new();
            map.insert(string_key("node_range"), Value::String(index.to_string()));
            *value = Value::Mapping(map);
        }
        Value::String(raw) => {
            let trimmed = raw.trim();
            let mut map = Mapping::new();
            if let Some(target) = trimmed.strip_prefix("share:") {
                map.insert(string_key("share_with"), Value::String(target.to_string()));
            } else if let Some(cnt_str) = trimmed.strip_prefix("count:") {
                let cnt = cnt_str.parse::<u32>().with_context(|| {
                    format!("{field} count shorthand '{trimmed}' must be a positive integer")
                })?;
                map.insert(string_key("node_count"), Value::Number(cnt.into()));
            } else if let Some(pct_str) = trimmed.strip_suffix('%') {
                let pct = pct_str.parse::<u32>().with_context(|| {
                    format!(
                        "{field} percentage shorthand '{trimmed}' must be an integer percentage"
                    )
                })?;
                map.insert(string_key("node_percent"), Value::Number(pct.into()));
            } else if let Some(range) = trimmed
                .strip_prefix("nodes:")
                .or_else(|| trimmed.strip_prefix("node:"))
            {
                map.insert(string_key("node_range"), Value::String(range.to_string()));
            } else {
                map.insert(string_key("node_range"), Value::String(trimmed.to_string()));
            }
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_failure_policy_value(value: &mut Value, field: &str) -> Result<()> {
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    let mut map = Mapping::new();
    match trimmed {
        "fail_job" | "abort" => {
            map.insert(string_key("mode"), Value::String("fail_job".into()));
        }
        "ignore" => {
            map.insert(string_key("mode"), Value::String("ignore".into()));
        }
        "restart" | "restart_on_failure" => {
            map.insert(
                string_key("mode"),
                Value::String("restart_on_failure".into()),
            );
        }
        other => {
            if let Some(count_str) = other.strip_prefix("restart:") {
                let count = count_str.parse::<u32>().with_context(|| {
                    format!(
                        "{field} shorthand '{trimmed}' must use a positive integer after 'restart:'"
                    )
                })?;
                map.insert(
                    string_key("mode"),
                    Value::String("restart_on_failure".into()),
                );
                map.insert(string_key("max_restarts"), Value::Number(count.into()));
            } else {
                bail!(
                    "{field} shorthand '{trimmed}' is not recognized; use 'fail_job', 'ignore', 'restart', 'restart:<count>', or a mapping"
                );
            }
        }
    }
    *value = Value::Mapping(map);
    Ok(())
}

// ---------------------------------------------------------------------------
// Extends resolution (shares the unified merge engine with -f overlays)
// ---------------------------------------------------------------------------

fn resolve_top_level_extends(
    path: &Path,
    value: &mut Value,
    session: &mut LoadSession,
) -> Result<()> {
    let Some(root) = value.as_mapping_mut() else {
        return Ok(());
    };
    let extends_key = string_key("extends");
    let Some(raw_extends) = root.remove(&extends_key) else {
        return Ok(());
    };
    let Some(base_path) = raw_extends.as_str() else {
        bail!("root extends must be a file path string");
    };
    let base_path = resolve_extends_path(path, base_path);
    let raw_base = load_resolved_value(&base_path, session)
        .with_context(|| format!("failed to resolve root extends {}", base_path.display()))?;
    let base = strip_and_validate_tags(raw_base, "", &base_path)?;
    let child = std::mem::replace(value, Value::Mapping(Mapping::new()));
    *value = merge_overlay_root(base, child, path, None)?;
    Ok(())
}

fn resolve_service_extends(
    path: &Path,
    value: &mut Value,
    session: &mut LoadSession,
) -> Result<()> {
    let Some(root) = value.as_mapping_mut() else {
        return Ok(());
    };
    let Some(services) = root
        .get_mut(string_key("services"))
        .and_then(Value::as_mapping_mut)
    else {
        return Ok(());
    };

    let mut marks = std::collections::BTreeMap::new();
    let names = services
        .keys()
        .filter_map(Value::as_str)
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    for name in names {
        resolve_service_by_name(path, services, &name, session, &mut marks)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ServiceMark {
    Temporary,
    Permanent,
}

fn resolve_service_by_name(
    path: &Path,
    services: &mut Mapping,
    name: &str,
    session: &mut LoadSession,
    marks: &mut std::collections::BTreeMap<String, ServiceMark>,
) -> Result<Value> {
    if matches!(marks.get(name), Some(ServiceMark::Permanent)) {
        return services
            .get(string_key(name))
            .cloned()
            .with_context(|| format!("service '{name}' disappeared while resolving extends"));
    }
    if matches!(marks.get(name), Some(ServiceMark::Temporary)) {
        bail!("service extends cycle detected around service '{name}'");
    }
    let service_key = string_key(name);
    let service = services
        .get(&service_key)
        .cloned()
        .with_context(|| format!("service '{name}' not found while resolving extends"))?;
    marks.insert(name.to_string(), ServiceMark::Temporary);
    let resolved = resolve_service_value(path, services, name, service, session, marks)?;
    services.insert(service_key, resolved.clone());
    marks.insert(name.to_string(), ServiceMark::Permanent);
    Ok(resolved)
}

fn resolve_service_value(
    path: &Path,
    services: &mut Mapping,
    service_name: &str,
    service: Value,
    session: &mut LoadSession,
    marks: &mut std::collections::BTreeMap<String, ServiceMark>,
) -> Result<Value> {
    let Value::Mapping(mut child_mapping) = service else {
        return Ok(service);
    };
    let Some(raw_extends) = child_mapping.remove(string_key("extends")) else {
        return Ok(Value::Mapping(child_mapping));
    };
    if let Some(raw) = raw_extends.as_str()
        && looks_like_extends_file(raw)
        && services.contains_key(string_key(raw))
    {
        bail!(
            "service '{service_name}' extends '{raw}', which could name a service in this file or an external file; use `extends: {{service: {raw}}}` for the same-file service or `extends: {{file: {raw}, service: {service_name}}}` for the external file"
        );
    }
    let reference = parse_service_extends(service_name, &raw_extends)?;
    let raw_base = match reference {
        ServiceExtendsRef::SameFile { service } => {
            resolve_service_by_name(path, services, &service, session, marks)?
        }
        ServiceExtendsRef::External { file, service } => {
            let base_path = resolve_extends_path(path, &file);
            let mut base_root = load_resolved_value(&base_path, session).with_context(|| {
                format!(
                    "failed to resolve service '{service_name}' extends {}",
                    base_path.display()
                )
            })?;
            let base_services = base_root
                .as_mapping_mut()
                .and_then(|root| {
                    root.get_mut(string_key("services"))
                        .and_then(Value::as_mapping_mut)
                })
                .with_context(|| {
                    format!(
                        "service '{service_name}' extends {}, but that file does not define services",
                        base_path.display()
                    )
                })?;
            base_services
                .get(string_key(&service))
                .cloned()
                .with_context(|| {
                    format!(
                        "service '{service_name}' extends service '{service}' from {}, but it was not found",
                        base_path.display()
                    )
                })?
        }
    };
    let field_path = format!("services.{service_name}");
    let base = strip_and_validate_tags(raw_base, &field_path, path)?;
    merge_overlay_value(
        base,
        Value::Mapping(child_mapping),
        MergeScope::Services,
        Some(service_name),
        &field_path,
        path,
        None,
    )
}

enum ServiceExtendsRef {
    SameFile { service: String },
    External { file: String, service: String },
}

fn parse_service_extends(service_name: &str, value: &Value) -> Result<ServiceExtendsRef> {
    if let Some(raw) = value.as_str() {
        if looks_like_extends_file(raw) {
            return Ok(ServiceExtendsRef::External {
                file: raw.to_string(),
                service: service_name.to_string(),
            });
        }
        return Ok(ServiceExtendsRef::SameFile {
            service: raw.to_string(),
        });
    }
    let Some(mapping) = value.as_mapping() else {
        bail!("service '{service_name}' extends must be a string or mapping");
    };
    let mut file = None;
    let mut service = None;
    for (key, value) in mapping {
        let Some(key) = key.as_str() else {
            bail!("service '{service_name}' extends contains a non-string key");
        };
        match key {
            "file" => {
                let Some(raw) = value.as_str() else {
                    bail!("service '{service_name}' extends.file must be a string");
                };
                file = Some(raw.to_string());
            }
            "service" => {
                let Some(raw) = value.as_str() else {
                    bail!("service '{service_name}' extends.service must be a string");
                };
                service = Some(raw.to_string());
            }
            other => bail!("service '{service_name}' extends uses unsupported key '{other}'"),
        }
    }
    let service = service.with_context(|| {
        format!("service '{service_name}' extends mapping must include a service")
    })?;
    Ok(match file {
        Some(file) => ServiceExtendsRef::External { file, service },
        None => ServiceExtendsRef::SameFile { service },
    })
}

fn looks_like_extends_file(value: &str) -> bool {
    value.ends_with(".yaml")
        || value.ends_with(".yml")
        || value.contains('/')
        || value.contains('\\')
}

fn resolve_extends_path(current_path: &Path, raw: &str) -> PathBuf {
    let path = Path::new(raw);
    if path.is_absolute() {
        return path.to_path_buf();
    }
    current_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(path)
}

// ---------------------------------------------------------------------------
// Unified merge engine (used identically for extends: and -f overlays)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Eq, PartialEq)]
enum MergeScope {
    Root,
    Services,
    Service,
    ServiceChild,
    Generic,
}

fn overlay_child_scope(parent: MergeScope, key: Option<&str>) -> MergeScope {
    match (parent, key) {
        (MergeScope::Root, Some("services")) => MergeScope::Services,
        (MergeScope::Services, _) => MergeScope::Service,
        (MergeScope::Service, _) => MergeScope::ServiceChild,
        _ => MergeScope::Generic,
    }
}

enum OverlayTagDirective {
    None(Value),
    ResetNull,
    Replace(Value),
}

fn classify_yaml_tag(
    value: Value,
    field_path: &str,
    source_file: &Path,
) -> Result<OverlayTagDirective> {
    match value {
        Value::Tagged(tagged) => {
            let tag_str = tagged.tag.to_string();
            let location = if field_path.is_empty() {
                "<root>"
            } else {
                field_path
            };
            match tag_str.as_str() {
                "!reset" => {
                    let _ = strip_and_validate_tags(tagged.value, field_path, source_file)?;
                    Ok(OverlayTagDirective::ResetNull)
                }
                "!override" => {
                    let inner = strip_and_validate_tags(tagged.value, field_path, source_file)?;
                    Ok(OverlayTagDirective::Replace(inner))
                }
                other => bail!(
                    "unsupported YAML tag '{other}' at '{location}' in {}; only !reset and !override are supported",
                    source_file.display()
                ),
            }
        }
        other => Ok(OverlayTagDirective::None(other)),
    }
}

fn strip_and_validate_tags(value: Value, field_path: &str, source_file: &Path) -> Result<Value> {
    match classify_yaml_tag(value, field_path, source_file)? {
        OverlayTagDirective::ResetNull => Ok(Value::Null),
        OverlayTagDirective::Replace(inner) => Ok(inner),
        OverlayTagDirective::None(Value::Mapping(mapping)) => {
            let mut out = Mapping::with_capacity(mapping.len());
            for (k, v) in mapping {
                let child_path = match k.as_str() {
                    Some(name) => join_field_path(field_path, name),
                    None => field_path.to_string(),
                };
                match classify_yaml_tag(v, &child_path, source_file)? {
                    OverlayTagDirective::ResetNull => {}
                    OverlayTagDirective::Replace(inner) => {
                        out.insert(k, inner);
                    }
                    OverlayTagDirective::None(plain) => {
                        let cleaned = strip_and_validate_tags(plain, &child_path, source_file)?;
                        out.insert(k, cleaned);
                    }
                }
            }
            Ok(Value::Mapping(out))
        }
        OverlayTagDirective::None(Value::Sequence(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for (index, item) in items.into_iter().enumerate() {
                let item_path = if field_path.is_empty() {
                    format!("[{index}]")
                } else {
                    format!("{field_path}[{index}]")
                };
                match classify_yaml_tag(item, &item_path, source_file)? {
                    OverlayTagDirective::ResetNull => {}
                    OverlayTagDirective::Replace(inner) => out.push(inner),
                    OverlayTagDirective::None(plain) => {
                        out.push(strip_and_validate_tags(plain, &item_path, source_file)?);
                    }
                }
            }
            Ok(Value::Sequence(out))
        }
        OverlayTagDirective::None(scalar) => Ok(scalar),
    }
}

fn merge_overlay_root(
    base: Value,
    child: Value,
    source_file: &Path,
    provenance: Option<&mut OverlayProvenance>,
) -> Result<Value> {
    let mut provenance = provenance;
    match classify_yaml_tag(child, "", source_file)? {
        OverlayTagDirective::ResetNull => {
            if let Some(prov) = provenance.as_deref_mut() {
                prov.field_sources.clear();
            }
            Ok(Value::Mapping(Mapping::new()))
        }
        OverlayTagDirective::Replace(inner) => {
            if let Some(prov) = provenance.as_deref_mut() {
                prov.field_sources.clear();
                prov.record_tree("", &inner, source_file);
            }
            Ok(inner)
        }
        OverlayTagDirective::None(Value::Mapping(child_map)) => match base {
            Value::Mapping(mut base_map) => {
                merge_overlay_mappings(
                    &mut base_map,
                    child_map,
                    MergeScope::Root,
                    "",
                    source_file,
                    provenance,
                )?;
                Ok(Value::Mapping(base_map))
            }
            _ => {
                let cleaned = strip_and_validate_tags(Value::Mapping(child_map), "", source_file)?;
                if let Some(prov) = provenance.as_deref_mut() {
                    prov.field_sources.clear();
                    prov.record_tree("", &cleaned, source_file);
                }
                Ok(cleaned)
            }
        },
        OverlayTagDirective::None(other) => {
            let cleaned = strip_and_validate_tags(other, "", source_file)?;
            if let Some(prov) = provenance {
                prov.field_sources.clear();
                prov.record_tree("", &cleaned, source_file);
            }
            Ok(cleaned)
        }
    }
}

fn merge_overlay_mappings(
    base: &mut Mapping,
    child: Mapping,
    scope: MergeScope,
    prefix: &str,
    source_file: &Path,
    mut provenance: Option<&mut OverlayProvenance>,
) -> Result<()> {
    for (key, child_value) in child {
        let key_name = key.as_str().map(ToString::to_string);
        let field_path = match key_name.as_deref() {
            Some(name) => join_field_path(prefix, name),
            None => prefix.to_string(),
        };
        match classify_yaml_tag(child_value, &field_path, source_file)? {
            OverlayTagDirective::ResetNull => {
                base.remove(&key);
                if let Some(prov) = provenance.as_deref_mut() {
                    prov.erase_subtree(&field_path);
                }
            }
            OverlayTagDirective::Replace(inner) => {
                if let Some(prov) = provenance.as_deref_mut() {
                    prov.erase_subtree(&field_path);
                    prov.record_tree(&field_path, &inner, source_file);
                }
                base.insert(key, inner);
            }
            OverlayTagDirective::None(plain_child) => match base.remove(&key) {
                Some(base_value) => {
                    let merged = merge_overlay_value(
                        base_value,
                        plain_child,
                        scope,
                        key_name.as_deref(),
                        &field_path,
                        source_file,
                        provenance.as_deref_mut(),
                    )?;
                    base.insert(key, merged);
                }
                None => {
                    let cleaned = strip_and_validate_tags(plain_child, &field_path, source_file)?;
                    if let Some(prov) = provenance.as_deref_mut() {
                        prov.record_tree(&field_path, &cleaned, source_file);
                    }
                    base.insert(key, cleaned);
                }
            },
        }
    }
    Ok(())
}

fn merge_overlay_value(
    base: Value,
    child: Value,
    parent_scope: MergeScope,
    key: Option<&str>,
    field_path: &str,
    source_file: &Path,
    mut provenance: Option<&mut OverlayProvenance>,
) -> Result<Value> {
    let is_env_field = (parent_scope == MergeScope::Root && key == Some("environment"))
        || (parent_scope == MergeScope::Service && key == Some("environment"))
        || field_path.ends_with(".prepare.env");
    if is_env_field
        && matches!(base, Value::Mapping(_) | Value::Sequence(_))
        && matches!(child, Value::Mapping(_) | Value::Sequence(_))
    {
        let mut base_map = env_value_to_mapping(base, field_path, source_file)?;
        let child_map = env_value_to_mapping(child, field_path, source_file)?;
        merge_overlay_mappings(
            &mut base_map,
            child_map,
            MergeScope::Generic,
            field_path,
            source_file,
            provenance.as_deref_mut(),
        )?;
        if let Some(prov) = provenance.as_deref_mut() {
            prov.field_sources
                .insert(field_path.to_string(), source_file.to_path_buf());
        }
        return Ok(Value::Mapping(base_map));
    }

    let is_depends_on = parent_scope == MergeScope::Service && key == Some("depends_on");
    if is_depends_on
        && matches!(base, Value::Mapping(_) | Value::Sequence(_))
        && matches!(child, Value::Mapping(_) | Value::Sequence(_))
        && let (Some(mut base_map), Some(child_map)) = (
            depends_on_value_to_mapping(&base, field_path, source_file)?,
            depends_on_value_to_mapping(&child, field_path, source_file)?,
        )
    {
        merge_overlay_mappings(
            &mut base_map,
            child_map,
            MergeScope::Generic,
            field_path,
            source_file,
            provenance.as_deref_mut(),
        )?;
        if let Some(prov) = provenance.as_deref_mut() {
            prov.field_sources
                .insert(field_path.to_string(), source_file.to_path_buf());
        }
        return Ok(Value::Mapping(base_map));
    }

    let is_env_file = parent_scope == MergeScope::Service && key == Some("env_file");
    if is_env_file
        && matches!(base, Value::String(_) | Value::Sequence(_))
        && matches!(child, Value::String(_) | Value::Sequence(_))
    {
        let mut out = env_file_to_sequence(base);
        let cleaned_child = strip_and_validate_tags(child, field_path, source_file)?;
        extend_dedup(&mut out, env_file_to_sequence(cleaned_child));
        if let Some(prov) = provenance.as_deref_mut() {
            prov.field_sources
                .insert(field_path.to_string(), source_file.to_path_buf());
        }
        return Ok(Value::Sequence(out));
    }

    // Variant-aware replacement for tagged unions (readiness, phase triggers)
    // and mutually-exclusive mappings (placement, failure_policy).
    if let (Value::Mapping(base_ref), Value::Mapping(child_map)) = (&base, &child) {
        if is_type_tagged_union(parent_scope, key, field_path) {
            let base_type = base_ref.get(string_key("type")).and_then(Value::as_str);
            let child_type = child_map.get(string_key("type")).and_then(Value::as_str);
            if let (Some(bt), Some(ct)) = (base_type, child_type)
                && bt != ct
            {
                let cleaned = strip_and_validate_tags(child, field_path, source_file)?;
                if let Some(prov) = provenance.as_deref_mut() {
                    prov.erase_subtree(field_path);
                    prov.record_tree(field_path, &cleaned, source_file);
                }
                return Ok(cleaned);
            }
        } else if field_path.ends_with(".slurm.placement") {
            let selectors = ["node_range", "node_count", "node_percent", "share_with"];
            let child_selector = selectors
                .iter()
                .find(|s| child_map.contains_key(string_key(s)));
            if let Some(chosen) = child_selector {
                let mut base_map = base_ref.clone();
                for other in selectors {
                    if other != *chosen {
                        base_map.remove(string_key(other));
                    }
                }
                if *chosen == "share_with" {
                    base_map.remove(string_key("start_index"));
                    base_map.remove(string_key("exclude"));
                }
                merge_overlay_mappings(
                    &mut base_map,
                    child_map.clone(),
                    MergeScope::Generic,
                    field_path,
                    source_file,
                    provenance.as_deref_mut(),
                )?;
                if let Some(prov) = provenance.as_deref_mut() {
                    prov.field_sources
                        .insert(field_path.to_string(), source_file.to_path_buf());
                }
                return Ok(Value::Mapping(base_map));
            }
        } else if field_path.ends_with(".slurm.failure_policy")
            && matches!(
                child_map.get(string_key("mode")).and_then(Value::as_str),
                Some("fail_job" | "ignore")
            )
        {
            let mut base_map = base_ref.clone();
            for restart_only in [
                "max_restarts",
                "backoff",
                "window",
                "max_restarts_in_window",
            ] {
                base_map.remove(string_key(restart_only));
            }
            merge_overlay_mappings(
                &mut base_map,
                child_map.clone(),
                MergeScope::Generic,
                field_path,
                source_file,
                provenance.as_deref_mut(),
            )?;
            if let Some(prov) = provenance.as_deref_mut() {
                prov.field_sources
                    .insert(field_path.to_string(), source_file.to_path_buf());
            }
            return Ok(Value::Mapping(base_map));
        }
    }

    merge_overlay_general(
        base,
        child,
        parent_scope,
        key,
        field_path,
        source_file,
        provenance,
    )
}

fn is_type_tagged_union(parent_scope: MergeScope, key: Option<&str>, field_path: &str) -> bool {
    (parent_scope == MergeScope::Service && key == Some("readiness"))
        || field_path.ends_with(".enter")
        || field_path.ends_with(".exit")
}

fn merge_overlay_general(
    base: Value,
    child: Value,
    parent_scope: MergeScope,
    key: Option<&str>,
    field_path: &str,
    source_file: &Path,
    mut provenance: Option<&mut OverlayProvenance>,
) -> Result<Value> {
    match (base, child) {
        (Value::Mapping(mut base_map), Value::Mapping(child_map)) => {
            let next_scope = overlay_child_scope(parent_scope, key);
            merge_overlay_mappings(
                &mut base_map,
                child_map,
                next_scope,
                field_path,
                source_file,
                provenance.as_deref_mut(),
            )?;
            if let Some(prov) = provenance.as_deref_mut() {
                prov.field_sources
                    .insert(field_path.to_string(), source_file.to_path_buf());
            }
            Ok(Value::Mapping(base_map))
        }
        (Value::Sequence(base_seq), Value::Sequence(child_seq))
            if parent_scope == MergeScope::Service && key == Some("volumes") =>
        {
            let Value::Sequence(cleaned_child) =
                strip_and_validate_tags(Value::Sequence(child_seq), field_path, source_file)?
            else {
                unreachable!("sequence remains sequence after tag stripping");
            };
            if let Some(prov) = provenance.as_deref_mut() {
                prov.field_sources
                    .insert(field_path.to_string(), source_file.to_path_buf());
            }
            Ok(Value::Sequence(merge_volume_sequences(
                base_seq,
                cleaned_child,
            )))
        }
        (Value::Sequence(_), Value::Sequence(child_seq))
            if is_replace_list_field(parent_scope, key, field_path) =>
        {
            let cleaned =
                strip_and_validate_tags(Value::Sequence(child_seq), field_path, source_file)?;
            if let Some(prov) = provenance.as_deref_mut() {
                prov.erase_subtree(field_path);
                prov.record_tree(field_path, &cleaned, source_file);
            }
            Ok(cleaned)
        }
        (Value::Sequence(mut base_seq), Value::Sequence(child_seq)) => {
            let Value::Sequence(cleaned_child) =
                strip_and_validate_tags(Value::Sequence(child_seq), field_path, source_file)?
            else {
                unreachable!("sequence remains sequence after tag stripping");
            };
            if is_dedup_append_list_field(field_path) {
                extend_dedup(&mut base_seq, cleaned_child);
            } else {
                base_seq.extend(cleaned_child);
            }
            if let Some(prov) = provenance.as_deref_mut() {
                prov.field_sources
                    .insert(field_path.to_string(), source_file.to_path_buf());
            }
            Ok(Value::Sequence(base_seq))
        }
        (_, child) => {
            let cleaned = strip_and_validate_tags(child, field_path, source_file)?;
            if let Some(prov) = provenance {
                prov.erase_subtree(field_path);
                prov.record_tree(field_path, &cleaned, source_file);
            }
            Ok(cleaned)
        }
    }
}

fn is_replace_list_field(parent_scope: MergeScope, key: Option<&str>, field_path: &str) -> bool {
    (parent_scope == MergeScope::Service && matches!(key, Some("command" | "entrypoint" | "wrap")))
        || field_path == "slurm.complete_on"
        || field_path == "slurm.metrics.collectors"
}

fn is_dedup_append_list_field(field_path: &str) -> bool {
    field_path == "modules.load"
        || field_path.ends_with(".modules.load")
        || field_path == "slurm.setup"
        || field_path == "slurm.submit_args"
}

fn extend_dedup(base: &mut Vec<Value>, incoming: Vec<Value>) {
    for item in incoming {
        if !base.contains(&item) {
            base.push(item);
        }
    }
}

fn env_value_to_mapping(value: Value, field_path: &str, source_file: &Path) -> Result<Mapping> {
    match value {
        Value::Mapping(map) => Ok(map),
        Value::Sequence(items) => {
            let Value::Sequence(cleaned) =
                strip_and_validate_tags(Value::Sequence(items), field_path, source_file)?
            else {
                unreachable!("sequence remains sequence after tag stripping");
            };
            let mut out = Mapping::with_capacity(cleaned.len());
            for item in cleaned {
                let Some(raw) = item.as_str() else {
                    bail!("{field_path} list entries must be KEY=VALUE strings");
                };
                let Some((k, v)) = raw.split_once('=') else {
                    return Err(SpecError::InvalidEnvironmentEntry.into());
                };
                out.insert(string_key(k), Value::String(v.to_string()));
            }
            Ok(out)
        }
        _ => unreachable!("caller checks Mapping or Sequence"),
    }
}

fn depends_on_value_to_mapping(
    value: &Value,
    field_path: &str,
    source_file: &Path,
) -> Result<Option<Mapping>> {
    match value {
        Value::Mapping(map) => Ok(Some(map.clone())),
        Value::Sequence(items) => {
            let Value::Sequence(cleaned) =
                strip_and_validate_tags(Value::Sequence(items.clone()), field_path, source_file)?
            else {
                unreachable!("sequence remains sequence after tag stripping");
            };
            let mut out = Mapping::with_capacity(cleaned.len());
            for item in cleaned {
                let Some(name) = item.as_str() else {
                    return Ok(None);
                };
                out.insert(string_key(name), Value::Mapping(Mapping::new()));
            }
            Ok(Some(out))
        }
        _ => Ok(None),
    }
}

fn env_file_to_sequence(value: Value) -> Vec<Value> {
    match value {
        Value::Sequence(items) => items,
        Value::String(item) => vec![Value::String(item)],
        other => vec![other],
    }
}

fn merge_volume_sequences(base: Vec<Value>, child: Vec<Value>) -> Vec<Value> {
    let mut out = base;
    for item in child {
        if let Some(target) = volume_target(&item)
            && let Some(index) = out
                .iter()
                .position(|existing| volume_target(existing).as_deref() == Some(target.as_str()))
        {
            out[index] = item;
            continue;
        }
        out.push(item);
    }
    out
}

fn volume_target(value: &Value) -> Option<String> {
    let raw = value.as_str()?;
    match split_mount_parts(raw) {
        MountParts::HostContainer { container, .. } => Some(container.trim().to_string()),
        MountParts::UnsupportedMode(_) | MountParts::InvalidShape => None,
    }
}

fn string_key(value: &str) -> Value {
    Value::String(value.to_string())
}

/// One service entry returned by [`extract_service_names_best_effort`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BestEffortServiceEntry {
    /// Service key declared under `services:` (or legacy `steps:`).
    pub(crate) name: String,
    /// `true` when the service carries the `!reset` overlay deletion tag.
    pub(crate) reset: bool,
}

/// Extracts top-level service names from a compose YAML file without running
/// variable interpolation or full schema validation.
///
/// Supports both `services:` and legacy `steps:` sections and preserves
/// `!reset` overlay markers so callers merging `-f` stacks (such as shell
/// completion) can handle unresolved `${VAR}` references cleanly.
///
/// # Errors
///
/// Returns an error if `path` cannot be read or is not valid YAML.
pub(crate) fn extract_service_names_best_effort(
    path: &Path,
) -> Result<Vec<BestEffortServiceEntry>> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read compose file {}", path.display()))?;
    let value: Value = serde_norway::from_str(&raw)
        .with_context(|| format!("failed to parse compose file {}", path.display()))?;
    let Some(services) = value
        .get("services")
        .or_else(|| value.get("steps"))
        .and_then(Value::as_mapping)
    else {
        return Ok(Vec::new());
    };
    let mut entries = Vec::with_capacity(services.len());
    for (key, svc_val) in services {
        if let Some(name) = key.as_str() {
            let reset = matches!(svc_val, Value::Tagged(tagged) if tagged.tag == "!reset");
            entries.push(BestEffortServiceEntry {
                name: name.to_string(),
                reset,
            });
        }
    }
    Ok(entries)
}

#[cfg(test)]
mod extends_tests {
    use super::*;

    fn load_resolved_authoring_value(path: &Path) -> Result<Value> {
        load_merged_authoring_value(&[path.to_path_buf()], None, &mut LoadSession::default())
    }

    fn resolved_image(path: &Path, service_name: &str) -> String {
        let value = load_resolved_authoring_value(path).expect("resolve spec");
        value["services"][service_name]["image"]
            .as_str()
            .expect("resolved image")
            .to_string()
    }

    #[test]
    fn yaml_looking_service_name_requires_explicit_extends_mapping() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let compose = directory.path().join("compose.yaml");
        fs::write(
            &compose,
            "services:\n  worker.yaml:\n    image: same-file:1\n  task:\n    extends: worker.yaml\n",
        )
        .expect("write spec");

        let error = load_resolved_authoring_value(&compose).expect_err("ambiguous reference");
        let diagnostic = format!("{error:#}");
        assert!(diagnostic.contains("could name a service in this file or an external file"));
        assert!(diagnostic.contains("extends: {service: worker.yaml}"));
        assert!(diagnostic.contains("extends: {file: worker.yaml, service: task}"));
    }

    #[test]
    fn explicit_mapping_resolves_yaml_looking_service_or_external_file() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let compose = directory.path().join("compose.yaml");
        fs::write(
            directory.path().join("worker.yaml"),
            "services:\n  task:\n    image: external:1\n",
        )
        .expect("write external spec");
        fs::write(
            &compose,
            "services:\n  worker.yaml:\n    image: same-file:1\n  task:\n    extends: {service: worker.yaml}\n",
        )
        .expect("write spec");
        assert_eq!(resolved_image(&compose, "task"), "same-file:1");

        fs::write(
            &compose,
            "services:\n  worker.yaml:\n    image: same-file:1\n  task:\n    extends: {file: worker.yaml, service: task}\n",
        )
        .expect("write spec");
        assert_eq!(resolved_image(&compose, "task"), "external:1");
    }

    #[test]
    fn unambiguous_string_extends_keeps_existing_meaning() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let compose = directory.path().join("compose.yaml");
        fs::write(
            directory.path().join("worker.yaml"),
            "services:\n  task:\n    image: external:1\n",
        )
        .expect("write external spec");
        fs::write(&compose, "services:\n  task:\n    extends: worker.yaml\n").expect("write spec");
        assert_eq!(resolved_image(&compose, "task"), "external:1");

        fs::write(
            &compose,
            "services:\n  template:\n    image: same-file:1\n  task:\n    extends: template\n",
        )
        .expect("write spec");
        assert_eq!(resolved_image(&compose, "task"), "same-file:1");
    }

    #[test]
    fn overlay_merge_handles_modules_shapes_env_file_reset_and_provenance_fallback() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let base = dir.path().join("base.yaml");
        let overlay1 = dir.path().join("overlay1.yaml");
        let overlay2 = dir.path().join("overlay2.yaml");
        fs::write(
            &base,
            r#"
modules: [cuda/12.1]
services:
  app:
    image: alpine:3.20
    env_file: base.env
    environment:
      BASE: "1"
    modules:
      purge: true
      load: [gcc/12]
    readiness: tcp:8080
"#,
        )
        .expect("base");
        fs::write(
            &overlay1,
            r#"
modules:
  purge: true
  load: [nccl/2.20]
services:
  app:
    env_file: extra.env
    modules: [openmpi/5]
"#,
        )
        .expect("overlay1");
        fs::write(
            &overlay2,
            r#"
services:
  app:
    readiness: !reset
"#,
        )
        .expect("overlay2");

        let (spec, prov) =
            load_raw_specs_with_provenance(&[base.clone(), overlay1.clone(), overlay2.clone()])
                .expect("merge overlays");
        assert!(spec.modules.purge);
        assert_eq!(spec.modules.load, vec!["cuda/12.1", "nccl/2.20"]);
        let app = spec.services.get("app").expect("app");
        assert!(app.modules.purge);
        assert_eq!(app.modules.load, vec!["gcc/12", "openmpi/5"]);
        assert_eq!(
            app.env_file.as_ref().expect("env_file").paths(),
            vec!["base.env", "extra.env"]
        );
        assert!(app.readiness.is_none());
        assert_eq!(
            prov.source_file_for("services.app.image.nested_hint"),
            Some(base.as_path())
        );
        assert!(!prov.field_sources.contains_key("services.app.readiness"));
        assert!(
            !prov
                .field_sources
                .contains_key("services.app.readiness.tcp")
        );

        // Root-level !override replaces entire base document cleanly.
        let full_replace = dir.path().join("replace.yaml");
        fs::write(
            &full_replace,
            "!override\nservices:\n  only:\n    image: redis:7\n",
        )
        .expect("replace");
        let (replaced, rep_prov) =
            load_raw_specs_with_provenance(&[base.clone(), full_replace.clone()])
                .expect("root override");
        assert!(replaced.services.contains_key("only"));
        assert!(!replaced.services.contains_key("app"));
        assert_eq!(
            rep_prov.source_file_for("services.only.image"),
            Some(full_replace.as_path())
        );

        // Malformed environment list entry inside overlay surfaces InvalidEnvironmentEntry.
        let bad_env = dir.path().join("bad-env.yaml");
        fs::write(
            &bad_env,
            "services:\n  app:\n    environment:\n      - NO_EQUALS_SIGN\n",
        )
        .expect("bad env");
        let err = load_raw_specs_with_provenance(&[base, bad_env]).expect_err("invalid env");
        assert!(
            format!("{err:#}").contains("KEY=VALUE"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn overlay_reset_with_payload_and_variant_aware_shorthand_merge() {
        let dir = tempfile::tempdir().expect("tempdir");

        let base = dir.path().join("base.yaml");
        fs::write(
            &base,
            concat!(
                "slurm:\n",
                "  signal: B:USR1@2m\n",
                "  metrics:\n",
                "    enabled: true\n",
                "    interval: 10s\n",
                "    collectors: [gpu, cpu]\n",
                "services:\n",
                "  db:\n",
                "    image: redis:7\n",
                "    command: [\"redis-server\"]\n",
                "    readiness: http://localhost:8080/health\n",
                "  app:\n",
                "    image: python:3.12\n",
                "    command: [\"python\", \"app.py\"]\n",
                "    volumes:\n",
                "      - ./a:/a\n",
                "    depends_on:\n",
                "      db: healthy\n",
                "    slurm:\n",
                "      failure_policy: restart:3\n",
            ),
        )
        .expect("base");
        let overlay = dir.path().join("overlay.yaml");
        fs::write(
            &overlay,
            concat!(
                "slurm:\n",
                "  signal: USR1@90s\n",
                "  metrics: 30s\n",
                "services:\n",
                "  db:\n",
                "    readiness: tcp:6379\n",
                "  app:\n",
                "    command: [\"python\", \"override.py\"]\n",
                "    volumes: !reset [\"./ignored:/ignored\"]\n",
                "    slurm:\n",
                "      failure_policy: ignore\n",
            ),
        )
        .expect("overlay");
        let (spec, prov) =
            load_raw_specs_with_provenance(&[base.clone(), overlay.clone()]).expect("merge");
        // Minimal shorthand desugaring preserves base `shell: batch` and `collectors: [gpu, cpu]`!
        let signal = spec.slurm.signal.as_ref().expect("signal");
        assert_eq!(signal.at.as_seconds(), 90);
        assert_eq!(signal.shell, crate::spec::SignalShellTarget::Batch);
        let metrics = spec.slurm.metrics.as_ref().expect("metrics");
        assert_eq!(metrics.interval.map(|d| d.as_seconds()), Some(30));
        assert_eq!(metrics.collectors.len(), 2);
        // Variant-aware replacement switches `db.readiness` from http to tcp cleanly!
        let db = spec.services.get("db").expect("db");
        assert!(matches!(
            db.readiness,
            Some(crate::spec::ReadinessSpec::Tcp { port: 6379, .. })
        ));
        let app = spec.services.get("app").expect("app");
        assert!(app.volumes.is_empty());
        assert_eq!(
            app.slurm.failure_policy.as_ref().map(|fp| fp.mode),
            Some(crate::spec::ServiceFailureMode::Ignore)
        );
        assert_eq!(
            app.slurm
                .failure_policy
                .as_ref()
                .and_then(|fp| fp.max_restarts),
            None
        );
        assert_eq!(
            prov.source_file_for("services.app.depends_on[db].condition"),
            Some(base.as_path())
        );
        assert_eq!(
            prov.source_file_for("services.app.command"),
            Some(overlay.as_path())
        );

        let bad_nested = dir.path().join("bad-nested.yaml");
        fs::write(
            &bad_nested,
            "services:\n  app:\n    volumes: !reset [!bogus \"./x:/x\"]\n",
        )
        .expect("bad nested");
        let err = load_raw_specs_with_provenance(&[base, bad_nested])
            .expect_err("unknown nested tag under !reset must fail");
        assert!(format!("{err:#}").contains("!bogus"), "got: {err:#}");
    }

    #[test]
    fn load_session_caches_documents_by_canonical_identity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sub = dir.path().join("sub");
        fs::create_dir_all(&sub).expect("create sub");

        let common = dir.path().join("common.yaml");
        let initial = "services:\n  base:\n    image: alpine:3.20\n";
        fs::write(&common, initial).expect("write common");

        let mut session = LoadSession::default();
        let dot_path = dir.path().join("./common.yaml");
        let parent_path = sub.join("../common.yaml");

        let first = session.text(&dot_path, false).expect("first read");
        assert_eq!(first.as_ref(), initial);

        let updated = "services:\n  base:\n    image: alpine:3.21\n";
        fs::write(&common, updated).expect("update common");

        let second = session.text(&parent_path, false).expect("cached read");
        assert_eq!(second.as_ref(), initial);
        assert_eq!(session.documents.len(), 1);

        #[cfg(unix)]
        {
            let link = dir.path().join("common-link.yaml");
            std::os::unix::fs::symlink(&common, &link).expect("symlink");
            let via_link = session.text(&link, false).expect("symlink cached read");
            assert_eq!(via_link.as_ref(), initial);
            assert_eq!(session.documents.len(), 1);
        }

        let err = session
            .verify_unchanged()
            .expect_err("changed file must fail verification");
        assert!(
            format!("{err:#}").contains(&dot_path.display().to_string()),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn extract_service_names_best_effort_handles_services_steps_reset_and_unresolved_vars() {
        let dir = tempfile::tempdir().expect("tempdir");
        let compose = dir.path().join("compose.yaml");
        fs::write(
            &compose,
            "services:\n  db: !reset\n  trainer:\n    image: ${UNSET_IMAGE}\n",
        )
        .expect("write compose");
        assert_eq!(
            extract_service_names_best_effort(&compose).expect("extract services"),
            vec![
                BestEffortServiceEntry {
                    name: "db".into(),
                    reset: true,
                },
                BestEffortServiceEntry {
                    name: "trainer".into(),
                    reset: false,
                },
            ]
        );

        let steps = dir.path().join("steps.yaml");
        fs::write(&steps, "steps:\n  prep:\n    image: alpine\n").expect("write steps");
        assert_eq!(
            extract_service_names_best_effort(&steps).expect("extract steps"),
            vec![BestEffortServiceEntry {
                name: "prep".into(),
                reset: false,
            }]
        );

        let empty = dir.path().join("empty.yaml");
        fs::write(&empty, "name: only-name\n").expect("write empty");
        assert!(
            extract_service_names_best_effort(&empty)
                .expect("extract empty")
                .is_empty()
        );
    }
}
