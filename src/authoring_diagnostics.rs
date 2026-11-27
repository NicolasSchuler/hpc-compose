//! Static authoring diagnostics for editors and agents.
//!
//! This layer diagnoses one in-memory compose document without contacting
//! Slurm, SSH, the network, or prepare/render mutation paths. It intentionally
//! returns a small internal diagnostic model so protocol adapters can translate
//! it to LSP or other authoring surfaces.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Error, Result};
use miette::Diagnostic as _;

use crate::cluster::load_discovered_cluster_profile;
use crate::context::{ResolveRequest, resolve_with_compose_text};
use crate::lint::{LintLevel, lint_plan};
use crate::planner::{PlanOptions, build_plan_with_options};
use crate::runtime_plan::build_runtime_plan;
use crate::spec::{ComposeSpec, missing_defaulted_variables_from_str_at_path};
use crate::spec_error::SpecError;

const CODE_CONTEXT: &str = "hpc_compose::authoring::context";
const CODE_STRICT_ENV: &str = "hpc_compose::authoring::strict_env";
const CODE_LOAD: &str = "hpc_compose::authoring::load";
const CODE_PLAN: &str = "hpc_compose::authoring::plan";
const CODE_CLUSTER_PROFILE: &str = "hpc_compose::authoring::cluster_profile";

const REC_CONTEXT: &str =
    "Check --profile/--settings-file, settings env files, .env, and top-level secrets.";
const REC_STRICT_ENV: &str =
    "Set the missing variables or remove default fallback interpolation syntax.";
const REC_LOAD: &str = "Fix YAML, interpolation, unsupported keys, or semantic spec errors.";
const REC_PLAN: &str =
    "Adjust service dependencies, placement, resources, cache paths, or planning settings.";
const REC_CLUSTER_PROFILE: &str = "Fix .hpc-compose/cluster.toml or remove it while authoring.";

/// Diagnostic severity for static authoring feedback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AuthoringSeverity {
    /// A blocking parse, validation, or planning error.
    Error,
    /// A non-blocking lint or cluster-profile warning.
    Warning,
}

/// Zero-based source range in the diagnosed document, using UTF-16 code units
/// for character offsets as required by the LSP's default position encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AuthoringRange {
    pub(crate) start_line: u32,
    pub(crate) start_character: u32,
    pub(crate) end_line: u32,
    pub(crate) end_character: u32,
}

/// One static authoring diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AuthoringDiagnostic {
    pub(crate) severity: AuthoringSeverity,
    pub(crate) message: String,
    pub(crate) code: Option<String>,
    pub(crate) field: Option<String>,
    pub(crate) recommendation: Option<String>,
    pub(crate) range: AuthoringRange,
}

/// Context used to diagnose one open compose document.
#[derive(Debug, Clone)]
pub(crate) struct AuthoringDiagnosticOptions {
    pub(crate) cwd: PathBuf,
    pub(crate) profile: Option<String>,
    pub(crate) settings_file: Option<PathBuf>,
    pub(crate) strict_env: bool,
}

/// Best-effort index from hpc-compose field paths to source ranges.
#[derive(Debug, Clone)]
pub(crate) struct YamlPathIndex {
    ranges: BTreeMap<String, AuthoringRange>,
    declared_fields: BTreeSet<String>,
    whole_document: AuthoringRange,
}

#[derive(Debug, Clone)]
struct StackEntry {
    indent: usize,
    segment: String,
}

#[derive(Debug, thiserror::Error)]
#[error("{source}")]
struct AuthoringPhaseError {
    code: &'static str,
    recommendation: &'static str,
    #[source]
    source: Error,
}

impl AuthoringPhaseError {
    fn new(code: &'static str, recommendation: &'static str, source: Error) -> Self {
        Self {
            code,
            recommendation,
            source,
        }
    }
}

impl YamlPathIndex {
    /// Builds a best-effort field-path index from YAML text.
    pub(crate) fn new(text: &str) -> Self {
        let mut ranges = BTreeMap::new();
        let mut stack: Vec<StackEntry> = Vec::new();
        let mut list_indices: BTreeMap<String, (usize, usize)> = BTreeMap::new();
        let mut last_line = 0_u32;
        let mut last_character = 0_u32;

        for (line_no, line) in text.lines().enumerate() {
            last_line = line_no as u32;
            last_character = character_count(line) as u32;

            let Some(parsed) = ParsedYamlLine::parse(line) else {
                continue;
            };

            if !matches!(&parsed.kind, ParsedYamlLineKind::Key { .. }) {
                let field = stack_path_including_equal_indent(&stack, parsed.indent).join(".");
                let (list_indent, next_index) = list_indices
                    .entry(field.clone())
                    .or_insert((parsed.indent, 0));
                // A nested sequence without an indexable mapping key belongs
                // to this entry; its children must not shift sibling indices.
                if parsed.indent != *list_indent {
                    continue;
                }
                ranges.insert(
                    format!("{field}[{next_index}]"),
                    line_range(line_no, parsed.key_start, line),
                );
                *next_index += 1;
            }
            match parsed.kind {
                ParsedYamlLineKind::Key { key, has_value } => {
                    while matches!(stack.last(), Some(entry) if entry.indent >= parsed.indent) {
                        stack.pop();
                    }
                    let mut path = stack_path(&stack);
                    path.push(key.clone());
                    let field = path.join(".");
                    ranges.insert(field.clone(), line_range(line_no, parsed.key_start, line));
                    if let Some((_, value)) = split_key_value(&line[parsed.key_start..]) {
                        index_flow_value(
                            &mut ranges,
                            &field,
                            line_no,
                            line,
                            line.len() - value.len(),
                            value,
                        );
                    }
                    stack.push(StackEntry {
                        indent: parsed.indent,
                        segment: key,
                    });
                    if has_value {
                        continue;
                    }
                }
                ParsedYamlLineKind::ListScalar { value } => {
                    if let Some(value) = value {
                        let mut path = stack_path_including_equal_indent(&stack, parsed.indent);
                        index_environment_entry(
                            &mut ranges,
                            &path.join("."),
                            &value,
                            line_range(line_no, parsed.key_start, line),
                        );
                        path.push(value);
                        ranges.insert(path.join("."), line_range(line_no, parsed.key_start, line));
                    }
                }
                ParsedYamlLineKind::ListKey { key, has_value } => {
                    let mut path = stack_path_including_equal_indent(&stack, parsed.indent);
                    path.push(key.clone());
                    ranges.insert(path.join("."), line_range(line_no, parsed.key_start, line));
                    if !has_value {
                        stack.push(StackEntry {
                            indent: parsed.indent + 2,
                            segment: key,
                        });
                    }
                }
            }
        }

        let whole_document = AuthoringRange {
            start_line: 0,
            start_character: 0,
            end_line: last_line,
            end_character: last_character.max(1),
        };

        let mut declared_fields = BTreeSet::new();
        if let Ok(value) = serde_norway::from_str(text) {
            collect_declared_fields(&value, "", &mut declared_fields);
        }
        Self {
            ranges,
            declared_fields,
            whole_document,
        }
    }

    /// Returns the best-known range for a field path, falling back to the
    /// nearest parent field and then to the whole document.
    pub(crate) fn range_for_field(&self, field: Option<&str>) -> AuthoringRange {
        let Some(field) = field.filter(|field| !field.is_empty()) else {
            return self.whole_document;
        };
        let mut candidate = field.to_string();
        loop {
            if let Some(range) = self.ranges.get(&candidate) {
                return *range;
            }
            if candidate.ends_with(']')
                && let Some((parent, _)) = candidate.rsplit_once('[')
            {
                candidate = parent.to_string();
                continue;
            }
            let Some((parent, _)) = candidate.rsplit_once('.') else {
                break;
            };
            candidate = parent.to_string();
        }
        self.whole_document
    }

    /// A resolved lint field may have no literal value in this document.
    /// Point to its local input reference without following external files or
    /// claiming which entry in an env-file list supplied the value.
    fn range_for_resolved_field(&self, field: Option<&str>) -> AuthoringRange {
        let Some(field) = field else {
            return self.whole_document;
        };
        if let Some(range) = self.ranges.get(field) {
            return *range;
        }
        // YAML aliases and multiline flow values can declare a field without
        // an exact lexical range. They must not be attributed to another file.
        if self.declared_fields.contains(field) {
            return self.range_for_field(Some(field));
        }
        let mut candidate = field;
        let mut env_file = None;
        let mut inherited = None;
        while let Some((parent, _)) = candidate.rsplit_once('.') {
            if let Some(service) = parent.strip_suffix(".environment")
                && let Some(range) = self.ranges.get(&format!("{service}.env_file"))
            {
                env_file = Some(*range);
            }
            for suffix in ["extends.file", "extends"] {
                if let Some(range) = self.ranges.get(&format!("{parent}.{suffix}")) {
                    inherited.get_or_insert(*range);
                    break;
                }
            }
            candidate = parent;
        }
        for reference in ["extends.file", "extends"] {
            if let Some(range) = self.ranges.get(reference) {
                inherited.get_or_insert(*range);
                break;
            }
        }
        match (env_file, inherited) {
            (Some(range), None) | (None, Some(range)) => return range,
            // Both can supply environment values. With no provenance retained
            // by the loader, do not attribute the value to either reference.
            _ => {}
        }
        self.range_for_field(Some(field))
    }
}

fn collect_declared_fields(
    value: &serde_norway::Value,
    field: &str,
    fields: &mut BTreeSet<String>,
) {
    if let Some(mapping) = value.as_mapping() {
        for (key, value) in mapping {
            if let Some(key) = key.as_str() {
                let child = if field.is_empty() {
                    key.to_string()
                } else {
                    format!("{field}.{key}")
                };
                fields.insert(child.clone());
                collect_declared_fields(value, &child, fields);
            }
        }
    } else if let Some(sequence) = value.as_sequence() {
        for (index, value) in sequence.iter().enumerate() {
            fields.insert(format!("{field}[{index}]"));
            if let Some(value) = value.as_str() {
                fields.insert(format!("{field}.{value}"));
                if let Some(child) = environment_entry_field(field, value) {
                    fields.insert(child);
                }
            }
        }
    }
}

fn index_environment_entry(
    ranges: &mut BTreeMap<String, AuthoringRange>,
    field: &str,
    value: &str,
    range: AuthoringRange,
) {
    if let Some(field) = environment_entry_field(field, value) {
        ranges.insert(field, range);
    }
}

fn environment_entry_field(field: &str, value: &str) -> Option<String> {
    if (field.ends_with(".environment") || field.ends_with(".host_mpi.env"))
        && let Some((name, _)) = value.split_once('=')
        && !name.is_empty()
    {
        return Some(format!("{field}.{name}"));
    }
    None
}

/// Index single-line flow collections, retaining byte slices until the final
/// UTF-16 conversion. Multiline flows retain their enclosing field fallback.
fn index_flow_value(
    ranges: &mut BTreeMap<String, AuthoringRange>,
    field: &str,
    line_no: usize,
    line: &str,
    start: usize,
    raw: &str,
) {
    let base = start + raw.len() - raw.trim_start().len();
    let raw = raw.trim_start();
    let Some(entries) = flow_entries(raw) else {
        return;
    };
    for (index, (start, end)) in entries.into_iter().enumerate() {
        let entry = &raw[start..end];
        let range = segment_range(line_no, base + start, base + end, line);
        if raw.starts_with('[') {
            ranges.insert(format!("{field}[{index}]"), range);
            if let Ok(value) = serde_norway::from_str::<String>(entry) {
                index_environment_entry(ranges, field, &value, range);
            }
        } else if let Some((key, value)) = split_key_value(entry)
            && let Some(key) = clean_yaml_key(key)
        {
            let child = format!("{field}.{key}");
            ranges.insert(child.clone(), range);
            index_flow_value(
                ranges,
                &child,
                line_no,
                line,
                base + end - value.len(),
                value,
            );
        }
    }
}

fn flow_entries(raw: &str) -> Option<Vec<(usize, usize)>> {
    if !raw.starts_with(['[', '{']) {
        return None;
    }
    let mut entries = Vec::new();
    let mut depth = 0_usize;
    let mut quote = None;
    let mut escaped = false;
    let mut start = 1;
    for (offset, ch) in raw.char_indices() {
        if let Some(active_quote) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' && active_quote == '"' {
                escaped = true;
            } else if ch == active_quote {
                quote = None;
            }
            continue;
        }
        match ch {
            '\'' | '"' => quote = Some(ch),
            '[' | '{' => depth += 1,
            ']' | '}' => {
                depth = depth.checked_sub(1)?;
                if depth != 0 {
                    continue;
                }
            }
            ',' if depth == 1 => {}
            '#' if offset == 0 || raw[..offset].ends_with(char::is_whitespace) => return None,
            _ => continue,
        }
        if ch == ',' || depth == 0 {
            let entry = &raw[start..offset];
            let trimmed = entry.trim();
            if !trimmed.is_empty() {
                let trimmed_start = start + entry.len() - entry.trim_start().len();
                entries.push((trimmed_start, trimmed_start + trimmed.len()));
            }
            if depth == 0 {
                return Some(entries);
            }
            start = offset + 1;
        }
    }
    None
}

#[derive(Debug, Clone)]
struct ParsedYamlLine {
    indent: usize,
    key_start: usize,
    kind: ParsedYamlLineKind,
}

#[derive(Debug, Clone)]
enum ParsedYamlLineKind {
    Key { key: String, has_value: bool },
    ListScalar { value: Option<String> },
    ListKey { key: String, has_value: bool },
}

impl ParsedYamlLine {
    fn parse(line: &str) -> Option<Self> {
        let trimmed = line.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            return None;
        }
        let indent = line.len() - trimmed.len();
        if let Some(rest) = trimmed
            .strip_prefix('-')
            .filter(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
        {
            let key_start = if rest.trim().is_empty() || rest.trim_start().starts_with('#') {
                indent
            } else {
                indent + 1 + rest.len() - rest.trim_start().len()
            };
            let rest = rest.trim_start();
            if let Some((raw_key, raw_value)) = split_key_value(rest)
                && let Some(key) = clean_yaml_key(raw_key)
            {
                return Some(Self {
                    indent,
                    key_start,
                    kind: ParsedYamlLineKind::ListKey {
                        key,
                        has_value: !raw_value.trim().is_empty(),
                    },
                });
            }
            return Some(Self {
                indent,
                key_start,
                kind: ParsedYamlLineKind::ListScalar {
                    value: clean_yaml_scalar(rest),
                },
            });
        }

        let (raw_key, raw_value) = split_key_value(trimmed)?;
        let key = clean_yaml_key(raw_key)?;
        Some(Self {
            indent,
            key_start: indent,
            kind: ParsedYamlLineKind::Key {
                key,
                has_value: !raw_value.trim().is_empty(),
            },
        })
    }
}

/// Diagnoses one in-memory hpc-compose YAML document.
pub(crate) fn diagnose_document(
    path: &Path,
    text: &str,
    options: &AuthoringDiagnosticOptions,
) -> Vec<AuthoringDiagnostic> {
    let index = YamlPathIndex::new(text);
    match diagnose_document_inner(path, text, options, &index) {
        Ok(diagnostics) => diagnostics,
        Err(error) => vec![blocking_error(error, &index)],
    }
}

fn diagnose_document_inner(
    path: &Path,
    text: &str,
    options: &AuthoringDiagnosticOptions,
    index: &YamlPathIndex,
) -> Result<Vec<AuthoringDiagnostic>> {
    let context = resolve_with_compose_text(
        &ResolveRequest {
            cwd: options.cwd.clone(),
            profile: options.profile.clone(),
            settings_file: options.settings_file.clone(),
            compose_file_override: Some(path.to_path_buf()),
            ..ResolveRequest::default()
        },
        text,
    )
    .map_err(|source| Error::from(AuthoringPhaseError::new(CODE_CONTEXT, REC_CONTEXT, source)))?;

    let spec =
        ComposeSpec::load_with_interpolation_vars_from_str(path, text, &context.interpolation_vars)
            .map_err(|source| Error::from(AuthoringPhaseError::new(CODE_LOAD, REC_LOAD, source)))?;
    let project_dir = path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let plan = build_plan_with_options(
        path,
        spec,
        PlanOptions {
            cache_dir_default: Some(context.cache_dir.value.clone()),
            resource_profiles: context.resource_profiles.clone(),
            project_dir_override: Some(project_dir.clone()),
            allow_missing_spec_path: true,
            ..PlanOptions::default()
        },
    )
    .map_err(|source| Error::from(AuthoringPhaseError::new(CODE_PLAN, REC_PLAN, source)))?;
    let runtime_plan = build_runtime_plan(&plan);
    if options.strict_env {
        let missing =
            missing_defaulted_variables_from_str_at_path(path, text, &context.interpolation_vars)
                .map_err(|source| {
                Error::from(AuthoringPhaseError::new(
                    CODE_STRICT_ENV,
                    REC_STRICT_ENV,
                    source,
                ))
            })?;
        if !missing.is_empty() {
            return Err(Error::from(AuthoringPhaseError::new(
                CODE_STRICT_ENV,
                REC_STRICT_ENV,
                anyhow::anyhow!(
                    "strict env validation failed; missing variables consumed default fallbacks: {}",
                    missing.into_iter().collect::<Vec<_>>().join(", ")
                ),
            )));
        }
    }
    let cluster_profile = load_discovered_cluster_profile(&project_dir).map_err(|source| {
        Error::from(AuthoringPhaseError::new(
            CODE_CLUSTER_PROFILE,
            REC_CLUSTER_PROFILE,
            source,
        ))
    })?;

    // Settings were validated when they were loaded; the default selects all.
    let selection = crate::rules::RuleSelection::from_settings(&context.lint).unwrap_or_default();
    let findings = lint_plan(&plan, &runtime_plan, cluster_profile.as_ref(), text);
    Ok(crate::lint::select_findings(findings, &selection)
        .into_iter()
        .map(|finding| {
            let field = finding.field.clone();
            AuthoringDiagnostic {
                severity: match finding.level {
                    LintLevel::Warning => AuthoringSeverity::Warning,
                    LintLevel::Error => AuthoringSeverity::Error,
                },
                message: finding.message,
                code: Some(finding.code),
                field: field.clone(),
                recommendation: finding.recommendation,
                range: index.range_for_resolved_field(field.as_deref()),
            }
        })
        .collect())
}

fn blocking_error(error: Error, index: &YamlPathIndex) -> AuthoringDiagnostic {
    let spec_error = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<SpecError>());
    let phase_error = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<AuthoringPhaseError>());
    let field = spec_error.and_then(spec_error_field_path);
    let code = spec_error
        .and_then(diagnostic_code)
        .or_else(|| phase_error.map(|error| error.code.to_string()));
    let recommendation = spec_error
        .and_then(diagnostic_help)
        .or_else(|| phase_error.map(|error| error.recommendation.to_string()));
    AuthoringDiagnostic {
        severity: AuthoringSeverity::Error,
        message: error_message(&error),
        code,
        field: field.clone(),
        recommendation,
        range: index.range_for_field(field.as_deref()),
    }
}

fn error_message(error: &Error) -> String {
    let mut messages = Vec::new();
    for cause in error.chain() {
        let message = cause.to_string();
        // Phase and validation wrappers can repeat their source's display.
        // Keep the underlying parser or deserializer reason without echoing
        // identical wrapper messages in an editor's diagnostic popup.
        if messages.last() != Some(&message) {
            messages.push(message);
        }
    }
    messages.join(": ")
}

fn spec_error_field_path(error: &SpecError) -> Option<String> {
    match error {
        SpecError::MissingServices => Some("services".to_string()),
        SpecError::InvalidFieldType { field, .. } => Some(scope_to_field_path(field)),
        SpecError::InvalidAuthoringType { field, .. } => Some(field.clone()),
        SpecError::InvalidRawSlurmOption { field, .. } => Some(field.clone()),
        SpecError::UnsupportedServiceKey { scope, key, .. } => {
            let scope = scope_to_field_path(scope);
            if scope == "root" {
                Some(key.clone())
            } else {
                Some(format!("{scope}.{key}"))
            }
        }
        SpecError::UnsupportedSpecVersion { .. } | SpecError::InvalidSpecVersion { .. } => {
            Some("version".to_string())
        }
        SpecError::ArtifactsMissingExportDir => Some("x-slurm.artifacts.export_dir".to_string()),
        SpecError::ArtifactsInvalidPath { .. }
        | SpecError::ArtifactsNoSources
        | SpecError::ArtifactsReadsExportTree => Some("x-slurm.artifacts.paths".to_string()),
        SpecError::ParallelismNonPositive { scope, field } => Some(format!(
            "{}.parallelism.{field}",
            scope_to_field_path(scope)
        )),
        SpecError::ParallelismGpuMismatch { scope, .. } => {
            Some(format!("{}.parallelism", scope_to_field_path(scope)))
        }
        SpecError::SignalDelayOutOfRange { .. } => Some("x-slurm.signal.at_seconds".to_string()),
        SpecError::ResumeRelativePath { .. } | SpecError::ResumeContainerPath { .. } => {
            Some("x-slurm.resume.path".to_string())
        }
        SpecError::ReadinessHealthcheckConflict { service } => {
            Some(format!("services.{service}.readiness"))
        }
        SpecError::MixedCommandForms { service, .. } => Some(format!("services.{service}.command")),
        SpecError::HealthcheckInvalidTest => None,
        SpecError::MetricsIntervalTooLow => Some("x-slurm.metrics.interval_seconds".to_string()),
        SpecError::ScriptCommandConflict { service, .. } => {
            Some(format!("services.{service}.script"))
        }
        SpecError::EnvFileNotFound { service, .. }
        | SpecError::EnvFileMalformedLine { service, .. } => {
            Some(format!("services.{service}.env_file"))
        }
        SpecError::DuplicatePrepareHook { service } => {
            Some(format!("services.{service}.x-runtime.prepare"))
        }
        SpecError::EnrootPrepareRequiresPyxis { service, .. } => {
            Some(format!("services.{service}.x-enroot.prepare"))
        }
        SpecError::InvalidDependencyCondition { service, .. } => {
            Some(format!("services.{service}.depends_on"))
        }
        SpecError::InvalidEnvironmentEntry => None,
        SpecError::HealthcheckUnsupportedField { service, field } => {
            Some(format!("services.{service}.healthcheck.{field}"))
        }
        SpecError::InvalidSlurmTime { field, .. }
        | SpecError::InvalidSlurmMemory { field, .. }
        | SpecError::InvalidGpuGres { field, .. }
        | SpecError::InvalidMountSyntax { field, .. }
        | SpecError::EmptyField { field } => Some(field.clone()),
        SpecError::GpusGresConflict { scope } => Some(scope_to_field_path(scope)),
        SpecError::ArrayTasksRequiresArray => Some("x-slurm.notify.email.on".to_string()),
        SpecError::RequiredVariableUnset { .. } | SpecError::MissingVariable { .. } => None,
        SpecError::SpecFileNotFound { .. } | SpecError::LoadFailed { .. } => None,
    }
}

fn diagnostic_code(error: &SpecError) -> Option<String> {
    error.code().map(|code| code.to_string())
}

fn diagnostic_help(error: &SpecError) -> Option<String> {
    error.help().map(|help| help.to_string())
}

fn scope_to_field_path(scope: &str) -> String {
    if scope == "root" {
        return "root".to_string();
    }
    if let Some(service) = scope
        .strip_prefix("service '")
        .and_then(|rest| rest.strip_suffix('\''))
    {
        return format!("services.{service}");
    }
    scope.to_string()
}

fn split_key_value(line: &str) -> Option<(&str, &str)> {
    let mut in_single = false;
    let mut in_double = false;
    for (index, ch) in line.char_indices() {
        match ch {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            ':' if !in_single && !in_double => {
                let rest = &line[index + ch.len_utf8()..];
                if rest.is_empty() || rest.starts_with(char::is_whitespace) || rest.starts_with('#')
                {
                    return Some((&line[..index], rest));
                }
            }
            _ => {}
        }
    }
    None
}

fn clean_yaml_key(raw: &str) -> Option<String> {
    clean_yaml_scalar(raw.trim())
}

fn clean_yaml_scalar(raw: &str) -> Option<String> {
    serde_norway::from_str::<String>(raw)
        .ok()
        .filter(|value| !value.is_empty())
}

fn stack_path(stack: &[StackEntry]) -> Vec<String> {
    stack.iter().map(|entry| entry.segment.clone()).collect()
}

fn stack_path_including_equal_indent(stack: &[StackEntry], indent: usize) -> Vec<String> {
    stack
        .iter()
        .filter(|entry| entry.indent <= indent)
        .map(|entry| entry.segment.clone())
        .collect()
}

fn line_range(line_no: usize, start: usize, line: &str) -> AuthoringRange {
    segment_range(line_no, start, line.len(), line)
}

fn segment_range(line_no: usize, start: usize, end: usize, line: &str) -> AuthoringRange {
    let start = character_count(&line[..start]);
    AuthoringRange {
        start_line: line_no as u32,
        start_character: start as u32,
        end_line: line_no as u32,
        end_character: character_count(&line[..end]).max(start + 1) as u32,
    }
}

fn character_count(line: &str) -> usize {
    line.encode_utf16().count()
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_SPEC: &str = "\
x-slurm:
  time: \"00:10:00\"
services:
  app:
    image: alpine:3.20
    command: echo hi
";

    fn options(cwd: &Path) -> AuthoringDiagnosticOptions {
        AuthoringDiagnosticOptions {
            cwd: cwd.to_path_buf(),
            profile: None,
            settings_file: None,
            strict_env: false,
        }
    }

    #[test]
    fn yaml_path_index_maps_nested_fields_and_list_entries() {
        let index = YamlPathIndex::new(
            "\
name: demo
services:
  app:
    image: alpine:3.20
    depends_on:
      - api
    volumes:
      - /data:/data
",
        );

        assert_eq!(
            index.range_for_field(Some("name")).start_line,
            0,
            "top-level field"
        );
        assert_eq!(
            index.range_for_field(Some("services.app.image")).start_line,
            3,
            "nested service field"
        );
        assert_eq!(
            index
                .range_for_field(Some("services.app.depends_on.api"))
                .start_line,
            5,
            "list entry"
        );
        assert_eq!(
            index
                .range_for_field(Some("services.app.unknown.child"))
                .start_line,
            2,
            "unknown field falls back to nearest parent"
        );
    }

    #[test]
    fn yaml_path_index_counts_list_entries_that_have_no_scalar_value() {
        let text = "x-slurm:\n  submit_args:\n    -\n    - [nested]\n    -\n      - nested\n      - children\n    - {nested: value}\n    - --nodes=2\n";
        let index = YamlPathIndex::new(text);
        for (entry, line) in [(0, 2), (1, 3), (2, 4), (3, 7), (4, 8)] {
            assert_eq!(
                index
                    .range_for_field(Some(&format!("x-slurm.submit_args[{entry}]")))
                    .start_line,
                line,
                "entry {entry}"
            );
        }
    }

    #[test]
    fn valid_spec_returns_no_diagnostics() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(&path, VALID_SPEC, &options(tmp.path()));
        assert_eq!(diagnostics, Vec::new());
    }

    #[test]
    fn unsupported_service_key_maps_to_service_line() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(
            &path,
            "\
services:
  app:
    image: alpine:3.20
    ports:
      - 8080:8080
",
            &options(tmp.path()),
        );

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].field.as_deref(), Some("services.app.ports"));
        assert_eq!(diagnostics[0].range.start_line, 3);
    }

    #[test]
    fn service_level_allocation_field_maps_to_nested_line() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(
            &path,
            "\
services:
  app:
    image: alpine:3.20
    x-slurm:
      partition: gpu
",
            &options(tmp.path()),
        );

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(
            diagnostics[0].field.as_deref(),
            Some("services.app.x-slurm.partition")
        );
        assert_eq!(diagnostics[0].range.start_line, 4);
    }

    #[test]
    fn raw_slurm_option_errors_identify_the_exact_list_entry() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        for (text, field, line, replacement) in [
            (
                "x-slurm:\n  submit_args:\n    - --comment=ok\n    - --comment=study --nodes=2\nservices:\n  app:\n    image: alpine\n",
                "x-slurm.submit_args[1]",
                3,
                "x-slurm.nodes",
            ),
            (
                "x-slurm:\n  submit_args:\n    - '--comment=[study]'\n    - --nodes=2\n    - --comment=trailing\nservices:\n  app:\n    image: alpine\n",
                "x-slurm.submit_args[1]",
                3,
                "x-slurm.nodes",
            ),
            (
                "services:\n  app:\n    image: alpine\n    x-slurm:\n      extra_srun_args:\n        - --comment=ok\n        - --async\n",
                "services.app.x-slurm.extra_srun_args[1]",
                6,
                "synchronously",
            ),
            (
                "x-slurm:\n  submit_args: [\"--comment=ok\", \"--nodes=2\"]\nservices:\n  app:\n    image: alpine\n",
                "x-slurm.submit_args[1]",
                1,
                "x-slurm.nodes",
            ),
        ] {
            let diagnostics =
                diagnose_document(&tmp.path().join("compose.yaml"), text, &options(tmp.path()));
            assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
            let diagnostic = &diagnostics[0];
            assert_eq!(diagnostic.field.as_deref(), Some(field));
            assert_eq!(diagnostic.range.start_line, line);
            assert_eq!(
                diagnostic.code.as_deref(),
                Some("hpc_compose::spec::invalid_raw_slurm_option")
            );
            assert!(
                diagnostic
                    .recommendation
                    .as_deref()
                    .is_some_and(|help| help.contains(replacement)),
                "{diagnostic:?}"
            );
        }
    }

    #[test]
    fn lint_warning_maps_to_depends_on_entry() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(
            &path,
            "\
services:
  api:
    image: alpine
  app:
    image: alpine
    depends_on:
      - api
",
            &options(tmp.path()),
        );

        let finding = diagnostics
            .iter()
            .find(|diagnostic| diagnostic.code.as_deref() == Some("AP-F25"))
            .expect("AP-F25 (HPC001)");
        assert_eq!(
            finding.field.as_deref(),
            Some("services.app.depends_on.api")
        );
        assert_eq!(finding.range.start_line, 6);
    }

    #[test]
    fn literal_secrets_follow_the_editor_buffer() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let saved = "services:\n  app:\n    image: alpine\n    environment:\n      API_TOKEN: abcdef0123456789abcdef\n";
        std::fs::write(&path, saved).expect("write spec");
        let secret = |text: &str| {
            diagnose_document(&path, text, &options(tmp.path()))
                .iter()
                .any(|diagnostic| diagnostic.code.as_deref() == Some("AP-J29"))
        };
        assert!(secret(saved));
        // The unsaved buffer, not the file on disk, decides.
        assert!(!secret("services:\n  app:\n    image: alpine\n"));
        std::fs::write(&path, "services:\n  app:\n    image: alpine\n").expect("write spec");
        assert!(secret(saved));
    }

    #[test]
    fn malformed_yaml_returns_one_diagnostic() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(&path, "services:\n  app: [", &options(tmp.path()));

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].severity, AuthoringSeverity::Error);
        assert_eq!(diagnostics[0].code.as_deref(), Some(CODE_LOAD));
        assert!(diagnostics[0].message.contains("failed to parse YAML"));
        assert!(diagnostics[0].message.contains("expected node content"));
        assert!(diagnostics[0].message.contains("line 3 column 1"));
        assert_eq!(
            diagnostics[0]
                .message
                .matches("failed to parse YAML")
                .count(),
            1
        );
    }

    #[test]
    fn invalid_scalar_preserves_expected_type_in_diagnostic() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let diagnostics = diagnose_document(
            &tmp.path().join("compose.yaml"),
            "services:\n  app:\n    image: alpine\n    x-slurm:\n      cpus_per_task: many\n",
            &options(tmp.path()),
        );

        assert_eq!(diagnostics.len(), 1);
        assert!(
            diagnostics[0]
                .message
                .contains("services.app.x-slurm.cpus_per_task")
        );
        assert!(diagnostics[0].message.contains("expected u32"));
    }

    #[test]
    fn yaml_ranges_count_utf16_code_units() {
        let text = "services:\n  app:\n    image: alpine\n    ports: [] # 🧪";
        let index = YamlPathIndex::new(text);
        let range = index.range_for_field(Some("services.app.ports"));
        assert_eq!(range.start_character, 4);
        assert_eq!(range.end_character, 18);
        assert_eq!(index.range_for_field(None).end_character, 18);
    }

    fn assert_range_text(text: &str, range: AuthoringRange, expected: &str) {
        let (line_no, line) = text
            .lines()
            .enumerate()
            .find(|(_, line)| line.contains(expected))
            .expect("expected source text");
        let start = line.find(expected).expect("source column");
        assert_eq!(
            range,
            segment_range(line_no, start, start + expected.len(), line),
            "{text}"
        );
    }

    #[test]
    fn environment_lists_and_flow_maps_identify_the_variable_in_utf16() {
        for (text, field, expected) in [
            (
                "services:\n  app:\n    environment:\n      - OTHER=1\n      - OMP_NUM_THREADS=4\n      - 'OMP_NUM_THREADS=8'\n",
                "services.app.environment.OMP_NUM_THREADS",
                "'OMP_NUM_THREADS=8'",
            ),
            (
                r#"services:
  app:
    environment: ["NOTE=🧪, # escaped \" quote", 'OMP_NUM_THREADS=8']
"#,
                "services.app.environment.OMP_NUM_THREADS",
                "'OMP_NUM_THREADS=8'",
            ),
            (
                "x-env: {env: {NOTE: '🧪, # note', OMP_NUM_THREADS: '8'}}\n",
                "x-env.env.OMP_NUM_THREADS",
                "OMP_NUM_THREADS: '8'",
            ),
            (
                "services:\n  app:\n    x-env:\n      env: {NOTE: '🧪', OMP_NUM_THREADS: '8'}\n",
                "services.app.x-env.env.OMP_NUM_THREADS",
                "OMP_NUM_THREADS: '8'",
            ),
        ] {
            let index = YamlPathIndex::new(text);
            assert_range_text(text, index.range_for_field(Some(field)), expected);
        }
    }

    #[test]
    fn unresolved_ranges_do_not_misattribute_local_or_ambiguous_values() {
        for (text, field, expected) in [
            (
                "x-vars: &threads {OMP_NUM_THREADS: '8'}\nextends: base.yaml\nservices:\n  app:\n    env_file: defaults.env\n    environment: *threads\n",
                "services.app.environment.OMP_NUM_THREADS",
                "environment: *threads",
            ),
            (
                "x-vars: &threads {OMP_NUM_THREADS: '8'}\nextends: base.yaml\nservices:\n  app:\n    x-env: {env: *threads}\n",
                "services.app.x-env.env.OMP_NUM_THREADS",
                "env: *threads",
            ),
            (
                "x-vars: &threads {OMP_NUM_THREADS: '8'}\nservices:\n  app: {command: /bin/true, env_file: threads.env, environment: *threads, x-slurm: {cpus_per_task: 2}}\n",
                "services.app.environment.OMP_NUM_THREADS",
                "environment: *threads",
            ),
            (
                "x-vars: &threads {OMP_NUM_THREADS: '8'}\nservices:\n  app: {extends: base.yaml, environment: *threads, x-slurm: {cpus_per_task: 2}}\n",
                "services.app.environment.OMP_NUM_THREADS",
                "environment: *threads",
            ),
            (
                "extends: base.yaml\nservices:\n  app:\n    env_file: defaults.env\n    environment: [\n      'OMP_NUM_THREADS=8'\n    ]\n",
                "services.app.environment.OMP_NUM_THREADS",
                "environment: [",
            ),
            (
                "services:\n  app:\n    extends: base.yaml\n    env_file: defaults.env\n",
                "services.app.environment.OMP_NUM_THREADS",
                "app:",
            ),
        ] {
            let index = YamlPathIndex::new(text);
            assert_range_text(text, index.range_for_resolved_field(Some(field)), expected);
        }
    }

    #[test]
    fn openmp_diagnostics_locate_local_environment_values() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        for (global, service, field, expected) in [
            (
                "",
                "    environment:\n      - OTHER=1\n      - OMP_NUM_THREADS=8\n",
                "services.app.environment.OMP_NUM_THREADS",
                "OMP_NUM_THREADS=8",
            ),
            (
                "",
                "    environment: ['NOTE=🧪', 'OMP_NUM_THREADS=8']\n",
                "services.app.environment.OMP_NUM_THREADS",
                "'OMP_NUM_THREADS=8'",
            ),
            (
                "x-env:\n  env:\n    OMP_NUM_THREADS: '8'\n",
                "",
                "x-env.env.OMP_NUM_THREADS",
                "OMP_NUM_THREADS: '8'",
            ),
            (
                "x-env: {env: {NOTE: '🧪', OMP_NUM_THREADS: '8'}}\n",
                "",
                "x-env.env.OMP_NUM_THREADS",
                "OMP_NUM_THREADS: '8'",
            ),
            (
                "",
                "    x-env:\n      env:\n        OMP_NUM_THREADS: '8'\n",
                "services.app.x-env.env.OMP_NUM_THREADS",
                "OMP_NUM_THREADS: '8'",
            ),
            (
                "",
                "    x-env: {env: {NOTE: '🧪', OMP_NUM_THREADS: '8'}}\n",
                "services.app.x-env.env.OMP_NUM_THREADS",
                "OMP_NUM_THREADS: '8'",
            ),
        ] {
            let text = format!(
                "runtime: {{backend: host}}\n{global}services:\n  app:\n    command: /bin/true\n{service}    x-slurm:\n      cpus_per_task: 2\n"
            );
            let diagnostics = diagnose_document(
                &tmp.path().join("compose.yaml"),
                &text,
                &options(tmp.path()),
            );
            let finding = diagnostics
                .iter()
                .find(|diagnostic| diagnostic.code.as_deref() == Some("AP-D27"))
                .unwrap_or_else(|| panic!("missing HPC012: {diagnostics:?}"));
            assert_eq!(finding.field.as_deref(), Some(field));
            assert_range_text(&text, finding.range, expected);
        }
    }

    #[test]
    fn resolved_openmp_diagnostics_locate_current_document_source_references() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        std::fs::write(tmp.path().join("threads.env"), "OMP_NUM_THREADS=8\n")
            .expect("write environment");
        std::fs::write(
            tmp.path().join("base.yaml"),
            "services:\n  app:\n    command: /bin/true\n    environment:\n      OMP_NUM_THREADS: '8'\n",
        )
        .expect("write inherited service");
        for (global, service, expected) in [
            (
                "",
                "    env_file: threads.env\n    environment:\n      OTHER: '1'\n",
                "env_file: threads.env",
            ),
            ("", "    env_file:\n      - threads.env\n", "env_file:"),
            (
                "",
                "    extends:\n      file: base.yaml\n      service: app\n    environment:\n      OTHER: '1'\n",
                "file: base.yaml",
            ),
            ("", "    extends: base.yaml\n", "extends: base.yaml"),
            ("extends: base.yaml\n", "", "extends: base.yaml"),
        ] {
            let text = format!(
                "runtime: {{backend: host}}\n{global}services:\n  app:\n    command: /bin/true\n{service}    x-slurm:\n      cpus_per_task: 2\n"
            );
            let diagnostics = diagnose_document(
                &tmp.path().join("compose.yaml"),
                &text,
                &options(tmp.path()),
            );
            let finding = diagnostics
                .iter()
                .find(|diagnostic| diagnostic.code.as_deref() == Some("AP-D27"))
                .unwrap_or_else(|| panic!("missing HPC012: {diagnostics:?}"));
            assert_eq!(
                finding.field.as_deref(),
                Some("services.app.environment.OMP_NUM_THREADS")
            );
            assert_range_text(&text, finding.range, expected);
        }
    }

    #[test]
    fn strict_env_preserves_malformed_yaml_load_diagnostic() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(
            &path,
            "services:\n  app: [",
            &AuthoringDiagnosticOptions {
                strict_env: true,
                ..options(tmp.path())
            },
        );

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].severity, AuthoringSeverity::Error);
        assert_eq!(diagnostics[0].code.as_deref(), Some(CODE_LOAD));
    }

    #[test]
    fn strict_env_reports_missing_default_after_valid_load() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(
            &path,
            "\
services:
  app:
    image: alpine:3.20
    command: [\"sh\", \"-lc\", \"echo ${MISSING:-fallback}\"]
",
            &AuthoringDiagnosticOptions {
                strict_env: true,
                ..options(tmp.path())
            },
        );

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].severity, AuthoringSeverity::Error);
        assert_eq!(diagnostics[0].code.as_deref(), Some(CODE_STRICT_ENV));
        assert!(diagnostics[0].message.contains("MISSING"));
    }

    #[test]
    fn context_errors_have_stable_authoring_code() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(
            &path,
            VALID_SPEC,
            &AuthoringDiagnosticOptions {
                settings_file: Some(tmp.path().join("missing-settings.toml")),
                ..options(tmp.path())
            },
        );

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].code.as_deref(), Some(CODE_CONTEXT));
        assert_eq!(diagnostics[0].recommendation.as_deref(), Some(REC_CONTEXT));
    }

    #[test]
    fn planner_errors_have_stable_authoring_code() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        let diagnostics = diagnose_document(
            &path,
            "\
services:
  app:
    image: alpine:3.20
    depends_on:
      - missing
",
            &options(tmp.path()),
        );

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].code.as_deref(), Some(CODE_PLAN));
        assert_eq!(diagnostics[0].recommendation.as_deref(), Some(REC_PLAN));
    }

    #[test]
    fn unsaved_buffer_wins_over_stale_disk() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let path = tmp.path().join("compose.yaml");
        std::fs::write(
            &path,
            "services:\n  app:\n    image: alpine:3.20\n    ports: []\n",
        )
        .expect("write stale file");

        let diagnostics = diagnose_document(&path, VALID_SPEC, &options(tmp.path()));
        assert_eq!(diagnostics, Vec::new());
    }

    #[test]
    fn open_buffer_secrets_drive_interpolation() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let secret_file = tmp.path().join("secret.txt");
        std::fs::write(&secret_file, "open-buffer-secret\n").expect("write secret");
        let path = tmp.path().join("compose.yaml");
        std::fs::write(
            &path,
            "\
secrets:
  token:
    env: MISSING_FROM_ENV
services:
  app:
    image: alpine:3.20
    environment:
      TOKEN: ${token}
",
        )
        .expect("write stale file");

        let diagnostics = diagnose_document(
            &path,
            &format!(
                "\
x-slurm:
  time: \"00:10:00\"
secrets:
  token:
    file: {}
services:
  app:
    image: alpine:3.20
    environment:
      TOKEN: ${{token}}
",
                secret_file.display()
            ),
            &options(tmp.path()),
        );
        assert_eq!(diagnostics, Vec::new());
    }
}
