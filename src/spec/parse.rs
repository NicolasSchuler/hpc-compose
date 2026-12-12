use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use anyhow::{bail, ensure};
use serde_norway::{Mapping, Value};

use super::compose::ComposeSpec;
use super::validation::{explain_authoring_type_error, validate_root};
use crate::domain::{MountParts, split_mount_parts};
use crate::spec_error::SpecError;

/// Tracks which compose file (base or overlay) supplied the winning value for
/// each canonical dotted spec field path (e.g. `x-slurm.partition`,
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
            if let Some(mirrored) = mirror_modules_provenance_path(prefix) {
                self.field_sources
                    .insert(mirrored, source_file.to_path_buf());
            }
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
        let mirrored = mirror_modules_provenance_path(prefix);
        let mirrored_dotted = mirrored.as_deref().map(|m| format!("{m}."));
        self.field_sources.retain(|k, _| {
            if k == prefix || k.starts_with(&dotted) {
                return false;
            }
            if let (Some(m), Some(md)) = (mirrored.as_deref(), mirrored_dotted.as_deref())
                && (k == m || k.starts_with(md))
            {
                return false;
            }
            true
        });
    }
}

fn mirror_modules_provenance_path(path: &str) -> Option<String> {
    if path == "modules" {
        return Some("x-env.modules".to_string());
    }
    if let Some(prefix) = path.strip_suffix(".modules")
        && !prefix.ends_with(".x-env")
    {
        return Some(format!("{prefix}.x-env.modules"));
    }
    None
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
        let mut merged = load_merged_authoring_value(paths, Some(&mut provenance), self)?;
        validate_root(&merged)?;
        normalize_raw_spec(&mut merged)?;
        let spec = deserialize_spec(&paths[0], merged)?;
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
    let mut raw_base = load_resolved_value(base_path, session)?;
    if paths.len() > 1 {
        normalize_overlay_document_aliases(&mut raw_base, base_path)?;
    }
    let mut merged = strip_and_validate_tags(raw_base, "", base_path)?;
    if let Some(prov) = provenance.as_deref_mut() {
        prov.record_tree("", &merged, base_path);
    }
    for overlay_path in &paths[1..] {
        let mut overlay = load_resolved_value(overlay_path, session)?;
        normalize_overlay_document_aliases(&mut overlay, overlay_path)?;
        merged = merge_overlay_root(merged, overlay, overlay_path, provenance.as_deref_mut())?;
    }
    Ok(merged)
}

/// Normalizes per-document authoring aliases (`steps` -> `services`, `modules`
/// -> `x-env.modules`) before multi-file overlay merging so a base using
/// `modules` and an overlay using `x-env.modules` (or vice versa) merge cleanly
/// while a single file setting both spellings is still rejected.
fn normalize_overlay_document_aliases(value: &mut Value, source_file: &Path) -> Result<()> {
    let Some(root) = value.as_mapping_mut() else {
        return Ok(());
    };
    let steps_key = string_key("steps");
    let services_key = string_key("services");
    if !root.contains_key(&services_key)
        && let Some(steps) = root.remove(&steps_key)
    {
        root.insert(services_key.clone(), steps);
    }
    normalize_overlay_modules_alias("root", root, source_file)?;
    let Some(services) = root.get_mut(&services_key).and_then(Value::as_mapping_mut) else {
        return Ok(());
    };
    for (name, service) in services {
        let service_name = name.as_str().unwrap_or("<non-string>");
        let Some(service_mapping) = service.as_mapping_mut() else {
            continue;
        };
        normalize_overlay_modules_alias(
            &format!("service '{service_name}'"),
            service_mapping,
            source_file,
        )?;
    }
    Ok(())
}

fn normalize_overlay_modules_alias(
    scope: &str,
    mapping: &mut Mapping,
    source_file: &Path,
) -> Result<()> {
    let modules_key = string_key("modules");
    let x_env_key = string_key("x-env");
    if !mapping.contains_key(&modules_key) {
        return Ok(());
    }
    if mapping
        .get(&x_env_key)
        .and_then(Value::as_mapping)
        .is_some_and(|x_env| x_env.contains_key(&modules_key))
    {
        bail!(
            "{scope} sets both 'modules' and 'x-env.modules' in {}; use only one spelling",
            source_file.display()
        );
    }
    let Some(modules) = mapping.remove(&modules_key) else {
        return Ok(());
    };
    let is_tagged = matches!(&modules, Value::Tagged(_));
    if !is_tagged {
        validate_module_list(scope, &modules)?;
    }
    let x_env = mapping
        .entry(x_env_key)
        .or_insert_with(|| Value::Mapping(Mapping::new()));
    let Some(x_env_mapping) = x_env.as_mapping_mut() else {
        bail!("{scope} sets modules shorthand but x-env is not a mapping");
    };
    x_env_mapping.insert(modules_key, modules);
    Ok(())
}

#[cfg(feature = "fuzzing")]
fn reject_unresolved_extends(value: &Value, document: &str) -> Result<()> {
    let Some(root) = value.as_mapping() else {
        return Ok(());
    };
    if root.contains_key(string_key("extends")) {
        bail!("{document} must not contain root extends");
    }
    for collection in ["services", "steps"] {
        let Some(services) = root.get(string_key(collection)).and_then(Value::as_mapping) else {
            continue;
        };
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
    validate_root(&value)?;
    reject_unresolved_extends(&value, "fuzz parser")?;
    normalize_raw_spec(&mut value)?;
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
    let mut value = strip_and_validate_tags(raw, "", path)?;
    validate_root(&value)?;
    normalize_raw_spec(&mut value)?;
    deserialize_spec(path, value)
}

fn deserialize_spec(path: &Path, value: Value) -> Result<ComposeSpec> {
    // Deserialize through a path tracker so a type mismatch names the exact
    // field (e.g. `services.app.x-slurm.nodes`), not just the file.
    serde_path_to_error::deserialize(&value).map_err(|err| {
        let field = err.path().to_string();
        let friendly = explain_authoring_type_error(&value, err.path());
        let inner = friendly.map_or_else(
            || anyhow::Error::from(err.into_inner()),
            anyhow::Error::from,
        );
        if field == "." {
            inner.context(format!("failed to deserialize spec at {}", path.display()))
        } else {
            inner.context(format!(
                "failed to deserialize spec at {} (field '{field}')",
                path.display()
            ))
        }
    })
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
        let mut value = serde_norway::from_str(&raw)
            .with_context(|| format!("failed to parse YAML at {}", path.display()))?;
        resolve_top_level_extends(path, &mut value, session)?;
        normalize_steps_alias(&mut value)?;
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
    let base = load_resolved_value(&base_path, session)
        .with_context(|| format!("failed to resolve root extends {}", base_path.display()))?;
    normalize_steps_alias(value)?;
    let child = std::mem::replace(value, Value::Mapping(Mapping::new()));
    *value = merge_root_values(base, child)?;
    Ok(())
}

fn normalize_steps_alias(value: &mut Value) -> Result<()> {
    let root = value
        .as_mapping_mut()
        .context("top-level YAML document must be a mapping")?;
    rename_steps_to_services(root);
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
    let base = match reference {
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
    merge_service_values(base, Value::Mapping(child_mapping))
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

fn merge_root_values(base: Value, child: Value) -> Result<Value> {
    merge_values(base, child, MergeScope::Root, None)
}

fn merge_service_values(base: Value, child: Value) -> Result<Value> {
    merge_values(base, child, MergeScope::Service, None)
}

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
        (MergeScope::Root, Some("services" | "steps")) => MergeScope::Services,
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
                    // Per Docker Compose `!reset` semantics, any value supplied
                    // alongside `!reset` is a type-valid placeholder and is
                    // discarded to reset/remove the target field. Validate
                    // nested tags so unsupported tags cannot hide inside it.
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
                    OverlayTagDirective::ResetNull => {
                        // `!reset` with no value omits the key from its parent mapping.
                    }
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
    let is_env_field = (parent_scope == MergeScope::Service && key == Some("environment"))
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
        out.extend(env_file_to_sequence(cleaned_child));
        if let Some(prov) = provenance.as_deref_mut() {
            prov.field_sources
                .insert(field_path.to_string(), source_file.to_path_buf());
        }
        return Ok(Value::Sequence(out));
    }

    let is_x_env_modules = key == Some("modules")
        && (field_path == "x-env.modules" || field_path.ends_with(".x-env.modules"));
    if is_x_env_modules {
        match (base, child) {
            (Value::Sequence(base_seq), Value::Mapping(child_map)) => {
                let mut base_map = Mapping::new();
                base_map.insert(string_key("load"), Value::Sequence(base_seq));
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
            (Value::Mapping(mut base_map), Value::Sequence(child_seq)) => {
                let cleaned_seq =
                    strip_and_validate_tags(Value::Sequence(child_seq), field_path, source_file)?;
                let mut child_map = Mapping::new();
                child_map.insert(string_key("load"), cleaned_seq);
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
            (base, child) => {
                return merge_overlay_general(
                    base,
                    child,
                    parent_scope,
                    key,
                    field_path,
                    source_file,
                    provenance,
                );
            }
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
            base_seq.extend(cleaned_child);
            if let Some(prov) = provenance.as_deref_mut() {
                prov.field_sources
                    .insert(field_path.to_string(), source_file.to_path_buf());
                if let Some(mirrored) = mirror_modules_provenance_path(field_path) {
                    prov.field_sources
                        .insert(mirrored, source_file.to_path_buf());
                }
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
    (parent_scope == MergeScope::Service && matches!(key, Some("command" | "entrypoint")))
        || field_path == "x-slurm.complete_on"
        || field_path == "x-slurm.metrics.collectors"
        || field_path.ends_with(".healthcheck.test")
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

fn merge_values(base: Value, child: Value, scope: MergeScope, key: Option<&str>) -> Result<Value> {
    if scope == MergeScope::Service
        && key == Some("environment")
        && matches!(base, Value::Mapping(_) | Value::Sequence(_))
        && matches!(child, Value::Mapping(_) | Value::Sequence(_))
    {
        let mut base_map = env_value_to_mapping(base, "environment", Path::new("<extends>"))?;
        let child_map = env_value_to_mapping(child, "environment", Path::new("<extends>"))?;
        merge_mappings(&mut base_map, child_map, MergeScope::Generic)?;
        return Ok(Value::Mapping(base_map));
    }
    match (base, child) {
        (Value::Mapping(mut base), Value::Mapping(child)) => {
            merge_mappings(&mut base, child, scope)?;
            Ok(Value::Mapping(base))
        }
        (Value::Sequence(base), Value::Sequence(child))
            if scope == MergeScope::Service && key == Some("volumes") =>
        {
            Ok(Value::Sequence(merge_volume_sequences(base, child)))
        }
        (Value::Sequence(mut base), Value::Sequence(child)) => {
            base.extend(child);
            Ok(Value::Sequence(base))
        }
        (_, child) => Ok(child),
    }
}

fn merge_mappings(base: &mut Mapping, child: Mapping, scope: MergeScope) -> Result<()> {
    for (key, child_value) in child {
        let key_name = key.as_str().map(ToString::to_string);
        let child_scope = child_scope(scope, key_name.as_deref());
        match base.remove(&key) {
            Some(base_value) => {
                let merged =
                    merge_values(base_value, child_value, child_scope, key_name.as_deref())?;
                base.insert(key, merged);
            }
            None => {
                base.insert(key, child_value);
            }
        }
    }
    Ok(())
}

fn child_scope(parent: MergeScope, key: Option<&str>) -> MergeScope {
    match (parent, key) {
        (MergeScope::Root, Some("services" | "steps")) => MergeScope::Services,
        (MergeScope::Services, _) => MergeScope::Service,
        (MergeScope::Service, _) => MergeScope::Service,
        _ => MergeScope::Generic,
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

fn normalize_raw_spec(value: &mut Value) -> Result<()> {
    let root = value
        .as_mapping_mut()
        .context("top-level YAML document must be a mapping")?;
    ensure!(
        !root.contains_key(string_key("extends")),
        "internal error: root extends was not resolved"
    );
    rename_steps_to_services(root);
    normalize_modules_alias("root", root)?;

    let Some(services) = root
        .get_mut(string_key("services"))
        .and_then(Value::as_mapping_mut)
    else {
        return Ok(());
    };

    for (name, service) in services {
        let service_name = name.as_str().unwrap_or("<non-string>");
        let Some(service_mapping) = service.as_mapping_mut() else {
            continue;
        };
        normalize_modules_alias(&format!("service '{service_name}'"), service_mapping)?;
    }

    Ok(())
}

fn rename_steps_to_services(root: &mut Mapping) {
    let steps_key = string_key("steps");
    let services_key = string_key("services");
    if root.contains_key(&services_key) {
        return;
    }
    if let Some(steps) = root.remove(&steps_key) {
        root.insert(services_key, steps);
    }
}

fn normalize_modules_alias(scope: &str, mapping: &mut Mapping) -> Result<()> {
    let modules_key = string_key("modules");
    let Some(modules) = mapping.remove(&modules_key) else {
        return Ok(());
    };
    validate_module_list(scope, &modules)?;

    let x_env_key = string_key("x-env");
    let x_env = mapping
        .entry(x_env_key)
        .or_insert_with(|| Value::Mapping(Mapping::new()));
    let Some(x_env_mapping) = x_env.as_mapping_mut() else {
        bail!("{scope} sets modules shorthand but x-env is not a mapping");
    };
    x_env_mapping.insert(string_key("modules"), modules);
    Ok(())
}

fn validate_module_list(scope: &str, value: &Value) -> Result<()> {
    let Value::Sequence(items) = value else {
        bail!("{scope} modules shorthand must be a list of strings");
    };
    for (index, item) in items.iter().enumerate() {
        if !matches!(item, Value::String(_)) {
            bail!("{scope} modules[{index}] must be a string");
        }
    }
    Ok(())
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
x-env:
  modules: [cuda/12.1]
services:
  app:
    image: alpine:3.20
    env_file: base.env
    environment:
      BASE: "1"
    x-env:
      modules:
        purge: true
        load: [gcc/12]
    readiness:
      type: tcp
      port: 8080
"#,
        )
        .expect("base");
        fs::write(
            &overlay1,
            r#"
x-env:
  modules:
    purge: true
    load: [nccl/2.20]
services:
  app:
    env_file: extra.env
    x-env:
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
        assert!(spec.software_env.modules.purge);
        assert_eq!(
            spec.software_env.modules.load,
            vec!["cuda/12.1", "nccl/2.20"]
        );
        let app = spec.services.get("app").expect("app");
        assert!(app.software_env.modules.purge);
        assert_eq!(app.software_env.modules.load, vec!["gcc/12", "openmpi/5"]);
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
    fn overlay_reset_with_payload_provenance_brackets_and_cross_file_aliases() {
        let dir = tempfile::tempdir().expect("tempdir");

        // 1. `!reset` with a non-empty placeholder still clears the inherited key
        //    and still rejects unknown tags nested inside its payload.
        let base = dir.path().join("base.yaml");
        fs::write(
            &base,
            concat!(
                "services:\n",
                "  db:\n",
                "    image: redis:7\n",
                "    command: [\"redis-server\"]\n",
                "  app:\n",
                "    image: python:3.12\n",
                "    command: [\"python\", \"app.py\"]\n",
                "    volumes:\n",
                "      - ./a:/a\n",
                "    depends_on:\n",
                "      db:\n",
                "        condition: service_started\n",
            ),
        )
        .expect("base");
        let overlay = dir.path().join("overlay.yaml");
        fs::write(
            &overlay,
            concat!(
                "services:\n",
                "  app:\n",
                "    command: [\"python\", \"override.py\"]\n",
                "    volumes: !reset [\"./ignored:/ignored\"]\n",
            ),
        )
        .expect("overlay");
        let (spec, prov) =
            load_raw_specs_with_provenance(&[base.clone(), overlay.clone()]).expect("merge");
        let app = spec.services.get("app").expect("app");
        assert!(
            app.volumes.is_empty(),
            "!reset with non-empty placeholder must still clear volumes: {:?}",
            app.volumes
        );
        // Bracket-normalized provenance lookup resolves `depends_on[db].condition` to base.yaml
        // even though overlay.yaml modified another field on `services.app`.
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
        let err = load_raw_specs_with_provenance(&[base.clone(), bad_nested])
            .expect_err("unknown nested tag under !reset must fail");
        assert!(format!("{err:#}").contains("!bogus"), "got: {err:#}");

        // 2. Cross-file alias mixing (`modules` in base + `x-env.modules` in overlay,
        //    `steps` in base + `services` in overlay) merges cleanly.
        let alias_base = dir.path().join("alias-base.yaml");
        fs::write(
            &alias_base,
            concat!(
                "modules:\n",
                "  - cuda/12.1\n",
                "steps:\n",
                "  train:\n",
                "    image: python:3.12\n",
                "    command: [\"echo\", \"base\"]\n",
            ),
        )
        .expect("alias base");
        let alias_overlay = dir.path().join("alias-overlay.yaml");
        fs::write(
            &alias_overlay,
            concat!(
                "x-env:\n",
                "  modules:\n",
                "    load: [nccl/2.20]\n",
                "services:\n",
                "  train:\n",
                "    command: [\"echo\", \"overlay\"]\n",
            ),
        )
        .expect("alias overlay");
        let (merged, _) = load_raw_specs_with_provenance(&[alias_base, alias_overlay])
            .expect("cross-file aliases should normalize before merging");
        assert_eq!(
            merged.software_env.modules.load,
            vec!["cuda/12.1", "nccl/2.20"]
        );
        assert!(merged.services.contains_key("train"));

        // Same-file duplicate alias + canonical key is still rejected.
        let same_file_dup = dir.path().join("same-file-dup.yaml");
        fs::write(
            &same_file_dup,
            concat!(
                "modules:\n",
                "  - cuda/12.1\n",
                "x-env:\n",
                "  modules:\n",
                "    load: [nccl/2.20]\n",
                "services:\n",
                "  train:\n",
                "    image: python:3.12\n",
                "    command: [\"true\"]\n",
            ),
        )
        .expect("dup");
        assert!(load_raw_specs_with_provenance(&[same_file_dup.clone(), overlay]).is_err());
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

        // Mutate the file on disk; reading through an alternate relative
        // spelling must still return the cached snapshot for the same file.
        let updated = "services:\n  base:\n    image: alpine:3.21\n";
        fs::write(&common, updated).expect("update common");

        let second = session.text(&parent_path, false).expect("cached read");
        assert_eq!(second.as_ref(), initial);
        assert_eq!(
            session.documents.len(),
            1,
            "alternate spellings of the same file must share one cache entry"
        );

        #[cfg(unix)]
        {
            let link = dir.path().join("common-link.yaml");
            std::os::unix::fs::symlink(&common, &link).expect("symlink");
            let via_link = session.text(&link, false).expect("symlink cached read");
            assert_eq!(via_link.as_ref(), initial);
            assert_eq!(session.documents.len(), 1);
        }

        // `verify_unchanged` must detect the on-disk edit and cite the display path.
        let err = session
            .verify_unchanged()
            .expect_err("changed file must fail verification");
        assert!(
            format!("{err:#}").contains(&dot_path.display().to_string()),
            "unexpected error: {err:#}"
        );
    }
}
