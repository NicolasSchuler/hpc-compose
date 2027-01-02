//! Unified `extends` resolution and multi-file `-f` overlay YAML merge engine.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde_norway::{Mapping, Value};

use super::desugar::desugar_document;
use super::diagnostics::format_yaml_syntax_error;
use super::provenance::{LoadSession, OverlayProvenance, join_field_path, spec_identity};
use crate::domain::{MountParts, split_mount_parts};
use crate::spec_error::SpecError;

pub(super) fn load_merged_authoring_value(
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

pub(super) fn load_resolved_value(path: &Path, session: &mut LoadSession) -> Result<Value> {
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

    let mut marks = BTreeMap::new();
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
    marks: &mut BTreeMap<String, ServiceMark>,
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
    marks: &mut BTreeMap<String, ServiceMark>,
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

pub(super) fn strip_and_validate_tags(
    value: Value,
    field_path: &str,
    source_file: &Path,
) -> Result<Value> {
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

pub(super) fn string_key(value: &str) -> Value {
    Value::String(value.to_string())
}
