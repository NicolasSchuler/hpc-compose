use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use serde_json::Value as JsonValue;

use super::json_object_keys;
use crate::support::repo_root;

/// Extracts an explicitly pinned integer schema version from an output schema
/// (`x-schema-version`, `properties.schema_version.const`, single-element `enum`,
/// or `default`), returning `None` for unversioned bare-payload schemas.
///
/// Generated versioned output schemas stamp both `x-schema-version` and
/// `properties.schema_version.const` (`1`), while legacy released baseline files
/// prior to version stamping omit both (`None`, defaulting to `1`). Compatibility
/// against `schema/outputs/released/` is therefore strictly enforced whenever
/// `current_ver <= released_ver`.
fn declared_output_schema_version(doc: &JsonValue) -> Option<u64> {
    if let Some(v) = doc.get("x-schema-version").and_then(JsonValue::as_u64) {
        return Some(v);
    }
    let prop = doc.pointer("/properties/schema_version")?;
    if let Some(v) = prop.get("const").and_then(JsonValue::as_u64) {
        return Some(v);
    }
    if let Some(v) = prop.get("default").and_then(JsonValue::as_u64) {
        return Some(v);
    }
    if let Some(arr) = prop.get("enum").and_then(JsonValue::as_array)
        && arr.len() == 1
        && let Some(v) = arr[0].as_u64()
    {
        return Some(v);
    }
    None
}

fn resolve_schema_node<'a>(
    root: &'a JsonValue,
    node: &'a JsonValue,
) -> (&'a JsonValue, Option<&'a str>) {
    if let Some(ref_str) = node.get("$ref").and_then(JsonValue::as_str)
        && let Some(pointer) = ref_str.strip_prefix('#')
        && let Some(target) = root.pointer(pointer)
    {
        return (target, Some(ref_str));
    }
    (node, None)
}

fn collect_schema_types(root: &JsonValue, node: &JsonValue) -> BTreeSet<String> {
    fn inner(
        root: &JsonValue,
        node: &JsonValue,
        seen_refs: &mut BTreeSet<String>,
        out: &mut BTreeSet<String>,
    ) {
        let (resolved, ref_opt) = resolve_schema_node(root, node);
        if let Some(r) = ref_opt
            && !seen_refs.insert(r.to_string())
        {
            return;
        }
        let Some(obj) = resolved.as_object() else {
            return;
        };
        if let Some(ty) = obj.get("type") {
            match ty {
                JsonValue::String(s) => {
                    out.insert(s.clone());
                }
                JsonValue::Array(items) => {
                    for item in items {
                        if let Some(s) = item.as_str() {
                            out.insert(s.to_string());
                        }
                    }
                }
                _ => {}
            }
        }
        for combinator in ["anyOf", "oneOf", "allOf"] {
            if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
                for branch in branches {
                    inner(root, branch, seen_refs, out);
                }
            }
        }
        if out.is_empty()
            && let Some(c) = obj.get("const")
        {
            let inferred = match c {
                JsonValue::Null => "null",
                JsonValue::Bool(_) => "boolean",
                JsonValue::Number(n) if n.is_i64() || n.is_u64() => "integer",
                JsonValue::Number(_) => "number",
                JsonValue::String(_) => "string",
                JsonValue::Array(_) => "array",
                JsonValue::Object(_) => "object",
            };
            out.insert(inferred.to_string());
        }
    }
    let mut seen = BTreeSet::new();
    let mut out = BTreeSet::new();
    inner(root, node, &mut seen, &mut out);
    out
}

fn collect_string_enum_variants(root: &JsonValue, node: &JsonValue) -> Option<BTreeSet<String>> {
    let (resolved, _) = resolve_schema_node(root, node);
    let obj = resolved.as_object()?;
    if obj.contains_key("properties") {
        return None;
    }
    if let Some(arr) = obj.get("enum").and_then(JsonValue::as_array) {
        let strings: Option<BTreeSet<String>> = arr
            .iter()
            .filter(|v| !v.is_null())
            .map(|v| v.as_str().map(str::to_string))
            .collect();
        return strings.filter(|s| !s.is_empty());
    }
    for combinator in ["oneOf", "anyOf"] {
        if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
            let mut variants = BTreeSet::new();
            let mut all_string_enum_branches = true;
            for branch in branches {
                let (b, _) = resolve_schema_node(root, branch);
                if b.get("type").and_then(JsonValue::as_str) == Some("null") {
                    continue;
                }
                if b.get("properties").is_some() {
                    all_string_enum_branches = false;
                    break;
                }
                if let Some(s) = b.get("const").and_then(JsonValue::as_str) {
                    variants.insert(s.to_string());
                } else if let Some(arr) = b.get("enum").and_then(JsonValue::as_array) {
                    let mut branch_ok = !arr.is_empty();
                    for item in arr {
                        if let Some(s) = item.as_str() {
                            variants.insert(s.to_string());
                        } else if !item.is_null() {
                            branch_ok = false;
                            break;
                        }
                    }
                    if !branch_ok {
                        all_string_enum_branches = false;
                        break;
                    }
                } else {
                    all_string_enum_branches = false;
                    break;
                }
            }
            if all_string_enum_branches && !variants.is_empty() {
                return Some(variants);
            }
        }
    }
    None
}

fn is_null_branch(root: &JsonValue, branch: &JsonValue) -> bool {
    let (resolved, _) = resolve_schema_node(root, branch);
    resolved.get("type").and_then(JsonValue::as_str) == Some("null")
}

/// Extracts the non-null branches of a `oneOf`/`anyOf` combinator, if present.
fn non_null_union_branches<'a>(
    root: &'a JsonValue,
    node: &'a JsonValue,
) -> Option<(&'static str, Vec<&'a JsonValue>)> {
    let (resolved, _) = resolve_schema_node(root, node);
    let obj = resolved.as_object()?;
    for combinator in ["oneOf", "anyOf"] {
        if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
            let non_null: Vec<&JsonValue> = branches
                .iter()
                .filter(|b| !is_null_branch(root, b))
                .collect();
            return Some((combinator, non_null));
        }
    }
    None
}

/// Unwraps `anyOf`/`oneOf` wrappers of the form `[<non-null branch>, {"type": "null"}]`
/// and single-element `allOf` wrappers generated by `schemars`.
fn unwrap_single_branch<'a>(root: &'a JsonValue, node: &'a JsonValue) -> &'a JsonValue {
    fn inner<'a>(root: &'a JsonValue, node: &'a JsonValue, depth: usize) -> &'a JsonValue {
        if depth >= 32 {
            return node;
        }
        let (resolved, _) = resolve_schema_node(root, node);
        let Some(obj) = resolved.as_object() else {
            return resolved;
        };
        if let Some(all_of) = obj.get("allOf").and_then(JsonValue::as_array)
            && all_of.len() == 1
            && !obj.contains_key("properties")
            && !obj.contains_key("items")
        {
            return inner(root, &all_of[0], depth + 1);
        }
        for combinator in ["anyOf", "oneOf"] {
            if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
                let non_null: Vec<&JsonValue> = branches
                    .iter()
                    .filter(|b| !is_null_branch(root, b))
                    .collect();
                if non_null.len() == 1 && non_null.len() < branches.len() {
                    return inner(root, non_null[0], depth + 1);
                }
            }
        }
        resolved
    }
    inner(root, node, 0)
}

/// Unwraps one layer of a nullable `Option<T>` (`[non_null, {"type": "null"}]`)
/// or single-element `allOf` wrapper without resolving the inner `$ref`, so
/// callers can recurse while preserving `$ref` cycle tracking.
fn unwrap_single_step<'a>(root: &'a JsonValue, resolved: &'a JsonValue) -> Option<&'a JsonValue> {
    let obj = resolved.as_object()?;
    if obj.contains_key("properties") || obj.contains_key("items") {
        return None;
    }
    if let Some(all_of) = obj.get("allOf").and_then(JsonValue::as_array)
        && all_of.len() == 1
    {
        return Some(&all_of[0]);
    }
    for combinator in ["anyOf", "oneOf"] {
        if let Some(branches) = obj.get(combinator).and_then(JsonValue::as_array) {
            let non_null: Vec<&JsonValue> = branches
                .iter()
                .filter(|b| !is_null_branch(root, b))
                .collect();
            if non_null.len() == 1 && non_null.len() < branches.len() {
                return Some(non_null[0]);
            }
        }
    }
    None
}

/// Extracts the discriminator property name from an internally tagged branch
/// key (`tag:<field>=<value>`).
fn discriminator_field(key: &str) -> Option<&str> {
    let rest = key.strip_prefix("tag:")?;
    let (field, value) = rest.split_once('=')?;
    (!field.is_empty() && !value.is_empty()).then_some(field)
}

/// Derives a structural key identifying one branch of a multi-branch
/// `oneOf`/`anyOf`/`allOf` combinator so branches can be matched across
/// released and current schemas independent of ordering.
fn branch_identity(root: &JsonValue, raw_branch: &JsonValue) -> Option<String> {
    let (resolved, ref_opt) = resolve_schema_node(root, raw_branch);
    if let Some(obj) = resolved.as_object() {
        // 1. Internally tagged object (`properties.type.const`, or any property with `const`).
        if let Some(props) = obj.get("properties").and_then(JsonValue::as_object) {
            if let Some(tag) = props
                .get("type")
                .and_then(|p| p.get("const"))
                .and_then(JsonValue::as_str)
            {
                return Some(format!("tag:type={tag}"));
            }
            let mut const_tags: Vec<(String, String)> = props
                .iter()
                .filter_map(|(k, v)| {
                    v.get("const")
                        .and_then(JsonValue::as_str)
                        .map(|c| (k.clone(), c.to_string()))
                })
                .collect();
            const_tags.sort();
            if const_tags.len() == 1 {
                let (k, c) = &const_tags[0];
                return Some(format!("tag:{k}={c}"));
            }
        }
        // 2. Top-level `const` literal branch.
        if let Some(c) = obj.get("const") {
            return Some(format!("const:{c}"));
        }
    }
    // 3. `$ref` target name (e.g. `ArtifactExportReport` / `ArtifactVerifyReport`).
    if let Some(r) = ref_opt {
        return Some(format!("ref:{r}"));
    }
    // 4. Externally tagged single-key object (`required: [k]`, `properties: {k: ...}`).
    if let Some(obj) = resolved.as_object()
        && let Some(props) = obj.get("properties").and_then(JsonValue::as_object)
        && props.len() == 1
        && let Some(only_key) = props.keys().next()
        && obj
            .get("required")
            .and_then(JsonValue::as_array)
            .is_some_and(|req| req.len() == 1 && req[0].as_str() == Some(only_key.as_str()))
    {
        return Some(format!("variant:{only_key}"));
    }
    // 5. Distinct JSON primitive/container type (e.g. `SpecDuration`: integer vs string).
    let non_null_types: Vec<String> = collect_schema_types(root, resolved)
        .into_iter()
        .filter(|t| t != "null")
        .collect();
    if non_null_types.len() == 1 {
        return Some(format!("type:{}", non_null_types[0]));
    }
    None
}

/// Checks backward compatibility of a JSON **output** schema (producer -> consumer)
/// under **covariant** rules:
/// - Properties in the released schema must remain present (adding properties is allowed).
/// - Every `required` field in the released schema must remain `required` (making
///   additional fields `required` strengthens the producer guarantee and is allowed).
/// - Output types must not widen (every type the current schema can emit must be
///   covered by the released schema, allowing narrowings such as `["string", "null"] -> "string"`
///   and `"number" -> "integer"`, while forbidding `"string" -> ["string", "null"]`
///   and `"integer" -> "number"`).
/// - Output string enums forbid removing existing variants while allowing additive
///   variants (e.g. `PromptStateKind::NeedsAction` in `prompt.schema.json`) as
///   forward-compatible extensions.
/// - Discriminator-tagged `oneOf` unions (where every released branch carries a
///   unique `tag:<field>=<value>` key on the same discriminator field) allow
///   additive variants carrying a distinct tag on that same discriminator field
///   when every released branch remains matched, while forbidding removed
///   branches, modified existing branches, or anonymous/unkeyed widening.
fn check_schema_backward_compatible(
    released_root: &JsonValue,
    current_root: &JsonValue,
) -> Vec<String> {
    let released_ver_opt = declared_output_schema_version(released_root);
    let current_ver_opt = declared_output_schema_version(current_root);
    if let (Some(old_ver), Some(new_ver)) = (released_ver_opt, current_ver_opt)
        && new_ver < old_ver
    {
        return vec![format!(
            "$: schema_version regressed from {old_ver} to {new_ver}"
        )];
    }
    let released_ver = released_ver_opt.unwrap_or(1);
    if let Some(current_ver) = current_ver_opt
        && current_ver > released_ver
    {
        return Vec::new();
    }

    struct SchemaWalkCtx<'a> {
        old_root: &'a JsonValue,
        new_root: &'a JsonValue,
        visited: BTreeSet<(String, String)>,
        errors: Vec<String>,
    }

    impl<'a> SchemaWalkCtx<'a> {
        fn compare_branch_lists(
            &mut self,
            old_branches: &[&'a JsonValue],
            new_branches: &[&'a JsonValue],
            combinator: &str,
            forbid_new_unmatched: bool,
            path: &str,
        ) {
            let mut old_key_counts: BTreeMap<String, usize> = BTreeMap::new();
            let old_keys: Vec<Option<String>> = old_branches
                .iter()
                .map(|b| {
                    let k = branch_identity(self.old_root, b);
                    if let Some(ref key) = k {
                        *old_key_counts.entry(key.clone()).or_insert(0) += 1;
                    }
                    k
                })
                .collect();
            let mut old_by_unique_key: BTreeMap<String, &'a JsonValue> = BTreeMap::new();
            let mut old_unkeyed: Vec<&'a JsonValue> = Vec::new();
            for (branch, key_opt) in old_branches.iter().zip(old_keys.iter()) {
                if let Some(key) = key_opt
                    && old_key_counts.get(key) == Some(&1)
                {
                    old_by_unique_key.insert(key.clone(), *branch);
                } else {
                    old_unkeyed.push(*branch);
                }
            }

            let mut new_key_counts: BTreeMap<String, usize> = BTreeMap::new();
            let new_keys: Vec<Option<String>> = new_branches
                .iter()
                .map(|b| {
                    let k = branch_identity(self.new_root, b);
                    if let Some(ref key) = k {
                        *new_key_counts.entry(key.clone()).or_insert(0) += 1;
                    }
                    k
                })
                .collect();

            let mut matched_old_keys: BTreeSet<String> = BTreeSet::new();
            let mut new_unmatched: Vec<(&'a JsonValue, Option<String>)> = Vec::new();
            for (&branch, key_opt) in new_branches.iter().zip(new_keys.iter()) {
                if let Some(key) = key_opt
                    && new_key_counts.get(key) == Some(&1)
                    && let Some(&old_branch) = old_by_unique_key.get(key)
                {
                    matched_old_keys.insert(key.clone());
                    self.walk(old_branch, branch, &format!("{path}[{combinator}:{key}]"));
                } else {
                    new_unmatched.push((branch, key_opt.clone()));
                }
            }

            let mut missing_old_keys = Vec::new();
            if forbid_new_unmatched {
                for old_key in old_by_unique_key.keys() {
                    if !matched_old_keys.contains(old_key) {
                        missing_old_keys.push(old_key.as_str());
                        self.errors.push(format!(
                            "{path}: {combinator} branch '{old_key}' was removed"
                        ));
                    }
                }
            }

            // Discriminator-tagged `oneOf` unions (every old branch uniquely tagged
            // on the same discriminator field, and every old branch matched) allow
            // additive variants carrying a distinct tag on that same discriminator.
            let old_discriminator_field = if combinator == "oneOf"
                && old_unkeyed.is_empty()
                && !old_by_unique_key.is_empty()
                && missing_old_keys.is_empty()
            {
                let mut fields = old_by_unique_key.keys().map(|k| discriminator_field(k));
                let first = fields.next().flatten();
                first.filter(|f| fields.all(|other| other == Some(*f)))
            } else {
                None
            };

            if !new_unmatched.is_empty() {
                if new_unmatched.len() == old_unkeyed.len() {
                    for (idx, (&old_branch, (new_branch, _))) in
                        old_unkeyed.iter().zip(new_unmatched.iter()).enumerate()
                    {
                        self.walk(
                            old_branch,
                            new_branch,
                            &format!("{path}[{combinator}:{idx}]"),
                        );
                    }
                } else if forbid_new_unmatched {
                    for (_, key_opt) in new_unmatched {
                        let is_additive_tagged = old_discriminator_field.is_some()
                            && key_opt.as_deref().is_some_and(|key| {
                                discriminator_field(key) == old_discriminator_field
                                    && new_key_counts.get(key) == Some(&1)
                            });
                        if !is_additive_tagged {
                            let label = key_opt.as_deref().unwrap_or("anonymous");
                            self.errors.push(format!(
                                "{path}: {combinator} widened with unmatched branch '{label}'"
                            ));
                        }
                    }
                }
            } else if forbid_new_unmatched && !old_unkeyed.is_empty() {
                self.errors.push(format!(
                    "{path}: {combinator} removed {} unkeyed branch(es)",
                    old_unkeyed.len()
                ));
            }
        }

        fn walk(&mut self, old_node: &'a JsonValue, new_node: &'a JsonValue, path: &str) {
            let (old_res, old_ref) = resolve_schema_node(self.old_root, old_node);
            let (new_res, new_ref) = resolve_schema_node(self.new_root, new_node);
            if let (Some(r1), Some(r2)) = (old_ref, new_ref)
                && !self.visited.insert((r1.to_string(), r2.to_string()))
            {
                return;
            }

            // 0. Boolean schemas: `true` is the unconstrained top type (accepts any
            //    JSON value) and `false` is the bottom type (accepts no JSON value).
            //    Narrowing a released `true` schema to a typed object, nullable
            //    reference, or tagged union is covariant and backward compatible;
            //    widening a constrained schema to `true` (or widening `false`) is
            //    breaking.
            if old_res.as_bool() == Some(true) {
                return;
            }
            if new_res.as_bool() == Some(true) {
                let old_unconstrained = old_res.as_object().is_some_and(|obj| obj.is_empty());
                if !old_unconstrained {
                    self.errors
                        .push(format!("{path}: schema widened to unconstrained true"));
                }
                return;
            }
            if old_res.as_bool() == Some(false) {
                if new_res.as_bool() != Some(false) {
                    self.errors
                        .push(format!("{path}: bottom schema `false` was widened"));
                }
                return;
            }

            // 1. Covariant output type check: widening such as `string -> [string, null]`
            //    or `integer -> number` breaks existing consumers; narrowing
            //    (`[string, null] -> string`, `number -> integer`) is safe.
            let old_types = collect_schema_types(self.old_root, old_res);
            let new_types = collect_schema_types(self.new_root, new_res);
            if !old_types.is_empty() && !new_types.is_empty() {
                for ty in &new_types {
                    let covered =
                        old_types.contains(ty) || (ty == "integer" && old_types.contains("number"));
                    if !covered {
                        self.errors.push(format!(
                            "{path}: type widened (released allowed {old_types:?}, current allows {new_types:?})"
                        ));
                    }
                }
            }

            // 1b. Peel nullable `Option<T>` (`anyOf`/`oneOf: [T, null]`) and
            //     single-element `allOf` wrappers after the covariant type check
            //     above so unions or enums nested inside `Option<T>` (such as
            //     `Option<SuggestedFix>`) are inspected with full `$ref` tracking.
            let old_step = unwrap_single_step(self.old_root, old_res);
            let new_step = unwrap_single_step(self.new_root, new_res);
            if old_step.is_some() || new_step.is_some() {
                self.walk(
                    old_step.unwrap_or(old_res),
                    new_step.unwrap_or(new_res),
                    path,
                );
                return;
            }

            // 2. Output string enum / const-union check: removing released variants is
            //    breaking; additive string enum variants are allowed as forward-compatible.
            let old_enum = collect_string_enum_variants(self.old_root, old_res);
            let new_enum = collect_string_enum_variants(self.new_root, new_res);
            match (&old_enum, &new_enum) {
                (Some(old_variants), Some(new_variants)) => {
                    for removed in old_variants.difference(new_variants) {
                        self.errors
                            .push(format!("{path}: enum variant '{removed}' was removed"));
                    }
                    return;
                }
                (Some(_), None) => {
                    self.errors.push(format!(
                        "{path}: string enum constraint was removed (widened to arbitrary string)"
                    ));
                    return;
                }
                _ => {}
            }

            // 3. Multi-branch `allOf` combinators.
            if let (Some(old_all), Some(new_all)) = (
                old_res.get("allOf").and_then(JsonValue::as_array),
                new_res.get("allOf").and_then(JsonValue::as_array),
            ) && (old_all.len() > 1 || new_all.len() > 1)
            {
                let old_refs: Vec<&JsonValue> = old_all.iter().collect();
                let new_refs: Vec<&JsonValue> = new_all.iter().collect();
                self.compare_branch_lists(&old_refs, &new_refs, "allOf", false, path);
            }

            // 4. Structural `oneOf`/`anyOf` unions (not pure string enums above
            //    and not nullable wrappers already peeled in step 1b). Includes
            //    single-branch tagged `oneOf` enums so both mutations to the
            //    existing variant and additive variants are checked.
            let old_union = non_null_union_branches(self.old_root, old_res);
            let new_union = non_null_union_branches(self.new_root, new_res);
            let has_union = old_union.as_ref().is_some_and(|(_, b)| !b.is_empty())
                || new_union.as_ref().is_some_and(|(_, b)| !b.is_empty());
            if has_union {
                let combinator = new_union
                    .as_ref()
                    .or(old_union.as_ref())
                    .map(|(c, _)| *c)
                    .unwrap_or("oneOf");
                let old_branches: Vec<&JsonValue> = old_union
                    .map(|(_, b)| b)
                    .unwrap_or_else(|| vec![unwrap_single_branch(self.old_root, old_res)]);
                let new_branches: Vec<&JsonValue> = new_union
                    .map(|(_, b)| b)
                    .unwrap_or_else(|| vec![unwrap_single_branch(self.new_root, new_res)]);
                self.compare_branch_lists(&old_branches, &new_branches, combinator, true, path);
            }

            // Unwrap nullable `Option<T>` / single-element `allOf` wrappers to compare
            // any object or array constraints on this node.
            let old_inner = unwrap_single_branch(self.old_root, old_res);
            let new_inner = unwrap_single_branch(self.new_root, new_res);
            let (Some(old_obj), Some(new_obj)) = (old_inner.as_object(), new_inner.as_object())
            else {
                return;
            };

            // 5. Object properties: every released property must still exist and stay compatible.
            if let Some(old_props) = old_obj.get("properties").and_then(JsonValue::as_object) {
                let new_props = new_obj.get("properties").and_then(JsonValue::as_object);
                for (prop_name, old_prop_schema) in old_props {
                    let child_path = format!("{path}.{prop_name}");
                    match new_props.and_then(|props| props.get(prop_name)) {
                        Some(new_prop_schema) => {
                            self.walk(old_prop_schema, new_prop_schema, &child_path)
                        }
                        None => self
                            .errors
                            .push(format!("{child_path}: property was removed")),
                    }
                }
            }

            // 6. Required fields (covariant): dropping a previously guaranteed `required`
            //    field from an existing object breaks consumers; adding new `required`
            //    fields strengthens the producer guarantee and is backward compatible.
            let new_is_object = new_obj.contains_key("properties")
                || new_types.contains("object")
                || new_obj.contains_key("required");
            if new_is_object
                && let Some(old_req) = old_obj.get("required").and_then(JsonValue::as_array)
            {
                let new_req: BTreeSet<&str> = new_obj
                    .get("required")
                    .and_then(JsonValue::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(JsonValue::as_str)
                    .collect();
                for field in old_req.iter().filter_map(JsonValue::as_str) {
                    if !new_req.contains(field) {
                        self.errors.push(format!(
                            "{path}: required field '{field}' was dropped from existing object"
                        ));
                    }
                }
            }

            // 7. Map value schemas (`additionalProperties`).
            if let (Some(old_addl), Some(new_addl)) = (
                old_obj.get("additionalProperties"),
                new_obj.get("additionalProperties"),
            ) && old_addl.is_object()
                && new_addl.is_object()
            {
                self.walk(old_addl, new_addl, &format!("{path}.*"));
            }

            // 8. Array element schemas (`items`).
            if let (Some(old_items), Some(new_items)) = (old_obj.get("items"), new_obj.get("items"))
                && old_items.is_object()
                && new_items.is_object()
            {
                self.walk(old_items, new_items, &format!("{path}[]"));
            }
        }
    }

    let mut ctx = SchemaWalkCtx {
        old_root: released_root,
        new_root: current_root,
        visited: BTreeSet::new(),
        errors: Vec::new(),
    };
    ctx.walk(released_root, current_root, "$");
    ctx.errors
}

/// Ensures every current JSON output schema under `schema/outputs/` remains
/// backward compatible with the released contract baseline under
/// `schema/outputs/released/` under covariant output-schema rules: removing a
/// property, dropping a `required` field, widening a field's type, removing an
/// enum variant, or breaking/widening a `oneOf`/`anyOf`/`allOf` branch fails
/// unless `schema_version` was bumped.
#[test]
fn output_schemas_are_backward_compatible_with_released_baseline() {
    let outputs_dir = repo_root().join("schema/outputs");
    let released_dir = outputs_dir.join("released");
    assert!(
        released_dir.is_dir(),
        "missing released output schema baseline directory {}",
        released_dir.display()
    );

    let mut released_files: Vec<PathBuf> = fs::read_dir(&released_dir)
        .expect("read schema/outputs/released")
        .map(|entry| entry.expect("released schema entry").path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".schema.json"))
        })
        .collect();
    released_files.sort();
    assert!(
        !released_files.is_empty(),
        "schema/outputs/released must contain the released *.schema.json baseline"
    );

    let mut all_violations = Vec::new();
    for released_path in released_files {
        let name = released_path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("UTF-8 schema name");
        let current_path = outputs_dir.join(name);
        if !current_path.is_file() {
            all_violations.push(format!("{name}: released output schema was removed"));
            continue;
        }
        let released_doc: JsonValue = serde_json::from_str(
            &fs::read_to_string(&released_path).expect("read released schema"),
        )
        .unwrap_or_else(|e| panic!("invalid JSON in {}: {e}", released_path.display()));
        let current_doc: JsonValue =
            serde_json::from_str(&fs::read_to_string(&current_path).expect("read current schema"))
                .unwrap_or_else(|e| panic!("invalid JSON in {}: {e}", current_path.display()));
        for err in check_schema_backward_compatible(&released_doc, &current_doc) {
            all_violations.push(format!("{name}: {err}"));
        }
    }

    assert!(
        all_violations.is_empty(),
        "breaking JSON output schema changes detected against schema/outputs/released/ \
         (keep changes additive/covariant or bump schema_version):\n{}",
        all_violations.join("\n")
    );
}

#[test]
fn output_schema_compatibility_checker_enforces_covariance_and_branch_recursion() {
    let baseline = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "note": { "type": ["string", "null"] },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok", "warn"] },
            "check": {
                "oneOf": [
                    {
                        "type": "object",
                        "required": ["type", "port"],
                        "properties": {
                            "type": { "const": "tcp", "type": "string" },
                            "port": { "type": "integer" }
                        }
                    },
                    {
                        "type": "object",
                        "required": ["type", "url"],
                        "properties": {
                            "type": { "const": "http", "type": "string" },
                            "url": { "type": "string" }
                        }
                    }
                ]
            }
        }
    });

    // Covariant / additive changes pass: new optional field, newly required field,
    // additive enum variant, and type narrowings (`[string, null] -> string`,
    // `number -> integer`).
    let compatible = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count", "note"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "note": { "type": "string" },
            "ratio": { "type": "integer" },
            "status": { "enum": ["ok", "warn", "needs_action"] },
            "check": baseline["properties"]["check"].clone(),
            "extra_optional": { "type": "boolean" }
        }
    });
    assert!(
        check_schema_backward_compatible(&baseline, &compatible).is_empty(),
        "additive fields, newly required fields, additive enum variants, and type narrowings must be accepted"
    );

    // Removing a property fails.
    let removed_prop = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok", "warn"] },
            "check": baseline["properties"]["check"].clone()
        }
    });
    let errs = check_schema_backward_compatible(&baseline, &removed_prop);
    assert!(
        errs.iter()
            .any(|e| e.contains("$.note: property was removed")),
        "expected removed property error, got {errs:?}"
    );

    // Dropping a `required` field fails.
    let dropped_required = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "count"],
        "properties": baseline["properties"].clone()
    });
    let errs = check_schema_backward_compatible(&baseline, &dropped_required);
    assert!(
        errs.iter()
            .any(|e| e.contains("required field 'job_id' was dropped")),
        "expected dropped required field error, got {errs:?}"
    );

    // Widening types (`string -> [string, null]`, `integer -> number`) and
    // removing enum variants fail.
    let widened = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": ["string", "null"] },
            "count": { "type": "number" },
            "note": { "type": ["string", "null"] },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok"] },
            "check": baseline["properties"]["check"].clone()
        }
    });
    let errs = check_schema_backward_compatible(&baseline, &widened);
    assert!(
        errs.iter().any(|e| e.contains("$.job_id: type widened")),
        "expected nullability widening error, got {errs:?}"
    );
    assert!(
        errs.iter().any(|e| e.contains("$.count: type widened")),
        "expected numeric widening error, got {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.contains("enum variant 'warn' was removed")),
        "expected removed enum variant error, got {errs:?}"
    );

    // Breaking a multi-branch `oneOf` (dropping a property inside a branch,
    // widening a field type, or widening the union with an untagged branch) fails.
    let broken_one_of = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "job_id", "count"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "job_id": { "type": "string" },
            "count": { "type": "integer" },
            "note": { "type": ["string", "null"] },
            "ratio": { "type": "number" },
            "status": { "enum": ["ok", "warn"] },
            "check": {
                "oneOf": [
                    {
                        "type": "object",
                        "required": ["type"],
                        "properties": {
                            "type": { "const": "tcp", "type": "string" }
                        }
                    },
                    {
                        "type": "object",
                        "required": ["type", "url"],
                        "properties": {
                            "type": { "const": "http", "type": "string" },
                            "url": { "type": ["string", "null"] }
                        }
                    },
                    {
                        "type": "object",
                        "properties": {
                            "untagged": { "type": "string" }
                        }
                    }
                ]
            }
        }
    });
    let errs = check_schema_backward_compatible(&baseline, &broken_one_of);
    assert!(
        errs.iter()
            .any(|e| e.contains("$.check[oneOf:tag:type=tcp].port: property was removed")),
        "expected removed property inside oneOf branch error, got {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.contains("$.check[oneOf:tag:type=http].url: type widened")),
        "expected widened property inside oneOf branch error, got {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|e| e.contains("$.check: oneOf widened with unmatched branch 'type:object'")),
        "expected untagged oneOf union widening error, got {errs:?}"
    );

    // Bumping `schema_version` permits breaking changes, while regressing it fails.
    let bumped = serde_json::json!({
        "type": "object",
        "required": ["schema_version"],
        "properties": {
            "schema_version": { "type": "integer", "const": 2 }
        }
    });
    assert!(
        check_schema_backward_compatible(&baseline, &bumped).is_empty(),
        "bumping schema_version must allow breaking changes"
    );
    let regressed = serde_json::json!({
        "type": "object",
        "required": ["schema_version"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 }
        }
    });
    let errs = check_schema_backward_compatible(&bumped, &regressed);
    assert!(
        errs.iter().any(|e| e.contains("schema_version regressed")),
        "expected schema_version regression error, got {errs:?}"
    );
}

#[test]
fn output_schema_compatibility_allows_additive_discriminator_tagged_one_of_variants() {
    let make_schema = |variants: JsonValue| {
        serde_json::json!({
            "$defs": {
                "SuggestedFix": {
                    "oneOf": variants
                }
            },
            "type": "object",
            "required": ["schema_version"],
            "properties": {
                "schema_version": { "type": "integer", "const": 1 },
                "fix": {
                    "anyOf": [
                        { "$ref": "#/$defs/SuggestedFix" },
                        { "type": "null" }
                    ]
                }
            }
        })
    };

    let depends_on_variant = serde_json::json!({
        "type": "object",
        "required": ["kind", "service", "dependency", "condition"],
        "properties": {
            "kind": { "const": "depends_on_condition", "type": "string" },
            "service": { "type": "string" },
            "dependency": { "type": "string" },
            "condition": { "type": "string" }
        }
    });
    let second_variant = serde_json::json!({
        "type": "object",
        "required": ["kind", "service", "field", "value"],
        "properties": {
            "kind": { "const": "set_field", "type": "string" },
            "service": { "type": "string" },
            "field": { "type": "string" },
            "value": { "type": "string" }
        }
    });

    let baseline = make_schema(serde_json::json!([depends_on_variant]));

    // Adding a second distinct `kind`-tagged variant is forward-compatible.
    let additive = make_schema(serde_json::json!([depends_on_variant, second_variant]));
    let errs = check_schema_backward_compatible(&baseline, &additive);
    assert!(
        errs.is_empty(),
        "adding a second kind-tagged oneOf variant must pass under schema_version = 1, got {errs:?}"
    );

    // Removing an existing `kind`-tagged variant fails.
    let removed = make_schema(serde_json::json!([second_variant]));
    let errs = check_schema_backward_compatible(&baseline, &removed);
    assert!(
        errs.iter()
            .any(|e| e.contains("oneOf branch 'tag:kind=depends_on_condition' was removed")),
        "removing an existing tagged variant must fail, got {errs:?}"
    );

    // Breaking an existing `kind`-tagged variant while adding a second variant fails.
    let broken_existing = make_schema(serde_json::json!([
        {
            "type": "object",
            "required": ["kind", "service", "dependency"],
            "properties": {
                "kind": { "const": "depends_on_condition", "type": "string" },
                "service": { "type": "string" },
                "dependency": { "type": "string" }
            }
        },
        second_variant
    ]));
    let errs = check_schema_backward_compatible(&baseline, &broken_existing);
    assert!(
        errs.iter().any(|e| e.contains(
            "$.fix[oneOf:tag:kind=depends_on_condition].condition: property was removed"
        )),
        "breaking an existing tagged variant must fail, got {errs:?}"
    );

    // Widening with an anonymous/unkeyed branch or a different discriminator key fails.
    let untagged_widening = make_schema(serde_json::json!([
        depends_on_variant,
        {
            "type": "object",
            "properties": {
                "freeform": { "type": "string" }
            }
        },
        {
            "type": "object",
            "required": ["type"],
            "properties": {
                "type": { "const": "wrong_discriminator", "type": "string" }
            }
        }
    ]));
    let errs = check_schema_backward_compatible(&baseline, &untagged_widening);
    assert!(
        errs.iter()
            .any(|e| e.contains("$.fix: oneOf widened with unmatched branch 'type:object'")),
        "anonymous/untagged oneOf widening must fail, got {errs:?}"
    );
    assert!(
        errs.iter().any(|e| e
            .contains("$.fix: oneOf widened with unmatched branch 'tag:type=wrong_discriminator'")),
        "mismatched discriminator key widening must fail, got {errs:?}"
    );
}

#[test]
fn output_schema_compatibility_handles_unconstrained_boolean_true_narrowing() {
    let released = serde_json::json!({
        "type": "object",
        "required": ["schema_version", "target", "preflight"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "target": true,
            "preflight": true,
            "payload": true
        }
    });

    // Covariant narrowing from released boolean `true` (top type) to a typed
    // object, nullable `$ref`, or discriminated `oneOf` union must pass.
    let narrowed = serde_json::json!({
        "$defs": {
            "GroupedReport": {
                "type": "object",
                "required": ["ok"],
                "properties": { "ok": { "type": "boolean" } }
            },
            "ProbeTarget": {
                "oneOf": [
                    {
                        "type": "object",
                        "required": ["kind", "seconds"],
                        "properties": {
                            "kind": { "const": "sleep", "type": "string" },
                            "seconds": { "type": "integer" }
                        }
                    },
                    {
                        "type": "object",
                        "required": ["kind", "host", "port"],
                        "properties": {
                            "kind": { "const": "tcp", "type": "string" },
                            "host": { "type": "string" },
                            "port": { "type": "integer" }
                        }
                    }
                ]
            }
        },
        "type": "object",
        "required": ["schema_version", "target", "preflight"],
        "properties": {
            "schema_version": { "type": "integer", "const": 1 },
            "target": { "$ref": "#/$defs/ProbeTarget" },
            "preflight": {
                "anyOf": [
                    { "$ref": "#/$defs/GroupedReport" },
                    { "type": "null" }
                ]
            },
            "payload": {
                "type": "object",
                "required": ["id"],
                "properties": { "id": { "type": "string" } }
            }
        }
    });
    let errs = check_schema_backward_compatible(&released, &narrowed);
    assert!(
        errs.is_empty(),
        "narrowing released `true` schemas to typed objects/unions must pass, got {errs:?}"
    );

    // Widening from a typed schema back to unconstrained `true` must fail.
    let widened_errs = check_schema_backward_compatible(&narrowed, &released);
    assert!(
        widened_errs
            .iter()
            .any(|e| e.contains("$.target: schema widened to unconstrained true")),
        "expected target widening error, got {widened_errs:?}"
    );
    assert!(
        widened_errs
            .iter()
            .any(|e| e.contains("$.preflight: schema widened to unconstrained true")),
        "expected preflight widening error, got {widened_errs:?}"
    );
    assert!(
        widened_errs
            .iter()
            .any(|e| e.contains("$.payload: schema widened to unconstrained true")),
        "expected payload widening error, got {widened_errs:?}"
    );
}

/// Ensures every versioned output schema under `schema/outputs/` pins its
/// declared contract version (`x-schema-version` and
/// `properties.schema_version.const`) so `declared_output_schema_version`
/// never silently returns `None` for a versioned command output.
#[test]
fn every_versioned_output_schema_declares_schema_version() {
    let outputs_dir = repo_root().join("schema/outputs");
    let mut files: Vec<PathBuf> = fs::read_dir(&outputs_dir)
        .expect("read schema/outputs")
        .map(|entry| entry.expect("output schema entry").path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".schema.json"))
        })
        .collect();
    files.sort();
    assert!(!files.is_empty(), "schema/outputs must not be empty");

    let mut versioned_count = 0usize;
    let mut unversioned = Vec::new();
    let mut missing_version = Vec::new();

    for path in files {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("UTF-8 schema name")
            .to_string();
        let doc: JsonValue = serde_json::from_str(&fs::read_to_string(&path).expect("read schema"))
            .unwrap_or_else(|e| panic!("invalid JSON in {}: {e}", path.display()));

        let root_has_sv = doc.pointer("/properties/schema_version").is_some();
        let one_of_sv_props: Vec<&JsonValue> = doc
            .get("oneOf")
            .and_then(JsonValue::as_array)
            .into_iter()
            .flatten()
            .filter_map(|variant| variant.pointer("/properties/schema_version"))
            .collect();
        let is_versioned = root_has_sv || !one_of_sv_props.is_empty();

        if is_versioned {
            versioned_count += 1;
            if declared_output_schema_version(&doc) != Some(1) {
                missing_version.push(format!(
                    "{name}: declared_output_schema_version returned {:?}, expected Some(1)",
                    declared_output_schema_version(&doc)
                ));
            }
            if doc.get("x-schema-version").and_then(JsonValue::as_u64) != Some(1) {
                missing_version.push(format!("{name}: missing or mismatched x-schema-version"));
            }
            if root_has_sv
                && doc
                    .pointer("/properties/schema_version/const")
                    .and_then(JsonValue::as_u64)
                    != Some(1)
            {
                missing_version.push(format!(
                    "{name}: properties.schema_version missing const == 1"
                ));
            }
            for prop in one_of_sv_props {
                if prop.get("const").and_then(JsonValue::as_u64) != Some(1) {
                    missing_version.push(format!(
                        "{name}: oneOf summary schema_version missing const == 1"
                    ));
                }
            }
        } else {
            unversioned.push(name);
        }
    }

    assert!(
        missing_version.is_empty(),
        "versioned output schemas missing pinned version metadata:\n{}",
        missing_version.join("\n")
    );
    assert!(
        versioned_count >= 51,
        "expected at least 51 versioned output schemas, found {versioned_count}"
    );
    assert_eq!(
        unversioned,
        vec![
            "cache-list.schema.json",
            "spec-config.schema.json",
            "spec-inspect.schema.json",
        ],
        "unexpected unversioned output schema set"
    );
}

/// Validates `schema/bar-prompt.schema.json` exhaustively against the
/// `hpc-compose-bar` writer structs/enums (`BarPromptDigest`,
/// `PromptJobDigest`, `PromptSessionDigest`, `FleetCounts`,
/// `VisualAttention`, `Freshness`, constants) and core `hpc-compose prompt
/// --source bar` reader structs (`CachedBarSnapshot`, `CachedBarJob`,
/// `CachedBarSession`).
#[test]
fn bar_prompt_schema_matches_bar_writer_and_core_prompt_reader() {
    fn camel_to_snake(name: &str) -> String {
        let mut out = String::with_capacity(name.len() + 4);
        for (idx, ch) in name.chars().enumerate() {
            if ch.is_ascii_uppercase() {
                if idx > 0 {
                    out.push('_');
                }
                out.push(ch.to_ascii_lowercase());
            } else {
                out.push(ch);
            }
        }
        out
    }

    fn extract_brace_body<'a>(source: &'a str, marker: &str) -> &'a str {
        let start = source
            .find(marker)
            .unwrap_or_else(|| panic!("missing `{marker}` in source"));
        let rest = &source[start..];
        let open = rest
            .find('{')
            .unwrap_or_else(|| panic!("missing opening brace for `{marker}`"));
        let bytes = rest.as_bytes();
        let mut depth = 0usize;
        for (idx, &b) in bytes[open..].iter().enumerate() {
            match b {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &rest[open + 1..open + idx];
                    }
                }
                _ => {}
            }
        }
        panic!("unclosed brace for `{marker}`");
    }

    fn parse_struct_fields(source: &str, marker: &str) -> (BTreeSet<String>, BTreeSet<String>) {
        let body = extract_brace_body(source, marker);
        let mut all_fields = BTreeSet::new();
        let mut required_fields = BTreeSet::new();
        let mut skip_serializing_if = false;

        for raw_line in body.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with("//") {
                continue;
            }
            if line.starts_with("#[") {
                if line.contains("skip_serializing_if") {
                    skip_serializing_if = true;
                }
                continue;
            }
            let without_vis = line
                .strip_prefix("pub(crate) ")
                .or_else(|| line.strip_prefix("pub "))
                .unwrap_or(line);
            if let Some((field_name, _ty)) = without_vis.split_once(':') {
                let name = field_name.trim();
                if !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    all_fields.insert(name.to_string());
                    if !skip_serializing_if {
                        required_fields.insert(name.to_string());
                    }
                    skip_serializing_if = false;
                }
            }
        }
        (all_fields, required_fields)
    }

    fn parse_enum_variants_snake(source: &str, marker: &str) -> BTreeSet<String> {
        let body = extract_brace_body(source, marker);
        let mut variants = BTreeSet::new();
        for raw_line in body.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with("//") || line.starts_with("#[") {
                continue;
            }
            let ident = line.trim_end_matches(',').trim();
            if !ident.is_empty() && ident.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                variants.insert(camel_to_snake(ident));
            }
        }
        variants
    }

    fn parse_usize_const(source: &str, const_name: &str) -> u64 {
        let needle = format!("pub const {const_name}:");
        let line = source
            .lines()
            .find(|l| l.trim_start().starts_with(&needle))
            .unwrap_or_else(|| panic!("missing `{needle}`"));
        let rhs = line
            .split_once('=')
            .expect("const assignment")
            .1
            .trim()
            .trim_end_matches(';')
            .replace('_', "");
        rhs.parse::<u64>()
            .unwrap_or_else(|e| panic!("invalid integer for {const_name} ({rhs}): {e}"))
    }

    fn json_required_set(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
        schema
            .pointer(pointer)
            .and_then(JsonValue::as_array)
            .unwrap_or_else(|| panic!("missing array at {pointer}"))
            .iter()
            .map(|v| v.as_str().expect("required field name").to_string())
            .collect()
    }

    fn json_enum_set(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
        schema
            .pointer(pointer)
            .and_then(JsonValue::as_array)
            .unwrap_or_else(|| panic!("missing enum array at {pointer}"))
            .iter()
            .map(|v| v.as_str().expect("enum string").to_string())
            .collect()
    }

    fn collect_refs(node: &JsonValue, out: &mut BTreeSet<String>) {
        match node {
            JsonValue::Object(map) => {
                if let Some(r) = map.get("$ref").and_then(JsonValue::as_str) {
                    out.insert(r.to_string());
                }
                for v in map.values() {
                    collect_refs(v, out);
                }
            }
            JsonValue::Array(items) => {
                for item in items {
                    collect_refs(item, out);
                }
            }
            _ => {}
        }
    }

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/bar-prompt.schema.json"))
            .expect("read schema/bar-prompt.schema.json"),
    )
    .expect("parse schema/bar-prompt.schema.json");
    let bar_snapshot_src =
        fs::read_to_string(repo_root().join("companions/hpc-compose-bar/src/snapshot.rs"))
            .expect("read companions/hpc-compose-bar/src/snapshot.rs");
    let core_prompt_src = fs::read_to_string(repo_root().join("src/commands/runtime/prompt.rs"))
        .expect("read src/commands/runtime/prompt.rs");

    assert_eq!(
        schema["$id"],
        "https://nicolasschuler.github.io/hpc-compose/schema/bar-prompt.schema.json"
    );
    assert_eq!(
        schema["$schema"],
        "https://json-schema.org/draft/2020-12/schema"
    );
    assert_eq!(schema["title"], "BarPromptDigest");
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], true);

    let rust_schema_ver = parse_usize_const(&bar_snapshot_src, "PROMPT_DIGEST_SCHEMA_VERSION");
    assert_eq!(
        declared_output_schema_version(&schema),
        Some(rust_schema_ver),
        "bar-prompt.schema.json schema_version.const must match PROMPT_DIGEST_SCHEMA_VERSION"
    );
    let rust_max_jobs = parse_usize_const(&bar_snapshot_src, "MAX_PROMPT_DIGEST_JOBS");
    assert_eq!(
        schema.pointer("/properties/jobs/maxItems"),
        Some(&JsonValue::from(rust_max_jobs)),
        "bar-prompt.schema.json jobs.maxItems must match MAX_PROMPT_DIGEST_JOBS"
    );

    // Every $ref resolves into $defs and every $defs entry is used.
    let defs: BTreeSet<String> = json_object_keys(&schema, "/$defs");
    let mut refs = BTreeSet::new();
    collect_refs(&schema, &mut refs);
    let mut referenced_defs = BTreeSet::new();
    for r in &refs {
        let target = r
            .strip_prefix("#/$defs/")
            .unwrap_or_else(|| panic!("unexpected $ref '{r}' in bar-prompt.schema.json"));
        assert!(
            defs.contains(target),
            "dangling $ref '{r}' in bar-prompt.schema.json"
        );
        referenced_defs.insert(target.to_string());
    }
    assert_eq!(
        referenced_defs, defs,
        "unused $defs entry in bar-prompt.schema.json"
    );

    // Writer struct property and required-key parity against hpc-compose-bar.
    for (marker, props_ptr, req_ptr) in [
        ("pub struct BarPromptDigest", "/properties", "/required"),
        (
            "pub struct PromptJobDigest",
            "/$defs/PromptJobDigest/properties",
            "/$defs/PromptJobDigest/required",
        ),
        (
            "pub struct PromptSessionDigest",
            "/$defs/PromptSessionDigest/properties",
            "/$defs/PromptSessionDigest/required",
        ),
        (
            "pub struct FleetCounts",
            "/$defs/FleetCounts/properties",
            "/$defs/FleetCounts/required",
        ),
    ] {
        let (rust_fields, rust_required) = parse_struct_fields(&bar_snapshot_src, marker);
        assert_eq!(
            json_object_keys(&schema, props_ptr),
            rust_fields,
            "bar-prompt.schema.json {props_ptr} drifted from `{marker}`"
        );
        assert_eq!(
            json_required_set(&schema, req_ptr),
            rust_required,
            "bar-prompt.schema.json {req_ptr} drifted from always-serialized fields of `{marker}`"
        );
    }

    // Writer enum parity against hpc-compose-bar.
    assert_eq!(
        json_enum_set(&schema, "/$defs/VisualAttention/enum"),
        parse_enum_variants_snake(&bar_snapshot_src, "pub enum VisualAttention"),
        "bar-prompt.schema.json VisualAttention enum drifted"
    );
    assert_eq!(
        json_enum_set(&schema, "/$defs/Freshness/enum"),
        parse_enum_variants_snake(&bar_snapshot_src, "pub enum Freshness"),
        "bar-prompt.schema.json Freshness enum drifted"
    );

    // Core `hpc-compose prompt --source bar` reader field subset parity.
    let (reader_root_fields, _) = parse_struct_fields(&core_prompt_src, "struct CachedBarSnapshot");
    let schema_root_props = json_object_keys(&schema, "/properties");
    for field in &reader_root_fields {
        assert!(
            schema_root_props.contains(field),
            "CachedBarSnapshot reads `{field}` which is absent from bar-prompt.schema.json /properties"
        );
    }
    let (mut reader_job_fields, _) = parse_struct_fields(&core_prompt_src, "struct CachedBarJob");
    // `telemetry` is only populated by the legacy full `snapshot.json` fallback.
    reader_job_fields.remove("telemetry");
    let schema_job_props = json_object_keys(&schema, "/$defs/PromptJobDigest/properties");
    for field in &reader_job_fields {
        assert!(
            schema_job_props.contains(field),
            "CachedBarJob reads `{field}` which is absent from bar-prompt.schema.json PromptJobDigest"
        );
    }
    let (reader_session_fields, _) =
        parse_struct_fields(&core_prompt_src, "struct CachedBarSession");
    let schema_session_props = json_object_keys(&schema, "/$defs/PromptSessionDigest/properties");
    for field in &reader_session_fields {
        assert!(
            schema_session_props.contains(field),
            "CachedBarSession reads `{field}` which is absent from bar-prompt.schema.json PromptSessionDigest"
        );
    }
}
