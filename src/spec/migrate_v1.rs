//! In-memory v1 (`v0.4.x`) -> v2 (`v0.5.0+`) YAML AST upgrade helpers.
//!
//! Kept in a standalone submodule (independent of `spec::parse`) so both
//! `spec::effective` (historical `config_snapshot_yaml` readers) and external
//! callers (`lint --migrate`, `job::diff`, `job::bundle`, `insight`) can
//! normalize legacy v1 YAML documents without violating the `spec` DAG.

use anyhow::{Result, bail};
use serde_norway::{Mapping, Value};

use super::validation::{
    parse_duration_seconds, parse_healthcheck_argv, parse_http_probe, parse_nc_probe,
};

fn key(name: &str) -> Value {
    Value::String(name.to_string())
}

fn rename_key(map: &mut Mapping, from: &str, to: &str) -> bool {
    let from_key = key(from);
    let to_key = key(to);
    if !map.contains_key(&to_key)
        && let Some(val) = map.remove(&from_key)
    {
        map.insert(to_key, val);
        return true;
    }
    false
}

/// One segment along a YAML AST path from the document root to a mapping
/// containing a duration field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DurationPathSegment {
    /// Descend into a fixed mapping key (e.g. `"slurm"`, `"watchdog"`).
    Key(&'static str),
    /// Descend into every mapping value of the current mapping (e.g. `services.*`).
    EachMapValue,
    /// Descend into every element of the current sequence (e.g. `phases[*]`).
    EachSeqItem,
}

/// Optional sibling key-value guard required on the target mapping before a
/// v1 duration field is renamed (for example `readiness.seconds -> duration`
/// applies only when `readiness.type == "sleep"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DurationSiblingGuard {
    /// Sibling mapping key to inspect.
    pub(crate) key: &'static str,
    /// Required string value of the sibling key.
    pub(crate) value: &'static str,
}

/// Declarative v1 (`v0.4.x`) -> v2 (`v0.5.0+`) duration field rename entry.
///
/// Single source of truth consumed by:
/// - [`upgrade_v1_yaml_value`] (renaming legacy v1 keys in the YAML AST),
/// - `lint_fix::format_durations_in_migrated_ast` (formatting integer seconds
///   to `<n>h`/`<n>m`/`<n>s` in migrated v2 ASTs), and
/// - `lint_fix::try_surgical_v1_migration` (comment-preserving line-level key
///   renames).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct V1DurationRename {
    /// Path from the upgraded v2 document root to the mapping owning this field.
    pub(crate) parent_path: &'static [DurationPathSegment],
    /// Legacy v1 key name (without trailing `:`).
    pub(crate) v1_key: &'static str,
    /// Canonical v2 key name (without trailing `:`).
    pub(crate) v2_key: &'static str,
    /// Optional sibling key-value guard.
    pub(crate) guard: Option<DurationSiblingGuard>,
}

const SLEEP_READINESS_GUARD: DurationSiblingGuard = DurationSiblingGuard {
    key: "type",
    value: "sleep",
};

/// Canonical table of all v1 (`v0.4.x`) -> v2 (`v0.5.0+`) duration key renames.
pub(crate) const V1_DURATION_RENAMES: &[V1DurationRename] = {
    use DurationPathSegment::{EachMapValue as M, EachSeqItem as S, Key as K};
    &[
        V1DurationRename {
            parent_path: &[K("slurm")],
            v1_key: "teardown_grace_seconds",
            v2_key: "teardown_grace",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("signal")],
            v1_key: "at_seconds",
            v2_key: "at",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("metrics")],
            v1_key: "interval_seconds",
            v2_key: "interval",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("watchdog")],
            v1_key: "grace_period_seconds",
            v2_key: "grace_period",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("watchdog"), K("gpu")],
            v1_key: "window_seconds",
            v2_key: "window",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("watchdog"), K("cpu")],
            v1_key: "window_seconds",
            v2_key: "window",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("artifacts")],
            v1_key: "digest_timeout_seconds",
            v2_key: "digest_timeout",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("phases"), S],
            v1_key: "min_seconds",
            v2_key: "min",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("phases"), S],
            v1_key: "expect_seconds",
            v2_key: "expect",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("phases"), S],
            v1_key: "warn_after_seconds",
            v2_key: "warn_after",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("phases"), S, K("watchdog"), K("gpu")],
            v1_key: "window_seconds",
            v2_key: "window",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("slurm"), K("phases"), S, K("watchdog"), K("cpu")],
            v1_key: "window_seconds",
            v2_key: "window",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("services"), M, K("readiness")],
            v1_key: "seconds",
            v2_key: "duration",
            guard: Some(SLEEP_READINESS_GUARD),
        },
        V1DurationRename {
            parent_path: &[K("services"), M, K("readiness")],
            v1_key: "timeout_seconds",
            v2_key: "timeout",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("services"), M, K("assert")],
            v1_key: "max_duration_seconds",
            v2_key: "max_duration",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("services"), M, K("slurm"), K("failure_policy")],
            v1_key: "backoff_seconds",
            v2_key: "backoff",
            guard: None,
        },
        V1DurationRename {
            parent_path: &[K("services"), M, K("slurm"), K("failure_policy")],
            v1_key: "window_seconds",
            v2_key: "window",
            guard: None,
        },
    ]
};

/// Invokes `visit` on every YAML mapping reached by `path` from `value`.
pub(crate) fn visit_duration_mappings_mut(
    value: &mut Value,
    path: &[DurationPathSegment],
    visit: &mut impl FnMut(&mut Mapping),
) {
    let Some((first, rest)) = path.split_first() else {
        if let Some(map) = value.as_mapping_mut() {
            visit(map);
        }
        return;
    };
    match first {
        DurationPathSegment::Key(name) => {
            if let Some(child) = value.as_mapping_mut().and_then(|m| m.get_mut(key(name))) {
                visit_duration_mappings_mut(child, rest, visit);
            }
        }
        DurationPathSegment::EachMapValue => {
            if let Some(map) = value.as_mapping_mut() {
                for (_, child) in map.iter_mut() {
                    visit_duration_mappings_mut(child, rest, visit);
                }
            }
        }
        DurationPathSegment::EachSeqItem => {
            if let Some(seq) = value.as_sequence_mut() {
                for item in seq.iter_mut() {
                    visit_duration_mappings_mut(item, rest, visit);
                }
            }
        }
    }
}

fn apply_v1_duration_renames(doc: &mut Value) -> bool {
    let mut changed = false;
    for entry in V1_DURATION_RENAMES {
        visit_duration_mappings_mut(doc, entry.parent_path, &mut |map| {
            let guard_ok = entry.guard.is_none_or(|guard| {
                map.get(key(guard.key)).and_then(Value::as_str) == Some(guard.value)
            });
            if guard_ok && rename_key(map, entry.v1_key, entry.v2_key) {
                changed = true;
            }
        });
    }
    changed
}

/// Parses a persisted or publish-redacted `config_snapshot_yaml` string and
/// upgrades any v1 (`v0.4.x`) keys in place so downstream v2 readers work
/// transparently on historical tracked records and archived bundles.
///
/// # Errors
///
/// Returns an error when the YAML cannot be parsed or contains malformed v1
/// structures that cannot be converted.
pub fn parse_upgraded_snapshot_yaml(raw: &str) -> Result<Value> {
    let mut doc: Value = serde_norway::from_str(raw)?;
    let _ = upgrade_v1_yaml_value(&mut doc)?;
    Ok(doc)
}

/// Upgrades a v1 (`v0.4.x`) compose or effective-config YAML `Value` to the
/// canonical v2 (`v0.5.0+`) structure in place.
///
/// Returns `Ok(true)` if at least one v1 field or structure was upgraded.
/// Does not touch `$$` escaping inside regex patterns (persisted snapshots are
/// already post-interpolation). Raw authored files that need `$$` -> `$`
/// unescaping on v1-interpolated regex patterns should call
/// [`upgrade_v1_authoring_yaml_value`].
///
/// # Errors
///
/// Returns an error if a v1 `healthcheck` block cannot be translated cleanly
/// into `readiness`.
pub fn upgrade_v1_yaml_value(value: &mut Value) -> Result<bool> {
    upgrade_v1_yaml_value_inner(value, false)
}

/// Same as [`upgrade_v1_yaml_value`], plus unescapes `$$` -> `$` in v1 regex
/// `pattern` fields (`phases[*].enter/exit.pattern` and `extract[*].pattern`)
/// that v1 previously passed through submit-host interpolation.
///
/// # Errors
///
/// Returns an error if a v1 `healthcheck` block cannot be translated cleanly
/// into `readiness`.
pub fn upgrade_v1_authoring_yaml_value(value: &mut Value) -> Result<bool> {
    upgrade_v1_yaml_value_inner(value, true)
}

fn upgrade_v1_yaml_value_inner(value: &mut Value, unescape_regex: bool) -> Result<bool> {
    let Some(root) = value.as_mapping_mut() else {
        return Ok(false);
    };
    let mut changed = false;

    // 1. Top-level version: "1" / 1 -> remove (optional in v2, or "2").
    if let Some(ver) = root.get(key("version")) {
        let is_v1 = ver.as_str() == Some("1") || ver.as_u64() == Some(1);
        if is_v1 {
            root.remove(key("version"));
            changed = true;
        }
    }

    // 2. Top-level steps -> services.
    if rename_key(root, "steps", "services") {
        changed = true;
    }

    // 3. Top-level x-slurm -> slurm.
    if rename_key(root, "x-slurm", "slurm") {
        changed = true;
    }

    // 4. Top-level x-env -> modules, spack, slurm.env.
    if upgrade_x_env_in_mapping(root) {
        changed = true;
    }

    // 5. Upgrade top-level slurm mapping fields.
    if let Some(slurm) = root.get_mut(key("slurm")).and_then(Value::as_mapping_mut)
        && upgrade_top_slurm(slurm, unescape_regex)
    {
        changed = true;
    }

    // 6. Upgrade every service mapping.
    if let Some(services) = root
        .get_mut(key("services"))
        .and_then(Value::as_mapping_mut)
    {
        for (_, service_val) in services.iter_mut() {
            if let Some(service) = service_val.as_mapping_mut()
                && upgrade_service(service)?
            {
                changed = true;
            }
        }
    }

    // 7. Apply declarative v1 -> v2 duration key renames across the upgraded AST.
    if apply_v1_duration_renames(value) {
        changed = true;
    }

    Ok(changed)
}

fn upgrade_x_env_in_mapping(scope: &mut Mapping) -> bool {
    let Some(x_env_val) = scope.remove(key("x-env")) else {
        return false;
    };
    let Some(mut x_env) = x_env_val.as_mapping().cloned() else {
        return true;
    };

    if let Some(modules) = x_env.remove(key("modules"))
        && !scope.contains_key(key("modules"))
    {
        scope.insert(key("modules"), modules);
    }

    if let Some(spack) = x_env.remove(key("spack"))
        && !scope.contains_key(key("spack"))
    {
        let view = match spack {
            Value::String(s) => Some(Value::String(s)),
            Value::Mapping(mut m) => m.remove(key("view")),
            _ => None,
        };
        if let Some(view) = view {
            scope.insert(key("spack"), view);
        }
    }

    if let Some(Value::Mapping(env_map)) = x_env.remove(key("env"))
        && !env_map.is_empty()
    {
        let slurm_entry = scope
            .entry(key("slurm"))
            .or_insert_with(|| Value::Mapping(Mapping::new()));
        if let Some(slurm) = slurm_entry.as_mapping_mut() {
            let env_entry = slurm
                .entry(key("env"))
                .or_insert_with(|| Value::Mapping(Mapping::new()));
            if let Some(target_env) = env_entry.as_mapping_mut() {
                for (k, v) in env_map {
                    target_env.entry(k).or_insert(v);
                }
            }
        }
    }

    true
}

fn upgrade_top_slurm(slurm: &mut Mapping, unescape_regex: bool) -> bool {
    let mut changed = false;

    // after_job + dependency -> unified dependency mapping.
    let had_after_job = slurm.contains_key(key("after_job"));
    let legacy_dep_singleton = slurm
        .get(key("dependency"))
        .and_then(Value::as_str)
        .is_some_and(|s| s == "singleton");
    if had_after_job || legacy_dep_singleton {
        let mut unified = Mapping::new();
        if let Some(after_job) = slurm.remove(key("after_job")) {
            match after_job {
                Value::String(id) => {
                    unified.insert(key("id"), Value::String(id));
                    // v1 shorthand `after_job: "12345"` defaulted to `afterany`.
                    unified.insert(key("condition"), Value::String("afterany".into()));
                }
                Value::Number(n) => {
                    unified.insert(key("id"), Value::String(n.to_string()));
                    unified.insert(key("condition"), Value::String("afterany".into()));
                }
                Value::Mapping(mut m) => {
                    if let Some(id) = m.remove(key("id")) {
                        let normalized_id = match id {
                            Value::Number(n) => Value::String(n.to_string()),
                            other => other,
                        };
                        unified.insert(key("id"), normalized_id);
                    }
                    let cond = m
                        .remove(key("condition"))
                        .unwrap_or_else(|| Value::String("afterany".into()));
                    unified.insert(key("condition"), cond);
                }
                _ => {}
            }
            changed = true;
        }
        if legacy_dep_singleton {
            slurm.remove(key("dependency"));
            unified.insert(key("singleton"), Value::Bool(true));
            changed = true;
        }
        if !unified.is_empty() {
            slurm.insert(key("dependency"), Value::Mapping(unified));
        }
    }

    // notify.email -> notify.
    if let Some(notify_val) = slurm.get_mut(key("notify"))
        && let Some(notify_map) = notify_val.as_mapping_mut()
        && notify_map.contains_key(key("email"))
    {
        if let Some(email) = notify_map.remove(key("email")) {
            *notify_val = email;
        }
        changed = true;
    }

    // phases optional regex $$ unescaping.
    if unescape_regex
        && let Some(phases) = slurm
            .get_mut(key("phases"))
            .and_then(Value::as_sequence_mut)
    {
        for phase_val in phases {
            if let Some(phase) = phase_val.as_mapping_mut() {
                for slot in ["enter", "exit"] {
                    if let Some(trigger) = phase.get_mut(key(slot)).and_then(Value::as_mapping_mut)
                        && trigger.get(key("type")).and_then(Value::as_str) == Some("log")
                        && let Some(Value::String(pat)) = trigger.get_mut(key("pattern"))
                        && pat.contains("$$")
                    {
                        *pat = pat.replace("$$", "$");
                        changed = true;
                    }
                }
            }
        }
    }

    // extract[*].pattern optional regex $$ unescaping.
    if unescape_regex
        && let Some(rules) = slurm
            .get_mut(key("extract"))
            .and_then(Value::as_sequence_mut)
    {
        for rule_val in rules {
            if let Some(rule) = rule_val.as_mapping_mut()
                && let Some(Value::String(pat)) = rule.get_mut(key("pattern"))
                && pat.contains("$$")
            {
                *pat = pat.replace("$$", "$");
                changed = true;
            }
        }
    }

    changed
}

fn upgrade_service(service: &mut Mapping) -> Result<bool> {
    let mut changed = false;

    // x-slurm -> slurm.
    if rename_key(service, "x-slurm", "slurm") {
        changed = true;
    }

    // x-env -> modules, spack, slurm.env.
    if upgrade_x_env_in_mapping(service) {
        changed = true;
    }

    // x-runtime.prepare / x-enroot.prepare -> flat prepare.
    for legacy in ["x-runtime", "x-enroot"] {
        if let Some(container_cfg) = service.remove(key(legacy)) {
            if let Some(mut m) = container_cfg.as_mapping().cloned()
                && let Some(prepare) = m.remove(key("prepare"))
                && !service.contains_key(key("prepare"))
            {
                service.insert(key("prepare"), prepare);
            }
            changed = true;
        }
    }

    // healthcheck -> readiness.
    if let Some(hc_val) = service.remove(key("healthcheck")) {
        if !service.contains_key(key("readiness"))
            && let Some(readiness) = convert_v1_healthcheck(&hc_val)?
        {
            service.insert(key("readiness"), readiness);
        }
        changed = true;
    }

    // service slurm upgrades (mpi.launcher removal).
    if let Some(slurm) = service
        .get_mut(key("slurm"))
        .and_then(Value::as_mapping_mut)
        && let Some(mpi) = slurm.get_mut(key("mpi")).and_then(Value::as_mapping_mut)
        && mpi.remove(key("launcher")).is_some()
    {
        changed = true;
    }

    Ok(changed)
}

fn convert_v1_healthcheck(hc: &Value) -> Result<Option<Value>> {
    let Some(map) = hc.as_mapping() else {
        return Ok(None);
    };
    if map.get(key("disable")).and_then(Value::as_bool) == Some(true) {
        return Ok(None);
    }
    let timeout_seconds = match map.get(key("timeout")) {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => Some(parse_duration_seconds(s)?),
        Some(_) => bail!("healthcheck.timeout must be seconds or a duration string"),
    };
    let Some(test_val) = map.get(key("test")) else {
        bail!("healthcheck.test is required unless healthcheck.disable is true");
    };
    let argv = match test_val {
        Value::Sequence(items) => {
            let strings = items
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(ToString::to_string)
                        .ok_or_else(|| anyhow::anyhow!("healthcheck.test items must be strings"))
                })
                .collect::<Result<Vec<_>>>()?;
            parse_healthcheck_argv(&strings)?
        }
        Value::String(cmd) => cmd.split_whitespace().map(ToString::to_string).collect(),
        _ => bail!("healthcheck.test must be a string or list of strings"),
    };
    let mut out = Mapping::new();
    if let Some((host, port)) = parse_nc_probe(&argv)? {
        out.insert(key("type"), Value::String("tcp".into()));
        out.insert(key("host"), Value::String(host));
        out.insert(key("port"), Value::Number(port.into()));
    } else if let Some(url) = parse_http_probe(&argv) {
        out.insert(key("type"), Value::String("http".into()));
        out.insert(key("url"), Value::String(url));
        out.insert(key("status_code"), Value::Number(200_u16.into()));
    } else {
        bail!(
            "healthcheck.test must use a recognized nc, curl, or wget --spider probe; translate to explicit readiness"
        );
    }
    if let Some(secs) = timeout_seconds {
        out.insert(key("timeout"), Value::Number(secs.into()));
    }
    Ok(Some(Value::Mapping(out)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_rename_table_upgrades_sleep_readiness_only_with_matching_guard() {
        for entry in V1_DURATION_RENAMES {
            assert!(!entry.parent_path.is_empty());
            assert!(!entry.v1_key.is_empty());
            assert!(!entry.v2_key.is_empty());
            assert_ne!(entry.v1_key, entry.v2_key);
        }

        let mut sleep_doc: Value = serde_norway::from_str(
            "services:\n  app:\n    readiness:\n      type: sleep\n      seconds: 12\n",
        )
        .expect("parse sleep");
        assert!(upgrade_v1_yaml_value(&mut sleep_doc).expect("upgrade sleep"));
        assert_eq!(
            sleep_doc["services"]["app"]["readiness"]["duration"].as_u64(),
            Some(12)
        );
        assert!(
            sleep_doc["services"]["app"]["readiness"]
                .get("seconds")
                .is_none()
        );

        let mut tcp_doc: Value = serde_norway::from_str(
            "services:\n  app:\n    readiness:\n      type: tcp\n      port: 80\n      seconds: 12\n",
        )
        .expect("parse tcp");
        assert!(!upgrade_v1_yaml_value(&mut tcp_doc).expect("upgrade tcp"));
        assert_eq!(
            tcp_doc["services"]["app"]["readiness"]["seconds"].as_u64(),
            Some(12)
        );
    }
}
