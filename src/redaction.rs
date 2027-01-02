//! Centralized redaction of sensitive interpolation and environment values.
//!
//! A value is treated as sensitive if it was resolved through the top-level
//! `secrets:` block ([`ValueSource::Secret`]) — structural, name-independent
//! redaction — or if its name matches a conservative sensitive-name heuristic.
//! Keeping this in one place ensures `config`, `context`, and inspect output
//! all agree on what is hidden.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::OnceLock;

use hpc_compose::context::ValueSource;
use hpc_compose::planner::ExecutionSpec;
use hpc_compose::runtime_plan::RuntimePlan;
use regex::Regex;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Placeholder substituted for every redacted secret value. Shared so code
/// that *detects* redacted output (e.g. the spec-diff redaction note) cannot
/// drift from the substitution itself.
pub(crate) const REDACTED_PLACEHOLDER: &str = "<redacted>";

/// Returns `true` when *name* matches the sensitive-name heuristic.
#[must_use]
pub(crate) fn is_sensitive_name(name: &str) -> bool {
    crate::domain::is_sensitive_name(name)
}

/// Shortest value of a credential-named variable that is also hidden *by
/// value* wherever it appears (bundle export). Such variables come from
/// settings, profiles and the whole process environment, where names match
/// the heuristic without holding credentials: a login node's
/// `XDG_SESSION_ID=3`, `XDG_SESSION_TYPE=tty` or `XDG_SESSION_CLASS=user`
/// would otherwise blank every `"3"`, `"tty"` or `"user"` in an exported
/// spec. Values declared through `secrets:` are hidden by value at any length,
/// and a credential-named key is always hidden by name.
pub(crate) const MIN_NAME_MATCHED_SECRET_VALUE_LEN: usize = 8;

/// The values of credential-named variables in `vars` that are long enough to
/// be credentials (see [`MIN_NAME_MATCHED_SECRET_VALUE_LEN`]), for
/// value-based redaction. Also registers each value's trimmed form and every
/// trimmed line of multiline secrets (such as PEM private keys) meeting the
/// minimum length threshold.
#[must_use]
pub(crate) fn name_matched_secret_values<'a>(
    vars: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> BTreeSet<String> {
    let mut values = BTreeSet::new();
    for (name, value) in vars {
        if !is_sensitive_name(name) {
            continue;
        }
        let trimmed = value.trim();
        if trimmed.chars().count() < MIN_NAME_MATCHED_SECRET_VALUE_LEN {
            continue;
        }
        values.insert(value.clone());
        if trimmed != value.as_str() {
            values.insert(trimmed.to_string());
        }
        if value.contains('\n') || value.contains('\r') {
            for line in value.lines() {
                let line_trimmed = line.trim();
                if line_trimmed.chars().count() >= MIN_NAME_MATCHED_SECRET_VALUE_LEN {
                    values.insert(line_trimmed.to_string());
                }
            }
        }
    }
    values
}

/// Include credentials interpolated from the environment under an ordinary
/// key when persisting diagnostics or preparing data for publication.
pub(crate) fn diagnostic_secret_values(
    context: &crate::context::ResolvedContext,
) -> BTreeSet<String> {
    let mut values = context.secret_values();
    values.extend(name_matched_secret_values(&context.interpolation_vars));
    values
}

/// Returns `true` when a value with *name* and optional *source* must be
/// redacted. A [`ValueSource::Secret`] is always sensitive regardless of name.
#[must_use]
pub(crate) fn is_sensitive(name: &str, source: Option<ValueSource>) -> bool {
    match source {
        Some(ValueSource::Secret) => true,
        _ => is_sensitive_name(name),
    }
}

/// Returns the redacted value for a single env entry unless values are shown.
#[must_use]
pub(crate) fn redact_value(
    name: &str,
    value: &str,
    source: Option<ValueSource>,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> String {
    if show_values {
        return value.to_string();
    }
    if is_sensitive(name, source) {
        REDACTED_PLACEHOLDER.to_string()
    } else {
        redact_secret_value(value, secret_values)
    }
}

/// Redacts sensitive values in a service `environment` map. A value is
/// redacted when its key matches the sensitive-name heuristic, or when the
/// value equals or embeds a known resolved secret value (so
/// `TOKEN: ${hf_token}` and `DATABASE_URL: postgres://u:${db_pass}@db/prod`
/// are hidden even when the key is benign).
#[must_use]
pub(crate) fn redact_env_map(
    map: &BTreeMap<String, String>,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> BTreeMap<String, String> {
    map.iter()
        .map(|(key, value)| {
            (
                key.clone(),
                redact_value(key, value, None, secret_values, show_values),
            )
        })
        .collect()
}

/// Redacts secret values from the runtime-plan strings that text renderers may
/// print directly, such as resolved argv, environment values, mounts, and
/// prepare commands.
#[must_use]
pub(crate) fn redacted_runtime_plan(
    plan: &RuntimePlan,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> RuntimePlan {
    if show_values {
        return plan.clone();
    }
    let mut plan = plan.clone();
    for service in &mut plan.ordered_services {
        service.execution = redact_execution(&service.execution, secret_values);
        service.environment = service
            .environment
            .iter()
            .map(|(key, value)| {
                (
                    key.clone(),
                    redact_value(key, value, None, secret_values, false),
                )
            })
            .collect();
        service.volumes = service
            .volumes
            .iter()
            .map(|value| redact_freeform_string(value, secret_values, false))
            .collect();
        service.working_dir = service
            .working_dir
            .as_deref()
            .map(|value| redact_freeform_string(value, secret_values, false));
        if let Some(prepare) = &mut service.prepare {
            prepare.commands = prepare
                .commands
                .iter()
                .map(|value| redact_freeform_string(value, secret_values, false))
                .collect();
            prepare.mounts = prepare
                .mounts
                .iter()
                .map(|value| redact_freeform_string(value, secret_values, false))
                .collect();
            prepare.env = prepare
                .env
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        redact_value(key, value, None, secret_values, false),
                    )
                })
                .collect();
        }
    }
    plan
}

fn redact_execution(execution: &ExecutionSpec, secret_values: &BTreeSet<String>) -> ExecutionSpec {
    match execution {
        ExecutionSpec::ImageDefault => ExecutionSpec::ImageDefault,
        ExecutionSpec::Shell(value) => {
            ExecutionSpec::Shell(redact_freeform_string(value, secret_values, false))
        }
        ExecutionSpec::Exec(argv) => ExecutionSpec::Exec(
            argv.iter()
                .map(|value| redact_freeform_string(value, secret_values, false))
                .collect(),
        ),
    }
}

/// Redacts known secret substrings from a free-form string unless values are
/// explicitly shown.
#[must_use]
pub(crate) fn redact_freeform_string(
    value: &str,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> String {
    if show_values {
        value.to_string()
    } else {
        redact_secret_value(value, secret_values)
    }
}

/// Serializes a value to JSON and redacts sensitive strings anywhere in that
/// diagnostic surface.
pub(crate) fn redacted_json_value<T>(
    value: &T,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> serde_json::Result<serde_json::Value>
where
    T: Serialize,
{
    let mut value = serde_json::to_value(value)?;
    redact_json_value(&mut value, secret_values, show_values);
    Ok(value)
}

/// Serializes a value to YAML and redacts sensitive strings anywhere in that
/// diagnostic surface.
pub(crate) fn redacted_yaml_value<T>(
    value: &T,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> serde_norway::Result<serde_norway::Value>
where
    T: Serialize,
{
    let mut value = serde_norway::to_value(value)?;
    redact_yaml_value(&mut value, secret_values, show_values);
    Ok(value)
}

/// Redacts sensitive strings in a JSON value in place.
pub(crate) fn redact_json_value(
    value: &mut serde_json::Value,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) {
    if show_values {
        return;
    }
    redact_json_value_inner(value, secret_values, None, false);
}

/// Redacts sensitive strings in a YAML value in place.
pub(crate) fn redact_yaml_value(
    value: &mut serde_norway::Value,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) {
    if show_values {
        return;
    }
    redact_yaml_value_inner(value, secret_values, None, false);
}

fn redact_json_value_inner(
    value: &mut serde_json::Value,
    secret_values: &BTreeSet<String>,
    parent_key: Option<&str>,
    parent_sensitive: bool,
) {
    let sensitive = parent_sensitive || parent_key.is_some_and(is_sensitive_name);
    match value {
        serde_json::Value::String(current) => {
            *current = if sensitive {
                REDACTED_PLACEHOLDER.to_string()
            } else {
                redact_secret_value(current, secret_values)
            };
        }
        serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            if sensitive {
                *value = serde_json::Value::String(REDACTED_PLACEHOLDER.to_string());
            }
        }
        serde_json::Value::Array(items) => {
            redact_json_env_pairs(items, parent_key, secret_values);
            for item in items {
                redact_json_value_inner(item, secret_values, None, sensitive);
            }
        }
        serde_json::Value::Object(entries) => {
            for (key, child) in entries {
                redact_json_value_inner(child, secret_values, Some(key), false);
            }
        }
        serde_json::Value::Null => {}
    }
}

fn redact_json_env_pairs(
    items: &mut [serde_json::Value],
    parent_key: Option<&str>,
    secret_values: &BTreeSet<String>,
) {
    if !matches!(parent_key, Some("environment" | "env")) {
        return;
    }
    for item in items {
        let serde_json::Value::Array(pair) = item else {
            continue;
        };
        let Some(env_key) = pair.first().and_then(serde_json::Value::as_str) else {
            continue;
        };
        let env_key = env_key.to_string();
        if let Some(env_value) = pair.get_mut(1) {
            match env_value {
                serde_json::Value::String(current) => {
                    *current = redact_string_for_key(Some(&env_key), current, secret_values);
                }
                serde_json::Value::Bool(_) | serde_json::Value::Number(_)
                    if is_sensitive_name(&env_key) =>
                {
                    *env_value = serde_json::Value::String(REDACTED_PLACEHOLDER.to_string());
                }
                _ => {}
            }
        }
    }
}

fn redact_yaml_value_inner(
    value: &mut serde_norway::Value,
    secret_values: &BTreeSet<String>,
    parent_key: Option<&str>,
    parent_sensitive: bool,
) {
    let sensitive = parent_sensitive || parent_key.is_some_and(is_sensitive_name);
    match value {
        serde_norway::Value::String(current) => {
            *current = if sensitive {
                REDACTED_PLACEHOLDER.to_string()
            } else {
                redact_secret_value(current, secret_values)
            };
        }
        serde_norway::Value::Bool(_) | serde_norway::Value::Number(_) => {
            if sensitive {
                *value = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string());
            }
        }
        serde_norway::Value::Sequence(items) => {
            redact_yaml_env_pairs(items, parent_key, secret_values);
            for item in items {
                redact_yaml_value_inner(item, secret_values, None, sensitive);
            }
        }
        serde_norway::Value::Mapping(entries) => {
            for (key, child) in entries {
                redact_yaml_value_inner(child, secret_values, key.as_str(), false);
            }
        }
        serde_norway::Value::Tagged(tagged) => {
            redact_yaml_value_inner(
                &mut tagged.value,
                secret_values,
                parent_key,
                parent_sensitive,
            );
        }
        serde_norway::Value::Null => {}
    }
}

fn redact_yaml_env_pairs(
    items: &mut [serde_norway::Value],
    parent_key: Option<&str>,
    secret_values: &BTreeSet<String>,
) {
    if !matches!(parent_key, Some("environment" | "env")) {
        return;
    }
    for item in items {
        let serde_norway::Value::Sequence(pair) = item else {
            continue;
        };
        let Some(env_key) = pair.first().and_then(serde_norway::Value::as_str) else {
            continue;
        };
        let env_key = env_key.to_string();
        if let Some(env_value) = pair.get_mut(1) {
            match env_value {
                serde_norway::Value::String(current) => {
                    *current = redact_string_for_key(Some(&env_key), current, secret_values);
                }
                serde_norway::Value::Bool(_) | serde_norway::Value::Number(_)
                    if is_sensitive_name(&env_key) =>
                {
                    *env_value = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string());
                }
                _ => {}
            }
        }
    }
}

fn redact_string_for_key(
    key: Option<&str>,
    value: &str,
    secret_values: &BTreeSet<String>,
) -> String {
    if key.is_some_and(is_sensitive_name) {
        REDACTED_PLACEHOLDER.to_string()
    } else {
        redact_secret_value(value, secret_values)
    }
}

fn redact_secret_value(value: &str, secret_values: &BTreeSet<String>) -> String {
    if secret_values.contains(value) {
        REDACTED_PLACEHOLDER.to_string()
    } else {
        redact_secret_substrings(value, secret_values)
    }
}

/// Minimum length for a secret *value* to be scrubbed as a free-form substring.
/// Very short values (e.g. `1`, `dev`, a single path segment) are not
/// meaningfully secret and a blind `String::replace` of them over-redacts
/// unrelated diagnostic text. Name-matched sensitive keys are still fully
/// redacted regardless of length (that path does not call this function).
const MIN_SUBSTRING_REDACTION_LEN: usize = 4;

fn replace_secret_substrings_with_sorted<S: AsRef<str>>(
    text: &str,
    secrets: &[S],
) -> Option<(String, usize)> {
    if secrets.is_empty() || !secrets.iter().any(|secret| text.contains(secret.as_ref())) {
        return None;
    }

    // Never re-redact an existing redaction placeholder even when a declared
    // secret happens to be `"redacted"` or another substring of it.
    let mut protected: Vec<(usize, usize)> = Vec::new();
    let mut scan = 0usize;
    while let Some(rel) = text[scan..].find('<') {
        let pos = scan + rel;
        let rest = &text[pos..];
        if rest.starts_with(REDACTED_PLACEHOLDER) {
            let end = pos + REDACTED_PLACEHOLDER.len();
            protected.push((pos, end));
            scan = end;
        } else if rest.starts_with("<redacted-path>") {
            let end = pos + "<redacted-path>".len();
            protected.push((pos, end));
            scan = end;
        } else {
            scan = pos + 1;
        }
    }

    // Collect every match range across all secrets so overlapping secrets
    // (e.g. `abcdef` and `cdefgh12345` in `abcdefgh12345`) merge and leave no
    // unredacted tail.
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    for secret in secrets {
        let secret = secret.as_ref();
        if secret.is_empty() {
            continue;
        }
        let mut search = 0usize;
        while let Some(rel) = text[search..].find(secret) {
            let start = search + rel;
            let end = start + secret.len();
            let overlaps_protected = protected.iter().any(|&(ps, pe)| start < pe && end > ps);
            if !overlaps_protected {
                ranges.push((start, end));
            }
            let step = text[start..].chars().next().map_or(1, char::len_utf8);
            search = start + step;
        }
    }

    if ranges.is_empty() {
        return None;
    }
    ranges.sort_unstable();

    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        if let Some(last) = merged.last_mut()
            && start < last.1
        {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }

    let mut out = String::with_capacity(text.len());
    let mut cursor = 0usize;
    for &(start, end) in &merged {
        out.push_str(&text[cursor..start]);
        out.push_str(REDACTED_PLACEHOLDER);
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    Some((out, merged.len()))
}

fn replace_secret_substrings_single_pass(
    text: &str,
    secret_values: &BTreeSet<String>,
) -> (String, usize) {
    let mut secrets: Vec<&str> = secret_values
        .iter()
        .map(String::as_str)
        .filter(|secret| {
            secret.len() >= MIN_SUBSTRING_REDACTION_LEN && *secret != REDACTED_PLACEHOLDER
        })
        .collect();
    if secrets.is_empty() {
        return (text.to_string(), 0);
    }
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    replace_secret_substrings_with_sorted(text, &secrets).unwrap_or_else(|| (text.to_string(), 0))
}

fn redact_secret_substrings(value: &str, secret_values: &BTreeSet<String>) -> String {
    replace_secret_substrings_single_pass(value, secret_values).0
}

/// Identifier category for deterministic pseudonymization inside publish-safe
/// run bundles (`RW-11`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RedactKind {
    User,
    Account,
    Partition,
    Qos,
    Reservation,
    ClusterProfile,
    StagedInput,
}

impl RedactKind {
    fn key(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Account => "account",
            Self::Partition => "partition",
            Self::Qos => "qos",
            Self::Reservation => "reservation",
            Self::ClusterProfile => "cluster_profile",
            Self::StagedInput => "input",
        }
    }
}

/// Aggregate redaction counts recorded in `redaction-report.json`. Never stores
/// original hostnames, secrets, accounts, or a reverse lookup map.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RedactionSummary {
    /// Number of distinct hostnames mapped to `node-NN` pseudonyms.
    pub hostnames_pseudonymized: usize,
    /// Number of distinct GPU / MIG UUIDs mapped to `gpu-NN` / `mig-NN` pseudonyms.
    pub gpu_uuids_pseudonymized: usize,
    /// Distinct pseudonymized identifier counts keyed by category (`user`, `account`, `partition`, `qos`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub identifiers_pseudonymized: BTreeMap<String, usize>,
    /// Number of host paths rewritten or scrubbed.
    pub paths_scrubbed: usize,
    /// Number of known secret values replaced.
    pub secret_values_scrubbed: usize,
    /// Number of credential/token pattern hits replaced.
    pub credential_patterns_scrubbed: usize,
    /// Sorted list of redaction rule identifiers applied during export.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules_applied: Vec<String>,
}

/// Pure, deterministic redactor and pseudonymizer shared across all jobs in a
/// single `jobs export` invocation so multi-run comparisons (`diff --jobs`)
/// preserve node and GPU identity without leaking cluster-identifying values.
///
/// Two invariants keep the mapping one-to-one even when the input already
/// contains alias-shaped names (a site whose hosts are called `node-01`, or a
/// sealed bundle exported again through `--archive-root`):
///
/// - an alias never equals a raw name of any kind that was reserved with
///   [`Self::reserve_raw_name`] or registered earlier, and never repeats;
/// - the free-text scrub ([`Self::scrub_text`]) only rewrites raw input. Callers
///   must not pass already-aliased fields through it, and the values that its
///   own `#SBATCH` rules replace are never rewritten a second time.
#[derive(Debug, Default)]
pub(crate) struct PublishRedactor {
    hostnames: BTreeMap<String, String>,
    host_counter: usize,
    gpu_uuids: BTreeMap<String, String>,
    mig_counter: usize,
    gpu_counter: usize,
    identifiers: BTreeMap<(RedactKind, String), String>,
    identifier_counters: BTreeMap<RedactKind, usize>,
    /// Every raw hostname, GPU UUID and site identifier seen or reserved.
    raw_names: BTreeSet<String>,
    /// Every alias handed out, across all categories.
    aliases: BTreeSet<String>,
    sensitive_path_roots: BTreeSet<String>,
    /// Pre-sorted path roots (longest-first), rebuilt lazily when `path_roots_dirty`.
    sorted_path_roots: Vec<String>,
    path_roots_dirty: bool,
    /// Pre-sorted exact token replacements (longest-first), rebuilt lazily when
    /// `exact_replacements_dirty`.
    sorted_exact_replacements: Vec<(String, String, &'static str)>,
    exact_replacements_dirty: bool,
    has_numeric_or_ts_exact_replacement: bool,
    /// Pre-sorted known secret substrings cached for the last `known_secrets` set.
    cached_secrets_source: BTreeSet<String>,
    cached_substring_secrets: Vec<String>,
    cached_secrets_has_numeric_or_ts: bool,
    cached_secrets_initialized: bool,
    paths_scrubbed: usize,
    secret_values_scrubbed: usize,
    credential_patterns_scrubbed: usize,
    rules_applied: BTreeSet<&'static str>,
}

impl PublishRedactor {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Registers an exact host path root (such as `submit_dir`, `cache_dir`,
    /// `runtime_root`, or `$HOME`) so occurrences under site-specific mount
    /// prefixes (`/lustre/...`, `/gpfs/...`, `/hkfs/...`, `/work/...`) are
    /// scrubbed before fallback pattern matching.
    pub(crate) fn register_sensitive_path_root(&mut self, path: &Path) {
        if !path.is_absolute() {
            return;
        }
        let raw = path.to_string_lossy();
        let trimmed = raw.trim_end_matches('/');
        if trimmed.len() < 4 {
            return;
        }
        if matches!(
            trimmed,
            "/tmp"
                | "/var"
                | "/var/tmp"
                | "/usr"
                | "/opt"
                | "/etc"
                | "/bin"
                | "/sbin"
                | "/lib"
                | "/lib64"
                | "/dev"
                | "/proc"
                | "/sys"
                | "/home"
                | "/Users"
                | "/scratch"
                | "/work"
                | "/lustre"
                | "/gpfs"
                | "/project"
                | "/projects"
        ) {
            return;
        }
        if self.sensitive_path_roots.insert(trimmed.to_string()) {
            self.path_roots_dirty = true;
        }
    }

    /// Reserves a raw hostname, GPU UUID or site identifier present in the
    /// export input so no alias handed out later can equal it. Reserving
    /// assigns no alias and changes no counts.
    pub(crate) fn reserve_raw_name(&mut self, raw: &str) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            self.raw_names.insert(trimmed.to_string());
        }
    }

    /// Reserves every host of a Slurm hostlist expression (see
    /// [`Self::reserve_raw_name`]).
    pub(crate) fn reserve_raw_nodelist(&mut self, raw: &str) {
        let hosts = expand_slurm_hostlist(raw.trim());
        if hosts.is_empty() {
            self.reserve_raw_name(raw);
        }
        for host in hosts {
            self.reserve_raw_name(&host);
        }
    }

    /// Whether `candidate` may become a new alias: it is neither a raw name
    /// in the input nor an alias already handed out.
    fn alias_is_free(&self, candidate: &str) -> bool {
        !self.raw_names.contains(candidate) && !self.aliases.contains(candidate)
    }

    /// Deterministically maps a hostname to `node-01`, `node-02`, ... without
    /// ever mapping two distinct raw hostnames to the same pseudonym.
    pub(crate) fn pseudonymize_hostname(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return String::new();
        }
        if let Some(existing) = self.hostnames.get(trimmed) {
            return existing.clone();
        }
        self.raw_names.insert(trimmed.to_string());
        let pseudonym = loop {
            self.host_counter += 1;
            let candidate = format!("node-{:02}", self.host_counter);
            if self.alias_is_free(&candidate) {
                break candidate;
            }
        };
        self.aliases.insert(pseudonym.clone());
        self.hostnames
            .insert(trimmed.to_string(), pseudonym.clone());
        self.exact_replacements_dirty = true;
        self.rules_applied.insert("hostname_pseudonymization");
        pseudonym
    }

    /// Expands a Slurm hostlist expression (e.g. `hkn[0101-0102,0105]` or
    /// `gpu01,gpu02`) and maps each host through [`Self::pseudonymize_hostname`].
    pub(crate) fn pseudonymize_nodelist(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return String::new();
        }
        let hosts = expand_slurm_hostlist(trimmed);
        if hosts.is_empty() {
            return self.pseudonymize_hostname(trimmed);
        }
        hosts
            .into_iter()
            .map(|h| self.pseudonymize_hostname(&h))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Deterministically maps a GPU or MIG UUID to `gpu-01` or `mig-01`,
    /// preserving joins between `gpu.jsonl` and parent/child MIG rows without
    /// colliding distinct raw IDs.
    pub(crate) fn pseudonymize_gpu_uuid(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return String::new();
        }
        if let Some(existing) = self.gpu_uuids.get(trimmed) {
            return existing.clone();
        }
        let is_mig = trimmed.to_ascii_lowercase().starts_with("mig-");
        self.raw_names.insert(trimmed.to_string());
        let pseudonym = loop {
            let candidate = if is_mig {
                self.mig_counter += 1;
                format!("mig-{:02}", self.mig_counter)
            } else {
                self.gpu_counter += 1;
                format!("gpu-{:02}", self.gpu_counter)
            };
            if self.alias_is_free(&candidate) {
                break candidate;
            }
        };
        self.aliases.insert(pseudonym.clone());
        self.gpu_uuids
            .insert(trimmed.to_string(), pseudonym.clone());
        self.exact_replacements_dirty = true;
        self.rules_applied.insert("gpu_uuid_pseudonymization");
        pseudonym
    }

    /// Deterministically maps a site identifier (`user`, `account`, `partition`, `qos`,
    /// `reservation`, `cluster_profile`).
    pub(crate) fn pseudonymize_identifier(&mut self, kind: RedactKind, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return String::new();
        }
        let key = (kind, trimmed.to_string());
        if let Some(existing) = self.identifiers.get(&key) {
            return existing.clone();
        }
        self.raw_names.insert(trimmed.to_string());
        let mut counter = self.identifier_counters.get(&kind).copied().unwrap_or(0);
        let pseudonym = loop {
            counter += 1;
            let candidate = format!("{}-{:02}", kind.key(), counter);
            if self.alias_is_free(&candidate) {
                break candidate;
            }
        };
        self.identifier_counters.insert(kind, counter);
        self.aliases.insert(pseudonym.clone());
        self.identifiers.insert(key, pseudonym.clone());
        self.exact_replacements_dirty = true;
        self.rules_applied
            .insert("site_identifier_pseudonymization");
        pseudonym
    }

    /// Records a host path scrub whenever `raw` differs from `replacement`.
    pub(crate) fn scrub_path_value(&mut self, raw: &str, replacement: &str) -> String {
        if raw.trim() != replacement {
            self.paths_scrubbed += 1;
            self.rules_applied.insert("host_path_scrubbing");
        }
        replacement.to_string()
    }

    fn ensure_sorted_path_roots(&mut self) {
        if !self.path_roots_dirty {
            return;
        }
        self.sorted_path_roots = self.sensitive_path_roots.iter().cloned().collect();
        self.sorted_path_roots
            .sort_by_key(|p| std::cmp::Reverse(p.len()));
        self.path_roots_dirty = false;
    }

    fn ensure_sorted_exact_replacements(&mut self) {
        if !self.exact_replacements_dirty {
            return;
        }
        self.sorted_exact_replacements.clear();
        for (raw, pseudo) in &self.gpu_uuids {
            if raw.len() >= MIN_SUBSTRING_REDACTION_LEN && raw != pseudo {
                self.sorted_exact_replacements.push((
                    raw.clone(),
                    pseudo.clone(),
                    "gpu_uuid_pseudonymization",
                ));
            }
        }
        for (raw, pseudo) in &self.hostnames {
            if raw.len() >= MIN_SUBSTRING_REDACTION_LEN && raw != pseudo {
                self.sorted_exact_replacements.push((
                    raw.clone(),
                    pseudo.clone(),
                    "hostname_pseudonymization",
                ));
            }
        }
        for ((_, raw), pseudo) in &self.identifiers {
            if raw.len() >= MIN_SUBSTRING_REDACTION_LEN && raw != pseudo {
                self.sorted_exact_replacements.push((
                    raw.clone(),
                    pseudo.clone(),
                    "site_identifier_pseudonymization",
                ));
            }
        }
        self.sorted_exact_replacements
            .sort_by_key(|(raw, _, _)| std::cmp::Reverse(raw.len()));
        self.has_numeric_or_ts_exact_replacement = self
            .sorted_exact_replacements
            .iter()
            .any(|(raw, _, _)| could_overlap_numeric_or_timestamp(raw));
        self.exact_replacements_dirty = false;
    }

    fn ensure_cached_secrets(&mut self, known_secrets: &BTreeSet<String>) {
        if known_secrets.is_empty() {
            return;
        }
        if self.cached_secrets_initialized && self.cached_secrets_source == *known_secrets {
            return;
        }
        self.cached_secrets_source = known_secrets.clone();
        self.cached_substring_secrets = known_secrets
            .iter()
            .filter(|secret| {
                secret.len() >= MIN_SUBSTRING_REDACTION_LEN
                    && secret.as_str() != REDACTED_PLACEHOLDER
            })
            .cloned()
            .collect();
        self.cached_substring_secrets
            .sort_by_key(|secret| std::cmp::Reverse(secret.len()));
        self.cached_secrets_has_numeric_or_ts = self
            .cached_substring_secrets
            .iter()
            .any(|secret| could_overlap_numeric_or_timestamp(secret));
        self.cached_secrets_initialized = true;
    }

    /// Scrubs known secret values, credential patterns, `#SBATCH` site
    /// directives, absolute user/cluster path prefixes, and already-registered
    /// raw hostnames / GPU UUIDs / accounts from free-form text.
    pub(crate) fn scrub_text(
        &mut self,
        text: &str,
        known_secrets: &BTreeSet<String>,
    ) -> (String, usize) {
        if text.is_empty() {
            return (String::new(), 0);
        }

        // 1a. Exact whole-string match against known secrets (catches 1..3 char
        //     declared `secrets:` values on exact values and argv tokens).
        if !known_secrets.is_empty() && text != REDACTED_PLACEHOLDER && known_secrets.contains(text)
        {
            self.secret_values_scrubbed += 1;
            self.rules_applied.insert("known_secret_scrubbing");
            return (REDACTED_PLACEHOLDER.to_string(), 1);
        }

        self.ensure_cached_secrets(known_secrets);
        self.ensure_sorted_exact_replacements();

        // Fast path: plain numeric values and RFC 3339 timestamps cannot match
        // `#SBATCH`, credential patterns, inline env assignments, or filesystem
        // paths. Skip regex passes unless a known secret or registered raw token
        // could overlap their character alphabet.
        let secrets_may_overlap_num_ts =
            !known_secrets.is_empty() && self.cached_secrets_has_numeric_or_ts;
        if !secrets_may_overlap_num_ts
            && !self.has_numeric_or_ts_exact_replacement
            && (is_plain_numeric(text) || is_rfc3339_timestamp(text))
        {
            return (text.to_string(), 0);
        }

        let mut out = std::borrow::Cow::Borrowed(text);
        let mut changes = 0usize;

        // 1b. Known secret substrings (single-pass longest-first, never
        //     re-redacting existing `<redacted>` placeholders).
        if !known_secrets.is_empty()
            && let Some((replaced, secret_hits)) =
                replace_secret_substrings_with_sorted(&out, &self.cached_substring_secrets)
        {
            out = std::borrow::Cow::Owned(replaced);
            self.secret_values_scrubbed += secret_hits;
            self.rules_applied.insert("known_secret_scrubbing");
            changes += secret_hits;
        }

        // 2. #SBATCH site directives (account, partition, qos, reservation, mail-user,
        //    chdir, output, error, nodelist, exclude, constraint).
        let has_sbatch = out.contains("#SBATCH");
        if has_sbatch {
            let sbatch_rules = sbatch_directive_regexes();
            for (action, re) in sbatch_rules {
                let mut local_hits = 0usize;
                let replaced = re.replace_all(&out, |caps: &regex::Captures<'_>| {
                    local_hits += 1;
                    let prefix = caps.get(1).map_or("", |m| m.as_str());
                    let val = caps.get(2).map_or("", |m| m.as_str());
                    let replacement = match action {
                        SbatchDirectiveAction::Pseudonymize(kind) => {
                            self.pseudonymize_identifier(*kind, val)
                        }
                        SbatchDirectiveAction::Nodelist => self.pseudonymize_nodelist(val),
                        SbatchDirectiveAction::RedactPath => {
                            self.paths_scrubbed += 1;
                            self.rules_applied.insert("host_path_scrubbing");
                            "<redacted-path>".to_string()
                        }
                        SbatchDirectiveAction::RedactValue(rule_name) => {
                            self.credential_patterns_scrubbed += 1;
                            self.rules_applied.insert(rule_name);
                            REDACTED_PLACEHOLDER.to_string()
                        }
                    };
                    format!("{prefix}{replacement}")
                });
                if local_hits > 0 {
                    out = std::borrow::Cow::Owned(replaced.into_owned());
                    changes += local_hits;
                }
            }
        }

        // 3. Credential and token patterns (including CLI flags like `--ServerApp.token <hex>`).
        if out.len() >= 8 {
            for rule in credential_regexes() {
                if !credential_rule_might_match(rule.trigger, &out) {
                    continue;
                }
                let count = rule.regex.find_iter(&out).count();
                if count > 0 {
                    out = std::borrow::Cow::Owned(
                        rule.regex.replace_all(&out, rule.replacement).into_owned(),
                    );
                    self.credential_patterns_scrubbed += count;
                    self.rules_applied.insert(rule.name);
                    changes += count;
                }
            }
        }

        // 4. Sensitive inline env assignments (single-quoted, double-quoted, and unquoted
        //    KEY=VALUE entries matching all `domain::SENSITIVE_NAME_NEEDLES`, case-insensitively).
        if out.contains('=') {
            for (re, replacement) in sensitive_env_assignment_regexes() {
                let env_hits = re.find_iter(&out).count();
                if env_hits > 0 {
                    out = std::borrow::Cow::Owned(re.replace_all(&out, *replacement).into_owned());
                    self.credential_patterns_scrubbed += env_hits;
                    self.rules_applied
                        .insert("sensitive_env_assignment_scrubbing");
                    changes += env_hits;
                }
            }
        }

        // 5a. Known exact absolute path roots registered from submission metadata / $HOME.
        // 5b. Fallback anchored absolute user home / cluster scratch path prefixes.
        if out.contains('/') {
            if !self.sensitive_path_roots.is_empty() {
                self.ensure_sorted_path_roots();
                for root_idx in 0..self.sorted_path_roots.len() {
                    let root = &self.sorted_path_roots[root_idx];
                    if !out.contains(root.as_str()) {
                        continue;
                    }
                    let (replaced, count) = replace_path_prefix(&out, root, "<redacted-path>");
                    if count > 0 {
                        out = std::borrow::Cow::Owned(replaced);
                        self.paths_scrubbed += count;
                        self.rules_applied.insert("host_path_scrubbing");
                        changes += count;
                    }
                }
            }

            let path_re = user_path_prefix_regex();
            let path_hits = path_re.find_iter(&out).count();
            if path_hits > 0 {
                out = std::borrow::Cow::Owned(
                    path_re
                        .replace_all(&out, "${1}<redacted-path>")
                        .into_owned(),
                );
                self.paths_scrubbed += path_hits;
                self.rules_applied.insert("host_path_scrubbing");
                changes += path_hits;
            }
        }

        // 6. Single-pass token-boundary replacement of already-registered raw GPU UUIDs,
        //    hostnames, and site identifiers (longest-first so replacements never chain
        //    and ordinary words such as `sbatch` or `batch-worker` are never corrupted).
        self.ensure_sorted_exact_replacements();
        if !self.sorted_exact_replacements.is_empty()
            && self
                .sorted_exact_replacements
                .iter()
                .any(|(raw, _, _)| out.contains(raw.as_str()))
        {
            // The `#SBATCH` values rewritten in step 2 are already aliases or
            // placeholders; a raw name that happens to equal one of them must
            // not map it a second time.
            let mut rewritten_directive_values: Vec<std::ops::Range<usize>> = if has_sbatch {
                sbatch_directive_regexes()
                    .iter()
                    .flat_map(|(_, re)| re.captures_iter(&out))
                    .filter_map(|caps| caps.get(2).map(|value| value.range()))
                    .collect()
            } else {
                Vec::new()
            };
            rewritten_directive_values.sort_by_key(|range| range.start);
            let (replaced, hit_rules) = replace_tokens_single_pass(
                &out,
                &self.sorted_exact_replacements,
                &rewritten_directive_values,
            );
            if !hit_rules.is_empty() {
                out = std::borrow::Cow::Owned(replaced);
                changes += hit_rules.len();
                for rule in hit_rules {
                    self.rules_applied.insert(rule);
                }
            }
        }

        (out.into_owned(), changes)
    }

    pub(crate) fn summary(&self) -> RedactionSummary {
        // Count distinct raw identifiers, not counter positions: a counter
        // also advances past candidates that were skipped as reserved.
        let mut identifiers_pseudonymized = BTreeMap::new();
        for (kind, _) in self.identifiers.keys() {
            *identifiers_pseudonymized
                .entry(kind.key().to_string())
                .or_insert(0) += 1;
        }
        RedactionSummary {
            hostnames_pseudonymized: self.hostnames.len(),
            gpu_uuids_pseudonymized: self.gpu_uuids.len(),
            identifiers_pseudonymized,
            paths_scrubbed: self.paths_scrubbed,
            secret_values_scrubbed: self.secret_values_scrubbed,
            credential_patterns_scrubbed: self.credential_patterns_scrubbed,
            rules_applied: self
                .rules_applied
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        }
    }
}

/// Maximum number of hostnames expanded from bracketed Slurm hostlist ranges,
/// preventing Cartesian OOM explosions on huge multi-group ranges.
const MAX_HOSTLIST_EXPANSION: usize = 1024;

/// Expands Slurm hostlist syntax (including multiple bracket groups such as
/// `rack[1-2]node[1-4]` and comma-separated expressions like
/// `prefix[01-03,05]suffix,other`) into individual hostnames without calling
/// `scontrol` (pure, offline, bounded by [`MAX_HOSTLIST_EXPANSION`]).
pub(crate) fn expand_slurm_hostlist(raw: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut bracket_depth = 0usize;
    for ch in raw.chars() {
        match ch {
            '[' => {
                bracket_depth += 1;
                current.push(ch);
            }
            ']' => {
                bracket_depth = bracket_depth.saturating_sub(1);
                current.push(ch);
            }
            ',' if bracket_depth == 0 => {
                let item = current.trim();
                if !item.is_empty() {
                    parts.push(item.to_string());
                }
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    let tail = current.trim();
    if !tail.is_empty() {
        parts.push(tail.to_string());
    }

    let mut expanded = Vec::new();
    for part in parts {
        let remaining = MAX_HOSTLIST_EXPANSION.saturating_sub(expanded.len());
        let mut part_out = Vec::new();
        if remaining > 0 && expand_slurm_hostlist_part(&part, remaining, &mut part_out) {
            expanded.extend(part_out);
        } else {
            expanded.push(part);
        }
    }
    expanded
}

fn expand_slurm_hostlist_part(part: &str, cap: usize, out: &mut Vec<String>) -> bool {
    let Some((prefix, rest)) = part.split_once('[') else {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    };
    let Some((inner, suffix)) = rest.split_once(']') else {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    };
    if inner.contains('[') {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    }

    let mut segments = Vec::new();
    for seg in inner.split(',') {
        let seg = seg.trim();
        if seg.is_empty() {
            continue;
        }
        if let Some((lo_s, hi_s)) = seg.split_once('-')
            && let (Ok(lo), Ok(hi)) = (lo_s.parse::<u64>(), hi_s.parse::<u64>())
            && lo <= hi
        {
            let span = hi - lo;
            if span >= cap as u64 || segments.len().saturating_add(span as usize + 1) > cap {
                return false;
            }
            let width = lo_s.len();
            for n in lo..=hi {
                segments.push(format!("{n:0width$}"));
            }
        } else {
            if segments.len() >= cap {
                return false;
            }
            segments.push(seg.to_string());
        }
    }

    if segments.is_empty() {
        if out.len() >= cap {
            return false;
        }
        out.push(part.to_string());
        return true;
    }

    let mut expanded_suffixes = Vec::new();
    if !expand_slurm_hostlist_part(suffix, cap, &mut expanded_suffixes) {
        return false;
    }
    let total_new = segments.len().saturating_mul(expanded_suffixes.len());
    if out.len().saturating_add(total_new) > cap {
        return false;
    }
    for val in &segments {
        for suf in &expanded_suffixes {
            out.push(format!("{prefix}{val}{suf}"));
        }
    }
    true
}

/// Canonical stems for credential-bearing CLI flags (`--<stem>` or
/// `--<prefix>.<stem>`). Multi-word stems accept `-`, `_`, or no separator
/// (for example `--api-key`, `--api_key`, and `--apikey`) identically across
/// [`is_sensitive_cli_flag`] and [`credential_regexes`].
const SENSITIVE_CLI_FLAG_STEMS: &[&[&str]] = &[
    &["token"],
    &["password"],
    &["passwd"],
    &["secret"],
    &["api", "key"],
    &["access", "key"],
    &["auth", "token"],
    &["client", "secret"],
    &["bearer", "token"],
];

fn matches_cli_flag_stem(tail: &str, parts: &[&str]) -> bool {
    let Some((&first, rest)) = parts.split_first() else {
        return false;
    };
    let Some(mut remaining) = tail.strip_prefix(first) else {
        return false;
    };
    for &part in rest {
        if let Some(after_sep) = remaining
            .strip_prefix('-')
            .or_else(|| remaining.strip_prefix('_'))
        {
            remaining = after_sep;
        }
        let Some(after_part) = remaining.strip_prefix(part) else {
            return false;
        };
        remaining = after_part;
    }
    remaining.is_empty()
}

fn cli_flag_names_regex() -> String {
    SENSITIVE_CLI_FLAG_STEMS
        .iter()
        .map(|parts| {
            parts
                .iter()
                .map(|part| regex::escape(part))
                .collect::<Vec<_>>()
                .join("[-_]?")
        })
        .collect::<Vec<_>>()
        .join("|")
}

/// Returns `true` when a CLI flag name carries a credential/token value in its
/// attached (`--flag=VAL`) or following argv token (`--flag VAL`).
pub(crate) fn is_sensitive_cli_flag(flag: &str) -> bool {
    let Some(stripped) = flag.strip_prefix("--") else {
        return false;
    };
    let lower = stripped.to_ascii_lowercase();
    let tail = lower.rsplit('.').next().unwrap_or(&lower);
    SENSITIVE_CLI_FLAG_STEMS
        .iter()
        .any(|parts| matches_cli_flag_stem(tail, parts))
}

/// Extracts literal secret values passed via sensitive CLI flags (for example
/// Jupyter's `["--ServerApp.token", "<hex>"]`) so they can be added to the
/// bundle's `known_secrets` set and scrubbed from scripts and logs too.
pub(crate) fn extract_command_secret_values(argv: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut expect_secret = false;
    for arg in argv {
        if expect_secret {
            if arg.len() >= MIN_SUBSTRING_REDACTION_LEN && arg != REDACTED_PLACEHOLDER {
                out.push(arg.clone());
            }
            expect_secret = false;
            continue;
        }
        if let Some((flag, val)) = arg.split_once('=')
            && is_sensitive_cli_flag(flag)
        {
            let trimmed = val.trim_matches(|c| c == '\'' || c == '"');
            if trimmed.len() >= MIN_SUBSTRING_REDACTION_LEN && trimmed != REDACTED_PLACEHOLDER {
                out.push(trimmed.to_string());
            }
            continue;
        }
        if is_sensitive_cli_flag(arg) {
            expect_secret = true;
        }
    }
    out
}

fn is_token_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

/// Replaces whole-token occurrences of each raw value in one left-to-right pass.
/// `protected` byte ranges (sorted by start, on char boundaries) are copied
/// verbatim and no replacement may overlap them.
fn replace_tokens_single_pass(
    haystack: &str,
    replacements: &[(String, String, &'static str)],
    protected: &[std::ops::Range<usize>],
) -> (String, Vec<&'static str>) {
    let bytes = haystack.as_bytes();
    let mut out = String::with_capacity(haystack.len());
    let mut hit_rules = Vec::new();
    let mut spans = protected.iter().peekable();
    let mut i = 0;
    while i < bytes.len() {
        while spans.next_if(|span| span.end <= i).is_some() {}
        if let Some(span) = spans.peek()
            && span.start <= i
        {
            out.push_str(&haystack[i..span.end]);
            i = span.end;
            continue;
        }
        let limit = spans.peek().map_or(bytes.len(), |span| span.start);
        let prev_ok = i == 0 || !is_token_ident_byte(bytes[i - 1]);
        let mut matched = false;
        if prev_ok {
            let rest = &haystack[i..];
            for (raw, pseudo, rule) in replacements {
                if rest.starts_with(raw.as_str()) {
                    let end = i + raw.len();
                    let next_ok = end == bytes.len() || !is_token_ident_byte(bytes[end]);
                    if next_ok && end <= limit {
                        out.push_str(pseudo);
                        hit_rules.push(*rule);
                        i = end;
                        matched = true;
                        break;
                    }
                }
            }
        }
        if !matched {
            let ch = haystack[i..].chars().next().expect("valid char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    (out, hit_rules)
}

fn is_path_start_boundary(prev: Option<u8>) -> bool {
    match prev {
        None => true,
        Some(b) => matches!(
            b,
            b' ' | b'\t' | b'\n' | b'\r' | b'\'' | b'"' | b'=' | b':' | b',' | b';' | b'(' | b'['
        ),
    }
}

fn is_path_end_boundary(next: Option<u8>) -> bool {
    match next {
        None => true,
        Some(b) => matches!(
            b,
            b'/' | b' '
                | b'\t'
                | b'\n'
                | b'\r'
                | b'\''
                | b'"'
                | b':'
                | b','
                | b';'
                | b')'
                | b']'
                | b'}'
        ),
    }
}

fn replace_path_prefix(haystack: &str, root: &str, replacement: &str) -> (String, usize) {
    let bytes = haystack.as_bytes();
    let mut out = String::with_capacity(haystack.len());
    let mut hits = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        let prev = if i == 0 { None } else { Some(bytes[i - 1]) };
        if is_path_start_boundary(prev) && haystack[i..].starts_with(root) {
            let end = i + root.len();
            let next = bytes.get(end).copied();
            if is_path_end_boundary(next) {
                out.push_str(replacement);
                hits += 1;
                i = end;
                continue;
            }
        }
        let ch = haystack[i..].chars().next().expect("valid char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    (out, hits)
}

#[derive(Clone, Copy)]
enum SbatchDirectiveAction {
    Pseudonymize(RedactKind),
    Nodelist,
    RedactPath,
    RedactValue(&'static str),
}

fn sbatch_directive_regexes() -> &'static [(SbatchDirectiveAction, Regex)] {
    static RULES: OnceLock<Vec<(SbatchDirectiveAction, Regex)>> = OnceLock::new();
    RULES.get_or_init(|| {
        vec![
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Account),
                Regex::new(r"(?m)^(#SBATCH\s+(?:--account|-A)(?:=|\s+))(\S+)")
                    .expect("sbatch account regex"),
            ),
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Partition),
                Regex::new(r"(?m)^(#SBATCH\s+(?:--partition|-p)(?:=|\s+))(\S+)")
                    .expect("sbatch partition regex"),
            ),
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Qos),
                Regex::new(r"(?m)^(#SBATCH\s+--qos(?:=|\s+))(\S+)").expect("sbatch qos regex"),
            ),
            (
                SbatchDirectiveAction::Pseudonymize(RedactKind::Reservation),
                Regex::new(r"(?m)^(#SBATCH\s+--reservation(?:=|\s+))(\S+)")
                    .expect("sbatch reservation regex"),
            ),
            (
                SbatchDirectiveAction::RedactValue("sbatch_mail_user_scrubbing"),
                Regex::new(r"(?m)^(#SBATCH\s+--mail-user(?:=|\s+))(\S+)")
                    .expect("sbatch mail-user regex"),
            ),
            (
                SbatchDirectiveAction::RedactPath,
                Regex::new(r"(?m)^(#SBATCH\s+(?:--chdir|-D|--output|-o|--error|-e)(?:=|\s+))(\S+)")
                    .expect("sbatch path directive regex"),
            ),
            (
                SbatchDirectiveAction::Nodelist,
                Regex::new(r"(?m)^(#SBATCH\s+(?:--nodelist|-w|--exclude|-x)(?:=|\s+))(\S+)")
                    .expect("sbatch nodelist directive regex"),
            ),
            (
                SbatchDirectiveAction::RedactValue("sbatch_constraint_scrubbing"),
                Regex::new(r"(?m)^(#SBATCH\s+(?:--constraint|-C)(?:=|\s+))(\S+)")
                    .expect("sbatch constraint directive regex"),
            ),
        ]
    })
}

fn could_overlap_numeric_or_timestamp(s: &str) -> bool {
    !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_digit()
                || matches!(
                    b,
                    b'.' | b'-' | b'+' | b':' | b'T' | b't' | b'Z' | b'z' | b'e' | b'E'
                )
        })
}

fn is_plain_numeric(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut has_digit = false;
    for &b in bytes {
        if b.is_ascii_digit() {
            has_digit = true;
        } else if !matches!(b, b'.' | b'-' | b'+' | b'e' | b'E') {
            return false;
        }
    }
    has_digit
}

fn is_rfc3339_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 20 || b.len() > 35 {
        return false;
    }
    b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
        && matches!(b[10], b'T' | b't')
        && b[11..13].iter().all(u8::is_ascii_digit)
        && b[13] == b':'
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[16] == b':'
        && b[17..19].iter().all(u8::is_ascii_digit)
        && b[19..]
            .iter()
            .all(|&c| c.is_ascii_digit() || matches!(c, b'.' | b'Z' | b'z' | b'+' | b'-' | b':'))
}

#[derive(Clone, Copy)]
enum CredentialTrigger {
    Hf,
    GitHub,
    Aws,
    Sk,
    Bearer,
    UrlAt,
    CliDoubleDash,
}

struct CredentialRule {
    name: &'static str,
    trigger: CredentialTrigger,
    regex: Regex,
    replacement: &'static str,
}

fn contains_ascii_case_insensitive(haystack: &str, needle_lower: &[u8]) -> bool {
    haystack
        .as_bytes()
        .windows(needle_lower.len())
        .any(|window| {
            window
                .iter()
                .zip(needle_lower)
                .all(|(h, n)| h.to_ascii_lowercase() == *n)
        })
}

fn credential_rule_might_match(trigger: CredentialTrigger, text: &str) -> bool {
    match trigger {
        CredentialTrigger::Hf => text.contains("hf_"),
        CredentialTrigger::GitHub => text.contains("gh") || text.contains("github_pat_"),
        CredentialTrigger::Aws => text.contains("AKIA"),
        CredentialTrigger::Sk => text.contains("sk-"),
        CredentialTrigger::Bearer => {
            text.len() >= 15 && contains_ascii_case_insensitive(text, b"bearer")
        }
        CredentialTrigger::UrlAt => text.contains("://") && text.contains('@'),
        CredentialTrigger::CliDoubleDash => text.contains("--"),
    }
}

fn credential_regexes() -> &'static [CredentialRule] {
    static RULES: OnceLock<Vec<CredentialRule>> = OnceLock::new();
    RULES.get_or_init(|| {
        let cli_flag_names = cli_flag_names_regex();
        vec![
            CredentialRule {
                name: "huggingface_token_scrubbing",
                trigger: CredentialTrigger::Hf,
                regex: Regex::new(r"\bhf_[A-Za-z0-9]{20,}\b").expect("hf regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "github_token_scrubbing",
                trigger: CredentialTrigger::GitHub,
                regex: Regex::new(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b")
                    .expect("gh regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "aws_key_scrubbing",
                trigger: CredentialTrigger::Aws,
                regex: Regex::new(r"\bAKIA[0-9A-Z]{16}\b").expect("aws regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "api_token_scrubbing",
                trigger: CredentialTrigger::Sk,
                regex: Regex::new(r"\bsk-[A-Za-z0-9_-]{20,}\b").expect("sk regex"),
                replacement: "<redacted>",
            },
            CredentialRule {
                name: "bearer_header_scrubbing",
                trigger: CredentialTrigger::Bearer,
                regex: Regex::new(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}").expect("bearer regex"),
                replacement: "Bearer <redacted>",
            },
            CredentialRule {
                name: "url_credential_scrubbing",
                trigger: CredentialTrigger::UrlAt,
                regex: Regex::new(r#"([A-Za-z][A-Za-z0-9+.-]*://[^/\s:@"'`<>]*:)([^/\s@"'`<>]+)(@)"#)
                    .expect("url credential regex"),
                replacement: "${1}<redacted>${3}",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)'(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})=)(?:[^']|'\\''|'"'"')*'"#,
                ))
                .expect("cli single-quoted eq credential regex"),
                replacement: "'$1<redacted>'",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)"(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})=)(?:[^"\\]|\\.)*""#,
                ))
                .expect("cli double-quoted eq credential regex"),
                replacement: "\"$1<redacted>\"",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?mi)(^|[^'"A-Za-z0-9_-])(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})=)(?:'(?:[^']|'\\''|'"'"')*'|"(?:[^"\\]|\\.)*"|[^\s'"`]+)"#,
                ))
                .expect("cli eq credential regex"),
                replacement: "$1$2<redacted>",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)('--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})'\s+)'(?:[^']|'\\''|'"'"')*'"#,
                ))
                .expect("cli single-quoted pair credential regex"),
                replacement: "$1'<redacted>'",
            },
            CredentialRule {
                name: "cli_credential_flag_scrubbing",
                trigger: CredentialTrigger::CliDoubleDash,
                regex: Regex::new(&format!(
                    r#"(?i)(--(?:[A-Za-z0-9_.-]*\.)?(?:{cli_flag_names})\s+)(?:'(?:[^']|'\\''|'"'"')*'|"(?:[^"\\]|\\.)*"|[^\s"'`]+)"#,
                ))
                .expect("cli space pair credential regex"),
                replacement: "$1<redacted>",
            },
        ]
    })
}

fn sensitive_env_assignment_regexes() -> &'static [(Regex, &'static str)] {
    static RULES: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    RULES.get_or_init(|| {
        let needles = crate::domain::SENSITIVE_NAME_NEEDLES
            .iter()
            .map(|needle| regex::escape(needle))
            .collect::<Vec<_>>()
            .join("|");
        vec![
            (
                Regex::new(&format!(
                    r#"(?i)'([A-Za-z0-9_]*(?:{needles})[A-Za-z0-9_]*)=(?:[^']|'\\''|'"'"')*'"#
                ))
                .expect("single-quoted sensitive env regex"),
                "'$1=<redacted>'",
            ),
            (
                Regex::new(&format!(
                    r#"(?i)"([A-Za-z0-9_]*(?:{needles})[A-Za-z0-9_]*)=(?:[^"\\]|\\.)*""#
                ))
                .expect("double-quoted sensitive env regex"),
                "\"$1=<redacted>\"",
            ),
            (
                Regex::new(&format!(
                    r#"(?mi)\b([A-Za-z0-9_]*(?:{needles})[A-Za-z0-9_]*)=(?:'(?:[^']|'\\''|'"'"')*'|"(?:[^"\\]|\\.)*"|[^\s"'`]+)"#
                ))
                .expect("unquoted sensitive env regex"),
                "$1=<redacted>",
            ),
        ]
    })
}

fn user_path_prefix_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r#"(^|[\s'"=:,;(])(?:/pfs/work\d+/workspace/scratch/[^/\s'"`:,;)]+|/hkfs/(?:home|work)/(?:workspace/scratch/[^/\s'"`:,;)]+|projects?/[^/\s'"`:,;)]+/[^/\s'"`:,;)]+|[^/\s'"`:,;)]+)|/(?:home|Users|scratch|lustre|gpfs|work|projects?)(?:/(?:workspace/scratch|projects?|users?|work|home))?/[^/\s'"`:,;)]+)"#,
        )
        .expect("user path prefix regex")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_heuristic_flags_common_sensitive_names() {
        assert!(is_sensitive_name("API_KEY"));
        assert!(is_sensitive_name("db_password"));
        assert!(is_sensitive_name("MY_TOKEN"));
        assert!(!is_sensitive_name("PATH"));
        assert!(!is_sensitive_name("home_dir"));
    }

    #[test]
    fn secret_source_overrides_benign_name() {
        assert!(is_sensitive("workspace", Some(ValueSource::Secret)));
        assert!(!is_sensitive("workspace", Some(ValueSource::ProcessEnv)));
        assert!(!is_sensitive("workspace", None));
    }

    #[test]
    fn redact_env_map_uses_name_and_value_match() {
        let mut map = BTreeMap::new();
        map.insert("API_KEY".to_string(), "hunter2".to_string());
        map.insert("MODEL".to_string(), "llama".to_string());
        map.insert("NOTEBOOK".to_string(), "super-secret-value".to_string());
        let mut secret_values = BTreeSet::new();
        secret_values.insert("super-secret-value".to_string());

        let redacted = redact_env_map(&map, &secret_values, false);
        assert_eq!(redacted["API_KEY"], "<redacted>");
        assert_eq!(redacted["MODEL"], "llama");
        assert_eq!(
            redacted["NOTEBOOK"], "<redacted>",
            "value matching a secret must redact regardless of key name"
        );
    }

    #[test]
    fn short_secret_values_are_not_substring_redacted() {
        let mut secret_values = BTreeSet::new();
        secret_values.insert("ab".to_string());
        secret_values.insert("supersecret".to_string());
        // A short secret value would over-redact unrelated text (the "ab" in
        // "cab"), so it is left alone...
        assert_eq!(
            redact_secret_substrings("the cab is here", &secret_values),
            "the cab is here"
        );
        // ...while a sufficiently long secret value is still scrubbed.
        assert_eq!(
            redact_secret_substrings("token=supersecret", &secret_values),
            "token=<redacted>"
        );
    }

    #[test]
    fn only_credential_length_values_of_credential_named_variables_are_hidden_by_value() {
        let vars: BTreeMap<String, String> = [
            // A login node's session variables match the name heuristic but
            // hold everyday words and numbers.
            ("XDG_SESSION_ID", "3"),
            ("XDG_SESSION_TYPE", "tty"),
            ("XDG_SESSION_CLASS", "user"),
            ("CLAUDE_CODE_SESSION_ATTENDED", "1"),
            ("AUTH_MODE", "  basic  "),
            // Credentials are long.
            ("HF_TOKEN", "hf_aBcDeFgHiJkLmNoPqRsTuVwXyZ012345"),
            ("DB_PASSWORD", "s3cret-pw"),
            // Not credential-named: never collected, however long.
            ("MODEL_PATH", "/hkfs/work/models/llama-3-70b"),
            ("EMPTY_TOKEN", "   "),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let collected = name_matched_secret_values(&vars);
        assert_eq!(
            collected,
            BTreeSet::from([
                "hf_aBcDeFgHiJkLmNoPqRsTuVwXyZ012345".to_string(),
                "s3cret-pw".to_string(),
            ])
        );
        // The boundary: eight characters are a credential, seven are not.
        let at = BTreeMap::from([("API_TOKEN".to_string(), "12345678".to_string())]);
        let below = BTreeMap::from([("API_TOKEN".to_string(), "1234567".to_string())]);
        assert_eq!(name_matched_secret_values(&at).len(), 1);
        assert!(name_matched_secret_values(&below).is_empty());
    }

    #[test]
    fn short_secret_values_are_redacted_when_the_entire_value_matches() {
        let mut secret_values = BTreeSet::new();
        secret_values.insert("123".to_string());

        assert_eq!(
            redact_freeform_string("123", &secret_values, false),
            "<redacted>"
        );
        assert_eq!(
            redact_freeform_string("pin=123", &secret_values, false),
            "pin=123",
            "short secrets should not be blind substring-replaced"
        );

        let value = serde_json::json!({
            "services": {
                "app": {
                    "command": ["unlock", "123"],
                    "note": "abc123"
                }
            }
        });

        let redacted = redacted_json_value(&value, &secret_values, false).expect("redact json");
        assert_eq!(
            redacted["services"]["app"]["command"][1],
            serde_json::Value::String("<redacted>".to_string())
        );
        assert_eq!(
            redacted["services"]["app"]["note"],
            serde_json::Value::String("abc123".to_string())
        );
    }

    #[test]
    fn show_values_disables_redaction() {
        let mut map = BTreeMap::new();
        map.insert("API_KEY".to_string(), "hunter2".to_string());
        let redacted = redact_env_map(&map, &BTreeSet::new(), true);
        assert_eq!(redacted["API_KEY"], "hunter2");
    }

    #[test]
    fn redacted_json_value_replaces_secret_substrings_outside_env() {
        let mut secret_values = BTreeSet::new();
        secret_values.insert("hf-secret-value-123".to_string());
        let value = serde_json::json!({
            "services": {
                "app": {
                    "command": ["curl", "Authorization: Bearer hf-secret-value-123"]
                }
            }
        });

        let redacted = redacted_json_value(&value, &secret_values, false).expect("redact json");
        let text = serde_json::to_string(&redacted).expect("json");
        assert!(text.contains("Authorization: Bearer <redacted>"));
        assert!(!text.contains("hf-secret-value-123"));
    }

    #[test]
    fn redacted_yaml_value_redacts_env_pairs_by_name() {
        #[derive(Serialize)]
        struct RuntimeLike {
            environment: Vec<(String, String)>,
        }

        let value = RuntimeLike {
            environment: vec![
                ("API_TOKEN".to_string(), "token-value".to_string()),
                ("MODEL".to_string(), "llama".to_string()),
            ],
        };
        let redacted =
            redacted_yaml_value(&value, &BTreeSet::new(), false).expect("redact yaml value");

        let text = serde_norway::to_string(&redacted).expect("yaml");
        assert!(text.contains("<redacted>"));
        assert!(!text.contains("token-value"));
        assert!(text.contains("llama"));
    }

    #[test]
    fn publish_redactor_pseudonymizes_hostlists_gpus_and_scrubs_credentials_deterministically() {
        let mut r = PublishRedactor::new();
        assert_eq!(
            r.pseudonymize_nodelist("hkn[0101-0102,0105]"),
            "node-01,node-02,node-03"
        );
        assert_eq!(r.pseudonymize_hostname("hkn0102"), "node-02");
        assert_eq!(r.pseudonymize_gpu_uuid("GPU-1111-aaaa"), "gpu-01");
        assert_eq!(r.pseudonymize_gpu_uuid("MIG-2222-bbbb"), "mig-01");
        assert_eq!(r.pseudonymize_gpu_uuid("GPU-1111-aaaa"), "gpu-01");

        let raw = concat!(
            "#SBATCH --account=hk-project-secret\n",
            "#SBATCH --partition=accelerated-h100\n",
            "#SBATCH --qos=super-qos\n",
            "#SBATCH --mail-user=alice@example.edu\n",
            "export HF_TOKEN=hf_1234567890abcdefghij123456\n",
            "curl -H 'Authorization: Bearer secret-bearer-token-999' http://hkn0101:8000\n",
            "cd /pfs/work7/workspace/scratch/ab1234-study/run\n",
        );
        let (scrubbed, hits) = r.scrub_text(raw, &BTreeSet::new());
        assert!(hits > 0);
        assert!(
            scrubbed.contains("#SBATCH --account=account-01"),
            "{scrubbed}"
        );
        assert!(
            scrubbed.contains("#SBATCH --partition=partition-01"),
            "{scrubbed}"
        );
        assert!(scrubbed.contains("#SBATCH --qos=qos-01"), "{scrubbed}");
        assert!(
            scrubbed.contains("#SBATCH --mail-user=<redacted>"),
            "{scrubbed}"
        );
        assert!(scrubbed.contains("node-01:8000"), "{scrubbed}");
        for forbidden in [
            "hk-project-secret",
            "accelerated-h100",
            "super-qos",
            "alice@example.edu",
            "hf_1234567890abcdefghij123456",
            "secret-bearer-token-999",
            "hkn0101",
            "ab1234-study",
        ] {
            assert!(
                !scrubbed.contains(forbidden),
                "scrubbed text leaked '{forbidden}': {scrubbed}"
            );
        }
        let summary = r.summary();
        assert_eq!(summary.hostnames_pseudonymized, 3);
        assert_eq!(summary.gpu_uuids_pseudonymized, 2);
        assert_eq!(summary.identifiers_pseudonymized.get("account"), Some(&1));
        let summary_json = serde_json::to_string(&summary).expect("serialize summary");
        assert!(!summary_json.contains("hkn0101"));
        assert!(!summary_json.contains("hk-project-secret"));
    }

    #[test]
    fn publish_redactor_scrubs_cli_tokens_quoted_secrets_hpc_paths_and_avoids_subword_or_collision_corruption()
     {
        let mut r = PublishRedactor::new();
        r.pseudonymize_identifier(RedactKind::User, "batch");
        // First real node is literally named "node-01", second is "hkn02".
        let p_first = r.pseudonymize_hostname("node-01");
        let p_second = r.pseudonymize_hostname("hkn02");
        assert_ne!(p_first, p_second, "pseudonyms must never collide");
        assert_ne!(
            p_first, "node-01",
            "pseudonym must not collide with raw hostname"
        );

        let raw = concat!(
            "#SBATCH --reservation=maint-res-42\n",
            "#SBATCH --chdir=/lustre/project/ab1234/run\n",
            "#SBATCH --nodelist=hkn02\n",
            "jupyter lab --ServerApp.token=super-jupyter-tok --password 'my secret pass'\n",
            "export SESSION_COOKIE=cookie-val-999\n",
            "export MINIO_ACCESS_KEY=minio-key-888\n",
            "db_password=\"pass with spaces\"\n",
            "echo sbatch batch-worker batch /hkfs/work/workspace/scratch/u1234/data\n",
        );
        let (scrubbed, hits) = r.scrub_text(raw, &BTreeSet::new());
        assert!(hits > 0);
        for forbidden in [
            "maint-res-42",
            "ab1234",
            "hkn02",
            "super-jupyter-tok",
            "my secret pass",
            "cookie-val-999",
            "minio-key-888",
            "pass with spaces",
            "u1234",
        ] {
            assert!(
                !scrubbed.contains(forbidden),
                "leaked '{forbidden}' in:\n{scrubbed}"
            );
        }
        // Single-pass token boundary replacement must preserve `sbatch` and `batch-worker`
        // while still pseudonymizing standalone `batch`.
        assert!(
            scrubbed.contains("echo sbatch batch-worker user-01 "),
            "{scrubbed}"
        );
    }

    #[test]
    fn aliases_skip_every_reserved_raw_name_so_scrubbing_an_alias_never_remaps_it() {
        // A sealed bundle exported again: its raw names are earlier aliases.
        let mut r = PublishRedactor::new();
        for raw in ["node-01", "node-02", "gpu-01", "gpu-02", "account-01"] {
            r.reserve_raw_name(raw);
        }
        let hosts = [
            r.pseudonymize_hostname("node-01"),
            r.pseudonymize_hostname("node-02"),
        ];
        let gpus = [
            r.pseudonymize_gpu_uuid("gpu-01"),
            r.pseudonymize_gpu_uuid("gpu-02"),
        ];
        let account = r.pseudonymize_identifier(RedactKind::Account, "account-01");
        assert_eq!(hosts, ["node-03".to_string(), "node-04".to_string()]);
        assert_eq!(gpus, ["gpu-03".to_string(), "gpu-04".to_string()]);
        assert_eq!(account, "account-02");
        // No alias equals any raw name, so the free-text scrub leaves every
        // alias alone while it still maps the raw names in free text.
        for alias in hosts.iter().chain(&gpus).chain([&account]) {
            assert_eq!(r.scrub_text(alias, &BTreeSet::new()).0, *alias);
        }
        assert_eq!(
            r.scrub_text("node-01 node-02 gpu-02", &BTreeSet::new()).0,
            "node-03 node-04 gpu-04"
        );
        assert_eq!(
            r.summary().identifiers_pseudonymized.get("account"),
            Some(&1)
        );
    }

    #[test]
    fn gpu_aliases_never_equal_a_hostname_that_looks_like_a_gpu_alias() {
        // GPU nodes named `gpu-01`/`gpu-02` must not share text with the GPU
        // UUID aliases, or scrubbing a GPU row would turn a device into a host.
        let mut r = PublishRedactor::new();
        for raw in ["gpu-01", "gpu-02", "GPU-aaaa-1111", "GPU-bbbb-2222"] {
            r.reserve_raw_name(raw);
        }
        let uuid = r.pseudonymize_gpu_uuid("GPU-aaaa-1111");
        let host = r.pseudonymize_hostname("gpu-01");
        assert_eq!(uuid, "gpu-03");
        assert_eq!(host, "node-01");
        assert_eq!(r.scrub_text(&uuid, &BTreeSet::new()).0, uuid);
    }

    #[test]
    fn sbatch_values_rewritten_in_one_scrub_are_not_rewritten_again() {
        // `cn05` gets alias `node-01` before a later directive names a real host
        // called `node-01`; the first directive must keep its alias.
        let mut r = PublishRedactor::new();
        let (scrubbed, _) = r.scrub_text(
            "#SBATCH --nodelist=cn05\n#SBATCH --exclude=node-01\nssh node-01\n",
            &BTreeSet::new(),
        );
        assert_eq!(
            scrubbed,
            "#SBATCH --nodelist=node-01\n#SBATCH --exclude=node-02\nssh node-02\n"
        );
    }

    #[test]
    fn publish_redactor_redacts_short_exact_secrets_and_never_corrupts_placeholder() {
        let mut r = PublishRedactor::new();
        let secrets = BTreeSet::from([
            "123".to_string(),
            "supersecret".to_string(),
            "redacted".to_string(),
            "acted".to_string(),
            REDACTED_PLACEHOLDER.to_string(),
        ]);

        // Exact 1..3 char secret matches on whole strings.
        assert_eq!(r.scrub_text("123", &secrets), ("<redacted>".to_string(), 1));
        assert_eq!(
            r.scrub_text("pin=123", &secrets),
            ("pin=123".to_string(), 0),
            "short secrets must not blindly substring-redact freeform text"
        );
        // Single-pass replacement never turns `<redacted>` into `<<redacted>>`
        // even when `"redacted"` or `"acted"` is in `known_secrets`.
        let (scrubbed, hits) = r.scrub_text("a=supersecret b=redacted c=<redacted>", &secrets);
        assert_eq!(scrubbed, "a=<redacted> b=<redacted> c=<redacted>");
        assert_eq!(hits, 2);

        // Idempotent on already-redacted output.
        let (again, again_hits) = r.scrub_text(&scrubbed, &secrets);
        assert_eq!(again, scrubbed);
        assert_eq!(again_hits, 0);
    }

    #[test]
    fn redact_value_env_map_and_runtime_plan_scrub_embedded_secrets_in_ordinary_vars() {
        use std::path::PathBuf;

        use hpc_compose::planner::{ImageSource, PreparedImageSpec, ServicePlacement};
        use hpc_compose::runtime_plan::RuntimeService;
        use hpc_compose::spec::{
            RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig,
        };

        let secret_values = BTreeSet::from(["db-pass-9876".to_string(), "pin".to_string()]);
        let dsn = "postgres://u:db-pass-9876@db/prod";

        assert_eq!(
            redact_value("DATABASE_URL", dsn, None, &secret_values, false),
            "postgres://u:<redacted>@db/prod"
        );
        assert_eq!(
            redact_value("DATABASE_URL", dsn, None, &secret_values, true),
            dsn
        );
        // Short secrets still redact on exact match without over-redacting substrings.
        assert_eq!(
            redact_value("CODE", "pin", None, &secret_values, false),
            "<redacted>"
        );
        assert_eq!(
            redact_value("NOTE", "spinner", None, &secret_values, false),
            "spinner"
        );

        let map = BTreeMap::from([
            ("DATABASE_URL".to_string(), dsn.to_string()),
            ("MODEL".to_string(), "llama".to_string()),
        ]);
        let redacted_map = redact_env_map(&map, &secret_values, false);
        assert_eq!(
            redacted_map["DATABASE_URL"],
            "postgres://u:<redacted>@db/prod"
        );
        assert_eq!(redacted_map["MODEL"], "llama");

        let plan = RuntimePlan {
            name: "demo".to_string(),
            cache_dir: PathBuf::from("/shared/cache"),
            runtime: RuntimeConfig::default(),
            slurm: SlurmConfig::default(),
            ordered_services: vec![RuntimeService {
                read_only: false,
                name: "app".to_string(),
                runtime_image: PathBuf::from("/shared/cache/app.sqsh"),
                execution: ExecutionSpec::Shell("echo ok".to_string()),
                environment: vec![("DATABASE_URL".to_string(), dsn.to_string())],
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: Some(PreparedImageSpec {
                    commands: vec!["echo prep".to_string()],
                    mounts: Vec::new(),
                    env: vec![("ENDPOINT".to_string(), dsn.to_string())],
                    root: true,
                    force_rebuild: false,
                }),
                source: ImageSource::Remote("docker://alpine:3.20".to_string()),
            }],
        };

        let redacted_plan = redacted_runtime_plan(&plan, &secret_values, false);
        let svc = &redacted_plan.ordered_services[0];
        assert_eq!(
            svc.environment,
            vec![(
                "DATABASE_URL".to_string(),
                "postgres://u:<redacted>@db/prod".to_string()
            )]
        );
        assert_eq!(
            svc.prepare.as_ref().expect("prepare").env,
            vec![(
                "ENDPOINT".to_string(),
                "postgres://u:<redacted>@db/prod".to_string()
            )]
        );
    }

    #[test]
    fn publish_redactor_scrubs_escaped_quoted_env_assignments_and_quoted_cli_flags() {
        let mut r = PublishRedactor::new();
        let raw = concat!(
            "export DB_PASSWORD='p'\\''ass-frag' OTHER='keep'\n",
            "export API_SECRET='a'\"'\"'b-secret' TAIL='ok'\n",
            "DB_PASSWORD=\"foo\\\"bar-frag\" NEXT=\"ok\"\n",
            "env 'DB_PASSWORD=p'\\''ass-env2' \"AUTH_TOKEN=hdr\\\"val-env2\"\n",
            "tool --api-key=\"secret123\" --access-key='secret456'\n",
            "tool --api-key=\"foo\\\"bar-cli\" --access-key='p'\\''ass-cli'\n",
            "tool '--api-key=quoted secret'\\''s tail-cli'\n",
            "tool --bearer-token=bearer-eq-1 --bearer_token \"bearer sp\\\"2\" --bearer-token='bearer'\\''3'\n",
        );
        let (scrubbed, hits) = r.scrub_text(raw, &BTreeSet::new());
        assert!(hits > 0);
        for forbidden in [
            "ass-frag",
            "b-secret",
            "foo",
            "bar-frag",
            "ass-env2",
            "hdr",
            "val-env2",
            "secret123",
            "secret456",
            "bar-cli",
            "ass-cli",
            "quoted secret",
            "tail-cli",
            "bearer-eq-1",
            "bearer sp",
            "bearer'\\''3",
        ] {
            assert!(
                !scrubbed.contains(forbidden),
                "leaked '{forbidden}' in:\n{scrubbed}"
            );
        }
        assert!(scrubbed.contains("OTHER='keep'"), "{scrubbed}");
        assert!(scrubbed.contains("TAIL='ok'"), "{scrubbed}");
        assert!(scrubbed.contains("NEXT=\"ok\""), "{scrubbed}");
        assert!(
            scrubbed.contains("env 'DB_PASSWORD=<redacted>' \"AUTH_TOKEN=<redacted>\""),
            "{scrubbed}"
        );
        assert!(
            scrubbed.contains("tool --api-key=<redacted> --access-key=<redacted>"),
            "{scrubbed}"
        );
        assert!(
            scrubbed.contains("tool '--api-key=<redacted>'"),
            "{scrubbed}"
        );
        assert!(
            scrubbed.contains(
                "tool --bearer-token=<redacted> --bearer_token <redacted> --bearer-token=<redacted>"
            ),
            "{scrubbed}"
        );
    }

    #[test]
    fn publish_redactor_fast_paths_numeric_and_rfc3339_while_redacting_matching_secrets_and_invalidating_caches()
     {
        let mut r = PublishRedactor::new();
        r.pseudonymize_hostname("hkn0101");
        r.register_sensitive_path_root(Path::new("/scratch/alice/project"));

        let empty = BTreeSet::new();
        assert_eq!(r.scrub_text("85.42", &empty), ("85.42".to_string(), 0));
        assert_eq!(
            r.scrub_text("2026-12-10T01:50:18Z", &empty),
            ("2026-12-10T01:50:18Z".to_string(), 0)
        );
        assert_eq!(
            r.scrub_text("2026-12-10T01:50:18.123+00:00", &empty),
            ("2026-12-10T01:50:18.123+00:00".to_string(), 0)
        );

        // Numeric secrets (exact or substring) must still be redacted.
        let numeric_secrets = BTreeSet::from(["42".to_string(), "123456".to_string()]);
        assert_eq!(
            r.scrub_text("42", &numeric_secrets),
            ("<redacted>".to_string(), 1)
        );
        assert_eq!(
            r.scrub_text("9912345600", &numeric_secrets),
            ("99<redacted>00".to_string(), 1)
        );

        // Registering new roots and hostnames after earlier scrubs invalidates cached tables.
        r.pseudonymize_hostname("hkn0202");
        r.register_sensitive_path_root(Path::new("/scratch/alice/project/sub"));
        let (scrubbed, hits) =
            r.scrub_text("host=hkn0202 dir=/scratch/alice/project/sub/out", &empty);
        assert_eq!(hits, 2);
        assert_eq!(scrubbed, "host=node-02 dir=<redacted-path>/out");
    }

    #[test]
    fn name_matched_secret_values_registers_trimmed_and_multiline_secret_lines() {
        let pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw\nshort\n-----END PRIVATE KEY-----\n";
        let vars = BTreeMap::from([
            (
                "API_TOKEN".to_string(),
                "  trimmed-secret-value\n".to_string(),
            ),
            ("SSH_PRIVATE_KEY".to_string(), pem.to_string()),
        ]);

        let secrets = name_matched_secret_values(&vars);
        assert!(secrets.contains("  trimmed-secret-value\n"));
        assert!(secrets.contains("trimmed-secret-value"));
        assert!(secrets.contains("MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw"));
        assert!(
            !secrets.contains("short"),
            "short lines under threshold must not be registered"
        );

        let scrubbed = redact_freeform_string(
            "leaked trimmed-secret-value and MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw",
            &secrets,
            false,
        );
        assert_eq!(scrubbed, "leaked <redacted> and <redacted>");
    }

    #[test]
    fn url_credential_scrubbing_handles_empty_username_urls() {
        let mut r = PublishRedactor::new();
        let (scrubbed, hits) = r.scrub_text(
            "connect redis://:s3cret@cache:6379 and postgres://user:pw@db:5432/app",
            &BTreeSet::new(),
        );
        assert_eq!(hits, 2);
        assert_eq!(
            scrubbed,
            "connect redis://:<redacted>@cache:6379 and postgres://user:<redacted>@db:5432/app"
        );
    }

    #[test]
    fn expand_slurm_hostlist_handles_multiple_bracket_groups_and_caps_huge_ranges() {
        assert_eq!(
            expand_slurm_hostlist("rack[1-2]node[1-4]"),
            vec![
                "rack1node1",
                "rack1node2",
                "rack1node3",
                "rack1node4",
                "rack2node1",
                "rack2node2",
                "rack2node3",
                "rack2node4",
            ]
        );
        assert_eq!(
            expand_slurm_hostlist("rack[1-2]node[01-02],solo"),
            vec![
                "rack1node01",
                "rack1node02",
                "rack2node01",
                "rack2node02",
                "solo"
            ]
        );
        // Huge Cartesian range must not OOM; it falls back cleanly to the raw token.
        let huge = expand_slurm_hostlist("rack[1-1000]node[1-1000]");
        assert_eq!(huge, vec!["rack[1-1000]node[1-1000]"]);
    }

    #[test]
    fn overlapping_secret_substrings_merge_without_leaving_unredacted_tail() {
        let secrets = BTreeSet::from(["abcdef".to_string(), "cdefgh12345".to_string()]);
        let scrubbed = redact_freeform_string("prefix-abcdefgh12345-suffix", &secrets, false);
        assert_eq!(scrubbed, "prefix-<redacted>-suffix");
        assert!(!scrubbed.contains("gh12345"));
    }

    #[test]
    fn structured_json_and_yaml_redaction_scrubs_sensitive_scalars_and_sequence_items() {
        let mut json_val = serde_json::json!({
            "password": 12345678,
            "auth_enabled": true,
            "tokens": ["abc", 999999, false],
            "services": {
                "auth": {
                    "image": "my-auth:1.0",
                    "cpus": 4
                }
            }
        });
        redact_json_value(&mut json_val, &BTreeSet::new(), false);
        assert_eq!(json_val["password"], "<redacted>");
        assert_eq!(json_val["auth_enabled"], "<redacted>");
        assert_eq!(
            json_val["tokens"],
            serde_json::json!(["<redacted>", "<redacted>", "<redacted>"])
        );
        // Mapping children keep their own keys so a service named `auth` is not wiped out.
        assert_eq!(json_val["services"]["auth"]["image"], "my-auth:1.0");
        assert_eq!(json_val["services"]["auth"]["cpus"], 4);

        let mut yaml_val: serde_norway::Value = serde_norway::from_str(
            "password: 12345678\nauth_enabled: true\ntokens:\n  - abc\n  - 999999\nservices:\n  auth:\n    image: my-auth:1.0\n",
        )
        .expect("parse yaml");
        redact_yaml_value(&mut yaml_val, &BTreeSet::new(), false);
        assert_eq!(yaml_val["password"].as_str(), Some("<redacted>"));
        assert_eq!(yaml_val["auth_enabled"].as_str(), Some("<redacted>"));
        assert_eq!(yaml_val["tokens"][0].as_str(), Some("<redacted>"));
        assert_eq!(yaml_val["tokens"][1].as_str(), Some("<redacted>"));
        assert_eq!(
            yaml_val["services"]["auth"]["image"].as_str(),
            Some("my-auth:1.0")
        );
    }

    #[test]
    fn json_yaml_env_pairs_tagged_yaml_and_show_values_edge_cases() {
        let secrets = BTreeSet::from(["mysecret123".to_string()]);
        assert_eq!(
            redact_freeform_string("mysecret123", &secrets, true),
            "mysecret123"
        );

        let mut unchanged_json = serde_json::json!({ "password": "visible" });
        redact_json_value(&mut unchanged_json, &secrets, true);
        assert_eq!(unchanged_json["password"], "visible");

        let mut env_json = serde_json::json!({
            "environment": [
                "not-a-pair",
                [123, "non-string-key"],
                ["API_TOKEN", 987654],
                ["PLAIN", null]
            ]
        });
        redact_json_value(&mut env_json, &secrets, false);
        assert_eq!(env_json["environment"][2][1], "<redacted>");
        assert!(env_json["environment"][3][1].is_null());

        let mut env_yaml: serde_norway::Value = serde_norway::from_str(
            "environment:\n  - not-a-pair\n  - [123, non-string-key]\n  - [API_TOKEN, 987654]\n  - [PLAIN, null]\ntagged_secret: !custom mysecret123\n",
        )
        .expect("parse yaml");
        redact_yaml_value(&mut env_yaml, &secrets, false);
        assert_eq!(env_yaml["environment"][2][1].as_str(), Some("<redacted>"));
        assert!(env_yaml["environment"][3][1].is_null());
        if let serde_norway::Value::Tagged(tagged) = &env_yaml["tagged_secret"] {
            assert_eq!(tagged.value.as_str(), Some("<redacted>"));
        } else {
            panic!("expected tagged yaml value");
        }

        // Protected `<redacted-path>` placeholders, unrelated `<tags>`, and empty secret entries.
        let replaced = replace_secret_substrings_with_sorted(
            "path=<redacted-path> <tag> secretval",
            &["", "path", "secretval"],
        )
        .expect("substring replacement");
        assert_eq!(replaced.0, "<redacted>=<redacted-path> <tag> <redacted>");
    }

    #[test]
    fn redactor_empty_inputs_hostlist_edge_cases_and_inline_cli_flags() {
        let mut redactor = PublishRedactor::new();
        redactor.register_sensitive_path_root(Path::new("relative/dir"));
        redactor.register_sensitive_path_root(Path::new("/a"));
        redactor.register_sensitive_path_root(Path::new("/tmp"));
        redactor.reserve_raw_nodelist("   ");
        assert_eq!(redactor.pseudonymize_hostname("   "), "");
        assert_eq!(redactor.pseudonymize_nodelist("   "), "");
        assert_eq!(redactor.pseudonymize_nodelist(","), "node-01");
        assert_eq!(redactor.pseudonymize_gpu_uuid("   "), "");
        assert_eq!(
            redactor.pseudonymize_identifier(RedactKind::User, "   "),
            ""
        );

        // Hostlist expansion edge cases (caps, unclosed/nested brackets, empty segments, suffix overflow).
        let mut out = Vec::new();
        assert!(!expand_slurm_hostlist_part("node01", 0, &mut out));
        assert!(!expand_slurm_hostlist_part("node[01", 0, &mut out));
        assert!(expand_slurm_hostlist_part("node[01", 4, &mut out));
        assert_eq!(out, vec!["node[01"]);

        out.clear();
        assert!(!expand_slurm_hostlist_part("node[[01]]", 0, &mut out));
        assert!(expand_slurm_hostlist_part("node[[01]]", 4, &mut out));
        assert_eq!(out, vec!["node[[01]]"]);

        out.clear();
        assert!(expand_slurm_hostlist_part("node[,01]", 4, &mut out));
        assert_eq!(out, vec!["node01"]);

        out.clear();
        assert!(!expand_slurm_hostlist_part("node[01-10]", 3, &mut out));
        assert!(!expand_slurm_hostlist_part("node[a,b,c]", 2, &mut out));

        out.clear();
        assert!(!expand_slurm_hostlist_part("node[]", 0, &mut out));
        assert!(expand_slurm_hostlist_part("node[]", 4, &mut out));
        assert_eq!(out, vec!["node[]"]);

        out.clear();
        assert!(!expand_slurm_hostlist_part("node[1][1-5]", 2, &mut out));

        // Inline `--flag=value` extraction with quotes, short-value skip, and redacted placeholder skip.
        let extracted = extract_command_secret_values(&[
            "--api-key='my-super-secret'".to_string(),
            "--token=abc".to_string(),
            "--password=<redacted>".to_string(),
            "--plain=ignored-value".to_string(),
        ]);
        assert_eq!(extracted, vec!["my-super-secret".to_string()]);
    }

    #[test]
    fn sensitive_cli_flags_and_env_needles_stay_in_parity_with_scrubbing_regexes() {
        let empty = BTreeSet::new();
        for parts in SENSITIVE_CLI_FLAG_STEMS {
            let forms: Vec<String> = if parts.len() == 1 {
                vec![parts[0].to_string()]
            } else {
                vec![parts.join("-"), parts.join("_"), parts.join("")]
            };
            for form in forms {
                for flag in [
                    format!("--{form}"),
                    format!("--ServerApp.{form}"),
                    format!("--{}", form.to_ascii_uppercase()),
                ] {
                    assert!(
                        is_sensitive_cli_flag(&flag),
                        "expected is_sensitive_cli_flag to accept {flag}"
                    );
                    let secret = "super-secret-value-123";
                    assert_eq!(
                        extract_command_secret_values(&[flag.clone(), secret.to_string()]),
                        vec![secret.to_string()],
                        "space-separated extraction failed for {flag}"
                    );
                    assert_eq!(
                        extract_command_secret_values(&[format!("{flag}={secret}")]),
                        vec![secret.to_string()],
                        "equals-separated extraction failed for {flag}"
                    );

                    let mut redactor = PublishRedactor::new();
                    let (space_scrubbed, space_hits) =
                        redactor.scrub_text(&format!("cmd {flag} {secret}"), &empty);
                    assert!(
                        space_hits > 0
                            && !space_scrubbed.contains(secret)
                            && space_scrubbed.contains("<redacted>"),
                        "regex scrubbing missed space-separated {flag}: {space_scrubbed}"
                    );
                    let (eq_scrubbed, eq_hits) =
                        redactor.scrub_text(&format!("cmd {flag}={secret}"), &empty);
                    assert!(
                        eq_hits > 0
                            && !eq_scrubbed.contains(secret)
                            && eq_scrubbed.contains("<redacted>"),
                        "regex scrubbing missed equals-separated {flag}: {eq_scrubbed}"
                    );
                }
            }
        }

        for non_sensitive in [
            "-token",
            "--api--key",
            "--api-_key",
            "--token-count",
            "--model-name",
            "--plain-flag",
        ] {
            assert!(
                !is_sensitive_cli_flag(non_sensitive),
                "unexpectedly flagged {non_sensitive}"
            );
            let value = "harmless-arg-value";
            let mut redactor = PublishRedactor::new();
            let (scrubbed, hits) =
                redactor.scrub_text(&format!("cmd {non_sensitive} {value}"), &empty);
            assert!(
                hits == 0 && scrubbed.contains(value),
                "cli flag scrubbing over-redacted {non_sensitive}: {scrubbed}"
            );
            let eq_sample = format!("cmd {non_sensitive}={value}");
            assert!(
                credential_regexes()
                    .iter()
                    .filter(|rule| rule.name == "cli_credential_flag_scrubbing")
                    .all(|rule| !rule.regex.is_match(&eq_sample)),
                "cli_credential_flag_scrubbing over-matched {eq_sample}"
            );
        }

        // Every needle exported from `domain::SENSITIVE_NAME_NEEDLES` must be
        // scrubbed in env assignments by `PublishRedactor`.
        for needle in crate::domain::SENSITIVE_NAME_NEEDLES {
            let secret = "literal-secret-payload-999";
            let mut redactor = PublishRedactor::new();
            let (scrubbed, hits) = redactor.scrub_text(&format!("MY_{needle}={secret}"), &empty);
            assert!(
                hits > 0 && !scrubbed.contains(secret) && scrubbed.contains("<redacted>"),
                "env scrubbing missed needle {needle}: {scrubbed}"
            );
        }
    }
}
