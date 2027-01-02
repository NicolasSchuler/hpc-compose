//! Deterministic publish-safe redactor, pseudonymizer, and summary counts.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::hostlist::expand_slurm_hostlist;
use super::patterns::{
    RedactKind, SbatchDirectiveAction, could_overlap_numeric_or_timestamp, credential_regexes,
    credential_rule_might_match, is_plain_numeric, is_rfc3339_timestamp, replace_all_counting,
    replace_path_prefix, replace_tokens_single_pass, sbatch_directive_regexes,
    sensitive_env_assignment_regexes, user_path_prefix_regex,
};
use super::secrets::{
    MIN_SUBSTRING_REDACTION_LEN, REDACTED_PATH_PLACEHOLDER, REDACTED_PLACEHOLDER,
    replace_secret_substrings_with_sorted,
};

/// System-wide mount prefixes that are too generic to register as exact
/// sensitive path roots.
const IGNORED_SYSTEM_PATH_ROOTS: &[&str] = &[
    "/tmp",
    "/var",
    "/var/tmp",
    "/usr",
    "/opt",
    "/etc",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/dev",
    "/proc",
    "/sys",
    "/home",
    "/Users",
    "/scratch",
    "/work",
    "/lustre",
    "/gpfs",
    "/project",
    "/projects",
];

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

/// Lazily sorted set of registered sensitive path roots (longest-first).
#[derive(Debug, Default)]
struct CachedPathRoots {
    roots: BTreeSet<String>,
    sorted: Vec<String>,
    dirty: bool,
}

impl CachedPathRoots {
    fn insert(&mut self, root: String) {
        if self.roots.insert(root) {
            self.dirty = true;
        }
    }

    fn is_empty(&self) -> bool {
        self.roots.is_empty()
    }

    fn sorted(&mut self) -> &[String] {
        if self.dirty {
            self.sorted = self.roots.iter().cloned().collect();
            self.sorted.sort_by_key(|p| Reverse(p.len()));
            self.dirty = false;
        }
        &self.sorted
    }
}

/// Lazily sorted table of registered exact token replacements (longest-first).
#[derive(Debug, Default)]
struct CachedExactReplacements {
    entries: Vec<(String, String, &'static str)>,
    dirty: bool,
    has_numeric_or_ts: bool,
}

impl CachedExactReplacements {
    fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    fn ensure_sorted(
        &mut self,
        gpu_uuids: &BTreeMap<String, String>,
        hostnames: &BTreeMap<String, String>,
        identifiers: &BTreeMap<(RedactKind, String), String>,
    ) {
        if !self.dirty {
            return;
        }
        self.entries.clear();
        for (raw, pseudo) in gpu_uuids {
            if raw.len() >= MIN_SUBSTRING_REDACTION_LEN && raw != pseudo {
                self.entries
                    .push((raw.clone(), pseudo.clone(), "gpu_uuid_pseudonymization"));
            }
        }
        for (raw, pseudo) in hostnames {
            if raw.len() >= MIN_SUBSTRING_REDACTION_LEN && raw != pseudo {
                self.entries
                    .push((raw.clone(), pseudo.clone(), "hostname_pseudonymization"));
            }
        }
        for ((_, raw), pseudo) in identifiers {
            if raw.len() >= MIN_SUBSTRING_REDACTION_LEN && raw != pseudo {
                self.entries.push((
                    raw.clone(),
                    pseudo.clone(),
                    "site_identifier_pseudonymization",
                ));
            }
        }
        self.entries.sort_by_key(|(raw, _, _)| Reverse(raw.len()));
        self.has_numeric_or_ts = self
            .entries
            .iter()
            .any(|(raw, _, _)| could_overlap_numeric_or_timestamp(raw));
        self.dirty = false;
    }
}

/// Lazily sorted cache of known secret substrings for the last non-empty
/// `known_secrets` set.
#[derive(Debug, Default)]
struct CachedSecretNeedles {
    source: BTreeSet<String>,
    sorted: Vec<String>,
    has_numeric_or_ts: bool,
    initialized: bool,
}

impl CachedSecretNeedles {
    fn sync(&mut self, known_secrets: &BTreeSet<String>) {
        if known_secrets.is_empty() {
            return;
        }
        if self.initialized && self.source == *known_secrets {
            return;
        }
        self.source = known_secrets.clone();
        self.sorted = known_secrets
            .iter()
            .filter(|secret| {
                secret.len() >= MIN_SUBSTRING_REDACTION_LEN
                    && secret.as_str() != REDACTED_PLACEHOLDER
            })
            .cloned()
            .collect();
        self.sorted.sort_by_key(|secret| Reverse(secret.len()));
        self.has_numeric_or_ts = self
            .sorted
            .iter()
            .any(|secret| could_overlap_numeric_or_timestamp(secret));
        self.initialized = true;
    }
}

/// Scrubbing counters and applied rule names accumulated across one export.
#[derive(Debug, Default)]
struct ScrubStats {
    paths_scrubbed: usize,
    secret_values_scrubbed: usize,
    credential_patterns_scrubbed: usize,
    rules_applied: BTreeSet<&'static str>,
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
    path_roots: CachedPathRoots,
    exact_replacements: CachedExactReplacements,
    secret_needles: CachedSecretNeedles,
    stats: ScrubStats,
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
        if trimmed.len() < 4 || IGNORED_SYSTEM_PATH_ROOTS.contains(&trimmed) {
            return;
        }
        self.path_roots.insert(trimmed.to_string());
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
        self.exact_replacements.mark_dirty();
        self.stats.rules_applied.insert("hostname_pseudonymization");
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
        self.exact_replacements.mark_dirty();
        self.stats.rules_applied.insert("gpu_uuid_pseudonymization");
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
        self.exact_replacements.mark_dirty();
        self.stats
            .rules_applied
            .insert("site_identifier_pseudonymization");
        pseudonym
    }

    /// Records a host path scrub whenever `raw` differs from `replacement`.
    pub(crate) fn scrub_path_value(&mut self, raw: &str, replacement: &str) -> String {
        if raw.trim() != replacement {
            self.stats.paths_scrubbed += 1;
            self.stats.rules_applied.insert("host_path_scrubbing");
        }
        replacement.to_string()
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
            self.stats.secret_values_scrubbed += 1;
            self.stats.rules_applied.insert("known_secret_scrubbing");
            return (REDACTED_PLACEHOLDER.to_string(), 1);
        }

        self.secret_needles.sync(known_secrets);
        self.exact_replacements
            .ensure_sorted(&self.gpu_uuids, &self.hostnames, &self.identifiers);

        // Fast path: plain numeric values and RFC 3339 timestamps cannot match
        // `#SBATCH`, credential patterns, inline env assignments, or filesystem
        // paths. Skip regex passes unless a known secret or registered raw token
        // could overlap their character alphabet.
        let secrets_may_overlap_num_ts =
            !known_secrets.is_empty() && self.secret_needles.has_numeric_or_ts;
        if !secrets_may_overlap_num_ts
            && !self.exact_replacements.has_numeric_or_ts
            && (is_plain_numeric(text) || is_rfc3339_timestamp(text))
        {
            return (text.to_string(), 0);
        }

        let mut out = Cow::Borrowed(text);
        let mut changes = 0usize;

        if !known_secrets.is_empty() {
            changes += self.scrub_known_secret_substrings(&mut out);
        }

        let has_sbatch = out.contains("#SBATCH");
        if has_sbatch {
            changes += self.scrub_sbatch_directives(&mut out);
        }

        if out.len() >= 8 {
            changes += self.scrub_credential_patterns(&mut out);
        }

        if out.contains('=') {
            changes += self.scrub_sensitive_env_assignments(&mut out);
        }

        if out.contains('/') {
            changes += self.scrub_host_paths(&mut out);
        }

        changes += self.scrub_registered_tokens(&mut out, has_sbatch);

        (out.into_owned(), changes)
    }

    /// Pass 1b: known secret substrings (single-pass longest-first, never
    /// re-redacting existing `<redacted>` placeholders).
    fn scrub_known_secret_substrings(&mut self, out: &mut Cow<'_, str>) -> usize {
        if let Some((replaced, secret_hits)) =
            replace_secret_substrings_with_sorted(out, &self.secret_needles.sorted)
        {
            *out = Cow::Owned(replaced);
            self.stats.secret_values_scrubbed += secret_hits;
            self.stats.rules_applied.insert("known_secret_scrubbing");
            secret_hits
        } else {
            0
        }
    }

    /// Pass 2: `#SBATCH` site directives (account, partition, qos, reservation,
    /// mail-user, chdir, output, error, nodelist, exclude, constraint).
    fn scrub_sbatch_directives(&mut self, out: &mut Cow<'_, str>) -> usize {
        let mut changes = 0usize;
        for (action, re) in sbatch_directive_regexes() {
            let mut local_hits = 0usize;
            let replaced = re.replace_all(out, |caps: &regex::Captures<'_>| {
                local_hits += 1;
                let prefix = caps.get(1).map_or("", |m| m.as_str());
                let val = caps.get(2).map_or("", |m| m.as_str());
                let replacement = match action {
                    SbatchDirectiveAction::Pseudonymize(kind) => {
                        self.pseudonymize_identifier(*kind, val)
                    }
                    SbatchDirectiveAction::Nodelist => self.pseudonymize_nodelist(val),
                    SbatchDirectiveAction::RedactPath => {
                        self.stats.paths_scrubbed += 1;
                        self.stats.rules_applied.insert("host_path_scrubbing");
                        REDACTED_PATH_PLACEHOLDER.to_string()
                    }
                    SbatchDirectiveAction::RedactValue(rule_name) => {
                        self.stats.credential_patterns_scrubbed += 1;
                        self.stats.rules_applied.insert(rule_name);
                        REDACTED_PLACEHOLDER.to_string()
                    }
                };
                format!("{prefix}{replacement}")
            });
            if local_hits > 0 {
                *out = Cow::Owned(replaced.into_owned());
                changes += local_hits;
            }
        }
        changes
    }

    /// Pass 3: credential and token patterns (including CLI flags such as
    /// `--ServerApp.token <hex>`), scanning once per matching rule.
    fn scrub_credential_patterns(&mut self, out: &mut Cow<'_, str>) -> usize {
        let mut changes = 0usize;
        for rule in credential_regexes() {
            if !credential_rule_might_match(rule.trigger, out) {
                continue;
            }
            if let Some((replaced, count)) =
                replace_all_counting(&rule.regex, out, rule.replacement)
            {
                *out = Cow::Owned(replaced);
                self.stats.credential_patterns_scrubbed += count;
                self.stats.rules_applied.insert(rule.name);
                changes += count;
            }
        }
        changes
    }

    /// Pass 4: sensitive inline env assignments (single-quoted, double-quoted,
    /// and unquoted `KEY=VALUE` entries matching `domain::SENSITIVE_NAME_NEEDLES`).
    fn scrub_sensitive_env_assignments(&mut self, out: &mut Cow<'_, str>) -> usize {
        let mut changes = 0usize;
        for (re, replacement) in sensitive_env_assignment_regexes() {
            if let Some((replaced, env_hits)) = replace_all_counting(re, out, replacement) {
                *out = Cow::Owned(replaced);
                self.stats.credential_patterns_scrubbed += env_hits;
                self.stats
                    .rules_applied
                    .insert("sensitive_env_assignment_scrubbing");
                changes += env_hits;
            }
        }
        changes
    }

    /// Pass 5: registered exact host path roots (5a) followed by anchored user
    /// home and cluster scratch path prefixes (5b).
    fn scrub_host_paths(&mut self, out: &mut Cow<'_, str>) -> usize {
        let mut changes = 0usize;
        if !self.path_roots.is_empty() {
            for root in self.path_roots.sorted() {
                if !out.contains(root.as_str()) {
                    continue;
                }
                let (replaced, count) = replace_path_prefix(out, root, REDACTED_PATH_PLACEHOLDER);
                if count > 0 {
                    *out = Cow::Owned(replaced);
                    self.stats.paths_scrubbed += count;
                    self.stats.rules_applied.insert("host_path_scrubbing");
                    changes += count;
                }
            }
        }

        if let Some((replaced, path_hits)) =
            replace_all_counting(user_path_prefix_regex(), out, "${1}<redacted-path>")
        {
            *out = Cow::Owned(replaced);
            self.stats.paths_scrubbed += path_hits;
            self.stats.rules_applied.insert("host_path_scrubbing");
            changes += path_hits;
        }
        changes
    }

    /// Pass 6: single-pass token-boundary replacement of registered raw GPU
    /// UUIDs, hostnames, and site identifiers (longest-first).
    fn scrub_registered_tokens(&mut self, out: &mut Cow<'_, str>, has_sbatch: bool) -> usize {
        self.exact_replacements
            .ensure_sorted(&self.gpu_uuids, &self.hostnames, &self.identifiers);
        let entries = &self.exact_replacements.entries;
        if entries.is_empty() || !entries.iter().any(|(raw, _, _)| out.contains(raw.as_str())) {
            return 0;
        }

        // The `#SBATCH` values rewritten in pass 2 are already aliases or
        // placeholders; a raw name that happens to equal one of them must
        // not map it a second time.
        let mut rewritten_directive_values: Vec<Range<usize>> = if has_sbatch {
            sbatch_directive_regexes()
                .iter()
                .flat_map(|(_, re)| re.captures_iter(out))
                .filter_map(|caps| caps.get(2).map(|value| value.range()))
                .collect()
        } else {
            Vec::new()
        };
        rewritten_directive_values.sort_by_key(|range| range.start);
        let (replaced, hit_rules) =
            replace_tokens_single_pass(out, entries, &rewritten_directive_values);
        if hit_rules.is_empty() {
            return 0;
        }
        *out = Cow::Owned(replaced);
        let count = hit_rules.len();
        for rule in hit_rules {
            self.stats.rules_applied.insert(rule);
        }
        count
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
            paths_scrubbed: self.stats.paths_scrubbed,
            secret_values_scrubbed: self.stats.secret_values_scrubbed,
            credential_patterns_scrubbed: self.stats.credential_patterns_scrubbed,
            rules_applied: self
                .stats
                .rules_applied
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        }
    }
}
