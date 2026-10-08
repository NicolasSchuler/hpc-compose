//! Catalog-coded rules.
//!
//! Findings are coded by the entry of the Slurm job-script anti-pattern catalog
//! they detect (`AP-C03`), so every finding can name its failure mechanism, its
//! consequences, the catalog's best practice and the cases where it is benign.
//! The catalog is generated into `catalog.json` by
//! `scripts/generate_rule_catalog.py`. The former `HPC001`-`HPC014` codes stay
//! valid as aliases; rules with no catalog entry keep an `HPC` code.
//!
//! Selection works like ruff's `select`/`ignore`: a selector names a catalog
//! entry, a mechanism node (`M1`, `M1.2`, `M1.2.4`), a script element (`AP-B`),
//! a consequence (`F1`-`F8`), a detectability tier (`T1`-`T5`), a legacy code,
//! or `ALL`. The most specific matching selector decides; on a tie, ignore wins.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

pub(crate) use crate::context::LintSettings;
use crate::context::RuleSeverity;
use crate::lint::LintLevel;

pub(crate) mod checks;

const CATALOG_JSON: &str = include_str!("catalog.json");

/// One catalog entry, as embedded from the anti-pattern catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct CatalogEntry {
    /// Catalog identifier, for example `AP-C03`.
    pub id: String,
    /// Short name of the anti-pattern.
    pub name: String,
    /// Script element letter (`A` directives ... `J` hygiene).
    pub element: String,
    /// Position in the failure-mechanism hierarchy.
    pub mechanism: Mechanism,
    /// Consequence codes (`F1` failure ... `F8` security).
    pub consequences: Vec<String>,
    /// Detectability tier (`T1` script text ... `T5` intent).
    pub tier: String,
    /// Whether sources disagree on whether this is a problem.
    pub conflict: bool,
    /// Whether the entry's scope is borderline for job scripts.
    pub borderline: bool,
    /// What the anti-pattern looks like.
    pub symptom: String,
    /// The catalog's best practice.
    pub practice: String,
    /// When the pattern is benign, if the sources say so.
    pub benign: Option<String>,
    /// How hpc-compose can assess the entry (prevented, definite, strong,
    /// profile, raw-only, runtime, not-safe).
    pub assessability: String,
}

/// Failure-mechanism hierarchy position of a catalog entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct Mechanism {
    pub root: String,
    pub root_name: String,
    pub category: String,
    pub category_name: String,
    pub group: String,
    pub group_name: String,
}

/// Catalog context attached to a finding so it can be read without the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct RuleInfo {
    /// Catalog name of the anti-pattern.
    pub name: String,
    /// Mechanism group, for example `M1.2.1`.
    pub mechanism: String,
    /// Name of the mechanism group.
    pub mechanism_name: String,
    /// Consequence codes.
    pub consequences: Vec<String>,
    /// The catalog's best practice.
    pub practice: String,
    /// When the pattern is benign, if the sources say so.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benign: Option<String>,
}

/// All embedded catalog entries, sorted by identifier.
pub(crate) fn catalog() -> &'static [CatalogEntry] {
    static CATALOG: OnceLock<Vec<CatalogEntry>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        serde_json::from_str(CATALOG_JSON).expect("embedded rule catalog is valid JSON")
    })
}

/// Looks up a catalog entry by identifier (`AP-C03`).
pub(crate) fn catalog_entry(id: &str) -> Option<&'static CatalogEntry> {
    let catalog = catalog();
    catalog
        .binary_search_by(|entry| entry.id.as_str().cmp(id))
        .ok()
        .map(|index| &catalog[index])
}

/// Catalog context for a finding code, when the code is a catalog entry.
pub(crate) fn rule_info(code: &str) -> Option<RuleInfo> {
    catalog_entry(code).map(|entry| RuleInfo {
        name: entry.name.clone(),
        mechanism: entry.mechanism.group.clone(),
        mechanism_name: entry.mechanism.group_name.clone(),
        consequences: entry.consequences.clone(),
        practice: entry.practice.clone(),
        benign: entry.benign.clone(),
    })
}

/// Legacy lint codes that map to exactly one catalog entry. `HPC900` is split
/// per cluster-profile warning by its producer; `HPC003` and `HPC006` have no
/// catalog entry and keep their codes.
const LEGACY_ALIASES: &[(&str, &str)] = &[
    ("HPC001", "AP-F25"),
    ("HPC002", "AP-B07"),
    ("HPC004", "AP-I06"),
    ("HPC005", "AP-I06"),
    ("HPC007", "AP-H14"),
    ("HPC008", "AP-D11"),
    ("HPC009", "AP-B05"),
    ("HPC010", "AP-D22"),
    ("HPC011", "AP-E26"),
    ("HPC012", "AP-D27"),
    ("HPC013", "AP-F25"),
    ("HPC014", "AP-A11"),
];

/// Codes of rules with no catalog entry.
const INTERNAL_CODES: &[&str] = &["HPC003", "HPC006", "HPC900"];

/// The catalog code a legacy code stands for, when it maps to one entry.
pub(crate) fn canonical_code(code: &str) -> Option<&'static str> {
    LEGACY_ALIASES
        .iter()
        .find(|(legacy, _)| *legacy == code)
        .map(|(_, canonical)| *canonical)
}

fn is_known_legacy_code(code: &str) -> bool {
    INTERNAL_CODES.contains(&code) || LEGACY_ALIASES.iter().any(|(legacy, _)| *legacy == code)
}

/// The identity of one finding that selectors match against.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FindingKey<'a> {
    /// Canonical code (`AP-B05`, or an internal `HPC` code).
    pub code: &'a str,
    /// The pre-catalog code, when the finding has one.
    pub legacy_code: Option<&'a str>,
}

impl FindingKey<'_> {
    fn entry(&self) -> Option<&'static CatalogEntry> {
        catalog_entry(self.code)
    }
}

/// One parsed selector.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Selector {
    All,
    Code(String),
    Element(String),
    Mechanism(Vec<String>),
    Consequence(String),
    Tier(String),
}

impl Selector {
    fn parse(raw: &str) -> Result<Self> {
        let value = raw.trim();
        if value.eq_ignore_ascii_case("ALL") {
            return Ok(Self::All);
        }
        let upper = value.to_ascii_uppercase();
        if let Some(letter) = upper.strip_prefix("AP-")
            && letter.len() == 1
            && ("A"..="J").contains(&letter)
        {
            return Ok(Self::Element(letter.to_string()));
        }
        if upper.starts_with("AP-") {
            if catalog_entry(&upper).is_none() {
                bail!("unknown rule selector '{raw}': no catalog entry {upper}");
            }
            return Ok(Self::Code(upper));
        }
        if upper.starts_with("HPC") {
            if !is_known_legacy_code(&upper) {
                bail!("unknown rule selector '{raw}': no hpc-compose rule {upper}");
            }
            return Ok(Self::Code(upper));
        }
        if let Some(rest) = upper.strip_prefix('M') {
            let parts = rest.split('.').map(str::to_string).collect::<Vec<_>>();
            let known = catalog().iter().any(|entry| {
                let group = entry.mechanism.group.trim_start_matches('M');
                mechanism_prefix_matches(&parts, group)
            });
            if parts.len() > 3 || parts.iter().any(|part| part.parse::<u32>().is_err()) || !known {
                bail!("unknown rule selector '{raw}': no mechanism node {upper}");
            }
            return Ok(Self::Mechanism(parts));
        }
        if let Some(number) = upper.strip_prefix('F')
            && matches!(number, "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8")
        {
            return Ok(Self::Consequence(upper));
        }
        if let Some(number) = upper.strip_prefix('T')
            && matches!(number, "1" | "2" | "3" | "4" | "5")
        {
            return Ok(Self::Tier(upper));
        }
        bail!(
            "unknown rule selector '{raw}'; use ALL, a catalog id (AP-C03), an element (AP-C), a mechanism node (M1.2), a consequence (F1-F8), a tier (T1-T5) or a legacy code (HPC009)"
        )
    }

    /// Higher is more specific; the most specific matching selector decides.
    fn specificity(&self) -> u8 {
        match self {
            Self::Code(_) => 100,
            Self::Mechanism(parts) => 20 + 10 * parts.len() as u8,
            Self::Element(_) => 15,
            Self::Consequence(_) => 10,
            Self::Tier(_) => 5,
            Self::All => 0,
        }
    }

    fn matches(&self, key: &FindingKey<'_>) -> bool {
        match self {
            Self::All => true,
            Self::Code(code) => key.code == code || key.legacy_code == Some(code.as_str()),
            Self::Element(letter) => key.entry().is_some_and(|entry| entry.element == *letter),
            Self::Mechanism(parts) => key.entry().is_some_and(|entry| {
                mechanism_prefix_matches(parts, entry.mechanism.group.trim_start_matches('M'))
            }),
            Self::Consequence(code) => key
                .entry()
                .is_some_and(|entry| entry.consequences.contains(code)),
            Self::Tier(tier) => key.entry().is_some_and(|entry| entry.tier == *tier),
        }
    }
}

/// `["1", "2"]` matches group `1.2.4` but not `1.20.4` or `11.2.4`.
fn mechanism_prefix_matches(parts: &[String], group: &str) -> bool {
    let group_parts = group.split('.').collect::<Vec<_>>();
    parts.len() <= group_parts.len()
        && parts
            .iter()
            .zip(&group_parts)
            .all(|(selector, part)| selector == part)
}

/// Resolved rule selection, ready to filter and grade findings.
#[derive(Debug, Clone)]
pub(crate) struct RuleSelection {
    select: Vec<Selector>,
    ignore: Vec<Selector>,
    severity: Vec<(Selector, LintLevel)>,
    per_service_ignores: BTreeMap<String, Vec<Selector>>,
}

impl Default for RuleSelection {
    fn default() -> Self {
        Self {
            select: vec![Selector::All],
            ignore: Vec::new(),
            severity: Vec::new(),
            per_service_ignores: BTreeMap::new(),
        }
    }
}

fn parse_all(values: &[String]) -> Result<Vec<Selector>> {
    values.iter().map(|value| Selector::parse(value)).collect()
}

impl RuleSelection {
    /// Builds the selection from settings plus command-line `--select`, which
    /// replaces the configured `select`, and `--ignore`, which extends `ignore`.
    /// Selection from project `[lint]` settings alone, for commands without
    /// rule flags (preflight and the launch paths).
    pub(crate) fn from_settings(settings: &LintSettings) -> Result<Self> {
        Self::new(settings, &[], &[])
    }

    pub(crate) fn new(
        settings: &LintSettings,
        cli_select: &[String],
        cli_ignore: &[String],
    ) -> Result<Self> {
        let mut select = if !cli_select.is_empty() {
            parse_all(cli_select)?
        } else if let Some(select) = &settings.select {
            parse_all(select)?
        } else {
            vec![Selector::All]
        };
        select.extend(parse_all(&settings.extend_select)?);
        let mut ignore = parse_all(&settings.ignore)?;
        ignore.extend(parse_all(cli_ignore)?);
        let severity = settings
            .severity
            .iter()
            .map(|(selector, level)| {
                let level = match level {
                    RuleSeverity::Warning => LintLevel::Warning,
                    RuleSeverity::Error => LintLevel::Error,
                };
                Ok((Selector::parse(selector)?, level))
            })
            .collect::<Result<Vec<_>>>()?;
        let per_service_ignores = settings
            .per_service_ignores
            .iter()
            .map(|(service, selectors)| Ok((service.clone(), parse_all(selectors)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        Ok(Self {
            select,
            ignore,
            severity,
            per_service_ignores,
        })
    }

    /// Whether a finding is reported. The most specific matching selector
    /// decides; an ignore wins a tie.
    pub(crate) fn is_enabled(&self, key: &FindingKey<'_>, service: Option<&str>) -> bool {
        let best = |selectors: &[Selector]| {
            selectors
                .iter()
                .filter(|selector| selector.matches(key))
                .map(Selector::specificity)
                .max()
        };
        let Some(selected) = best(&self.select) else {
            return false;
        };
        let service_ignore = service
            .and_then(|service| self.per_service_ignores.get(service))
            .and_then(|selectors| best(selectors));
        match best(&self.ignore).max(service_ignore) {
            Some(ignored) => selected > ignored,
            None => true,
        }
    }

    /// The configured severity, or `default` when no override matches.
    pub(crate) fn level(&self, key: &FindingKey<'_>, default: LintLevel) -> LintLevel {
        self.severity
            .iter()
            .filter(|(selector, _)| selector.matches(key))
            .max_by_key(|(selector, _)| selector.specificity())
            .map_or(default, |(_, level)| *level)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(code: &'static str, legacy_code: Option<&'static str>) -> FindingKey<'static> {
        FindingKey { code, legacy_code }
    }

    #[test]
    fn embedded_catalog_is_sorted_and_complete() {
        let catalog = catalog();
        assert!(catalog.len() >= 399, "{}", catalog.len());
        assert!(catalog.windows(2).all(|pair| pair[0].id < pair[1].id));
        let entry = catalog_entry("AP-C03").expect("AP-C03");
        assert_eq!(entry.mechanism.group, "M1.2.1");
        assert!(entry.consequences.contains(&"F5".to_string()));
    }

    #[test]
    fn every_legacy_alias_points_to_a_catalog_entry() {
        for (legacy, canonical) in LEGACY_ALIASES {
            assert!(
                catalog_entry(canonical).is_some(),
                "{legacy} -> {canonical}"
            );
        }
        assert_eq!(canonical_code("HPC009"), Some("AP-B05"));
        assert_eq!(canonical_code("HPC006"), None);
    }

    #[test]
    fn most_specific_selector_decides_and_ignore_wins_ties() {
        let settings = LintSettings {
            select: Some(vec!["M1".into()]),
            ignore: vec!["M1.2".into(), "AP-B05".into()],
            ..LintSettings::default()
        };
        let selection = RuleSelection::new(&settings, &[], &[]).expect("selection");
        // AP-C03 (M1.2.1) is ignored by the more specific M1.2.
        assert!(!selection.is_enabled(&key("AP-C03", None), None));
        // AP-A04 (M1.1.2) stays selected by M1.
        assert!(selection.is_enabled(&key("AP-A04", None), None));
        // AP-B05 is ignored by its own code.
        assert!(!selection.is_enabled(&key("AP-B05", Some("HPC009")), None));
        // Outside M1 nothing is selected.
        assert!(!selection.is_enabled(&key("AP-I06", Some("HPC004")), None));

        let reselect = LintSettings {
            ignore: vec!["M1.2".into()],
            extend_select: vec!["AP-C03".into()],
            ..LintSettings::default()
        };
        let selection = RuleSelection::new(&reselect, &[], &[]).expect("selection");
        assert!(selection.is_enabled(&key("AP-C03", None), None));
        assert!(!selection.is_enabled(&key("AP-A10", None), None));
    }

    #[test]
    fn legacy_codes_elements_consequences_and_services_select_findings() {
        let selection = RuleSelection::new(
            &LintSettings {
                per_service_ignores: BTreeMap::from([("sidecar".into(), vec!["HPC004".into()])]),
                ..LintSettings::default()
            },
            &["AP-I".into(), "F4".into()],
            &["T5".into()],
        )
        .expect("selection");
        assert!(selection.is_enabled(&key("AP-I06", Some("HPC004")), Some("app")));
        assert!(!selection.is_enabled(&key("AP-I06", Some("HPC004")), Some("sidecar")));
        // HPC005 shares AP-I06 but is not named by the per-service legacy ignore.
        assert!(selection.is_enabled(&key("AP-I06", Some("HPC005")), Some("sidecar")));
        // Internal codes have no catalog context, so only code selectors match.
        assert!(!selection.is_enabled(&key("HPC006", Some("HPC006")), None));
    }

    #[test]
    fn severity_overrides_use_the_most_specific_selector() {
        let selection = RuleSelection::new(
            &LintSettings {
                severity: BTreeMap::from([
                    ("M3.3".into(), RuleSeverity::Error),
                    ("AP-D27".into(), RuleSeverity::Warning),
                ]),
                ..LintSettings::default()
            },
            &[],
            &[],
        )
        .expect("selection");
        assert_eq!(
            selection.level(&key("AP-D30", None), LintLevel::Warning),
            LintLevel::Error
        );
        assert_eq!(
            selection.level(&key("AP-D27", None), LintLevel::Warning),
            LintLevel::Warning
        );
        assert_eq!(
            selection.level(&key("AP-A11", None), LintLevel::Warning),
            LintLevel::Warning
        );
    }

    #[test]
    fn unknown_selectors_are_rejected() {
        for raw in [
            "AP-Z99", "AP-C99", "M9", "M1.2.99", "F9", "T6", "HPC999", "cpu",
        ] {
            assert!(Selector::parse(raw).is_err(), "{raw}");
        }
        for raw in [
            "all", "ap-c03", "AP-C", "M1", "M1.2", "M1.2.1", "F4", "T1", "HPC009",
        ] {
            assert!(Selector::parse(raw).is_ok(), "{raw}");
        }
    }
}
