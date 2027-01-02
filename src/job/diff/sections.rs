//! Shared comparison section builders unifying pairwise and N-way matrix diffs over `&[RunView]`.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::job::model::{
    RESOURCE_FIELDS, SERVICE_RESOURCE_FIELDS, SubmissionRecord, public_config_value,
    public_image_reference,
};
use crate::job::provenance::JobProvenance;
use crate::job::telemetry::HostFacts;

use super::spec_diff::{is_redacted_fingerprint_token, snapshot_is_publish_redacted};
use super::{JobDiffChange, JobDiffSide, JobMatrixRow};

/// Canonical ordering of normalized compute-host comparison paths.
const HOST_FIELD_ORDER: &[&str] = &[
    "host.gpu_model",
    "host.gpu_count",
    "host.gpu_vendor",
    "host.gpu_driver",
    "host.gpu_memory_mib",
    "host.gpu_mig_mode",
    "host.gpu_mig_profile",
    "host.node_count",
    "host.nodelist",
    "host.arch",
    "host.kernel",
    "host.slurm_version",
    "host.runtime_backend",
    "host.runtime_version",
];

const HARDWARE_CONFOUNDER_HOST_PATHS: &[&str] = &[
    "host.gpu_model",
    "host.gpu_count",
    "host.gpu_driver",
    "host.gpu_memory_mib",
    "host.gpu_mig_mode",
    "host.gpu_mig_profile",
    "host.node_count",
    "host.arch",
];

/// Borrowed view of one run shared across pairwise and matrix section builders.
pub(super) struct RunView<'a> {
    pub(super) record: &'a SubmissionRecord,
    pub(super) side: &'a JobDiffSide,
    pub(super) config: Option<&'a Value>,
    pub(super) host_facts: Option<&'a HostFacts>,
}

/// Redaction masking rule applied when projecting raw comparison cells into
/// pairwise (`<redacted>`) or matrix (`<redacted 1>`, `<redacted 2>`, ...) rows.
pub(super) enum MaskPolicy {
    None,
    Provenance,
    Config { segments: Vec<String> },
}

/// Section row emitted by unified `&[RunView]` builders prior to pairwise or
/// matrix projection.
pub(super) struct SectionRow {
    pub(super) section: &'static str,
    pub(super) path: String,
    pub(super) values: Vec<Option<String>>,
    pub(super) mask: MaskPolicy,
}

/// Returns `true` when every cell holds the same value (so the row is dropped).
pub(super) fn collapse_identical(values: &[Option<String>]) -> bool {
    values
        .first()
        .is_none_or(|first| values.iter().all(|value| value == first))
}

fn push_section_row_if_different(
    out: &mut Vec<SectionRow>,
    section: &'static str,
    path: String,
    values: Vec<Option<String>>,
    mask: MaskPolicy,
) {
    if collapse_identical(&values) {
        return;
    }
    out.push(SectionRow {
        section,
        path,
        values,
        mask,
    });
}

fn mask_private_cells(values: &mut [Option<String>], visible: impl Fn(&str) -> bool) {
    let mut labels = BTreeMap::new();
    for cell in values.iter_mut().flatten() {
        if !visible(cell) {
            let next = labels.len() + 1;
            let index = labels.entry(std::mem::take(cell)).or_insert(next);
            *cell = format!("<redacted {index}>");
        }
    }
}

fn public_provenance_value(path: &str, value: &str) -> bool {
    path != "provenance.git.branch"
        && (!path.starts_with("provenance.image_refs.") || public_image_reference(value))
}

fn mask_pairwise_cell(value: String, path: &str, mask: &MaskPolicy) -> String {
    match mask {
        MaskPolicy::None => value,
        MaskPolicy::Provenance => {
            if public_provenance_value(path, &value) {
                value
            } else {
                crate::redaction::REDACTED_PLACEHOLDER.to_owned()
            }
        }
        MaskPolicy::Config { segments } => {
            let seg_refs: Vec<&str> = segments.iter().map(String::as_str).collect();
            if public_config_value(&seg_refs, &value) || is_redacted_fingerprint_token(&value) {
                value
            } else {
                crate::redaction::REDACTED_PLACEHOLDER.to_owned()
            }
        }
    }
}

/// Converts 2-column [`SectionRow`] values into pairwise [`JobDiffChange`]
/// entries using pairwise `<redacted>` masking.
pub(super) fn into_pairwise_changes(rows: Vec<SectionRow>) -> Vec<JobDiffChange> {
    rows.into_iter()
        .filter_map(|row| {
            let mut it = row.values.into_iter();
            let left = it.next()?;
            let right = it.next()?;
            let path = row.path;
            let mask = row.mask;
            Some(JobDiffChange {
                left: left.map(|v| mask_pairwise_cell(v, &path, &mask)),
                right: right.map(|v| mask_pairwise_cell(v, &path, &mask)),
                path,
            })
        })
        .collect()
}

/// Projects [`SectionRow`] values into [`JobMatrixRow`] entries using indexed
/// `<redacted N>` masking that preserves equality grouping across runs.
pub(super) fn into_matrix_rows(rows: Vec<SectionRow>, out: &mut Vec<JobMatrixRow>) {
    for mut row in rows {
        match &row.mask {
            MaskPolicy::None => {}
            MaskPolicy::Provenance => {
                let path = &row.path;
                mask_private_cells(&mut row.values, |label| {
                    public_provenance_value(path, label)
                });
            }
            MaskPolicy::Config { segments } => {
                let seg_refs: Vec<&str> = segments.iter().map(String::as_str).collect();
                mask_private_cells(&mut row.values, |label| {
                    public_config_value(&seg_refs, label) || is_redacted_fingerprint_token(label)
                });
            }
        }
        out.push(JobMatrixRow {
            section: row.section.to_string(),
            path: row.path,
            values: row.values,
        });
    }
}

/// Builds outcome rows across `views`: `scheduler.state/failed`,
/// `first_failure.service/exit_code`, and per-service status/last_exit_code.
pub(super) fn outcome_rows(views: &[RunView<'_>]) -> Vec<SectionRow> {
    let mut rows = Vec::new();
    push_section_row_if_different(
        &mut rows,
        "outcome",
        "scheduler.state".to_string(),
        views
            .iter()
            .map(|view| view.side.scheduler_state.clone())
            .collect(),
        MaskPolicy::None,
    );
    push_section_row_if_different(
        &mut rows,
        "outcome",
        "scheduler.failed".to_string(),
        views
            .iter()
            .map(|view| view.side.scheduler_failed.map(|value| value.to_string()))
            .collect(),
        MaskPolicy::None,
    );
    push_section_row_if_different(
        &mut rows,
        "outcome",
        "first_failure.service".to_string(),
        views
            .iter()
            .map(|view| {
                view.side
                    .first_failure
                    .as_ref()
                    .map(|failure| failure.service.clone())
            })
            .collect(),
        MaskPolicy::None,
    );
    push_section_row_if_different(
        &mut rows,
        "outcome",
        "first_failure.exit_code".to_string(),
        views
            .iter()
            .map(|view| {
                view.side
                    .first_failure
                    .as_ref()
                    .map(|failure| failure.exit_code.to_string())
            })
            .collect(),
        MaskPolicy::None,
    );

    let services = views
        .iter()
        .flat_map(|view| {
            view.side
                .services
                .iter()
                .map(|service| service.service_name.clone())
        })
        .collect::<BTreeSet<_>>();
    for service_name in services {
        push_section_row_if_different(
            &mut rows,
            "outcome",
            format!("services.{service_name}.status"),
            views
                .iter()
                .map(|view| {
                    view.side
                        .services
                        .iter()
                        .find(|service| service.service_name == service_name)
                        .and_then(|service| service.status.clone())
                })
                .collect(),
            MaskPolicy::None,
        );
        push_section_row_if_different(
            &mut rows,
            "outcome",
            format!("services.{service_name}.last_exit_code"),
            views
                .iter()
                .map(|view| {
                    view.side
                        .services
                        .iter()
                        .find(|service| service.service_name == service_name)
                        .and_then(|service| service.last_exit_code)
                        .map(|value| value.to_string())
                })
                .collect(),
            MaskPolicy::None,
        );
    }
    rows
}

/// Builds provenance rows across `views`: tool version, git sha/dirty/branch,
/// source hash, per-service image refs/digests, wrappers, staged inputs,
/// `script_sha256`, and `lineage.parent_job_id`.
pub(super) fn provenance_rows(records: &[&SubmissionRecord]) -> Vec<SectionRow> {
    let mut rows = Vec::new();
    let provenances: Vec<Option<&JobProvenance>> = records
        .iter()
        .map(|record| record.provenance.as_ref())
        .collect();
    push_section_row_if_different(
        &mut rows,
        "provenance",
        "provenance.tool_version".to_string(),
        provenances
            .iter()
            .map(|prov| prov.map(|prov| prov.tool_version.clone()))
            .collect(),
        MaskPolicy::Provenance,
    );
    push_section_row_if_different(
        &mut rows,
        "provenance",
        "provenance.git.sha".to_string(),
        provenances
            .iter()
            .map(|prov| {
                prov.and_then(|prov| prov.git.as_ref())
                    .map(|git| git.sha.clone())
            })
            .collect(),
        MaskPolicy::Provenance,
    );
    push_section_row_if_different(
        &mut rows,
        "provenance",
        "provenance.git.dirty".to_string(),
        provenances
            .iter()
            .map(|prov| {
                prov.and_then(|prov| prov.git.as_ref())
                    .map(|git| git.dirty.to_string())
            })
            .collect(),
        MaskPolicy::Provenance,
    );
    push_section_row_if_different(
        &mut rows,
        "provenance",
        "provenance.git.branch".to_string(),
        provenances
            .iter()
            .map(|prov| {
                prov.and_then(|prov| prov.git.as_ref())
                    .and_then(|git| git.branch.clone())
            })
            .collect(),
        MaskPolicy::Provenance,
    );
    push_section_row_if_different(
        &mut rows,
        "provenance",
        "provenance.source_content_hash".to_string(),
        provenances
            .iter()
            .map(|prov| prov.and_then(|prov| prov.source_content_hash.clone()))
            .collect(),
        MaskPolicy::Provenance,
    );
    let services = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.image_refs.keys().cloned())
        .collect::<BTreeSet<_>>();
    for service in services {
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.image_refs.{service}"),
            provenances
                .iter()
                .map(|prov| prov.and_then(|prov| prov.image_refs.get(&service).cloned()))
                .collect(),
            MaskPolicy::Provenance,
        );
    }
    let digest_services = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.image_digests.keys().cloned())
        .collect::<BTreeSet<_>>();
    for service in digest_services {
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.image_digests.{service}.artifact_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.artifact_sha256.clone())
                })
                .collect(),
            MaskPolicy::Provenance,
        );
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.image_digests.{service}.registry_digest"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.registry_digest.clone())
                })
                .collect(),
            MaskPolicy::Provenance,
        );
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.image_digests.{service}.base_artifact_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.base_artifact_sha256.clone())
                })
                .collect(),
            MaskPolicy::Provenance,
        );
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.image_digests.{service}.prepare_recipe_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.image_digests.get(&service))
                        .and_then(|d| d.prepare_recipe_sha256.clone())
                })
                .collect(),
            MaskPolicy::Provenance,
        );
    }
    let wrap_services = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.service_wraps.keys().cloned())
        .collect::<BTreeSet<_>>();
    for service in wrap_services {
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.service_wraps.{service}.label"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.service_wraps.get(&service))
                        .map(|wrap| wrap.label.clone())
                })
                .collect(),
            MaskPolicy::Provenance,
        );
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.service_wraps.{service}.argv_sha256"),
            provenances
                .iter()
                .map(|prov| {
                    prov.and_then(|prov| prov.service_wraps.get(&service))
                        .map(|wrap| wrap.argv_sha256.clone())
                })
                .collect(),
            MaskPolicy::Provenance,
        );
    }
    let staged_keys = provenances
        .iter()
        .flatten()
        .flat_map(|prov| prov.staged_inputs.keys().cloned())
        .collect::<BTreeSet<_>>();
    for (index, uri) in staged_keys.into_iter().enumerate() {
        push_section_row_if_different(
            &mut rows,
            "provenance",
            format!("provenance.staged_inputs.input-{}", index + 1),
            provenances
                .iter()
                .map(|prov| prov.and_then(|prov| prov.staged_inputs.get(&uri).cloned()))
                .collect(),
            MaskPolicy::Provenance,
        );
    }
    push_section_row_if_different(
        &mut rows,
        "provenance",
        "script_sha256".to_string(),
        records
            .iter()
            .map(|record| record.script_sha256.clone())
            .collect(),
        MaskPolicy::Provenance,
    );
    push_section_row_if_different(
        &mut rows,
        "provenance",
        "lineage.parent_job_id".to_string(),
        records
            .iter()
            .map(|record| record.lineage.as_ref().map(|l| l.parent_job_id.clone()))
            .collect(),
        MaskPolicy::Provenance,
    );
    rows
}

fn distinct_joined<I>(values: I) -> Option<String>
where
    I: IntoIterator<Item = String>,
{
    let set: BTreeSet<String> = values
        .into_iter()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .collect();
    if set.is_empty() {
        None
    } else {
        Some(set.into_iter().collect::<Vec<_>>().join(", "))
    }
}

fn normalized_runtime_version(facts: &HostFacts) -> Option<String> {
    let trimmed = facts
        .runtime_version
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let is_pyxis = facts
        .runtime_backend
        .as_deref()
        .map(str::trim)
        .is_some_and(|b| b.eq_ignore_ascii_case("pyxis"));
    if is_pyxis
        && !trimmed
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("enroot"))
    {
        Some(format!("enroot {trimmed}"))
    } else {
        Some(trimmed.to_string())
    }
}

fn normalized_host_fields(facts: &HostFacts) -> BTreeMap<&'static str, Option<String>> {
    BTreeMap::from([
        (
            "host.gpu_model",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.name.clone())),
        ),
        (
            "host.gpu_count",
            (!facts.gpus.is_empty()).then(|| facts.gpus.len().to_string()),
        ),
        (
            "host.gpu_vendor",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.vendor.clone())),
        ),
        (
            "host.gpu_driver",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.driver_version.clone())),
        ),
        (
            "host.gpu_memory_mib",
            distinct_joined(
                facts
                    .gpus
                    .iter()
                    .filter_map(|g| g.memory_total_mib.map(|m| m.to_string())),
            ),
        ),
        (
            "host.gpu_mig_mode",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.mig_mode.clone())),
        ),
        (
            "host.gpu_mig_profile",
            distinct_joined(facts.gpus.iter().filter_map(|g| g.mig_profile.clone())),
        ),
        (
            "host.node_count",
            facts.node_count.map(|count| count.to_string()),
        ),
        ("host.nodelist", facts.nodelist.clone()),
        ("host.arch", facts.arch.clone()),
        ("host.kernel", facts.kernel.clone()),
        ("host.slurm_version", facts.slurm_version.clone()),
        ("host.runtime_backend", facts.runtime_backend.clone()),
        ("host.runtime_version", normalized_runtime_version(facts)),
    ])
}

/// Builds host-fact comparison rows across `views` and appends hardware
/// confounder / missing-parity notes.
pub(super) fn host_rows(views: &[RunView<'_>], notes: &mut Vec<String>) -> Vec<SectionRow> {
    let host_maps: Vec<Option<BTreeMap<&'static str, Option<String>>>> = views
        .iter()
        .map(|view| view.host_facts.map(normalized_host_fields))
        .collect();
    if host_maps.iter().all(Option::is_none) {
        return Vec::new();
    }
    let mut rows = Vec::new();
    let mut confounders = Vec::new();
    let mut missing_host_paths = Vec::new();
    for &path in HOST_FIELD_ORDER {
        let values: Vec<Option<String>> = host_maps
            .iter()
            .map(|map| map.as_ref().and_then(|m| m.get(path).cloned().flatten()))
            .collect();
        if !collapse_identical(&values) {
            if HARDWARE_CONFOUNDER_HOST_PATHS.contains(&path) {
                let distinct_present: BTreeSet<&str> =
                    values.iter().filter_map(Option::as_deref).collect();
                let has_missing = values.iter().any(Option::is_none);
                if distinct_present.len() >= 2 {
                    confounders.push(path);
                } else if has_missing && !distinct_present.is_empty() {
                    missing_host_paths.push(path);
                }
            }
            rows.push(SectionRow {
                section: "host",
                path: path.to_string(),
                values,
                mask: MaskPolicy::None,
            });
        }
    }
    if !confounders.is_empty() {
        notes.push(format!(
            "hardware confounder detected across compared runs ({})",
            confounders.join(", ")
        ));
    }
    if !missing_host_paths.is_empty() {
        notes.push(format!(
            "host facts missing on one or more compared runs; hardware parity unverified ({})",
            missing_host_paths.join(", ")
        ));
    }
    rows
}

pub(super) fn service_names(value: &Value) -> BTreeSet<String> {
    value
        .get("services")
        .and_then(Value::as_object)
        .map(|services| services.keys().cloned().collect())
        .unwrap_or_default()
}

fn push_config_section_row(
    section: &'static str,
    configs: &[Option<&Value>],
    path: &[&str],
    out: &mut Vec<SectionRow>,
) {
    let values: Vec<Option<String>> = configs
        .iter()
        .map(|config| {
            config
                .and_then(|config| get_path(config, path))
                .map(value_label)
        })
        .collect();
    if collapse_identical(&values) {
        return;
    }
    out.push(SectionRow {
        section,
        path: path.join("."),
        values,
        mask: MaskPolicy::Config {
            segments: path.iter().map(|s| (*s).to_string()).collect(),
        },
    });
}

/// Builds resource comparison rows across parsed config snapshots using
/// [`RESOURCE_FIELDS`] and [`SERVICE_RESOURCE_FIELDS`].
pub(super) fn resource_rows(configs: &[Option<&Value>]) -> Vec<SectionRow> {
    let mut rows = Vec::new();
    for path in RESOURCE_FIELDS {
        push_config_section_row("resources", configs, path, &mut rows);
    }
    let services = configs
        .iter()
        .flatten()
        .flat_map(|cfg| service_names(cfg))
        .collect::<BTreeSet<_>>();
    for service_name in services {
        for field_path in SERVICE_RESOURCE_FIELDS {
            let mut full_path = vec!["services", service_name.as_str()];
            full_path.extend(field_path.iter().copied());
            push_config_section_row("resources", configs, &full_path, &mut rows);
        }
    }
    rows
}

/// Builds config comparison rows across parsed config snapshots, optionally
/// skipping paths already surfaced in the `resources` section.
pub(super) fn config_rows(
    configs: &[Option<&Value>],
    exclude_resource_paths: Option<&BTreeSet<String>>,
) -> Vec<SectionRow> {
    let mut candidate_paths: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for index in 0..configs.len() {
        for other in (index + 1)..configs.len() {
            if let (Some(left), Some(right)) = (configs[index], configs[other]) {
                let mut current = Vec::new();
                collect_diff_json_paths(left, right, &mut current, &mut candidate_paths);
            }
        }
    }
    let mut rows = Vec::new();
    for (path, segments) in candidate_paths {
        if let Some(resource_paths) = exclude_resource_paths
            && resource_paths.iter().any(|rp| {
                path == *rp
                    || path
                        .strip_prefix(rp.as_str())
                        .is_some_and(|rest| rest.starts_with('.'))
            })
        {
            continue;
        }
        let segment_refs: Vec<&str> = segments.iter().map(String::as_str).collect();
        push_config_section_row("config", configs, &segment_refs, &mut rows);
    }
    rows
}

pub(super) fn resource_changes(left: &Value, right: &Value) -> Vec<JobDiffChange> {
    into_pairwise_changes(resource_rows(&[Some(left), Some(right)]))
}

pub(super) fn config_changes(left: &Value, right: &Value) -> Vec<JobDiffChange> {
    into_pairwise_changes(config_rows(&[Some(left), Some(right)], None))
}

#[cfg(test)]
pub(super) fn provenance_changes(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
) -> Vec<JobDiffChange> {
    into_pairwise_changes(provenance_rows(&[left, right]))
}

pub(super) fn collect_diff_json_paths(
    left: &Value,
    right: &Value,
    prefix: &mut Vec<String>,
    out: &mut BTreeMap<String, Vec<String>>,
) {
    if left == right {
        return;
    }
    match (left, right) {
        (Value::Object(left_map), Value::Object(right_map)) => {
            let keys = left_map
                .keys()
                .chain(right_map.keys())
                .cloned()
                .collect::<BTreeSet<_>>();
            for key in keys {
                prefix.push(key.clone());
                match (left_map.get(&key), right_map.get(&key)) {
                    (Some(left_child), Some(right_child)) => {
                        collect_diff_json_paths(left_child, right_child, prefix, out);
                    }
                    (Some(_), None) | (None, Some(_)) => {
                        out.entry(prefix.join("."))
                            .or_insert_with(|| prefix.clone());
                    }
                    (None, None) => {}
                }
                prefix.pop();
            }
        }
        _ => {
            out.entry(prefix.join("."))
                .or_insert_with(|| prefix.clone());
        }
    }
}

/// Collects profiler/wrapper confounder paths from differing provenance or
/// config paths (shared by pairwise and matrix comparison notes).
pub(super) fn collect_wrap_confounders<'a>(
    provenance_paths: impl Iterator<Item = &'a str>,
    config_paths: impl Iterator<Item = &'a str>,
) -> Vec<String> {
    let mut paths: BTreeSet<String> = BTreeSet::new();
    for path in provenance_paths {
        if let Some(rest) = path.strip_prefix("provenance.service_wraps.")
            && let Some((svc, _)) = rest.rsplit_once('.')
        {
            paths.insert(format!("provenance.service_wraps.{svc}"));
        }
    }
    if paths.is_empty() {
        for path in config_paths {
            if path.starts_with("services.") && path.ends_with(".wrap") {
                paths.insert(path.to_string());
            }
        }
    }
    paths.into_iter().collect()
}

/// Appends redaction-visibility and `script_sha256` divergence notes when
/// export redaction stripped fields or rendered scripts differ across runs.
pub(super) fn append_redaction_and_script_notes(
    views: &[RunView<'_>],
    has_config_diff: bool,
    has_resource_diff: bool,
    has_fingerprint_diff: bool,
    matrix_mode: bool,
    notes: &mut Vec<String>,
) {
    let any_publish_redacted = views.iter().any(|view| {
        view.config.is_some_and(|v| {
            snapshot_is_publish_redacted(v, view.record.config_snapshot_yaml.as_deref())
        })
    });
    let distinct_scripts: BTreeSet<&str> = views
        .iter()
        .filter_map(|view| view.record.script_sha256.as_deref())
        .collect();
    let script_differs = if matrix_mode {
        distinct_scripts.len() >= 2
    } else {
        views
            .first()
            .zip(views.get(1))
            .is_some_and(|(l, r)| l.record.script_sha256 != r.record.script_sha256)
    };

    if has_fingerprint_diff {
        notes.push(
            "redacted fields (environment, commands, scripts) differ by fingerprint; raw values are hidden in exported archives"
                .to_string(),
        );
    } else if matrix_mode {
        let has_config_or_resource_diff = has_config_diff || has_resource_diff;
        if !has_config_or_resource_diff && any_publish_redacted {
            if script_differs {
                notes.push(format!(
                    "no difference in recorded settings, but redacted fields (environment, commands, scripts) were omitted during export and the generated script differs ({} versions) — something outside visible settings changed; group by --factor script_sha256",
                    distinct_scripts.len()
                ));
            } else {
                notes.push(
                    "environment, commands, and scripts were omitted during export and could not be compared"
                        .to_string(),
                );
            }
        } else if !has_config_or_resource_diff && script_differs {
            notes.push(format!(
                "no difference in visible settings, but the generated script differs ({} versions) — something outside recorded settings changed; group by --factor script_sha256",
                distinct_scripts.len()
            ));
        }
    } else if !has_config_diff && any_publish_redacted {
        if script_differs {
            notes.push(
                "no difference in recorded settings, but redacted fields (environment, commands, scripts) were omitted during export and script_sha256 differs — something outside visible settings changed"
                    .to_string(),
            );
        } else {
            notes.push(
                "environment, commands, and scripts were omitted during export and could not be compared"
                    .to_string(),
            );
        }
    } else if !has_config_diff && !has_resource_diff && script_differs {
        notes.push(
            "rendered script_sha256 differs even though visible settings match; something outside recorded settings changed"
                .to_string(),
        );
    }
}

fn get_path<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut current = value;
    for key in path {
        current = current.get(*key)?;
    }
    Some(current)
}

pub(super) fn value_label(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        Value::String(value) => value.clone(),
        Value::Array(_) | Value::Object(_) => {
            serde_json::to_string(value).unwrap_or_else(|_| "<unprintable>".to_string())
        }
    }
}
