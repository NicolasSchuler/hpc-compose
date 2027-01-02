//! Factor selection, run inclusion rules, measurement tolerances, confounder
//! classification, and matrix field labeling for multi-run comparisons.

use std::collections::{BTreeMap, BTreeSet};

use crate::insight::run_telemetry::undersampled_comparison_reason;
use crate::job::{AllocationEvidence, JobMatrixRow, SubmissionRecord, format_uptime_pct_floor};

use super::model::{
    CollectorMeasurementEvidence, ContrastMetric, DEFAULT_INCLUSION_MIN_COVERAGE,
    DEGRADED_TIME_TOLERANCE_WALL_PERCENT, FactorMatrixRow, FactorRole, RunInclusionStatus,
    RunMeasurementEvidence, SKIPPED_LINES_TOLERANCE_PER_MILLE, TELEMETRY_UPTIME_SPREAD_TOLERANCE,
    UNOBSERVED_TAIL_TOLERANCE_INTERVALS, UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT, fixed, join_and,
    min_max,
};

/// Last segment of a factor path: `TP_SIZE` of
/// `services.app.environment.TP_SIZE`.
pub(crate) fn factor_short_name(path: &str) -> String {
    path.rsplit('.').next().unwrap_or(path).to_string()
}

/// Why the config path `path` cannot split `records` into factor levels, as
/// a clause after "because it": it is set nowhere, has one value everywhere,
/// is missing in some runs and the same in the rest, or is a group of
/// settings whose fields differ. Values are never quoted, since a config
/// value can be a secret.
pub(super) fn factor_rejection_reason(
    records: &[SubmissionRecord],
    path: &str,
    candidates: &[String],
) -> String {
    let segments: Vec<&str> = path.split('.').collect();
    let mut unset_in: Vec<&str> = Vec::new();
    let mut values: BTreeSet<String> = BTreeSet::new();
    for record in records {
        let value = record
            .config_snapshot_yaml
            .as_deref()
            .and_then(|raw| crate::spec::parse_upgraded_snapshot_yaml(raw).ok())
            .and_then(|yaml| serde_json::to_value(yaml).ok())
            .and_then(|config| {
                segments
                    .iter()
                    .try_fold(config, |node, key| node.get(*key).cloned())
            })
            .filter(|value| !value.is_null());
        match value {
            Some(value) => {
                values.insert(value.to_string());
            }
            None => unset_in.push(record.job_id.as_str()),
        }
    }
    let prefix = format!("{path}.");
    let fields: Vec<&str> = candidates
        .iter()
        .filter(|c| c.starts_with(&prefix))
        .map(String::as_str)
        .collect();
    if !fields.is_empty() {
        return format!(
            "is a group of settings; compare by one of its fields, such as {}",
            fields[0]
        );
    }
    if values.is_empty() {
        return "is not set in any of the runs".to_string();
    }
    if unset_in.is_empty() {
        return "has the same value in every run".to_string();
    }
    let listed = if unset_in.len() <= 3 {
        join_and(&unset_in.iter().map(|id| id.to_string()).collect::<Vec<_>>())
    } else {
        format!(
            "{}, {}, {} and {} more",
            unset_in[0],
            unset_in[1],
            unset_in[2],
            unset_in.len() - 3
        )
    };
    format!(
        "is not set in job{} {listed} and has one value in the other runs",
        if unset_in.len() == 1 { "" } else { "s" }
    )
}

/// `text` read as a plain decimal number (`4`, `-0.5`, `.5`, `2.`): the one
/// spelling the report page reads the same way.
fn plain_decimal(text: &str) -> Option<f64> {
    let body = text.strip_prefix('-').unwrap_or(text);
    let digits = body.chars().filter(char::is_ascii_digit).count();
    let dots = body.chars().filter(|&c| c == '.').count();
    if digits == 0 || dots > 1 || digits + dots != body.chars().count() {
        return None;
    }
    text.parse().ok()
}

/// Puts factor levels in reading order: by value when every level is a plain
/// decimal number (`1, 2, 4, 8`), otherwise by text; equal values by text.
/// The first level with a counted run is the reference of every contrast,
/// so the order of `--jobs` never decides it, and leaving runs out changes it
/// only when the reference level has no counted run left.
pub(crate) fn sort_factor_levels(levels: &mut [String]) {
    let numeric = levels.iter().all(|level| plain_decimal(level).is_some());
    levels.sort_by(|a, b| {
        let by_value = if numeric {
            plain_decimal(a)
                .unwrap_or_default()
                .total_cmp(&plain_decimal(b).unwrap_or_default())
        } else {
            std::cmp::Ordering::Equal
        };
        by_value.then_with(|| a.cmp(b))
    });
}

/// What decides whether a run is counted by default.
pub(super) struct InclusionFacts<'a> {
    pub(super) telemetry_uptime_ratio: Option<f64>,
    pub(super) gpu_energy_evidence: AllocationEvidence,
    pub(super) idle_gpu_evidence: AllocationEvidence,
    pub(super) observed_nodes: usize,
    pub(super) expected_nodes: usize,
    pub(super) completed: bool,
    pub(super) scheduler_state: &'a str,
}

/// Why a run is left out by default, in plain words; empty when it counts.
///
/// A run is left out when its telemetry uptime is below
/// [`DEFAULT_INCLUSION_MIN_COVERAGE`] or unknown, when its telemetry never
/// covered the whole allocation (evidence class
/// [`AllocationEvidence::PartialNodeScope`]), or when the job did not
/// complete. A run whose nodes were all observed but with gaps
/// ([`AllocationEvidence::LowerBound`]) counts: its totals are lower bounds
/// and are marked as such.
pub(super) fn default_exclusion_reasons(facts: &InclusionFacts<'_>) -> Vec<String> {
    let mut reasons = Vec::new();
    match facts.telemetry_uptime_ratio {
        Some(ratio) if ratio < DEFAULT_INCLUSION_MIN_COVERAGE => reasons.push(format!(
            "telemetry uptime {} % is below the {} % needed",
            fixed(format_uptime_pct_floor(ratio * 100.0, 0.0), 1),
            fixed(DEFAULT_INCLUSION_MIN_COVERAGE * 100.0, 0)
        )),
        Some(_) => {}
        None => reasons.push("telemetry uptime unknown".to_string()),
    }
    if facts.gpu_energy_evidence == AllocationEvidence::PartialNodeScope
        || facts.idle_gpu_evidence == AllocationEvidence::PartialNodeScope
    {
        let (observed, expected) = (facts.observed_nodes, facts.expected_nodes.max(1));
        reasons.push(if observed < expected {
            format!(
                "only {observed} of {expected} nodes {} observed",
                if observed == 1 { "was" } else { "were" }
            )
        } else {
            "telemetry did not observe the whole allocation".to_string()
        });
    }
    if !facts.completed {
        reasons.push(format!("job did not complete ({})", facts.scheduler_state));
    }
    reasons
}

/// `(differs among counted runs, differs only through runs left out)`; a
/// missing value counts as its own value.
pub(super) fn row_difference(values: &[Option<String>], included: &[bool]) -> (bool, bool) {
    let distinct = |include: &dyn Fn(usize) -> bool| -> usize {
        values
            .iter()
            .enumerate()
            .filter(|(idx, _)| include(*idx))
            .map(|(_, value)| value.as_deref())
            .collect::<BTreeSet<_>>()
            .len()
    };
    let among_included = distinct(&|idx| included.get(idx).copied().unwrap_or(false)) >= 2;
    let among_all = distinct(&|_| true) >= 2;
    (among_included, !among_included && among_all)
}

/// Plain-English name of a matrix field; unknown fields keep their path.
pub(super) fn plain_field_label(section: &str, path: &str) -> String {
    let known = match path {
        "host.gpu_model" => "GPU model",
        "host.gpu_count" => "GPU count",
        "host.gpu_vendor" => "GPU vendor",
        "host.gpu_driver" => "GPU driver",
        "host.gpu_memory_mib" => "GPU memory",
        "host.gpu_mig_mode" => "MIG mode",
        "host.gpu_mig_profile" => "MIG profile",
        "host.node_count" => "node count",
        "host.nodelist" => "node list",
        "host.arch" => "CPU architecture",
        "host.kernel" => "kernel",
        "host.slurm_version" => "Slurm version",
        "host.runtime_backend" => "container runtime",
        "host.runtime_version" => "container runtime version",
        "scheduler.state" => "scheduler state",
        "scheduler.failed" => "job failure",
        "first_failure.service" => "first failing service",
        "first_failure.exit_code" => "first failure exit code",
        _ => "",
    };
    if !known.is_empty() {
        return known.to_string();
    }
    let outcome_field = |field: &str| -> Option<&'static str> {
        Some(match field {
            "queue_wait_s" => "queue wait (s)",
            "time_to_ready_s" => "time to ready (s)",
            "wall_s" => "wall time (s)",
            "duration_seconds" => "duration (s)",
            "cpu_util_mean_pct" => "CPU utilization (mean %)",
            "gpu_util_mean_pct" => "GPU utilization (mean %)",
            "gpu_mem_peak_mib" => "peak GPU memory (MiB)",
            "idle_gpu_s" => "idle GPU time (GPU-s)",
            "declared_idle_gpu_seconds" => "declared idle GPU time (GPU-s)",
            "undeclared_idle_gpu_seconds" => "undeclared idle GPU time (GPU-s)",
            "observed_s" => "observed time (s)",
            "uncovered_s" => "unobserved time (s)",
            "coverage_ratio" => "telemetry uptime (ratio)",
            "gpu_energy_j" => "GPU energy (J)",
            "gpu_energy_wh" => "GPU energy (Wh)",
            "gpu_power_mean_w" => "mean GPU power (W)",
            _ => return None,
        })
    };
    match section {
        "evidence" => {
            let label = match path {
                "coverage_ratio" => Some("telemetry uptime".to_string()),
                "attempt_scope" => Some("requeue attempt scope".to_string()),
                "unobserved_tail_s" => Some("unobserved tail".to_string()),
                "skipped_jsonl_lines" => Some("skipped telemetry lines".to_string()),
                _ => path.split_once('.').map(|(collector, field)| {
                    let field = match field {
                        "nodes" => "nodes observed",
                        "degraded_ticks" => "degraded samples",
                        "supports_allocation_conclusions" => "allocation-wide evidence",
                        other => other,
                    };
                    format!("{} collector {field}", collector.to_ascii_uppercase())
                }),
            };
            if let Some(label) = label {
                return label;
            }
        }
        "metrics" => {
            if let Some(label) = outcome_field(path) {
                return label.to_string();
            }
        }
        "phases" => {
            // `phases.<phase>.<field>`; a phase name may itself contain dots.
            if let Some((phase, field)) = path
                .strip_prefix("phases.")
                .and_then(|rest| rest.rsplit_once('.'))
                && let Some(label) = outcome_field(field)
            {
                return format!("{phase} · {label}");
            }
        }
        "config" | "resources" => {
            if let Some(rest) = path.strip_prefix("redacted_fingerprints.") {
                let short = rest.strip_prefix("services.").unwrap_or(rest);
                return format!("{short} (redacted fingerprint)");
            }
            // An environment variable is named by itself; the service it is
            // set on stays in the path shown next to it.
            if let Some((_, variable)) = path.rsplit_once(".environment.")
                && !variable.is_empty()
            {
                return variable.to_string();
            }
            if let Some(svc) = path
                .strip_prefix("services.")
                .and_then(|rest| rest.strip_suffix(".wrap"))
                && !svc.is_empty()
            {
                return format!("{svc} profiler wrapper");
            }
        }
        "provenance" => {
            let label = match path {
                "script_sha256" | "submitted_script_sha256" => {
                    Some("rendered script SHA-256".to_string())
                }
                "effective_config_sha256" => Some("effective config SHA-256".to_string()),
                "provenance.tool_version" => Some("hpc-compose version".to_string()),
                "provenance.git.sha" => Some("Git commit".to_string()),
                "provenance.git.dirty" => Some("Git working tree dirty".to_string()),
                "provenance.git.branch" => Some("Git branch".to_string()),
                "provenance.source_content_hash" => Some("source content SHA-256".to_string()),
                _ => path
                    .strip_prefix("provenance.image_digests.")
                    .and_then(|rest| rest.rsplit_once('.'))
                    .and_then(|(svc, field)| {
                        let desc = match field {
                            "artifact_sha256" => "container image SHA-256",
                            "registry_digest" => "registry digest",
                            "base_artifact_sha256" => "base image SHA-256",
                            "prepare_recipe_sha256" => "prepare recipe SHA-256",
                            _ => return None,
                        };
                        Some(format!("{svc} {desc}"))
                    })
                    .or_else(|| {
                        path.strip_prefix("provenance.service_wraps.")
                            .and_then(|rest| rest.rsplit_once('.'))
                            .and_then(|(svc, field)| {
                                let desc = match field {
                                    "label" => "profiler wrapper",
                                    "argv_sha256" => "profiler wrapper argv SHA-256",
                                    _ => return None,
                                };
                                Some(format!("{svc} {desc}"))
                            })
                    })
                    .or_else(|| {
                        path.strip_prefix("provenance.image_refs.")
                            .map(|svc| format!("{svc} image reference"))
                    }),
            };
            if let Some(label) = label {
                return label;
            }
        }
        _ => {}
    }
    path.to_string()
}

/// Shortens a displayed setting value.
pub(super) fn short_value(value: Option<&str>) -> String {
    match value {
        None => "—".to_string(),
        Some(text) if text.chars().count() > 40 => {
            format!("{}…", text.chars().take(39).collect::<String>())
        }
        Some(text) => text.to_string(),
    }
}

/// `88003 = H100 · others = A100` when one value is shared by most counted
/// runs, else `88001 = a · 88002 = b · …`.
pub(super) fn summarize_included_values(
    values: &[Option<String>],
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
) -> String {
    let mut by_value: BTreeMap<Option<&str>, Vec<&str>> = BTreeMap::new();
    let mut first_seen: Vec<Option<&str>> = Vec::new();
    for (idx, (inc, value)) in inclusions.iter().zip(values).enumerate() {
        if !selection.get(idx).copied().unwrap_or(false) {
            continue;
        }
        let key = value.as_deref();
        if !by_value.contains_key(&key) {
            first_seen.push(key);
        }
        by_value.entry(key).or_default().push(inc.job_id.as_str());
    }
    let majority = first_seen
        .iter()
        .copied()
        .max_by(|a, b| {
            by_value[a]
                .len()
                .cmp(&by_value[b].len())
                // Prefer the earliest value on ties.
                .then_with(|| {
                    let pos = |v: &Option<&str>| first_seen.iter().position(|x| x == v);
                    pos(b).cmp(&pos(a))
                })
        })
        .filter(|value| by_value[value].len() >= 2);
    let mut parts: Vec<String> = Vec::new();
    for value in &first_seen {
        if Some(*value) == majority {
            continue;
        }
        parts.push(format!(
            "{} = {}",
            by_value[value].join(", "),
            short_value(*value)
        ));
    }
    if let Some(value) = majority {
        parts.push(format!("others = {}", short_value(value)));
    }
    parts.join(" · ")
}

/// Counted runs grouped by primary-factor level.
pub(super) struct FactorGroups<'a> {
    /// Levels of all runs (counted or not) in [`sort_factor_levels`] order.
    pub(super) levels: Vec<String>,
    /// Counted runs of each level, aligned with `levels`.
    pub(super) included: Vec<Vec<&'a RunInclusionStatus>>,
    /// Run index of every counted run of each level, aligned with `levels`.
    pub(super) included_idx: Vec<Vec<usize>>,
}

impl<'a> FactorGroups<'a> {
    pub(super) fn new(inclusions: &'a [RunInclusionStatus], selection: &[bool]) -> Self {
        let mut levels: Vec<String> = Vec::new();
        for inc in inclusions {
            if let Some(level) = &inc.factor_value
                && !levels.contains(level)
            {
                levels.push(level.clone());
            }
        }
        sort_factor_levels(&mut levels);
        let mut included = vec![Vec::new(); levels.len()];
        let mut included_idx = vec![Vec::new(); levels.len()];
        for (idx, inc) in inclusions.iter().enumerate() {
            let Some(level) = inc.factor_value.as_ref() else {
                continue;
            };
            if selection.get(idx).copied().unwrap_or(false)
                && let Some(pos) = levels.iter().position(|l| l == level)
            {
                included[pos].push(inc);
                included_idx[pos].push(idx);
            }
        }
        Self {
            levels,
            included,
            included_idx,
        }
    }

    /// The reference level of every contrast: the first level in reading
    /// order with a counted run. Neither the order of `--jobs` nor how many
    /// runs a level has decides it, so leaving one run out keeps the
    /// reference unless no run of that level is left.
    pub(super) fn baseline(&self) -> Option<usize> {
        (0..self.levels.len()).find(|&pos| !self.included[pos].is_empty())
    }

    /// Levels with counted runs after the reference, in reading order.
    pub(super) fn treatments(&self) -> Vec<usize> {
        let baseline = self.baseline();
        (0..self.levels.len())
            .filter(|&pos| Some(pos) != baseline && !self.included[pos].is_empty())
            .collect()
    }

    pub(super) fn populated_level_count(&self) -> usize {
        self.included.iter().filter(|runs| !runs.is_empty()).count()
    }

    /// Whether the value mix of a row differs between the counted runs of two
    /// levels.
    pub(super) fn row_mix_differs(&self, values: &[Option<String>], a: usize, b: usize) -> bool {
        row_mix_differs_for_indices(values, &self.included_idx[a], &self.included_idx[b])
    }

    pub(super) fn row_mix_differs_between_any_levels(&self, values: &[Option<String>]) -> bool {
        let populated: Vec<usize> = (0..self.levels.len())
            .filter(|&pos| !self.included[pos].is_empty())
            .collect();
        populated.iter().enumerate().any(|(i, &a)| {
            populated[i + 1..]
                .iter()
                .any(|&b| self.row_mix_differs(values, a, b))
        })
    }

    /// Indices of counted runs in `level_pos` that contribute a finite value
    /// for `metric`.
    pub(super) fn metric_contributor_indices(
        &self,
        inclusions: &[RunInclusionStatus],
        level_pos: usize,
        metric: &ContrastMetric,
    ) -> Vec<usize> {
        self.included_idx[level_pos]
            .iter()
            .copied()
            .filter(|&idx| {
                inclusions
                    .get(idx)
                    .and_then(|r| (metric.extract)(r))
                    .is_some_and(f64::is_finite)
            })
            .collect()
    }
}

/// Whether the value mix of `values` differs between two contributor index sets.
pub(super) fn row_mix_differs_for_indices(
    values: &[Option<String>],
    indices_a: &[usize],
    indices_b: &[usize],
) -> bool {
    let (n_a, n_b) = (indices_a.len(), indices_b.len());
    if n_a == 0 || n_b == 0 {
        return false;
    }
    let mix = |indices: &[usize]| -> BTreeMap<Option<&str>, usize> {
        let mut counts = BTreeMap::new();
        for &idx in indices {
            let value = values.get(idx).and_then(|v| v.as_deref());
            *counts.entry(value).or_insert(0) += 1;
        }
        counts
    };
    let (mix_a, mix_b) = (mix(indices_a), mix(indices_b));
    let keys: BTreeSet<&Option<&str>> = mix_a.keys().chain(mix_b.keys()).collect();
    keys.into_iter().any(|key| {
        let count_a = mix_a.get(key).copied().unwrap_or(0);
        let count_b = mix_b.get(key).copied().unwrap_or(0);
        count_a * n_b != count_b * n_a
    })
}

/// Whether a confounder row confounds the contrast between two finite
/// contributor index sets. Evidence rows are re-evaluated on the pair's own
/// contributors so an outlier in a third level does not contaminate clean
/// pairwise contrasts.
pub(super) fn row_confounds_pair(
    row: &FactorMatrixRow,
    base_idx: &[usize],
    treat_idx: &[usize],
    inclusions: &[RunInclusionStatus],
) -> bool {
    if !row_mix_differs_for_indices(&row.values, base_idx, treat_idx) {
        return false;
    }
    if row.section == "evidence" {
        let pair_evidence: Vec<&RunMeasurementEvidence> = base_idx
            .iter()
            .chain(treat_idx.iter())
            .filter_map(|&idx| inclusions.get(idx).map(|r| &r.evidence))
            .collect();
        return !measurement_within_tolerance(&row.path, &pair_evidence);
    }
    true
}

/// Whether an uptime-sensitive metric is comparable across `runs`. Fails closed
/// whenever two or more runs contribute and any run lacks a known telemetry
/// uptime ratio or the uptime spread exceeds tolerance.
pub(super) fn uptime_comparable(runs: &[&RunInclusionStatus]) -> std::result::Result<(), String> {
    if runs.len() < 2 {
        return Ok(());
    }
    let ratios: Vec<f64> = runs.iter().filter_map(|r| r.coverage_ratio).collect();
    if ratios.len() < runs.len() {
        return Err("not comparable (telemetry uptime unknown for at least one run)".to_string());
    }
    let (low, high) = min_max(&ratios);
    if !uptime_spread_within_tolerance(low, high) {
        return Err(format!(
            "not comparable (telemetry uptime differs: {} … {} %)",
            fixed(format_uptime_pct_floor(low * 100.0, 0.0), 1),
            fixed(format_uptime_pct_floor(high * 100.0, 0.0), 1)
        ));
    }
    Ok(())
}

/// Whether sampling-sensitive metrics (GPU energy, idle GPU time, GPU
/// utilization) are comparable across `runs`. Withholds integrated telemetry
/// metrics while keeping wall time comparable whenever:
/// - two or more runs were recorded with different sampling intervals (e.g.
///   `5s` vs `30s`), or
/// - any run has too few telemetry samples (`< MIN_COMPARABLE_SAMPLE_COUNT`) or
///   a sampling interval that is too coarse relative to its wall time
///   (`dt / wall >= MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO`), checked even for
///   single-run group aggregates.
pub(super) fn sampling_interval_comparable(
    runs: &[&RunInclusionStatus],
) -> std::result::Result<(), String> {
    if runs.len() >= 2 {
        let intervals: BTreeSet<u64> = runs
            .iter()
            .filter_map(|r| r.evidence.sampler_interval_seconds)
            .collect();
        if intervals.len() >= 2 {
            let listed: Vec<String> = intervals.into_iter().map(|s| format!("{s}s")).collect();
            return Err(format!(
                "measured with different sampling ({}): energy and idle time are not comparable",
                listed.join(" vs ")
            ));
        }
    }
    if let Some(reason) = undersampled_comparison_reason(runs.iter().map(|r| {
        (
            r.evidence.sample_count,
            r.evidence.sampler_interval_seconds,
            r.evidence.wall_seconds,
        )
    })) {
        return Err(reason);
    }
    Ok(())
}

pub(super) fn is_sampling_interval_factor(selected_factor: Option<&str>) -> bool {
    selected_factor.is_some_and(|f| f == "metrics.interval" || f.ends_with(".metrics.interval"))
}

pub(super) fn has_sampling_sensitive_gpu_metric(run: &RunInclusionStatus) -> bool {
    run.gpu_energy_wh.is_some_and(f64::is_finite)
        || run.gpu_util_mean_pct.is_some_and(f64::is_finite)
        || run.idle_gpu_seconds.is_some_and(f64::is_finite)
}

pub(super) fn pair_sampling_warning(
    base_runs: &[&RunInclusionStatus],
    treat_runs: &[&RunInclusionStatus],
    base_level: &str,
    treat_level: &str,
    selected_factor: Option<&str>,
) -> Option<String> {
    let base_gpu: Vec<&RunInclusionStatus> = base_runs
        .iter()
        .copied()
        .filter(|r| has_sampling_sensitive_gpu_metric(r))
        .collect();
    let treat_gpu: Vec<&RunInclusionStatus> = treat_runs
        .iter()
        .copied()
        .filter(|r| has_sampling_sensitive_gpu_metric(r))
        .collect();
    if base_gpu.is_empty() || treat_gpu.is_empty() {
        return None;
    }
    let combined: Vec<&RunInclusionStatus> =
        base_gpu.iter().chain(treat_gpu.iter()).copied().collect();
    sampling_interval_comparable(&combined).err().or_else(|| {
        is_sampling_interval_factor(selected_factor).then(|| {
            format!(
                "measured with different sampling ({base_level} vs {treat_level}): energy and idle time are not comparable"
            )
        })
    })
}

/// Whether the measurement-quality fact `path` (an `evidence` row of the
/// matrix) differs between `runs` only within the tolerances of
/// [`super::model::MeasurementTolerances`], so that the difference is noise
/// and no reason to doubt a comparison.
///
/// Every rule reads numbers, never the display strings of the row. A fact a
/// run's records do not hold, a field without a rule, and the collector scope
/// are never within tolerance (fail closed):
///
/// - `coverage_ratio` (telemetry uptime): every run has a ratio and the
///   ratios lie within [`TELEMETRY_UPTIME_SPREAD_TOLERANCE`].
/// - `unobserved_tail_s`: every run's tail is at most
///   [`UNOBSERVED_TAIL_TOLERANCE_INTERVALS`] sampler intervals or
///   [`UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT`] percent of its wall time,
///   whichever is larger.
/// - `skipped_jsonl_lines`: every run skipped at most
///   [`SKIPPED_LINES_TOLERANCE_PER_MILLE`] per thousand parsed lines.
/// - `<collector>.degraded`, `<collector>.degraded_ticks`: in every run the
///   collector missed part of the allocation for at most
///   [`DEGRADED_TIME_TOLERANCE_WALL_PERCENT`] percent of the wall time.
/// - `<collector>.supports_allocation_conclusions`: the same, and the
///   collector sampled the allocation and saw all of its nodes.
/// - `<collector>.nodes`: in every run the collector saw all nodes.
pub(crate) fn measurement_within_tolerance(path: &str, runs: &[&RunMeasurementEvidence]) -> bool {
    match path {
        "coverage_ratio" => {
            let ratios: Option<Vec<f64>> = runs.iter().map(|r| r.telemetry_uptime_ratio).collect();
            ratios.is_some_and(|ratios| {
                let (low, high) = min_max(&ratios);
                ratios.is_empty() || uptime_spread_within_tolerance(low, high)
            })
        }
        "unobserved_tail_s" => runs.iter().all(|r| {
            r.unobserved_tail_seconds.is_some_and(|tail| {
                tail == 0
                    || r.sampler_interval_seconds.is_some_and(|dt| {
                        u128::from(tail)
                            <= u128::from(UNOBSERVED_TAIL_TOLERANCE_INTERVALS)
                                .saturating_mul(u128::from(dt))
                    })
                    || r.wall_seconds.is_some_and(|wall| {
                        u128::from(tail).saturating_mul(100)
                            <= u128::from(UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT)
                                .saturating_mul(u128::from(wall))
                    })
            })
        }),
        "skipped_jsonl_lines" => runs.iter().all(|r| {
            r.skipped_jsonl_lines.is_some_and(|skipped| {
                skipped == 0
                    || r.parsed_jsonl_lines.is_some_and(|parsed| {
                        u128::from(skipped).saturating_mul(1000)
                            <= u128::from(SKIPPED_LINES_TOLERANCE_PER_MILLE)
                                .saturating_mul(u128::from(parsed))
                    })
            })
        }),
        _ => {
            let Some((collector, field)) = path.split_once('.') else {
                return false;
            };
            let check: fn(&RunMeasurementEvidence, &CollectorMeasurementEvidence) -> bool =
                match field {
                    "degraded" | "degraded_ticks" => degraded_time_within_tolerance,
                    "supports_allocation_conclusions" => |run, c| {
                        degraded_time_within_tolerance(run, c)
                            && c.observed_nodes >= c.expected_nodes
                            && (c.scope == "allocation"
                                || (c.expected_nodes <= 1 && c.scope != "batch_node"))
                    },
                    "nodes" => |_, c| c.observed_nodes >= c.expected_nodes,
                    _ => return false,
                };
            runs.iter().all(|run| {
                run.collectors
                    .iter()
                    .find(|c| c.collector == collector)
                    .is_some_and(|c| check(run, c))
            })
        }
    }
}

/// Whether two telemetry uptime ratios lie within
/// [`TELEMETRY_UPTIME_SPREAD_TOLERANCE`]. Allow for floating-point subtraction
/// at the boundary, e.g. `1.00 - 0.95`.
pub(crate) fn uptime_spread_within_tolerance(low: f64, high: f64) -> bool {
    high - low <= TELEMETRY_UPTIME_SPREAD_TOLERANCE + f64::EPSILON
}

/// Whether the time a collector missed part of the allocation (degraded
/// ticks times the sampling interval) is at most
/// [`DEGRADED_TIME_TOLERANCE_WALL_PERCENT`] percent of the wall time.
pub(super) fn degraded_time_within_tolerance(
    run: &RunMeasurementEvidence,
    collector: &CollectorMeasurementEvidence,
) -> bool {
    match collector.degraded_ticks {
        Some(0) => !collector.degraded,
        None => !collector.degraded,
        Some(ticks) => run
            .sampler_interval_seconds
            .zip(run.wall_seconds)
            .is_some_and(|(dt, wall)| {
                u128::from(ticks)
                    .saturating_mul(u128::from(dt))
                    .saturating_mul(100)
                    <= u128::from(DEGRADED_TIME_TOLERANCE_WALL_PERCENT)
                        .saturating_mul(u128::from(wall))
            }),
    }
}

/// Returns an explanatory note when `row` changes strictly as a consequence of
/// the chosen `selected_factor` (so it must not weaken attribution or produce
/// impossible advice like "share the same container runtime" when comparing
/// `runtime.backend`).
pub(super) fn factor_consequence_note(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
) -> Option<&'static str> {
    let factor = selected_factor?;
    let is_runtime_backend = factor == "runtime.backend" || factor.ends_with(".runtime.backend");
    match row.section.as_str() {
        "provenance" => {
            if row.path == "script_sha256"
                || row.path.ends_with("submitted_script_sha256")
                || row.path.ends_with("effective_config_sha256")
            {
                return Some("follows from the chosen factor");
            }
            if is_runtime_backend
                && row.path.starts_with("provenance.image_digests.")
                && (row.path.ends_with(".artifact_sha256")
                    || row.path.ends_with(".base_artifact_sha256"))
            {
                return Some("follows from runtime.backend (image artifact format)");
            }
            if let Some(svc) = factor
                .strip_prefix("services.")
                .and_then(|rest| rest.strip_suffix(".wrap"))
                && row
                    .path
                    .starts_with(&format!("provenance.service_wraps.{svc}."))
            {
                return Some("follows from the chosen profiler wrapper");
            }
            None
        }
        "host" => {
            if is_runtime_backend
                && matches!(
                    row.path.as_str(),
                    "host.runtime_backend" | "host.runtime_version"
                )
            {
                return Some("follows from runtime.backend");
            }
            None
        }
        "config" => {
            if matches!(
                row.path.as_str(),
                "name" | "slurm.job_name" | "x-slurm.job_name"
            ) {
                return Some("cosmetic job label");
            }
            None
        }
        _ => None,
    }
}

/// Role of a matrix row whatever the selection is; `None` for a
/// measurement-quality (`evidence`) row, whose role depends on the counted
/// runs.
pub(super) fn fixed_row_role(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
) -> Option<(FactorRole, Option<String>)> {
    if selected_factor.is_some_and(|sel| sel == row.path) {
        return Some((
            FactorRole::PrimaryFactor,
            Some("primary factor".to_string()),
        ));
    }
    if let Some(consequence_note) = factor_consequence_note(row, selected_factor) {
        return Some((
            FactorRole::ExpectedVariation,
            Some(consequence_note.to_string()),
        ));
    }
    let (role, note) = match row.section.as_str() {
        "evidence" => return None,
        "metrics" | "phases" => (FactorRole::MetricOutcome, None),
        "outcome" => {
            if matches!(row.path.as_str(), "submitted_at" | "job_id") {
                (
                    FactorRole::ExpectedVariation,
                    Some("expected run variation"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("outcome state differs across runs"),
                )
            }
        }
        "provenance" => {
            if row.path == "script_sha256"
                || row.path.ends_with("submitted_script_sha256")
                || row.path.ends_with("effective_config_sha256")
            {
                (
                    FactorRole::ExpectedVariation,
                    Some("reflects spec/job differences"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("uncontrolled provenance difference"),
                )
            }
        }
        "host" => {
            if row.path.contains("nodelist") || row.path == "hostname" || row.path == "nodes" {
                (
                    FactorRole::ExpectedVariation,
                    Some("expected nodelist variation"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("uncontrolled hardware/software confounder"),
                )
            }
        }
        _ => (
            FactorRole::UncontrolledConfounder,
            Some("unselected differing config/resource field"),
        ),
    };
    Some((role, note.map(str::to_string)))
}

/// Role of a matrix row for the counted runs whose measurement evidence is
/// `counted`.
pub(super) fn classify_matrix_row(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
    counted: &[&RunMeasurementEvidence],
) -> (FactorRole, Option<String>) {
    if let Some(fixed) = fixed_row_role(row, selected_factor) {
        return fixed;
    }
    if measurement_within_tolerance(&row.path, counted) {
        (
            FactorRole::MeasurementQuality,
            Some("within measurement tolerance".to_string()),
        )
    } else {
        (
            FactorRole::UncontrolledConfounder,
            Some("measurement quality differs beyond tolerance".to_string()),
        )
    }
}
