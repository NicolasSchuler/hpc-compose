//! Selection analysis, model assembly, multi-experiment grouping, run-color
//! grouping, and archive path relabeling for comparison reports.

use std::collections::BTreeMap;
use std::path::Path;

use crate::job::{JobMatrixReport, JobMatrixRow};
use crate::output::contract::DiffMatrixOutput;
use crate::time_util::utc_date_and_clock;

use super::super::series::{ARCHIVE_ROOT_PLACEHOLDER, SingleRunReportModel};
use super::factors::{
    FactorGroups, classify_matrix_row, factor_short_name, has_sampling_sensitive_gpu_metric,
    is_sampling_interval_factor, plain_field_label, row_difference, sampling_interval_comparable,
    sort_factor_levels, summarize_included_values,
};
use super::model::{
    CROWDED_RUN_COUNT, ComparisonReportModel, ConfounderSummary, ExperimentGroup, FactorHint,
    FactorMatrixRow, FactorRole, MAX_COLOR_GROUPS, MAX_GROUP_LABEL_CHARS, MeasurementTolerances,
    ObservedComparison, PhaseAlignedOverlay, RunGrouping, RunInclusionStatus,
    RunMeasurementEvidence, SelectionAnalysis,
};
use super::overlay::{build_phase_aligned_overlay, level_means};
use super::stats::{
    VERDICT_METRICS, build_aggregates, build_ci_legend, build_contrasts, build_phase_deltas,
    metric_specs, summarize_phase_driver,
};
use super::verdict::{VerdictInputs, build_verdict};

pub(super) fn assemble_model(observed: ObservedComparison) -> ComparisonReportModel {
    let ObservedComparison {
        archive_label,
        live,
        dataset_sha256,
        matrix,
        candidate_factors,
        selected_factor,
        rejected_factor,
        has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning,
        notes,
        run_inclusions,
        runs,
    } = observed;
    let selection: Vec<bool> = run_inclusions
        .iter()
        .map(|r| r.included_by_default)
        .collect();
    let analysis = analyze_selection(
        &matrix.rows,
        selected_factor.as_deref(),
        FactorHint {
            candidates: &candidate_factors,
            rejected: rejected_factor.as_ref(),
            has_redacted_snapshots,
            script_sha256_differs,
        },
        &run_inclusions,
        &selection,
    );
    let groups = FactorGroups::new(&run_inclusions, &selection);
    let phase_deltas = build_phase_deltas(
        &runs,
        &run_inclusions,
        &selection,
        &groups,
        selected_factor.as_deref(),
    );
    let phase_driver_summary = summarize_phase_driver(&phase_deltas);
    let levels = groups.levels;
    let overlay = build_phase_aligned_overlay(&runs, &run_inclusions, &levels);
    let run_grouping = (runs.len() >= CROWDED_RUN_COUNT && selected_factor.is_none())
        .then(|| build_run_grouping(&matrix.rows, &runs, &run_inclusions, &selection, &overlay));
    let workload_name = workload_name(&runs);
    let run_date_range = run_date_range(&runs);
    let factor_name = selected_factor.as_deref().map(factor_short_name);
    let diff_matrix_output = DiffMatrixOutput::new(matrix);

    ComparisonReportModel {
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        archive_label,
        live,
        dataset_sha256,
        job_ids: runs.iter().map(|r| r.job_id.clone()).collect(),
        workload_name,
        run_date_range,
        selected_factor,
        factor_name,
        candidate_factors,
        rejected_factor,
        has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning,
        sampling_interval_warning: analysis.sampling_interval_warning,
        ci_legend: analysis.ci_legend,
        confounder_count: analysis.confounder_count,
        identical_field_count: analysis.identical_field_count,
        excluded_only_field_count: analysis.excluded_only_field_count,
        measurement_tolerance_count: analysis.measurement_tolerance_count,
        tolerances: MeasurementTolerances::CURRENT,
        metric_specs: metric_specs().iter().map(|m| m.spec).collect(),
        verdict_metrics: VERDICT_METRICS.to_vec(),
        confounders: analysis.confounders,
        notes,
        diff_matrix_output,
        factor_rows: analysis.factor_rows,
        run_inclusions,
        aggregates: analysis.aggregates,
        contrasts: analysis.contrasts,
        phase_deltas,
        phase_driver_summary,
        verdict: analysis.verdict,
        overlay,
        run_grouping,
        experiment_groups: Vec::new(),
        runs,
    }
}

/// The experiment a run belongs to: its name, else its compose file. A run
/// without either is displayed as its job, which names no experiment.
pub(super) fn experiment_name(run: &SingleRunReportModel) -> &str {
    if run.display_name == format!("Job {}", run.job_id) {
        run.compose_file_name.as_deref().unwrap_or("unnamed runs")
    } else {
        &run.display_name
    }
}

/// Distinct experiment names in the order of the runs, each with the
/// positions of its runs.
pub(super) fn runs_by_experiment(runs: &[SingleRunReportModel]) -> Vec<(String, Vec<usize>)> {
    let mut groups: Vec<(String, Vec<usize>)> = Vec::new();
    for (idx, run) in runs.iter().enumerate() {
        let name = experiment_name(run);
        match groups.iter_mut().find(|(known, _)| known == name) {
            Some((_, indices)) => indices.push(idx),
            None => groups.push((name.to_string(), vec![idx])),
        }
    }
    groups
}

/// `name` as an identifier in the page's address: lowercase letters, digits
/// and dashes. A name already `taken` gets a number.
pub(super) fn experiment_slug(name: &str, taken: &[ExperimentGroup]) -> String {
    let mut base = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() {
            base.push(ch.to_ascii_lowercase());
        } else if !base.is_empty() && !base.ends_with('-') {
            base.push('-');
        }
    }
    let base = match base.trim_end_matches('-') {
        "" => "experiment",
        // The page's address of the comparison across all experiments.
        "all" => "all-runs",
        slug => slug,
    };
    let is_free = |slug: &str| taken.iter().all(|group| group.slug != slug);
    if is_free(base) {
        return base.to_string();
    }
    (2..=taken.len() + 2)
        .map(|n| format!("{base}-{n}"))
        .find(|slug| is_free(slug))
        .unwrap_or_else(|| base.to_string())
}

/// Splits a selection that holds several experiments into one comparison per
/// experiment. One run each of several names is a comparison across names,
/// not several experiments, and stays whole.
pub(super) fn attach_experiment_groups(model: &mut ComparisonReportModel) {
    let groups = runs_by_experiment(&model.runs);
    if groups.len() < 2 || groups.iter().all(|(_, indices)| indices.len() < 2) {
        return;
    }
    // Each inner model borrows its runs for the analysis and gives them back,
    // so no telemetry is read, copied or stored twice.
    let mut slots: Vec<Option<SingleRunReportModel>> = std::mem::take(&mut model.runs)
        .into_iter()
        .map(Some)
        .collect();
    let mut built: Vec<ExperimentGroup> = Vec::with_capacity(groups.len());
    for (name, run_indices) in groups {
        let runs: Vec<SingleRunReportModel> = run_indices
            .iter()
            .filter_map(|&idx| slots[idx].take())
            .collect();
        let mut group_model = experiment_model(model, &run_indices, runs);
        for (&idx, run) in run_indices
            .iter()
            .zip(std::mem::take(&mut group_model.runs))
        {
            slots[idx] = Some(run);
        }
        built.push(ExperimentGroup {
            slug: experiment_slug(&name, &built),
            name,
            run_indices,
            model: group_model,
        });
    }
    model.runs = slots.into_iter().flatten().collect();
    model.experiment_groups = built;
}

/// The comparison of the runs at `indices` of `outer`, as if only they had
/// been selected: a setting on which they agree is no difference any more,
/// and a single differing setting becomes their factor.
fn experiment_model(
    outer: &ComparisonReportModel,
    indices: &[usize],
    runs: Vec<SingleRunReportModel>,
) -> ComparisonReportModel {
    let rows: Vec<JobMatrixRow> = outer
        .factor_rows
        .iter()
        .filter_map(|row| {
            let values: Vec<Option<String>> = indices
                .iter()
                .map(|&idx| row.values.get(idx).cloned().flatten())
                .collect();
            let differs = values.iter().any(|value| *value != values[0]);
            let measured = matches!(row.section.as_str(), "metrics" | "phases" | "evidence");
            (differs || (measured && values.iter().any(Option::is_some))).then(|| JobMatrixRow {
                section: row.section.clone(),
                path: row.path.clone(),
                values,
            })
        })
        .collect();
    let candidate_factors: Vec<String> = rows
        .iter()
        .filter(|row| matches!(row.section.as_str(), "config" | "resources"))
        .map(|row| row.path.clone())
        .collect();
    let selected_factor = match candidate_factors.as_slice() {
        [only] => Some(only.clone()),
        _ => None,
    };
    let factor_values = selected_factor
        .as_deref()
        .and_then(|factor| rows.iter().find(|row| row.path == factor))
        .map(|row| row.values.clone());
    let run_inclusions = indices
        .iter()
        .enumerate()
        .map(|(at, &idx)| RunInclusionStatus {
            factor_value: factor_values.as_ref().and_then(|values| values[at].clone()),
            ..outer.run_inclusions[idx].clone()
        })
        .collect();
    let script_sha256_differs = rows
        .iter()
        .any(|row| row.section == "provenance" && row.path == "script_sha256");
    assemble_model(ObservedComparison {
        archive_label: outer.archive_label.clone(),
        live: outer.live,
        dataset_sha256: outer.dataset_sha256.clone(),
        matrix: JobMatrixReport {
            runs: Vec::new(),
            rows,
            phase_summaries: Vec::new(),
            notes: Vec::new(),
            evidence: Vec::new(),
        },
        candidate_factors,
        selected_factor,
        rejected_factor: None,
        has_redacted_snapshots: outer.has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning: None,
        notes: Vec::new(),
        run_inclusions,
        runs,
    })
}

/// The groups the figures color many runs by: the experiments when there are
/// several, else the setting that splits the runs (a resource setting such as
/// the runtime backend before another one), else all runs as one group.
pub(super) fn build_run_grouping(
    rows: &[JobMatrixRow],
    runs: &[SingleRunReportModel],
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
    overlay: &PhaseAlignedOverlay,
) -> RunGrouping {
    let experiments = runs_by_experiment(runs);
    let (label, values) = if (2..=MAX_COLOR_GROUPS).contains(&experiments.len()) {
        let names = runs.iter().map(|r| experiment_name(r).to_string());
        ("experiment".to_string(), names.collect())
    } else if let Some((row, values)) = grouping_setting(rows) {
        let setting = factor_short_name(&row.path);
        // `pyxis` names a group by itself, `4` only with its setting.
        let named = |value: String| {
            if value.starts_with(|c: char| c.is_alphabetic()) {
                value
            } else {
                format!("{setting}={value}")
            }
        };
        let values = values.into_iter().map(named).collect();
        (setting, values)
    } else {
        ("runs".to_string(), vec!["all runs".to_string(); runs.len()])
    };
    let mut levels: Vec<String> = Vec::new();
    for value in &values {
        if !levels.contains(value) {
            levels.push(value.clone());
        }
    }
    sort_factor_levels(&mut levels);
    let level_by_run: Vec<usize> = values
        .iter()
        .map(|value| levels.iter().position(|level| level == value).unwrap_or(0))
        .collect();
    let grouped: Vec<RunInclusionStatus> = inclusions
        .iter()
        .zip(&values)
        .map(|(inclusion, value)| RunInclusionStatus {
            factor_value: Some(value.clone()),
            ..inclusion.clone()
        })
        .collect();
    let level_of = |job_id: &str| {
        inclusions
            .iter()
            .position(|inclusion| inclusion.job_id == job_id)
            .map(|idx| level_by_run[idx])
    };
    RunGrouping {
        label,
        means: level_means(&overlay.runs, &levels, |run| level_of(&run.job_id)),
        aggregates: build_aggregates(&grouped, selection),
        levels,
        level_by_run,
    }
}

/// The setting that splits the runs into two to [`MAX_COLOR_GROUPS`] groups
/// of at least two runs each, with its value for every run: a resource
/// setting before another one, then the one that splits most evenly.
pub(super) fn grouping_setting(rows: &[JobMatrixRow]) -> Option<(&JobMatrixRow, Vec<String>)> {
    rows.iter()
        .filter(|row| matches!(row.section.as_str(), "config" | "resources"))
        .filter_map(|row| {
            let values: Vec<String> = row.values.iter().cloned().collect::<Option<_>>()?;
            let mut sizes: BTreeMap<&str, usize> = BTreeMap::new();
            for value in &values {
                *sizes.entry(value.as_str()).or_default() += 1;
            }
            let smallest = *sizes.values().min()?;
            let nameable = sizes
                .keys()
                .all(|value| (1..=MAX_GROUP_LABEL_CHARS).contains(&value.chars().count()));
            if !nameable || smallest < 2 || !(2..=MAX_COLOR_GROUPS).contains(&sizes.len()) {
                return None;
            }
            let rank = (row.section == "resources", smallest);
            Some((rank, row, values))
        })
        // The first of equally good settings, in the order of the matrix.
        .reduce(|best, next| if next.0 > best.0 { next } else { best })
        .map(|(_, row, values)| (row, values))
}

/// States every path of the matrix under the directory the runs were read
/// from (the thrown-away export of a live report, or an archive) relative to
/// the [`ARCHIVE_ROOT_PLACEHOLDER`], as the embedded single-run models do for
/// their own records: the report names neither a temporary directory nor the
/// place an archive sits, and two renderings of the same runs are the same
/// bytes. `read_roots` are the absolute spellings of that directory.
pub(super) fn relabel_matrix_archive_root_paths(
    matrix: &mut JobMatrixReport,
    read_roots: &[&Path],
) {
    let label = Path::new(ARCHIVE_ROOT_PLACEHOLDER);
    let relabel_text = |text: &mut String| {
        for root in read_roots {
            let root = root.to_string_lossy();
            if !root.is_empty() && text.contains(root.as_ref()) {
                *text = text.replace(root.as_ref(), ARCHIVE_ROOT_PLACEHOLDER);
            }
        }
    };
    for run in &mut matrix.runs {
        if let Some(rest) = read_roots
            .iter()
            .find_map(|root| run.compose_file.strip_prefix(root).ok())
        {
            run.compose_file = if rest.as_os_str().is_empty() {
                label.to_path_buf()
            } else {
                label.join(rest)
            };
        }
    }
    for row in &mut matrix.rows {
        row.values.iter_mut().flatten().for_each(&relabel_text);
    }
    matrix.notes.iter_mut().for_each(&relabel_text);
}

/// What was run, for the report header: the display name the runs share, the
/// names joined when there are at most three, else the number of runs (as
/// when no run has a name).
pub(super) fn workload_name(runs: &[SingleRunReportModel]) -> String {
    let mut names: Vec<&str> = Vec::new();
    for run in runs {
        // A run without a name is displayed as its job, which names no workload.
        let unnamed = run.display_name == format!("Job {}", run.job_id);
        if !unnamed && !names.contains(&run.display_name.as_str()) {
            names.push(run.display_name.as_str());
        }
    }
    match names.as_slice() {
        [one] => (*one).to_string(),
        few if (2..=3).contains(&few.len()) => few.join(" / "),
        _ => format!("{} runs", runs.len()),
    }
}

/// UTC dates the runs span: `2026-12-08 UTC` or `2026-12-08 – 2026-12-10 UTC`.
pub(super) fn run_date_range(runs: &[SingleRunReportModel]) -> String {
    let first = runs.iter().map(|r| r.t0_unix).min();
    let last = runs.iter().map(|r| r.t_end_unix.max(r.t0_unix)).max();
    let (Some(first), Some(last)) = (first, last) else {
        return String::new();
    };
    let (from, to) = (utc_date_and_clock(first).0, utc_date_and_clock(last).0);
    if from == to {
        format!("{from} UTC")
    } else {
        format!("{from} – {to} UTC")
    }
}

/// Analyzes the runs flagged in `selection` (one flag per entry of
/// `inclusions`): row roles, confounders, contrasts, aggregates and the
/// verdict. The default report is this function applied to the runs counted
/// by default; the report page applies its own copy to whatever the reader
/// picks.
pub(crate) fn analyze_selection(
    matrix_rows: &[JobMatrixRow],
    selected_factor: Option<&str>,
    factor_hint: FactorHint<'_>,
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
) -> SelectionAnalysis {
    let counted_runs: Vec<&RunInclusionStatus> = inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| selection.get(*idx).copied().unwrap_or(false))
        .map(|(_, inc)| inc)
        .collect();
    let counted_evidence: Vec<&RunMeasurementEvidence> =
        counted_runs.iter().map(|inc| &inc.evidence).collect();
    let factor_rows: Vec<FactorMatrixRow> = matrix_rows
        .iter()
        .map(|row| {
            let (role, note) = classify_matrix_row(row, selected_factor, &counted_evidence);
            let (differs_among_included, differs_only_via_excluded) =
                row_difference(&row.values, selection);
            FactorMatrixRow {
                section: row.section.clone(),
                path: row.path.clone(),
                label: plain_field_label(&row.section, &row.path),
                values: row.values.clone(),
                role,
                note,
                differs_among_included,
                differs_only_via_excluded,
            }
        })
        .collect();
    let confounder_rows: Vec<&FactorMatrixRow> = factor_rows
        .iter()
        .filter(|r| r.role == FactorRole::UncontrolledConfounder && r.differs_among_included)
        .collect();
    let mut factor_consequence_labels: Vec<String> = Vec::new();
    for row in &factor_rows {
        if row.role == FactorRole::ExpectedVariation
            && row.differs_among_included
            && row
                .note
                .as_deref()
                .is_some_and(|n| n.starts_with("follows from"))
            && !factor_consequence_labels.contains(&row.label)
        {
            factor_consequence_labels.push(row.label.clone());
        }
    }
    let groups = FactorGroups::new(inclusions, selection);
    let counted_gpu_runs: Vec<&RunInclusionStatus> = counted_runs
        .iter()
        .copied()
        .filter(|r| has_sampling_sensitive_gpu_metric(r))
        .collect();
    let sampling_interval_warning = if counted_gpu_runs.is_empty() {
        None
    } else {
        sampling_interval_comparable(&counted_gpu_runs)
            .err()
            .or_else(|| {
                if is_sampling_interval_factor(selected_factor) {
                    let active_gpu_levels: Vec<String> = groups
                        .levels
                        .iter()
                        .enumerate()
                        .filter(|(pos, _)| {
                            groups.included[*pos]
                                .iter()
                                .any(|r| has_sampling_sensitive_gpu_metric(r))
                        })
                        .map(|(_, level)| level.clone())
                        .collect();
                    (active_gpu_levels.len() >= 2).then(|| {
                        format!(
                            "measured with different sampling ({}): energy and idle time are not comparable",
                            active_gpu_levels.join(" vs ")
                        )
                    })
                } else {
                    None
                }
            })
    };
    let confounders: Vec<ConfounderSummary> = confounder_rows
        .iter()
        .map(|row| ConfounderSummary {
            section: row.section.clone(),
            path: row.path.clone(),
            plain_label: row.label.clone(),
            values_summary: summarize_included_values(&row.values, inclusions, selection),
            differs_between_groups: groups.row_mix_differs_between_any_levels(&row.values),
        })
        .collect();
    let contrasts = build_contrasts(inclusions, &groups, &confounder_rows, selected_factor);
    let verdict = build_verdict(&VerdictInputs {
        selected_factor,
        factor_hint,
        inclusions,
        selection,
        groups: &groups,
        contrasts: &contrasts,
        confounders: &confounders,
        confounder_rows: &confounder_rows,
        factor_consequence_labels: &factor_consequence_labels,
    });
    let aggregates = build_aggregates(inclusions, selection);
    let ci_legend = build_ci_legend(&aggregates, selected_factor.is_some());
    SelectionAnalysis {
        confounder_count: confounder_rows.len(),
        identical_field_count: factor_rows
            .iter()
            .filter(|r| !r.differs_among_included && !r.differs_only_via_excluded)
            .count(),
        excluded_only_field_count: factor_rows
            .iter()
            .filter(|r| r.differs_only_via_excluded)
            .count(),
        measurement_tolerance_count: factor_rows
            .iter()
            .filter(|r| r.role == FactorRole::MeasurementQuality && r.differs_among_included)
            .count(),
        factor_rows,
        confounders,
        contrasts,
        aggregates,
        verdict,
        sampling_interval_warning,
        ci_legend,
    }
}
