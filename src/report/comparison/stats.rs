//! Statistical contrasts, Welch confidence intervals, Hedges' g effect sizes,
//! per-phase duration deltas, aggregates, and Student's t critical values.

use std::collections::BTreeMap;

use crate::insight::run_telemetry::{round2, round4};
use crate::job::AllocationEvidence;

use super::super::series::SingleRunReportModel;
use super::factors::{
    FactorGroups, is_sampling_interval_factor, row_confounds_pair, sampling_interval_comparable,
    uptime_comparable,
};
use super::model::{
    AggregateSummaryKind, ContrastMetric, FactorMatrixRow, IntervalKind, MIN_RUNS_PER_LEVEL_FOR_CI,
    MetricAggregate, MetricContrast, MetricSpec, PctIntervalMethod, PhaseDurationDelta,
    RunInclusionStatus, fixed, min_max, signed,
};

pub(super) fn metric_specs() -> [ContrastMetric; 6] {
    [
        ContrastMetric {
            spec: MetricSpec {
                metric: "wall_seconds",
                label: "Wall time",
                prose_label: "wall time",
                unit: "s",
                duration: true,
                uptime_sensitive: false,
                sampling_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.wall_seconds,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "gpu_energy_wh",
                label: "GPU energy",
                prose_label: "GPU energy",
                unit: "Wh",
                duration: false,
                uptime_sensitive: true,
                sampling_sensitive: true,
                evidence_field: Some("gpu_energy_evidence"),
            },
            extract: |r| r.gpu_energy_wh,
            evidence: Some(|r| r.gpu_energy_evidence),
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "gpu_util_mean_pct",
                label: "GPU utilization",
                prose_label: "GPU utilization",
                unit: "%",
                duration: false,
                uptime_sensitive: false,
                sampling_sensitive: true,
                evidence_field: None,
            },
            extract: |r| r.gpu_util_mean_pct,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "idle_gpu_seconds",
                label: "Idle GPU time",
                prose_label: "idle GPU time",
                unit: "GPU-s",
                duration: false,
                uptime_sensitive: true,
                sampling_sensitive: true,
                evidence_field: Some("idle_gpu_evidence"),
            },
            extract: |r| r.idle_gpu_seconds,
            evidence: Some(|r| r.idle_gpu_evidence),
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "time_to_ready_s",
                label: "Time to ready",
                prose_label: "time to ready",
                unit: "s",
                duration: true,
                uptime_sensitive: false,
                sampling_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.time_to_ready_s,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "peak_vram_gib",
                label: "Peak VRAM",
                prose_label: "peak VRAM",
                unit: "GiB",
                duration: false,
                uptime_sensitive: false,
                sampling_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.peak_vram_gib,
            evidence: None,
        },
    ]
}

/// Metrics whose contrasts decide the verdict.
pub(super) const VERDICT_METRICS: [&str; 3] =
    ["wall_seconds", "gpu_energy_wh", "gpu_util_mean_pct"];

/// Whether any of `runs` states this metric as a lower bound.
pub(super) fn any_lower_bound(metric: &ContrastMetric, runs: &[&RunInclusionStatus]) -> bool {
    metric.evidence.is_some_and(|evidence| {
        runs.iter()
            .any(|r| (metric.extract)(r).is_some() && evidence(r) == AllocationEvidence::LowerBound)
    })
}

/// Contrasts of every treatment level against the baseline level.
pub(super) fn build_contrasts(
    inclusions: &[RunInclusionStatus],
    groups: &FactorGroups<'_>,
    confounder_rows: &[&FactorMatrixRow],
    selected_factor: Option<&str>,
) -> Vec<MetricContrast> {
    let Some(baseline) = groups.baseline() else {
        return Vec::new();
    };
    let factor_is_sampling = is_sampling_interval_factor(selected_factor);
    let mut out = Vec::new();
    for treatment in groups.treatments() {
        for metric in metric_specs() {
            let base_idx = groups.metric_contributor_indices(inclusions, baseline, &metric);
            let treat_idx = groups.metric_contributor_indices(inclusions, treatment, &metric);
            if base_idx.is_empty() || treat_idx.is_empty() {
                continue;
            }
            let base_runs: Vec<&RunInclusionStatus> =
                base_idx.iter().map(|&idx| &inclusions[idx]).collect();
            let treat_runs: Vec<&RunInclusionStatus> =
                treat_idx.iter().map(|&idx| &inclusions[idx]).collect();
            let combined: Vec<&RunInclusionStatus> =
                base_runs.iter().chain(treat_runs.iter()).copied().collect();
            if metric.spec.sampling_sensitive
                && (factor_is_sampling || sampling_interval_comparable(&combined).is_err())
            {
                continue;
            }
            if metric.spec.uptime_sensitive
                && (uptime_comparable(&base_runs).is_err()
                    || uptime_comparable(&treat_runs).is_err()
                    || uptime_comparable(&combined).is_err())
            {
                continue;
            }
            let base_vals: Vec<f64> = base_runs
                .iter()
                .filter_map(|r| (metric.extract)(r))
                .collect();
            let treat_vals: Vec<f64> = treat_runs
                .iter()
                .filter_map(|r| (metric.extract)(r))
                .collect();
            let confounded = confounder_rows
                .iter()
                .any(|row| row_confounds_pair(row, &base_idx, &treat_idx, inclusions));
            let base_lower_bound = any_lower_bound(&metric, &base_runs);
            let treat_lower_bound = any_lower_bound(&metric, &treat_runs);
            if let Some(mut contrast) = metric_contrast(
                &metric.spec,
                (&groups.levels[baseline], &base_vals),
                (&groups.levels[treatment], &treat_vals),
                confounded,
            ) {
                contrast.base_lower_bound = base_lower_bound;
                contrast.treat_lower_bound = treat_lower_bound;
                contrast.lower_bound = base_lower_bound || treat_lower_bound;
                out.push(contrast);
            }
        }
    }
    out
}

/// Mean and sample variance (`n − 1`; zero for a single value).
pub(super) fn mean_and_variance(values: &[f64]) -> (f64, f64) {
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    let variance = if values.len() < 2 {
        0.0
    } else {
        values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (n - 1.0)
    };
    (mean, variance)
}

/// Log-ratio Welch 95 % confidence interval for `(treatment / baseline − 1) * 100`
/// when both groups have at least [`MIN_RUNS_PER_LEVEL_FOR_CI`] strictly
/// positive observations. Respects denominator uncertainty in small groups and
/// never drops below −100 %.
pub(super) fn log_ratio_welch_ci95_pct(base: &[f64], treat: &[f64]) -> Option<(f64, f64)> {
    if base.len() < MIN_RUNS_PER_LEVEL_FOR_CI
        || treat.len() < MIN_RUNS_PER_LEVEL_FOR_CI
        || !base.iter().all(|&v| v > 0.0 && v.is_finite())
        || !treat.iter().all(|&v| v > 0.0 && v.is_finite())
    {
        return None;
    }
    let log_base: Vec<f64> = base.iter().map(|v| v.ln()).collect();
    let log_treat: Vec<f64> = treat.iter().map(|v| v.ln()).collect();
    let (mean_lb, var_lb) = mean_and_variance(&log_base);
    let (mean_lt, var_lt) = mean_and_variance(&log_treat);
    let diff_log = mean_lt - mean_lb;
    let se_lb = var_lb / base.len() as f64;
    let se_lt = var_lt / treat.len() as f64;
    let se2_log = se_lb + se_lt;
    let (lo_log, hi_log) = if se2_log > 0.0 {
        let df_log = se2_log.powi(2)
            / (se_lt.powi(2) / (treat.len() - 1) as f64 + se_lb.powi(2) / (base.len() - 1) as f64);
        let half_log = student_t_975((df_log.floor() as usize).max(1)) * se2_log.sqrt();
        (diff_log - half_log, diff_log + half_log)
    } else {
        (diff_log, diff_log)
    };
    Some((
        round4((lo_log.exp() - 1.0) * 100.0),
        round4((hi_log.exp() - 1.0) * 100.0),
    ))
}

pub(super) fn metric_contrast(
    spec: &MetricSpec,
    (base_level, base): (&str, &[f64]),
    (treat_level, treat): (&str, &[f64]),
    confounded: bool,
) -> Option<MetricContrast> {
    if base.is_empty() || treat.is_empty() {
        return None;
    }
    let (n_base, n_treat) = (base.len(), treat.len());
    let (mean_base, var_base) = mean_and_variance(base);
    let (mean_treat, var_treat) = mean_and_variance(treat);
    let diff = mean_treat - mean_base;
    let (interval_kind, interval_low, interval_high) = if n_base >= MIN_RUNS_PER_LEVEL_FOR_CI
        && n_treat >= MIN_RUNS_PER_LEVEL_FOR_CI
    {
        let se_base = var_base / n_base as f64;
        let se_treat = var_treat / n_treat as f64;
        let se2 = se_base + se_treat;
        if se2 > 0.0 {
            // Welch–Satterthwaite degrees of freedom, floored for the t table.
            let df = se2.powi(2)
                / (se_treat.powi(2) / (n_treat - 1) as f64 + se_base.powi(2) / (n_base - 1) as f64);
            let half = student_t_975((df.floor() as usize).max(1)) * se2.sqrt();
            (
                IntervalKind::WelchCi95,
                Some(diff - half),
                Some(diff + half),
            )
        } else {
            (IntervalKind::WelchCi95, Some(diff), Some(diff))
        }
    } else if n_base == 1 && n_treat == 1 {
        (IntervalKind::SinglePair, None, None)
    } else {
        let (base_min, base_max) = min_max(base);
        let (treat_min, treat_max) = min_max(treat);
        (
            IntervalKind::PairwiseRange,
            Some(treat_min - base_max),
            Some(treat_max - base_min),
        )
    };
    let hedges_g = if n_base >= MIN_RUNS_PER_LEVEL_FOR_CI && n_treat >= MIN_RUNS_PER_LEVEL_FOR_CI {
        let df = (n_base + n_treat - 2) as f64;
        let pooled = ((n_base - 1) as f64 * var_base + (n_treat - 1) as f64 * var_treat) / df;
        (pooled > 0.0).then(|| (1.0 - 3.0 / (4.0 * df - 1.0)) * diff / pooled.sqrt())
    } else {
        None
    };
    let as_pct = |bound: Option<f64>| {
        bound
            .filter(|_| mean_base != 0.0)
            .map(|b| round4(b / mean_base.abs() * 100.0))
    };
    let (interval_low_pct, interval_high_pct, pct_interval_method) =
        if interval_kind == IntervalKind::WelchCi95 && spec.unit != "%" {
            if let Some((lo_pct, hi_pct)) = log_ratio_welch_ci95_pct(base, treat) {
                (
                    Some(lo_pct),
                    Some(hi_pct),
                    Some(PctIntervalMethod::LogRatioWelch),
                )
            } else {
                let lo = as_pct(interval_low);
                let hi = as_pct(interval_high);
                let method = lo.and(hi).map(|_| PctIntervalMethod::LinearApprox);
                (lo, hi, method)
            }
        } else {
            let lo = as_pct(interval_low);
            let hi = as_pct(interval_high);
            let method = (spec.unit != "%" && lo.is_some() && hi.is_some())
                .then_some(PctIntervalMethod::LinearApprox);
            (lo, hi, method)
        };
    Some(MetricContrast {
        metric: spec.metric.to_string(),
        label: spec.label.to_string(),
        prose_label: spec.prose_label.to_string(),
        unit: spec.unit.to_string(),
        baseline_level: base_level.to_string(),
        treatment_level: treat_level.to_string(),
        n_base,
        n_treat,
        mean_base: round4(mean_base),
        mean_treat: round4(mean_treat),
        delta_pct: (mean_base != 0.0).then(|| round4(diff / mean_base.abs() * 100.0)),
        speedup_x: (spec.duration && mean_base > 0.0 && mean_treat > 0.0)
            .then(|| round4(mean_base / mean_treat)),
        interval_kind,
        interval_low: interval_low.map(round4),
        interval_high: interval_high.map(round4),
        interval_low_pct,
        interval_high_pct,
        pct_interval_method,
        runs_to_add_base: MIN_RUNS_PER_LEVEL_FOR_CI.saturating_sub(n_base),
        runs_to_add_treat: MIN_RUNS_PER_LEVEL_FOR_CI.saturating_sub(n_treat),
        hedges_g: hedges_g.map(round4),
        lower_bound: false,
        base_lower_bound: false,
        treat_lower_bound: false,
        confounded,
    })
}

/// Builds the statistics bar legend dynamically from actual counted group sizes
/// instead of a static "from 3 runs" string.
pub(crate) fn build_ci_legend(aggregates: &[MetricAggregate], has_factor: bool) -> String {
    let prefix = if has_factor {
        "factor="
    } else {
        "all included runs"
    };
    let mut counts: Vec<usize> = aggregates
        .iter()
        .filter(|a| {
            a.metric == "wall_seconds"
                && if has_factor {
                    a.group_label.starts_with(prefix)
                } else {
                    a.group_label == prefix
                }
                && a.included_count > 0
        })
        .map(|a| a.included_count)
        .collect();
    if counts.is_empty() {
        let mut by_group: BTreeMap<&str, usize> = BTreeMap::new();
        for a in aggregates {
            let matches_scope = if has_factor {
                a.group_label.starts_with(prefix)
            } else {
                a.group_label == prefix
            };
            if matches_scope && a.included_count > 0 {
                let entry = by_group.entry(a.group_label.as_str()).or_insert(0);
                *entry = (*entry).max(a.included_count);
            }
        }
        counts = by_group.into_values().collect();
    }
    let scope = if has_factor { " per group" } else { "" };
    let Some(&min_n) = counts.iter().min() else {
        return format!(
            "no counted runs (need {MIN_RUNS_PER_LEVEL_FOR_CI} runs{scope} for 95 % CI)"
        );
    };
    let max_n = *counts.iter().max().unwrap_or(&min_n);
    if max_n <= 1 {
        format!("1 run{scope} (no interval; need {MIN_RUNS_PER_LEVEL_FOR_CI} for 95 % CI)")
    } else if min_n >= MIN_RUNS_PER_LEVEL_FOR_CI {
        if min_n == max_n {
            format!("bar: 95 % CI ({min_n} runs{scope})")
        } else {
            format!("bar: 95 % CI ({min_n}–{max_n} runs{scope})")
        }
    } else if max_n < MIN_RUNS_PER_LEVEL_FOR_CI {
        if min_n == max_n {
            format!(
                "bar: observed range ({min_n} runs{scope}; need {MIN_RUNS_PER_LEVEL_FOR_CI} for \
                 95 % CI)"
            )
        } else {
            format!(
                "bar: observed range where n = 2 ({min_n}–{max_n} runs{scope}; need \
                 {MIN_RUNS_PER_LEVEL_FOR_CI} for 95 % CI)"
            )
        }
    } else {
        format!(
            "bar: 95 % CI where n ≥ {MIN_RUNS_PER_LEVEL_FOR_CI}, range where n = 2 \
             ({min_n}–{max_n} runs{scope})"
        )
    }
}

/// Computes per-phase duration (and, where comparable, GPU energy) deltas
/// across shared main-track phases (excluding `queue`) for each compared pair
/// of factor levels — or between the two counted runs when no factor is set.
pub(super) fn build_phase_deltas(
    runs: &[SingleRunReportModel],
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
    groups: &FactorGroups<'_>,
    selected_factor: Option<&str>,
) -> Vec<PhaseDurationDelta> {
    let mut pairs: Vec<(String, Vec<usize>, String, Vec<usize>)> = Vec::new();
    if let Some(baseline) = groups.baseline()
        && !groups.treatments().is_empty()
    {
        for treatment in groups.treatments() {
            pairs.push((
                groups.levels[baseline].clone(),
                groups.included_idx[baseline].clone(),
                groups.levels[treatment].clone(),
                groups.included_idx[treatment].clone(),
            ));
        }
    } else {
        let counted_idx: Vec<usize> = selection
            .iter()
            .enumerate()
            .filter_map(|(idx, &inc)| inc.then_some(idx))
            .collect();
        if counted_idx.len() == 2 {
            let (i0, i1) = (counted_idx[0], counted_idx[1]);
            pairs.push((
                inclusions[i0].job_id.clone(),
                vec![i0],
                inclusions[i1].job_id.clone(),
                vec![i1],
            ));
        }
    }
    if pairs.is_empty() {
        return Vec::new();
    }
    let factor_is_sampling = is_sampling_interval_factor(selected_factor);
    let mut out = Vec::new();
    for (base_label, base_indices, treat_label, treat_indices) in pairs {
        let mut order: Vec<String> = Vec::new();
        for &idx in base_indices.iter().chain(treat_indices.iter()) {
            let Some(run) = runs.get(idx) else { continue };
            let mut bands: Vec<_> = run
                .phase_bands
                .iter()
                .filter(|b| b.track == "main" && b.name != "queue")
                .collect();
            bands.sort_by_key(|b| b.start_unix);
            for band in bands {
                if !order.contains(&band.name) {
                    order.push(band.name.clone());
                }
            }
        }
        let mean_wall = |indices: &[usize]| -> Option<f64> {
            let vals: Vec<f64> = indices
                .iter()
                .filter_map(|&idx| inclusions.get(idx).and_then(|r| r.wall_seconds))
                .filter(|v| v.is_finite())
                .collect();
            (!vals.is_empty()).then(|| vals.iter().sum::<f64>() / vals.len() as f64)
        };
        let wall_delta_s = mean_wall(&base_indices)
            .zip(mean_wall(&treat_indices))
            .map(|(b, t)| t - b);

        let collect_phase =
            |indices: &[usize], phase_name: &str| -> (Vec<f64>, Vec<f64>, Vec<usize>) {
                let mut durs = Vec::new();
                let mut energies = Vec::new();
                let mut present_idx = Vec::new();
                for &idx in indices {
                    let Some(run) = runs.get(idx) else { continue };
                    let matching: Vec<_> = run
                        .phase_bands
                        .iter()
                        .filter(|b| b.track == "main" && b.name == phase_name)
                        .collect();
                    if matching.is_empty() {
                        continue;
                    }
                    present_idx.push(idx);
                    durs.push(matching.iter().map(|b| b.duration_seconds).sum::<f64>());
                    if matching.iter().all(|b| b.gpu_energy_wh.is_some()) {
                        energies.push(matching.iter().filter_map(|b| b.gpu_energy_wh).sum::<f64>());
                    }
                }
                (durs, energies, present_idx)
            };

        for phase_name in order {
            let (base_durs, base_e, base_present) = collect_phase(&base_indices, &phase_name);
            let (treat_durs, treat_e, treat_present) = collect_phase(&treat_indices, &phase_name);
            if base_durs.is_empty() || treat_durs.is_empty() {
                continue;
            }
            let mean_base_s = base_durs.iter().sum::<f64>() / base_durs.len() as f64;
            let mean_treat_s = treat_durs.iter().sum::<f64>() / treat_durs.len() as f64;
            let delta_s = mean_treat_s - mean_base_s;
            let delta_pct = (mean_base_s > 0.0).then(|| round2(delta_s / mean_base_s * 100.0));
            let share_of_wall_delta_pct = wall_delta_s
                .filter(|w| w.abs() >= 0.5)
                .map(|w| round2(delta_s / w * 100.0));

            let combined_present: Vec<&RunInclusionStatus> = base_present
                .iter()
                .chain(treat_present.iter())
                .filter_map(|&idx| inclusions.get(idx))
                .collect();
            let energy_comparable = !factor_is_sampling
                && sampling_interval_comparable(&combined_present).is_ok()
                && uptime_comparable(&combined_present).is_ok()
                && combined_present
                    .iter()
                    .all(|r| r.gpu_energy_evidence != AllocationEvidence::PartialNodeScope);
            let (energy_base_wh, energy_treat_wh, energy_delta_wh) = if energy_comparable
                && base_e.len() == base_present.len()
                && treat_e.len() == treat_present.len()
                && !base_e.is_empty()
                && !treat_e.is_empty()
            {
                let eb = base_e.iter().sum::<f64>() / base_e.len() as f64;
                let et = treat_e.iter().sum::<f64>() / treat_e.len() as f64;
                (Some(round4(eb)), Some(round4(et)), Some(round4(et - eb)))
            } else {
                (None, None, None)
            };

            out.push(PhaseDurationDelta {
                phase: phase_name,
                baseline_level: base_label.clone(),
                treatment_level: treat_label.clone(),
                n_base: base_durs.len(),
                n_treat: treat_durs.len(),
                mean_base_s: round2(mean_base_s),
                mean_treat_s: round2(mean_treat_s),
                delta_s: round2(delta_s),
                delta_pct,
                share_of_wall_delta_pct,
                energy_base_wh,
                energy_treat_wh,
                energy_delta_wh,
            });
        }
    }
    out
}

/// Summarizes which shared phase drove the first pair's wall-time change when
/// a single phase accounts for at least half of a >= 1 s wall-time delta.
pub(super) fn summarize_phase_driver(phase_deltas: &[PhaseDurationDelta]) -> Option<String> {
    let first = phase_deltas.first()?;
    let pair_deltas: Vec<&PhaseDurationDelta> = phase_deltas
        .iter()
        .filter(|d| {
            d.baseline_level == first.baseline_level && d.treatment_level == first.treatment_level
        })
        .collect();
    let driver = pair_deltas
        .into_iter()
        .filter(|d| {
            d.delta_s.abs() >= 1.0 && d.share_of_wall_delta_pct.is_some_and(|share| share >= 50.0)
        })
        .max_by(|a, b| a.delta_s.abs().total_cmp(&b.delta_s.abs()))?;
    let share = driver.share_of_wall_delta_pct?;
    Some(format!(
        "Most of the wall-time change was in {} ({} s: {} s → {} s, {} % of wall-time delta).",
        driver.phase,
        signed(driver.delta_s, 1),
        fixed(driver.mean_base_s, 1),
        fixed(driver.mean_treat_s, 1),
        fixed(share, 0),
    ))
}

/// Aggregates of every compared metric over all counted runs
/// (`all included runs`) and per factor level (`factor=<level>`, levels in
/// reading order).
pub(super) fn build_aggregates(
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
) -> Vec<MetricAggregate> {
    let counted = |idx: usize| selection.get(idx).copied().unwrap_or(false);
    let included: Vec<&RunInclusionStatus> = inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| counted(*idx))
        .map(|(_, r)| r)
        .collect();
    let metrics = metric_specs();
    let mut out = Vec::new();
    for metric in &metrics {
        out.push(compute_metric_aggregate(
            metric,
            "all included runs",
            &included,
            inclusions.len(),
        ));
    }

    let groups = FactorGroups::new(inclusions, selection);
    for (pos, level) in groups.levels.iter().enumerate() {
        let level_total = inclusions
            .iter()
            .filter(|r| r.factor_value.as_ref() == Some(level))
            .count();
        for metric in &metrics {
            out.push(compute_metric_aggregate(
                metric,
                &format!("factor={level}"),
                &groups.included[pos],
                level_total,
            ));
        }
    }
    out
}

pub(super) fn compute_metric_aggregate(
    metric: &ContrastMetric,
    group_label: &str,
    included: &[&RunInclusionStatus],
    total_count: usize,
) -> MetricAggregate {
    let contributors: Vec<&RunInclusionStatus> = included
        .iter()
        .copied()
        .filter(|r| (metric.extract)(r).is_some_and(f64::is_finite))
        .collect();
    let k = contributors.len();
    let blank = MetricAggregate {
        metric: metric.spec.metric.to_string(),
        unit: metric.spec.unit.to_string(),
        group_label: group_label.to_string(),
        included_count: k,
        total_count,
        comparable: true,
        not_comparable_reason: None,
        mean: None,
        std_dev: None,
        ci95_half_width: None,
        min: None,
        max: None,
        summary_kind: AggregateSummaryKind::IndividualOnly,
        lower_bound: any_lower_bound(metric, &contributors),
    };

    if metric.spec.sampling_sensitive
        && let Err(reason) = sampling_interval_comparable(&contributors)
    {
        return MetricAggregate {
            comparable: false,
            not_comparable_reason: Some(reason),
            summary_kind: AggregateSummaryKind::NotComparable,
            ..blank
        };
    }
    if metric.spec.uptime_sensitive
        && let Err(reason) = uptime_comparable(&contributors)
    {
        return MetricAggregate {
            comparable: false,
            not_comparable_reason: Some(reason),
            summary_kind: AggregateSummaryKind::NotComparable,
            ..blank
        };
    }
    if k == 0 {
        return blank;
    }

    let numbers: Vec<f64> = contributors
        .iter()
        .filter_map(|r| (metric.extract)(r))
        .collect();
    let mean = numbers.iter().sum::<f64>() / k as f64;
    let (min, max) = min_max(&numbers);
    let described = MetricAggregate {
        mean: Some(round2(mean)),
        min: Some(round2(min)),
        max: Some(round2(max)),
        ..blank
    };
    if k == 1 {
        return described;
    }
    if k < MIN_RUNS_PER_LEVEL_FOR_CI {
        // Never a 95 % CI below three runs: the range only.
        return MetricAggregate {
            summary_kind: AggregateSummaryKind::RangeOnly,
            ..described
        };
    }

    let var = numbers.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (k - 1) as f64;
    let std_dev = var.sqrt();
    let ci95 = student_t_975(k - 1) * std_dev / (k as f64).sqrt();
    MetricAggregate {
        std_dev: Some(round4(std_dev)),
        ci95_half_width: Some(round4(ci95)),
        summary_kind: AggregateSummaryKind::Ci95,
        ..described
    }
}

/// Two-sided 95% Student's-t critical value `t(0.975, df)`.
#[must_use]
pub(crate) fn student_t_975(df: usize) -> f64 {
    if df == 0 {
        return f64::NAN;
    }
    if df <= STUDENT_T_975_TABLE.len() {
        return STUDENT_T_975_TABLE[df - 1];
    }
    // Cornish-Fisher expansion around z = 1.959963984540054 (accurate to < 1e-5 for df > 30).
    let z = 1.959_963_984_540_054_f64;
    let d = df as f64;
    let g1 = (z.powi(3) + z) / 4.0;
    let g2 = (5.0 * z.powi(5) + 16.0 * z.powi(3) + 3.0 * z) / 96.0;
    z + g1 / d + g2 / (d * d)
}

/// `t(0.975, df)` for `df = 1..=30`. The report page carries the same table,
/// so its intervals are the same numbers.
pub(crate) const STUDENT_T_975_TABLE: [f64; 30] = [
    12.706_205, // df = 1
    4.302_653,  // df = 2 (n = 3)
    3.182_446,  // df = 3 (n = 4)
    2.776_445,  // df = 4
    2.570_582,  // df = 5
    2.446_912,  // df = 6
    2.364_624,  // df = 7
    2.306_004,  // df = 8
    2.262_157,  // df = 9
    2.228_139,  // df = 10
    2.200_985,  // df = 11
    2.178_813,  // df = 12
    2.160_369,  // df = 13
    2.144_787,  // df = 14
    2.131_450,  // df = 15
    2.119_905,  // df = 16
    2.109_816,  // df = 17
    2.100_922,  // df = 18
    2.093_024,  // df = 19
    2.085_963,  // df = 20
    2.079_614,  // df = 21
    2.073_873,  // df = 22
    2.068_658,  // df = 23
    2.063_899,  // df = 24
    2.059_539,  // df = 25
    2.055_529,  // df = 26
    2.051_831,  // df = 27
    2.048_407,  // df = 28
    2.045_230,  // df = 29
    2.042_272,  // df = 30
];
