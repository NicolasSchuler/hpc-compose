//! Plain-language comparison verdicts, interval phrasing, confounder ranking,
//! and contrast descriptions shared with the browser report script.

use std::collections::BTreeSet;

use super::factors::{FactorGroups, factor_short_name, pair_sampling_warning, row_confounds_pair};
use super::model::{
    ComparisonVerdict, ConfounderSummary, FactorHint, FactorMatrixRow, IntervalKind,
    MetricContrast, RunInclusionStatus, VerdictId, VerdictStatus, fixed, join_and, signed,
};
use super::stats::{VERDICT_METRICS, metric_specs};

/// `3 runs per level`, or `2 vs 3 runs` (treatment first) when the levels
/// have different numbers of runs.
pub(super) fn runs_phrase(c: &MetricContrast) -> String {
    if c.n_treat == c.n_base {
        format!(
            "{} run{} per level",
            c.n_base,
            if c.n_base == 1 { "" } else { "s" }
        )
    } else {
        format!("{} vs {} runs", c.n_treat, c.n_base)
    }
}

/// The interval of a contrast as a reader states it: `95 % CI −28.1 … −23.7 %`
/// or `range −31.2 … −24.4 %`, in percent of the baseline mean (percentage
/// points for a metric that is itself a percentage, metric units when the
/// baseline mean is zero). `None` for a single pair, which has no interval.
pub(crate) fn interval_phrase(c: &MetricContrast) -> Option<String> {
    let lead = match c.interval_kind {
        IntervalKind::WelchCi95 => "95 % CI",
        IntervalKind::PairwiseRange => "range",
        IntervalKind::SinglePair => return None,
    };
    let (low, high) = (c.interval_low?, c.interval_high?);
    let (low, high, unit) = if c.unit == "%" {
        (signed(low, 1), signed(high, 1), "pp")
    } else if let (Some(low), Some(high)) = (c.interval_low_pct, c.interval_high_pct) {
        (signed(low, 1), signed(high, 1), "%")
    } else {
        (signed(low, 2), signed(high, 2), c.unit.as_str())
    };
    // Bounds that read the same say that the runs did not vary, not that
    // the difference is known exactly.
    if low == high {
        return Some(format!("{lead} {low} {unit} with no spread between runs"));
    }
    Some(format!("{lead} {low} … {high} {unit}"))
}

/// The runs a contrast lacks for a Welch 95 % interval, such as
/// `1 TP_SIZE=2 run` or `2 TP_SIZE=1 runs and 1 TP_SIZE=2 run`; `None` when
/// both levels have enough.
pub(super) fn runs_to_add(c: &MetricContrast, factor: &str) -> Option<String> {
    let need = |count: usize, level: &str| {
        (count > 0).then(|| {
            format!(
                "{count} {factor}={level} run{}",
                if count == 1 { "" } else { "s" }
            )
        })
    };
    let parts: Vec<String> = [
        need(c.runs_to_add_base, &c.baseline_level),
        need(c.runs_to_add_treat, &c.treatment_level),
    ]
    .into_iter()
    .flatten()
    .collect();
    (!parts.is_empty()).then(|| join_and(&parts))
}

/// Size and direction of a contrast for a sentence: the size (`25.9 %`,
/// `22.9 percentage points`, or metric units when the baseline mean is zero)
/// and `-1`, `0` or `1` for lower, the same, or higher. The direction follows
/// the digits shown, so a difference that rounds to zero is "the same".
pub(super) fn difference_size(c: &MetricContrast) -> (String, i8) {
    let diff = c.mean_treat - c.mean_base;
    let (value, decimals, unit) = if c.unit == "%" {
        (diff, 1, "percentage points")
    } else if let Some(pct) = c.delta_pct {
        (pct, 1, "%")
    } else {
        (diff, 2, c.unit.as_str())
    };
    let shown = fixed(value.abs(), decimals);
    let direction = if shown.chars().all(|ch| ch == '0' || ch == '.') {
        0
    } else if value < 0.0 {
        -1
    } else {
        1
    };
    (format!("{shown} {unit}"), direction)
}

/// `Wall time is 27.2 % lower with TP_SIZE=2 than with TP_SIZE=1`.
pub(super) fn observed_difference(c: &MetricContrast, factor: &str) -> String {
    let (size, direction) = difference_size(c);
    let (treat, base) = (
        format!("{factor}={}", c.treatment_level),
        format!("{factor}={}", c.baseline_level),
    );
    let subject = if c.lower_bound {
        format!("Observed {}", c.prose_label)
    } else {
        c.label.clone()
    };
    match direction {
        0 => format!("{subject} is the same with {treat} and {base}"),
        d => format!(
            "{subject} is {size} {} with {treat} than with {base}",
            if d < 0 { "lower" } else { "higher" }
        ),
    }
}

/// ` (range −31.2 … −24.4 %; 2 vs 3 runs)`, or nothing for a single pair.
pub(super) fn certainty_parenthesis(c: &MetricContrast) -> String {
    match interval_phrase(c) {
        Some(interval) => format!(" ({interval}; {})", runs_phrase(c)),
        None => String::new(),
    }
}

/// Whether the Welch 95 % interval of a contrast excludes zero, requiring
/// same-sign agreement between the arithmetic bounds and, for non-percentage
/// ratio CIs, the log-ratio percentage bounds so opposite-sign intervals
/// (such as strongly bimodal positive distributions) never claim significance.
pub(super) fn excludes_zero(c: &MetricContrast) -> bool {
    if c.interval_kind != IntervalKind::WelchCi95 {
        return false;
    }
    let abs_bounds = c.interval_low.zip(c.interval_high);
    let pct_bounds = (c.unit != "%")
        .then(|| c.interval_low_pct.zip(c.interval_high_pct))
        .flatten();
    match (abs_bounds, pct_bounds) {
        (Some((lo, hi)), Some((lo_pct, hi_pct))) => {
            (lo > 0.0 && lo_pct > 0.0) || (hi < 0.0 && hi_pct < 0.0)
        }
        (Some((lo, hi)), None) => lo > 0.0 || hi < 0.0,
        (None, Some((lo_pct, hi_pct))) => lo_pct > 0.0 || hi_pct < 0.0,
        (None, None) => false,
    }
}

/// How many confounders the verdict sentence names; its reasons list all.
pub(super) const NAMED_CONFOUNDERS: usize = 2;

/// Reading order of confounders: the hardware and software the runs had, the
/// resources they asked for, the workload settings, then provenance,
/// telemetry collection, and outcomes, which follow from the rest.
pub(crate) fn confounder_rank(section: &str) -> usize {
    match section {
        "host" => 0,
        "resources" => 1,
        "config" => 2,
        "provenance" => 3,
        "evidence" => 4,
        "outcome" => 5,
        _ => 6,
    }
}

/// `a, b, c and 4 more`: at most three paths, then a count.
pub(super) fn listed_paths(paths: &[String]) -> String {
    if paths.len() <= 3 {
        join_and(paths)
    } else {
        format!("{} and {} more", paths[..3].join(", "), paths.len() - 3)
    }
}

/// The verdict without a primary factor: the `--factor` the reader passed
/// and why it cannot split the runs, or the settings to choose from.
pub(super) fn no_factor_verdict(hint: FactorHint<'_>) -> ComparisonVerdict {
    let candidates = hint.candidates;
    let headline = match hint.rejected {
        Some(rejected) => format!(
            "The runs are described but not compared: --factor {} {}.",
            rejected.path, rejected.reason
        ),
        None => {
            "No primary factor is selected, so the runs are described but not compared.".to_string()
        }
    };
    let detail = match (candidates.len(), hint.rejected.is_some()) {
        (0, _) => match (hint.has_redacted_snapshots, hint.script_sha256_differs) {
            (true, true) => {
                "Visible config settings match, but redacted export fields (environment, commands, \
                 scripts, volumes) were omitted and rendered script SHA-256 differs across runs — \
                 something outside visible settings changed (pass --factor script_sha256 to group \
                 by script)."
                    .to_string()
            }
            (true, false) => {
                "Visible config settings match, but redacted export fields (environment, commands, \
                 scripts, volumes) were omitted during export and may differ."
                    .to_string()
            }
            (false, true) => {
                "Visible config and resource settings match, but rendered script SHA-256 differs \
                 across runs — something outside visible settings changed (pass --factor \
                 script_sha256 to group by script)."
                    .to_string()
            }
            (false, false) => "No config or resource setting differs across the runs.".to_string(),
        },
        (1, _) => format!("The one setting that differs is {}.", candidates[0]),
        (n, true) => format!(
            "The {n} settings that differ are {}.",
            listed_paths(candidates)
        ),
        (n, false) => format!(
            "{n} config/resource settings differ ({}); choose one with --factor to compare its \
             levels.",
            listed_paths(candidates)
        ),
    };
    verdict(
        VerdictId::NoFactor,
        VerdictStatus::Inconclusive,
        headline,
        detail,
        Vec::new(),
    )
}

pub(super) struct VerdictInputs<'a> {
    pub(super) selected_factor: Option<&'a str>,
    pub(super) factor_hint: FactorHint<'a>,
    pub(super) inclusions: &'a [RunInclusionStatus],
    pub(super) selection: &'a [bool],
    pub(super) groups: &'a FactorGroups<'a>,
    pub(super) contrasts: &'a [MetricContrast],
    pub(super) confounders: &'a [ConfounderSummary],
    pub(super) confounder_rows: &'a [&'a FactorMatrixRow],
    pub(super) factor_consequence_labels: &'a [String],
}

/// Appends plain-language context about factor consequences and withheld
/// sampling-sensitive metrics to an unconfounded verdict detail.
pub(super) fn append_verdict_context(
    mut detail: String,
    consequence_labels: &[String],
    sampling_warning: Option<&str>,
) -> String {
    if !consequence_labels.is_empty() {
        let listed = listed_paths(consequence_labels);
        let verb = if consequence_labels.len() == 1 {
            "differs"
        } else {
            "differ"
        };
        let sentence = format!(
            "The {listed} {verb} as a result of this choice; no uncontrolled setting differs."
        );
        if detail.is_empty() {
            detail = sentence;
        } else {
            detail.push(' ');
            detail.push_str(&sentence);
        }
    }
    if let Some(warn) = sampling_warning {
        let sentence = format!(
            "{} (GPU energy, idle GPU time and GPU utilization contrasts were withheld; wall time \
             remains comparable).",
            capitalize(warn)
        );
        if detail.is_empty() {
            detail = sentence;
        } else {
            detail.push(' ');
            detail.push_str(&sentence);
        }
    }
    detail
}

pub(super) fn verdict(
    id: VerdictId,
    status: VerdictStatus,
    headline: String,
    detail: String,
    reasons: Vec<String>,
) -> ComparisonVerdict {
    ComparisonVerdict {
        id,
        status,
        headline,
        detail,
        reasons,
    }
}

/// The verdict of one selection. A difference is only called significant
/// when the Welch 95 % interval of a verdict metric excludes zero and no
/// other setting differs between the two levels; with fewer than
/// [`MIN_RUNS_PER_LEVEL_FOR_CI`] runs in a level the sentence states the
/// observed range and what to add.
pub(super) fn build_verdict(inputs: &VerdictInputs<'_>) -> ComparisonVerdict {
    let total = inputs.inclusions.len();
    let counted = |idx: usize| inputs.selection.get(idx).copied().unwrap_or(false);
    let included = (0..total).filter(|&idx| counted(idx)).count();
    let exclusion_reasons: Vec<String> = inputs
        .inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| !counted(*idx))
        .map(|(_, r)| {
            if r.exclusion_reasons.is_empty() {
                format!("{}: left out of this selection", r.job_id)
            } else {
                format!("{}: {}", r.job_id, r.exclusion_reasons.join("; "))
            }
        })
        .collect();
    if included < 2 {
        return verdict(
            VerdictId::TooFewRuns,
            VerdictStatus::Inconclusive,
            format!(
                "Too few runs to compare: {included} of {total} {} counted, and at least two are \
                 needed.",
                if included == 1 { "is" } else { "are" }
            ),
            String::new(),
            exclusion_reasons,
        );
    }
    let Some(factor_path) = inputs.selected_factor else {
        return no_factor_verdict(inputs.factor_hint);
    };
    let factor = factor_short_name(factor_path);
    if inputs.groups.populated_level_count() < 2 {
        return verdict(
            VerdictId::SingleLevel,
            VerdictStatus::Inconclusive,
            format!("Every counted run uses the same {factor}, so there is nothing to compare."),
            String::new(),
            exclusion_reasons,
        );
    }
    let primary: Vec<&MetricContrast> = inputs
        .contrasts
        .iter()
        .filter(|c| VERDICT_METRICS.contains(&c.metric.as_str()))
        .collect();
    let Some(first) = primary.first().copied() else {
        return verdict(
            VerdictId::NoMetrics,
            VerdictStatus::Inconclusive,
            format!(
                "Wall time, GPU energy and GPU utilization are missing for at least one {factor} \
                 level, so the levels cannot be compared."
            ),
            String::new(),
            Vec::new(),
        );
    };
    // One pair of levels decides the sentence: the first treatment level
    // against the baseline.
    let pair: Vec<&MetricContrast> = primary
        .iter()
        .copied()
        .filter(|c| c.treatment_level == first.treatment_level)
        .collect();
    let evidence_lines: Vec<String> = pair.iter().map(|c| describe_contrast(c)).collect();
    let needed = runs_to_add(first, &factor);
    let base_pos = inputs
        .groups
        .levels
        .iter()
        .position(|l| l == &first.baseline_level);
    let treat_pos = inputs
        .groups
        .levels
        .iter()
        .position(|l| l == &first.treatment_level);

    if first.confounded {
        let specs = metric_specs();
        let first_metric = specs.iter().find(|m| m.spec.metric == first.metric);
        let pair_confounder_paths: BTreeSet<&str> = match (base_pos, treat_pos, first_metric) {
            (Some(bp), Some(tp), Some(metric)) => {
                let base_idx =
                    inputs
                        .groups
                        .metric_contributor_indices(inputs.inclusions, bp, metric);
                let treat_idx =
                    inputs
                        .groups
                        .metric_contributor_indices(inputs.inclusions, tp, metric);
                inputs
                    .confounder_rows
                    .iter()
                    .filter(|row| row_confounds_pair(row, &base_idx, &treat_idx, inputs.inclusions))
                    .map(|row| row.path.as_str())
                    .collect()
            }
            _ => BTreeSet::new(),
        };
        let mut between: Vec<&ConfounderSummary> = inputs
            .confounders
            .iter()
            .filter(|c| pair_confounder_paths.contains(c.path.as_str()))
            .collect();
        between.sort_by_key(|c| confounder_rank(&c.section));
        let named: Vec<String> = between
            .iter()
            .take(NAMED_CONFOUNDERS)
            .map(|c| {
                // A plain label reads with an article; a raw path does not.
                if c.plain_label == c.path {
                    c.plain_label.clone()
                } else {
                    format!("the {}", c.plain_label)
                }
            })
            .collect();
        let plain: Vec<String> = between
            .iter()
            .take(NAMED_CONFOUNDERS)
            .map(|c| c.plain_label.clone())
            .collect();
        let unnamed = between.len() - named.len();
        let (named_text, plain_text) = if unnamed == 0 {
            (join_and(&named), join_and(&plain))
        } else {
            let others = format!(
                "{unnamed} other recorded field{}",
                if unnamed == 1 { "" } else { "s" }
            );
            (
                format!("{} and {others}", named.join(", ")),
                format!("{} and the {others} listed", plain.join(", ")),
            )
        };
        let scope = if first.interval_kind == IntervalKind::SinglePair {
            "in this one pair of runs"
        } else {
            "in these runs"
        };
        let mut detail = format!("To attribute it, compare runs that share the same {plain_text}.");
        if let Some(needed) = &needed {
            detail.push_str(&format!(" For a 95 % CI, also add {needed}."));
        }
        return verdict(
            VerdictId::Confounded,
            VerdictStatus::Confounded,
            format!(
                "{} {scope}{}, but {named_text} also differ{} between the two groups, so the {} \
                 cannot be attributed to {factor} alone.",
                observed_difference(first, &factor),
                certainty_parenthesis(first),
                if between.len() == 1 { "s" } else { "" },
                if difference_size(first).1 == 0 {
                    "result"
                } else {
                    "difference"
                }
            ),
            detail,
            between
                .iter()
                .map(|c| format!("{}: {}", c.plain_label, c.values_summary))
                .collect(),
        );
    }

    let pair_sampling_warning = match (base_pos, treat_pos) {
        (Some(bp), Some(tp)) => pair_sampling_warning(
            &inputs.groups.included[bp],
            &inputs.groups.included[tp],
            &first.baseline_level,
            &first.treatment_level,
            inputs.selected_factor,
        ),
        _ => None,
    };

    let significant: Vec<&MetricContrast> = pair
        .iter()
        .copied()
        .filter(|c| !c.confounded && excludes_zero(c))
        .collect();
    if let Some(lead) = significant.first().copied() {
        let (size, direction) = difference_size(lead);
        let actual_dir = if direction != 0 {
            direction
        } else if lead.mean_treat < lead.mean_base {
            -1
        } else {
            1
        };
        let shown_size = if direction == 0 {
            if lead.unit == "%" {
                "< 0.1 percentage points".to_string()
            } else if lead.delta_pct.is_some() {
                "< 0.1 %".to_string()
            } else {
                format!("< 0.01 {}", lead.unit)
            }
        } else {
            size
        };
        let others: Vec<String> = significant[1..]
            .iter()
            .map(|c| {
                if c.lower_bound {
                    format!("observed {} (lower-bound telemetry)", c.prose_label)
                } else {
                    c.prose_label.clone()
                }
            })
            .collect();
        let ci_unclear: Vec<String> = pair
            .iter()
            .filter(|c| {
                !c.confounded && !excludes_zero(c) && c.interval_kind == IntervalKind::WelchCi95
            })
            .map(|c| c.prose_label.clone())
            .collect();
        let underpowered: Vec<String> = pair
            .iter()
            .filter(|c| !c.confounded && c.interval_kind != IntervalKind::WelchCi95)
            .map(|c| c.prose_label.clone())
            .collect();
        let confounded_others: Vec<String> = pair
            .iter()
            .filter(|c| c.confounded)
            .map(|c| c.prose_label.clone())
            .collect();
        let mut detail_parts: Vec<String> = Vec::new();
        let lead_in = |items: &[String], parts: &[String]| {
            if parts.is_empty() {
                capitalize(&join_and(items))
            } else {
                join_and(items)
            }
        };
        if !others.is_empty() {
            detail_parts.push(format!(
                "{} also differ{}",
                capitalize(&join_and(&others)),
                if others.len() == 1 { "s" } else { "" }
            ));
        }
        if !ci_unclear.is_empty() {
            detail_parts.push(format!(
                "{} show{} no clear difference ({} 95 % CI includes zero)",
                lead_in(&ci_unclear, &detail_parts),
                if ci_unclear.len() == 1 { "s" } else { "" },
                if ci_unclear.len() == 1 {
                    "its"
                } else {
                    "their"
                }
            ));
        }
        if !underpowered.is_empty() {
            detail_parts.push(format!(
                "{} ha{} too few runs for a 95 % CI",
                lead_in(&underpowered, &detail_parts),
                if underpowered.len() == 1 { "s" } else { "ve" }
            ));
        }
        if !confounded_others.is_empty() {
            detail_parts.push(format!(
                "{} {} confounded by another differing setting",
                lead_in(&confounded_others, &detail_parts),
                if confounded_others.len() == 1 {
                    "is"
                } else {
                    "are"
                }
            ));
        }
        let detail = if detail_parts.is_empty() {
            "The 95 % Welch interval of the difference excludes zero.".to_string()
        } else {
            format!("{}.", detail_parts.join("; "))
        };
        let detail = append_verdict_context(
            detail,
            inputs.factor_consequence_labels,
            pair_sampling_warning.as_deref(),
        );
        let headline = if lead.lower_bound {
            format!(
                "Observed {} is {shown_size} {} with {factor}={} than with {factor}={}{}; \
                 lower-bound telemetry, so total {} cannot be ordered.",
                lead.prose_label,
                if actual_dir < 0 { "lower" } else { "higher" },
                lead.treatment_level,
                lead.baseline_level,
                certainty_parenthesis(lead),
                lead.prose_label
            )
        } else {
            format!(
                "{factor}={} {} {} by {shown_size} compared with {factor}={}{}.",
                lead.treatment_level,
                if actual_dir < 0 { "lowers" } else { "raises" },
                lead.prose_label,
                lead.baseline_level,
                certainty_parenthesis(lead)
            )
        };
        return verdict(
            VerdictId::Significant,
            VerdictStatus::Significant,
            headline,
            detail,
            evidence_lines,
        );
    }
    let ci_metrics: Vec<&MetricContrast> = pair
        .iter()
        .copied()
        .filter(|c| !c.confounded && c.interval_kind == IntervalKind::WelchCi95)
        .collect();
    if first.interval_kind == IntervalKind::WelchCi95 && !ci_metrics.is_empty() {
        let labels: Vec<String> = ci_metrics.iter().map(|c| c.prose_label.clone()).collect();
        let underpowered: Vec<&MetricContrast> = pair
            .iter()
            .copied()
            .filter(|c| !c.confounded && c.interval_kind != IntervalKind::WelchCi95)
            .collect();
        let confounded_others: Vec<String> = pair
            .iter()
            .filter(|c| c.confounded)
            .map(|c| c.prose_label.clone())
            .collect();
        let mut detail_parts: Vec<String> = Vec::new();
        if !underpowered.is_empty() {
            let names: Vec<String> = underpowered.iter().map(|c| c.prose_label.clone()).collect();
            let add = runs_to_add(underpowered[0], &factor)
                .map(|n| format!(": add {n}"))
                .unwrap_or_default();
            detail_parts.push(format!(
                "{} ha{} too few runs for a 95 % CI{add}",
                capitalize(&join_and(&names)),
                if names.len() == 1 { "s" } else { "ve" }
            ));
        }
        if !confounded_others.is_empty() {
            detail_parts.push(format!(
                "{} {} confounded by another differing setting",
                if detail_parts.is_empty() {
                    capitalize(&join_and(&confounded_others))
                } else {
                    join_and(&confounded_others)
                },
                if confounded_others.len() == 1 {
                    "is"
                } else {
                    "are"
                }
            ));
        }
        let detail = if detail_parts.is_empty() {
            String::new()
        } else {
            format!("{}.", detail_parts.join("; "))
        };
        let detail = append_verdict_context(
            detail,
            inputs.factor_consequence_labels,
            pair_sampling_warning.as_deref(),
        );
        return verdict(
            VerdictId::NoDifference,
            VerdictStatus::NoDifference,
            format!(
                "No clear difference between {factor}={} and {factor}={}: the 95 % Welch \
                 interval{} for {} include{} zero ({}).",
                first.treatment_level,
                first.baseline_level,
                if labels.len() == 1 { "" } else { "s" },
                join_and(&labels),
                if labels.len() == 1 { "s" } else { "" },
                runs_phrase(first)
            ),
            detail,
            evidence_lines,
        );
    }
    if first.interval_kind == IntervalKind::SinglePair {
        let detail = match needed {
            Some(n) => format!(
                "One run per level shows a difference, not how certain it is: add {n} for a 95 % \
                 CI."
            ),
            None => "One run per level shows a difference, not how certain it is.".to_string(),
        };
        let detail = append_verdict_context(
            detail,
            inputs.factor_consequence_labels,
            pair_sampling_warning.as_deref(),
        );
        return verdict(
            VerdictId::SinglePair,
            VerdictStatus::Inconclusive,
            format!(
                "{} in this one pair of runs.",
                observed_difference(first, &factor)
            ),
            detail,
            evidence_lines,
        );
    }
    let detail = match needed {
        Some(n) => format!("Too few runs for a 95 % CI: add {n}."),
        None => "Too few runs for a 95 % CI.".to_string(),
    };
    let detail = append_verdict_context(
        detail,
        inputs.factor_consequence_labels,
        pair_sampling_warning.as_deref(),
    );
    verdict(
        VerdictId::RangeOnly,
        VerdictStatus::Inconclusive,
        format!(
            "{} in these runs{}.",
            observed_difference(first, &factor),
            certainty_parenthesis(first)
        ),
        detail,
        evidence_lines,
    )
}

/// First letter in upper case.
pub(super) fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// `Wall time: 52.00 → 48.00 s (−7.7 %), 95 % CI −6.10 … −1.90 s`.
pub(super) fn describe_contrast(c: &MetricContrast) -> String {
    // A difference between two percentages is stated in percentage points.
    let percentage = c.unit == "%";
    let delta = if percentage {
        format!(" ({} pp)", signed(c.mean_treat - c.mean_base, 1))
    } else {
        c.delta_pct
            .map(|d| format!(" ({} %)", signed(d, 1)))
            .unwrap_or_default()
    };
    let bound_unit = if percentage { "pp" } else { c.unit.as_str() };
    let interval = match (c.interval_kind, c.interval_low, c.interval_high) {
        (IntervalKind::WelchCi95, Some(lo), Some(hi)) => {
            format!(
                ", 95 % CI {} … {} {bound_unit}",
                signed(lo, 2),
                signed(hi, 2)
            )
        }
        (IntervalKind::PairwiseRange, Some(lo), Some(hi)) => {
            format!(", range {} … {} {bound_unit}", signed(lo, 2), signed(hi, 2))
        }
        _ => ", single pair".to_string(),
    };
    let (base_bound, treat_bound) = if c.base_lower_bound || c.treat_lower_bound {
        (
            if c.base_lower_bound { "≥ " } else { "" },
            if c.treat_lower_bound { "≥ " } else { "" },
        )
    } else if c.lower_bound {
        ("≥ ", "≥ ")
    } else {
        ("", "")
    };
    format!(
        "{}: {base_bound}{} → {treat_bound}{} {}{delta}{interval}",
        c.label,
        fixed(c.mean_base, 2),
        fixed(c.mean_treat, 2),
        c.unit
    )
}
