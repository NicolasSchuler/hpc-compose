//! One-line finding summaries, human duration/memory/offset formatting,
//! device-on-node labels, and deterministic device listing order.

use crate::memory::format_memory_mib;
use crate::time_util::format_duration_human;

use super::imbalance::IMBALANCE_SPREAD_PP;

/// Longest [`super::PatternFinding::short_summary`], in characters.
pub(super) const SHORT_SUMMARY_MAX_CHARS: usize = 40;
/// Characters a node name keeps at least while the device name next to it
/// stays whole in a short summary: one on each side of the ellipsis.
const SHORT_SUMMARY_NODE_MIN_CHARS: usize = 3;
/// Characters a device name keeps at least when it is too long to stay whole
/// and is shortened together with the node name.
const SHORT_SUMMARY_DEVICE_MIN_CHARS: usize = 5;

/// A duration in seconds as every text of a finding states it: rounded to
/// whole seconds and printed through [`format_duration_human`].
pub(super) fn human_duration(seconds: f64) -> String {
    format_duration_human(seconds.max(0.0).round() as u64)
}

/// Two amounts of memory in MiB joined by `joiner`, each printed through
/// [`format_memory_mib`]. The unit is written once when both amounts share
/// it: `451.3 to 492.6 GiB`, but `900 MiB to 1.1 GiB`.
pub(super) fn memory_range(first_mib: f64, last_mib: f64, joiner: &str) -> String {
    let first = format_memory_mib(first_mib);
    let last = format_memory_mib(last_mib);
    match (first.rsplit_once(' '), last.rsplit_once(' ')) {
        (Some((first_amount, first_unit)), Some((_, last_unit))) if first_unit == last_unit => {
            format!("{first_amount} {joiner} {last}")
        }
        _ => format!("{first} {joiner} {last}"),
    }
}

/// The numbers of one detector that its one-line phrase states.
pub(super) enum ShortSummaryFacts<'a> {
    /// GPU did no work for the entire observed duration.
    GpuNeverUsed { duration_seconds: f64 },
    /// GPU was undeclared-idle for most of the observed run.
    GpuMostlyIdle { idle_seconds: f64, idle_pct: f64 },
    /// Undeclared idle seconds after the last busy sample.
    GpuIdleAtEnd { idle_seconds: f64 },
    /// Subset of allocated GPUs did no work while other(s) were busy.
    UnusedGpus { idle_count: usize, total: usize },
    /// Undeclared idle seconds before the GPUs became active.
    StartupIdle { idle_seconds: f64 },
    /// Low end of the utilization swing and the period of the dips.
    PeriodicDips { low_pct: f64, period_seconds: f64 },
    /// The device whose mean lags the median device mean by `lag_pp`, by its
    /// node and its display name ([`super::DevicePoint::name`]).
    LaggingGpu {
        node: &'a str,
        name: &'a str,
        lag_pp: f64,
    },
    /// No device lags, but this share (`0.0..=1.0`) of the active ticks has
    /// a spread across GPUs above [`IMBALANCE_SPREAD_PP`].
    GpuSpread { wide_tick_fraction: f64 },
    /// Robust growth rate of GPU memory.
    VramGrowth { slope_mib_per_min: f64 },
    /// Number of gaps and their total length.
    TelemetryGaps { count: usize, total_seconds: f64 },
}

/// The one-line phrase of a finding: at most [`SHORT_SUMMARY_MAX_CHARS`]
/// characters, no trailing period, built from the numbers the detector
/// computed and never from the long summary. Durations go through
/// [`format_duration_human`] and memory amounts through
/// [`format_memory_mib`], percentages are integers. A node name that
/// would not fit is shortened with a middle ellipsis ([`fit_device_name`]);
/// `GPU <index>` and the numbers never are.
pub(super) fn short_summary(facts: ShortSummaryFacts<'_>) -> String {
    let duration = human_duration;
    let phrase = match facts {
        ShortSummaryFacts::GpuNeverUsed { duration_seconds } => {
            format!("GPU did no work for {}", duration(duration_seconds))
        }
        ShortSummaryFacts::GpuMostlyIdle {
            idle_seconds,
            idle_pct,
        } => format!("GPU idle {} ({idle_pct:.0}%)", duration(idle_seconds)),
        ShortSummaryFacts::GpuIdleAtEnd { idle_seconds } => {
            format!("GPU idle for the last {}", duration(idle_seconds))
        }
        ShortSummaryFacts::UnusedGpus { idle_count, total } => {
            format!("{idle_count} of {total} GPUs did no work")
        }
        ShortSummaryFacts::StartupIdle { idle_seconds } => {
            format!("GPUs idle for the first {}", duration(idle_seconds))
        }
        ShortSummaryFacts::PeriodicDips {
            low_pct,
            period_seconds,
        } => format!(
            "dips to {low_pct:.0}% about every {}",
            duration(period_seconds)
        ),
        ShortSummaryFacts::LaggingGpu { node, name, lag_pp } => {
            let statement = format!(" runs {lag_pp:.0} pp below median");
            let name_budget = SHORT_SUMMARY_MAX_CHARS.saturating_sub(statement.chars().count());
            format!("{}{statement}", fit_device_name(node, name, name_budget))
        }
        ShortSummaryFacts::GpuSpread { wide_tick_fraction } => format!(
            "GPUs over {IMBALANCE_SPREAD_PP:.0} pp apart in {:.0}% of ticks",
            wide_tick_fraction * 100.0
        ),
        ShortSummaryFacts::VramGrowth { slope_mib_per_min } => {
            format!("GPU memory +{}/min", format_memory_mib(slope_mib_per_min))
        }
        ShortSummaryFacts::TelemetryGaps {
            count,
            total_seconds,
        } => format!(
            "{count} gap{}, {} unobserved",
            if count == 1 { "" } else { "s" },
            duration(total_seconds)
        ),
    };
    // Every phrase above fits with numbers a run can produce; this keeps the
    // length limit a guarantee for any input.
    middle_ellipsis(&phrase, SHORT_SUMMARY_MAX_CHARS)
}

/// How prose names a device on a node: `node-02 GPU 2`, and the device name
/// alone for a job whose sampler recorded no node name. `name` is the display
/// name of the device ([`super::DevicePoint::name`]).
#[must_use]
pub(crate) fn device_on_node(node: &str, name: &str) -> String {
    if node.is_empty() {
        name.to_string()
    } else {
        format!("{node} {name}")
    }
}

/// [`device_on_node`] in at most `budget` characters.
///
/// What does not fit is taken from the middle of the node name first: the
/// device name stays whole as long as the node keeps
/// [`SHORT_SUMMARY_NODE_MIN_CHARS`], which every `GPU <index>` name allows.
/// Only a device name too long for that (the UUID of a device without a
/// recorded index) is shortened as well: the node then keeps its full name
/// while the device still gets [`SHORT_SUMMARY_DEVICE_MIN_CHARS`], and beyond
/// that both lose their middle.
fn fit_device_name(node: &str, name: &str, budget: usize) -> String {
    if node.is_empty() {
        return middle_ellipsis(name, budget);
    }
    let (node_len, name_len) = (node.chars().count(), name.chars().count());
    if node_len + 1 + name_len <= budget {
        return device_on_node(node, name);
    }
    // One character joins the two names.
    let available = budget.saturating_sub(1);
    let name_budget = if name_len + SHORT_SUMMARY_NODE_MIN_CHARS <= available {
        name_len
    } else {
        available
            .saturating_sub(node_len)
            .max(SHORT_SUMMARY_DEVICE_MIN_CHARS.min(available / 2))
            .min(name_len)
    };
    device_on_node(
        &middle_ellipsis(node, available - name_budget),
        &middle_ellipsis(name, name_budget),
    )
}

/// The order devices are listed in: by node name, then by recorded index as a
/// number (`GPU 10` after `GPU 9`), then by device key. A device without an
/// index number comes after the devices of its node that have one.
///
/// Both sides are `(node, index number, device key)`.
#[must_use]
pub(crate) fn device_listing_order(
    a: (&str, Option<u64>, &str),
    b: (&str, Option<u64>, &str),
) -> std::cmp::Ordering {
    fn rank<'a>(
        (node, index, key): (&'a str, Option<u64>, &'a str),
    ) -> (&'a str, bool, Option<u64>, &'a str) {
        (node, index.is_none(), index, key)
    }
    rank(a).cmp(&rank(b))
}

/// `text` in at most `max_chars` characters: when it is longer, its middle is
/// replaced by `…` so both ends stay readable.
pub(super) fn middle_ellipsis(text: &str, max_chars: usize) -> String {
    let len = text.chars().count();
    if len <= max_chars {
        return text.to_string();
    }
    if max_chars == 0 {
        return String::new();
    }
    let kept = max_chars - 1;
    let head = kept.div_ceil(2);
    let tail = kept - head;
    text.chars()
        .take(head)
        .chain(std::iter::once('…'))
        .chain(text.chars().skip(len - tail))
        .collect()
}

/// An offset into the run as a clock reading, `+35:00`, or `+1:05:00` in a
/// run of an hour or more: the form every surface uses for a window of the
/// run.
pub(crate) fn format_run_offset(rel_s: f64, span_s: f64) -> String {
    let total = rel_s.max(0.0).round() as u64;
    if span_s >= 3600.0 {
        format!(
            "+{}:{:02}:{:02}",
            total / 3600,
            total % 3600 / 60,
            total % 60
        )
    } else {
        format!("+{:02}:{:02}", total / 60, total % 60)
    }
}
