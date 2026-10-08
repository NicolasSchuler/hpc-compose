//! Temporal coverage gates for advisory GPU reduction candidates.

use super::{AccountingSnapshot, GpuActivitySummary};
use crate::job::scheduler::parse_scheduler_timestamp;

const MINIMUM_SPAN_PERCENT: u128 = 80;
const MAXIMUM_GAP_PERCENT: u128 = 20;

pub(super) struct GpuSamplingCoverage {
    pub(super) sufficient: bool,
    pub(super) detail: String,
}

pub(super) fn assess_gpu_sampling(
    summary: Option<&GpuActivitySummary>,
    interval_seconds: Option<u64>,
    accounting: Option<&AccountingSnapshot>,
    job_id: &str,
) -> GpuSamplingCoverage {
    let result = sampling_evidence(summary, interval_seconds, accounting, job_id);
    GpuSamplingCoverage {
        sufficient: result.is_ok(),
        detail: match result {
            Ok(evidence) | Err(evidence) => evidence,
        },
    }
}

fn sampling_evidence(
    summary: Option<&GpuActivitySummary>,
    interval_seconds: Option<u64>,
    accounting: Option<&AccountingSnapshot>,
    job_id: &str,
) -> Result<String, String> {
    let summary = summary.ok_or("GPU sample history is unavailable")?;
    let interval = interval_seconds
        .filter(|interval| *interval > 0)
        .ok_or("GPU sampling interval is missing or zero in sampler metadata")?;
    let times = summary.sample_times.as_ref().ok_or(
        "GPU sample timestamps are invalid or lack the expected UTC format; temporal coverage is unknown",
    )?;
    if times.len() < 3 || times.len() != summary.sample_count {
        return Err(
            "GPU temporal coverage requires at least three distinct valid timestamps".into(),
        );
    }

    let accounting = accounting
        .filter(|snapshot| snapshot.available)
        .ok_or("GPU temporal coverage needs final allocation accounting")?;
    let mut rows = accounting
        .rows
        .iter()
        .filter(|row| row.job_id_raw == job_id);
    let row = rows.next().ok_or("allocation time bounds are missing")?;
    if rows.next().is_some() {
        return Err("multiple allocation rows leave the run's time bounds ambiguous".into());
    }
    let start = row.start.as_deref().and_then(parse_utc_timestamp);
    let end = row.end.as_deref().and_then(parse_utc_timestamp);
    let (start, end) = start.zip(end).filter(|(start, end)| end > start).ok_or(
        "allocation start/end timestamps are missing, invalid or not explicitly UTC; temporal coverage is unknown",
    )?;
    let duration = end - start;
    if !row
        .elapsed_raw_seconds
        .is_some_and(|elapsed| elapsed > 0 && elapsed.abs_diff(duration) <= 1)
    {
        return Err(
            "allocation time bounds disagree with elapsed accounting; temporal coverage is unknown"
                .into(),
        );
    }

    let first = *times.first().expect("at least three sample times");
    let last = *times.last().expect("at least three sample times");
    if first < start || last > end {
        return Err("GPU samples lie outside the accounted allocation window; check timestamps, clock alignment and the tracked run".into());
    }
    let span = last - first;
    // Include the unobserved start and end, not just gaps between samples.
    let mut longest_gap = first - start;
    let mut previous = first;
    for time in times.iter().skip(1) {
        longest_gap = longest_gap.max(time - previous);
        previous = *time;
    }
    longest_gap = longest_gap.max(end - last);
    let allowed_gap = u128::from(interval)
        .saturating_mul(2)
        .min((u128::from(duration) * MAXIMUM_GAP_PERCENT / 100).max(1));
    let detail = format!(
        "GPU samples span {span}s of the {duration}s allocation (at least {MINIMUM_SPAN_PERCENT}% required); longest gap including run edges is {longest_gap}s (at most {allowed_gap}s, limited by two {interval}s sampling intervals and {MAXIMUM_GAP_PERCENT}% of the run, with one-second timestamp resolution)"
    );
    if u128::from(span) * 100 < u128::from(duration) * MINIMUM_SPAN_PERCENT
        || u128::from(longest_gap) > allowed_gap
    {
        Err(detail)
    } else {
        Ok(detail)
    }
}

/// Only the canonical UTC format emitted by the sampler and accounting query
/// is accepted. The shared scheduler parser alone normalizes invalid dates.
pub(super) fn parse_utc_timestamp(value: &str) -> Option<u64> {
    let bytes = value.as_bytes();
    if bytes.len() != 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'Z'
        || !bytes.iter().enumerate().all(|(index, byte)| {
            matches!(index, 4 | 7 | 10 | 13 | 16 | 19) || byte.is_ascii_digit()
        })
    {
        return None;
    }
    let year = value[0..4].parse::<u32>().ok()?;
    let month = value[5..7].parse::<u32>().ok()?;
    let day = value[8..10].parse::<u32>().ok()?;
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if year < 1970
        || day == 0
        || day > days
        || value[11..13].parse::<u32>().ok()? > 23
        || value[14..16].parse::<u32>().ok()? > 59
        || value[17..19].parse::<u32>().ok()? > 59
    {
        return None;
    }
    parse_scheduler_timestamp(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn accounting() -> AccountingSnapshot {
        let mut accounting = super::super::tests::test_accounting();
        let row = &mut accounting.rows[0];
        row.start = Some("2026-04-10T10:00:00Z".into());
        row.end = Some("2026-04-10T10:01:00Z".into());
        row.elapsed_raw_seconds = Some(60);
        accounting
    }

    fn samples(offsets: &[u64]) -> GpuActivitySummary {
        let start = parse_utc_timestamp("2026-04-10T10:00:00Z").unwrap();
        GpuActivitySummary {
            sample_count: offsets.len(),
            sample_times: Some(offsets.iter().map(|offset| start + offset).collect()),
            ..Default::default()
        }
    }

    #[test]
    fn regular_samples_cover_the_run_and_allow_bounded_edge_gaps() {
        for offsets in [
            (0..=60).step_by(5).collect::<Vec<_>>(),
            (5..=55).step_by(5).collect(),
            (6..=54).step_by(6).collect(),
        ] {
            let coverage = assess_gpu_sampling(
                Some(&samples(&offsets)),
                Some(5),
                Some(&accounting()),
                "12345",
            );
            assert!(coverage.sufficient, "{}", coverage.detail);
            assert!(coverage.detail.contains("60s allocation"));
        }
    }

    #[test]
    fn clustered_sparse_and_incomplete_runs_cannot_support_reductions() {
        for (offsets, interval) in [
            (vec![0, 1, 2], 5),
            (vec![58, 59, 60], 5),
            (vec![0, 5, 10, 50, 55, 60], 5),
            (vec![15, 20, 25, 30, 35, 40, 45, 50, 55, 60], 5),
            (vec![0, 5, 10, 15, 20, 25, 30, 35, 40, 45], 5),
            (vec![0, 30, 60], 30),
            (vec![0, 30, 60], u64::MAX),
        ] {
            let coverage = assess_gpu_sampling(
                Some(&samples(&offsets)),
                Some(interval),
                Some(&accounting()),
                "12345",
            );
            assert!(!coverage.sufficient, "{offsets:?}, {interval}");
            assert!(coverage.detail.contains("longest gap"));
        }
    }

    #[test]
    fn missing_inconsistent_or_foreign_timing_is_unknown() {
        let summary = samples(&(0..=60).step_by(5).collect::<Vec<_>>());
        for interval in [None, Some(0)] {
            assert!(
                !assess_gpu_sampling(Some(&summary), interval, Some(&accounting()), "12345")
                    .sufficient
            );
        }
        for case in [
            "missing",
            "invalid",
            "naive",
            "reversed",
            "duration",
            "duplicate",
            "other job",
        ] {
            let mut accounting = accounting();
            match case {
                "missing" => accounting.rows[0].start = None,
                "invalid" => accounting.rows[0].start = Some("2026-02-30T10:00:00Z".into()),
                "naive" => accounting.rows[0].start = Some("2026-04-10T10:00:00".into()),
                "reversed" => accounting.rows[0].end = Some("2026-04-10T09:59:00Z".into()),
                "duration" => accounting.rows[0].elapsed_raw_seconds = Some(30),
                "duplicate" => accounting.rows.push(accounting.rows[0].clone()),
                "other job" => accounting.rows[0].job_id_raw = "99999".into(),
                _ => unreachable!(),
            }
            assert!(
                !assess_gpu_sampling(Some(&summary), Some(5), Some(&accounting), "12345")
                    .sufficient,
                "{case}"
            );
        }
        for offsets in [vec![0, 5, 65], vec![0, 0, 5]] {
            assert!(
                !assess_gpu_sampling(
                    Some(&samples(&offsets)),
                    Some(5),
                    Some(&accounting()),
                    "12345"
                )
                .sufficient
            );
        }
        let mut invalid = summary;
        invalid.sample_times = None;
        assert!(
            !assess_gpu_sampling(Some(&invalid), Some(5), Some(&accounting()), "12345").sufficient
        );
    }

    #[test]
    fn utc_parser_rejects_normalized_dates_and_ambiguous_formats() {
        for timestamp in [
            "2026-02-30T10:00:00Z",
            "2026-00-10T10:00:00Z",
            "2026-04-00T10:00:00Z",
            "2026-04-10T24:00:00Z",
            "2026-04-10T10:60:00Z",
            "2026-04-10T10:00:60Z",
            "2026-04-10T10:00:00",
            "2026-04-10T10:00:00ZZ",
            "2026-04-10T10:00:00+00:00",
            "2026-04-10T10:00:00.5Z",
            "2026-04-10T10:00:00Z ",
            "invalid",
            "éééééééééé",
        ] {
            assert_eq!(parse_utc_timestamp(timestamp), None, "{timestamp}");
        }
        assert_eq!(parse_utc_timestamp("1970-01-01T00:00:00Z"), Some(0));
        assert!(parse_utc_timestamp("2024-02-29T10:00:00Z").is_some());
        assert!(parse_utc_timestamp("2026-02-29T10:00:00Z").is_none());
    }
}
