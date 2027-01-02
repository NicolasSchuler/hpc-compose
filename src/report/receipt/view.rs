//! Format-agnostic [`ReceiptView`] builder translating a
//! [`SingleRunReportModel`] into ordered receipt sections and findings.

use unicode_width::UnicodeWidthStr;

use crate::insight::patterns::PatternSeverity;
use crate::insight::run_telemetry::{RunHealthTone, SamplingAdequacyTier, format_mib_as_gib};
use crate::job::{AllocationEvidence, JobState, PhaseSourceKind, format_uptime_pct_floor};
use crate::time_util::format_gpu_time;

use super::super::series::{
    ReportServiceLane, ServiceLaneStatus, SingleRunReportModel, WINDOW_LABEL_SEPARATOR,
    format_duration_short, format_energy_wh, run_health_for_model, sampling_adequacy_for_model,
};
use super::model::{
    FindingsTone, MAX_SERVICE_LINES, ReceiptAppMetricLine, ReceiptMetricLabel, ReceiptNote,
    ReceiptRow, ReceiptServiceLine, ReceiptVerdict, ReceiptView, TEXT_INNER_WIDTH,
    format_co2_grams, format_compact_float, service_line, short_hex,
};

pub(super) fn build_receipt_view(
    model: &SingleRunReportModel,
    co2_g_per_kwh: Option<f64>,
) -> ReceiptView {
    let snapshot = &model.stats_output.inner;
    let summary = snapshot.summary.as_ref();
    let health = run_health_for_model(model);
    let adequacy = sampling_adequacy_for_model(model);
    let state_raw = snapshot.scheduler.state.trim();
    let status_upper = if state_raw.is_empty() {
        health
            .short_reason
            .split(" · ")
            .next()
            .unwrap_or("UNKNOWN")
            .to_string()
    } else {
        state_raw.to_ascii_uppercase()
    };
    let verdict = match health.tone {
        RunHealthTone::Healthy => ReceiptVerdict::Completed,
        RunHealthTone::Failed => ReceiptVerdict::Failed,
        RunHealthTone::Progressing => ReceiptVerdict::Running,
        RunHealthTone::Warning => ReceiptVerdict::Partial,
    };
    let health_detail = (health.short_reason != status_upper)
        .then(|| format!("{} {}", health.glyph, health.short_reason));
    let has_critical_or_warn = model.diagnostics.iter().any(|d| {
        matches!(
            d.severity,
            PatternSeverity::Warn | PatternSeverity::Critical
        )
    });
    let sampler_ran = snapshot.sampler.is_some() || model.sampling.sample_count > 0;
    let uptime_pct = model
        .sampling
        .telemetry_uptime_pct
        .filter(|pct| sampler_ran && model.sampling.sample_count > 0 && pct.is_finite());

    // Hardware line: nodes + GPU count & model from host_facts.
    let node_count = snapshot
        .host_facts
        .as_ref()
        .and_then(|h| h.node_count)
        .filter(|&n| n > 0)
        .map(|n| n as usize)
        .unwrap_or_else(|| model.expected_nodes.max(1));
    let gpu_facts = snapshot
        .host_facts
        .as_ref()
        .map(|h| h.gpus.as_slice())
        .unwrap_or(&[]);
    // GPUs of the whole allocation, when the evidence states them.
    let gpu_count = if model.cpu_only_job {
        None
    } else if !gpu_facts.is_empty() {
        Some(gpu_facts.len().saturating_mul(node_count))
    } else if !model.device_heatmap.is_empty() {
        Some(model.device_heatmap.len())
    } else {
        None
    };
    let hardware_line = if !gpu_facts.is_empty() {
        let model_name = gpu_facts
            .first()
            .and_then(|g| g.name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GPU");
        let per_node = gpu_facts.len();
        let total_gpus = per_node.saturating_mul(node_count);
        format!(
            "{node_count} {} · {total_gpus}x {model_name}",
            if node_count == 1 { "node" } else { "nodes" }
        )
    } else if !model.device_heatmap.is_empty() {
        let gpus = model.device_heatmap.len();
        format!(
            "{node_count} {} · {gpus} GPU{}",
            if node_count == 1 { "node" } else { "nodes" },
            if gpus == 1 { "" } else { "s" }
        )
    } else {
        format!(
            "{node_count} {} · CPU",
            if node_count == 1 { "node" } else { "nodes" }
        )
    };

    // WHAT RAN. Past the limit, failed services are listed first and the rest
    // are counted, so a failure is never among the lines left out.
    let lanes = &model.service_lanes;
    let is_failed = |lane: &ReportServiceLane| lane.status == ServiceLaneStatus::Failed;
    let (services, services_overflow): (Vec<ReceiptServiceLine>, Option<ReceiptNote>) =
        if lanes.len() <= MAX_SERVICE_LINES {
            (lanes.iter().map(service_line).collect(), None)
        } else {
            let mut ordered: Vec<&ReportServiceLane> = lanes.iter().collect();
            ordered.sort_by_key(|lane| !is_failed(lane));
            let hidden = &ordered[MAX_SERVICE_LINES..];
            let hidden_failed = hidden.iter().filter(|lane| is_failed(lane)).count();
            let text = if hidden_failed > 0 {
                format!("+{} more ({hidden_failed} failed)", hidden.len())
            } else {
                format!("+{} more", hidden.len())
            };
            (
                ordered[..MAX_SERVICE_LINES]
                    .iter()
                    .map(|lane| service_line(lane))
                    .collect(),
                Some(ReceiptNote {
                    text,
                    caution: hidden_failed > 0,
                }),
            )
        };

    // WHAT IT COST.
    let mut cost_rows = Vec::new();
    cost_rows.push(ReceiptRow::new(
        ReceiptMetricLabel::WallTime,
        model
            .wall_seconds
            .map(format_duration_short)
            .unwrap_or_else(|| "—".to_string()),
    ));

    if let (Some(gpus), Some(wall_s)) = (
        gpu_count.filter(|&n| n > 0),
        model.wall_seconds.filter(|w| w.is_finite() && *w > 0.0),
    ) {
        let gpu_hours = (gpus as f64 * wall_s) / 3600.0;
        cost_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::GpuTime,
            format!(
                "{gpus} GPU{} × {} = {gpu_hours:.2} GPU-h",
                if gpus == 1 { "" } else { "s" },
                format_duration_short(wall_s)
            ),
        ));
    }

    // show booked CPU core-hours alongside wall time using the job's
    // requested/allocated CPU count (never the whole physical node's core count).
    let allocated_cpus = model
        .requested_cpus
        .or_else(|| {
            snapshot
                .steps
                .iter()
                .filter_map(|step| {
                    step.alloc_tres_map
                        .get("cpu")
                        .and_then(|v| v.parse::<u64>().ok())
                })
                .max()
        })
        .filter(|&n| n > 0);
    if let (Some(cpus), Some(wall_s)) = (
        allocated_cpus,
        model.wall_seconds.filter(|w| w.is_finite() && *w > 0.0),
    ) {
        let core_hours = (cpus as f64 * wall_s) / 3600.0;
        let formatted_hours = if core_hours < 0.1 {
            format!("{core_hours:.3}")
        } else {
            format!("{core_hours:.2}")
        };
        cost_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::CpuTime,
            format!(
                "{cpus} CPU{} × {} = {formatted_hours} core-h",
                if cpus == 1 { "" } else { "s" },
                format_duration_short(wall_s)
            ),
        ));
    } else if let Some(core_hours) = snapshot
        .accounting
        .as_ref()
        .and_then(|acc| acc.summary.as_ref())
        .and_then(|sum| sum.allocated_cpu_hours)
        .filter(|h| h.is_finite() && *h > 0.0)
    {
        let formatted_hours = if core_hours < 0.1 {
            format!("{core_hours:.3}")
        } else {
            format!("{core_hours:.2}")
        };
        cost_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::CpuTime,
            format!("{formatted_hours} core-h"),
        ));
    }

    let energy_wh = summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|v| v.is_finite());
    if let Some(wh) = energy_wh {
        let energy_str = match model.totals_evidence.gpu_energy {
            AllocationEvidence::Complete => format_energy_wh(wh),
            AllocationEvidence::LowerBound => format!("≥ {}", format_energy_wh(wh)),
            AllocationEvidence::PartialNodeScope => "— (partial scope)".to_string(),
        };
        cost_rows.push(ReceiptRow::new(ReceiptMetricLabel::GpuEnergy, energy_str));
    }

    let uncovered_s = summary.map_or(0.0, |s| s.uncovered_seconds).max(0.0);

    // Idle time the run declared as planned (`expect_idle` phases such as a
    // model load), split into planned and unplanned parts.
    let declared_idle_s = snapshot
        .phases
        .as_ref()
        .filter(|phases| phases.source == PhaseSourceKind::Declared)
        .and_then(|phases| phases.conservation.declared_idle_gpu_seconds_total)
        .filter(|v| v.is_finite() && *v >= 0.5);
    let idle_gpu_s = summary
        .and_then(|s| s.idle_gpu_seconds)
        .filter(|v| v.is_finite());
    if let Some(idle_s) = idle_gpu_s {
        // Idle time is summed over GPUs. With one GPU that is wall time; with
        // several it is GPU time and is stated in that unit, as `stats` does.
        let idle_amount = |gpu_seconds: f64| {
            if gpu_count == Some(1) {
                format_duration_short(gpu_seconds)
            } else {
                format_gpu_time(gpu_seconds)
            }
        };
        let planned_unplanned = declared_idle_s.map(|declared| {
            let planned = declared.min(idle_s);
            let unplanned = (idle_s - planned).max(0.0);
            format!(
                "{} planned · {} unplanned",
                idle_amount(planned),
                idle_amount(unplanned)
            )
        });
        let make_idle_row = |prefix: &str| {
            let base = format!("{prefix}{}", idle_amount(idle_s));
            if let Some(ref detail) = planned_unplanned {
                let inline = format!("{base} ({detail})");
                if UnicodeWidthStr::width(ReceiptMetricLabel::GpuIdle.receipt_label())
                    + 2
                    + UnicodeWidthStr::width(inline.as_str())
                    <= TEXT_INNER_WIDTH
                {
                    ReceiptRow::new(ReceiptMetricLabel::GpuIdle, inline)
                } else {
                    ReceiptRow::with_note(ReceiptMetricLabel::GpuIdle, base, detail.clone())
                }
            } else {
                ReceiptRow::new(ReceiptMetricLabel::GpuIdle, base)
            }
        };
        let idle_row = match model.totals_evidence.idle_gpu {
            AllocationEvidence::Complete => make_idle_row(""),
            AllocationEvidence::LowerBound if idle_s < 0.5 => {
                // `GPU IDLE ≥ 0s` on partial coverage says nothing.
                let text = match uptime_pct {
                    Some(pct) => {
                        let floored = format_uptime_pct_floor(pct, uncovered_s);
                        let pct_s = if (floored - floored.round()).abs() < 0.05 {
                            format!("{floored:.0}%")
                        } else {
                            format!("{floored:.1}%")
                        };
                        format!("unknown (only {pct_s} measured)")
                    }
                    None => "unknown (partial telemetry)".to_string(),
                };
                ReceiptRow::new(ReceiptMetricLabel::GpuIdle, text)
            }
            AllocationEvidence::LowerBound => make_idle_row("≥ "),
            AllocationEvidence::PartialNodeScope => {
                ReceiptRow::new(ReceiptMetricLabel::GpuIdle, "— (partial scope)".to_string())
            }
        };
        cost_rows.push(idle_row);
    }

    if let Some(intensity) = co2_g_per_kwh.filter(|v| v.is_finite() && *v >= 0.0) {
        let co2_str = match (energy_wh, model.totals_evidence.gpu_energy) {
            (Some(wh), AllocationEvidence::Complete) => {
                let grams = (wh / 1000.0) * intensity;
                format!("{} @ {intensity:.0} g/kWh", format_co2_grams(grams))
            }
            (Some(wh), AllocationEvidence::LowerBound) => {
                let grams = (wh / 1000.0) * intensity;
                format!("≥ {} @ {intensity:.0} g/kWh", format_co2_grams(grams))
            }
            _ => "— (energy unavailable)".to_string(),
        };
        cost_rows.push(ReceiptRow::new(ReceiptMetricLabel::EstCo2GpuOnly, co2_str));
    }

    // HOW MUCH WAS MEASURED.
    let uptime_str = match uptime_pct {
        Some(pct) => format!("{:.1}%", format_uptime_pct_floor(pct, uncovered_s)),
        None => "—".to_string(),
    };
    let measured_rows = vec![ReceiptRow::new(
        ReceiptMetricLabel::TelemetryUptime,
        uptime_str,
    )];
    let has_totals = energy_wh.is_some() || idle_gpu_s.is_some();
    let evidence = [
        model.totals_evidence.gpu_energy,
        model.totals_evidence.idle_gpu,
    ];
    let not_measured = || {
        if uncovered_s >= 0.5 {
            format!("{} not measured", format_duration_short(uncovered_s))
        } else {
            "telemetry had gaps".to_string()
        }
    };
    let measured_note = if model.sampling.sample_count == 0 && !model.metrics_enabled {
        Some(ReceiptNote {
            text: "metrics were off for this run".to_string(),
            caution: false,
        })
    } else if uptime_pct.is_none() {
        Some(ReceiptNote {
            text: "no telemetry recorded for this run".to_string(),
            caution: true,
        })
    } else if evidence.contains(&AllocationEvidence::PartialNodeScope) {
        Some(ReceiptNote {
            text: if has_totals {
                "partial node coverage · totals not stated".to_string()
            } else {
                "partial node coverage".to_string()
            },
            caution: true,
        })
    } else if evidence.contains(&AllocationEvidence::LowerBound) {
        Some(ReceiptNote {
            text: if has_totals {
                format!("{} · totals are lower bounds", not_measured())
            } else {
                not_measured()
            },
            caution: true,
        })
    } else if uptime_pct.is_some_and(|pct| pct < 95.0) {
        Some(ReceiptNote {
            text: not_measured(),
            caution: true,
        })
    } else if uncovered_s >= 0.5 {
        // Complete evidence with a short unobserved tail: honest plain note,
        // never "lower bounds" or "partial node coverage".
        Some(ReceiptNote {
            text: format!(
                "last {} after sampler stopped",
                format_duration_short(uncovered_s)
            ),
            caution: false,
        })
    } else {
        None
    };

    let sampling_note = (adequacy.tier == SamplingAdequacyTier::Coarse)
        .then(|| adequacy.warning.clone())
        .flatten()
        .map(|text| ReceiptNote {
            text,
            caution: true,
        });

    // DETAILS.
    let mut detail_rows = Vec::new();
    if uptime_pct.is_some() {
        detail_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::Sampling,
            format!("every {}s", model.sampling.nominal_dt_s),
        ));
    }
    let gpu_mean = summary
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite());
    // Time-weighted p95 matching `stats` and HTML.
    let gpu_p95 = summary
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|u| u.p95)
        .or(model.percentiles.gpu_p95)
        .filter(|v| v.is_finite());
    if gpu_mean.is_some() || gpu_p95.is_some() {
        let mean_s = gpu_mean.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        let p95_s = gpu_p95.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        detail_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::GpuUtil,
            format!("{mean_s} mean · {p95_s} p95"),
        ));
    } else if let Some(cpu_mean) = summary
        .and_then(|s| s.cpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite())
    {
        let p95_s = summary
            .and_then(|s| s.cpu_util_pct.as_ref())
            .and_then(|u| u.p95)
            .or(model.percentiles.cpu_p95)
            .filter(|v| v.is_finite())
            .map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        detail_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::CpuUtil,
            format!("{cpu_mean:.1}% mean · {p95_s} p95"),
        ));
    }

    // Single-step MiB -> GiB formatting to avoid double rounding.
    let peak_vram_mib = model
        .percentiles
        .vram_used_peak_mib
        .or_else(|| model.percentiles.vram_used_peak_gib.map(|g| g * 1024.0))
        .or_else(|| {
            summary
                .and_then(|s| s.peak_gpu_memory_mib)
                .map(|m| m as f64)
        })
        .filter(|v| v.is_finite() && *v >= 0.0);
    let total_vram_mib = model
        .percentiles
        .vram_total_mib
        .or_else(|| model.percentiles.vram_total_gib.map(|g| g * 1024.0))
        .or_else(|| {
            if model.totals_evidence.gpu_energy == AllocationEvidence::PartialNodeScope
                && node_count > 1
            {
                return None;
            }
            let sum: u64 = gpu_facts.iter().filter_map(|g| g.memory_total_mib).sum();
            let total = sum.saturating_mul(node_count as u64);
            (total > 0).then_some(total as f64)
        })
        .filter(|v| v.is_finite() && *v > 0.0);

    // REQUESTED vs USED (rendered in full layout only).
    let mut requested_vs_used_rows = Vec::new();
    let wall_for_limit = if model.analysis_window_unix.is_some() {
        model.job_wall_seconds
    } else {
        model.wall_seconds
    }
    .filter(|w| w.is_finite() && *w >= 0.0);
    if let (Some(wall_s), Some(req_s)) = (
        wall_for_limit,
        model.requested_walltime_s.filter(|&s| s > 0),
    ) {
        let wall_u64 = wall_s.round() as u64;
        let pct = ((wall_s / req_s as f64) * 100.0).round() as u64;
        let value = format!(
            "{} of {} ({pct}%)",
            format_duration_short(wall_s),
            format_duration_short(req_s as f64)
        );
        let is_timeout = status_upper == "TIMEOUT"
            || state_raw
                .split_whitespace()
                .next()
                .is_some_and(|tok| tok.trim_end_matches('+').eq_ignore_ascii_case("TIMEOUT"));
        let is_terminal =
            snapshot.scheduler.terminal || JobState::parse(&snapshot.scheduler.state).is_terminal();
        let row = if is_timeout || wall_s >= req_s as f64 {
            ReceiptRow::with_caution_note(
                ReceiptMetricLabel::Time,
                value,
                "Hit the time limit".to_string(),
            )
        } else if is_terminal
            && req_s > wall_u64
            && (req_s - wall_u64) >= 60
            && (wall_s / req_s as f64) <= 0.80
        {
            let diff_s = req_s - wall_u64;
            ReceiptRow::with_note(
                ReceiptMetricLabel::Time,
                value,
                format!(
                    "Ended {} before the {} limit",
                    format_duration_short(diff_s as f64),
                    format_duration_short(req_s as f64)
                ),
            )
        } else {
            ReceiptRow::new(ReceiptMetricLabel::Time, value)
        };
        requested_vs_used_rows.push(row);
    }
    if let (Some(peak_mib), Some(req_mib)) = (
        model.peak_rss_mib.filter(|&m| m > 0),
        model.requested_memory_mib.filter(|&m| m > 0),
    ) {
        let pct = ((peak_mib as f64 / req_mib as f64) * 100.0).round() as u64;
        let value = if peak_mib < 1024 && req_mib < 1024 {
            format!("{peak_mib} of {req_mib} MiB peak ({pct}%)")
        } else {
            format!(
                "{} of {} GiB peak ({pct}%)",
                format_mib_as_gib(peak_mib as f64, 1),
                format_mib_as_gib(req_mib as f64, 1)
            )
        };
        requested_vs_used_rows.push(ReceiptRow::new(ReceiptMetricLabel::Memory, value));
    }
    if !model.cpu_only_job
        && let (Some(used_mib), Some(tot_mib)) = (peak_vram_mib, total_vram_mib)
    {
        let pct = ((used_mib / tot_mib) * 100.0).round() as u64;
        let value = if used_mib < 1024.0 && tot_mib < 1024.0 {
            format!(
                "{:.0} of {:.0} MiB ({pct}%)",
                used_mib.round(),
                tot_mib.round()
            )
        } else {
            format!(
                "{} of {} GiB ({pct}%)",
                format_mib_as_gib(used_mib, 1),
                format_mib_as_gib(tot_mib, 1)
            )
        };
        requested_vs_used_rows.push(ReceiptRow::new(ReceiptMetricLabel::GpuMemory, value));
    }

    if let Some(used_mib) = peak_vram_mib {
        let used_s = format_mib_as_gib(used_mib, 1);
        let vram_str = match total_vram_mib {
            Some(tot_mib) => format!("{used_s} / {} GiB", format_mib_as_gib(tot_mib, 1)),
            None => format!("{used_s} GiB"),
        };
        detail_rows.push(ReceiptRow::new(ReceiptMetricLabel::PeakVram, vram_str));
    }

    if let Some(power_peak) = model.percentiles.power_peak.filter(|v| v.is_finite()) {
        let power_str = match model.percentiles.power_limit_w.filter(|v| v.is_finite()) {
            Some(limit)
                if limit > 0.0 && power_peak >= limit * 0.99 && power_peak <= limit * 1.05 =>
            {
                format!("{limit:.0} W (at the {limit:.0} W cap)")
            }
            Some(limit) if limit > 0.0 => format!("{power_peak:.0} / {limit:.0} W"),
            _ => format!("{power_peak:.0} W"),
        };
        detail_rows.push(ReceiptRow::new(ReceiptMetricLabel::PeakPower, power_str));
    }

    let app_metrics = model
        .app_metrics
        .iter()
        .take(5)
        .map(|series| {
            let unit_suffix = series
                .unit
                .as_deref()
                .map(str::trim)
                .filter(|u| !u.is_empty())
                .map(|u| format!(" {u}"))
                .unwrap_or_default();
            let val_s = if series.count <= 1 {
                format!("{}{unit_suffix}", format_compact_float(series.last))
            } else {
                format!(
                    "{}{unit_suffix} [{}–{}]",
                    format_compact_float(series.last),
                    format_compact_float(series.min),
                    format_compact_float(series.max),
                )
            };
            ReceiptAppMetricLine {
                name: series.name.clone(),
                value: val_s,
            }
        })
        .collect();

    let coarse_sampling = adequacy.tier == SamplingAdequacyTier::Coarse;
    let findings_tone = if has_critical_or_warn || coarse_sampling {
        FindingsTone::Warn
    } else if model.diagnostics.is_empty() && model.sampling.sample_count == 0 {
        FindingsTone::Unchecked
    } else {
        FindingsTone::Clear
    };
    let sev_glyph = |sev: PatternSeverity| match sev {
        PatternSeverity::Critical => "✗",
        PatternSeverity::Warn => "▲",
        PatternSeverity::Info => "·",
    };
    let findings_lines = if findings_tone == FindingsTone::Unchecked {
        vec![if model.metrics_enabled {
            "· Not enough telemetry to check for anomalies".to_string()
        } else {
            "· Metrics were off for this run".to_string()
        }]
    } else if model.diagnostics.is_empty() {
        if coarse_sampling {
            vec![format!(
                "▲ Coarse sampling (every {}s) · bursts may be missed",
                adequacy.interval_seconds
            )]
        } else {
            vec!["✓ No telemetry anomalies detected".to_string()]
        }
    } else if model.diagnostics.len() == 1 {
        let top = &model.diagnostics[0];
        vec![format!("{} {}", sev_glyph(top.severity), top.title)]
    } else if model.diagnostics.len() == 2 {
        // List up to two finding titles explicitly instead of collapsing the
        // second into `(+1 more)`.
        let first = &model.diagnostics[0];
        let second = &model.diagnostics[1];
        vec![
            format!("{} {}", sev_glyph(first.severity), first.title),
            format!("{} {}", sev_glyph(second.severity), second.title),
        ]
    } else {
        let first = &model.diagnostics[0];
        let second = &model.diagnostics[1];
        vec![
            format!("{} {}", sev_glyph(first.severity), first.title),
            format!(
                "{} {} (+{} more)",
                sev_glyph(second.severity),
                second.title,
                model.diagnostics.len() - 2
            ),
        ]
    };

    let dataset_short = short_hex(&model.dataset_sha256, 16);
    let bundle_short = model
        .bundle_sha256sums_digest
        .as_deref()
        .map(|d| short_hex(d, 16));
    let script_short = model
        .chain_of_custody
        .as_ref()
        .and_then(|c| c.script_sha256.as_deref())
        .map(|d| short_hex(d, 16));

    // Under `--window` the model's label carries the window after the run
    // time; the receipt gives it a line of its own so it is never cut.
    let (run_time_label, window_line) = match model
        .analysis_window_unix
        .and_then(|_| model.run_time_label.split_once(WINDOW_LABEL_SEPARATOR))
    {
        Some((run_time, window)) => (run_time.to_string(), Some(format!("window {window}"))),
        None => (model.run_time_label.clone(), None),
    };

    ReceiptView {
        title: model.display_name.clone(),
        job_id: model.job_id.clone(),
        run_time_label,
        window_line,
        hardware_line,
        verdict,
        status_label: status_upper,
        health_detail,
        services,
        services_overflow,
        cost_rows,
        measured_rows,
        measured_note,
        sampling_note,
        requested_vs_used_rows,
        detail_rows,
        gpu_util_mean_pct: gpu_mean,
        gpu_util_p95_pct: gpu_p95,
        app_metrics,
        findings_lines,
        findings_tone,
        dataset_short,
        bundle_short,
        script_short,
        tool_version: model.tool_version.clone(),
    }
}
