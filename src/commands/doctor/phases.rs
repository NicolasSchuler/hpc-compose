use std::collections::BTreeSet;
use std::fs;
use std::io::{BufReader, Read};
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::spec::PhaseTriggerSpec;

use crate::commands::load;
use crate::output;
use crate::output::doctor::{PhaseDoctorTransition, PhasesDoctorOutput};

/// Hard per-line memory bound for `doctor phases` streaming scans so a single
/// pathological multi-GB line without `\r`/`\n` cannot OOM the process.
const MAX_PHASE_DOCTOR_LINE_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn doctor_phases(
    context: ResolvedContext,
    format: Option<OutputFormat>,
    service_name: Option<String>,
    log_file: PathBuf,
    quiet: bool,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan(load::LoadRequest::from_context(&context))?;
    let phases = &plan.slurm.phases;
    if phases.is_empty() {
        bail!(
            "no slurm.phases are declared in {}; add slurm.phases entries before running `doctor phases`",
            context.compose_file.value.display()
        );
    }

    let mut log_services = BTreeSet::new();
    for phase in phases {
        if let PhaseTriggerSpec::Log { service, .. } = &phase.enter {
            log_services.insert(service.clone());
        }
        if let Some(PhaseTriggerSpec::Log { service, .. }) = &phase.exit {
            log_services.insert(service.clone());
        }
    }
    if log_services.is_empty() {
        bail!(
            "slurm.phases in {} declares no type: log triggers; `doctor phases --log-file` dry-runs type: log triggers",
            context.compose_file.value.display()
        );
    }

    let target_service = match service_name {
        Some(svc) => {
            if !log_services.contains(&svc) {
                let candidates: Vec<&str> = log_services.iter().map(String::as_str).collect();
                bail!(
                    "service '{svc}' has no type: log phase triggers in {}; available log-triggered service(s): {}",
                    context.compose_file.value.display(),
                    candidates.join(", ")
                );
            }
            svc
        }
        None if log_services.len() == 1 => log_services.into_iter().next().expect("single service"),
        None => {
            let candidates: Vec<String> = log_services.into_iter().collect();
            bail!(
                "multiple services define type: log phase triggers ({}); pass --service <SERVICE> to select which log file to simulate",
                candidates.join(", ")
            );
        }
    };

    let report = simulate_doctor_phases(phases, target_service, log_file)?;

    match output_format {
        OutputFormat::Text => {
            println!(
                "Phase dry-run for service '{}' on {} ({} lines, {} bytes)",
                report.service,
                report.log_file.display(),
                report.lines_scanned,
                report.bytes_scanned
            );
            if report.transitions.is_empty() {
                println!("  (no transitions matched)");
            } else {
                for t in &report.transitions {
                    let track_tag = if t.track == hpc_compose::spec::DEFAULT_PHASE_TRACK {
                        String::new()
                    } else {
                        format!(" [{}]", t.track)
                    };
                    println!(
                        "  line {:>5} (byte {:>7})  {:<7} {}{} #{} ({})",
                        t.line_number,
                        t.byte_offset,
                        t.event,
                        t.phase,
                        track_tag,
                        t.iteration,
                        t.trigger_type
                    );
                }
            }
            if !quiet {
                for note in &report.notes {
                    println!("  note: {note}");
                }
            }
        }
        OutputFormat::Json => {
            println!("{}", crate::output::to_pretty_json(&report)?);
        }
    }
    if !report.ok {
        let summary = if report.transitions.is_empty() {
            format!(
                "no declared type: log phase triggers matched in {}",
                report.log_file.display()
            )
        } else {
            format!(
                "{} declared log-triggered phase(s) did not match: {}",
                report.unmatched_phases.len(),
                report.unmatched_phases.join(", ")
            )
        };
        return Err(crate::exit::already_reported(crate::exit::UsageError::new(
            format!("phase dry-run failed: {summary}"),
        )));
    }
    Ok(())
}

fn simulate_doctor_phases(
    phases: &[hpc_compose::spec::PhaseSpec],
    target_service: String,
    log_file: PathBuf,
) -> Result<PhasesDoctorOutput> {
    struct CompiledPhase<'a> {
        spec: &'a hpc_compose::spec::PhaseSpec,
        enter_re: Option<regex::bytes::Regex>,
        exit_re: Option<regex::bytes::Regex>,
        active: bool,
        count: u32,
        enter_disarmed: bool,
        exit_disarmed: bool,
    }

    let mut compiled: Vec<CompiledPhase<'_>> = Vec::with_capacity(phases.len());
    let mut declared_log_phases = Vec::new();
    let mut assumed_active_phases = Vec::new();
    for phase in phases {
        let enter_re = match &phase.enter {
            PhaseTriggerSpec::Log { service, pattern } if service == &target_service => Some(
                regex::bytes::RegexBuilder::new(pattern)
                    .unicode(false)
                    .build()
                    .with_context(|| {
                        format!("failed to compile phase '{}' enter pattern", phase.name)
                    })?,
            ),
            _ => None,
        };
        let exit_re = match &phase.exit {
            Some(PhaseTriggerSpec::Log { service, pattern }) if service == &target_service => Some(
                regex::bytes::RegexBuilder::new(pattern)
                    .unicode(false)
                    .build()
                    .with_context(|| {
                        format!("failed to compile phase '{}' exit pattern", phase.name)
                    })?,
            ),
            _ => None,
        };
        let assumed_active = enter_re.is_none() && exit_re.is_some();
        if assumed_active {
            assumed_active_phases.push(phase.name.clone());
        }
        if enter_re.is_some() || exit_re.is_some() {
            declared_log_phases.push(phase.name.clone());
        }
        compiled.push(CompiledPhase {
            spec: phase,
            enter_re,
            exit_re,
            active: assumed_active,
            count: u32::from(assumed_active),
            enter_disarmed: false,
            exit_disarmed: false,
        });
    }

    let file = fs::File::open(&log_file)
        .with_context(|| format!("failed to read log file {}", log_file.display()))?;
    let mut reader = BufReader::new(file);
    let mut buf = [0_u8; 64 * 1024];
    let mut transitions: Vec<PhaseDoctorTransition> = Vec::new();
    let mut lines_scanned = 0usize;
    let mut bytes_scanned = 0u64;
    let mut line_buf: Vec<u8> = Vec::new();
    let mut line_start_offset = 0u64;
    let mut pending_cr = false;

    let evaluate_line = |line: &[u8],
                         offset: u64,
                         line_number: usize,
                         compiled: &mut [CompiledPhase<'_>],
                         transitions: &mut Vec<PhaseDoctorTransition>| {
        if line.is_empty() || line.starts_with(b"[hpc-compose] ") {
            return;
        }
        // Evaluate exit triggers first, then enter triggers (matching runtime).
        for phase_state in compiled.iter_mut() {
            if phase_state.active
                && !phase_state.exit_disarmed
                && let Some(re) = &phase_state.exit_re
                && re.is_match(line)
            {
                phase_state.active = false;
                if !phase_state.spec.repeat {
                    phase_state.exit_disarmed = true;
                }
                transitions.push(PhaseDoctorTransition {
                    phase: phase_state.spec.name.clone(),
                    track: phase_state.spec.effective_track().to_string(),
                    event: "exited".to_string(),
                    trigger_type: "log".to_string(),
                    iteration: phase_state.count.max(1),
                    line_number,
                    byte_offset: offset,
                });
            }
        }
        for idx in 0..compiled.len() {
            if !compiled[idx].enter_disarmed
                && let Some(re) = &compiled[idx].enter_re
                && re.is_match(line)
            {
                let track = compiled[idx].spec.effective_track().to_string();
                if compiled[idx].active {
                    if compiled[idx].spec.repeat {
                        compiled[idx].active = false;
                        transitions.push(PhaseDoctorTransition {
                            phase: compiled[idx].spec.name.clone(),
                            track: track.clone(),
                            event: "exited".to_string(),
                            trigger_type: "implicit".to_string(),
                            iteration: compiled[idx].count,
                            line_number,
                            byte_offset: offset,
                        });
                    } else {
                        compiled[idx].enter_disarmed = true;
                        continue;
                    }
                }
                for (j, other) in compiled.iter_mut().enumerate() {
                    if j != idx && other.active && other.spec.effective_track() == track {
                        other.active = false;
                        if !other.spec.repeat {
                            other.exit_disarmed = true;
                        }
                        transitions.push(PhaseDoctorTransition {
                            phase: other.spec.name.clone(),
                            track: track.clone(),
                            event: "exited".to_string(),
                            trigger_type: "implicit".to_string(),
                            iteration: other.count.max(1),
                            line_number,
                            byte_offset: offset,
                        });
                    }
                }
                compiled[idx].count += 1;
                compiled[idx].active = true;
                if !compiled[idx].spec.repeat {
                    compiled[idx].enter_disarmed = true;
                }
                transitions.push(PhaseDoctorTransition {
                    phase: compiled[idx].spec.name.clone(),
                    track,
                    event: "entered".to_string(),
                    trigger_type: "log".to_string(),
                    iteration: compiled[idx].count,
                    line_number,
                    byte_offset: offset,
                });
            }
        }
    };

    // Stream raw bytes splitting on `\n`, `\r`, or `\r\n` to match the in-job
    // incremental scanner's `\r` -> `\n` normalization, preserving exact raw
    // byte offsets and skipping any unterminated trailing line at EOF.
    loop {
        let n = reader
            .read(&mut buf)
            .with_context(|| format!("failed to read log file {}", log_file.display()))?;
        if n == 0 {
            break;
        }
        for &byte in &buf[..n] {
            let byte_pos = bytes_scanned;
            bytes_scanned += 1;
            if pending_cr {
                pending_cr = false;
                if byte == b'\n' {
                    line_start_offset = bytes_scanned;
                    continue;
                }
            }
            if byte == b'\n' || byte == b'\r' {
                lines_scanned += 1;
                evaluate_line(
                    &line_buf,
                    line_start_offset,
                    lines_scanned,
                    &mut compiled,
                    &mut transitions,
                );
                line_buf.clear();
                line_start_offset = bytes_scanned;
                if byte == b'\r' {
                    pending_cr = true;
                }
            } else {
                if line_buf.is_empty() {
                    line_start_offset = byte_pos;
                }
                if line_buf.len() < MAX_PHASE_DOCTOR_LINE_BYTES {
                    line_buf.push(byte);
                }
            }
        }
    }

    let matched_names: BTreeSet<&str> = transitions
        .iter()
        .filter(|t| t.trigger_type == "log")
        .map(|t| t.phase.as_str())
        .collect();
    let unmatched_phases: Vec<String> = declared_log_phases
        .iter()
        .filter(|name| !matched_names.contains(name.as_str()))
        .cloned()
        .collect();
    let ok = !transitions.is_empty() && unmatched_phases.is_empty();
    let mut notes = Vec::new();
    if !assumed_active_phases.is_empty() {
        notes.push(format!(
            "phase(s) with non-log enter triggers were assumed active prior to scanning so their log exit triggers could be dry-run: {}",
            assumed_active_phases.join(", ")
        ));
    }
    if !line_buf.is_empty() {
        notes.push(format!(
            "skipped unterminated final line ({} bytes) without trailing \\n or \\r (matching runtime scanner deferral)",
            line_buf.len()
        ));
    }
    if transitions.is_empty() {
        notes.push(format!(
            "no declared type: log phase triggers matched in {}",
            log_file.display()
        ));
    } else if !unmatched_phases.is_empty() {
        notes.push(format!(
            "{} declared log-triggered phase(s) did not match: {}",
            unmatched_phases.len(),
            unmatched_phases.join(", ")
        ));
    }

    Ok(PhasesDoctorOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        ok,
        service: target_service,
        log_file,
        lines_scanned,
        bytes_scanned,
        declared_log_phases,
        transitions,
        unmatched_phases,
        notes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simulate_doctor_phases_handles_non_log_enter_raw_offsets_byte_regex_and_unterminated_eof() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");

        // 1. Non-log enter (marker) + log exit assumes phase active before scanning.
        let phases_non_log_enter: Vec<hpc_compose::spec::PhaseSpec> =
            serde_json::from_value(serde_json::json!([
                {
                    "name": "warmup",
                    "enter": { "type": "marker" },
                    "exit": { "type": "log", "service": "trainer", "pattern": "^warmup done$" }
                }
            ]))
            .expect("phase spec");
        let log1 = tmpdir.path().join("warmup.log");
        fs::write(&log1, "starting...\nwarmup done\n").expect("write log1");
        let out1 = simulate_doctor_phases(&phases_non_log_enter, "trainer".to_string(), log1)
            .expect("sim");
        assert!(out1.ok, "{out1:?}");
        assert_eq!(out1.transitions.len(), 1);
        assert_eq!(out1.transitions[0].phase, "warmup");
        assert_eq!(out1.transitions[0].event, "exited");
        assert!(
            out1.notes
                .iter()
                .any(|n| n.contains("assumed active prior to scanning")),
            "{:?}",
            out1.notes
        );

        // 2. Non-UTF-8 bytes preserve exact raw file byte offsets, `^.$` uses
        //    C-locale byte semantics (rejecting 2-byte UTF-8 `é`), and an
        //    unterminated final line is deferred/skipped like runtime.
        let phases_byte: Vec<hpc_compose::spec::PhaseSpec> =
            serde_json::from_value(serde_json::json!([
                {
                    "name": "single_byte",
                    "enter": { "type": "log", "service": "trainer", "pattern": "^.$" }
                },
                {
                    "name": "epoch",
                    "enter": { "type": "log", "service": "trainer", "pattern": "^epoch 1$" }
                }
            ]))
            .expect("byte phase spec");
        let log2 = tmpdir.path().join("raw.log");
        // Bytes: 0..2 = \xff\xfe, 2 = \n, 3..5 = "é" (\xc3\xa9), 5 = \n,
        // 6..13 = "epoch 1", 13 = \n, 14..15 = "x" (unterminated!)
        let mut raw = Vec::new();
        raw.extend_from_slice(&[0xff, 0xfe, b'\n']);
        raw.extend_from_slice("é\n".as_bytes());
        raw.extend_from_slice(b"epoch 1\n");
        raw.extend_from_slice(b"x");
        fs::write(&log2, &raw).expect("write raw log");
        let out2 = simulate_doctor_phases(&phases_byte, "trainer".to_string(), log2).expect("sim2");
        assert!(!out2.ok, "single_byte must not match é or unterminated 'x'");
        assert_eq!(out2.unmatched_phases, vec!["single_byte".to_string()]);
        assert_eq!(out2.transitions.len(), 1);
        assert_eq!(out2.transitions[0].phase, "epoch");
        assert_eq!(
            out2.transitions[0].byte_offset, 6,
            "raw byte offset must not shift from lossy UTF-8 replacement"
        );
        assert!(
            out2.notes
                .iter()
                .any(|n| n.contains("skipped unterminated final line")),
            "{:?}",
            out2.notes
        );
    }
}
