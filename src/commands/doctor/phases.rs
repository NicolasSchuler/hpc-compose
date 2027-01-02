//! Multi-phase execution simulation for `doctor phases`.

use std::path::PathBuf;

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use anyhow::{Result, bail};

use crate::commands::load;
use crate::output;
use crate::output::doctor::{PhaseDoctorTransition, PhasesDoctorOutput};
use crate::readiness_analysis::{PhaseSimulator, log_triggered_phase_services};

/// Options for `hpc-compose doctor phases`.
pub(crate) struct PhasesDoctorOptions {
    pub(crate) format: Option<OutputFormat>,
    pub(crate) service_name: Option<String>,
    pub(crate) log_file: PathBuf,
    pub(crate) quiet: bool,
}

pub(crate) fn doctor_phases(context: ResolvedContext, options: PhasesDoctorOptions) -> Result<()> {
    let PhasesDoctorOptions {
        format,
        service_name,
        log_file,
        quiet,
    } = options;
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan(load::LoadRequest::from_context(&context))?;
    let phases = &plan.slurm.phases;
    if phases.is_empty() {
        bail!(
            "no slurm.phases are declared in {}; add slurm.phases entries before running `doctor phases`",
            context.compose_file.value.display()
        );
    }

    let log_services = log_triggered_phase_services(phases);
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
                    let track_tag = if t.track == crate::spec::DEFAULT_PHASE_TRACK {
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
    phases: &[crate::spec::PhaseSpec],
    target_service: String,
    log_file: PathBuf,
) -> Result<PhasesDoctorOutput> {
    let simulator = PhaseSimulator::compile(phases, target_service)?;
    let result = simulator.simulate_file(&log_file)?;
    Ok(PhasesDoctorOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        ok: result.ok,
        service: result.service,
        log_file,
        lines_scanned: result.lines_scanned,
        bytes_scanned: result.bytes_scanned,
        declared_log_phases: result.declared_log_phases,
        transitions: result
            .transitions
            .into_iter()
            .map(|t| PhaseDoctorTransition {
                phase: t.phase,
                track: t.track,
                event: t.event.as_str().to_string(),
                trigger_type: t.trigger.as_str().to_string(),
                iteration: t.iteration,
                line_number: t.line_number,
                byte_offset: t.byte_offset,
            })
            .collect(),
        unmatched_phases: result.unmatched_phases,
        notes: result.notes,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn simulate_doctor_phases_maps_simulation_report_into_output_dto() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let phases: Vec<crate::spec::PhaseSpec> = serde_json::from_value(serde_json::json!([
            {
                "name": "warmup",
                "enter": { "type": "marker" },
                "exit": { "type": "log", "service": "trainer", "pattern": "^warmup done$" }
            }
        ]))
        .expect("phase spec");
        let log = tmpdir.path().join("warmup.log");
        fs::write(&log, "starting...\nwarmup done\n").expect("write log");
        let out = simulate_doctor_phases(&phases, "trainer".to_string(), log.clone()).expect("sim");
        assert_eq!(out.schema_version, crate::output::OUTPUT_SCHEMA_VERSION);
        assert!(out.ok);
        assert_eq!(out.log_file, log);
        assert_eq!(out.transitions.len(), 1);
        assert_eq!(out.transitions[0].phase, "warmup");
        assert_eq!(out.transitions[0].event, "exited");
        assert_eq!(out.transitions[0].trigger_type, "log");
    }
}
