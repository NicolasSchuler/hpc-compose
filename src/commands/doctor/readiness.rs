use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::readiness_util::{
    ReadinessProbeDescription, ReadinessProbeResult, describe_readiness_probe, run_readiness_probe,
};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService};

use super::checks::service_not_found_message;
use crate::commands::load;
use crate::output;
use crate::output::doctor::ReadinessDoctorOutput;

/// Options for `hpc-compose doctor readiness`.
pub(crate) struct ReadinessDoctorOptions {
    pub(crate) format: Option<OutputFormat>,
    pub(crate) service_name: Option<String>,
    pub(crate) run: bool,
    pub(crate) log_file: Option<PathBuf>,
    pub(crate) timeout_seconds: Option<u64>,
    pub(crate) quiet: bool,
}

pub(crate) fn doctor_readiness(
    context: ResolvedContext,
    options: ReadinessDoctorOptions,
) -> Result<()> {
    let ReadinessDoctorOptions {
        format,
        service_name,
        run,
        log_file,
        timeout_seconds,
        quiet,
    } = options;
    if matches!(timeout_seconds, Some(0)) {
        bail!("doctor readiness --timeout must be at least 1s");
    }
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan(load::LoadRequest::from_context(&context))?;
    let runtime_plan = load::analysis_plan(&plan);
    let service = select_readiness_service(&runtime_plan, service_name.as_deref())?;
    let readiness = service
        .readiness
        .as_ref()
        .context("selected service does not define readiness")?;
    let description = describe_readiness_probe(readiness, timeout_seconds, log_file);
    let result = if run {
        Some(run_readiness_probe(&description)?)
    } else {
        None
    };
    let probe_passed = result.as_ref().is_none_or(|result| result.passed);
    let output = ReadinessDoctorOutput::new(service.name.clone(), run, description, result);

    match output_format {
        OutputFormat::Text => {
            if !quiet {
                print_readiness_doctor_text(&output);
            }
        }
        OutputFormat::Json => {
            println!("{}", crate::output::to_pretty_json(&output)?);
        }
    }

    if run && !probe_passed {
        // The readiness target is not reachable/ready: exit 3.
        return Err(crate::exit::EnvironmentError::new("readiness probe failed").into());
    }
    Ok(())
}

impl ReadinessDoctorOutput {
    fn new(
        service: String,
        ran: bool,
        description: ReadinessProbeDescription,
        result: Option<ReadinessProbeResult>,
    ) -> Self {
        let passed = result.as_ref().is_none_or(|result| result.passed);
        let mut diagnostics = result
            .as_ref()
            .map(|result| result.diagnostics.clone())
            .unwrap_or_default();
        if !ran {
            diagnostics.push(
                "--run was not passed; this command only explained the normalized probe"
                    .to_string(),
            );
        }
        Self {
            schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
            ok: !ran || passed,
            service,
            probe_type: description.probe_type,
            mode: if ran { "run" } else { "explain" },
            target: description.target,
            timeout_seconds: description.timeout_seconds,
            ran,
            passed,
            elapsed_seconds: result.as_ref().map(|result| result.elapsed_seconds),
            diagnostics,
            next_steps: readiness_next_steps(ran, passed),
            required_tool: description.required_tool,
            generated_behavior: description.generated_behavior,
        }
    }
}

fn select_readiness_service<'a>(
    plan: &'a RuntimePlan,
    requested: Option<&str>,
) -> Result<&'a RuntimeService> {
    if let Some(name) = requested {
        let service = plan
            .ordered_services
            .iter()
            .find(|service| service.name == name)
            .with_context(|| service_not_found_message(plan, name, "the compose plan"))?;
        if service.readiness.is_none() {
            bail!("service '{name}' does not define readiness");
        }
        return Ok(service);
    }

    let services = plan
        .ordered_services
        .iter()
        .filter(|service| service.readiness.is_some())
        .collect::<Vec<_>>();
    match services.as_slice() {
        [service] => Ok(*service),
        [] => bail!("doctor readiness requires at least one service with readiness"),
        _ => bail!(
            "doctor readiness found multiple readiness services; pass --service with one of: {}",
            services
                .iter()
                .map(|service| service.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn readiness_next_steps(ran: bool, passed: bool) -> Vec<String> {
    if !ran {
        return vec![
            "Pass --run to evaluate the probe from the current host.".to_string(),
            "Use this only for an already running service, tunnel, tracked log, or login-node-visible endpoint.".to_string(),
        ];
    }
    if passed {
        vec!["The readiness target is reachable from this host.".to_string()]
    } else {
        vec![
            "Check that the service is already running and reachable from this host.".to_string(),
            "For log readiness, pass --log-file with the tracked service log path.".to_string(),
        ]
    }
}

fn print_readiness_doctor_text(output: &ReadinessDoctorOutput) {
    println!("readiness service: {}", output.service);
    println!("type: {}", output.probe_type);
    println!("mode: {}", output.mode);
    println!("target: {}", readiness_target_label(&output.target));
    println!("timeout: {}s", output.timeout_seconds);
    println!(
        "required tool: {}",
        output.required_tool.unwrap_or("none for host-side probe")
    );
    println!("generated behavior: {}", output.generated_behavior);
    println!("run: {}", if output.ran { "yes" } else { "no" });
    if output.ran {
        println!(
            "result: {}",
            if output.passed { "passed" } else { "failed" }
        );
        if let Some(elapsed) = output.elapsed_seconds {
            println!("elapsed: {elapsed:.3}s");
        }
    }
    if !output.diagnostics.is_empty() {
        println!("diagnostics:");
        for diagnostic in &output.diagnostics {
            println!("  - {diagnostic}");
        }
    }
    println!("next steps:");
    for step in &output.next_steps {
        println!("  - {step}");
    }
}

fn readiness_target_label(target: &hpc_compose::readiness_util::ReadinessProbeTarget) -> String {
    match target {
        hpc_compose::readiness_util::ReadinessProbeTarget::Sleep { seconds } => {
            format!("sleep {seconds}s")
        }
        hpc_compose::readiness_util::ReadinessProbeTarget::Tcp { host, port } => {
            format!("{host}:{port}")
        }
        hpc_compose::readiness_util::ReadinessProbeTarget::Log { pattern, log_file } => {
            format!(
                "pattern {:?} in {}",
                pattern,
                log_file
                    .as_ref()
                    .map(|path| path.display().to_string())
                    .unwrap_or_else(|| "<log file required for --run>".to_string())
            )
        }
        hpc_compose::readiness_util::ReadinessProbeTarget::Http {
            url,
            expected_status,
        } => {
            format!("{url} expecting HTTP {expected_status}")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_doctor_output_preserves_exact_pretty_json_bytes() {
        let readiness = ReadinessDoctorOutput::new(
            "app".to_string(),
            false,
            ReadinessProbeDescription {
                probe_type: "log",
                target: hpc_compose::readiness_util::ReadinessProbeTarget::Log {
                    pattern: "READY".to_string(),
                    log_file: None,
                },
                timeout_seconds: 7,
                required_tool: None,
                generated_behavior: "wait_for_log app READY".to_string(),
            },
            None,
        );
        let actual = crate::output::to_pretty_json(&readiness)
            .expect("serialize readiness doctor output fixture");
        let expected = r#"{
  "schema_version": 1,
  "ok": true,
  "service": "app",
  "type": "log",
  "mode": "explain",
  "target": {
    "kind": "log",
    "pattern": "READY",
    "log_file": null
  },
  "timeout_seconds": 7,
  "ran": false,
  "passed": true,
  "elapsed_seconds": null,
  "diagnostics": [
    "--run was not passed; this command only explained the normalized probe"
  ],
  "next_steps": [
    "Pass --run to evaluate the probe from the current host.",
    "Use this only for an already running service, tunnel, tracked log, or login-node-visible endpoint."
  ],
  "required_tool": null,
  "generated_behavior": "wait_for_log app READY"
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));
    }
}
