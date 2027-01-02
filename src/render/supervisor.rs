//! Rust supplies configuration and the service registration interface.
//! The embedded Bash functions own lifecycle transitions and exit propagation.

use super::features::ScriptFeatures;
use super::text::{flag, shell_quote};
use crate::domain::service_step_name;
use crate::job::measurements::CURRENT_SAMPLER_PROTOCOL;
use crate::runtime_plan::RuntimeService;

struct Registration<'a> {
    service: &'a RuntimeService,
    dependents: &'a [String],
    launch_fn: &'a str,
}

type RegistrationField = (&'static str, fn(&Registration<'_>) -> String);

/// The field name binds a Bash local. Its renderer supplies the corresponding
/// single shell word at each launch. Keep dynamic words quoted even when empty.
const REGISTRATION_FIELDS: &[RegistrationField] = &[
    ("name", |r| shell_quote(&r.service.name)),
    ("pid", |_| "\"$pid\"".into()),
    ("step_name", |r| {
        shell_quote(&service_step_name(&r.service.name))
    }),
    ("log_path", |_| "\"$logfile\"".into()),
    ("failure_mode", |r| {
        shell_quote(r.service.failure_policy.mode.label())
    }),
    ("max_restarts", |r| {
        r.service.failure_policy.max_restarts.to_string()
    }),
    ("backoff_seconds", |r| {
        r.service.failure_policy.backoff_seconds.to_string()
    }),
    ("window_seconds", |r| {
        r.service.failure_policy.window_seconds.to_string()
    }),
    ("max_restarts_in_window", |r| {
        r.service.failure_policy.max_restarts_in_window.to_string()
    }),
    ("launch_fn", |r| shell_quote(r.launch_fn)),
    ("dependents_csv", |r| shell_quote(&r.dependents.join(","))),
    ("placement_mode", |r| {
        shell_quote(r.service.placement.mode.label())
    }),
    ("step_nodes", |r| r.service.placement.nodes.to_string()),
    ("step_ntasks", |r| {
        optional_count(r.service.placement.ntasks)
    }),
    ("step_ntasks_per_node", |r| {
        optional_count(r.service.placement.ntasks_per_node)
    }),
    ("step_nodelist", |_| "\"$service_nodelist\"".into()),
    ("readiness_configured", |r| {
        flag(r.service.readiness.is_some()).to_string()
    }),
    ("host_epilogue_script", |_| {
        "\"$host_epilogue_script\"".into()
    }),
    ("event_hooks_manifest", |_| {
        "\"$event_hooks_manifest\"".into()
    }),
];

fn optional_count(count: Option<u32>) -> String {
    shell_quote(&count.map(|value| value.to_string()).unwrap_or_default())
}

pub(super) fn render_registration_call(
    out: &mut String,
    service: &RuntimeService,
    dependents: &[String],
    launch_fn: &str,
) {
    let registration = Registration {
        service,
        dependents,
        launch_fn,
    };
    out.push_str("  register_service");
    for (_, word) in REGISTRATION_FIELDS {
        out.push(' ');
        out.push_str(&word(&registration));
    }
    out.push_str(" || return $?\n");
}

fn render_registry(out: &mut String) {
    let mut bindings = format!(
        "  if (( $# != {} )); then echo 'Invalid service registration argument count' >&2; return 2; fi",
        REGISTRATION_FIELDS.len()
    );
    for (index, (name, _)) in REGISTRATION_FIELDS.iter().enumerate() {
        bindings.push_str(&format!("\n  local {name}=${{{}}}", index + 1));
    }
    out.push_str(
        &include_str!("shell/registry.bash").replace("  # @registration_arguments@", &bindings),
    );
}

pub(super) fn render_monitor_helpers(out: &mut String, features: &ScriptFeatures) {
    out.push_str(&format!(
        "readonly SUPERVISOR_PHASES={}\n",
        flag(features.phases_enabled)
    ));
    out.push_str(&format!(
        "readonly SUPERVISOR_HOOKS={}\n",
        flag(features.hooks_enabled)
    ));
    out.push_str(include_str!("shell/dependencies.bash"));
    out.push_str(include_str!("shell/service_exit.bash"));
    out.push_str(include_str!("shell/restart.bash"));
    out.push_str(include_str!("shell/monitor.bash"));
}

pub(super) fn render_supervisor(out: &mut String, features: &ScriptFeatures) {
    for (name, enabled) in [
        ("METRICS", features.metrics_enabled),
        ("ASSERTIONS", features.assertions_enabled),
        ("ARTIFACTS", features.artifacts_enabled),
        ("STAGE", features.stage_enabled),
        ("SCRATCH", features.scratch_enabled),
    ] {
        out.push_str(&format!("readonly SUPERVISOR_{name}={}\n", flag(enabled)));
    }
    out.push_str(&format!(
        "readonly SUPERVISOR_FORWARD_SIGNAL={}\n",
        shell_quote(features.signal_forward_target.unwrap_or(""))
    ));

    out.push_str(include_str!("shell/state.bash"));
    out.push_str(
        &include_str!("shell/events.bash")
            .replace("@SAMPLER_PROTOCOL@", &CURRENT_SAMPLER_PROTOCOL.to_string()),
    );
    out.push_str(include_str!("shell/teardown.bash"));
    if features.signal_forward_target.is_some() {
        out.push_str(include_str!("shell/forward_signal.bash"));
    }
    render_registry(out);
    render_monitor_helpers(out, features);

    // All handlers must exist before installing traps. Even failed allocation
    // discovery or scratch setup needs a terminal state and matching event.
    out.push_str(include_str!("shell/cleanup.bash"));
    if let Some(target) = features.signal_forward_target {
        out.push_str(&format!(
            "trap 'forward_configured_signal {target}' {target}\n"
        ));
    }
    out.push_str(include_str!("shell/bootstrap.bash"));
    out.push('\n');
}

#[cfg(test)]
mod tests {
    use super::render_supervisor;
    use crate::job::measurements::CURRENT_SAMPLER_PROTOCOL;
    use crate::render::features::ScriptFeatures;
    use std::collections::BTreeMap;

    #[test]
    fn rendered_supervisor_substitutes_current_sampler_protocol_into_events_helper() {
        let features = ScriptFeatures {
            metrics_enabled: false,
            artifacts_enabled: false,
            resume_enabled: false,
            scratch_enabled: false,
            stage_enabled: false,
            hf_stage_enabled: false,
            transfer_helpers_enabled: false,
            mpi_enabled: false,
            distributed_env_enabled: false,
            hooks_enabled: false,
            assertions_enabled: false,
            software_env_enabled: false,
            phases_enabled: false,
            signal_forward_target: None,
            allocation_gpu_requested: false,
            artifact_bundle_names: Vec::new(),
            artifact_pattern_bundles: Vec::new(),
            artifact_source_patterns: Vec::new(),
            dependents_by_service: BTreeMap::new(),
        };
        let mut script = String::new();
        render_supervisor(&mut script, &features);
        assert!(
            script.contains(&format!(
                "\"sampler_protocol\":{CURRENT_SAMPLER_PROTOCOL},\"seq\":"
            )),
            "append_event must embed CURRENT_SAMPLER_PROTOCOL"
        );
        assert!(
            !script.contains("@SAMPLER_PROTOCOL@"),
            "rendered supervisor must not leave @SAMPLER_PROTOCOL@ unsubstituted"
        );
    }
}
