//! Rendered Bash supervisor phase engine for declarative `slurm.phases`.
//!
//! Only emitted when `ScriptFeatures::phases_enabled` is `true`, keeping
//! scripts without `slurm.phases` compact. Emits strictly redacted
//! `phase.entered`, `phase.exited`, `phase.overrun`, and `phase.too_short`
//! events into `events.jsonl` (never storing raw matched log text).

use super::text::bash_array_literal;
use crate::domain::service_token;
use crate::runtime_plan::RuntimePlan;
use crate::spec::PhaseTriggerSpec;

const PHASES_CORE_HELPERS: &str = include_str!("shell/phases.bash");
const PHASES_MARKER_POLLER: &str = include_str!("shell/phases_marker.bash");
const PHASES_LOG_POLLER: &str = include_str!("shell/phases_log.bash");

pub(super) fn render_phase_helpers(out: &mut String, plan: &RuntimePlan) {
    let phases = &plan.slurm.phases;
    let names: Vec<String> = phases.iter().map(|p| p.name.clone()).collect();
    let tracks: Vec<String> = phases
        .iter()
        .map(|p| p.effective_track().to_string())
        .collect();
    let repeat: Vec<String> = phases
        .iter()
        .map(|p| if p.repeat { "1" } else { "0" }.to_string())
        .collect();
    let min_seconds: Vec<String> = phases
        .iter()
        .map(|p| p.min_seconds().unwrap_or(0).to_string())
        .collect();
    let warn_after_seconds: Vec<String> = phases
        .iter()
        .map(|p| p.warn_after_seconds().unwrap_or(0).to_string())
        .collect();

    let mut enter_kind = Vec::with_capacity(phases.len());
    let mut enter_svc = Vec::with_capacity(phases.len());
    let mut enter_svc_token = Vec::with_capacity(phases.len());
    let mut enter_arg = Vec::with_capacity(phases.len());
    let mut exit_kind = Vec::with_capacity(phases.len());
    let mut exit_svc = Vec::with_capacity(phases.len());
    let mut exit_svc_token = Vec::with_capacity(phases.len());
    let mut exit_arg = Vec::with_capacity(phases.len());

    let mut has_marker_trigger = false;
    let mut has_log_trigger = false;

    for phase in phases {
        let (ek, es, et, ea) = encode_trigger(&phase.enter);
        if ek == "marker" {
            has_marker_trigger = true;
        } else if ek == "log" {
            has_log_trigger = true;
        }
        enter_kind.push(ek);
        enter_svc.push(es);
        enter_svc_token.push(et);
        enter_arg.push(ea);

        if let Some(exit) = &phase.exit {
            let (xk, xs, xt, xa) = encode_trigger(exit);
            if xk == "marker" {
                has_marker_trigger = true;
            } else if xk == "log" {
                has_log_trigger = true;
            }
            exit_kind.push(xk);
            exit_svc.push(xs);
            exit_svc_token.push(xt);
            exit_arg.push(xa);
        } else {
            exit_kind.push(String::new());
            exit_svc.push(String::new());
            exit_svc_token.push(String::new());
            exit_arg.push(String::new());
        }
    }

    let zeros: Vec<String> = vec!["0".to_string(); phases.len()];
    let empties: Vec<String> = vec![String::new(); phases.len()];

    out.push_str(&format!("PHASE_NAMES={}\n", bash_array_literal(&names)));
    out.push_str(&format!("PHASE_TRACKS={}\n", bash_array_literal(&tracks)));
    out.push_str(&format!("PHASE_REPEAT={}\n", bash_array_literal(&repeat)));
    out.push_str(&format!(
        "PHASE_MIN_SECONDS={}\n",
        bash_array_literal(&min_seconds)
    ));
    out.push_str(&format!(
        "PHASE_WARN_AFTER_SECONDS={}\n",
        bash_array_literal(&warn_after_seconds)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_KIND={}\n",
        bash_array_literal(&enter_kind)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_SVC={}\n",
        bash_array_literal(&enter_svc)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_SVC_TOKEN={}\n",
        bash_array_literal(&enter_svc_token)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_ARG={}\n",
        bash_array_literal(&enter_arg)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_KIND={}\n",
        bash_array_literal(&exit_kind)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_SVC={}\n",
        bash_array_literal(&exit_svc)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_SVC_TOKEN={}\n",
        bash_array_literal(&exit_svc_token)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_ARG={}\n",
        bash_array_literal(&exit_arg)
    ));
    out.push_str(&format!("PHASE_ACTIVE={}\n", bash_array_literal(&zeros)));
    out.push_str(&format!("PHASE_COUNT={}\n", bash_array_literal(&zeros)));
    out.push_str(&format!(
        "PHASE_ENTERED_AT={}\n",
        bash_array_literal(&empties)
    ));
    out.push_str(&format!(
        "PHASE_OVERRUN_EMITTED={}\n",
        bash_array_literal(&zeros)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_DISARMED={}\n",
        bash_array_literal(&zeros)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_DISARMED={}\n",
        bash_array_literal(&zeros)
    ));
    out.push_str("PHASE_LAST_POLL_UNIX=\"\"\n");
    if has_marker_trigger {
        out.push_str("declare -A PHASE_MARKER_LINES=()\n");
    }
    if has_log_trigger {
        out.push_str("declare -A PHASE_LOG_OFFSETS=()\n");
    }
    out.push('\n');

    out.push_str(PHASES_CORE_HELPERS);
    out.push('\n');

    if has_marker_trigger {
        out.push_str(PHASES_MARKER_POLLER);
        out.push('\n');
    }
    if has_log_trigger {
        out.push_str(PHASES_LOG_POLLER);
        out.push('\n');
    }

    out.push_str("poll_phases() {\n");
    out.push_str("  local now\n");
    out.push_str("  now=$(date +%s)\n");
    out.push_str("  local not_before=${PHASE_LAST_POLL_UNIX:-${JOB_STARTED_AT:-$now}}\n");
    if has_marker_trigger {
        out.push_str("  poll_phase_markers \"$now\" \"$not_before\"\n");
    }
    if has_log_trigger {
        out.push_str("  poll_phase_logs \"$now\" \"$not_before\"\n");
    }
    out.push_str("  poll_phase_overruns \"$now\"\n");
    out.push_str("  PHASE_LAST_POLL_UNIX=\"$now\"\n");
    out.push_str("}\n\n");
}

fn encode_trigger(trigger: &PhaseTriggerSpec) -> (String, String, String, String) {
    match trigger {
        PhaseTriggerSpec::Service { service, on } => (
            "service".to_string(),
            service.clone(),
            service_token(service),
            on.as_str().to_string(),
        ),
        PhaseTriggerSpec::Marker { service } => (
            "marker".to_string(),
            service.clone().unwrap_or_default(),
            service.as_deref().map(service_token).unwrap_or_default(),
            String::new(),
        ),
        PhaseTriggerSpec::Log { service, pattern } => (
            "log".to_string(),
            service.clone(),
            service_token(service),
            pattern.clone(),
        ),
    }
}
