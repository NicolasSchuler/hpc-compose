use std::collections::BTreeSet;

use super::annotate::Annotations;
use super::text::{log_file_name_for_service, shell_quote};
use crate::domain::service_token;
use crate::readiness_analysis::{EffectiveReadiness, effective_readiness};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{DependencyCondition, ReadinessSpec};

pub(super) fn render_readiness_helpers(out: &mut String) {
    out.push_str("wait_for_sleep() {\n");
    out.push_str("  local pid=$1\n");
    out.push_str("  local name=$2\n");
    out.push_str("  local seconds=$3\n");
    out.push_str("  local start\n");
    out.push_str("  start=$(date +%s)\n");
    out.push_str("  reset_wait_helper_exit_state\n");
    out.push_str("  while (( $(date +%s) - start < seconds )); do\n");
    out.push_str("    if declare -F poll_wait_control >/dev/null 2>&1; then\n");
    out.push_str("      poll_wait_control \"$name\" \"$pid\" || return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if ! kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      record_wait_helper_exit \"$pid\"\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    internal_poll_sleep\n");
    out.push_str("  done\n");
    out.push_str("  if ! kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("    record_wait_helper_exit \"$pid\"\n");
    out.push_str("    return 1\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("wait_for_tcp() {\n");
    out.push_str("  local pid=$1\n");
    out.push_str("  local name=$2\n");
    out.push_str("  local host=$3\n");
    out.push_str("  local port=$4\n");
    out.push_str("  local timeout=${5:-60}\n");
    out.push_str("  local start\n");
    out.push_str("  start=$(date +%s)\n");
    out.push_str("  reset_wait_helper_exit_state\n");
    out.push_str("  until bash -lc \"</dev/tcp/${host}/${port}\" >/dev/null 2>&1; do\n");
    out.push_str("    if declare -F poll_wait_control >/dev/null 2>&1; then\n");
    out.push_str("      poll_wait_control \"$name\" \"$pid\" || return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if ! kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      record_wait_helper_exit \"$pid\"\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if (( $(date +%s) - start >= timeout )); then\n");
    out.push_str("      echo \"Timed out waiting for ${host}:${port} for service '$name'\" >&2\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    internal_poll_sleep\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str(
        r#"service_log_prefix_fingerprint() {
  local logfile=$1
  local offset=$2
  if [[ -n "$logfile" && -f "$logfile" && "$offset" =~ ^[0-9]+$ ]] && (( offset > 0 )); then
    local fp
    fp=$(set -o pipefail; head -c "$offset" "$logfile" 2>/dev/null | tail -c 64 | cksum) || fp=""
    if [[ -n "$fp" ]]; then
      printf '%s' "$fp"
      return 0
    fi
  fi
  return 0
}

record_service_log_start() {
  local name=$1
  local logfile=$2
  : >> "$logfile" || return $?
  local offset
  offset=$(service_log_offset "$logfile")
  SERVICE_LOG_START_OFFSETS["$name"]="$offset"
  SERVICE_LOG_START_FINGERPRINTS["$name"]=$(service_log_prefix_fingerprint "$logfile" "$offset")
}

"#,
    );

    out.push_str("wait_for_log() {\n");
    out.push_str("  local pid=$1\n");
    out.push_str("  local name=$2\n");
    out.push_str("  local logfile=$3\n");
    out.push_str("  local pattern=$4\n");
    out.push_str("  local timeout=${5:-60}\n");
    out.push_str("  local start\n");
    out.push_str("  start=$(date +%s)\n");
    out.push_str("  reset_wait_helper_exit_state\n");
    out.push_str(
        r#"  local offset=${SERVICE_LOG_START_OFFSETS["$name"]:-}
  if [[ ! "$offset" =~ ^[0-9]+$ ]]; then
    echo "Could not determine log start for service '$name'" >&2
    return 1
  fi
  local fingerprint=""
  if [[ -n "${SERVICE_LOG_START_FINGERPRINTS[*]+x}" ]]; then
    fingerprint=${SERVICE_LOG_START_FINGERPRINTS["$name"]:-}
  fi
  local exited size current_fingerprint
  while true; do
    # Check liveness first so a finished child gets one final log read.
    exited=0
    kill -0 "$pid" 2>/dev/null || exited=1
    if (( offset > 0 )); then
      size=$(service_log_offset "$logfile")
      if [[ "$size" =~ ^[0-9]+$ ]]; then
        if (( size < offset )); then
          # A truncated log no longer contains the old launch prefix.
          offset=0
          fingerprint=""
        elif [[ -n "$fingerprint" ]]; then
          current_fingerprint=$(service_log_prefix_fingerprint "$logfile" "$offset")
          if [[ -n "$current_fingerprint" && "$current_fingerprint" != "$fingerprint" ]]; then
            # The log was truncated and rewritten past the old offset.
            offset=0
            fingerprint=""
          fi
        fi
      fi
    fi
    if (( offset == 0 )); then
      if grep -E -q -- "$pattern" "$logfile" 2>/dev/null; then return 0; fi
    elif grep -E -q -- "$pattern" < <(tail -c "+$((offset + 1))" "$logfile" 2>/dev/null); then
      return 0
    fi
"#,
    );
    out.push_str("    if declare -F poll_wait_control >/dev/null 2>&1; then\n");
    out.push_str("      poll_wait_control \"$name\" \"$pid\" || return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if (( exited )); then\n");
    out.push_str("      record_wait_helper_exit \"$pid\"\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if (( $(date +%s) - start >= timeout )); then\n");
    out.push_str(
        "      echo \"Timed out waiting for readiness log pattern for service '$name'\" >&2\n",
    );
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    internal_poll_sleep\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("wait_for_http() {\n");
    out.push_str("  local pid=$1\n");
    out.push_str("  local name=$2\n");
    out.push_str("  local url=$3\n");
    out.push_str("  local expected=$4\n");
    out.push_str("  local timeout=${5:-60}\n");
    out.push_str("  local start\n");
    out.push_str("  start=$(date +%s)\n");
    out.push_str("  reset_wait_helper_exit_state\n");
    out.push_str("  while true; do\n");
    out.push_str("    if declare -F poll_wait_control >/dev/null 2>&1; then\n");
    out.push_str("      poll_wait_control \"$name\" \"$pid\" || return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if ! kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      record_wait_helper_exit \"$pid\"\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    local elapsed remaining req_timeout code\n");
    out.push_str("    elapsed=$(( $(date +%s) - start ))\n");
    out.push_str("    remaining=$(( timeout - elapsed ))\n");
    out.push_str("    if (( remaining <= 0 )); then\n");
    out.push_str(
        "      echo \"Timed out waiting for HTTP $expected from $url for service '$name'\" >&2\n",
    );
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    req_timeout=$remaining\n");
    out.push_str("    if (( req_timeout > 5 )); then\n");
    out.push_str("      req_timeout=5\n");
    out.push_str("    fi\n");
    out.push_str("    local curl_rc=0\n");
    out.push_str("    code=$(curl --silent --connect-timeout \"$req_timeout\" --max-time \"$req_timeout\" --output /dev/null --write-out '%{http_code}' \"$url\" 2>/dev/null) || curl_rc=$?\n");
    out.push_str("    if (( curl_rc == 0 )) && [[ \"$code\" == \"$expected\" ]] && kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    if ! kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      record_wait_helper_exit \"$pid\"\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if (( $(date +%s) - start >= timeout )); then\n");
    out.push_str(
        "      echo \"Timed out waiting for HTTP $expected from $url for service '$name'\" >&2\n",
    );
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    internal_poll_sleep\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
}

/// Spec path for a service's readiness gate, e.g.
/// `services.app.readiness.tcp`, or `None` when no readiness is configured.
pub(super) fn readiness_source(service: &RuntimeService) -> Option<String> {
    let kind = match service.readiness.as_ref()? {
        ReadinessSpec::Sleep { .. } => "sleep",
        ReadinessSpec::Tcp { .. } => "tcp",
        ReadinessSpec::Log { .. } => "log",
        ReadinessSpec::Http { .. } => "http",
    };
    Some(format!("services.{}.readiness.{kind}", service.name))
}

pub(super) fn render_readiness_wait(out: &mut String, service: &RuntimeService) {
    let fn_name = format!("wait_until_{}_ready", service_token(&service.name));
    out.push_str(&format!("{fn_name}() {{\n"));
    out.push_str("  local pid=$1\n");
    out.push_str("  local name=$2\n");
    if let Some(readiness) = &service.readiness {
        match effective_readiness(readiness, None) {
            EffectiveReadiness::Sleep {
                configured_seconds, ..
            } => {
                out.push_str(&format!(
                    "  wait_for_sleep \"$pid\" \"$name\" {configured_seconds}\n"
                ));
            }
            EffectiveReadiness::Tcp {
                host,
                port,
                timeout_seconds,
            } => {
                out.push_str(&format!(
                    "  wait_for_tcp \"$pid\" \"$name\" {} {} {}\n",
                    shell_quote(host),
                    port,
                    timeout_seconds
                ));
            }
            EffectiveReadiness::Log {
                pattern,
                timeout_seconds,
            } => {
                out.push_str(&format!(
                    "  wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/{}\" {} {}\n",
                    log_file_name_for_service(&service.name),
                    shell_quote(pattern),
                    timeout_seconds
                ));
            }
            EffectiveReadiness::Http {
                url,
                status_code,
                timeout_seconds,
            } => {
                out.push_str(&format!(
                    "  wait_for_http \"$pid\" \"$name\" {} {} {}\n",
                    shell_quote(url),
                    status_code,
                    timeout_seconds
                ));
            }
        }
    } else {
        out.push_str("  :\n");
    }
    out.push_str("}\n");
}

pub(super) fn render_dependency_waits(
    out: &mut String,
    ann: &mut Annotations,
    service: &RuntimeService,
) {
    for dependency in &service.depends_on {
        let source = format!(
            "services.{}.depends_on[{}].condition",
            service.name, dependency.name
        );
        ann.field(out, &source, |out| match dependency.condition {
            DependencyCondition::ServiceStarted => out.push_str(&format!(
                "wait_for_service_started {} {}\n",
                shell_quote(&dependency.name),
                shell_quote(&service.name)
            )),
            DependencyCondition::ServiceHealthy => out.push_str(&format!(
                "wait_for_service_healthy {} {} wait_until_{}_ready\n",
                shell_quote(&dependency.name),
                shell_quote(&service.name),
                service_token(&dependency.name)
            )),
            DependencyCondition::ServiceCompletedSuccessfully => out.push_str(&format!(
                "wait_for_service_completed_successfully {} {}\n",
                shell_quote(&dependency.name),
                shell_quote(&service.name)
            )),
        });
    }
}

pub(super) fn render_post_launch_readiness_waits(
    out: &mut String,
    ann: &mut Annotations,
    plan: &RuntimePlan,
) {
    let mut covered_by_downstream_healthy = BTreeSet::new();
    for service in &plan.ordered_services {
        for dependency in &service.depends_on {
            if dependency.condition == DependencyCondition::ServiceHealthy {
                covered_by_downstream_healthy.insert(dependency.name.as_str());
            }
        }
    }

    let mut emitted = false;
    for service in &plan.ordered_services {
        if service.readiness.is_none()
            || covered_by_downstream_healthy.contains(service.name.as_str())
        {
            continue;
        }
        let line = format!(
            "wait_for_service_readiness {} wait_until_{}_ready\n",
            shell_quote(&service.name),
            service_token(&service.name)
        );
        match readiness_source(service) {
            Some(source) => ann.field(out, &source, |out| out.push_str(&line)),
            None => out.push_str(&line),
        }
        emitted = true;
    }
    if emitted {
        out.push('\n');
    }
}
