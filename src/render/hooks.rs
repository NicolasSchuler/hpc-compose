//! Bash helper rendering and guarded script-file materialization for service
//! prologue, epilogue, and lifecycle hooks.

use super::text::shell_quote;
use crate::spec::ServiceHookEvent;

const HOOK_HELPERS: &str = include_str!("shell/hooks.bash");

pub(super) fn render_hook_helpers(out: &mut String) {
    out.push_str(HOOK_HELPERS);
    out.push('\n');
}

pub(super) fn hook_file_name(service_id: &str, suffix: &str) -> String {
    format!("{service_id}.{suffix}.sh")
}

pub(super) fn push_guarded_hook_file(
    out: &mut String,
    target_expr: &str,
    delimiter_base: &str,
    body: &str,
) {
    let delimiter = heredoc_delimiter(delimiter_base, body);
    out.push_str(&format!(
        "  cat > {target_expr} <<'{delimiter}' || return $?\n"
    ));
    out.push_str(body);
    if !body.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&delimiter);
    out.push('\n');
}

fn heredoc_delimiter(base: &str, body: &str) -> String {
    let mut delimiter = base.to_string();
    let mut counter = 0;
    while body.lines().any(|line| line == delimiter) {
        counter += 1;
        delimiter = format!("{base}_{counter}");
    }
    delimiter
}

pub(super) fn host_hook_file_body(script: &str) -> String {
    let mut body = String::from("#!/bin/bash\nset -euo pipefail\n");
    body.push_str(script);
    if !script.ends_with('\n') {
        body.push('\n');
    }
    body
}

pub(super) fn container_hook_file_body(script: &str) -> String {
    let mut body = String::from("#!/bin/sh\nset -eu\n");
    body.push_str(script);
    if !script.ends_with('\n') {
        body.push('\n');
    }
    body
}

pub(super) fn container_wrapper_body(
    service_name: &str,
    container_log_path: &str,
    prologue_script: Option<&str>,
    epilogue_script: Option<&str>,
) -> String {
    let prologue_script = prologue_script.unwrap_or("");
    let epilogue_script = epilogue_script.unwrap_or("");
    format!(
        r#"#!/bin/sh
set -u
export HPC_COMPOSE_SERVICE_NAME={}
export HPC_COMPOSE_SERVICE_LOG={}
if [ "$#" -eq 0 ]; then
  echo "container hook wrapper for service '$HPC_COMPOSE_SERVICE_NAME' has no command to run" >&2
  exit 127
fi
if [ -n {} ]; then
  export HPC_COMPOSE_HOOK_PHASE=prologue
  export HPC_COMPOSE_SERVICE_EXIT_CODE=
  hook_status=0
  /bin/sh {} || hook_status=$?
  if [ "$hook_status" -ne 0 ]; then
    exit "$hook_status"
  fi
fi
service_status=0
"$@" || service_status=$?
if [ -n {} ]; then
  export HPC_COMPOSE_HOOK_PHASE=epilogue
  export HPC_COMPOSE_SERVICE_EXIT_CODE="$service_status"
  hook_status=0
  /bin/sh {} || hook_status=$?
  if [ "$hook_status" -ne 0 ] && [ "$service_status" -eq 0 ]; then
    exit "$hook_status"
  fi
fi
exit "$service_status"
"#,
        shell_quote(service_name),
        shell_quote(container_log_path),
        shell_quote(prologue_script),
        shell_quote(prologue_script),
        shell_quote(epilogue_script),
        shell_quote(epilogue_script),
    )
}

pub(super) fn hook_event_label(event: ServiceHookEvent) -> &'static str {
    match event {
        ServiceHookEvent::Restart => "restart",
        ServiceHookEvent::WindowExhausted => "window_exhausted",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_guarded_hook_file_emits_return_guard_and_avoids_delimiter_collision() {
        let mut out = String::new();
        push_guarded_hook_file(
            &mut out,
            "\"$HOOKS_DIR/app.sh\"",
            "EOF_HOOK",
            "echo start\nEOF_HOOK\necho end",
        );
        assert_eq!(
            out,
            concat!(
                "  cat > \"$HOOKS_DIR/app.sh\" <<'EOF_HOOK_1' || return $?\n",
                "echo start\n",
                "EOF_HOOK\n",
                "echo end\n",
                "EOF_HOOK_1\n",
            )
        );
    }
}
