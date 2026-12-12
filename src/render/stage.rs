use std::borrow::Cow;
use std::path::Path;

use super::text::{bash_array_literal, job_path_word};
use crate::cache::dataset::{HfArtifactRef, render_hf_stage_command, staged_input_dir};
use crate::runtime_plan::RuntimePlan;
use crate::spec::{ScratchScope, StageInConfig, StageMode, StageOutWhen};

fn job_path_array(paths: impl Iterator<Item = impl AsRef<str>>) -> String {
    format!(
        "({})",
        paths
            .map(|path| job_path_word(path.as_ref()))
            .collect::<Vec<_>>()
            .join(" ")
    )
}

/// Match the planner's lexical mount destination without resolving host
/// symlinks or stripping meaningful trailing slashes from transfer paths.
fn staged_path<'a>(plan: &RuntimePlan, path: &'a str) -> Cow<'a, str> {
    let Some(scratch) = &plan.slurm.scratch else {
        return Cow::Borrowed(path);
    };
    let mount = crate::planner::normalize_mount_destination(&scratch.mount);
    let normalized = crate::path_util::normalize_path(path.into());
    if !normalized.starts_with(&mount) && !Path::new(path).starts_with(&mount) {
        return Cow::Borrowed(path);
    }
    let mut result = normalized.display().to_string();
    if path.ends_with("/.") {
        result.push_str("/.");
    } else if path.ends_with('/') && !result.ends_with('/') {
        result.push('/');
    }
    Cow::Owned(result)
}

fn render_scratch_host_path_for_function(out: &mut String) {
    // Assign directly to the caller's variable. Command substitution strips
    // trailing newlines, which are valid in paths.
    out.push_str(
        r#"scratch_host_path_for() {
  local path=$1
  if [[ -n "${SCRATCH_CONTAINER_PATH:-}" && -n "${SCRATCH_HOST_PATH:-}" ]]; then
    if [[ "$path" == "$SCRATCH_CONTAINER_PATH" ]]; then
      path=$SCRATCH_HOST_PATH
    elif [[ "$path" == "${SCRATCH_CONTAINER_PATH%/}"/* ]]; then
      path="$SCRATCH_HOST_PATH/${path#"${SCRATCH_CONTAINER_PATH%/}"/}"
    fi
  fi
  printf -v "$2" '%s' "$path"
}

"#,
    );
}

fn render_stage_copy_path_function(out: &mut String) {
    out.push_str(
        r#"stage_copy_path() {
  local from=$1 to=$2 mode=$3
  local parent=${to%/*}
  if [[ "$parent" != "$to" ]]; then
    mkdir -p -- "${parent:-/}" || return $?
  fi
  if [[ "$mode" == "rsync" ]] && command -v rsync >/dev/null 2>&1; then
    rsync -a -- "$from" "$to"
  else
    cp -R -- "$from" "$to"
  fi
}

"#,
    );
}

fn render_stage_in_paths_on_current_node_function(out: &mut String) {
    out.push_str("stage_in_paths_on_current_node() {\n");
    out.push_str("  local i\n");
    out.push_str("  for i in \"${!STAGE_IN_FROM[@]}\"; do\n");
    out.push_str("    local from=${STAGE_IN_FROM[i]}\n");
    out.push_str("    local to\n");
    out.push_str("    scratch_host_path_for \"${STAGE_IN_TO[i]}\" to\n");
    out.push_str("    echo \"Staging in $from -> $to\"\n");
    out.push_str("    stage_copy_path \"$from\" \"$to\" \"${STAGE_IN_MODES[i]}\"\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
}

fn render_stage_out_paths_on_current_node_function(out: &mut String) {
    // The supervisor calls stage_out_paths in an || list, which disables
    // errexit throughout its callees. Track failures across all eligible paths.
    out.push_str(
        r#"stage_out_paths_on_current_node() {
  local exit_code=${1:-0}
  local first_failure=0 status i when from to
  for i in "${!STAGE_OUT_FROM[@]}"; do
    when=${STAGE_OUT_WHEN[i]}
    if [[ "$when" == on_success ]] && (( exit_code != 0 )); then continue; fi
    if [[ "$when" == on_failure ]] && (( exit_code == 0 )); then continue; fi
    scratch_host_path_for "${STAGE_OUT_FROM[i]}" from
    to=${STAGE_OUT_TO[i]}
    echo "Staging out $from -> $to"
    stage_copy_path "$from" "$to" "${STAGE_OUT_MODES[i]}" || {
      status=$?
      if (( first_failure == 0 )); then first_failure=$status; fi
    }
  done
  return "$first_failure"
}

"#,
    );
}

pub(super) fn render_stage_helpers(out: &mut String, plan: &RuntimePlan) {
    // Filesystem-path stage-in entries only; `hf://` sources stage via a
    // separate cluster-side download step (see `render_hf_stage_in`).
    let path_entries: Vec<&StageInConfig> = plan
        .slurm
        .stage_in
        .iter()
        .filter(|entry| entry.from.is_some())
        .collect();
    let stage_in_from = job_path_array(
        path_entries
            .iter()
            .filter_map(|entry| entry.from.as_deref()),
    );
    let stage_in_to = job_path_array(
        path_entries
            .iter()
            .map(|entry| staged_path(plan, &entry.to)),
    );
    let stage_in_modes = path_entries
        .iter()
        .map(|entry| stage_mode_label(entry.mode).to_string())
        .collect::<Vec<_>>();
    let stage_out_from = job_path_array(
        plan.slurm
            .stage_out
            .iter()
            .map(|entry| staged_path(plan, &entry.from)),
    );
    let stage_out_to = job_path_array(plan.slurm.stage_out.iter().map(|entry| entry.to.as_str()));
    let stage_out_modes = plan
        .slurm
        .stage_out
        .iter()
        .map(|entry| stage_mode_label(entry.mode).to_string())
        .collect::<Vec<_>>();
    let stage_out_when = plan
        .slurm
        .stage_out
        .iter()
        .map(|entry| stage_out_when_label(entry.when).to_string())
        .collect::<Vec<_>>();

    out.push_str(&format!("STAGE_IN_FROM={stage_in_from}\n"));
    out.push_str(&format!("STAGE_IN_TO={stage_in_to}\n"));
    out.push_str(&format!(
        "STAGE_IN_MODES={}\n",
        bash_array_literal(&stage_in_modes)
    ));
    out.push_str(&format!("STAGE_OUT_FROM={stage_out_from}\n"));
    out.push_str(&format!("STAGE_OUT_TO={stage_out_to}\n"));
    out.push_str(&format!(
        "STAGE_OUT_MODES={}\n",
        bash_array_literal(&stage_out_modes)
    ));
    out.push_str(&format!(
        "STAGE_OUT_WHEN={}\n\n",
        bash_array_literal(&stage_out_when)
    ));

    render_scratch_host_path_for_function(out);
    render_stage_copy_path_function(out);

    out.push_str("scratch_requires_node_fanout() {\n");
    out.push_str("  [[ \"${SCRATCH_SCOPE:-}\" == \"node_local\" ]] || return 1\n");
    out.push_str("  [[ \"${BACKEND:-slurm}\" == \"slurm\" ]] || return 1\n");
    out.push_str("  (( ${HPC_COMPOSE_NODE_COUNT:-1} > 1 ))\n");
    out.push_str("}\n\n");

    out.push_str("run_scratch_command_on_each_node() {\n");
    out.push_str("  local command=$1\n");
    out.push_str("  srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 bash -lc \"$command\" bash \"$owned_scratch_path\"\n");
    out.push_str("}\n\n");

    out.push_str("init_scratch() {\n");
    out.push_str("  [[ -n \"${owned_scratch_path:-}\" ]] || return 0\n");
    out.push_str("  if scratch_requires_node_fanout; then\n");
    out.push_str("    run_scratch_command_on_each_node 'mkdir -p -- \"$1\"'\n");
    out.push_str("  else\n");
    out.push_str("    mkdir -p -- \"$owned_scratch_path\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    render_stage_in_paths_on_current_node_function(out);

    // Send Bash's quoted representation of the already expanded arrays.
    // Node scripts need neither the submission environment nor a second pass
    // over user-supplied path text inside their here-documents.
    out.push_str("write_stage_in_node_script() {\n");
    out.push_str("  local script_name=${1:-stage-in-node.sh}\n");
    out.push_str("  local script_path=\"$JOB_TMP/$script_name\"\n");
    out.push_str("  printf '#!/bin/bash\\nset -euo pipefail\\n' > \"$script_path\" || return $?\n");
    out.push_str(
        "  declare -p STAGE_IN_FROM STAGE_IN_TO STAGE_IN_MODES >> \"$script_path\" || return $?\n",
    );
    out.push_str("  cat >> \"$script_path\" <<'HPC_COMPOSE_STAGE_IN_NODE' || return $?\n");
    out.push_str("SCRATCH_CONTAINER_PATH=$1\n");
    out.push_str("SCRATCH_HOST_PATH=$2\n");
    render_scratch_host_path_for_function(out);
    render_stage_copy_path_function(out);
    render_stage_in_paths_on_current_node_function(out);
    out.push_str("stage_in_paths_on_current_node\n");
    out.push_str("HPC_COMPOSE_STAGE_IN_NODE\n");
    out.push_str("  printf '%s' \"$script_path\"\n");
    out.push_str("}\n\n");

    out.push_str("stage_in_paths() {\n");
    out.push_str("  (( ${#STAGE_IN_FROM[@]} > 0 )) || return 0\n");
    out.push_str("  local script_name=${1:-stage-in-node.sh}\n");
    out.push_str("  if scratch_requires_node_fanout; then\n");
    out.push_str("    local stage_in_node_script\n");
    out.push_str(
        "    stage_in_node_script=$(write_stage_in_node_script \"$script_name\") || return $?\n",
    );
    out.push_str("    srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 bash \"$stage_in_node_script\" \"$SCRATCH_CONTAINER_PATH\" \"$SCRATCH_HOST_PATH\"\n");
    out.push_str("  else\n");
    out.push_str("    stage_in_paths_on_current_node\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    render_stage_out_paths_on_current_node_function(out);

    out.push_str("write_stage_out_node_script() {\n");
    out.push_str("  local script_path=\"$JOB_TMP/stage-out-node.sh\"\n");
    out.push_str("  printf '#!/bin/bash\\nset -euo pipefail\\n' > \"$script_path\" || return $?\n");
    out.push_str("  declare -p STAGE_OUT_FROM STAGE_OUT_TO STAGE_OUT_MODES STAGE_OUT_WHEN >> \"$script_path\" || return $?\n");
    out.push_str("  cat >> \"$script_path\" <<'HPC_COMPOSE_STAGE_OUT_NODE' || return $?\n");
    out.push_str("exit_code=${1:-0}\n");
    out.push_str("SCRATCH_CONTAINER_PATH=$2\n");
    out.push_str("SCRATCH_HOST_PATH=$3\n");
    render_scratch_host_path_for_function(out);
    render_stage_copy_path_function(out);
    render_stage_out_paths_on_current_node_function(out);
    out.push_str("stage_out_paths_on_current_node \"$exit_code\"\n");
    out.push_str("HPC_COMPOSE_STAGE_OUT_NODE\n");
    out.push_str("  printf '%s' \"$script_path\"\n");
    out.push_str("}\n\n");

    out.push_str("stage_out_paths() {\n");
    out.push_str("  (( ${#STAGE_OUT_FROM[@]} > 0 )) || return 0\n");
    out.push_str("  local exit_code=${1:-0}\n");
    out.push_str("  if scratch_requires_node_fanout; then\n");
    out.push_str("    local stage_out_node_script\n");
    out.push_str("    stage_out_node_script=$(write_stage_out_node_script) || return $?\n");
    out.push_str("    srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 bash \"$stage_out_node_script\" \"$exit_code\" \"$SCRATCH_CONTAINER_PATH\" \"$SCRATCH_HOST_PATH\"\n");
    out.push_str("  else\n");
    out.push_str("    stage_out_paths_on_current_node \"$exit_code\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("cleanup_scratch() {\n");
    out.push_str("  local exit_code=${1:-0}\n");
    out.push_str("  case \"$SCRATCH_CLEANUP_POLICY\" in\n");
    out.push_str("    never) return 0 ;;\n");
    out.push_str("    on_success) (( exit_code == 0 )) || return 0 ;;\n");
    out.push_str("  esac\n");
    out.push_str("  if scratch_requires_node_fanout; then\n");
    out.push_str("    run_scratch_command_on_each_node 'rm -rf -- \"$1\"'\n");
    out.push_str("  else\n");
    out.push_str("    rm -rf -- \"$owned_scratch_path\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");
}

/// Emits the cluster-side HuggingFace download steps for every `hf://`
/// stage-in entry, fetching into each entry's content-addressed directory under
/// the shared cache dir. The download runs INSIDE the Slurm allocation; the
/// rendered script contains a guarded `huggingface-cli download` line and never
/// a literal `hf://` mount argument.
pub(super) fn render_hf_stage_in(out: &mut String, plan: &RuntimePlan, huggingface_cli_bin: &str) {
    let hf_entries: Vec<&StageInConfig> = plan
        .slurm
        .stage_in
        .iter()
        .filter(|entry| entry.hf.is_some())
        .collect();
    if hf_entries.is_empty() {
        return;
    }

    out.push_str("# Stage in HuggingFace artifacts (downloaded inside the allocation).\n");
    out.push_str("stage_in_huggingface_artifacts() {\n");
    let node_local_destination = |entry: &StageInConfig| {
        plan.slurm.scratch.as_ref().is_some_and(|scratch| {
            scratch.scope == ScratchScope::NodeLocal
                && Path::new(staged_path(plan, &entry.to).as_ref())
                    .starts_with(crate::planner::normalize_mount_destination(&scratch.mount))
        })
    };
    let needs_fanout = hf_entries.iter().any(|entry| node_local_destination(entry));
    if needs_fanout {
        // Scope this second batch to downloads only. Reuse the same per-node
        // transfer code without repeating filesystem stage-in or copying
        // shared destinations from every node.
        out.push_str("  local -a STAGE_IN_FROM=() STAGE_IN_TO=() STAGE_IN_MODES=()\n");
    }
    for entry in hf_entries {
        let hf = entry.hf.as_ref().expect("filtered to hf entries");
        let reference = HfArtifactRef {
            repo: hf.repo.clone(),
            revision: hf.revision.clone(),
            kind: hf.as_staged_input_kind(),
        };
        let key = crate::cache::dataset::dataset_cache_key(&reference.staged_input_spec());
        let command = if plan.cache_dir.is_relative() {
            let rel_subpath = staged_input_dir(Path::new(""), reference.kind, &key);
            let runtime_target = format!("\"$CACHE_ROOT/{}\"", rel_subpath.to_string_lossy());
            let placeholder = "__HPC_COMPOSE_HF_STAGE_TARGET__";
            let rendered = render_hf_stage_command(&reference, placeholder, huggingface_cli_bin);
            let quoted_placeholder = format!("'{placeholder}'");
            rendered
                .replacen(
                    &format!("'->' {quoted_placeholder}\n"),
                    &format!("'->' {runtime_target}\n"),
                    1,
                )
                .replacen(
                    &format!("HF_STAGE_TARGET={quoted_placeholder}\n"),
                    &format!("HF_STAGE_TARGET={runtime_target}\n"),
                    1,
                )
        } else {
            let cas_dir = staged_input_dir(&plan.cache_dir, reference.kind, &key);
            render_hf_stage_command(&reference, &cas_dir.to_string_lossy(), huggingface_cli_bin)
        };
        for line in command.lines() {
            out.push_str("  ");
            out.push_str(line);
            out.push('\n');
        }
        // Materialize the staged artifact into the in-job destination so the
        // service sees it at the spec'd `to` path, reusing the path-copy helper.
        let to = job_path_word(&staged_path(plan, &entry.to));
        if node_local_destination(entry) {
            out.push_str("  STAGE_IN_FROM+=(\"$HF_STAGE_TARGET\"/.)\n");
            out.push_str(&format!("  STAGE_IN_TO+=({to})\n"));
            out.push_str("  STAGE_IN_MODES+=(copy)\n");
        } else {
            out.push_str("  local hf_stage_to\n");
            out.push_str(&format!("  scratch_host_path_for {to} hf_stage_to\n"));
            out.push_str("  stage_copy_path \"$HF_STAGE_TARGET\"/. \"$hf_stage_to\" copy\n");
        }
    }
    if needs_fanout {
        out.push_str("  stage_in_paths stage-in-hf-node.sh\n");
    }
    out.push_str("}\n\n");
}

fn stage_mode_label(mode: StageMode) -> &'static str {
    match mode {
        StageMode::Rsync => "rsync",
        StageMode::Copy => "copy",
    }
}

fn stage_out_when_label(when: StageOutWhen) -> &'static str {
    match when {
        StageOutWhen::Always => "always",
        StageOutWhen::OnSuccess => "on_success",
        StageOutWhen::OnFailure => "on_failure",
    }
}
