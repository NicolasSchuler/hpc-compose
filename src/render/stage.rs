//! Stage-in, stage-out, and cluster-side Hugging Face (`hf://`) transfer helper
//! rendering for scratch and shared-storage workflows.

use std::borrow::Cow;
use std::path::Path;

use super::text::{bash_array_literal, job_path_word};
use crate::cache::dataset::{
    HfArtifactRef, StageTarget, render_hf_stage_command_for_target, staged_input_dir,
};
use crate::runtime_plan::RuntimePlan;
use crate::spec::{ScratchScope, StageInConfig, StageMode, StageOutWhen};

const STAGE_COMMON_HELPERS: &str = include_str!("shell/stage_common.bash");
const STAGE_IN_CURRENT_HELPER: &str = include_str!("shell/stage_in_current.bash");
const STAGE_OUT_CURRENT_HELPER: &str = include_str!("shell/stage_out_current.bash");
const STAGE_RUNTIME_TEMPLATE: &str = include_str!("shell/stage_runtime.bash");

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

    let runtime = STAGE_RUNTIME_TEMPLATE
        .replace(
            "# @stage_common_helpers@",
            STAGE_COMMON_HELPERS.trim_end_matches('\n'),
        )
        .replace(
            "# @stage_in_current_helper@",
            STAGE_IN_CURRENT_HELPER.trim_end_matches('\n'),
        )
        .replace(
            "# @stage_out_current_helper@",
            STAGE_OUT_CURRENT_HELPER.trim_end_matches('\n'),
        );
    out.push_str(&runtime);
    out.push('\n');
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
            render_hf_stage_command_for_target(
                &reference,
                StageTarget::ShellExpr(&runtime_target),
                huggingface_cli_bin,
            )
        } else {
            let cas_dir = staged_input_dir(&plan.cache_dir, reference.kind, &key);
            render_hf_stage_command_for_target(
                &reference,
                StageTarget::LiteralPath(&cas_dir.to_string_lossy()),
                huggingface_cli_bin,
            )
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
