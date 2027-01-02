//! Top-level structured batch-script assembly producing [`RenderedScript`]
//! sections (`shebang`, `header_comments`, `sbatch_directives`, `body`, `spans`).

use anyhow::{Result, bail};

use super::annotate::{Annotations, ProvenanceSpan};
use super::artifact::render_artifact_helpers;
use super::assertions::render_assertion_helpers;
use super::features::ScriptFeatures;
use super::hooks::render_hook_helpers;
use super::host_facts::render_host_facts_helpers;
use super::metrics::render_metrics_helpers;
use super::options::{RenderOptions, RenderTarget};
use super::phases::render_phase_helpers;
use super::readiness::{
    readiness_source, render_dependency_waits, render_post_launch_readiness_waits,
    render_readiness_helpers, render_readiness_wait,
};
use super::runtime_env::{
    render_allocation_helpers, render_json_and_link_helpers, render_mount_helpers,
    render_poll_sleep_helper, render_resume_metadata_writer, render_runtime_variables,
    render_service_state_arrays,
};
use super::sbatch::{
    render_burst_buffer_directives, render_sbatch_directives, render_slurm_inheritance_preamble,
};
use super::service::{RenderServiceContext, render_service};
use super::software_env::{render_apply_software_env, render_software_env_helpers};
use super::stage::{render_hf_stage_in, render_stage_helpers};
use super::supervisor::render_supervisor;
use crate::domain::service_token;
use crate::planner::{normalize_mount_destination, normalize_runtime_mounts};
use crate::runtime_plan::{RuntimePlan, service_allows_configured_scratch};

/// Structured representation of a rendered Slurm script separated into its
/// shebang, header comments, `#SBATCH` directives, executable body, and
/// provenance spans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedScript {
    shebang: String,
    header_comments: String,
    sbatch_directives: String,
    body: String,
    spans: Vec<ProvenanceSpan>,
}

impl RenderedScript {
    /// Returns the script shebang line (`#!/bin/bash\n`).
    #[must_use]
    pub fn shebang(&self) -> &str {
        &self.shebang
    }

    /// Returns the header comment block immediately after the shebang.
    #[must_use]
    pub fn header_comments(&self) -> &str {
        &self.header_comments
    }

    /// Returns the `#SBATCH` directive block emitted for batch submissions.
    #[must_use]
    pub fn sbatch_directives(&self) -> &str {
        &self.sbatch_directives
    }

    /// Returns the executable script body following the `#SBATCH` directives.
    #[must_use]
    pub fn body(&self) -> &str {
        &self.body
    }

    /// Materializes a complete script for the requested [`RenderTarget`].
    #[must_use]
    pub fn to_target_script(&self, target: RenderTarget) -> String {
        let mut out = String::with_capacity(
            self.shebang.len()
                + self.header_comments.len()
                + self.sbatch_directives.len()
                + self.body.len(),
        );
        out.push_str(&self.shebang);
        out.push_str(&self.header_comments);
        if target == RenderTarget::Sbatch {
            out.push_str(&self.sbatch_directives);
        }
        out.push_str(&self.body);
        out
    }

    /// Consumes the rendered script into the full `sbatch` script text and its
    /// provenance spans.
    #[must_use]
    pub fn into_sbatch_and_spans(self) -> (String, Vec<ProvenanceSpan>) {
        let script = self.to_target_script(RenderTarget::Sbatch);
        (script, self.spans)
    }

    #[must_use]
    pub(super) fn to_embedded_body(&self) -> String {
        let mut out = String::with_capacity(self.header_comments.len() + self.body.len());
        out.push_str(&self.header_comments);
        out.push_str(&self.body);
        out
    }
}

/// Renders the complete `sbatch` script for a runtime plan.
///
/// # Errors
///
/// Returns an error for unsafe header fields or conflicting mount destinations.
pub fn render_script(plan: &RuntimePlan) -> Result<String> {
    render_script_with_options(plan, &RenderOptions::default())
}

/// Renders the complete `sbatch` script for a runtime plan with explicit
/// runtime executable paths.
///
/// # Errors
///
/// Returns an error for unsafe header fields or conflicting mount destinations.
pub fn render_script_with_options(plan: &RuntimePlan, options: &RenderOptions) -> Result<String> {
    render_script_for_target(plan, options, RenderTarget::Sbatch)
}

/// Renders the script for a specific [`RenderTarget`].
///
/// # Errors
///
/// Returns an error for unsafe header fields or conflicting mount destinations.
pub fn render_script_for_target(
    plan: &RuntimePlan,
    options: &RenderOptions,
    target: RenderTarget,
) -> Result<String> {
    render_structured_script(plan, options).map(|rendered| rendered.to_target_script(target))
}

/// Renders the script together with the provenance spans mapping instrumented
/// line ranges back to spec fields (the `explain` data source).
///
/// Coverage is deliberately partial: only the cleanly-mapped emit sites are
/// instrumented (SBATCH directives, feature-block sections, readiness gates,
/// and dependency waits). When `options.annotate` is `false` the returned
/// script is byte-identical to [`render_script_with_options`] output while the
/// spans still describe its line numbers.
///
/// # Errors
///
/// Returns an error for unsafe header fields or conflicting mount destinations.
pub fn render_script_annotated(
    plan: &RuntimePlan,
    options: &RenderOptions,
) -> Result<(String, Vec<ProvenanceSpan>)> {
    render_structured_script(plan, options).map(RenderedScript::into_sbatch_and_spans)
}

/// Renders a runtime plan into a structured [`RenderedScript`] preserving exact
/// target byte streams and provenance spans.
///
/// # Errors
///
/// Returns an error for unsafe header fields or conflicting mount destinations.
pub fn render_structured_script(
    plan: &RuntimePlan,
    options: &RenderOptions,
) -> Result<RenderedScript> {
    validate_render_inputs(plan, options)?;
    let features = ScriptFeatures::from_plan(plan);
    let mut out = String::new();
    let mut ann = Annotations::new(options.annotate);

    out.push_str("#!/bin/bash\n");
    let shebang_end = out.len();
    out.push_str("# shellcheck shell=bash\n");
    out.push_str("# shellcheck disable=SC2016\n");
    out.push_str(&format!(
        "# Generated by hpc-compose for job {}\n",
        plan.name
    ));
    let sbatch_start = out.len();

    render_sbatch_directives(&mut out, &mut ann, plan, options.runtime_root.as_deref());
    let sbatch_end = out.len();

    render_burst_buffer_directives(&mut out, &mut ann, plan);
    out.push_str("\nset -euo pipefail\n\n");
    render_slurm_inheritance_preamble(&mut out, &mut ann, plan);

    render_runtime_variables(&mut out, plan, &features, options.runtime_root.as_deref());
    render_poll_sleep_helper(&mut out);
    render_service_state_arrays(&mut out, plan, &features);
    render_mount_helpers(&mut out);
    render_json_and_link_helpers(&mut out, &features);
    render_allocation_helpers(&mut out, plan, &features);

    if features.hooks_enabled {
        render_hook_helpers(&mut out);
    }

    render_resume_metadata_writer(&mut out);
    render_host_facts_helpers(&mut out);

    if features.artifacts_enabled {
        ann.section(
            &mut out,
            "artifact helpers",
            &["slurm.artifacts"],
            render_artifact_helpers,
        );
    }
    if features.transfer_helpers_enabled {
        let mut stage_sources = Vec::new();
        if features.scratch_enabled {
            stage_sources.push("slurm.scratch");
        }
        if !plan.slurm.stage_in.is_empty() {
            stage_sources.push("slurm.stage_in");
        }
        if !plan.slurm.stage_out.is_empty() {
            stage_sources.push("slurm.stage_out");
        }
        ann.section(&mut out, "stage/scratch helpers", &stage_sources, |out| {
            render_stage_helpers(out, plan);
        });
    }
    if features.hf_stage_enabled {
        ann.section(
            &mut out,
            "huggingface stage-in helpers",
            &["slurm.stage_in"],
            |out| render_hf_stage_in(out, plan, &options.huggingface_cli_bin),
        );
    }
    if features.metrics_enabled {
        ann.section(
            &mut out,
            "metrics helpers",
            &["slurm.metrics"],
            render_metrics_helpers,
        );
    }
    if features.software_env_enabled {
        ann.section(
            &mut out,
            "software env helpers",
            &["slurm.software_env"],
            render_software_env_helpers,
        );
    }

    if features.phases_enabled {
        ann.section(&mut out, "phase helpers", &["slurm.phases"], |out| {
            render_phase_helpers(out, plan);
        });
    }

    if features.assertions_enabled {
        render_assertion_helpers(&mut out);
    }

    render_readiness_helpers(&mut out);
    render_supervisor(&mut out, &features);

    render_startup_and_services(&mut out, &mut ann, plan, options, &features)?;
    out.push_str("monitor_services\n");

    Ok(RenderedScript {
        shebang: out[..shebang_end].to_string(),
        header_comments: out[shebang_end..sbatch_start].to_string(),
        sbatch_directives: out[sbatch_start..sbatch_end].to_string(),
        body: out[sbatch_end..].to_string(),
        spans: ann.into_spans(),
    })
}

fn validate_render_inputs(plan: &RuntimePlan, options: &RenderOptions) -> Result<()> {
    // Header values can also come from paths (project directory, runtime
    // root); a line break would end the directive and inject new header lines.
    let runtime_root = options
        .runtime_root
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned());
    for (field, value) in [
        ("job name", Some(plan.name.clone())),
        ("runtime root", runtime_root),
    ] {
        if value.is_some_and(|value| value.contains(['\n', '\r'])) {
            bail!("{field} must not contain line breaks: it is rendered into the #SBATCH header");
        }
    }
    Ok(())
}

fn render_startup_and_services(
    out: &mut String,
    ann: &mut Annotations,
    plan: &RuntimePlan,
    options: &RenderOptions,
    features: &ScriptFeatures,
) -> Result<()> {
    if !plan.slurm.software_env.is_empty() || !plan.slurm.setup.is_empty() {
        out.push_str("transition_lifecycle setup\n\n");
    }
    if !plan.slurm.software_env.is_empty() {
        ann.section(out, "global software env", &["slurm.software_env"], |out| {
            render_apply_software_env(out, &plan.slurm.software_env, "")
        });
        out.push('\n');
    }
    if !plan.slurm.setup.is_empty() {
        ann.section(out, "setup commands", &["slurm.setup"], |out| {
            for setup in &plan.slurm.setup {
                out.push_str(setup);
                out.push('\n');
            }
        });
        out.push('\n');
    }
    if features.metrics_enabled {
        out.push_str("start_metrics_sampler\n\n");
    }
    if features.stage_enabled || features.hf_stage_enabled {
        out.push_str("transition_lifecycle stage_in\n\n");
    }
    if features.stage_enabled {
        out.push_str("stage_in_paths\n\n");
    }
    if features.hf_stage_enabled {
        out.push_str("stage_in_huggingface_artifacts\n\n");
    }
    if features.stage_enabled {
        out.push_str("stage_out_eligible=1\nreadonly stage_out_eligible\n\n");
    }

    for service in &plan.ordered_services {
        match readiness_source(service) {
            Some(source) => ann.field(out, &source, |out| {
                render_readiness_wait(out, service);
            }),
            None => render_readiness_wait(out, service),
        }
        out.push('\n');
    }

    let scratch = plan
        .slurm
        .scratch
        .as_ref()
        .map(|s| normalize_mount_destination(&s.mount));
    for (service_index, service) in plan.ordered_services.iter().enumerate() {
        let dependents = features
            .dependents_by_service
            .get(&service.name)
            .cloned()
            .unwrap_or_default();
        let scratch = scratch
            .as_deref()
            .filter(|_| service_allows_configured_scratch(service));
        // A public RuntimePlan may have been constructed without the planner.
        // The normal plan already contains absolute host paths.
        let mounts = normalize_runtime_mounts(
            &service.name,
            &service.volumes,
            std::path::Path::new("."),
            None,
            features.resume_enabled,
            scratch,
        )?;
        let service_context = RenderServiceContext {
            service_index,
            dependents: &dependents,
            global_software_env: &plan.slurm.software_env,
            slurm: &plan.slurm,
            runtime: &plan.runtime,
            options,
            mounts: &mounts,
            scratch_enabled: scratch.is_some(),
            allocation_gpu_requested: features.allocation_gpu_requested,
        };
        let service_source = format!("services.{}", service.name);
        ann.section(
            out,
            &format!("service {}", service.name),
            &[service_source.as_str()],
            |out| render_service(out, service, &service_context),
        );
        out.push('\n');
    }

    out.push_str("transition_lifecycle running\n\n");
    for service in &plan.ordered_services {
        render_dependency_waits(out, ann, service);
        let fn_name = format!("launch_{}", service_token(&service.name));
        out.push_str(&format!("{fn_name}\n"));
        out.push('\n');
    }
    render_post_launch_readiness_waits(out, ann, plan);
    Ok(())
}
