//! Concrete submission-pipeline stages shared across `up`, `test`, `dev`,
//! `alloc`, `run`, and `notebook`: preflight checks, artifact preparation,
//! script rendering/persistence, and submit provenance attachment.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::repository::{JobProvenance, sha256_bytes};
use hpc_compose::prepare::{PrepareSummary, prepare_runtime_plan_with_reporter};
use hpc_compose::render::{
    LocalRenderOptions, RenderOptions, RenderTarget, render_local_script_with_options,
    render_script_for_target,
};
use hpc_compose::runtime_plan::RuntimePlan;

use super::common::{
    PrepareFlags, attach_resolved_artifact_provenance, collect_submit_provenance,
    collect_submit_provenance_with_progress, ensure_not_interrupted,
};
use crate::cluster::ClusterProfile;
use crate::commands::load;
use crate::output;
use crate::progress::{PrepareProgress, ProgressReporter, StepIndex};

/// Parameters for the shared preflight stage.
pub(super) struct PreflightStageOptions<'a> {
    pub require_slurm: bool,
    pub skip_prepare: bool,
    pub run_host_checks: bool,
    pub check_sbatch: bool,
    pub sbatch_bin_override: Option<&'a str>,
    pub cluster_profile: Option<&'a ClusterProfile>,
    pub text_output: bool,
    pub quiet: bool,
    pub progress: ProgressReporter,
    pub failure_action: &'a str,
    pub check_interrupt: bool,
}

/// Runs either full host + static preflight checks (failing fast on blockers)
/// or static-only advisory notices when host preflight is skipped.
pub(super) fn run_preflight_stage(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    options: PreflightStageOptions<'_>,
) -> Result<()> {
    if options.run_host_checks {
        let mut preflight_opts = load::preflight_options(
            context,
            options.require_slurm,
            options.skip_prepare,
            false,
            options.cluster_profile.cloned(),
        );
        if let Some(sbatch_bin) = options.sbatch_bin_override {
            preflight_opts.sbatch_bin = sbatch_bin.to_string();
        }
        let report = options.progress.run_checked_result(
            "Running preflight checks",
            || {
                let report = if options.check_sbatch == preflight_opts.require_submit_tools {
                    load::run_preflight_checks(runtime_plan, &preflight_opts)
                } else {
                    load::run_preflight_with_static(
                        runtime_plan,
                        &preflight_opts,
                        options.check_sbatch,
                    )
                };
                Ok::<_, anyhow::Error>(report)
            },
            |report| report.has_errors(),
        )?;
        if options.text_output && (!options.quiet || report.has_errors()) {
            output::print_report("Preflight", &report, false);
        } else {
            output::diagnostics::emit_report_notices(&report, !options.quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(format!(
                    "preflight failed; fix the reported errors {}",
                    options.failure_action
                )),
            ));
        }
        if options.check_interrupt {
            ensure_not_interrupted("preflight")?;
        }
    } else {
        output::diagnostics::emit_report_notices(
            &load::run_static_preflight(
                runtime_plan,
                options.cluster_profile,
                options.check_sbatch,
            ),
            !options.quiet,
        );
    }
    Ok(())
}

/// Parameters for the shared image/artifact preparation stage.
pub(super) struct PrepareStageOptions {
    pub flags: PrepareFlags,
    pub enabled: bool,
    pub text_output: bool,
    pub quiet: bool,
    pub step: Option<StepIndex>,
    pub check_interrupt: bool,
}

/// Runs runtime artifact preparation when enabled, returning the prepare
/// summary for provenance attachment.
pub(super) fn run_prepare_stage(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    options: PrepareStageOptions,
) -> Result<Option<PrepareSummary>> {
    if !options.enabled || options.flags.skip_prepare {
        return Ok(None);
    }
    let prepare_opts = load::prepare_options(
        context,
        options.flags.keep_failed_prep,
        options.flags.force_rebuild,
        options.flags.verbose,
    );
    let prepare_progress = PrepareProgress::new_with_step(
        runtime_plan,
        !options.quiet && options.text_output,
        options.step,
        prepare_opts.effective_verbose(),
    );
    let summary = prepare_progress.run("Preparing runtime artifacts", || {
        prepare_runtime_plan_with_reporter(runtime_plan, &prepare_opts, &prepare_progress)
    })?;
    drop(prepare_progress);
    if !options.quiet && options.text_output {
        output::print_prepare_summary(&summary);
    }
    if options.check_interrupt {
        ensure_not_interrupted("prepare")?;
    }
    Ok(Some(summary))
}

/// Builds the [`LocalRenderOptions`] used for local host launcher scripts.
pub(super) fn local_render_options(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    dev_reload: bool,
) -> LocalRenderOptions {
    LocalRenderOptions {
        dev_reload,
        apptainer_bin: context.binaries.apptainer.value.clone(),
        singularity_bin: context.binaries.singularity.value.clone(),
        huggingface_cli_bin: context.huggingface_cli_bin.clone(),
        runtime_root: Some(crate::tracked_paths::resolve_runtime_root(
            &context.cwd,
            runtime_plan.slurm.runtime_root.as_deref(),
        )),
    }
}

/// Rendering backend selected for [`render_submission_script`].
pub(super) enum ScriptRenderMode<'a> {
    Slurm {
        target: RenderTarget,
        cluster_profile: Option<&'a ClusterProfile>,
    },
    Local {
        job_id: &'a str,
        dev_reload: bool,
    },
}

/// Parameters for rendering and persisting a batch or local launcher script.
pub(super) struct RenderScriptStageOptions<'a> {
    pub mode: ScriptRenderMode<'a>,
    pub script_path: PathBuf,
    pub step_label: &'a str,
    pub progress: ProgressReporter,
}

/// Output of [`render_submission_script`]: the persisted script path, raw
/// bytes, SHA-256 digest, and rendered line count.
pub(super) struct RenderedSubmissionScript {
    pub script_path: PathBuf,
    pub script_bytes: Vec<u8>,
    pub script_sha256: String,
    pub line_count: usize,
}

/// Renders either a Slurm or local launcher script, computes its SHA-256
/// digest and line count, and writes it atomically (`0600`) to `script_path`.
pub(super) fn render_submission_script(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    options: RenderScriptStageOptions<'_>,
) -> Result<RenderedSubmissionScript> {
    let RenderScriptStageOptions {
        mode,
        script_path,
        step_label,
        progress,
    } = options;
    let script = progress.run_result(step_label, || match mode {
        ScriptRenderMode::Local { job_id, dev_reload } => render_local_script_with_options(
            runtime_plan,
            job_id,
            &context.binaries.enroot.value,
            &local_render_options(context, runtime_plan, dev_reload),
        ),
        ScriptRenderMode::Slurm {
            target,
            cluster_profile,
        } => render_script_for_target(
            runtime_plan,
            &RenderOptions {
                apptainer_bin: context.binaries.apptainer.value.clone(),
                singularity_bin: context.binaries.singularity.value.clone(),
                huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                cluster_profile: cluster_profile.cloned(),
                runtime_root: Some(crate::tracked_paths::resolve_runtime_root(
                    &context.cwd,
                    runtime_plan.slurm.runtime_root.as_deref(),
                )),
                annotate: false,
            },
            target,
        ),
    })?;
    let line_count = script.lines().count();
    let script_bytes = script.into_bytes();
    let script_sha256 = sha256_bytes(&script_bytes);
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;
    Ok(RenderedSubmissionScript {
        script_path,
        script_bytes,
        script_sha256,
        line_count,
    })
}

/// Collects submit-time provenance (optionally showing a progress spinner for
/// source snapshotting) and attaches resolved container/staged-input digests
/// and verification receipts uniformly across every launch entrypoint.
pub(super) fn collect_and_attach_submit_provenance(
    progress: Option<ProgressReporter>,
    cwd: &Path,
    runtime_plan: &RuntimePlan,
    script_path: &Path,
    prepare_summary: Option<&PrepareSummary>,
) -> Option<JobProvenance> {
    let mut provenance = match progress {
        Some(reporter) => {
            collect_submit_provenance_with_progress(reporter, cwd, runtime_plan, script_path)
        }
        None => collect_submit_provenance(cwd, runtime_plan, script_path),
    };
    if let Some(prov) = provenance.as_mut() {
        attach_resolved_artifact_provenance(prov, runtime_plan, prepare_summary);
    }
    provenance
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn pipeline_stages_render_scripts_attach_provenance_and_honor_skip_and_interrupts() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("pipeline-stage-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let local_img = root.join("app.sqsh");
        fs::write(&local_img, b"sqsh-content").expect("local img");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "version: \"2\"\nname: pipe-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                root.join("cache").display(),
                local_img.display()
            ),
        )
        .expect("compose");

        let context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: root.to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..Default::default()
        })
        .expect("resolve");
        let plan = load::load_runtime_plan_from_path(&compose).expect("plan");

        // Static-only preflight and skipped prepare succeed cleanly.
        run_preflight_stage(
            &context,
            &plan,
            PreflightStageOptions {
                require_slurm: true,
                skip_prepare: true,
                run_host_checks: false,
                check_sbatch: true,
                sbatch_bin_override: None,
                cluster_profile: None,
                text_output: false,
                quiet: true,
                progress: ProgressReporter::new(false),
                failure_action: "before submitting",
                check_interrupt: true,
            },
        )
        .expect("static preflight");

        assert!(
            run_prepare_stage(
                &context,
                &plan,
                PrepareStageOptions {
                    flags: PrepareFlags {
                        skip_prepare: true,
                        ..Default::default()
                    },
                    enabled: true,
                    text_output: false,
                    quiet: true,
                    step: None,
                    check_interrupt: true,
                },
            )
            .expect("skip prepare")
            .is_none()
        );

        // Render Slurm script and verify file persistence, line count, and digest.
        let sbatch_path = root.join("job.sbatch");
        let slurm_rendered = render_submission_script(
            &context,
            &plan,
            RenderScriptStageOptions {
                mode: ScriptRenderMode::Slurm {
                    target: RenderTarget::Sbatch,
                    cluster_profile: None,
                },
                script_path: sbatch_path.clone(),
                step_label: "Rendering submission script",
                progress: ProgressReporter::new(false),
            },
        )
        .expect("render slurm");
        assert_eq!(slurm_rendered.script_path, sbatch_path);
        assert!(slurm_rendered.line_count > 5);
        assert_eq!(
            slurm_rendered.script_sha256,
            sha256_bytes(&fs::read(&sbatch_path).expect("read sbatch"))
        );

        // Render Local script and verify provenance attaches local artifact digest.
        let local_path = root.join("job.local.sh");
        let local_rendered = render_submission_script(
            &context,
            &plan,
            RenderScriptStageOptions {
                mode: ScriptRenderMode::Local {
                    job_id: "local-test-1",
                    dev_reload: false,
                },
                script_path: local_path.clone(),
                step_label: "Rendering local launcher script",
                progress: ProgressReporter::new(false),
            },
        )
        .expect("render local");
        assert!(local_path.is_file());
        assert!(local_rendered.line_count > 5);

        let prov = collect_and_attach_submit_provenance(None, root, &plan, &local_path, None)
            .expect("provenance");
        assert!(
            prov.image_digests
                .get("app")
                .and_then(|d| d.artifact_sha256.as_ref())
                .is_some(),
            "resolved local image digest must be attached uniformly"
        );
    }
}
