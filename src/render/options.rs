//! Render configuration options and execution targets (`Sbatch` vs.
//! `ActiveAllocation`) controlling batch-script generation.

use std::path::PathBuf;

use crate::cluster::ClusterProfile;

/// Runtime executable paths to bake into rendered batch scripts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderOptions {
    /// Apptainer executable used by Apptainer-backed service steps.
    pub apptainer_bin: String,
    /// Singularity executable used by Singularity-backed service steps.
    pub singularity_bin: String,
    /// `huggingface-cli` used by `hf://` stage-in steps, executed cluster-side
    /// inside the Slurm allocation. Never invoked on the laptop.
    pub huggingface_cli_bin: String,
    /// Optional cluster profile used only for render-time distributed env wiring.
    pub cluster_profile: Option<ClusterProfile>,
    /// Resolved absolute *parent* of the per-job runtime root (the directory that
    /// will contain `<job_id>/`). When set, the rendered `JOB_ROOT` becomes a
    /// literal absolute path, so the running job no longer depends on
    /// `$SLURM_SUBMIT_DIR` being set and shared-visible. When `None` (e.g.
    /// dry-run previews via `inspect`/`render`), `JOB_ROOT` keeps the
    /// portable `${SLURM_SUBMIT_DIR:-$PWD}/.hpc-compose` form.
    pub runtime_root: Option<PathBuf>,
    /// Interleave provenance comments (`# <- slurm.mem` field markers and
    /// `# --- section (field) ---` banners) mapping rendered lines back to the
    /// spec fields that produced them. Preview-only: submission paths must
    /// keep this `false`, and with `false` the rendered script is
    /// byte-identical to an unannotated render.
    pub annotate: bool,
}

impl Default for RenderOptions {
    fn default() -> Self {
        Self {
            apptainer_bin: "apptainer".to_string(),
            singularity_bin: "singularity".to_string(),
            huggingface_cli_bin: "huggingface-cli".to_string(),
            cluster_profile: None,
            runtime_root: None,
            annotate: false,
        }
    }
}

/// Execution target for rendering a prepared runtime plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderTarget {
    /// Batch submission script containing `#SBATCH` directives for `sbatch`.
    Sbatch,
    /// Executable script for an already-active Slurm allocation (retains
    /// the shebang and body, omits `#SBATCH` directives).
    ActiveAllocation,
}
