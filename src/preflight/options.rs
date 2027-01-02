//! Preflight configuration options selecting required binaries, active
//! filesystem probes, and optional cluster-profile policy checks.

use std::time::Duration;

use super::shared_fs_probe::fs_probe_timeout_from_env;
use crate::cluster::ClusterProfile;

/// Options controlling which tools and checks preflight should require.
#[derive(Debug, Clone)]
pub(crate) struct Options {
    pub enroot_bin: String,
    pub apptainer_bin: String,
    pub singularity_bin: String,
    pub sbatch_bin: String,
    pub scancel_bin: String,
    pub srun_bin: String,
    pub scontrol_bin: String,
    pub require_submit_tools: bool,
    pub skip_prepare: bool,
    pub fs_probes: bool,
    pub fs_probe_timeout: Duration,
    pub cluster_profile: Option<ClusterProfile>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            enroot_bin: "enroot".to_string(),
            apptainer_bin: "apptainer".to_string(),
            singularity_bin: "singularity".to_string(),
            sbatch_bin: "sbatch".to_string(),
            scancel_bin: "scancel".to_string(),
            srun_bin: "srun".to_string(),
            scontrol_bin: "scontrol".to_string(),
            require_submit_tools: true,
            skip_prepare: false,
            fs_probes: false,
            fs_probe_timeout: fs_probe_timeout_from_env(),
            cluster_profile: None,
        }
    }
}
