//! Best-effort cluster capability profiles and plan compatibility checks.

mod compat;
mod diff;
mod io;
mod model;
mod probe;

pub(crate) use diff::{
    ClusterDriftKind, ClusterProfileDrift, diff_cluster_profiles, merge_probed_preserving_policy,
};

pub(crate) use io::{
    default_cluster_profile_path, discover_cluster_profile_path, load_cluster_profile,
    load_discovered_cluster_profile, write_cluster_profile,
};
#[cfg(test)]
pub(crate) use model::{
    CLUSTER_PROFILE_RELATIVE_PATH, ContainerPolicyProfile, RuntimeAvailability, SlurmPolicyProfile,
};
pub(crate) use model::{
    ClusterProfile, DistributedProfile, IncompleteClusterProbes, MpiInstallationProfile,
    mpi_type_compatible_with_profile,
};
pub(crate) use probe::generate_cluster_profile;

#[cfg(test)]
mod tests;
