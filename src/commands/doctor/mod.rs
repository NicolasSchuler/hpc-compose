//! `hpc-compose doctor` environment diagnostics and specialized probes.
//!
//! Organized as a strict acyclic submodule DAG:
//! - Layer 0 (leaves): `checks`, `cluster_report`, `phases`
//! - Layer 1 (uses `checks` helpers): `readiness`, `smoke`

mod checks;
mod cluster_report;
mod phases;
mod readiness;
mod smoke;

pub(crate) use self::checks::{DoctorOptions, DoctorTarget, doctor};
pub(crate) use self::cluster_report::{ClusterReportOptions, doctor_cluster_report_with_options};
pub(crate) use self::phases::{PhasesDoctorOptions, doctor_phases};
pub(crate) use self::readiness::{ReadinessDoctorOptions, doctor_readiness};
pub(crate) use self::smoke::{
    FabricSmokeOptions, MpiSmokeOptions, doctor_fabric_smoke, doctor_mpi_smoke,
};
