//! Shared fixtures and sharded unit tests for SVG figure rendering.

mod comparison;
mod level_panels;
mod single_run;

use super::super::series::SingleRunReportModel;
use super::super::test_fixtures::{FixtureRun, write_tracked_job};

/// The two-GPU fixture run as a report model.
pub(super) fn fixture_model(job_id: &str, with_outage: bool) -> SingleRunReportModel {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut run = FixtureRun::new(job_id);
    run.gpus = 2;
    run.with_outage = with_outage;
    write_tracked_job(tmp.path(), &run);
    super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some(job_id),
        "bundle",
        false,
    )
    .expect("load fixture single run model")
}
