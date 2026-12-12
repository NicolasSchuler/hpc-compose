//! Service ordering, filtering, failure triage and selection across refreshes.

use super::preferences::ServiceSort;
use crate::job::observations::{PsServiceRow, PsSnapshot};
use anyhow::{Context, Result};

/// Filters services by name and applies the requested ordering. Selection and
/// rendering both go through this so `selected_index` always lines up with what
/// is shown.
pub(super) fn effective_services<'a>(
    services: &'a [PsServiceRow],
    filter: Option<&str>,
    sort: ServiceSort,
) -> Vec<&'a PsServiceRow> {
    let mut effective = filtered_services(services, filter);
    if sort == ServiceSort::Triage {
        // Stable sort keeps spec order within each triage rank.
        effective.sort_by_key(|service| service_triage_rank(service));
    }
    effective
}

pub(super) fn selected_effective_service<'a>(
    services: &'a [PsServiceRow],
    filter: Option<&str>,
    sort: ServiceSort,
    selected_index: usize,
) -> Option<&'a PsServiceRow> {
    effective_services(services, filter, sort)
        .get(selected_index)
        .copied()
}

pub(super) fn preserve_selected_index(
    services: &[PsServiceRow],
    filter: Option<&str>,
    sort: ServiceSort,
    selected_service: Option<&str>,
    fallback_index: usize,
) -> usize {
    let effective = effective_services(services, filter, sort);
    preserve_selected_index_raw(&effective, selected_service, fallback_index)
}

fn preserve_selected_index_raw(
    services: &[&PsServiceRow],
    selected_service: Option<&str>,
    fallback_index: usize,
) -> usize {
    if let Some(name) = selected_service
        && let Some(index) = services.iter().position(|row| row.service_name == name)
    {
        return index;
    }
    clamp_selected_index_raw(services, fallback_index)
}

/// Triage rank: failures first, then services whose configured readiness probe
/// is failing, then everything else. Services without a probe are neutral.
pub(super) fn service_triage_rank(service: &PsServiceRow) -> u8 {
    if service_matches_failure(service) {
        0
    } else if service.healthy == Some(false)
        && service.readiness_configured != Some(false)
        && !service_has_ended(service)
    {
        1
    } else {
        2
    }
}

pub(super) fn service_matches_failure(service: &PsServiceRow) -> bool {
    service.is_failed()
}

pub(super) fn first_failed_service_name(services: &[PsServiceRow]) -> Option<&str> {
    PsServiceRow::first_failed(services).map(|service| service.service_name.as_str())
}

pub(super) fn initial_selected_index(
    snapshot: &PsSnapshot,
    initial_service: Option<&str>,
) -> Result<usize> {
    match initial_service {
        Some(service_name) => snapshot
            .services
            .iter()
            .position(|service| service.service_name == service_name)
            .with_context(|| {
                let candidates = snapshot
                    .services
                    .iter()
                    .map(|service| service.service_name.as_str())
                    .collect::<Vec<_>>();
                crate::suggest::unknown_name_in(
                    "service",
                    service_name,
                    &format!("tracked job {}", snapshot.record.job_id),
                    &candidates,
                )
            }),
        // Without `--service`, open on the service that most needs a look: the
        // first failing one, then the first with a failing readiness probe,
        // so its log is what the logs pane shows first.
        None => Ok(snapshot
            .services
            .iter()
            .enumerate()
            .min_by_key(|(index, service)| (service_triage_rank(service), *index))
            .map_or(0, |(index, _)| index)),
    }
}

fn clamp_selected_index_raw(services: &[&PsServiceRow], selected_index: usize) -> usize {
    if services.is_empty() {
        0
    } else {
        selected_index.min(services.len() - 1)
    }
}

pub(super) fn filtered_services<'a>(
    services: &'a [PsServiceRow],
    filter: Option<&str>,
) -> Vec<&'a PsServiceRow> {
    match filter {
        Some(pattern) if !pattern.is_empty() => services
            .iter()
            .filter(|s| s.service_name.contains(pattern))
            .collect(),
        _ => services.iter().collect(),
    }
}

/// Whether the service ended cleanly or was stopped by teardown, so its
/// readiness probe no longer runs. A failed service is a failure instead.
pub(super) fn service_has_ended(service: &PsServiceRow) -> bool {
    use crate::job::observations::ServiceStatus;
    matches!(
        service.parsed_status(),
        Some(ServiceStatus::Exited | ServiceStatus::Stopped)
    )
}
