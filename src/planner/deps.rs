//! Topological dependency ordering and failure-mode compatibility checks.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Result, bail};

use super::model::PlannedService;
use crate::spec::{DependencyCondition, ServiceFailureMode};

pub(super) fn topo_sort(services: &BTreeMap<String, PlannedService>) -> Result<Vec<String>> {
    #[derive(Copy, Clone, Eq, PartialEq)]
    enum Mark {
        Temporary,
        Permanent,
    }

    fn visit(
        name: &str,
        services: &BTreeMap<String, PlannedService>,
        marks: &mut HashMap<String, Mark>,
        path: &mut Vec<String>,
        ordered: &mut Vec<String>,
    ) -> Result<()> {
        if let Some(Mark::Permanent) = marks.get(name) {
            return Ok(());
        }
        if let Some(Mark::Temporary) = marks.get(name) {
            // `path` holds the services currently being visited; the cycle
            // starts where `name` first appears.
            let start = path.iter().position(|entry| entry == name).unwrap_or(0);
            let mut cycle = path[start..].to_vec();
            cycle.push(name.to_string());
            bail!(
                "dependency cycle detected around service '{name}': {}",
                cycle.join(" -> ")
            );
        }
        let Some(service) = services.get(name) else {
            bail!("service '{name}' references an unknown dependency");
        };
        marks.insert(name.to_string(), Mark::Temporary);
        path.push(name.to_string());
        for dep in &service.depends_on {
            if !services.contains_key(&dep.name) {
                bail!(
                    "{}",
                    undefined_dependency_message(name, &dep.name, services)
                );
            }
            visit(&dep.name, services, marks, path, ordered)?;
        }
        path.pop();
        marks.insert(name.to_string(), Mark::Permanent);
        ordered.push(name.to_string());
        Ok(())
    }

    let mut marks = HashMap::new();
    let mut path = Vec::new();
    let mut ordered = Vec::with_capacity(services.len());
    for name in services.keys() {
        visit(name, services, &mut marks, &mut path, &mut ordered)?;
    }
    Ok(ordered)
}

/// `service 'api' depends on undefined service 'dbb'; did you mean 'db'? ...`
fn undefined_dependency_message(
    service: &str,
    dependency: &str,
    services: &BTreeMap<String, PlannedService>,
) -> String {
    let candidates = services
        .keys()
        .map(String::as_str)
        .filter(|candidate| *candidate != service)
        .collect::<Vec<_>>();
    format!(
        "service '{service}' depends on undefined service '{dependency}'{}",
        crate::suggest::suggestion_suffix(dependency, &candidates)
    )
}

pub(super) fn validate_dependency_conditions(
    services: &BTreeMap<String, PlannedService>,
) -> Result<()> {
    for (service_name, service) in services {
        for dep in &service.depends_on {
            let Some(dependency) = services.get(&dep.name) else {
                bail!(
                    "{}",
                    undefined_dependency_message(service_name, &dep.name, services)
                );
            };
            if dep.condition == DependencyCondition::ServiceHealthy
                && dependency.readiness.is_none()
            {
                bail!(
                    "service '{service_name}' depends on '{}' with condition 'service_healthy', but '{}' does not define readiness",
                    dep.name,
                    dep.name
                );
            }
            if dependency.failure_policy.mode == ServiceFailureMode::Ignore {
                bail!(
                    "service '{service_name}' depends on '{}', but '{}' uses slurm.failure_policy.mode=ignore and cannot be depended on",
                    dep.name,
                    dep.name
                );
            }
        }
    }
    Ok(())
}
