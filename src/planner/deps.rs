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
        ordered: &mut Vec<String>,
    ) -> Result<()> {
        if let Some(Mark::Permanent) = marks.get(name) {
            return Ok(());
        }
        if let Some(Mark::Temporary) = marks.get(name) {
            bail!("dependency cycle detected around service '{name}'");
        }
        let Some(service) = services.get(name) else {
            bail!("service '{name}' references an unknown dependency");
        };
        marks.insert(name.to_string(), Mark::Temporary);
        for dep in &service.depends_on {
            if !services.contains_key(&dep.name) {
                bail!(
                    "service '{name}' depends on undefined service '{}'",
                    dep.name
                );
            }
            visit(&dep.name, services, marks, ordered)?;
        }
        marks.insert(name.to_string(), Mark::Permanent);
        ordered.push(name.to_string());
        Ok(())
    }

    let mut marks = HashMap::new();
    let mut ordered = Vec::with_capacity(services.len());
    for name in services.keys() {
        visit(name, services, &mut marks, &mut ordered)?;
    }
    Ok(ordered)
}

pub(super) fn validate_dependency_conditions(
    services: &BTreeMap<String, PlannedService>,
) -> Result<()> {
    for (service_name, service) in services {
        for dep in &service.depends_on {
            let Some(dependency) = services.get(&dep.name) else {
                bail!(
                    "service '{service_name}' depends on undefined service '{}'",
                    dep.name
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
                    "service '{service_name}' depends on '{}', but '{}' uses x-slurm.failure_policy.mode=ignore and cannot be depended on",
                    dep.name,
                    dep.name
                );
            }
        }
    }
    Ok(())
}
