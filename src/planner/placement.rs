//! Service node-placement resolution and intra-allocation topology checks.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{Context, Result, bail};

use super::model::{PlannedService, ServicePlacement, ServicePlacementMode};
use crate::domain::resolve_node_index_expr;
use crate::readiness_analysis::readiness_uses_implicit_localhost;
use crate::spec::{SlurmConfig, gres_gpu_count};

pub(super) fn assign_service_placements(
    slurm: &SlurmConfig,
    services: &mut BTreeMap<String, PlannedService>,
) -> Result<()> {
    let allocation_nodes = slurm.allocation_nodes();
    let mut resolved = BTreeMap::new();
    let mut marks = HashMap::new();
    let names = services.keys().cloned().collect::<Vec<_>>();

    for name in &names {
        let placement = resolve_service_placement_by_name(
            name,
            services,
            slurm,
            allocation_nodes,
            &mut resolved,
            &mut marks,
        )?;
        resolved.insert(name.clone(), placement);
    }

    for (name, placement) in resolved {
        let service = services
            .get_mut(&name)
            .expect("resolved placement belongs to existing service");
        service.placement = placement;
    }

    validate_rank_count_ranges(services)?;
    validate_service_resource_fit(slurm, services)?;
    validate_service_parallelism(services)?;
    validate_service_placement_readiness(allocation_nodes, services)?;
    validate_service_placement_overlaps(allocation_nodes, services)?;
    validate_mpi_expected_ranks(services)?;

    Ok(())
}

fn validate_service_parallelism(services: &BTreeMap<String, PlannedService>) -> Result<()> {
    for (name, service) in services {
        if service.slurm.nodes.is_none() && service.slurm.placement.is_some() {
            crate::spec::validate_parallelism(
                service.slurm.parallelism.as_ref(),
                Some(service.placement.nodes),
                service.slurm.gpus_per_node,
                &format!("service '{name}' slurm"),
            )?;
        }
    }
    Ok(())
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum PlacementMark {
    Visiting,
    Visited,
}

fn resolve_service_placement_by_name(
    name: &str,
    services: &BTreeMap<String, PlannedService>,
    slurm: &SlurmConfig,
    allocation_nodes: u32,
    resolved: &mut BTreeMap<String, ServicePlacement>,
    marks: &mut HashMap<String, PlacementMark>,
) -> Result<ServicePlacement> {
    if let Some(placement) = resolved.get(name) {
        return Ok(placement.clone());
    }
    match marks.get(name).copied() {
        Some(PlacementMark::Visiting) => {
            bail!("slurm.placement.share_with cycle detected around service '{name}'");
        }
        Some(PlacementMark::Visited) => {
            return Ok(resolved
                .get(name)
                .expect("visited placement is resolved")
                .clone());
        }
        None => {}
    }

    let service = services
        .get(name)
        .with_context(|| format!("service '{name}' does not exist"))?;
    marks.insert(name.to_string(), PlacementMark::Visiting);
    let default_distributed_service = allocation_nodes > 1 && services.len() == 1;
    let placement = match &service.slurm.placement {
        Some(spec) => {
            if let Some(target) = spec.share_with.as_deref() {
                let shared = resolve_service_placement_by_name(
                    target,
                    services,
                    slurm,
                    allocation_nodes,
                    resolved,
                    marks,
                )
                .with_context(|| {
                    format!(
                        "service '{}' slurm.placement.share_with references '{target}'",
                        service.name
                    )
                })?;
                resolve_shared_service_placement(service, slurm, &shared)?
            } else {
                resolve_explicit_service_placement(service, slurm, allocation_nodes)?
            }
        }
        None => resolve_legacy_service_placement(
            service,
            slurm,
            allocation_nodes,
            default_distributed_service,
        )?,
    };
    marks.insert(name.to_string(), PlacementMark::Visited);
    resolved.insert(name.to_string(), placement.clone());
    Ok(placement)
}

fn resolve_shared_service_placement(
    service: &PlannedService,
    slurm: &SlurmConfig,
    shared: &ServicePlacement,
) -> Result<ServicePlacement> {
    ensure_service_nodes_match(service, shared.nodes)?;
    let (ntasks, ntasks_per_node) = resolve_step_tasks(service, slurm, shared.nodes);
    Ok(ServicePlacement {
        mode: shared.mode,
        nodes: shared.nodes,
        ntasks,
        ntasks_per_node,
        pin_to_primary_node: shared.pin_to_primary_node,
        node_indices: shared.node_indices.clone(),
        exclude_indices: shared.exclude_indices.clone(),
        allow_overlap: true,
    })
}

fn resolve_explicit_service_placement(
    service: &PlannedService,
    slurm: &SlurmConfig,
    allocation_nodes: u32,
) -> Result<ServicePlacement> {
    let spec = service
        .slurm
        .placement
        .as_ref()
        .expect("explicit placement exists");
    if let Some(nodes) = service.slurm.nodes
        && nodes > allocation_nodes
    {
        bail!(
            "service '{}' requests slurm.nodes={}, but the allocation only reserves {} node(s)",
            service.name,
            nodes,
            allocation_nodes
        );
    }

    let exclude_indices = spec
        .exclude
        .as_deref()
        .map(|expr| {
            parse_node_index_expr(
                expr,
                allocation_nodes,
                &format!("service '{}' slurm.placement.exclude", service.name),
            )
        })
        .transpose()?
        .unwrap_or_default();
    let exclude_set = exclude_indices.iter().copied().collect::<BTreeSet<_>>();
    let mut node_indices = if let Some(expr) = spec.node_range.as_deref() {
        parse_node_index_expr(
            expr,
            allocation_nodes,
            &format!("service '{}' slurm.placement.node_range", service.name),
        )?
        .into_iter()
        .filter(|index| !exclude_set.contains(index))
        .collect::<Vec<_>>()
    } else if let Some(count) = spec.node_count {
        select_eligible_node_indices(
            allocation_nodes,
            &exclude_set,
            spec.start_index.unwrap_or(0),
            count,
            &service.name,
        )?
    } else if let Some(percent) = spec.node_percent {
        let eligible_count =
            allocation_nodes.saturating_sub(u32::try_from(exclude_set.len()).unwrap_or(u32::MAX));
        let count = ((u64::from(eligible_count) * u64::from(percent)).div_ceil(100)) as u32;
        select_eligible_node_indices(
            allocation_nodes,
            &exclude_set,
            spec.start_index.unwrap_or(0),
            count.max(1),
            &service.name,
        )?
    } else {
        unreachable!("share_with handled before explicit selector resolution");
    };
    node_indices.sort_unstable();
    node_indices.dedup();
    if node_indices.is_empty() {
        bail!(
            "service '{}' slurm.placement resolves to an empty node set",
            service.name
        );
    }

    let nodes = u32::try_from(node_indices.len()).context("node count overflow")?;
    ensure_service_nodes_match(service, nodes)?;
    let full_allocation = nodes == allocation_nodes
        && exclude_indices.is_empty()
        && node_indices.iter().copied().eq(0..allocation_nodes);
    let mode = if full_allocation {
        ServicePlacementMode::Distributed
    } else if node_indices == [0] {
        ServicePlacementMode::PrimaryNode
    } else {
        ServicePlacementMode::Partitioned
    };
    let (ntasks, ntasks_per_node) = resolve_step_tasks(service, slurm, nodes);

    Ok(ServicePlacement {
        mode,
        nodes,
        ntasks,
        ntasks_per_node,
        pin_to_primary_node: node_indices == [0],
        node_indices: (!full_allocation).then_some(node_indices),
        exclude_indices,
        allow_overlap: spec.allow_overlap,
    })
}

fn resolve_legacy_service_placement(
    service: &PlannedService,
    slurm: &SlurmConfig,
    allocation_nodes: u32,
    default_distributed_service: bool,
) -> Result<ServicePlacement> {
    if let Some(nodes) = service.slurm.nodes
        && nodes > allocation_nodes
    {
        bail!(
            "service '{}' requests slurm.nodes={}, but the allocation only reserves {} node(s)",
            service.name,
            nodes,
            allocation_nodes
        );
    }

    let distributed = if allocation_nodes == 1 {
        if let Some(nodes) = service.slurm.nodes
            && nodes != 1
        {
            bail!(
                "service '{}' requests slurm.nodes={}, but single-node allocations only support slurm.nodes=1",
                service.name,
                nodes
            );
        }
        false
    } else {
        match service.slurm.nodes {
            Some(1) => false,
            Some(nodes) if nodes == allocation_nodes => true,
            Some(nodes) => {
                bail!(
                    "service '{}' requests partial slurm.nodes={} without slurm.placement; use slurm.placement.node_count to choose allocation nodes explicitly",
                    service.name,
                    nodes,
                );
            }
            None => default_distributed_service,
        }
    };

    let (nodes, mode, pin_to_primary_node, node_indices, allow_overlap) = if distributed {
        (
            allocation_nodes,
            ServicePlacementMode::Distributed,
            false,
            None,
            false,
        )
    } else {
        (
            1,
            ServicePlacementMode::PrimaryNode,
            allocation_nodes > 1,
            None,
            true,
        )
    };
    let (ntasks, ntasks_per_node) = resolve_step_tasks(service, slurm, nodes);

    Ok(ServicePlacement {
        mode,
        nodes,
        ntasks,
        ntasks_per_node,
        pin_to_primary_node,
        node_indices,
        exclude_indices: Vec::new(),
        allow_overlap,
    })
}

fn resolve_step_tasks(
    service: &PlannedService,
    slurm: &SlurmConfig,
    nodes: u32,
) -> (Option<u32>, Option<u32>) {
    let mut ntasks = service.slurm.ntasks.or(slurm.ntasks);
    let mut ntasks_per_node = service.slurm.ntasks_per_node.or_else(|| {
        if service.slurm.ntasks.is_some() {
            None
        } else {
            slurm.ntasks_per_node
        }
    });

    if ntasks.is_none() && ntasks_per_node.is_none() {
        if nodes > 1 {
            ntasks_per_node = Some(1);
        } else {
            ntasks = Some(1);
        }
    }

    (ntasks, ntasks_per_node)
}

fn validate_service_resource_fit(
    slurm: &SlurmConfig,
    services: &BTreeMap<String, PlannedService>,
) -> Result<()> {
    let allocation_nodes = slurm.allocation_nodes();
    let allocation_tasks = slurm.ntasks.or_else(|| {
        slurm
            .ntasks_per_node
            .and_then(|tasks| tasks.checked_mul(allocation_nodes))
    });
    let allocation_gpus = total_gpu_count(slurm.gpus, slurm.gres.as_deref(), allocation_nodes);

    for service in services.values() {
        if let Some(capacity) = allocation_tasks {
            let requested = resolved_rank_count(&service.placement)?;
            if requested > capacity {
                bail!(
                    "service '{}' resolves to {} task(s), but the allocation requests only {} task(s)",
                    service.name,
                    requested,
                    capacity
                );
            }
        }

        let service_gpus = total_gpu_count(
            service.slurm.gpus,
            service.slurm.gres.as_deref(),
            service.placement.nodes,
        );
        validate_step_limit(service_gpus, allocation_gpus, &service.name, "GPUs")?;
        validate_step_limit(
            service.slurm.gpus_per_node,
            slurm.gpus_per_node,
            &service.name,
            "GPUs per node",
        )?;
        validate_step_limit(
            service.slurm.gpus_per_task,
            slurm.gpus_per_task,
            &service.name,
            "GPUs per task",
        )?;
        validate_step_limit(
            service.slurm.cpus_per_task,
            slurm.cpus_per_task,
            &service.name,
            "CPUs per task",
        )?;
        validate_step_limit(
            service.slurm.cpus_per_gpu,
            slurm.cpus_per_gpu,
            &service.name,
            "CPUs per GPU",
        )?;
    }

    Ok(())
}

fn validate_rank_count_ranges(services: &BTreeMap<String, PlannedService>) -> Result<()> {
    for service in services.values() {
        resolved_rank_count(&service.placement).with_context(|| {
            format!("service '{}' has invalid Slurm task geometry", service.name)
        })?;
    }
    Ok(())
}

fn total_gpu_count(gpus: Option<u32>, gres: Option<&str>, nodes: u32) -> Option<u32> {
    gpus.or_else(|| {
        gres.and_then(gres_gpu_count)
            .and_then(|gpus_per_node| gpus_per_node.checked_mul(nodes))
    })
}

fn validate_step_limit(
    requested: Option<u32>,
    allocated: Option<u32>,
    service_name: &str,
    resource: &str,
) -> Result<()> {
    if let (Some(requested), Some(allocated)) = (requested, allocated)
        && requested > allocated
    {
        bail!(
            "service '{service_name}' requests {requested} {resource}, but the allocation requests only {allocated}"
        );
    }
    Ok(())
}

fn validate_mpi_expected_ranks(services: &BTreeMap<String, PlannedService>) -> Result<()> {
    for service in services.values() {
        let Some(mpi) = &service.slurm.mpi else {
            continue;
        };
        let Some(expected) = mpi.expected_ranks else {
            continue;
        };
        let resolved = resolved_rank_count(&service.placement)?;
        if resolved != expected {
            bail!(
                "service '{}' sets slurm.mpi.expected_ranks={}, but resolved Slurm task geometry launches {} rank(s)",
                service.name,
                expected,
                resolved
            );
        }
    }
    Ok(())
}

pub(super) fn resolved_rank_count(placement: &ServicePlacement) -> Result<u32> {
    if let Some(ntasks) = placement.ntasks {
        return Ok(ntasks);
    }
    if let Some(per_node) = placement.ntasks_per_node {
        let Some(total) = per_node.checked_mul(placement.nodes) else {
            bail!(
                "resolved rank count exceeds the supported u32 range: nodes({}) * ntasks_per_node({per_node})",
                placement.nodes
            );
        };
        return Ok(total);
    }
    Ok(1)
}

fn ensure_service_nodes_match(service: &PlannedService, resolved_nodes: u32) -> Result<()> {
    if let Some(nodes) = service.slurm.nodes
        && nodes != resolved_nodes
    {
        bail!(
            "service '{}' sets slurm.nodes={} but slurm.placement resolves to {} node(s)",
            service.name,
            nodes,
            resolved_nodes
        );
    }
    Ok(())
}

pub(super) fn parse_node_index_expr(
    expr: &str,
    allocation_nodes: u32,
    label: &str,
) -> Result<Vec<u32>> {
    resolve_node_index_expr(expr, allocation_nodes, label)
}

fn select_eligible_node_indices(
    allocation_nodes: u32,
    exclude_set: &BTreeSet<u32>,
    start_index: u32,
    count: u32,
    service_name: &str,
) -> Result<Vec<u32>> {
    if start_index >= allocation_nodes {
        bail!(
            "service '{service_name}' slurm.placement.start_index={} is outside the {} node allocation",
            start_index,
            allocation_nodes
        );
    }
    let nodes = (start_index..allocation_nodes)
        .filter(|index| !exclude_set.contains(index))
        .take(count as usize)
        .collect::<Vec<_>>();
    if nodes.len() != count as usize {
        bail!(
            "service '{service_name}' slurm.placement requests {} node(s), but only {} eligible node(s) are available from start_index {}",
            count,
            nodes.len(),
            start_index
        );
    }
    Ok(nodes)
}

fn validate_service_placement_readiness(
    allocation_nodes: u32,
    services: &BTreeMap<String, PlannedService>,
) -> Result<()> {
    for service in services.values() {
        if !readiness_uses_implicit_localhost(service.readiness.as_ref()) {
            continue;
        }
        if service_allocation_indices(&service.placement, allocation_nodes) == BTreeSet::from([0]) {
            continue;
        }
        bail!(
            "service '{}' uses readiness that relies on localhost semantics, but its placement is not confined to the allocation primary node; use sleep/log readiness or explicit non-local hosts",
            service.name
        );
    }
    Ok(())
}

fn validate_service_placement_overlaps(
    allocation_nodes: u32,
    services: &BTreeMap<String, PlannedService>,
) -> Result<()> {
    let names = services.keys().collect::<Vec<_>>();
    for (left_pos, left_name) in names.iter().enumerate() {
        let left = &services[*left_name];
        let left_indices = service_allocation_indices(&left.placement, allocation_nodes);
        for right_name in names.iter().skip(left_pos + 1) {
            let right = &services[*right_name];
            if left.placement.allow_overlap || right.placement.allow_overlap {
                continue;
            }
            let right_indices = service_allocation_indices(&right.placement, allocation_nodes);
            let overlap = left_indices
                .intersection(&right_indices)
                .copied()
                .collect::<Vec<_>>();
            if !overlap.is_empty() {
                bail!(
                    "services '{}' and '{}' overlap on allocation node index/indices {}; set slurm.placement.allow_overlap=true or use share_with for intentional co-location",
                    left.name,
                    right.name,
                    overlap
                        .iter()
                        .map(u32::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                );
            }
        }
    }
    Ok(())
}

fn service_allocation_indices(
    placement: &ServicePlacement,
    allocation_nodes: u32,
) -> BTreeSet<u32> {
    if let Some(indices) = &placement.node_indices {
        return indices.iter().copied().collect();
    }
    match placement.mode {
        ServicePlacementMode::PrimaryNode => BTreeSet::from([0]),
        ServicePlacementMode::Partitioned => BTreeSet::new(),
        ServicePlacementMode::Distributed => (0..allocation_nodes).collect(),
    }
}
