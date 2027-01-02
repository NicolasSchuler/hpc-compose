//! Plan summary, verbose service breakdown, allocation summary, and readiness
//! description formatters for `hpc-compose plan` / `inspect`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use crate::cache::observation::{
    ReuseExpectation, base_image_presence, rebuild_reason as cache_rebuild_reason,
};
use crate::cluster::ClusterProfile;
use crate::planner::{ExecutionSpec, ImageSource, Plan, ServicePlacementMode};
use crate::render::{
    display_srun_command_for_backend, distributed_environment_names_for_service, execution_argv,
    parallelism_environment_names_for_service,
};
use crate::runtime_plan::{RuntimePlan, RuntimeService, base_image_path_for_backend};
use crate::spec::{
    ReadinessSpec, ServiceDependency, SpecDuration, gres_requests_gpu, parse_slurm_time_limit,
};
use crate::term::StyleContext;

use super::super::cache::source_image_display;
use super::super::layout::{write_kv_block, write_section};
use super::super::table::{Cell, Column, Shrink, Table};
use super::PlanInspection;

pub(crate) fn print_plan_inspect_verbose_with_profile(
    plan: &Plan,
    inspection: &PlanInspection,
    cluster_profile: Option<&ClusterProfile>,
) -> io::Result<()> {
    write_plan_inspect_verbose(
        &mut io::stdout(),
        &StyleContext::stdout(),
        plan,
        inspection,
        cluster_profile,
    )
}

pub(crate) fn print_plan_inspect(inspection: &PlanInspection) -> io::Result<()> {
    write_plan_inspect(
        &mut io::stdout(),
        &StyleContext::stdout(),
        inspection,
        false,
    )
}

pub(in crate::output) fn write_plan_inspect_verbose(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &Plan,
    inspection: &PlanInspection,
    cluster_profile: Option<&ClusterProfile>,
) -> io::Result<()> {
    write_plan_inspect(writer, style, inspection, true)?;
    let runtime_plan = &inspection.display;
    write_section(writer, style, "Project")?;
    write_kv_block(
        writer,
        style,
        2,
        &[
            ("compose file", plan.spec_path.display().to_string()),
            ("project dir", plan.project_dir.display().to_string()),
            (
                "allocation geometry",
                format_allocation_geometry(runtime_plan),
            ),
        ],
    )?;

    for (planned, runtime) in plan
        .ordered_services
        .iter()
        .zip(runtime_plan.ordered_services.iter())
    {
        writeln!(writer)?;
        writeln!(
            writer,
            "{} {}",
            style.heading("Service"),
            style.heading(&runtime.name)
        )?;
        let mut pairs = vec![("source image", source_image_display(&runtime.source))];
        if let ImageSource::Remote(_) = &runtime.source {
            let base_path = base_image_path_for_backend(
                &runtime_plan.cache_dir,
                runtime,
                runtime_plan.runtime.backend,
            );
            pairs.push(("base cache artifact", base_path.display().to_string()));
            pairs.push((
                "base cache state",
                base_image_presence(&base_path, runtime)
                    .cache_state_label()
                    .to_string(),
            ));
        }
        pairs.push(("runtime image", runtime.runtime_image.display().to_string()));
        pairs.push((
            "runtime image state",
            inspection.reuse_for(runtime).label().to_string(),
        ));
        pairs.push(("step geometry", format_service_step_geometry(runtime)));
        if let Some(mpi) = &runtime.slurm.mpi {
            pairs.push(("mpi", mpi.mpi_type.as_srun_value().to_string()));
            if let Some(profile) = mpi.profile {
                pairs.push(("mpi profile", profile.as_str().to_string()));
            }
            if let Some(implementation) = mpi.resolved_implementation() {
                pairs.push(("mpi implementation", implementation.as_str().to_string()));
            }
        }
        if let Some(prepare) = &runtime.prepare {
            pairs.push(("prepare commands", prepare.commands.len().to_string()));
        }
        pairs.push(("reuse policy", reuse_policy_label(runtime).to_string()));
        pairs.push((
            "execution form",
            execution_form_label(&runtime.execution).to_string(),
        ));
        pairs.push((
            "resolved argv",
            execution_argv(&runtime.execution, runtime.working_dir.as_deref()).join(" "),
        ));
        pairs.push((
            "working dir",
            runtime
                .working_dir
                .as_deref()
                .unwrap_or("<image default>")
                .to_string(),
        ));
        pairs.push((
            "depends_on",
            if planned.depends_on.is_empty() {
                "0".to_string()
            } else {
                format_dependencies(&planned.depends_on)
            },
        ));
        pairs.push((
            "readiness",
            readiness_description(runtime.readiness.as_ref()),
        ));
        if let Some(reason) = cache_rebuild_reason(runtime, inspection.reuse_for(runtime)) {
            pairs.push(("rebuild reason", reason.label().to_string()));
        }
        write_kv_block(writer, style, 2, &pairs)?;
        for block in [
            format_mount_block(runtime),
            format_environment_block(runtime, cluster_profile),
            format_command_block(
                "effective srun args",
                &display_srun_command_for_backend(runtime, runtime_plan.runtime.backend),
            ),
        ] {
            for line in block.lines() {
                writeln!(writer, "  {line}")?;
            }
        }
    }
    Ok(())
}

/// How the cache treats a service's runtime image across submissions.
fn reuse_policy_label(service: &RuntimeService) -> &'static str {
    match (&service.prepare, &service.source) {
        (Some(prepare), _) if prepare.force_rebuild => {
            "rebuild on prepare because prepare.mounts are present"
        }
        (Some(_), _) => "reuse prepared image when the cached artifact is committed",
        (None, ImageSource::LocalSqsh(_)) => "uses local .sqsh directly",
        (None, ImageSource::LocalSif(_)) => "uses local .sif directly",
        (None, ImageSource::Host) => "host runtime",
        (None, ImageSource::Remote(_)) => {
            "reuse imported base image when the cached artifact is committed"
        }
    }
}

fn format_mount_block(runtime: &RuntimeService) -> String {
    let mut mounts = Vec::with_capacity(runtime.volumes.len() + 1);
    mounts.push(format!(
        "${{SLURM_SUBMIT_DIR:-$PWD}}/{}/${{SLURM_JOB_ID}}:{}",
        crate::tracked_paths::METADATA_DIR_NAME,
        crate::tracked_paths::JOB_CONTAINER_DIR
    ));
    mounts.extend(runtime.volumes.iter().cloned());
    format_debug_block("mounts", &mounts)
}

fn format_environment_block(
    runtime: &RuntimeService,
    cluster_profile: Option<&ClusterProfile>,
) -> String {
    let values = runtime
        .environment
        .iter()
        .map(|(name, _)| name.clone())
        .chain(distributed_environment_names_for_service(
            runtime,
            cluster_profile,
        ))
        .chain(parallelism_environment_names_for_service(runtime))
        .collect::<Vec<_>>();
    format_debug_block("environment", &values)
}

fn format_debug_block(label: &str, values: &[String]) -> String {
    if values.is_empty() {
        return format!("{label}: <none>");
    }

    let mut lines = vec![format!("{label}:")];
    for value in values {
        lines.push(format!("  - {value}"));
    }
    lines.join("\n")
}

fn format_command_block(label: &str, argv: &[String]) -> String {
    if argv.is_empty() {
        return format!("{label}: <none>");
    }
    if argv.len() == 1 {
        return format!("{label}: {}", argv[0]);
    }
    let mut lines = vec![format!("  {}", shell_quote_arg(&argv[0]))];
    for arg in &argv[1..] {
        lines.push(format!("    {}", shell_quote_arg(arg)));
    }
    format!("{label}:\n{}", lines.join(" \\\n"))
}

pub(in crate::output) fn shell_quote_arg(value: &str) -> String {
    if value.chars().all(|ch| {
        ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-' | ':' | '=' | ',')
    }) {
        value.to_string()
    } else {
        crate::shell_quote::quote_always_with_backslash_apostrophe(value)
    }
}

fn format_allocation_geometry(plan: &RuntimePlan) -> String {
    format!(
        "nodes={} ntasks={} ntasks_per_node={}",
        plan.slurm.allocation_nodes(),
        format_optional_u32(plan.slurm.ntasks),
        format_optional_u32(plan.slurm.ntasks_per_node)
    )
}

/// Concise single-line allocation summary for `plan`:
/// `1 node · 2 CPUs · 4G · 00:10:00 · partition: cluster default · account: cluster default`.
pub(crate) fn format_plan_allocation_summary(plan: &RuntimePlan, style: &StyleContext) -> String {
    let slurm = &plan.slurm;
    let nodes = slurm.allocation_nodes();
    let mut parts = vec![if nodes == 1 {
        "1 node".to_string()
    } else {
        format!("{nodes} nodes")
    }];

    if let Some(cpus) = slurm.cpus_per_task.map(|c| c.to_string()).or_else(|| {
        slurm
            .raw_submit_arg_value("--cpus-per-task")
            .or_else(|| slurm.raw_submit_arg_value("-c"))
            .map(str::to_string)
    }) {
        if cpus == "1" {
            parts.push("1 CPU".to_string());
        } else {
            parts.push(format!("{cpus} CPUs"));
        }
    }
    if let Some(ntasks) = slurm.ntasks {
        parts.push(if ntasks == 1 {
            "1 task".to_string()
        } else {
            format!("{ntasks} tasks")
        });
    } else if let Some(per_node) = slurm.ntasks_per_node {
        parts.push(format!("{per_node} tasks/node"));
    }

    let gres = slurm.gres.as_deref();
    let gres_requests_gpu = gres.is_some_and(gres_requests_gpu);
    let mut gpu_parts = Vec::new();
    if let Some(total) = slurm.gpus.filter(|_| !gres_requests_gpu) {
        gpu_parts.push(if total == 1 {
            "1 GPU".to_string()
        } else {
            format!("{total} GPUs")
        });
    }
    if let Some(per_node) = slurm.gpus_per_node {
        gpu_parts.push(if per_node == 1 {
            "1 GPU/node".to_string()
        } else {
            format!("{per_node} GPUs/node")
        });
    }
    if let Some(per_task) = slurm.gpus_per_task {
        gpu_parts.push(if per_task == 1 {
            "1 GPU/task".to_string()
        } else {
            format!("{per_task} GPUs/task")
        });
    }
    if let Some(gres) = gres.filter(|_| gres_requests_gpu) {
        gpu_parts.push(format!("gres {gres}"));
    }
    if !gpu_parts.is_empty() {
        parts.push(gpu_parts.join(", "));
    }

    if let Some(mem) = &slurm.mem {
        parts.push(mem.clone());
    } else if let Some(per_gpu) = &slurm.mem_per_gpu {
        parts.push(format!("{per_gpu}/GPU"));
    } else if let Some(per_cpu) = slurm.raw_submit_arg_value("--mem-per-cpu") {
        parts.push(format!("{per_cpu}/CPU"));
    }

    if let Some(time) = &slurm.time {
        parts.push(time.clone());
    }

    parts.push(format!(
        "partition: {}",
        slurm.partition.as_deref().unwrap_or("cluster default")
    ));
    if let Some(account) = slurm.account.as_deref() {
        parts.push(format!("account: {account}"));
    }

    let sep = if style.unicode() { " · " } else { " | " };
    parts.join(sep)
}

fn inspect_time_limit_warnings(plan: &RuntimePlan) -> Vec<String> {
    let allocation_limit = plan
        .slurm
        .time
        .as_deref()
        .and_then(|value| parse_slurm_time_limit(value).ok());
    let service_limits = plan
        .ordered_services
        .iter()
        .filter_map(|service| {
            service
                .slurm
                .time_limit
                .as_deref()
                .and_then(|value| parse_slurm_time_limit(value).ok())
                .map(|seconds| (service.name.as_str(), seconds))
        })
        .collect::<BTreeMap<_, _>>();
    let mut warnings = BTreeSet::new();

    for service in &plan.ordered_services {
        let Some(raw_limit) = service.slurm.time_limit.as_deref() else {
            continue;
        };
        let Some(service_limit) = parse_slurm_time_limit(raw_limit).ok() else {
            continue;
        };
        if let Some(allocation_limit) = allocation_limit
            && service_limit > allocation_limit
        {
            warnings.insert(format!(
                "service '{}' advisory time_limit {} exceeds allocation time {}",
                service.name,
                raw_limit,
                plan.slurm.time.as_deref().unwrap_or("unknown"),
            ));
        }
        for dependency in &service.depends_on {
            let Some(dependency_limit) = service_limits.get(dependency.name.as_str()) else {
                continue;
            };
            let Some(dependency_raw) = plan
                .ordered_services
                .iter()
                .find(|candidate| candidate.name == dependency.name)
                .and_then(|candidate| candidate.slurm.time_limit.as_deref())
            else {
                continue;
            };
            if *dependency_limit < service_limit {
                warnings.insert(format!(
                    "dependency '{}' advisory time_limit {} is shorter than dependent service '{}' ({})",
                    dependency.name, dependency_raw, service.name, raw_limit
                ));
            }
        }
    }

    if let Some(distributed) = plan
        .ordered_services
        .iter()
        .find(|service| service.placement.mode == ServicePlacementMode::Distributed)
        && let Some(distributed_raw) = distributed.slurm.time_limit.as_deref()
        && let Ok(distributed_limit) = parse_slurm_time_limit(distributed_raw)
    {
        for helper in plan
            .ordered_services
            .iter()
            .filter(|service| service.name != distributed.name)
        {
            let Some(helper_raw) = helper.slurm.time_limit.as_deref() else {
                continue;
            };
            let Ok(helper_limit) = parse_slurm_time_limit(helper_raw) else {
                continue;
            };
            if helper_limit > distributed_limit {
                warnings.insert(format!(
                    "helper service '{}' advisory time_limit {} outlives distributed service '{}' ({})",
                    helper.name, helper_raw, distributed.name, distributed_raw
                ));
            } else if helper_limit < distributed_limit {
                warnings.insert(format!(
                    "helper service '{}' advisory time_limit {} may exit before distributed service '{}' ({})",
                    helper.name, helper_raw, distributed.name, distributed_raw
                ));
            }
        }
    }

    warnings.into_iter().collect()
}

pub(in crate::output) fn format_service_step_geometry(service: &RuntimeService) -> String {
    let mut parts = vec![
        format!("mode={}", service.placement.mode.label()),
        format!("nodes={}", service.placement.nodes),
        format!("ntasks={}", format_optional_u32(service.placement.ntasks)),
        format!(
            "ntasks_per_node={}",
            format_optional_u32(service.placement.ntasks_per_node)
        ),
    ];
    if service.placement.pin_to_primary_node {
        parts.push("nodelist=$HPC_COMPOSE_PRIMARY_NODE".to_string());
    }
    if let Some(indices) = &service.placement.node_indices {
        parts.push(format!(
            "node_indices={}",
            indices
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if !service.placement.exclude_indices.is_empty() {
        parts.push(format!(
            "exclude_indices={}",
            service
                .placement
                .exclude_indices
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    parts.join(" ")
}

fn format_optional_u32(value: Option<u32>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "auto".to_string())
}

/// Writes the plan overview. Without `details` it leaves out the cache
/// directory and, when every service uses the defaults, the step geometry.
pub(in crate::output) fn write_plan_inspect(
    writer: &mut impl Write,
    style: &StyleContext,
    inspection: &PlanInspection,
    details: bool,
) -> io::Result<()> {
    let plan = &inspection.display;
    writeln!(
        writer,
        "{} {}",
        style.heading("Plan:"),
        style.heading(&plan.name)
    )?;
    let mut overview = vec![("runtime", plan.runtime.backend.as_str().to_string())];
    if details {
        overview.push(("cache dir", plan.cache_dir.display().to_string()));
    }
    overview.push(("allocation", format_plan_allocation_summary(plan, style)));
    overview.push(("service order", service_names(plan).join(" -> ")));
    write_kv_block(writer, style, 2, &overview)?;
    let warnings = inspect_time_limit_warnings(plan);
    if !warnings.is_empty() {
        write_section(writer, style, "Warnings")?;
        for warning in warnings {
            writeln!(writer, "  {} {warning}", style.warning(style.glyph_warn()))?;
        }
    }

    write_section(writer, style, "Services")?;
    let geometry = details
        || plan.ordered_services.iter().any(|service| {
            let placement = &service.placement;
            placement.mode != ServicePlacementMode::PrimaryNode
                || placement.nodes != 1
                || placement.ntasks.is_some_and(|ntasks| ntasks != 1)
        });
    let mut columns = vec![
        Column::new("service"),
        Column::new("image").shrink(Shrink::Middle),
        Column::new("cache"),
    ];
    if geometry {
        columns.extend([
            Column::new("mode"),
            Column::new("nodes").right(),
            Column::new("ntasks").right(),
        ]);
    }
    let mut table = Table::new(columns).indent(2);
    for service in &plan.ordered_services {
        let expectation = inspection.reuse_for(service);
        let cache = match expectation {
            ReuseExpectation::CacheHit | ReuseExpectation::LocalImagePresent => {
                Cell::success(expectation.label())
            }
            ReuseExpectation::RebuildOnPrepare
            | ReuseExpectation::CacheMiss
            | ReuseExpectation::LocalImageMissing => Cell::warning(expectation.label()),
            ReuseExpectation::HostRuntime => Cell::plain(expectation.label()),
        };
        let mut row = vec![
            Cell::heading(service.name.as_str()),
            Cell::plain(source_image_display(&service.source)),
            cache,
        ];
        if geometry {
            row.extend([
                Cell::plain(service.placement.mode.label()),
                Cell::plain(service.placement.nodes.to_string()),
                Cell::plain(format_optional_u32(service.placement.ntasks)),
            ]);
        }
        table.push_row(row);
    }
    table.write(writer, style)
}

pub(in crate::output) fn service_names(plan: &RuntimePlan) -> Vec<&str> {
    plan.ordered_services
        .iter()
        .map(|service| service.name.as_str())
        .collect()
}

pub(in crate::output) fn execution_form_label(execution: &ExecutionSpec) -> &'static str {
    match execution {
        ExecutionSpec::ImageDefault => "image-default",
        ExecutionSpec::Shell(_) => "shell",
        ExecutionSpec::Exec(_) => "exec",
    }
}

pub(in crate::output) fn readiness_description(readiness: Option<&ReadinessSpec>) -> String {
    match readiness {
        None => "none".to_string(),
        Some(ReadinessSpec::Sleep { duration }) => {
            format!("sleep {}s", duration.as_seconds())
        }
        Some(ReadinessSpec::Tcp {
            host,
            port,
            timeout,
        }) => format!(
            "tcp {}:{} (timeout {}s)",
            host.as_deref().unwrap_or("127.0.0.1"),
            port,
            timeout.map(SpecDuration::as_seconds).unwrap_or(60)
        ),
        Some(ReadinessSpec::Log { pattern, timeout }) => format!(
            "log '{}' (timeout {}s)",
            pattern,
            timeout.map(SpecDuration::as_seconds).unwrap_or(60)
        ),
        Some(ReadinessSpec::Http {
            url,
            status_code,
            timeout,
        }) => format!(
            "http {} (status {} timeout {}s)",
            url,
            status_code,
            timeout.map(SpecDuration::as_seconds).unwrap_or(60)
        ),
    }
}

pub(in crate::output) fn format_dependencies(dependencies: &[ServiceDependency]) -> String {
    let mut formatted = Vec::with_capacity(dependencies.len());
    for dependency in dependencies {
        formatted.push(format!(
            "{}({})",
            dependency.name,
            dependency.condition.as_str()
        ));
    }
    formatted.join(",")
}
