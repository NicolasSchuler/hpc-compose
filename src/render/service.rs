use std::collections::BTreeMap;
use std::path::Path;

use super::assertions::render_service_assertion_registration;
use super::command::{build_srun_command_for_backend_with_extra_container_env, execution_argv};
use super::distributed::{
    DistributedRenderEnv, distributed_env_wrapper_body, distributed_rank_task_prolog_body,
    distributed_render_env, mpi_hostfile_slots,
};
use super::hooks::{
    container_hook_file_body, container_wrapper_body, hook_event_label, hook_file_name,
    host_hook_file_body, push_hook_file,
};
use super::options::RenderOptions;
use super::software_env::{render_apply_software_env, software_env_export_names};
use super::text::{bash_array_literal, log_file_name_for_service, service_job_dir, shell_quote};
use crate::domain::service_token;
use crate::launch_environment::{LaunchDefaults, LaunchEnvironment};
use crate::planner::{ExecutionSpec, normalize_mount_destination, normalize_runtime_mounts};
use crate::runtime_plan::RuntimeService;
use crate::spec::{
    RuntimeConfig, RuntimeGpuPolicy, ServiceHookContext, SlurmConfig, SoftwareEnvConfig,
};
use crate::tracked_paths;

pub(super) struct RenderServiceContext<'a> {
    pub(super) service_index: usize,
    pub(super) dependents: &'a [String],
    pub(super) global_software_env: &'a SoftwareEnvConfig,
    pub(super) slurm: &'a SlurmConfig,
    pub(super) runtime: &'a RuntimeConfig,
    pub(super) options: &'a RenderOptions,
    pub(super) mounts: &'a [String],
    pub(super) scratch_enabled: bool,
    pub(super) allocation_gpu_requested: bool,
}

pub(super) fn render_service(
    out: &mut String,
    service: &RuntimeService,
    context: &RenderServiceContext<'_>,
) {
    let service_id = service_token(&service.name);
    let fn_name = format!("launch_{service_id}");
    let log_file_name = log_file_name_for_service(&service.name);
    let service_log_path = format!(
        "{}/{}/{log_file_name}",
        service_job_dir(context.runtime.backend),
        tracked_paths::LOGS_DIR_NAME
    );
    let distributed = distributed_render_env(
        service,
        context.slurm,
        context.options.cluster_profile.as_ref(),
    );
    let software_env_keys =
        software_env_export_names(context.global_software_env, &service.slurm.software_env);
    let launch_defaults = LaunchDefaults::for_service(
        service,
        context.global_software_env,
        context.slurm,
        context.options.cluster_profile.as_ref(),
    );
    let extra_container_env =
        collect_extra_container_env(context, &distributed, &launch_defaults, &software_env_keys);
    let srun_args = build_srun_command_for_backend_with_extra_container_env(
        service,
        context.runtime.backend,
        &extra_container_env,
    );

    out.push_str(&format!("{fn_name}() {{\n"));
    out.push_str(&format!(
        "  local service_name={}\n",
        shell_quote(&service.name)
    ));
    out.push_str(&format!("  local logfile=\"$LOG_DIR/{log_file_name}\"\n"));
    out.push_str("  if [[ -z \"${SERVICE_INDEX_BY_NAME[\"$service_name\"]:-}\" ]]; then\n");
    out.push_str("    : > \"$logfile\" || return $?\n");
    out.push_str("  fi\n");
    if matches!(
        service.readiness,
        Some(crate::spec::ReadinessSpec::Log { .. })
    ) {
        // Capture the boundary before hooks or the child can write a ready
        // line. The same log is retained across automatic and manual restarts.
        out.push_str("  record_service_log_start \"$service_name\" \"$logfile\" || return $?\n");
    }

    let has_container_hooks =
        render_service_hooks_setup(out, service, &service_id, &service_log_path);
    render_service_command_and_mounts(
        out,
        service,
        context,
        &service_id,
        &srun_args,
        &distributed,
        has_container_hooks,
    );
    render_service_placement_and_hostfiles(out, service, context, &service_id, &distributed);
    render_service_launch_env(
        out,
        service,
        context,
        &service_log_path,
        &distributed,
        &launch_defaults,
    );
    render_service_launch_subshell_and_registration(out, service, context, &fn_name);
    out.push_str("}\n");
}

fn collect_extra_container_env(
    context: &RenderServiceContext<'_>,
    distributed: &DistributedRenderEnv,
    launch_defaults: &LaunchDefaults,
    software_env_keys: &[String],
) -> Vec<String> {
    let mut extra_container_env = distributed
        .profile_env
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    extra_container_env.extend(launch_defaults.names());
    extra_container_env.extend(software_env_keys.iter().cloned());
    if context.slurm.array.is_some() {
        extra_container_env.extend(
            [
                "SLURM_ARRAY_JOB_ID",
                "SLURM_ARRAY_TASK_ID",
                "SLURM_ARRAY_TASK_COUNT",
                "SLURM_ARRAY_TASK_MAX",
                "SLURM_ARRAY_TASK_MIN",
                "SLURM_ARRAY_TASK_STEP",
            ]
            .into_iter()
            .map(str::to_string),
        );
    }
    extra_container_env
}

fn push_guarded_hook_file(out: &mut String, target_expr: &str, delimiter_base: &str, body: &str) {
    let mut rendered = String::new();
    push_hook_file(&mut rendered, target_expr, delimiter_base, body);
    if let Some((first_line, rest)) = rendered.split_once('\n') {
        out.push_str(first_line);
        out.push_str(" || return $?\n");
        out.push_str(rest);
    } else {
        out.push_str(&rendered);
    }
}

fn render_service_hooks_setup(
    out: &mut String,
    service: &RuntimeService,
    service_id: &str,
    container_log_path: &str,
) -> bool {
    let host_prologue = service
        .slurm
        .prologue
        .as_ref()
        .filter(|hook| hook.context == ServiceHookContext::Host);
    let host_epilogue = service
        .slurm
        .epilogue
        .as_ref()
        .filter(|hook| hook.context == ServiceHookContext::Host);
    let container_prologue = service
        .slurm
        .prologue
        .as_ref()
        .filter(|hook| hook.context == ServiceHookContext::Container);
    let container_epilogue = service
        .slurm
        .epilogue
        .as_ref()
        .filter(|hook| hook.context == ServiceHookContext::Container);
    let has_container_hooks = container_prologue.is_some() || container_epilogue.is_some();

    out.push_str("  local host_prologue_script=\"\"\n");
    out.push_str("  local host_epilogue_script=\"\"\n");
    out.push_str("  local event_hooks_manifest=\"\"\n");
    if let Some(hook) = host_prologue {
        let file = hook_file_name(service_id, "host-prologue");
        let target = format!("\"$HOOKS_DIR/{file}\"");
        let body = host_hook_file_body(&hook.script);
        push_guarded_hook_file(
            out,
            &target,
            &format!("HPC_COMPOSE_HOOK_{service_id}_HOST_PROLOGUE"),
            &body,
        );
        out.push_str(&format!("  host_prologue_script=\"$HOOKS_DIR/{file}\"\n"));
    }
    if let Some(hook) = host_epilogue {
        let file = hook_file_name(service_id, "host-epilogue");
        let target = format!("\"$HOOKS_DIR/{file}\"");
        let body = host_hook_file_body(&hook.script);
        push_guarded_hook_file(
            out,
            &target,
            &format!("HPC_COMPOSE_HOOK_{service_id}_HOST_EPILOGUE"),
            &body,
        );
        out.push_str(&format!("  host_epilogue_script=\"$HOOKS_DIR/{file}\"\n"));
    }
    if !service.slurm.hooks.is_empty() {
        let manifest_file = format!("{service_id}.event-hooks.tsv");
        out.push_str(&format!(
            "  event_hooks_manifest=\"$HOOKS_DIR/{manifest_file}\"\n"
        ));
        out.push_str("  : > \"$event_hooks_manifest\" || return $?\n");
        for (index, hook) in service.slurm.hooks.iter().enumerate() {
            let event = hook_event_label(hook.on);
            let file = hook_file_name(service_id, &format!("host-event-{event}-{index}"));
            let target = format!("\"$HOOKS_DIR/{file}\"");
            let body = host_hook_file_body(&hook.script);
            push_guarded_hook_file(
                out,
                &target,
                &format!("HPC_COMPOSE_HOOK_{service_id}_HOST_EVENT_{event}_{index}"),
                &body,
            );
            out.push_str(&format!(
                "  printf '%s\\t%s\\n' {} \"$HOOKS_DIR/{file}\" >> \"$event_hooks_manifest\" || return $?\n",
                shell_quote(event)
            ));
        }
    }
    if let Some(hook) = container_prologue {
        let file = hook_file_name(service_id, "container-prologue");
        let target = format!("\"$HOOKS_DIR/{file}\"");
        let body = container_hook_file_body(&hook.script);
        push_guarded_hook_file(
            out,
            &target,
            &format!("HPC_COMPOSE_HOOK_{service_id}_CONTAINER_PROLOGUE"),
            &body,
        );
    }
    if let Some(hook) = container_epilogue {
        let file = hook_file_name(service_id, "container-epilogue");
        let target = format!("\"$HOOKS_DIR/{file}\"");
        let body = container_hook_file_body(&hook.script);
        push_guarded_hook_file(
            out,
            &target,
            &format!("HPC_COMPOSE_HOOK_{service_id}_CONTAINER_EPILOGUE"),
            &body,
        );
    }
    if has_container_hooks {
        let wrapper_file = hook_file_name(service_id, "container-wrapper");
        let hooks_container_dir =
            tracked_paths::under_job_container_dir(tracked_paths::HOOKS_DIR_NAME);
        let prologue_file = container_prologue.map(|_| {
            format!(
                "{hooks_container_dir}/{}",
                hook_file_name(service_id, "container-prologue")
            )
        });
        let epilogue_file = container_epilogue.map(|_| {
            format!(
                "{hooks_container_dir}/{}",
                hook_file_name(service_id, "container-epilogue")
            )
        });
        let body = container_wrapper_body(
            &service.name,
            container_log_path,
            prologue_file.as_deref(),
            epilogue_file.as_deref(),
        );
        let target = format!("\"$HOOKS_DIR/{wrapper_file}\"");
        push_guarded_hook_file(
            out,
            &target,
            &format!("HPC_COMPOSE_HOOK_{service_id}_CONTAINER_WRAPPER"),
            &body,
        );
    }
    has_container_hooks
}

fn render_service_command_and_mounts(
    out: &mut String,
    service: &RuntimeService,
    context: &RenderServiceContext<'_>,
    service_id: &str,
    srun_args: &[String],
    distributed: &DistributedRenderEnv,
    has_container_hooks: bool,
) {
    let command_args = execution_argv(&service.execution, service.working_dir.as_deref());
    out.push_str(&format!(
        "  local -a service_mounts={}\n",
        bash_array_literal(context.mounts)
    ));
    out.push_str(&format!(
        "  local -a srun_cmd={}\n",
        bash_array_literal(srun_args)
    ));
    if distributed.enabled && matches!(service.execution, ExecutionSpec::ImageDefault) {
        let prolog_file = format!("{service_id}.dist-rank-prolog.sh");
        let target = format!("\"$ALLOCATION_DIR/{prolog_file}\"");
        push_guarded_hook_file(
            out,
            &target,
            &format!("HPC_COMPOSE_DIST_RANK_PROLOG_{service_id}"),
            &distributed_rank_task_prolog_body(),
        );
        out.push_str(&format!(
            "  local dist_rank_task_prolog=\"$ALLOCATION_DIR/{prolog_file}\"\n"
        ));
        out.push_str("  chmod +x \"$dist_rank_task_prolog\" || return $?\n");
        out.push_str("  srun_cmd+=(\"--task-prolog=$dist_rank_task_prolog\")\n");
    }
    out.push_str(&format!(
        "  local -a service_cmd={}\n",
        bash_array_literal(&command_args)
    ));
    if has_container_hooks {
        let wrapper_file = hook_file_name(service_id, "container-wrapper");
        out.push_str(&format!(
            "  local container_wrapper=\"$HOOKS_CONTAINER_DIR/{wrapper_file}\"\n"
        ));
        out.push_str(
            "  service_cmd=(\"/bin/sh\" \"$container_wrapper\" \"${service_cmd[@]+\"${service_cmd[@]}\"}\")\n",
        );
    }
    if distributed.enabled && !matches!(service.execution, ExecutionSpec::ImageDefault) {
        let wrapper_file = format!("{service_id}.dist-env.sh");
        let target = format!("\"$ALLOCATION_DIR/{wrapper_file}\"");
        push_guarded_hook_file(
            out,
            &target,
            &format!("HPC_COMPOSE_DIST_ENV_{service_id}"),
            &distributed_env_wrapper_body(),
        );
        out.push_str(&format!(
            "  local distributed_env_wrapper=\"$SERVICE_ALLOCATION_DIR/{wrapper_file}\"\n"
        ));
        out.push_str(
            "  service_cmd=(\"/bin/sh\" \"$distributed_env_wrapper\" \"${service_cmd[@]+\"${service_cmd[@]}\"}\")\n",
        );
    }
    out.push_str(&format!(
        "  local scratch_enabled={}\n",
        if context.scratch_enabled { "1" } else { "0" }
    ));
    out.push_str("  local runtime_mounts\n");
    out.push_str("  local HPC_COMPOSE_SERVICE_SCRATCH_ENABLED=\"$scratch_enabled\"\n");
    out.push_str(
        "  runtime_mounts=$(build_pyxis_mounts \"${service_mounts[@]+\"${service_mounts[@]}\"}\") || return $?\n",
    );
    if context.runtime.backend.uses_srun_container_flags() {
        out.push_str("  srun_cmd+=(--container-image=");
        out.push_str(&shell_quote(&service.runtime_image.display().to_string()));
        out.push_str(")\n");
        if service.read_only {
            out.push_str("  srun_cmd+=(--container-readonly)\n");
        }
        if let Some(isolation) = context.runtime.isolation.as_ref() {
            if isolation.mount_home == Some(false) {
                out.push_str("  srun_cmd+=(--no-container-mount-home)\n");
            }
            if isolation.remap_root == Some(false) {
                out.push_str("  srun_cmd+=(--no-container-remap-root)\n");
            }
        }
        out.push_str("  if [[ -n \"$runtime_mounts\" ]]; then\n");
        out.push_str("    srun_cmd+=(\"--container-mounts=$runtime_mounts\")\n");
        out.push_str("  fi\n");
    }
    if context
        .runtime
        .verify
        .as_ref()
        .is_some_and(|v| v.at_launch && v.policy.is_active())
        && context.runtime.backend.is_containerized()
    {
        let img = shell_quote(&service.runtime_image.display().to_string());
        if let Some(expected_sha) = sha256_file_if_present(&service.runtime_image) {
            let expected_quoted = shell_quote(&expected_sha);
            let svc_quoted = shell_quote(&service.name);
            out.push_str(&format!(
                "  printf '%s  %s\\n' {expected_quoted} {img} | sha256sum -c --status - || {{ echo \"Container image digest mismatch at launch for service \" {svc_quoted} >&2; return 1; }}\n"
            ));
        } else {
            out.push_str(&format!(
                "  if [[ -f {img} ]]; then sha256sum {img} >/dev/null || return $?; fi\n"
            ));
        }
    }
}

const MAX_ARTIFACT_DIGEST_CACHE_BYTES: u64 = 4096;
const MAX_ARTIFACT_MANIFEST_BYTES: u64 = 256 * 1024;

#[derive(serde::Deserialize)]
struct ArtifactManifestDigest {
    #[serde(default)]
    content_digest: Option<String>,
}

#[derive(serde::Deserialize)]
struct CachedArtifactDigest {
    path: String,
    size_bytes: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    #[serde(default)]
    dev: Option<u64>,
    #[serde(default)]
    ino: Option<u64>,
    #[serde(default)]
    ctime_secs: Option<i64>,
    #[serde(default)]
    ctime_nanos: Option<i64>,
    sha256: String,
}

fn read_regular_bounded_file(path: &Path, max_bytes: u64) -> Option<Vec<u8>> {
    use std::io::Read;

    let meta = std::fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() || meta.len() > max_bytes {
        return None;
    }
    let file = std::fs::File::open(path).ok()?;
    let opened_meta = file.metadata().ok()?;
    if !opened_meta.is_file() || opened_meta.len() > max_bytes {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if opened_meta.dev() != meta.dev() || opened_meta.ino() != meta.ino() {
            return None;
        }
    }
    let capacity = usize::try_from(opened_meta.len()).unwrap_or(0);
    let mut raw = Vec::with_capacity(capacity);
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut raw)
        .ok()?;
    if raw.len() as u64 > max_bytes {
        return None;
    }
    Some(raw)
}

fn normalize_sha256_hex(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let hex_part = trimmed.strip_prefix("sha256:").unwrap_or(trimmed);
    if hex_part.len() == 64 && hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(hex_part.to_ascii_lowercase())
    } else {
        None
    }
}

fn read_manifest_content_digest(path: &Path) -> Option<String> {
    let manifest_path = crate::cache::manifest_path_for(path);
    let raw = read_regular_bounded_file(&manifest_path, MAX_ARTIFACT_MANIFEST_BYTES)?;
    let manifest: ArtifactManifestDigest = serde_json::from_slice(&raw).ok()?;
    manifest
        .content_digest
        .as_deref()
        .and_then(normalize_sha256_hex)
}

fn read_cached_artifact_sha256(path: &Path, meta: &std::fs::Metadata) -> Option<String> {
    let modified = meta
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?;
    let cache_path = tracked_paths::artifact_digest_cache_path(path);
    let raw = read_regular_bounded_file(&cache_path, MAX_ARTIFACT_DIGEST_CACHE_BYTES)?;
    let entry: CachedArtifactDigest = serde_json::from_slice(&raw).ok()?;
    if entry.size_bytes != meta.len()
        || entry.mtime_secs != modified.as_secs()
        || entry.mtime_nanos != modified.subsec_nanos()
    {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if entry.dev != Some(meta.dev())
            || entry.ino != Some(meta.ino())
            || entry.ctime_secs != Some(meta.ctime())
            || entry.ctime_nanos != Some(meta.ctime_nsec())
        {
            return None;
        }
    }
    let canonical = std::fs::canonicalize(path)
        .unwrap_or_else(|_| path.to_path_buf())
        .display()
        .to_string();
    let display = path.display().to_string();
    if entry.path != canonical && entry.path != display {
        return None;
    }
    if entry.sha256.len() != 64 || !entry.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(entry.sha256.to_ascii_lowercase())
}

fn sha256_file_if_present(path: &Path) -> Option<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    if let Some(manifest_digest) = read_manifest_content_digest(path) {
        return Some(manifest_digest);
    }
    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() {
        return None;
    }
    if let Some(cached) = read_cached_artifact_sha256(path, &meta) {
        return Some(cached);
    }
    let mut file = std::fs::File::open(path).ok()?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Some(hex::encode(hasher.finalize()))
}

fn render_service_placement_and_hostfiles(
    out: &mut String,
    service: &RuntimeService,
    context: &RenderServiceContext<'_>,
    service_id: &str,
    distributed: &DistributedRenderEnv,
) {
    if let Some(indices) = &service.placement.node_indices {
        let index_args = indices.iter().map(u32::to_string).collect::<Vec<_>>();
        out.push_str(&format!(
            "  local -a service_node_indices={}\n",
            bash_array_literal(&index_args)
        ));
        out.push_str("  local service_nodelist\n");
        out.push_str(
            "  service_nodelist=$(nodes_for_indices \"${service_node_indices[@]+\"${service_node_indices[@]}\"}\") || return $?\n",
        );
        out.push_str("  local service_srun_nodelist\n");
        out.push_str(
            "  service_srun_nodelist=$(comma_join_words \"$service_nodelist\") || return $?\n",
        );
        out.push_str("  srun_cmd+=(\"--nodelist=$service_srun_nodelist\")\n");
    } else if service.placement.pin_to_primary_node {
        out.push_str("  local service_nodelist=\"$HPC_COMPOSE_PRIMARY_NODE\"\n");
        out.push_str("  local service_srun_nodelist=\"$HPC_COMPOSE_PRIMARY_NODE\"\n");
        out.push_str("  srun_cmd+=(\"--nodelist=$service_srun_nodelist\")\n");
    } else {
        out.push_str("  local service_nodelist=\"$HPC_COMPOSE_NODELIST\"\n");
        out.push_str("  local service_srun_nodelist=\"\"\n");
    }
    if !service.placement.exclude_indices.is_empty() {
        let exclude_args = service
            .placement
            .exclude_indices
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>();
        out.push_str(&format!(
            "  local -a service_exclude_indices={}\n",
            bash_array_literal(&exclude_args)
        ));
        out.push_str("  local service_exclude_nodelist\n");
        out.push_str(
            "  service_exclude_nodelist=$(nodes_for_indices \"${service_exclude_indices[@]+\"${service_exclude_indices[@]}\"}\") || return $?\n",
        );
        out.push_str("  local service_srun_exclude\n");
        out.push_str(
            "  service_srun_exclude=$(comma_join_words \"$service_exclude_nodelist\") || return $?\n",
        );
        out.push_str("  srun_cmd+=(\"--exclude=$service_srun_exclude\")\n");
    }
    out.push_str("  local service_primary_node\n");
    out.push_str("  service_primary_node=$(first_word \"$service_nodelist\") || return $?\n");
    out.push_str("  local service_node_count\n");
    out.push_str("  service_node_count=$(word_count \"$service_nodelist\") || return $?\n");
    out.push_str(&format!(
        "  local service_nodelist_file=\"$SERVICE_NODELIST_DIR/{service_id}.nodes.txt\"\n"
    ));
    out.push_str(&format!(
        "  local visible_service_nodelist=\"$SERVICE_ALLOCATION_DIR/{}/{service_id}.nodes.txt\"\n",
        tracked_paths::SERVICE_NODELISTS_DIR_NAME
    ));
    out.push_str(
        "  write_nodelist_file \"$service_nodelist_file\" \"$service_nodelist\" || return $?\n",
    );
    if distributed.enabled {
        let dist_hostfile_name = format!("{service_id}.hostfile");
        out.push_str(&format!(
            "  local dist_nproc_per_node={}\n",
            distributed.nproc_per_node
        ));
        out.push_str("  local dist_world_size=$(( service_node_count * dist_nproc_per_node ))\n");
        out.push_str(&format!(
            "  local dist_hostfile=\"$DIST_HOSTFILE_DIR/{dist_hostfile_name}\"\n"
        ));
        out.push_str(&format!(
            "  local visible_dist_hostfile=\"$SERVICE_ALLOCATION_DIR/{}/{dist_hostfile_name}\"\n",
            tracked_paths::DISTRIBUTED_HOSTFILES_DIR_NAME
        ));
        out.push_str(
            "  write_mpi_hostfile \"$dist_hostfile\" \"$service_nodelist\" \"$dist_nproc_per_node\" || return $?\n",
        );
        let fixed_port = distributed
            .rdzv_port
            .map(|port| port.to_string())
            .unwrap_or_default();
        out.push_str("  local dist_master_port\n");
        out.push_str(&format!(
            "  dist_master_port=$(hpc_compose_dist_port {} {} {} {}) || return $?\n",
            shell_quote(&fixed_port),
            distributed.rdzv_port_base,
            distributed.rdzv_port_span,
            context.service_index
        ));
    }
    if let Some(mpi) = &service.slurm.mpi {
        let hostfile_name = format!("{service_id}.hostfile");
        let slots = mpi_hostfile_slots(service)
            .map(|value| value.to_string())
            .unwrap_or_default();
        out.push_str(&format!(
            "  local mpi_hostfile=\"$MPI_HOSTFILE_DIR/{hostfile_name}\"\n"
        ));
        out.push_str(&format!(
            "  local visible_mpi_hostfile=\"$SERVICE_ALLOCATION_DIR/{}/{hostfile_name}\"\n",
            tracked_paths::MPI_HOSTFILES_DIR_NAME
        ));
        out.push_str(&format!(
            "  write_mpi_hostfile \"$mpi_hostfile\" \"$service_nodelist\" {} || return $?\n",
            shell_quote(&slots)
        ));
        out.push_str(&format!(
            "  local mpi_type={}\n",
            shell_quote(mpi.mpi_type.as_srun_value())
        ));
    }
}

fn render_service_launch_env(
    out: &mut String,
    service: &RuntimeService,
    context: &RenderServiceContext<'_>,
    service_log_path: &str,
    distributed: &DistributedRenderEnv,
    launch_defaults: &LaunchDefaults,
) {
    let explicit_env = LaunchEnvironment::for_service(
        service,
        context.global_software_env,
        context.options.cluster_profile.as_ref(),
    );
    let service_env = explicit_env
        .service
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>();
    let software_env = explicit_env
        .software
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>();

    out.push_str("  echo \"Starting service $service_name\"\n");
    out.push_str("  local -a launch_env=()\n");
    // Defaults come first, so the spec's own environment layers override them.
    if let Some(threads) = launch_defaults.omp_threads {
        out.push_str(&format!("  launch_env+=(\"OMP_NUM_THREADS={threads}\")\n"));
    }
    if launch_defaults.python_unbuffered {
        out.push_str("  launch_env+=(\"PYTHONUNBUFFERED=1\")\n");
    }
    out.push_str("  launch_env+=(\"HPC_COMPOSE_PRIMARY_NODE=$HPC_COMPOSE_PRIMARY_NODE\")\n");
    out.push_str("  launch_env+=(\"HPC_COMPOSE_NODE_COUNT=$HPC_COMPOSE_NODE_COUNT\")\n");
    out.push_str("  launch_env+=(\"HPC_COMPOSE_NODELIST=$HPC_COMPOSE_NODELIST\")\n");
    out.push_str("  launch_env+=(\"HPC_COMPOSE_NODELIST_FILE=$HPC_COMPOSE_NODELIST_FILE\")\n");
    out.push_str("  launch_env+=(\"HPC_COMPOSE_SERVICE_NAME=$service_name\")\n");
    out.push_str(&format!(
        "  launch_env+=(\"HPC_COMPOSE_SERVICE_LOG={service_log_path}\")\n"
    ));
    out.push_str("  launch_env+=(\"HPC_COMPOSE_SERVICE_PRIMARY_NODE=$service_primary_node\")\n");
    out.push_str("  launch_env+=(\"HPC_COMPOSE_SERVICE_NODE_COUNT=$service_node_count\")\n");
    out.push_str("  launch_env+=(\"HPC_COMPOSE_SERVICE_NODELIST=$service_nodelist\")\n");
    out.push_str(
        "  launch_env+=(\"HPC_COMPOSE_SERVICE_NODELIST_FILE=$visible_service_nodelist\")\n",
    );
    let job_dir = service_job_dir(context.runtime.backend);
    out.push_str(&format!(
        "  launch_env+=(\"HPC_COMPOSE_JOB_DIR={job_dir}\")\n"
    ));
    out.push_str(&format!(
        "  launch_env+=(\"HPC_COMPOSE_PHASE_FILE={job_dir}/{}/{}.jsonl\")\n",
        tracked_paths::PHASES_DIR_NAME,
        service_token(&service.name)
    ));
    out.push_str(&format!(
        "  launch_env+=(\"HPC_COMPOSE_APP_METRICS_FILE={job_dir}/{}\")\n",
        tracked_paths::APP_METRICS_FILE_NAME
    ));
    if let Some(parallelism) = &service.slurm.parallelism {
        // Descriptive tensor/pipeline sizes. Emitted for single-node services
        // too, so this lives OUTSIDE the `distributed.enabled` gate. No Slurm
        // flag is involved; these are literal env exports only.
        out.push_str(&format!(
            "  launch_env+=(\"HPC_COMPOSE_TP_SIZE={}\")\n",
            parallelism.tensor
        ));
        out.push_str(&format!(
            "  launch_env+=(\"HPC_COMPOSE_PP_SIZE={}\")\n",
            parallelism.pipeline
        ));
    }
    if distributed.enabled {
        out.push_str("  launch_env+=(\"HPC_COMPOSE_DIST_MASTER_ADDR=$service_primary_node\")\n");
        out.push_str("  launch_env+=(\"HPC_COMPOSE_DIST_MASTER_PORT=$dist_master_port\")\n");
        out.push_str(
            "  launch_env+=(\"HPC_COMPOSE_DIST_RDZV_ENDPOINT=$service_primary_node:$dist_master_port\")\n",
        );
        out.push_str("  launch_env+=(\"HPC_COMPOSE_DIST_NNODES=$service_node_count\")\n");
        out.push_str("  launch_env+=(\"HPC_COMPOSE_DIST_NPROC_PER_NODE=$dist_nproc_per_node\")\n");
        out.push_str("  launch_env+=(\"HPC_COMPOSE_DIST_WORLD_SIZE=$dist_world_size\")\n");
        out.push_str("  launch_env+=(\"HPC_COMPOSE_DIST_HOSTFILE=$visible_dist_hostfile\")\n");
        if !distributed.profile_env.is_empty() {
            let profile_env = distributed
                .profile_env
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>();
            out.push_str(&format!(
                "  local -a distributed_profile_env={}\n",
                bash_array_literal(&profile_env)
            ));
            out.push_str("  launch_env+=(\"${distributed_profile_env[@]}\")\n");
        }
    }
    out.push_str("  if [[ \"$scratch_enabled\" == \"1\" ]]; then\n");
    if context.runtime.backend.is_host() {
        out.push_str("    launch_env+=(\"HPC_COMPOSE_SCRATCH_DIR=$SCRATCH_HOST_PATH\")\n");
    } else {
        out.push_str("    launch_env+=(\"HPC_COMPOSE_SCRATCH_DIR=$SCRATCH_CONTAINER_PATH\")\n");
    }
    out.push_str("    launch_env+=(\"HPC_COMPOSE_SCRATCH_HOST_PATH=$SCRATCH_HOST_PATH\")\n");
    if launch_defaults.scratch_tmpdir {
        if context.runtime.backend.is_host() {
            out.push_str("    launch_env+=(\"TMPDIR=$SCRATCH_HOST_PATH\")\n");
        } else {
            out.push_str("    launch_env+=(\"TMPDIR=$SCRATCH_CONTAINER_PATH\")\n");
        }
    }
    out.push_str("  fi\n");
    if let Some(mpi) = &service.slurm.mpi {
        out.push_str("  launch_env+=(\"HPC_COMPOSE_MPI_HOSTFILE=$visible_mpi_hostfile\")\n");
        out.push_str("  launch_env+=(\"HPC_COMPOSE_MPI_TYPE=$mpi_type\")\n");
        if let Some(profile) = mpi.profile {
            out.push_str(&format!(
                "  launch_env+=({})\n",
                shell_quote(&format!("HPC_COMPOSE_MPI_PROFILE={}", profile.as_str()))
            ));
        }
        if let Some(implementation) = mpi.resolved_implementation() {
            out.push_str(&format!(
                "  launch_env+=({})\n",
                shell_quote(&format!(
                    "HPC_COMPOSE_MPI_IMPLEMENTATION={}",
                    implementation.as_str()
                ))
            ));
        }
    }
    out.push_str("  if [[ \"$RESUME_ENABLED\" == \"1\" ]]; then\n");
    // Same host/container split as $HPC_COMPOSE_JOB_DIR and $HPC_COMPOSE_SCRATCH_DIR
    // above: $RESUME_CONTAINER_PATH (/hpc-compose/resume) is only bind-mounted under
    // container backends, so the host backend must see $RESUME_HOST_PATH directly
    // (mkdir'd above) — otherwise a resuming host service reads an unmounted path.
    if context.runtime.backend.is_host() {
        out.push_str("    launch_env+=(\"HPC_COMPOSE_RESUME_DIR=$RESUME_HOST_PATH\")\n");
    } else {
        out.push_str("    launch_env+=(\"HPC_COMPOSE_RESUME_DIR=$RESUME_CONTAINER_PATH\")\n");
    }
    out.push_str("    launch_env+=(\"HPC_COMPOSE_ATTEMPT=$ATTEMPT\")\n");
    out.push_str("    launch_env+=(\"HPC_COMPOSE_IS_RESUME=$IS_RESUME\")\n");
    out.push_str("  fi\n");
    if !service.environment.is_empty() {
        out.push_str(&format!(
            "  local -a service_env={}\n",
            bash_array_literal(&service_env)
        ));
        out.push_str("  launch_env+=(\"${service_env[@]}\")\n");
    }
    if !software_env.is_empty() {
        out.push_str(&format!(
            "  local -a software_env={}\n",
            bash_array_literal(&software_env)
        ));
        out.push_str("  launch_env+=(\"${software_env[@]}\")\n");
    }
}

fn render_service_launch_subshell_and_registration(
    out: &mut String,
    service: &RuntimeService,
    context: &RenderServiceContext<'_>,
    fn_name: &str,
) {
    out.push_str("  local pid\n");
    out.push_str("  local prologue_status=0\n");
    out.push_str("  if [[ -n \"$host_prologue_script\" ]]; then\n");
    out.push_str("    run_host_hook \"$host_prologue_script\" \"$service_name\" prologue \"$logfile\" \"\" || prologue_status=$?\n");
    out.push_str("  fi\n");
    out.push_str("  if (( prologue_status != 0 )); then\n");
    out.push_str(
        "    echo \"Service '$service_name' prologue exited with status $prologue_status\" >&2\n",
    );
    out.push_str("    host_epilogue_script=\"\"\n");
    out.push_str("    ( exit \"$prologue_status\" ) &\n");
    out.push_str("    pid=$!\n");
    out.push_str("  else\n");
    render_runtime_command(
        out,
        service,
        context.runtime,
        context.options,
        context.allocation_gpu_requested,
    );
    out.push_str("    (\n");
    out.push_str("      set -euo pipefail\n");
    if service.slurm.cpus_per_gpu.is_some() {
        // CPUs come from cpus_per_gpu here; an inherited CPUs-per-task value
        // would conflict with it.
        out.push_str("      unset SRUN_CPUS_PER_TASK SLURM_CPUS_PER_TASK\n");
    }
    if !service.slurm.software_env.is_empty() {
        render_apply_software_env(out, &service.slurm.software_env, "      ");
    }
    // Lifecycle marker: a timestamped line in the service log right before the
    // launch, so the gap before the command's own first output (srun scheduling
    // and, for containers, the image extract) is visible instead of looking
    // stuck. The host backend starts no container, so its marker says so.
    let launch_marker = if context.runtime.backend.is_host() {
        "command starting via srun"
    } else {
        "container starting via srun (image extract on first node use can take a moment)"
    };
    out.push_str(&format!(
        "      printf '[hpc-compose] %s service %s: {launch_marker}\\n' \"$(date -u '+%Y-%m-%dT%H:%M:%SZ')\" \"$service_name\" >>\"$logfile\" 2>&1\n"
    ));
    // `exec` replaces the launch subshell with srun, so `$!` below is srun's
    // PID: forwarded signals and teardown reach the step instead of killing
    // the subshell and orphaning srun. Exporting `launch_env` inside the
    // subshell (rather than `exec env "${launch_env[@]}"`) keeps secret env
    // values out of `/proc/<pid>/cmdline`.
    out.push_str("      if (( ${#launch_env[@]} > 0 )); then\n");
    out.push_str("        export -- \"${launch_env[@]}\"\n");
    out.push_str("      fi\n");
    out.push_str("      exec \"${srun_cmd[@]}\" \"${runtime_cmd[@]+\"${runtime_cmd[@]}\"}\" >>\"$logfile\" 2>&1\n");
    out.push_str("    ) &\n");
    out.push_str("    pid=$!\n");
    out.push_str("  fi\n");
    super::supervisor::render_registration_call(out, service, context.dependents, fn_name);
    if let Some(assertions) = &service.assertions {
        render_service_assertion_registration(out, assertions);
    }
}

fn render_runtime_command(
    out: &mut String,
    service: &RuntimeService,
    runtime: &RuntimeConfig,
    render_options: &RenderOptions,
    allocation_gpu_requested: bool,
) {
    if let Some(binary) = runtime.backend.select_sif_binary(
        &render_options.apptainer_bin,
        &render_options.singularity_bin,
    ) {
        let subcommand = if matches!(service.execution, ExecutionSpec::ImageDefault) {
            "run"
        } else {
            "exec"
        };
        out.push_str(&format!(
            "    local -a runtime_cmd=({} {})\n",
            shell_quote(binary),
            shell_quote(subcommand)
        ));
        if service_needs_nv(service, runtime, allocation_gpu_requested) {
            out.push_str("    runtime_cmd+=(--nv)\n");
        }
        if runtime
            .isolation
            .as_ref()
            .is_some_and(|iso| iso.mount_home == Some(false))
        {
            out.push_str("    runtime_cmd+=(--no-home)\n");
        }
        out.push_str("    if [[ -n \"$runtime_mounts\" ]]; then\n");
        out.push_str("      runtime_cmd+=(--bind \"$runtime_mounts\")\n");
        out.push_str("    fi\n");
        out.push_str("    runtime_cmd+=(");
        out.push_str(&shell_quote(&service.runtime_image.display().to_string()));
        out.push_str(")\n");
        out.push_str("    runtime_cmd+=(\"${service_cmd[@]+\"${service_cmd[@]}\"}\")\n");
    } else {
        out.push_str("    local -a runtime_cmd=(\"${service_cmd[@]+\"${service_cmd[@]}\"}\")\n");
    }
}

pub(super) fn service_needs_nv(
    service: &RuntimeService,
    runtime: &RuntimeConfig,
    allocation_gpu_requested: bool,
) -> bool {
    match runtime.gpu {
        RuntimeGpuPolicy::None => false,
        RuntimeGpuPolicy::Nvidia => true,
        RuntimeGpuPolicy::Auto => allocation_gpu_requested || service.slurm.requests_gpu(),
    }
}

/// Pure `srun` argv + environment specification for `hpc-compose shell --service`.
///
/// Launches an interactive sibling step (`srun --jobid=<id> --overlap --pty`)
/// using the service's prepared runtime image, mounts, environment, working
/// directory, and live compute node. Does not attach to the live service PID
/// namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SiblingShellInvocation {
    /// Arguments passed directly to `srun` (without the `srun` binary name).
    pub args: Vec<String>,
    /// Environment variables exported to the `srun` child process.
    pub env: BTreeMap<String, String>,
}

/// Inputs for [`build_sibling_shell_step_args`].
#[derive(Debug, Clone, Copy)]
pub struct SiblingShellRequest<'a> {
    /// Tracked Slurm job id whose allocation the sibling step joins.
    pub job_id: &'a str,
    /// Live compute node resolved from tracked status, if available.
    pub compute_node: Option<&'a str>,
    /// Resolved runtime service definition.
    pub service: &'a RuntimeService,
    /// Active runtime backend and GPU passthrough settings.
    pub runtime: &'a RuntimeConfig,
    /// Directory containing the compose file, used to resolve relative bind mounts.
    pub compose_dir: &'a Path,
    /// Tracked host runtime directory mounted at `/hpc-compose/job`.
    pub job_runtime_host_dir: &'a Path,
    /// Optional shared resume host directory mounted at `/hpc-compose/resume`.
    pub resume_host_dir: Option<&'a Path>,
    /// Optional job-scoped scratch bind mount `(host_dir, container_path)`.
    pub scratch_mount: Option<(&'a Path, &'a str)>,
    /// Current tracked attempt number when running under `slurm.resume`.
    pub attempt: Option<u32>,
    /// Whether this tracked run is a resume-enabled attempt.
    pub is_resume: bool,
    /// Render tool paths (`apptainer_bin`, `singularity_bin`).
    pub options: &'a RenderOptions,
    /// Whether the parent allocation requested GPUs (for Apptainer/Singularity `--nv`).
    pub allocation_gpu_requested: bool,
    /// Interactive command after `--`; defaults to `bash -l` when empty.
    pub command: &'a [String],
    /// Extra CLI `--env KEY=VALUE` overrides merged on top of service env.
    pub extra_env: &'a BTreeMap<String, String>,
}

/// Pure argument builder for `hpc-compose shell --service <name>`.
///
/// Resolves mounts, environment variables, working directory, image path, and
/// live compute-node placement across Pyxis/Enroot, Apptainer, Singularity, and
/// Host backends without touching the filesystem or Slurm.
///
/// # Errors
///
/// Returns an error when explicit mounts conflict with one another or a
/// reserved destination of the tracked job.
pub fn build_sibling_shell_step_args(
    request: &SiblingShellRequest<'_>,
) -> anyhow::Result<SiblingShellInvocation> {
    let uses_container = request.runtime.backend.uses_srun_container_flags()
        || request
            .runtime
            .backend
            .select_sif_binary(
                &request.options.apptainer_bin,
                &request.options.singularity_bin,
            )
            .is_some();

    let scratch_mount = request
        .scratch_mount
        .map(|(host, container)| (host, normalize_mount_destination(container)));
    let mut env = BTreeMap::new();
    env.insert(
        "HPC_COMPOSE_JOB_DIR".to_string(),
        if uses_container {
            tracked_paths::JOB_CONTAINER_DIR.to_string()
        } else {
            request.job_runtime_host_dir.display().to_string()
        },
    );
    env.insert(
        "HPC_COMPOSE_IS_RESUME".to_string(),
        if request.is_resume { "1" } else { "0" }.to_string(),
    );
    if let Some(attempt) = request.attempt {
        env.insert("HPC_COMPOSE_ATTEMPT".to_string(), attempt.to_string());
    }
    if let Some(resume_dir) = request.resume_host_dir {
        env.insert(
            "HPC_COMPOSE_RESUME_DIR".to_string(),
            if uses_container {
                tracked_paths::RESUME_CONTAINER_DIR.to_string()
            } else {
                resume_dir.display().to_string()
            },
        );
    }
    if let Some((scratch_host, scratch_container)) = &scratch_mount {
        env.insert(
            "HPC_COMPOSE_SCRATCH_HOST_PATH".to_string(),
            scratch_host.display().to_string(),
        );
        env.insert(
            "HPC_COMPOSE_SCRATCH_DIR".to_string(),
            if uses_container {
                scratch_container.to_string()
            } else {
                scratch_host.display().to_string()
            },
        );
    }
    if let Some(node) = request.compute_node.filter(|node| !node.trim().is_empty()) {
        env.insert("HPC_COMPOSE_PRIMARY_NODE".to_string(), node.to_string());
    }
    for (key, value) in &request.service.environment {
        env.insert(key.clone(), value.clone());
    }
    for (key, value) in request.extra_env {
        env.insert(key.clone(), value.clone());
    }
    env.insert(
        "HPC_COMPOSE_SERVICE_NAME".to_string(),
        request.service.name.clone(),
    );

    let mut mounts = Vec::with_capacity(request.service.volumes.len() + 3);
    mounts.push(format!(
        "{}:{}",
        request.job_runtime_host_dir.display(),
        tracked_paths::JOB_CONTAINER_DIR
    ));
    if let Some(resume_dir) = request.resume_host_dir {
        mounts.push(format!(
            "{}:{}",
            resume_dir.display(),
            tracked_paths::RESUME_CONTAINER_DIR
        ));
    }
    if let Some((scratch_host, scratch_container)) = &scratch_mount {
        mounts.push(format!("{}:{scratch_container}", scratch_host.display()));
    }
    mounts.extend(normalize_runtime_mounts(
        &request.service.name,
        &request.service.volumes,
        request.compose_dir,
        None,
        request.resume_host_dir.is_some(),
        scratch_mount
            .as_ref()
            .map(|(_, container)| container.as_str()),
    )?);
    let joined_mounts = mounts.join(",");

    let cmd: Vec<String> = if request.command.is_empty() {
        vec!["bash".to_string(), "-l".to_string()]
    } else {
        request.command.to_vec()
    };

    let mut args = vec![
        format!("--jobid={}", request.job_id),
        "--overlap".to_string(),
        "--pty".to_string(),
        "--nodes=1".to_string(),
        "--ntasks=1".to_string(),
    ];
    if let Some(node) = request.compute_node.filter(|node| !node.trim().is_empty()) {
        args.push(format!("--nodelist={node}"));
    }

    if request.runtime.backend.uses_srun_container_flags() {
        args.push(format!(
            "--container-image={}",
            request.service.runtime_image.display()
        ));
        if request.service.read_only {
            args.push("--container-readonly".to_string());
        }
        if let Some(isolation) = request.runtime.isolation.as_ref() {
            if isolation.mount_home == Some(false) {
                args.push("--no-container-mount-home".to_string());
            }
            if isolation.remap_root == Some(false) {
                args.push("--no-container-remap-root".to_string());
            }
        }
        if !joined_mounts.is_empty() {
            args.push(format!("--container-mounts={joined_mounts}"));
        }
        if let Some(workdir) = request.service.working_dir.as_deref() {
            args.push(format!("--container-workdir={workdir}"));
        }
        if !env.is_empty() {
            let names = env.keys().cloned().collect::<Vec<_>>().join(",");
            args.push(format!("--container-env={names}"));
        }
        args.extend(cmd);
    } else if let Some(binary) = request.runtime.backend.select_sif_binary(
        &request.options.apptainer_bin,
        &request.options.singularity_bin,
    ) {
        args.push(binary.to_string());
        args.push("exec".to_string());
        if service_needs_nv(
            request.service,
            request.runtime,
            request.allocation_gpu_requested,
        ) {
            args.push("--nv".to_string());
        }
        if request
            .runtime
            .isolation
            .as_ref()
            .is_some_and(|iso| iso.mount_home == Some(false))
        {
            args.push("--no-home".to_string());
        }
        if !joined_mounts.is_empty() {
            args.push("--bind".to_string());
            args.push(joined_mounts);
        }
        if let Some(workdir) = request.service.working_dir.as_deref() {
            args.push("--pwd".to_string());
            args.push(workdir.to_string());
        }
        args.push(request.service.runtime_image.display().to_string());
        args.extend(cmd);
    } else {
        // Host backend: no container wrapper; apply working_dir via srun --chdir.
        if let Some(workdir) = request.service.working_dir.as_deref() {
            args.push(format!("--chdir={workdir}"));
        }
        args.extend(cmd);
    }

    Ok(SiblingShellInvocation { args, env })
}
